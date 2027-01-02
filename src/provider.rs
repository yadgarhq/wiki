//! `RetrievalProviderService`, wiki's side of recall's fan-out
//! (`yadgar.recall.v1`, plans/the-wiki-module.md, W10; ADR-1679, ADR-1680).
//!
//! **`write`'S LEAF IS REFUSED FIRST** (yaadgaar #1289). `service::routes`
//! serves this service on the port `write` reaches for `ApplyQueuedWrite`, so
//! `Search` refuses the `write-caller` client certificate with
//! `PERMISSION_DENIED` before the wiki-db call, as every `WikiService` read
//! does. No name and every other name pass.
//!
//! **ONE CALL, NO TAG HOP.** `Search` is one `SearchWikiPages` on wiki-db,
//! inside the caller's deadline and the wiki-db ceiling (ADR-1019), and
//! nothing else:
//!
//! - scope, text and limit go through as sent. wiki-db applies its own
//!   bounds to `limit` (0 is 20, above 200 is 200); recall sends 1 to 50;
//! - `exclude_urns` becomes `exclude_ids`, and each `TagIdSet` of
//!   `require_tag_sets` becomes a `require_tags` set unchanged. recall
//!   resolved the names once (ADR-1799), so `tag` is never called. The
//!   deprecated string `require_tags` is ignored, as recall.proto says;
//! - `query_embedding` and its checkpoint are ignored: wiki has no vector arm,
//!   so nothing is dropped and the answer is not partial;
//! - each hit becomes a `Candidate`: the page id as `urn`, the snippet, the
//!   score as `provider_score` with `SCORE_KIND_BM25` (ADR-1638), the provider
//!   name `wiki`, the stored tag ids unchanged (ADR-1665), and the chunk's
//!   `anchor` and `heading_path` unchanged (recall R7, WO12 (a)).
//!
//! **AT MOST ONE CANDIDATE PER PAGE** (ADR-1679: "recall returns each page at
//! most once"). wiki-db already returns one hit per page (W9). `Search` holds
//! the rule on its own side as well: of two hits with the same page id it
//! keeps the higher-scored one, whole, in the place of the first.
//!
//! **THE ONE REFUSAL TURNED INTO AN ANSWER** (ADR-1919 (2)). wiki-db
//! answering `DEADLINE_EXCEEDED`, or wiki's own wiki-db ceiling cutting the
//! call, is OK with no candidates and `partial = true`: recall wants partial
//! results, not a failure (recall.proto `SearchResponse.partial`). A cut by
//! the CALLER's own deadline (its `grpc-timeout` was the smaller bound), and
//! dial's refusal to send when no more than its margin is left, pass through
//! as `DEADLINE_EXCEEDED`: recall counts that status at its bound as the
//! bound (recall step 7). Every other refusal reaches the caller unchanged;
//! an unreachable wiki-db is `UNAVAILABLE`. A
//! partial answer stays outcome `OK` on `yadgar_calls_total` (ADR-0558). It
//! logs at WARN and counts on [`PARTIAL`].

use std::collections::HashMap;

use tonic::{Code, Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::recall::v1::retrieval_provider_service_server::RetrievalProviderService;
use crate::pb::yadgar::recall::v1::{Candidate, ScoreKind, SearchRequest, SearchResponse};
use crate::pb::yadgar::wiki::v1 as db;
use crate::service::{observed, refuse, tel_scope, Failed, Wiki, SERVICE, WRITE_CALLER};

/// The name every candidate carries in `Candidate.provider`, and the one
/// recall registers this provider under.
pub const PROVIDER: &str = "wiki";

/// The counter of partial answers, no labels. A degraded provider shows here;
/// the call record stays `OK`.
pub const PARTIAL: &str = "yadgar_wiki_search_partial_total";

/// The `SearchWikiPages` request a `Search` sends.
fn search_wiki_pages(req: SearchRequest) -> db::SearchWikiPagesRequest {
    db::SearchWikiPagesRequest {
        scope: req.scope,
        query_text: req.query_text,
        limit: req.limit,
        exclude_ids: req.exclude_urns,
        require_tags: req.require_tag_sets,
    }
}

/// One hit as recall's candidate.
fn candidate(hit: db::WikiHit) -> Candidate {
    Candidate {
        urn: hit.id,
        snippet: hit.snippet,
        provider_score: hit.score,
        score_kind: ScoreKind::Bm25.into(),
        provider: PROVIDER.to_string(),
        attributes: Default::default(),
        tags: hit.tags,
        anchor: hit.anchor,
        heading_path: hit.heading_path,
    }
}

/// The hits with one per page id: the higher-scored hit, in the place of the
/// page's first hit (ADR-1679).
fn one_per_page(hits: Vec<db::WikiHit>) -> Vec<db::WikiHit> {
    let mut kept: Vec<db::WikiHit> = Vec::with_capacity(hits.len());
    let mut at: HashMap<String, usize> = HashMap::with_capacity(hits.len());
    for hit in hits {
        match at.get(&hit.id) {
            Some(&i) => {
                if hit.score > kept[i].score {
                    kept[i] = hit;
                }
            }
            None => {
                at.insert(hit.id.clone(), kept.len());
                kept.push(hit);
            }
        }
    }
    kept
}

fn candidates(r: &SearchResponse) -> usize {
    r.candidates.len()
}

#[tonic::async_trait]
impl RetrievalProviderService for Wiki {
    async fn search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "Search", Kind::Read, tel_scope(req.scope.as_ref()));
        observed(call, candidates, async move {
            refuse("Search", WRITE_CALLER, caller.as_deref())?;
            let sent = search_wiki_pages(req);
            let answer = self
                .db_classified(deadline, "SearchWikiPages", sent, |mut c, r| async move {
                    c.search_wiki_pages(r).await
                })
                .await;
            match answer {
                Ok(found) => Ok(SearchResponse {
                    candidates: one_per_page(found.hits)
                        .into_iter()
                        .map(candidate)
                        .collect(),
                    partial: false,
                }),
                Err(Failed::CeilingCut(_)) => {
                    tracing::warn!("wiki-db ran past its ceiling; answering partial");
                    metrics::counter!(PARTIAL).increment(1);
                    Ok(SearchResponse {
                        candidates: Vec::new(),
                        partial: true,
                    })
                }
                Err(Failed::Answered(status)) if status.code() == Code::DeadlineExceeded => {
                    tracing::warn!("wiki-db ran out of time; answering partial");
                    metrics::counter!(PARTIAL).increment(1);
                    Ok(SearchResponse {
                        candidates: Vec::new(),
                        partial: true,
                    })
                }
                Err(failed) => Err(failed.into_status()),
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(id: &str, score: f64) -> db::WikiHit {
        db::WikiHit {
            id: id.into(),
            score,
            snippet: format!("{id}@{score}"),
            ..Default::default()
        }
    }

    #[test]
    fn one_per_page_keeps_the_higher_score_in_the_first_place() {
        let kept = one_per_page(vec![
            hit("a", 1.0),
            hit("b", 5.0),
            hit("a", 3.0),
            hit("a", 2.0),
            hit("c", 0.5),
        ]);
        let got: Vec<(&str, f64)> = kept.iter().map(|h| (h.id.as_str(), h.score)).collect();
        assert_eq!(got, [("a", 3.0), ("b", 5.0), ("c", 0.5)]);
        assert_eq!(kept[0].snippet, "a@3");
    }

    #[test]
    fn an_equal_score_keeps_the_first_hit() {
        let kept = one_per_page(vec![hit("a", 2.0), hit("a", 2.0)]);
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn the_request_ignores_the_embedding_and_the_deprecated_tags() {
        #[allow(deprecated)]
        let req = SearchRequest {
            query_text: "q".into(),
            limit: 7,
            query_embedding: vec![1.0],
            require_tags: vec!["ops".into()],
            exclude_urns: vec!["x".into()],
            ..Default::default()
        };
        let sent = search_wiki_pages(req);
        assert_eq!(sent.limit, 7);
        assert!(sent.require_tags.is_empty());
        assert_eq!(sent.exclude_ids, ["x"]);
    }
}
