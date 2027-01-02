//! W10: `RetrievalProviderService.Search`, wiki's BM25 arm of recall's fan-out
//! (plans/the-wiki-module.md, W10; ADR-1679, ADR-1680, ADR-1665, ADR-1799).
//!
//! `DbStub` is the in-process fake wiki-db (`support::fake_db`), which records
//! every request and answers the hits a test scripts. `TagStub` is the D51
//! contract stub: `Search` must never call it.

mod support;

use std::time::Duration;

use support::fake_db::{channel, loopback, port_of, rig, secret_scan, serve, FakeDb, Rig, CEILING};
use support::req;
use support::tls::{pki, serve_tls, SERVED_NAME};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, Server};
use tonic::{Code, Request};
use yadgar_wiki::pb::yadgar::recall::v1::retrieval_provider_service_client::RetrievalProviderServiceClient;
use yadgar_wiki::pb::yadgar::recall::v1::retrieval_provider_service_server::RetrievalProviderService;
use yadgar_wiki::pb::yadgar::recall::v1::{ScoreKind, SearchRequest};
use yadgar_wiki::pb::yadgar::tag::v1::TagIdSet;
use yadgar_wiki::pb::yadgar::wiki::v1 as db;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_client::WikiServiceClient;
use yadgar_wiki::provider::PROVIDER;
use yadgar_wiki::service::{Wiki, GATEWAY_CALLER, WRITE_CALLER};

/// A search for `"borrow"`, limit 10, under the shared test scope.
fn borrow() -> SearchRequest {
    SearchRequest {
        scope: req::scope(),
        query_text: "borrow".into(),
        limit: 10,
        ..Default::default()
    }
}

/// A hit on page `id` with `score`; every other field is distinct per page.
fn hit(id: &str, score: f64) -> db::WikiHit {
    db::WikiHit {
        id: id.into(),
        snippet: format!("the borrow passage of {id} at {score}"),
        score,
        tags: vec![format!("yadgar:tag:{id}")],
        title: format!("title of {id}"),
        anchor: format!("ownership-{score}"),
        heading_path: vec!["Rust".into(), format!("Ownership {score}")],
        version: 3,
    }
}

/// W10 criterion 1: one `SearchWikiPages` with the same scope, text and
/// limit, and each hit mapped field by field onto a `Candidate`.
#[tokio::test]
async fn search_calls_search_wiki_pages_and_maps_each_hit() {
    let Rig { wiki, db, .. } = rig().await;
    db.search_answers(vec![hit("yadgar:wiki:a", 2.5), hit("yadgar:wiki:b", 1.25)]);

    let answer = wiki
        .search(Request::new(borrow()))
        .await
        .expect("a search")
        .into_inner();

    let sent = db.searches();
    assert_eq!(db.rpcs(), ["SearchWikiPages"], "exactly one wiki-db call");
    assert_eq!(sent[0].scope, req::scope());
    assert_eq!(sent[0].query_text, "borrow");
    assert_eq!(sent[0].limit, 10);

    assert_eq!(answer.candidates.len(), 2);
    for (c, h) in answer
        .candidates
        .iter()
        .zip([hit("yadgar:wiki:a", 2.5), hit("yadgar:wiki:b", 1.25)])
    {
        assert_eq!(c.urn, h.id);
        assert_eq!(c.snippet, h.snippet);
        assert_eq!(c.provider_score, h.score);
        assert_eq!(c.provider, "wiki");
        assert_eq!(c.score_kind, ScoreKind::Bm25 as i32);
        assert_eq!(c.tags, h.tags, "ADR-1665: the hit's tags");
    }
    assert_eq!(PROVIDER, "wiki");
    assert!(!answer.partial);
}

/// W10 gate (recall R7 shipped, proto v21.1.0): the candidate carries the
/// hit's section anchor and heading path unchanged (ADR-1679).
#[tokio::test]
async fn search_passes_the_anchor_and_heading_path() {
    let Rig { wiki, db, .. } = rig().await;
    db.search_answers(vec![hit("yadgar:wiki:a", 2.5)]);

    let answer = wiki
        .search(Request::new(borrow()))
        .await
        .expect("a search")
        .into_inner();

    let c = &answer.candidates[0];
    assert_eq!(c.anchor, "ownership-2.5");
    assert_eq!(c.heading_path, ["Rust", "Ownership 2.5"]);
}

/// W10 criterion 2: two hits for one page give one candidate, the higher
/// scored (ADR-1679: "recall returns each page at most once").
#[tokio::test]
async fn two_hits_for_one_page_give_one_candidate_the_higher_scored() {
    let Rig { wiki, db, .. } = rig().await;
    db.search_answers(vec![
        hit("yadgar:wiki:a", 1.0),
        hit("yadgar:wiki:b", 1.5),
        hit("yadgar:wiki:a", 3.0),
        hit("yadgar:wiki:a", 2.0),
    ]);

    let answer = wiki
        .search(Request::new(borrow()))
        .await
        .expect("a search")
        .into_inner();

    let urns: Vec<&str> = answer.candidates.iter().map(|c| c.urn.as_str()).collect();
    assert_eq!(urns, ["yadgar:wiki:a", "yadgar:wiki:b"], "one per page");
    let a = &answer.candidates[0];
    assert_eq!(a.provider_score, 3.0, "the higher-scored hit wins");
    assert_eq!(a.snippet, hit("yadgar:wiki:a", 3.0).snippet);
    assert_eq!(
        a.anchor, "ownership-3",
        "the winner's own fields, not a mix"
    );
}

/// W10 criterion 3: a non-empty `query_embedding` is ignored and the answer
/// is not partial. wiki-db has no vector arm, so it gets nothing of it.
#[tokio::test]
async fn a_query_embedding_is_ignored_and_the_answer_is_not_partial() {
    let Rig { wiki, db, .. } = rig().await;
    db.search_answers(vec![hit("yadgar:wiki:a", 2.5)]);

    let answer = wiki
        .search(Request::new(SearchRequest {
            query_embedding: vec![0.25, 0.5, 0.75],
            query_embedding_checkpoint_sha256: "ab".repeat(32),
            ..borrow()
        }))
        .await
        .expect("a search")
        .into_inner();

    assert!(!answer.partial, "nothing was dropped: BM25 is the only arm");
    assert_eq!(answer.candidates.len(), 1);
    assert_eq!(db.searches()[0].query_text, "borrow");
}

/// W10 criteria 4 and 7: `require_tag_sets` and `exclude_urns` reach
/// `SearchWikiPages` as `require_tags` and `exclude_ids`, and `TagStub`
/// receives no call (recall resolved the names; providers filter by id).
#[tokio::test]
async fn tag_sets_and_exclusions_reach_wiki_db_and_tag_is_not_called() {
    let Rig { wiki, db, stub } = rig().await;
    let sets = vec![
        TagIdSet {
            ids: req::strings(&["yadgar:tag:t1", "yadgar:tag:t1-alias"]),
        },
        TagIdSet {
            ids: req::strings(&["yadgar:tag:t2"]),
        },
    ];

    wiki.search(Request::new(SearchRequest {
        require_tag_sets: sets.clone(),
        // recall.proto: the deprecated string field is ignored.
        #[allow(deprecated)]
        require_tags: req::strings(&["ops"]),
        exclude_urns: req::strings(&["yadgar:wiki:x", "yadgar:wiki:y"]),
        ..borrow()
    }))
    .await
    .expect("a search");

    let sent = &db.searches()[0];
    assert_eq!(sent.require_tags, sets);
    assert_eq!(sent.exclude_ids, ["yadgar:wiki:x", "yadgar:wiki:y"]);
    assert!(
        stub.calls().is_empty(),
        "tag was called: {:?}",
        stub.calls()
    );
}

/// W10 criterion 7, on its own: a plain search makes no tag call either.
#[tokio::test]
async fn search_never_calls_tag() {
    let Rig { wiki, db, stub } = rig().await;
    db.search_answers(vec![hit("yadgar:wiki:a", 2.5)]);

    wiki.search(Request::new(borrow())).await.expect("a search");

    assert!(
        stub.calls().is_empty(),
        "tag was called: {:?}",
        stub.calls()
    );
}

/// W10 criterion 5: wiki-db answering `DEADLINE_EXCEEDED` is OK, no
/// candidates, `partial = true`.
#[tokio::test]
async fn a_wiki_db_deadline_is_a_partial_answer() {
    let Rig { wiki, db, .. } = rig().await;
    db.search_answers(vec![hit("yadgar:wiki:a", 2.5)]);
    db.fail(
        "SearchWikiPages",
        Code::DeadlineExceeded,
        "statement timeout",
    );

    let answer = wiki
        .search(Request::new(borrow()))
        .await
        .expect("a deadline is an answer, not a failure")
        .into_inner();

    assert!(answer.partial);
    assert!(answer.candidates.is_empty());
}

/// A `Wiki` over `db` whose wiki-db ceiling is `ceiling`, and the tag stub it
/// points at. The caller keeps the stub alive for the test's length.
async fn wiki_with_ceiling(db: &FakeDb, ceiling: Duration) -> (Wiki, yadgar_tag_contract::Stub) {
    let stub = yadgar_tag_contract::Stub::start()
        .await
        .expect("the tag stub starts");
    let addr = serve(db.clone()).await;
    let wiki = Wiki::new(
        channel(addr.port()).await,
        ceiling,
        channel(port_of(&stub.endpoint())).await,
        CEILING,
        secret_scan(),
    );
    (wiki, stub)
}

/// ADR-1919 (2) (yaadgaar 1163): wiki-db too slow and the CALLER's deadline
/// (300 ms) smaller than the ceiling (14 s): the caller's own deadline cut the
/// call, so `Search` passes the cut through as `DEADLINE_EXCEEDED`, not a
/// partial answer.
#[tokio::test]
async fn a_cut_by_the_callers_deadline_passes_through_as_deadline_exceeded() {
    let db = FakeDb::default();
    db.hold_searches();
    let (wiki, _stub) = wiki_with_ceiling(&db, CEILING).await;
    let mut request = Request::new(borrow());
    request.set_timeout(Duration::from_millis(300));

    let refused = wiki
        .search(request)
        .await
        .expect_err("the caller's own deadline cut the call");

    assert_eq!(db.searches().len(), 1, "the call reached wiki-db");
    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
}

/// ADR-1919 (2): less than dial's margin left (30 ms < 50 ms): dial refuses
/// before the call, and `Search` passes that through as `DEADLINE_EXCEEDED`.
/// wiki-db is never called.
#[tokio::test]
async fn dials_refusal_below_the_margin_passes_through_as_deadline_exceeded() {
    let Rig { wiki, db, .. } = rig().await;
    let mut request = Request::new(borrow());
    request.set_timeout(Duration::from_millis(30));

    let refused = wiki
        .search(request)
        .await
        .expect_err("no time is left for wiki-db");

    assert!(db.searches().is_empty(), "wiki-db was not called");
    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
}

/// ADR-1919 (2): wiki-db ANSWERED `DEADLINE_EXCEEDED` under a caller deadline
/// smaller than the ceiling. That is an upstream answer, not a cut by the
/// caller's deadline, so the answer stays OK, empty and partial.
#[tokio::test]
async fn a_wiki_db_deadline_under_a_callers_deadline_is_still_partial() {
    let Rig { wiki, db, .. } = rig().await;
    db.fail(
        "SearchWikiPages",
        Code::DeadlineExceeded,
        "statement timeout",
    );
    let mut request = Request::new(borrow());
    request.set_timeout(Duration::from_secs(2));

    let answer = wiki
        .search(request)
        .await
        .expect("an upstream DEADLINE_EXCEEDED is a partial answer")
        .into_inner();

    assert!(answer.partial);
    assert!(answer.candidates.is_empty());
}

/// ADR-1919 (2): wiki-db too slow and NO caller deadline: the ceiling (300 ms)
/// cuts the call, and `Search` returns OK with no candidates and
/// `partial = true`.
#[tokio::test]
async fn a_ceiling_cut_is_a_partial_empty_answer() {
    let db = FakeDb::default();
    db.hold_searches();
    let (wiki, _stub) = wiki_with_ceiling(&db, Duration::from_millis(300)).await;

    let answer = wiki
        .search(Request::new(borrow()))
        .await
        .expect("a ceiling cut is not a failure")
        .into_inner();

    assert_eq!(db.searches().len(), 1, "the call reached wiki-db");
    assert!(answer.partial);
    assert!(answer.candidates.is_empty());
}

/// ADR-1919 (2): the ceiling (300 ms) smaller than the caller's deadline
/// (5 s): wiki's own ceiling cut the call, so the answer stays OK, empty and
/// partial even though the caller set a deadline.
#[tokio::test]
async fn a_ceiling_cut_under_a_longer_callers_deadline_is_partial() {
    let db = FakeDb::default();
    db.hold_searches();
    let (wiki, _stub) = wiki_with_ceiling(&db, Duration::from_millis(300)).await;
    let mut request = Request::new(borrow());
    request.set_timeout(Duration::from_secs(5));

    let answer = wiki
        .search(request)
        .await
        .expect("a ceiling cut is not a failure")
        .into_inner();

    assert_eq!(db.searches().len(), 1, "the call reached wiki-db");
    assert!(answer.partial);
    assert!(answer.candidates.is_empty());
}

/// Every other wiki-db refusal passes through unchanged.
#[tokio::test]
async fn another_wiki_db_refusal_passes_through() {
    let Rig { wiki, db, .. } = rig().await;
    db.fail("SearchWikiPages", Code::InvalidArgument, "no scope");

    let refused = wiki
        .search(Request::new(borrow()))
        .await
        .expect_err("passed through");

    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert_eq!(refused.message(), "no scope");
}

/// W10 criterion 6: wiki-db unreachable is `UNAVAILABLE`.
#[tokio::test]
async fn an_unreachable_wiki_db_answers_unavailable() {
    let stub = yadgar_tag_contract::Stub::start()
        .await
        .expect("the tag stub starts");
    // A port that was bound and released: nothing answers on it.
    let port = {
        let (listener, addr) = loopback().await;
        drop(listener);
        addr.port()
    };
    let wiki = Wiki::new(
        channel(port).await,
        CEILING,
        channel(port_of(&stub.endpoint())).await,
        CEILING,
        secret_scan(),
    );

    let refused = wiki
        .search(Request::new(borrow()))
        .await
        .expect_err("nothing answers");

    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
}

/// W10 criterion 8: the routes the pod serves carry `WikiService` and
/// `RetrievalProviderService` on one port.
#[tokio::test]
async fn the_server_serves_both_services_on_one_port() {
    let Rig { wiki, db, .. } = rig().await;
    let id = db.seed("yadgar:wiki:a", 1, "borrow checker", &[]);
    db.search_answers(vec![hit(&id, 2.5)]);
    let (listener, addr) = loopback().await;
    tokio::spawn(async move {
        let mut server = Server::builder();
        let _ = yadgar_wiki::service::routes(&mut server, wiki)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let channel = channel(addr.port()).await;

    let found = RetrievalProviderServiceClient::new(channel.clone())
        .search(borrow())
        .await
        .expect("RetrievalProviderService is served")
        .into_inner();
    let read = WikiServiceClient::new(channel)
        .read_wiki_page(req::read(&id, 0))
        .await
        .expect("WikiService is served on the same port")
        .into_inner();

    assert_eq!(found.candidates[0].urn, id);
    assert_eq!(read.page.and_then(|p| p.meta).map(|m| m.id), Some(id));
}

/// yaadgaar #1289: `write` reaches this port for `ApplyQueuedWrite`, so
/// `Search` refuses `write`'s client leaf before the wiki-db call, as every
/// `WikiService` read does; another leaf passes.
#[tokio::test]
async fn write_caller_is_refused_on_search_and_another_leaf_passes() {
    for (cn, refused) in [(WRITE_CALLER, true), (GATEWAY_CALLER, false)] {
        let Rig { wiki, db, stub } = rig().await;
        db.search_answers(vec![hit("yadgar:wiki:a", 2.5)]);
        let p = pki();
        let (port, _pems) = serve_tls(wiki, &p, "required").await;
        let leaf = p.leaf(cn);
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&p.ca_pem))
            .domain_name(SERVED_NAME)
            .identity(Identity::from_pem(&leaf.cert_pem, &leaf.key_pem));
        let channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .expect("a TLS connection");

        let answer = RetrievalProviderServiceClient::new(channel)
            .search(borrow())
            .await;

        if refused {
            let status = answer.expect_err("write-caller is refused");
            assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
            assert!(status.message().contains(WRITE_CALLER), "{status:?}");
            assert_eq!(db.calls(), 0, "wiki-db was called: {:?}", db.rpcs());
        } else {
            assert_eq!(answer.expect("admitted").into_inner().candidates.len(), 1);
        }
        assert!(stub.calls().is_empty());
    }
}
