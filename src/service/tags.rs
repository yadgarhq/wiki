//! The tag flow (D51, ADR-1796, ADR-1799, ADR-1800; plans/the-wiki-module.md,
//! "Tags").
//!
//! **A WRITE RESOLVES, THEN STORES IDS.** On Create, and on Edit when the mask
//! holds `tags`, `wiki` calls `ResolveTags` with the submitted names,
//! `reject_unknown = false` and key `wiki:<key>` (ADR-1643). wiki-db receives
//! the returned ids, distinct, in first-occurrence order, never the submitted
//! strings. When `ResolveTags` fails, the write fails with its status and
//! wiki-db is not called (ADR-1644). A write with no tags makes no tag call.
//!
//! **A READ NAMES, AND FAILS OPEN.** A read whose records carry tags makes one
//! `BatchGetTags` with the distinct stored ids of every record in the
//! response, and returns tag's rows beside the records. When that call fails
//! with any status, the read still answers OK, with the ids, no rows, and the
//! warning `TAG_NAMES_UNAVAILABLE: <code>`.
//!
//! **A FIND EXPANDS, AND FAILS CLOSED** (ADR-1799, ADR-1800, WO19). A find
//! with `require_tags` makes one `ExpandTags` with the submitted names. Each
//! expansion becomes one `TagIdSet`: a page matches when, for every set, it
//! carries one of the set's ids. A name with no tag (an empty set) matches no
//! page, so the find answers no pages and wiki-db is not called. When
//! `ExpandTags` fails, the find fails with its status: a tag filter cannot be
//! applied without `tag`, and unfiltered pages would be a wrong answer.

use std::collections::HashSet;

use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_telemetry::grpc::status_name;

use super::{Wiki, TAG_KEY_PREFIX};
use crate::pb::yadgar::common::v1::{Idempotency, Scope};
use crate::pb::yadgar::tag::v1::{ResolvedTag, Tag, TagIdSet};
use crate::pb::yadgar::tagapi::v1 as api;

/// The warning a read carries when its tag names could not be fetched.
pub const TAG_NAMES_UNAVAILABLE: &str = "TAG_NAMES_UNAVAILABLE";

/// What a write stores and what it answers.
#[derive(Debug, Default)]
pub(super) struct Resolved {
    /// The ids wiki-db stores: distinct, in first-occurrence order.
    pub ids: Vec<String>,
    /// tag's `ResolvedTag` rows, as it returned them.
    pub tags: Vec<ResolvedTag>,
}

/// What a read returns beside its records.
#[derive(Debug, Default)]
pub(super) struct Named {
    pub tag_rows: Vec<Tag>,
    pub warnings: Vec<String>,
}

/// `ids` without repeats, in first-occurrence order.
pub(super) fn distinct<'a>(ids: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let mut seen: HashSet<&'a str> = HashSet::new();
    let mut out: Vec<String> = Vec::new();
    for id in ids {
        if seen.insert(id.as_str()) {
            out.push(id.clone());
        }
    }
    out
}

/// tag's `ResolveTags` answer, checked before anything is stored. tag answers
/// one row per DISTINCT normalised name, so fewer rows than names is normal
/// (`Decision` and `decision` are one row). No rows at all for a non-empty
/// list, or a row with no id, is a contract break by tag: storing the write
/// would store it without its tags, the silent drop ADR-1644 forbids. So it is
/// refused `INTERNAL` and wiki-db is not called. The log names counts only,
/// never a tag (#1247).
fn check_answer(names: usize, tags: &[ResolvedTag]) -> Result<(), Status> {
    if tags.is_empty() {
        tracing::error!(names, "tag answered ResolveTags with no rows");
        return Err(Status::internal(
            "the tag service answered with no tags for a tagged write; nothing was stored",
        ));
    }
    if let Some(position) = tags.iter().position(|t| t.id.is_empty()) {
        tracing::error!(
            position,
            rows = tags.len(),
            "tag answered ResolveTags with an empty id"
        );
        return Err(Status::internal(
            "the tag service answered a tag with no id; nothing was stored",
        ));
    }
    Ok(())
}

impl Wiki {
    /// Resolve a write's tag names (D51). No names, no call.
    pub(super) async fn resolve(
        &self,
        deadline: Deadline,
        scope: Option<Scope>,
        key: &str,
        names: Vec<String>,
    ) -> Result<Resolved, Status> {
        if names.is_empty() {
            return Ok(Resolved::default());
        }
        let count = names.len();
        let request = api::ResolveTagsRequest {
            idempotency: Some(Idempotency {
                key: format!("{TAG_KEY_PREFIX}{key}"),
            }),
            scope,
            tags: names,
            reject_unknown: false,
        };
        let answer = self
            .tag(deadline, "ResolveTags", request, |mut c, r| async move {
                c.resolve_tags(r).await
            })
            .await?;
        check_answer(count, &answer.tags)?;
        Ok(Resolved {
            ids: distinct(answer.tags.iter().map(|t| &t.id)),
            tags: answer.tags,
        })
    }

    /// Name a read's stored tag ids, failing open (ADR-1800). No ids, no
    /// call.
    pub(super) async fn name(
        &self,
        deadline: Deadline,
        scope: Option<Scope>,
        ids: Vec<String>,
    ) -> Named {
        if ids.is_empty() {
            return Named::default();
        }
        let request = api::BatchGetTagsRequest { scope, ids };
        match self
            .tag(deadline, "BatchGetTags", request, |mut c, r| async move {
                c.batch_get_tags(r).await
            })
            .await
        {
            Ok(answer) => Named {
                tag_rows: answer.tags,
                warnings: Vec::new(),
            },
            Err(status) => Named {
                tag_rows: Vec::new(),
                warnings: vec![unavailable(&status)],
            },
        }
    }
}

/// What a find's tag filter became.
#[derive(Debug)]
pub(super) enum Filter {
    /// One id set per distinct name, for `ListWikiPagesRequest.require_tags`.
    Sets(Vec<TagIdSet>),
    /// A name matched no tag, so no page can match: answer no pages.
    Nothing,
}

impl Wiki {
    /// Expand a find's tag names (ADR-1799). No names, no call and no sets.
    pub(super) async fn expand(
        &self,
        deadline: Deadline,
        scope: Option<Scope>,
        names: Vec<String>,
    ) -> Result<Filter, Status> {
        if names.is_empty() {
            return Ok(Filter::Sets(Vec::new()));
        }
        let request = api::ExpandTagsRequest { scope, tags: names };
        let answer = self
            .tag(deadline, "ExpandTags", request, |mut c, r| async move {
                c.expand_tags(r).await
            })
            .await?;
        // tag answers one expansion per distinct name. None at all for a
        // non-empty list would filter on nothing and list every page: a
        // contract break, refused rather than answered wrong.
        if answer.expansions.is_empty() {
            tracing::error!("tag answered ExpandTags with no expansions");
            return Err(Status::internal(
                "the tag service answered a tag filter with no expansions",
            ));
        }
        let sets: Vec<TagIdSet> = answer
            .expansions
            .into_iter()
            .map(|e| e.ids.unwrap_or_default())
            .collect();
        if sets.iter().any(|s| s.ids.is_empty()) {
            return Ok(Filter::Nothing);
        }
        Ok(Filter::Sets(sets))
    }
}

/// `TAG_NAMES_UNAVAILABLE: <code>`, the code as gRPC names it.
pub(super) fn unavailable(status: &Status) -> String {
    format!("{TAG_NAMES_UNAVAILABLE}: {}", status_name(status))
}
