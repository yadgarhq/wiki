//! Keyed replay through `LookupWrite` (ADR-1051), and the version token
//! (ADR-1042 rule 10, ADR-1050) on the edit and remove orders
//! (plans/the-wiki-module.md, W5, "Edits and the patch").
//!
//! The fake `wiki-db` keeps a claim per key with the rpc and the caller
//! fingerprint, and decides a lookup as wiki-db does: a hit for the same rpc
//! and fingerprint, `INVALID_ARGUMENT` otherwise, a miss for a new key.

mod support;

use support::fake_db::{rig, Rig};
use support::req::{edit, patch, remove, strings};
use tonic::{Code, Request};
use yadgar_tag_contract::{Rpc, Times};
use yadgar_wiki::fingerprint;
use yadgar_wiki::pb::yadgar::common::v1::Meta;
use yadgar_wiki::pb::yadgar::wiki::v1 as db;
use yadgar_wiki::pb::yadgar::wiki::v1::lookup_write_response::Outcome;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

const PAGE: &str = "yadgar:wiki:0190-a";

fn recorded_meta() -> Meta {
    Meta {
        id: PAGE.into(),
        version: 9,
        ..Default::default()
    }
}

fn recorded_update() -> Outcome {
    Outcome::Update(db::UpdateWikiPageResponse {
        meta: Some(recorded_meta()),
    })
}

/// Record a claim for `k1` as the first attempt of `request` would have.
fn claim_edit(rig: &Rig, request: &api::EditWikiPageRequest) {
    rig.db.claim(
        "k1",
        db::WriteRpc::UpdateWikiPage,
        fingerprint::edit_wiki_page(request),
        recorded_update(),
    );
}

/// W5: `LookupWrite` answering a recorded update for `k1`: the patch call
/// returns that recorded response, and DbStub receives no `GetWikiPage` and
/// no `UpdateWikiPage`.
#[tokio::test]
async fn a_recorded_patch_is_replayed_without_a_read_or_a_write() {
    let rig = rig().await;
    let request = patch(PAGE, 4, "alpha", "gamma", 2);
    claim_edit(&rig, &request);

    let answer = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect("a replay")
        .into_inner();

    assert_eq!(answer.meta, Some(recorded_meta()));
    assert_eq!(rig.db.rpcs(), ["LookupWrite"]);
    let lookup = &rig.db.lookups()[0];
    assert_eq!(lookup.rpc, db::WriteRpc::UpdateWikiPage as i32);
    assert_eq!(lookup.caller_fingerprint.len(), 32);
    assert_eq!(
        lookup.idempotency.as_ref().map(|i| i.key.as_str()),
        Some("k1")
    );
}

/// W5: the same for `EditWikiPage(mask ["title"], title "T2", key k1)`: a
/// masked edit runs the same lookup as a patch.
#[tokio::test]
async fn a_recorded_masked_edit_is_replayed_without_a_read_or_a_write() {
    let rig = rig().await;
    let mut request = edit(PAGE, 4, &["title"]);
    request.title = "T2".into();
    claim_edit(&rig, &request);

    let answer = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect("a replay")
        .into_inner();

    assert_eq!(answer.meta, Some(recorded_meta()));
    assert_eq!(rig.db.rpcs(), ["LookupWrite"]);
}

/// D9: the same key with a DIFFERENT patch is not a replay. wiki-db refuses
/// the lookup `INVALID_ARGUMENT`, and wiki passes it through with no read and
/// no write.
#[tokio::test]
async fn the_same_key_with_another_patch_is_refused_not_replayed() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);
    claim_edit(&rig, &patch(PAGE, 4, "alpha", "gamma", 2));

    let refused = rig
        .wiki
        .edit_wiki_page(Request::new(patch(PAGE, 4, "alpha", "delta", 2)))
        .await
        .expect_err("another request under k1");

    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert_eq!(rig.db.rpcs(), ["LookupWrite"], "no read, no write");
}

/// A retried edit whose first attempt was applied is replayed, even though
/// the page has moved on: the second call carries the same fingerprint.
#[tokio::test]
async fn a_retried_patch_after_success_is_replayed() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);
    let request = patch(PAGE, 4, "alpha", "gamma", 2);

    let first = rig
        .wiki
        .edit_wiki_page(Request::new(request.clone()))
        .await
        .expect("applied")
        .into_inner();
    let second = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect("replayed, not refused on its version")
        .into_inner();

    assert_eq!(first.meta, second.meta);
    assert_eq!(rig.db.updates().len(), 1, "applied once");
    assert_eq!(rig.db.row(PAGE).unwrap().content, "gamma beta gamma");
}

/// W5: `LookupWrite` answering a recorded delete for `k1`:
/// `RemoveWikiPage(key k1)` returns OK, and DbStub receives no `GetWikiPage`
/// and no `DeleteWikiPage`.
#[tokio::test]
async fn a_recorded_remove_is_replayed_without_a_read_or_a_delete() {
    let rig = rig().await;
    let request = remove(PAGE, 4, "k1");
    rig.db.claim(
        "k1",
        db::WriteRpc::DeleteWikiPage,
        fingerprint::remove_wiki_page(&request),
        Outcome::Delete(db::DeleteWikiPageResponse {}),
    );

    rig.wiki
        .remove_wiki_page(Request::new(request))
        .await
        .expect("a replay");

    assert_eq!(rig.db.rpcs(), ["LookupWrite"]);
    assert_eq!(rig.db.lookups()[0].rpc, db::WriteRpc::DeleteWikiPage as i32);
}

/// W5 (ADR-1042 rule 10): `UpdateWikiPage` answering `FAILED_PRECONDITION`
/// with message `m` after a read at the expected version: the edit returns
/// `FAILED_PRECONDITION` not starting `VERSION_MISMATCH:`, after exactly one
/// update call. The store does not say why.
#[tokio::test]
async fn a_cas_refusal_after_a_read_at_the_expected_version_carries_no_token() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "body", &[]);
    rig.db.fail("UpdateWikiPage", Code::FailedPrecondition, "m");
    let mut request = edit(PAGE, 4, &["title"]);
    request.title = "T2".into();

    let refused = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect_err("the CAS refused");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        !refused.message().starts_with("VERSION_MISMATCH:"),
        "{refused:?}"
    );
    assert_eq!(rig.db.updates().len(), 1, "wiki does not retry");
}

/// W5: a page read at version 5 and `EditWikiPage(expect_version 4, mask
/// ["title"])`: the update is sent with `expect_version` 4 (a whole-field
/// edit is not checked against the read); the store's `FAILED_PRECONDITION`
/// then starts `VERSION_MISMATCH:`.
#[tokio::test]
async fn a_cas_refusal_after_a_read_at_another_version_is_version_mismatch() {
    let rig = rig().await;
    rig.db.seed(PAGE, 5, "body", &[]);
    let mut request = edit(PAGE, 4, &["title"]);
    request.title = "T2".into();

    let refused = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect_err("the CAS refused");

    let updates = rig.db.updates();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].expect_version, 4);
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().starts_with("VERSION_MISMATCH:"),
        "{refused:?}"
    );
}

/// W5 (ADR-1050, task `remove_read`): `GetWikiPage` answering `NOT_FOUND`
/// does not refuse the remove: `DeleteWikiPage` is sent, and its
/// `FAILED_PRECONDITION` carries no `VERSION_MISMATCH:`.
#[tokio::test]
async fn a_remove_after_a_not_found_read_still_deletes_and_carries_no_token() {
    let rig = rig().await;

    let refused = rig
        .wiki
        .remove_wiki_page(Request::new(remove(PAGE, 4, "k1")))
        .await
        .expect_err("nothing to delete");

    assert_eq!(
        rig.db.rpcs(),
        ["LookupWrite", "GetWikiPage", "DeleteWikiPage"]
    );
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        !refused.message().starts_with("VERSION_MISMATCH:"),
        "{refused:?}"
    );
}

/// W5: `GetWikiPage` answering version 5, `RemoveWikiPage(expect_version 4)`
/// and `DeleteWikiPage` answering `FAILED_PRECONDITION`: `VERSION_MISMATCH:`.
#[tokio::test]
async fn a_remove_after_a_read_at_another_version_is_version_mismatch() {
    let rig = rig().await;
    rig.db.seed(PAGE, 5, "body", &[]);

    let refused = rig
        .wiki
        .remove_wiki_page(Request::new(remove(PAGE, 4, "k1")))
        .await
        .expect_err("the CAS refused");

    let deletes = rig.db.deletes();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].expect_version, 4);
    assert_eq!(deletes[0].caller_fingerprint.len(), 32);
    assert!(
        refused.message().starts_with("VERSION_MISMATCH:"),
        "{refused:?}"
    );
}

/// W5: `LookupWrite` answering a recorded update for `k1` and
/// `EditWikiPage(mask ["tags"], tags ["ops"], key k1)`: TagStub receives
/// `ResolveTags` with key `"wiki:k1"` BEFORE DbStub receives `LookupWrite`,
/// and the response carries the recorded `meta` and the `ResolvedTag` rows.
#[tokio::test]
async fn a_tags_edit_resolves_before_the_lookup_and_a_replay_carries_the_rows() {
    let rig = rig().await;
    let mut request = edit(PAGE, 4, &["tags"]);
    request.tags = strings(&["ops"]);
    claim_edit(&rig, &request);

    let answer = rig
        .wiki
        .edit_wiki_page(Request::new(request.clone()))
        .await
        .expect("a replay")
        .into_inner();

    let resolves = rig.stub.resolve_calls();
    assert_eq!(resolves.len(), 1);
    assert_eq!(resolves[0].key(), "wiki:k1");
    assert_eq!(answer.meta, Some(recorded_meta()));
    let rows: Vec<&str> = answer.tags.iter().map(|t| t.submitted.as_str()).collect();
    assert_eq!(rows, ["ops"]);
    assert_eq!(rig.db.rpcs(), ["LookupWrite"]);

    // BEFORE: with tag down, the lookup is never sent.
    let down = support::fake_db::rig().await;
    down.stub
        .fail(Rpc::ResolveTags, Code::Unavailable, "down", Times::Always);
    claim_edit(&down, &request);
    let refused = down
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect_err("tag is down");
    assert_eq!(refused.code(), Code::Unavailable);
    assert_eq!(down.db.calls(), 0, "the tag call runs before LookupWrite");
}

/// A replayed edit carries no warning: the recorded response holds `meta`
/// only (wiki.proto `UpdateWikiPageResponse`), so `LARGE_PAGE` cannot be
/// recomputed without a read the replay does not make.
#[tokio::test]
async fn a_replay_carries_no_warning() {
    let rig = rig().await;
    let mut request = edit(PAGE, 4, &["content"]);
    request.content = "b".repeat(70_000);
    claim_edit(&rig, &request);

    let answer = rig
        .wiki
        .edit_wiki_page(Request::new(request))
        .await
        .expect("a replay")
        .into_inner();

    assert!(answer.warnings.is_empty());
}
