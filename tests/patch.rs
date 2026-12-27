//! The literal patch (ADR-1669; plans/the-wiki-module.md, W5, "Edits and the
//! patch" steps 1, 6, 7 and 8), through the REAL `EditWikiPage` over the fake
//! `wiki-db`.

mod support;

use support::fake_db::{rig, Rig};
use support::req::{edit, has_token, patch, sha256};
use tonic::{Code, Request};
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

const PAGE: &str = "yadgar:wiki:0190-a";

async fn edit_of(
    rig: &Rig,
    request: api::EditWikiPageRequest,
) -> Result<api::EditWikiPageResponse, tonic::Status> {
    rig.wiki
        .edit_wiki_page(Request::new(request))
        .await
        .map(|r| r.into_inner())
}

/// W5: a page at version 4 with content `"alpha beta alpha"`, patch `{old
/// "alpha", new "gamma", expect_count 2}`: DbStub receives `UpdateWikiPage`
/// with content `"gamma beta gamma"`, mask `["content"]`, `expect_version` 4
/// and a 32-byte `caller_fingerprint`.
#[tokio::test]
async fn a_patch_replaces_every_occurrence_and_writes_the_result_as_content() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);

    edit_of(&rig, patch(PAGE, 4, "alpha", "gamma", 2))
        .await
        .expect("a valid patch");

    let updates = rig.db.updates();
    assert_eq!(updates.len(), 1);
    let sent = &updates[0];
    assert_eq!(
        sent.page.as_ref().map(|p| p.content.as_str()),
        Some("gamma beta gamma")
    );
    assert_eq!(
        sent.update_mask.as_ref().map(|m| m.paths.clone()),
        Some(vec!["content".to_string()])
    );
    assert_eq!(sent.expect_version, 4);
    assert_eq!(sent.caller_fingerprint.len(), 32);
    assert_eq!(
        sent.idempotency.as_ref().map(|i| i.key.as_str()),
        Some("k1"),
        "wiki-db receives the caller's key unchanged"
    );
}

/// W5: the same page with `expect_count 1`: `FAILED_PRECONDITION` starting
/// `PATCH_COUNT_MISMATCH:`, and DbStub receives no update.
#[tokio::test]
async fn a_count_other_than_expect_count_is_refused() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);

    let refused = edit_of(&rig, patch(PAGE, 4, "alpha", "gamma", 1))
        .await
        .expect_err("two occurrences, not one");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().starts_with("PATCH_COUNT_MISMATCH:"),
        "{refused:?}"
    );
    assert!(rig.db.updates().is_empty());
}

/// W5: content `"aaa"`, `old "aa"`, `expect_count 1`: occurrences are counted
/// non-overlapping, left to right, so the result is `new` followed by `"a"`.
#[tokio::test]
async fn occurrences_are_counted_non_overlapping_left_to_right() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "aaa", &[]);

    edit_of(&rig, patch(PAGE, 4, "aa", "X", 1))
        .await
        .expect("one non-overlapping occurrence");

    assert_eq!(rig.db.updates()[0].page.as_ref().unwrap().content, "Xa");
}

/// LITERAL, NOT A PATTERN (ADR-1669): `old "a.c"` matches the three bytes
/// `a.c` only. A regex would also match `abc`, count 2, and refuse.
#[tokio::test]
async fn the_match_is_literal_not_a_regex() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "abc a.c a+c", &[]);

    edit_of(&rig, patch(PAGE, 4, "a.c", "Z", 1))
        .await
        .expect("one literal occurrence of a.c");
    assert_eq!(
        rig.db.updates()[0].page.as_ref().unwrap().content,
        "abc Z a+c"
    );

    rig.db.seed(PAGE, 4, "aac", &[]);
    let mut again = patch(PAGE, 4, "a+c", "Z", 1);
    again.idempotency = support::req::key("k2");
    let refused = edit_of(&rig, again)
        .await
        .expect_err("a+c does not occur literally in aac");
    assert!(
        refused.message().starts_with("PATCH_COUNT_MISMATCH:"),
        "{refused:?}"
    );
}

/// W5: `new ""` with `expect_count 2` on `"alpha beta alpha"` deletes each
/// occurrence: the update carries `" beta "`.
#[tokio::test]
async fn an_empty_new_deletes_each_occurrence() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);

    edit_of(&rig, patch(PAGE, 4, "alpha", "", 2))
        .await
        .expect("a deleting patch");

    assert_eq!(rig.db.updates()[0].page.as_ref().unwrap().content, " beta ");
}

/// W5: a page at version 5 and a patch with `expect_version 4`:
/// `FAILED_PRECONDITION` starting `VERSION_MISMATCH:`, no update.
#[tokio::test]
async fn a_patch_on_another_version_is_refused_before_the_write() {
    let rig = rig().await;
    rig.db.seed(PAGE, 5, "alpha beta alpha", &[]);

    let refused = edit_of(&rig, patch(PAGE, 4, "alpha", "gamma", 2))
        .await
        .expect_err("read at 5, expected 4");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().starts_with("VERSION_MISMATCH:"),
        "{refused:?}"
    );
    assert!(rig.db.updates().is_empty());
}

/// W5: `expect_body_sha256` that does not match the stored body:
/// `FAILED_PRECONDITION` starting `BODY_SHA256_MISMATCH:`. With the right
/// digest the patch is written.
#[tokio::test]
async fn a_body_digest_that_is_not_the_stored_body_is_refused() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "alpha beta alpha", &[]);
    let mut wrong = patch(PAGE, 4, "alpha", "gamma", 2);
    wrong.expect_body_sha256 = sha256("some other body");

    let refused = edit_of(&rig, wrong).await.expect_err("not the stored body");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().starts_with("BODY_SHA256_MISMATCH:"),
        "{refused:?}"
    );
    assert!(rig.db.updates().is_empty());

    let mut right = patch(PAGE, 4, "alpha", "gamma", 2);
    right.expect_body_sha256 = sha256("alpha beta alpha");
    right.idempotency = support::req::key("k2");
    edit_of(&rig, right)
        .await
        .expect("the stored body's digest");
    assert_eq!(rig.db.updates().len(), 1);
}

/// W5: `expect_new_sha256` that does not match `new`: `INVALID_ARGUMENT`
/// starting `PATCH_NEW_SHA256_MISMATCH:`, and DbStub receives no call at all.
#[tokio::test]
async fn a_new_digest_that_is_not_new_is_refused_before_any_call() {
    let rig = rig().await;
    let mut request = patch(PAGE, 4, "alpha", "gamma", 2);
    request.patch.as_mut().unwrap().expect_new_sha256 = sha256("gamm");

    let refused = edit_of(&rig, request).await.expect_err("new was cut off");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().starts_with("PATCH_NEW_SHA256_MISMATCH:"),
        "{refused:?}"
    );
    assert_eq!(rig.db.calls(), 0);
}

/// W5: mask `["content"]`, content `"c2"` and an `expect_body_sha256` that is
/// not SHA-256 of `"c2"`, or mask `["title"]` with any `expect_body_sha256`:
/// `INVALID_ARGUMENT` with no reason token, and no call. With SHA-256 of
/// `"c2"`, DbStub receives `UpdateWikiPage` with content `"c2"`.
#[tokio::test]
async fn a_whole_content_digest_guards_the_sent_content() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "c1", &[]);

    let mut wrong = edit(PAGE, 4, &["content"]);
    wrong.content = "c2".into();
    wrong.expect_body_sha256 = sha256("c1");
    let mut title = edit(PAGE, 4, &["title"]);
    title.title = "T2".into();
    title.expect_body_sha256 = sha256("c2");
    for request in [wrong, title] {
        let refused = edit_of(&rig, request).await.expect_err("refused");
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert!(
            !has_token(refused.message()),
            "no reason token: {refused:?}"
        );
    }
    assert_eq!(rig.db.calls(), 0);

    let mut right = edit(PAGE, 4, &["content"]);
    right.content = "c2".into();
    right.expect_body_sha256 = sha256("c2");
    edit_of(&rig, right)
        .await
        .expect("the sent content's digest");
    assert_eq!(rig.db.updates()[0].page.as_ref().unwrap().content, "c2");
}

/// W5: a body of 1,048,570 bytes and a patch that adds 7 bytes:
/// `FAILED_PRECONDITION` starting `PATCH_RESULT_TOO_LARGE:`.
#[tokio::test]
async fn a_result_over_the_body_bound_is_refused() {
    let rig = rig().await;
    let body = format!("{}X", "a".repeat(1_048_569));
    rig.db.seed(PAGE, 4, &body, &[]);

    let refused = edit_of(&rig, patch(PAGE, 4, "X", "XXXXXXXX", 1))
        .await
        .expect_err("1,048,577 bytes");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().starts_with("PATCH_RESULT_TOO_LARGE:"),
        "{refused:?}"
    );
    assert!(rig.db.updates().is_empty());
}

/// W5: `old ""`, `old` of 65,537 bytes, `expect_count 0`, a mask naming both
/// `content` and `patch`, `patch` named with no patch message, or a patch
/// message with `patch` not named: `INVALID_ARGUMENT`, no call.
#[tokio::test]
async fn every_bad_patch_shape_is_refused_before_any_call() {
    let rig = rig().await;
    let long = "o".repeat(65_537);
    let mut both = patch(PAGE, 4, "a", "b", 1);
    both.update_mask = support::req::mask(&["content", "patch"]);
    let mut no_message = patch(PAGE, 4, "a", "b", 1);
    no_message.patch = None;
    let mut not_named = patch(PAGE, 4, "a", "b", 1);
    not_named.update_mask = support::req::mask(&["title"]);
    not_named.title = "T".into();
    let mut new_too_long = patch(PAGE, 4, "a", "b", 1);
    new_too_long.patch.as_mut().unwrap().new = "n".repeat(65_537);
    let mut short_digest = patch(PAGE, 4, "a", "b", 1);
    short_digest.patch.as_mut().unwrap().expect_new_sha256 = vec![0; 31];
    let cases = [
        ("old empty", patch(PAGE, 4, "", "b", 1)),
        ("old long", patch(PAGE, 4, &long, "b", 1)),
        ("count 0", patch(PAGE, 4, "a", "b", 0)),
        ("content and patch", both),
        ("patch, no message", no_message),
        ("message, no patch", not_named),
        ("new long", new_too_long),
        ("digest of 31 bytes", short_digest),
    ];
    for (what, request) in cases {
        let refused = edit_of(&rig, request).await.expect_err(what);
        assert_eq!(refused.code(), Code::InvalidArgument, "{what}: {refused:?}");
    }
    assert_eq!(rig.db.calls(), 0);
}

/// `old` and `new` of exactly 65,536 bytes pass the shape check.
#[tokio::test]
async fn old_and_new_at_their_bound_pass() {
    let rig = rig().await;
    let old = "o".repeat(65_536);
    rig.db.seed(PAGE, 4, &old, &[]);

    edit_of(&rig, patch(PAGE, 4, &old, &"n".repeat(65_536), 1))
        .await
        .expect("both at the bound");

    assert_eq!(rig.db.updates().len(), 1);
}

/// An empty mask, and a path outside the list, are refused before any call.
#[tokio::test]
async fn an_empty_mask_or_an_unknown_path_is_refused() {
    let rig = rig().await;
    for paths in [&[][..], &["heat"][..]] {
        let refused = edit_of(&rig, edit(PAGE, 4, paths))
            .await
            .expect_err("a bad mask");
        assert_eq!(refused.code(), Code::InvalidArgument, "{paths:?}");
    }
    assert_eq!(rig.db.calls(), 0);
}
