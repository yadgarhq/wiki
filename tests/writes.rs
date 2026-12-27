//! The write path's tag flow and request-only refusals: `CreateWikiPage`,
//! `EditWikiPage` and `RemoveWikiPage` (plans/the-wiki-module.md, W5).
//!
//! The REAL handlers run over the fake `wiki-db` (`DbStub`) and the D51
//! `TagStub` (`yadgar-tag-contract`), both on loopback, so the codec, the
//! trailers and the `Status` round trip are exercised. Each test names the W5
//! criterion it holds. Every write carries key `k1` unless it says otherwise.

mod support;

use support::fake_db::{rig, wiki_over, FakeDb, Rig};
use support::fake_tag::FakeTag;
use support::req::{create, create_with, edit, key, patch, remove, scope, strings};
use tonic::{Code, Request};
use yadgar_tag_contract::{Rpc, Times};
use yadgar_wiki::pb::yadgar::common::v1::{Meta, Visibility};
use yadgar_wiki::pb::yadgar::tag::v1::TagStatus;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

/// W5: `CreateWikiPage(tags ["Ops","new-thing"], key k1)`: TagStub receives
/// `ResolveTags(["Ops","new-thing"], reject_unknown=false, key "wiki:k1")`;
/// DbStub receives `CreateWikiPage` with the ids TagStub answered (ADR-1796)
/// and key `k1`; the response carries the two `ResolvedTag` rows.
#[tokio::test]
async fn a_tagged_create_resolves_then_stores_the_ids_and_answers_the_rows() {
    let Rig { wiki, db, stub } = rig().await;

    let answer = wiki
        .create_wiki_page(create(&["Ops", "new-thing"], "k1"))
        .await
        .expect("a valid create")
        .into_inner();

    let calls = stub.resolve_calls();
    assert_eq!(calls.len(), 1, "one ResolveTags");
    assert_eq!(calls[0].request.tags, ["Ops", "new-thing"]);
    assert!(!calls[0].request.reject_unknown);
    assert_eq!(calls[0].key(), "wiki:k1");
    let answered: Vec<String> = calls[0]
        .answer
        .as_ref()
        .expect("answered")
        .tags
        .iter()
        .map(|t| t.id.clone())
        .collect();
    assert_eq!(answered.len(), 2, "{answered:?}");
    assert!(answered.iter().all(|id| id.starts_with("yadgar:tag:")));

    let creates = db.creates();
    assert_eq!(creates.len(), 1);
    let sent = creates[0].page.as_ref().expect("a page");
    assert_eq!(
        sent.tags, answered,
        "wiki-db stores the ids, never the names"
    );
    assert_eq!(
        creates[0].idempotency.as_ref().map(|i| i.key.as_str()),
        Some("k1"),
        "wiki-db receives the caller's key unchanged"
    );

    let rows: Vec<(&str, &str, i32)> = answer
        .tags
        .iter()
        .map(|t| (t.submitted.as_str(), t.id.as_str(), t.status))
        .collect();
    assert_eq!(
        rows,
        [
            ("Ops", answered[0].as_str(), TagStatus::Proposed as i32),
            (
                "new-thing",
                answered[1].as_str(),
                TagStatus::Proposed as i32
            ),
        ]
    );
}

/// W5: a create with no tags, an edit whose mask has no `tags`, a patch-only
/// edit and a remove make no tag call.
#[tokio::test]
async fn writes_that_carry_no_tags_make_no_tag_call() {
    let Rig { wiki, db, stub } = rig().await;
    wiki.create_wiki_page(create(&[], "k1"))
        .await
        .expect("an untagged create");
    let id = db.seed("yadgar:wiki:p", 1, "alpha", &[]);

    let mut titled = edit(&id, 1, &["title"]);
    titled.title = "T2".into();
    titled.idempotency = key("k2");
    wiki.edit_wiki_page(Request::new(titled))
        .await
        .expect("a title edit");

    let mut patched = patch(&id, 2, "alpha", "beta", 1);
    patched.idempotency = key("k3");
    wiki.edit_wiki_page(Request::new(patched))
        .await
        .expect("a patch edit");

    wiki.remove_wiki_page(Request::new(remove(&id, 3, "k4")))
        .await
        .expect("a remove");

    assert!(stub.calls().is_empty(), "{:?}", stub.calls());
}

/// W5: `TagStub` answering `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `INTERNAL`
/// fails the create with that code, and DbStub receives no call (ADR-1644).
#[tokio::test]
async fn a_failed_resolve_fails_the_create_with_its_code_and_writes_nothing() {
    for code in [Code::Unavailable, Code::DeadlineExceeded, Code::Internal] {
        let Rig { wiki, db, stub } = rig().await;
        stub.fail(Rpc::ResolveTags, code, "tag is down", Times::Always);

        let refused = wiki
            .create_wiki_page(create(&["ops"], "k1"))
            .await
            .expect_err("tag failed");

        assert_eq!(refused.code(), code, "{refused:?}");
        assert_eq!(db.calls(), 0, "{code:?}: wiki-db must not be called");
    }
}

/// W5: `TagStub` answering `INVALID_ARGUMENT` with message `tag "a b"`: the
/// create returns `INVALID_ARGUMENT` with that message.
#[tokio::test]
async fn a_tag_refusal_reaches_the_caller_unchanged() {
    let Rig { wiki, db, stub } = rig().await;
    stub.fail(
        Rpc::ResolveTags,
        Code::InvalidArgument,
        "tag \"a b\"",
        Times::Always,
    );

    let refused = wiki
        .create_wiki_page(create(&["a b"], "k1"))
        .await
        .expect_err("tag refused");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "tag \"a b\"");
    assert_eq!(db.calls(), 0);
}

/// W5: an empty key, or one of 256 characters, on create, edit or remove is
/// `INVALID_ARGUMENT`, and neither stub is called.
#[tokio::test]
async fn an_empty_or_overlong_key_is_refused_before_any_call() {
    let long = "k".repeat(256);
    for k in ["", long.as_str()] {
        let Rig { wiki, db, stub } = rig().await;

        let created = wiki.create_wiki_page(create(&["ops"], k)).await;
        let mut edited = edit("yadgar:wiki:p", 1, &["tags"]);
        edited.tags = strings(&["ops"]);
        edited.idempotency = key(k);
        let edited = wiki.edit_wiki_page(Request::new(edited)).await;
        let removed = wiki
            .remove_wiki_page(Request::new(remove("yadgar:wiki:p", 1, k)))
            .await;

        for (what, code) in [
            ("create", created.map(|_| ()).unwrap_err().code()),
            ("edit", edited.map(|_| ()).unwrap_err().code()),
            ("remove", removed.map(|_| ()).unwrap_err().code()),
        ] {
            assert_eq!(
                code,
                Code::InvalidArgument,
                "{what} with key of {}",
                k.len()
            );
        }
        assert_eq!(db.calls(), 0, "wiki-db must not be called");
        assert!(stub.calls().is_empty(), "tag must not be called");
    }
}

/// W5: a key of 255 characters reaches TagStub as `wiki:` and the 255.
#[tokio::test]
async fn a_key_of_255_characters_reaches_tag_with_the_prefix() {
    let Rig { wiki, stub, .. } = rig().await;
    let k = "k".repeat(255);

    wiki.create_wiki_page(create(&["ops"], &k))
        .await
        .expect("a key of 255 passes");

    assert_eq!(stub.resolve_calls()[0].key(), format!("wiki:{k}"));
}

/// W5: `EditWikiPage` with mask `["patch","tags"]` is `INVALID_ARGUMENT`
/// whose message names `patch` and `tags`, and neither stub is called.
#[tokio::test]
async fn a_mask_naming_patch_and_tags_is_refused_naming_both() {
    let Rig { wiki, db, stub } = rig().await;
    let mut both = patch("yadgar:wiki:p", 1, "alpha", "beta", 1);
    both.update_mask = support::req::mask(&["patch", "tags"]);
    both.tags = strings(&["ops"]);

    let refused = wiki
        .edit_wiki_page(Request::new(both))
        .await
        .expect_err("patch and tags in one mask");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(refused.message().contains("patch"), "{refused:?}");
    assert!(refused.message().contains("tags"), "{refused:?}");
    assert_eq!(db.calls(), 0);
    assert!(stub.calls().is_empty());
}

/// W5: `CreateWikiPage(visibility TEAM, team_id "t1")`: DbStub receives
/// `meta.visibility = TEAM`, `meta.team_id = "t1"` and no other `Meta` field.
#[tokio::test]
async fn visibility_and_team_are_the_only_meta_wiki_db_receives() {
    let Rig { wiki, db, .. } = rig().await;
    let mut request = create_with("the body", &[], "k1");
    request.visibility = Visibility::Team as i32;
    request.team_id = "t1".into();

    wiki.create_wiki_page(Request::new(request))
        .await
        .expect("a TEAM create");

    let sent = db.creates()[0].page.clone().expect("a page");
    assert_eq!(
        sent.meta,
        Some(Meta {
            visibility: Visibility::Team as i32,
            team_id: "t1".into(),
            ..Default::default()
        })
    );
}

/// W5 (Failure semantics): a field over its bound is refused by wiki first,
/// before any upstream call: content over 1,048,576 bytes, an empty title, a
/// title over 256 code points, a name over 255, a category over 64, 33 tags,
/// 101 links, and a link that is not a URN.
#[tokio::test]
async fn a_field_over_its_bound_is_refused_before_any_call() {
    type Bend = fn(&mut api::CreateWikiPageRequest);
    let cases: [(&str, Bend); 8] = [
        ("content", |r| r.content = "a".repeat(1_048_577)),
        ("title", |r| r.title = String::new()),
        ("title", |r| r.title = "t".repeat(257)),
        ("name", |r| r.name = "n".repeat(256)),
        ("category", |r| r.category = "c".repeat(65)),
        ("tags", |r| r.tags = vec!["t".into(); 33]),
        ("links", |r| r.links = vec!["yadgar:task:1".into(); 101]),
        ("links[0]", |r| r.links = vec!["https://example.com".into()]),
    ];
    for (field, bend) in cases {
        let Rig { wiki, db, stub } = rig().await;
        let mut request = create_with("the body", &[], "k1");
        bend(&mut request);

        let refused = wiki
            .create_wiki_page(Request::new(request))
            .await
            .expect_err("over its bound");

        assert_eq!(
            refused.code(),
            Code::InvalidArgument,
            "{field}: {refused:?}"
        );
        assert!(refused.message().contains(field), "{field}: {refused:?}");
        assert_eq!(db.calls(), 0, "{field}");
        assert!(stub.calls().is_empty(), "{field}");
    }
}

/// The bounds pass at the bound: 1,048,576 bytes of content, 256-code-point
/// title, 32 tags and 100 links of 160 bytes reach wiki-db.
#[tokio::test]
async fn every_field_at_its_bound_is_written() {
    let tag = FakeTag::default();
    let db = FakeDb::default();
    let wiki = wiki_over(&db, &tag.serve().await).await;
    let link = format!("yadgar:task:{}", "x".repeat(160 - "yadgar:task:".len()));
    let mut request = create_with(&"a".repeat(1_048_576), &[], "k1");
    request.title = "é".repeat(256);
    request.name = "n".repeat(255);
    request.category = "c".repeat(64);
    request.tags = (0..32).map(|i| format!("t{i}")).collect();
    request.links = vec![link; 100];
    request.scope = scope();

    wiki.create_wiki_page(Request::new(request))
        .await
        .expect("every field at its bound");

    assert_eq!(db.creates().len(), 1);
}

/// A wiki-db refusal reaches the caller unchanged, code and message.
#[tokio::test]
async fn a_wiki_db_refusal_reaches_the_caller_unchanged() {
    let Rig { wiki, db, .. } = rig().await;
    db.fail(
        "CreateWikiPage",
        Code::InvalidArgument,
        "team_id is not one of Scope.team_ids",
    );

    let refused = wiki
        .create_wiki_page(create(&[], "k1"))
        .await
        .expect_err("wiki-db refused");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "team_id is not one of Scope.team_ids");
}
