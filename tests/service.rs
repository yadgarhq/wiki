//! The read path: `ReadWikiPage`, `BatchReadWikiPages`, `FindWikiPages` and
//! `ListWikiPageVersions` (plans/the-wiki-module.md, W5).
//!
//! The REAL handlers over the fake `wiki-db` and a scripted `tag`: a read
//! names its tag ids with one `BatchGetTags` and fails open (ADR-1800); a find
//! expands its tag names with one `ExpandTags` and fails closed (ADR-1799).

mod support;

use support::fake_db::{channel, rig, wiki_over, FakeDb, Rig, CEILING};
use support::fake_tag::FakeTag;
use support::req::{read, scope, strings};
use tonic::{Code, Request};
use yadgar_wiki::pb::yadgar::tag::v1::TagIdSet;
use yadgar_wiki::pb::yadgar::wiki::v1 as db;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;
use yadgar_wiki::service::{Wiki, TAG_NAMES_UNAVAILABLE};

const OPS: &str = "yadgar:tag:0193-ops";
const NEW_THING: &str = "yadgar:tag:0193-new-thing";
const OP: &str = "yadgar:tag:0193-op";
const DB: &str = "yadgar:tag:0193-db";

async fn over(tag: &FakeTag) -> (Wiki, FakeDb) {
    let db = FakeDb::default();
    let wiki = wiki_over(&db, &tag.serve().await).await;
    (wiki, db)
}

fn find(require_tags: &[&str], name: Option<&str>) -> Request<api::FindWikiPagesRequest> {
    Request::new(api::FindWikiPagesRequest {
        scope: scope(),
        require_tags: strings(require_tags),
        name: name.map(str::to_string),
        ..Default::default()
    })
}

fn summary(id: &str, tags: &[&str]) -> db::WikiPageSummary {
    db::WikiPageSummary {
        id: id.into(),
        version: 1,
        tags: strings(tags),
        ..Default::default()
    }
}

/// W5 (ADR-1800): a stored page with tags `[<id:ops>, <id:new-thing>]`: tag
/// receives one `BatchGetTags` with exactly those two ids, and the response
/// carries the page with those ids and `tag_rows` naming `ops` and
/// `new-thing`.
#[tokio::test]
async fn a_read_names_the_stored_ids_with_one_batch_get() {
    let tag = FakeTag::default()
        .named(OPS, "ops")
        .named(NEW_THING, "new-thing");
    let (wiki, db) = over(&tag).await;
    let id = db.seed("yadgar:wiki:p", 1, "body", &[OPS, NEW_THING]);

    let answer = wiki
        .read_wiki_page(read(&id, 0))
        .await
        .expect("a read")
        .into_inner();

    let calls = tag.batch_get_calls();
    assert_eq!(calls.len(), 1, "one BatchGetTags");
    assert_eq!(calls[0].ids, [OPS, NEW_THING]);
    assert_eq!(answer.page.expect("a page").tags, [OPS, NEW_THING]);
    let names: Vec<&str> = answer.tag_rows.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["ops", "new-thing"]);
    assert!(answer.warnings.is_empty());
}

/// W5: a read whose pages carry no tags makes no tag call.
#[tokio::test]
async fn a_read_of_an_untagged_page_makes_no_tag_call() {
    let tag = FakeTag::default();
    let (wiki, db) = over(&tag).await;
    let id = db.seed("yadgar:wiki:p", 1, "body", &[]);

    wiki.read_wiki_page(read(&id, 0)).await.expect("a read");

    assert!(tag.calls().is_empty(), "{:?}", tag.calls());
}

/// W5: `FindWikiPages` returning three summaries tagged `[<id:ops>]`,
/// `[<id:ops>, <id:db>]` and `[]`: tag receives one `BatchGetTags` with the
/// two distinct ids.
#[tokio::test]
async fn a_find_names_the_distinct_ids_of_every_summary_once() {
    let tag = FakeTag::default();
    let (wiki, db) = over(&tag).await;
    db.list_answers(vec![
        summary("yadgar:wiki:1", &[OPS]),
        summary("yadgar:wiki:2", &[OPS, DB]),
        summary("yadgar:wiki:3", &[]),
    ]);

    let answer = wiki
        .find_wiki_pages(find(&[], None))
        .await
        .expect("a find")
        .into_inner();

    assert_eq!(answer.pages.len(), 3);
    let calls = tag.batch_get_calls();
    assert_eq!(calls.len(), 1, "one BatchGetTags");
    assert_eq!(calls[0].ids, [OPS, DB]);
    assert!(
        tag.expand_calls().is_empty(),
        "no require_tags, no ExpandTags"
    );
}

/// W5 (ADR-1800, fail open): tag answering `UNAVAILABLE` to `BatchGetTags`:
/// `ReadWikiPage` and `BatchReadWikiPages` answer OK with the pages and their
/// ids, empty `tag_rows`, and `TAG_NAMES_UNAVAILABLE: UNAVAILABLE`.
#[tokio::test]
async fn a_read_fails_open_when_tag_cannot_name_the_ids() {
    let tag = FakeTag::default().fail("BatchGetTags", Code::Unavailable, "down");
    let (wiki, db) = over(&tag).await;
    let id = db.seed("yadgar:wiki:p", 1, "body", &[OPS]);
    let warning = format!("{TAG_NAMES_UNAVAILABLE}: UNAVAILABLE");

    let one = wiki
        .read_wiki_page(read(&id, 0))
        .await
        .expect("the read fails open")
        .into_inner();
    assert_eq!(one.page.expect("a page").tags, [OPS]);
    assert!(one.tag_rows.is_empty());
    assert_eq!(one.warnings, std::slice::from_ref(&warning));

    let many = wiki
        .batch_read_wiki_pages(Request::new(api::BatchReadWikiPagesRequest {
            scope: scope(),
            ids: vec![id.clone()],
        }))
        .await
        .expect("the batch read fails open")
        .into_inner();
    assert_eq!(many.pages.len(), 1);
    assert_eq!(many.pages[0].tags, [OPS]);
    assert!(many.tag_rows.is_empty());
    assert_eq!(many.warnings, [warning]);
}

/// W5 (ADR-1799, OR9 (a)): `FindWikiPages(require_tags ["Ops"], name
/// "runbook")` with tag expanding `ops` to `{<id:ops>, <id:op>}`: tag
/// receives one `ExpandTags(["Ops"])`, and DbStub receives `ListWikiPages`
/// with `require_tags [{<id:ops>, <id:op>}]` and the same `name`.
#[tokio::test]
async fn a_find_expands_its_tag_names_and_filters_on_the_id_sets() {
    let tag = FakeTag::default().expands("ops", &[OPS, OP]);
    let (wiki, db) = over(&tag).await;

    wiki.find_wiki_pages(find(&["Ops"], Some("runbook")))
        .await
        .expect("a find");

    let expands = tag.expand_calls();
    assert_eq!(expands.len(), 1, "one ExpandTags");
    assert_eq!(expands[0].tags, ["Ops"]);
    let lists = db.lists();
    assert_eq!(lists.len(), 1);
    assert_eq!(
        lists[0].require_tags,
        [TagIdSet {
            ids: strings(&[OPS, OP])
        }]
    );
    assert_eq!(lists[0].name.as_deref(), Some("runbook"));
}

/// W5 (WO19, ADR-1799): tag answering `nope` with an empty set: OK with no
/// pages, and DbStub receives no call.
#[tokio::test]
async fn an_unknown_tag_name_finds_no_pages_without_asking_wiki_db() {
    let tag = FakeTag::default().expands("ops", &[OPS]);
    let (wiki, db) = over(&tag).await;
    db.list_answers(vec![summary("yadgar:wiki:1", &[OPS])]);

    let answer = wiki
        .find_wiki_pages(find(&["ops", "nope"], None))
        .await
        .expect("an unknown name is not refused")
        .into_inner();

    assert!(answer.pages.is_empty(), "{:?}", answer.pages);
    assert_eq!(db.calls(), 0, "wiki-db must not be called");
}

/// W5 (WO19, ADR-1799: fail closed): tag answering `UNAVAILABLE` to
/// `ExpandTags`: the find answers `UNAVAILABLE` and DbStub receives no call.
#[tokio::test]
async fn a_find_fails_closed_when_tag_cannot_expand() {
    let tag = FakeTag::default().fail("ExpandTags", Code::Unavailable, "down");
    let (wiki, db) = over(&tag).await;

    let refused = wiki
        .find_wiki_pages(find(&["ops"], None))
        .await
        .expect_err("a tag filter cannot be applied without tag");

    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert_eq!(db.calls(), 0);
}

/// A find refused by tag (`INVALID_ARGUMENT`, a name outside the charset)
/// passes the refusal through, code and message.
#[tokio::test]
async fn a_tag_refusal_of_a_find_reaches_the_caller_unchanged() {
    let tag = FakeTag::default().fail("ExpandTags", Code::InvalidArgument, "tag \"a b\"");
    let (wiki, db) = over(&tag).await;

    let refused = wiki
        .find_wiki_pages(find(&["a b"], None))
        .await
        .expect_err("tag refused the name");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "tag \"a b\"");
    assert_eq!(db.calls(), 0);
}

/// W5: `ReadWikiPage(id, version 0)` reads `GetWikiPage`; `version 3` reads
/// `GetWikiPageVersion(id, 3)`.
#[tokio::test]
async fn version_zero_reads_the_head_and_any_other_reads_that_version() {
    let Rig { wiki, db, .. } = rig().await;
    let id = db.seed("yadgar:wiki:p", 5, "body", &[]);

    wiki.read_wiki_page(read(&id, 0)).await.expect("head");
    assert_eq!(db.gets().len(), 1);
    assert!(db.versions().is_empty());

    let old = wiki
        .read_wiki_page(read(&id, 3))
        .await
        .expect("version 3")
        .into_inner();
    let versions = db.versions();
    assert_eq!(versions.len(), 1);
    assert_eq!(
        (versions[0].id.as_str(), versions[0].version),
        (id.as_str(), 3)
    );
    assert_eq!(db.gets().len(), 1, "no second GetWikiPage");
    assert_eq!(old.page.and_then(|p| p.meta).map(|m| m.version), Some(3));
}

/// `ListWikiPageVersions` passes to wiki-db with the same id, size and token.
#[tokio::test]
async fn list_versions_passes_through() {
    let Rig { wiki, db, stub } = rig().await;

    wiki.list_wiki_page_versions(Request::new(api::ListWikiPageVersionsRequest {
        scope: scope(),
        id: "yadgar:wiki:p".into(),
        page_size: 7,
        page_token: "3".into(),
    }))
    .await
    .expect("a history read");

    assert_eq!(db.rpcs(), ["ListWikiPageVersions"]);
    assert!(stub.calls().is_empty());
}

/// W5: DbStub unreachable: `ReadWikiPage` answers `UNAVAILABLE`.
#[tokio::test]
async fn an_unreachable_wiki_db_answers_unavailable() {
    let tag = FakeTag::default();
    // A port that was bound and released: nothing answers on it.
    let port = {
        let (listener, addr) = support::fake_db::loopback().await;
        drop(listener);
        addr.port()
    };
    let wiki = Wiki::new(
        channel(port).await,
        CEILING,
        channel(support::fake_db::port_of(&tag.serve().await)).await,
        CEILING,
        support::fake_db::secret_scan(),
    );

    let refused = wiki
        .read_wiki_page(read("yadgar:wiki:p", 0))
        .await
        .expect_err("nothing answers");

    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
}
