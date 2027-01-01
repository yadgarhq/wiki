//! W10: `ReadWikiPage` by anchor (plans/the-wiki-module.md, W10; ADR-1679:
//! "read_wiki_page accepts an anchor and returns that section").
//!
//! The section is cut by wiki-db (`GetWikiPageSection`, W9); `wiki` routes the
//! read there and refuses an anchor with a non-zero version before any
//! upstream call (wikiapi.proto `ReadWikiPageRequest.anchor`).

mod support;

use support::fake_db::{rig, Rig};
use support::req::{read_at, scope};
use tonic::Code;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

const ID: &str = "yadgar:wiki:0193-the-page";

/// W10 criterion 9, first half: `ReadWikiPage(id, anchor "b")` sends
/// `GetWikiPageSection(id, "b")` and sets the response's `section`.
#[tokio::test]
async fn an_anchor_reads_that_section_through_wiki_db() {
    let Rig { wiki, db, stub } = rig().await;
    db.seed(ID, 4, "## B\ny\n", &["yadgar:tag:t1"]);

    let answer = wiki
        .read_wiki_page(read_at(ID, 0, "b"))
        .await
        .expect("a section read")
        .into_inner();

    assert_eq!(db.rpcs(), ["GetWikiPageSection"], "no page read");
    let sent = &db.sections()[0];
    assert_eq!((sent.id.as_str(), sent.anchor.as_str()), (ID, "b"));
    assert_eq!(sent.scope, scope());
    let section = answer.section.expect("the section is set");
    assert_eq!(section.id, ID);
    assert_eq!(section.anchor, "b");
    assert_eq!(section.version, 4);
    assert_eq!(section.content, "## B\ny\n");
    assert!(answer.page.is_none(), "a section read carries no page");
    assert!(stub.calls().is_empty(), "a section carries no tags to name");
}

/// W10 criterion 9, second half: an anchor with a non-zero version is
/// `INVALID_ARGUMENT`, and `DbStub` receives no call.
#[tokio::test]
async fn an_anchor_with_a_version_is_refused_before_any_call() {
    let Rig { wiki, db, stub } = rig().await;
    db.seed(ID, 4, "## B\ny\n", &[]);

    let refused = wiki
        .read_wiki_page(read_at(ID, 3, "b"))
        .await
        .expect_err("anchor and version together");

    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(refused.message().contains("anchor"), "{refused:?}");
    assert_eq!(db.calls(), 0, "wiki-db was called: {:?}", db.rpcs());
    assert!(stub.calls().is_empty());
}

/// wiki-db's refusal of a section read (an unknown anchor is `NOT_FOUND`,
/// W9) reaches the caller unchanged.
#[tokio::test]
async fn a_section_refusal_passes_through() {
    let Rig { wiki, db, .. } = rig().await;
    db.fail("GetWikiPageSection", Code::NotFound, "no such section");

    let refused = wiki
        .read_wiki_page(read_at(ID, 0, "zz"))
        .await
        .expect_err("passed through");

    assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
    assert_eq!(refused.message(), "no such section");
}

/// With no anchor, the read is W5's: `GetWikiPage`, no section.
#[tokio::test]
async fn no_anchor_reads_the_page_as_before() {
    let Rig { wiki, db, .. } = rig().await;
    db.seed(ID, 4, "## B\ny\n", &[]);

    let answer = wiki
        .read_wiki_page(read_at(ID, 0, ""))
        .await
        .expect("a page read")
        .into_inner();

    assert_eq!(db.rpcs(), ["GetWikiPage"]);
    assert!(answer.section.is_none());
    assert!(answer.page.is_some());
}
