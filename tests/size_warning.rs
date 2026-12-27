//! The large-page warning (ADR-1679; plans/the-wiki-module.md, W5, "Size"):
//! decided in `wiki` on the bytes that are written, the sent `content` or a
//! patch's result. The page is written either way.

mod support;

use support::fake_db::rig;
use support::req::{create_with, edit, patch};
use tonic::Request;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

const PAGE: &str = "yadgar:wiki:0190-a";

/// W5: `CreateWikiPage` with content of 65,537 bytes succeeds, and `warnings`
/// holds exactly one string, which starts `LARGE_PAGE:` and contains `65537`;
/// with 65,536 bytes, `warnings` is empty.
#[tokio::test]
async fn a_create_over_65536_bytes_is_written_with_one_warning() {
    let rig = rig().await;

    let over = rig
        .wiki
        .create_wiki_page(Request::new(create_with(&"a".repeat(65_537), &[], "k1")))
        .await
        .expect("written")
        .into_inner();
    assert_eq!(over.warnings.len(), 1, "{:?}", over.warnings);
    assert!(
        over.warnings[0].starts_with("LARGE_PAGE:"),
        "{:?}",
        over.warnings
    );
    assert!(over.warnings[0].contains("65537"), "{:?}", over.warnings);

    let at = rig
        .wiki
        .create_wiki_page(Request::new(create_with(&"a".repeat(65_536), &[], "k2")))
        .await
        .expect("written")
        .into_inner();
    assert!(at.warnings.is_empty(), "{:?}", at.warnings);
    assert_eq!(rig.db.creates().len(), 2, "both pages are written");
}

/// W5: a patch whose result is 70,000 bytes: `EditWikiPageResponse.warnings`
/// holds one `LARGE_PAGE:` string; a title-only edit of that page has none.
#[tokio::test]
async fn a_patch_result_over_65536_bytes_warns_and_a_title_edit_does_not() {
    let rig = rig().await;
    rig.db
        .seed(PAGE, 4, &format!("{}X", "a".repeat(69_990)), &[]);

    let patched = rig
        .wiki
        .edit_wiki_page(Request::new(patch(PAGE, 4, "X", "XXXXXXXXXX", 1)))
        .await
        .expect("written")
        .into_inner();
    assert_eq!(
        rig.db.updates()[0].page.as_ref().unwrap().content.len(),
        70_000
    );
    assert_eq!(patched.warnings.len(), 1, "{:?}", patched.warnings);
    assert!(patched.warnings[0].starts_with("LARGE_PAGE:"));
    assert!(patched.warnings[0].contains("70000"));

    let mut titled = edit(PAGE, 5, &["title"]);
    titled.title = "T2".into();
    titled.idempotency = support::req::key("k2");
    let titled = rig
        .wiki
        .edit_wiki_page(Request::new(titled))
        .await
        .expect("written")
        .into_inner();
    assert!(titled.warnings.is_empty(), "{:?}", titled.warnings);
}

/// A whole-content edit over 65,536 bytes warns too: the warning is on the
/// written content, whichever way it was sent.
#[tokio::test]
async fn a_whole_content_edit_over_65536_bytes_warns() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "small", &[]);
    let mut big = edit(PAGE, 4, &["content"]);
    big.content = "b".repeat(65_537);

    let answer = rig
        .wiki
        .edit_wiki_page(Request::new(big))
        .await
        .expect("written")
        .into_inner();

    assert_eq!(answer.warnings.len(), 1, "{:?}", answer.warnings);
}

/// The warning's exact text (plans/the-wiki-module.md, "Size").
#[test]
fn the_warning_text_is_the_plans() {
    assert_eq!(
        yadgar_wiki::size::warnings(65_537),
        ["LARGE_PAGE: content is 65537 bytes; pages over 65536 bytes search and edit worse; consider splitting the page"]
    );
    assert!(yadgar_wiki::size::warnings(65_536).is_empty());
    assert!(yadgar_wiki::size::warnings(0).is_empty());
}
