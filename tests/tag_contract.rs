//! The D51 contract test (tag S7, plans/the-wiki-module.md W5): wiki does not
//! ship without it.
//!
//! `assert_unknown_tag_proposed` writes a page through wiki's OWN write path
//! with a fresh unknown tag, then asserts that `ResolveTags` received that tag
//! as a writing call with a key starting `wiki:`, that the write's response
//! carries it as PROPOSED with the id the stub answered, and (ADR-1796) that
//! `read_back`, through wiki's OWN `ReadWikiPage`, returns exactly the ids the
//! stub answered and no submitted string.

mod support;

use support::fake_db::{wiki_over, FakeDb};
use support::req::{create_with, edit, read};
use tonic::Request;
use yadgar_tag_contract::{assert_unknown_tag_proposed, Resolved, Target};
use yadgar_wiki::pb::yadgar::tag::v1::ResolvedTag;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;
use yadgar_wiki::service::Wiki;

fn resolved(tags: &[ResolvedTag]) -> Vec<Resolved> {
    tags.iter()
        .map(|t| Resolved::from_message(t).expect("a ResolvedTag decodes"))
        .collect()
}

/// The page's stored tag ids, read through `ReadWikiPage`.
async fn read_back(wiki: Wiki, id: String) -> Result<Vec<String>, tonic::Status> {
    let answer = wiki.read_wiki_page(read(&id, 0)).await?.into_inner();
    Ok(answer.page.map(|p| p.tags).unwrap_or_default())
}

/// W5: `assert_unknown_tag_proposed("wiki", create, read_back)` passes.
#[tokio::test]
async fn a_create_meets_the_d51_contract() {
    let db = FakeDb::default();
    assert_unknown_tag_proposed(
        "wiki",
        |target: Target| {
            let db = db.clone();
            async move {
                let wiki = wiki_over(&db, &target.endpoint).await;
                let answer = wiki
                    .create_wiki_page(Request::new(create_with("the body", &[&target.tag], "k1")))
                    .await?
                    .into_inner();
                let id = answer.meta.map(|m| m.id).unwrap_or_default();
                Ok::<_, tonic::Status>(((wiki, id), resolved(&answer.tags)))
            }
        },
        |(wiki, id): (Wiki, String)| read_back(wiki, id),
    )
    .await;
}

/// W5: the same helper over `EditWikiPage` with mask `["tags"]` passes.
#[tokio::test]
async fn a_tags_edit_meets_the_d51_contract() {
    let db = FakeDb::default();
    let id = db.seed("yadgar:wiki:0190-a", 1, "body", &[]);
    assert_unknown_tag_proposed(
        "wiki",
        |target: Target| {
            let db = db.clone();
            let id = id.clone();
            async move {
                let wiki = wiki_over(&db, &target.endpoint).await;
                let mut request = edit(&id, 1, &["tags"]);
                request.tags = vec![target.tag.clone()];
                let answer = wiki
                    .edit_wiki_page(Request::new(request))
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(((wiki, id), resolved(&answer.tags)))
            }
        },
        |(wiki, id): (Wiki, String)| read_back(wiki, id),
    )
    .await;
}
