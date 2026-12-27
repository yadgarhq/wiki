//! The caller's deadline bounds every hop (ADR-1019; plans/the-wiki-module.md,
//! W5, "Request bounds"). The chart half of the same criterion (both
//! ceilings schema-`required`, 14..=59, defaults 14 and 15) is held by
//! `tests/chart_request_timeout.rs`.

mod support;

use std::time::{Duration, Instant};

use support::fake_db::{wiki_over, FakeDb};
use support::fake_tag::FakeTag;
use support::req::{create, edit, strings};
use tonic::{Code, Request};
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;

/// W5: an incoming `CreateWikiPage` whose `grpc-timeout` is 2 s and a tag
/// that answers after 5 s: `DEADLINE_EXCEEDED` within 3 s, and DbStub
/// receives no call. The tag call takes the lesser of its 14 s ceiling and
/// the caller's 2 s.
#[tokio::test]
async fn the_callers_deadline_bounds_the_tag_call() {
    let tag = FakeTag::default().delay(Duration::from_secs(5));
    let db = FakeDb::default();
    let wiki = wiki_over(&db, &tag.serve().await).await;
    let mut request = create(&["ops"], "k1");
    request.set_timeout(Duration::from_secs(2));

    let started = Instant::now();
    let refused = wiki
        .create_wiki_page(request)
        .await
        .expect_err("the caller's deadline cuts the tag call");

    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "answered after {:?}",
        started.elapsed()
    );
    assert_eq!(db.calls(), 0, "wiki-db must not be called");
}

/// A tags edit shares the one deadline across the tag call and the wiki-db
/// calls after it: a slow tag leaves the lookup nothing, and it is not sent.
#[tokio::test]
async fn a_tags_edit_shares_the_one_deadline() {
    let tag = FakeTag::default().delay(Duration::from_secs(5));
    let db = FakeDb::default();
    let wiki = wiki_over(&db, &tag.serve().await).await;
    let mut body = edit("yadgar:wiki:p", 1, &["tags"]);
    body.tags = strings(&["ops"]);
    let mut request = Request::new(body);
    request.set_timeout(Duration::from_secs(2));

    let refused = wiki.edit_wiki_page(request).await.expect_err("cut");

    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
    assert_eq!(db.calls(), 0);
}
