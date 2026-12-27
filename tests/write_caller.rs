//! **`write-caller` IS REFUSED ON EVERY `WikiService` VERB** (yaadgaar #1289;
//! option (a), taken under ADR-1804).
//!
//! `write` reaches this port for `WriteSinkService.ApplyQueuedWrite`, and
//! `service::routes` serves `WikiService` on the same port. Without this gate
//! a `write` pod could call `CreateWikiPage`, `EditWikiPage` or
//! `RemoveWikiPage` with any `Scope`, and the seal would never run.
//!
//! Every case stands up the REAL routes on a TLS listener (`support::tls`),
//! so the caller's name reaches the gate from a verified handshake, through
//! the trait method a network caller reaches. Each request is VALID, so a
//! gate placed after an upstream call would let that call reach the fake
//! wiki-db or the tag stub, and the `no upstream call` assertion fails.
//!
//! The other side of the gate: a `gateway-caller` leaf and a connection with
//! no name (`clientAuth: off`) still pass, on one write verb and one read
//! verb.

mod support;

use support::fake_db::{rig, Rig};
use support::req;
use support::tls::{pki, serve_tls, Leaf, Pki, TempPem, SERVED_NAME};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::Code;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_client::WikiServiceClient;
use yadgar_wiki::service::{GATEWAY_CALLER, WRITE_CALLER};

/// The id every case seeds, at version 1.
const ID: &str = "yadgar:wiki-page:0193-the-page";

/// A client of the routes on `port`, presenting `leaf` (none: no
/// certificate).
async fn client(port: u16, p: &Pki, leaf: Option<&Leaf>) -> WikiServiceClient<Channel> {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(&p.ca_pem))
        .domain_name(SERVED_NAME);
    if let Some(leaf) = leaf {
        tls = tls.identity(Identity::from_pem(&leaf.cert_pem, &leaf.key_pem));
    }
    let channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .expect("a TLS connection");
    WikiServiceClient::new(channel)
}

/// A seeded rig, its routes on a `required` listener, and a client that
/// presents a leaf named `cn`.
async fn as_leaf(cn: &str) -> (Rig, WikiServiceClient<Channel>, Pki, [TempPem; 3]) {
    let r = rig().await;
    r.db.seed(ID, 1, "the body", &[]);
    let p = pki();
    let (port, pems) = serve_tls(r.wiki.clone(), &p, "required").await;
    let c = client(port, &p, Some(&p.leaf(cn))).await;
    (r, c, p, pems)
}

/// The refusal every write-caller case expects: PERMISSION_DENIED naming
/// `write-caller`, and NO call to wiki-db or to tag.
fn assert_refused<T: std::fmt::Debug>(r: &Rig, verb: &str, answer: Result<T, tonic::Status>) {
    let refused = answer.expect_err(verb);
    assert_eq!(
        refused.code(),
        Code::PermissionDenied,
        "{verb}: {refused:?}"
    );
    assert!(
        refused.message().contains("write-caller"),
        "{verb}: {refused:?}"
    );
    assert_eq!(
        r.db.calls(),
        0,
        "{verb}: wiki-db was called: {:?}",
        r.db.rpcs()
    );
    assert!(
        r.stub.calls().is_empty(),
        "{verb}: tag was called: {:?}",
        r.stub.calls()
    );
}

// ---------------------------------------------------------------------------
// write-caller: refused on every verb, before any upstream call.

#[tokio::test]
async fn write_caller_is_refused_on_create_wiki_page() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .create_wiki_page(req::create_with("the body", &["decision"], "k1"))
        .await;
    assert_refused(&r, "CreateWikiPage", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_read_wiki_page() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c.read_wiki_page(req::read(ID, 0)).await;
    assert_refused(&r, "ReadWikiPage", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_batch_read_wiki_pages() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .batch_read_wiki_pages(api::BatchReadWikiPagesRequest {
            scope: req::scope(),
            ids: vec![ID.into()],
        })
        .await;
    assert_refused(&r, "BatchReadWikiPages", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_find_wiki_pages() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .find_wiki_pages(api::FindWikiPagesRequest {
            scope: req::scope(),
            page_size: 10,
            // A tag filter, so a refusal placed after the ExpandTags hop
            // would let that hop reach tag and fail this case.
            require_tags: req::strings(&["decision"]),
            ..Default::default()
        })
        .await;
    assert_refused(&r, "FindWikiPages", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_list_wiki_page_versions() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .list_wiki_page_versions(api::ListWikiPageVersionsRequest {
            scope: req::scope(),
            id: ID.into(),
            page_size: 10,
            ..Default::default()
        })
        .await;
    assert_refused(&r, "ListWikiPageVersions", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_edit_wiki_page() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .edit_wiki_page(api::EditWikiPageRequest {
            title: "A new title".into(),
            tags: req::strings(&["decision"]),
            ..req::edit(ID, 1, &["title", "tags"])
        })
        .await;
    assert_refused(&r, "EditWikiPage", answer);
}

#[tokio::test]
async fn write_caller_is_refused_on_remove_wiki_page() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c.remove_wiki_page(req::remove(ID, 1, "k1")).await;
    assert_refused(&r, "RemoveWikiPage", answer);
}

/// `SubmitWikiPage` was already gateway-only (queue QU11): write-caller is
/// refused there too, so no `WikiService` verb admits it.
#[tokio::test]
async fn write_caller_is_refused_on_submit_wiki_page() {
    let (r, mut c, ..) = as_leaf(WRITE_CALLER).await;
    let answer = c
        .submit_wiki_page(api::SubmitWikiPageRequest {
            idempotency: req::key("k1"),
            scope: req::scope(),
            title: "The runbook".into(),
            content: "the body".into(),
            ..Default::default()
        })
        .await;
    assert_refused(&r, "SubmitWikiPage", answer);
}

// ---------------------------------------------------------------------------
// Every other caller passes, as before: the gateway's leaf, and no name.

/// The gateway's leaf creates a page and reads it: both calls reach wiki-db.
#[tokio::test]
async fn the_gateway_leaf_still_creates_and_reads() {
    let (r, mut c, ..) = as_leaf(GATEWAY_CALLER).await;
    c.create_wiki_page(req::create_with("the body", &[], "k1"))
        .await
        .expect("the gateway creates");
    assert!(r.db.rpcs().contains(&"CreateWikiPage"), "{:?}", r.db.rpcs());
    let page = c
        .read_wiki_page(req::read(ID, 0))
        .await
        .expect("the gateway reads")
        .into_inner()
        .page
        .expect("the seeded page");
    assert_eq!(page.content, "the body");
}

/// `clientAuth: off`: no certificate, so no name, and no refusal. A create
/// and a read reach wiki-db.
#[tokio::test]
async fn a_connection_with_no_name_still_creates_and_reads() {
    let r = rig().await;
    r.db.seed(ID, 1, "the body", &[]);
    let p = pki();
    let (port, _pems) = serve_tls(r.wiki.clone(), &p, "off").await;
    let mut c = client(port, &p, None).await;
    c.create_wiki_page(req::create_with("the body", &[], "k1"))
        .await
        .expect("no name creates");
    assert!(r.db.rpcs().contains(&"CreateWikiPage"), "{:?}", r.db.rpcs());
    let page = c
        .read_wiki_page(req::read(ID, 0))
        .await
        .expect("no name reads")
        .into_inner()
        .page
        .expect("the seeded page");
    assert_eq!(page.content, "the body");
}
