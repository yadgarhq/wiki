//! `SubmitWikiPage`: the producer half of the queued create (queue QU11;
//! plans/the-queue-module.md, § QU11).
//!
//! The REAL handler runs over a fake `queue`, a fake wiki-db that keeps D9
//! and the D51 `TagStub`, all on loopback. The caller gate is driven through
//! the `submit_wiki_page_as(caller, req)` seam with the name a handshake would
//! have produced.

mod support;

use prost::Message;
use support::fake_queue::{producer, FakeQueue, Producer};
use tonic::{Code, Request};
use yadgar_secret_scan::fixtures;
use yadgar_wiki::pb::yadgar::common::v1 as common;
use yadgar_wiki::pb::yadgar::queue::v1::WriteTarget;
use yadgar_wiki::pb::yadgar::queueapi::v1 as queueapi;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::service::{create_fingerprint, Wiki, GATEWAY_CALLER, WRITE_CALLER};

const GW: Option<&str> = Some(GATEWAY_CALLER);

fn scope() -> Option<common::Scope> {
    Some(common::Scope {
        user_id: "yadgar:user:0193-the-caller".into(),
        project_id: "yadgar:project:0193-the-project".into(),
        team_ids: vec!["yadgar:team:t1".into()],
        instance_id: "inst-1".into(),
        request_id: "req-submit".into(),
        ..Default::default()
    })
}

fn request(key: &str, title: &str, content: &str) -> api::SubmitWikiPageRequest {
    api::SubmitWikiPageRequest {
        idempotency: Some(common::Idempotency { key: key.into() }),
        scope: scope(),
        name: "runbook".into(),
        title: title.into(),
        content: content.into(),
        tags: vec!["decision".into()],
        ..Default::default()
    }
}

async fn submit(
    wiki: &Wiki,
    caller: Option<&str>,
    req: api::SubmitWikiPageRequest,
) -> Result<api::SubmitWikiPageResponse, tonic::Status> {
    wiki.submit_wiki_page_as(caller, Request::new(req))
        .await
        .map(tonic::Response::into_inner)
}

/// The request as `CreateWikiPage` receives it: the twin message's bytes.
fn as_create(req: &api::SubmitWikiPageRequest) -> api::CreateWikiPageRequest {
    api::CreateWikiPageRequest::decode(req.encode_to_vec().as_slice()).expect("twin messages")
}

// ---------------------------------------------------------------------------
// The job.

/// QU11: a valid request with key k1 enqueues target WIKI_CREATE with the
/// attested Scope, key k1, the create fingerprint, the summary, a payload
/// that decodes to the request and a seal; the answer is {k1, J, []}.
#[tokio::test]
async fn a_valid_request_enqueues_one_sealed_job_and_answers_its_id() {
    let Producer { wiki, queue, .. } = producer().await;
    let req = request("k1", "The runbook", "the body");

    let answer = submit(&wiki, GW, req.clone()).await.expect("queued");

    let sent = queue.enqueued();
    assert_eq!(sent.len(), 1, "{sent:?}");
    let job = &sent[0];
    assert_eq!(job.target, WriteTarget::WikiCreate as i32);
    assert_eq!(job.scope, scope(), "the attested Scope, unchanged");
    assert_eq!(job.idempotency.as_ref().unwrap().key, "k1");
    assert_eq!(job.request_fingerprint.len(), 32);
    assert_eq!(
        job.request_fingerprint,
        create_fingerprint(&as_create(&req)).to_vec()
    );
    assert_eq!(job.summary, "create_wiki_page: The runbook");
    let decoded = api::CreateWikiPageRequest::decode(job.payload.as_slice()).expect("it decodes");
    assert_eq!(decoded, as_create(&req), "the payload is the request");
    assert_eq!(job.seal.len(), 33, "a key id and an HMAC-SHA256");
    assert_eq!(
        answer,
        api::SubmitWikiPageResponse {
            idempotency_key: "k1".into(),
            job_id: "yadgar:write-job:1".into(),
            warnings: vec![],
        }
    );
}

/// The create fingerprint: equal for equal requests whatever their Scope
/// and key, different for a different payload, and a known answer computed
/// outside the crate (SHA-256 over the method path, 0x00, then the request
/// with `scope` and `idempotency` absent, as `fingerprint.rs` derives edit's).
#[test]
fn the_create_fingerprint_is_the_method_path_and_the_bare_request() {
    use sha2::{Digest, Sha256};
    let a = as_create(&request("k1", "T", "the body"));
    let mut other_caller = a.clone();
    other_caller.idempotency = None;
    other_caller.scope = None;
    assert_eq!(create_fingerprint(&a), create_fingerprint(&other_caller));
    let mut reordered = a.clone();
    reordered.tags = vec!["b".into(), "a".into()];
    let mut ordered = a.clone();
    ordered.tags = vec!["a".into(), "b".into()];
    assert_ne!(create_fingerprint(&ordered), create_fingerprint(&reordered));

    let mut hash = Sha256::new();
    hash.update(b"/yadgar.wikiapi.v1.WikiService/CreateWikiPage");
    hash.update([0u8]);
    hash.update(other_caller.encode_to_vec());
    let expected: [u8; 32] = hash.finalize().into();
    assert_eq!(create_fingerprint(&a), expected);
}

/// The summary keeps 120 CHARACTERS of the title, never a cut code point.
#[tokio::test]
async fn the_summary_keeps_the_first_120_characters_of_the_title() {
    let Producer { wiki, queue, .. } = producer().await;
    let title: String = "ä".repeat(200);
    submit(&wiki, GW, request("k1", &title, "body"))
        .await
        .expect("queued");
    let summary = &queue.enqueued()[0].summary;
    assert_eq!(summary, &format!("create_wiki_page: {}", "ä".repeat(120)));
}

/// QU11 (ADR-1679): content of 65,537 bytes is queued with one `LARGE_PAGE:`
/// warning, the wiki plan's text; 65,536 bytes is queued with none.
#[tokio::test]
async fn a_large_page_is_queued_with_one_warning() {
    let Producer { wiki, queue, .. } = producer().await;
    let large = submit(&wiki, GW, request("k1", "T", &"a".repeat(65_537)))
        .await
        .expect("queued");
    assert_eq!(large.warnings.len(), 1, "{large:?}");
    assert!(large.warnings[0].starts_with("LARGE_PAGE:"), "{large:?}");
    assert_eq!(large.warnings, yadgar_wiki::size::warnings(65_537));
    let edge = submit(&wiki, GW, request("k2", "T", &"a".repeat(65_536)))
        .await
        .expect("queued");
    assert!(edge.warnings.is_empty(), "{edge:?}");
    assert_eq!(queue.enqueued().len(), 2);
}

// ---------------------------------------------------------------------------
// The refusals on the call.

/// QU11 (ADR-1679's cap): content of 1,048,577 bytes is INVALID_ARGUMENT
/// and nothing is enqueued.
#[tokio::test]
async fn content_over_the_cap_is_refused_and_never_enqueued() {
    let Producer { wiki, queue, .. } = producer().await;
    let refused = submit(&wiki, GW, request("k1", "T", &"a".repeat(1_048_577)))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(queue.enqueued().is_empty());
}

/// QU11 (ADR-1702 QQ6): content the crate flags is INVALID_ARGUMENT with the
/// crate's token, and nothing is enqueued.
#[tokio::test]
async fn flagged_content_is_refused_and_never_enqueued() {
    let Producer {
        wiki, queue, db, ..
    } = producer().await;
    let refused = submit(&wiki, GW, request("k1", "T", &fixtures::flagged()))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(
        refused.message().starts_with("SECRET_DETECTED:"),
        "{refused:?}"
    );
    assert!(queue.enqueued().is_empty());
    assert_eq!(db.calls(), 0);
}

/// QU11: a request CreateWikiPage would refuse before any upstream call is
/// INVALID_ARGUMENT and is never enqueued.
#[tokio::test]
async fn a_request_refused_before_any_upstream_call_is_never_enqueued() {
    let Producer { wiki, queue, .. } = producer().await;
    let mut keyless = request("", "T", "body");
    keyless.idempotency = None;
    let empty_key = request("", "T", "body");
    let mut outside = request("k2", "T", "body");
    outside.visibility = common::Visibility::Team as i32;
    outside.team_id = "yadgar:team:not-mine".into();
    let mut no_team = request("k3", "T", "body");
    no_team.visibility = common::Visibility::Team as i32;
    let mut stray = request("k4", "T", "body");
    stray.team_id = "yadgar:team:t1".into();
    let untitled = request("k5", "", "body");
    let mut unknown = request("k6", "T", "body");
    unknown.visibility = 99;
    for (what, req) in [
        ("no key", keyless),
        ("an empty key", empty_key),
        ("a team outside the scope", outside),
        ("TEAM with no team", no_team),
        ("a team without TEAM", stray),
        ("an empty title", untitled),
        ("an unknown visibility", unknown),
    ] {
        let refused = submit(&wiki, GW, req).await.expect_err(what);
        assert_eq!(refused.code(), Code::InvalidArgument, "{what}: {refused:?}");
    }
    assert!(queue.enqueued().is_empty());
}

/// A TEAM page in one of the caller's teams is queued.
#[tokio::test]
async fn a_team_page_in_the_callers_team_is_queued() {
    let Producer { wiki, queue, .. } = producer().await;
    let mut team = request("k1", "T", "body");
    team.visibility = common::Visibility::Team as i32;
    team.team_id = "yadgar:team:t1".into();
    submit(&wiki, GW, team).await.expect("queued");
    assert_eq!(queue.enqueued().len(), 1);
}

/// QU11: SubmitWikiPage makes no tag and no wiki-db call.
#[tokio::test]
async fn a_submit_calls_neither_tag_nor_wiki_db() {
    let Producer { wiki, db, stub, .. } = producer().await;
    submit(&wiki, GW, request("k1", "T", "body"))
        .await
        .expect("queued");
    assert_eq!(db.calls(), 0);
    assert!(stub.calls().is_empty(), "{:?}", stub.calls());
}

// ---------------------------------------------------------------------------
// queue's answer.

/// QU11: RESOURCE_EXHAUSTED and INVALID_ARGUMENT pass through, code and
/// message; UNAVAILABLE and any other failure are UNAVAILABLE.
#[tokio::test]
async fn queue_refusals_pass_through_and_every_other_failure_is_unavailable() {
    for (code, expected) in [
        (Code::ResourceExhausted, Code::ResourceExhausted),
        (Code::InvalidArgument, Code::InvalidArgument),
        (Code::Unavailable, Code::Unavailable),
        (Code::Internal, Code::Unavailable),
        (Code::PermissionDenied, Code::Unavailable),
    ] {
        let Producer { wiki, queue, .. } = producer().await;
        queue.fail(code, "queue says no");
        let refused = submit(&wiki, GW, request("k1", "T", "body"))
            .await
            .expect_err("refused");
        assert_eq!(refused.code(), expected, "{code:?}: {refused:?}");
        if code == expected && code != Code::Unavailable {
            assert_eq!(refused.message(), "queue says no");
        }
    }
}

/// QU11: a cut-off is UNAVAILABLE.
#[tokio::test]
async fn a_queue_that_never_answers_is_unavailable_at_the_callers_deadline() {
    let Producer { wiki, queue, .. } = producer().await;
    queue.hold();
    let mut req = Request::new(request("k1", "T", "body"));
    req.set_timeout(std::time::Duration::from_millis(300));
    let refused = wiki
        .submit_wiki_page_as(GW, req)
        .await
        .expect_err("cut off");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
}

// ---------------------------------------------------------------------------
// The caller gate.

/// QU11: SubmitWikiPage from `write`'s certificate, or with no name, is
/// PERMISSION_DENIED, and nothing is enqueued.
#[tokio::test]
async fn submit_admits_the_gateway_only() {
    let Producer {
        wiki, queue, db, ..
    } = producer().await;
    for caller in [Some(WRITE_CALLER), None, Some("memory-caller")] {
        let refused = submit(&wiki, caller, request("k1", "T", "body"))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code(),
            Code::PermissionDenied,
            "{caller:?}: {refused:?}"
        );
    }
    assert!(queue.enqueued().is_empty());
    assert_eq!(db.calls(), 0);
}

/// The caller gate runs BEFORE the request checks: `write`'s leaf with an
/// empty key gets the gate's PERMISSION_DENIED, not the key's
/// INVALID_ARGUMENT, and nothing is enqueued.
#[tokio::test]
async fn the_caller_gate_runs_before_the_request_checks() {
    let Producer { wiki, queue, .. } = producer().await;
    let refused = submit(&wiki, Some(WRITE_CALLER), request("", "T", "body"))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert!(
        refused.message().starts_with("SubmitWikiPage admits"),
        "{refused:?}"
    );
    assert!(queue.enqueued().is_empty());
}

/// The served route reads the caller from the handshake. Over cleartext no
/// certificate names one, so a valid request through `service::routes` is
/// the gate's PERMISSION_DENIED and nothing is enqueued. A trait method that
/// passed a fixed name would queue it.
#[tokio::test]
async fn the_served_route_takes_the_caller_from_the_handshake() {
    use tokio_stream::wrappers::TcpListenerStream;
    use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_client::WikiServiceClient;
    let Producer {
        wiki, queue, db, ..
    } = producer().await;
    let (listener, addr) = support::fake_db::loopback().await;
    let served = wiki.clone();
    tokio::spawn(async move {
        let mut server = tonic::transport::Server::builder();
        let _ = yadgar_wiki::service::routes(&mut server, served)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let mut client = WikiServiceClient::new(support::fake_db::channel(addr.port()).await);
    let refused = client
        .submit_wiki_page(request("k1", "T", "body"))
        .await
        .expect_err("no caller over cleartext");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert!(refused.message().contains("names no caller"), "{refused:?}");
    assert!(queue.enqueued().is_empty());
    assert_eq!(db.calls(), 0);
}

/// A `wiki` built with no sealing key queues nothing unsealed.
#[tokio::test]
async fn with_no_sealing_key_submit_is_unavailable() {
    use support::fake_db::{channel, wiki_over, FakeDb, CEILING};
    let db = FakeDb::default();
    let stub = yadgar_tag_contract::Stub::start().await.unwrap();
    let queue = FakeQueue::default();
    let addr = support::fake_queue::serve(queue.clone()).await;
    let wiki = wiki_over(&db, &stub.endpoint())
        .await
        .with_queue(channel(addr.port()).await, CEILING);
    let refused = submit(&wiki, GW, request("k1", "T", "body"))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert!(queue.enqueued().is_empty());
}

// ---------------------------------------------------------------------------
// The twin messages.

/// QU11: SubmitWikiPageRequest and CreateWikiPageRequest carry the same
/// fields at the same numbers: each, with every field set, re-encodes to the
/// same bytes through the other.
#[test]
fn submit_and_create_requests_round_trip_byte_for_byte() {
    let submit = api::SubmitWikiPageRequest {
        idempotency: Some(common::Idempotency { key: "k1".into() }),
        scope: scope(),
        name: "n".into(),
        title: "t".into(),
        content: "c".into(),
        category: "cat".into(),
        tags: vec!["tag".into()],
        links: vec!["yadgar:memory:1".into()],
        visibility: common::Visibility::Team as i32,
        team_id: "yadgar:team:t1".into(),
    };
    let bytes = submit.encode_to_vec();
    let create = api::CreateWikiPageRequest::decode(bytes.as_slice()).unwrap();
    assert_eq!(create.encode_to_vec(), bytes);
    let back = api::SubmitWikiPageRequest::decode(create.encode_to_vec().as_slice()).unwrap();
    assert_eq!(back.encode_to_vec(), bytes);
    assert_eq!(back, submit);

    let create = api::CreateWikiPageRequest {
        idempotency: Some(common::Idempotency { key: "k2".into() }),
        scope: scope(),
        name: "n2".into(),
        title: "t2".into(),
        content: "c2".into(),
        category: "cat2".into(),
        tags: vec!["tag2".into()],
        links: vec!["yadgar:memory:2".into()],
        visibility: common::Visibility::Org as i32,
        team_id: "x".into(),
    };
    let bytes = create.encode_to_vec();
    let submit = api::SubmitWikiPageRequest::decode(bytes.as_slice()).unwrap();
    assert_eq!(submit.encode_to_vec(), bytes);
}

/// The job's payload is applied by the sink; this keeps the twin pair tied
/// to what `write` would send for it.
#[tokio::test]
async fn the_enqueued_job_applies_as_write_would_send_it() {
    let Producer {
        wiki,
        queue,
        db,
        stub: _stub,
        ..
    } = producer().await;
    submit(&wiki, GW, request("k1", "T", "body"))
        .await
        .expect("queued");
    let e = queue.enqueued()[0].clone();
    let job = queueapi::ApplyQueuedWriteRequest {
        idempotency: e.idempotency,
        scope: e.scope,
        job_id: "yadgar:write-job:1".into(),
        target: e.target,
        payload: e.payload,
        seal: e.seal,
    };
    wiki.apply_queued_write_as(Some(WRITE_CALLER), Request::new(job))
        .await
        .expect("applied");
    assert_eq!(db.rows(), 1);
}
