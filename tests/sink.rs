//! `WriteSinkService.ApplyQueuedWrite`: the sink half of the queued create
//! (queue QU11; plans/the-queue-module.md, § QU11 and "The seal").
//!
//! Most cases drive the `apply_queued_write_as(caller, req)` seam over the
//! fake wiki-db (D9 on) and the D51 `TagStub`. The decode-limit case (#1256)
//! goes through `service::routes` on a real listener, because the limit lives
//! in the codec, which a direct call skips.

mod support;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::MetricKind;
use prost::Message;
use support::fake_queue::{minted_key, producer, Producer};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request};
use yadgar_tag_contract::{Rpc, Times};
use yadgar_wiki::pb::yadgar::common::v1 as common;
use yadgar_wiki::pb::yadgar::queue::v1::WriteTarget;
use yadgar_wiki::pb::yadgar::queueapi::v1 as queueapi;
use yadgar_wiki::pb::yadgar::queueapi::v1::write_sink_service_client::WriteSinkServiceClient;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::service::seal::{SealKeys, SEAL_REFUSED};
use yadgar_wiki::service::{GATEWAY_CALLER, SINK_MAX_DECODING_MESSAGE_BYTES, WRITE_CALLER};

const W: Option<&str> = Some(WRITE_CALLER);

fn job_scope() -> common::Scope {
    common::Scope {
        user_id: "yadgar:user:0193-the-job-owner".into(),
        project_id: "yadgar:project:0193-the-project".into(),
        request_id: "req-of-the-submit".into(),
        ..Default::default()
    }
}

/// A payload whose own Scope and key DIFFER from the job's, so a test sees
/// which ones the sink applies.
fn payload(content: &str, tags: &[&str]) -> Vec<u8> {
    api::CreateWikiPageRequest {
        idempotency: Some(common::Idempotency {
            key: "the-payloads-own-key".into(),
        }),
        scope: Some(common::Scope {
            user_id: "yadgar:user:somebody-else".into(),
            ..Default::default()
        }),
        name: "runbook".into(),
        title: "The runbook".into(),
        content: content.into(),
        tags: tags.iter().map(|t| t.to_string()).collect(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// A job sealed under `keys`.
fn job(keys: &SealKeys, key: &str, payload: Vec<u8>) -> queueapi::ApplyQueuedWriteRequest {
    let scope = job_scope();
    let seal = keys.seal(&scope, key, &payload);
    queueapi::ApplyQueuedWriteRequest {
        idempotency: Some(common::Idempotency { key: key.into() }),
        scope: Some(scope),
        job_id: "yadgar:write-job:J1".into(),
        target: WriteTarget::WikiCreate as i32,
        payload,
        seal,
    }
}

fn keys_of(p: &Producer) -> SealKeys {
    SealKeys::from_parts(p.key.clone(), None).unwrap()
}

async fn apply(
    p: &Producer,
    caller: Option<&str>,
    req: queueapi::ApplyQueuedWriteRequest,
) -> Result<queueapi::ApplyQueuedWriteResponse, tonic::Status> {
    p.wiki
        .apply_queued_write_as(caller, Request::new(req))
        .await
        .map(tonic::Response::into_inner)
}

// ---------------------------------------------------------------------------
// The apply.

/// QU11: a valid sealed job from `write` runs the CreateWikiPage path with
/// the job's Scope and key in place of the payload's, and one page exists.
#[tokio::test]
async fn a_sealed_job_is_applied_with_the_jobs_scope_and_key() {
    let p = producer().await;
    let answer = apply(
        &p,
        W,
        job(&keys_of(&p), "k1", payload("the body", &["decision"])),
    )
    .await
    .expect("applied");
    assert_eq!(answer, queueapi::ApplyQueuedWriteResponse {});
    assert_eq!(p.db.rows(), 1);
    let sent = p.db.creates();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].scope, Some(job_scope()), "the job's Scope");
    assert_eq!(
        sent[0].idempotency.as_ref().unwrap().key,
        "k1",
        "the job's key"
    );
    assert_eq!(sent[0].page.as_ref().unwrap().content, "the body");
    let printed = format!("{:?}", p.stub.resolve_calls());
    assert!(
        printed.contains("wiki:k1"),
        "the job's key at tag: {printed}"
    );
    let stored = sent[0].page.clone().unwrap().tags;
    assert_eq!(stored.len(), 1);
    assert_ne!(stored[0], "decision", "an id, never the name");
}

/// QU11 (D9): the same job twice leaves one page and both answer OK.
#[tokio::test]
async fn the_same_job_twice_leaves_one_page_and_answers_ok_twice() {
    let p = producer().await;
    let req = job(&keys_of(&p), "k1", payload("the body", &["decision"]));
    apply(&p, W, req.clone()).await.expect("first");
    let mut retried = req;
    retried.job_id = "yadgar:write-job:J1-again".into();
    apply(&p, W, retried).await.expect("the replay");
    assert_eq!(p.db.rows(), 1);
    let keys: Vec<String> =
        p.db.creates()
            .iter()
            .map(|c| c.idempotency.as_ref().unwrap().key.clone())
            .collect();
    assert_eq!(
        keys,
        ["k1", "k1"],
        "both carry the job's key, never the job id"
    );
}

// ---------------------------------------------------------------------------
// The seal.

/// QU11 (ADR-1703 QQ13): a seal that does not verify is INVALID_ARGUMENT
/// `SEAL_INVALID:`, no tag or wiki-db call, and the counter rises by one for
/// each.
#[test]
fn a_seal_that_does_not_verify_is_refused_counted_and_calls_nothing() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let p = producer().await;
            let keys = keys_of(&p);
            let mut byte = job(&keys, "k1", payload("the body", &[]));
            *byte.payload.last_mut().unwrap() ^= 1;
            let mut user = job(&keys, "k1", payload("the body", &[]));
            user.scope.as_mut().unwrap().user_id = "yadgar:user:the-forger".into();
            let foreign = SealKeys::from_parts((1, minted_key()), None).unwrap();
            let other = job(&foreign, "k1", payload("the body", &[]));
            for (what, req) in [
                ("one payload byte", byte),
                ("Scope.user_id", user),
                ("another key", other),
            ] {
                let refused = apply(&p, W, req).await.expect_err(what);
                assert_eq!(refused.code(), Code::InvalidArgument, "{what}: {refused:?}");
                assert!(
                    refused.message().starts_with("SEAL_INVALID:"),
                    "{what}: {refused:?}"
                );
            }
            assert_eq!(p.db.calls(), 0);
            assert!(p.stub.calls().is_empty());
        })
    });
    let counted: Vec<DebugValue> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(k, ..)| k.kind() == MetricKind::Counter && k.key().name() == SEAL_REFUSED)
        .map(|(.., v)| v)
        .collect();
    assert_eq!(counted, vec![DebugValue::Counter(3)]);
    assert_eq!(SEAL_REFUSED, "yadgar_wiki_seal_refused_total");
}

/// QU11: a sealed payload that does not decode is INVALID_ARGUMENT and calls
/// nothing. Sealed, so the decode is what refuses it, not the seal.
#[tokio::test]
async fn a_sealed_payload_that_does_not_decode_is_refused_with_no_upstream_call() {
    let p = producer().await;
    let refused = apply(&p, W, job(&keys_of(&p), "k1", vec![0xff, 0xff, 0xff]))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(
        !refused.message().starts_with("SEAL_INVALID"),
        "{refused:?}"
    );
    assert_eq!(p.db.calls(), 0);
    assert!(p.stub.calls().is_empty());
}

/// The seal counter after `body` runs on a fresh current-thread runtime under
/// a local recorder.
fn seal_refusals_counted(body: impl FnOnce(&tokio::runtime::Runtime)) -> Vec<DebugValue> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || body(&runtime));
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(k, ..)| {
            k.kind() == MetricKind::Counter && k.key().name() == "yadgar_wiki_seal_refused_total"
        })
        .map(|(.., v)| v)
        .collect()
}

/// #1289 (optional part): a job whose `target` is not `WIKI_CREATE` is
/// INVALID_ARGUMENT before the seal verify, and calls nothing. The seal does
/// not cover `target`, so with one Secret reused for memory and wiki a
/// misrouted job would verify. A wrong target with a BAD seal is the target's
/// refusal and the seal counter stays at zero: the check is before the verify.
#[test]
fn a_job_for_another_target_is_refused_before_the_seal_verify() {
    let counted = seal_refusals_counted(|runtime| {
        runtime.block_on(async {
            let p = producer().await;
            let keys = keys_of(&p);
            for target in [WriteTarget::MemoryCreate, WriteTarget::Unspecified] {
                let mut sealed = job(&keys, "k1", payload("the body", &[]));
                sealed.target = target as i32;
                let mut forged = sealed.clone();
                *forged.seal.last_mut().unwrap() ^= 1;
                for (what, req) in [("a valid seal", sealed), ("a bad seal", forged)] {
                    let refused = apply(&p, W, req).await.expect_err(what);
                    assert_eq!(
                        refused.code(),
                        Code::InvalidArgument,
                        "{target:?}, {what}: {refused:?}"
                    );
                    assert!(
                        refused.message().contains("WIKI_CREATE"),
                        "{target:?}, {what}: {refused:?}"
                    );
                }
            }
            assert_eq!(p.db.calls(), 0);
            assert!(p.stub.calls().is_empty());
        })
    });
    assert!(counted.is_empty(), "the seal was verified: {counted:?}");
}

/// ADR-1703 QQ13: the seal is verified BEFORE the payload is decoded. A job
/// whose payload does not decode AND whose seal does not verify is
/// `SEAL_INVALID:` and counted once, never the decode's refusal.
#[test]
fn the_seal_is_verified_before_the_payload_is_decoded() {
    let counted = seal_refusals_counted(|runtime| {
        runtime.block_on(async {
            let p = producer().await;
            let foreign = SealKeys::from_parts((1, minted_key()), None).unwrap();
            let refused = apply(&p, W, job(&foreign, "k1", vec![0xff, 0xff, 0xff]))
                .await
                .expect_err("refused");
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
            assert!(
                refused
                    .message()
                    .starts_with("SEAL_INVALID: job seal does not verify"),
                "{refused:?}"
            );
            assert_eq!(p.db.calls(), 0);
            assert!(p.stub.calls().is_empty());
        })
    });
    assert_eq!(counted, vec![DebugValue::Counter(1)]);
}

/// The caller gate runs BEFORE the seal. A foreign leaf with a bad seal is
/// PERMISSION_DENIED and the seal counter does not rise; the control, the
/// same bad job from `write`, is `SEAL_INVALID:` and counts one. So the
/// counter ends at exactly 1, which also proves the recorder captured it.
#[test]
fn the_caller_gate_runs_before_the_seal() {
    let counted = seal_refusals_counted(|runtime| {
        runtime.block_on(async {
            let p = producer().await;
            let foreign = SealKeys::from_parts((1, minted_key()), None).unwrap();
            let bad = job(&foreign, "k1", payload("the body", &[]));
            let refused = apply(&p, Some(GATEWAY_CALLER), bad.clone())
                .await
                .expect_err("the gateway's leaf");
            assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
            assert!(
                refused.message().starts_with("ApplyQueuedWrite admits"),
                "{refused:?}"
            );
            let control = apply(&p, W, bad).await.expect_err("the control");
            assert_eq!(control.code(), Code::InvalidArgument, "{control:?}");
            assert!(
                control.message().starts_with("SEAL_INVALID:"),
                "{control:?}"
            );
            assert_eq!(p.db.calls(), 0);
        })
    });
    assert_eq!(counted, vec![DebugValue::Counter(1)]);
}

/// The sink path is the CreateWikiPage path: while tag answers UNAVAILABLE,
/// the apply is UNAVAILABLE and wiki-db is not called.
#[tokio::test]
async fn tag_unavailable_is_unavailable_with_no_wiki_db_call() {
    let p = producer().await;
    p.stub.fail(
        Rpc::ResolveTags,
        Code::Unavailable,
        "tag is down",
        Times::Always,
    );
    let refused = apply(&p, W, job(&keys_of(&p), "k1", payload("body", &["x"])))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert_eq!(p.db.calls(), 0);
}

/// A `wiki` built with no sealing key applies nothing: the drain retries
/// UNAVAILABLE.
#[tokio::test]
async fn with_no_sealing_key_the_apply_is_unavailable() {
    let db = support::fake_db::FakeDb::default();
    let stub = yadgar_tag_contract::Stub::start().await.unwrap();
    let wiki = support::fake_db::wiki_over(&db, &stub.endpoint()).await;
    let keys = SealKeys::from_parts((1, minted_key()), None).unwrap();
    let refused = wiki
        .apply_queued_write_as(W, Request::new(job(&keys, "k1", payload("b", &[]))))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert_eq!(db.calls(), 0);
}

// ---------------------------------------------------------------------------
// The caller gate.

/// QU11: ApplyQueuedWrite from the gateway's certificate, or with no name, is
/// PERMISSION_DENIED with no upstream call.
#[tokio::test]
async fn apply_admits_write_only() {
    let p = producer().await;
    for caller in [Some(GATEWAY_CALLER), None, Some("memory-caller")] {
        let refused = apply(&p, caller, job(&keys_of(&p), "k1", payload("b", &[])))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code(),
            Code::PermissionDenied,
            "{caller:?}: {refused:?}"
        );
    }
    assert_eq!(p.db.calls(), 0);
    assert!(p.stub.calls().is_empty());
}

// ---------------------------------------------------------------------------
// Over the wire: the routes the pod serves.

/// #1256: a job whose payload is at queue-db's bound, 4,194,304 bytes, is
/// DECODED by the routes the pod serves. At tonic's default limit it would
/// answer OUT_OF_RANGE before the handler. Over cleartext no certificate
/// names a caller, so the handler's answer is the gate's PERMISSION_DENIED:
/// reaching the gate is the proof the codec admitted the request.
#[tokio::test]
async fn a_job_at_the_payload_bound_is_decoded_by_the_served_routes() {
    let p = producer().await;
    let keys = keys_of(&p);
    let envelope = payload("", &[]).len();
    let mut pad = 4_194_304 - envelope - 4;
    let mut body = payload(&"a".repeat(pad), &[]);
    pad -= body.len() - 4_194_304;
    body = payload(&"a".repeat(pad), &[]);
    assert_eq!(body.len(), 4_194_304, "the payload is at the bound");
    let req = job(&keys, "k1", body);
    assert!(req.encoded_len() > 4 * 1024 * 1024, "above tonic's default");
    assert!(req.encoded_len() <= SINK_MAX_DECODING_MESSAGE_BYTES);

    let (listener, addr) = support::fake_db::loopback().await;
    let wiki = p.wiki.clone();
    tokio::spawn(async move {
        let mut server = Server::builder();
        let _ = yadgar_wiki::service::routes(&mut server, wiki)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let channel = support::fake_db::channel(addr.port()).await;
    let mut client = WriteSinkServiceClient::new(channel).max_encoding_message_size(usize::MAX);
    let refused = client
        .apply_queued_write(req)
        .await
        .expect_err("no caller over cleartext");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert_eq!(p.db.calls(), 0);
}
