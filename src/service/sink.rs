//! **`WriteSinkService.ApplyQueuedWrite`: THE SINK HALF OF THE QUEUED
//! CREATE** (queue QU11; plans/the-queue-module.md, § QU11 and "The seal").
//!
//! In order:
//!
//! 1. The caller gate: `write`'s leaf alone ([`WRITE_CALLER`]), and no name
//!    is a refusal (fail closed). `PERMISSION_DENIED`, which `write` retries
//!    and counts as misconfigured, never a notice.
//! 2. The seal, over the job's `Scope`, key and RAW payload, before anything
//!    reads the payload (ADR-1703 QQ13). A seal that does not verify is
//!    `INVALID_ARGUMENT` `SEAL_INVALID:`, counted on
//!    `yadgar_wiki_seal_refused_total`, and nothing else runs. A `Wiki` built
//!    with no key answers `UNAVAILABLE`, so nothing is applied unverified.
//! 4. The payload decodes as `CreateWikiPageRequest`, else
//!    `INVALID_ARGUMENT`.
//! 5. Its `scope` and `idempotency` are REPLACED by the job's, and the
//!    `CreateWikiPage` path runs unchanged (`Wiki::create`): the checks, the
//!    scan, then `ResolveTags`, then wiki-db. Its status is the answer. On
//!    success the answer is `{}` (D48).
//!
//! **A RETRY IS A REPLAY (D9).** `write` drains at least once, so the same
//! job can arrive twice. The job's KEY, not its id, reaches tag and wiki-db,
//! so the second apply replays at wiki-db and writes nothing new. The job's
//! `Scope` carries the `request_id` of the `SubmitWikiPage` call, so every
//! apply records under it (D67).

use prost::Message;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::caller::{admit_only, WRITE_CALLER};
use super::seal::{SEAL_INVALID, SEAL_REFUSED};
use super::{observed, one, tel_scope, Wiki, SERVICE};
use crate::pb::yadgar::common::v1::Idempotency;
use crate::pb::yadgar::queue::v1::WriteTarget;
use crate::pb::yadgar::queueapi::v1 as queueapi;
use crate::pb::yadgar::queueapi::v1::write_sink_service_server::WriteSinkService;
use crate::pb::yadgar::wikiapi::v1 as api;

impl Wiki {
    /// `ApplyQueuedWrite` as `caller`: the gate, the seal, the decode, then
    /// the `CreateWikiPage` path under the job's `Scope` and key.
    ///
    /// Public so `tests/sink.rs` can drive it with a chosen name. The trait
    /// method is the only path a network caller has, and it always passes
    /// the handshake's name.
    pub async fn apply_queued_write_as(
        &self,
        caller: Option<&str>,
        request: Request<queueapi::ApplyQueuedWriteRequest>,
    ) -> Result<Response<queueapi::ApplyQueuedWriteResponse>, Status> {
        let call = Call::start(
            SERVICE,
            "ApplyQueuedWrite",
            Kind::Write,
            tel_scope(request.get_ref().scope.as_ref()),
        );
        let deadline = Deadline::of(&request);
        let job = request.into_inner();
        observed(call, one, async move {
            admit_only(
                "ApplyQueuedWrite",
                WRITE_CALLER,
                "the write module only (queue QU11)",
                caller,
            )?;
            if job.target != WriteTarget::WikiCreate as i32 {
                tracing::warn!(job_target = job.target, "refused a job for another target");
                return Err(Status::invalid_argument(format!(
                    "wiki applies WIKI_CREATE jobs only, and this job's target is {}",
                    job.target
                )));
            }
            let Some(keys) = self.seal.as_ref() else {
                tracing::warn!(
                    "ApplyQueuedWrite refused: no sealing key is mounted (sealKey.secretName)"
                );
                return Err(Status::unavailable(
                    "wiki has no sealing key (sealKey.secretName), so no job can be verified",
                ));
            };
            let scope = job.scope.unwrap_or_default();
            let key = job.idempotency.map(|i| i.key).unwrap_or_default();
            if !keys.verify(&job.seal, &scope, &key, &job.payload) {
                metrics::counter!(SEAL_REFUSED).increment(1);
                tracing::warn!(
                    token = "SEAL_INVALID",
                    seal_bytes = job.seal.len(),
                    "refused a queued job whose seal does not verify"
                );
                return Err(Status::invalid_argument(SEAL_INVALID));
            }
            let mut req =
                api::CreateWikiPageRequest::decode(job.payload.as_slice()).map_err(|e| {
                    tracing::warn!(field = "payload", "a sealed job's payload does not decode");
                    Status::invalid_argument(format!(
                        "the job's payload does not decode as a CreateWikiPageRequest: {e}"
                    ))
                })?;
            req.scope = Some(scope);
            req.idempotency = Some(Idempotency { key });
            self.create(deadline, req).await?;
            Ok(queueapi::ApplyQueuedWriteResponse {})
        })
        .await
    }
}

#[tonic::async_trait]
impl WriteSinkService for Wiki {
    /// The peer's verified common name is read here, before the request is
    /// consumed, and the gate decides.
    async fn apply_queued_write(
        &self,
        request: Request<queueapi::ApplyQueuedWriteRequest>,
    ) -> Result<Response<queueapi::ApplyQueuedWriteResponse>, Status> {
        self.apply_queued_write_as(caller_common_name(&request).as_deref(), request)
            .await
    }
}
