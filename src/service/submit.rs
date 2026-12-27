//! **`SubmitWikiPage`: THE PRODUCER HALF OF THE QUEUED CREATE** (queue QU11;
//! ADR-1701 QQ3; plans/the-queue-module.md, § QU11).
//!
//! In order, each step before any upstream call but the last:
//!
//! 1. The caller gate: the gateway's leaf alone ([`GATEWAY_CALLER`]). It is
//!    the one caller that attests a `Scope`; `write` is refused here.
//! 2. The request is read as the `CreateWikiPageRequest` it is a twin of
//!    (same fields, same numbers). Those bytes are the job's payload.
//! 3. `CreateWikiPage`'s request-only refusals (`checks`: the key, the field
//!    bounds, content over 1,048,576 bytes included, ADR-1679), then the
//!    visibility and the team rule wiki-db would refuse
//!    (wiki-db `src/write/validate.rs`), so a queued job does not carry them
//!    to a notice. A failure is `INVALID_ARGUMENT` and nothing is queued.
//! 4. The shared secret scan (ADR-1702 QQ6) over the fields `CreateWikiPage`
//!    scans. A refused write never reaches queue-db.
//! 5. The large-page warning (ADR-1679), decided on the content sent.
//! 6. The seal (ADR-1703 QQ13, `seal`), then `EnqueueWrite` bounded by the
//!    caller's deadline and `queue.requestTimeoutSeconds`. `OK` answers
//!    `{idempotency_key, job_id, warnings}`. `RESOURCE_EXHAUSTED` and
//!    `INVALID_ARGUMENT` pass through, code and message. Every other failure,
//!    a cut-off included, is `UNAVAILABLE`: nothing was accepted.
//!
//! No `tag` and no wiki-db call is made. A log line names a field, a code or
//! a token, never content, a key or a seal (#1247).

use std::future::Future;
use std::time::Duration;

use prost::Message;
use sha2::{Digest, Sha256};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::caller::{admit_only, GATEWAY_CALLER};
use super::checks::{check_create, create_fields, write_key};
use super::seal::SealKeys;
use super::{observed, one, tel_scope, Bound, Hop, Wiki, SERVICE};
use crate::pb::yadgar::common::v1::{Scope, Visibility};
use crate::pb::yadgar::queue::v1::WriteTarget;
use crate::pb::yadgar::queueapi::v1 as queueapi;
use crate::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;
use crate::pb::yadgar::wikiapi::v1 as api;
use crate::size;

/// The prefix of a job's summary: what a notice says was attempted.
pub const SUMMARY_PREFIX: &str = "create_wiki_page: ";

/// How many characters of `title` a summary keeps (the plan, § QU11).
/// Characters, not bytes: a byte cut would split a code point.
pub const SUMMARY_CHARS: usize = 120; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — the plan's summary length; 18 + 120 x 4 bytes fits queue-db's 512.

/// The method path `CreateWikiPage` is served at: the first part of the
/// create fingerprint.
const CREATE_WIKI_PAGE: &str = "/yadgar.wikiapi.v1.WikiService/CreateWikiPage";

/// The summary a notice shows for a page titled `title`.
pub fn summary(title: &str) -> String {
    let head: String = title.chars().take(SUMMARY_CHARS).collect();
    format!("{SUMMARY_PREFIX}{head}")
}

/// The request fingerprint of a create (D9; `EnqueueWriteRequest.
/// request_fingerprint`, 32 bytes): SHA-256 over the method path
/// `CreateWikiPage` is served at, one 0x00 byte, then the prost encoding of
/// the request with `scope` and `idempotency` absent. The same derivation
/// `crate::fingerprint` states for an edit and a remove.
///
/// `CreateWikiPage` itself sends no fingerprint: wiki-db keeps a create's D9
/// claim. `queue-db` compares this only with another fingerprint `wiki`
/// computed, so it is `wiki`'s own derivation, and a changed one refuses
/// only the retries pending across a deploy.
pub fn create_fingerprint(req: &api::CreateWikiPageRequest) -> [u8; 32] {
    let bare = api::CreateWikiPageRequest {
        scope: None,
        idempotency: None,
        ..req.clone()
    };
    let mut hash = Sha256::new();
    hash.update(CREATE_WIKI_PAGE.as_bytes());
    hash.update([0u8]);
    hash.update(bare.encode_to_vec());
    hash.finalize().into()
}

/// The visibility and the team rule wiki-db refuses at create
/// (`src/write/validate.rs`): a known visibility; TEAM with a team the caller
/// is in; no team otherwise. An explicit PROJECT with no project is stored by
/// wiki-db, so it is not refused here.
fn check_visibility(scope: Option<&Scope>, req: &api::CreateWikiPageRequest) -> Result<(), Status> {
    let visibility = Visibility::try_from(req.visibility).map_err(|_| {
        Status::invalid_argument(format!("visibility {} is not a Visibility", req.visibility))
    })?;
    let team_ids = scope.map_or(&[][..], |s| s.team_ids.as_slice());
    match visibility {
        Visibility::Team if req.team_id.is_empty() => Err(Status::invalid_argument(
            "team_id is required when visibility is TEAM",
        )),
        Visibility::Team if !team_ids.contains(&req.team_id) => Err(Status::invalid_argument(
            format!("team_id {} is not one of the caller's teams", req.team_id),
        )),
        Visibility::Team => Ok(()),
        _ if !req.team_id.is_empty() => Err(Status::invalid_argument(format!(
            "team_id must be empty unless visibility is TEAM; it is {} with visibility {}",
            req.team_id,
            visibility.as_str_name()
        ))),
        _ => Ok(()),
    }
}

/// `queue`'s answer as `SubmitWikiPage` returns it: `RESOURCE_EXHAUSTED` and
/// `INVALID_ARGUMENT` unchanged, everything else `UNAVAILABLE`.
fn enqueue_failed(status: Status) -> Status {
    match status.code() {
        tonic::Code::ResourceExhausted | tonic::Code::InvalidArgument => status,
        code => {
            tracing::warn!(?code, "EnqueueWrite failed; nothing was queued");
            Status::unavailable(format!(
                "the write was not queued: queue answered {code:?}; retry with the same key"
            ))
        }
    }
}

impl Wiki {
    /// The same `wiki`, enqueueing through a `queue` channel dialled with
    /// `ceiling` (queue QU11).
    #[must_use]
    pub fn with_queue(mut self, queue: Channel, ceiling: Duration) -> Self {
        self.queue = Some((QueueServiceClient::new(queue), ceiling));
        self
    }

    /// The same `wiki`, sealing and verifying with `keys` (ADR-1703 QQ13).
    #[must_use]
    pub fn with_seal_keys(mut self, keys: SealKeys) -> Self {
        self.seal = Some(std::sync::Arc::new(keys));
        self
    }

    /// Send one request to `queue`.
    async fn queue<Q, R, F, Fut>(
        &self,
        deadline: Deadline,
        rpc: &'static str,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(QueueServiceClient<Channel>, Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let Some((client, ceiling)) = self.queue.clone() else {
            return Err(Status::unavailable(
                "wiki has no queue hop configured, so nothing can be queued",
            ));
        };
        let bound = Bound {
            hop: Hop::Queue,
            ceiling,
            deadline,
        };
        bound.send(rpc, client, request, send).await
    }

    /// `SubmitWikiPage` as `caller`: the gate, the checks, the scan, the
    /// seal, then `EnqueueWrite`.
    ///
    /// Public so `tests/submit.rs` can drive it with a chosen name. The trait
    /// method is the only path a network caller has, and it always passes
    /// the handshake's name.
    pub async fn submit_wiki_page_as(
        &self,
        caller: Option<&str>,
        request: Request<api::SubmitWikiPageRequest>,
    ) -> Result<Response<api::SubmitWikiPageResponse>, Status> {
        let call = Call::start(
            SERVICE,
            "SubmitWikiPage",
            Kind::Write,
            tel_scope(request.get_ref().scope.as_ref()),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        observed(call, one, async move {
            admit_only(
                "SubmitWikiPage",
                GATEWAY_CALLER,
                "the gateway only (queue QU11)",
                caller,
            )?;
            let payload = req.encode_to_vec();
            let create = api::CreateWikiPageRequest::decode(payload.as_slice())
                .map_err(|e| Status::internal(format!("the twin request did not decode: {e}")))?;
            let key = write_key(create.idempotency.as_ref())?.to_string();
            check_create(&create)?;
            check_visibility(create.scope.as_ref(), &create)?;
            self.scan.check(deadline, create_fields(&create)).await?;
            let Some(keys) = self.seal.as_ref() else {
                tracing::warn!(
                    "SubmitWikiPage refused: no sealing key is mounted (sealKey.secretName)"
                );
                return Err(Status::unavailable(
                    "wiki has no sealing key (sealKey.secretName), so nothing can be queued",
                ));
            };
            let warnings = size::warnings(create.content.len());
            let scope = create.scope.clone().unwrap_or_default();
            let sent = queueapi::EnqueueWriteRequest {
                idempotency: create.idempotency.clone(),
                seal: keys.seal(&scope, &key, &payload),
                scope: Some(scope),
                target: WriteTarget::WikiCreate as i32,
                request_fingerprint: create_fingerprint(&create).to_vec(),
                summary: summary(&create.title),
                payload,
            };
            let answer = self
                .queue(deadline, "EnqueueWrite", sent, |mut c, r| async move {
                    c.enqueue_write(r).await
                })
                .await
                .map_err(enqueue_failed)?;
            Ok(api::SubmitWikiPageResponse {
                idempotency_key: key,
                job_id: answer.job_id,
                warnings,
            })
        })
        .await
    }
}
