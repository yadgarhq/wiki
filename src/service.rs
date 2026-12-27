//! `WikiService`, the wiki module's logic API (`yadgar.wikiapi.v1`). Storage
//! over the `-db` API (`WikiDbService`), never directly (D4); tags through
//! `TagService` (D51).
//!
//! **WHAT `wiki` DECIDES, AND NOTHING ELSE** (plans/the-wiki-module.md, W5,
//! "Edits and the patch"):
//!
//! - the request-only refusals, each `INVALID_ARGUMENT` before any upstream
//!   call (`checks`): the key, the field bounds, the mask and the patch shape;
//! - the secret scan (`crate::scan`) over every text field a write stores,
//!   after those refusals and BEFORE any upstream call that can write: `tag`,
//!   `LookupWrite`, wiki-db. A patch's result is scanned again after the read;
//! - the tag flow (`tags`; D51, ADR-1796, ADR-1799, ADR-1800);
//! - the edit order (`edit`): the caller fingerprint, the tag call, the keyed
//!   lookup, the read, the patch, the CAS write; and the remove order
//!   (`keyed`), with `VERSION_MISMATCH:` only when wiki's own read differed
//!   (ADR-1042 rule 10);
//! - the large-page warning (`crate::size`, ADR-1679).
//!
//! Every other answer, and every refusal `wiki-db` or `tag` makes, reaches
//! the caller UNCHANGED, code and message (`forwarded`).
//!
//! **THE DEADLINE (ADR-1019).** Each handler reads the caller's `grpc-timeout`
//! once, with `Deadline::of`, and every inner call is bounded by the smaller of
//! what is left and that hop's chart ceiling. An edit's tag call, lookup, read
//! and write share the one deadline. When the caller's deadline cuts a call it
//! answers `DEADLINE_EXCEEDED`; when the ceiling cuts it, also
//! `DEADLINE_EXCEEDED`, naming the hop's chart key (`Hop::cut`).
//!
//! **NOTHING HERE LOGS USER TEXT (#1247).** Logs carry counts, codes and
//! classes: never a field value, a tag name, a key or an upstream message.

use std::future::Future;
use std::time::{Duration, Instant};

use tonic::transport::server::Router;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};

use crate::pb::yadgar::common::v1::{Idempotency, Scope};
use crate::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use crate::pb::yadgar::wiki::v1::wiki_db_service_client::WikiDbServiceClient;
use crate::pb::yadgar::wikiapi::v1::wiki_service_server::WikiServiceServer;
use crate::scan::SecretScan;

/// The request-only checks: key, bounds, mask, patch shape, digests.
mod checks;
/// `EditWikiPage`'s order, steps 2 to 8.
mod edit;
/// The seven `WikiService` handlers.
mod handlers;
/// The keyed lookup, `RemoveWikiPage`'s order and the version token.
mod keyed;
/// The tag flow: resolve on a write, name on a read, expand on a find.
mod tags;

pub use checks::{MAX_KEY_CHARS, MAX_LINKS, MAX_LINK_BYTES, MAX_TAGS};
pub use tags::TAG_NAMES_UNAVAILABLE;

/// The service name every telemetry record carries.
pub(crate) const SERVICE: &str = "wiki";

/// The prefix `wiki` puts before the caller's key on a `ResolveTags`
/// (ADR-1643). 255 + 5 fits tag's 288.
pub const TAG_KEY_PREFIX: &str = "wiki:";

/// Copy the scope fields a telemetry record needs, before the request is
/// consumed. The request id is capped by the shared
/// `yadgar_telemetry::request_id::capped` (D67's join key, bounded the same
/// way on every hop), never by a copy of it. An absent scope yields empty
/// strings: telemetry must never be the thing that fails a request (D67).
pub(crate) fn tel_scope(scope: Option<&Scope>) -> yadgar_telemetry::observe::Scope {
    yadgar_telemetry::observe::Scope {
        request_id: scope
            .map(|s| yadgar_telemetry::request_id::capped(&s.request_id).into_owned())
            .unwrap_or_default(),
        instance_id: scope.map(|s| s.instance_id.clone()).unwrap_or_default(),
        user_id: scope.map(|s| s.user_id.clone()).unwrap_or_default(),
        project_id: scope.map(|s| s.project_id.clone()).unwrap_or_default(),
    }
}

/// The key of a request, empty when it sent none.
fn key_of(idempotency: Option<&Idempotency>) -> &str {
    idempotency.map_or("", |i| i.key.as_str())
}

/// The two upstreams, for the bound and the log line a call gets.
#[derive(Debug, Clone, Copy)]
enum Hop {
    WikiDb,
    Tag,
}

impl Hop {
    fn name(self) -> &'static str {
        match self {
            Hop::WikiDb => "wiki-db",
            Hop::Tag => "tag",
        }
    }

    fn chart_key(self) -> &'static str {
        match self {
            Hop::WikiDb => "wikiDb.requestTimeoutSeconds",
            Hop::Tag => "tag.requestTimeoutSeconds",
        }
    }

    /// The status a call cut by a bound answers: `DEADLINE_EXCEEDED` either
    /// way, as task v0.8.42 answers it (ADR-1019). A cut by the CALLER'S
    /// deadline keeps dial's status. A cut by this hop's CEILING names the hop
    /// and the chart key, so an operator sees which ceiling fired. An
    /// upstream that ANSWERS `UNAVAILABLE` is not a cut and passes through as
    /// `UNAVAILABLE` (`forwarded`).
    fn cut(self, status: Status, rpc: &'static str, bound: Duration, ceiling: Duration) -> Status {
        if bound < ceiling {
            tracing::info!(
                rpc,
                hop = self.name(),
                ?bound,
                "the caller's deadline cut the call"
            );
            return status;
        }
        tracing::warn!(
            rpc,
            hop = self.name(),
            ?ceiling,
            "no answer within the request ceiling"
        );
        Status::deadline_exceeded(format!(
            "{} did not answer within {}",
            self.name(),
            self.chart_key()
        ))
    }
}

/// An upstream refusal, passed on UNCHANGED: code and message. wiki-db's
/// refusals (the CAS text, D9's key refusals, the team rule) and tag's (a tag
/// outside the charset) are the caller's to read. Logged, so an operator sees
/// which call failed without the caller's help.
///
/// **THE LOG CARRIES THE CODE, NEVER THE MESSAGE (#1247).** An upstream message
/// can repeat user text: tag's refusal names the tag (`tag "a b"`). The caller
/// gets the message; the log gets the hop, the RPC and the code only.
fn forwarded(status: Status, hop: Hop, rpc: &'static str) -> Status {
    tracing::warn!(
        rpc,
        hop = hop.name(),
        code = ?status.code(),
        "the upstream returned an error"
    );
    status
}

/// Whether a failed call was cut by its bound rather than answered: a deadline
/// or cancellation code once the bound has run out. A caller deadline that had
/// already passed is cut at once, with a zero bound.
fn cut(status: &Status, started: Instant, bound: Duration) -> bool {
    matches!(
        status.code(),
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
    ) && started.elapsed() >= bound
}

/// One bounded call: which hop, under which ceiling, inside which deadline.
#[derive(Clone, Copy)]
struct Bound {
    hop: Hop,
    ceiling: Duration,
    deadline: Deadline,
}

impl Bound {
    /// Send one request inside the caller's deadline and this hop's ceiling.
    async fn send<C, Q, R, F, Fut>(
        self,
        rpc: &'static str,
        client: C,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(C, Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let bound = self.deadline.bound(self.ceiling);
        let started = Instant::now();
        match self
            .deadline
            .call(self.ceiling, Request::new(request), |r| send(client, r))
            .await
        {
            Ok(response) => Ok(response.into_inner()),
            Err(status) if cut(&status, started, bound) => {
                Err(self.hop.cut(status, rpc, bound, self.ceiling))
            }
            Err(status) => Err(forwarded(status, self.hop, rpc)),
        }
    }
}

/// The `WikiService` implementation.
#[derive(Clone)]
pub struct Wiki {
    db: WikiDbServiceClient<Channel>,
    tag: TagServiceClient<Channel>,
    /// The ceilings the channels were dialled with (ADR-1019). The effective
    /// bound of a call is the smaller of its ceiling and what the caller's own
    /// deadline has left.
    db_ceiling: Duration,
    tag_ceiling: Duration,
    /// The shared secret scanner, built once at boot (ADR-1672).
    scan: SecretScan,
}

impl Wiki {
    /// `wiki` over a `wiki-db` channel and a `tag` channel, each with the
    /// ceiling it was dialled with, and the secret scanner every write passes.
    pub fn new(
        db: Channel,
        db_ceiling: Duration,
        tag: Channel,
        tag_ceiling: Duration,
        scan: SecretScan,
    ) -> Self {
        Self {
            db: WikiDbServiceClient::new(db),
            tag: TagServiceClient::new(tag),
            db_ceiling,
            tag_ceiling,
            scan,
        }
    }

    /// Send one request to `wiki-db`.
    pub(crate) async fn db<Q, R, F, Fut>(
        &self,
        deadline: Deadline,
        rpc: &'static str,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(WikiDbServiceClient<Channel>, Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let bound = Bound {
            hop: Hop::WikiDb,
            ceiling: self.db_ceiling,
            deadline,
        };
        bound.send(rpc, self.db.clone(), request, send).await
    }

    /// Send one request to `tag`.
    async fn tag<Q, R, F, Fut>(
        &self,
        deadline: Deadline,
        rpc: &'static str,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(TagServiceClient<Channel>, Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let bound = Bound {
            hop: Hop::Tag,
            ceiling: self.tag_ceiling,
            deadline,
        };
        bound.send(rpc, self.tag.clone(), request, send).await
    }
}

/// The largest request `WikiService` decodes, in bytes: tonic's default, 4 MiB,
/// written down so a dependency bump cannot move it.
///
/// NOT RAISED. Every bounded field of a write together is about 1.2 MiB
/// (1,048,576 bytes of content, a name, a title, a category, 100 links of 160
/// bytes, and an edit's patch of two 65,536-byte texts). The 32 submitted tags
/// have no byte bound in `wiki` (`tag` checks 64 characters after it
/// normalises them), so a request this limit admits can carry up to about
/// 4 MiB of tag text into the scan. A request over it is refused
/// `OUT_OF_RANGE` (tonic 0.14) before any handler runs. The secret scan's input bound is this value
/// ([`crate::scan::MAX_INPUT_BYTES`]). There is no encoding cap: a reply holds
/// at most what wiki-db sent, which wiki-db caps at 4,194,304 bytes.
pub const MAX_DECODING_MESSAGE_BYTES: usize = 4_194_304; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — tonic's default decoding limit, written down.

/// The one service this binary serves, on the listener `server` binds. The
/// binary's boot and the tests both build their router here, so a test serves
/// what the pod serves.
pub fn routes(server: &mut Server, wiki: Wiki) -> Router {
    server.add_service(
        WikiServiceServer::new(wiki).max_decoding_message_size(MAX_DECODING_MESSAGE_BYTES),
    )
}

/// Run a handler body under the telemetry record its handler opened. The
/// `Call` records on drop, so every way out of the body is recorded.
pub(crate) async fn observed<R, Fut>(
    call: Call,
    rows: fn(&R) -> usize,
    body: Fut,
) -> Result<Response<R>, Status>
where
    R: prost::Message + std::fmt::Debug,
    Fut: Future<Output = Result<R, Status>>,
{
    call.run(
        body,
        |r| Outcome {
            status: "OK",
            payload: format!("{r:?}"),
            encoded_bytes: Some(prost::Message::encoded_len(r) as u64),
            class: Class::Envelope,
            rows: u32::try_from(rows(r)).unwrap_or(u32::MAX),
            ..Default::default()
        },
        status_name,
    )
    .await
    .map(Response::new)
}

fn one<R>(_: &R) -> usize {
    1
}

#[cfg(test)]
mod tests;
