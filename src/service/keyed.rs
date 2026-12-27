//! Keyed retries (ADR-1051), `RemoveWikiPage`'s order and pre-write read
//! (ADR-1050), and the version token (ADR-1042 rule 10), as task's
//! `src/service/keyed.rs`.
//!
//! **WHY THE LOOKUP RUNS BEFORE THE READ.** `wiki` reads a page before it
//! edits or removes it. A same-key retry whose first attempt was applied can
//! then fail that read, or fail a check made on what the read returned (a
//! patch's version check), before wiki-db ever sees the key. D9 says a
//! repeated key is a replay. So every edit and remove asks wiki-db's claim
//! ledger first, after its request-only checks and before anything else.
//!
//! A LOOKUP FAILURE FAILS THE CALL. There is no fallback to the unlooked-up
//! path: a store outage must stay visible, and a key the store refuses (D9:
//! another RPC, or another request under it) is the caller's to read.

use tonic::Status;
use yadgar_dial::Deadline;

use super::checks::{check_id, write_key};
use super::Wiki;
use crate::fingerprint;
use crate::pb::yadgar::common::v1::{Idempotency, Scope};
use crate::pb::yadgar::wiki::v1 as db;
use crate::pb::yadgar::wiki::v1::lookup_write_response::Outcome;
use crate::pb::yadgar::wikiapi::v1 as api;

impl Wiki {
    /// `RemoveWikiPage`: the request-only checks, the fingerprint, the keyed
    /// lookup (a hit replays the recorded delete), the pre-write read that
    /// supplies `VERSION_MISMATCH:` (ADR-1050), and the delete.
    pub(super) async fn remove(
        &self,
        req: api::RemoveWikiPageRequest,
        deadline: Deadline,
    ) -> Result<api::RemoveWikiPageResponse, Status> {
        check_id(&req.id)?;
        write_key(req.idempotency.as_ref())?;
        let caller_fingerprint = fingerprint::remove_wiki_page(&req);
        if let Some(outcome) = self
            .look_up(
                deadline,
                &req.scope,
                &req.idempotency,
                db::WriteRpc::DeleteWikiPage,
                &caller_fingerprint,
            )
            .await?
        {
            replayed_delete(outcome)?;
            return Ok(api::RemoveWikiPageResponse {});
        }
        let read_version = self.remove_read(deadline, &req.scope, &req.id).await?;
        let expect_version = req.expect_version;
        let sent = db::DeleteWikiPageRequest {
            idempotency: req.idempotency,
            scope: req.scope,
            id: req.id,
            expect_version,
            caller_fingerprint,
        };
        self.db(deadline, "DeleteWikiPage", sent, |mut c, r| async move {
            c.delete_wiki_page(r).await
        })
        .await
        .map_err(|e| version_refused(e, "removal", read_version, expect_version))?;
        Ok(api::RemoveWikiPageResponse {})
    }

    /// Look the key up. The key was checked non-empty by the caller's
    /// request-only checks, so every edit and remove looks up.
    pub(super) async fn look_up(
        &self,
        deadline: Deadline,
        scope: &Option<Scope>,
        idempotency: &Option<Idempotency>,
        rpc: db::WriteRpc,
        caller_fingerprint: &[u8],
    ) -> Result<Option<Box<Outcome>>, Status> {
        let sent = db::LookupWriteRequest {
            scope: scope.clone(),
            idempotency: idempotency.clone(),
            rpc: rpc as i32,
            caller_fingerprint: caller_fingerprint.to_vec(),
        };
        let found = self
            .db(deadline, "LookupWrite", sent, |mut c, r| async move {
                c.lookup_write(r).await
            })
            .await?;
        Ok(found.outcome.map(Box::new))
    }

    /// `RemoveWikiPage`'s pre-write read (ADR-1050, task `remove_read`), run
    /// only after a miss. It exists ONLY to supply `VERSION_MISMATCH:`: the
    /// version it saw, or `None` when the page is not there to read. A
    /// `NOT_FOUND` does not refuse the call, which goes on to the store; the
    /// store decides. Any other failure fails the call.
    async fn remove_read(
        &self,
        deadline: Deadline,
        scope: &Option<Scope>,
        id: &str,
    ) -> Result<Option<u64>, Status> {
        let sent = db::GetWikiPageRequest {
            scope: scope.clone(),
            id: id.to_string(),
        };
        match self
            .db(deadline, "GetWikiPage", sent, |mut c, r| async move {
                c.get_wiki_page(r).await
            })
            .await
        {
            Ok(got) => Ok(got.page.map(|p| p.meta.map_or(0, |m| m.version))),
            Err(e) if e.code() == tonic::Code::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// A store `FAILED_PRECONDITION`, with `VERSION_MISMATCH:` added only when
/// `wiki`'s own read saw a version other than `expect_version` (ADR-1042 rule
/// 10). Otherwise it passes unchanged: a writer landed between the read and
/// the write, or the page is out of write reach, and the store does not say
/// which. Every other status passes unchanged.
pub(super) fn version_refused(
    status: Status,
    noun: &str,
    read_version: Option<u64>,
    expect_version: u64,
) -> Status {
    match read_version {
        Some(read)
            if status.code() == tonic::Code::FailedPrecondition && read != expect_version =>
        {
            Status::failed_precondition(format!(
                "VERSION_MISMATCH: the page was at version {read} when read, not the \
                 expect_version {expect_version} this {noun} names; nothing was written. Re-read \
                 the page and retry with the version you then see"
            ))
        }
        _ => status,
    }
}

/// A hit in the arm the lookup did not ask for. wiki-db sets the arm that
/// matches the request's `rpc`, so this is a store fault. It is NEVER a miss:
/// that would write a second time under a key the store says it holds.
fn wrong_arm(rpc: &str) -> Status {
    tracing::error!(
        rpc,
        "wiki-db answered a lookup with another write's outcome"
    );
    Status::internal("the wiki store replayed an outcome for another write")
}

/// The recorded `UpdateWikiPage` outcome of a hit.
pub(super) fn replayed_update(outcome: Box<Outcome>) -> Result<db::UpdateWikiPageResponse, Status> {
    match *outcome {
        Outcome::Update(recorded) => Ok(recorded),
        _ => Err(wrong_arm("UpdateWikiPage")),
    }
}

/// The recorded `DeleteWikiPage` outcome of a hit.
fn replayed_delete(outcome: Box<Outcome>) -> Result<db::DeleteWikiPageResponse, Status> {
    match *outcome {
        Outcome::Delete(recorded) => Ok(recorded),
        _ => Err(wrong_arm("DeleteWikiPage")),
    }
}
