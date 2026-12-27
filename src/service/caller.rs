//! **THE CALLER GATES ON THE QUEUED CREATE** (queue QU11; plans/the-queue-
//! module.md, "Who can write a job, and who can apply one").
//!
//! `SubmitWikiPage` admits the gateway's client leaf alone: it is the one
//! caller that attests a `Scope`. `WriteSinkService.ApplyQueuedWrite` admits
//! `write`'s leaf alone. A call with no client-certificate name is refused on
//! both, fail closed, as ADR-0972 does for iam: on an install with
//! `clientAuth` off no call carries a name, so neither verb runs.
//!
//! **THE OTHER SEVEN VERBS REFUSE `write`'S LEAF, AND ADMIT EVERY OTHER
//! CALLER** (yaadgaar #1289; option (a), taken under ADR-1804). `write` must
//! reach this port for `ApplyQueuedWrite`, and `service::routes` serves
//! `WikiService` on the same port. So without this refusal a `write` pod
//! could call `CreateWikiPage`, `EditWikiPage` or `RemoveWikiPage` with any
//! `Scope`, and the seal would never run. The read verbs refuse it too,
//! because they would leak any owner's pages. [`refuse`] runs first in each
//! of those handlers, before any upstream call and before any state change.
//! A call with no name, or with any other name, passes as before: an install
//! with `clientAuth` off, or a caller that presents no certificate under
//! `optional`, carries no name, so it needs no staged rollout.

use tonic::Status;

/// The counter of refused calls, labelled by verb and by the name presented.
pub const CALLER_REFUSED: &str = "yadgar_wiki_caller_refused_total";

/// The `caller` label value for a call that presented no common name.
pub const NO_CALLER: &str = "none";

/// The gateway's client leaf (ADR-0972): the one caller admitted on
/// `SubmitWikiPage` (queue QU11). It attests the caller's `Scope`.
pub const GATEWAY_CALLER: &str = "gateway-caller";

/// The `write` module's client leaf (queue QU11, P7): the one caller admitted
/// on `WriteSinkService.ApplyQueuedWrite`.
pub const WRITE_CALLER: &str = "write-caller";

/// Admit `expected` on `rpc` and refuse everything else, `None` included:
/// fail closed (ADR-0972's shape).
///
/// The name is compared EXACTLY: no prefix, no case folding, because
/// `platform` issues it exactly. The refusal is counted on
/// [`CALLER_REFUSED`] and logged with the verb, because the one reader who
/// sees it is an operator chasing a misissued leaf.
pub(super) fn admit_only(
    rpc: &'static str,
    expected: &'static str,
    who: &'static str,
    caller: Option<&str>,
) -> Result<(), Status> {
    if caller == Some(expected) {
        return Ok(());
    }
    let label = caller.unwrap_or(NO_CALLER);
    metrics::counter!(CALLER_REFUSED, "rpc" => rpc, "caller" => label.to_string()).increment(1);
    tracing::warn!(
        rpc,
        caller = label,
        expected,
        "refused a call from a client certificate this verb does not admit"
    );
    Err(Status::permission_denied(format!(
        "{rpc} admits {who}: the client certificate must name {expected:?}, and this one \
         names {}",
        caller.map_or_else(|| "no caller".to_string(), |c| format!("{c:?}"))
    )))
}

/// Refuse `refused` on `rpc` and admit everything else, `None` included
/// (yaadgaar #1289). The opposite of [`admit_only`]: it closes one name out
/// and leaves the verb open to every other caller.
///
/// The name is compared EXACTLY, as in [`admit_only`]. The refusal is counted
/// on [`CALLER_REFUSED`] and logged with the verb.
pub(super) fn refuse(
    rpc: &'static str,
    refused: &'static str,
    caller: Option<&str>,
) -> Result<(), Status> {
    if caller != Some(refused) {
        return Ok(());
    }
    metrics::counter!(CALLER_REFUSED, "rpc" => rpc, "caller" => refused).increment(1);
    tracing::warn!(
        rpc,
        caller = refused,
        "refused a call from a client certificate this verb refuses"
    );
    Err(Status::permission_denied(format!(
        "{rpc} refuses the client certificate named {refused:?} (yaadgaar #1289)"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_exact_name_is_admitted() {
        assert!(admit_only("R", WRITE_CALLER, "w", Some(WRITE_CALLER)).is_ok());
        for caller in [None, Some(GATEWAY_CALLER), Some("write-caller "), Some("")] {
            let refused = admit_only("R", WRITE_CALLER, "w", caller).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::PermissionDenied, "{caller:?}");
        }
    }

    #[test]
    fn only_the_exact_name_is_refused() {
        let refused = refuse("R", WRITE_CALLER, Some(WRITE_CALLER)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        assert!(refused.message().contains(WRITE_CALLER), "{refused:?}");
        for caller in [
            None,
            Some(GATEWAY_CALLER),
            Some("write-caller "),
            Some("Write-Caller"),
            Some("write-caller-2"),
            Some(""),
        ] {
            assert!(refuse("R", WRITE_CALLER, caller).is_ok(), "{caller:?}");
        }
    }
}
