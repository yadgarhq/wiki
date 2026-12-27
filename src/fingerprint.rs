//! The caller fingerprint (ADR-1051 rule 5): what a keyed `EditWikiPage` or
//! `RemoveWikiPage` was, as 32 raw SHA-256 bytes.
//!
//! **THE DERIVATION IS NORMATIVE, AND IT IS STATED ON THE CONTRACT, NOT HERE.**
//! `yadgar.wiki.v1.LookupWriteRequest.caller_fingerprint` (proto v11.0.0) says
//! it once: SHA-256 over the fully-qualified gRPC method path as UTF-8, one
//! 0x00 byte, then the prost encoding of the decoded wikiapi request with
//! `scope` and `idempotency` absent and the `update_mask` paths sorted and
//! deduplicated.
//!
//! **NO EMPTY-MASK FOLD.** task folds an empty mask to absent (ADR-1052 rule
//! 1). `wiki` refuses an empty mask before the fingerprint is computed
//! (plans/the-wiki-module.md, "Edits and the patch" step 2), so the fold would
//! never run, and it is not written.
//!
//! **PURE, AND A COMPATIBILITY SURFACE.** `wiki-db` stores these bytes on the
//! claim and compares them on every same-key retry, so a change to any part of
//! the derivation refuses every retry across the deploy as a different
//! request. `tests/fingerprint.rs` pins the bytes with a known answer computed
//! outside this crate.

use prost::Message;
use sha2::{Digest, Sha256};

use crate::pb::yadgar::wikiapi::v1 as api;

/// The method path `EditWikiPage` is served at.
pub const EDIT_WIKI_PAGE: &str = "/yadgar.wikiapi.v1.WikiService/EditWikiPage";
/// The method path `RemoveWikiPage` is served at.
pub const REMOVE_WIKI_PAGE: &str = "/yadgar.wikiapi.v1.WikiService/RemoveWikiPage";

/// SHA-256 over `path`, one 0x00 byte, then `encoded`.
fn digest(path: &str, encoded: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(path.as_bytes());
    hash.update([0u8]);
    hash.update(encoded);
    hash.finalize().to_vec()
}

/// The `EditWikiPageRequest` the fingerprint encodes: `scope` and
/// `idempotency` absent, the mask paths sorted and deduplicated.
pub fn normalised_edit(req: &api::EditWikiPageRequest) -> api::EditWikiPageRequest {
    let mut req = req.clone();
    req.scope = None;
    req.idempotency = None;
    if let Some(mask) = req.update_mask.as_mut() {
        mask.paths.sort();
        mask.paths.dedup();
    }
    req
}

/// The `RemoveWikiPageRequest` the fingerprint encodes: `scope` and
/// `idempotency` absent.
pub fn normalised_remove(req: &api::RemoveWikiPageRequest) -> api::RemoveWikiPageRequest {
    api::RemoveWikiPageRequest {
        scope: None,
        idempotency: None,
        ..req.clone()
    }
}

/// The caller fingerprint of an `EditWikiPage`.
pub fn edit_wiki_page(req: &api::EditWikiPageRequest) -> Vec<u8> {
    digest(EDIT_WIKI_PAGE, &normalised_edit(req).encode_to_vec())
}

/// The caller fingerprint of a `RemoveWikiPage`.
pub fn remove_wiki_page(req: &api::RemoveWikiPageRequest) -> Vec<u8> {
    digest(REMOVE_WIKI_PAGE, &normalised_remove(req).encode_to_vec())
}
