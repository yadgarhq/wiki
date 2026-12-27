//! The literal patch (ADR-1669; plans/the-wiki-module.md, "Edits and the
//! patch" steps 1, 6 and 7), as task's `BodyPatch` (`src/writes.rs`
//! `patched`).
//!
//! **MATCHING IS LITERAL**, over the exact UTF-8 bytes of the stored body: no
//! regex, no case folding, no Unicode normalisation. Occurrences are counted
//! non-overlapping, left to right, and every one counted is replaced
//! (`str::matches` and `str::replace` do exactly that).
//!
//! Pure: no I/O, no deadline. `service` calls these in the plan's order.

use sha2::{Digest, Sha256};
use tonic::Status;

use crate::pb::yadgar::wikiapi::v1::BodyPatch;

/// The longest `old` and `new`, in bytes (wikiapi.proto `BodyPatch`).
pub const MAX_PATCH_TEXT_BYTES: usize = 65_536; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wikiapi.proto states it.

/// The longest page body, in bytes (ADR-1679, wiki.proto `WikiPage.content`).
pub const MAX_BODY_BYTES: usize = 1_048_576; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — ADR-1679 states it.

/// A SHA-256 digest's length in bytes.
pub const SHA256_BYTES: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — the digest's size.

/// Step 1, the request-only checks of a patch message: `old` non-empty and at
/// most [`MAX_PATCH_TEXT_BYTES`], `new` at most that, `expect_count` at least
/// 1, and `expect_new_sha256` empty, or 32 bytes equal to SHA-256 of `new`.
pub fn check_shape(patch: &BodyPatch) -> Result<(), Status> {
    if patch.old.is_empty() {
        return Err(Status::invalid_argument(
            "patch.old is empty; it is 1 to 65536 bytes",
        ));
    }
    for (field, text) in [("patch.old", &patch.old), ("patch.new", &patch.new)] {
        if text.len() > MAX_PATCH_TEXT_BYTES {
            return Err(Status::invalid_argument(format!(
                "{field} is {} bytes; it is at most {MAX_PATCH_TEXT_BYTES}",
                text.len()
            )));
        }
    }
    if patch.expect_count == 0 {
        return Err(Status::invalid_argument(
            "patch.expect_count is 0; it is at least 1",
        ));
    }
    let digest = &patch.expect_new_sha256;
    if digest.is_empty() {
        return Ok(());
    }
    if digest.len() != SHA256_BYTES {
        return Err(Status::invalid_argument(format!(
            "patch.expect_new_sha256 is {} bytes; it is empty or {SHA256_BYTES}",
            digest.len()
        )));
    }
    if Sha256::digest(patch.new.as_bytes()).as_slice() != digest.as_slice() {
        return Err(Status::invalid_argument(
            "PATCH_NEW_SHA256_MISMATCH: patch.new is not the text expect_new_sha256 names; it \
             was cut off or changed in transit. Nothing was written",
        ));
    }
    Ok(())
}

/// Step 6: the read must be the version the caller expects, and, when
/// `expect_body_sha256` is sent, the stored body must hash to it.
pub fn check_read(
    read_version: u64,
    expect_version: u64,
    stored: &str,
    expect_body_sha256: &[u8],
) -> Result<(), Status> {
    if read_version != expect_version {
        return Err(Status::failed_precondition(format!(
            "VERSION_MISMATCH: the page is at version {read_version}, not the expect_version \
             {expect_version} this patch names; nothing was written. Re-read the page"
        )));
    }
    if !expect_body_sha256.is_empty()
        && Sha256::digest(stored.as_bytes()).as_slice() != expect_body_sha256
    {
        return Err(Status::failed_precondition(
            "BODY_SHA256_MISMATCH: the stored body does not match expect_body_sha256, so it is \
             not the body you read; nothing was written. Re-read the page",
        ));
    }
    Ok(())
}

/// Step 7: count, size, replace. The result's size is decided by arithmetic
/// BEFORE the result is built.
pub fn apply(stored: &str, patch: &BodyPatch) -> Result<String, Status> {
    let found = stored.matches(patch.old.as_str()).count();
    if found != patch.expect_count as usize {
        return Err(Status::failed_precondition(format!(
            "PATCH_COUNT_MISMATCH: patch.old occurs {found} times in the stored body, not the \
             {} expect_count names; nothing was written. Re-read the page",
            patch.expect_count
        )));
    }
    // Checked, in usize. `found * old.len()` never exceeds the body's length,
    // so the subtraction cannot underflow; an overflow of the growth term means
    // a result no machine could hold, which is over the bound by definition.
    // A 1 MiB body of one-byte occurrences, each grown to 64 KiB, would be a
    // 64 GiB string: building it first and measuring after would exhaust memory.
    let result_len = found
        .checked_mul(patch.new.len())
        .and_then(|grown| (stored.len() - found * patch.old.len()).checked_add(grown));
    match result_len {
        Some(n) if n <= MAX_BODY_BYTES => Ok(stored.replace(patch.old.as_str(), &patch.new)),
        _ => Err(Status::failed_precondition(format!(
            "PATCH_RESULT_TOO_LARGE: the patched body would be {} bytes; a body is at most \
             {MAX_BODY_BYTES}. Nothing was written",
            result_len.map_or_else(|| "more than usize::MAX".to_string(), |n| n.to_string())
        ))),
    }
}
