//! The large-page warning (ADR-1679; plans/the-wiki-module.md, "Size").
//!
//! ADR-1679: "Page content is capped at 1,048,576 bytes; larger content is
//! refused. Writes above 65,536 bytes succeed with a warning." The cap is a
//! refusal (`service`); this is the warning. It is decided here, in `wiki`,
//! on the bytes that are written: the sent `content`, or a patch's result.

/// The largest content, in bytes, that is written with no warning.
pub const LARGE_PAGE_BYTES: usize = 65_536; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — ADR-1679 states it.

/// The reason token the warning starts with.
pub const LARGE_PAGE: &str = "LARGE_PAGE";

/// The response `warnings` for written content of `bytes` bytes: one
/// `LARGE_PAGE:` string above [`LARGE_PAGE_BYTES`], none at or below it.
pub fn warnings(bytes: usize) -> Vec<String> {
    if bytes <= LARGE_PAGE_BYTES {
        return Vec::new();
    }
    vec![format!(
        "{LARGE_PAGE}: content is {bytes} bytes; pages over {LARGE_PAGE_BYTES} bytes search \
         and edit worse; consider splitting the page"
    )]
}
