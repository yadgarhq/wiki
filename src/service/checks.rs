//! The request-only checks (plans/the-wiki-module.md, "Edits and the patch"
//! step 1), each `INVALID_ARGUMENT` before any upstream call, and the fields
//! each write hands the secret scan.
//!
//! **THE BOUNDS ARE THE CONTRACT'S** (wiki.proto `WikiPage`): `wiki` refuses
//! first, and `wiki-db` refuses the same bounds as a backstop. A refusal names
//! the field and the bound, never the value (#1247: a message can be logged
//! by a caller; the value is the caller's own text).

use tonic::Status;

use super::key_of;
use crate::patch::{self, MAX_BODY_BYTES, SHA256_BYTES};
use crate::pb::yadgar::common::v1::Idempotency;
use crate::pb::yadgar::wikiapi::v1 as api;
use crate::scan::Fields;
use sha2::{Digest, Sha256};

/// The longest idempotency key, in characters (D9 as amended).
pub const MAX_KEY_CHARS: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wikiapi.proto states it.
/// The longest `name`, in code points.
pub const MAX_NAME_CHARS: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.
/// The longest `title`, in code points. A title also has at least one.
pub const MAX_TITLE_CHARS: usize = 256; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.
/// The longest `category`, in code points.
pub const MAX_CATEGORY_CHARS: usize = 64; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.
/// The most tags one page carries.
pub const MAX_TAGS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.
/// The most links one page carries.
pub const MAX_LINKS: usize = 100; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.
/// The longest link, in bytes.
pub const MAX_LINK_BYTES: usize = 160; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — wiki.proto states it.

/// The mask paths an edit may name (wikiapi.proto `update_mask`).
const PATHS: [&str; 7] = [
    "name", "title", "content", "category", "tags", "links", "patch",
];

/// The write's idempotency key, checked: present, non-empty, at most
/// [`MAX_KEY_CHARS`] characters (D9 as amended). `wiki-db` records no claim
/// for an empty key, so `wiki` is the only place that refuses one.
pub(super) fn write_key(idempotency: Option<&Idempotency>) -> Result<&str, Status> {
    let key = key_of(idempotency);
    if key.is_empty() {
        return Err(Status::invalid_argument(
            "every wiki write needs an idempotency key (D9): send the same key when you \
             retry the same write",
        ));
    }
    let chars = key.chars().count();
    if chars > MAX_KEY_CHARS {
        return Err(Status::invalid_argument(format!(
            "the idempotency key is {chars} characters; a key is at most {MAX_KEY_CHARS}"
        )));
    }
    Ok(key)
}

/// An edit or a remove names its page: the read needs an id.
pub(super) fn check_id(id: &str) -> Result<(), Status> {
    if id.is_empty() {
        return Err(Status::invalid_argument("an id is required"));
    }
    Ok(())
}

/// A page size: 0 (the default) or more.
pub(super) fn check_page_size(page_size: i32) -> Result<(), Status> {
    if page_size < 0 {
        return Err(Status::invalid_argument(format!(
            "page_size is {page_size}; it is 0 (the default) or more"
        )));
    }
    Ok(())
}

fn over(field: &str, n: usize, unit: &str, max: usize) -> Status {
    Status::invalid_argument(format!("{field} is {n} {unit}; it is at most {max} {unit}"))
}

fn check_chars(field: &str, text: &str, max: usize) -> Result<(), Status> {
    let n = text.chars().count();
    if n > max {
        return Err(over(field, n, "code points", max));
    }
    Ok(())
}

fn check_title(title: &str) -> Result<(), Status> {
    if title.is_empty() {
        return Err(Status::invalid_argument(
            "title is empty; it is 1 to 256 code points",
        ));
    }
    check_chars("title", title, MAX_TITLE_CHARS)
}

fn check_content(content: &str) -> Result<(), Status> {
    if content.len() > MAX_BODY_BYTES {
        return Err(over("content", content.len(), "bytes", MAX_BODY_BYTES));
    }
    Ok(())
}

fn check_tags(tags: &[String]) -> Result<(), Status> {
    if tags.len() > MAX_TAGS {
        return Err(over("tags", tags.len(), "entries", MAX_TAGS));
    }
    Ok(())
}

/// `^yadgar:[a-z-]+:.+$`, written out: the scheme, a non-empty kind of
/// lower-case letters and hyphens, a colon, and at least one more character.
fn is_link(link: &str) -> bool {
    let Some(rest) = link.strip_prefix("yadgar:") else {
        return false;
    };
    let Some((kind, tail)) = rest.split_once(':') else {
        return false;
    };
    !kind.is_empty()
        && kind.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
        && !tail.is_empty()
        && !tail.contains('\n')
}

fn check_links(links: &[String]) -> Result<(), Status> {
    if links.len() > MAX_LINKS {
        return Err(over("links", links.len(), "entries", MAX_LINKS));
    }
    for (i, link) in links.iter().enumerate() {
        if link.len() > MAX_LINK_BYTES {
            return Err(over(
                &format!("links[{i}]"),
                link.len(),
                "bytes",
                MAX_LINK_BYTES,
            ));
        }
        if !is_link(link) {
            return Err(Status::invalid_argument(format!(
                "links[{i}] is not a URN of the form yadgar:<kind>:<id>"
            )));
        }
    }
    Ok(())
}

/// A create's field bounds.
pub(super) fn check_create(req: &api::CreateWikiPageRequest) -> Result<(), Status> {
    check_chars("name", &req.name, MAX_NAME_CHARS)?;
    check_title(&req.title)?;
    check_content(&req.content)?;
    check_chars("category", &req.category, MAX_CATEGORY_CHARS)?;
    check_tags(&req.tags)?;
    check_links(&req.links)
}

/// The fields a create scans, in the crate plan's order.
pub(super) fn create_fields(req: &api::CreateWikiPageRequest) -> Fields<'_> {
    let mut fields = Fields::default();
    fields.push("name", &req.name);
    fields.push("title", &req.title);
    fields.push("content", &req.content);
    fields.push("category", &req.category);
    fields.push_each("links", &req.links);
    fields.push_each("tags", &req.tags);
    fields
}

/// An edit's mask, checked: which paths it writes.
#[derive(Debug, Clone)]
pub(super) struct Mask(Vec<String>);

impl Mask {
    pub(super) fn has(&self, path: &str) -> bool {
        self.0.iter().any(|p| p == path)
    }

    /// The paths wiki-db receives: `patch` becomes `content`, because the
    /// write carries the patch's result.
    pub(super) fn for_store(&self) -> Vec<String> {
        let mut paths: Vec<String> = self
            .0
            .iter()
            .map(|p| {
                if p == "patch" {
                    "content".into()
                } else {
                    p.clone()
                }
            })
            .collect();
        paths.dedup();
        paths
    }
}

/// The mask's paths: non-empty, each in [`PATHS`], `content` and `patch`
/// never together, `patch` and `tags` never together.
fn check_mask(req: &api::EditWikiPageRequest) -> Result<Mask, Status> {
    let paths = req.update_mask.as_ref().map_or(&[][..], |m| &m.paths[..]);
    if paths.is_empty() {
        return Err(Status::invalid_argument(
            "update_mask is empty; name the fields this edit writes",
        ));
    }
    if let Some(path) = paths.iter().find(|p| !PATHS.contains(&p.as_str())) {
        return Err(Status::invalid_argument(format!(
            "the update_mask path {path:?} is not one of {PATHS:?}"
        )));
    }
    let mask = Mask(paths.to_vec());
    if mask.has("patch") && mask.has("content") {
        return Err(Status::invalid_argument(
            "update_mask names both content and patch; send the whole content or a patch",
        ));
    }
    if mask.has("patch") && mask.has("tags") {
        return Err(Status::invalid_argument(
            "update_mask names both patch and tags; send them in two edits, so the tag \
             call follows a complete secret scan",
        ));
    }
    if mask.has("patch") != req.patch.is_some() {
        return Err(Status::invalid_argument(
            "the patch message is sent exactly when update_mask names patch",
        ));
    }
    Ok(mask)
}

/// `expect_body_sha256`: empty, or 32 bytes. With `content` masked it must be
/// SHA-256 of the SENT content (a transit guard); with `patch` masked it is
/// checked against the stored body after the read (step 6); with neither it
/// is refused. No refusal here carries a reason token.
fn check_body_sha256(req: &api::EditWikiPageRequest, mask: &Mask) -> Result<(), Status> {
    let sent = &req.expect_body_sha256;
    if sent.is_empty() {
        return Ok(());
    }
    if sent.len() != SHA256_BYTES {
        return Err(Status::invalid_argument(format!(
            "expect_body_sha256 is {} bytes; it is empty or {SHA256_BYTES}",
            sent.len()
        )));
    }
    if mask.has("content") {
        if Sha256::digest(req.content.as_bytes()).as_slice() != sent.as_slice() {
            return Err(Status::invalid_argument(
                "expect_body_sha256 is not the SHA-256 of the content sent; the content was \
                 cut off or changed in transit. Nothing was written",
            ));
        }
        return Ok(());
    }
    if mask.has("patch") {
        return Ok(());
    }
    Err(Status::invalid_argument(
        "expect_body_sha256 guards a content or patch edit; this mask writes neither",
    ))
}

/// An edit's request-only checks, in the plan's order: id, key, mask, the
/// bounds of each masked field, the patch shape, the body digest.
pub(super) fn check_edit(req: &api::EditWikiPageRequest) -> Result<Mask, Status> {
    check_id(&req.id)?;
    write_key(req.idempotency.as_ref())?;
    let mask = check_mask(req)?;
    if mask.has("name") {
        check_chars("name", &req.name, MAX_NAME_CHARS)?;
    }
    if mask.has("title") {
        check_title(&req.title)?;
    }
    if mask.has("content") {
        check_content(&req.content)?;
    }
    if mask.has("category") {
        check_chars("category", &req.category, MAX_CATEGORY_CHARS)?;
    }
    if mask.has("tags") {
        check_tags(&req.tags)?;
    }
    if mask.has("links") {
        check_links(&req.links)?;
    }
    if let Some(p) = req.patch.as_ref() {
        patch::check_shape(p)?;
    }
    check_body_sha256(req, &mask)?;
    Ok(mask)
}

/// The fields an edit scans: those its mask writes, then a patch's `new`.
pub(super) fn edit_fields<'a>(req: &'a api::EditWikiPageRequest, mask: &Mask) -> Fields<'a> {
    let mut fields = Fields::default();
    for (path, text) in [
        ("name", &req.name),
        ("title", &req.title),
        ("content", &req.content),
        ("category", &req.category),
    ] {
        if mask.has(path) {
            fields.push(path, text);
        }
    }
    if mask.has("links") {
        fields.push_each("links", &req.links);
    }
    if mask.has("tags") {
        fields.push_each("tags", &req.tags);
    }
    if let Some(p) = req.patch.as_ref() {
        fields.push("patch.new", &p.new);
    }
    fields
}
