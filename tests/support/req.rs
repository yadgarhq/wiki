//! Request builders the W5 targets share. Every write carries key `k1` unless
//! a test says otherwise (plans/the-wiki-module.md, W5 preamble).

use sha2::{Digest, Sha256};
use tonic::Request;
use yadgar_wiki::pb::yadgar::common::v1 as common;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;

pub fn key(k: &str) -> Option<common::Idempotency> {
    Some(common::Idempotency { key: k.to_string() })
}

pub fn scope() -> Option<common::Scope> {
    Some(common::Scope {
        user_id: "yadgar:user:0193-the-caller".into(),
        project_id: "yadgar:project:0193-the-project".into(),
        team_ids: vec!["t1".into()],
        request_id: "req-7".into(),
        ..Default::default()
    })
}

pub fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

pub fn sha256(text: &str) -> Vec<u8> {
    Sha256::digest(text.as_bytes()).to_vec()
}

pub fn mask(paths: &[&str]) -> Option<prost_types::FieldMask> {
    Some(prost_types::FieldMask {
        paths: strings(paths),
    })
}

/// A valid create: a title, the given content and tags, key `k`.
pub fn create_with(content: &str, tags: &[&str], k: &str) -> api::CreateWikiPageRequest {
    api::CreateWikiPageRequest {
        idempotency: key(k),
        scope: scope(),
        name: "runbook".into(),
        title: "The runbook".into(),
        content: content.into(),
        tags: strings(tags),
        ..Default::default()
    }
}

pub fn create(tags: &[&str], k: &str) -> Request<api::CreateWikiPageRequest> {
    Request::new(create_with("the body", tags, k))
}

/// An edit of `id` at `expect_version` with `mask`, key `k1`, no fields set.
pub fn edit(id: &str, expect_version: u64, paths: &[&str]) -> api::EditWikiPageRequest {
    api::EditWikiPageRequest {
        idempotency: key("k1"),
        scope: scope(),
        id: id.into(),
        expect_version,
        update_mask: mask(paths),
        ..Default::default()
    }
}

/// A patch-only edit: mask `["patch"]`.
pub fn patch(
    id: &str,
    expect_version: u64,
    old: &str,
    new: &str,
    expect_count: u32,
) -> api::EditWikiPageRequest {
    api::EditWikiPageRequest {
        patch: Some(api::BodyPatch {
            old: old.into(),
            new: new.into(),
            expect_count,
            expect_new_sha256: Vec::new(),
        }),
        ..edit(id, expect_version, &["patch"])
    }
}

pub fn remove(id: &str, expect_version: u64, k: &str) -> api::RemoveWikiPageRequest {
    api::RemoveWikiPageRequest {
        idempotency: key(k),
        scope: scope(),
        id: id.into(),
        expect_version,
    }
}

pub fn read(id: &str, version: u64) -> Request<api::ReadWikiPageRequest> {
    read_at(id, version, "")
}

/// A read of `id` at `version` with `anchor` (W10: non-empty reads that
/// section only).
pub fn read_at(id: &str, version: u64, anchor: &str) -> Request<api::ReadWikiPageRequest> {
    Request::new(api::ReadWikiPageRequest {
        scope: scope(),
        id: id.into(),
        version,
        anchor: anchor.into(),
    })
}

/// Whether `message` starts with a reason token: upper-case letters and
/// underscores, then `:`.
pub fn has_token(message: &str) -> bool {
    message.split_once(':').is_some_and(|(head, _)| {
        !head.is_empty() && head.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
    })
}
