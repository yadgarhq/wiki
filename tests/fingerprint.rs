//! The caller fingerprint (ADR-1051 rule 5; wiki.proto
//! `LookupWriteRequest.caller_fingerprint`), pinned by KNOWN ANSWERS computed
//! outside this crate.
//!
//! HOW THE ANSWERS WERE COMPUTED (W5, 2026-12-27). The request bytes were
//! encoded twice, independently: by hand from the wire format, and with
//! `protoc --encode=yadgar.wikiapi.v1.EditWikiPageRequest` over the vendored
//! `wikiapi.proto` (v11.0.0). Both gave
//! `1a127961646761723a77696b693a303139302d6120045a070a0570617463686a080a01611201621801`.
//! The digest is `sha256sum` over the method path, one 0x00 byte and those
//! bytes. The remove answer is the same, over
//! `/yadgar.wikiapi.v1.WikiService/RemoveWikiPage` and the protoc encoding of
//! `id: "yadgar:wiki:0190-a" expect_version: 4`.

use prost_types::FieldMask;
use yadgar_wiki::fingerprint;
use yadgar_wiki::pb::yadgar::common::v1 as common;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;

const EDIT_KNOWN_ANSWER: &str = "ce33a9bd8c4372c1dd514a7bed90b60937d8618db8fc75503dbda1d3ea9518d9";
const REMOVE_KNOWN_ANSWER: &str =
    "da091ae21848457bc32c8510c4648209009dffde02844824ffa18821608052d1";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn the_edit(paths: &[&str]) -> api::EditWikiPageRequest {
    api::EditWikiPageRequest {
        id: "yadgar:wiki:0190-a".into(),
        expect_version: 4,
        update_mask: Some(FieldMask {
            paths: paths.iter().map(|p| p.to_string()).collect(),
        }),
        patch: Some(api::BodyPatch {
            old: "a".into(),
            new: "b".into(),
            expect_count: 1,
            expect_new_sha256: Vec::new(),
        }),
        ..Default::default()
    }
}

/// W5: `EditWikiPage(id "yadgar:wiki:0190-a", expect_version 4, mask
/// ["patch"], patch {old "a", new "b", expect_count 1})`: the fingerprint is
/// the pinned known answer.
#[test]
fn the_edit_fingerprint_is_the_known_answer() {
    let fp = fingerprint::edit_wiki_page(&the_edit(&["patch"]));
    assert_eq!(fp.len(), 32);
    assert_eq!(hex(&fp), EDIT_KNOWN_ANSWER);
}

/// W5: reordering the mask paths does not change it; neither does a repeated
/// path, a scope or a key (all excluded by the derivation).
#[test]
fn mask_order_repeats_scope_and_key_do_not_change_it() {
    let base = fingerprint::edit_wiki_page(&the_edit(&["title", "patch"]));
    let reordered = fingerprint::edit_wiki_page(&the_edit(&["patch", "title"]));
    let repeated = fingerprint::edit_wiki_page(&the_edit(&["patch", "title", "patch"]));
    let mut scoped = the_edit(&["title", "patch"]);
    scoped.scope = Some(common::Scope {
        user_id: "yadgar:user:u1".into(),
        ..Default::default()
    });
    scoped.idempotency = Some(common::Idempotency { key: "k1".into() });
    assert_eq!(base, reordered);
    assert_eq!(base, repeated);
    assert_eq!(base, fingerprint::edit_wiki_page(&scoped));
}

/// A different patch is a different fingerprint: a retry compares the PATCH.
#[test]
fn a_different_patch_is_a_different_fingerprint() {
    let mut other = the_edit(&["patch"]);
    other.patch.as_mut().unwrap().new = "c".into();
    assert_ne!(
        fingerprint::edit_wiki_page(&other),
        fingerprint::edit_wiki_page(&the_edit(&["patch"]))
    );
}

/// The remove fingerprint, over its own method path.
#[test]
fn the_remove_fingerprint_is_the_known_answer() {
    let fp = fingerprint::remove_wiki_page(&api::RemoveWikiPageRequest {
        idempotency: Some(common::Idempotency { key: "k1".into() }),
        scope: None,
        id: "yadgar:wiki:0190-a".into(),
        expect_version: 4,
    });
    assert_eq!(hex(&fp), REMOVE_KNOWN_ANSWER);
}
