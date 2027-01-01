//! `wiki` — the wiki module's logic service (plans/the-wiki-module.md, W5).
//!
//! **It holds no store, and that absence is the design (D4).** There is no sqlx
//! and no `yadgar-store` in this crate's dependency tree: a logic service reaches
//! its data only over the `-db` API (`wiki-db`), which is what makes the twin a
//! connection concentrator rather than merely a boundary.
//!
//! What `wiki` adds in front of `wiki-db`:
//!
//! - the request-only refusals the plan gives the logic tier (`service`);
//! - the shared secret scan on every write, before any upstream call that can
//!   write (`scan`; ADR-1672, ADR-1702 QQ6);
//! - the tag flow (D51, ADR-1796): a tagged write resolves its names through
//!   `tag` first and stores the returned ids, a read maps the stored ids to
//!   names with one `BatchGetTags` and fails open (ADR-1800), and a find
//!   expands its tag names with one `ExpandTags` and fails closed (ADR-1799);
//! - the literal patch (`patch`, ADR-1669), the caller fingerprint
//!   (`fingerprint`, ADR-1051) and the keyed replay through `LookupWrite`;
//! - the large-page warning (`size`, ADR-1679);
//! - recall's retrieval provider over `SearchWikiPages` (`provider`, W10);
//! - the forget loop, mark-only while `graph.enqueue` is false, which records
//!   each tombstone's forget marker in wiki-db (`forget`; W12, WO10 (f2)).
//!
//! Every other answer, and every refusal `wiki-db` or `tag` makes, reaches the
//! caller unchanged.

#![forbid(unsafe_code)]

pub mod fingerprint;
pub mod forget;
pub mod patch;
pub mod provider;
pub mod rotate;
pub mod scan;
pub mod serve;
pub mod service;
pub mod size;
pub mod upstream;

/// Generated from the vendored contract (D16, D70). The module tree mirrors the
/// protobuf package path — generated cross-package references are emitted as
/// `super::super::common::v1::Meta`, so a flattened tree fails to compile.
///
/// **`clippy::doc_lazy_continuation` IS ALLOWED FOR THE GENERATED FILES AND
/// NOTHING ELSE**, as `yadgarhq/tag` allows it: the contract documents its
/// rules with wrapped bulleted lists, and `prost` re-emits each comment line
/// with one leading space, which the lint reads as an unindented continuation.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod queue {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queue.v1");
            }
        }
        pub mod queueapi {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queueapi.v1");
            }
        }
        pub mod recall {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.recall.v1");
            }
        }
        pub mod tag {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tag.v1");
            }
        }
        pub mod tagapi {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tagapi.v1");
            }
        }
        pub mod wiki {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.wiki.v1");
            }
        }
        pub mod wikiapi {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.wikiapi.v1");
            }
        }
    }
}
