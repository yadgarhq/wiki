//! `EditWikiPage`'s order (plans/the-wiki-module.md, "Edits and the patch"),
//! as task serves `EditTask`. Steps 6 and 7 apply to a patch only.
//!
//! 1. The request-only checks (`checks::check_edit`), then the secret scan
//!    over every text field the mask writes and a patch's `new`.
//! 2. The caller fingerprint (`crate::fingerprint`).
//! 3. When the mask names `tags`: `ResolveTags` with key `wiki:<key>`, BEFORE
//!    the lookup, so a replay carries the same `ResolvedTag` rows (`tag`
//!    replays its own claim for the key, ADR-1643).
//! 4. `LookupWrite(key, UPDATE, fingerprint)`. A hit returns the recorded
//!    `meta` and the step 3 rows, with no read and no write.
//! 5. `GetWikiPage`. `NOT_FOUND` passes through.
//! 6. Patch: `expect_version` against the read, then `expect_body_sha256`
//!    against the stored body (`crate::patch::check_read`).
//! 7. Patch: count, size, replace (`crate::patch::apply`), then the scan over
//!    the result as `content`: a secret can form across the edge of `old`.
//! 8. The CAS write, `UpdateWikiPage`. A whole-field edit is NOT checked
//!    against the read first. A store `FAILED_PRECONDITION` carries
//!    `VERSION_MISMATCH:` only when the step 5 read showed another version
//!    (`keyed::version_refused`). `wiki` does not retry.

use prost_types::FieldMask;
use tonic::Status;
use yadgar_dial::Deadline;

use super::checks::{check_edit, edit_fields};
use super::keyed::{replayed_update, version_refused};
use super::{key_of, Wiki};
use crate::fingerprint;
use crate::patch;
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::wiki::v1 as db;
use crate::pb::yadgar::wikiapi::v1 as api;
use crate::scan::Fields;
use crate::size;

impl Wiki {
    /// The whole edit, steps 1 to 8, under the handler's telemetry record.
    pub(super) async fn edit(
        &self,
        req: api::EditWikiPageRequest,
        deadline: Deadline,
    ) -> Result<api::EditWikiPageResponse, Status> {
        let mask = check_edit(&req)?;
        self.scan.check(deadline, edit_fields(&req, &mask)).await?;
        let caller_fingerprint = fingerprint::edit_wiki_page(&req);
        let key = key_of(req.idempotency.as_ref()).to_string();
        let names = if mask.has("tags") {
            req.tags.clone()
        } else {
            Vec::new()
        };
        let resolved = self
            .resolve(deadline, req.scope.clone(), &key, names)
            .await?;
        if let Some(outcome) = self
            .look_up(
                deadline,
                &req.scope,
                &req.idempotency,
                db::WriteRpc::UpdateWikiPage,
                &caller_fingerprint,
            )
            .await?
        {
            // A replay: the recorded meta, the rows of step 3, and no
            // warning, because the recorded response holds meta only.
            let recorded = replayed_update(outcome)?;
            return Ok(api::EditWikiPageResponse {
                meta: recorded.meta,
                tags: resolved.tags,
                warnings: Vec::new(),
            });
        }
        let current = self.current(deadline, &req.scope, &req.id).await?;
        let read_version = current.meta.as_ref().map_or(0, |m| m.version);
        let mut page = db::WikiPage {
            meta: None,
            name: req.name,
            title: req.title,
            content: req.content,
            category: req.category,
            tags: resolved.ids,
            links: req.links,
        };
        if let Some(p) = req.patch.as_ref() {
            patch::check_read(
                read_version,
                req.expect_version,
                &current.content,
                &req.expect_body_sha256,
            )?;
            page.content = patch::apply(&current.content, p)?;
            let mut result = Fields::default();
            result.push("content", &page.content);
            self.scan.check(deadline, result).await?;
        }
        let written = (mask.has("content") || mask.has("patch")).then_some(page.content.len());
        let expect_version = req.expect_version;
        let sent = db::UpdateWikiPageRequest {
            idempotency: req.idempotency,
            scope: req.scope,
            id: req.id,
            expect_version,
            page: Some(page),
            update_mask: Some(FieldMask {
                paths: mask.for_store(),
            }),
            caller_fingerprint,
        };
        let answer = self
            .db(deadline, "UpdateWikiPage", sent, |mut c, r| async move {
                c.update_wiki_page(r).await
            })
            .await
            .map_err(|e| version_refused(e, "edit", Some(read_version), expect_version))?;
        Ok(api::EditWikiPageResponse {
            meta: answer.meta,
            tags: resolved.tags,
            warnings: written.map(size::warnings).unwrap_or_default(),
        })
    }

    /// Step 5: the page as it stands. `NOT_FOUND` passes through: an edit of a
    /// page that is not there, or out of reach, has nothing to write.
    async fn current(
        &self,
        deadline: Deadline,
        scope: &Option<Scope>,
        id: &str,
    ) -> Result<db::WikiPage, Status> {
        let sent = db::GetWikiPageRequest {
            scope: scope.clone(),
            id: id.to_string(),
        };
        let answer = self
            .db(deadline, "GetWikiPage", sent, |mut c, r| async move {
                c.get_wiki_page(r).await
            })
            .await?;
        answer.page.ok_or_else(|| {
            tracing::error!("wiki-db answered GetWikiPage with no page");
            Status::internal("the wiki store answered a read with no page")
        })
    }
}
