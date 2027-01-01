//! The eight `WikiService` handlers. The trait implementation is here; the
//! edit order is in `edit`, the remove order in `keyed`, the tag flow in
//! `tags`, and the request-only checks in `checks`.
//!
//! Each handler opens its telemetry record first, refuses `write`'s client
//! leaf (yaadgaar #1289), checks what the logic tier refuses before any
//! upstream call, then makes its calls under one `Deadline` (ADR-1019).

use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::caller::{refuse, WRITE_CALLER};
use super::checks::{check_create, check_page_size, create_fields, write_key};
use super::tags::{distinct, Filter};
use super::{observed, one, tel_scope, Wiki, SERVICE};
use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::wiki::v1 as db;
use crate::pb::yadgar::wikiapi::v1 as api;
use crate::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;
use crate::size;

/// Refuse `write`'s client leaf on `rpc` (yaadgaar #1289). `write` reaches
/// this port for `ApplyQueuedWrite` alone; every `WikiService` verb but the
/// gateway-only `SubmitWikiPage` runs this first.
fn refuse_write(rpc: &'static str, caller: Option<&str>) -> Result<(), Status> {
    refuse(rpc, WRITE_CALLER, caller)
}

#[tonic::async_trait]
impl WikiService for Wiki {
    async fn create_wiki_page(
        &self,
        request: Request<api::CreateWikiPageRequest>,
    ) -> Result<Response<api::CreateWikiPageResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "CreateWikiPage",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            refuse_write("CreateWikiPage", caller.as_deref())?;
            self.create(deadline, req).await
        })
        .await
    }

    /// Queues a create (queue QU11). The peer's verified common name is read
    /// here, before the request is consumed, and the gate in `caller`
    /// decides.
    async fn submit_wiki_page(
        &self,
        request: Request<api::SubmitWikiPageRequest>,
    ) -> Result<Response<api::SubmitWikiPageResponse>, Status> {
        self.submit_wiki_page_as(caller_common_name(&request).as_deref(), request)
            .await
    }

    async fn read_wiki_page(
        &self,
        request: Request<api::ReadWikiPageRequest>,
    ) -> Result<Response<api::ReadWikiPageResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ReadWikiPage",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            refuse_write("ReadWikiPage", caller.as_deref())?;
            if !req.anchor.is_empty() {
                return self.section(deadline, req).await;
            }
            // Version 0 reads the head; any other value reads that version.
            let page = if req.version == 0 {
                let sent = db::GetWikiPageRequest {
                    scope: req.scope.clone(),
                    id: req.id,
                };
                self.db(deadline, "GetWikiPage", sent, |mut c, r| async move {
                    c.get_wiki_page(r).await
                })
                .await?
                .page
            } else {
                let sent = db::GetWikiPageVersionRequest {
                    scope: req.scope.clone(),
                    id: req.id,
                    version: req.version,
                };
                self.db(
                    deadline,
                    "GetWikiPageVersion",
                    sent,
                    |mut c, r| async move { c.get_wiki_page_version(r).await },
                )
                .await?
                .page
            };
            let ids = distinct(page.iter().flat_map(|p| &p.tags));
            let named = self.name(deadline, req.scope, ids).await;
            Ok(api::ReadWikiPageResponse {
                page,
                tag_rows: named.tag_rows,
                warnings: named.warnings,
                section: None,
            })
        })
        .await
    }

    async fn batch_read_wiki_pages(
        &self,
        request: Request<api::BatchReadWikiPagesRequest>,
    ) -> Result<Response<api::BatchReadWikiPagesResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "BatchReadWikiPages",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(
            call,
            |r: &api::BatchReadWikiPagesResponse| r.pages.len(),
            async move {
                refuse_write("BatchReadWikiPages", caller.as_deref())?;
                let sent = db::BatchGetWikiPagesRequest {
                    scope: req.scope.clone(),
                    ids: req.ids,
                };
                let answer = self
                    .db(deadline, "BatchGetWikiPages", sent, |mut c, r| async move {
                        c.batch_get_wiki_pages(r).await
                    })
                    .await?;
                let ids = distinct(answer.pages.iter().flat_map(|p| &p.tags));
                let named = self.name(deadline, req.scope, ids).await;
                Ok(api::BatchReadWikiPagesResponse {
                    pages: answer.pages,
                    tag_rows: named.tag_rows,
                    warnings: named.warnings,
                })
            },
        )
        .await
    }

    async fn find_wiki_pages(
        &self,
        request: Request<api::FindWikiPagesRequest>,
    ) -> Result<Response<api::FindWikiPagesResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "FindWikiPages",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(
            call,
            |r: &api::FindWikiPagesResponse| r.pages.len(),
            async move {
                refuse_write("FindWikiPages", caller.as_deref())?;
                check_page_size(req.page_size)?;
                // The tag filter first, failing closed (ADR-1799, WO19).
                let require_tags = match self
                    .expand(deadline, req.scope.clone(), req.require_tags)
                    .await?
                {
                    Filter::Sets(sets) => sets,
                    Filter::Nothing => return Ok(api::FindWikiPagesResponse::default()),
                };
                let sent = db::ListWikiPagesRequest {
                    scope: req.scope.clone(),
                    page_size: req.page_size,
                    page_token: req.page_token,
                    name: req.name,
                    require_tags,
                };
                let answer = self
                    .db(deadline, "ListWikiPages", sent, |mut c, r| async move {
                        c.list_wiki_pages(r).await
                    })
                    .await?;
                let ids = distinct(answer.pages.iter().flat_map(|p| &p.tags));
                let named = self.name(deadline, req.scope, ids).await;
                Ok(api::FindWikiPagesResponse {
                    pages: answer.pages,
                    next_page_token: answer.next_page_token,
                    tag_rows: named.tag_rows,
                    warnings: named.warnings,
                })
            },
        )
        .await
    }

    async fn list_wiki_page_versions(
        &self,
        request: Request<api::ListWikiPageVersionsRequest>,
    ) -> Result<Response<api::ListWikiPageVersionsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ListWikiPageVersions",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(
            call,
            |r: &api::ListWikiPageVersionsResponse| r.versions.len(),
            async move {
                refuse_write("ListWikiPageVersions", caller.as_deref())?;
                let sent = db::ListWikiPageVersionsRequest {
                    scope: req.scope,
                    id: req.id,
                    page_size: req.page_size,
                    page_token: req.page_token,
                };
                let answer = self
                    .db(
                        deadline,
                        "ListWikiPageVersions",
                        sent,
                        |mut c, r| async move { c.list_wiki_page_versions(r).await },
                    )
                    .await?;
                Ok(api::ListWikiPageVersionsResponse {
                    versions: answer.versions,
                    next_page_token: answer.next_page_token,
                })
            },
        )
        .await
    }

    async fn edit_wiki_page(
        &self,
        request: Request<api::EditWikiPageRequest>,
    ) -> Result<Response<api::EditWikiPageResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "EditWikiPage",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            refuse_write("EditWikiPage", caller.as_deref())?;
            self.edit(req, deadline).await
        })
        .await
    }

    async fn remove_wiki_page(
        &self,
        request: Request<api::RemoveWikiPageRequest>,
    ) -> Result<Response<api::RemoveWikiPageResponse>, Status> {
        let deadline = Deadline::of(&request);
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "RemoveWikiPage",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            refuse_write("RemoveWikiPage", caller.as_deref())?;
            self.remove(req, deadline).await
        })
        .await
    }
}

impl Wiki {
    /// `ReadWikiPage` with an `anchor` (W10; ADR-1679): one
    /// `GetWikiPageSection` on the head, whose answer is the response's
    /// `section`. wiki-db cuts the section (W9) and refuses an anchor the page
    /// does not have. An anchor with a non-zero `version` is refused here,
    /// before any call (wikiapi.proto `ReadWikiPageRequest.anchor`): a section
    /// is cut from the head only. A section carries no tags, so `tag` is not
    /// called and `page`, `tag_rows` and `warnings` stay empty.
    async fn section(
        &self,
        deadline: Deadline,
        req: api::ReadWikiPageRequest,
    ) -> Result<api::ReadWikiPageResponse, Status> {
        if req.version != 0 {
            return Err(Status::invalid_argument(
                "anchor reads the current version: send version 0 with an anchor",
            ));
        }
        let sent = db::GetWikiPageSectionRequest {
            scope: req.scope,
            id: req.id,
            anchor: req.anchor,
        };
        let section = self
            .db(
                deadline,
                "GetWikiPageSection",
                sent,
                |mut c, r| async move { c.get_wiki_page_section(r).await },
            )
            .await?;
        Ok(api::ReadWikiPageResponse {
            section: Some(section),
            ..Default::default()
        })
    }

    /// The `CreateWikiPage` path (W5): the logic tier's refusals, the secret
    /// scan, `ResolveTags`, then wiki-db. `CreateWikiPage` runs it for the
    /// gateway and `ApplyQueuedWrite` for `write`, with the job's `Scope` and
    /// key (queue QU11), so the two cannot drift.
    pub(super) async fn create(
        &self,
        deadline: Deadline,
        req: api::CreateWikiPageRequest,
    ) -> Result<api::CreateWikiPageResponse, Status> {
        let key = write_key(req.idempotency.as_ref())?.to_string();
        check_create(&req)?;
        // The scan before any upstream call, ResolveTags included: a
        // refused write adds no PROPOSED tag (ADR-1672, ADR-1702 QQ6).
        self.scan.check(deadline, create_fields(&req)).await?;
        let resolved = self
            .resolve(deadline, req.scope.clone(), &key, req.tags)
            .await?;
        let written = req.content.len();
        // Only the two Meta fields the caller may state (ADR-1621);
        // wiki-db assigns every other one.
        let sent = db::CreateWikiPageRequest {
            idempotency: req.idempotency,
            scope: req.scope,
            page: Some(db::WikiPage {
                meta: Some(Meta {
                    visibility: req.visibility,
                    team_id: req.team_id,
                    ..Default::default()
                }),
                name: req.name,
                title: req.title,
                content: req.content,
                category: req.category,
                tags: resolved.ids,
                links: req.links,
            }),
        };
        let answer = self
            .db(deadline, "CreateWikiPage", sent, |mut c, r| async move {
                c.create_wiki_page(r).await
            })
            .await?;
        Ok(api::CreateWikiPageResponse {
            meta: answer.meta,
            tags: resolved.tags,
            warnings: size::warnings(written),
        })
    }
}
