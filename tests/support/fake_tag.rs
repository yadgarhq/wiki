//! A scripted `TagService` on loopback, for what the D51 `TagStub` cannot do:
//! answer after a delay, name chosen ids, expand a name to an alias set, and
//! fail one RPC with a chosen status.
//!
//! Unscripted, `ResolveTags` answers one PROPOSED row per name with id
//! `yadgar:tag:<lower-case name>`, `BatchGetTags` answers one row per id
//! (named from `names`, else unnamed), and `ExpandTags` answers one expansion
//! per distinct lower-case name, from `expand`, else empty.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};
use yadgar_wiki::pb::yadgar::common::v1::Meta;
use yadgar_wiki::pb::yadgar::tag::v1::{ResolvedTag, Tag, TagExpansion, TagIdSet, TagStatus};
use yadgar_wiki::pb::yadgar::tagapi::v1 as api;
use yadgar_wiki::pb::yadgar::tagapi::v1::tag_service_server::{TagService, TagServiceServer};

/// One call the fake received.
#[derive(Debug, Clone)]
pub enum TagCall {
    Resolve(api::ResolveTagsRequest),
    BatchGet(api::BatchGetTagsRequest),
    Expand(api::ExpandTagsRequest),
}

#[derive(Default)]
struct State {
    delay: Duration,
    names: HashMap<String, String>,
    expand: HashMap<String, Vec<String>>,
    faults: HashMap<&'static str, (Code, String)>,
    calls: Vec<TagCall>,
}

/// A handle on the fake, kept by the test.
#[derive(Clone, Default)]
pub struct FakeTag(Arc<Mutex<State>>);

impl FakeTag {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Answer every call after `delay`.
    pub fn delay(self, delay: Duration) -> Self {
        self.state().delay = delay;
        self
    }

    /// `BatchGetTags` names `id` as `name`.
    pub fn named(self, id: &str, name: &str) -> Self {
        self.state().names.insert(id.into(), name.into());
        self
    }

    /// `ExpandTags` expands `name` to `ids`.
    pub fn expands(self, name: &str, ids: &[&str]) -> Self {
        self.state()
            .expand
            .insert(name.into(), ids.iter().map(|s| s.to_string()).collect());
        self
    }

    /// Answer `rpc` (`"ResolveTags"`, `"BatchGetTags"`, `"ExpandTags"`) with
    /// this status.
    pub fn fail(self, rpc: &'static str, code: Code, message: &str) -> Self {
        self.state().faults.insert(rpc, (code, message.into()));
        self
    }

    /// Every call so far.
    pub fn calls(&self) -> Vec<TagCall> {
        self.state().calls.clone()
    }

    /// Every `ExpandTags` request so far.
    pub fn expand_calls(&self) -> Vec<api::ExpandTagsRequest> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                TagCall::Expand(r) => Some(r),
                _ => None,
            })
            .collect()
    }

    /// Every `BatchGetTags` request so far.
    pub fn batch_get_calls(&self) -> Vec<api::BatchGetTagsRequest> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                TagCall::BatchGet(r) => Some(r),
                _ => None,
            })
            .collect()
    }

    /// Record `call`, wait the delay, and answer the fault if one is set.
    async fn enter(&self, rpc: &'static str, call: TagCall) -> Result<(), Status> {
        let (delay, fault) = {
            let mut state = self.state();
            state.calls.push(call);
            (state.delay, state.faults.get(rpc).cloned())
        };
        tokio::time::sleep(delay).await;
        match fault {
            Some((code, message)) => Err(Status::new(code, message)),
            None => Ok(()),
        }
    }

    /// Serve on loopback and return the endpoint, `http://127.0.0.1:<port>`.
    pub async fn serve(&self) -> String {
        let (listener, addr) = super::fake_db::loopback().await;
        let me = self.clone();
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(TagServiceServer::new(me))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        format!("http://{addr}")
    }
}

/// A row as tag answers it.
pub fn row(submitted: &str, id: &str) -> ResolvedTag {
    ResolvedTag {
        submitted: submitted.into(),
        canonical: submitted.to_lowercase(),
        status: TagStatus::Proposed as i32,
        id: id.into(),
        ..Default::default()
    }
}

fn refused(rpc: &str) -> Status {
    Status::unimplemented(format!("the fake tag does not serve {rpc}"))
}

#[tonic::async_trait]
impl TagService for FakeTag {
    async fn resolve_tags(
        &self,
        request: Request<api::ResolveTagsRequest>,
    ) -> Result<Response<api::ResolveTagsResponse>, Status> {
        let req = request.into_inner();
        self.enter("ResolveTags", TagCall::Resolve(req.clone()))
            .await?;
        let tags = req
            .tags
            .iter()
            .map(|n| row(n, &format!("yadgar:tag:{}", n.to_lowercase())))
            .collect();
        Ok(Response::new(api::ResolveTagsResponse { tags }))
    }

    async fn batch_get_tags(
        &self,
        request: Request<api::BatchGetTagsRequest>,
    ) -> Result<Response<api::BatchGetTagsResponse>, Status> {
        let req = request.into_inner();
        self.enter("BatchGetTags", TagCall::BatchGet(req.clone()))
            .await?;
        let names = self.state().names.clone();
        let tags = req
            .ids
            .into_iter()
            .map(|id| Tag {
                name: names.get(&id).cloned().unwrap_or_default(),
                meta: Some(Meta {
                    id,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect();
        Ok(Response::new(api::BatchGetTagsResponse {
            tags,
            unknown_ids: Vec::new(),
        }))
    }

    async fn expand_tags(
        &self,
        request: Request<api::ExpandTagsRequest>,
    ) -> Result<Response<api::ExpandTagsResponse>, Status> {
        let req = request.into_inner();
        self.enter("ExpandTags", TagCall::Expand(req.clone()))
            .await?;
        let expand = self.state().expand.clone();
        let mut expansions: Vec<TagExpansion> = Vec::new();
        for name in req.tags.iter().map(|n| n.to_lowercase()) {
            if expansions.iter().any(|e| e.name == name) {
                continue;
            }
            let ids = expand.get(&name).cloned().unwrap_or_default();
            expansions.push(TagExpansion {
                canonical_id: ids.first().cloned().unwrap_or_default(),
                name,
                ids: Some(TagIdSet { ids }),
            });
        }
        Ok(Response::new(api::ExpandTagsResponse { expansions }))
    }

    async fn list_tags(
        &self,
        _: Request<api::ListTagsRequest>,
    ) -> Result<Response<api::ListTagsResponse>, Status> {
        Err(refused("ListTags"))
    }

    async fn promote_tag(
        &self,
        _: Request<api::PromoteTagRequest>,
    ) -> Result<Response<api::PromoteTagResponse>, Status> {
        Err(refused("PromoteTag"))
    }

    async fn alias_tag(
        &self,
        _: Request<api::AliasTagRequest>,
    ) -> Result<Response<api::AliasTagResponse>, Status> {
        Err(refused("AliasTag"))
    }

    async fn retire_tag(
        &self,
        _: Request<api::RetireTagRequest>,
    ) -> Result<Response<api::RetireTagResponse>, Status> {
        Err(refused("RetireTag"))
    }
}
