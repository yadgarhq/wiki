//! An in-process fake `wiki-db` (`DbStub` in plans/the-wiki-module.md, W5),
//! served on loopback, and the wiring that points the REAL `wiki` handlers at
//! it and at the D51 `TagStub`.
//!
//! **STATEFUL, NOT SCRIPTED.** `assert_unknown_tag_proposed` reads the written
//! page back through `wiki`'s own `ReadWikiPage`, so a create must be readable
//! by id, and an edit with mask `["tags"]` must change what is read back. The
//! fake keeps rows in a map, applies a mask the way wiki-db does, runs the CAS
//! on `expect_version`, and keeps a CLAIM per key (rpc, caller fingerprint,
//! recorded outcome) so `LookupWrite` answers as wiki-db's does: a hit for the
//! same rpc and fingerprint, `INVALID_ARGUMENT` for another rpc or another
//! fingerprint, a miss (`outcome` unset, OK) for an unknown key.
//!
//! What `wiki` must be held to is what it SENDS and what it does with the
//! ANSWER, so every request is recorded, and any RPC can answer a chosen
//! status. `wiki-db` itself is NOT a dependency: it carries sqlx, and D4 keeps
//! sqlx out of this crate's tree, dev edges included (`tests/assembly.rs`).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status};
use yadgar_tag_contract::Stub;
use yadgar_wiki::pb::yadgar::common::v1::{Idempotency, Meta};
use yadgar_wiki::pb::yadgar::wiki::v1 as db;
use yadgar_wiki::pb::yadgar::wiki::v1::lookup_write_response::Outcome;
use yadgar_wiki::pb::yadgar::wiki::v1::wiki_db_service_server::{
    WikiDbService, WikiDbServiceServer,
};
use yadgar_wiki::scan::SecretScan;
use yadgar_wiki::service::Wiki;

/// The ceiling each test channel is dialled with: dial's floor. Loopback
/// answers in microseconds, so it never cuts a call that is not meant to be.
pub const CEILING: Duration = Duration::from_secs(14);

/// Every request the fake received, in arrival order.
#[derive(Debug, Clone)]
pub enum Seen {
    Create(db::CreateWikiPageRequest),
    Update(db::UpdateWikiPageRequest),
    Get(db::GetWikiPageRequest),
    BatchGet(db::BatchGetWikiPagesRequest),
    Delete(db::DeleteWikiPageRequest),
    List(db::ListWikiPagesRequest),
    Versions(db::ListWikiPageVersionsRequest),
    Version(db::GetWikiPageVersionRequest),
    Lookup(db::LookupWriteRequest),
    Search(db::SearchWikiPagesRequest),
    Section(db::GetWikiPageSectionRequest),
    PendingForgets(db::ListPendingForgetsRequest),
    RecordForget(db::RecordForgetEnqueuedRequest),
}

impl Seen {
    /// The RPC's name, as the fake's `fail` takes it.
    pub fn rpc(&self) -> &'static str {
        match self {
            Seen::Create(_) => "CreateWikiPage",
            Seen::Update(_) => "UpdateWikiPage",
            Seen::Get(_) => "GetWikiPage",
            Seen::BatchGet(_) => "BatchGetWikiPages",
            Seen::Delete(_) => "DeleteWikiPage",
            Seen::List(_) => "ListWikiPages",
            Seen::Versions(_) => "ListWikiPageVersions",
            Seen::Version(_) => "GetWikiPageVersion",
            Seen::Lookup(_) => "LookupWrite",
            Seen::Search(_) => "SearchWikiPages",
            Seen::Section(_) => "GetWikiPageSection",
            Seen::PendingForgets(_) => "ListPendingForgets",
            Seen::RecordForget(_) => "RecordForgetEnqueued",
        }
    }
}

/// One claimed key: the write rpc, the caller fingerprint, the outcome.
#[derive(Debug, Clone)]
struct Claim {
    rpc: i32,
    fingerprint: Vec<u8>,
    outcome: Outcome,
}

#[derive(Default)]
struct State {
    rows: BTreeMap<String, db::WikiPage>,
    seen: Vec<Seen>,
    claims: HashMap<String, Claim>,
    faults: HashMap<&'static str, (Code, String)>,
    /// What `ListWikiPages` answers when set, passed through as given.
    list: Option<Vec<db::WikiPageSummary>>,
    /// What `SearchWikiPages` answers, passed through as given (W10).
    hits: Vec<db::WikiHit>,
    /// When set, `SearchWikiPages` records the request and then never answers.
    hold_search: bool,
    next: u64,
    /// Tombstones by id: their version and whether the forget marker is set
    /// (WO10 (f2)). `ListPendingForgets` lists those whose marker is unset.
    tombstones: BTreeMap<String, (u64, bool)>,
    /// D9 on `CreateWikiPage` (queue QU11): a key seen before replays its
    /// page and writes nothing, as wiki-db does. Off unless a test asks.
    d9: Option<HashMap<String, db::CreateWikiPageResponse>>,
}

/// A handle on the fake's state, kept by the test.
#[derive(Clone, Default)]
pub struct FakeDb(Arc<Mutex<State>>);

macro_rules! of_kind {
    ($name:ident, $arm:ident, $ty:ty) => {
        /// Every request of this RPC so far.
        pub fn $name(&self) -> Vec<$ty> {
            self.seen()
                .into_iter()
                .filter_map(|s| match s {
                    Seen::$arm(r) => Some(r),
                    _ => None,
                })
                .collect()
        }
    };
}

impl FakeDb {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Every request so far.
    pub fn seen(&self) -> Vec<Seen> {
        self.state().seen.clone()
    }

    /// How many requests reached the fake.
    pub fn calls(&self) -> usize {
        self.state().seen.len()
    }

    /// The RPC names, in arrival order.
    pub fn rpcs(&self) -> Vec<&'static str> {
        self.seen().iter().map(Seen::rpc).collect()
    }

    of_kind!(creates, Create, db::CreateWikiPageRequest);
    of_kind!(updates, Update, db::UpdateWikiPageRequest);
    of_kind!(gets, Get, db::GetWikiPageRequest);
    of_kind!(batch_gets, BatchGet, db::BatchGetWikiPagesRequest);
    of_kind!(deletes, Delete, db::DeleteWikiPageRequest);
    of_kind!(lists, List, db::ListWikiPagesRequest);
    of_kind!(versions, Version, db::GetWikiPageVersionRequest);
    of_kind!(lookups, Lookup, db::LookupWriteRequest);
    of_kind!(searches, Search, db::SearchWikiPagesRequest);
    of_kind!(sections, Section, db::GetWikiPageSectionRequest);
    of_kind!(pending_lists, PendingForgets, db::ListPendingForgetsRequest);
    of_kind!(records, RecordForget, db::RecordForgetEnqueuedRequest);

    /// Stop answering `rpc` with the status [`FakeDb::fail`] set.
    pub fn heal(&self, rpc: &'static str) {
        self.state().faults.remove(rpc);
    }

    /// A tombstone at `version` whose forget marker is unset (WO10 (f2)).
    pub fn tombstone(&self, id: &str, version: u64) {
        self.state()
            .tombstones
            .insert(id.to_string(), (version, false));
    }

    /// The ids of the tombstones whose forget marker is set, in id order.
    pub fn marked(&self) -> Vec<String> {
        self.state()
            .tombstones
            .iter()
            .filter(|(_, (_, marked))| *marked)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Answer `rpc` (`"CreateWikiPage"`, `"UpdateWikiPage"`, ...) with this
    /// status from now on.
    pub fn fail(&self, rpc: &'static str, code: Code, message: &str) {
        self.state().faults.insert(rpc, (code, message.to_string()));
    }

    /// Store a page as wiki-db would have, at `version`, and return its id.
    pub fn seed(&self, id: &str, version: u64, content: &str, tags: &[&str]) -> String {
        let page = db::WikiPage {
            meta: Some(Meta {
                id: id.to_string(),
                version,
                ..Default::default()
            }),
            title: "seeded".into(),
            content: content.into(),
            tags: tags.iter().map(|t| t.to_string()).collect(),
            ..Default::default()
        };
        self.state().rows.insert(id.to_string(), page);
        id.to_string()
    }

    /// The stored page, if any.
    pub fn row(&self, id: &str) -> Option<db::WikiPage> {
        self.state().rows.get(id).cloned()
    }

    /// Record a claim for `key`, as an earlier write under it would have: the
    /// rpc, the caller fingerprint, and the outcome `LookupWrite` replays.
    pub fn claim(&self, key: &str, rpc: db::WriteRpc, fingerprint: Vec<u8>, outcome: Outcome) {
        self.state().claims.insert(
            key.to_string(),
            Claim {
                rpc: rpc as i32,
                fingerprint,
                outcome,
            },
        );
    }

    /// Replay a create under a key seen before, as wiki-db's D9 does.
    pub fn keep_d9(&self) {
        self.state().d9 = Some(HashMap::new());
    }

    /// How many pages are stored.
    pub fn rows(&self) -> usize {
        self.state().rows.len()
    }

    /// Make `ListWikiPages` answer these summaries.
    pub fn list_answers(&self, summaries: Vec<db::WikiPageSummary>) {
        self.state().list = Some(summaries);
    }

    /// Make `SearchWikiPages` answer these hits, in this order (W10).
    pub fn search_answers(&self, hits: Vec<db::WikiHit>) {
        self.state().hits = hits;
    }

    /// Make `SearchWikiPages` hold: it records the request and never answers,
    /// so only a bound (the caller's deadline or the ceiling) ends the call.
    pub fn hold_searches(&self) {
        self.state().hold_search = true;
    }

    fn record(&self, seen: Seen) -> Result<(), Status> {
        let rpc = seen.rpc();
        let mut state = self.state();
        state.seen.push(seen);
        match state.faults.get(rpc) {
            Some((code, message)) => Err(Status::new(*code, message.clone())),
            None => Ok(()),
        }
    }

    /// Record a successful write's claim, so a later lookup replays it.
    fn keep(&self, key: &str, rpc: db::WriteRpc, fingerprint: &[u8], outcome: Outcome) {
        if !key.is_empty() {
            self.claim(key, rpc, fingerprint.to_vec(), outcome);
        }
    }
}

/// Apply the masked fields of `from` to `to`, as wiki-db does.
fn apply(to: &mut db::WikiPage, from: db::WikiPage, paths: &[String]) {
    for path in paths {
        match path.as_str() {
            "name" => to.name.clone_from(&from.name),
            "title" => to.title.clone_from(&from.title),
            "content" => to.content.clone_from(&from.content),
            "category" => to.category.clone_from(&from.category),
            "tags" => to.tags.clone_from(&from.tags),
            "links" => to.links.clone_from(&from.links),
            _ => {}
        }
    }
}

fn summary(page: &db::WikiPage) -> db::WikiPageSummary {
    let meta = page.meta.clone().unwrap_or_default();
    db::WikiPageSummary {
        id: meta.id,
        version: meta.version,
        title: page.title.clone(),
        tags: page.tags.clone(),
        content_bytes: page.content.len() as u64,
        ..Default::default()
    }
}

fn key_of(idempotency: Option<&Idempotency>) -> &str {
    idempotency.map_or("", |i| i.key.as_str())
}

fn version_of(page: &db::WikiPage) -> u64 {
    page.meta.as_ref().map_or(0, |m| m.version)
}

#[tonic::async_trait]
impl WikiDbService for FakeDb {
    async fn create_wiki_page(
        &self,
        request: Request<db::CreateWikiPageRequest>,
    ) -> Result<Response<db::CreateWikiPageResponse>, Status> {
        self.record(Seen::Create(request.get_ref().clone()))?;
        let req = request.into_inner();
        let mut state = self.state();
        let key = key_of(req.idempotency.as_ref()).to_string();
        if let Some(done) = state.d9.as_ref().and_then(|d| d.get(&key)) {
            return Ok(Response::new(done.clone()));
        }
        state.next += 1;
        let mut page = req.page.unwrap_or_default();
        let mut meta = page.meta.take().unwrap_or_default();
        meta.id = format!("yadgar:wiki:{}", state.next);
        meta.version = 1;
        page.meta = Some(meta.clone());
        state.rows.insert(meta.id.clone(), page);
        let answer = db::CreateWikiPageResponse { meta: Some(meta) };
        if let Some(d9) = state.d9.as_mut() {
            d9.insert(key, answer.clone());
        }
        Ok(Response::new(answer))
    }

    async fn update_wiki_page(
        &self,
        request: Request<db::UpdateWikiPageRequest>,
    ) -> Result<Response<db::UpdateWikiPageResponse>, Status> {
        self.record(Seen::Update(request.get_ref().clone()))?;
        let req = request.into_inner();
        let answer = {
            let mut state = self.state();
            let row = state
                .rows
                .get_mut(&req.id)
                .filter(|r| version_of(r) == req.expect_version)
                .ok_or_else(|| Status::failed_precondition("the page was not updated"))?;
            let paths = req.update_mask.clone().map(|m| m.paths).unwrap_or_default();
            apply(row, req.page.clone().unwrap_or_default(), &paths);
            let meta = row.meta.get_or_insert_with(Meta::default);
            meta.version += 1;
            db::UpdateWikiPageResponse {
                meta: Some(meta.clone()),
            }
        };
        self.keep(
            key_of(req.idempotency.as_ref()),
            db::WriteRpc::UpdateWikiPage,
            &req.caller_fingerprint,
            Outcome::Update(answer.clone()),
        );
        Ok(Response::new(answer))
    }

    async fn get_wiki_page(
        &self,
        request: Request<db::GetWikiPageRequest>,
    ) -> Result<Response<db::GetWikiPageResponse>, Status> {
        self.record(Seen::Get(request.get_ref().clone()))?;
        let page = self
            .state()
            .rows
            .get(&request.get_ref().id)
            .cloned()
            .ok_or_else(|| Status::not_found("no such page"))?;
        Ok(Response::new(db::GetWikiPageResponse { page: Some(page) }))
    }

    async fn batch_get_wiki_pages(
        &self,
        request: Request<db::BatchGetWikiPagesRequest>,
    ) -> Result<Response<db::BatchGetWikiPagesResponse>, Status> {
        self.record(Seen::BatchGet(request.get_ref().clone()))?;
        let state = self.state();
        let pages = request
            .get_ref()
            .ids
            .iter()
            .filter_map(|id| state.rows.get(id).cloned())
            .collect();
        Ok(Response::new(db::BatchGetWikiPagesResponse { pages }))
    }

    async fn delete_wiki_page(
        &self,
        request: Request<db::DeleteWikiPageRequest>,
    ) -> Result<Response<db::DeleteWikiPageResponse>, Status> {
        self.record(Seen::Delete(request.get_ref().clone()))?;
        let req = request.into_inner();
        {
            let mut state = self.state();
            if state.rows.get(&req.id).map(version_of) != Some(req.expect_version) {
                return Err(Status::failed_precondition("the page was not deleted"));
            }
            state.rows.remove(&req.id);
        }
        self.keep(
            key_of(req.idempotency.as_ref()),
            db::WriteRpc::DeleteWikiPage,
            &req.caller_fingerprint,
            Outcome::Delete(db::DeleteWikiPageResponse {}),
        );
        Ok(Response::new(db::DeleteWikiPageResponse {}))
    }

    async fn list_wiki_pages(
        &self,
        request: Request<db::ListWikiPagesRequest>,
    ) -> Result<Response<db::ListWikiPagesResponse>, Status> {
        self.record(Seen::List(request.get_ref().clone()))?;
        let state = self.state();
        let pages = match &state.list {
            Some(summaries) => summaries.clone(),
            None => state.rows.values().map(summary).collect(),
        };
        Ok(Response::new(db::ListWikiPagesResponse {
            pages,
            next_page_token: String::new(),
        }))
    }

    async fn list_wiki_page_versions(
        &self,
        request: Request<db::ListWikiPageVersionsRequest>,
    ) -> Result<Response<db::ListWikiPageVersionsResponse>, Status> {
        self.record(Seen::Versions(request.get_ref().clone()))?;
        Ok(Response::new(db::ListWikiPageVersionsResponse::default()))
    }

    async fn get_wiki_page_version(
        &self,
        request: Request<db::GetWikiPageVersionRequest>,
    ) -> Result<Response<db::GetWikiPageVersionResponse>, Status> {
        self.record(Seen::Version(request.get_ref().clone()))?;
        let req = request.into_inner();
        let mut page = self
            .state()
            .rows
            .get(&req.id)
            .cloned()
            .ok_or_else(|| Status::not_found("no such page"))?;
        if let Some(meta) = page.meta.as_mut() {
            meta.version = req.version;
        }
        Ok(Response::new(db::GetWikiPageVersionResponse {
            page: Some(page),
        }))
    }

    /// wiki-db's decision: an unknown key is a miss (OK, no outcome); a key
    /// claimed for another rpc, or by another caller fingerprint, is
    /// `INVALID_ARGUMENT`; a match replays the recorded outcome.
    async fn lookup_write(
        &self,
        request: Request<db::LookupWriteRequest>,
    ) -> Result<Response<db::LookupWriteResponse>, Status> {
        self.record(Seen::Lookup(request.get_ref().clone()))?;
        let req = request.into_inner();
        let claim = self
            .state()
            .claims
            .get(key_of(req.idempotency.as_ref()))
            .cloned();
        let outcome = match claim {
            None => None,
            Some(c) if c.rpc != req.rpc => {
                return Err(Status::invalid_argument(
                    "DIFFERENT_OPERATION: the key was used for another write",
                ))
            }
            Some(c) if c.fingerprint != req.caller_fingerprint => {
                return Err(Status::invalid_argument(
                    "DIFFERENT_REQUEST: the key was used for another request",
                ))
            }
            Some(c) => Some(c.outcome),
        };
        Ok(Response::new(db::LookupWriteResponse { outcome }))
    }

    /// The hits a test scripted, as given: the fake does no ranking.
    async fn search_wiki_pages(
        &self,
        request: Request<db::SearchWikiPagesRequest>,
    ) -> Result<Response<db::SearchWikiPagesResponse>, Status> {
        self.record(Seen::Search(request.get_ref().clone()))?;
        if self.state().hold_search {
            std::future::pending::<()>().await;
        }
        let hits = self.state().hits.clone();
        Ok(Response::new(db::SearchWikiPagesResponse { hits }))
    }

    /// The whole stored content as the section, under the asked anchor: the
    /// splitter is wiki-db's (W9), and `wiki` passes its answer through.
    async fn get_wiki_page_section(
        &self,
        request: Request<db::GetWikiPageSectionRequest>,
    ) -> Result<Response<db::GetWikiPageSectionResponse>, Status> {
        self.record(Seen::Section(request.get_ref().clone()))?;
        let req = request.into_inner();
        let page = self
            .state()
            .rows
            .get(&req.id)
            .cloned()
            .ok_or_else(|| Status::not_found("no such section"))?;
        Ok(Response::new(db::GetWikiPageSectionResponse {
            id: req.id,
            version: version_of(&page),
            heading_path: vec![page.title.clone()],
            anchor: req.anchor,
            content: page.content,
        }))
    }

    /// wiki-db's list (WO10 (f2)): unmarked tombstones in id order, keyset on
    /// the token, 0 -> 50 and above 500 -> 500, as wiki-db bounds it.
    async fn list_pending_forgets(
        &self,
        request: Request<db::ListPendingForgetsRequest>,
    ) -> Result<Response<db::ListPendingForgetsResponse>, Status> {
        self.record(Seen::PendingForgets(request.get_ref().clone()))?;
        let req = request.into_inner();
        let size = match req.page_size {
            0 => 50,
            n if n > 500 => 500,
            n => usize::try_from(n).map_err(|_| Status::invalid_argument("page_size"))?,
        };
        let state = self.state();
        let mut rest = state
            .tombstones
            .iter()
            .filter(|(id, (_, marked))| !marked && id.as_str() > req.page_token.as_str())
            .map(|(id, (version, _))| db::PendingForget {
                id: id.clone(),
                version: *version,
            });
        let pages: Vec<_> = rest.by_ref().take(size).collect();
        let next_page_token = match (pages.last(), rest.next()) {
            (Some(last), Some(_)) => last.id.clone(),
            _ => String::new(),
        };
        Ok(Response::new(db::ListPendingForgetsResponse {
            pages,
            next_page_token,
        }))
    }

    /// wiki-db's record (WO10 (f2)): sets the marker of a tombstone at that
    /// version; a repeat is OK.
    async fn record_forget_enqueued(
        &self,
        request: Request<db::RecordForgetEnqueuedRequest>,
    ) -> Result<Response<db::RecordForgetEnqueuedResponse>, Status> {
        self.record(Seen::RecordForget(request.get_ref().clone()))?;
        let req = request.into_inner();
        let mut state = self.state();
        match state.tombstones.get_mut(&req.id) {
            None => Err(Status::not_found("no such wiki page")),
            Some((version, _)) if *version != req.version => {
                Err(Status::failed_precondition("another version"))
            }
            Some((_, marked)) => {
                *marked = true;
                Ok(Response::new(db::RecordForgetEnqueuedResponse {}))
            }
        }
    }
}

/// Bind FIRST, then serve the bound listener: picking a port and reopening it
/// leaves a window in which something else takes it.
pub async fn loopback() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port");
    let addr = listener.local_addr().expect("its address");
    (listener, addr)
}

/// Serve `db` on loopback and return its address.
pub async fn serve(db: FakeDb) -> SocketAddr {
    let (listener, addr) = loopback().await;
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(WikiDbServiceServer::new(db))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    addr
}

/// A cleartext channel to a loopback port, through the same
/// `upstream::connect` `main` uses.
pub async fn channel(port: u16) -> Channel {
    yadgar_wiki::upstream::connect("127.0.0.1", port, None, CEILING)
        .await
        .expect("a loopback dial")
}

/// The secret scanner at the deadline `chart/values.yaml` ships.
pub fn secret_scan() -> SecretScan {
    SecretScan::new(Duration::from_millis(1000)).expect("the scanner builds")
}

/// The port of a URI the contract stub hands out, `http://127.0.0.1:<port>`.
pub fn port_of(endpoint: &str) -> u16 {
    endpoint
        .rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .expect("the stub's endpoint ends in a port")
}

/// The real `wiki` handlers over `db` and the tag service at `endpoint`.
pub async fn wiki_over(db: &FakeDb, endpoint: &str) -> Wiki {
    let addr = serve(db.clone()).await;
    Wiki::new(
        channel(addr.port()).await,
        CEILING,
        channel(port_of(endpoint)).await,
        CEILING,
        secret_scan(),
    )
}

/// The real `wiki` handlers, wired to a fresh fake wiki-db and a fresh D51
/// `TagStub`.
pub struct Rig {
    pub wiki: Wiki,
    pub db: FakeDb,
    pub stub: Stub,
}

pub async fn rig() -> Rig {
    let db = FakeDb::default();
    let stub = Stub::start().await.expect("the tag stub starts");
    let wiki = wiki_over(&db, &stub.endpoint()).await;
    Rig { wiki, db, stub }
}
