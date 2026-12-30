//! `POST /{owner}/{repo}/api/content-fetch`: fetch refs of a remote in two steps, first
//! the history and then the selected contents.
//!
//! The work runs as a task in a private directory. One compare-and-swap publishes the
//! pack, the refs and the record of the absent blobs, so a fetch that fails changes nothing.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;
use tracing::Instrument;
use walgit_config::{Config, ContentFetchConfig, Role};
use walgit_git::content_fetch::{FetchError, Scratch, Watch};
use walgit_git::content_rule::{ContentRule, PathList, missing_contents, select_contents};
use walgit_git::content_test::{Refusals, refused_contents};
use walgit_git::live_packs::live_packs;
use walgit_git::remote_access::{
    Credential, Limit, OpenRemote, RemoteAccess, RemoteError, RemoteUrl, base_command_in,
};
use walgit_git::special_files::SpecialFiles;
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::stored_contents::objects_of_tips;
use walgit_git::{AbsentMode, AbsentSet, GitError, IngestedPack, ObjectId, RefView, RepoId};
use walgit_proto::v1::{ContentRange, Manifest, RefTransaction, RefUpdate};
use walgit_store::util::backoff;
use walgit_wal::tasks::{TaskState, draining};
use walgit_wal::{
    AbsentRecord, AbsentUpdate, Begin, Needs, RefError, RepoHandle, Reporter, WalError,
};

use crate::AppState;
use crate::error::ApiError;
use crate::guarded_push::NewRefusals;
use crate::needed_contents::needs_of;
use crate::remote_refs::access_dir;

/// The kind of the task. `ops.rs` does not know it: its handler logs all parameters.
const TASK_KIND: &str = "content-fetch";
const MAX_BODY: usize = 1024 * 1024;
const MAX_REFS: usize = 1000;
/// Only the server makes refs below this name.
const STAGING: &str = "refs/staging/";
const MAX_ATTEMPTS: u32 = 10;
/// How often the work looks for a drain.
const POLL: Duration = Duration::from_millis(200);

/// Fetches at the same time on this host. The private directories are outside the eviction
/// of the cache, so all repositories share one limit.
pub(crate) const MAX_FETCHES: usize = 4;

/// No `Debug`: the credential must not get into a log.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FetchBody {
    remote: String,
    #[serde(default)]
    credential: Credential,
    refs: Vec<RefBody>,
    #[serde(default)]
    paths: Option<Vec<String>>,
    #[serde(default)]
    limits: LimitsBody,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RefBody {
    name: String,
    sha: String,
    /// Empty: the ref must not exist.
    expected_old: String,
    #[serde(default)]
    content_from: Option<String>,
    /// `false`: the ref gets no contents. Absent: `true`.
    #[serde(default)]
    contents: Option<bool>,
    #[serde(default)]
    rewrite: Rewrite,
}

/// What to do with a move that is not a fast-forward.
#[derive(Deserialize, Clone, Copy, Default, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Rewrite {
    /// The ref stays. A staging ref gets the new commit without contents.
    #[default]
    Stage,
    /// The ref moves.
    Accept,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct LimitsBody {
    max_bytes: Option<u64>,
    timeout_seconds: Option<u64>,
}

/// A checked request. No `Debug`: it has the credential.
pub struct FetchRequest {
    pub remote: RemoteUrl,
    pub credential: Credential,
    pub refs: Vec<FetchRef>,
    /// Checked patterns. `None`: the saved list applies.
    pub paths: Option<Vec<String>>,
    pub max_bytes: u64,
    pub timeout: Duration,
    /// Name of the caller, for the ref policy and the log entry.
    pub principal: String,
    /// Program for `ssh://` remotes.
    pub ssh: PathBuf,
}

pub struct FetchRef {
    pub name: String,
    pub sha: ObjectId,
    pub expected_old: Option<ObjectId>,
    /// The first commit with contents. `None`: the ref gets no contents.
    pub content_from: Option<ObjectId>,
    pub rewrite: Rewrite,
}

/// Why a fetch gave no result. The text is a constant, a ref name or an object ID: never
/// a path and never output of `git`.
#[derive(Debug)]
pub struct FetchFailure {
    pub code: &'static str,
    pub status: u16,
    pub text: String,
}

impl FetchFailure {
    pub(crate) fn new(code: &'static str, status: u16, text: impl Into<String>) -> Self {
        let text = text.into();
        Self { code, status, text }
    }

    fn invalid(text: impl Into<String>) -> Self {
        Self::new("invalid_request", 400, text)
    }

    /// The cause goes only to the log.
    fn internal(cause: &dyn fmt::Display) -> Self {
        tracing::warn!(error = %cause, "content fetch: internal error");
        Self::new("internal", 500, "internal error")
    }
}

impl fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.text)
    }
}

impl IntoResponse for FetchFailure {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = (status, self.to_string()).into_response();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            let headers = response.headers_mut();
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("15"));
        }
        response
    }
}

impl From<RemoteError> for FetchFailure {
    fn from(e: RemoteError) -> Self {
        let status = match &e {
            RemoteError::Invalid(_) => 400,
            RemoteError::Refused(_) => 422,
            RemoteError::Failed(_) => 502,
            RemoteError::Limit(Limit::Time) => 504,
            RemoteError::Limit(_) => 413,
            RemoteError::Local(_) => return Self::internal(&e),
        };
        Self::new(e.code(), status, e.to_string())
    }
}

/// Why an attempt ended without a result.
enum Stop {
    Failed(FetchFailure),
    /// The host drains.
    Drain,
    /// Another writer changed the record: calculate again.
    RecordChanged,
}

impl From<FetchFailure> for Stop {
    fn from(e: FetchFailure) -> Self {
        Stop::Failed(e)
    }
}

impl From<RemoteError> for Stop {
    fn from(e: RemoteError) -> Self {
        Stop::Failed(e.into())
    }
}

impl From<GitError> for Stop {
    fn from(e: GitError) -> Self {
        match e {
            // The walk can see the deadline before `bounded` does.
            GitError::TimeLimit => RemoteError::Limit(Limit::Time).into(),
            // The walk needs all live packs.
            GitError::AbsentPack { .. } => wrong_host().into(),
            e => Stop::Failed(FetchFailure::internal(&e)),
        }
    }
}

impl From<std::io::Error> for Stop {
    fn from(e: std::io::Error) -> Self {
        Stop::Failed(FetchFailure::internal(&e))
    }
}

impl From<WalError> for Stop {
    fn from(e: WalError) -> Self {
        match e {
            WalError::AbsentConflict => Stop::RecordChanged,
            WalError::TooLarge { .. } => Stop::Failed(wrong_host()),
            e => Stop::Failed(FetchFailure::internal(&e)),
        }
    }
}

impl From<FetchError> for Stop {
    fn from(e: FetchError) -> Self {
        Stop::Failed(match e {
            FetchError::Interrupted => return Stop::Drain,
            FetchError::Remote(e) => e.into(),
            FetchError::Git(e) => FetchFailure::internal(&e),
            FetchError::InvalidPack(e) => bad_objects(&e),
            FetchError::FilterUnsupported => {
                FetchFailure::new("filter_unsupported", 422, "the remote ignores the filter")
            }
            FetchError::TooLarge => FetchFailure::new("limit_exceeded", 413, "size limit reached"),
        })
    }
}

/// The objects of the remote are damaged or not complete. The cause goes only to the log.
fn bad_objects(cause: &GitError) -> FetchFailure {
    tracing::warn!(error = %cause, "content fetch: the received objects are not valid");
    FetchFailure::new("remote_failed", 502, "the received objects are not valid")
}

pub(crate) fn wrong_host() -> FetchFailure {
    let text = "this host does not write the repository";
    FetchFailure::new("wrong_host", 503, text)
}

pub async fn content_fetch(
    State(st): State<Arc<AppState>>,
    Path((owner, repo)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let principal = match st.auth.require_write(&headers).await {
        Ok(p) => p,
        Err(e) => return crate::web::api::auth_err(e).into_response(),
    };
    let id = match RepoId::new(&owner, &repo) {
        Ok(id) => id,
        Err(e) => return ApiError::NotFound(e.to_string()).into_response(),
    };
    let req = match read_request(&st.cfg, &id, principal.name, body).await {
        Ok(req) => req,
        Err(e) => return e.into_response(),
    };
    let handle = match st.registry.open(&id).await {
        Ok(handle) => handle,
        Err(WalError::NotFound) => {
            return ApiError::NotFound("repository not found".into()).into_response();
        }
        Err(e) => return FetchFailure::internal(&e).into_response(),
    };
    match start(st, handle, req) {
        Ok(task) => crate::sse::task_stream(task),
        Err(e) => e.into_response(),
    }
}

async fn read_request(
    cfg: &Config,
    id: &RepoId,
    principal: String,
    body: Body,
) -> Result<FetchRequest, FetchFailure> {
    check_host(cfg, id)?;
    let bytes = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|_| FetchFailure::new("limit_exceeded", 413, "body larger than 1 MiB"))?;
    // The text of a JSON error repeats the wrong value, which can be the credential.
    let body: FetchBody = serde_json::from_slice(&bytes).map_err(|e| {
        let (line, column) = (e.line(), e.column());
        FetchFailure::invalid(format!(
            "the body is not valid at line {line} column {column}"
        ))
    })?;
    FetchRequest::check(body, &cfg.content_fetch, principal)
}

/// A fetch is a write, so the rules for a push apply (D28, D29). A fetch can take longer
/// than the grace of a drain, so a host that drains starts none.
pub(crate) fn check_host(cfg: &Config, id: &RepoId) -> Result<(), FetchFailure> {
    if draining() {
        return Err(FetchFailure::new("draining", 503, "the host drains"));
    }
    let placement = &cfg.placement;
    let writer = !cfg.has_role(Role::Maintain) || placement.maintains(id.owner(), id.name());
    if !placement.serves(id.owner(), id.name()) || !writer {
        return Err(wrong_host());
    }
    Ok(())
}

/// Starts the task, or finds the running task of an equal request.
fn start(
    st: Arc<AppState>,
    handle: Arc<RepoHandle>,
    req: FetchRequest,
) -> Result<Arc<TaskState>, FetchFailure> {
    if !handle.serve_fits() {
        return Err(wrong_host());
    }
    let format = handle.local().object_format().kind();
    if req.ids().any(|id| id.kind() != format) {
        let text = "an object ID has the length of another object format";
        return Err(FetchFailure::invalid(text));
    }
    let request = req.digest();
    let params = HashMap::from([
        ("request".to_owned(), request.clone()),
        ("remote".to_owned(), req.remote.as_str().to_owned()),
        ("refs".to_owned(), req.refs.len().to_string()),
    ]);
    let task = match handle.begin_task(TASK_KIND, params) {
        Begin::Started(task) => task,
        Begin::AlreadyRunning(task) if task.record().params.get("request") == Some(&request) => {
            return Ok(task);
        }
        Begin::AlreadyRunning(_) => {
            let text = "another fetch runs for this repository";
            return Err(FetchFailure::new("fetch_running", 409, text));
        }
    };
    let state = task.state.clone();
    let span = task.span();
    let work = async move {
        let reporter = task.reporter();
        match run(&st, &handle, req, &reporter).await {
            Ok(Some(value)) => {
                task.finish_ok("content fetch published", Some(value));
            }
            // The drop marks the task as interrupted.
            Ok(None) => drop(task),
            Err(e) => {
                task.finish_err(e.status, e.to_string());
            }
        }
    };
    let join = tokio::spawn(work.instrument(span));
    state.set_abort_handle(join.abort_handle());
    Ok(state)
}

impl FetchRequest {
    fn check(
        body: FetchBody,
        host: &ContentFetchConfig,
        principal: String,
    ) -> Result<Self, FetchFailure> {
        let remote = RemoteUrl::parse(&body.remote)?;
        if body.refs.is_empty() || body.refs.len() > MAX_REFS {
            return Err(FetchFailure::invalid("refs must have 1 to 1000 entries"));
        }
        let mut names = HashSet::new();
        let mut refs = Vec::with_capacity(body.refs.len());
        for (n, entry) in (1..).zip(body.refs) {
            let entry = FetchRef::check(entry)
                .map_err(|reason| FetchFailure::invalid(format!("ref {n}: {reason}")))?;
            if !names.insert(entry.name.clone()) {
                let text = format!("ref {n}: the name occurs two times");
                return Err(FetchFailure::invalid(text));
            }
            refs.push(entry);
        }
        if let Some(paths) = &body.paths {
            // The error has the number of a pattern and not its text.
            PathList::parse(paths).map_err(|e| FetchFailure::invalid(e.to_string()))?;
        }
        let limits = body.limits;
        if limits.max_bytes == Some(0) || limits.timeout_seconds == Some(0) {
            return Err(FetchFailure::invalid("a limit must be greater than 0"));
        }
        let (max_bytes, timeout) = (host.max_bytes.as_u64(), host.timeout);
        Ok(Self {
            remote,
            credential: body.credential,
            refs,
            paths: body.paths,
            max_bytes: limits.max_bytes.map_or(max_bytes, |n| n.min(max_bytes)),
            timeout: limits
                .timeout_seconds
                .map_or(timeout, |n| Duration::from_secs(n).min(timeout)),
            principal,
            ssh: "ssh".into(),
        })
    }

    fn ids(&self) -> impl Iterator<Item = &ObjectId> {
        let new = self
            .refs
            .iter()
            .flat_map(|r| std::iter::once(&r.sha).chain(&r.content_from));
        new.chain(self.refs.iter().filter_map(|r| r.expected_old.as_ref()))
    }

    /// Equal requests have equal values. The record of a task is public, so the value
    /// does not depend on the credential, and a new token finds the running task.
    fn digest(&self) -> String {
        let entry = |r: &FetchRef| {
            let old = r.expected_old.map(|id| id.to_string());
            let (sha, from) = (r.sha.to_string(), r.content_from.map(|id| id.to_string()));
            json!([r.name, sha, old, from, r.rewrite == Rewrite::Accept])
        };
        let refs: Vec<_> = self.refs.iter().map(entry).collect();
        let text = json!({
            "remote": self.remote.as_str(),
            "refs": refs,
            "paths": self.paths,
            "max_bytes": self.max_bytes,
            "timeout": self.timeout.as_secs_f64(),
        });
        hex::encode(Sha256::digest(text.to_string()))
    }
}

impl FetchRef {
    fn check(body: RefBody) -> Result<Self, &'static str> {
        let RefBody {
            name,
            sha,
            expected_old,
            content_from,
            contents,
            rewrite,
        } = body;
        // `HEAD` is a valid name for `validate_ref_name`, but it is not an own ref.
        if name == "HEAD" || walgit_git::validate_ref_name(&name).is_err() {
            return Err("the name is not valid");
        }
        if name.starts_with(STAGING) {
            return Err("the name is reserved");
        }
        let id = |text: &str, reason| {
            let id = ObjectId::from_hex(text.as_bytes()).map_err(|_| reason)?;
            if id.is_null() { Err(reason) } else { Ok(id) }
        };
        let expected_old = if expected_old.is_empty() {
            None
        } else {
            Some(id(&expected_old, "expected_old is not an object ID")?)
        };
        let content_from = match (contents.unwrap_or(true), content_from) {
            (true, Some(from)) => Some(id(&from, "content_from is not an object ID")?),
            (true, None) => return Err("content_from is missing"),
            (false, None) => None,
            (false, Some(_)) => return Err("content_from does not agree with contents"),
        };
        Ok(Self {
            name,
            sha: id(&sha, "sha is not an object ID")?,
            expected_old,
            content_from,
            rewrite,
        })
    }

    fn staging(&self) -> String {
        let name = self.name.strip_prefix("refs/").unwrap_or(&self.name);
        format!("{STAGING}{name}")
    }
}

/// What a fetch does with one ref.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Move {
    /// Only the contents or the start can change.
    None,
    /// A new ref or a fast-forward.
    Forward,
    /// The ref leaves its history.
    Rewrite,
    /// The ref stays, and its staging ref gets the commit.
    Stage,
    /// A tag that leads to no commit: the fetch changes nothing for it.
    Skip,
}

impl Move {
    fn result(self) -> &'static str {
        match self {
            Move::None => "unchanged",
            Move::Forward | Move::Rewrite => "updated",
            Move::Stage => "staged",
            Move::Skip => "skipped",
        }
    }
}

/// Parent of the private directories. No owner name can start with a dot.
pub fn fetch_dir(cfg: &Config) -> PathBuf {
    cfg.cache.dir.join(".content-fetch")
}

/// Numbers for the log line.
#[derive(Default)]
struct Totals {
    attempts: u32,
    bytes: u64,
    blobs_fetched: usize,
    absent_count: usize,
    refused: u64,
}

/// `Ok(None)`: a drain stopped the work.
pub async fn run(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    req: FetchRequest,
    reporter: &Reporter,
) -> Result<Option<Value>, FetchFailure> {
    let started = Instant::now();
    let mut totals = Totals::default();
    let result = match fetch(st, handle, &req, reporter, &mut totals).await {
        Ok(value) => Ok(Some(value)),
        Err(Stop::Drain) => Ok(None),
        Err(Stop::RecordChanged) => {
            let text = "other writers changed the repository in each attempt";
            Err(FetchFailure::new("record_conflict", 409, text))
        }
        Err(Stop::Failed(e)) => Err(e),
    };
    let code = match &result {
        Ok(Some(_)) => "ok",
        Ok(None) => "interrupted",
        Err(e) => e.code,
    };
    tracing::info!(
        repo = %handle.id(),
        by = %req.principal,
        remote = req.remote.as_str(),
        credential = req.credential.kind(),
        code,
        refs = req.refs.len(),
        attempts = totals.attempts,
        bytes = totals.bytes,
        blobs_fetched = totals.blobs_fetched,
        absent_count = totals.absent_count,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        refused = totals.refused,
        "content fetch"
    );
    result
}

async fn fetch(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    req: &FetchRequest,
    reporter: &Reporter,
    totals: &mut Totals,
) -> Result<Value, Stop> {
    let watch = Watch {
        deadline: Instant::now() + req.timeout,
        max_bytes: req.max_bytes,
        stop: &draining,
    };
    let git = &st.cfg.git.binary;
    let open = async {
        let permit = st.fetches.acquire().await;
        let permit = permit.map_err(|e| FetchFailure::internal(&e))?;
        let access = RemoteAccess::open(OpenRemote {
            url: &req.remote,
            credential: &req.credential,
            private_hosts: &st.cfg.content_fetch.private_hosts,
            parent: &access_dir(&st.cfg),
            git,
            ssh: &req.ssh,
            deadline: watch.deadline,
        })
        .await?;
        let format = handle.local().object_format().kind();
        let scratch = Scratch::create(&fetch_dir(&st.cfg), git, handle.id(), format).await?;
        Ok((permit, access, scratch))
    };
    let (_permit, access, scratch) = bounded(&watch, open).await?;
    let mut fetch = Fetch {
        st,
        handle,
        req,
        reporter,
        access,
        scratch,
        proved: HashSet::new(),
    };
    for attempt in 1..=MAX_ATTEMPTS {
        totals.attempts = attempt;
        let ready = bounded(&watch, fetch.prepare(&watch, totals)).await?;
        // Nothing stops the publish, so its result is always known.
        match fetch.publish(ready, totals).await {
            Err(Stop::RecordChanged) => {}
            result => return result,
        }
        let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
        let pause = async {
            tokio::time::sleep(wait).await;
            Ok(())
        };
        bounded(&watch, pause).await?;
    }
    Err(Stop::RecordChanged)
}

/// Ends `work` at the deadline or at a drain.
async fn bounded<T>(
    watch: &Watch<'_>,
    work: impl Future<Output = Result<T, Stop>>,
) -> Result<T, Stop> {
    let stopped = async {
        while !(watch.stop)() {
            tokio::time::sleep(POLL).await;
        }
    };
    tokio::select! {
        biased;
        () = stopped => Err(Stop::Drain),
        () = tokio::time::sleep_until(watch.deadline) => Err(RemoteError::Limit(Limit::Time).into()),
        result = work => result,
    }
}

/// One fetch, with the data that stays for all attempts.
struct Fetch<'a> {
    st: &'a AppState,
    handle: &'a Arc<RepoHandle>,
    req: &'a FetchRequest,
    reporter: &'a Reporter,
    access: RemoteAccess,
    scratch: Arc<Scratch>,
    /// Tips that were absent before, so the remote has them.
    proved: HashSet<ObjectId>,
}

/// The state of the repository from which one attempt calculates.
struct Base {
    manifest: Arc<Manifest>,
    /// Without the ranges whose ref does not exist.
    ranges: Vec<ContentRange>,
    /// The present commit of each range.
    tips: HashMap<String, ObjectId>,
    paths: Vec<String>,
    absent: Arc<AbsentSet>,
    refused: Arc<Refusals>,
    /// All present refs.
    refs: Vec<ObjectId>,
    /// The present refs without a range. They need each content of their history.
    complete: Vec<ObjectId>,
    /// The present commits of the staging refs that belong to the request.
    staging: HashMap<String, String>,
}

impl Fetch<'_> {
    /// Synchronizes and links the live packs. The guard of the sync keeps the packs until
    /// the links exist. `refs_and_manifest` takes a second read lock under this guard. This is
    /// safe only because each writer uses `try_write()`, so no writer waits between the two.
    /// Another request can bring a manifest whose packs are not here yet: then this syncs
    /// again. A sync does not bring a base pack that this host reads from the store.
    async fn base(&self) -> Result<Base, Stop> {
        let mut guard = self.handle.sync().await?;
        let mut attempt = 1;
        let (snapshot, manifest, packs) = loop {
            let (refs, manifest) = self.handle.refs_and_manifest().await?;
            let (repo, named) = (self.handle.local().clone(), Arc::clone(&manifest));
            match blocking(move || Ok(live_packs(&repo, &named.packs))).await? {
                Err(GitError::AbsentPack { .. })
                    if attempt < MAX_ATTEMPTS && self.handle.remote_served().is_empty() => {}
                packs => break (refs, manifest, packs?),
            }
            attempt += 1;
            drop(guard);
            let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
            tokio::time::sleep(wait).await;
            guard = self.handle.sync().await?;
        };
        let record = self.handle.load_absent(&manifest).await?;
        let view = RefView::new(Arc::clone(&snapshot));
        for r in &self.req.refs {
            if view.get(&r.name) != r.expected_old.map(|id| id.to_string()) {
                return Err(ref_conflict(&r.name).into());
            }
        }
        let known = record.clone();
        let (refs, complete) = blocking(move || {
            let ranges = known.iter().flat_map(|record| &record.ranges);
            let ranges: HashSet<_> = ranges.map(|range| range.name.as_str()).collect();
            let (mut refs, mut complete) = (Vec::new(), Vec::new());
            for r in &snapshot.refs {
                if let Ok(id) = ObjectId::from_hex(r.oid.as_bytes()) {
                    refs.push(id);
                    if !ranges.contains(r.name.as_str()) {
                        complete.push(id);
                    }
                }
            }
            Ok((refs, complete))
        })
        .await?;
        let staging = self.req.refs.iter().map(FetchRef::staging);
        let staging = staging.filter_map(|name| view.get(&name).map(|id| (name, id)));

        let mut base = Base {
            manifest,
            ranges: Vec::new(),
            tips: HashMap::new(),
            paths: Vec::new(),
            absent: Arc::default(),
            refused: Arc::default(),
            refs,
            complete,
            staging: staging.collect(),
        };
        if let Some(record) = record {
            base.paths.clone_from(&record.paths);
            base.absent = Arc::clone(&record.blobs);
            base.refused = Arc::clone(&record.refused);
            for range in &record.ranges {
                let tip = view.get(&range.name);
                if let Some(tip) = tip.and_then(|hex| ObjectId::from_hex(hex.as_bytes()).ok()) {
                    base.tips.insert(range.name.clone(), tip);
                    base.ranges.push(range.clone());
                }
            }
        }
        self.scratch.link_live(packs, ()).await?;
        drop(guard);
        Ok(base)
    }
}

fn ref_conflict(name: &str) -> FetchFailure {
    let text = format!("{name} is not at expected_old");
    FetchFailure::new("ref_conflict", 409, text)
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Stop> + Send + 'static,
) -> Result<T, Stop> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|e| FetchFailure::internal(&e))?
}

impl Fetch<'_> {
    /// `git` in the repository that received the packs.
    async fn git(&self, args: &[&str], input: String) -> Result<Output, Stop> {
        let dir = self.scratch.fetch_dir();
        let home = dir.parent().unwrap_or(&dir);
        let mut child = base_command_in(&self.st.cfg.git.binary, home, &dir)?
            .args(args)
            .current_dir(home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child.stdin.take();
        // A full pipe blocks `git`, so the pipes move at the same time.
        let write = async move {
            match stdin {
                Some(mut stdin) => stdin.write_all(input.as_bytes()).await,
                None => Ok(()),
            }
        };
        let (written, output) = tokio::join!(write, child.wait_with_output());
        let output = output?;
        // A command that fails can stop before it reads its input. Its status is the cause.
        if output.status.success() {
            written?;
        }
        Ok(output)
    }

    async fn git_ok(&self, args: &[&str], input: String) -> Result<String, Stop> {
        let output = self.git(args, input).await?;
        if !output.status.success() {
            let text = String::from_utf8_lossy(&output.stderr);
            return Err(FetchFailure::internal(&text).into());
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    /// The commit of each ID. An ID that has none is not in the result.
    async fn commits(&self, ids: &[ObjectId]) -> Result<HashMap<ObjectId, ObjectId>, Stop> {
        let lines: Vec<_> = ids.iter().map(|id| format!("{id}^{{commit}}\n")).collect();
        let args = ["cat-file", "--batch-check=%(objectname)"];
        let text = self.git_ok(&args, lines.concat()).await?;
        let found = ids.iter().zip(text.lines());
        let found = found.filter_map(|(id, line)| {
            let commit = ObjectId::from_hex(line.as_bytes()).ok()?;
            Some((*id, commit))
        });
        Ok(found.collect())
    }

    /// The blobs to which these IDs lead. A blob that is not here is not in the result.
    async fn named_blobs(&self, ids: &[ObjectId]) -> Result<AbsentSet, Stop> {
        let lines: Vec<_> = ids.iter().map(|id| format!("{id}^{{}}\n")).collect();
        let args = ["cat-file", "--batch-check=%(objecttype) %(objectname)"];
        let text = self.git_ok(&args, lines.concat()).await?;
        let blobs = text.lines().filter_map(|line| line.strip_prefix("blob "));
        let blobs = blobs.filter_map(|hex| ObjectId::from_hex(hex.as_bytes()).ok());
        Ok(AbsentSet::from_unsorted(blobs.collect()))
    }

    /// An error of `git` counts as "no", as for a push.
    async fn is_ancestor(&self, old: &ObjectId, new: &ObjectId) -> Result<bool, Stop> {
        let (old, new) = (old.to_string(), new.to_string());
        let args = ["merge-base", "--is-ancestor", &old, &new];
        Ok(self.git(&args, String::new()).await?.status.success())
    }

    /// Those of `commits` that the remote has, because an earlier fetch got a descendant.
    async fn known_to_remote(
        &self,
        commits: &[ObjectId],
        fetched: &[ObjectId],
    ) -> Result<HashSet<ObjectId>, Stop> {
        if commits.is_empty() || fetched.is_empty() {
            return Ok(HashSet::new());
        }
        let wanted = commits.iter().map(|id| format!("{id}\n"));
        let known = fetched.iter().map(|id| format!("^{id}\n"));
        let input: Vec<_> = wanted.chain(known).collect();
        let args = ["rev-list", "--ignore-missing", "--stdin"];
        let text = self.git_ok(&args, input.concat()).await?;
        let private: HashSet<&str> = text.lines().collect();
        let known = commits.iter().copied();
        Ok(known
            .filter(|id| !private.contains(id.to_string().as_str()))
            .collect())
    }

    /// An error of `git` gives a rewrite, which stays in a staging ref by default.
    async fn movement(&self, r: &FetchRef) -> Result<Move, Stop> {
        let Some(old) = r.expected_old else {
            return Ok(Move::Forward);
        };
        if old == r.sha {
            return Ok(Move::None);
        }
        // The ref policy treats each move of a tag as a force.
        let tag = r.name.starts_with("refs/tags/");
        if !tag && self.is_ancestor(&old, &r.sha).await? {
            return Ok(Move::Forward);
        }
        Ok(match r.rewrite {
            Rewrite::Stage => Move::Stage,
            Rewrite::Accept => Move::Rewrite,
        })
    }

    /// Each start commit is the new commit or its ancestor. A staged commit has no start.
    async fn check_starts(
        &self,
        refs: &[&FetchRef],
        commits: &HashMap<ObjectId, ObjectId>,
    ) -> Result<(), Stop> {
        for r in refs {
            let Some(from) = &r.content_from else {
                continue;
            };
            let inside = match (commits.get(from), commits.get(&r.sha)) {
                (Some(from), Some(tip)) => from == tip || self.is_ancestor(from, tip).await?,
                _ => false,
            };
            if !inside {
                let text = format!("{}: content_from is not in the history of sha", r.name);
                return Err(FetchFailure::invalid(text).into());
            }
        }
        Ok(())
    }

    /// The entry of a staged ref has two equal values: the publisher then checks
    /// `expected_old` also for a ref that does not move.
    fn updates(&self, moves: &[Move], staging: &HashMap<String, String>) -> Vec<RefUpdate> {
        let mut updates = Vec::with_capacity(self.req.refs.len());
        for (r, kind) in self.req.refs.iter().zip(moves) {
            let old = r.expected_old.map(|id| id.to_string()).unwrap_or_default();
            let sha = r.sha.to_string();
            let name = r.staging();
            let present = staging.get(&name).cloned();
            // A ref that moves makes its staging ref obsolete.
            let (new, staged) = match kind {
                Move::None => (sha, None),
                Move::Forward | Move::Rewrite => (sha, present.map(|old| (old, String::new()))),
                Move::Stage => (old.clone(), Some((present.unwrap_or_default(), sha))),
                Move::Skip => continue,
            };
            updates.push(RefUpdate {
                name: r.name.clone(),
                old_oid: old,
                new_oid: new,
                ..Default::default()
            });
            updates.extend(staged.map(|(old_oid, new_oid)| RefUpdate {
                name,
                old_oid,
                new_oid,
                ..Default::default()
            }));
        }
        updates
    }
}

/// A range whose required contents must be present: its starts and its last commit.
type Span = (Vec<ObjectId>, ObjectId);

/// What one attempt publishes.
struct Ready {
    pack: Option<IngestedPack>,
    txn: RefTransaction,
    absent: AbsentUpdate,
    moves: Vec<Move>,
    new_refused: NewRefusals,
    base_revision: u64,
}

impl Fetch<'_> {
    async fn prepare(&mut self, watch: &Watch<'_>, totals: &mut Totals) -> Result<Ready, Stop> {
        let base = self.base().await?;
        let remote = self.req.remote.as_str();
        let from_remote = base.ranges.iter().filter(|r| r.remote == remote);
        let fetched = from_remote.map(|r| parse_id(&r.fetched));
        let fetched = fetched.collect::<Result<Vec<_>, _>>()?;

        self.reporter.notice("fetching history");
        let tips: HashSet<_> = self.req.refs.iter().map(|r| r.sha).collect();
        let tips: Vec<_> = tips.into_iter().collect();
        let history = self
            .scratch
            .fetch_history(&self.access, &fetched, &tips, watch);
        self.proved.extend(history.await?);

        let ids: HashSet<_> = self
            .req
            .refs
            .iter()
            .flat_map(|r| std::iter::once(r.sha).chain(r.content_from))
            .collect();
        let commits = self.commits(&ids.into_iter().collect::<Vec<_>>()).await?;
        // Before the check for contents, because a tag of a blob gives a blob.
        let skipped = self.req.refs.iter();
        let skipped: Vec<_> = skipped.filter(|r| !commits.contains_key(&r.sha)).collect();
        if let Some(r) = skipped.iter().find(|r| !r.name.starts_with("refs/tags/")) {
            let text = format!("{}: sha is not a commit", r.name);
            return Err(FetchFailure::invalid(text).into());
        }
        let named = if skipped.is_empty() {
            AbsentSet::default()
        } else {
            let ids: Vec<_> = skipped.iter().map(|r| r.sha).collect();
            self.named_blobs(&ids).await?
        };
        self.scratch.check_no_contents(&named).await?;
        let mut moves = Vec::with_capacity(self.req.refs.len());
        for r in &self.req.refs {
            moves.push(if commits.contains_key(&r.sha) {
                self.movement(r).await?
            } else {
                Move::Skip
            });
        }
        // A staged ref keeps its present range, so it is here a ref without a change.
        let set = self.req.refs.iter().zip(&moves);
        let set = set.filter(|(_, kind)| !matches!(kind, Move::Stage | Move::Skip));
        let set: Vec<&FetchRef> = set.map(|(r, _)| r).collect();
        self.check_starts(&set, &commits).await?;
        let mut txn = RefTransaction {
            updates: self.updates(&moves, &base.staging),
            atomic: true,
            ..Default::default()
        };
        self.check_policy(&txn, &moves).await?;

        let ranges = self.ranges(&base, &set, &commits, &fetched).await?;
        let paths = self.req.paths.clone().unwrap_or_else(|| base.paths.clone());
        let config = self.handle.contents_for(&base.manifest)?;
        let rule = ContentRule::parse(&config)?;
        let list = PathList::parse(&paths).map_err(|e| FetchFailure::internal(&e))?;
        let list = rule.paths_with(&list);
        let new_list = paths != base.paths;
        // The rule permits a content that it refused before.
        let wider = base.refused.values().any(|r| !rule.still_refuses(r));

        let named: HashSet<&str> = set.iter().map(|r| r.name.as_str()).collect();
        let wanted = set
            .iter()
            .filter_map(|r| Some((vec![r.content_from?], r.sha)));
        let wanted: Vec<Span> = wanted.collect();
        let mut checked = wanted.clone();
        // Only a new path list makes the contents of a range that stays necessary: another
        // remote can have them.
        let mut examined: Vec<Span> = Vec::new();
        let mut others: Vec<[Span; 2]> = Vec::new();
        let stay = base.ranges.iter();
        let stay = stay.filter(|r| !r.no_contents && !named.contains(r.name.as_str()));
        for range in stay.filter(|_| new_list || wider) {
            let Some(tip) = base.tips.get(&range.name) else {
                continue;
            };
            let from: Vec<_> = range.starts().map(parse_id).collect::<Result<_, _>>()?;
            let spans = if new_list {
                &mut checked
            } else {
                &mut examined
            };
            if range.remote == remote {
                let fetched = parse_id(&range.fetched)?;
                others.push([(from.clone(), fetched), (from.clone(), *tip)]);
            }
            spans.push((from, *tip));
        }

        self.reporter.notice("fetching contents");
        let (dir, paths_rule) = (self.scratch.fetch_dir(), list.clone());
        // The remote sends a known refused content only one time.
        let known = base.refused.iter().filter(|(_, r)| rule.still_refuses(r));
        let known = AbsentSet::from_unsorted(known.map(|(id, _)| *id).collect());
        let deadline = Some(watch.deadline.into_std());
        let (required, missing) = stoppable(deadline, move |stop| {
            let (mut required, _) = required_contents(&dir, &wanted, &paths_rule, stop)?;
            // The remote learns no private ID, so a range that stays asks only for the
            // contents of its last fetch. After a rewrite, this can be the old history.
            for [fetched, present] in others {
                let (fetched, _) = required_contents(&dir, &[fetched], &paths_rule, stop)?;
                let (present, _) = required_contents(&dir, &[present], &paths_rule, stop)?;
                let both = fetched.as_slice().iter().filter(|id| present.contains(id));
                let ids = both.chain(required.as_slice()).copied();
                required = AbsentSet::from_unsorted(ids.collect());
            }
            // An earlier attempt can have received one of them.
            let known = missing_contents(&dir, &known, stop)?;
            let required = without(&required, |id| known.contains(id));
            let missing = missing_contents(&dir, &required, stop)?;
            Ok::<_, Stop>((required, missing))
        })
        .await?;
        self.scratch
            .fetch_contents(&self.access, &missing, watch)
            .await?;
        totals.blobs_fetched += missing.len();

        self.reporter.notice("checking");
        let new = self.refused(&required, rule, deadline).await?;
        let required = without(&required, |id| new.contains_key(id));
        let mut refused = Arc::clone(&base.refused);
        if !new.is_empty() {
            Arc::make_mut(&mut refused).extend(new);
        }

        let fsck = self.st.cfg.wal.fsck_objects;
        let (result, pack) = self
            .scratch
            .join(&required, &base.refs, fsck, watch)
            .await?;
        let tips = tips
            .into_iter()
            .filter(|id| commits.contains_key(id))
            .collect();
        let mode = AbsentMode::Collect;
        let walk = result.check_connectivity_with_async(tips, true, mode, deadline);
        let collected = walk.await.map_err(|e| match e {
            GitError::TimeLimit => Stop::from(e),
            e => bad_objects(&e).into(),
        })?;

        let (dir, old) = (result.path().to_path_buf(), Arc::clone(&base.absent));
        let reasons = Arc::clone(&refused);
        let (blobs, special, required) = stoppable(deadline, move |stop| {
            let names = old.as_slice().iter().chain(collected.as_slice());
            let names = names.chain(reasons.keys());
            let names = AbsentSet::from_unsorted(names.copied().collect());
            let blobs = missing_contents(&dir, &names, stop)?;
            let (required, mut special) = required_contents(&dir, &checked, &list, stop)?;
            special.extend(required_contents(&dir, &examined, &list, stop)?.1);
            let absent = required.as_slice().iter();
            let absent = absent.filter(|id| blobs.contains(id) && !reasons.contains_key(*id));
            let absent: Vec<_> = absent.take(10).map(ToString::to_string).collect();
            if absent.is_empty() {
                return Ok((blobs, special, required));
            }
            let text = absent.join(" ");
            Err(Stop::from(FetchFailure::new(
                "required_blob_absent",
                502,
                text,
            )))
        })
        .await?;
        if let Some(pack) = pack.as_ref().filter(|_| fsck) {
            let checked = self.scratch.check_special(&result, pack, special, watch);
            checked.await?;
        }
        totals.absent_count = blobs.len();
        totals.bytes = pack.as_ref().map_or(0, |p| p.pack_size);

        result.fill_peeled(&mut txn);
        let record = AbsentRecord {
            object_format: base.manifest.object_format.clone(),
            blobs: Arc::default(),
            refused,
            ranges,
            paths,
        };
        let record = record.with_blobs(blobs);
        let new_refused = NewRefusals::of(&base.refused, &record.refused);
        totals.refused = new_refused.total();
        let needs = if base.manifest.unused_blobs.is_some() {
            // A staged ref has no range, so it needs each present content of its history.
            let staged = self.req.refs.iter().zip(&moves);
            let staged = staged.filter(|(_, kind)| **kind == Move::Stage);
            let staged: Vec<_> = staged.map(|(r, _)| r.sha).collect();
            let (dir, blobs) = (result.path().to_path_buf(), Arc::clone(&record.blobs));
            let known = base.complete;
            needs_of(move |stop| {
                let objects = objects_of_tips(&dir, &staged, &known, &blobs, stop)?;
                let ids = objects.as_slice().iter().chain(required.as_slice());
                Ok(AbsentSet::from_unsorted(ids.copied().collect()))
            })
            .await
        } else {
            // A mark after this manifest is a conflict.
            Needs::Ids(Arc::default())
        };
        let absent = AbsentUpdate::new(&base.manifest, record).tested(config);
        let absent = absent.needing(needs);
        Ok(Ready {
            pack,
            txn,
            absent,
            moves,
            new_refused,
            base_revision: base.manifest.revision,
        })
    }

    /// The received contents of `required` that `rule` refuses.
    async fn refused(
        &self,
        required: &AbsentSet,
        rule: ContentRule,
        deadline: Option<std::time::Instant>,
    ) -> Result<Refusals, Stop> {
        if !rule.tests_contents() {
            return Ok(Refusals::new());
        }
        let received = self.scratch.received_contents(required).await?;
        let dir = self.scratch.fetch_dir();
        stoppable(deadline, move |stop| {
            Ok(refused_contents(&dir, &received, &rule, stop)?)
        })
        .await
    }
}

impl Fetch<'_> {
    /// A protected ref stops only an update that moves it.
    async fn check_policy(&self, txn: &RefTransaction, moves: &[Move]) -> Result<(), Stop> {
        let policy = crate::policy::load(self.handle.store()).await;
        let policy = policy.map_err(|e| FetchFailure::internal(&e))?;
        let rewritten = self.req.refs.iter().zip(moves);
        let rewritten = rewritten.filter(|(_, kind)| **kind == Move::Rewrite);
        let rewritten: HashSet<_> = rewritten.map(|(r, _)| r.name.as_str()).collect();
        let force =
            |u: &RefUpdate| u.name.starts_with(STAGING) || rewritten.contains(u.name.as_str());
        let baseline = self.st.policy_baseline.as_ref();
        let result = crate::policy::evaluate(baseline, &policy, &self.req.principal, txn, force);
        let denied = result.per_ref.iter().filter(|(_, r)| r.is_err());
        let denied: Vec<_> = denied.map(|(name, _)| name.as_str()).collect();
        if denied.is_empty() {
            return Ok(());
        }
        Err(FetchFailure::new("policy_refused", 403, denied.join(" ")).into())
    }

    /// The ranges after the fetch. `fetched` becomes `sha` only if the remote has `sha`:
    /// the next fetch sends this ID, and a caller can name a private commit.
    async fn ranges(
        &self,
        base: &Base,
        set: &[&FetchRef],
        commits: &HashMap<ObjectId, ObjectId>,
        fetched: &[ObjectId],
    ) -> Result<Vec<ContentRange>, Stop> {
        let from_remote = |id: &ObjectId| self.proved.contains(id) || fetched.contains(id);
        // `git` reads a tag as its commit, but the tag itself can be private.
        let open = set.iter().map(|r| r.sha);
        let open = open.filter(|id| !from_remote(id) && commits.get(id) == Some(id));
        let open: Vec<_> = open.collect();
        let known = self.known_to_remote(&open, fetched).await?;

        let mut ranges = base.ranges.clone();
        for r in set {
            let old = ranges.iter().position(|range| range.name == r.name);
            let mut range = old.map(|n| ranges.swap_remove(n)).unwrap_or_default();
            range.name.clone_from(&r.name);
            range.no_contents = r.content_from.is_none();
            range.content_from = r.content_from.map(|id| id.to_string()).unwrap_or_default();
            range.more_starts.clear();
            if from_remote(&r.sha) || known.contains(&r.sha) {
                range.fetched = r.sha.to_string();
                self.req.remote.as_str().clone_into(&mut range.remote);
            }
            ranges.push(range);
        }
        Ok(ranges)
    }

    async fn publish(&self, ready: Ready, totals: &Totals) -> Result<Value, Stop> {
        self.reporter.notice("publishing");
        let meta = HashMap::from([
            ("principal".to_owned(), self.req.principal.clone()),
            ("agent".to_owned(), "walgit content-fetch".to_owned()),
            ("remote".to_owned(), self.req.remote.as_str().to_owned()),
        ]);
        let Ready {
            pack,
            txn,
            absent,
            moves,
            new_refused,
            base_revision,
        } = ready;
        let publish = self
            .handle
            .publish_push_with_absent(pack, txn, meta, absent, false);
        let published = publish.await?;
        // The publisher also refuses the correct refs of a request with a wrong one.
        let refused = published.per_ref.iter().filter(|(_, r)| r.is_err());
        let moved = |r: &Result<(), RefError>| matches!(r, Err(RefError::Conflict { .. }));
        if let Some((name, _)) = refused.max_by_key(|(_, r)| moved(r)) {
            // The caller gave no value for a staging ref: read its new value.
            if name.starts_with(STAGING) {
                return Err(Stop::RecordChanged);
            }
            return Err(ref_conflict(name).into());
        }
        // The publisher read this manifest after the test of the contents. Without a number,
        // no request for marks can be in progress.
        let counted = self.handle.manifest().content_state > 0;
        let relies = self.req.refs.iter().any(|r| r.content_from.is_some());
        if published.seq == 0 && counted && relies {
            // The caller relies on these contents, so an older list of refs is not current.
            self.handle.touch_content_state(base_revision).await?;
        }
        new_refused.count();
        let refs = self.req.refs.iter().zip(&moves).map(|(r, kind)| {
            json!({ "name": r.name, "sha": r.sha.to_string(), "result": kind.result() })
        });
        Ok(json!({
            "seq": published.seq,
            "refs": refs.collect::<Vec<_>>(),
            "bytes": totals.bytes,
            "blobs_fetched": totals.blobs_fetched,
            "absent_count": totals.absent_count,
        }))
    }
}

/// An ID of the record, which its reader checked.
fn parse_id(hex: &str) -> Result<ObjectId, FetchFailure> {
    ObjectId::from_hex(hex.as_bytes()).map_err(|e| FetchFailure::internal(&e))
}

fn without(ids: &AbsentSet, leave_out: impl Fn(&ObjectId) -> bool) -> AbsentSet {
    let ids = ids.as_slice().iter().filter(|id| !leave_out(id));
    AbsentSet::from_unsorted(ids.copied().collect())
}

/// The required contents of all spans, and the special files of their trees.
fn required_contents(
    git_dir: &std::path::Path,
    spans: &[Span],
    paths: &PathList,
    stop: &StopSignal,
) -> Result<(AbsentSet, SpecialFiles), GitError> {
    let mut required = Vec::new();
    let mut special = SpecialFiles::new();
    for (from, tip) in spans {
        let selection = select_contents(git_dir, from, tip, paths, stop)?;
        required.extend_from_slice(selection.required.as_slice());
        special.extend(selection.special);
    }
    Ok((AbsentSet::from_unsorted(required), special))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The walk can see the end of the time before the timer of the fetch does.
    #[test]
    fn the_time_limit_of_a_walk_is_the_limit_of_the_fetch() {
        let answer = |e: GitError| match Stop::from(e) {
            Stop::Failed(failure) => (failure.code, failure.status),
            Stop::Drain | Stop::RecordChanged => ("", 0),
        };
        assert_eq!(answer(GitError::TimeLimit), ("limit_exceeded", 504));
        let other = GitError::Protocol("defect".into());
        assert_eq!(answer(other).1, 500);
    }

    /// Requests with an equal digest join one task.
    #[test]
    fn a_request_without_contents_has_its_own_digest() {
        let digest = |entry: &str| {
            let id = "1".repeat(40);
            let body = format!(
                r#"{{"remote":"https://git.example/r.git","refs":[{{"name":"refs/heads/a","sha":"{id}","expected_old":"",{entry}}}]}}"#
            );
            let body = serde_json::from_str(&body).unwrap();
            let req = FetchRequest::check(body, &ContentFetchConfig::default(), "p".into());
            req.ok().unwrap().digest()
        };
        let full = format!(r#""content_from":"{}""#, "1".repeat(40));
        let same = format!(r#"{full},"contents":true"#);
        assert_eq!(digest(&full), digest(&same));
        assert_ne!(digest(&full), digest(r#""contents":false"#));
    }

    /// Another host can have the pack.
    #[test]
    fn an_absent_live_pack_is_the_wrong_host() {
        let checksum = "1".repeat(40);
        let Stop::Failed(e) = Stop::from(GitError::AbsentPack { checksum }) else {
            panic!("the fetch does not fail");
        };
        assert_eq!((e.code, e.status), ("wrong_host", 503));
    }
}
