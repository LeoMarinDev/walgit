//! Read-only JSON API for the web UI (`web/API.md`, v2 contract).
//!
//! Two URL classes: ref-dependent (`refs`, `refs/{branches,tags}`,
//! `resolve`, name-addressed tree/blob/commits/commit) answered from a
//! per-manifest-version [`RefIndex`] with `stale-while-revalidate` + `ETag`,
//! and sha-addressed immutable ones (`tree/<sha>`, `blob/<sha>`,
//! `commits?ref=<sha>`, `commit/<sha>`) rendered once and cached in memory
//! (and, for remotely served repos, in the object store so every instance
//! shares one render cache).
//!
//! Object access (`Need::Objects`) goes through [`RepoHandle::sync_objects`]:
//! packs on disk when they fit this instance, otherwise the remote reader
//! (pack indexes local, data by range read; `web/objects.rs` faults what a
//! git command will touch into the loose store). Anything that cannot answer
//! immediately streams the SSE envelope (`crate::sse`) when the client
//! accepts it: notices + progress from the repo's task channel, then
//! `result`/`error`.

use std::future::Future;
use std::sync::Arc;

use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
    routing::get,
};
use futures::StreamExt;
use serde::Serialize;
use walgit_git::content_test::{Refusal, RefusalReason};
use walgit_git::stop::task_failed;
use walgit_store::{GetOptions, ObjectStore, Prefixed, PutBody, PutMode};
use walgit_wal::{ObjectAccess, RepoHandle, Reporter};

use crate::file_list::file_list;
use crate::object_reads::{ContentError, Contents, ReadError, blocking, git_error};
use crate::sse::Rendered;
use crate::web::objects::{CommitMeta, Pin, Remote};
use crate::{
    AppState,
    auth::AuthError,
    cache::{RefIndex, short_ref},
    error::ApiError,
};

const MAX_BLOB: usize = 2 * 1024 * 1024;
pub(crate) const IMMUTABLE: &str = "private, max-age=31536000, immutable";
const SWR: &str = "private, max-age=0, stale-while-revalidate=60";
const DEFAULT_PAGE: usize = 100;
const MAX_PAGE: usize = 1000;
/// Store key prefix (inside the repo prefix) of the shared render cache.
const SHARED_CACHE_PREFIX: &str = "cache/api/v1/";

#[derive(Serialize, Clone)]
pub(crate) struct RefInfo {
    pub(crate) name: String,
    pub(crate) sha: String,
}
#[derive(Serialize)]
struct Refs {
    head: Option<RefInfo>,
}
#[derive(Serialize)]
struct RefPage {
    refs: Vec<RefInfo>,
    more: bool,
}
#[derive(Serialize, Clone)]
struct Resolved {
    #[serde(rename = "ref")]
    ref_name: String,
    sha: String,
    path: String,
    kind: &'static str,
}
#[derive(Serialize, Clone)]
struct Commit {
    sha: String,
    parents: Vec<String>,
    author: String,
    author_email: String,
    author_date: String,
    committer: String,
    commit_date: String,
    subject: String,
    /// The message body WITHOUT the trailer block (see `trailers`).
    body: String,
    /// Git trailers of the message (`Key: value` lines of the last paragraph,
    /// `git interpret-trailers --parse` rules), in order.
    trailers: Vec<super::trailers::Trailer>,
}
impl From<CommitMeta> for Commit {
    fn from(m: CommitMeta) -> Self {
        let (body, trailers) = super::trailers::split_trailers(&m.body);
        Commit {
            sha: m.id.to_string(),
            parents: m
                .parents
                .iter()
                .map(std::string::ToString::to_string)
                .collect(),
            author: m.author,
            author_email: m.author_email,
            author_date: m.author_date,
            committer: m.committer,
            commit_date: m.commit_date,
            subject: m.subject,
            body,
            trailers,
        }
    }
}
impl Commit {
    fn with_body(mut self, raw: &str) -> Self {
        let (body, trailers) = super::trailers::split_trailers(raw.trim());
        self.body = body;
        self.trailers = trailers;
        self
    }
}
#[derive(Serialize)]
struct Tree {
    #[serde(rename = "ref")]
    ref_name: String,
    sha: String,
    path: String,
    entries: Vec<TreeEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<Commit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    readme: Option<Readme>,
}
#[derive(Serialize)]
struct TreeEntry {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    mode: String,
    size: i64,
    sha: String,
}
#[derive(Serialize)]
struct Blob {
    #[serde(rename = "ref")]
    ref_name: String,
    sha: String,
    path: String,
    name: String,
    size: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    contents: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    binary: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    too_large: Option<bool>,
}
#[derive(Serialize)]
struct Readme {
    name: String,
    contents: String,
}
#[derive(Serialize)]
struct Commits {
    #[serde(rename = "ref")]
    ref_name: String,
    sha: String,
    commits: Vec<Commit>,
    more: bool,
}
#[derive(Serialize)]
struct Stat {
    path: String,
    additions: i64,
    deletions: i64,
}
#[derive(Serialize)]
struct CommitDetail {
    commit: Commit,
    stats: Vec<Stat>,
    patch: String,
}
#[derive(serde::Deserialize, Default)]
struct CommitQuery {
    #[serde(rename = "ref")]
    ref_: Option<String>,
    path: Option<String>,
    skip: Option<usize>,
    n: Option<usize>,
}
#[derive(serde::Deserialize, Default)]
struct BlobQuery {
    raw: Option<String>,
}
#[derive(serde::Deserialize, Default)]
struct RefListQuery {
    prefix: Option<String>,
    q: Option<String>,
    after: Option<String>,
    n: Option<usize>,
}

pub fn router(state: Arc<AppState>) -> Router {
    // D26/D27: repo-scoped endpoints live under the repository's own prefix,
    // `/{owner}/{repo}/api/…` (bearer/session lane) and `/{owner}/{repo}/api-browser/…`
    // (browser lane: another origin with `credentials: "include"`);
    // same handlers, the lane differs by credential handling only. Non-repo
    // endpoints keep `/services/api/owners*` and `/api/v1/*`.
    let mut r = Router::new()
        .route("/services/api/instance", get(instance_info))
        .route("/services/api/owners", get(owners))
        .route("/services/api/owners/{owner}", get(owner_repos));
    for base in REPO_API_BASES {
        r = r
            .route(&format!("{base}/refs"), get(refs))
            .route(&format!("{base}/refs/{{kind}}"), get(ref_list))
            .route(&format!("{base}/resolve"), get(resolve_root))
            .route(&format!("{base}/resolve/"), get(resolve_root))
            .route(&format!("{base}/resolve/{{*rest}}"), get(resolve))
            .route(&format!("{base}/tree/{{*rest}}"), get(tree))
            .route(&format!("{base}/files/{{commit}}"), get(file_list))
            .route(&format!("{base}/files/{{commit}}/"), get(file_list))
            .route(
                &format!("{base}/files/{{commit}}/{{*path}}"),
                get(file_list),
            )
            .route(&format!("{base}/blob/{{*rest}}"), get(blob))
            .route(&format!("{base}/commits"), get(commits))
            .route(&format!("{base}/commit/{{sha}}"), get(commit_detail));
    }
    r.with_state(state)
}

/// Route prefixes of the repo-scoped JSON API (D27): one per lane, both
/// *after* the repository prefix. No lane-first forms, no aliases (banner).
pub const REPO_API_BASES: [&str; 2] = ["/{owner}/{repo}/api", "/{owner}/{repo}/api-browser"];

pub(crate) fn auth_err(e: AuthError) -> ApiError {
    match e {
        AuthError::Invalid | AuthError::Unauthorized => ApiError::Unauthorized,
        AuthError::Forbidden => ApiError::Forbidden,
        AuthError::Unavailable => ApiError::ServiceUnavailable("auth provider unavailable".into()),
    }
}
fn not_found(msg: impl Into<String>) -> ApiError {
    ApiError::NotFound(msg.into())
}
fn internal<E: std::fmt::Display>(e: E) -> ApiError {
    ApiError::Internal(e.to_string())
}

/// One synced view of a repository for the duration of a request.
pub struct Repo {
    local: walgit_git::LocalRepo,
    pub(crate) index: RefIndex,
    handle: Arc<RepoHandle>,
    access: ObjectAccess,
    /// Set if `access` reads the store.
    pin: Option<Pin>,
    /// Whether objects are readable (`Need::Objects` satisfied).
    objects: bool,
    reporter: Reporter,
    /// Shared render cache (object store) — set for remotely served repos.
    shared: Option<Prefixed>,
}
impl Repo {
    fn remote(&self) -> Option<Remote> {
        match (&self.access, &self.pin) {
            (ObjectAccess::Remote(r), Some(pin)) if self.objects => Some(Remote::new(
                r.clone(),
                self.local.clone(),
                self.reporter.clone(),
                pin.clone(),
            )),
            _ => None,
        }
    }
    /// Upgrade a refs-level view to objects (used by `resolve` for raw revisions).
    async fn need_objects(&mut self, st: &AppState) -> Result<(), ApiError> {
        if self.objects {
            return Ok(());
        }
        let (guard, access) = self
            .handle
            .sync_objects()
            .await
            .map_err(crate::smart::wal_err)?;
        self.pin = pin(&self.handle, &access).await;
        drop(guard);
        self.objects = true;
        self.access = access;
        self.shared = shared_cache(st, &self.handle, &self.access);
        Ok(())
    }
}

/// What a request needs from the local copy: refs only (cheap, always
/// possible) or objects too (packs on disk or the remote reader).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    Refs,
    Objects,
}

/// The lock of a request that reads objects from the store. Take it before the guard of the
/// sync goes, so that no file of the serving copy goes between the two.
async fn pin(handle: &RepoHandle, access: &ObjectAccess) -> Option<Pin> {
    if access.is_remote() {
        Some(Arc::new(handle.pin_local_objects().await))
    } else {
        None
    }
}

fn shared_cache(st: &AppState, handle: &RepoHandle, access: &ObjectAccess) -> Option<Prefixed> {
    (st.cfg.cache.shared_render_cache && access.is_remote()).then(|| handle.store().clone())
}

pub(crate) async fn open(
    st: &AppState,
    headers: &HeaderMap,
    owner: &str,
    name: &str,
) -> Result<Arc<RepoHandle>, ApiError> {
    st.auth.require_read(headers).await.map_err(auth_err)?;
    let id = walgit_git::RepoId::new(owner, name).map_err(|_| not_found("repository"))?;
    st.registry.open(&id).await.map_err(|e| match e {
        walgit_wal::WalError::NotFound => not_found("repository"),
        _ => crate::smart::wal_err(e),
    })
}

async fn view(
    st: &AppState,
    handle: Arc<RepoHandle>,
    need: Need,
    reporter: Reporter,
) -> Result<Repo, ApiError> {
    let (guard, access, objects) = match need {
        Need::Refs => (
            handle.sync_refs().await.map_err(crate::smart::wal_err)?,
            ObjectAccess::Local,
            false,
        ),
        Need::Objects => {
            let (g, a) = handle.sync_objects().await.map_err(crate::smart::wal_err)?;
            (g, a, true)
        }
    };
    // The guard is held until the local handle has been cloned and the request
    // has the refs of this manifest version. The local repository itself is
    // thread-safe and subsequent git commands read its synced state.
    let local = handle.local().clone();
    let refs = handle.read_refs(walgit_git::LocalRepo::refs_arc).await;
    let index = RefIndex::new(refs.map_err(internal)?);
    let pin = pin(&handle, &access).await;
    drop(guard);
    let shared = shared_cache(st, &handle, &access);
    Ok(Repo {
        local,
        index,
        handle,
        access,
        pin,
        objects,
        reporter,
        shared,
    })
}

/// The key of an immutable answer. The next repository with a name has another storage ID,
/// so it never gets an answer of the deleted one.
pub(crate) fn cache_key(handle: &RepoHandle, answer: &str) -> String {
    match handle.storage_id() {
        "" => format!("{}\0{answer}", handle.id()),
        storage => format!("{}@{storage}\0{answer}", handle.id()),
    }
}

fn shared_key(cache_key: &str) -> String {
    use sha1::Digest;
    let h = sha1::Sha1::digest(cache_key.as_bytes());
    format!("{SHARED_CACHE_PREFIX}{}.json", hex::encode(h))
}

/// Run one endpoint: auth + open, immutable caches, then either a plain
/// response or (when the answer needs long work and the client accepts it)
/// the SSE envelope streaming the repo's progress until the result.
pub(crate) async fn run<F, Fut>(
    st: &Arc<AppState>,
    headers: &HeaderMap,
    owner: &str,
    name: &str,
    need: Need,
    immutable_answer: Option<String>,
    work: F,
) -> Result<Response, ApiError>
where
    F: FnOnce(Repo) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Rendered, ApiError>> + Send + 'static,
{
    let handle = open(st, headers, owner, name).await?;
    if immutable_answer.is_some() {
        // A hit needs no other sync, and an open handle can belong to a deleted repository.
        drop(handle.sync_refs().await.map_err(crate::smart::wal_err)?);
    }
    let slow = need == Need::Objects && !handle.packs_ready();
    if let Some(key) = &immutable_answer.map(|answer| cache_key(&handle, &answer)) {
        if let Some(hit) = st.caches.api_immutable.get(key) {
            metrics::counter!("walgit_api_immutable_hit", "tier" => "memory").increment(1);
            return Ok(Rendered::json(hit, IMMUTABLE, None).into_response(headers));
        }
        if slow
            && st.cfg.cache.shared_render_cache
            && let Ok(walgit_store::GetResult::Object { body, meta }) = handle
                .store()
                .get(&shared_key(key), GetOptions::default())
                .await
            && let Ok(b) = walgit_store::util::collect(body, meta.size as usize).await
        {
            metrics::counter!("walgit_api_immutable_hit", "tier" => "store").increment(1);
            st.caches.api_immutable.insert(key.clone(), b.clone());
            return Ok(Rendered::json(b, IMMUTABLE, None).into_response(headers));
        }
    }
    if slow && crate::sse::wants_sse(headers) {
        let (tx, rx) = tokio::sync::broadcast::channel(256);
        let sources = vec![handle.subscribe_progress(), rx];
        let st2 = st.clone();
        let fut = async move {
            let repo = view(&st2, handle, need, Reporter::for_repo(tx)).await?;
            work(repo).await
        };
        return Ok(crate::sse::envelope(sources, fut));
    }
    let repo = view(st, handle, need, Reporter::none()).await?;
    Ok(work(repo).await?.into_response(headers))
}

// ---- response helpers --------------------------------------------------------

pub(crate) fn etag_for(sha: &str) -> String {
    format!("\"{sha}\"")
}
pub(crate) fn json_swr<T: Serialize>(value: &T, etag: Option<&str>) -> Rendered {
    Rendered::json(json_bytes(value), SWR, etag.map(str::to_string))
}
fn json_bytes<T: Serialize>(value: &T) -> bytes::Bytes {
    bytes::Bytes::from(serde_json::to_vec(value).unwrap_or_default())
}
fn is_full_sha(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Finish a ref-or-sha addressed request: immutable (+LRU +shared cache) or
/// SWR+ETag (304 handled by `Rendered::into_response`).
fn finish(
    st: &AppState,
    r: &Repo,
    immutable: bool,
    cache_key: &str,
    sha: &str,
    body: bytes::Bytes,
) -> Rendered {
    if immutable {
        st.caches
            .api_immutable
            .insert(cache_key.to_string(), body.clone());
        if let Some(store) = &r.shared {
            let store = store.clone();
            let key = shared_key(cache_key);
            let b = body.clone();
            tokio::spawn(async move {
                if let Err(e) = store
                    .put(&key, PutBody::Bytes(b), PutMode::Overwrite.into())
                    .await
                {
                    tracing::debug!(error = %e, key, "shared render cache put failed");
                }
            });
        }
        return Rendered::json(body, IMMUTABLE, None);
    }
    Rendered::json(body, SWR, Some(etag_for(sha)))
}

// ---- instance ----------------------------------------------------------------

/// Which instance answered (kind/name/revision/build) — footer of the UI. Not
/// cached: every response should reflect the machine that produced it.
async fn instance_info(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    st.auth.require_read(&headers).await.map_err(auth_err)?;
    let mut r = axum::Json(crate::instance::info(&st.cfg)).into_response();
    r.headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    Ok(r)
}

// ---- owners ------------------------------------------------------------------

pub(crate) async fn owners(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    st.auth.require_read(&headers).await.map_err(auth_err)?;
    let repos = st.registry.list().await.map_err(internal)?;
    let mut out: Vec<String> = repos.into_iter().map(|r| r.owner().to_string()).collect();
    out.sort();
    out.dedup();
    Ok(json_swr(&out, None).into_response(&headers))
}
pub(crate) async fn owner_repos(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(owner): Path<String>,
) -> Result<Response, ApiError> {
    st.auth.require_read(&headers).await.map_err(auth_err)?;
    let repos = st.registry.list().await.map_err(internal)?;
    let mut out: Vec<String> = repos
        .into_iter()
        .filter(|r| r.owner() == owner)
        .map(|r| r.name().to_string())
        .collect();
    out.sort();
    out.dedup();
    Ok(json_swr(&out, None).into_response(&headers))
}

// ---- refs --------------------------------------------------------------------

async fn refs(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    run(
        &st,
        &headers,
        &owner,
        &repo_name,
        Need::Refs,
        None,
        |r| async move {
            let head = r.index.head().map(|(name, sha)| RefInfo { name, sha });
            let etag = etag_for(head.as_ref().map_or("unborn", |h| h.sha.as_str()));
            Ok(json_swr(&Refs { head }, Some(&etag)))
        },
    )
    .await
}

async fn ref_list(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name, kind)): Path<(String, String, String)>,
    Query(q): Query<RefListQuery>,
) -> Result<Response, ApiError> {
    let wants_sse = crate::sse::wants_sse(&headers);
    let handle = open(&st, &headers, &owner, &repo_name).await?;
    let r = view(&st, handle, Need::Refs, Reporter::none()).await?;
    let page = tokio::task::spawn_blocking(move || ref_page(&r.index, &kind, &q)).await;
    let RefPage { refs, more } = page.map_err(|e| internal(task_failed(e)))??;
    if wants_sse {
        // Streamed form: one `ref` packet per ref, then `done` (web/API.md).
        let mut items: Vec<Result<bytes::Bytes, std::convert::Infallible>> =
            Vec::with_capacity(refs.len() + 1);
        for r in &refs {
            items.push(Ok(crate::sse::packet("ref", r)));
        }
        items.push(Ok(crate::sse::packet(
            "done",
            &serde_json::json!({ "more": more }),
        )));
        let mut resp = crate::sse::sse_response(futures::stream::iter(items));
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, SWR.parse().unwrap());
        return Ok(resp);
    }
    Ok(json_swr(&RefPage { refs, more }, None).into_response(&headers))
}

/// One page of the branches or of the tags. With `q`, it can examine each name.
fn ref_page(index: &RefIndex, kind: &str, q: &RefListQuery) -> Result<RefPage, ApiError> {
    let list = match kind {
        "branches" => index.branches(),
        "tags" => index.tags(),
        _ => return Err(not_found("ref namespace")),
    };
    let n = q.n.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let prefix = q
        .prefix
        .as_deref()
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty())
        .map(|p| format!("{p}/"));
    let needle =
        q.q.as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
    let after = q.after.as_deref().unwrap_or("");
    // Byte-sorted: skip straight to the first candidate (> after, >= prefix).
    let lower = match &prefix {
        Some(p) if p.as_str() > after => p.as_str(),
        _ => after,
    };
    let start = list
        .partition_point(|item| short_ref(item).0 < lower)
        .max(list.partition_point(|item| short_ref(item).0 <= after));
    let mut refs = Vec::with_capacity(n.min(256));
    let mut more = false;
    for item in &list[start..] {
        let (name, sha) = short_ref(item);
        if let Some(p) = &prefix
            && !name.starts_with(p.as_str())
        {
            break; // sorted: no further names share the prefix
        }
        if let Some(nd) = &needle
            && !name.to_ascii_lowercase().contains(nd.as_str())
        {
            continue;
        }
        if refs.len() == n {
            more = true;
            break;
        }
        refs.push(RefInfo {
            name: name.to_string(),
            sha: sha.to_string(),
        });
    }
    Ok(RefPage { refs, more })
}

// ---- resolve -----------------------------------------------------------------

/// §3: longest branch/tag prefix of `rest` wins (branch beats tag on ties);
/// else the first segment must be a commit-ish; empty -> default branch.
async fn resolve_rest(r: &Repo, rest: &str) -> Result<Resolved, ApiError> {
    let rest = rest.trim_matches('/');
    if rest.is_empty() {
        let (name, sha) = r.index.head().ok_or_else(|| not_found("unborn HEAD"))?;
        return Ok(Resolved {
            ref_name: name,
            sha,
            path: String::new(),
            kind: "branch",
        });
    }
    // Candidate prefixes, longest first.
    let mut cut_points: Vec<usize> = rest.match_indices('/').map(|(i, _)| i).collect();
    cut_points.push(rest.len());
    for &cut in cut_points.iter().rev() {
        let name = &rest[..cut];
        let path = rest[cut..].trim_start_matches('/').to_string();
        if let Some(sha) = r.index.branch(name) {
            return Ok(Resolved {
                ref_name: name.to_string(),
                sha: sha.to_string(),
                path,
                kind: "branch",
            });
        }
        if let Some(sha) = r.index.tag(name) {
            return Ok(Resolved {
                ref_name: name.to_string(),
                sha: sha.to_string(),
                path,
                kind: "tag",
            });
        }
    }
    let (first, path) = match rest.split_once('/') {
        Some((f, p)) => (f, p.to_string()),
        None => (rest, String::new()),
    };
    let sha = rev_parse_commit(r, first).await?;
    Ok(Resolved {
        ref_name: first.to_string(),
        sha,
        path,
        kind: "commit",
    })
}

/// Resolve a single revision name (no path): branch, tag, then git rev-parse.
async fn resolve_name(r: &Repo, name: &str) -> Result<Resolved, ApiError> {
    if (name.is_empty() || name == "HEAD")
        && let Some((n, sha)) = r.index.head()
    {
        return Ok(Resolved {
            ref_name: n,
            sha,
            path: String::new(),
            kind: "branch",
        });
    }
    if let Some(sha) = r.index.branch(name) {
        return Ok(Resolved {
            ref_name: name.into(),
            sha: sha.into(),
            path: String::new(),
            kind: "branch",
        });
    }
    if let Some(sha) = r.index.tag(name) {
        return Ok(Resolved {
            ref_name: name.into(),
            sha: sha.into(),
            path: String::new(),
            kind: "tag",
        });
    }
    let sha = rev_parse_commit(r, name).await?;
    Ok(Resolved {
        ref_name: name.into(),
        sha,
        path: String::new(),
        kind: "commit",
    })
}

/// `rev-parse --verify <rev>^{commit}`: local git when objects are on disk,
/// the pack indexes (unique prefix, tag peel) when served remotely.
async fn rev_parse_commit(r: &Repo, rev: &str) -> Result<String, ApiError> {
    if rev.is_empty() || rev.starts_with('-') {
        return Err(not_found("revision"));
    }
    if !r.objects {
        return Err(not_found(format!("unknown revision {rev}")));
    }
    if let Some(remote) = r.remote() {
        return Ok(remote.resolve_commitish(rev).await?.to_string());
    }
    let out = git(
        &r.local,
        vec![
            "rev-parse".into(),
            "--verify".into(),
            "--quiet".into(),
            "--end-of-options".into(),
            format!("{rev}^{{commit}}"),
        ],
    )
    .await
    .map_err(|_| not_found(format!("unknown revision {rev}")))?;
    let sha = String::from_utf8_lossy(&out).trim().to_string();
    if sha.is_empty() {
        return Err(not_found(format!("unknown revision {rev}")));
    }
    Ok(sha)
}

async fn resolve_root(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    resolve_impl(&st, &headers, &owner, &repo_name, "").await
}
async fn resolve(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name, rest)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    resolve_impl(&st, &headers, &owner, &repo_name, &rest).await
}
async fn resolve_impl(
    st: &Arc<AppState>,
    headers: &HeaderMap,
    owner: &str,
    repo_name: &str,
    rest: &str,
) -> Result<Response, ApiError> {
    // Branch/tag names resolve from the index; a raw revision falls back to
    // object access. Refs-only first so huge repos still answer for named refs.
    let handle = open(st, headers, owner, repo_name).await?;
    let mut r = view(st, handle, Need::Refs, Reporter::none()).await?;
    let res = match resolve_rest(&r, rest).await {
        Ok(res) => res,
        Err(ApiError::NotFound(_)) if !r.objects => {
            r.need_objects(st).await?;
            resolve_rest(&r, rest).await?
        }
        Err(e) => return Err(e),
    };
    let etag = etag_for(&res.sha);
    Ok(json_swr(&res, Some(&etag)).into_response(headers))
}

/// Split `{ref}/{path}` for tree/blob: a leading full sha is taken verbatim
/// (immutable response); otherwise §3 resolution (SWR + `ETag`).
fn split_addr(rest: &str) -> Option<(Resolved, bool)> {
    let rest = rest.trim_matches('/');
    let (first, path) = match rest.split_once('/') {
        Some((f, p)) => (f, p.trim_matches('/').to_string()),
        None => (rest, String::new()),
    };
    is_full_sha(first).then(|| {
        (
            Resolved {
                ref_name: first.to_string(),
                sha: first.to_string(),
                path,
                kind: "commit",
            },
            true,
        )
    })
}
async fn resolve_addr(r: &Repo, rest: &str) -> Result<(Resolved, bool), ApiError> {
    if let Some(x) = split_addr(rest) {
        return Ok(x);
    }
    Ok((resolve_rest(r, rest).await?, false))
}

// ---- git plumbing ------------------------------------------------------------

fn output_bytes(out: std::process::Output) -> Result<Vec<u8>, ApiError> {
    if out.status.success() {
        Ok(out.stdout)
    } else {
        Err(not_found(
            String::from_utf8_lossy(&out.stderr).trim().to_string(),
        ))
    }
}
async fn git(local: &walgit_git::LocalRepo, args: Vec<String>) -> Result<Vec<u8>, ApiError> {
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = local.git(&refs).await.map_err(internal)?;
    output_bytes(out)
}

/// The object that `res.path` names in the tree of the commit, if its type is
/// `kind`, and its size (see [`sole_entry`]). Never give `<sha>:<path>` to git:
/// some versions first read the whole text as `git describe` output, so a path
/// that ends with `-g<hex>` selects any object of the repository.
async fn local_entry(
    local: &walgit_git::LocalRepo,
    res: &Resolved,
    kind: &str,
) -> Result<(String, Option<i64>), ApiError> {
    let args = [
        "--literal-pathspecs",
        "ls-tree",
        "-l",
        "-z",
        "--full-tree",
        &res.sha,
        "--",
        &res.path,
    ];
    let out = local.git(&args).await.map_err(internal)?;
    // The stderr of a refused path names the local directory, so do not send it.
    let entry = if out.status.success() {
        sole_entry(&out.stdout, res.path.as_bytes())
    } else {
        None
    };
    let (found, id, size) = entry
        .ok_or_else(|| not_found(format!("path '{}' does not exist in {}", res.path, res.sha)))?;
    if found != kind {
        return Err(not_found(format!("'{}' is not a {kind}", res.path)));
    }
    Ok((id.to_string(), size))
}

/// Type, id and size of the only entry in `ls-tree -l -z` output. `ls-tree`
/// normalizes a path (`./a`, `a//b`) and lists a directory for `.`, so the name
/// must be equal to `path`, byte for byte. Only a blob has a size, and git reads
/// it from the object header. An absent blob has the text `BAD` in its place.
fn sole_entry<'a>(out: &'a [u8], path: &[u8]) -> Option<(&'a str, &'a str, Option<i64>)> {
    let entry = out.strip_suffix(b"\0")?;
    let tab = entry.iter().position(|b| *b == b'\t')?;
    let (meta, name) = entry.split_at(tab);
    if name.strip_prefix(b"\t")? != path {
        return None;
    }
    // git pads the size with spaces.
    let mut fields = std::str::from_utf8(meta).ok()?.split_ascii_whitespace();
    let (_mode, kind, id) = (fields.next()?, fields.next()?, fields.next()?);
    let size = fields.next().and_then(|s| s.parse().ok());
    Some((kind, id, size))
}

fn parse_commit_record(record: &str) -> Option<Commit> {
    let mut p = record.split('\0');
    let sha = p.next()?.trim().to_string();
    if sha.is_empty() {
        return None;
    }
    let parents = p.next()?.split_whitespace().map(str::to_string).collect();
    Some(
        Commit {
            sha,
            parents,
            author: p.next()?.to_string(),
            author_email: p.next()?.to_string(),
            author_date: p.next()?.to_string(),
            committer: p.next()?.to_string(),
            commit_date: p.next()?.to_string(),
            subject: p.next()?.to_string(),
            body: String::new(),
            trailers: Vec::new(),
        }
        .with_body(p.next().unwrap_or("")),
    )
}
fn parse_commits(bytes: &[u8]) -> Vec<Commit> {
    String::from_utf8_lossy(bytes)
        .split('\x1e')
        .filter_map(parse_commit_record)
        .collect()
}
fn log_format() -> String {
    "%x1e%H%x00%P%x00%an%x00%ae%x00%aI%x00%cn%x00%cI%x00%s%x00%b%x00".to_string()
}

// ---- tree ----------------------------------------------------------------------

/// Not the word `tree`: a stored answer with that key can contain a README above
/// `MAX_BLOB`.
fn tree_key(sha: &str, path: &str) -> String {
    format!("tree2\0{sha}\0{path}")
}

async fn tree(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name, rest)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    let key = split_addr(&rest).map(|(res, _)| tree_key(&res.sha, &res.path));
    let st2 = st.clone();
    run(
        &st,
        &headers,
        &owner,
        &repo_name,
        Need::Objects,
        key,
        move |r| async move {
            let (res, immutable) = resolve_addr(&r, &rest).await?;
            let key = cache_key(&r.handle, &tree_key(&res.sha, &res.path));
            if immutable && let Some(hit) = st2.caches.api_immutable.get(&key) {
                return Ok(Rendered::json(hit, IMMUTABLE, None));
            }
            let (body, complete) = match r.remote() {
                Some(remote) => render_tree_remote(&st2, &remote, &res).await?,
                None => render_tree(&st2, &r.handle, &r.local, &res).await?,
            };
            if !complete {
                // The next request reads the objects again.
                return Ok(Rendered::json(body, "no-store", None));
            }
            Ok(finish(&st2, &r, immutable, &key, &res.sha, body))
        },
    )
    .await
}

/// Tree listing from the local packs. The flag is false if a read of a size, of
/// the newest commit or of the README failed: the cache cleanup can remove the
/// packs under a web read, and such a listing is not the final answer.
async fn render_tree(
    st: &AppState,
    handle: &RepoHandle,
    local: &walgit_git::LocalRepo,
    res: &Resolved,
) -> Result<(bytes::Bytes, bool), ApiError> {
    let spec = if res.path.is_empty() {
        format!("{}^{{tree}}", res.sha)
    } else {
        local_entry(local, res, "tree").await?.0
    };
    let bytes = git(
        local,
        vec!["ls-tree".into(), "-l".into(), "-z".into(), spec],
    )
    .await?;
    let mut entries = Vec::new();
    for item in bytes.split(|b| *b == 0).filter(|x| !x.is_empty()) {
        let Some(tab) = item.iter().position(|b| *b == b'\t') else {
            continue;
        };
        let (meta, name) = item.split_at(tab);
        let name = &name[1..];
        // `ls-tree -l` right-aligns the size with padding spaces.
        let fields: Vec<&[u8]> = meta
            .split(|b| *b == b' ')
            .filter(|f| !f.is_empty())
            .collect();
        if fields.len() < 4 {
            continue;
        }
        let kind = String::from_utf8_lossy(fields[1]).to_string();
        let size = if kind == "blob" {
            String::from_utf8_lossy(fields[3]).parse().unwrap_or(-1)
        } else {
            -1
        };
        entries.push(TreeEntry {
            name: String::from_utf8_lossy(name).to_string(),
            kind,
            mode: String::from_utf8_lossy(fields[0]).to_string(),
            size,
            sha: String::from_utf8_lossy(fields[2]).to_string(),
        });
    }
    sort_entries(&mut entries);
    let mut complete = missing_sizes_are_final(handle, &entries).await;
    let (commit, known) = header_commit(newest_commit(local, &res.sha, &res.path).await);
    complete &= known;
    let mut readme = None;
    if let Some(e) = readable_readme(&entries) {
        let contents = local_contents(handle, local).await;
        let (found, known) = readme_of(e, read_readme(st, contents, e).await)?;
        readme = found;
        complete &= known;
    }
    let body = json_bytes(&Tree {
        ref_name: res.ref_name.clone(),
        sha: res.sha.clone(),
        path: res.path.clone(),
        entries,
        commit,
        readme,
    });
    Ok((body, complete))
}

/// Whether a later request gives the same sizes. Git writes the same text for a
/// blob that the content rule left absent and for one that it cannot read now;
/// only the absent-blob record tells them apart.
async fn missing_sizes_are_final(handle: &RepoHandle, entries: &[TreeEntry]) -> bool {
    let unsized_blobs: Vec<&str> = entries
        .iter()
        .filter(|e| e.kind == "blob" && e.size < 0)
        .map(|e| e.sha.as_str())
        .collect();
    if unsized_blobs.is_empty() {
        return true;
    }
    let Ok(Some(record)) = handle.load_absent(&handle.manifest()).await else {
        return false;
    };
    unsized_blobs.iter().all(|sha| {
        gix_hash::ObjectId::from_hex(sha.as_bytes()).is_ok_and(|id| record.blobs.contains(&id))
    })
}

/// The commit in the header of a listing, and whether that answer is final. A
/// `git log` that names no commit is final; one that failed is not.
fn header_commit(log: Result<Vec<u8>, ApiError>) -> (Option<Commit>, bool) {
    match log {
        Ok(bytes) => (parse_commits(&bytes).into_iter().next(), true),
        Err(_) => (None, false),
    }
}

fn sort_entries(entries: &mut [TreeEntry]) {
    entries.sort_by(|a, b| {
        let ad = a.kind == "tree";
        let bd = b.kind == "tree";
        bd.cmp(&ad)
            .then_with(|| a.name.as_bytes().cmp(b.name.as_bytes()))
    });
}
fn readme_entry(entries: &[TreeEntry]) -> Option<&TreeEntry> {
    entries.iter().find(|e| {
        e.kind == "blob"
            && [
                "readme",
                "readme.md",
                "readme.markdown",
                "readme.txt",
                "readme.rst",
            ]
            .contains(&e.name.to_ascii_lowercase().as_str())
    })
}
/// The README of a listing, if its size is known and not above `MAX_BLOB`.
fn readable_readme(entries: &[TreeEntry]) -> Option<&TreeEntry> {
    readme_entry(entries).filter(|e| (0..=MAX_BLOB as i64).contains(&e.size))
}

async fn read_readme(
    st: &AppState,
    contents: Result<Contents, ReadError>,
    entry: &TreeEntry,
) -> Result<Vec<u8>, ContentError> {
    let id = gix_hash::ObjectId::from_hex(entry.sha.as_bytes());
    content(st, contents, id.map_err(|_| ContentError::Absent)?).await
}

/// The README of a listing, and whether that answer is final. A README above the complete
/// memory limit is as one above `MAX_BLOB`. A wait without memory is an error, because a cache
/// must not keep a listing that lacks its README only for this time.
fn readme_of(
    entry: &TreeEntry,
    content: Result<Vec<u8>, ContentError>,
) -> Result<(Option<Readme>, bool), ApiError> {
    match content {
        Ok(data) => {
            let readme = String::from_utf8(data).ok().map(|contents| Readme {
                name: entry.name.clone(),
                contents,
            });
            Ok((readme, true))
        }
        Err(ContentError::TooCostly) => Ok((None, true)),
        Err(ContentError::NoMemory) => Err(no_memory()),
        Err(ContentError::Absent | ContentError::Read(_)) => Ok((None, false)),
    }
}

/// Tree listing straight from the remote pack set: entries from the parsed
/// tree, blob sizes from pack entry headers (concurrent), the newest commit
/// via a bounded walk, README read directly. The flag is false if a read of a
/// size or of the README failed: such a listing is not the final answer.
async fn render_tree_remote(
    st: &AppState,
    remote: &Remote,
    res: &Resolved,
) -> Result<(bytes::Bytes, bool), ApiError> {
    let sha =
        gix_hash::ObjectId::from_hex(res.sha.as_bytes()).map_err(|_| not_found("revision"))?;
    remote.reporter.notice(format!(
        "Reading {} from the WAL pack set",
        if res.path.is_empty() {
            "the root tree".to_string()
        } else {
            format!("tree {}", res.path)
        }
    ));
    let (_c, target, mode) = remote.fault_path(&sha, &res.path).await?;
    if !mode.is_tree() {
        return Err(not_found(format!("'{}' is not a tree", res.path)));
    }
    let raw = remote.tree_entries(&target).await?;
    let total = raw.len();
    let sized: Vec<(TreeEntry, bool)> = futures::stream::iter(raw)
        .map(|e| async move {
            let kind = match e.mode.kind() {
                gix_object::tree::EntryKind::Tree => "tree",
                gix_object::tree::EntryKind::Commit => "commit",
                _ => "blob",
            };
            // An absent object has no size, and a later request gives the same result.
            let (size, known) = if kind == "blob" {
                match remote.kind_and_size(&e.oid).await {
                    Ok(found) => (found.map_or(-1, |(_, s)| s as i64), true),
                    Err(_) => (-1, false),
                }
            } else {
                (-1, true)
            };
            let entry = TreeEntry {
                name: String::from_utf8_lossy(&e.name).to_string(),
                kind: kind.to_string(),
                mode: format!("{:06o}", e.mode.kind() as u16),
                size,
                sha: e.oid.to_string(),
            };
            (entry, known)
        })
        .buffer_unordered(32)
        .collect()
        .await;
    if total > 64 {
        remote.reporter.notice(format!("Sized {total} entries"));
    }
    let mut complete = sized.iter().all(|(_, known)| *known);
    let mut entries: Vec<TreeEntry> = sized.into_iter().map(|(entry, _)| entry).collect();
    sort_entries(&mut entries);
    let commit = remote
        .newest_touching(sha, &res.path)
        .await?
        .map(Commit::from);
    let mut readme = None;
    if let Some(e) = readable_readme(&entries) {
        let contents = Ok(Contents::Store(remote.packs.clone()));
        let (found, known) = readme_of(e, read_readme(st, contents, e).await)?;
        readme = found;
        complete &= known;
    }
    let body = json_bytes(&Tree {
        ref_name: res.ref_name.clone(),
        sha: res.sha.clone(),
        path: res.path.clone(),
        entries,
        commit,
        readme,
    });
    Ok((body, complete))
}

async fn newest_commit(
    local: &walgit_git::LocalRepo,
    sha: &str,
    path: &str,
) -> Result<Vec<u8>, ApiError> {
    let mut a = vec![
        "log".into(),
        "-1".into(),
        format!("--format={}", log_format()),
        sha.into(),
    ];
    if !path.is_empty() {
        a.push("--".into());
        a.push(path.into());
    }
    git(local, a).await
}

// ---- blob ----------------------------------------------------------------------

fn blob_key(sha: &str, path: &str) -> String {
    format!("blob\0{sha}\0{path}")
}

async fn blob(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name, rest)): Path<(String, String, String)>,
    Query(q): Query<BlobQuery>,
) -> Result<Response, ApiError> {
    let raw = q.raw.is_some();
    // `?raw` is a page navigation (the "Raw" link): never the SSE envelope.
    let mut plain_headers = headers.clone();
    if raw {
        plain_headers.remove(header::ACCEPT);
    }
    let key = if raw {
        None
    } else {
        split_addr(&rest).map(|(res, _)| blob_key(&res.sha, &res.path))
    };
    let st2 = st.clone();
    run(
        &st,
        &plain_headers,
        &owner,
        &repo_name,
        Need::Objects,
        key,
        move |r| async move {
            let (res, immutable) = resolve_addr(&r, &rest).await?;
            if res.path.is_empty() {
                return Err(not_found("blob path"));
            }
            let name = res.path.rsplit('/').next().unwrap_or(&res.path).to_string();
            let (size, bytes): (i64, Option<Vec<u8>>) = if let Some(remote) = r.remote() {
                let sha = gix_hash::ObjectId::from_hex(res.sha.as_bytes())
                    .map_err(|_| not_found("revision"))?;
                remote
                    .reporter
                    .notice(format!("Reading {} from the WAL pack set", res.path));
                let (_c, target, mode) = remote.fault_path(&sha, &res.path).await?;
                if !mode.is_blob_or_symlink() {
                    return Err(not_found(format!("'{}' is not a file", res.path)));
                }
                let Some((_, size)) = remote.kind_and_size(&target).await? else {
                    let refusal = refusal_of(&r.handle, &target).await;
                    let refusal = refusal.ok_or_else(|| not_found("blob"))?;
                    return Ok(refused_blob(&res, name, refusal));
                };
                if size as usize > MAX_BLOB {
                    (size as i64, None)
                } else {
                    let contents = Ok(Contents::Store(remote.packs.clone()));
                    let bytes = content(&st2, contents, target).await;
                    let bytes = bytes.map_err(|e| content_error(&target, e))?;
                    (size as i64, Some(bytes))
                }
            } else {
                let (id, size) = local_entry(&r.local, &res, "blob").await?;
                match size {
                    Some(size) if size > MAX_BLOB as i64 => (size, None),
                    // Without a size the blob is absent. Without a reason the read reports it.
                    size => {
                        let oid = gix_hash::ObjectId::from_hex(id.as_bytes())
                            .map_err(|_| not_found("blob"))?;
                        if size.is_none()
                            && let Some(refusal) = refusal_of(&r.handle, &oid).await
                        {
                            return Ok(refused_blob(&res, name, refusal));
                        }
                        let contents = local_contents(&r.handle, &r.local).await;
                        let bytes = content(&st2, contents, oid).await;
                        let bytes = bytes.map_err(|e| content_error(&oid, e))?;
                        (bytes.len() as i64, Some(bytes))
                    }
                }
            };
            let is_text = size <= MAX_BLOB as i64
                && bytes
                    .as_ref()
                    .is_some_and(|b| !b.contains(&0) && std::str::from_utf8(b).is_ok());
            if raw && is_text {
                let etag = etag_for(&res.sha);
                return Ok(Rendered {
                    body: bytes::Bytes::from(bytes.unwrap_or_default()),
                    content_type: "text/plain; charset=utf-8",
                    cache_control: if immutable { IMMUTABLE } else { SWR },
                    etag: (!immutable).then_some(etag),
                });
            }
            let b = if size > MAX_BLOB as i64 {
                Blob {
                    ref_name: res.ref_name.clone(),
                    sha: res.sha.clone(),
                    path: res.path.clone(),
                    name,
                    size,
                    contents: None,
                    binary: None,
                    too_large: Some(true),
                }
            } else if !is_text {
                Blob {
                    ref_name: res.ref_name.clone(),
                    sha: res.sha.clone(),
                    path: res.path.clone(),
                    name,
                    size,
                    contents: None,
                    binary: Some(true),
                    too_large: None,
                }
            } else {
                Blob {
                    ref_name: res.ref_name.clone(),
                    sha: res.sha.clone(),
                    path: res.path.clone(),
                    name,
                    size,
                    contents: Some(
                        String::from_utf8(bytes.unwrap_or_default()).unwrap_or_default(),
                    ),
                    binary: None,
                    too_large: None,
                }
            };
            let key = cache_key(&r.handle, &blob_key(&res.sha, &res.path));
            Ok(finish(&st2, &r, immutable, &key, &res.sha, json_bytes(&b)))
        },
    )
    .await
}

/// Reads a content with a part of the shared memory limit.
async fn content(
    st: &AppState,
    contents: Result<Contents, ReadError>,
    id: gix_hash::ObjectId,
) -> Result<Vec<u8>, ContentError> {
    let contents = contents.map_err(ContentError::Read)?;
    let copies = contents.find(id).await.map_err(ContentError::Read)?;
    contents.read(id, copies, &st.decode_memory).await
}

async fn local_contents(
    handle: &RepoHandle,
    local: &walgit_git::LocalRepo,
) -> Result<Contents, ReadError> {
    let pin = Arc::new(handle.pin_local_objects().await);
    let local = local.clone();
    let contents = blocking(move || Contents::local(&local, pin)).await?;
    contents.map_err(|e| git_error("contents", e))
}

fn no_memory() -> ApiError {
    ApiError::ServiceUnavailable("other reads use the memory for contents; retry".into())
}

fn content_error(id: &gix_hash::oid, error: ContentError) -> ApiError {
    match error {
        ContentError::Absent => not_found(format!("blob {id}")),
        // Not 503: a repeat cannot help. Not 404: the content is present.
        ContentError::TooCostly => ApiError::Internal(
            "the read of this content needs more memory than server.max_decode_bytes".into(),
        ),
        ContentError::NoMemory => no_memory(),
        ContentError::Read(e) => {
            // The error can name a local path, so the answer does not have its text.
            tracing::warn!(%id, error = e.text(), "unreadable blob");
            ApiError::Internal("the content is not readable".into())
        }
    }
}

/// Why the contents rule refused the absent blob `id`.
async fn refusal_of(handle: &RepoHandle, id: &gix_hash::ObjectId) -> Option<Refusal> {
    let record = handle.load_absent(&handle.manifest()).await.ok()??;
    record.refused.get(id).copied()
}

/// The answer for a refused content. No cache keeps it, because a later fetch can bring the
/// content.
fn refused_blob(res: &Resolved, name: String, refusal: Refusal) -> Rendered {
    let is = |reason| (refusal.reason == reason).then_some(true);
    let body = json_bytes(&Blob {
        ref_name: res.ref_name.clone(),
        sha: res.sha.clone(),
        path: res.path.clone(),
        name,
        size: i64::try_from(refusal.size).unwrap_or(i64::MAX),
        contents: None,
        binary: is(RefusalReason::Binary),
        too_large: is(RefusalReason::TooLarge),
    });
    Rendered::json(body, "no-store", None)
}

// ---- commits -------------------------------------------------------------------

fn commits_key(sha: &str, path: &str, skip: usize, n: usize) -> String {
    format!("commits\0{sha}\0{path}\0{skip}\0{n}")
}

async fn commits(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name)): Path<(String, String)>,
    Query(q): Query<CommitQuery>,
) -> Result<Response, ApiError> {
    let reference = q.ref_.clone().unwrap_or_else(|| "HEAD".into());
    let skip = q.skip.unwrap_or(0);
    let n = q.n.unwrap_or(35).clamp(1, 200);
    let path = q.path.clone().unwrap_or_default();
    let key = is_full_sha(&reference).then(|| commits_key(&reference, &path, skip, n));
    let st2 = st.clone();
    run(
        &st,
        &headers,
        &owner,
        &repo_name,
        Need::Objects,
        key,
        move |r| async move {
            let (res, immutable) = if is_full_sha(&reference) {
                (
                    Resolved {
                        ref_name: reference.clone(),
                        sha: reference.clone(),
                        path: String::new(),
                        kind: "commit",
                    },
                    true,
                )
            } else {
                (resolve_name(&r, &reference).await?, false)
            };
            let key = cache_key(&r.handle, &commits_key(&res.sha, &path, skip, n));
            if immutable && let Some(hit) = st2.caches.api_immutable.get(&key) {
                return Ok(Rendered::json(hit, IMMUTABLE, None));
            }
            let mut cs: Vec<Commit> = if let Some(remote) = r.remote() {
                let start = gix_hash::ObjectId::from_hex(res.sha.as_bytes())
                    .map_err(|_| not_found("revision"))?;
                let label = if path.is_empty() {
                    "Walking history".to_string()
                } else {
                    format!("Walking history of {path}")
                };
                remote.reporter.notice(format!(
                    "{label} from {} (reading commits from the WAL pack set)",
                    &res.sha[..12]
                ));
                let all = remote
                    .walk(
                        start,
                        (!path.is_empty()).then_some(path.as_str()),
                        skip + n + 1,
                        &label,
                    )
                    .await?;
                all.into_iter().skip(skip).map(Commit::from).collect()
            } else {
                let mut a = vec![
                    "log".into(),
                    format!("--format={}", log_format()),
                    "--no-color".into(),
                    format!("--skip={skip}"),
                    format!("-{count}", count = n.saturating_add(1)),
                    res.sha.clone(),
                ];
                if !path.is_empty() {
                    a.extend(["--".into(), path.clone()]);
                }
                parse_commits(&git(&r.local, a).await?)
            };
            let more = cs.len() > n;
            if more {
                cs.truncate(n);
            }
            let body = json_bytes(&Commits {
                ref_name: res.ref_name.clone(),
                sha: res.sha.clone(),
                commits: cs,
                more,
            });
            Ok(finish(&st2, &r, immutable, &key, &res.sha, body))
        },
    )
    .await
}

// ---- commit detail -------------------------------------------------------------

fn commit_key(sha: &str) -> String {
    format!("commit\0{sha}")
}

async fn commit_detail(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((owner, repo_name, rev)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    let key = is_full_sha(&rev).then(|| commit_key(&rev));
    let st2 = st.clone();
    run(
        &st,
        &headers,
        &owner,
        &repo_name,
        Need::Objects,
        key,
        move |r| async move {
            let immutable = is_full_sha(&rev);
            let sha = if immutable {
                rev.clone()
            } else {
                resolve_name(&r, &rev).await?.sha
            };
            let key = cache_key(&r.handle, &commit_key(&sha));
            if immutable && let Some(hit) = st2.caches.api_immutable.get(&key) {
                return Ok(Rendered::json(hit, IMMUTABLE, None));
            }
            if let Some(remote) = r.remote() {
                // Fault the commit, its first parent and every object the diff
                // touches into the loose store; `git show` below then runs as-is.
                let oid = gix_hash::ObjectId::from_hex(sha.as_bytes())
                    .map_err(|_| not_found("commit"))?;
                remote.reporter.notice(format!(
                    "Reading commit {} from the WAL pack set",
                    &sha[..12]
                ));
                remote.fault_commit_diff(&oid).await?;
            }
            let commit = parse_commits(
                // `--diff-merges=off`: plain `show -s` on a merge still sets up
                // the combined diff and reads the other parents' subtrees (on a
                // remotely served repo those are exactly the objects we did not
                // fault).
                &git(
                    &r.local,
                    vec![
                        "show".into(),
                        "-s".into(),
                        "--diff-merges=off".into(),
                        format!("--format={}", log_format()),
                        sha.clone(),
                    ],
                )
                .await?,
            )
            .into_iter()
            .next()
            .ok_or_else(|| not_found("commit"))?;
            let stat_out = git(
                &r.local,
                vec![
                    "show".into(),
                    "--format=".into(),
                    "--numstat".into(),
                    "-M".into(),
                    "--diff-merges=first-parent".into(),
                    "--root".into(),
                    sha.clone(),
                ],
            )
            .await?;
            let stats = parse_stats(&stat_out);
            let patch = String::from_utf8_lossy(
                &git(
                    &r.local,
                    vec![
                        "show".into(),
                        "--format=".into(),
                        "-p".into(),
                        "-M".into(),
                        "--no-color".into(),
                        "--no-ext-diff".into(),
                        "--diff-merges=first-parent".into(),
                        "--root".into(),
                        sha.clone(),
                    ],
                )
                .await?,
            )
            .into_owned();
            let body = json_bytes(&CommitDetail {
                commit,
                stats,
                patch,
            });
            Ok(finish(&st2, &r, immutable, &key, &sha, body))
        },
    )
    .await
}
fn parse_stats(bytes: &[u8]) -> Vec<Stat> {
    String::from_utf8_lossy(bytes)
        .lines()
        .filter_map(|line| {
            let f: Vec<&str> = line.split('\t').collect();
            if f.len() < 3 || (!f[0].chars().all(|c| c.is_ascii_digit()) && f[0] != "-") {
                return None;
            }
            let path = normalize_rename(f[2]);
            Some(Stat {
                path,
                additions: if f[0] == "-" {
                    -1
                } else {
                    f[0].parse().unwrap_or(-1)
                },
                deletions: if f[1] == "-" {
                    -1
                } else {
                    f[1].parse().unwrap_or(-1)
                },
            })
        })
        .collect()
}
/// `git --numstat -M` prints renames as `old => new` or `prefix/{old => new}/suffix`;
/// return the new path.
fn normalize_rename(s: &str) -> String {
    if let (Some(open), Some(close)) = (s.find('{'), s.rfind('}'))
        && open < close
    {
        let inner = &s[open + 1..close];
        if let Some((_, new)) = inner.split_once(" => ") {
            let mut out = String::with_capacity(s.len());
            out.push_str(&s[..open]);
            out.push_str(new);
            out.push_str(&s[close + 1..]);
            return out.replace("//", "/");
        }
    }
    if let Some((_, new)) = s.split_once(" => ") {
        return new.to_string();
    }
    s.to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn sole_entry_needs_one_entry_with_the_exact_name() {
        let one = b"100644 blob 1234      12\td/b.txt\0";
        let blob = Some(("blob", "1234", Some(12)));
        assert_eq!(super::sole_entry(one, b"d/b.txt"), blob);
        assert_eq!(super::sole_entry(one, b"d//b.txt"), None);
        assert_eq!(super::sole_entry(one, b"b.txt"), None);
        assert_eq!(super::sole_entry(b"", b"d/b.txt"), None);
        let two = b"100644 blob 1234      12\ta\x00100644 blob 5678      12\tb\0";
        assert_eq!(super::sole_entry(two, b"a"), None);
        assert_eq!(super::sole_entry(two, b"b"), None);
        // Two names that are different bytes but the same text after a lossy conversion.
        let latin1 = b"100644 blob 1234      12\tcaf\xe9\0";
        assert_eq!(super::sole_entry(latin1, "caf\u{fffd}".as_bytes()), None);
        assert_eq!(super::sole_entry(latin1, b"caf\xe9"), blob);
        let tab = b"040000 tree 1234       -\ta\tb\0";
        let tree = Some(("tree", "1234", None));
        assert_eq!(super::sole_entry(tab, b"a\tb"), tree);
        let absent = b"100644 blob 1234     BAD\ta\0";
        let no_size = Some(("blob", "1234", None));
        assert_eq!(super::sole_entry(absent, b"a"), no_size);
    }

    #[test]
    fn a_listing_without_a_commit_is_final_only_if_git_log_succeeded() {
        let (commit, complete) = super::header_commit(Ok(Vec::new()));
        assert!(commit.is_none() && complete);
        let (commit, complete) = super::header_commit(Err(super::internal("no object")));
        assert!(commit.is_none() && !complete);
    }

    #[test]
    fn a_readme_needs_a_size_within_the_limit() {
        let entry = |name: &str, size: i64| super::TreeEntry {
            name: name.into(),
            kind: "blob".into(),
            mode: "100644".into(),
            size,
            sha: "1234".into(),
        };
        let max = super::MAX_BLOB as i64;
        for (size, readable) in [(-1, false), (0, true), (max, true), (max + 1, false)] {
            let entries = [entry("README.md", size)];
            let found = super::readable_readme(&entries).is_some();
            assert_eq!(found, readable, "{size}");
        }
        // The first name is the README, also if a second one is small.
        let two = [entry("README", max + 1), entry("README.md", 5)];
        assert!(super::readable_readme(&two).is_none());
    }

    #[test]
    fn a_listing_without_its_readme_is_final_only_for_a_final_reason() {
        use crate::error::ApiError;
        use crate::object_reads::{ContentError, ReadError};
        let entry = super::TreeEntry {
            name: "README".into(),
            kind: "blob".into(),
            mode: "100644".into(),
            size: 1,
            sha: "1234".into(),
        };
        let result = |content| {
            let result = super::readme_of(&entry, content);
            result.map(|(readme, complete)| (readme.map(|r| r.contents), complete))
        };
        let is = |content, expected| assert_eq!(result(content).ok(), Some(expected));
        is(Ok(b"text".to_vec()), (Some("text".into()), true));
        is(Ok(vec![0xff]), (None, true));
        is(Err(ContentError::TooCostly), (None, true));
        is(Err(ContentError::Absent), (None, false));
        is(Err(ContentError::Read(ReadError::Time)), (None, false));
        let error = result(Err(ContentError::NoMemory)).unwrap_err();
        assert!(matches!(error, ApiError::ServiceUnavailable(_)));
    }

    #[test]
    fn rename_paths() {
        assert_eq!(
            super::normalize_rename("src/{main.rs => app.rs}"),
            "src/app.rs"
        );
        assert_eq!(super::normalize_rename("{a => b}/x.rs"), "b/x.rs");
        assert_eq!(super::normalize_rename("a/{ => sub}/x.rs"), "a/sub/x.rs");
        assert_eq!(super::normalize_rename("old.rs => new.rs"), "new.rs");
        assert_eq!(super::normalize_rename("plain.rs"), "plain.rs");
    }
}
