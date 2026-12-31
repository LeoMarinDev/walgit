//! `GET /{owner}/{repo}/api/files/{commit}/{path}`: all files below one directory of one
//! commit, in pages. The route changes nothing.
//!
//! A caller takes the pages together as the complete list. A tree that is absent or damaged
//! is thus an error, never a shorter list.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, Uri};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE_NO_PAD};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use gix_hash::ObjectId;
use gix_object::Header;
use gix_object::tree::EntryKind;
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use walgit_git::file_list::{
    FilePage, ListError, ListObjects, ListRequest, ListedFile, MAX_PATH_BYTES, list_files,
};
use walgit_git::reached::LocalObjects;
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::{GitError, RepoId};
use walgit_wal::{ObjectAccess, RepoHandle};

use crate::AppState;
use crate::error::ApiError;
use crate::object_reads::{ReadError, RemoteObjects, git_error, synced_packs};
use crate::sse::Rendered;
use crate::web::api::{IMMUTABLE, auth_err, cache_key};

const DEFAULT_ENTRIES: u16 = 10_000;
const MAX_ENTRIES: u16 = 10_000;
const DEFAULT_SECONDS: u16 = 10;
const MAX_SECONDS: u16 = 60;
const MAX_LISTS: usize = 4;
const PARALLEL_READS: usize = 32;
/// All immutable answers share one small cache.
const MAX_CACHED_PAGE: usize = 1024 * 1024;

/// A list holds complete trees in memory, so all callers share one limit.
static PLACES: Semaphore = Semaphore::const_new(MAX_LISTS);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    n: Option<String>,
    after: Option<String>,
    timeout_seconds: Option<String>,
}

#[derive(Serialize)]
struct Listing {
    commit: String,
    #[serde(flatten)]
    path: PathText,
    entries: Vec<Entry>,
    /// The value of `after` for the next page.
    next: Option<String>,
}

#[derive(Serialize)]
struct Entry {
    #[serde(flatten)]
    path: PathText,
    mode: String,
    #[serde(rename = "type")]
    kind: &'static str,
    id: String,
    size: Option<u64>,
}

/// JSON has no text for a path that is not UTF-8.
#[derive(Serialize)]
enum PathText {
    #[serde(rename = "path")]
    Text(String),
    #[serde(rename = "path_base64")]
    Base64(String),
}

impl From<Vec<u8>> for PathText {
    fn from(path: Vec<u8>) -> Self {
        String::from_utf8(path).map_or_else(
            |e| PathText::Base64(BASE64_STANDARD.encode(e.as_bytes())),
            PathText::Text,
        )
    }
}

struct Answer {
    body: Bytes,
    cache_control: &'static str,
    /// The number of entries, and whether there is a next page. `None` for a page from the
    /// cache.
    listed: Option<(usize, bool)>,
}

impl ListObjects for RemoteObjects {
    fn warm(&self, trees: &[ObjectId]) {
        let reads = trees.iter().map(|id| self.packs.find(id));
        let reads = futures::stream::iter(reads).buffer_unordered(PARALLEL_READS);
        // The walk reads each tree again and reports its error.
        let _ = self.wait(async {
            reads.for_each(|_| async {}).await;
            Ok(())
        });
    }

    fn headers(
        &self,
        ids: &[ObjectId],
        _stop: &StopSignal,
    ) -> Result<Vec<Option<Header>>, GitError> {
        let reads = ids.iter().map(|id| self.packs.header(id));
        let reads = futures::stream::iter(reads).buffered(PARALLEL_READS);
        let headers = reads.map_ok(|h| h.map(|(kind, size)| Header { kind, size }));
        self.wait(headers.try_collect()).map_err(GitError::Gix)
    }
}

/// Takes the path from the URI: axum refuses a parameter that is not UTF-8.
pub async fn file_list(State(st): State<Arc<AppState>>, uri: Uri, headers: HeaderMap) -> Response {
    if let Err(e) = st.auth.require_read(&headers).await {
        return auth_err(e).into_response();
    }
    let started = Instant::now();
    // Empty, owner, repository, lane, `files`, commit, directory.
    let mut parts = uri.path().splitn(7, '/').skip(1);
    let owner = parts.next().unwrap_or_default();
    let name = parts.next().unwrap_or_default();
    let commit = parts.nth(2).unwrap_or_default();
    let directory = parts.next().unwrap_or_default();
    let result = answer(&st, &uri, [owner, name, commit, directory]).await;
    let (listed, cached, response) = match result {
        Ok(a) => {
            let page = Rendered::json(a.body, a.cache_control, None);
            (a.listed, a.listed.is_none(), page.into_response(&headers))
        }
        Err(ReadError::Api(e)) => (None, false, e.into_response()),
        Err(ReadError::Time) => {
            let text = "the file list reached its time limit; retry, or use a smaller n";
            let e = ApiError::ServiceUnavailable(text.into());
            (None, false, e.into_response())
        }
    };
    tracing::info!(
        repo = %format_args!("{owner}/{name}"),
        commit,
        status = response.status().as_u16(),
        entries = listed.map(|(entries, _)| entries),
        more = listed.map(|(_, more)| more),
        cached,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "file list"
    );
    response
}

async fn answer(
    st: &AppState,
    uri: &Uri,
    [owner, name, commit, directory]: [&str; 4],
) -> Result<Answer, ReadError> {
    let Query(query) =
        Query::<Parameters>::try_from_uri(uri).map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let entries = number("n", query.n.as_deref(), DEFAULT_ENTRIES, MAX_ENTRIES)?;
    let seconds = query.timeout_seconds.as_deref();
    let seconds = number("timeout_seconds", seconds, DEFAULT_SECONDS, MAX_SECONDS)?;
    let deadline = Instant::now() + Duration::from_secs(seconds.into());
    let id = repo_id(owner, name).ok_or_else(|| ApiError::NotFound("repository".into()))?;
    let directory = decoded(directory)
        .ok_or_else(|| ApiError::BadRequest("the path has a wrong % sequence or a NUL".into()))?;
    let directory = without_outer_slashes(&directory).to_vec();
    let after = query.after.map(|a| start(&a, &directory)).transpose()?;
    // The limit includes the open and the sync. The drop of the future stops the walk.
    let answer = timeout_at(deadline, async {
        let handle = st.registry.open(&id).await?;
        let request = ListRequest {
            commit: full_id(commit, &handle)?,
            directory,
            after,
            entries: entries.into(),
        };
        page(st, &handle, request, deadline).await
    });
    answer.await.map_err(|_| ReadError::Time)?
}

fn number(name: &str, value: Option<&str>, default: u16, max: u16) -> Result<u16, ApiError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let number = value.parse().ok().filter(|n| (1..=max).contains(n));
    number.ok_or_else(|| ApiError::BadRequest(format!("{name} must be 1 to {max}")))
}

fn repo_id(owner: &str, name: &str) -> Option<RepoId> {
    let owner = String::from_utf8(decoded(owner)?).ok()?;
    let name = String::from_utf8(decoded(name)?).ok()?;
    RepoId::new(&owner, &name).ok()
}

/// The bytes of a part of the URI. `None` for a wrong `%` sequence or a NUL.
fn decoded(text: &str) -> Option<Vec<u8>> {
    let mut parts = text.split('%');
    let mut bytes = parts.next()?.as_bytes().to_vec();
    for part in parts {
        let (digits, rest) = part.as_bytes().split_at_checked(2)?;
        let mut byte = [0];
        hex::decode_to_slice(digits, &mut byte).ok()?;
        bytes.extend_from_slice(&byte);
        bytes.extend_from_slice(rest);
    }
    (!bytes.contains(&0)).then_some(bytes)
}

fn without_outer_slashes(mut path: &[u8]) -> &[u8] {
    while let Some(rest) = path.strip_prefix(b"/").or_else(|| path.strip_suffix(b"/")) {
        path = rest;
    }
    path
}

/// The path in `after`, which must be below `directory`.
fn start(after: &str, directory: &[u8]) -> Result<Vec<u8>, ApiError> {
    let path = BASE64_URL_SAFE_NO_PAD.decode(after).ok().filter(|path| {
        let below = if directory.is_empty() {
            Some(path.as_slice())
        } else {
            let rest = path.strip_prefix(directory);
            rest.and_then(|rest| rest.strip_prefix(b"/"))
        };
        path.len() <= MAX_PATH_BYTES
            && !path.contains(&0)
            && below.is_some_and(|name| !name.is_empty())
    });
    path.ok_or_else(|| ApiError::BadRequest("after is not the `next` of a page".into()))
}

fn full_id(text: &str, handle: &RepoHandle) -> Result<ObjectId, ApiError> {
    let lowercase = text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let id = ObjectId::from_hex(text.as_bytes()).ok();
    id.filter(|id| lowercase && id.kind() == handle.local().object_format().kind())
        .ok_or_else(|| ApiError::BadRequest("the commit is not a full lowercase object ID".into()))
}

async fn page(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    request: ListRequest,
    deadline: Instant,
) -> Result<Answer, ReadError> {
    let key = cache_key(
        handle,
        &format!(
            "files\0{}\0{}\0{}\0{}",
            request.commit,
            hex::encode(&request.directory),
            request.entries,
            hex::encode(request.after.as_deref().unwrap_or_default()),
        ),
    );
    // An open handle can belong to a deleted repository. The sync of the packs below can
    // need the lock of this guard.
    drop(handle.sync_refs().await?);
    if let Some(body) = st.caches.api_immutable.get(&key) {
        metrics::counter!("walgit_api_immutable_hit", "tier" => "memory").increment(1);
        return Ok(Answer {
            body,
            cache_control: IMMUTABLE,
            listed: None,
        });
    }
    let commit = request.commit;
    let directory = request.directory.clone();
    let mut page = read(handle, request, deadline).await?;
    let known = page.files.iter().all(|f| !has_no_size(f));
    let next = page.files.last().filter(|_| page.more);
    let next = next.map(|f| BASE64_URL_SAFE_NO_PAD.encode(&f.path));
    let listed = Some((page.files.len(), page.more));
    let listing = Listing {
        commit: commit.to_string(),
        path: directory.into(),
        entries: page.files.drain(..).map(entry).collect(),
        next,
    };
    let body = serde_json::to_vec(&listing).map_err(|e| ApiError::Internal(e.to_string()))?;
    let body = Bytes::from(body);
    if known && body.len() <= MAX_CACHED_PAGE {
        st.caches.api_immutable.insert(key, body.clone());
    }
    Ok(Answer {
        body,
        // A later fetch or push can bring an absent content, and then its size is known.
        cache_control: if known { IMMUTABLE } else { "no-store" },
        listed,
    })
}

async fn read(
    handle: &Arc<RepoHandle>,
    request: ListRequest,
    deadline: Instant,
) -> Result<FilePage, ReadError> {
    let commit = request.commit;
    let directory = request.directory.escape_ascii().to_string();
    // The drop of this future, also at the time limit, ends a store read that hangs.
    let ended = CancellationToken::new();
    let _end = ended.clone().drop_guard();
    let packs = synced_packs(handle).await?;
    // After the sync, so that a slow download does not block the lists of other callers.
    let place = PLACES.try_acquire().map_err(|_| {
        ApiError::ServiceUnavailable("all places for file lists are in use; retry".into())
    })?;
    let manifest = Arc::clone(&packs.manifest);
    let local = handle.local().clone();
    let runtime = Handle::current();
    let list = stoppable(Some(deadline.into_std()), move |stop| {
        // The blocking walk can outlive this request.
        let _owned = (packs.pin, place);
        match packs.access {
            ObjectAccess::Local => {
                let objects = LocalObjects::new(&local, &packs.manifest.packs)?;
                list_files(&objects, &request, stop)
            }
            ObjectAccess::Remote(remote) => {
                let objects = RemoteObjects::new(remote, runtime, ended);
                list_files(&objects, &request, stop)
            }
        }
    });
    let mut page = list.await.map_err(|e| match e {
        ListError::NoCommit => ApiError::NotFound(format!("commit {commit}")).into(),
        ListError::NoDirectory => {
            ApiError::NotFound(format!("directory {directory} in commit {commit}")).into()
        }
        ListError::Git(e) => git_error("file list", e),
    })?;
    // The record has the size of each content that the content rule refused.
    if page.files.iter().any(has_no_size)
        && let Some(record) = handle.load_absent(&manifest).await?
    {
        for file in page.files.iter_mut().filter(|f| has_no_size(f)) {
            file.size = record.refused.get(&file.id).map(|r| r.size);
        }
    }
    Ok(page)
}

fn has_no_size(file: &ListedFile) -> bool {
    file.kind != EntryKind::Commit && file.size.is_none()
}

fn entry(file: ListedFile) -> Entry {
    Entry {
        path: file.path.into(),
        mode: file.kind.as_octal_str().to_string(),
        kind: if file.kind == EntryKind::Commit {
            "commit"
        } else {
            "blob"
        },
        id: file.id.to_string(),
        size: file.size,
    }
}
