//! `POST /{owner}/{repo}/api/reached-commits`: which of the given commits the refs of the
//! request reach. The route changes nothing.
//!
//! "Not reached" needs a proof. Each error, limit or damaged object is thus an error of the
//! complete request.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use gix_hash::ObjectId;
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use walgit_git::reached::{LocalObjects, reached, redundant, verified_graph};
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::{GitError, RefSnapshotData, RepoId};
use walgit_proto::v1::Manifest;
use walgit_wal::remote::RemotePacks;
use walgit_wal::{CoordError, ObjectAccess, RepoHandle, WalError};

use crate::AppState;
use crate::error::ApiError;

const MAX_BODY: usize = 1024 * 1024;
const MAX_COMMITS: usize = 10_000;
const MAX_REFS: usize = 1000;
const DEFAULT_SECONDS: u64 = 10;
const MAX_SECONDS: u64 = 60;
const MAX_WALKS: usize = 4;
/// A push between the sync and the read of the refs can name a pack that is not here.
const MAX_SYNCS: usize = 3;

/// A walk holds all visited commits in memory, so all callers share one limit.
static WALKS: Semaphore = Semaphore::const_new(MAX_WALKS);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReachedRequest {
    commits: Vec<String>,
    /// Full ref names. A value with `/` at its end is a prefix.
    refs: Vec<String>,
    #[serde(default)]
    timeout_seconds: Option<u64>,
}

#[derive(Serialize)]
struct ReachedAnswer {
    /// In the sequence of the request, without duplicates.
    reached: Vec<String>,
}

enum CallError {
    TooLarge(&'static str),
    Time,
    Api(ApiError),
}

impl From<ApiError> for CallError {
    fn from(e: ApiError) -> Self {
        CallError::Api(e)
    }
}

impl From<WalError> for CallError {
    fn from(e: WalError) -> Self {
        let e = match e {
            // A read of the manifest. `wal_err` finds a retryable error only in `Store`.
            WalError::Coord(CoordError::Store(e)) => WalError::Store(e),
            e => e,
        };
        CallError::Api(crate::smart::wal_err(e))
    }
}

impl From<GitError> for CallError {
    fn from(e: GitError) -> Self {
        match e {
            GitError::TimeLimit => CallError::Time,
            // `RemoteObjects` gives the error of the store in this variant.
            GitError::Gix(e) => match e.downcast::<WalError>() {
                Ok(e) => (*e).into(),
                Err(e) => ApiError::Internal(format!("reached commits: {e}")).into(),
            },
            e => ApiError::Internal(format!("reached commits: {e}")).into(),
        }
    }
}

impl IntoResponse for CallError {
    fn into_response(self) -> Response {
        match self {
            CallError::TooLarge(text) => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("limit_exceeded: {text}"),
            )
                .into_response(),
            CallError::Time => (
                StatusCode::GATEWAY_TIMEOUT,
                "limit_exceeded: the request reached its time limit",
            )
                .into_response(),
            CallError::Api(e) => e.into_response(),
        }
    }
}

pub async fn reached_commits(
    State(st): State<Arc<AppState>>,
    Path((owner, name)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if let Err(e) = st.auth.require_read(&headers).await {
        return crate::web::api::auth_err(e).into_response();
    }
    let started = Instant::now();
    let result = answer(&st, &owner, &name, body).await;
    let (status, count, response) = match result {
        Ok(a) => {
            let count = a.reached.len();
            let r = ([(header::CACHE_CONTROL, "no-store")], Json(a)).into_response();
            (r.status(), count, r)
        }
        Err(e) => {
            let r = e.into_response();
            (r.status(), 0, r)
        }
    };
    tracing::info!(
        repo = %format_args!("{owner}/{name}"),
        status = status.as_u16(),
        reached = count,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "reached commits"
    );
    response
}

async fn answer(
    st: &AppState,
    owner: &str,
    name: &str,
    body: Body,
) -> Result<ReachedAnswer, CallError> {
    let bytes = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|_| CallError::TooLarge("the body is larger than 1 MiB"))?;
    let req: ReachedRequest =
        serde_json::from_slice(&bytes).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let deadline = Instant::now() + time_limit(req.timeout_seconds)?;
    let given = commit_ids(&req.commits)?;
    check_refs(&req.refs)?;
    let id = RepoId::new(owner, name).map_err(|_| ApiError::NotFound("repository".into()))?;
    if !st.cfg.placement.serves(id.owner(), id.name()) {
        metrics::counter!("walgit_not_served_here_total", "service" => "reached-commits")
            .increment(1);
        let text = format!("{id} is not served by this host; retry shortly");
        return Err(ApiError::ServiceUnavailable(text).into());
    }
    let refs = req.refs;
    // The limit includes the sync and the wait for a place. The drop of the walk stops it.
    let found = timeout_at(deadline, async {
        let handle = st.registry.open(&id).await?;
        walk(&handle, refs, given.clone(), deadline).await
    })
    .await
    .map_err(|_| CallError::Time)??;
    let mut seen = HashSet::new();
    let reached = given
        .iter()
        .filter(|id| found.contains(*id) && seen.insert(**id))
        .map(ToString::to_string)
        .collect();
    Ok(ReachedAnswer { reached })
}

async fn walk(
    handle: &Arc<RepoHandle>,
    selected: Vec<String>,
    mut given: Vec<ObjectId>,
    deadline: Instant,
) -> Result<HashSet<ObjectId>, CallError> {
    let hash = handle.local().object_format().kind();
    // The repository cannot have an ID of the other object format.
    given.retain(|id| id.kind() == hash);
    let selected = distinct(selected);
    // The drop of this future, also at the time limit, ends a store read that hangs.
    let ended = CancellationToken::new();
    let _end = ended.clone().drop_guard();
    for _ in 0..MAX_SYNCS {
        let (guard, access) = handle.sync_objects().await?;
        let (refs, manifest) = handle.refs_and_manifest().await?;
        if !complete(handle, &access, &manifest) {
            continue;
        }
        // The blocking walk can outlive this request, so it owns its pin. The guard keeps
        // the packs until the pin exists.
        let pin = handle.pin_local_objects().await;
        drop(guard);
        // After the sync, so that a slow download does not block the walks of other callers.
        let place = WALKS.acquire().await.map_err(|_| CallError::Time)?;
        let local = handle.local().clone();
        let runtime = Handle::current();
        return stoppable(Some(deadline.into_std()), move |stop| {
            let _owned = (pin, place);
            let tips = tips(&refs, &selected, stop)?;
            let graph = verified_graph(&local.path().join("objects"));
            let found = match access {
                ObjectAccess::Local => {
                    let objects = LocalObjects::new(&local, &manifest.packs)?;
                    reached(&objects, graph.as_ref(), &tips, &given, stop)?
                }
                ObjectAccess::Remote(packs) => {
                    let objects = RemoteObjects {
                        packs,
                        runtime,
                        ended,
                    };
                    reached(&objects, graph.as_ref(), &tips, &given, stop)?
                }
            };
            Ok(found)
        })
        .await;
    }
    Err(ApiError::ServiceUnavailable("the packs of the repository change; retry".into()).into())
}

/// Whether `access` has each pack of `manifest`.
fn complete(handle: &RepoHandle, access: &ObjectAccess, manifest: &Manifest) -> bool {
    match access {
        ObjectAccess::Remote(packs) => packs.revision == manifest.revision,
        ObjectAccess::Local => manifest.packs.iter().filter(|p| !redundant(p)).all(|p| {
            ObjectId::from_hex(p.checksum.as_bytes()).is_ok_and(|id| handle.local().has_pack(&id))
        }),
    }
}

/// The values without duplicates and without the values that a prefix contains. Each ref
/// thus agrees with at most one value.
fn distinct(mut selected: Vec<String>) -> Vec<String> {
    // The sort puts all values that a prefix contains directly after it.
    selected.sort_unstable();
    selected.dedup_by(|value, kept| {
        value == kept || kept.ends_with('/') && value.starts_with(kept.as_str())
    });
    selected
}

/// The IDs of the selected refs, without duplicates.
fn tips(
    refs: &RefSnapshotData,
    selected: &[String],
    stop: &StopSignal,
) -> Result<Vec<ObjectId>, GitError> {
    let mut tips = HashSet::new();
    for name in selected {
        // The refs are sorted by name.
        let start = refs
            .refs
            .partition_point(|r| r.name.as_str() < name.as_str());
        let prefix = name.ends_with('/');
        for r in refs.refs.iter().skip(start) {
            stop.check()?;
            if !(r.name == *name || prefix && r.name.starts_with(name.as_str())) {
                break;
            }
            let id = if r.peeled.is_empty() {
                &r.oid
            } else {
                &r.peeled
            };
            let id = ObjectId::from_hex(id.as_bytes()).map_err(|e| GitError::Gix(Box::new(e)))?;
            tips.insert(id);
        }
    }
    Ok(tips.into_iter().collect())
}

/// Reads objects from the store. Use it only on a blocking thread.
struct RemoteObjects {
    packs: Arc<RemotePacks>,
    runtime: Handle,
    ended: CancellationToken,
}

impl RemoteObjects {
    /// Waits for `read`, but not longer than the caller of the walk waits.
    fn wait<T>(
        &self,
        read: impl Future<Output = Result<T, WalError>>,
    ) -> Result<T, gix_object::find::Error> {
        let done = self.runtime.block_on(self.ended.run_until_cancelled(read));
        Ok(done.ok_or(GitError::TimeLimit)??)
    }
}

impl gix_object::Find for RemoteObjects {
    fn try_find<'b>(
        &self,
        id: &gix_hash::oid,
        buffer: &'b mut Vec<u8>,
    ) -> Result<Option<gix_object::Data<'b>>, gix_object::find::Error> {
        let Some(object) = self.wait(self.packs.find(id))? else {
            return Ok(None);
        };
        buffer.clear();
        buffer.extend_from_slice(&object.data);
        Ok(Some(gix_object::Data {
            kind: object.kind,
            object_hash: id.kind(),
            data: buffer,
        }))
    }
}

impl gix_object::FindHeader for RemoteObjects {
    fn try_header(
        &self,
        id: &gix_hash::oid,
    ) -> Result<Option<gix_object::Header>, gix_object::find::Error> {
        let header = self.wait(self.packs.header(id))?;
        Ok(header.map(|(kind, size)| gix_object::Header { kind, size }))
    }
}

fn commit_ids(commits: &[String]) -> Result<Vec<ObjectId>, CallError> {
    if commits.len() > MAX_COMMITS {
        return Err(CallError::TooLarge("more than 10000 commits"));
    }
    let mut ids = Vec::with_capacity(commits.len());
    for (i, commit) in commits.iter().enumerate() {
        let id = ObjectId::from_hex(commit.as_bytes())
            .map_err(|_| ApiError::BadRequest(format!("commits[{i}] is not a full object ID")))?;
        ids.push(id);
    }
    Ok(ids)
}

fn check_refs(refs: &[String]) -> Result<(), CallError> {
    if refs.len() > MAX_REFS {
        return Err(CallError::TooLarge("more than 1000 refs"));
    }
    if refs.is_empty() {
        return Err(ApiError::BadRequest("refs is empty".into()).into());
    }
    for (i, name) in refs.iter().enumerate() {
        let name = name.strip_suffix('/').unwrap_or(name);
        // `refs/` alone would also select private and staged refs.
        if !name.starts_with("refs/") || walgit_git::validate_ref_name(name).is_err() {
            let text = format!("refs[{i}] is not a full ref name or a prefix below refs/");
            return Err(ApiError::BadRequest(text).into());
        }
    }
    Ok(())
}

fn time_limit(seconds: Option<u64>) -> Result<Duration, CallError> {
    let seconds = seconds.unwrap_or(DEFAULT_SECONDS);
    if !(1..=MAX_SECONDS).contains(&seconds) {
        return Err(ApiError::BadRequest("timeout_seconds must be 1 to 60".into()).into());
    }
    Ok(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stopped_walk_is_an_error() {
        let late = CallError::from(GitError::TimeLimit).into_response();
        assert_eq!(late.status(), StatusCode::GATEWAY_TIMEOUT);
        let oid = "1".repeat(40);
        let damaged = CallError::from(GitError::MissingObject { oid }).into_response();
        assert_eq!(damaged.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    fn past() -> Instant {
        Instant::now().checked_sub(Duration::from_secs(1)).unwrap()
    }

    /// The time limit of the caller drops the walk, so only a direct call shows this one.
    #[tokio::test]
    async fn a_walk_has_its_own_time_limit() {
        let cache = tempfile::tempdir().unwrap();
        let mut cfg = walgit_config::Config::default();
        cfg.cache.dir = cache.path().to_path_buf();
        let store = walgit_store::memory::MemoryStore::shared();
        let state = AppState::new(Arc::new(cfg), store).await.unwrap();
        let id = RepoId::new("o", "r").unwrap();
        let format = walgit_git::ObjectFormat::Sha1;
        let handle = state.registry.create(&id, format).await.unwrap();
        let given = vec![ObjectId::from_hex(&[b'1'; 40]).unwrap()];
        let refs = vec!["refs/heads/".to_owned()];
        let late = walk(&handle, refs, given, past()).await;
        assert!(matches!(late, Err(CallError::Time)));
    }

    #[tokio::test]
    async fn each_ref_is_read_one_time_until_the_time_limit() {
        let list =
            |names: &[&str]| -> Vec<String> { names.iter().map(ToString::to_string).collect() };
        let given = [
            "refs/heads/a/b",
            "refs/heads/",
            "refs/tags/v1",
            "refs/heads/",
            "refs/heads/a/",
            "refs/heads-old",
            "refs/tags/v1",
            "refs/tags/v10",
        ];
        let kept = [
            "refs/heads-old",
            "refs/heads/",
            "refs/tags/v1",
            "refs/tags/v10",
        ];
        assert_eq!(distinct(list(&given)), list(&kept));

        let refs = RefSnapshotData {
            refs: vec![walgit_git::Ref {
                name: "refs/heads/main".into(),
                oid: "1".repeat(40),
                peeled: String::new(),
            }],
            head_target: String::new(),
        };
        let selected = list(&["refs/heads/"]);
        let late = stoppable(Some(past().into_std()), move |stop| {
            tips(&refs, &selected, stop)
        });
        assert!(matches!(late.await, Err(GitError::TimeLimit)));
    }
}
