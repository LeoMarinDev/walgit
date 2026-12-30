//! `GET|POST /{owner}/{repo}/api/unused-contents`: mark the contents that no ref needs.
//!
//! The caller names each ref that keeps contents, and the state number for which its list
//! is correct. A mark changes no read and deletes nothing. No answer and no task record has
//! an object ID, a path or a ref name, because a reader can see the tasks.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tracing::Instrument;
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::stored_contents::{
    StoredBlob, all_in_history, commits_of, root_commits, stored_blobs,
};
use walgit_git::{AbsentSet, GitError, ObjectId, RepoId};
use walgit_proto::v1::ContentRange;
use walgit_store::util::backoff;
use walgit_wal::tasks::{TaskState, draining};
use walgit_wal::{
    AbsentRecord, AbsentUpdate, Begin, MarkRequest, MarkedSet, RepoHandle, Reporter, WalError,
};

use crate::AppState;
use crate::content_fetch::{FetchFailure, check_host, wrong_host};
use crate::error::ApiError;
use crate::needed_contents::{ContentsView, Keep, needed_contents};

/// The kind of the task. A drain waits for it, see `ops::is_op`.
pub(crate) const KIND: &str = "unused-contents";
const MAX_BODY: usize = 4 * 1024 * 1024;
const MAX_REFS: usize = 10_000;
const MAX_STARTS: usize = 100;
const MAX_CALCULATIONS: u32 = 5;
/// Requests at the same time on this host. Their private directories are outside the eviction
/// of the cache, so all repositories share one limit.
pub(crate) const MAX_REQUESTS: usize = 4;
const TIME_LIMIT: Duration = Duration::from_hours(1);
/// How often the work looks for a drain.
const POLL: Duration = Duration::from_millis(200);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkBody {
    state: u64,
    dry_run: bool,
    refs: Vec<RefBody>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RefBody {
    name: String,
    sha: String,
    #[serde(default)]
    starts: Option<Vec<String>>,
    #[serde(default)]
    keep: Option<KeepBody>,
}

#[derive(Deserialize, Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum KeepBody {
    /// The files of the present commit.
    Commit,
    /// The files of each commit of the history.
    All,
}

/// Which contents a named ref keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
enum KeptPart {
    /// Ascending and unique.
    Starts(BTreeSet<ObjectId>),
    Keep(KeepBody),
}

struct Request {
    state: u64,
    dry_run: bool,
    /// The present value and the kept part of each named ref.
    refs: HashMap<String, (ObjectId, KeptPart)>,
    digest: String,
    principal: String,
}

impl Request {
    fn check(bytes: &[u8], principal: String) -> Result<Self, FetchFailure> {
        // The text of a JSON error repeats the wrong value.
        let body: MarkBody = serde_json::from_slice(bytes).map_err(|e| {
            let (line, column) = (e.line(), e.column());
            invalid(format!(
                "the body is not valid at line {line} column {column}"
            ))
        })?;
        if body.refs.len() > MAX_REFS {
            return Err(invalid("refs must have at most 10000 entries"));
        }
        let mut refs = HashMap::with_capacity(body.refs.len());
        for (n, entry) in (1..).zip(body.refs) {
            let (name, value) =
                check_ref(entry).map_err(|reason| invalid(format!("ref {n}: {reason}")))?;
            if refs.insert(name, value).is_some() {
                return Err(invalid(format!("ref {n}: the name occurs two times")));
            }
        }
        Ok(Self {
            digest: digest(body.state, body.dry_run, &refs),
            state: body.state,
            dry_run: body.dry_run,
            refs,
            principal,
        })
    }

    fn has_only(&self, format: gix_hash::Kind) -> bool {
        self.refs.values().all(|(sha, kept)| {
            let starts = match kept {
                KeptPart::Starts(starts) => Some(starts),
                KeptPart::Keep(_) => None,
            };
            let mut ids = starts.into_iter().flatten().chain([sha]);
            ids.all(|id| id.kind() == format)
        })
    }
}

fn check_ref(body: RefBody) -> Result<(String, (ObjectId, KeptPart)), &'static str> {
    let name = body.name;
    // `HEAD` is a valid name for `validate_ref_name`, but it is not an own ref.
    if name == "HEAD" || walgit_git::validate_ref_name(&name).is_err() {
        return Err("the name is not valid");
    }
    let id = |hex: &str, reason| match ObjectId::from_hex(hex.as_bytes()) {
        Ok(id) if !id.is_null() => Ok(id),
        _ => Err(reason),
    };
    let sha = id(&body.sha, "sha is not an object ID")?;
    let kept = match (body.starts, body.keep) {
        (Some(_), None) if name.starts_with("refs/tags/") => {
            return Err("a tag can have only keep");
        }
        (Some(starts), None) => {
            if starts.is_empty() || starts.len() > MAX_STARTS {
                return Err("starts must have 1 to 100 entries");
            }
            let starts = starts
                .iter()
                .map(|start| id(start, "a start is not an object ID"));
            KeptPart::Starts(starts.collect::<Result<_, _>>()?)
        }
        (None, Some(keep)) => KeptPart::Keep(keep),
        _ => return Err("exactly one of starts and keep is necessary"),
    };
    Ok((name, (sha, kept)))
}

/// Equal requests have equal values, also with another sequence of the refs.
fn digest(state: u64, dry_run: bool, refs: &HashMap<String, (ObjectId, KeptPart)>) -> String {
    let mut entries: Vec<_> = refs.iter().collect();
    entries.sort_unstable_by_key(|(name, _)| *name);
    let entries = entries.into_iter().map(|(name, (sha, kept))| {
        let kept = match kept {
            KeptPart::Starts(starts) => {
                json!(starts.iter().map(ToString::to_string).collect::<Vec<_>>())
            }
            KeptPart::Keep(keep) => json!(keep),
        };
        json!([name, sha.to_string(), kept])
    });
    let text = json!([state, dry_run, entries.collect::<Vec<_>>()]);
    hex::encode(Sha256::digest(text.to_string()))
}

fn invalid(text: impl Into<String>) -> FetchFailure {
    FetchFailure::new("invalid_request", 400, text)
}

fn state_changed() -> FetchFailure {
    let text = "the state number or a ref differs from the request";
    FetchFailure::new("state_changed", 409, text)
}

/// Only the log gets the cause.
fn incomplete(step: &str, cause: &dyn fmt::Display) -> FetchFailure {
    tracing::warn!(step, error = %cause, "unused contents: the calculation did not complete");
    let text = format!("the calculation did not complete: {step}");
    FetchFailure::new("incomplete", 500, text)
}

/// Why a calculation gave no result.
enum Stop {
    Failed(FetchFailure),
    /// A batch or a changed rule made the calculation too old.
    Again,
}

impl From<FetchFailure> for Stop {
    fn from(e: FetchFailure) -> Self {
        Stop::Failed(e)
    }
}

impl From<GitError> for Stop {
    fn from(e: GitError) -> Self {
        at("reading the repository")(e)
    }
}

/// Gives an error of `git` the name of its step.
fn at(step: &'static str) -> impl Fn(GitError) -> Stop {
    move |e| {
        Stop::Failed(match e {
            // Another host can have the pack.
            GitError::AbsentPack { .. } => wrong_host(),
            e => incomplete(step, &e),
        })
    }
}

fn wal_stop(step: &'static str, e: WalError) -> Stop {
    Stop::Failed(match e {
        WalError::AbsentConflict => return Stop::Again,
        WalError::StateChanged => state_changed(),
        WalError::TooManyMarks => {
            let text = "the marks would be larger than 256 MiB";
            FetchFailure::new("too_many_contents", 409, text)
        }
        WalError::TooLarge { .. } => wrong_host(),
        WalError::Git(e) => return at(step)(e),
        e => incomplete(step, &e),
    })
}

/// `GET`: the numbers of the present marks.
pub async fn unused_contents(
    State(st): State<Arc<AppState>>,
    Path((owner, repo)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let handle = crate::web::api::open(&st, &headers, &owner, &repo).await?;
    drop(handle.sync_refs().await.map_err(crate::smart::wal_err)?);
    let mut attempt = 1;
    let value = loop {
        match present_marks(&handle).await {
            // Between two reads, a batch can delete the contents of the marks.
            Err(e) if attempt == MAX_CALCULATIONS => return Err(crate::smart::wal_err(e)),
            Err(_) => attempt += 1,
            Ok(value) => break value,
        }
    };
    let no_store = HeaderValue::from_static("no-store");
    Ok(([(header::CACHE_CONTROL, no_store)], Json(value)).into_response())
}

async fn present_marks(handle: &RepoHandle) -> Result<Value, WalError> {
    let mut manifest = handle.manifest();
    let mut stored = Vec::new();
    if manifest.unused_blobs.is_some() {
        // The guard keeps the packs of the manifest.
        let _guard = handle.sync_full().await?;
        manifest = handle.refs_and_manifest().await?.1;
        if let Some(marks) = handle.load_unused(&manifest).await? {
            let dir = handle.local().path().to_path_buf();
            let ids = AbsentSet::from_unsorted(marks.ids().collect());
            let read = stoppable(None, move |stop| stored_blobs(&dir, Some(&ids), stop));
            stored = read.await?;
        }
    }
    let marks = handle.load_unused(&manifest).await?;
    let oldest = marks.and_then(|marks| marks.oldest());
    let oldest = oldest.map(|at| {
        let at = chrono::DateTime::<chrono::Utc>::from(walgit_proto::time::to_system(&at));
        at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    });
    let retired = manifest.retired_packs.iter();
    let expiring = retired.filter(|pack| pack.delete_after.is_some() && !pack.purged);
    Ok(json!({
        "state": manifest.content_state,
        "marked": {
            "objects": stored.len(),
            "stored_bytes": stored.iter().map(|blob| blob.stored_size).sum::<u64>(),
        },
        "oldest_unused_at": oldest,
        "expiring": { "packs": expiring.count() },
    }))
}

/// `POST`: mark each content that no ref needs, and remove each other mark.
pub async fn mark_unused_contents(
    State(st): State<Arc<AppState>>,
    Path((owner, repo)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let principal = match st.auth.require_admin(&headers).await {
        Ok(p) => p.name,
        Err(e) => return crate::web::api::auth_err(e).into_response(),
    };
    let id = match RepoId::new(&owner, &repo) {
        Ok(id) => id,
        Err(e) => return ApiError::NotFound(e.to_string()).into_response(),
    };
    if let Err(e) = check_host(&st.cfg, &id) {
        return e.into_response();
    }
    let Ok(bytes) = axum::body::to_bytes(body, MAX_BODY).await else {
        return FetchFailure::new("limit_exceeded", 413, "body larger than 4 MiB").into_response();
    };
    let req = match Request::check(&bytes, principal) {
        Ok(req) => req,
        Err(e) => return e.into_response(),
    };
    let handle = match st.registry.open(&id).await {
        Ok(handle) => handle,
        Err(e) => return crate::smart::wal_err(e).into_response(),
    };
    match start(st, handle, req) {
        Ok(task) => crate::sse::task_stream(task),
        Err(e) => e.into_response(),
    }
}

/// Starts the task, or finds the running task of an equal request.
fn start(
    st: Arc<AppState>,
    handle: Arc<RepoHandle>,
    req: Request,
) -> Result<Arc<TaskState>, FetchFailure> {
    if !handle.serve_fits() {
        return Err(wrong_host());
    }
    if !req.has_only(handle.local().object_format().kind()) {
        let text = "an object ID has the length of another object format";
        return Err(invalid(text));
    }
    let params = HashMap::from([
        ("request".to_owned(), req.digest.clone()),
        ("refs".to_owned(), req.refs.len().to_string()),
        ("dry_run".to_owned(), req.dry_run.to_string()),
    ]);
    let task = match handle.begin_task(KIND, params) {
        Begin::Started(task) => task,
        Begin::AlreadyRunning(task) if task.record().params.get("request") == Some(&req.digest) => {
            return Ok(task);
        }
        Begin::AlreadyRunning(_) => {
            let text = "another request for marks runs for this repository";
            return Err(FetchFailure::new("mark_running", 409, text));
        }
    };
    let state = task.state.clone();
    let span = task.span();
    let work = async move {
        let reporter = task.reporter();
        match run(&st, &handle, &req, &reporter).await {
            Ok(value) => {
                let done = if req.dry_run {
                    "unused contents calculated"
                } else {
                    "unused contents marked"
                };
                task.finish_ok(done, Some(value));
            }
            Err(e) => {
                task.finish_err(e.status, e.to_string());
            }
        }
    };
    let join = tokio::spawn(work.instrument(span));
    state.set_abort_handle(join.abort_handle());
    Ok(state)
}

async fn run(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    req: &Request,
    reporter: &Reporter,
) -> Result<Value, FetchFailure> {
    let started = Instant::now();
    let deadline = started + TIME_LIMIT;
    let result = mark(st, handle, req, reporter, deadline).await;
    tracing::info!(
        repo = %handle.id(),
        by = %req.principal,
        code = result.as_ref().map_or_else(|e| e.code, |_| "ok"),
        dry_run = req.dry_run,
        refs = req.refs.len(),
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "unused contents"
    );
    result
}

async fn mark(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    req: &Request,
    reporter: &Reporter,
    deadline: Instant,
) -> Result<Value, FetchFailure> {
    let permit = async {
        let permit = st.marks.acquire().await;
        permit.map_err(|e| Stop::Failed(incomplete("waiting for a place", &e)))
    };
    let _permit = match bounded(deadline, permit).await {
        Ok(permit) => permit,
        Err(Stop::Failed(e)) => return Err(e),
        Err(Stop::Again) => return Err(too_many_changes()),
    };
    for attempt in 1..=MAX_CALCULATIONS {
        reporter.notice("calculating");
        let result = match bounded(deadline, calculate(st, handle, req, deadline)).await {
            // Nothing stops the publish, so its result is always known.
            Ok(ready) => publish(handle, req, reporter, ready).await,
            Err(e) => Err(e),
        };
        match result {
            Ok(value) => return Ok(value),
            Err(Stop::Failed(e)) => return Err(e),
            Err(Stop::Again) => {}
        }
        let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
        tokio::time::sleep(wait).await;
    }
    Err(too_many_changes())
}

fn too_many_changes() -> FetchFailure {
    incomplete("the repository changed too often", &"no attempt is left")
}

/// Ends `work` at the deadline or at a drain.
async fn bounded<T>(
    deadline: Instant,
    work: impl Future<Output = Result<T, Stop>>,
) -> Result<T, Stop> {
    let drained = async {
        while !draining() {
            tokio::time::sleep(POLL).await;
        }
    };
    tokio::select! {
        biased;
        () = drained => Err(incomplete("the host drains", &"drain").into()),
        () = tokio::time::sleep_until(deadline) => {
            Err(incomplete("the time limit", &"deadline").into())
        }
        result = work => result,
    }
}

/// The result of one calculation.
struct Ready {
    view: ContentsView,
    /// The marks of the captured manifest.
    old: Arc<MarkedSet>,
    parts: Parts,
}

/// What the blocking part of a calculation gives.
struct Parts {
    unused: Vec<StoredBlob>,
    ranges: Vec<ContentRange>,
    /// How many fetched refs lose their contents.
    without_contents: usize,
}

async fn calculate(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    req: &Request,
    deadline: Instant,
) -> Result<Ready, Stop> {
    let step = "reading the repository";
    let view = ContentsView::capture(st, handle).await;
    let view = view.map_err(|e| wal_stop(step, e))?;
    let present: HashMap<&str, ObjectId> =
        view.refs.iter().map(|(n, id)| (n.as_str(), *id)).collect();
    let mut named = req.refs.iter();
    if named.any(|(name, (sha, _))| present.get(name.as_str()) != Some(sha)) {
        return Err(state_changed().into());
    }
    if view.manifest.content_state == 0 && !req.dry_run {
        // The caller must read its refs again after this write.
        let written = handle.start_content_state().await;
        written.map_err(|e| wal_stop("writing the state number", e))?;
        return Err(state_changed().into());
    }
    if view.manifest.content_state != req.state {
        return Err(state_changed().into());
    }
    let old = handle.load_unused(&view.manifest).await;
    let old = old.map_err(|e| wal_stop(step, e))?.unwrap_or_default();

    let dir = view.scratch.fetch_dir();
    let (refs, kept) = (view.refs.clone(), req.refs.clone());
    let (record, paths) = (view.record.clone(), view.paths.clone());
    let work = move |stop: &StopSignal| -> Result<Parts, Stop> {
        let new = new_ranges(&dir, &refs, &kept, record.as_deref(), stop)?;
        let absent = record.as_ref().map(|r| Arc::clone(&r.blobs));
        let absent = absent.unwrap_or_default();
        let stored = stored_blobs(&dir, None, stop).map_err(at("listing the contents"))?;
        let ids = AbsentSet::from_unsorted(stored.iter().map(|blob| blob.id).collect());

        let keeps = |all: bool| {
            let refs = refs.iter().filter_map(|(name, tip)| {
                let keep = new.keeps.get(name).cloned().unwrap_or(Keep::All);
                ((keep == Keep::All) == all).then_some((*tip, keep))
            });
            refs.collect::<Vec<_>>()
        };
        let step = "finding the needed contents";
        let ranged = needed_contents(&dir, &keeps(false), &paths, &absent, stop);
        let ranged = ranged.map_err(at(step))?;
        // A refused content can be absent from a complete range.
        let refused = |id: &ObjectId| record.as_ref().is_some_and(|r| r.refused.contains_key(id));
        let missing = ranged.as_slice().iter();
        let missing = missing
            .filter(|id| !ids.contains(id) && !refused(id))
            .count();
        if missing > 0 {
            let text = format!("the kept ranges need {missing} absent contents");
            return Err(FetchFailure::new("content_absent", 409, text).into());
        }
        let complete = needed_contents(&dir, &keeps(true), &paths, &absent, stop);
        let complete = complete.map_err(at(step))?;
        let needed = |id: &ObjectId| ranged.contains(id) || complete.contains(id);
        Ok(Parts {
            unused: stored.into_iter().filter(|b| !needed(&b.id)).collect(),
            ranges: new.ranges,
            without_contents: new.without_contents,
        })
    };
    let parts = stoppable(Some(deadline.into_std()), work).await?;
    Ok(Ready { view, old, parts })
}

#[derive(Default)]
struct NewRanges {
    ranges: Vec<ContentRange>,
    /// The part of each ref with a range.
    keeps: HashMap<String, Keep>,
    without_contents: usize,
}

/// The ranges after the request. A ref without a range gets none: it can have the only
/// copy of its contents. The range of a deleted ref goes.
fn new_ranges(
    dir: &std::path::Path,
    refs: &[(String, ObjectId)],
    kept: &HashMap<String, (ObjectId, KeptPart)>,
    record: Option<&AbsentRecord>,
    stop: &StopSignal,
) -> Result<NewRanges, Stop> {
    let old = record.map(|r| r.ranges.as_slice()).unwrap_or_default();
    let old: HashMap<_, _> = old.iter().map(|r| (r.name.as_str(), r)).collect();
    let tips: Vec<_> = refs.iter().map(|(_, tip)| *tip).collect();
    let commits = commits_of(dir, &tips, stop)?;
    let mut new = NewRanges::default();
    for ((name, _), commit) in refs.iter().zip(commits) {
        let part = kept.get(name).map(|(_, part)| part);
        if let Some(KeptPart::Starts(starts)) = part {
            check_starts(dir, starts, commit, stop)?;
        }
        let Some(old) = old.get(name.as_str()) else {
            continue;
        };
        let starts = match (part, commit) {
            // A blob, a tree or a tag of one. Without a range, the ref keeps all.
            (_, None) => continue,
            (None, Some(_)) => BTreeSet::new(),
            (Some(KeptPart::Starts(starts)), Some(_)) => starts.clone(),
            (Some(KeptPart::Keep(KeepBody::Commit)), Some(commit)) => BTreeSet::from([commit]),
            (Some(KeptPart::Keep(KeepBody::All)), Some(commit)) => {
                root_commits(dir, &commit, stop)?.into_iter().collect()
            }
        };
        let mut hex = starts.iter().map(ToString::to_string);
        let range = ContentRange {
            content_from: hex.next().unwrap_or_default(),
            more_starts: hex.collect(),
            no_contents: starts.is_empty(),
            ..(*old).clone()
        };
        new.without_contents += usize::from(range.no_contents && !old.no_contents);
        let keep = Keep::of(Some(&range))?;
        new.keeps.insert(name.clone(), keep);
        new.ranges.push(range);
    }
    Ok(new)
}

fn check_starts(
    dir: &std::path::Path,
    starts: &BTreeSet<ObjectId>,
    tip: Option<ObjectId>,
    stop: &StopSignal,
) -> Result<(), Stop> {
    let starts: Vec<_> = starts.iter().copied().collect();
    // `rev-list` fails for an unknown ID, so each start must first be a commit.
    let found = commits_of(dir, &starts, stop)?;
    let commits = starts.iter().zip(&found).all(|(id, c)| *c == Some(*id));
    if let Some(tip) = tip
        && commits
        && all_in_history(dir, &starts, &tip, stop)?
    {
        return Ok(());
    }
    Err(invalid("a start is not in the history of its ref").into())
}

async fn publish(
    handle: &RepoHandle,
    req: &Request,
    reporter: &Reporter,
    ready: Ready,
) -> Result<Value, Stop> {
    let Ready { view, old, parts } = ready;
    let unused = parts.unused.iter();
    let ids = AbsentSet::from_unsorted(unused.clone().map(|blob| blob.id).collect());
    let kept = old.ids().filter(|id| ids.contains(id)).count();
    let mut state = view.manifest.content_state;
    if !req.dry_run {
        reporter.notice("publishing");
        let absent = view.record.as_deref().map(|record| {
            let record = AbsentRecord {
                ranges: parts.ranges,
                ..record.clone()
            };
            AbsentUpdate::new(&view.manifest, record).tested(Arc::clone(&view.config))
        });
        let mark = MarkRequest {
            state: req.state,
            unused: Arc::new(ids.clone()),
        };
        let meta = HashMap::from([
            ("principal".to_owned(), req.principal.clone()),
            ("agent".to_owned(), "walgit unused-contents".to_owned()),
        ]);
        let result = handle.publish_marks(&view.manifest, mark, absent, meta);
        state = result
            .await
            .map_err(|e| wal_stop("publishing the marks", e))?
            .revision;
    }
    Ok(json!({
        "dry_run": req.dry_run,
        "state": state,
        "marked": {
            "objects": ids.len(),
            "bytes": unused.clone().map(|blob| blob.size).sum::<u64>(),
            "stored_bytes": unused.map(|blob| blob.stored_size).sum::<u64>(),
        },
        "new_marks": ids.len() - kept,
        "removed_marks": old.len() - kept,
        "refs_without_contents": parts.without_contents,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(refs: &str) -> Result<Request, String> {
        let body = format!(r#"{{"state":7,"dry_run":false,"refs":[{refs}]}}"#);
        Request::check(body.as_bytes(), "p".into()).map_err(|e| e.to_string())
    }

    fn entry(name: &str, kept: &str) -> String {
        format!(r#"{{"name":"{name}","sha":"{}",{kept}}}"#, "1".repeat(40))
    }

    #[test]
    fn a_wrong_body_is_refused_without_its_values() {
        let start = "2".repeat(40);
        let many = vec![format!("\"{start}\""); MAX_STARTS + 1].join(",");
        for (name, kept) in [
            ("HEAD", r#""keep":"all""#.to_owned()),
            ("refs/heads/a", r#""keep":"secret""#.to_owned()),
            ("refs/heads/a", r#""starts":[]"#.to_owned()),
            ("refs/heads/a", r#""starts":["secret"]"#.to_owned()),
            ("refs/heads/a", format!(r#""starts":[{many}]"#)),
            ("refs/heads/a", r#""starts":null"#.to_owned()),
            (
                "refs/heads/a",
                format!(r#""starts":["{start}"],"keep":"all""#),
            ),
            ("refs/tags/a", format!(r#""starts":["{start}"]"#)),
            ("refs/heads/a", r#""keep":"all","other":1"#.to_owned()),
        ] {
            let error = check(&entry(name, &kept)).err().expect(&kept);
            assert!(error.starts_with("invalid_request: "), "{error}");
            assert!(
                !error.contains("secret") && !error.contains(name),
                "{error}"
            );
        }
        let twice = entry("refs/heads/a", r#""keep":"all""#);
        assert!(check(&format!("{twice},{twice}")).is_err());
        assert!(Request::check(br#"{"state":7,"refs":[]}"#, "p".into()).is_err());
    }

    #[tokio::test]
    async fn the_time_limit_ends_a_calculation() {
        let work = std::future::pending::<Result<(), Stop>>();
        let Err(Stop::Failed(e)) = bounded(Instant::now(), work).await else {
            panic!("the calculation has a result");
        };
        assert_eq!((e.code, e.status), ("incomplete", 500));
    }

    /// Requests with an equal digest join one task.
    #[test]
    fn the_sequence_of_the_refs_does_not_change_the_digest() {
        let a = entry("refs/heads/a", r#""keep":"all""#);
        let b = entry("refs/heads/b", r#""keep":"commit""#);
        let digest = |refs: &str| check(refs).unwrap().digest;
        assert_eq!(digest(&format!("{a},{b}")), digest(&format!("{b},{a}")));
        let other = entry("refs/heads/a", r#""keep":"commit""#);
        assert_ne!(digest(&a), digest(&other));
    }
}
