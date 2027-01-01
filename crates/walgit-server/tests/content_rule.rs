// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! A repository whose manifest names blobs that can be absent (D50): each check
//! accepts these blobs and still reports every other absent object.

mod harness;

use std::collections::HashMap;
use std::future::Future;
use std::io::{Seek, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use axum::http::{HeaderMap, Method};
use base64::Engine;
use futures::StreamExt;
use gix_hash::ObjectId;
use harness::{Server, TestRepo, git_in};
use prost::Message;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use walgit_config::{AuthMode, Config, StaticToken};
use walgit_git::content_rule::{PathList, missing_contents, select_contents};
use walgit_git::content_test::{Refusal, RefusalReason};
use walgit_git::remote_access::{Credential, RemoteUrl};
use walgit_git::stop::stoppable;
use walgit_git::{AbsentMode, AbsentSet, GitError, IngestOptions, RepoId};
use walgit_proto::keys;
use walgit_proto::v1::{ContentRange, FsckReport, Manifest, PackCheck, RefTransaction, RefUpdate};
use walgit_server::AppState;
use walgit_server::content_fetch::{self, FetchRef, FetchRequest, Rewrite};
use walgit_server::maintain::{Unit, next_unit};
use walgit_server::ops::{self, CompactOutcome, CompactRequest, compact_repo};
use walgit_server::pack_lifecycle::{Phase, TEST_ABORT_AFTER, Work, plan, sweep_scratch};
use walgit_server::repo::RepoRoute;
use walgit_server::{pack_checks, packfile_uri};
use walgit_store::fault::{FaultPlan, FaultStore};
use walgit_store::{ObjectStore, ObjectStoreExt, PutMode};
use walgit_wal::tasks::{TaskHandle, TaskRecord, TaskState};
use walgit_wal::{AbsentRecord, AbsentUpdate, Begin, RepoHandle};

const MAIN: &str = "refs/heads/main";
const FULL: CompactRequest = CompactRequest {
    force: true,
    rebuild_base: true,
};

/// Every await is bounded so a hang names the step instead of stalling CI.
fn step<T>(name: &str, work: impl Future<Output = T>) -> impl Future<Output = T> {
    step_within(Duration::from_secs(30), name, work)
}

async fn step_within<T>(limit: Duration, name: &str, work: impl Future<Output = T>) -> T {
    let limited = tokio::time::timeout(limit, work).await;
    assert!(limited.is_ok(), "step timed out: {name}");
    limited.unwrap()
}

/// Runs `git` with a fixed identity and fixed dates, so each run gives equal IDs.
fn git(dir: &Path, args: &[&str], input: &str) -> String {
    let mut command = Command::new("git");
    command.args(args).current_dir(dir);
    for role in ["AUTHOR", "COMMITTER"] {
        command
            .env(format!("GIT_{role}_NAME"), "Test")
            .env(format!("GIT_{role}_EMAIL"), "test@example.invalid")
            .env(format!("GIT_{role}_DATE"), "1700000000 +0000");
    }
    let mut child = command
        .env("GIT_NO_LAZY_FETCH", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(input.as_bytes()).unwrap();
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "git {args:?}: {stderr}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// Five commits on `main`. `a.txt` changes in each one and `c4` brings back its first
/// text, `old.txt` is only in the first, `b.txt` comes with the third, and `dir/x.txt`
/// never changes. `s1` is a commit on `c1`, and `r1` replaces `c3`.
struct Source {
    dir: tempfile::TempDir,
    c1: String,
    c2: String,
    c3: String,
    c4: String,
    c5: String,
    s1: String,
    r1: String,
    a1: String,
    a2: String,
    a3: String,
    b3: String,
    old1: String,
    x1: String,
    /// The tree of `dir`.
    subtree: String,
}

fn source() -> Source {
    source_in("sha1")
}

fn source_in(format: &str) -> Source {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path();
    let format = format!("--object-format={format}");
    git(work, &["init", "-q", "-b", "main", &format], "");
    std::fs::create_dir(work.join("dir")).unwrap();
    let commit = |files: &[(&str, &str)]| {
        for (name, text) in files {
            std::fs::write(work.join(name), format!("{text}\n")).unwrap();
        }
        git(work, &["add", "-A"], "");
        git(work, &["commit", "-q", "-m", files[0].1], "");
        git(work, &["rev-parse", "HEAD"], "")
    };
    let c1 = commit(&[("a.txt", "a1"), ("old.txt", "old1"), ("dir/x.txt", "x1")]);
    std::fs::remove_file(work.join("old.txt")).unwrap();
    let c2 = commit(&[("a.txt", "a2")]);
    let c3 = commit(&[("a.txt", "a3"), ("b.txt", "b3")]);
    let c4 = commit(&[("a.txt", "a1")]);
    let c5 = commit(&[("a.txt", "a1-edited")]);
    git(work, &["checkout", "-q", "-b", "side", &c1], "");
    let s1 = commit(&[("side.txt", "s1")]);
    git(work, &["checkout", "-q", "-b", "rewrite", &c2], "");
    let r1 = commit(&[("a.txt", "r1a")]);
    let id = |commit: &str, path: &str| git(work, &["rev-parse", &format!("{commit}:{path}")], "");
    Source {
        a1: id(&c1, "a.txt"),
        a2: id(&c2, "a.txt"),
        a3: id(&c3, "a.txt"),
        b3: id(&c3, "b.txt"),
        old1: id(&c1, "old.txt"),
        x1: id(&c1, "dir/x.txt"),
        subtree: id(&c1, "dir"),
        c1,
        c2,
        c3,
        c4,
        c5,
        s1,
        r1,
        dir,
    }
}

fn oid(hex: &str) -> ObjectId {
    ObjectId::from_hex(hex.as_bytes()).unwrap()
}

fn set_of(ids: &[&str]) -> AbsentSet {
    AbsentSet::from_unsorted(ids.iter().map(|id| oid(id)).collect())
}

/// Small packs stay out of the frozen tier, and each pack has a local copy.
async fn start() -> Server {
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.packs.frozen_coverage_target = 0.0;
    });
    step("start", started).await.unwrap()
}

async fn open(server: &Server, name: &str) -> Arc<RepoHandle> {
    let id = RepoId::new("o", name).unwrap();
    let handle = step("open", server.state.registry.open(&id)).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    handle
}

/// A repository without a ref. Its two packs have the objects of the third
/// commit without `omit`; `add_pack` does not check the connectivity.
async fn store_with(server: &Server, src: &Source, name: &str, omit: &[&str]) -> Arc<RepoHandle> {
    step("put repo", server.put_repo("o", name)).await.unwrap();
    let handle = open(server, name).await;
    let all = git(src.dir.path(), &["rev-list", "--objects", &src.c3], "");
    let ids = all.lines().map(|line| line.split(' ').next().unwrap());
    let kept: Vec<&str> = ids.filter(|id| !omit.contains(id)).collect();
    let packs = tempfile::tempdir().unwrap();
    let prefix = packs.path().join("pack");
    for half in kept.chunks(kept.len().div_ceil(2)) {
        let args = ["pack-objects", "-q", prefix.to_str().unwrap()];
        let checksum = git(src.dir.path(), &args, &(half.join("\n") + "\n"));
        let pack = packs.path().join(format!("pack-{checksum}.pack"));
        let idx = pack.with_extension("idx");
        let added = handle.add_pack(&pack, &idx, 0, None);
        step("add pack", added).await.unwrap();
    }
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(handle.manifest().packs.len(), 2);
    handle
}

fn ref_update(name: &str, old: &str, new: &str) -> RefTransaction {
    RefTransaction {
        updates: vec![RefUpdate {
            name: name.into(),
            old_oid: old.into(),
            new_oid: new.into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Creates the ref without a record.
async fn point(handle: &RepoHandle, name: &str, tip: &str) {
    let txn = ref_update(name, "", tip);
    let published = handle.publish_push_synced(None, txn, HashMap::new(), None);
    step("point", published).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
}

/// Creates the ref together with a record whose one range starts at `tip`.
async fn permit(handle: &RepoHandle, name: &str, tip: &str, blobs: &[&str], paths: &[&str]) {
    let range = ContentRange {
        name: name.into(),
        content_from: tip.into(),
        ..Default::default()
    };
    permit_range(handle, tip, range, blobs, paths).await;
}

/// Creates the ref of `range` at `tip`, together with a record that has this range.
async fn permit_range(
    handle: &RepoHandle,
    tip: &str,
    range: ContentRange,
    blobs: &[&str],
    paths: &[&str],
) {
    let manifest = handle.manifest();
    let txn = ref_update(&range.name, "", tip);
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(blobs)),
        refused: Arc::default(),
        ranges: vec![range],
        paths: paths.iter().map(ToString::to_string).collect(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("permit", published).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
}

/// The sorted IDs and types of all objects in the serving copy.
fn objects(handle: &RepoHandle) -> Vec<String> {
    let format = "--batch-check=%(objectname) %(objecttype)";
    let args = ["cat-file", "--batch-all-objects", format];
    let listed = git(handle.local().path(), &args, "");
    let mut lines: Vec<String> = listed.lines().map(ToOwned::to_owned).collect();
    lines.sort_unstable();
    lines.dedup();
    lines
}

async fn manifest_bytes(handle: &RepoHandle) -> Vec<u8> {
    let read = handle.store().get_bytes(keys::MANIFEST);
    step("read manifest", read)
        .await
        .unwrap()
        .unwrap()
        .1
        .to_vec()
}

async fn begin(state: &Arc<AppState>, name: &str, op: &str, flags: &[&str]) -> Arc<TaskState> {
    let id = RepoId::new("o", name).unwrap();
    let params = flags.iter().map(|f| (f.to_string(), "1".to_owned()));
    let started = ops::start(state.clone(), id, op, params.collect());
    let started = step("start op", started).await;
    assert!(started.is_ok(), "op {op} did not start");
    started.ok().unwrap()
}

/// The value of a task or the text of its error, and its log.
async fn finish(task: &TaskState) -> (Result<serde_json::Value, String>, Vec<String>) {
    let done = task.wait_done(Duration::from_mins(1)).await;
    assert!(done, "{:#?}", task.record().log_tail);
    let value = task.outcome().unwrap().map(|done| done.value.unwrap());
    (value.map_err(|(_, text)| text), task.record().log_tail)
}

async fn op(
    state: &Arc<AppState>,
    name: &str,
    op: &str,
    flags: &[&str],
) -> (Result<serde_json::Value, String>, Vec<String>) {
    finish(&*begin(state, name, op, flags).await).await
}

/// Runs the audit and returns the stored finding with the log of the task.
async fn audit(
    state: &Arc<AppState>,
    handle: &RepoHandle,
    flags: &[&str],
) -> (FsckReport, Vec<String>) {
    let name = handle.id().name().to_owned();
    let (value, log) = op(state, &name, "fsck", flags).await;
    let found = step("read finding", ops::read_fsck(handle)).await;
    let found = found.unwrap().unwrap();
    let value = value.unwrap();
    assert_eq!(value["ok"], found.problems == 0, "{name}: {value}");
    assert_eq!(value["problems"], found.problems, "{name}");
    assert_eq!(value["missing"], found.missing.len(), "{name}");
    assert_eq!(found.missing_total, found.missing.len() as u64, "{name}");
    (found, log)
}

/// One repository without `a1`, `a2` and `old1`, and what its checks must report.
struct Case<'a> {
    name: &'a str,
    /// The object that is absent in addition to the three old blobs.
    lost: Option<&'a str>,
    record: Vec<&'a str>,
    paths: &'a [&'a str],
    /// The publish check and the compaction must name `lost`.
    refused: bool,
    /// The required blobs of the range, or `None` if the selection must fail.
    required: Option<Vec<&'a str>>,
    /// The part of `required` that the store does not have.
    absent: Vec<&'a str>,
    /// The number of problems of the audit. Each absent object has a line for its
    /// link and a line for itself.
    problems: u64,
    /// The number of absent blobs that the audit sees and excuses.
    excused: usize,
}

fn cases(src: &Source) -> Vec<Case<'_>> {
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let tip = [src.a3.as_str(), &src.b3, &src.x1];
    let case = |name, lost, refused| Case {
        name,
        lost,
        record: old.to_vec(),
        paths: &[],
        refused,
        required: Some(tip.to_vec()),
        absent: Vec::new(),
        problems: if refused { 2 } else { 0 },
        excused: old.len(),
    };
    let with_b3 = [&old[..], &[src.b3.as_str()]].concat();
    vec![
        case("control", None, false),
        Case {
            required: None,
            // One more, because nobody can list the required blobs.
            problems: 3,
            ..case("tree", Some(&src.subtree), true)
        },
        Case {
            // Nothing reaches the trees behind the absent commit.
            excused: 0,
            ..case("commit", Some(&src.c2), true)
        },
        Case {
            absent: vec![&src.b3],
            ..case("blob", Some(&src.b3), true)
        },
        // The record names a blob that the range needs: only the lookup sees it.
        Case {
            record: with_b3.clone(),
            absent: vec![&src.b3],
            problems: 2,
            ..case("wrong-record", Some(&src.b3), false)
        },
        Case {
            record: with_b3,
            paths: &["*", "!b.txt"],
            required: Some(vec![&src.a3, &src.x1]),
            excused: 4,
            ..case("excluded-path", Some(&src.b3), false)
        },
    ]
}

fn check_publish(handle: &RepoHandle, src: &Source, case: &Case<'_>) {
    let mode = AbsentMode::Permit(Arc::new(set_of(&case.record)));
    let checked = handle
        .local()
        .check_connectivity_with(&[oid(&src.c3)], false, mode);
    if case.refused {
        let error = checked.unwrap_err().to_string();
        assert!(error.contains(case.lost.unwrap()), "{}: {error}", case.name);
    } else {
        assert!(checked.is_ok(), "{}: {checked:?}", case.name);
    }
}

async fn check_required(handle: &RepoHandle, src: &Source, case: &Case<'_>) {
    let git_dir = handle.local().path().to_path_buf();
    let patterns: Vec<String> = case.paths.iter().map(ToString::to_string).collect();
    let tip = oid(&src.c3);
    let work = stoppable(None, move |stop| {
        let paths = PathList::parse(&patterns)?;
        let selected = select_contents(&git_dir, &[tip], &tip, &paths, stop)?;
        let absent = missing_contents(&git_dir, &selected.required, stop)?;
        Ok::<_, GitError>((selected, absent))
    });
    let found = step("required", work).await;
    let Some(required) = &case.required else {
        assert!(found.is_err(), "{}: {found:?}", case.name);
        return;
    };
    let (selected, absent) = found.unwrap();
    assert_eq!(selected.required, set_of(required), "{}", case.name);
    assert_eq!(absent, set_of(&case.absent), "{}", case.name);
    let excluded = selected.excluded.contains(&oid(&src.b3));
    assert_eq!(excluded, !case.paths.is_empty(), "{}", case.name);
}

async fn check_audit(server: &Server, handle: &RepoHandle, case: &Case<'_>, flags: &[&str]) {
    let (found, log) = audit(&server.state, handle, flags).await;
    let expected: Vec<&str> = case
        .lost
        .filter(|_| case.problems > 0)
        .into_iter()
        .collect();
    assert_eq!(found.missing, expected, "{}", case.name);
    assert_eq!(found.problems, case.problems, "{}", case.name);
    // Each finding is in the log, and no blob that the record excuses.
    let logged = |id: &str| {
        log.iter()
            .any(|l| l.contains(&format!("missing blob {id}")))
    };
    let is_blob = matches!(case.name, "blob" | "wrong-record");
    assert!(
        !is_blob || logged(case.lost.unwrap()),
        "{}: {log:#?}",
        case.name
    );
    assert!(!logged(case.record[0]), "{}: {log:#?}", case.name);
    let mut lines = vec![
        format!("{} permitted absent blob(s)", case.excused),
        "0 blob(s) of the absent-blob record are present in live packs".to_owned(),
    ];
    if case.required.is_none() {
        lines.push(format!("cannot list the required contents of {MAIN}: "));
    }
    for line in lines {
        let found = log.iter().any(|l| l.starts_with(&line));
        assert!(found, "{}: no {line:?} in {log:#?}", case.name);
    }
}

/// The manifest without the end of a base rebuild request, which a refused rebuild stores.
async fn without_request(handle: &RepoHandle) -> Manifest {
    let mut manifest = Manifest::decode(&*manifest_bytes(handle).await).unwrap();
    manifest.base_rebuild = None;
    manifest.revision = 0;
    manifest.updated_at = None;
    manifest
}

async fn compact(handle: &RepoHandle, request: CompactRequest) -> anyhow::Result<CompactOutcome> {
    step("compact", Box::pin(compact_repo(handle, request, &|_| {}))).await
}

async fn check_compaction(handle: &RepoHandle, case: &Case<'_>) {
    let name = case.name;
    let before = handle.manifest();
    let stored = without_request(handle).await;
    let listed = objects(handle);
    let outcome = compact(handle, FULL).await;
    if case.refused {
        let error = format!("{:#}", outcome.unwrap_err());
        let expected = format!("references unavailable object {}", case.lost.unwrap());
        assert!(error.contains(&expected), "{name}: {error}");
        assert_eq!(without_request(handle).await, stored, "{name}");
        return;
    }
    assert!(
        matches!(outcome, Ok(CompactOutcome::Published { superseded: 2, .. })),
        "{name}: {outcome:?}"
    );
    drop(step("sync", handle.sync()).await.unwrap());
    let after = handle.manifest();
    for old in &before.packs {
        let kept = after.packs.iter().any(|p| p.checksum == old.checksum);
        assert!(!kept, "{name}: {}", old.checksum);
    }
    assert_eq!(after.absent_blobs, before.absent_blobs, "{name}");
    assert_eq!(objects(handle), listed, "{name}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checks_accept_named_blobs_and_refuse_a_real_loss() {
    let src = source();
    let server = start().await;
    for case in cases(&src) {
        let mut omit = vec![src.a1.as_str(), &src.a2, &src.old1];
        omit.extend(case.lost);
        let handle = store_with(&server, &src, case.name, &omit).await;
        permit(&handle, MAIN, &src.c3, &case.record, case.paths).await;
        check_publish(&handle, &src, &case);
        check_required(&handle, &src, &case).await;
        // The maintenance loop runs the audit with `connectivity`.
        check_audit(&server, &handle, &case, &[]).await;
        check_audit(&server, &handle, &case, &["connectivity"]).await;
        check_compaction(&handle, &case).await;
        // The compacted copy has the same holes, so the same finding.
        check_audit(&server, &handle, &case, &["connectivity"]).await;
    }
}

/// Damages the stored record of `handle`, or the reference to it.
async fn damage(handle: &RepoHandle, kind: &str) {
    let store = handle.store();
    let mut manifest = (*handle.manifest()).clone();
    let head_seq = manifest.head_seq;
    let reference = manifest.absent_blobs.as_mut().unwrap();
    match kind {
        "deleted" => store.delete(&reference.key, None).await.unwrap(),
        "changed" => {
            let (_, body) = store.get_bytes(&reference.key).await.unwrap().unwrap();
            let mut body = body.to_vec();
            *body.last_mut().unwrap() ^= 1;
            let put = store.put_bytes(&reference.key, body, PutMode::Overwrite);
            put.await.unwrap();
        }
        _ => {
            assert_eq!(kind, "future");
            reference.seq = head_seq + 1;
            let body = manifest.encode_to_vec();
            let put = store.put_bytes(keys::MANIFEST, body, PutMode::Overwrite);
            put.await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_record_stops_maintenance() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    for kind in ["deleted", "changed", "future"] {
        let handle = store_with(&server, &src, kind, &old).await;
        permit(&handle, MAIN, &src.c3, &old, &[]).await;
        step("damage", damage(&handle, kind)).await;
        let stored = without_request(&handle).await;

        // A warm handle has the decoded record in memory, so use a cold instance.
        let cold = step("sibling", server.start_sibling_with(|_| {})).await;
        let cold = cold.unwrap();
        for (name, flags) in [("compact", &["force", "base"][..]), ("fsck", &[])] {
            let (outcome, log) = op(&cold.state, kind, name, flags).await;
            let error = outcome.unwrap_err();
            let named = error.contains("absent-blob record");
            assert!(named, "{kind}, {name}: {error}");
            let audited = log.iter().any(|l| l.contains("running git fsck"));
            assert!(!audited, "{kind}: the record comes before the long check");
            assert_eq!(without_request(&handle).await, stored, "{kind}, {name}");
        }
        let finding = step("read finding", ops::read_fsck(&handle)).await;
        assert_eq!(finding, Ok(None), "{kind}: no audit, so no finding");
    }
}

/// `TEST_ABORT_AFTER` has one slot for the process, so one test at a time can use it.
static ABORT_SLOT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A resumed attempt checks its captured packs with the record of their manifest.
/// Without that record it would discard its scratch and start again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_compaction_resumes_with_its_record() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "resume", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;

    let _slot = ABORT_SLOT.lock().await;
    *TEST_ABORT_AFTER.lock() = Some((handle.id().to_string(), Phase::Step));
    let aborted = compact(&handle, FULL).await;
    *TEST_ABORT_AFTER.lock() = None;
    let error = aborted.unwrap_err().to_string();
    assert!(error.contains("aborted by test hook"), "{error}");

    let lines = Mutex::new(Vec::new());
    let log = |line: String| lines.lock().unwrap().push(line);
    let outcome = step("resume", Box::pin(compact_repo(&handle, FULL, &log))).await;
    assert!(
        matches!(outcome, Ok(CompactOutcome::Published { .. })),
        "{outcome:?}"
    );
    let lines = lines.into_inner().unwrap();
    let resumed = lines.iter().any(|l| l.contains("resumed validated"));
    assert!(resumed, "{lines:#?}");
}

fn certified(handle: &RepoHandle) -> bool {
    let manifest = handle.manifest();
    manifest.packs.iter().any(|p| !p.group_coverages.is_empty())
}

/// A group with absent blobs is not a closed graph, so nothing can certify it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repository_with_a_record_gets_no_coverage_certificate() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let plain = store_with(&server, &src, "plain", &[]).await;
    point(&plain, MAIN, &src.c3).await;
    let permitted = store_with(&server, &src, "permitted", &old).await;
    permit(&permitted, MAIN, &src.c3, &old, &[]).await;

    for (handle, complete) in [(&plain, true), (&permitted, false)] {
        let first = compact(handle, CompactRequest::default()).await.unwrap();
        assert!(matches!(first, CompactOutcome::Published { .. }));
        for pack in &handle.manifest().packs {
            assert_eq!(pack.pack_groups, ["code"]);
        }
        assert_eq!(certified(handle), complete);

        let full = compact(handle, FULL).await.unwrap();
        assert!(matches!(full, CompactOutcome::Published { .. }));
        let next = plan(&handle.manifest(), &server.state.cfg, SystemTime::now());
        assert_eq!(next, complete.then_some(Work::RepairCoverage));

        let last = compact(handle, CompactRequest::default()).await.unwrap();
        let published = matches!(last, CompactOutcome::Published { .. });
        assert_eq!(published, complete, "{last:?}");
        assert_eq!(certified(handle), complete);
    }
}

/// `git` writes a bitmap only for a full closure. The store is complete here, so
/// only the record can be the reason for the absent file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repository_with_a_record_gets_no_bitmap() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "bitmap", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    compact(&handle, FULL).await.unwrap();

    for recorded in [false, true] {
        if recorded {
            permit(&handle, "refs/heads/next", &src.c3, &[], &[]).await;
        }
        let cold = step("sibling", server.start_sibling_with(|_| {})).await;
        let cold = cold.unwrap();
        let copy = open(&cold, "bitmap").await;
        assert_eq!(copy.manifest().absent_blobs.is_some(), recorded);
        let midx = copy.local().path().join("objects/pack/multi-pack-index");
        assert_eq!(midx.exists(), !recorded);
    }
}

/// `git ls-tree -l` gives no size for an absent blob. The answer must be neither
/// `too_large` nor an empty file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_blob_api_answers_404_for_an_absent_blob() {
    let mut src = source();
    // One byte above the limit of the blob API. The next commit adds this file too.
    let big = vec![b'a'; 2 * 1024 * 1024 + 1];
    std::fs::write(src.dir.path().join("gone-big.txt"), big).unwrap();
    src.c3 = commit_on(&src, &src.c3, "gone-small.txt", "small");
    let names = ["gone-small.txt", "gone-big.txt"];
    let ids = names.map(|name| blob(&src, &src.c3, name));
    let absent = ids.each_ref().map(String::as_str);

    let server = start().await;
    let handle = store_with(&server, &src, "r", &absent).await;
    let paths = ["*", "!gone-small.txt", "!gone-big.txt"];
    permit(&handle, MAIN, &src.c3, &absent, &paths).await;
    assert!(
        server.registry_has_packs("o", "r").await,
        "this server must read the packs on its disk"
    );
    for id in absent {
        assert!(!handle.local().has_object(&oid(id)), "{id} is present");
    }

    // The control: the same commit has a blob that the server can read.
    let present = server.get_text("/o/r/api/blob/main/b.txt?raw", &[]);
    assert_eq!(step("read blob", present).await.unwrap(), "b3\n");
    for name in names {
        for query in ["", "?raw"] {
            let path = format!("/o/r/api/blob/main/{name}{query}");
            let status = step("read absent blob", server.get_status(&path)).await;
            assert_eq!(status.unwrap(), 404, "{path}");
        }
    }
}

/// An absent README has no size. The listing must show it, without a `readme`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tree_api_gives_no_readme_for_an_absent_blob() {
    let mut src = source();
    // One byte above the limit of a README. The next commit adds this file too.
    let big = vec![b'a'; 2 * 1024 * 1024 + 1];
    std::fs::create_dir(src.dir.path().join("big")).unwrap();
    std::fs::write(src.dir.path().join("big/README.md"), big).unwrap();
    src.c3 = commit_on(&src, &src.c3, "dir/README.md", "small");
    src.c3 = commit_on(&src, &src.c3, "README.md", "root");
    let ids = ["dir/README.md", "big/README.md"].map(|name| blob(&src, &src.c3, name));
    let absent = ids.each_ref().map(String::as_str);

    let server = start().await;
    let handle = store_with(&server, &src, "r", &absent).await;
    let paths = ["*", "!dir/README.md", "!big/README.md"];
    permit(&handle, MAIN, &src.c3, &absent, &paths).await;
    for id in absent {
        assert!(!handle.local().has_object(&oid(id)), "{id} is present");
    }

    let tree = async |path: &str| -> Value {
        let path = format!("/o/r/api/tree/main{path}");
        let text = step("read tree", server.get_text(&path, &[])).await;
        serde_json::from_str(&text.unwrap()).unwrap()
    };
    // The control: the same commit has a README that the server can read.
    assert_eq!(tree("").await["readme"]["contents"], "root\n");
    for dir in ["/dir", "/big"] {
        let listing = tree(dir).await;
        assert_eq!(listing["entries"][0]["name"], "README.md", "{dir}");
        assert_eq!(listing["entries"][0]["size"], -1, "{dir}");
        assert!(listing.get("readme").is_none(), "{dir}");
    }
}

async fn tree_answer(server: &Server, path: &str) -> (reqwest::header::HeaderMap, Value) {
    let url = format!("{}/o/r/api/tree/{path}", server.base_url);
    let answer = step("read tree", reqwest::get(url)).await.unwrap();
    assert_eq!(answer.status(), 200, "{path}");
    let headers = answer.headers().clone();
    let text = step("read answer", answer.text()).await.unwrap();
    (headers, serde_json::from_str(&text).unwrap())
}

/// A later request gives the same listing for each of these directories.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_final_tree_without_a_readme_is_immutable() {
    let mut src = source();
    let files = [
        ("none/a.txt", b"a\n".to_vec()),
        ("bytes/README.md", vec![0xff, 0xfe]),
        ("big/README.md", vec![b'a'; 2 * 1024 * 1024 + 1]),
        ("gone/README.md", b"gone\n".to_vec()),
    ];
    for (name, content) in files {
        let path = src.dir.path().join(name);
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    src.c3 = commit_on(&src, &src.c3, "last.txt", "last");
    let absent = blob(&src, &src.c3, "gone/README.md");

    let server = start().await;
    let handle = store_with(&server, &src, "r", &[&absent]).await;
    let paths = ["*", "!gone/README.md"];
    permit(&handle, MAIN, &src.c3, &[&absent], &paths).await;
    assert!(!handle.local().has_object(&oid(&absent)));
    for (dir, size) in [("none", 2), ("bytes", 2), ("big", 2_097_153), ("gone", -1)] {
        let (headers, listing) = tree_answer(&server, &format!("{}/{dir}", src.c3)).await;
        assert_eq!(listing["entries"][0]["size"], size, "{dir}");
        assert!(listing.get("readme").is_none(), "{dir}");
        let control = headers["cache-control"].to_str().unwrap();
        assert!(control.contains("immutable"), "{dir}: {control}");
    }
}

/// Without the record, the server does not know if the blob is only absent now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_is_not_kept_if_the_record_cannot_be_read() {
    let mut src = source();
    std::fs::create_dir(src.dir.path().join("gone")).unwrap();
    src.c3 = commit_on(&src, &src.c3, "gone/README.md", "gone");
    let absent = blob(&src, &src.c3, "gone/README.md");
    let server = start().await;
    let handle = store_with(&server, &src, "r", &[&absent]).await;
    let paths = ["*", "!gone/README.md"];
    permit(&handle, MAIN, &src.c3, &[&absent], &paths).await;

    // The first host knows the record from its own publish.
    let cold = step("sibling", server.start_sibling_with(|_| {})).await;
    let cold = cold.unwrap();
    drop(open(&cold, "r").await);
    damage(&handle, "deleted").await;
    for rev in [src.c3.as_str(), "main"] {
        let (headers, listing) = tree_answer(&cold, &format!("{rev}/gone")).await;
        assert_eq!(listing["entries"][0]["size"], -1, "{rev}");
        assert_eq!(headers["cache-control"], "no-store", "{rev}");
        assert!(!headers.contains_key("etag"), "{rev}");
    }
}

/// The drop of a future does not end its blocking work. The work owns a pin, so the
/// cache keeps the packs until the work ends. The work sees that its caller is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_packs_stay_until_the_work_of_a_stopped_caller_ends() {
    let src = source();
    let started = Server::start_with_tweak(|c| {
        c.cache.max_bytes = walgit_config::ByteSize::b(0);
        c.cache.evict_idle_after = Duration::ZERO;
        // The commit-graph task has a pin, which also keeps the packs.
        c.git.commit_graph = false;
    });
    let server = step("start", started).await.unwrap();
    let handle = store_with(&server, &src, "r", &[]).await;
    let registry = &server.state.registry;
    let dir = handle.local().path().join("objects/pack");
    let has_packs = || {
        let mut files = std::fs::read_dir(&dir).unwrap();
        files.any(|file| {
            file.unwrap()
                .path()
                .extension()
                .is_some_and(|e| e == "pack")
        })
    };
    assert!(has_packs());

    let (begun, begin) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let (stopped, stop_seen) = tokio::sync::oneshot::channel();
    let pin = step("pin", handle.pin_local_objects()).await;
    let caller = tokio::spawn(stoppable(None, move |stop| {
        let _pin = pin;
        begun.send(stop.check().is_ok()).unwrap();
        wait.recv().unwrap();
        stopped.send(stop.check().is_err()).unwrap();
        Ok::<_, GitError>(())
    }));
    assert!(step("begin of the work", begin).await.unwrap());
    caller.abort();
    let end = step("end of the caller", caller).await;
    assert!(end.is_err_and(|e| e.is_cancelled()));
    let report = step("eviction", registry.evict_idle()).await.unwrap();
    assert_eq!(report.evicted, 0, "the cache removed packs under a read");
    assert!(has_packs());

    release.send(()).unwrap();
    let seen = step("end of the work", stop_seen).await.unwrap();
    assert!(seen, "the work did not get the stop signal");
    let evicted = async {
        while registry.evict_idle().await.unwrap().evicted == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    step("eviction after the work", evicted).await;
    assert!(!has_packs());
}

async fn next(server: &Server, handle: &RepoHandle) -> Unit {
    let unit = next_unit(&server.state, handle.id());
    step("next unit", unit).await.unwrap()
}

/// A finding from before the record lists blobs that are permitted now. A repair
/// would fetch them, so the audit runs again first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_from_before_the_record_starts_no_repair() {
    let src = source();
    let started = Server::start_with_tweak(|c| {
        c.git.allow_any_sha1_in_want = true;
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
        c.maintenance.fsck_interval = Duration::from_hours(1);
    });
    let server = step("start", started).await.unwrap();
    step("put repo", server.put_repo("o", "up")).await.unwrap();
    let upstream = server.repo_url("o", "up");
    let (work, url) = (src.dir.path().to_path_buf(), upstream.clone());
    let push = tokio::task::spawn_blocking(move || git(&work, &["push", "-q", &url, "main"], ""));
    step("push", push).await.unwrap();

    let mut old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "late", &old).await;
    point(&handle, MAIN, &src.c3).await;
    let (found, _) = audit(&server.state, &handle, &[]).await;
    old.sort_unstable();
    assert_eq!(found.missing, old);

    let settings = format!("{}/o/late/api/settings", server.base_url);
    let put = reqwest::Client::new()
        .put(settings)
        .header("Content-Type", "application/toml")
        .body(format!("[upstream]\ngit = \"{upstream}\"\n"));
    let answer = step("settings", put.send()).await.unwrap();
    assert!(answer.status().is_success());
    assert_eq!(next(&server, &handle).await, Unit::Repair(3));

    let other = step("sibling", server.start_sibling_with(|_| {})).await;
    let other = other.unwrap();
    let copy = open(&other, "late").await;
    permit(&handle, "refs/heads/next", &src.c3, &old, &[]).await;
    let unit = next(&server, &handle).await;
    assert!(
        matches!(&unit, Unit::Fsck(why) if why.contains("predates")),
        "{unit:?}"
    );
    let bytes = manifest_bytes(&handle).await;
    // The second instance still has the manifest from before the record.
    assert!(copy.manifest().absent_blobs.is_none());
    for state in [&other.state, &server.state] {
        let (outcome, _) = op(state, "late", "repair", &[]).await;
        let error = outcome.unwrap_err();
        let refused = error.contains("predates the absent-blob record");
        assert!(refused, "{error}");
        assert_eq!(manifest_bytes(&handle).await, bytes);
    }

    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!((found.missing.len(), found.problems), (0, 0));
    assert_eq!(next(&server, &handle).await, Unit::VerifyPacks(2));
    for id in old {
        assert!(!handle.local().has_object(&oid(id)), "{id} came back");
    }
}

/// The test writes the report itself, because an audit in this process sets the same gauges.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_pass_shows_the_stored_audit_in_the_gauges() {
    let src = source();
    let started = Server::start_with_tweak(|c| {
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
    });
    let server = step("start", started).await.unwrap();
    let handle = store_with(&server, &src, "stored", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    for (repaired_seq, gauges) in [(0, [Some(2), Some(3)]), (1, [Some(0), Some(0)])] {
        let report = FsckReport {
            missing_total: 2,
            problems: 3,
            repaired_seq,
            ..Default::default()
        };
        let body = report.encode_to_vec();
        let write = handle
            .store()
            .put_bytes(keys::FSCK, body, PutMode::Overwrite);
        step("write finding", write).await.unwrap();
        next(&server, &handle).await;
        assert_eq!(
            fsck_gauges(&server, "stored").await,
            gauges,
            "{repaired_seq}"
        );
    }
}

/// The range of a ref can start at a commit that the ref no longer reaches.
/// `git fsck` follows the refs only, so it cannot see the absent blob.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_finds_a_required_blob_that_no_ref_reaches() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "moved", &[&src.b3]).await;
    permit(&handle, MAIN, &src.c3, &[&src.b3], &[]).await;
    let txn = ref_update(MAIN, &src.c3, &src.c2);
    let moved = handle.publish_push_synced(None, txn, HashMap::new(), None);
    step("move", moved).await.unwrap();

    let cold = step("sibling", server.start_sibling_with(|_| {})).await;
    let cold = cold.unwrap();
    let copy = open(&cold, "moved").await;
    let native = copy.local().fsck_streaming(false, |_| {});
    let native = step("git fsck", native).await.unwrap();
    assert!(native.ok && native.problems == 0, "{native:?}");

    let (found, _) = audit(&cold.state, &copy, &[]).await;
    assert_eq!(found.missing, [src.b3.as_str()]);
    assert_eq!(found.problems, 1);
}

/// Objects that lead to the blob `b3` without a commit: the kind, the ID and what a pack
/// needs in addition to the blob.
fn targets_of_b3(src: &Source) -> Vec<(&'static str, String, Vec<String>)> {
    let work = src.dir.path();
    let tag = |kind: &str, target: &str| {
        let who = "Test <test@example.invalid> 1700000000 +0000";
        let text = format!("object {target}\ntype {kind}\ntag t\ntagger {who}\n\nt\n");
        git(work, &["mktag"], &text)
    };
    let tree = git(
        work,
        &["mktree"],
        &format!("100644 blob {}\tb.txt\n", src.b3),
    );
    let of_blob = tag("blob", &src.b3);
    let of_tree = tag("tree", &tree);
    let of_tag = tag("tag", &of_blob);
    vec![
        ("blob", src.b3.clone(), vec![]),
        ("tree", tree.clone(), vec![tree.clone()]),
        ("tag-of-blob", of_blob.clone(), vec![of_blob.clone()]),
        ("tag-of-tree", of_tree.clone(), vec![of_tree, tree]),
        ("tag-of-tag", of_tag.clone(), vec![of_tag, of_blob]),
    ]
}

/// A repository whose record names `b3`, with the ref `refs/tags/t` at `tip`. Without
/// `stored`, no live pack has `b3`.
async fn with_target(
    server: &Server,
    src: &Source,
    name: &str,
    (tip, objects, stored): (&str, &[String], bool),
    change: impl FnOnce(&mut AbsentRecord),
) -> Arc<RepoHandle> {
    let omit = [src.b3.as_str()];
    let handle = store_with(server, src, name, if stored { &[] } else { &omit }).await;
    if !objects.is_empty() {
        let packs = tempfile::tempdir().unwrap();
        let ids: Vec<&str> = objects.iter().map(String::as_str).collect();
        let (_, pack) = pack_files(src, packs.path(), &ids);
        let idx = pack.with_extension("idx");
        let added = handle.add_pack(&pack, &idx, 0, None);
        step("add pack", added).await.unwrap();
        drop(step("sync", handle.sync()).await.unwrap());
    }
    let manifest = handle.manifest();
    let mut record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(&omit)),
        refused: Arc::default(),
        ranges: vec![ContentRange {
            name: "refs/tags/t".into(),
            no_contents: true,
            ..Default::default()
        }],
        paths: Vec::new(),
    };
    change(&mut record);
    let update = AbsentUpdate::new(&manifest, record);
    let txn = ref_update("refs/tags/t", "", tip);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("publish", published).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    handle
}

/// The kinds whose audit does not name exactly `missing`, with what it found.
async fn wrong_audits(
    src: &Source,
    stored: bool,
    missing: &[&str],
    change: impl Fn(&mut AbsentRecord),
) -> Vec<String> {
    let server = start().await;
    let mut wrong = Vec::new();
    for (kind, tip, objects) in targets_of_b3(src) {
        let target = (tip.as_str(), objects.as_slice(), stored);
        let handle = with_target(&server, src, kind, target, &change).await;
        for flags in BOTH_MODES {
            // Without a missing object, a problem is an error of the task.
            let (_, log) = op(&server.state, kind, "fsck", flags).await;
            let found = step("read finding", ops::read_fsck(&handle)).await;
            let found = found.unwrap().unwrap();
            // Without the blob, `git fsck` always refuses a ref that names it directly.
            let direct = kind == "blob" && !stored;
            let clean = found.problems == 0;
            if found.missing != missing || clean != (missing.is_empty() && !direct) {
                let (problems, missing) = (found.problems, found.missing);
                wrong.push(format!("{kind} {flags:?}: {problems} {missing:?} {log:#?}"));
            }
        }
    }
    wrong
}

/// The entry of a ref without contents has no effect on a target that is not a commit, so
/// the record does not excuse a lost blob of this target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_finds_a_lost_target_of_a_ref_without_contents() {
    let src = source();
    let wrong = wrong_audits(&src, true, &[], |_| {}).await;
    assert!(wrong.is_empty(), "stored: {wrong:#?}");
    let wrong = wrong_audits(&src, false, &[&src.b3], |_| {}).await;
    assert!(wrong.is_empty(), "lost: {wrong:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_finds_a_lost_target_of_a_ref_without_a_range() {
    let src = source();
    let wrong = wrong_audits(&src, false, &[&src.b3], |record| record.ranges.clear()).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_excuses_a_refused_content_of_a_target() {
    let src = source();
    let refuse = |record: &mut AbsentRecord| {
        let refusal = Refusal {
            reason: RefusalReason::TooLarge,
            size: 3,
        };
        record.refused = Arc::new([(oid(&src.b3), refusal)].into_iter().collect());
    };
    let wrong = wrong_audits(&src, false, &[], refuse).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A push of a tree can leave out a blob without a permitted path. A ref without contents
/// that leads to a commit needs no blob.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_excuses_a_target_that_does_not_need_the_blob() {
    let src = source();
    let server = start().await;
    let exclude = |record: &mut AbsentRecord| record.paths = vec!["*".into(), "!b.txt".into()];
    let targets = targets_of_b3(&src);
    for (kind, tip, objects) in targets.iter().filter(|t| t.0.ends_with("tree")) {
        let target = (tip.as_str(), objects.as_slice(), false);
        let handle = with_target(&server, &src, kind, target, exclude).await;
        for flags in BOTH_MODES {
            let (found, log) = audit(&server.state, &handle, flags).await;
            assert_eq!(found.problems, 0, "{kind} {flags:?}: {log:#?}");
        }
    }
    let commit = (src.c3.as_str(), &[][..], false);
    for (name, ranged) in [("commit", true), ("commit-without-range", false)] {
        let change = |record: &mut AbsentRecord| {
            if !ranged {
                record.ranges.clear();
            }
        };
        let handle = with_target(&server, &src, name, commit, change).await;
        for flags in BOTH_MODES {
            let (found, log) = audit(&server.state, &handle, flags).await;
            assert_eq!(found.problems, 0, "{name} {flags:?}: {log:#?}");
        }
    }
}

/// The flags of a complete audit and of the audit that the maintenance loop runs.
const BOTH_MODES: [&[&str]; 2] = [&[], &["connectivity"]];

/// Makes a pack with only `ids` in `dir`, and returns its checksum.
fn pack_files(src: &Source, dir: &Path, ids: &[&str]) -> (String, PathBuf) {
    let prefix = dir.join("pack");
    let args = ["pack-objects", "-q", prefix.to_str().unwrap()];
    let checksum = git(src.dir.path(), &args, &(ids.join("\n") + "\n"));
    let pack = dir.join(format!("pack-{checksum}.pack"));
    (checksum, pack)
}

/// Puts a pack with only `ids` into the serving copy, as a push that lost its publish.
async fn leave_pack(handle: &RepoHandle, src: &Source, ids: &[&str]) {
    let packs = tempfile::tempdir().unwrap();
    let (checksum, pack) = pack_files(src, packs.path(), ids);
    let idx = pack.with_extension("idx");
    let installed = handle.local().install_pack(&pack, &idx, &[]);
    step("install pack", installed).await.unwrap();
    for id in ids {
        assert!(handle.local().has_object(&oid(id)), "{id}");
    }
    let manifest = handle.manifest();
    assert!(manifest.packs.iter().all(|p| p.checksum != checksum));
}

/// A second host with its own cache, and its link to the store of `server`.
async fn second_host(server: &Server) -> (tempfile::TempDir, Arc<FaultStore>, Arc<AppState>) {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_owned();
    let link = FaultStore::new(server.store.clone(), "second", 1);
    let state = step("state", AppState::new(Arc::new(cfg), link.clone())).await;
    (cache, link, state.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pack_that_no_manifest_names_hides_no_lost_blob() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let omit = [&old[..], &[src.b3.as_str()]].concat();
    let handle = store_with(&server, &src, "lost-blob", &omit).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    leave_pack(&handle, &src, &[&src.b3]).await;
    for flags in BOTH_MODES {
        let (found, log) = audit(&server.state, &handle, flags).await;
        assert_eq!(found.problems, 2, "{flags:?}: {log:#?}");
        assert_eq!(found.missing, [src.b3.as_str()], "{flags:?}");
        let line = format!("missing blob {}", src.b3);
        assert!(log.iter().any(|l| l.contains(&line)), "{log:#?}");
    }
}

/// `git fsck` cannot see this blob, so only the lookup of the required contents finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pack_that_no_manifest_names_hides_no_blob_without_a_ref() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "lost-range", &[&src.b3]).await;
    permit(&handle, MAIN, &src.c3, &[&src.b3], &[]).await;
    let txn = ref_update(MAIN, &src.c3, &src.c2);
    let moved = handle.publish_push_synced(None, txn, HashMap::new(), None);
    step("move", moved).await.unwrap();
    leave_pack(&handle, &src, &[&src.b3]).await;
    for flags in BOTH_MODES {
        let (found, log) = audit(&server.state, &handle, flags).await;
        assert_eq!(found.problems, 1, "{flags:?}: {log:#?}");
        assert_eq!(found.missing, [src.b3.as_str()], "{flags:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pack_that_no_manifest_names_hides_no_lost_commit_or_tree() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let mut problems = Vec::new();
    // Without the tree, nobody can list the required blobs: one more problem.
    for (name, lost) in [("lost-commit", &src.c2), ("lost-tree", &src.subtree)] {
        let omit = [&old[..], &[lost.as_str()]].concat();
        let handle = store_with(&server, &src, name, &omit).await;
        permit(&handle, MAIN, &src.c3, &old, &[]).await;
        leave_pack(&handle, &src, &[lost]).await;
        for flags in BOTH_MODES {
            let (found, _) = audit(&server.state, &handle, flags).await;
            problems.push((found.problems, found.missing == [lost.as_str()]));
        }
    }
    assert_eq!(problems, [(2, true), (2, true), (3, true), (3, true)]);
}

/// `git fsck` can run for hours. A record that lands before the report does not change it,
/// also if the record permits the blob that the report names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_describes_one_state() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "one-state", &old).await;
    permit(&handle, MAIN, &src.c3, &old[..2], &[]).await;
    let (_cache, link, second) = second_host(&server).await;

    let gate = link.gate_next("put", keys::FSCK);
    let task = begin(&second, "one-state", "fsck", &[]).await;
    step("write of the report", gate.entered()).await;
    permit(&handle, "refs/heads/next", &src.c3, &old, &[]).await;
    gate.release();
    let (value, log) = finish(&task).await;
    assert_eq!(value.unwrap()["problems"], 2, "{log:#?}");
    let found = step("read finding", ops::read_fsck(&handle)).await;
    let found = found.unwrap().unwrap();
    assert_eq!(found.missing, [src.old1.as_str()]);
    let record = handle.manifest().absent_blobs.clone().unwrap();
    assert!(found.seq < record.seq, "{} {}", found.seq, record.seq);

    let (found, log) = audit(&second, &handle, &[]).await;
    assert_eq!(found.problems, 0, "{log:#?}");
    assert_eq!(found.seq, handle.manifest().head_seq);
}

/// A push on another host lands between the sync of the audit and its view.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_gets_the_packs_of_a_newer_manifest() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "newer", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let (_cache, link, second) = second_host(&server).await;
    // The start of the op opens the repository, so open it before the first gate.
    let copy = step("open", second.registry.open(handle.id())).await;
    drop(step("sync", copy.unwrap().sync()).await.unwrap());

    let first = link.gate_next("get", keys::MANIFEST);
    let task = begin(&second, "newer", "fsck", &[]).await;
    step("read of the sync", first.entered()).await;
    let view = link.gate_next("get", keys::MANIFEST);
    first.release();
    step("read of the view", view.entered()).await;
    publish_commit(&handle, &src, "refs/heads/next", &src.c4).await;
    view.release();
    let (value, log) = finish(&task).await;
    let value = value.unwrap();
    assert_eq!(value["problems"], 0, "{log:#?}");
    assert_eq!(value["seq"], handle.manifest().head_seq);
}

/// A push on another host lands between the sync of the audit and its view, and it brings
/// a new permitted blob. The record of the sync does not name this blob.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_gets_the_record_of_the_manifest_with_its_packs() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "record", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let (_cache, link, second) = second_host(&server).await;
    // The start of the op opens the repository, so open it before the first gate.
    let copy = step("open", second.registry.open(handle.id())).await;
    drop(step("sync", copy.unwrap().sync()).await.unwrap());

    let first = link.gate_next("get", keys::MANIFEST);
    let task = begin(&second, "record", "fsck", &[]).await;
    step("read of the sync", first.entered()).await;
    let view = link.gate_next("get", keys::MANIFEST);
    first.release();
    step("read of the view", view.entered()).await;
    let before = handle.manifest().absent_blobs.clone().unwrap();
    let side = format!("{}:side.txt", src.s1);
    let side = git(src.dir.path(), &["rev-parse", &side], "");
    let txn = ref_update("refs/heads/next", "", &src.s1);
    publish_without(&handle, &src, txn, &[&side]).await;
    assert_ne!(handle.manifest().absent_blobs.clone().unwrap(), before);
    view.release();
    let (value, log) = finish(&task).await;
    let value = value.unwrap();
    assert_eq!(value["problems"], 0, "{log:#?}");
    assert_eq!(value["seq"], handle.manifest().head_seq);
    let permitted = "4 permitted absent blob(s)";
    assert!(log.iter().any(|l| l == permitted), "{log:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_reads_a_repository_with_sha256() {
    let src = source_in("sha256");
    let sha256 = |c: &mut Config| c.git.object_format = walgit_config::ObjectFormat::Sha256;
    let server = front_with(sha256).await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    for (name, lost) in [("whole", None), ("lost", Some(src.b3.as_str()))] {
        let omit: Vec<&str> = old.into_iter().chain(lost).collect();
        let handle = store_with(&server, &src, name, &omit).await;
        assert_eq!(handle.manifest().object_format, "sha256");
        permit(&handle, MAIN, &src.c3, &old, &[]).await;
        for flags in BOTH_MODES {
            let (found, log) = audit(&server.state, &handle, flags).await;
            let missing: Vec<&str> = lost.into_iter().collect();
            assert_eq!(found.missing, missing, "{name} {flags:?}: {log:#?}");
            // The lost blob has a line for its link and a line for itself.
            let problems = 2 * missing.len() as u64;
            assert_eq!(found.problems, problems, "{name} {flags:?}: {log:#?}");
            let permitted = "3 permitted absent blob(s)";
            assert!(log.iter().any(|l| l == permitted), "{name}: {log:#?}");
        }
    }
}

/// `git fsck` checks the target of `HEAD`, so the audit must read the published one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_finds_a_head_that_names_no_branch() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "head", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    point(&handle, "refs/tags/v1", &src.c3).await;
    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.problems, 0, "{log:#?}");

    let head = RefUpdate {
        name: "HEAD".into(),
        new_symbolic_target: "refs/tags/v1".into(),
        ..Default::default()
    };
    let txn = RefTransaction {
        updates: vec![head],
        ..Default::default()
    };
    let published = handle.publish_push_synced(None, txn, HashMap::new(), None);
    let published = step("publish HEAD", published).await.unwrap();
    assert!(published.per_ref.iter().all(|(_, r)| r.is_ok()));
    for flags in BOTH_MODES {
        let (value, log) = op(&server.state, "head", "fsck", flags).await;
        // No object is missing, so the problem is a failure of the task.
        assert!(value.is_err(), "{flags:?}: {log:#?}");
        let found = step("read finding", ops::read_fsck(&handle)).await;
        let found = found.unwrap().unwrap();
        assert!(found.problems > 0, "{flags:?}: {log:#?}");
        assert!(found.missing.is_empty(), "{flags:?}: {log:#?}");
        // The text of this error depends on the version of Git.
        let named = |l: &String| l.contains("HEAD") && l.contains("refs/tags/v1");
        assert!(log.iter().any(named), "{flags:?}: {log:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_absent_derived_history_pack_is_no_problem() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "history", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let base = handle.manifest().packs[0].checksum.clone();
    let id = oid(&base);
    let history = handle.local().write_history_pack(&id);
    let history = step("write history pack", history).await.unwrap();
    let pack = handle.local().pack_path(&history.checksum);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 2, Some(base));
    step("add history pack", added).await.unwrap();

    let (_cache, link, second) = second_host(&server).await;
    let gate = link.gate_next("get", &history.checksum.to_string());
    let copy = step("open", second.registry.open(handle.id())).await;
    let copy = copy.unwrap();
    drop(step("sync", copy.sync()).await.unwrap());
    step("download", gate.entered()).await;
    for flags in BOTH_MODES {
        let (found, log) = audit(&second, &handle, flags).await;
        assert_eq!(found.problems, 0, "{flags:?}: {log:#?}");
        let note = "0 blob(s) of the absent-blob record are present in live packs";
        assert!(log.iter().any(|l| l == note), "{log:#?}");
    }
    assert!(!copy.local().pack_path(&history.checksum).exists());
    gate.release();
}

/// `git fsck --connectivity-only` accepts an entry for a file that names a tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_required_entry_that_names_a_tree_is_a_problem() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "wrong-kind", &old).await;
    let line = format!("100644 blob {}\tonly-here.txt\n", src.a3);
    let named = git(src.dir.path(), &["mktree"], &line);
    let packs = tempfile::tempdir().unwrap();
    let raw = packs.path().join("tree");
    let entry = [b"100644 a.txt\0".as_slice(), oid(&named).as_slice()].concat();
    std::fs::write(&raw, entry).unwrap();
    let args = ["hash-object", "-w", "-t", "tree", "--literally"];
    let args = [&args[..], &[raw.to_str().unwrap()]].concat();
    let tree = git(src.dir.path(), &args, "");
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let (_, pack) = pack_files(&src, packs.path(), &[&tip, &tree, &named]);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 0, None);
    step("add pack", added).await.unwrap();
    permit(&handle, MAIN, &tip, &old, &[]).await;

    for flags in BOTH_MODES {
        let (value, log) = op(&server.state, "wrong-kind", "fsck", flags).await;
        // No object is missing, so the problem is a failure of the task.
        assert!(value.is_err(), "{flags:?}: {log:#?}");
        let found = step("read finding", ops::read_fsck(&handle)).await;
        let found = found.unwrap().unwrap();
        assert!(found.missing.is_empty(), "{flags:?}: {log:#?}");
        let more = flags.is_empty();
        assert_eq!(found.problems > 1, more, "{flags:?}: {log:#?}");
        let text = format!("object {named} is not a blob");
        assert!(log.iter().any(|l| l.contains(&text)), "{log:#?}");
    }
}

/// A commit on `parent` with `a3` and this `.gitmodules`. Returns the IDs of the file, the
/// commit and the tree. A pack in this sequence makes Git check the file after its trees.
fn commit_modules(src: &Source, parent: &str, text: &[u8]) -> [String; 3] {
    let dir = tempfile::tempdir().unwrap();
    let raw = dir.path().join("modules");
    std::fs::write(&raw, text).unwrap();
    let args = ["hash-object", "-w", "--no-filters", raw.to_str().unwrap()];
    let file = git(src.dir.path(), &args, "");
    let entries = format!(
        "100644 blob {file}\t.gitmodules\n100644 blob {}\ta.txt\n",
        src.a3
    );
    let tree = git(src.dir.path(), &["mktree"], &entries);
    let commit = commit_tree(src, &tree, Some(parent));
    [file, commit, tree]
}

/// Git writes the line of the absent file first, and that line excuses the exit code. The
/// sequence comes from the IDs, so a change of a text can hide the defect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_name_that_is_not_utf8_is_a_problem() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "wrong-byte", &[]).await;
    let [absent, first, first_tree] = commit_modules(&src, &src.c3, b"# absent\n");
    let refused = b"[submodule \"../caf\xe9\"]\n\tpath = caf\n";
    let [file, tip, tree] = commit_modules(&src, &first, refused);
    let packs = tempfile::tempdir().unwrap();
    let ids = [&*file, &first, &first_tree, &tip, &tree];
    let (_, pack) = pack_files(&src, packs.path(), &ids);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 0, None);
    step("add pack", added).await.unwrap();
    permit(&handle, MAIN, &tip, &[&absent], &[]).await;

    let (value, log) = op(&server.state, "wrong-byte", "fsck", &[]).await;
    // No object is missing, so the problem is a failure of the task.
    assert!(value.is_err(), "{value:?} {log:#?}");
    let found = step("read finding", ops::read_fsck(&handle)).await;
    let found = found.unwrap().unwrap();
    assert!(found.missing.is_empty(), "{log:#?}");
    assert_eq!(found.problems, 1, "{log:#?}");
    let named = |l: &String| l.contains("gitmodulesName") && l.contains("../caf\u{fffd}");
    assert!(log.iter().any(named), "{log:#?}");
}

/// Only an audit that reads the content of the files finds this name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_suggested_audit_shows_a_problem_without_a_missing_object() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "suggested", &[]).await;
    let refused = b"[submodule \"../x\"]\n\tpath = x\n";
    let [file, tip, tree] = commit_modules(&src, &src.c3, refused);
    let packs = tempfile::tempdir().unwrap();
    let (_, pack) = pack_files(&src, packs.path(), &[&file, &tip, &tree]);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 0, None);
    step("add pack", added).await.unwrap();
    point(&handle, MAIN, &tip).await;
    let (value, log) = op(&server.state, "suggested", "fsck", &[]).await;
    assert!(value.is_err(), "{value:?} {log:#?}");

    let page = server.get_text("/o/suggested/api/overview", &[]);
    let page = step("read overview", page).await.unwrap();
    let page: Value = serde_json::from_str(&page).unwrap();
    let mut found = page["health"]["suggestions"].as_array().unwrap().clone();
    found.retain(|s| s["op"] == "fsck" || s["op"] == "repair");
    assert_eq!(found.len(), 1, "{found:?}");
    let name = found[0]["op"].as_str().unwrap();
    let params = found[0]["params"].as_str();
    let flags: Vec<_> = params.iter().filter_map(|p| p.strip_suffix("=1")).collect();
    let (_, log) = op(&server.state, "suggested", name, &flags).await;
    let named = |l: &String| l.contains("gitmodulesName") && l.contains("../x");
    assert!(log.iter().any(named), "{name} {flags:?}: {log:#?}");
}

/// The names give more text than a pipe holds, and Git reports an absent object last. A
/// closed pipe would stop Git before that line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_wrong_names_hide_no_absent_blob() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "many-bytes", &[&src.a1]).await;
    let mut refused = Vec::new();
    for n in 0..1000 {
        refused.extend_from_slice(b"[submodule \"../caf\xe9");
        refused.extend_from_slice(format!("{n}\"]\n\tpath = caf\n").as_bytes());
    }
    let [file, tip, tree] = commit_modules(&src, &src.c3, &refused);
    let packs = tempfile::tempdir().unwrap();
    let (_, pack) = pack_files(&src, packs.path(), &[&file, &tip, &tree]);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 0, None);
    step("add pack", added).await.unwrap();
    point(&handle, MAIN, &tip).await;

    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, [src.a1.as_str()], "{log:#?}");
    // One line for each name, one for the absent blob and one for its link.
    assert_eq!(found.problems, 1002, "{log:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_finds_a_damaged_reverse_index_of_a_live_pack() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "damaged-rev", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let pack = oid(&handle.manifest().packs[0].checksum);
    let rev = handle.local().write_rev_index(&pack);
    let rev = step("write reverse index", rev).await.unwrap();
    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.problems, 0, "{log:#?}");

    let mut bytes = std::fs::read(&rev).unwrap();
    // The first entry comes after a header of 12 bytes.
    bytes[12] ^= 1;
    std::fs::remove_file(&rev).unwrap();
    std::fs::write(&rev, bytes).unwrap();
    for flags in BOTH_MODES {
        let (value, log) = op(&server.state, "damaged-rev", "fsck", flags).await;
        assert!(value.is_err(), "{flags:?}: {log:#?}");
        let found = step("read finding", ops::read_fsck(&handle)).await;
        assert!(found.unwrap().unwrap().problems > 0, "{flags:?}: {log:#?}");
        assert!(log.iter().any(|l| l.contains("rev-index")), "{log:#?}");
    }
}

/// The names in the parent of the private directories of the audits.
fn audit_files(cfg: &Config) -> Vec<String> {
    let entries = std::fs::read_dir(walgit_server::audit_view::audit_dir(cfg)).unwrap();
    let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
    names.collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_deletes_the_audit_directories_of_a_crashed_process() {
    let server = front_with(|cfg| {
        let old = walgit_server::audit_view::audit_dir(cfg).join("audit-old");
        std::fs::create_dir_all(&old).unwrap();
        std::fs::write(old.join("pack"), "old").unwrap();
    })
    .await;
    let cfg = &server.state.cfg;
    assert_eq!(audit_files(cfg), [".lock"]);

    // The end of an audit deletes its own directory.
    let src = source();
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "crashed", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.problems, 0, "{log:#?}");
    let deleted = wait_until("delete", || audit_files(cfg) == [".lock"]);
    deleted.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_needs_few_requests_to_the_store() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "requests", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let (_cache, link, second) = second_host(&server).await;
    // The first audit downloads the packs and the record.
    audit(&second, &handle, &[]).await;
    // The sync, the manifest of the view and the report. A full audit also reads the records
    // of the packs, and it writes them with a conditional read and a CAS.
    for (params, requests) in [(&["connectivity"][..], 3), (&[], 6)] {
        let before = link.stats().ops.load(Ordering::Relaxed);
        let (found, log) = audit(&second, &handle, params).await;
        let used = link.stats().ops.load(Ordering::Relaxed) - before;
        assert_eq!(found.problems, 0, "{log:#?}");
        assert_eq!(used, requests, "{params:?}");
    }
}

/// The first record of a repository applies to the audit that already runs, because
/// `git fsck` then reports the permitted blobs. A later record applies to the next audit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_can_come_during_git_fsck_of_an_audit() {
    let path = std::env::var("PATH").unwrap();
    let tools = PathBuf::from(path.split(':').next().unwrap());
    if !tools.join("holds-fsck").exists() {
        let tools = tempfile::tempdir().unwrap();
        let dir = tools.path().display();
        std::fs::write(tools.path().join("holds-fsck"), "").unwrap();
        // It ends also if the test fails before it writes `go`.
        let text = format!(
            "PATH=\"${{PATH#*:}}\"\ncase \" $* \" in *\" fsck \"*)\n  : > '{dir}/started'\n  n=0\n  \
             while [ ! -e '{dir}/go' ] && [ $n -lt 600 ]; do sleep 0.1; n=$((n+1)); done;;\nesac\n\
             exec git \"$@\""
        );
        script(&tools.path().join("git"), &text);
        let test = "a_record_can_come_during_git_fsck_of_an_audit";
        run_in_own_process(test, "PATH", &format!("{dir}:{path}"));
        return;
    }
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    for name in ["first", "later"] {
        let handle = store_with(&server, &src, name, &old).await;
        if name == "first" {
            point(&handle, MAIN, &src.c3).await;
        } else {
            permit(&handle, MAIN, &src.c3, &old[..2], &[]).await;
        }
        let before = handle.manifest().head_seq;
        let task = begin(&server.state, name, "fsck", &[]).await;
        wait_until("git fsck", || tools.join("started").exists()).await;
        permit(&handle, "refs/heads/next", &src.c3, &old, &[]).await;
        std::fs::write(tools.join("go"), "").unwrap();
        let (value, log) = finish(&task).await;
        let value = value.unwrap();
        // The blob `old1` has a line of `git fsck`, and the range of `c3` needs it.
        let problems = if name == "first" { 0 } else { 2 };
        assert_eq!(value["problems"], problems, "{name}: {log:#?}");
        assert_eq!(value["seq"], before, "{name}");
        for file in ["started", "go"] {
            std::fs::remove_file(tools.join(file)).unwrap();
        }
    }
}

/// In its own process, because a `git` script comes first in its `PATH`. For `fsck`, the script
/// runs the text of a file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_that_git_does_not_finish_is_not_clean() {
    let path = std::env::var("PATH").unwrap();
    let stop = PathBuf::from(path.split(':').next().unwrap()).join("stop-fsck");
    if !stop.exists() {
        let tools = tempfile::tempdir().unwrap();
        let dir = tools.path().display();
        std::fs::write(tools.path().join("stop-fsck"), ":").unwrap();
        let text = format!(
            "PATH=\"${{PATH#*:}}\"\ncase \" $* \" in *\" fsck \"*) . '{dir}/stop-fsck';; esac\n\
             exec git \"$@\""
        );
        script(&tools.path().join("git"), &text);
        let test = "an_audit_that_git_does_not_finish_is_not_clean";
        run_in_own_process(test, "PATH", &format!("{dir}:{path}"));
        return;
    }
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "unfinished", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let code = "the lines of git fsck do not explain its exit code 16";
    for (text, cause) in [
        ("kill -KILL $$", Some("a signal stopped git fsck")),
        ("exit 16", Some(code)),
        // The real `git fsck` runs, and the repository is clean.
        (":", None),
    ] {
        std::fs::write(&stop, text).unwrap();
        for flags in BOTH_MODES {
            let (value, log) = op(&server.state, "unfinished", "fsck", flags).await;
            let problems = u64::from(cause.is_some());
            if let Some(cause) = cause {
                let error = value.unwrap_err();
                assert!(error.contains("found 1 problem(s) (0 missing"), "{error}");
                assert!(log.iter().any(|l| l == cause), "{text}: {log:#?}");
            } else {
                assert_eq!(value.unwrap()["ok"], true, "{log:#?}");
            }
            let found = step("read finding", ops::read_fsck(&handle)).await;
            let found = found.unwrap().unwrap();
            assert_eq!(
                (found.problems, found.missing_total),
                (problems, 0),
                "{text}"
            );

            let page = server.get_text("/o/unfinished/api/overview", &[]);
            let page = step("read overview", page).await.unwrap();
            let page: Value = serde_json::from_str(&page).unwrap();
            let health = &page["health"];
            let deep = health["deep"].as_str().unwrap();
            assert_eq!(deep.starts_with("clean"), cause.is_none(), "{text}: {deep}");
            assert_eq!(
                health["status"] == "error",
                cause.is_some(),
                "{text}: {health}"
            );
            let gauges = fsck_gauges(&server, "unfinished").await;
            assert_eq!(gauges, [Some(0), Some(problems)], "{text}");
        }
    }
}

/// A server for the route. It can contact the servers of the tests.
async fn front_with(tweak: impl FnOnce(&mut Config)) -> Server {
    Logs::get();
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.packs.frozen_coverage_target = 0.0;
        c.content_fetch.private_hosts = vec!["127.0.0.1".into(), "localhost".into()];
        tweak(c);
    });
    step("start front", started).await.unwrap()
}

/// A server with all commits of the source, and the URL of its repository. The name is of
/// one test: all tests share the log, and a later server can get the port of this one.
async fn remote_with(src: &Source, tweak: impl FnOnce(&mut Config)) -> (Server, String) {
    let started = Server::start_with_tweak(|c| {
        c.git.allow_any_sha1_in_want = true;
        tweak(c);
    });
    let server = step("start remote", started).await.unwrap();
    let name = format!("src-{}", uuid::Uuid::new_v4().simple());
    step("put remote", server.put_repo("up", &name))
        .await
        .unwrap();
    let url = server.repo_url("up", &name);
    let specs = [
        format!("{}:refs/keep/all", src.c5),
        format!("{}:refs/heads/side", src.s1),
        format!("{}:refs/heads/rewrite", src.r1),
    ];
    let mut args = vec!["push", "-q", &url];
    args.extend(specs.iter().map(String::as_str));
    git(src.dir.path(), &args, "");
    (server, url)
}

/// Accepts each connection, reads it and never answers.
async fn silent_remote() -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/r.git", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let opened = connections.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            opened.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buffer = [0; 1024];
                while matches!(stream.read(&mut buffer).await, Ok(n) if n > 0) {}
            });
        }
    });
    (url, connections)
}

fn entry(name: &str, sha: &str, expected_old: &str, content_from: &str) -> Value {
    json!({"name": name, "sha": sha, "expected_old": expected_old, "content_from": content_from})
}

fn request(remote: &str, refs: &[Value]) -> Value {
    json!({"remote": remote, "refs": refs})
}

async fn send(server: &Server, name: &str, body: impl Into<reqwest::Body>) -> reqwest::Response {
    send_to(&server.base_url, name, body).await
}

async fn send_to(base: &str, name: &str, body: impl Into<reqwest::Body>) -> reqwest::Response {
    let url = format!("{base}/o/{name}/api/content-fetch");
    let sent = reqwest::Client::new().post(url).body(body).send();
    step("send fetch", sent).await.unwrap()
}

/// The value of the task, or the status and the text of the error.
async fn fetch(server: &Server, name: &str, body: &Value) -> Result<Value, (u64, String)> {
    fetch_at(&server.base_url, name, body).await
}

async fn fetch_at(base: &str, name: &str, body: &Value) -> Result<Value, (u64, String)> {
    outcome(send_to(base, name, body.to_string()).await).await
}

async fn outcome(answer: reqwest::Response) -> Result<Value, (u64, String)> {
    let status = answer.status();
    // A fetch can make ten attempts with pauses. On a busy host they need about 30 s.
    let limit = Duration::from_mins(2);
    let text = step_within(limit, "read fetch", answer.text()).await;
    let text = text.unwrap();
    if !status.is_success() {
        return Err((status.as_u16().into(), text));
    }
    let last = text.trim_end().rsplit("\n\n").next().unwrap();
    let (event, data) = last.split_once("\ndata: ").unwrap();
    let data: Value = serde_json::from_str(data).unwrap();
    if event == "event: result" {
        return Ok(data["value"].clone());
    }
    assert_eq!(event, "event: error", "{text}");
    let message = data["message"].as_str().unwrap().to_owned();
    Err((data["status"].as_u64().unwrap(), message))
}

/// All tasks of the route for the repository, also those that run.
fn fetch_tasks(server: &Server, name: &str) -> Vec<TaskRecord> {
    let tasks = server.state.registry.tasks().recent(&format!("o/{name}"));
    let fetches = tasks.into_iter().filter(|t| t.kind == "content-fetch");
    fetches.collect()
}

/// The front has the repository, and `main` does not exist there.
async fn empty_front(tweak: impl FnOnce(&mut Config)) -> (Server, Arc<RepoHandle>) {
    let server = front_with(tweak).await;
    step("put repo", server.put_repo("o", "r")).await.unwrap();
    let handle = open(&server, "r").await;
    (server, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_request_starts_no_task_and_contacts_no_host() {
    let src = source();
    let (server, handle) = empty_front(|_| {}).await;
    let (url, connections) = silent_remote().await;
    let before = manifest_bytes(&handle).await;
    let good = entry(MAIN, &src.c3, "", &src.c3);
    let with = |key: &str, value: Value| {
        let mut changed = good.clone();
        changed[key] = value;
        request(&url, &[changed])
    };
    let body = |key: &str, value: Value| {
        let mut changed = request(&url, std::slice::from_ref(&good));
        changed[key] = value;
        changed
    };
    let many = |count: usize, last: &str| {
        let mut refs: Vec<Value> = (1..count)
            .map(|n| entry(&format!("refs/heads/b{n}"), &src.c3, "", &src.c3))
            .collect();
        refs.push(entry(last, &src.c3, "", &src.c3));
        request(&url, &refs)
    };
    let zero = "0".repeat(40);
    let long = "a".repeat(64);
    let other = entry("refs/heads/x", &src.c3, "", &src.c3);
    let twice = request(&url, &[good.clone(), other, good.clone()]);
    let second = entry("refs/heads/x", &src.c3, "", &long);
    let second = request(&url, &[good.clone(), second]);
    let cases = [
        (
            "an unknown field",
            body("extra", json!(1)),
            "not valid at line",
        ),
        (
            "an unknown field of a ref",
            with("extra", json!(1)),
            "not valid at line",
        ),
        (
            "an unknown rewrite",
            with("rewrite", json!("force")),
            "not valid at line",
        ),
        (
            "an unknown limit",
            body("limits", json!({"n": 1})),
            "not valid at line",
        ),
        ("no ref", request(&url, &[]), "1 to 1000"),
        ("1001 refs", many(1001, "refs/heads/z"), "1 to 1000"),
        // The last of 1000 refs is examined, so 1000 refs are permitted.
        (
            "1000 refs",
            many(1000, "HEAD"),
            "ref 1000: the name is not valid",
        ),
        (
            "a name two times",
            twice,
            "ref 3: the name occurs two times",
        ),
        (
            "HEAD",
            with("name", json!("HEAD")),
            "ref 1: the name is not valid",
        ),
        (
            "a wrong name",
            with("name", json!("refs/heads/a..b")),
            "the name is not valid",
        ),
        (
            "a staging ref",
            with("name", json!("refs/staging/heads/x")),
            "the name is reserved",
        ),
        (
            "a short sha",
            with("sha", json!(src.c3.get(..39))),
            "sha is not an object ID",
        ),
        (
            "a zero sha",
            with("sha", json!(zero)),
            "sha is not an object ID",
        ),
        (
            "a zero start",
            with("content_from", json!(zero)),
            "content_from is not an object ID",
        ),
        (
            "a zero old value",
            with("expected_old", json!(zero)),
            "expected_old is not an object ID",
        ),
        (
            "a long sha",
            with("sha", json!(long)),
            "another object format",
        ),
        (
            "a long start",
            with("content_from", json!(long)),
            "another object format",
        ),
        (
            "a long old value",
            with("expected_old", json!(long)),
            "another object format",
        ),
        ("a long start in ref 2", second, "another object format"),
        (
            "no byte",
            body("limits", json!({"max_bytes": 0})),
            "greater than 0",
        ),
        (
            "no time",
            body("limits", json!({"timeout_seconds": 0})),
            "greater than 0",
        ),
        (
            "a wrong pattern",
            body("paths", json!(["a", "!"])),
            "path pattern 2",
        ),
        (
            "a wrong URL",
            body("remote", json!("http://127.0.0.1/r?q=1")),
            "query",
        ),
    ];
    for (name, body, reason) in cases {
        let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
        assert_eq!(status, 400, "{name}: {text}");
        assert!(text.starts_with("invalid_request: "), "{name}: {text}");
        assert!(text.contains(reason), "{name}: {text}");
    }
    let refused = fetch(&server, "r", &body("remote", json!("file:///r"))).await;
    let (status, text) = refused.unwrap_err();
    assert_eq!(status, 422, "{text}");
    assert!(text.starts_with("remote_refused: "), "{text}");

    // The error does not repeat a value of the body.
    let secret = body("credential", json!({"kind": "secret-text"}));
    let (_, text) = fetch(&server, "r", &secret).await.unwrap_err();
    assert!(
        text.contains("not valid at line") && !text.contains("secret-text"),
        "{text}"
    );

    let answer = send(&server, "r", "{\n\"remote\": x}").await;
    let text = "invalid_request: the body is not valid at line 2 column 11";
    assert_eq!(outcome(answer).await, Err((400, text.to_owned())));

    // 1 MiB is permitted: the server reads the body and finds that it is not JSON.
    for (size, expected) in [(1_048_576, 400), (1_048_577, 413)] {
        let answer = send(&server, "r", "x".repeat(size)).await;
        assert_eq!(answer.status().as_u16(), expected, "{size} bytes");
    }
    let valid = request(&url, std::slice::from_ref(&good));
    assert_eq!(fetch(&server, "absent", &valid).await.unwrap_err().0, 404);

    assert_eq!(fetch_tasks(&server, "r").len(), 0);
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_without_the_write_permission_starts_no_fetch() {
    let src = source();
    let (server, handle) = empty_front(|_| {}).await;
    let token = |name: &str, write: bool| StaticToken {
        principal: name.into(),
        token: format!("{name}-token"),
        token_env: None,
        write,
        admin: false,
    };
    let sibling = server.start_sibling_with(|c| {
        c.server.auth.mode = AuthMode::Token;
        c.server.auth.tokens = vec![token("reader", false), token("writer", true)];
        c.content_fetch.private_hosts = vec!["127.0.0.1".into()];
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let (url, connections) = silent_remote().await;
    let before = manifest_bytes(&handle).await;
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    let route = format!("{}/o/r/api/content-fetch", sibling.base_url);
    let call = |token: Option<&str>, body: String| {
        let mut call = reqwest::Client::new().post(&route).body(body);
        if let Some(token) = token {
            call = call.bearer_auth(token);
        }
        step("send with token", call.send())
    };
    let status = |answer: reqwest::Result<reqwest::Response>| answer.unwrap().status().as_u16();
    assert_eq!(status(call(Some("wrong"), body.to_string()).await), 401);
    // `anonymous_read` makes a caller without a token a reader.
    assert_eq!(status(call(None, body.to_string()).await), 403);
    assert_eq!(
        status(call(Some("reader-token"), body.to_string()).await),
        403
    );
    // The permission comes before the body, so a reader learns nothing about the body.
    assert_eq!(status(call(Some("reader-token"), String::new()).await), 403);
    assert_eq!(status(call(Some("writer-token"), String::new()).await), 400);
    assert_eq!(fetch_tasks(&sibling, "r").len(), 0);
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

/// The ID in the first event of a stream that does not end.
async fn task_id(answer: &mut reqwest::Response) -> String {
    assert_eq!(answer.status().as_u16(), 200);
    let first = step("first event", answer.chunk()).await.unwrap().unwrap();
    let text = String::from_utf8(first.to_vec()).unwrap();
    let data = text.strip_prefix("event: task\ndata: ").unwrap();
    let record: Value = serde_json::from_str(data.split("\n\n").next().unwrap()).unwrap();
    record["id"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_equal_request_joins_the_running_fetch() {
    let src = source();
    let (server, _handle) = empty_front(|_| {}).await;
    let (url, _) = silent_remote().await;
    let (other_url, _) = silent_remote().await;
    let (main, side) = (
        entry(MAIN, &src.c3, "", &src.c3),
        entry("refs/heads/side", &src.s1, "", &src.s1),
    );
    let mut body = request(&url, &[main, side]);
    body["refs"][1]["rewrite"] = json!("stage");
    body["paths"] = json!(["*"]);
    body["limits"] = json!({"max_bytes": 1000, "timeout_seconds": 60});
    let with_token = |token: &str| {
        let mut body = body.clone();
        body["credential"] = json!({"kind": "https_token", "username": "u", "token": token});
        body.to_string()
    };
    let mut first = send(&server, "r", with_token("one")).await;
    let id = task_id(&mut first).await;
    let mut second = send(&server, "r", with_token("two")).await;
    assert_eq!(task_id(&mut second).await, id);

    // Each field counts, also in the second ref.
    let changes = [
        ("/remote", json!(other_url)),
        ("/refs/0/sha", json!(src.c4)),
        ("/refs/1/name", json!("refs/heads/other")),
        ("/refs/1/sha", json!(src.c1)),
        ("/refs/1/expected_old", json!(src.c1)),
        ("/refs/1/content_from", json!(src.c1)),
        ("/refs/1/rewrite", json!("accept")),
        ("/paths", json!(["*", "!b.txt"])),
        ("/paths", Value::Null),
        ("/limits/max_bytes", json!(999)),
        ("/limits/timeout_seconds", json!(59)),
    ];
    for (field, value) in changes {
        let mut changed = body.clone();
        *changed.pointer_mut(field).unwrap() = value;
        let (status, text) = fetch(&server, "r", &changed).await.unwrap_err();
        assert_eq!(status, 409, "{field}: {text}");
        assert!(text.starts_with("fetch_running: "), "{field}: {text}");
    }
    let mut less = body.clone();
    less["refs"].as_array_mut().unwrap().pop();
    assert_eq!(fetch(&server, "r", &less).await.unwrap_err().0, 409);
    let tasks = fetch_tasks(&server, "r");
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!((tasks[0].id.as_str(), tasks[0].ok), (id.as_str(), None));
    let mut params = tasks[0].params.clone();
    assert_eq!(params.remove("request").unwrap().len(), 64);
    let public = [("remote", url.as_str()), ("refs", "2")];
    let public = public.map(|(key, value)| (key.to_owned(), value.to_owned()));
    assert_eq!(params, HashMap::from(public));
}

type Tweak = Box<dyn FnOnce(&mut Config)>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_does_not_write_the_repository_starts_no_fetch() {
    let src = source();
    let server = start().await;
    store_with(&server, &src, "r", &[]).await;
    let (url, connections) = silent_remote().await;
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    let maintain = vec![walgit_config::Role::Serve, walgit_config::Role::Maintain];
    let tweaks: [(&str, Tweak); 3] = [
        (
            "not served",
            Box::new(|c| c.placement.serve_exclude = vec!["o/r".into()]),
        ),
        (
            "not maintained",
            Box::new(|c| {
                c.server.roles = maintain;
                c.placement.maintain_exclude = vec!["o/r".into()];
            }),
        ),
        (
            "too large",
            Box::new(|c| c.cache.max_bytes = walgit_config::ByteSize::b(1)),
        ),
    ];
    for (name, tweak) in tweaks {
        let sibling = step("start sibling", server.start_sibling_with(tweak)).await;
        let sibling = sibling.unwrap();
        let answer = send(&sibling, "r", body.to_string()).await;
        assert_eq!(answer.status().as_u16(), 503, "{name}");
        assert_eq!(answer.headers()["retry-after"], "15", "{name}");
        let text = step("read", answer.text()).await.unwrap();
        assert!(text.starts_with("wrong_host: "), "{name}: {text}");
        assert_eq!(fetch_tasks(&sibling, "r").len(), 0, "{name}");
    }
    assert_eq!(connections.load(Ordering::SeqCst), 0);

    // Without the role, the list of the maintained repositories does not apply.
    let sibling = server.start_sibling_with(|c| {
        c.server.roles = vec![walgit_config::Role::Serve];
        c.placement.maintain_exclude = vec!["o/r".into()];
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let body = json!({
        "remote": "https://127.0.0.1/r.git",
        "refs": [entry("refs/heads/new", &src.c3, "", &src.c3)],
    });
    let (status, text) = fetch(&sibling, "r", &body).await.unwrap_err();
    assert_eq!(status, 422, "{text}");
}

/// The names of the record in the sequence of their IDs, its ranges and its paths.
#[derive(Debug, PartialEq, Clone, Default)]
struct Saved {
    absent: Vec<String>,
    /// Name, `content_from`, `fetched` and `remote`, sorted.
    ranges: Vec<[String; 4]>,
    paths: Vec<String>,
}

async fn record(handle: &RepoHandle) -> Saved {
    drop(step("sync", handle.sync()).await.unwrap());
    let loaded = step("load record", handle.load_absent(&handle.manifest())).await;
    let Some(record) = loaded.unwrap() else {
        return Saved::default();
    };
    let range = |r: &ContentRange| {
        let ContentRange {
            name,
            content_from,
            fetched,
            remote,
            ..
        } = r.clone();
        [name, content_from, fetched, remote]
    };
    let mut ranges: Vec<_> = record.ranges.iter().map(range).collect();
    ranges.sort_unstable();
    Saved {
        absent: record
            .blobs
            .as_slice()
            .iter()
            .map(ToString::to_string)
            .collect(),
        ranges,
        paths: record.paths.clone(),
    }
}

fn sorted(ids: &[&str]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    ids.sort_unstable();
    ids
}

/// The lines of [`objects`] for all objects that `tips` reach, without `absent`.
fn reachable(src: &Source, tips: &[&str], absent: &[&str]) -> Vec<String> {
    let mut args = vec!["rev-list", "--objects", "--no-object-names"];
    args.extend(tips);
    let listed = git(src.dir.path(), &args, "") + "\n";
    let format = "--batch-check=%(objectname) %(objecttype)";
    let typed = git(src.dir.path(), &["cat-file", format], &listed);
    let mut lines: Vec<String> = typed
        .lines()
        .filter(|line| !absent.iter().any(|id| line.starts_with(id)))
        .map(ToOwned::to_owned)
        .collect();
    lines.sort_unstable();
    lines
}

fn ref_at(handle: &RepoHandle, name: &str) -> Option<String> {
    handle.local().ref_view().unwrap().get(name)
}

/// Fetches `main` at `c3` with the contents of `c3`.
async fn fetch_c3(server: &Server, src: &Source, url: &str) -> Value {
    let body = request(url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    fetch(server, "r", &body).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_gets_the_history_and_only_the_selected_contents() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let value = fetch_c3(&server, &src, &url).await;
    let updated = json!([{"name": MAIN, "sha": src.c3, "result": "updated"}]);
    assert_eq!(value["refs"], updated);
    assert_eq!(value["blobs_fetched"], 3);
    assert_eq!(value["absent_count"], 3);

    let absent = [src.a1.as_str(), &src.a2, &src.old1];
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&absent));
    let range = [MAIN, &src.c3, &src.c3, &url].map(ToOwned::to_owned);
    assert_eq!(saved.ranges, [range]);
    assert_eq!(saved.paths, Vec::<String>::new());
    assert_eq!(objects(&handle), reachable(&src, &[&src.c3], &absent));
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&src.c3));
    assert_eq!(handle.manifest().format_version, 1002);
    assert!(handle.manifest().absent_blobs.is_some());
    let log = step("read log", server.read_log("o", "r")).await.unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(value["seq"], log[0].seq);
    let pack = &handle.manifest().packs[0];
    assert_eq!(value["bytes"], pack.pack_size);
    // Without this file, `git` calculates it again for each clone.
    let rev = handle.local().pack_path(&oid(&pack.checksum));
    assert!(rev.with_extension("rev").is_file());

    for (path, text) in [("a.txt", "a3\n"), ("b.txt", "b3\n"), ("dir/x.txt", "x1\n")] {
        let raw = format!("/o/r/api/blob/{}/{path}?raw", src.c3);
        let read = step("read blob", server.get_text(&raw, &[])).await;
        assert_eq!(read.unwrap(), text);
    }
    let tree = format!("/o/r/api/tree/{}", src.c3);
    let tree = step("read tree", server.get_text(&tree, &[]))
        .await
        .unwrap();
    for name in ["a.txt", "b.txt", "dir"] {
        assert!(tree.contains(&format!("\"{name}\"")), "{tree}");
    }

    // A repository without a fetch gets no record.
    step("put repo", server.put_repo("o", "plain"))
        .await
        .unwrap();
    let spec = format!("{}:{MAIN}", src.c3);
    let push = ["push", "-q", &server.repo_url("o", "plain"), &spec];
    git(src.dir.path(), &push, "");
    let plain = open(&server, "plain").await;
    assert_eq!(plain.manifest().format_version, 1002);
    assert_eq!(plain.manifest().absent_blobs, None);
    assert_eq!(objects(&plain), reachable(&src, &[&src.c3], &[]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repository_with_sha256_gets_a_fetch() {
    let src = source_in("sha256");
    let sha256 = |c: &mut Config| c.git.object_format = walgit_config::ObjectFormat::Sha256;
    let (_remote, url) = remote_with(&src, sha256).await;
    let (server, handle) = empty_front(sha256).await;
    fetch_c3(&server, &src, &url).await;
    let body = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    let value = fetch(&server, "r", &body).await.unwrap();
    assert_eq!(value["blobs_fetched"], 1);

    let absent = [src.a2.as_str(), &src.old1];
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&absent));
    let range = [MAIN, &src.c3, &src.c4, &url].map(ToOwned::to_owned);
    assert_eq!(saved.ranges, [range]);
    assert_eq!(objects(&handle), reachable(&src, &[&src.c4], &absent));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stream_names_each_step() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, _handle) = empty_front(|_| {}).await;
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    let answer = send(&server, "r", body.to_string()).await;
    let stream = step("read fetch", answer.text()).await.unwrap();
    let notices = stream.split("\n\n");
    let notices = notices.filter_map(|event| event.strip_prefix("event: notice\ndata: "));
    let notices: Vec<Value> = notices.map(|n| serde_json::from_str(n).unwrap()).collect();
    let steps = [
        "fetching history",
        "fetching contents",
        "checking",
        "publishing",
    ];
    assert_eq!(notices, steps.map(|text| json!({"text": text})), "{stream}");
    let tasks = fetch_tasks(&server, "r");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].summary, "content fetch published");
}

/// A walk through the complete old history would make each fetch slow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_does_not_read_the_history_of_the_present_refs() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let server = front_with(|_| {}).await;
    let tree = format!("{}^{{tree}}", src.c1);
    let tree = git(src.dir.path(), &["rev-parse", &tree], "");
    let handle = store_with(&server, &src, "r", &[&tree, &src.a1]).await;
    let manifest = handle.manifest();
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(&[&src.a1])),
        refused: Arc::default(),
        ranges: vec![ContentRange {
            name: MAIN.into(),
            content_from: src.c3.clone(),
            fetched: src.c3.clone(),
            remote: url.clone(),
            no_contents: false,
            more_starts: Vec::new(),
        }],
        paths: Vec::new(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let txn = ref_update(MAIN, "", &src.c3);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("publish c3", published).await.unwrap();

    let body = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    let value = fetch(&server, "r", &body).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "updated");
    assert!(!objects(&handle).contains(&format!("{tree} tree")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_that_ignores_the_filter_is_refused() {
    let src = source();
    let (_remote, url) = remote_with(&src, |c| c.git.allow_filter = false).await;
    let (server, handle) = empty_front(|_| {}).await;
    let (before, present) = (manifest_bytes(&handle).await, objects(&handle));
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
    assert_eq!(status, 422, "{text}");
    assert!(text.starts_with("filter_unsupported: "), "{text}");
    assert_eq!(manifest_bytes(&handle).await, before);
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(objects(&handle), present);
}

/// A new commit on `parent` that writes one file.
fn commit_on(src: &Source, parent: &str, name: &str, text: &str) -> String {
    let work = src.dir.path();
    git(work, &["checkout", "-q", "--detach", parent], "");
    std::fs::write(work.join(name), format!("{text}\n")).unwrap();
    git(work, &["add", "-A"], "");
    git(work, &["commit", "-q", "-m", text], "");
    git(work, &["rev-parse", "HEAD"], "")
}

/// Publishes a commit that no remote has, as a client with the record does. The new
/// blobs leave the record.
async fn publish_commit(handle: &RepoHandle, src: &Source, name: &str, commit: &str) {
    publish_without(handle, src, ref_update(name, "", commit), &[]).await;
}

/// Publishes the commit of `txn` without the blobs `omit`, which the record then names.
async fn publish_without(handle: &RepoHandle, src: &Source, txn: RefTransaction, omit: &[&str]) {
    let commit = txn.updates[0].new_oid.clone();
    let range = [commit.clone(), format!("^{commit}~1")];
    let args = [
        "rev-list",
        "--objects",
        "--no-object-names",
        &range[0],
        &range[1],
    ];
    let ids = git(src.dir.path(), &args, "");
    let ids: Vec<&str> = ids.lines().filter(|id| !omit.contains(id)).collect();
    let ids = ids.join("\n") + "\n";
    let packs = tempfile::tempdir().unwrap();
    let prefix = packs.path().join("pack");
    let args = ["pack-objects", "-q", prefix.to_str().unwrap()];
    let checksum = git(src.dir.path(), &args, &ids);
    let file = packs.path().join(format!("pack-{checksum}.pack"));
    let file = tokio::fs::File::open(file).await.unwrap();
    let options = IngestOptions {
        fsck: false,
        max_bytes: None,
        thin: false,
    };
    drop(step("sync", handle.sync()).await.unwrap());
    let pack = step("ingest", handle.local().ingest_pack(file, options)).await;
    let pack = pack.unwrap().unwrap();

    let manifest = handle.manifest();
    let old = step("load record", handle.load_absent(&manifest)).await;
    let old = old.unwrap().unwrap();
    let kept = old.blobs.as_slice().iter().copied();
    let kept = kept.filter(|id| !ids.contains(&id.to_string()));
    let kept = kept.chain(omit.iter().map(|id| oid(id)));
    let record = AbsentRecord {
        object_format: old.object_format.clone(),
        blobs: Arc::new(AbsentSet::from_unsorted(kept.collect())),
        refused: Arc::default(),
        ranges: old.ranges.clone(),
        paths: old.paths.clone(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let published = handle.publish_push_with_absent(Some(pack), txn, HashMap::new(), update, false);
    let published = step("publish commit", published).await.unwrap();
    assert!(published.per_ref.iter().all(|(_, r)| r.is_ok()));
    drop(step("sync", handle.sync()).await.unwrap());
}

/// An executable shell script. The first line lets this function start it without effect.
fn script(path: &Path, text: &str) {
    let text = format!("#!/bin/sh\n[ \"$1\" = probe ] && exit 0\n{text}\n");
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = Command::new(path).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// `git` that writes each packet of its connections to a file.
struct Trace {
    dir: tempfile::TempDir,
}

impl Trace {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("packets");
        let text = format!(
            "export GIT_TRACE_PACKET='{}'\nexec git \"$@\"",
            file.display()
        );
        script(&dir.path().join("git"), &text);
        Self { dir }
    }

    fn git(&self) -> std::path::PathBuf {
        self.dir.path().join("git")
    }

    fn clear(&self) {
        std::fs::write(self.dir.path().join("packets"), "").unwrap();
    }

    fn text(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("packets")).unwrap()
    }

    /// The commits that the client named as present.
    fn haves(&self) -> Vec<String> {
        let text = self.text();
        let haves = text.lines().filter_map(|l| l.split_once("fetch> have "));
        haves.map(|(_, id)| id.trim().to_owned()).collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_does_not_name_a_private_commit_to_the_remote() {
    let src = source();
    let private = commit_on(&src, &src.c3, "w.txt", "w");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| c.git.binary = trace.git()).await;
    fetch_c3(&server, &src, &url).await;
    publish_commit(&handle, &src, "refs/private/u1/w1/head", &private).await;

    // The commit is present, so the remote does not send it and need not have it.
    let body = request(&url, &[entry("refs/heads/w", &private, "", &private)]);
    let value = fetch(&server, "r", &body).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "updated");
    assert_eq!(value["blobs_fetched"], 0);
    let main = [MAIN, &src.c3, &src.c3, &url].map(ToOwned::to_owned);
    let open = ["refs/heads/w", &private, "", ""].map(ToOwned::to_owned);
    assert_eq!(record(&handle).await.ranges, [main, open]);

    trace.clear();
    let body = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    fetch(&server, "r", &body).await.unwrap();
    let haves = trace.haves();
    assert!(haves.contains(&src.c3), "{haves:?}");
    assert!(!trace.text().contains(&private));

    // The remote has an ancestor of a commit that it sent.
    let body = request(&url, &[entry("refs/heads/old", &src.c2, "", &src.c2)]);
    fetch(&server, "r", &body).await.unwrap();
    let old = ["refs/heads/old", &src.c2, &src.c2, &url].map(ToOwned::to_owned);
    assert!(record(&handle).await.ranges.contains(&old));

    // A private tag of a commit that the remote has.
    let work = src.dir.path();
    git(
        work,
        &["tag", "-a", "-m", "private", "private", &src.c2],
        "",
    );
    let tag = git(work, &["rev-parse", "refs/tags/private"], "");
    publish_commit(&handle, &src, "refs/private/u1/w1/tag", &tag).await;
    let body = request(&url, &[entry("refs/tags/v", &tag, "", &src.c2)]);
    fetch(&server, "r", &body).await.unwrap();
    let open = ["refs/tags/v", &src.c2, "", ""].map(ToOwned::to_owned);
    assert!(record(&handle).await.ranges.contains(&open));

    // The next fetch removes the range of a deleted ref.
    let txn = ref_update("refs/heads/old", &src.c2, "");
    let deleted = handle.publish_push_synced(None, txn, HashMap::new(), None);
    step("delete", deleted).await.unwrap();
    assert!(record(&handle).await.ranges.contains(&old));
    let body = request(&url, &[entry(MAIN, &src.c5, &src.c4, &src.c3)]);
    fetch(&server, "r", &body).await.unwrap();
    let names = record(&handle).await.ranges.into_iter();
    let mut names: Vec<_> = names.map(|[name, ..]| name).collect();
    names.sort_unstable();
    assert_eq!(names, [MAIN, "refs/heads/w", "refs/tags/v"]);
}

/// The ID of a file in a commit of the source.
fn blob(src: &Source, commit: &str, path: &str) -> String {
    git(
        src.dir.path(),
        &["rev-parse", &format!("{commit}:{path}")],
        "",
    )
}

/// A bare repository with all commits of the source, for `git-upload-pack`.
fn bare_remote(src: &Source, dir: &Path, bitmap: bool) -> String {
    git(dir, &["init", "-q", "--bare", "r.git"], "");
    let bare = dir.join("r.git");
    let target = bare.to_str().unwrap();
    let specs = [
        format!("{}:refs/keep/all", src.c5),
        format!("{}:refs/heads/side", src.s1),
    ];
    git(
        src.dir.path(),
        &["push", "-q", target, &specs[0], &specs[1]],
        "",
    );
    for name in ["uploadpack.allowFilter", "uploadpack.allowAnySHA1InWant"] {
        git(&bare, &["config", name, "true"], "");
    }
    let write = format!("repack.writeBitmaps={bitmap}");
    git(&bare, &["-c", &write, "repack", "-adq"], "");
    let packs = std::fs::read_dir(bare.join("objects/pack")).unwrap();
    let mut names = packs.map(|e| e.unwrap().file_name().into_string().unwrap());
    assert_eq!(names.any(|name| name.ends_with(".bitmap")), bitmap);
    format!("ssh://git@localhost{target}")
}

/// Starts the command of the last argument on this host, as `sshd` does.
const SSH_SCRIPT: &str = "for last; do :; done\nexec sh -c \"$last\"";

/// Two scripts in place of `ssh`. The second call of the second script is the fetch of the
/// contents. This call makes the file `waiting` and waits for the file `go`.
fn ssh_scripts(dir: &Path) -> (PathBuf, PathBuf) {
    let (plain, waits) = (dir.join("ssh"), dir.join("ssh-waits"));
    script(&plain, SSH_SCRIPT);
    let text = format!(
        "cd '{}'\necho call >> calls\nif [ $(wc -l < calls) = 2 ]; then\n\
         touch waiting\nwhile [ ! -e go ]; do sleep 0.02; done\nfi\n{SSH_SCRIPT}",
        dir.display()
    );
    script(&waits, &text);
    (plain, waits)
}

fn direct_request(url: &str, ssh: &Path, r: FetchRef) -> FetchRequest {
    FetchRequest {
        remote: RemoteUrl::parse(url).unwrap(),
        // Not a key. The script in place of `ssh` never reads it as one.
        credential: Credential::SshKey {
            private_key: "-----BEGIN TEST KEY-----\ntest\n-----END TEST KEY-----".into(),
            known_hosts: "localhost test\n".into(),
        },
        refs: vec![r],
        paths: None,
        max_bytes: 100_000_000,
        timeout: Duration::from_secs(30),
        principal: "tester".into(),
        ssh: ssh.into(),
    }
}

fn fetch_ref(name: &str, sha: &str, expected_old: &str, content_from: &str) -> FetchRef {
    FetchRef {
        name: name.into(),
        sha: oid(sha),
        expected_old: (!expected_old.is_empty()).then(|| oid(expected_old)),
        content_from: Some(oid(content_from)),
        rewrite: Rewrite::Stage,
    }
}

/// A task for a direct call of `run`.
fn begin_fetch(handle: &Arc<RepoHandle>) -> TaskHandle {
    let task = match handle.begin_task("content-fetch", HashMap::default()) {
        Begin::Started(task) => Some(task),
        Begin::AlreadyRunning(_) => None,
    };
    task.unwrap()
}

/// Five fetches from one remote. Returns the objects and the record at the end.
async fn fetch_in_steps(src: &Source, private: &str, bitmap: bool) -> (Vec<String>, Saved) {
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(src, dir.path(), bitmap);
    let ssh = dir.path().join("ssh");
    script(&ssh, SSH_SCRIPT);
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| c.git.binary = trace.git()).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let go = |r: FetchRef| {
        let req = direct_request(&url, &ssh, r);
        let run = content_fetch::run(&server.state, &handle, req, &reporter);
        step("run", Box::pin(run))
    };
    let (a1, a2, a3) = (src.a1.as_str(), src.a2.as_str(), src.a3.as_str());
    let (b3, old1, x1) = (src.b3.as_str(), src.old1.as_str(), src.x1.as_str());
    let edited = blob(src, &src.c5, "a.txt");
    let side = blob(src, &src.s1, "side.txt");
    let steps: [(FetchRef, &[&str], &[&str]); 5] = [
        (
            fetch_ref(MAIN, &src.c3, "", &src.c3),
            &[a3, b3, x1],
            &[a1, a2, old1],
        ),
        (
            fetch_ref(MAIN, &src.c4, &src.c3, &src.c3),
            &[a1],
            &[a2, old1],
        ),
        (
            fetch_ref(MAIN, &src.c5, &src.c4, &src.c3),
            &[&edited],
            &[a2, old1],
        ),
        (
            fetch_ref("refs/heads/side", &src.s1, "", &src.s1),
            &[old1, &side],
            &[a2],
        ),
        (fetch_ref(MAIN, &src.c5, &src.c5, &src.c1), &[a2], &[]),
    ];
    for (n, (r, new_blobs, absent)) in (1..).zip(steps) {
        let before = objects(&handle);
        trace.clear();
        let value = go(r).await.unwrap().unwrap();
        let saved = record(&handle).await;
        let mut added = objects(&handle);
        added.retain(|line| !before.contains(line));
        let added = added.iter().filter_map(|line| line.strip_suffix(" blob"));
        assert_eq!(added.collect::<Vec<_>>(), sorted(new_blobs), "step {n}");
        assert_eq!(saved.absent, sorted(absent), "step {n}");
        assert_eq!(value["blobs_fetched"], new_blobs.len(), "step {n}");
        assert_eq!(value["absent_count"], absent.len(), "step {n}");
        if n == 1 {
            publish_commit(&handle, src, "refs/private/u1/w1/head", private).await;
        }
        if n == 2 {
            assert!(trace.haves().contains(&src.c3), "{:?}", trace.haves());
            assert!(!trace.text().contains(private));
        }
    }

    // The present value, no value, and a value for a ref that does not exist.
    let before = manifest_bytes(&handle).await;
    for (name, expected) in [
        (MAIN, src.c4.as_str()),
        (MAIN, ""),
        ("refs/heads/new", &src.c4),
    ] {
        let wrong = go(fetch_ref(name, &src.c5, expected, &src.c5)).await;
        let wrong = wrong.unwrap_err();
        assert_eq!((wrong.code, wrong.status), ("ref_conflict", 409), "{name}");
        assert!(wrong.text.contains(name), "{}", wrong.text);
        assert_eq!(manifest_bytes(&handle).await, before);
    }
    task.finish_ok("done", None);
    (objects(&handle), record(&handle).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_fetch_gets_only_the_new_contents_with_and_without_a_bitmap() {
    let src = source();
    let private = commit_on(&src, &src.c3, "w.txt", "w");
    let (objects, mut saved) = fetch_in_steps(&src, &private, true).await;
    let (other_objects, mut other) = fetch_in_steps(&src, &private, false).await;
    assert_eq!(objects, other_objects);
    // Only the path of the remote is different.
    for range in saved.ranges.iter_mut().chain(&mut other.ranges) {
        assert!(range[3].starts_with("ssh://git@localhost/"), "{range:?}");
        range[3].clear();
    }
    assert_eq!(saved, other);
    let main = [MAIN, &src.c1, &src.c5, ""].map(ToOwned::to_owned);
    let side = ["refs/heads/side", &src.s1, &src.s1, ""].map(ToOwned::to_owned);
    assert_eq!(saved.ranges, [main, side]);
}

/// All log events of this test program at each level.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// The tasks run on other threads, so the subscriber is for the full program.
    fn get() -> &'static Self {
        static LOGS: OnceLock<Logs> = OnceLock::new();
        LOGS.get_or_init(|| {
            let logs = Logs::default();
            let writer = logs.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .init();
            logs
        })
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    /// The events at the end of the fetches from this remote.
    fn fetches(&self, remote: &str) -> Vec<String> {
        let text = self.text();
        let lines = text.lines().filter(|l| l.contains("content fetch repo="));
        let lines = lines.filter(|l| l.contains(remote));
        lines.map(ToOwned::to_owned).collect()
    }
}

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let wait = async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    step(what, wait).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_record_during_a_fetch_starts_a_new_calculation() {
    let src = source();
    let private = commit_on(&src, &src.c3, "old.txt", "old1");
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let (plain, waits) = ssh_scripts(dir.path());
    let (server, handle) = empty_front(|_| {}).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let first = direct_request(&url, &plain, fetch_ref(MAIN, &src.c3, "", &src.c3));
    let first = content_fetch::run(&server.state, &handle, first, &reporter);
    step("first fetch", Box::pin(first)).await.unwrap();
    assert_eq!(
        record(&handle).await.absent,
        sorted(&[&src.a1, &src.a2, &src.old1])
    );

    let second = direct_request(&url, &waits, fetch_ref(MAIN, &src.c4, &src.c3, &src.c3));
    let second = content_fetch::run(&server.state, &handle, second, &reporter);
    let other = async {
        wait_until("second call", || dir.path().join("waiting").exists()).await;
        publish_commit(&handle, &src, "refs/private/u1/w1/head", &private).await;
        std::fs::write(dir.path().join("go"), "").unwrap();
    };
    let (value, ()) = tokio::join!(step("second fetch", Box::pin(second)), other);
    let value = value.unwrap().unwrap();
    assert_eq!(
        (&value["absent_count"], &value["blobs_fetched"]),
        (&json!(1), &json!(1))
    );
    assert_eq!(record(&handle).await.absent, sorted(&[&src.a2]));
    assert_eq!(ref_at(&handle, MAIN), Some(src.c4.clone()));
    let tips = [src.c4.as_str(), &private];
    assert_eq!(objects(&handle), reachable(&src, &tips, &[&src.a2]));
    let events = Logs::get().fetches(&url);
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(events[0].contains(" attempts=1 "), "{events:?}");
    assert!(events[1].contains(" attempts=2 "), "{events:?}");
}

/// `git` waits in each attempt until another writer changed the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_that_changes_in_each_attempt_stops_the_fetch() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str, n: u32| dir.path().join(format!("{name}-{n}"));
    let git = dir.path().join("git");
    let text = format!(
        "case \"$*\" in *'--batch-check=%(objectname)')\n\
         echo call >> '{0}/calls'\nn=$(($(wc -l < '{0}/calls')))\ntouch '{0}/call-'$n\n\
         while [ ! -e '{0}/go-'$n ]; do sleep 0.02; done\nesac\nexec git \"$@\"",
        dir.path().display()
    );
    script(&git, &text);
    let server = front_with(|c| c.git.binary = git).await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "r", &old).await;

    let body = request(&url, &[entry(MAIN, &src.c4, "", &src.c4)]);
    let writer = async {
        for n in 1.. {
            wait_until("next attempt", || file("call", n).exists()).await;
            permit(&handle, &format!("refs/private/{n}"), &src.c3, &old, &[]).await;
            std::fs::write(file("go", n), "").unwrap();
        }
    };
    let refused = tokio::select! {
        value = fetch(&server, "r", &body) => value.unwrap_err(),
        () = writer => unreachable!(),
    };
    let text = "record_conflict: other writers changed the repository in each attempt";
    assert_eq!(refused, (409, text.to_owned()));
    assert_eq!(ref_at(&handle, MAIN), None);
    let events = Logs::get().fetches(&url);
    assert_eq!(events.len(), 1, "{events:?}");
    let end = " code=\"record_conflict\" refs=1 attempts=10 ";
    assert!(events[0].contains(end), "{events:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_path_list_applies_to_each_range() {
    let src = source();
    let side = blob(&src, &src.s1, "side.txt");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (_other, other_url) = remote_with(&src, |_| {}).await;
    let main_new = entry(MAIN, &src.c3, "", &src.c3);
    let main_same = entry(MAIN, &src.c3, &src.c3, &src.c3);
    let side_new = entry("refs/heads/side", &src.s1, "", &src.s1);
    let list = json!(["*", "!b.txt", "!side.txt"]);
    let with_paths = |mut body: Value, paths: Value| {
        body["paths"] = paths;
        body
    };

    let (server, handle) = empty_front(|_| {}).await;
    let both = request(&url, &[main_new.clone(), side_new.clone()]);
    fetch(&server, "r", &with_paths(both, list.clone()))
        .await
        .unwrap();
    let saved = record(&handle).await;
    // `s1` has the files of the first commit, so it needs their contents.
    let absent = [src.a2.as_str(), &src.b3, &side];
    assert_eq!(saved.absent, sorted(&absent));
    assert_eq!(saved.paths, ["*", "!b.txt", "!side.txt"]);
    assert_eq!(
        objects(&handle),
        reachable(&src, &[&src.c3, &src.s1], &absent)
    );

    let wider = with_paths(
        request(&url, std::slice::from_ref(&main_same)),
        json!(["*"]),
    );
    let value = fetch(&server, "r", &wider).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "unchanged");
    assert_eq!(value["blobs_fetched"], 2);
    let absent = [src.a2.as_str()];
    let saved = record(&handle).await;
    assert_eq!(
        (saved.absent, saved.paths),
        (sorted(&absent), vec!["*".to_owned()])
    );
    assert_eq!(
        objects(&handle),
        reachable(&src, &[&src.c3, &src.s1], &absent)
    );

    let next = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    fetch(&server, "r", &next).await.unwrap();
    assert_eq!(record(&handle).await.paths, ["*"]);

    // The contents of `side` are at another remote, so this fetch cannot get them.
    let (server, handle) = empty_front(|_| {}).await;
    let first = with_paths(request(&url, &[main_new]), list.clone());
    fetch(&server, "r", &first).await.unwrap();
    let second = with_paths(request(&other_url, &[side_new]), list);
    fetch(&server, "r", &second).await.unwrap();
    let before = manifest_bytes(&handle).await;
    let (status, text) = fetch(&server, "r", &wider).await.unwrap_err();
    assert_eq!(
        (status, text),
        (502, format!("required_blob_absent: {side}"))
    );
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_path_list_names_no_private_content_to_the_remote() {
    let src = source();
    let private = commit_on(&src, &src.c3, "b.txt", "private");
    let secret = blob(&src, &private, "b.txt");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| c.git.binary = trace.git()).await;
    let mut first = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    first["paths"] = json!(["*", "!b.txt"]);
    fetch(&server, "r", &first).await.unwrap();
    // The list excludes the new content, so a client can leave it out.
    let txn = ref_update(MAIN, &src.c3, &private);
    publish_without(&handle, &src, txn, &[&secret]).await;
    let before = manifest_bytes(&handle).await;

    trace.clear();
    let mut wider = request(&url, &[entry("refs/heads/side", &src.s1, "", &src.s1)]);
    wider["paths"] = json!(["*"]);
    let (status, text) = fetch(&server, "r", &wider).await.unwrap_err();
    assert_eq!(
        (status, text),
        (502, format!("required_blob_absent: {secret}"))
    );
    let packets = trace.text();
    assert!(packets.contains(&format!("want {}", src.b3)), "{packets}");
    assert!(!packets.contains(&secret), "{packets}");
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_error_names_at_most_ten_absent_contents() {
    let src = source();
    let names: Vec<_> = (0..=10).map(|n| format!("n{n}.txt")).collect();
    for name in &names[1..] {
        std::fs::write(src.dir.path().join(name), name).unwrap();
    }
    let private = commit_on(&src, &src.c3, &names[0], "n0");
    let mut secrets: Vec<_> = names.iter().map(|n| blob(&src, &private, n)).collect();
    secrets.sort_unstable();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let mut first = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    first["paths"] = json!(["*", "!n*.txt"]);
    fetch(&server, "r", &first).await.unwrap();
    let omit: Vec<_> = secrets.iter().map(String::as_str).collect();
    publish_without(&handle, &src, ref_update(MAIN, &src.c3, &private), &omit).await;

    let mut wider = request(&url, &[entry("refs/heads/side", &src.s1, "", &src.s1)]);
    wider["paths"] = json!(["*"]);
    let refused = fetch(&server, "r", &wider).await.unwrap_err();
    let text = format!("required_blob_absent: {}", omit[..10].join(" "));
    assert_eq!(refused, (502, text));
}

/// The record can name a commit that a repack deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_absent_commit_in_the_record_does_not_stop_a_fetch() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let server = front_with(|_| {}).await;
    let handle = store_with(&server, &src, "r", &[]).await;
    let manifest = handle.manifest();
    let gone = "1".repeat(40);
    let main = [MAIN, &src.c3, &gone, &url].map(ToOwned::to_owned);
    let [name, content_from, fetched, remote] = main.clone();
    let present = AbsentRecord {
        object_format: manifest.object_format.clone(),
        ranges: vec![ContentRange {
            name,
            content_from,
            fetched,
            remote,
            no_contents: false,
            more_starts: Vec::new(),
        }],
        blobs: Arc::default(),
        refused: Arc::default(),
        paths: Vec::new(),
    };
    let update = AbsentUpdate::new(&manifest, present);
    let txn = ref_update(MAIN, "", &src.c3);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("publish", published).await.unwrap();

    // The commit is present, and nothing shows that the remote has it.
    let body = request(&url, &[entry("refs/heads/old", &src.c2, "", &src.c2)]);
    fetch(&server, "r", &body).await.unwrap();
    let open = ["refs/heads/old", &src.c2, "", ""].map(ToOwned::to_owned);
    assert_eq!(record(&handle).await.ranges, [main, open]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_end_of_a_fetch_ends_its_git() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let (ssh, _) = ssh_scripts(dir.path());
    let (binary, file) = (dir.path().join("git"), dir.path().join("pid"));
    let text = format!(
        "case \"$*\" in *'--batch-check=%(objectname)')\n\
         echo $$ > '{0}.new'\nmv '{0}.new' '{0}'\nexec sleep 60 ;;\nesac\nexec git \"$@\"",
        file.display()
    );
    script(&binary, &text);
    let (server, handle) = empty_front(|c| c.git.binary = binary).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let req = direct_request(&url, &ssh, fetch_ref(MAIN, &src.c3, "", &src.c3));
    let run = Box::pin(content_fetch::run(&server.state, &handle, req, &reporter));
    let ended = tokio::select! {
        result = run => Some(result),
        () = wait_until("git waits", || file.exists()) => None,
    };
    assert!(ended.is_none(), "{ended:?}");

    // The command line of a process that ended is empty.
    let pid = std::fs::read_to_string(&file).unwrap();
    let line = format!("/proc/{}/cmdline", pid.trim());
    let alive = || std::fs::read(&line).is_ok_and(|line| !line.is_empty());
    wait_until("the end of git", || !alive()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_path_list_applies_from_the_new_start() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let mut first = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    first["paths"] = json!(["*", "!a.txt"]);
    fetch(&server, "r", &first).await.unwrap();
    let absent = [src.a1.as_str(), &src.a2, &src.a3, &src.old1];
    assert_eq!(record(&handle).await.absent, sorted(&absent));

    // The old range needs `a3`, but the ref leaves this range.
    let mut next = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c4)]);
    next["paths"] = json!(["*"]);
    let value = fetch(&server, "r", &next).await.unwrap();
    assert_eq!(value["blobs_fetched"], 1);
    let absent = [src.a2.as_str(), &src.a3, &src.old1];
    assert_eq!(record(&handle).await.absent, sorted(&absent));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_does_not_agree_with_the_history_changes_nothing() {
    let src = source();
    let work = src.dir.path();
    git(work, &["tag", "-a", "-m", "blob", "blob", &src.a3], "");
    git(work, &["tag", "-a", "-m", "commit", "commit", &src.c3], "");
    let tag = |name: &str| git(work, &["rev-parse", &format!("refs/tags/{name}")], "");
    let (blob_tag, commit_tag) = (tag("blob"), tag("commit"));
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(work, &["push", "-q", &url, "blob", "commit"], "");
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let before = manifest_bytes(&handle).await;
    let unknown = "1".repeat(40);
    let new = "refs/heads/new";
    let cases = [
        (
            "a tag of a blob",
            entry(new, &blob_tag, "", &src.c3),
            "refs/heads/new: sha is not a commit",
        ),
        (
            "a blob that is not here",
            entry(new, &blob(&src, &src.c5, "a.txt"), "", &src.c3),
            "refs/heads/new: sha is not a commit",
        ),
        (
            "a start on another branch",
            entry(new, &src.c4, "", &src.s1),
            "refs/heads/new: content_from is not in the history of sha",
        ),
        (
            "a start after sha",
            entry(new, &src.c3, "", &src.c4),
            "refs/heads/new: content_from is not in the history of sha",
        ),
        (
            "an unknown start",
            entry(new, &src.c4, "", &unknown),
            "refs/heads/new: content_from is not in the history of sha",
        ),
        (
            "a start that the rewrite does not have",
            accept(entry(MAIN, &src.r1, &src.c3, &src.c3)),
            "refs/heads/main: content_from is not in the history of sha",
        ),
    ];
    for (name, wrong, reason) in cases {
        // The wrong entry is the second one: each entry is examined.
        let good = entry("refs/heads/good", &src.c4, "", &src.c4);
        let (status, text) = fetch(&server, "r", &request(&url, &[good, wrong]))
            .await
            .unwrap_err();
        assert_eq!(status, 400, "{name}: {text}");
        assert!(
            text.starts_with("invalid_request: ") && text.contains(reason),
            "{name}: {text}"
        );
        assert_eq!(manifest_bytes(&handle).await, before, "{name}");
    }

    // A tag of a commit is permitted.
    let new_tag = request(&url, &[entry("refs/tags/v", &commit_tag, "", &src.c3)]);
    fetch(&server, "r", &new_tag).await.unwrap();
    assert_eq!(ref_at(&handle, "refs/tags/v"), Some(commit_tag.clone()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_record_stops_a_fetch_before_the_first_connection() {
    let src = source();
    let server = front_with(|_| {}).await;
    let (url, connections) = silent_remote().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    for kind in ["deleted", "changed", "future"] {
        let handle = store_with(&server, &src, kind, &old).await;
        permit(&handle, MAIN, &src.c3, &old, &[]).await;
        step("damage", damage(&handle, kind)).await;
        let before = manifest_bytes(&handle).await;
        // A warm handle has the decoded record in memory, so use a cold instance.
        let cold = server.start_sibling_with(|c| {
            c.content_fetch.private_hosts = vec!["127.0.0.1".into()];
        });
        let cold = step("sibling", cold).await.unwrap();
        let body = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
        let failed = fetch(&cold, kind, &body).await.unwrap_err();
        assert_eq!(failed, (500, "internal: internal error".into()), "{kind}");
        assert_eq!(manifest_bytes(&handle).await, before, "{kind}");
        assert_eq!(connections.load(Ordering::SeqCst), 0, "{kind}");
    }
}

/// Fetches `main` in three steps to `c5`. The contents start at `c3`.
async fn fetch_to_c5(server: &Server, src: &Source, url: &str) {
    fetch_c3(server, src, url).await;
    for (sha, old) in [(&src.c4, &src.c3), (&src.c5, &src.c4)] {
        let body = request(url, &[entry(MAIN, sha, old, &src.c3)]);
        fetch(server, "r", &body).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_and_a_new_host_keep_the_fetched_state() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|c| c.upstream.git = Some(url.clone())).await;
    fetch_to_c5(&server, &src, &url).await;
    let saved = record(&handle).await;
    let absent = [src.a2.as_str(), &src.old1];
    assert_eq!(saved.absent, sorted(&absent));
    let present = objects(&handle);
    assert_eq!(present, reachable(&src, &[&src.c5], &absent));
    let reference = handle.manifest().absent_blobs.clone();
    assert!(reference.is_some());

    for round in 1..=2 {
        for flags in [&[][..], &["connectivity"]] {
            let (found, _) = audit(&server.state, &handle, flags).await;
            assert_eq!((found.problems, found.missing.len()), (0, 0), "{round}");
        }
        let packs = handle.manifest().packs.clone();
        let (repaired, _) = op(&server.state, "r", "repair", &[]).await;
        assert_eq!(repaired.unwrap(), json!({"missing": 0}), "{round}");
        drop(step("sync", handle.sync()).await.unwrap());
        assert_eq!(handle.manifest().packs, packs, "{round}");
        let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
        compacted.unwrap();
        drop(step("sync", handle.sync()).await.unwrap());
        if round == 1 {
            let kept =
                |p: &walgit_proto::v1::PackRef| packs.iter().any(|o| o.checksum == p.checksum);
            assert_eq!(packs.len(), 3);
            assert!(
                !handle.manifest().packs.iter().any(kept),
                "each old pack is replaced"
            );
        }
        let (written, _) = op(&server.state, "r", "checkpoint", &[]).await;
        written.unwrap();
    }
    assert_eq!(record(&handle).await, saved);
    assert_eq!(handle.manifest().absent_blobs, reference);

    // A second server has only the control store, no local file.
    let sibling = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.content_fetch.private_hosts = vec!["127.0.0.1".into()];
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let copy = open(&sibling, "r").await;
    assert_eq!(objects(&copy), present);
    assert_eq!(record(&copy).await, saved);
    assert_eq!(copy.manifest().absent_blobs, reference);
    assert_eq!(ref_at(&copy, MAIN), Some(src.c5.clone()));
    for server in [&server, &sibling] {
        for (path, text) in [
            ("a.txt", "a1-edited\n"),
            ("b.txt", "b3\n"),
            ("dir/x.txt", "x1\n"),
        ] {
            let raw = format!("/o/r/api/blob/{}/{path}?raw", src.c5);
            let read = step("read blob", server.get_text(&raw, &[])).await;
            assert_eq!(read.unwrap(), text);
        }
    }
    let (found, _) = audit(&sibling.state, &copy, &["connectivity"]).await;
    assert_eq!((found.problems, found.missing.len()), (0, 0));

    // The new host continues from the state of the first one.
    let body = request(&url, &[entry("refs/heads/side", &src.s1, "", &src.s1)]);
    let value = fetch(&sibling, "r", &body).await.unwrap();
    assert_eq!(
        (&value["blobs_fetched"], &value["absent_count"]),
        (&json!(2), &json!(1))
    );

    // The branch goes back to an older commit and then forward again.
    let saved = record(&copy).await;
    let back = accept(entry(MAIN, &src.c3, &src.c5, &src.c3));
    for (body, tip) in [
        (back, &src.c3),
        (entry(MAIN, &src.c5, &src.c3, &src.c3), &src.c5),
    ] {
        let value = fetch(&sibling, "r", &request(&url, &[body])).await.unwrap();
        assert_eq!(results(&value), ["updated"]);
        assert_eq!(value["blobs_fetched"], 0);
        let now = record(&copy).await;
        assert_eq!(now.absent, saved.absent);
        assert_eq!(ref_at(&copy, MAIN).as_ref(), Some(tip));
        // `c5` was here before the last fetch, so the remote did not prove it.
        let range = [MAIN, &src.c3, &src.c3, &url].map(ToOwned::to_owned);
        assert_eq!(now.ranges[0], range);
    }
}

/// The remote at `url` behind a token. A server offers only `Bearer`, and `git` sends a
/// user name and a token only to a server that offers `Basic`, as other hosts do.
async fn protected(open: &Server, url: &str, token: &str) -> (Server, String) {
    let path = url.strip_prefix(&open.base_url).unwrap();
    let sibling = open.start_sibling_with(|c| {
        c.git.allow_any_sha1_in_want = true;
        c.server.auth.mode = AuthMode::Token;
        c.server.auth.anonymous_read = false;
        c.server.auth.tokens = vec![StaticToken {
            principal: "robot".into(),
            token: token.into(),
            token_env: None,
            write: false,
            admin: false,
        }];
    });
    let server = step("start protected", sibling).await.unwrap();
    let app = walgit_server::router(server.state.clone()).layer(axum::middleware::map_response(
        |mut answer: axum::response::Response| async move {
            if let Some(offer) = answer.headers_mut().get_mut("www-authenticate") {
                *offer = "Basic realm=\"test\"".parse().unwrap();
            }
            answer
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}{path}", listener.local_addr().unwrap());
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    (server, url)
}

/// The names in the directories of the route and of the remote access.
fn private_files(server: &Server) -> Vec<String> {
    let cfg = &server.state.cfg;
    let dirs = [
        content_fetch::fetch_dir(cfg),
        walgit_server::remote_refs::access_dir(cfg),
    ];
    let entries = dirs.iter().filter_map(|dir| std::fs::read_dir(dir).ok());
    let names = entries.flatten().map(|e| e.unwrap().file_name());
    let names = names.map(|name| name.into_string().unwrap());
    names.filter(|name| name != ".lock").collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_leaves_no_secret_and_no_file() {
    let src = source();
    let (open_remote, open_url) = remote_with(&src, |_| {}).await;
    let random = || uuid::Uuid::new_v4().simple().to_string();
    let (token, wrong) = (random(), random());
    let (_remote, url) = protected(&open_remote, &open_url, &token).await;
    let (silent, connections) = silent_remote().await;
    let (server, _handle) = empty_front(|_| {}).await;
    let body = |remote: &str, token: &str| {
        let mut body = request(remote, &[entry(MAIN, &src.c3, "", &src.c3)]);
        body["credential"] = json!({"kind": "https_token", "username": "robot", "token": token});
        body
    };
    let mut answers = Vec::new();

    let refused = fetch(&server, "r", &body(&url, &wrong)).await.unwrap_err();
    assert_eq!(refused.0, 502, "{}", refused.1);
    assert!(
        refused.1.starts_with("remote_auth_failed: "),
        "{}",
        refused.1
    );
    answers.push(refused.1);
    wait_until("clean directory", || private_files(&server).is_empty()).await;

    let mut slow = body(&silent, &token);
    // The limit includes the start of `git`, which can be slow on a loaded host.
    slow["limits"] = json!({"timeout_seconds": 5});
    let started = Instant::now();
    let stopped = fetch(&server, "r", &slow).await.unwrap_err();
    assert_eq!(stopped.0, 504, "{}", stopped.1);
    assert!(stopped.1.starts_with("limit_exceeded: "), "{}", stopped.1);
    let elapsed = started.elapsed();
    let expected = Duration::from_secs(5)..Duration::from_secs(9);
    assert!(expected.contains(&elapsed), "{elapsed:?}");
    assert!(connections.load(Ordering::SeqCst) > 0);
    answers.push(stopped.1);
    wait_until("clean directory", || private_files(&server).is_empty()).await;

    // The files exist while a fetch runs, so the checks for their absence have an effect.
    let mut running = send(&server, "r", body(&silent, &token).to_string()).await;
    task_id(&mut running).await;
    wait_until("private files", || !private_files(&server).is_empty()).await;
    let name = "o/r".to_owned();
    let stopped = server
        .state
        .registry
        .tasks()
        .interrupt_where(|kind| kind == "content-fetch");
    assert_eq!(stopped, [(name, "content-fetch".to_owned())]);
    answers.push(step("end of stream", running.text()).await.unwrap());
    wait_until("clean directory", || private_files(&server).is_empty()).await;

    let value = fetch(&server, "r", &body(&url, &token)).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "updated");
    answers.push(value.to_string());
    wait_until("clean directory", || private_files(&server).is_empty()).await;

    let tasks = step("read tasks", server.get_text("/o/r/api/tasks", &[])).await;
    let tasks = tasks.unwrap();
    assert!(
        tasks.contains("content-fetch") && tasks.contains(&url),
        "{tasks}"
    );
    answers.push(tasks);
    let log = Logs::get().text();
    let events = Logs::get().fetches(&url);
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        events[0].contains(" code=\"remote_auth_failed\" "),
        "{events:?}"
    );
    assert!(events[1].contains(" code=\"ok\" "), "{events:?}");
    for event in &events {
        assert!(event.contains(" credential=\"https_token\" "), "{event}");
    }
    let engine = base64::engine::general_purpose::STANDARD;
    for secret in [&token, &wrong] {
        let pair = engine.encode(format!("robot:{secret}"));
        for form in [secret, &engine.encode(secret), &pair] {
            assert!(
                !log.contains(form.trim_end_matches('=')),
                "the log has a secret"
            );
            for answer in &answers {
                assert!(!answer.contains(form.trim_end_matches('=')), "{answer}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_has_the_codes_of_a_failed_contact() {
    let src = source();
    let (remote, _) = remote_with(&src, |_| {}).await;
    let (server, _handle) = empty_front(|_| {}).await;
    // This socket holds its port and does not listen, so each connection to it is refused.
    let holder = tokio::net::TcpSocket::new_v4().unwrap();
    holder.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = holder.local_addr().unwrap().port();
    for (url, text) in [
        (
            format!("http://127.0.0.1:{port}/SSL_x/r.git"),
            "remote_unreachable: connection failed",
        ),
        (
            remote.repo_url("o", "absent"),
            "remote_not_found: repository not found",
        ),
    ] {
        let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
        let refused = fetch(&server, "r", &body).await.unwrap_err();
        assert_eq!((refused.0, refused.1.as_str()), (502, text), "{url}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_needs_few_requests_to_the_store() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, _handle) = empty_front(|_| {}).await;
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    let link = FaultStore::new(server.store.clone(), "fetch", 1);
    let state = step("state", AppState::new(Arc::new(cfg), link.clone())).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = walgit_server::router(state.unwrap());
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });

    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    fetch_at(&base, "r", &body).await.unwrap();
    let mut used = Vec::new();
    for (old, result) in [(&src.c3, "updated"), (&src.c4, "unchanged")] {
        let before = link.stats().ops.load(Ordering::Relaxed);
        let body = request(&url, &[entry(MAIN, &src.c4, old, &src.c3)]);
        let value = fetch_at(&base, "r", &body).await.unwrap();
        assert_eq!(value["refs"][0]["result"], result);
        used.push(link.stats().ops.load(Ordering::Relaxed) - before);
    }
    assert!(used[0] <= 9 && used[1] <= 3, "{used:?}");
}

async fn put_policy(server: &Server, refs: &[&str], restricts: &[&str]) {
    let protect = json!({"restricts": restricts});
    put_rule(server, json!({"refs": refs}), protect).await;
}

async fn put_rule(server: &Server, matches: Value, protect: Value) {
    put_rule_in(server, "r", matches, protect).await;
}

fn one_rule(matches: &Value, protect: &Value) -> String {
    let rule = json!({"name": "lock", "match": matches, "effect": {"protect": protect}});
    json!({"version": 1, "rules": [rule]}).to_string()
}

async fn put_rule_in(server: &Server, name: &str, matches: Value, protect: Value) {
    let put = reqwest::Client::new()
        .put(format!("{}/o/{name}/policy", server.base_url))
        .body(one_rule(&matches, &protect))
        .send();
    assert_eq!(step("put policy", put).await.unwrap().status(), 204);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ref_policy_applies_to_a_fetch() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let locked = [MAIN, "refs/heads/locked"];
    put_policy(&server, &locked, &["create", "update"]).await;

    let before = manifest_bytes(&handle).await;
    let free = entry("refs/heads/free", &src.c4, "", &src.c4);
    let refs = [
        free.clone(),
        entry("refs/heads/locked", &src.c4, "", &src.c4),
        entry(MAIN, &src.c4, &src.c3, &src.c3),
    ];
    // One refused ref stops the complete fetch, and the error names each refused ref.
    let (status, text) = fetch(&server, "r", &request(&url, &refs))
        .await
        .unwrap_err();
    assert_eq!(status, 403);
    assert!(text.starts_with("policy_refused: "), "{text}");
    let mut named: Vec<_> = text.split(' ').skip(1).collect();
    named.sort_unstable();
    assert_eq!(named, ["refs/heads/locked", MAIN]);
    assert_eq!(manifest_bytes(&handle).await, before);

    // A protected ref that does not move stops nothing.
    let refs = [free, entry(MAIN, &src.c3, &src.c3, &src.c3)];
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    assert_eq!(ref_at(&handle, "refs/heads/free").as_ref(), Some(&src.c4));
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&src.c3));
}

/// A second server on the same store. The token of each caller is `<name>-token`.
async fn with_callers(server: &Server, names: &[&str]) -> Server {
    with_callers_and(server, names, |_| {}).await
}

/// `with_callers` on a host with one rule as `[policy] baseline`.
async fn with_baseline(server: &Server, names: &[&str], matches: Value, protect: Value) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("policy-baseline.json");
    std::fs::write(&file, one_rule(&matches, &protect)).unwrap();
    with_callers_and(server, names, |c| c.policy.baseline = Some(file)).await
}

async fn with_callers_and(
    server: &Server,
    names: &[&str],
    tweak: impl FnOnce(&mut Config),
) -> Server {
    let tokens = names.iter().map(|name| StaticToken {
        principal: (*name).into(),
        token: format!("{name}-token"),
        token_env: None,
        write: true,
        admin: false,
    });
    let sibling = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.server.auth.mode = AuthMode::Token;
        c.server.auth.tokens = tokens.collect();
        c.content_fetch.private_hosts = vec!["127.0.0.1".into()];
        tweak(c);
    });
    step("start sibling", sibling).await.unwrap()
}

async fn fetch_as(server: &Server, caller: &str, body: &Value) -> Result<Value, (u64, String)> {
    let call = reqwest::Client::new()
        .post(format!("{}/o/r/api/content-fetch", server.base_url))
        .bearer_auth(format!("{caller}-token"))
        .body(body.to_string());
    outcome(step("send with token", call.send()).await.unwrap()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_host_baseline_applies_to_a_fetch() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let writer = json!({"refs": ["refs/heads/**"], "principals": ["writer"]});
    let protect = json!({"restricts": ["create"]});
    let callers = with_baseline(&server, &["writer", "robot"], writer, protect).await;
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    let before = manifest_bytes(&handle).await;

    let answer = fetch_as(&callers, "writer", &body).await;
    let refused = (403, format!("policy_refused: {MAIN}"));
    assert_eq!(answer.unwrap_err(), refused);
    assert_eq!(manifest_bytes(&handle).await, before);
    let answer = fetch_as(&callers, "robot", &body).await.unwrap();
    assert_eq!(answer["refs"][0]["result"], "updated");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ref_policy_knows_the_caller() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let callers = with_callers(&server, &["writer", "robot"]).await;
    let body = |name: &str| request(&url, &[entry(name, &src.c3, "", &src.c3)]);
    let before = manifest_bytes(&handle).await;

    let all = json!({"refs": ["refs/heads/**"]});
    let protect = json!({"restricts": ["create"], "bypass": ["robot"]});
    put_rule(&server, all, protect).await;
    let refused = |name: &str| (403, format!("policy_refused: {name}"));
    let answer = fetch_as(&callers, "writer", &body(MAIN)).await;
    assert_eq!(answer.unwrap_err(), refused(MAIN));
    assert_eq!(manifest_bytes(&handle).await, before);
    let answer = fetch_as(&callers, "robot", &body(MAIN)).await.unwrap();
    assert_eq!(answer["refs"][0]["result"], "updated");

    let writer = json!({"refs": ["refs/heads/**"], "principals": ["writer"]});
    put_rule(&server, writer, json!({"restricts": ["create"]})).await;
    let second = "refs/heads/second";
    let answer = fetch_as(&callers, "writer", &body(second)).await;
    assert_eq!(answer.unwrap_err(), refused(second));
    let answer = fetch_as(&callers, "robot", &body(second)).await.unwrap();
    assert_eq!(answer["refs"][0]["result"], "updated");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_names_the_caller_the_remote_and_the_commit_of_a_tag() {
    let src = source();
    let work = src.dir.path();
    git(work, &["tag", "-a", "-m", "v", "v", &src.c3], "");
    let tag = git(work, &["rev-parse", "refs/tags/v"], "");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(work, &["push", "-q", &url, "v"], "");
    let (server, _handle) = empty_front(|_| {}).await;
    let callers = with_callers(&server, &["writer"]).await;
    let refs = [
        entry(MAIN, &src.c3, "", &src.c3),
        entry("refs/tags/v", &tag, "", &src.c3),
    ];
    let value = fetch_as(&callers, "writer", &request(&url, &refs)).await;
    let value = value.unwrap();

    let handle = open(&callers, "r").await;
    let log = step("read log", handle.read_log(1, None)).await.unwrap();
    assert_eq!(log.len(), 1);
    let mut meta = log[0].meta.clone();
    // The publisher adds a random value to each entry.
    assert!(meta.remove("walgit.publication_nonce").is_some());
    let expected = [
        ("principal", "writer"),
        ("agent", "walgit content-fetch"),
        ("remote", &url),
    ];
    let expected = expected.map(|(key, value)| (key.to_owned(), value.to_owned()));
    assert_eq!(meta, HashMap::from(expected));

    let update = |name: &str, new: &str, peeled: &str| RefUpdate {
        name: name.into(),
        new_oid: new.into(),
        new_peeled: peeled.into(),
        ..Default::default()
    };
    let txn = RefTransaction {
        updates: vec![
            update(MAIN, &src.c3, ""),
            update("refs/tags/v", &tag, &src.c3),
        ],
        atomic: true,
        ..Default::default()
    };
    assert_eq!(log[0].txn.as_ref(), Some(&txn));

    let events = Logs::get().fetches(&url);
    assert_eq!(events.len(), 1, "{events:?}");
    let (place, event) = events[0].split_once("content fetch repo=").unwrap();
    let task = "task.run{repo=\"o/r\" task_kind=\"content-fetch\" task_id=";
    assert!(place.contains(task), "{place}");
    let (event, _) = event.split_once(" elapsed_ms=").unwrap();
    let bytes = &value["bytes"];
    let expected = format!(
        "o/r by=writer remote=\"{url}\" credential=\"none\" code=\"ok\" refs=2 attempts=1 \
         bytes={bytes} blobs_fetched=3 absent_count=3"
    );
    assert_eq!(event, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_step_of_a_fetch_starts_the_configured_git() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let dir = tempfile::tempdir().unwrap();
    let (binary, calls) = (dir.path().join("git"), dir.path().join("calls"));
    let text = format!(
        "echo \"$GIT_DIR $* \" >> '{}'\nexec git \"$@\"",
        calls.display()
    );
    script(&binary, &text);
    let (server, _handle) = empty_front(|c| c.git.binary = binary).await;
    fetch_c3(&server, &src, &url).await;

    let calls = std::fs::read_to_string(&calls).unwrap();
    let private = content_fetch::fetch_dir(&server.state.cfg);
    let private = private.to_str().unwrap();
    for name in ["init", "fetch", "cat-file", "pack-objects", "index-pack"] {
        let command = format!(" {name} ");
        let mut lines = calls.lines().filter(|line| line.contains(private));
        let found = lines.any(|line| format!(" {line}").contains(&command));
        assert!(found, "{name}: {calls}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_remote_learns_nothing_of_the_first_one() {
    let src = source();
    let (_first, first) = remote_with(&src, |_| {}).await;
    let (_second, second) = remote_with(&src, |_| {}).await;
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| c.git.binary = trace.git()).await;
    fetch_c3(&server, &src, &first).await;

    trace.clear();
    let side = entry("refs/heads/side", &src.s1, "", &src.s1);
    let value = fetch(&server, "r", &request(&second, &[side])).await;
    assert_eq!(value.unwrap()["refs"][0]["result"], "updated");
    let packets = trace.text();
    assert!(packets.contains(&format!("want {}", src.s1)), "{packets}");
    assert_eq!(trace.haves(), Vec::<String>::new());
    for known in [&src.c1, &src.c2, &src.c3] {
        assert!(!packets.contains(known.as_str()), "{packets}");
    }

    // Only the first remote proved these two commits.
    let refs = [
        entry("refs/heads/copy", &src.c3, "", &src.c3),
        entry("refs/heads/old", &src.c2, "", &src.c2),
    ];
    fetch(&server, "r", &request(&second, &refs)).await.unwrap();
    let ranges = [
        ["refs/heads/copy", &src.c3, "", ""],
        [MAIN, &src.c3, &src.c3, &first],
        ["refs/heads/old", &src.c2, "", ""],
        ["refs/heads/side", &src.s1, &src.s1, &second],
    ];
    let ranges = ranges.map(|range| range.map(ToOwned::to_owned));
    assert_eq!(record(&handle).await.ranges, ranges);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_names_below_the_staging_prefix_are_reserved() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let names = [
        "refs/heads/staging/x",
        "refs/staging-area/x",
        "refs/tags/staging/x",
    ];
    let refs = names.map(|name| entry(name, &src.c3, "", &src.c3));
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    for name in names {
        assert_eq!(ref_at(&handle, name).as_ref(), Some(&src.c3), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_deletes_the_fetch_directories_of_a_crashed_process() {
    let server = front_with(|cfg| {
        let old = content_fetch::fetch_dir(cfg).join("fetch-old");
        std::fs::create_dir_all(&old).unwrap();
        std::fs::write(old.join("pack"), "old").unwrap();
    })
    .await;
    assert!(content_fetch::fetch_dir(&server.state.cfg).is_dir());
    assert!(private_files(&server).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_request_contacts_no_host() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let before = manifest_bytes(&handle).await;
    let (silent, connections) = silent_remote().await;
    // The wrong entry is the second one: each entry is examined.
    let refs = [
        entry("refs/heads/new", &src.c4, "", &src.c4),
        entry(MAIN, &src.c5, &src.c4, &src.c4),
    ];
    let mut body = request(&silent, &refs);
    body["limits"] = json!({"timeout_seconds": 2});
    let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
    assert_eq!(status, 409, "{text}");
    assert!(text.starts_with("ref_conflict: refs/heads/main "), "{text}");
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_that_moves_during_a_fetch_is_named() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let (plain, waits) = ssh_scripts(dir.path());
    let (server, handle) = empty_front(|_| {}).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let first = direct_request(&url, &plain, fetch_ref(MAIN, &src.c3, "", &src.c3));
    let first = content_fetch::run(&server.state, &handle, first, &reporter);
    step("first fetch", Box::pin(first)).await.unwrap();

    // The ref that moves is the second one of the request.
    let mut second = direct_request(&url, &waits, fetch_ref(MAIN, &src.c4, &src.c3, &src.c3));
    let new = fetch_ref("refs/heads/new", &src.c4, "", &src.c4);
    second.refs.insert(0, new);
    let second = content_fetch::run(&server.state, &handle, second, &reporter);
    let other = async {
        wait_until("second call", || dir.path().join("waiting").exists()).await;
        let txn = ref_update(MAIN, &src.c3, &src.c2);
        let published = handle.publish_push_synced(None, txn, HashMap::new(), None);
        let published = step("move", published).await.unwrap();
        assert!(published.per_ref.iter().all(|(_, r)| r.is_ok()));
        std::fs::write(dir.path().join("go"), "").unwrap();
    };
    let (value, ()) = tokio::join!(step("second fetch", Box::pin(second)), other);
    let refused = value.unwrap_err();
    assert_eq!((refused.code, refused.status), ("ref_conflict", 409));
    assert!(refused.text.starts_with("refs/heads/main "), "{refused}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&src.c2));
    assert_eq!(ref_at(&handle, "refs/heads/new"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_reads_its_base_pack_from_the_store_starts_no_fetch() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
    compacted.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let before = manifest_bytes(&handle).await;
    let packs = handle.manifest().packs.clone();
    let all: u64 = packs.iter().map(|p| p.pack_size + p.idx_size).sum();

    // The packs do not fit, so this host reads the packs of the base from the store.
    let sibling = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = walgit_config::ByteSize::b(all - 1);
        c.content_fetch.private_hosts = vec!["127.0.0.1".into()];
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let copy = open(&sibling, "r").await;
    drop(step("sync", copy.sync()).await.unwrap());
    assert!(copy.serve_fits());
    assert_eq!(copy.remote_served().len(), packs.len());

    let (silent, connections) = silent_remote().await;
    let mut body = request(&silent, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    body["limits"] = json!({"timeout_seconds": 2});
    let (status, text) = fetch(&sibling, "r", &body).await.unwrap_err();
    assert_eq!(status, 503, "{text}");
    assert!(text.starts_with("wrong_host: "), "{text}");
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_objects_of_a_remote_are_refused() {
    let src = source();
    let work = src.dir.path();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let bare = dir.path().join("r.git");
    let entry = format!("100644 blob {}\t.git\n", src.a1);
    let tree = git(work, &["mktree"], &entry);
    let bad = git(work, &["commit-tree", "-m", "bad", &tree], "");
    let spec = format!("{bad}:refs/heads/bad");
    git(work, &["push", "-q", bare.to_str().unwrap(), &spec], "");
    // This remote does not have the parent of its commit.
    let from = format!("file://{}", bare.display());
    let args = ["clone", "-q", "--bare", "--depth=1", "--branch=side", &from];
    git(dir.path(), &[&args[..], &["shallow.git"]].concat(), "");
    let shallow = dir.path().join("shallow.git");
    for name in ["uploadpack.allowFilter", "uploadpack.allowAnySHA1InWant"] {
        git(&shallow, &["config", name, "true"], "");
    }
    let shallow = format!("ssh://git@localhost{}", shallow.display());
    let (ssh, _) = ssh_scripts(dir.path());
    let logs = Logs::get();

    for (name, url, tip, fsck, accepted) in [
        ("a wrong name in a tree", &url, &bad, true, false),
        ("the same without the check", &url, &bad, false, true),
        ("an absent parent", &shallow, &src.s1, true, false),
    ] {
        let (server, handle) = empty_front(|c| c.wal.fsck_objects = fsck).await;
        let before = manifest_bytes(&handle).await;
        let task = begin_fetch(&handle);
        let reporter = task.reporter();
        let req = direct_request(url, &ssh, fetch_ref(MAIN, tip, "", tip));
        let run = content_fetch::run(&server.state, &handle, req, &reporter);
        let result = step(name, Box::pin(run)).await;
        assert_eq!(result.is_ok(), accepted, "{name}");
        if let Err(e) = result {
            assert_eq!((e.code, e.status), ("remote_failed", 502), "{name}: {e}");
            assert_eq!(manifest_bytes(&handle).await, before, "{name}");
        }
    }
    let text = logs.text();
    let mut lines = text.lines();
    // Another test has the same defect in another tree.
    let object = format!("{tree}: hasDotgit");
    let cause = lines.find(|line| line.contains(&object)).unwrap();
    let event = "content fetch: the received objects are not valid";
    assert!(cause.contains(event), "{cause}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_runs_four_fetches_at_the_same_time() {
    let src = source();
    let (server, _handle) = empty_front(|_| {}).await;
    let (silent, connections) = silent_remote().await;
    let refs = [entry(MAIN, &src.c3, "", &src.c3)];
    let mut running = Vec::new();
    for name in ["a", "b", "c", "d"] {
        step("put repo", server.put_repo("o", name)).await.unwrap();
        let mut answer = send(&server, name, request(&silent, &refs).to_string()).await;
        task_id(&mut answer).await;
        running.push(answer);
    }
    let count = || connections.load(Ordering::SeqCst);
    wait_until("four connections", || count() == 4).await;

    // The wait for a place counts for the time limit.
    let mut body = request(&silent, &refs);
    body["limits"] = json!({"timeout_seconds": 1});
    let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
    assert_eq!(
        (status, text.as_str()),
        (504, "limit_exceeded: time limit reached")
    );
    assert_eq!(count(), 4);

    // The end of a fetch gives its place to the next one.
    let tasks = server.state.registry.tasks();
    assert_eq!(
        tasks.interrupt_where(|kind| kind == "content-fetch").len(),
        4
    );
    let mut fifth = send(&server, "r", request(&silent, &refs).to_string()).await;
    task_id(&mut fifth).await;
    wait_until("fifth connection", || count() == 5).await;
    tasks.interrupt_where(|kind| kind == "content-fetch");
    step("end of the fifth fetch", fifth.text()).await.unwrap();
    assert_eq!(count(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_text_of_a_failed_command_goes_only_to_the_log() {
    let src = source();
    // The input of the command is larger than a pipe, and the command does not read it.
    let work = src.dir.path();
    let commits = (0..1400).map(|n| {
        let time = 1_700_000_000 + n;
        format!("commit refs/heads/many\ncommitter T <t@example.invalid> {time} +0000\ndata 0\n\n")
    });
    git(
        work,
        &["fast-import", "--quiet"],
        &commits.collect::<String>(),
    );
    let ids = git(work, &["rev-list", "--reverse", "many"], "");
    let ids: Vec<_> = ids.lines().collect();
    let (starts, tips) = ids.split_at(700);
    let refs = starts.iter().zip(tips).enumerate();
    let refs = refs.map(|(n, (start, tip))| entry(&format!("refs/heads/{n}"), tip, "", start));
    let refs: Vec<_> = refs.collect();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(work, &["push", "-q", &url, "many"], "");
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("git");
    let text = "case \"$*\" in *'--batch-check=%(objectname)'*)\n\
                echo 'text of the command' >&2\nexit 3 ;;\nesac\nexec git \"$@\"";
    script(&binary, text);
    let (server, handle) = empty_front(|c| c.git.binary = binary).await;
    let before = manifest_bytes(&handle).await;
    let answer = fetch(&server, "r", &request(&url, &refs)).await;
    let (status, text) = answer.unwrap_err();
    assert_eq!((status, text.as_str()), (500, "internal: internal error"));
    assert!(Logs::get().text().contains("text of the command"));
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_does_not_wait_for_a_derived_history_pack() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let base = handle.manifest().packs[0].checksum.clone();
    let id = oid(&base);
    let history = handle.local().write_history_pack(&id);
    let history = step("write history pack", history).await.unwrap();
    let pack = handle.local().pack_path(&history.checksum);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 2, Some(base));
    step("add history pack", added).await.unwrap();

    // On a second host the download of this pack does not end before the fetch.
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    let link = FaultStore::new(server.store.clone(), "second", 1);
    let gate = link.gate_next("get", &history.checksum.to_string());
    let state = step("state", AppState::new(Arc::new(cfg), link.clone())).await;
    let state = state.unwrap();
    let id = RepoId::new("o", "r").unwrap();
    let copy = step("open", state.registry.open(&id)).await.unwrap();
    drop(step("sync", copy.sync()).await.unwrap());
    step("download", gate.entered()).await;
    assert!(!copy.local().pack_path(&history.checksum).exists());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front = format!("http://{}", listener.local_addr().unwrap());
    let app = walgit_server::router(state);
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    let body = request(&url, &[entry(MAIN, &src.c4, &src.c3, &src.c3)]);
    let value = fetch_at(&front, "r", &body).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "updated");
    assert!(!copy.local().pack_path(&history.checksum).exists());
    gate.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_cannot_increase_the_limits_of_the_host() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let limits = json!({"max_bytes": 1_073_741_824, "timeout_seconds": 600});
    let refs = [entry(MAIN, &src.c3, "", &src.c3)];

    let small = |c: &mut Config| c.content_fetch.max_bytes = walgit_config::ByteSize::b(1);
    let (server, handle) = empty_front(small).await;
    let before = manifest_bytes(&handle).await;
    let mut body = request(&url, &refs);
    body["limits"] = limits.clone();
    let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
    assert_eq!(
        (status, text.as_str()),
        (413, "limit_exceeded: size limit reached")
    );
    assert_eq!(manifest_bytes(&handle).await, before);

    let (silent, connections) = silent_remote().await;
    // The limit includes the start of `git`, which can be slow on a loaded host.
    let short = |c: &mut Config| c.content_fetch.timeout = Duration::from_secs(5);
    let (server, handle) = empty_front(short).await;
    let before = manifest_bytes(&handle).await;
    let mut body = request(&silent, &refs);
    body["limits"] = limits;
    let (status, text) = fetch(&server, "r", &body).await.unwrap_err();
    assert_eq!(
        (status, text.as_str()),
        (504, "limit_exceeded: time limit reached")
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(manifest_bytes(&handle).await, before);
}

const STAGED: &str = "refs/staging/heads/main";

fn accept(mut entry: Value) -> Value {
    entry["rewrite"] = json!("accept");
    entry
}

fn results(value: &Value) -> Vec<&str> {
    let refs = value["refs"].as_array().unwrap().iter();
    refs.map(|r| r["result"].as_str().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewritten_branch_waits_until_the_caller_accepts_it() {
    let src = source();
    let new_blob = blob(&src, &src.r1, "a.txt");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let ranges = record(&handle).await.ranges;

    let staged = request(&url, &[entry(MAIN, &src.r1, &src.c3, &src.c3)]);
    let value = fetch(&server, "r", &staged).await.unwrap();
    let result = json!([{"name": MAIN, "sha": src.r1, "result": "staged"}]);
    assert_eq!(value["refs"], result);
    assert_eq!(value["blobs_fetched"], 0);
    assert_eq!(value["absent_count"], 4);
    let absent = [src.a1.as_str(), &src.a2, &src.old1, &new_blob];
    let tips = [src.c3.as_str(), &src.r1];
    for maintained in [false, true] {
        if maintained {
            for flags in [&[][..], &["connectivity"]] {
                let (found, _) = audit(&server.state, &handle, flags).await;
                assert_eq!((found.problems, found.missing.len()), (0, 0));
            }
            let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
            compacted.unwrap();
        }
        let saved = record(&handle).await;
        assert_eq!(saved.absent, sorted(&absent), "{maintained}");
        assert_eq!(saved.ranges, ranges, "{maintained}");
        assert_eq!(objects(&handle), reachable(&src, &tips, &absent));
        assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&src.c3));
        assert_eq!(ref_at(&handle, STAGED).as_ref(), Some(&src.r1));
    }

    // The same request again changes nothing.
    let before = manifest_bytes(&handle).await;
    let value = fetch(&server, "r", &staged).await.unwrap();
    assert_eq!(
        (results(&value), &value["seq"]),
        (vec!["staged"], &json!(0))
    );
    let wrong = entry(MAIN, &src.r1, &src.c2, &src.r1);
    for wrong in [wrong.clone(), accept(wrong)] {
        let failed = fetch(&server, "r", &request(&url, &[wrong])).await;
        let (status, text) = failed.unwrap_err();
        assert_eq!(status, 409, "{text}");
        assert!(text.starts_with("ref_conflict: refs/heads/main "), "{text}");
    }
    assert_eq!(manifest_bytes(&handle).await, before);

    let accepted = accept(entry(MAIN, &src.r1, &src.c3, &src.r1));
    let accepted = request(&url, &[accepted]);
    let value = fetch(&server, "r", &accepted).await.unwrap();
    assert_eq!(results(&value), ["updated"]);
    assert_eq!(value["blobs_fetched"], 1);
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&absent[..3]));
    // `r1` was here before this fetch, which thus does not prove that the remote has it.
    let range = [MAIN, &src.r1, &src.c3, &url].map(ToOwned::to_owned);
    assert_eq!(saved.ranges, [range]);
    assert_eq!(objects(&handle), reachable(&src, &tips, &absent[..3]));
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&src.r1));
    assert_eq!(ref_at(&handle, STAGED), None);
    let (found, _) = audit(&server.state, &handle, &["connectivity"]).await;
    assert_eq!((found.problems, found.missing.len()), (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staging_ref_ends_when_its_branch_moves() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let (c2, c3, c4, r1) = (&src.c2, &src.c3, &src.c4, &src.r1);
    // An older commit is also a rewrite.
    let steps = [
        (entry(MAIN, r1, c3, c3), "staged", c3, Some(r1)),
        (entry(MAIN, c3, c3, c3), "unchanged", c3, Some(r1)),
        (entry(MAIN, c2, c3, c3), "staged", c3, Some(c2)),
        (entry(MAIN, c4, c3, c3), "updated", c4, None),
    ];
    for (n, (body, result, main, staged)) in (1..).zip(steps) {
        let value = fetch(&server, "r", &request(&url, &[body])).await.unwrap();
        assert_eq!(results(&value), [result], "step {n}");
        drop(step("sync", handle.sync()).await.unwrap());
        assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(main), "step {n}");
        assert_eq!(ref_at(&handle, STAGED).as_ref(), staged, "step {n}");
    }

    // The branch goes away while a rewrite waits, and then it comes back.
    let staged = request(&url, &[entry(MAIN, r1, c4, c4)]);
    fetch(&server, "r", &staged).await.unwrap();
    let deleted = handle.publish_push_synced(None, ref_update(MAIN, c4, ""), HashMap::new(), None);
    step("delete", deleted).await.unwrap();
    let new = request(&url, &[entry(MAIN, c3, "", c3)]);
    let value = fetch(&server, "r", &new).await.unwrap();
    assert_eq!(results(&value), ["updated"]);
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(c3));
    assert_eq!(ref_at(&handle, STAGED), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tag_moves_only_with_accept() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let (tag, staging) = ("refs/tags/v", "refs/staging/tags/v");
    let new = request(&url, &[entry(tag, &src.c3, "", &src.c3)]);
    fetch(&server, "r", &new).await.unwrap();
    // `c4` is a descendant of `c3`, so a branch moves here without `accept`.
    let moved = entry(tag, &src.c4, &src.c3, &src.c4);
    let steps = [
        (moved.clone(), "staged", &src.c3, Some(&src.c4)),
        (accept(moved), "updated", &src.c4, None),
    ];
    for (body, result, present, staged) in steps {
        let value = fetch(&server, "r", &request(&url, &[body])).await.unwrap();
        assert_eq!(results(&value), [result]);
        drop(step("sync", handle.sync()).await.unwrap());
        assert_eq!(ref_at(&handle, tag).as_ref(), Some(present), "{result}");
        assert_eq!(ref_at(&handle, staging).as_ref(), staged, "{result}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ref_policy_applies_to_a_rewrite_and_to_its_staging_ref() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let other = "refs/heads/other";
    let refs = [MAIN, other].map(|name| entry(name, &src.c3, "", &src.c3));
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    let refused = async |refs: &[Value], name: &str| {
        let before = manifest_bytes(&handle).await;
        let failed = fetch(&server, "r", &request(&url, refs)).await;
        assert_eq!(
            failed.unwrap_err(),
            (403, format!("policy_refused: {name}"))
        );
        assert_eq!(manifest_bytes(&handle).await, before);
    };
    let passes = async |entry: Value, result: &str| {
        let value = fetch(&server, "r", &request(&url, &[entry])).await.unwrap();
        assert_eq!(results(&value), [result]);
    };

    put_policy(&server, &[MAIN], &["force-push"]).await;
    let staged = entry(MAIN, &src.r1, &src.c3, &src.c3);
    passes(staged.clone(), "staged").await;
    // The protected branch is the second one: each rewrite is examined.
    let both = [other, MAIN].map(|name| accept(entry(name, &src.r1, &src.c3, &src.r1)));
    refused(&both, MAIN).await;

    // The staging ref exists now, so another commit moves it.
    put_policy(&server, &["refs/staging/**"], &["force-push"]).await;
    let older = entry(MAIN, &src.c2, &src.c3, &src.c3);
    refused(std::slice::from_ref(&older), STAGED).await;
    put_policy(&server, &["refs/staging/**"], &["delete"]).await;
    let forward = entry(MAIN, &src.c4, &src.c3, &src.c3);
    refused(std::slice::from_ref(&forward), STAGED).await;
    passes(older, "staged").await;

    // A fast-forward is not a force.
    put_policy(&server, &[MAIN], &["force-push"]).await;
    passes(forward, "updated").await;
}

struct Staging {
    src: Source,
    url: String,
    /// Its drop deletes the files that `handle` reads.
    _server: Server,
    handle: Arc<RepoHandle>,
    outcome: Result<Value, content_fetch::FetchFailure>,
}

/// `main` is at `c3`, and a fetch creates a branch and stages `r1`. The ref `name` moves
/// from `old` to `c2` before the publish.
async fn stage_while(name: &str, old: impl Fn(&Source) -> &str) -> Staging {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let bare = dir.path().join("r.git");
    let spec = format!("{}:refs/heads/rewrite", src.r1);
    git(
        src.dir.path(),
        &["push", "-q", bare.to_str().unwrap(), &spec],
        "",
    );
    let (plain, waits) = ssh_scripts(dir.path());
    let (server, handle) = empty_front(|_| {}).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let first = direct_request(&url, &plain, fetch_ref(MAIN, &src.c3, "", &src.c3));
    let first = content_fetch::run(&server.state, &handle, first, &reporter);
    step("first fetch", Box::pin(first)).await.unwrap();

    // Only the first ref needs contents, and the script waits before it sends them.
    let mut second = direct_request(&url, &waits, fetch_ref(MAIN, &src.r1, &src.c3, &src.c3));
    let new = fetch_ref("refs/heads/new", &src.c4, "", &src.c4);
    second.refs.insert(0, new);
    let second = content_fetch::run(&server.state, &handle, second, &reporter);
    let other = async {
        wait_until("second call", || dir.path().join("waiting").exists()).await;
        let txn = ref_update(name, old(&src), &src.c2);
        let published = handle.publish_push_synced(None, txn, HashMap::new(), None);
        let published = step("move", published).await.unwrap();
        assert!(published.per_ref.iter().all(|(_, r)| r.is_ok()));
        std::fs::write(dir.path().join("go"), "").unwrap();
    };
    let (value, ()) = tokio::join!(step("second fetch", Box::pin(second)), other);
    drop(step("sync", handle.sync()).await.unwrap());
    task.finish_ok("done", None);
    Staging {
        src,
        url,
        _server: server,
        handle,
        outcome: value.map(Option::unwrap),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_that_moves_stops_the_staging_of_its_rewrite() {
    let staging = stage_while(MAIN, |src| &src.c3).await;
    let (src, handle) = (&staging.src, &staging.handle);
    let refused = staging.outcome.unwrap_err();
    assert_eq!((refused.code, refused.status), ("ref_conflict", 409));
    assert!(refused.text.starts_with("refs/heads/main "), "{refused}");
    assert_eq!(ref_at(handle, MAIN).as_ref(), Some(&src.c2));
    assert_eq!(ref_at(handle, STAGED), None);
    assert_eq!(ref_at(handle, "refs/heads/new"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staging_ref_that_moves_during_a_fetch_is_read_again() {
    let staging = stage_while(STAGED, |_| "").await;
    let (src, url, handle) = (&staging.src, &staging.url, &staging.handle);
    let value = staging.outcome.unwrap();
    assert_eq!(results(&value), ["updated", "staged"]);
    assert_eq!(ref_at(handle, MAIN).as_ref(), Some(&src.c3));
    assert_eq!(ref_at(handle, STAGED).as_ref(), Some(&src.r1));
    assert_eq!(ref_at(handle, "refs/heads/new").as_ref(), Some(&src.c4));
    let main = [MAIN, &src.c3, &src.c3, url].map(ToOwned::to_owned);
    let new = ["refs/heads/new", &src.c4, &src.c4, url].map(ToOwned::to_owned);
    assert_eq!(record(handle).await.ranges, [main, new]);
    let events = Logs::get().fetches(url);
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(events[1].contains(" attempts=2 "), "{events:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_path_list_does_not_ask_for_the_replaced_history() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let bare = dir.path().join("r.git");
    let spec = format!("{}:refs/heads/rewrite", src.r1);
    git(
        src.dir.path(),
        &["push", "-q", bare.to_str().unwrap(), &spec],
        "",
    );
    let ssh = dir.path().join("ssh");
    script(&ssh, SSH_SCRIPT);
    let (server, handle) = empty_front(|_| {}).await;
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let go = |r: FetchRef, paths: &[&str]| {
        let mut req = direct_request(&url, &ssh, r);
        req.paths = Some(paths.iter().map(ToString::to_string).collect());
        let run = content_fetch::run(&server.state, &handle, req, &reporter);
        step("run", Box::pin(run))
    };
    let list = ["*", "!b.txt"];
    let staged = fetch_ref(MAIN, &src.r1, &src.c3, &src.c3);
    let mut accepted = fetch_ref(MAIN, &src.r1, &src.c3, &src.r1);
    accepted.rewrite = Rewrite::Accept;
    for r in [fetch_ref(MAIN, &src.c3, "", &src.c3), staged, accepted] {
        go(r, &list).await.unwrap();
    }
    let range = [MAIN, &src.r1, &src.c3, &url].map(ToOwned::to_owned);
    let saved = record(&handle).await;
    assert_eq!(saved.ranges, [range]);
    let absent = [src.a1.as_str(), &src.a2, &src.b3, &src.old1];
    assert_eq!(saved.absent, sorted(&absent));

    // The remote deletes the replaced history. Only `c3` has the file `b.txt`.
    git(&bare, &["update-ref", "-d", "refs/keep/all"], "");
    git(&bare, &["repack", "-adq"], "");
    git(&bare, &["prune", "--expire=now"], "");
    let present = git(
        &bare,
        &["cat-file", "--batch-check"],
        &format!("{}\n", src.b3),
    );
    assert!(present.ends_with(" missing"), "{present}");

    let side = fetch_ref("refs/heads/side", &src.s1, "", &src.s1);
    let value = go(side, &["*"]).await.unwrap().unwrap();
    assert_eq!(value["blobs_fetched"], 3);
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&[&src.a2, &src.b3]));
    assert_eq!(saved.paths, ["*"]);
}

/// An upstream that ends each connection. Returns its URL and the number of
/// connections.
async fn closing_upstream() -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/r.git", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let opened = connections.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            opened.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (url, connections)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upstream_follow_refuses_a_repository_with_a_record() {
    let logs = Logs::get();
    let src = source();
    let (url, connections) = closing_upstream().await;
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.upstream.git = Some(url);
        c.upstream.follow = vec![MAIN.into()];
    });
    let server = step("start", started).await.unwrap();
    let handle = store_with(&server, &src, "a-recorded-follower", &[&src.a1]).await;
    permit(&handle, MAIN, &src.c3, &[&src.a1], &[]).await;
    let before = manifest_bytes(&handle).await;

    let round = walgit_server::follow::run_pass(&server.state);
    let report = step("round", round).await.unwrap();
    assert_eq!((report.repos, report.failed), (0, 0));
    let text = logs.text();
    let warned = text.lines().any(|line| {
        line.contains("WARN")
            && line.contains("o/a-recorded-follower")
            && line.contains("absent-blob record")
    });
    assert!(warned, "the round gave no warning");
    for flags in [&[][..], &["prefetched"][..]] {
        let (result, _) = op(&server.state, "a-recorded-follower", "follow", flags).await;
        let error = result.unwrap_err();
        assert!(error.contains("has an absent-blob record"), "{error}");
    }
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);

    // The round continues with the next repository, which has no record.
    store_with(&server, &src, "b-plain-follower", &[]).await;
    let round = walgit_server::follow::run_pass(&server.state);
    let report = step("second round", round).await.unwrap();
    assert_eq!(report.repos, 1);
    assert!(connections.load(Ordering::SeqCst) > 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

// ---------------------------------------------------------------------------
// Push to a repository with a record
// ---------------------------------------------------------------------------

const WS: &str = "refs/heads/ws";
const NEXT: &str = "refs/heads/next";

/// `main` of `o/r` is at `c3`, and the list excludes images.
async fn front_without_images(
    src: &Source,
    tweak: impl FnOnce(&mut Config),
) -> (Server, Arc<RepoHandle>) {
    let (_remote, url) = remote_with(src, |_| {}).await;
    let (server, handle) = empty_front(tweak).await;
    let mut body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    body["paths"] = json!(["**", "!*.png"]);
    fetch(&server, "r", &body).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    (server, handle)
}

/// Commits the files on `parent`. A file without a text is deleted.
fn commit_files(src: &Source, parent: &str, files: &[(&str, Option<&str>)]) -> String {
    let work = src.dir.path();
    git(work, &["checkout", "-q", "--detach", parent], "");
    for (name, text) in files {
        match text {
            Some(text) => std::fs::write(work.join(name), text).unwrap(),
            None => std::fs::remove_file(work.join(name)).unwrap(),
        }
    }
    git(work, &["add", "-A"], "");
    git(work, &["commit", "-q", "-m", "files"], "");
    git(work, &["rev-parse", "HEAD"], "")
}

/// A normal `git push`. The text has the messages for the user.
fn push(src: &Source, url: &str, specs: &[&str]) -> Result<String, String> {
    let mut command = Command::new("git");
    command.args(["push", url]).args(specs);
    let out = command.current_dir(src.dir.path()).output().unwrap();
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    if out.status.success() {
        Ok(text)
    } else {
        Err(text)
    }
}

/// A pack for the lines of `input`.
fn pack_in(dir: &Path, args: &[&str], input: &str) -> Vec<u8> {
    let mut list = tempfile::tempfile().unwrap();
    list.write_all(input.as_bytes()).unwrap();
    list.rewind().unwrap();
    let out = Command::new("git")
        .args(["pack-objects", "-q", "--stdout"])
        .args(args)
        .current_dir(dir)
        .stdin(list)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    out.stdout
}

fn pack_for(src: &Source, args: &[&str], input: &str) -> Vec<u8> {
    pack_in(src.dir.path(), args, input)
}

/// The objects that `tip` adds to `base`, without `omit`.
fn pack_without(src: &Source, tip: &str, base: &str, omit: &[&str]) -> Vec<u8> {
    let hidden = format!("^{base}");
    let args = ["rev-list", "--objects", "--no-object-names", tip, &hidden];
    let ids = git(src.dir.path(), &args, "");
    let kept: Vec<&str> = ids.lines().filter(|id| !omit.contains(id)).collect();
    assert_eq!(ids.lines().count(), kept.len() + omit.len());
    pack_for(src, &[], &(kept.join("\n") + "\n"))
}

/// Each command is a ref, its old ID and its new ID. An empty ID is the zero ID.
fn push_body_with(caps: &str, commands: &[(&str, &str, &str)], pack: &[u8]) -> Vec<u8> {
    let zero = "0".repeat(40);
    let id = |hex: &str| {
        if hex.is_empty() {
            zero.clone()
        } else {
            hex.to_owned()
        }
    };
    let mut body = Vec::new();
    for (n, (name, old, new)) in commands.iter().enumerate() {
        let first = if n == 0 { caps } else { "" };
        let line = format!("{} {} {name}{first}\n", id(old), id(new));
        write!(body, "{:04x}{line}", line.len() + 4).unwrap();
    }
    body.extend_from_slice(b"0000");
    body.extend_from_slice(pack);
    body
}

fn push_body(commands: &[(&str, &str, &str)], pack: &[u8]) -> Vec<u8> {
    push_body_with("\0report-status agent=raw/1", commands, pack)
}

const SIDE_BAND: &str = "\0report-status side-band-64k agent=raw/1";
const HEARTBEAT: &[u8] = b"0005\x01";

fn has_heartbeat(bytes: &[u8]) -> bool {
    bytes.windows(HEARTBEAT.len()).any(|part| part == HEARTBEAT)
}

/// The data of band 1. It panics if a packet is not complete.
fn band_1(mut bytes: &[u8]) -> String {
    let mut data = Vec::new();
    while !bytes.is_empty() {
        let length = std::str::from_utf8(&bytes[..4]).unwrap();
        let length = usize::from_str_radix(length, 16).unwrap().max(4);
        if length > 4 && bytes[4] == 1 {
            data.extend_from_slice(&bytes[5..length]);
        }
        bytes = &bytes[length..];
    }
    String::from_utf8(data).unwrap()
}

fn push_request(base: &str, name: &str, body: Vec<u8>) -> reqwest::RequestBuilder {
    reqwest::Client::new()
        .post(format!("{base}/o/{name}.git/git-receive-pack"))
        .header("Content-Type", "application/x-git-receive-pack-request")
        .body(body)
}

async fn push_report(request: reqwest::RequestBuilder) -> String {
    let answer = step("send push", request.send()).await.unwrap();
    assert_eq!(answer.status(), 200);
    step("read report", answer.text()).await.unwrap()
}

/// The report of the server for a raw push.
async fn send_push(base: &str, name: &str, body: Vec<u8>) -> String {
    push_report(push_request(base, name, body)).await
}

/// Without its guard, a push does not keep the packs, so it reads the target of a tag
/// before the release. Other servers show the target only from the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_during_a_push_does_not_hide_the_target_of_a_tag() {
    for guarded in [false, true] {
        let src = source();
        let (server, handle) = empty_front(|c| {
            c.cache.disk_high_watermark = f64::MIN_POSITIVE;
            c.cache.evict_idle_after = Duration::ZERO;
            // Its pin also keeps the packs.
            c.git.commit_graph = false;
            // The walk of the check loads the index with the target.
            c.wal.check_connectivity = false;
        })
        .await;
        let work = src.dir.path();
        git(work, &["tag", "-a", "-m", "v1", "v1", &src.c3], "");
        let tag = git(work, &["rev-parse", "refs/tags/v1"], "");
        let url = server.repo_url("o", "r");
        for spec in [&format!("{}:{MAIN}", src.c3), "v1:refs/tags/old"] {
            git(work, &["push", "-q", &url, spec], "");
        }
        if guarded {
            permit(&handle, "refs/heads/next", &src.c3, &[], &[]).await;
        }
        drop(step("sync", handle.sync()).await.unwrap());
        let manifest = handle.manifest();
        assert_eq!(manifest.packs.len(), 2);
        assert_eq!(manifest.absent_blobs.is_some(), guarded);

        let body = push_body(&[("refs/tags/new", "", &tag)], &pack_for(&src, &[], ""));
        let push = send_push(&server.base_url, "r", body);
        let commits = &manifest.packs[0].checksum;
        let push = harness::evict_in_each_lookup(&server, &handle, commits, push);
        let report = step("push", push).await.unwrap();
        assert!(report.contains("ok refs/tags/new"), "{report}");
        let log = step("read log", handle.read_log(1, None)).await.unwrap();
        let updates = &log.last().unwrap().txn.as_ref().unwrap().updates;
        assert_eq!(updates[0].name, "refs/tags/new");
        assert_eq!(updates[0].new_peeled, src.c3, "guarded: {guarded}");
    }
}

/// The keys in the store with this extension.
async fn stored_keys(handle: &RepoHandle, extension: &str) -> Vec<String> {
    let metas: Vec<_> = handle.store().list("", None).collect().await;
    let keys = metas.into_iter().map(|meta| meta.unwrap().key);
    keys.filter(|key| Path::new(key).extension().is_some_and(|e| e == extension))
        .collect()
}

/// The IDs of each pack in the store, also of a pack that no manifest names.
async fn stored_ids(handle: &RepoHandle) -> Vec<String> {
    let indexes = stored_keys(handle, "idx").await;
    assert_eq!(stored_keys(handle, "pack").await.len(), indexes.len());
    let mut ids = Vec::new();
    for key in &indexes {
        let (_, bytes) = handle.store().get_bytes(key).await.unwrap().unwrap();
        let mut index = tempfile::tempfile().unwrap();
        index.write_all(&bytes).unwrap();
        index.rewind().unwrap();
        // The repository gives the object format.
        let mut show = Command::new("git");
        show.current_dir(handle.local().path()).arg("show-index");
        let shown = show.stdin(index).output();
        let shown = String::from_utf8(shown.unwrap().stdout).unwrap();
        let shown = shown
            .lines()
            .map(|line| line.split(' ').nth(1).unwrap().to_owned());
        ids.extend(shown);
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The names of the attempts and of the temporary packs in the cache.
fn push_files(server: &Server, handle: &RepoHandle) -> Vec<String> {
    let dirs = [
        server.state.cfg.cache.dir.join(".push"),
        handle.local().path().join("objects/pack"),
        handle.local().path().to_path_buf(),
    ];
    let entries = dirs.iter().filter_map(|dir| std::fs::read_dir(dir).ok());
    let names = entries.flatten().map(|e| e.unwrap().file_name());
    names
        .map(|name| name.into_string().unwrap())
        .filter(|name| {
            ["push-", "tmp-", "walgit-ingest-"]
                .iter()
                .any(|p| name.starts_with(p))
        })
        .collect()
}

/// Two commits on `c3` that add images. The second one deletes `logo.png`.
struct Images {
    q1: String,
    q2: String,
    logo: String,
    upper: String,
    /// The contents that an allowed path has.
    allowed: Vec<String>,
}

fn images(src: &Source, upper: &str) -> Images {
    let first = [
        ("logo.png", Some("image 1\n")),
        ("B.PNG", Some(upper)),
        ("b.txt", Some("b of the push\n")),
        ("same.txt", Some("equal\n")),
        ("same.png", Some("equal\n")),
    ];
    let q1 = commit_files(src, &src.c3, &first);
    let q2 = commit_files(src, &q1, &[("logo.png", None)]);
    Images {
        logo: blob(src, &q1, "logo.png"),
        upper: blob(src, &q1, "B.PNG"),
        allowed: vec![blob(src, &q1, "b.txt"), blob(src, &q1, "same.png")],
        q1,
        q2,
    }
}

fn has(ids: &[String], id: &str) -> bool {
    ids.iter().any(|line| line.starts_with(id))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_stores_no_excluded_content() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let new = images(&src, "image 2\n");
    let spec = format!("{}:{WS}", new.q2);
    push(&src, &server.repo_url("o", "r"), &[&spec]).unwrap();

    let saved = record(&handle).await;
    assert_eq!(ref_at(&handle, WS).as_ref(), Some(&new.q2));
    let sibling = server.start_sibling_with(|c| c.cache.mode = walgit_config::CacheMode::Disk);
    let sibling = step("start sibling", sibling).await.unwrap();
    let copy = open(&sibling, "r").await;
    let places = [
        ("serving copy", objects(&handle)),
        ("store", stored_ids(&handle).await),
        ("second server", objects(&copy)),
    ];
    for (place, ids) in &places {
        for excluded in [&new.logo, &new.upper] {
            assert!(!has(ids, excluded), "{place} has {excluded}");
            assert!(saved.absent.contains(excluded), "{saved:?}");
        }
        for allowed in new.allowed.iter().chain([&new.q1, &new.q2]) {
            assert!(has(ids, allowed), "{place} does not have {allowed}");
            assert!(!saved.absent.contains(allowed), "{saved:?}");
        }
    }
    let tree = format!("/o/r/api/tree/{}", new.q1);
    let tree = step("read tree", server.get_text(&tree, &[])).await;
    let tree = tree.unwrap();
    assert!(
        tree.contains("\"logo.png\"") && tree.contains(&new.logo),
        "{tree}"
    );

    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    let (compacted, _) = op(&server.state, "r", "compact", &["force"]).await;
    compacted.unwrap();
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    assert_eq!(record(&handle).await, saved);

    // A repository without a record stores each content.
    step("put repo", server.put_repo("o", "plain"))
        .await
        .unwrap();
    push(&src, &server.repo_url("o", "plain"), &[&spec]).unwrap();
    let plain = open(&server, "plain").await;
    let ids = stored_ids(&plain).await;
    assert!(has(&ids, &new.logo) && has(&ids, &new.upper));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_or_stopped_push_changes_nothing() {
    use tokio::io::AsyncWriteExt;

    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let url = server.repo_url("o", "r");
    let new = images(&src, "image 2\n");
    push(&src, &url, &[&format!("{}:{WS}", new.q2)]).unwrap();
    let before = manifest_bytes(&handle).await;

    // An allowed path now names a content that the push before left out.
    let files = [("B.PNG", None), ("B.txt", Some("image 2\n"))];
    let q3 = commit_files(&src, &new.q2, &files);
    let error = push(&src, &url, &[&format!("{q3}:{WS}")]).unwrap_err();
    assert!(error.contains("[remote rejected]"), "{error}");
    assert!(error.contains(&new.upper), "{error}");
    assert_eq!(manifest_bytes(&handle).await, before);

    put_policy(&server, &["refs/heads/locked"], &["create"]).await;
    let policy = manifest_bytes(&handle).await;
    let q4 = commit_files(&src, &new.q2, &[("b.txt", Some("b of a refused push\n"))]);
    let error = push(&src, &url, &[&format!("{q4}:refs/heads/locked")]).unwrap_err();
    assert!(error.contains("[remote rejected]"), "{error}");

    let pack = pack_for(&src, &["--revs"], &format!("{q4}\n^{}\n", new.q2));
    let body = push_body(&[(WS, &new.q2, &q4)], &pack);
    let mut stream = tokio::net::TcpStream::connect(server.base_url.trim_start_matches("http://"))
        .await
        .unwrap();
    let head = format!(
        "POST /o/r.git/git-receive-pack HTTP/1.1\r\nHost: walgit\r\n\
         Content-Type: application/x-git-receive-pack-request\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body[..body.len() - 30]).await.unwrap();
    wait_until("the push starts", || {
        !push_files(&server, &handle).is_empty()
    })
    .await;
    drop(stream);
    wait_until("the push ends", || push_files(&server, &handle).is_empty()).await;
    assert_eq!(manifest_bytes(&handle).await, policy);
    assert!(!has(&stored_ids(&handle).await, &q4));
    assert!(!has(&objects(&handle), &q4));
}

/// The first advertisement of a service, without protocol v2.
async fn advertised(server: &Server, name: &str, service: &str) -> String {
    let path = format!("/o/{name}.git/info/refs?service={service}");
    step("read refs", server.get_text(&path, &[]))
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edit_of_an_excluded_file_needs_no_thin_pack() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let url = server.repo_url("o", "r");
    let mut random = vec![0; 45_000];
    std::io::Read::read_exact(
        &mut std::fs::File::open("/dev/urandom").unwrap(),
        &mut random,
    )
    .unwrap();
    // 60,000 characters that no compression and no other file makes small.
    let text = base64::engine::general_purpose::STANDARD.encode(random);
    let new = images(&src, &text);
    push(&src, &url, &[&format!("{}:{WS}", new.q2)]).unwrap();

    let edited = commit_files(
        &src,
        &new.q2,
        &[("B.PNG", Some(&format!("{text}\nline\n")))],
    );
    push(&src, &url, &[&format!("{edited}:{WS}")]).unwrap();
    let saved = record(&handle).await;
    let edited_png = blob(&src, &edited, "B.PNG");
    assert!(saved.absent.contains(&edited_png), "{saved:?}");
    assert!(!has(&stored_ids(&handle).await, &edited_png));

    let (fetch, receive) = ("git-upload-pack", "git-receive-pack");
    assert!(advertised(&server, "r", receive).await.contains(" no-thin"));
    // A fetch can get a thin pack.
    let for_fetch = advertised(&server, "r", fetch).await;
    assert!(for_fetch.contains(WS), "{for_fetch}");
    assert!(!for_fetch.contains("no-thin"), "{for_fetch}");
    step("put repo", server.put_repo("o", "plain"))
        .await
        .unwrap();
    let plain = advertised(&server, "plain", receive).await;
    assert!(!plain.contains("no-thin"), "{plain}");
}

/// `git` with a bitmap leaves out each object that the old commits have at any path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_brings_back_old_contents_or_is_refused() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let files = [("a.txt", Some("a1\n")), ("old.txt", Some("old1\n"))];
    let p1 = commit_files(&src, &src.c3, &files);
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "--bare"], "");
    let target = dir.path().to_str().unwrap();
    let to_clone = |spec: String| git(src.dir.path(), &["push", "-q", target, &spec], "");
    to_clone(format!("{}:{MAIN}", src.c3));
    git(dir.path(), &["repack", "-adbq"], "");
    let packs = std::fs::read_dir(dir.path().join("objects/pack")).unwrap();
    let mut names = packs.map(|e| e.unwrap().file_name().into_string().unwrap());
    assert!(names.any(|name| name.ends_with(".bitmap")));
    to_clone(format!("{p1}:{WS}"));

    let input = format!("{p1}\n^{}\n", src.c3);
    let args = ["--revs", "--no-use-bitmap-index"];
    let full = pack_in(dir.path(), &args, &input);
    let small = pack_in(dir.path(), &["--revs"], &input);
    assert_eq!(
        (&full[8..12], &small[8..12]),
        (&[0, 0, 0, 4][..], &[0, 0, 0, 2][..])
    );

    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let old = record(&handle).await;
    assert_eq!(old.absent, sorted(&[&src.a1, &src.a2, &src.old1]));
    let report = send_push(&server.base_url, "r", push_body(&[(WS, "", &p1)], &full)).await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&[&src.a2]));
    assert_eq!((&saved.ranges, &saved.paths), (&old.ranges, &old.paths));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    let (compacted, _) = op(&server.state, "r", "compact", &["force"]).await;
    compacted.unwrap();
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    let sibling = server.start_sibling_with(|c| c.cache.mode = walgit_config::CacheMode::Disk);
    let sibling = step("start sibling", sibling).await.unwrap();
    let copy = open(&sibling, "r").await;
    let tips = [src.c3.as_str(), &p1];
    assert_eq!(objects(&copy), reachable(&src, &tips, &[&src.a2]));

    let (server, handle) = empty_front(|_| {}).await;
    fetch_c3(&server, &src, &url).await;
    let before = manifest_bytes(&handle).await;
    let report = send_push(&server.base_url, "r", push_body(&[(WS, "", &p1)], &small)).await;
    assert!(report.contains(&format!("ng {WS} ")), "{report}");
    for id in [&src.a1, &src.old1] {
        assert!(report.contains(id), "{report}");
    }
    assert_eq!(manifest_bytes(&handle).await, before);
    assert!(!has(&objects(&handle), &p1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_a_hole_is_refused_also_without_the_setting() {
    let src = source();
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let server = front_with(|c| c.wal.check_connectivity = false).await;
    let handle = store_with(&server, &src, "r", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let first = commit_files(&src, &src.c3, &[("b.txt", Some("first\n"))]);
    let second = commit_files(&src, &first, &[("b.txt", Some("second\n"))]);
    let tree = git(
        src.dir.path(),
        &["rev-parse", &format!("{second}^{{tree}}")],
        "",
    );

    let before = manifest_bytes(&handle).await;
    for (kind, absent) in [("tree", &tree), ("commit", &first)] {
        let pack = pack_without(&src, &second, &src.c3, &[absent]);
        let body = push_body(&[(WS, "", &second)], &pack);
        let report = send_push(&server.base_url, "r", body).await;
        let line = report.lines().find(|l| l.contains(&format!("ng {WS} ")));
        let line = line.unwrap_or_else(|| panic!("{kind}: {report}"));
        let cause = line.contains("connectivity: ") || line.contains("unpack failed: ");
        assert!(cause && line.contains(absent.as_str()), "{kind}: {line}");
        assert_eq!(manifest_bytes(&handle).await, before, "{kind}");
        assert!(!has(&objects(&handle), &second), "{kind}");
    }
    let pack = pack_without(&src, &second, &src.c3, &[]);
    let body = push_body(&[(WS, "", &second)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");

    // This copy lost a content below a directory that the push does not change.
    let lost = [src.a1.as_str(), &src.a2, &src.old1, &src.x1];
    let handle = store_with(&server, &src, "lost", &lost).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let before = manifest_bytes(&handle).await;
    let pack = pack_without(&src, &first, &src.c3, &[]);
    let body = push_body(&[(WS, "", &first)], &pack);
    let report = send_push(&server.base_url, "lost", body).await;
    assert!(
        report.contains(&format!("ng {WS} connectivity: ")),
        "{report}"
    );
    assert!(report.contains(&src.x1), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_each_keep_their_names() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let mut absent = record(&handle).await.absent;
    let mut pushes = Vec::new();
    for n in 0..8 {
        let (image, text) = (format!("image {n}\n"), format!("text {n}\n"));
        let files = [("logo.png", Some(&*image)), ("b.txt", Some(&*text))];
        let tip = commit_files(&src, &src.c3, &files);
        absent.push(blob(&src, &tip, "logo.png"));
        let pack = pack_without(&src, &tip, &src.c3, &[]);
        let body = push_body(&[(&format!("{WS}-{n}"), "", &tip)], &pack);
        pushes.push(send_push(&server.base_url, "r", body));
    }
    let reports = futures::future::join_all(pushes).await;
    for (n, report) in reports.iter().enumerate() {
        assert!(report.contains(&format!("ok {WS}-{n}\n")), "{report}");
    }
    absent.sort_unstable();
    assert_eq!(record(&handle).await.absent, absent);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    assert!(push_files(&server, &handle).is_empty());
}

/// A second instance on the store of `server` that counts and can stop its requests.
async fn counted(server: &Server) -> (Arc<AppState>, Arc<FaultStore>, String, tempfile::TempDir) {
    counted_with(server, |_| {}).await
}

async fn counted_with(
    server: &Server,
    tweak: impl FnOnce(&mut Config),
) -> (Arc<AppState>, Arc<FaultStore>, String, tempfile::TempDir) {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    tweak(&mut cfg);
    let link = FaultStore::new(server.store.clone(), "push", 1);
    let state = step("state", AppState::new(Arc::new(cfg), link.clone())).await;
    let state = state.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = walgit_server::router(state.clone());
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    (state, link, base, cache)
}

/// A read of the store fails during a tree request. The listing stays available,
/// but nobody keeps it, so the README is back when the store works again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_read_gives_a_tree_that_nobody_stores() {
    const LARGE: usize = 1_900_000;
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path();
    git(work, &["init", "-q", "-b", "main"], "");
    // Text that needs more than one block of 1 MiB in the pack.
    let mut seed = 1_u64;
    let large: String = (0..LARGE)
        .map(|_| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            char::from(b'0' + u8::try_from(seed >> 58).unwrap())
        })
        .collect();
    let files = [
        ("large/README.md", large.as_str()),
        ("small/README.md", "small"),
        ("warm/data", large.as_str()),
    ];
    for (name, text) in files {
        let path = work.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    git(work, &["add", "."], "");
    git(work, &["commit", "-q", "-m", "readmes"], "");
    let commit = git(work, &["rev-parse", "main"], "");
    let server = start().await;
    step("put repo", server.put_repo("o", "r")).await.unwrap();
    // The tag puts each tree before the blobs in the pack. No delta, so the small
    // README is behind the large one.
    git(work, &["tag", "v1"], "");
    let url = server.repo_url("o", "r");
    git(
        work,
        &["-c", "pack.window=0", "push", "-q", &url, "main"],
        "",
    );

    // The packs do not fit this host, so it reads them from the store.
    let tweak = |c: &mut Config| {
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = bytesize::ByteSize::b(1);
    };
    let (_state, link, base, _cache) = counted_with(&server, tweak).await;
    let ask = async |rev: &str, dir: &str| {
        let request = reqwest::Client::new()
            .get(format!("{base}/o/r/api/tree/{rev}/{dir}"))
            .header("If-None-Match", format!("\"{commit}\""));
        let answer = step("read tree", request.send()).await.unwrap();
        let status = answer.status().as_u16();
        let header = |name: &str| {
            let value = answer.headers().get(name)?;
            Some(value.to_str().unwrap().to_string())
        };
        let (cache, etag) = (header("cache-control"), header("etag"));
        let text = step("read body", answer.text()).await.unwrap();
        let tree: Value = serde_json::from_str(&text).unwrap_or_default();
        (status, cache, etag, tree)
    };

    // The first block of the pack has the commit, each tree and the start of the
    // large blob. This request reads only that block.
    assert_eq!(ask(&commit, "warm").await.0, 200);
    let plan = walgit_store::fault::FaultPlan {
        p_err_before: 1.0,
        ..Default::default()
    };
    link.set(plan.with_only(&[".pack"]));
    // The read of the content fails for `large`, the read of the size for `small`.
    for (dir, size) in [("large", 1_900_000), ("small", -1)] {
        for rev in [commit.as_str(), "main"] {
            let (status, cache, etag, tree) = ask(rev, dir).await;
            assert_eq!(status, 200, "{rev} {dir}");
            assert_eq!(tree["entries"][0]["name"], "README.md", "{rev} {dir}");
            assert_eq!(tree["entries"][0]["size"], size, "{rev} {dir}");
            assert!(tree.get("readme").is_none(), "{rev} {dir}");
            assert_eq!(cache.as_deref(), Some("no-store"), "{rev} {dir}");
            assert_eq!(etag, None, "{rev} {dir}");
        }
    }

    link.heal();
    for (dir, text) in [("large", large.as_str()), ("small", "small")] {
        let (status, cache, _, tree) = ask(&commit, dir).await;
        assert_eq!(status, 200, "{dir}");
        assert!(tree["readme"]["contents"] == text, "{dir}: no README");
        assert!(cache.unwrap().contains("immutable"), "{dir}");
        // The client has the ETag of the commit, and the answer is complete again.
        assert_eq!(ask("main", dir).await.0, 304, "{dir}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_push_needs_one_more_request_for_a_new_name() {
    let src = source();
    let (server, _handle) = front_without_images(&src, |_| {}).await;
    let put = server.put_repo("o", "plain");
    step("put repo", put).await.unwrap();
    let spec = format!("{}:{MAIN}", src.c3);
    push(&src, &server.repo_url("o", "plain"), &[&spec]).unwrap();
    let (_state, link, base, _cache) = counted(&server).await;

    let warm = commit_files(&src, &src.c3, &[("b.txt", Some("warm\n"))]);
    let text = commit_files(&src, &warm, &[("b.txt", Some("text\n"))]);
    let image = commit_files(&src, &text, &[("logo.png", Some("image\n"))]);
    let mut used = Vec::new();
    for name in ["plain", "r"] {
        let mut old = "";
        for (tip, parent) in [(&warm, &src.c3), (&text, &warm), (&image, &text)] {
            let pack = pack_without(&src, tip, parent, &[]);
            let before = link.stats().ops.load(Ordering::Relaxed);
            let body = push_body(&[(WS, old, tip)], &pack);
            let report = send_push(&base, name, body).await;
            assert!(report.contains(&format!("ok {WS}")), "{name}: {report}");
            used.push(link.stats().ops.load(Ordering::Relaxed) - before);
            old = tip;
        }
    }
    let (plain, guarded) = used.split_at(3);
    assert_eq!(plain[1], plain[2], "{used:?}");
    assert_eq!(guarded[1], plain[1], "{used:?}");
    assert_eq!(guarded[2], plain[2] + 1, "{used:?}");
    // The sync, the policy and the publish.
    assert!(plain[1] <= 7, "{used:?}");
}

/// The store refuses the log slot of a push for now. Nothing landed, so both push paths
/// ask the client to come back, and the same push then lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_that_the_store_refuses_for_now_can_come_back() {
    let src = source();
    let (server, _handle) = front_without_images(&src, |_| {}).await;
    let put = server.put_repo("o", "plain");
    step("put repo", put).await.unwrap();
    let spec = format!("{}:{MAIN}", src.c3);
    push(&src, &server.repo_url("o", "plain"), &[&spec]).unwrap();
    let (state, link, base, _cache) = counted(&server).await;

    let first = commit_files(&src, &src.c3, &[("b.txt", Some("first\n"))]);
    let second = commit_files(&src, &first, &[("b.txt", Some("second\n"))]);
    let pack = pack_without(&src, &first, &src.c3, &[]);
    let next = push_body(
        &[(WS, &first, &second)],
        &pack_without(&src, &second, &first, &[]),
    );
    for (name, guarded) in [("plain", false), ("r", true)] {
        let report = send_push(&base, name, push_body(&[(WS, "", &first)], &pack)).await;
        assert!(report.contains(&format!("ok {WS}")), "{name}: {report}");
        let id = RepoId::new("o", name).unwrap();
        let handle = state.registry.open(&id).await.unwrap();
        // It selects the push path.
        assert_eq!(handle.manifest().absent_blobs.is_some(), guarded, "{name}");

        let plan = FaultPlan {
            p_err_before: 1.0,
            ..Default::default()
        };
        link.set(plan.with_only(&["log/"]));
        // Without a side band, the status comes after the publish.
        let request = push_request(&base, name, next.clone());
        let answer = step("refused push", request.send()).await.unwrap();
        link.heal();
        let status = answer.status().as_u16();
        let retry = answer.headers().get("retry-after").cloned();
        let text = step("read body", answer.text()).await.unwrap();
        assert_eq!(status, 503, "{name}: {text}");
        assert_eq!(retry.unwrap(), "15", "{name}");
        // The publish failed, and no earlier step.
        assert!(
            text.contains("before put") && text.contains("log/"),
            "{name}: {text}"
        );

        let report = send_push(&base, name, next.clone()).await;
        assert!(report.contains(&format!("ok {WS}")), "{name}: {report}");
    }
}

/// Sends a push up to the middle of its pack, and later the rest.
struct HalfPush {
    stream: tokio::net::TcpStream,
    rest: Vec<u8>,
}

impl HalfPush {
    async fn send(server: &Server, handle: &RepoHandle, mut body: Vec<u8>, pack: usize) -> Self {
        use tokio::io::AsyncWriteExt;
        let address = server.base_url.trim_start_matches("http://");
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let head = format!(
            "POST /{}.git/git-receive-pack HTTP/1.1\r\nHost: walgit\r\nConnection: close\r\n\
             Content-Type: application/x-git-receive-pack-request\r\nContent-Length: {}\r\n\r\n",
            handle.id(),
            body.len()
        );
        let rest = body.split_off(body.len() - pack / 2);
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        wait_until("the push starts", || !push_files(server, handle).is_empty()).await;
        Self { stream, rest }
    }

    async fn end(mut self) -> String {
        use tokio::io::AsyncWriteExt;
        self.stream.write_all(&self.rest).await.unwrap();
        let mut answer = Vec::new();
        let read = self.stream.read_to_end(&mut answer);
        step("read answer", read).await.unwrap();
        String::from_utf8_lossy(&answer).into_owned()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_from_before_the_first_record_is_refused() {
    let src = source();
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let server = front_with(|_| {}).await;
    let handle = store_with(&server, &src, "r", &old).await;
    point(&handle, MAIN, &src.c3).await;
    let new = images(&src, "image 2\n");
    let pack = pack_without(&src, &new.q2, &src.c3, &[]);
    let body = push_body(&[(WS, "", &new.q2)], &pack);
    let half = HalfPush::send(&server, &handle, body.clone(), pack.len()).await;
    let started = push_files(&server, &handle);
    assert!(started[0].starts_with("tmp-ingest-"), "{started:?}");

    let sibling = server.start_sibling_with(|c| c.cache.mode = walgit_config::CacheMode::Disk);
    let sibling = step("start sibling", sibling).await.unwrap();
    let other = open(&sibling, "r").await;
    let paths = ["**", "!*.png"];
    permit(&other, "refs/heads/other", &src.c3, &old, &paths).await;
    let before = manifest_bytes(&handle).await;

    let report = half.end().await;
    let refused = format!("ng {WS} the repository changed during the push; push again");
    assert!(report.contains(&refused), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");
    let saved = record(&handle).await;
    let copy = open(&sibling, "r").await;
    for excluded in [&new.logo, &new.upper] {
        assert!(saved.absent.contains(excluded), "{saved:?}");
        assert!(!has(&objects(&copy), excluded));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_without_a_record_stores_the_received_bytes() {
    let src = source();
    let (server, handle) = empty_front(|_| {}).await;
    let new = images(&src, "image 2\n");
    let pack = pack_for(&src, &["--revs"], &format!("{}\n", new.q2));
    let report = send_push(
        &server.base_url,
        "r",
        push_body(&[(WS, "", &new.q2)], &pack),
    )
    .await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    let manifest = handle.manifest();
    assert_eq!((manifest.format_version, manifest.packs.len()), (1002, 1));
    assert!(manifest.absent_blobs.is_none());
    let checksum = ObjectId::from_bytes_or_panic(&pack[pack.len() - 20..]);
    assert_eq!(manifest.packs[0].checksum, checksum.to_string());
    let keys = stored_keys(&handle, "pack").await;
    assert_eq!(keys.len(), 1);
    let (_, stored) = handle.store().get_bytes(&keys[0]).await.unwrap().unwrap();
    assert_eq!(stored, pack);
    assert!(!server.state.cfg.cache.dir.join(".push").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_ref_leaves_nothing_in_the_record_and_the_store() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    put_policy(&server, &["refs/heads/locked"], &["create"]).await;
    let old = record(&handle).await.absent;
    let commit = |name: &str| {
        let (image, text) = (format!("image {name}\n"), format!("text {name}\n"));
        let files = [("logo.png", Some(&*image)), ("b.txt", Some(&*text))];
        let tip = commit_files(&src, &src.c3, &files);
        let ids = [blob(&src, &tip, "logo.png"), blob(&src, &tip, "b.txt")];
        (tip, ids)
    };
    let (free, [free_png, free_txt]) = commit("free");
    let (locked, [locked_png, locked_txt]) = commit("locked");
    let input = format!("{free}\n{locked}\n^{}\n", src.c3);
    let pack = pack_for(&src, &["--revs"], &input);
    let commands = [(WS, "", &*free), ("refs/heads/locked", "", &*locked)];
    let report = send_push(&server.base_url, "r", push_body(&commands, &pack)).await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");
    assert!(report.contains("ng refs/heads/locked "), "{report}");

    let mut names = old;
    names.push(free_png.clone());
    names.sort_unstable();
    assert_eq!(record(&handle).await.absent, names);
    let ids = stored_ids(&handle).await;
    assert!(has(&ids, &free) && has(&ids, &free_txt));
    for id in [&free_png, &locked, &locked_png, &locked_txt] {
        assert!(!has(&ids, id), "{id}");
    }
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_reads_its_base_pack_from_the_store_refuses_a_push() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
    compacted.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let before = manifest_bytes(&handle).await;
    let packs = handle.manifest().packs.clone();
    let all: u64 = packs.iter().map(|p| p.pack_size + p.idx_size).sum();
    let sibling = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = walgit_config::ByteSize::b(all - 1);
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let copy = open(&sibling, "r").await;
    assert!(copy.serve_fits() && !copy.remote_served().is_empty());

    let new = images(&src, "image 2\n");
    let error = push(
        &src,
        &sibling.repo_url("o", "r"),
        &[&format!("{}:{WS}", new.q2)],
    );
    let error = error.unwrap_err();
    assert!(error.contains("[remote rejected]"), "{error}");
    let text = "this host cannot hold o/r's serving copy";
    assert!(error.contains(text), "{error}");
    assert_eq!(manifest_bytes(&handle).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pack_beside_a_delete_is_not_stored() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let new = images(&src, "image 2\n");
    let spec = format!("{}:{WS}", new.q2);
    push(&src, &server.repo_url("o", "r"), &[&spec]).unwrap();
    let saved = record(&handle).await;

    let pack = pack_without(&src, &new.q2, &src.c3, &[]);
    let body = push_body(&[(WS, &new.q2, "")], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    for (place, ids) in [
        ("serving copy", objects(&handle)),
        ("store", stored_ids(&handle).await),
    ] {
        for excluded in [&new.logo, &new.upper] {
            assert!(!has(&ids, excluded), "{place} has {excluded}: {report}");
        }
    }
    assert!(report.contains(&format!("ok {WS}")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, WS), None);
    assert_eq!(record(&handle).await, saved);
}

/// A pack with exactly these objects.
fn pack_of(src: &Source, ids: &[&str]) -> Vec<u8> {
    pack_for(src, &[], &(ids.join("\n") + "\n"))
}

fn tree_of(src: &Source, commit: &str) -> String {
    let tree = format!("{commit}^{{tree}}");
    git(src.dir.path(), &["rev-parse", &tree], "")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_to_a_fetched_branch_needs_the_contents_of_its_range() {
    let src = source();
    let work = src.dir.path();
    let s2 = commit_files(&src, &src.s1, &[("side.txt", Some("s2\n"))]);
    let old_side = blob(&src, &src.s1, "side.txt");
    let files = [("side.txt", Some("s2\n"))];
    let tree = tree_of(&src, &commit_files(&src, &src.c3, &files));
    let parents = ["-p", &src.c3, "-p", &s2];
    let merge = [&["commit-tree", "-m", "merge", &tree], &parents[..]].concat();
    let merge = git(work, &merge, "");

    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(
        work,
        &["push", "-q", &url, &format!("{s2}:refs/heads/s2")],
        "",
    );
    let (server, handle) = empty_front(|_| {}).await;
    let refs = [
        entry(MAIN, &src.c3, "", &src.c3),
        entry("refs/heads/side", &s2, "", &s2),
    ];
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    let old = record(&handle).await;
    assert_eq!(old.absent, sorted(&[&src.a2, &old_side]));

    // Each file of the merge is equal to a file of a parent, so it has no new content.
    let before = manifest_bytes(&handle).await;
    let body = push_body(&[(MAIN, &src.c3, &merge)], &pack_of(&src, &[&merge, &tree]));
    let report = send_push(&server.base_url, "r", body).await;
    let text = format!("ng {MAIN} missing content for permitted paths: {old_side}\n");
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    let pack = pack_of(&src, &[&merge, &tree, &old_side]);
    let body = push_body(&[(MAIN, &src.c3, &merge)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&[&src.a2]));
    assert_eq!((&saved.ranges, &saved.paths), (&old.ranges, &old.paths));
    assert!(has(&stored_ids(&handle).await, &old_side));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_a_rewrite_starts_again_at_the_start_of_the_range() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let body = request(&url, &[entry(MAIN, &src.c4, "", &src.c4)]);
    fetch(&server, "r", &body).await.unwrap();
    let old = record(&handle).await;
    assert_eq!(old.absent, sorted(&[&src.a2, &src.a3, &src.old1]));

    let rewrite = commit_files(&src, &src.c2, &[("b.txt", Some("rewrite\n"))]);
    let tree = tree_of(&src, &rewrite);
    let text = blob(&src, &rewrite, "b.txt");
    let pack = pack_of(&src, &[&rewrite, &tree, &text, &src.a2]);
    let body = push_body(&[(MAIN, &src.c4, &rewrite)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    assert_eq!(record(&handle).await.absent, sorted(&[&src.a3, &src.old1]));

    // No ref has `c3` now, so its content is new again and the client must send it.
    let back = commit_files(&src, &src.c4, &[("b.txt", Some("back\n"))]);
    let pack = pack_without(&src, &back, &src.c4, &[]);
    let body = push_body(&[(MAIN, &rewrite, &back)], &pack);
    let before = manifest_bytes(&handle).await;
    let report = send_push(&server.base_url, "r", body.clone()).await;
    let text = format!(
        "ng {MAIN} missing content for permitted paths: {}\n",
        src.a3
    );
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    // With a ref on `c4`, only a range from the rewrite would need this content.
    point(&handle, "refs/heads/keep", &src.c4).await;
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    let saved = record(&handle).await;
    assert_eq!(saved.absent, sorted(&[&src.a3, &src.old1]));
    assert_eq!(saved.ranges, old.ranges);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// A rewrite can set a ref to a commit before the start of its range. The next push then
/// starts the range again, and a commit of the range can already be in another ref.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_that_starts_again_needs_the_contents_of_commits_that_are_not_new() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "r", &[&src.a3]).await;
    let range = ContentRange {
        name: MAIN.into(),
        content_from: src.c2.clone(),
        ..Default::default()
    };
    permit_range(&handle, &src.c1, range, &[&src.a3], &[]).await;
    point(&handle, "refs/heads/keep", &src.c3).await;
    let old = record(&handle).await;
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // The new tip replaces `a3`, so only the commit `c3` in the range has this content.
    let tip = commit_files(&src, &src.c3, &[("a.txt", Some("a4\n"))]);
    let before = manifest_bytes(&handle).await;
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let body = push_body(&[(MAIN, &src.c1, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    let text = format!(
        "ng {MAIN} missing content for permitted paths: {}\n",
        src.a3
    );
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    let (tree, a4) = (tree_of(&src, &tip), blob(&src, &tip, "a.txt"));
    let pack = pack_of(&src, &[&tip, &tree, &a4, &src.a3]);
    let body = push_body(&[(MAIN, &src.c1, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    let saved = record(&handle).await;
    assert!(saved.absent.is_empty(), "{:?}", saved.absent);
    assert_eq!(saved.ranges, old.ranges);
    assert!(has(&stored_ids(&handle).await, &src.a3));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// Only the tree of the second start has `old1`. The branch does not lead to this start
/// before the merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_start_of_a_range_needs_its_complete_tree() {
    let src = source();
    let work = src.dir.path();
    let side = "refs/heads/side";
    let tree = commit_files(&src, &src.c3, &[("side.txt", Some("s1\n"))]);
    let tree = tree_of(&src, &tree);
    let parents = ["-p", &src.c3, "-p", &src.s1];
    let merge = [&["commit-tree", "-m", "merge", &tree], &parents[..]].concat();
    let merge = git(work, &merge, "");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let spec = format!("{merge}:refs/heads/merge");
    git(work, &["push", "-q", &url, &spec], "");

    let server = front_with(|_| {}).await;
    let handle = store_with(&server, &src, "r", &[&src.old1]).await;
    let mut starts = [src.c3.clone(), src.s1.clone()];
    starts.sort_unstable();
    let [content_from, second] = starts;
    let range = ContentRange {
        name: MAIN.into(),
        content_from,
        more_starts: vec![second],
        fetched: src.c3.clone(),
        remote: url.clone(),
        ..Default::default()
    };
    permit_range(&handle, &src.c3, range.clone(), &[&src.old1], &[]).await;
    let pack = pack_without(&src, &src.s1, &src.c1, &[]);
    let body = push_body(&[(side, "", &src.s1)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {side}")), "{report}");
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, [src.old1.as_str()]);

    // The content was absent before this push, so the push does not lose it.
    let pack = pack_of(&src, &[&merge, &tree]);
    let body = push_body(&[(MAIN, &src.c3, &merge)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    assert_eq!(record(&handle).await.absent, sorted(&[&src.old1]));
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, [src.old1.as_str()]);

    // With a new path list, a fetch of another ref gets what each start of the range needs.
    let other = entry("refs/heads/other", &src.c2, "", &src.c2);
    let mut other = request(&url, &[other]);
    other["paths"] = json!(["*"]);
    fetch(&server, "r", &other).await.unwrap();
    let saved = record(&handle).await.absent;
    assert!(saved.is_empty(), "{saved:?}");
    let kept = stored_ranges(&handle).await;
    assert_eq!(kept.iter().find(|r| r.name == MAIN), Some(&range));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // A fetch that names the ref gives it one start.
    let main = entry(MAIN, &merge, &merge, &src.c3);
    fetch(&server, "r", &request(&url, &[main])).await.unwrap();
    let ranges = stored_ranges(&handle).await;
    let main = ranges.iter().find(|r| r.name == MAIN).unwrap();
    assert_eq!((&main.content_from, main.more_starts.len()), (&src.c3, 0));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

async fn stored_ranges(handle: &RepoHandle) -> Vec<ContentRange> {
    drop(step("sync", handle.sync()).await.unwrap());
    let record = handle.load_absent(&handle.manifest()).await.unwrap();
    record.unwrap().ranges.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_content_that_a_range_needs_is_not_excluded() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let old = record(&handle).await;
    assert_eq!(old.absent, sorted(&[&src.a1, &src.a2, &src.old1]));
    // The new file is an image, but `a.txt` of the first commit has an equal content.
    let tip = commit_files(&src, &src.c1, &[("side.png", Some("a1\n"))]);
    assert_eq!(blob(&src, &tip, "side.png"), src.a1);
    let tree = tree_of(&src, &tip);
    let before = manifest_bytes(&handle).await;
    let pack = pack_of(&src, &[&tip, &tree, &src.old1]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    let text = format!(
        "ng {MAIN} missing content for permitted paths: {}\n",
        src.a1
    );
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    let pack = pack_of(&src, &[&tip, &tree, &src.old1, &src.a1]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}")), "{report}");
    assert_eq!(record(&handle).await.absent, sorted(&[&src.a2]));
    assert!(has(&stored_ids(&handle).await, &src.a1));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// The value of one metric. All tests of this program share the metrics.
async fn metric(server: &Server, name: &str) -> Option<u64> {
    let text = step("read metrics", server.get_text("/metrics", &[])).await;
    let text = text.unwrap();
    let mut lines = text.lines();
    let value = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    value.map(|value| value.parse().unwrap())
}

/// The value of the counter for refused pushes.
async fn refusals(server: &Server, reason: &str) -> u64 {
    let name = format!("walgit_push_refused_total{{reason=\"{reason}\"}}");
    metric(server, &name).await.unwrap_or(0)
}

/// The gauges of the last audit: the absent objects and the problems.
async fn fsck_gauges(server: &Server, name: &str) -> [Option<u64>; 2] {
    let missing = format!("walgit_repo_missing_objects{{repo=\"o/{name}\"}}");
    let problems = format!("walgit_repo_fsck_problems{{repo=\"o/{name}\"}}");
    [
        metric(server, &missing).await,
        metric(server, &problems).await,
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_on_a_content_needs_a_stored_content() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let new = images(&src, "image 2\n");
    let before = manifest_bytes(&handle).await;
    let count = refusals(&server, "absent_content").await;
    // A content has no path here, so the list cannot permit it.
    let tag = "refs/tags/content";
    let body = push_body(&[(tag, "", &new.logo)], &pack_of(&src, &[&new.logo]));
    let report = send_push(&server.base_url, "r", body).await;
    let text = format!(
        "ng {tag} missing content for permitted paths: {}\n",
        new.logo
    );
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);
    assert!(!has(&stored_ids(&handle).await, &new.logo));
    assert!(!has(&objects(&handle), &new.logo));
    assert!(refusals(&server, "absent_content").await > count);

    let old = record(&handle).await;
    let body = push_body(&[(tag, "", &src.b3)], &pack_of(&src, &[&src.b3]));
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {tag}")), "{report}");
    assert_eq!(record(&handle).await, old);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_names_at_most_twenty_contents() {
    let src = source();
    let (server, _handle) = front_without_images(&src, |_| {}).await;
    for (count, end) in [(20, ""), (22, " (+2 more)")] {
        let names: Vec<String> = (0..count).map(|n| format!("new-{n}.txt")).collect();
        let texts: Vec<String> = (0..count).map(|n| format!("{n} of {count}\n")).collect();
        let files = names.iter().zip(&texts);
        let files: Vec<_> = files.map(|(n, t)| (n.as_str(), Some(t.as_str()))).collect();
        let tip = commit_files(&src, &src.c3, &files);
        let mut ids: Vec<String> = names.iter().map(|name| blob(&src, &tip, name)).collect();
        ids.sort_unstable();
        let omit: Vec<&str> = ids.iter().map(String::as_str).collect();
        let pack = pack_without(&src, &tip, &src.c3, &omit);
        let report = send_push(&server.base_url, "r", push_body(&[(WS, "", &tip)], &pack)).await;
        let ids = ids[..20].join(", ");
        let text = format!("ng {WS} missing content for permitted paths: {ids}{end}\n");
        assert!(report.contains(&text), "{report}");
    }
}

/// As [`front_without_images`], for a name that only one test has in the log.
async fn repo_without_images(server: &Server, src: &Source, name: &str) -> Arc<RepoHandle> {
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(server, src, name, &old).await;
    permit(&handle, MAIN, &src.c3, &old, &["**", "!*.png"]).await;
    handle
}

/// The events at the end of the filtered pushes to this repository.
fn filtered_pushes(name: &str) -> Vec<String> {
    let start = format!("receive-pack filtered repo=o/{name} ");
    let text = Logs::get().text();
    let lines = text.lines().filter(|line| line.contains(&start));
    lines.map(ToOwned::to_owned).collect()
}

/// A commit on `c3` with an image and a text, the body of its push and the ID of the image.
fn image_push(src: &Source, name: &str) -> (String, Vec<u8>, String) {
    let (image, text) = (format!("image {name}\n"), format!("text {name}\n"));
    let files = [("logo.png", Some(&*image)), ("b.txt", Some(&*text))];
    let tip = commit_files(src, &src.c3, &files);
    let pack = pack_without(src, &tip, &src.c3, &[]);
    let body = push_body(&[(&format!("{WS}-{name}"), "", &tip)], &pack);
    let logo = blob(src, &tip, "logo.png");
    (tip, body, logo)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_that_loses_against_another_push_keeps_the_names_of_both() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "lost-once").await;
    let mut names = record(&handle).await.absent;
    let dir = tempfile::tempdir().unwrap();
    let (binary, calls) = (dir.path().join("git"), dir.path().join("calls"));
    let text = format!("echo \"$*\" >> '{}'\nexec git \"$@\"", calls.display());
    script(&binary, &text);
    let (_state, link, base, _cache) = counted_with(&server, |c| c.git.binary = binary).await;
    let (first, first_body, first_logo) = image_push(&src, "first");
    let (second, second_body, second_logo) = image_push(&src, "second");

    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        let report = send_push(&server.base_url, "lost-once", second_body).await;
        assert!(report.contains(&format!("ok {WS}-second")), "{report}");
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, "lost-once", first_body), other);
    assert!(report.contains(&format!("ok {WS}-first")), "{report}");

    names.extend([first_logo.clone(), second_logo.clone()]);
    names.sort_unstable();
    assert_eq!(record(&handle).await.absent, names);
    let ids = stored_ids(&handle).await;
    assert!(has(&ids, &first) && has(&ids, &second));
    assert!(!has(&ids, &first_logo) && !has(&ids, &second_logo));
    let events = filtered_pushes("lost-once");
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(events[0].contains(" attempts=1 "), "{events:?}");
    assert!(events[1].contains(" attempts=2 "), "{events:?}");
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // The second attempt has the same objects, so it uses the pack of the first one.
    let calls = std::fs::read_to_string(calls).unwrap();
    let packs = calls.lines().filter(|line| line.contains(" pack-objects "));
    assert_eq!(packs.count(), 1, "{calls}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_that_loses_against_its_own_commit_stores_no_second_pack() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "lost-same").await;
    let (_state, link, base, _cache) = counted(&server).await;
    let (tip, body, logo) = image_push(&src, "twin");
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let other_body = push_body(&[("refs/heads/other", "", &tip)], &pack);

    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        let report = send_push(&server.base_url, "lost-same", other_body).await;
        assert!(report.contains("ok refs/heads/other\n"), "{report}");
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, "lost-same", body), other);
    assert!(report.contains(&format!("ok {WS}-twin\n")), "{report}");

    drop(step("sync", handle.sync()).await.unwrap());
    for name in [&*format!("{WS}-twin"), "refs/heads/other"] {
        assert_eq!(ref_at(&handle, name).as_ref(), Some(&tip), "{name}");
    }
    let names = [src.a1.as_str(), &src.a2, &src.old1, &logo];
    assert_eq!(record(&handle).await.absent, sorted(&names));
    let events = filtered_pushes("lost-same");
    assert_eq!(events.len(), 2, "{events:?}");
    let second = " attempts=2 received_objects=4 kept_objects=0 excluded=0 absent_added=0 ";
    assert!(events[1].contains(second), "{events:?}");
}

/// A push of `first` loses its ref on a host and leaves no pack there. A crash can leave
/// one, so the test adds it. Then a push of `tip` leaves out `lost`, which only this pack has.
async fn push_after_a_lost_push(src: &Source, name: &str, first: &str, tip: &str, lost: &str) {
    let server = front_with(|_| {}).await;
    drop(repo_without_images(&server, src, name).await);
    let (state, link, base, _cache) = counted(&server).await;
    let winner = commit_files(src, &src.c3, &[("b.txt", Some("winner\n"))]);
    let body = |name: &str, tip: &str, omit: &[&str]| {
        push_body(&[(name, "", tip)], &pack_without(src, tip, &src.c3, omit))
    };
    let (first_body, winner_body) = (body(WS, first, &[]), body(WS, &winner, &[]));

    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        let report = send_push(&server.base_url, name, winner_body).await;
        assert!(report.contains(&format!("ok {WS}\n")), "{report}");
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, name, first_body), other);
    assert!(report.contains(&format!("ng {WS} ")), "{report}");

    let id = RepoId::new("o", name).unwrap();
    let copy = step("open", state.registry.open(&id)).await.unwrap();
    let sibling = server.start_sibling_with(|c| c.cache.mode = walgit_config::CacheMode::Disk);
    let sibling = step("start sibling", sibling).await.unwrap();
    assert!(!has(&objects(&copy), lost));
    let hidden = format!("^{}", src.c3);
    let args = ["rev-list", "--objects", "--no-object-names", first, &hidden];
    let ids = git(src.dir.path(), &args, "");
    leave_pack(&copy, src, &ids.lines().collect::<Vec<_>>()).await;
    assert!(has(&objects(&copy), lost));
    let fresh = open(&sibling, name).await;
    assert!(!has(&objects(&fresh), lost));

    let report = send_push(&base, name, body(NEXT, tip, &[lost])).await;
    let refused = format!("ng {NEXT} connectivity: ");
    let line = report.lines().find(|line| line.contains(&refused));
    assert!(line.is_some_and(|line| line.contains(lost)), "{report}");
    let fresh = open(&sibling, name).await;
    assert_eq!(ref_at(&fresh, NEXT), None);

    let report = send_push(&base, name, body(NEXT, tip, &[])).await;
    assert!(report.contains(&format!("ok {NEXT}\n")), "{report}");
    let fresh = open(&sibling, name).await;
    assert_eq!(ref_at(&fresh, NEXT).as_deref(), Some(tip));
    assert!(has(&objects(&fresh), lost));
    assert_eq!(audit(&sibling.state, &fresh, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_does_not_take_a_commit_from_a_lost_push() {
    let src = source();
    let first = commit_files(&src, &src.c3, &[("b.txt", Some("first\n"))]);
    let second = commit_files(&src, &first, &[("b.txt", Some("second\n"))]);
    push_after_a_lost_push(&src, "lost-commit", &first, &second, &first).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_does_not_take_a_tree_from_a_lost_push() {
    let src = source();
    let first = commit_files(&src, &src.c3, &[("b.txt", Some("first\n"))]);
    let tree = tree_of(&src, &first);
    let next = commit_tree(&src, &tree, Some(&src.c3));
    push_after_a_lost_push(&src, "lost-tree", &first, &next, &tree).await;
}

/// A commit on `c3` and the body of its push to `WS`.
fn parent_push(src: &Source) -> (String, Vec<u8>) {
    let parent = commit_files(src, &src.c3, &[("b.txt", Some("parent\n"))]);
    let pack = pack_without(src, &parent, &src.c3, &[]);
    let body = push_body(&[(WS, "", &parent)], &pack);
    (parent, body)
}

/// Sends a child of `parent` to `NEXT`, without `parent` and only up to the middle of its
/// pack. The server then has its links to the live packs.
async fn half_child(
    server: &Server,
    handle: &RepoHandle,
    src: &Source,
    parent: &str,
) -> (HalfPush, String) {
    let attempts = server.state.cfg.cache.dir.join(".push");
    let uploads = || {
        let entries = std::fs::read_dir(&attempts).into_iter().flatten();
        let mut paths = entries.flatten().map(|entry| entry.path());
        paths.any(|path| path.join("raw.pack").exists())
    };
    let tip = commit_files(src, parent, &[("b.txt", Some("child\n"))]);
    let pack = pack_without(src, &tip, parent, &[]);
    let body = push_body(&[(NEXT, "", &tip)], &pack);
    wait_until("the earlier uploads end", || !uploads()).await;
    let half = HalfPush::send(server, handle, body, pack.len()).await;
    wait_until("the upload starts", uploads).await;
    (half, tip)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_sees_the_packs_that_arrive_during_its_upload() {
    let src = source();
    let server = front_with(|c| c.wal.prefetch_packs = false).await;
    let sibling = server.start_sibling_with(|c| c.cache.mode = walgit_config::CacheMode::Disk);
    let sibling = step("start sibling", sibling).await.unwrap();
    for (name, other) in [("same-host", &server), ("other-host", &sibling)] {
        let handle = repo_without_images(&server, &src, name).await;
        let (parent, body) = parent_push(&src);
        let (half, tip) = half_child(&server, &handle, &src, &parent).await;
        let report = send_push(&other.base_url, name, body).await;
        assert!(report.contains(&format!("ok {WS}\n")), "{name}: {report}");
        if name == "other-host" {
            // Another request brings the manifest without its new pack.
            drop(step("sync refs", handle.sync_refs()).await.unwrap());
            let manifest = handle.manifest();
            let mut packs = manifest.packs.iter().map(|p| oid(&p.checksum));
            assert!(packs.any(|id| !handle.local().pack_path(&id).exists()));
        }

        let report = half.end().await;
        assert!(report.contains(&format!("ok {NEXT}\n")), "{name}: {report}");
        let fresh = open(&sibling, name).await;
        assert_eq!(ref_at(&fresh, NEXT).as_deref(), Some(&*tip), "{name}");
        assert!(has(&objects(&fresh), &parent), "{name}");
    }
}

/// The local copy has the refs of the publish and still the manifest from before it.
async fn push_in_the_gap_of_a_publish() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "gap").await;
    let (parent, body) = parent_push(&src);
    let (half, tip) = half_child(&server, &handle, &src, &parent).await;
    let before = handle.manifest().revision;
    let push = async {
        wait_until("the gap", || ref_at(&handle, WS).is_some()).await;
        assert_eq!(handle.manifest().revision, before);
        half.end().await
    };
    let (first, second) = tokio::join!(send_push(&server.base_url, "gap", body), push);
    assert!(first.contains(&format!("ok {WS}\n")), "{first}");
    assert!(second.contains(&format!("ok {NEXT}\n")), "{second}");
    assert_eq!(ref_at(&handle, NEXT), Some(tip));
}

/// In its own process, because the gap applies to each publish of a process.
#[test]
fn a_push_during_a_publish_on_the_same_host_is_accepted() {
    const GAP: &str = "WALGIT_TEST_PUBLISH_GAP_MS";
    if std::env::var_os(GAP).is_some() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(push_in_the_gap_of_a_publish());
        return;
    }
    let test = "a_push_during_a_publish_on_the_same_host_is_accepted";
    run_in_own_process(test, GAP, "1500");
}

/// The other push makes the repository too large for the cache of the first host.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_attempt_checks_the_host_again() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
    compacted.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let packs = handle.manifest().packs.clone();
    let all: u64 = packs.iter().map(|p| p.pack_size + p.idx_size).sum();
    let budget = |c: &mut Config| {
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = walgit_config::ByteSize::b(all);
    };
    let (_state, link, base, _cache) = counted_with(&server, budget).await;
    let (first, first_body, _) = image_push(&src, "first");
    let (_, second_body, _) = image_push(&src, "second");

    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        let report = send_push(&server.base_url, "r", second_body).await;
        assert!(report.contains(&format!("ok {WS}-second\n")), "{report}");
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, "r", first_body), other);
    let refused = format!("ng {WS}-first walgit: this host cannot hold o/r's serving copy");
    assert!(report.contains(&refused), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, &format!("{WS}-first")), None);
    assert!(!has(&objects(&handle), &first));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_that_changes_in_each_attempt_stops_the_push() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "lost-always").await;
    let (_state, link, base, _cache) = counted(&server).await;
    let (_, body, logo) = image_push(&src, "late");
    let count = refusals(&server, "absent_conflict").await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let paths = ["**", "!*.png"];

    let changes = AtomicUsize::new(0);
    let paused = std::cell::Cell::new(Duration::ZERO);
    let mut gate = link.gate_next("put", keys::MANIFEST);
    let writer = async {
        loop {
            gate.entered().await;
            let n = changes.fetch_add(1, Ordering::SeqCst);
            permit(&handle, &format!("refs/private/{n}"), &src.c3, &old, &paths).await;
            // The lost publish reads the manifest two times: to look for its own segment, and to
            // sync. The next attempt reads it after its pause.
            for _ in 0..2 {
                let read = link.gate_next("get", keys::MANIFEST);
                std::mem::replace(&mut gate, read).release();
                gate.entered().await;
            }
            let read = link.gate_next("get", keys::MANIFEST);
            let lost = Instant::now();
            std::mem::replace(&mut gate, read).release();
            gate.entered().await;
            paused.set(paused.get() + lost.elapsed());
            let next = link.gate_next("put", keys::MANIFEST);
            std::mem::replace(&mut gate, next).release();
        }
    };
    let report = tokio::select! {
        report = send_push(&base, "lost-always", body) => report,
        () = writer => unreachable!(),
    };
    // Nine random pauses, together 5.5 s on average.
    let paused = paused.get();
    assert!(paused > Duration::from_secs(1), "{paused:?}");
    let text = format!("ng {WS}-late the repository changed during the push; push again\n");
    assert!(report.contains(&text), "{report}");
    assert_eq!(changes.load(Ordering::SeqCst), 10);
    assert!(refusals(&server, "absent_conflict").await > count);
    assert_eq!(record(&handle).await.absent, sorted(&old));
    assert_eq!(ref_at(&handle, &format!("{WS}-late")), None);
    assert!(!has(&stored_ids(&handle).await, &logo));
    assert!(filtered_pushes("lost-always").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_does_not_wait_for_a_derived_history_pack() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let from = handle.manifest().packs[0].checksum.clone();
    let id = oid(&from);
    let history = handle.local().write_history_pack(&id);
    let history = step("write history pack", history).await.unwrap();
    let pack = handle.local().pack_path(&history.checksum);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 2, Some(from));
    step("add history pack", added).await.unwrap();

    let (state, link, base, _cache) = counted(&server).await;
    let gate = link.gate_next("get", &history.checksum.to_string());
    let id = RepoId::new("o", "r").unwrap();
    let copy = step("open", state.registry.open(&id)).await.unwrap();
    drop(step("sync", copy.sync()).await.unwrap());
    step("download", gate.entered()).await;
    let (_, body, logo) = image_push(&src, "early");
    let report = send_push(&base, "r", body).await;
    assert!(report.contains(&format!("ok {WS}-early")), "{report}");
    assert!(!copy.local().pack_path(&history.checksum).exists());
    assert!(record(&handle).await.absent.contains(&logo));
    gate.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_and_the_event_describe_a_filtered_push() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "described").await;
    let callers = with_callers(&server, &["writer"]).await;
    // The record already names the content of `known.png`.
    let files = [
        ("logo.png", Some("image of an event\n")),
        ("known.png", Some("old1\n")),
        ("b.txt", Some("text of an event\n")),
    ];
    let tip = commit_files(&src, &src.c3, &files);
    let work = src.dir.path();
    git(work, &["tag", "-a", "-m", "v", "v", &tip], "");
    let tag = git(work, &["rev-parse", "refs/tags/v"], "");
    let pack = pack_without(&src, &tag, &src.c3, &[]);
    let body = push_body(&[(WS, "", &tip), ("refs/tags/v", "", &tag)], &pack);
    let request = push_request(&callers.base_url, "described", body)
        .bearer_auth("writer-token")
        .header("x-request-id", "request-7");
    let report = push_report(request).await;
    assert!(report.contains(&format!("ok {WS}\n")), "{report}");
    assert!(report.contains("ok refs/tags/v\n"), "{report}");

    drop(step("sync", handle.sync()).await.unwrap());
    let log = step("read log", handle.read_log(1, None)).await.unwrap();
    let last = log.last().unwrap();
    let mut meta = last.meta.clone();
    assert!(meta.remove("walgit.publication_nonce").is_some());
    let expected = [
        ("principal", "writer"),
        ("agent", "raw/1"),
        ("push_options", ""),
        ("request_id", "request-7"),
    ];
    let expected = expected.map(|(key, value)| (key.to_owned(), value.to_owned()));
    assert_eq!(meta, HashMap::from(expected));
    let mut updates = last.txn.clone().unwrap().updates;
    updates.sort_by(|a, b| a.name.cmp(&b.name));
    let peeled = updates.iter().map(|u| (&*u.name, &*u.new_peeled));
    let peeled: Vec<_> = peeled.collect();
    assert_eq!(peeled, [(WS, ""), ("refs/tags/v", &tip)]);

    let events = filtered_pushes("described");
    assert_eq!(events.len(), 1, "{events:?}");
    let (_, event) = events[0].split_once("receive-pack filtered ").unwrap();
    let (event, _) = event.split_once(" ms=").unwrap();
    let stored = handle.manifest().packs.last().unwrap().pack_size;
    let expected = format!(
        "repo=o/described seq={} attempts=1 received_objects=6 kept_objects=5 excluded=1 \
         absent_added=1 received_bytes={} result_bytes={stored}",
        handle.manifest().head_seq,
        pack.len(),
    );
    assert_eq!(event, expected);
}

/// The force check runs too when only the baseline has a rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_host_baseline_applies_to_a_filtered_push() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let all = json!({"refs": ["refs/heads/**"]});
    let protect = json!({"restricts": ["force-push"]});
    let callers = with_baseline(&server, &["writer"], all, protect).await;
    let send = async |old: &str, new: &str, base: &str| {
        let body = push_body(&[(MAIN, old, new)], &pack_without(&src, new, base, &[]));
        let request = push_request(&callers.base_url, "r", body);
        push_report(request.bearer_auth("writer-token")).await
    };

    let next = commit_files(&src, &src.c3, &[("b.txt", Some("next\n"))]);
    let report = send(&src.c3, &next, &src.c3).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    let files = [("a.txt", Some("a3\n")), ("b.txt", Some("rewrite\n"))];
    let rewrite = commit_files(&src, &src.c2, &files);
    let report = send(&next, &rewrite, &src.c2).await;
    let refused = format!("ng {MAIN} rejected by baseline rule 'lock'\n");
    assert!(report.contains(&refused), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&next));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ref_policy_sees_the_new_commits_and_the_caller_of_a_push() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let callers = with_callers(&server, &["writer", "robot"]).await;
    let all = json!({"refs": ["refs/heads/**"]});
    let protect = json!({"restricts": ["force-push"], "bypass": ["robot"]});
    put_rule(&server, all, protect).await;
    let send = async |caller: &str, old: &str, new: &str, base: &str| {
        let pack = pack_without(&src, new, base, &[]);
        let body = push_body(&[(MAIN, old, new)], &pack);
        let request = push_request(&callers.base_url, "r", body);
        push_report(request.bearer_auth(format!("{caller}-token"))).await
    };

    // Only the received pack has the commit that shows the fast-forward.
    let next = commit_files(&src, &src.c3, &[("b.txt", Some("next\n"))]);
    let report = send("writer", &src.c3, &next, &src.c3).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");

    let files = [("a.txt", Some("a3\n")), ("b.txt", Some("rewrite\n"))];
    let rewrite = commit_files(&src, &src.c2, &files);
    let report = send("writer", &next, &rewrite, &src.c2).await;
    let refused = format!("ng {MAIN} rejected by rule 'lock'\n");
    assert!(report.contains(&refused), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&next));
    let report = send("robot", &next, &rewrite, &src.c2).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN).as_ref(), Some(&rewrite));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_limits_of_the_host_apply_to_a_filtered_push() {
    let src = source();
    let (tip, body, _) = image_push(&src, "limit");
    let size = pack_without(&src, &tip, &src.c3, &[]).len() as u64;
    for (limit, accepted) in [(size, true), (size - 1, false)] {
        let limited = |c: &mut Config| c.server.max_push_bytes = bytesize::ByteSize::b(limit);
        let server = front_with(limited).await;
        let handle = repo_without_images(&server, &src, "limited").await;
        let report = send_push(&server.base_url, "limited", body.clone()).await;
        let refused = format!("pack exceeds max_bytes {limit}\n");
        assert_eq!(report.contains(&refused), !accepted, "{report}");
        assert_eq!(report.contains(&format!("ok {WS}-limit\n")), accepted);
        assert_eq!(has(&stored_ids(&handle).await, &tip), accepted);
    }

    let work = src.dir.path();
    let tree = git(
        work,
        &["mktree"],
        &format!("100644 blob {}\t.git\n", src.a3),
    );
    let bad = git(work, &["commit-tree", "-m", "bad", &tree], "");
    let pack = pack_for(&src, &[], &format!("{bad}\n{tree}\n"));
    let body = push_body(&[(WS, "", &bad)], &pack);
    for (fsck, accepted) in [(true, false), (false, true)] {
        let server = front_with(|c| c.wal.fsck_objects = fsck).await;
        let handle = repo_without_images(&server, &src, "checked").await;
        let report = send_push(&server.base_url, "checked", body.clone()).await;
        // `git` writes the reason and then `fatal:` on a second line.
        let mut lines = report.lines().filter(|l| l.contains(&format!("ng {WS} ")));
        let found = lines.any(|l| l.contains("hasDotgit") && l.contains("fatal: "));
        assert_eq!(found, fsck, "{report}");
        assert_eq!(report.contains(&format!("ok {WS}\n")), accepted, "{report}");
        assert_eq!(has(&stored_ids(&handle).await, &bad), accepted);
    }
}

/// A client can have an advertisement from before the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thin_pack_is_stored_with_its_bases() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "thin").await;
    let lines = (0..2000).map(|n| format!("line {n}\n"));
    let text: String = lines.collect();
    let first = commit_files(&src, &src.c3, &[("b.txt", Some(&*text))]);
    let body = push_body(
        &[(WS, "", &first)],
        &pack_without(&src, &first, &src.c3, &[]),
    );
    let report = send_push(&server.base_url, "thin", body).await;
    assert!(report.contains(&format!("ok {WS}\n")), "{report}");

    let edited = format!("{text}one more line\n");
    let second = commit_files(&src, &first, &[("b.txt", Some(&*edited))]);
    let revs = format!("{second}\n^{first}\n");
    let full = pack_for(&src, &["--revs"], &revs);
    let thin = pack_for(&src, &["--revs", "--thin"], &revs);
    assert!(thin.len() * 2 < full.len(), "{} {}", thin.len(), full.len());
    let report = send_push(
        &server.base_url,
        "thin",
        push_body(&[(WS, &first, &second)], &thin),
    );
    let report = report.await;
    assert!(report.contains(&format!("ok {WS}\n")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    let id = blob(&src, &second, "b.txt");
    let stored = git(handle.local().path(), &["cat-file", "blob", &id], "");
    assert_eq!(stored, edited.trim_end());
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_deletes_the_push_directories_of_a_crashed_process() {
    let server = front_with(|cfg| {
        let old = cfg.cache.dir.join(".ingest/pack-old");
        std::fs::create_dir_all(old).unwrap();
        for name in ["push-old", "other"] {
            let old = cfg.cache.dir.join(".push").join(name);
            std::fs::create_dir_all(&old).unwrap();
            std::fs::write(old.join("raw.pack"), "old").unwrap();
        }
    })
    .await;
    let parent = server.state.cfg.cache.dir.join(".push");
    assert!(!parent.join("push-old").exists());
    assert!(!server.state.cfg.cache.dir.join(".ingest/pack-old").exists());
    assert!(parent.join("other/raw.pack").exists());
}

/// The store gets the filtered pack, so the walk must not trust the received pack or
/// the names of the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_is_refused_if_the_filter_loses_a_content() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let (binary, lost) = (dir.path().join("git"), dir.path().join("lost"));
    let text = format!(
        "case \" $* \" in\n*\" pack-objects \"*) grep -vxFf '{}' | git \"$@\" ;;\n\
         *) exec git \"$@\" ;;\nesac",
        lost.display()
    );
    script(&binary, &text);
    let server = front_with(|c| c.git.binary = binary).await;

    let logo = ("logo.png", Some("image\n"));
    let new = commit_files(&src, &src.c3, &[logo, ("b.txt", Some("new\n"))]);
    let named = commit_files(&src, &src.c3, &[logo, ("old.txt", Some("old1\n"))]);
    let ranged = commit_files(&src, &src.c1, &[logo, ("side.png", Some("a1\n"))]);
    let tree = tree_of(&src, &ranged);
    let image = blob(&src, &ranged, "logo.png");
    let ranged_pack = pack_of(&src, &[&ranged, &tree, &image, &src.old1, &src.a1]);
    let cases = [
        // No record names this content.
        ("lossy-new", WS, "", &new, blob(&src, &new, "b.txt")),
        // The old record names it, and the push brings it back.
        ("lossy-named", WS, "", &named, src.old1.clone()),
        // Its new path is excluded, but the range needs it.
        ("lossy-range", MAIN, &*src.c3, &ranged, src.a1.clone()),
    ];
    for (name, on, old, tip, content) in cases {
        let handle = repo_without_images(&server, &src, name).await;
        let pack = if on == MAIN {
            ranged_pack.clone()
        } else {
            pack_without(&src, tip, &src.c3, &[])
        };
        let body = push_body(&[(on, old, tip)], &pack);
        let before = manifest_bytes(&handle).await;
        std::fs::write(&lost, format!("{content}\n")).unwrap();
        let report = send_push(&server.base_url, name, body.clone()).await;
        let refused = format!("ng {on} connectivity: ");
        assert!(report.contains(&refused), "{name}: {report}");
        assert!(report.contains(&content), "{name}: {report}");
        assert_eq!(manifest_bytes(&handle).await, before, "{name}");

        std::fs::write(&lost, "").unwrap();
        let report = send_push(&server.base_url, name, body).await;
        assert!(report.contains(&format!("ok {on}\n")), "{name}: {report}");
        assert!(has(&stored_ids(&handle).await, &content), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_only_refused_refs_publishes_nothing() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "denied").await;
    let locked = format!("{WS}-locked");
    let protect = json!({"restricts": ["create"]});
    put_rule_in(&server, "denied", json!({"refs": [locked]}), protect).await;
    let before = manifest_bytes(&handle).await;
    let (tip, body, _) = image_push(&src, "locked");
    let report = send_push(&server.base_url, "denied", body).await;
    assert!(report.contains(&format!("ng {locked} ")), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);
    assert!(!has(&stored_ids(&handle).await, &tip));
    assert!(filtered_pushes("denied").is_empty());
}

/// A walk through the complete old history would make each push slow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_does_not_read_the_history_of_the_present_refs() {
    let src = source();
    let server = front_with(|_| {}).await;
    let tree = tree_of(&src, &src.c1);
    let handle = store_with(&server, &src, "r", &[&tree, &src.a1]).await;
    permit(&handle, MAIN, &src.c3, &[&src.a1], &[]).await;
    let (_, body, _) = image_push(&src, "next");
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {WS}-next\n")), "{report}");
    assert!(!has(&objects(&handle), &tree));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_report_has_the_result_of_the_publish_for_each_ref() {
    let src = source();
    let (server, handle) = front_without_images(&src, |_| {}).await;
    let (tip, _, _) = image_push(&src, "report");
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    // No ref has this name, so its old ID is wrong.
    let body = push_body(&[(WS, &src.c2, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ng {WS} ")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, WS), None);

    // `main` has a range.
    let body = push_body(&[(MAIN, &src.c3, ""), (WS, "", &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    assert!(report.contains(&format!("ok {WS}\n")), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, MAIN), None);
    assert_eq!(ref_at(&handle, WS).as_ref(), Some(&tip));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_to_a_range_counts_and_names_each_content_one_time() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = repo_without_images(&server, &src, "counted").await;
    let files = [
        ("logo.png", Some("image of a range\n")),
        ("b.txt", Some("text of a range\n")),
    ];
    let tip = commit_files(&src, &src.c3, &files);
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "counted", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    let logo = blob(&src, &tip, "logo.png");
    let names = sorted(&[&src.a1, &src.a2, &src.old1, &logo]);
    assert_eq!(record(&handle).await.absent, names);

    // A live pack has the content of the new image, so the record must not name it.
    let copy = commit_files(&src, &src.c3, &[("copy.png", Some("b3\n"))]);
    assert_eq!(blob(&src, &copy, "copy.png"), src.b3);
    let pack = pack_without(&src, &copy, &src.c3, &[]);
    let body = push_body(&[(WS, "", &copy)], &pack);
    let report = send_push(&server.base_url, "counted", body).await;
    assert!(report.contains(&format!("ok {WS}\n")), "{report}");
    assert_eq!(record(&handle).await.absent, names);

    let events = filtered_pushes("counted");
    assert_eq!(events.len(), 2, "{events:?}");
    let numbers = " received_objects=4 kept_objects=3 excluded=1 absent_added=1 ";
    assert!(events[0].contains(numbers), "{events:?}");
    let numbers = " received_objects=2 kept_objects=2 excluded=1 absent_added=0 ";
    assert!(events[1].contains(numbers), "{events:?}");
}

/// The record does not name each content that this repository lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_loss_stops_only_a_push_that_needs_it() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = store_with(&server, &src, "r", &[&src.a2, &src.old1]).await;
    permit(&handle, MAIN, &src.c3, &[&src.a2], &["**", "!old.txt"]).await;
    // The first commit has `old.txt`, and the push does not change this file.
    let tip = commit_files(&src, &src.c1, &[("b.txt", Some("on the first\n"))]);
    let pack = pack_without(&src, &tip, &src.c1, &[]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    let names = sorted(&[&src.a2, &src.old1]);
    assert_eq!(record(&handle).await.absent, names);

    // Only the start of the range has `a2`, and the old tip already has this commit.
    let lost = [src.a1.as_str(), &src.a2, &src.old1];
    let named = [src.a1.as_str(), &src.old1];
    let handle = store_with(&server, &src, "grows", &lost).await;
    let range = ContentRange {
        name: MAIN.into(),
        content_from: src.c2.clone(),
        ..Default::default()
    };
    permit_range(&handle, &src.c3, range, &named, &[]).await;
    let tip = commit_files(&src, &src.c3, &[("a.txt", Some("a of the push\n"))]);
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "grows", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    assert_eq!(record(&handle).await.absent, sorted(&named));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_removes_the_name_of_a_stored_content_that_it_needs() {
    let src = source();
    let server = front_with(|_| {}).await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "r", &old).await;
    let named = [&old[..], &[&src.b3]].concat();
    permit(&handle, MAIN, &src.c3, &named, &["**", "!*.png"]).await;
    // `b.txt` of the first commit of the range has the content `b3`.
    let tip = commit_files(&src, &src.c3, &[("c.txt", Some("c of the push\n"))]);
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    assert_eq!(record(&handle).await.absent, sorted(&old));
}

/// A tree with ten equal entries in each of its levels above `last`.
fn repeated(src: &Source, levels: usize, last: &str) -> String {
    let mut tree = last.to_owned();
    for _ in 0..levels {
        let entries: Vec<_> = (0..10)
            .map(|n| format!("040000 tree {tree}\tn{n}\n"))
            .collect();
        tree = git(src.dir.path(), &["mktree"], &entries.concat());
    }
    tree
}

/// The `git` processes that work below a directory. Drop ends them, so a failed test
/// leaves none behind, and its runtime does not wait for them.
struct Walks(PathBuf);

impl Walks {
    fn running(&self) -> Vec<(String, String)> {
        let mut found = Vec::new();
        for process in std::fs::read_dir("/proc").unwrap().flatten() {
            let path = process.path();
            let inside = std::fs::read_link(path.join("cwd")).is_ok_and(|d| d.starts_with(&self.0));
            if inside {
                let line = std::fs::read(path.join("cmdline")).unwrap_or_default();
                let line = String::from_utf8_lossy(&line).replace('\0', " ");
                found.push((process.file_name().into_string().unwrap(), line));
            }
        }
        found
    }

    fn stop(&self) {
        for (pid, _) in self.running() {
            let _ = Command::new("kill").args(["-9", &pid]).status();
        }
    }

    async fn started(&self, command: &str) {
        while !self
            .running()
            .iter()
            .any(|(_, line)| line.contains(command))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// No process and no blocking thread is active 3 s after `end`. The drop of a runtime
    /// waits for its blocking threads. On a busy host, both need up to 1.2 s.
    fn check_end(&self, runtime: tokio::runtime::Runtime, end: Instant) {
        let limit = Duration::from_secs(3);
        while !self.running().is_empty() && end.elapsed() < limit {
            std::thread::sleep(Duration::from_millis(10));
        }
        let left = self.running();
        self.stop();
        assert_eq!(left, []);
        drop(runtime);
        let time = end.elapsed();
        assert!(time < limit, "{time:?}");
    }
}

impl Drop for Walks {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy)]
enum End {
    Limit,
    Drop,
    Drain,
}

/// Fetches `tip`, and ends the fetch while `command` walks through its trees.
fn stop_fetch(src: &Source, from: &str, tip: &str, command: &str, end: End) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(src, dir.path(), false);
    let bare = dir.path().join("r.git");
    let spec = format!("{tip}:refs/heads/many");
    let args = ["push", "-q", bare.to_str().unwrap(), &spec];
    git(src.dir.path(), &args, "");
    let (ssh, _) = ssh_scripts(dir.path());
    let (server, handle) = runtime.block_on(empty_front(|_| {}));
    let walks = Walks(server.state.cfg.cache.dir.clone());

    let ended = runtime.block_on(async {
        let task = begin_fetch(&handle);
        let reporter = task.reporter();
        let mut req = direct_request(&url, &ssh, fetch_ref(MAIN, tip, "", from));
        // On a busy host, a walk starts up to 8 s after its fetch. Only `End::Limit` waits
        // for the limit.
        req.timeout = Duration::from_secs(match end {
            End::Limit => 15,
            End::Drop | End::Drain => 60,
        });
        let mut fetch = Box::pin(content_fetch::run(&server.state, &handle, req, &reporter));
        let early = tokio::select! {
            result = &mut fetch => Some(result.map_err(|e| (e.code, e.status, e.text))),
            // `git` must have its objects open: the end of a fetch deletes the directory.
            () = async {
                walks.started(command).await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            } => None,
        };
        assert!(early.is_none(), "{command} did not start: {early:?}");
        assert!(
            walks
                .running()
                .iter()
                .any(|(_, line)| line.contains(command))
        );
        match end {
            End::Limit => {
                let result = step("limit", fetch).await;
                let result = result.map_err(|e| (e.code, e.status));
                assert_eq!(result, Err(("limit_exceeded", 504)));
            }
            End::Drop => drop(fetch),
            End::Drain => {
                walgit_wal::tasks::begin_drain();
                let result = step("drain", fetch).await;
                assert_eq!(result.map_err(|e| e.code), Ok(None));
            }
        }
        Instant::now()
    });
    walks.check_end(runtime, ended);
}

/// A commit without a parent, or a child of `parent`, with this tree.
fn commit_tree(src: &Source, tree: &str, parent: Option<&str>) -> String {
    let mut args = vec!["commit-tree", "-m", "many", tree];
    args.extend(parent.iter().flat_map(|id| ["-p", *id]));
    git(src.dir.path(), &args, "")
}

fn empty_tree(src: &Source) -> String {
    git(src.dir.path(), &["mktree"], "")
}

#[test]
fn a_fetch_stops_its_walk_at_the_time_limit() {
    let src = source();
    let blobs: Vec<_> = (0..10)
        .map(|n| format!("100644 blob {}\tn{n}\n", src.a1))
        .collect();
    let last = git(src.dir.path(), &["mktree"], &blobs.concat());
    let tip = commit_tree(&src, &repeated(&src, 8, &last), None);
    stop_fetch(&src, &tip, &tip, "ls-tree", End::Limit);
}

/// `git` writes nothing for these trees, so no record can stop the walk.
#[test]
fn a_fetch_stops_a_walk_without_output_at_the_time_limit() {
    let src = source();
    let tip = commit_tree(&src, &repeated(&src, 10, &empty_tree(&src)), None);
    stop_fetch(&src, &tip, &tip, "ls-tree", End::Limit);
    let tree = repeated(&src, 8, &empty_tree(&src));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    stop_fetch(&src, &src.c3, &tip, "diff-tree", End::Limit);
}

#[test]
fn the_drop_of_a_fetch_stops_its_walk() {
    let src = source();
    let tree = repeated(&src, 8, &empty_tree(&src));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    stop_fetch(&src, &src.c3, &tip, "diff-tree", End::Drop);
}

/// In its own process, because a drain applies to all servers of a process.
#[test]
fn a_drain_stops_the_walk_of_a_fetch() {
    const CHILD: &str = "WALGIT_TEST_DRAIN_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let src = source();
        let tree = repeated(&src, 8, &empty_tree(&src));
        let tip = commit_tree(&src, &tree, Some(&src.c3));
        stop_fetch(&src, &src.c3, &tip, "diff-tree", End::Drain);
        return;
    }
    run_in_own_process("a_drain_stops_the_walk_of_a_fetch", CHILD, "1");
}

/// Runs one test of this file again, with this environment variable.
fn run_in_own_process(test: &str, key: &str, value: &str) {
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(key, value)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    let passed = child.status.success() && text.contains("1 passed");
    assert!(passed, "{text}{}", String::from_utf8_lossy(&child.stderr));
}

/// A push of two refs whose walk needs more time than the host permits.
fn stop_push(src: &Source, stored: Option<&str>, name: &str, old: &str, tip: &str, pack: &[u8]) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let short = |c: &mut Config| c.content_fetch.timeout = Duration::from_secs(2);
    let server = runtime.block_on(front_with(short));
    let walks = Walks(server.state.cfg.cache.dir.clone());
    let ended = runtime.block_on(async {
        let handle = repo_without_images(&server, src, "r").await;
        if let Some(stored) = stored {
            publish_commit(&handle, src, stored, tip).await;
        }
        let before = manifest_bytes(&handle).await;
        let refused = refusals(&server, "time_limit").await;
        let second = "refs/heads/second";
        let body = push_body(&[(name, old, tip), (second, "", &src.c3)], pack);
        let started = Instant::now();
        let report = send_push(&server.base_url, "r", body).await;
        let ended = Instant::now();
        // The limit is 2 s. Without it, a later check would refuse the push at the end.
        let time = ended - started;
        assert!(time < Duration::from_secs(4), "{time:?}");
        for name in [name, second] {
            let line = report.lines().find(|l| l.contains(&format!("ng {name} ")));
            assert!(line.is_some_and(|l| l.contains("time limit")), "{report}");
        }
        assert_eq!(manifest_bytes(&handle).await, before);
        assert_eq!(ref_at(&handle, second), None);
        assert!(refusals(&server, "time_limit").await > refused);
        ended
    });
    walks.check_end(runtime, ended);
}

#[test]
fn a_push_stops_its_walk_at_the_time_limit() {
    let src = source();
    let tree = repeated(&src, 7, &empty_tree(&src));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    stop_push(&src, None, WS, "", &tip, &pack);
}

/// The commit is not new, so only the walk through the range reads its trees.
#[test]
fn a_push_stops_the_walk_through_a_range_at_the_time_limit() {
    let src = source();
    let tree = repeated(&src, 8, &empty_tree(&src));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let pack = pack_for(&src, &[], "");
    stop_push(&src, Some(WS), MAIN, &src.c3, &tip, &pack);
}

#[test]
fn an_audit_stops_its_walk_at_the_time_limit() {
    let src = source();
    let tree = repeated(&src, 8, &empty_tree(&src));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let short = |c: &mut Config| c.content_fetch.timeout = Duration::from_secs(2);
    let server = runtime.block_on(front_with(short));
    let walks = Walks(server.state.cfg.cache.dir.clone());
    let ended = runtime.block_on(async {
        let handle = repo_without_images(&server, &src, "r").await;
        publish_without(&handle, &src, ref_update(MAIN, &src.c3, &tip), &[]).await;
        let (value, log) = op(&server.state, "r", "fsck", &[]).await;
        let ended = Instant::now();
        // No object is missing, so the problem is a failure of the task.
        let error = value.unwrap_err();
        assert!(error.contains("found 1 problem(s) (0 missing"), "{error}");
        let found = step("read finding", ops::read_fsck(&handle)).await;
        assert_eq!(found.unwrap().unwrap().problems, 1, "{log:#?}");
        let text = format!("cannot list the required contents of {MAIN}: ");
        let line = log.iter().find(|line| line.contains(&text));
        assert!(line.is_some_and(|l| l.contains("time limit")), "{log:#?}");
        ended
    });
    walks.check_end(runtime, ended);
}

/// The other writer adds a ref and its pack on the same host, between two reads of the
/// first state of the fetch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_during_the_start_of_a_fetch_does_not_end_it() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let (ssh, _) = ssh_scripts(dir.path());
    let private = commit_files(&src, &src.c3, &[("private.txt", Some("private\n"))]);
    let server = front_with(|_| {}).await;
    let first = store_with(&server, &src, "r", &[&src.a1]).await;
    permit(&first, MAIN, &src.c3, &[&src.a1], &["**"]).await;

    // Only a host that did not write the record must read it from the store.
    let (_cache, link, state) = second_host(&server).await;
    let id = RepoId::new("o", "r").unwrap();
    let handle = step("open", state.registry.open(&id)).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let record = handle.manifest().absent_blobs.clone().unwrap();
    let gate = link.gate_next("get", &record.key);
    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let req = direct_request(&url, &ssh, fetch_ref(MAIN, &src.c4, &src.c3, &src.c3));
    let run = content_fetch::run(&state, &handle, req, &reporter);
    let publish = async {
        step("read of the record", gate.entered()).await;
        let txn = ref_update(NEXT, "", &private);
        Box::pin(publish_without(&handle, &src, txn, &[])).await;
        gate.release();
    };
    let (result, ()) = tokio::join!(step("run", Box::pin(run)), publish);
    result.unwrap();
    assert_eq!(ref_at(&handle, MAIN).as_deref(), Some(&*src.c4));
    assert_eq!(ref_at(&handle, NEXT).as_deref(), Some(&*private));
}

/// While the fetch gets the pack of one publish, another request brings the manifest of the
/// next publish without its pack.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newer_manifest_during_the_start_of_a_fetch_does_not_end_it() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let (ssh, _) = ssh_scripts(dir.path());
    let one = commit_files(&src, &src.c3, &[("one.txt", Some("private one\n"))]);
    let two = commit_files(&src, &src.c3, &[("two.txt", Some("private two\n"))]);
    let server = front_with(|c| c.wal.prefetch_packs = false).await;
    let first = store_with(&server, &src, "r", &[&src.a1]).await;
    permit(&first, MAIN, &src.c3, &[&src.a1], &["**"]).await;

    let (_cache, link, state) = second_host(&server).await;
    let id = RepoId::new("o", "r").unwrap();
    let handle = step("open", state.registry.open(&id)).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let known = handle.manifest().packs.clone();
    publish_commit(&first, &src, "refs/heads/one", &one).await;
    let packs = first.manifest().packs.clone();
    let new = packs.iter().find(|p| !known.contains(p)).unwrap();
    let gate = link.gate_next("get", &new.checksum);

    let task = begin_fetch(&handle);
    let reporter = task.reporter();
    let req = direct_request(&url, &ssh, fetch_ref(MAIN, &src.c4, &src.c3, &src.c3));
    let run = content_fetch::run(&state, &handle, req, &reporter);
    let publish = async {
        step("download", gate.entered()).await;
        publish_commit(&first, &src, "refs/heads/two", &two).await;
        drop(step("sync refs", handle.sync_refs()).await.unwrap());
        assert_eq!(ref_at(&handle, "refs/heads/two").as_deref(), Some(&*two));
        gate.release();
    };
    let (result, ()) = tokio::join!(step("run", Box::pin(run)), publish);
    result.unwrap();
    assert_eq!(ref_at(&handle, MAIN).as_deref(), Some(&*src.c4));
}

// ---------------------------------------------------------------------------
// Special files that arrive after their tree
// ---------------------------------------------------------------------------

/// `git` refuses the name of this submodule. All tests write to one log, so each content
/// has its own `note` and thus its own ID.
fn bad_modules(note: &str) -> String {
    format!("# {note}\n[submodule \"../../x\"]\n\tpath = x\n\turl = https://example.invalid/x\n")
}

/// A commit on `parent` that adds this executable file.
fn commit_executable(src: &Source, parent: &str, name: &str, text: &str) -> String {
    let work = src.dir.path();
    commit_files(src, parent, &[(name, Some(text))]);
    let mode = std::fs::Permissions::from_mode(0o755);
    std::fs::set_permissions(work.join(name), mode).unwrap();
    git(work, &["commit", "-q", "--amend", "--no-edit", "-a"], "");
    git(work, &["rev-parse", "HEAD"], "")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_special_file_of_a_remote_is_refused() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let url = bare_remote(&src, dir.path(), false);
    let bare = dir.path().join("r.git");
    let (ssh, _) = ssh_scripts(dir.path());
    let logs = Logs::get();
    let (modules, unchecked) = (bad_modules("late"), bad_modules("without the check"));
    let twice = bad_modules("with a second name");
    let (executable, later) = (bad_modules("executable"), bad_modules("later commit"));
    let good = "[submodule \"x\"]\n\tpath = x\n\turl = https://example.invalid/x\n";
    let long = format!("*.txt {}\n", "a".repeat(3000));

    let (all, no_modules) = (&["*"][..], &["*", "!.gitmodules"][..]);
    let no_attributes = &["*", "!.gitattributes"][..];
    let name_error = Some("gitmodulesName");
    for (n, (kind, files, first, second, fsck, error)) in [
        (
            "start",
            &[(".gitmodules", &*modules)][..],
            no_modules,
            all,
            true,
            name_error,
        ),
        (
            "start",
            &[(".gitattributes", &*long)],
            no_attributes,
            all,
            true,
            Some("gitattributesLineLength"),
        ),
        // The list permits only the other name of the content.
        (
            "start",
            &[(".gitmodules", &*twice), ("x.txt", &*twice)],
            &["a.txt"],
            no_modules,
            true,
            name_error,
        ),
        (
            "start",
            &[(".gitmodules", good)],
            no_modules,
            all,
            true,
            None,
        ),
        (
            "executable",
            &[(".gitmodules", &*executable)],
            no_modules,
            all,
            true,
            name_error,
        ),
        // The start of the range does not have the name.
        (
            "later",
            &[(".gitmodules", &*later)],
            no_modules,
            all,
            true,
            name_error,
        ),
        (
            "start",
            &[(".gitmodules", &*unchecked)],
            no_modules,
            all,
            false,
            None,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let files: Vec<_> = files
            .iter()
            .map(|(name, text)| (*name, Some(*text)))
            .collect();
        let mut tip = commit_files(&src, &src.c3, &files);
        if kind == "executable" {
            tip = commit_executable(&src, &src.c3, files[0].0, files[0].1.unwrap());
        }
        let from = if kind == "later" { &src.c3 } else { &tip };
        let file = blob(&src, &tip, files[0].0);
        let spec = format!("{tip}:refs/heads/late-{n}");
        git(
            src.dir.path(),
            &["push", "-q", bare.to_str().unwrap(), &spec],
            "",
        );
        let (server, handle) = empty_front(|c| c.wal.fsck_objects = fsck).await;
        let task = begin_fetch(&handle);
        let reporter = task.reporter();
        let go = |old: &str, paths: &[&str]| {
            let mut req = direct_request(&url, &ssh, fetch_ref(MAIN, &tip, old, from));
            req.paths = Some(paths.iter().map(ToString::to_string).collect());
            let run = content_fetch::run(&server.state, &handle, req, &reporter);
            step("run", Box::pin(run))
        };
        go("", first).await.unwrap();
        assert!(!has(&objects(&handle), &file), "{n}");
        let before = manifest_bytes(&handle).await;
        let result = go(&tip, second).await;
        assert_eq!(has(&objects(&handle), &file), error.is_none(), "{n}");
        let Some(error) = error else {
            result.unwrap();
            continue;
        };
        let e = result.err().unwrap();
        assert_eq!((e.code, e.status), ("remote_failed", 502), "{n}: {e}");
        assert_eq!(manifest_bytes(&handle).await, before, "{n}");
        let text = logs.text();
        let cause = text
            .lines()
            .find(|l| l.contains(&format!("{file}: {error}")));
        let event = "content fetch: the received objects are not valid";
        assert!(cause.is_some_and(|l| l.contains(event)), "{n}: {cause:?}");
    }
}

/// Pushes `command` with the content `bad`, which the record names. The tree that has the
/// name of this content is live, and the pack does not have it.
async fn push_late_file(src: &Source, bad: &str, command: (&str, &str, &str), pack: &[u8]) {
    for fsck in [true, false] {
        let server = front_with(|c| c.wal.fsck_objects = fsck).await;
        let handle = store_with(&server, src, "r", &[bad]).await;
        permit(&handle, MAIN, &src.c3, &[bad], &["**"]).await;
        let before = manifest_bytes(&handle).await;
        let report = send_push(&server.base_url, "r", push_body(&[command], pack)).await;
        assert_eq!(has(&objects(&handle), bad), !fsck, "{report}");
        if fsck {
            let refused = format!("ng {} unpack failed: ", command.0);
            let line = report.lines().find(|l| l.contains(&refused));
            let error = format!("{bad}: gitmodulesName");
            assert!(line.is_some_and(|l| l.contains(&error)), "{report}");
            assert_eq!(manifest_bytes(&handle).await, before);
        } else {
            assert!(report.contains(&format!("ok {}", command.0)), "{report}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_a_late_special_file_is_refused() {
    let mut src = source();
    let text = bad_modules("push to a range");
    src.c3 = commit_files(&src, &src.c3, &[(".gitmodules", Some(&text))]);
    let bad = blob(&src, &src.c3, ".gitmodules");
    let tree = tree_of(&src, &src.c3);
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let pack = pack_for(&src, &[], &format!("{tip}\n{bad}\n"));
    Box::pin(push_late_file(&src, &bad, (MAIN, &src.c3, &tip), &pack)).await;
}

/// The new root tree names a live directory, and only this directory names the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_branch_with_a_late_special_file_is_refused() {
    let name = "dir/.gitmodules";
    for executable in [false, true] {
        let mut src = source();
        let text = bad_modules(&format!("push of a branch, executable: {executable}"));
        src.c3 = if executable {
            commit_executable(&src, &src.c3, name, &text)
        } else {
            commit_files(&src, &src.c3, &[(name, Some(&text))])
        };
        let bad = blob(&src, &src.c3, name);
        let live = blob(&src, &src.c3, "dir");
        let entry = format!("040000 tree {live}\tmoved\n");
        let root = git(src.dir.path(), &["mktree"], &entry);
        let tip = commit_tree(&src, &root, None);
        let pack = pack_for(&src, &[], &format!("{tip}\n{root}\n{bad}\n"));
        Box::pin(push_late_file(&src, &bad, (NEXT, "", &tip), &pack)).await;
    }
}

/// `git` does not read the content of a symlink. The range names the first link, and only
/// the new entries of the branch name the second path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_symlink_with_the_name_of_a_special_file_is_stored() {
    let mut src = source();
    let long = format!("*.txt {}", "b".repeat(3000));
    let link = git(src.dir.path(), &["hash-object", "-w", "--stdin"], &long);
    let make = |entries: &str| git(src.dir.path(), &["mktree"], entries);
    let entry = format!("120000 blob {link}\t.gitattributes\n");
    let dir = make(&entry);
    let tree = make(&format!("{entry}040000 tree {dir}\tdir\n"));
    let root = make(&format!("040000 tree {dir}\tmoved\n"));
    src.c3 = commit_tree(&src, &tree, Some(&src.c3));
    let tip = commit_tree(&src, &tree, Some(&src.c3));
    let branch = commit_tree(&src, &root, None);

    let server = front_with(|c| c.wal.fsck_objects = true).await;
    let handle = store_with(&server, &src, "r", &[&link]).await;
    permit(&handle, MAIN, &src.c3, &[&link], &["**"]).await;
    let sent = format!("{tip}\n{branch}\n{root}\n{link}\n");
    let commands = [(MAIN, &*src.c3, &*tip), (NEXT, "", &*branch)];
    let body = push_body(&commands, &pack_for(&src, &[], &sent));
    let report = send_push(&server.base_url, "r", body).await;
    for name in [MAIN, NEXT] {
        assert!(report.contains(&format!("ok {name}\n")), "{report}");
    }
    assert!(has(&objects(&handle), &link));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_can_leave_out_an_excluded_special_file() {
    let src = source();
    let server = front_with(|c| c.wal.fsck_objects = true).await;
    let handle = store_with(&server, &src, "r", &[]).await;
    permit(&handle, MAIN, &src.c3, &[], &["**", "!.gitmodules"]).await;
    let text = bad_modules("not sent");
    let tip = commit_files(&src, &src.c3, &[(".gitmodules", Some(&text))]);
    let file = blob(&src, &tip, ".gitmodules");
    let pack = pack_without(&src, &tip, &src.c3, &[&file]);
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {MAIN}\n")), "{report}");
    assert_eq!(record(&handle).await.absent, [file]);
}

/// The first attempt leaves the file out. Then another writer changes the path list, and
/// the second attempt would store the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_attempt_of_a_push_checks_the_special_files() {
    let mut src = source();
    let text = bad_modules("push with two attempts");
    src.c3 = commit_files(&src, &src.c3, &[(".gitmodules", Some(&text))]);
    let bad = blob(&src, &src.c3, ".gitmodules");
    let tip = commit_tree(&src, &tree_of(&src, &src.c3), None);
    let pack = pack_for(&src, &[], &format!("{tip}\n{bad}\n"));

    let server = front_with(|c| c.wal.fsck_objects = true).await;
    let handle = store_with(&server, &src, "r", &[&bad]).await;
    permit(&handle, MAIN, &src.c3, &[&bad], &["**", "!.gitmodules"]).await;
    let (_state, link, base, _cache) = counted(&server).await;
    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        permit(&handle, "refs/private/list", &src.c3, &[&bad], &["**"]).await;
        gate.release();
    };
    let body = push_body(&[(NEXT, "", &tip)], &pack);
    let (report, ()) = tokio::join!(send_push(&base, "r", body), other);

    let refused = format!("ng {NEXT} unpack failed: ");
    let line = report.lines().find(|l| l.contains(&refused));
    let error = format!("{bad}: gitmodulesName");
    assert!(line.is_some_and(|l| l.contains(&error)), "{report}");
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(ref_at(&handle, NEXT), None);
    assert!(!has(&stored_ids(&handle).await, &bad));
}

/// A check that cannot run gives no answer about the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_ends_if_the_check_of_a_special_file_cannot_run() {
    let mut src = source();
    let text = bad_modules("push without a result of the check");
    src.c3 = commit_files(&src, &src.c3, &[(".gitmodules", Some(&text))]);
    let bad = blob(&src, &src.c3, ".gitmodules");
    let tip = commit_tree(&src, &tree_of(&src, &src.c3), Some(&src.c3));
    let pack = pack_for(&src, &[], &format!("{tip}\n{bad}\n"));

    let dir = tempfile::tempdir().unwrap();
    let (binary, calls) = (dir.path().join("git"), dir.path().join("calls"));
    let text = format!(
        "case \"$*\" in\n*' init '*/check.git) echo \"$*\" >> '{}'; exit 1 ;;\nesac\nexec git \"$@\"",
        calls.display()
    );
    script(&binary, &text);
    let server = front_with(|c| {
        c.wal.fsck_objects = true;
        c.git.binary = binary;
    })
    .await;
    let handle = store_with(&server, &src, "r", &[&bad]).await;
    permit(&handle, MAIN, &src.c3, &[&bad], &["**"]).await;
    let before = manifest_bytes(&handle).await;
    let body = push_body(&[(MAIN, &src.c3, &tip)], &pack);
    let answer = push_request(&server.base_url, "r", body).send();
    let answer = step("send push", answer).await.unwrap();
    assert_eq!(answer.status(), 500);
    assert_eq!(std::fs::read_to_string(calls).unwrap().lines().count(), 1);
    assert_eq!(manifest_bytes(&handle).await, before);
    assert!(!has(&stored_ids(&handle).await, &bad));
}

fn attempt_count(attempts: &Path) -> usize {
    let entries = std::fs::read_dir(attempts).unwrap();
    let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
    names
        .filter(|n| n.starts_with("maintenance-input-"))
        .count()
}

/// Mixed packs, folds and a stopped unit keep each object and the record of a
/// repository with permitted absent blobs, and the pack count falls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_with_an_absent_blob_record() {
    let _slot = ABORT_SLOT.lock().await;
    let src = source();
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.packs.frozen_coverage_target = 0.0;
        c.packs.fold_when_fresh_packs_reach = 4;
    });
    let server = step("start", started).await.unwrap();
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "lifecycle", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;
    let record = handle.manifest().absent_blobs.clone();
    assert!(record.is_some());

    let packs = tempfile::tempdir().unwrap();
    let prefix = packs.path().join("pack");
    let list = ["pack-objects", "-q", prefix.to_str().unwrap()];
    let mut expected = objects(&handle);
    for round in 1..=12 {
        for n in 0..3 {
            if round > 6 {
                break;
            }
            // No ref reaches the new blob, but `a3` belongs to the branch: a mixed pack.
            let text = format!("orphan {round} {n}\n");
            let orphan = git(src.dir.path(), &["hash-object", "-w", "--stdin"], &text);
            let sum = git(src.dir.path(), &list, &format!("{}\n{orphan}\n", src.a3));
            let pack = packs.path().join(format!("pack-{sum}.pack"));
            let idx = pack.with_extension("idx");
            let added = handle.add_pack(&pack, &idx, 0, None);
            step("add", added).await.unwrap();
            expected.push(format!("{orphan} blob"));
        }
        drop(step("sync", handle.sync()).await.unwrap());
        if round == 3 {
            *TEST_ABORT_AFTER.lock() = Some((handle.id().to_string(), Phase::Step));
        }
        let outcome = compact(&handle, CompactRequest::default()).await;
        *TEST_ABORT_AFTER.lock() = None;
        assert_eq!(outcome.is_err(), round == 3, "unit {round}: {outcome:?}");
        drop(step("sync", handle.sync()).await.unwrap());
    }

    let attempts = server.state.cfg.cache.dir.join("_pack-lifecycle/attempts");
    assert_eq!(attempt_count(&attempts), 0);
    let manifest = handle.manifest();
    assert_eq!(manifest.packs.len(), 5, "{:#?}", manifest.packs);
    assert!(manifest.packs.iter().all(|p| !p.pack_groups.is_empty()));
    assert_eq!(manifest.absent_blobs, record);
    assert!(!certified(&handle));
    let midx = handle.local().path().join("objects/pack/multi-pack-index");
    assert!(!midx.exists());
    expected.sort();
    assert_eq!(objects(&handle), expected);
    let (found, _) = audit(&server.state, &handle, &["connectivity"]).await;
    assert_eq!(found.problems, 0, "{found:?}");
}

/// A complete unit of one repository keeps the stopped attempt of another one, which
/// then resumes. A journal of more than 24 hours protects nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_keeps_the_scratch_of_another_repository() {
    let _slot = ABORT_SLOT.lock().await;
    let src = source();
    let server = start().await;
    let cache = server.state.cfg.cache.dir.clone();
    let mut handles = Vec::new();
    for name in ["one", "two", "three"] {
        let handle = store_with(&server, &src, name, &[]).await;
        point(&handle, MAIN, &src.c3).await;
        handles.push(handle);
    }
    let stop = async |handle: &RepoHandle, phase| {
        *TEST_ABORT_AFTER.lock() = Some((handle.id().to_string(), phase));
        let stopped = compact(handle, FULL).await;
        *TEST_ABORT_AFTER.lock() = None;
        stopped.unwrap_err();
    };
    stop(&handles[0], Phase::Step).await;
    compact(&handles[1], FULL).await.unwrap();
    let lines = Mutex::new(Vec::new());
    let log = |line: String| lines.lock().unwrap().push(line);
    let resumed = Box::pin(compact_repo(&handles[0], FULL, &log));
    step("resume", resumed).await.unwrap();
    let lines = lines.into_inner().unwrap();
    let resumed = lines.iter().any(|l| l.contains("resumed validated"));
    assert!(resumed, "{lines:#?}");

    stop(&handles[2], Phase::Sealed).await;
    let kept = sweep_scratch(&cache).await;
    assert_eq!(kept.removed, 0, "a new journal protects its attempt");
    let journal = cache.join("_pack-lifecycle/o/three.json");
    let old = SystemTime::now() - Duration::from_hours(25);
    let file = std::fs::File::options().write(true).open(&journal).unwrap();
    file.set_modified(old).unwrap();
    // A child of another test can hold a copy of the lock until its `exec`.
    let mut removed = 0;
    for _ in 0..100 {
        removed += sweep_scratch(&cache).await.removed;
        if removed > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(removed, 1, "an old journal protects nothing");
    assert!(!journal.exists());
}

/// The sync after a push also writes the MIDX. Its lock must not stop a unit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_midx_lock_does_not_stop_a_unit() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "lock", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let before = objects(&handle);
    let midx = handle.local().path().join("objects/pack/multi-pack-index");
    let lock = midx.with_extension("lock");
    std::fs::write(&lock, "").unwrap();
    let lines = Mutex::new(Vec::new());
    let log = |line: String| lines.lock().unwrap().push(line);
    let outcome = step("compact", Box::pin(compact_repo(&handle, FULL, &log))).await;
    let published = matches!(outcome, Ok(CompactOutcome::Published { .. }));
    assert!(published, "{outcome:?}");
    let lines = lines.into_inner().unwrap();
    let warned = lines
        .iter()
        .any(|l| l.contains("segmented MIDX unavailable"));
    assert!(warned, "{lines:#?}");
    std::fs::remove_file(&lock).unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(objects(&handle), before);
}

/// `compact_repo` ends before a unit if a repository has no work, so the pass sweeps too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_sweeps_an_idle_cache() {
    let server = start().await;
    let attempts = server.state.cfg.cache.dir.join("_pack-lifecycle/attempts");
    std::fs::create_dir_all(attempts.join("maintenance-input-old")).unwrap();
    let pass = walgit_server::maintain::run_pass(&server.state);
    step("pass", pass).await.unwrap();
    assert_eq!(attempt_count(&attempts), 0);
}

/// A unit writes a log line between its sync and the copy of its inputs, if it
/// removes an old attempt. Only the pin of the unit keeps the packs at that time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_cleanup_keeps_the_packs_of_a_unit() {
    let src = source();
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.cache.disk_high_watermark = f64::MIN_POSITIVE;
        c.cache.evict_idle_after = Duration::ZERO;
        c.packs.frozen_coverage_target = 0.0;
    });
    let server = step("start", started).await.unwrap();
    let handle = store_with(&server, &src, "unit", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let before = objects(&handle);
    let attempts = server.state.cfg.cache.dir.join("_pack-lifecycle/attempts");
    std::fs::create_dir_all(attempts.join("maintenance-input-old")).unwrap();

    let registry = &server.state.registry;
    let evicted = Mutex::new(Vec::new());
    let log = |line: String| {
        if line.contains("abandoned scratch") {
            let runtime = tokio::runtime::Handle::current();
            let pass = || runtime.block_on(registry.evict_idle());
            let report = tokio::task::block_in_place(pass).unwrap();
            evicted.lock().unwrap().push(report.evicted);
        }
    };
    let outcome = step("compact", Box::pin(compact_repo(&handle, FULL, &log))).await;
    let published = matches!(outcome, Ok(CompactOutcome::Published { .. }));
    assert!(published, "{outcome:?}");
    assert_eq!(evicted.into_inner().unwrap(), [0]);
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(objects(&handle), before);

    // Only the pin kept them.
    let report = step("pass", registry.evict_idle()).await.unwrap();
    assert_eq!(report.evicted, 1, "{report:?}");
}

/// Pushes a new branch at a commit that the server has. With `damage`, the loaded pack
/// index is bad, so the walk of the push panics.
async fn push_new_branch(damage: bool) -> anyhow::Result<String> {
    // An index of version 2: header, fanout table, IDs, checksums, offsets.
    const TABLES: usize = 8 + 256 * 4;
    // The commit-graph task of the first push opens the packs again, maybe after the damage.
    let server = Server::start_with_tweak(|c| c.git.commit_graph = false)
        .await
        .unwrap();
    server.put_repo("o", "panic").await.unwrap();
    let url = server.repo_url("o", "panic");
    let src = TestRepo::synthetic(1, 1).unwrap();
    git_in(&src, &["push", "-q", &url, "main"]).unwrap();
    let id = RepoId::new("o", "panic").unwrap();
    let handle = server.state.registry.open(&id).await.unwrap();
    let local = handle.local();
    let mut indexes = Vec::new();
    for pack in local.packs().unwrap() {
        let idx = local.pack_path(&pack.checksum).with_extension("idx");
        // Git writes a read-only file, and this test needs to change it.
        let copy = idx.with_extension("copy");
        std::fs::write(&copy, std::fs::read(&idx).unwrap()).unwrap();
        std::fs::rename(&copy, &idx).unwrap();
        indexes.push(idx);
    }
    assert!(!indexes.is_empty(), "the host must have a local pack");
    // This examines each index. The server sees a later change in its map.
    local.refresh().unwrap();
    for idx in indexes.iter().filter(|_| damage) {
        let bytes = std::fs::read(idx).unwrap();
        let count = u32::from_be_bytes(bytes[TABLES - 4..TABLES].try_into().unwrap()) as usize;
        // Each offset names an entry of a table that this index does not have.
        let offsets = TABLES + count * (20 + 4);
        let mut file = std::fs::OpenOptions::new().write(true).open(idx).unwrap();
        file.seek(std::io::SeekFrom::Start(offsets as u64)).unwrap();
        file.write_all(&vec![0xff; count * 4]).unwrap();
    }
    // A push without a new object does not open the index again.
    git_in(&src, &["push", &url, "main:refs/heads/feature"])?;
    git_in(&src, &["ls-remote", &url])
}

/// The client gets a fixed text, and the log gets the text of the panic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_report_hides_the_text_of_a_panic() {
    Logs::get();
    let answer = push_new_branch(true).await.unwrap_err().to_string();
    assert!(!answer.contains("with message"), "{answer}");
    let fixed = "connectivity: io error: task panicked";
    assert!(answer.contains(fixed), "{answer}");
    let log = Logs::get().text();
    let mut lines = log.lines().filter(|l| l.contains("a task gave no result"));
    assert!(
        lines.any(|l| l.contains("with message")),
        "no cause in the log"
    );
}

/// The control of the test above: only the damage makes that push fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_of_a_new_branch_passes_with_a_good_index() {
    let refs = push_new_branch(false).await.unwrap();
    assert!(refs.contains("refs/heads/feature"), "{refs}");
}

/// Changes one byte in the middle of an object of the store. A second call restores it.
async fn flip(handle: &RepoHandle, key: &str) {
    let (_, body) = handle.store().get_bytes(key).await.unwrap().unwrap();
    let mut body = body.to_vec();
    let middle = body.len() / 2;
    body[middle] ^= 1;
    let put = handle.store().put_bytes(key, body, PutMode::Overwrite);
    put.await.unwrap();
}

/// The checksums of the damaged live packs, and the number of due packs.
async fn checked(handle: &RepoHandle) -> (Vec<String>, usize) {
    drop(step("sync refs", handle.sync_refs()).await.unwrap());
    let (checks, _) = step("read checks", pack_checks::read(handle))
        .await
        .unwrap();
    let manifest = handle.manifest();
    let damaged = pack_checks::damaged(&manifest, &checks);
    let names = damaged.iter().map(|c| c.checksum.clone()).collect();
    (names, pack_checks::due(&manifest, &checks).len())
}

/// Adds a pack with one new blob, and returns the checksum of the pack.
async fn add_blob(handle: &RepoHandle, src: &Source, text: &str) -> String {
    let blob = git(src.dir.path(), &["hash-object", "-w", "--stdin"], text);
    add_ids(handle, src, &[&blob]).await
}

async fn add_ids(handle: &RepoHandle, src: &Source, ids: &[&str]) -> String {
    let packs = tempfile::tempdir().unwrap();
    let (checksum, pack) = pack_files(src, packs.path(), ids);
    let idx = pack.with_extension("idx");
    let added = handle.add_pack(&pack, &idx, 0, None);
    step("add pack", added).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    checksum
}

async fn health(server: &Server, name: &str) -> Value {
    let path = format!("/o/{name}/api/overview");
    let page = step("read overview", server.get_text(&path, &[])).await;
    let page: Value = serde_json::from_str(&page.unwrap()).unwrap();
    page["health"].clone()
}

/// The issues of the overview page as one text.
async fn issues(server: &Server, name: &str) -> String {
    health(server, name).await["issues"].to_string()
}

/// Only audits and checks of the packs are due.
async fn start_audits() -> Server {
    let started = Server::start_with_tweak(|c| {
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
    });
    step("start", started).await.unwrap()
}

/// The host has a good copy, so its audits are clean. The damage is in the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_audit_ends_the_finding_of_a_pack() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "kept", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let name = handle.manifest().packs[0].checksum.clone();
    flip(&handle, &keys::pack_key(&name)).await;
    let (value, log) = op(&server.state, "kept", "verify-packs", &[]).await;
    assert!(value.unwrap_err().contains("1 damaged"), "{log:#?}");
    for flags in [&["connectivity"][..], &[]] {
        let (found, log) = audit(&server.state, &handle, flags).await;
        assert_eq!(found.problems, 0, "{log:#?}");
        assert_eq!(checked(&handle).await, (vec![name.clone()], 0), "{flags:?}");
        let issues = issues(&server, "kept").await;
        assert!(
            issues.contains(&format!("pack {name} in the store")),
            "{issues}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finding_ends_with_a_clean_check_or_with_its_pack() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "ends", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let name = handle.manifest().packs[0].checksum.clone();
    let key = keys::pack_key(&name);
    let verify = || op(&server.state, "ends", "verify-packs", &[]);

    flip(&handle, &key).await;
    assert!(verify().await.0.is_err());
    assert_eq!(checked(&handle).await, (vec![name.clone()], 0));
    // The operator restores the object.
    flip(&handle, &key).await;
    assert!(verify().await.0.is_ok());
    assert_eq!(checked(&handle).await, (vec![], 0));

    flip(&handle, &key).await;
    assert!(verify().await.0.is_err());
    // The compaction reads the good copy of this host.
    compact(&handle, FULL).await.unwrap();
    let packs = handle.manifest().packs.len();
    assert_eq!(checked(&handle).await, (vec![], packs));
    assert!(verify().await.0.is_ok());
    let (checks, _) = pack_checks::read(&handle).await.unwrap();
    // No record of a pack that left the manifest.
    assert_eq!(checks.packs.len(), packs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_new_pack_starts_a_check() {
    let src = source();
    let server = start_audits().await;
    let handle = store_with(&server, &src, "one-time", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let pass = || step("pass", walgit_server::maintain::run_pass(&server.state));

    // The audit and the check of the two packs.
    assert_eq!(pass().await.unwrap().units, 2);
    assert_eq!(next(&server, &handle).await, Unit::Idle);
    let (first, _) = pack_checks::read(&handle).await.unwrap();
    assert_eq!(first.packs.len(), 2);

    add_blob(&handle, &src, "new").await;
    assert_eq!(next(&server, &handle).await, Unit::VerifyPacks(1));
    assert_eq!(pass().await.unwrap().units, 1);
    assert_eq!(next(&server, &handle).await, Unit::Idle);
    let (second, _) = pack_checks::read(&handle).await.unwrap();
    assert_eq!(second.packs.len(), 3);
    // The records have a time, so an equal record shows that nobody read the pack again.
    assert!(first.packs.iter().all(|p| second.packs.contains(p)));

    add_blob(&handle, &src, "newer").await;
    let off = server.start_sibling_with(|c| {
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
        c.maintenance.fsck_interval = Duration::ZERO;
    });
    let off = step("sibling", off).await.unwrap();
    assert_eq!(next(&off, &handle).await, Unit::Idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_problem_of_a_full_audit_stays_until_a_full_audit_is_clean() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "full", &[&src.a1]).await;
    point(&handle, MAIN, &src.c3).await;
    let (value, log) = op(&server.state, "full", "verify-packs", &[]).await;
    assert!(value.is_ok(), "{value:?} {log:#?}");
    assert_eq!(checked(&handle).await, (vec![], 0));

    let (found, _) = audit(&server.state, &handle, &[]).await;
    let text = format!("the last full audit found {} problem(s)", found.problems);
    assert!(found.problems > 0);
    // Each clean pack is due again.
    assert_eq!(checked(&handle).await, (vec![], 2));

    add_ids(&handle, &src, &[&src.a1]).await;
    let (found, log) = audit(&server.state, &handle, &["connectivity"]).await;
    assert_eq!(found.problems, 0, "{log:#?}");
    let kept = issues(&server, "full").await;
    assert!(kept.contains(&text), "{kept}");

    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.problems, 0, "{log:#?}");
    let ended = issues(&server, "full").await;
    assert!(!ended.contains("full audit"), "{ended}");
}

/// The second host writes its results after the first host stored a finding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_writers_keep_both_results() {
    let src = source();
    let server = start().await;
    let handle = store_with(&server, &src, "writers", &[]).await;
    let (_cache, link, second) = second_host(&server).await;
    let gate = link.gate_next("put", keys::PACK_CHECKS);
    let task = begin(&second, "writers", "verify-packs", &[]).await;
    step("write of the records", gate.entered()).await;

    let name = add_blob(&handle, &src, "third").await;
    flip(&handle, &keys::pack_key(&name)).await;
    let (value, log) = op(&server.state, "writers", "verify-packs", &["due"]).await;
    assert!(value.is_err(), "{log:#?}");
    gate.release();
    let (value, log) = finish(&task).await;
    assert!(value.is_ok(), "{value:?} {log:#?}");
    assert_eq!(checked(&handle).await, (vec![name], 0));
}

/// The second host has no copy, and it refuses a download with a wrong size.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_audit_does_not_stop_the_check() {
    let src = source();
    let server = start_audits().await;
    let handle = store_with(&server, &src, "truncated", &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let name = handle.manifest().packs[0].checksum.clone();
    let key = keys::pack_key(&name);
    let (_, body) = handle.store().get_bytes(&key).await.unwrap().unwrap();
    let half = body[..body.len() / 2].to_vec();
    let put = handle.store().put_bytes(&key, half, PutMode::Overwrite);
    put.await.unwrap();

    let (_cache, _link, second) = second_host(&server).await;
    let pass = walgit_server::maintain::run_pass(&second);
    let report = step("pass", pass).await.unwrap();
    // The audit and the check end with an error.
    assert_eq!((report.units, report.skipped), (0, 2), "{report:?}");
    assert!(ops::read_fsck(&handle).await.unwrap().is_none());
    assert_eq!(checked(&handle).await, (vec![name], 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_repair_does_not_stop_the_check() {
    let src = source();
    let server = start_audits().await;
    let handle = store_with(&server, &src, "repair-fails", &[&src.a1]).await;
    point(&handle, MAIN, &src.c3).await;
    audit(&server.state, &handle, &["connectivity"]).await;
    // No repository has this name.
    let upstream = server.repo_url("o", "none");
    let settings = format!("{}/o/repair-fails/api/settings", server.base_url);
    let put = reqwest::Client::new()
        .put(settings)
        .header("Content-Type", "application/toml")
        .body(format!("[upstream]\ngit = \"{upstream}\"\n"));
    let answer = step("settings", put.send()).await.unwrap();
    assert!(answer.status().is_success());
    let name = handle.manifest().packs[0].checksum.clone();
    flip(&handle, &keys::pack_key(&name)).await;

    assert_eq!(next(&server, &handle).await, Unit::Repair(1));
    let pass = walgit_server::maintain::run_pass(&server.state);
    step("pass", pass).await.unwrap();
    assert_eq!(checked(&handle).await, (vec![name], 0));
}

/// As `start_audits`, but only a test reads the packs.
async fn start_checks() -> Server {
    let started = Server::start_with_tweak(|c| {
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
        c.wal.prefetch_packs = false;
    });
    step("start", started).await.unwrap()
}

async fn check_of(handle: &RepoHandle, pack: &str) -> Option<PackCheck> {
    let read = step("read checks", pack_checks::read(handle)).await;
    let (checks, _) = read.unwrap();
    checks.packs.into_iter().find(|c| c.checksum == pack)
}

/// The store gives no byte of these objects at or after `from`. HEAD stays good.
fn unreadable(from: u64, objects: &[&str]) -> FaultPlan {
    FaultPlan {
        unreadable_from: Some(from),
        ..Default::default()
    }
    .with_only(objects)
}

/// The second host cannot read one pack from the byte that `from` gives for its size.
async fn a_read_error_is_its_own_finding(repo: &str, from: fn(u64) -> u64) {
    let src = source();
    let server = start_checks().await;
    let handle = store_with(&server, &src, repo, &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let pass = || step("pass", walgit_server::maintain::run_pass(&server.state));
    assert_eq!(pass().await.unwrap().units, 2);
    let pack = handle.manifest().packs[0].clone();
    let (name, key) = (&pack.checksum, keys::pack_key(&pack.checksum));
    let (_cache, link, second) = second_host(&server).await;
    let verify = async || op(&second, repo, "verify-packs", &[]).await.0;
    let fault = unreadable(from(pack.pack_size), &[&key]);

    link.set(fault.clone());
    let error = verify().await.unwrap_err();
    assert!(error.contains("0 damaged, 1 not readable"), "{error}");
    let first = check_of(&handle, name).await.unwrap();
    assert_eq!(first.damage, "");
    let failure = first.unreadable.clone().unwrap();
    assert_eq!((&failure.key, failure.offset), (&key, 0));
    let text = format!("the store cannot read pack {name}: {key} from byte 0");
    let health = health(&server, repo).await;
    assert_eq!(health["status"], "degraded");
    assert!(health["issues"].to_string().contains(&text), "{health}");
    // The next check finds the same failure and writes nothing.
    assert!(verify().await.is_err());
    assert_eq!(check_of(&handle, name).await, Some(first));

    // The pack stays due, and a clean read ends the finding.
    assert_eq!(next(&server, &handle).await, Unit::VerifyPacks(1));
    assert_eq!(pass().await.unwrap().units, 1);
    let clean = check_of(&handle, name).await.unwrap();
    assert_eq!((clean.damage, clean.unreadable), (String::new(), None));

    // An error of the store does not end a finding about wrong bytes.
    link.heal();
    flip(&handle, &key).await;
    assert!(verify().await.unwrap_err().contains("1 damaged"));
    link.set(fault);
    assert!(verify().await.is_err());
    let both = check_of(&handle, name).await.unwrap();
    assert!(both.damage.contains("ends with"), "{both:?}");
    assert!(both.unreadable.is_some(), "{both:?}");

    let gauge = format!("walgit_repo_damaged_packs{{repo=\"o/{repo}\"}}");
    assert_eq!(next(&server, &handle).await, Unit::VerifyPacks(1));
    assert_eq!(metric(&server, &gauge).await, Some(1));
    // The operator restores the object.
    flip(&handle, &key).await;
    assert_eq!(pass().await.unwrap().units, 1);
    assert_eq!(next(&server, &handle).await, Unit::Idle);
    assert_eq!(metric(&server, &gauge).await, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_that_ends_early_is_no_damage() {
    a_read_error_is_its_own_finding("ends-early", |size| size / 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_read_with_a_good_head_is_no_damage() {
    a_read_error_is_its_own_finding("refused-read", |_| 0).await;
}

/// A static download of a pack or an index, as a client sees it. `true`: the body is complete.
async fn download(state: &AppState, repo: &str, file: &str, range: Option<&str>) -> bool {
    let route = RepoRoute {
        id: RepoId::new("o", repo).unwrap(),
        subpath: format!("packfiles/{file}"),
        had_git_suffix: false,
    };
    let mut headers = HeaderMap::new();
    if let Some(range) = range {
        headers.insert("range", range.parse().unwrap());
    }
    let answer = packfile_uri::get(state, &route, &Method::GET, &headers, None);
    let Ok(answer) = step("download", answer).await else {
        return false;
    };
    let body = axum::body::to_bytes(answer.into_body(), usize::MAX);
    step("read body", body).await.is_ok()
}

/// Waits until a host stored the finding of the pack.
async fn finding(handle: &RepoHandle, pack: &str) -> PackCheck {
    let wait = async {
        loop {
            let check = check_of(handle, pack).await;
            if let Some(check) = check.filter(|c| c.unreadable.is_some()) {
                return check;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    step("finding", wait).await
}

/// The second host serves the downloads, and the first host does the maintenance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_failed_downloads_give_one_finding() {
    let src = source();
    let server = start_checks().await;
    let repo = "failed-reads";
    let handle = store_with(&server, &src, repo, &[]).await;
    point(&handle, MAIN, &src.c3).await;
    let pass = || step("pass", walgit_server::maintain::run_pass(&server.state));
    assert_eq!(pass().await.unwrap().units, 2);
    assert_eq!(next(&server, &handle).await, Unit::Idle);
    let manifest = handle.manifest();
    let (bad, last) = (&manifest.packs[0], &manifest.packs[1]);
    // A failed read of an index is also a failed read of its pack.
    let (bad_key, last_key) = (keys::pack_key(&bad.checksum), keys::idx_key(&last.checksum));
    let (bad_file, last_file) = (
        format!("{}.pack", bad.checksum),
        format!("{}.idx", last.checksum),
    );
    let from = bad.pack_size / 2;
    let (_cache, link, second) = second_host(&server).await;

    // Bodies that end early.
    link.set(unreadable(from, &[&bad_key]));
    for _ in 0..5 {
        assert!(!download(&second, repo, &bad_file, None).await);
    }
    let first = finding(&handle, &bad.checksum).await;
    let failure = first.unreadable.clone().unwrap();
    assert_eq!((&failure.key, failure.offset), (&bad_key, from));

    // Errors of GET. The task reads in sequence, so the finding of the last pack shows
    // that it handled all other reads.
    link.set(unreadable(0, &[&bad_key, &last_key]));
    let range = format!("bytes={from}-");
    for _ in 0..5 {
        assert!(!download(&second, repo, &bad_file, Some(&range)).await);
    }
    assert!(!download(&second, repo, &last_file, None).await);
    let failure = finding(&handle, &last.checksum).await.unreadable.unwrap();
    assert_eq!((&failure.key, failure.offset), (&last_key, 0));
    // The record has a time, so an equal record shows that there was one write.
    assert_eq!(check_of(&handle, &bad.checksum).await, Some(first));

    let gauge = format!("walgit_repo_unreadable_packs{{repo=\"o/{repo}\"}}");
    assert_eq!(next(&server, &handle).await, Unit::VerifyPacks(2));
    assert_eq!(metric(&server, &gauge).await, Some(2));
    assert_eq!(pass().await.unwrap().units, 1);
    assert_eq!(next(&server, &handle).await, Unit::Idle);
    assert_eq!(metric(&server, &gauge).await, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_fault_gives_no_finding() {
    let src = source();
    let server = start_checks().await;
    let repo = "short-fault";
    let handle = store_with(&server, &src, repo, &[]).await;
    let manifest = handle.manifest();
    let (short, last) = (&manifest.packs[0].checksum, &manifest.packs[1].checksum);
    let (_cache, link, second) = second_host(&server).await;

    // An outage starts after the check read the records. The store gives the records
    // again at the end, but the check read no pack, so it has no success.
    let gate = link.gate_next("get", keys::PACK_CHECKS);
    let task = begin(&second, repo, "verify-packs", &[]).await;
    step("read of the records", gate.entered()).await;
    link.set(unreadable(0, &[".pack", ".idx", keys::MANIFEST]));
    gate.release();
    let error = finish(&task).await.0.unwrap_err();
    assert!(error.contains("the store does not answer"), "{error}");
    link.heal();
    assert_eq!(checked(&handle).await, (vec![], manifest.packs.len()));

    // The answer of the request does not wait for the task, which stops at the gate.
    let gate = link.gate_next("get", keys::PACK_CHECKS);
    link.set(unreadable(0, &[&keys::pack_key(short)]));
    assert!(!download(&second, repo, &format!("{short}.pack"), None).await);
    step("task", gate.entered()).await;
    link.heal();
    gate.release();

    // The finding of the last pack shows that the task handled the first read.
    link.set(unreadable(0, &[&keys::pack_key(last)]));
    assert!(!download(&second, repo, &format!("{last}.pack"), None).await);
    finding(&handle, last).await;
    assert_eq!(check_of(&handle, short).await, None);
}

/// The checks take longer than `server.request_timeout`, and the client is a normal Git.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_long_checks_gets_its_report() {
    let src = source();
    let (server, _handle) = empty_front(|_| {}).await;
    let limit = |c: &mut Config| c.server.request_timeout = Duration::from_secs(8);
    let (_state, link, base, _cache) = counted_with(&server, limit).await;
    let (url, spec) = (format!("{base}/o/r.git"), format!("{}:{MAIN}", src.c3));

    let gate = link.gate_next("get", "policy.json");
    let client = tokio::task::spawn_blocking(move || push(&src, &url, &[&spec]));
    step("checks", gate.entered()).await;
    tokio::time::sleep(Duration::from_secs(11)).await;
    gate.release();
    let text = step("push", client).await.unwrap().unwrap();
    assert!(text.contains("-> main"), "{text}");
}

/// With and without an absent-blob record, and for a delete, which does not read its upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_heartbeat_comes_during_the_checks_and_keeps_the_report() {
    let src = source();
    let server = front_with(|_| {}).await;
    step("put repo", server.put_repo("o", "plain"))
        .await
        .unwrap();
    repo_without_images(&server, &src, "guarded").await;
    let (_state, link, base, _cache) = counted(&server).await;
    let tip = commit_files(&src, &src.c3, &[("b.txt", Some("new\n"))]);
    let all = pack_for(&src, &["--revs"], &format!("{}\n", src.c3));
    let new = pack_without(&src, &tip, &src.c3, &[]);
    let pushes = [
        ("plain", "", src.c3.as_str(), all),
        ("guarded", "", tip.as_str(), new),
        ("guarded", tip.as_str(), "", Vec::new()),
    ];
    for (name, old, id, pack) in pushes {
        let body = push_body_with(SIDE_BAND, &[(WS, old, id)], &pack);
        let gate = link.gate_next("get", "policy.json");
        let answer = step("push", push_request(&base, name, body).send()).await;
        let mut answer = answer.unwrap();
        step("checks", gate.entered()).await;
        let mut bytes = Vec::new();
        let read = async {
            while !has_heartbeat(&bytes) {
                let part = answer.chunk().await.unwrap();
                bytes.extend_from_slice(&part.expect("the response is open"));
            }
        };
        step("heartbeat", read).await;
        gate.release();
        let read = async {
            while let Some(part) = answer.chunk().await.unwrap() {
                bytes.extend_from_slice(&part);
            }
        };
        step("report", read).await;
        let report = band_1(&bytes);
        assert!(report.contains("unpack ok"), "{name} {old}: {report}");
        assert!(
            report.contains(&format!("ok {WS}")),
            "{name} {old}: {report}"
        );
    }
}

/// The upload stops in the middle of its pack. It gets no heartbeat, so the limit ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_that_hangs_gets_no_heartbeat() {
    let src = source();
    let (server, _handle) = empty_front(|_| {}).await;
    let limit = |c: &mut Config| c.server.request_timeout = Duration::from_secs(8);
    let (_state, _link, base, _cache) = counted_with(&server, limit).await;
    let start = push_body_with(SIDE_BAND, &[(MAIN, "", &src.c3)], b"PACK");
    let start = futures::stream::iter([Ok::<_, std::io::Error>(start)]);
    let body = reqwest::Body::wrap_stream(start.chain(futures::stream::pending()));
    let request = push_request(&base, "r", Vec::new()).body(body);
    let mut answer = step("push", request.send()).await.unwrap();
    let mut bytes = Vec::new();
    let read = async {
        while let Ok(Some(part)) = answer.chunk().await {
            bytes.extend_from_slice(&part);
        }
    };
    step("end of the response", read).await;
    assert!(!has_heartbeat(&bytes));
    assert!(!band_1(&bytes).contains("unpack"), "no report");
}

const NO_SIDE_BAND: &str = "\0report-status agent=raw/1";

fn short_limit(c: &mut Config) {
    c.content_fetch.timeout = Duration::from_secs(3);
}

/// A repository without a record and one with a record, and a push of `WS` for each.
async fn two_pushes(server: &Server, src: &Source) -> [(Arc<RepoHandle>, String, Vec<u8>); 2] {
    step("put repo", server.put_repo("o", "plain"))
        .await
        .unwrap();
    let plain = open(server, "plain").await;
    let guarded = repo_without_images(server, src, "guarded").await;
    let tip = commit_files(src, &src.c3, &[("b.txt", Some("new\n"))]);
    let all = pack_for(src, &["--revs"], &format!("{}\n", src.c3));
    let new = pack_without(src, &tip, &src.c3, &[]);
    [(plain, src.c3.clone(), all), (guarded, tip, new)]
}

/// The read of the policy never ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_whose_check_hangs_gets_a_refusal() {
    let src = source();
    let server = front_with(|_| {}).await;
    let pushes = two_pushes(&server, &src).await;
    let (_state, link, base, _cache) = counted_with(&server, short_limit).await;
    let refused = refusals(&server, "hung").await;
    for (name, (handle, tip, pack)) in ["plain", "guarded"].into_iter().zip(pushes) {
        for caps in [NO_SIDE_BAND, SIDE_BAND] {
            let before = manifest_bytes(&handle).await;
            let body = push_body_with(caps, &[(WS, "", &tip)], &pack);
            let gate = link.gate_next("get", "policy.json");
            let answer = step("push", push_request(&base, name, body).send()).await;
            let answer = answer.unwrap();
            assert_eq!(answer.status(), 200);
            let bytes = step("report", answer.bytes()).await.unwrap();
            step("checks", gate.entered()).await;
            let report = if caps == SIDE_BAND {
                band_1(&bytes)
            } else {
                String::from_utf8(bytes.to_vec()).unwrap()
            };
            let line = report.lines().find(|l| l.contains(&format!("ng {WS} ")));
            assert!(
                line.is_some_and(|l| l.contains("no progress")),
                "{name}: {report}"
            );
            assert_eq!(manifest_bytes(&handle).await, before);
        }
    }
    assert!(refusals(&server, "hung").await >= refused + 4);
}

#[test]
fn a_push_whose_git_hangs_leaves_nothing() {
    let src = source();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (server, handle) = runtime.block_on(empty_front(short_limit));
    let walks = Walks(server.state.cfg.cache.dir.clone());
    let info = handle.local().path().join("objects/info");
    std::fs::create_dir_all(&info).unwrap();
    let fifo = info.join("alternates");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let pack = pack_for(&src, &["--revs"], &format!("{}\n", src.c3));
    let body = push_body(&[(MAIN, "", &src.c3)], &pack);

    let ended = runtime.block_on(async {
        let first = send_push(&server.base_url, "r", body.clone());
        let started = step("index-pack", walks.started("index-pack"));
        let (report, ()) = tokio::join!(first, started);
        assert!(report.contains("no progress"), "{report}");
        wait_until("end of git", || walks.running().is_empty()).await;
        let no_file = || push_files(&server, &handle).is_empty();
        wait_until("delete of the files", no_file).await;

        // The lock is free, and the push works again.
        std::fs::remove_file(&fifo).unwrap();
        let report = send_push(&server.base_url, "r", body).await;
        assert!(report.contains(&format!("ok {MAIN}")), "{report}");
        Instant::now()
    });
    walks.check_end(runtime, ended);
}

/// As [`a_push_whose_git_hangs_leaves_nothing`], for a repository with a record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_a_record_whose_index_pack_hangs_leaves_nothing() {
    let src = source();
    let dir = tempfile::tempdir().unwrap();
    let [binary, hang, pid] = ["git", "hang", "pid"].map(|name| dir.path().join(name));
    let text = format!(
        "case \" $* \" in *' index-pack '*) [ -e '{}' ] && echo $$ > '{}' && exec sleep 60 ;; esac\n\
         exec git \"$@\"",
        hang.display(),
        pid.display()
    );
    script(&binary, &text);
    let tweak = |c: &mut Config| {
        c.git.binary = binary;
        short_limit(c);
    };
    let (server, handle) = front_without_images(&src, tweak).await;
    let tip = commit_files(&src, &src.c3, &[("b.txt", Some("new\n"))]);
    let body = push_body(&[(WS, "", &tip)], &pack_without(&src, &tip, &src.c3, &[]));

    std::fs::write(&hang, "").unwrap();
    let report = send_push(&server.base_url, "r", body.clone()).await;
    assert!(report.contains("no progress"), "{report}");
    let pid = std::fs::read_to_string(&pid).expect("index-pack started");
    let stat = format!("/proc/{}/stat", pid.trim());
    // A zombie has ended, but nobody waited for it yet.
    let ended = || std::fs::read_to_string(&stat).map_or(true, |stat| stat.contains(") Z "));
    wait_until("end of git", ended).await;
    let no_file = || push_files(&server, &handle).is_empty();
    wait_until("delete of the files", no_file).await;

    std::fs::remove_file(&hang).unwrap();
    let report = send_push(&server.base_url, "r", body).await;
    assert!(report.contains(&format!("ok {WS}")), "{report}");
}

/// The write of the manifest takes longer than the limit, and it can still commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_longer_than_the_limit_is_a_success() {
    let src = source();
    let server = front_with(|_| {}).await;
    let pushes = two_pushes(&server, &src).await;
    let (_state, link, base, _cache) = counted_with(&server, short_limit).await;
    for (name, (handle, tip, pack)) in ["plain", "guarded"].into_iter().zip(pushes) {
        let gate = link.gate_next("put", keys::MANIFEST);
        let slow = async {
            step("publish", gate.entered()).await;
            tokio::time::sleep(Duration::from_secs(7)).await;
            gate.release();
        };
        let body = push_body(&[(WS, "", &tip)], &pack);
        let (report, ()) = tokio::join!(send_push(&base, name, body), slow);
        assert!(report.contains("unpack ok"), "{name}: {report}");
        assert!(report.contains(&format!("ok {WS}")), "{name}: {report}");
        drop(step("sync", handle.sync()).await.unwrap());
        assert_eq!(ref_at(&handle, WS), Some(tip), "{name}");
    }
}

/// The client waits in the middle of its pack.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_longer_than_the_limit_is_no_hang() {
    let src = source();
    let server = front_with(|_| {}).await;
    let pushes = two_pushes(&server, &src).await;
    let (_state, _link, base, _cache) = counted_with(&server, short_limit).await;
    for (name, (_handle, tip, pack)) in ["plain", "guarded"].into_iter().zip(pushes) {
        let mut start = push_body(&[(WS, "", &tip)], &pack);
        let rest = start.split_off(start.len() - pack.len() / 2);
        let start = futures::stream::iter([Ok::<_, std::io::Error>(start)]);
        let rest = futures::stream::once(async move {
            tokio::time::sleep(Duration::from_secs(7)).await;
            Ok(rest)
        });
        let body = reqwest::Body::wrap_stream(start.chain(rest));
        let report = push_report(push_request(&base, name, Vec::new()).body(body)).await;
        assert!(report.contains(&format!("ok {WS}")), "{name}: {report}");
    }
}

// ---------------------------------------------------------------------------
// The contents rule
// ---------------------------------------------------------------------------

const TAG: &str = "refs/tags/content";

/// Refuses binary contents and contents above 100 bytes.
fn small_text(c: &mut Config) {
    c.contents.text_only = true;
    c.contents.max_file_bytes = Some(100);
}

/// The refused contents of the record: ID, reason and size.
async fn refused(handle: &RepoHandle) -> Vec<(String, &'static str, u64)> {
    drop(step("sync", handle.sync()).await.unwrap());
    let loaded = step("load record", handle.load_absent(&handle.manifest())).await;
    let record = loaded.unwrap();
    let entries = record.iter().flat_map(|record| record.refused.iter());
    let entries = entries.map(|(id, r)| (id.to_string(), r.reason.as_str(), r.size));
    entries.collect()
}

async fn push_commit(server: &Server, src: &Source, name: &str, old: &str, tip: &str) -> String {
    let base = if old.is_empty() { &src.c3 } else { old };
    let body = push_body(&[(name, old, tip)], &pack_without(src, tip, base, &[]));
    send_push(&server.base_url, "r", body).await
}

#[track_caller]
fn assert_ok(report: &str, name: &str) {
    assert!(report.contains(&format!("ok {name}\n")), "{report}");
}

/// A front with the rule whose repository has `c3` on `main`.
async fn front_with_rule(
    src: &Source,
    tweak: impl FnOnce(&mut Config),
) -> (Server, Arc<RepoHandle>) {
    let (server, handle) = empty_front(tweak).await;
    let pack = pack_for(src, &["--revs"], &format!("{}\n", src.c3));
    let body = push_body(&[(MAIN, "", &src.c3)], &pack);
    assert_ok(&send_push(&server.base_url, "r", body).await, MAIN);
    (server, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_content_decides_about_a_refusal() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let texts = ["x.png", "package-lock.json", "x.min.js", "x.map"];
    let mut files: Vec<_> = texts.iter().map(|name| (*name, Some(*name))).collect();
    files.push(("x.ts", Some("a\0b")));
    let tip = commit_files(&src, &src.c3, &files);
    assert_ok(&push_commit(&server, &src, WS, "", &tip).await, WS);
    let binary = blob(&src, &tip, "x.ts");
    assert_eq!(refused(&handle).await, [(binary.clone(), "binary", 3)]);
    let ids = stored_ids(&handle).await;
    assert!(!has(&ids, &binary) && !has(&objects(&handle), &binary));
    for name in texts {
        assert!(has(&ids, &blob(&src, &tip, name)), "{name}");
    }
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_keeps_each_refused_content() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let first = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    assert_ok(&push_commit(&server, &src, WS, "", &first).await, WS);
    let mut expected = vec![(blob(&src, &first, "x.bin"), "binary", 3)];
    assert_eq!(refused(&handle).await, expected);

    let long = "long\n".repeat(30);
    let files = [("long.txt", Some(&*long)), ("copy.bin", Some("a\0b"))];
    let second = commit_files(&src, &first, &files);
    assert_ok(&push_commit(&server, &src, WS, &first, &second).await, WS);
    expected.push((blob(&src, &second, "long.txt"), "too_large", 150));
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);

    // The client does not send the content of a renamed file.
    let files = [("long.txt", None), ("new.txt", Some(&*long))];
    let third = commit_files(&src, &second, &files);
    assert_ok(&push_commit(&server, &src, WS, &second, &third).await, WS);
    assert_eq!(refused(&handle).await, expected);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_refused_content_creates_the_record() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let text = commit_files(&src, &src.c3, &[("b.txt", Some("text\n"))]);
    assert_ok(&push_commit(&server, &src, WS, "", &text).await, WS);
    drop(step("sync", handle.sync()).await.unwrap());
    assert!(handle.manifest().absent_blobs.is_none());

    // A snapshot: a commit without a parent.
    let files = commit_files(&src, &text, &[("x.bin", Some("a\0b"))]);
    let snapshot = commit_tree(&src, &tree_of(&src, &files), None);
    let pack = pack_for(&src, &["--revs"], &format!("{snapshot}\n"));
    let body = push_body(&[(WS, &text, &snapshot)], &pack);
    assert_ok(&send_push(&server.base_url, "r", body).await, WS);
    let binary = blob(&src, &files, "x.bin");
    assert_eq!(refused(&handle).await, [(binary, "binary", 3)]);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_on_a_refused_content_refuses_the_push() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let tip = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    let binary = blob(&src, &tip, "x.bin");
    let tag =
        format!("object {binary}\ntype blob\ntag t\ntagger T <t@example.invalid> 1 +0000\n\nt\n");
    let tag = git(src.dir.path(), &["mktag"], &tag);
    let text = format!("{TAG} points to content that the repository refuses: {binary} (binary)");
    let next = commit_files(&src, &src.c3, &[("b.txt", Some("valid\n"))]);
    for known in [false, true] {
        if known {
            assert_ok(&push_commit(&server, &src, WS, "", &tip).await, WS);
        }
        let before = manifest_bytes(&handle).await;
        for target in [&binary, &tag] {
            for sent in [true, false] {
                if !known && !sent {
                    continue;
                }
                let new = git(
                    src.dir.path(),
                    &[
                        "rev-list",
                        "--objects",
                        "--no-object-names",
                        &next,
                        &format!("^{}", src.c3),
                    ],
                    "",
                );
                let mut ids: Vec<&str> = new.lines().collect();
                if target == &tag {
                    ids.push(&tag);
                }
                if sent {
                    ids.push(&binary);
                }
                let commands = [(TAG, "", target.as_str()), (MAIN, &src.c3, &next)];
                let body = push_body(&commands, &pack_of(&src, &ids));
                let report = send_push(&server.base_url, "r", body).await;
                for name in [TAG, MAIN] {
                    let line = format!("ng {name} {text}\n");
                    assert!(
                        report.contains(&line),
                        "known={known} sent={sent}: {report}"
                    );
                }
                assert_eq!(manifest_bytes(&handle).await, before);
            }
        }
    }
    assert!(!has(&stored_ids(&handle).await, &binary));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edit_of_a_refused_content_needs_a_full_pack() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let advertisement = advertised(&server, "r", "git-receive-pack").await;
    assert!(advertisement.contains(" no-thin"), "{advertisement}");
    let lines: Vec<String> = (0..60).map(|n| format!("line {n}\n")).collect();
    let (lines, start) = (
        lines.concat(),
        lines.iter().take(10).cloned().collect::<String>(),
    );
    let large = commit_files(&src, &src.c3, &[("x.txt", Some(&lines))]);
    assert_ok(&push_commit(&server, &src, WS, "", &large).await, WS);
    let id = blob(&src, &large, "x.txt");
    assert_eq!(
        refused(&handle).await,
        [(id, "too_large", lines.len() as u64)]
    );

    let small = commit_files(&src, &large, &[("x.txt", Some(&start))]);
    let revs = format!("{small}\n^{large}\n");
    let thin = pack_for(&src, &["--revs", "--thin"], &revs);
    let full = pack_for(&src, &["--revs"], &revs);
    assert_ne!(thin, full);
    let before = manifest_bytes(&handle).await;
    let body = push_body(&[(WS, &large, &small)], &thin);
    let report = send_push(&server.base_url, "r", body).await;
    assert!(
        report.contains(&format!("ng {WS} unpack failed: ")),
        "{report}"
    );
    assert_eq!(manifest_bytes(&handle).await, before);

    let spec = format!("{small}:{WS}");
    push(&src, &server.repo_url("o", "r"), &[&spec]).unwrap();
    assert!(has(
        &stored_ids(&handle).await,
        &blob(&src, &small, "x.txt")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_content_needs_a_path_that_both_lists_permit() {
    let src = source();
    let tweak = |c: &mut Config| {
        small_text(c);
        c.contents.paths = vec!["**".into(), "!*.log".into()];
    };
    let server = front_with(tweak).await;
    let handle = store_with_rule(&server, &src).await;
    let files = [
        ("one.log", Some("one\n")),
        ("two.png", Some("two\n")),
        ("both.log", Some("both\n")),
        ("both.txt", Some("both\n")),
        ("bin.log", Some("a\0b")),
    ];
    let tip = commit_files(&src, &src.c3, &files);
    assert_ok(&push_commit(&server, &src, WS, "", &tip).await, WS);
    let ids = stored_ids(&handle).await;
    let absent = record(&handle).await.absent;
    for name in ["one.log", "two.png", "bin.log"] {
        let id = blob(&src, &tip, name);
        assert!(absent.contains(&id) && !has(&ids, &id), "{name}");
    }
    assert!(has(&ids, &blob(&src, &tip, "both.txt")));
    assert_eq!(refused(&handle).await, []);
}

/// `c3` on `main`, with a record that excludes images. The front has a rule.
async fn store_with_rule(server: &Server, src: &Source) -> Arc<RepoHandle> {
    let plain = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.packs.frozen_coverage_target = 0.0;
    });
    let plain = step("start sibling", plain).await.unwrap();
    let copy = store_with(&plain, src, "r", &[]).await;
    let range = ContentRange {
        name: MAIN.into(),
        content_from: src.c3.clone(),
        ..Default::default()
    };
    permit_range(&copy, &src.c3, range, &[], &["**", "!*.png"]).await;
    open(server, "r").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_special_file_is_absent() {
    let src = source();
    let tweak = |c: &mut Config| {
        small_text(c);
        c.wal.fsck_objects = true;
    };
    let (server, handle) = front_with_rule(&src, tweak).await;
    // `git index-pack` refuses a wrong file that the client sends, also with a rule.
    let url = "https://example.invalid/x";
    let comment = "x".repeat(100);
    let modules = format!("[submodule \"x\"]\n\tpath = x\n\turl = {url}\n# {comment}\n");
    let attributes = "* text\0\n";
    let files = [
        (".gitmodules", Some(&*modules)),
        (".gitattributes", Some(attributes)),
    ];
    commit_files(&src, &src.c3, &files);
    let work = src.dir.path();
    std::os::unix::fs::symlink("t".repeat(200), work.join("link")).unwrap();
    git(work, &["add", "link"], "");
    git(work, &["commit", "-q", "--amend", "--no-edit"], "");
    let tip = git(work, &["rev-parse", "HEAD"], "");
    assert_ok(&push_commit(&server, &src, WS, "", &tip).await, WS);
    let mut expected = vec![
        (
            blob(&src, &tip, ".gitmodules"),
            "too_large",
            modules.len() as u64,
        ),
        (
            blob(&src, &tip, ".gitattributes"),
            "binary",
            attributes.len() as u64,
        ),
        (blob(&src, &tip, "link"), "too_large", 200),
    ];
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    let ids = stored_ids(&handle).await;
    assert!(expected.iter().all(|(id, ..)| !has(&ids, id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_pushes_at_the_same_time_keep_both_reasons() {
    let src = source();
    let (server, handle) = front_with_rule(&src, small_text).await;
    let (_state, link, base, _cache) = counted(&server).await;
    let long = "long\n".repeat(30);
    let first = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    let second = commit_files(&src, &src.c3, &[("x.txt", Some(&long))]);
    let body = push_body(
        &[(WS, "", &first)],
        &pack_without(&src, &first, &src.c3, &[]),
    );

    let gate = link.gate_next("put", keys::MANIFEST);
    let other = async {
        step("publish", gate.entered()).await;
        let name = "refs/heads/second";
        assert_ok(&push_commit(&server, &src, name, "", &second).await, name);
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, "r", body), other);
    assert_ok(&report, WS);
    let mut expected = vec![
        (blob(&src, &first, "x.bin"), "binary", 3),
        (blob(&src, &second, "x.txt"), "too_large", 150),
    ];
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// A path that the rule permits again: the ref already accepted the absent content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_wider_paths_keeps_the_old_absent_content() {
    let src = source();
    let narrow = |c: &mut Config| c.contents.paths = vec!["**".into(), "!*.png".into()];
    let (server, handle) = front_with_rule(&src, narrow).await;
    let image = commit_files(&src, &src.c3, &[("logo.png", Some("image\n"))]);
    assert_ok(&push_commit(&server, &src, WS, "", &image).await, WS);
    let logo = blob(&src, &image, "logo.png");
    assert_eq!(record(&handle).await.absent, sorted(&[&logo]));

    let wide = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.contents.paths = vec!["**".into()];
    });
    let wide = step("start sibling", wide).await.unwrap();
    let files = commit_files(&src, &image, &[("b.txt", Some("snapshot\n"))]);
    let snapshot = commit_tree(&src, &tree_of(&src, &files), None);
    let ids = [
        snapshot.clone(),
        tree_of(&src, &files),
        blob(&src, &files, "b.txt"),
    ];
    let pack = pack_of(&src, &[&ids[0], &ids[1], &ids[2]]);

    // A new ref accepted nothing.
    let before = manifest_bytes(&handle).await;
    let body = push_body(&[("refs/heads/new", "", &snapshot)], &pack);
    let report = send_push(&wide.base_url, "r", body).await;
    let text = format!("missing content for permitted paths: {logo}\n");
    assert!(report.contains(&text), "{report}");
    assert_eq!(manifest_bytes(&handle).await, before);

    let body = push_body(&[(WS, &image, &snapshot)], &pack);
    assert_ok(&send_push(&wide.base_url, "r", body).await, WS);
    assert_eq!(record(&handle).await.absent, [logo]);
    assert_eq!(audit(&wide.state, &handle, &[]).await.0.problems, 0);
}

/// Many contents, so that the test needs more time than the host permits.
#[test]
fn a_push_stops_the_test_of_its_contents_at_the_time_limit() {
    let src = source();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let tweak = |c: &mut Config| {
        c.contents.text_only = true;
        c.content_fetch.timeout = Duration::from_secs(2);
    };
    let (server, handle) = runtime.block_on(front_with_rule(&src, tweak));
    let walks = Walks(server.state.cfg.cache.dir.clone());
    let file = std::fs::File::create(src.dir.path().join("large.txt")).unwrap();
    let mut file = std::io::BufWriter::new(file);
    let line = vec![b'a'; 1 << 20];
    for _ in 0..3000 {
        file.write_all(&line).unwrap();
    }
    file.flush().unwrap();
    let tip = commit_files(&src, &src.c3, &[]);
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let ended = runtime.block_on(async {
        let before = manifest_bytes(&handle).await;
        let body = push_body(&[(WS, "", &tip)], &pack);
        let request = push_report(push_request(&server.base_url, "r", body));
        let report = step_within(Duration::from_mins(2), "push", request).await;
        let text = "the test of the contents of the push reached the time limit";
        assert!(report.contains(&format!("ng {WS} {text}\n")), "{report}");
        assert_eq!(manifest_bytes(&handle).await, before);
        Instant::now()
    });
    walks.check_end(runtime, ended);
}

/// Another front of the same store, with its own rule.
async fn sibling_front(server: &Server, tweak: impl FnOnce(&mut Config)) -> Server {
    let sibling = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.packs.frozen_coverage_target = 0.0;
        c.content_fetch.private_hosts = vec!["127.0.0.1".into(), "localhost".into()];
        tweak(c);
    });
    step("start sibling", sibling).await.unwrap()
}

fn add_to_remote(src: &Source, url: &str, commits: &[&str]) {
    for commit in commits {
        let spec = format!("{commit}:refs/keep/{commit}");
        git(src.dir.path(), &["push", "-q", url, &spec], "");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_records_each_refused_content_and_asks_one_time() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let first = commit_files(&src, &src.c3, &[("gone.bin", Some("g\0"))]);
    let second = commit_files(&src, &first, &[("gone.bin", None), ("x.bin", Some("a\0b"))]);
    let third = commit_files(&src, &second, &[("long.txt", Some(&long))]);
    add_to_remote(&src, &url, &[&third]);
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| {
        small_text(c);
        c.git.binary = trace.git();
    })
    .await;
    let body = request(&url, &[entry(MAIN, &second, "", &first)]);
    let value = fetch(&server, "r", &body).await.unwrap();
    assert_eq!(value["refs"][0]["result"], "updated");
    let gone = blob(&src, &first, "gone.bin");
    let binary = blob(&src, &second, "x.bin");
    let mut expected = vec![(gone.clone(), "binary", 2), (binary.clone(), "binary", 3)];
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    let stored = stored_ids(&handle).await;
    assert!(!has(&stored, &gone) && !has(&stored, &binary));

    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // A push changes the record between the download and the publish.
    trace.clear();
    let (_state, link, base, _cache) = counted(&server).await;
    let pushed = commit_files(&src, &second, &[("p.bin", Some("p\0p\0"))]);
    let gate = link.gate_next("put", keys::MANIFEST);
    let body = request(&url, &[entry(MAIN, &third, &second, &first)]);
    let other = async {
        step("publish", gate.entered()).await;
        let pack = pack_without(&src, &pushed, &second, &[]);
        let body = push_body(&[(WS, "", &pushed)], &pack);
        assert_ok(&send_push(&server.base_url, "r", body).await, WS);
        gate.release();
    };
    let (value, ()) = tokio::join!(fetch_at(&base, "r", &body), other);
    value.unwrap();
    let large = blob(&src, &third, "long.txt");
    expected.push((blob(&src, &pushed, "p.bin"), "binary", 4));
    expected.push((large.clone(), "too_large", 150));
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    let packets = trace.text();
    let wants = |id: &str| packets.matches(&format!("fetch> want {id}")).count();
    assert_eq!([wants(&gone), wants(&binary), wants(&large)], [0, 0, 1]);
    let stored = stored_ids(&handle).await;
    assert!(expected.iter().all(|(id, ..)| !has(&stored, id)));

    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    let events = Logs::get().fetches(&url);
    let counts = events.iter().map(|e| e.contains(" refused=2"));
    assert_eq!(counts.collect::<Vec<_>>(), [true, false], "{events:?}");
    assert!(events[1].contains(" attempts=2 "), "{events:?}");
    assert!(events[1].contains(" refused=1"), "{events:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_needs_a_path_that_both_lists_permit() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let files = [
        ("one.log", Some("one\n")),
        ("two.png", Some("two\n")),
        ("both.log", Some("both\n")),
        ("both.txt", Some("both\n")),
        ("bin.log", Some("a\0b")),
    ];
    let tip = commit_files(&src, &src.c3, &files);
    add_to_remote(&src, &url, &[&tip]);
    let (server, handle) = empty_front(|c| {
        small_text(c);
        c.contents.paths = vec!["**".into(), "!*.log".into()];
    })
    .await;
    let mut body = request(&url, &[entry(MAIN, &tip, "", &tip)]);
    body["paths"] = json!(["**", "!*.png"]);
    fetch(&server, "r", &body).await.unwrap();
    let (saved, stored) = (record(&handle).await, stored_ids(&handle).await);
    assert_eq!(saved.paths, ["**", "!*.png"]);
    for name in ["one.log", "two.png", "bin.log"] {
        let id = blob(&src, &tip, name);
        assert!(saved.absent.contains(&id) && !has(&stored, &id), "{name}");
    }
    assert!(has(&stored, &blob(&src, &tip, "both.txt")));
    assert_eq!(refused(&handle).await, []);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// The request names only `main`, but the rule now permits a content of `side`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_after_a_wider_rule_gets_the_refused_contents_of_each_range() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (_other, other_url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let mixed = "a\0b\n".repeat(30);
    let files = [
        ("long.txt", Some(&*long)),
        ("mixed.txt", Some(&*mixed)),
        ("x.bin", Some("a\0b")),
        ("logo.png", Some("image\n")),
    ];
    let side = commit_files(&src, &src.c3, &files);
    add_to_remote(&src, &url, &[&side]);
    let [large, mixed, binary, logo] = files.map(|(name, _)| blob(&src, &side, name));
    let (server, handle) = empty_front(|c| {
        small_text(c);
        c.contents.paths = vec!["**".into(), "!*.png".into()];
    })
    .await;
    let main = entry(MAIN, &src.c3, "", &src.c3);
    let body = request(&url, &[main, entry("refs/heads/side", &side, "", &side)]);
    fetch(&server, "r", &body).await.unwrap();
    assert_eq!(refused(&handle).await.len(), 3);

    // Another remote cannot send the contents of `side`. This is no error.
    let wide = sibling_front(&server, |c| c.contents.text_only = true).await;
    let new = entry("refs/heads/new", &src.c4, "", &src.c4);
    fetch(&wide, "r", &request(&other_url, &[new]))
        .await
        .unwrap();
    assert_eq!(refused(&handle).await.len(), 3);

    let same = entry(MAIN, &src.c3, &src.c3, &src.c3);
    fetch(&wide, "r", &request(&url, &[same])).await.unwrap();
    let mut expected = vec![(mixed, "binary", 120), (binary, "binary", 3)];
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    let stored = stored_ids(&handle).await;
    assert!(has(&stored, &large) && has(&stored, &logo));
    assert_eq!(audit(&wide.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wider_patterns_wait_for_a_fetch_that_names_the_ref() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let side = commit_files(&src, &src.c3, &[("logo.png", Some("image\n"))]);
    add_to_remote(&src, &url, &[&side]);
    let logo = blob(&src, &side, "logo.png");
    let narrow = |c: &mut Config| c.contents.paths = vec!["**".into(), "!*.png".into()];
    let (server, handle) = empty_front(narrow).await;
    let name = "refs/heads/side";
    let body = request(&url, &[entry(name, &side, "", &side)]);
    fetch(&server, "r", &body).await.unwrap();

    let trace = Trace::new();
    trace.clear();
    let off = sibling_front(&server, |c| c.git.binary = trace.git()).await;
    let body = request(&url, &[entry(MAIN, &src.c3, "", &src.c3)]);
    fetch(&off, "r", &body).await.unwrap();
    assert!(!trace.text().contains(&logo));
    assert!(record(&handle).await.absent.contains(&logo));
    // The branch needs the content now, so its absence is a finding.
    let (found, _) = audit(&off.state, &handle, &[]).await;
    assert_eq!(found.missing, sorted(&[&logo]));

    let body = request(&url, &[entry(name, &side, &side, &side)]);
    fetch(&off, "r", &body).await.unwrap();
    assert!(!record(&handle).await.absent.contains(&logo));
    assert!(has(&stored_ids(&handle).await, &logo));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upstream_follow_refuses_a_repository_with_a_contents_rule() {
    let logs = Logs::get();
    let src = source();
    let (url, connections) = closing_upstream().await;
    let started = Server::start_with_tweak(|c| {
        c.cache.mode = walgit_config::CacheMode::Disk;
        c.upstream.git = Some(url);
        c.upstream.follow = vec![MAIN.into()];
        c.contents.text_only = true;
    });
    let server = step("start", started).await.unwrap();
    let plain = sibling_front(&server, |_| {}).await;
    store_with(&plain, &src, "ruled-follower", &[]).await;
    let handle = open(&server, "ruled-follower").await;
    let before = manifest_bytes(&handle).await;

    let round = walgit_server::follow::run_pass(&server.state);
    let report = step("round", round).await.unwrap();
    assert_eq!((report.repos, report.failed), (0, 0));
    let text = logs.text();
    let warned = text.lines().any(|line| {
        line.contains("WARN")
            && line.contains("o/ruled-follower")
            && line.contains("the repository has a contents rule; skipping")
    });
    assert!(warned, "the round gave no warning");
    for flags in [&[][..], &["prefetched"][..]] {
        let (result, _) = op(&server.state, "ruled-follower", "follow", flags).await;
        let error = result.unwrap_err();
        let text = "o/ruled-follower has a contents rule; upstream follow cannot keep it";
        assert!(error.contains(text), "{error}");
    }
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    assert_eq!(manifest_bytes(&handle).await, before);
}

/// A host with a rule and an upstream, and `o/r` with `c3` and the objects `extra`. The
/// upstream also has the commits `tips`. No host with a rule wrote the two repositories.
async fn damaged(src: &Source, tips: &[&str], extra: &[&str]) -> (Server, Server, Arc<RepoHandle>) {
    damaged_with(src, tips, extra, small_text).await
}

async fn damaged_with(
    src: &Source,
    tips: &[&str],
    extra: &[&str],
    rule: impl FnOnce(&mut Config),
) -> (Server, Server, Arc<RepoHandle>) {
    let started = Server::start_with_tweak(|c| c.git.allow_any_sha1_in_want = true);
    let plain = step("start", started).await.unwrap();
    step("put repo", plain.put_repo("o", "up")).await.unwrap();
    let upstream = plain.repo_url("o", "up");
    let (work, url) = (src.dir.path().to_path_buf(), upstream.clone());
    let specs = tips.iter().map(|tip| format!("{tip}:refs/heads/{tip}"));
    let specs: Vec<String> = specs.collect();
    let push = tokio::task::spawn_blocking(move || {
        let mut args = vec!["push", "-q", &url];
        args.extend(specs.iter().map(String::as_str));
        git(&work, &args, "")
    });
    step("push", push).await.unwrap();
    let copy = store_with(&plain, src, "r", &[]).await;
    add_ids(&copy, src, extra).await;
    let ruled = plain.start_sibling_with(|c| {
        rule(c);
        c.upstream.git = Some(upstream);
        c.maintenance.checkpoints = false;
        c.packs.enabled = false;
        c.maintenance.fsck_interval = Duration::from_hours(1);
    });
    let ruled = step("start sibling", ruled).await.unwrap();
    (plain, ruled, copy)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_records_each_refused_content() {
    let src = source();
    let files = [("x.bin", Some("a\0b")), ("ok.txt", Some("valid\n"))];
    let first = commit_files(&src, &src.c3, &files);
    let second = commit_files(&src, &first, &[("y.bin", Some("c\0d"))]);
    let trees = [tree_of(&src, &first), tree_of(&src, &second)];
    let (x, ok) = (blob(&src, &first, "x.bin"), blob(&src, &first, "ok.txt"));
    let y = blob(&src, &second, "y.bin");
    // The repair also gets a tree, which is no content.
    let extra = [first.as_str(), &second, &trees[1]];
    let (_plain, server, copy) = damaged(&src, &[&second], &extra).await;
    point(&copy, WS, &first).await;
    let handle = open(&server, "r").await;
    audit(&server.state, &handle, &[]).await;
    // A missing tree hides its contents from the audit, so the tree comes first.
    let mut entries = Vec::new();
    for _ in 0..3 {
        if !matches!(next(&server, &handle).await, Unit::Repair(_)) {
            break;
        }
        let (value, log) = op(&server.state, "r", "repair", &[]).await;
        value.unwrap();
        entries.extend(log);
        let unit = next(&server, &handle).await;
        assert!(matches!(unit, Unit::Fsck(_)), "{unit:?}");
        audit(&server.state, &handle, &[]).await;
    }
    let text = "repair: 1 content(s) refused by the contents rule";
    assert!(
        entries.iter().any(|line| line.contains(text)),
        "{entries:#?}"
    );
    assert_eq!(refused(&handle).await, [(x.clone(), "binary", 3)]);
    let ids = stored_ids(&handle).await;
    assert!(has(&ids, &trees[0]) && has(&ids, &ok) && !has(&ids, &x));
    let unit = next(&server, &handle).await;
    assert!(!matches!(unit, Unit::Repair(_) | Unit::Fsck(_)), "{unit:?}");

    // Now the rule refuses each missing content, so there is no pack.
    drop(step("sync", copy.sync()).await.unwrap());
    let txn = ref_update(WS, &first, &second);
    let moved = copy.publish_push_synced(None, txn, HashMap::new(), None);
    step("move", moved).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, sorted(&[&y]));
    let packs = handle.manifest().packs.len();
    let (value, _) = op(&server.state, "r", "repair", &[]).await;
    assert_eq!(value.unwrap()["objects"], 0);
    let mut expected = vec![(x, "binary", 3), (y, "binary", 3)];
    expected.sort_unstable();
    assert_eq!(refused(&handle).await, expected);
    assert_eq!(handle.manifest().packs.len(), packs);
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!((found.missing.len(), found.problems), (0, 0));
    let unit = next(&server, &handle).await;
    assert!(!matches!(unit, Unit::Repair(_) | Unit::Fsck(_)), "{unit:?}");
    assert!(private_repairs(&server).is_empty());
}

fn private_repairs(server: &Server) -> Vec<PathBuf> {
    let dir = server.state.cfg.cache.dir.join("repair");
    let entries = std::fs::read_dir(dir).unwrap();
    entries.map(|entry| entry.unwrap().path()).collect()
}

fn no_images(c: &mut Config) {
    c.contents.paths = vec!["**".into(), "!*.png".into()];
}

/// An old commit, which is also lost, has the permitted path of one content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_stores_no_content_with_only_excluded_paths() {
    let src = source();
    let first = commit_files(&src, &src.c3, &[("logo.txt", Some("two paths\n"))]);
    let second = commit_files(&src, &first, &[("logo.txt", None)]);
    let images = [
        ("logo.png", Some("two paths\n")),
        ("only.png", Some("one path\n")),
    ];
    let third = commit_files(&src, &second, &images);
    let (both, only) = (
        blob(&src, &third, "logo.png"),
        blob(&src, &third, "only.png"),
    );
    let extra = [third.as_str(), &tree_of(&src, &third)];
    let (_plain, server, copy) = damaged_with(&src, &[&third], &extra, no_images).await;
    point(&copy, WS, &third).await;
    let handle = open(&server, "r").await;
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert!(has(&found.missing, &both) && has(&found.missing, &only));
    for _ in 0..5 {
        if !matches!(next(&server, &handle).await, Unit::Repair(_)) {
            break;
        }
        let (value, _) = op(&server.state, "r", "repair", &[]).await;
        value.unwrap();
        assert!(!has(&stored_ids(&handle).await, &only));
        audit(&server.state, &handle, &[]).await;
    }
    let ids = stored_ids(&handle).await;
    for id in [&first, &second, &tree_of(&src, &first), &both] {
        assert!(has(&ids, id), "{id}");
    }
    assert!(!has(&ids, &only));
    assert_eq!(record(&handle).await.absent, [only]);
    let (found, log) = audit(&server.state, &handle, &[]).await;
    assert_eq!((found.missing.len(), found.problems), (0, 0), "{log:#?}");
    let unit = next(&server, &handle).await;
    assert!(!matches!(unit, Unit::Repair(_) | Unit::Fsck(_)), "{unit:?}");
    assert!(private_repairs(&server).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_names_a_content_without_a_path() {
    let src = source();
    let tip = commit_files(&src, &src.c3, &[("ok.txt", Some("no path\n"))]);
    let id = blob(&src, &tip, "ok.txt");
    let tag = format!("object {id}\ntype blob\ntag t\ntagger T <t@example.invalid> 1 +0000\n\nt\n");
    let tag = git(src.dir.path(), &["mktag"], &tag);
    let (_plain, server, copy) = damaged_with(&src, &[&tip], &[&tag], no_images).await;
    point(&copy, TAG, &tag).await;
    let handle = open(&server, "r").await;
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, sorted(&[&id]));
    let bytes = manifest_bytes(&handle).await;
    let (outcome, _) = op(&server.state, "r", "repair", &[]).await;
    let error = outcome.unwrap_err();
    let text = format!("no path of the missing content {id} is known, so it stays absent");
    assert!(error.contains(&text), "{error}");
    assert_eq!(manifest_bytes(&handle).await, bytes);
    assert!(!has(&stored_ids(&handle).await, &id));
    assert!(private_repairs(&server).is_empty());
}

/// The record cannot permit an absent ref target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repair_of_a_refused_ref_target_ends_with_an_error() {
    let src = source();
    let files = [("x.bin", Some("a\0b")), ("ok.txt", Some("valid\n"))];
    let tip = commit_files(&src, &src.c3, &files);
    let (binary, ok) = (blob(&src, &tip, "x.bin"), blob(&src, &tip, "ok.txt"));
    let tag =
        format!("object {binary}\ntype blob\ntag t\ntagger T <t@example.invalid> 1 +0000\n\nt\n");
    let tag = git(src.dir.path(), &["mktag"], &tag);
    let direct = "refs/keep/content";
    let extra = [tip.as_str(), &tree_of(&src, &tip), &tag];
    let (_plain, server, copy) = damaged(&src, &[&tip], &extra).await;
    point(&copy, WS, &tip).await;
    point(&copy, TAG, &tag).await;
    point(&copy, direct, &binary).await;
    let handle = open(&server, "r").await;
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, sorted(&[&binary, &ok]));

    // The first repair stores the valid content, so an audit follows.
    let failed = |error: &str| {
        for name in [TAG, direct] {
            let text =
                format!("{name} points to content that the repository refuses: {binary} (binary)");
            assert!(error.contains(&text), "{error}");
        }
    };
    let (outcome, _) = op(&server.state, "r", "repair", &[]).await;
    failed(&outcome.unwrap_err());
    let ids = stored_ids(&handle).await;
    assert!(has(&ids, &ok) && !has(&ids, &binary));
    let unit = next(&server, &handle).await;
    assert!(matches!(unit, Unit::Fsck(_)), "{unit:?}");
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, sorted(&[&binary]));

    // Each later pass has one repair and no audit, and the store stays as it is.
    let bytes = manifest_bytes(&handle).await;
    let audited = found.encode_to_vec();
    for _ in 0..2 {
        assert_eq!(next(&server, &handle).await, Unit::Repair(1));
        let (outcome, _) = op(&server.state, "r", "repair", &[]).await;
        failed(&outcome.unwrap_err());
        assert_eq!(manifest_bytes(&handle).await, bytes);
        let found = step("read finding", ops::read_fsck(&handle)).await;
        assert_eq!(found.unwrap().unwrap().encode_to_vec(), audited);
    }
    assert_eq!(refused(&handle).await, []);
    assert!(private_repairs(&server).is_empty());
}

/// The status, the header `cache-control` and the text of a blob answer.
async fn blob_answer(server: &Server, path: &str) -> (u16, String, String) {
    let url = format!("{}/o/r/api/blob/{path}", server.base_url);
    let answer = step("read blob", reqwest::get(url)).await.unwrap();
    let control = answer.headers().get("cache-control");
    let control = control
        .map_or("", |value| value.to_str().unwrap())
        .to_owned();
    let status = answer.status().as_u16();
    let text = step("read answer", answer.text()).await.unwrap();
    (status, control, text)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_blob_api_gives_the_reason_of_a_refused_content() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let files = [
        ("x.bin", Some("a\0b")),
        ("long.txt", Some(&*long)),
        ("logo.png", Some("image\n")),
        ("ok.txt", Some("valid\n")),
    ];
    let tip = commit_files(&src, &src.c3, &files);
    add_to_remote(&src, &url, &[&tip]);
    let (server, handle) = empty_front(|c| {
        small_text(c);
        c.contents.paths = vec!["**".into(), "!*.png".into()];
    })
    .await;
    let body = request(&url, &[entry(MAIN, &tip, "", &tip)]);
    fetch(&server, "r", &body).await.unwrap();

    // The base pack of this host stays in the store.
    let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
    compacted.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    let packs = handle.manifest().packs.clone();
    let all: u64 = packs.iter().map(|p| p.pack_size + p.idx_size).sum();
    let remote = server.start_sibling_with(|c| {
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = walgit_config::ByteSize::b(all - 1);
    });
    let remote = step("start sibling", remote).await.unwrap();
    let copy = open(&remote, "r").await;
    assert!(!copy.remote_served().is_empty());

    for host in [&server, &remote] {
        for rev in [tip.as_str(), "main"] {
            for (name, reason, other, size) in [
                ("x.bin", "binary", "too_large", 3),
                ("long.txt", "too_large", "binary", 150),
            ] {
                let (status, control, text) = blob_answer(host, &format!("{rev}/{name}")).await;
                assert_eq!(
                    (status, &*control),
                    (200, "no-store"),
                    "{rev} {name}: {text}"
                );
                let value: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(value["size"], size, "{value}");
                assert_eq!(value[reason], true, "{value}");
                assert_eq!(
                    (&value["name"], &value["path"]),
                    (&json!(name), &json!(name))
                );
                assert!(value.get(other).is_none() && value.get("contents").is_none());
            }
            let (status, ..) = blob_answer(host, &format!("{rev}/logo.png")).await;
            assert_eq!(status, 404, "{rev}");
            let (status, _, text) = blob_answer(host, &format!("{rev}/ok.txt?raw")).await;
            assert_eq!((status, &*text), (200, "valid\n"), "{rev}");
            let (_, listing) = tree_answer(host, rev).await;
            let entries = listing["entries"].as_array().unwrap();
            for (name, size) in [
                ("x.bin", -1),
                ("long.txt", -1),
                ("logo.png", -1),
                ("ok.txt", 6),
            ] {
                let found = entries.iter().find(|entry| entry["name"] == name);
                assert_eq!(found.unwrap()["size"], size, "{rev} {name}");
            }
        }
    }

    // A fetch without a rule brings the contents, and each host then gives them.
    let off = sibling_front(&server, |_| {}).await;
    let body = request(&url, &[entry(MAIN, &tip, &tip, &tip)]);
    fetch(&off, "r", &body).await.unwrap();
    let (status, _, text) = blob_answer(&server, &format!("{tip}/long.txt")).await;
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!((status, &value["contents"]), (200, &json!(long)), "{value}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_keeps_a_refused_content_absent() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let tip = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    let pushed = commit_files(&src, &tip, &[("long.txt", Some(&long))]);
    add_to_remote(&src, &url, &[&tip]);
    let (server, handle) = empty_front(small_text).await;
    let body = request(&url, &[entry(MAIN, &tip, "", &tip)]);
    fetch(&server, "r", &body).await.unwrap();
    let pack = pack_without(&src, &pushed, &tip, &[]);
    let body = push_body(&[(MAIN, &tip, &pushed)], &pack);
    assert_ok(&send_push(&server.base_url, "r", body).await, MAIN);

    let mut expected = vec![
        (blob(&src, &tip, "x.bin"), "binary", 3),
        (blob(&src, &pushed, "long.txt"), "too_large", 150),
    ];
    expected.sort_unstable();
    for flags in [&[][..], &["force"], &["force", "base"]] {
        if !flags.is_empty() {
            let (compacted, _) = op(&server.state, "r", "compact", flags).await;
            compacted.unwrap();
        }
        assert_eq!(refused(&handle).await, expected, "{flags:?}");
        let stored = stored_ids(&handle).await;
        assert!(has(&stored, &pushed), "{flags:?}");
        assert!(
            expected.iter().all(|(id, ..)| !has(&stored, id)),
            "{flags:?}"
        );
        for audited in [&["connectivity"][..], &[]] {
            let (found, _) = audit(&server.state, &handle, audited).await;
            assert_eq!((found.missing.len(), found.problems), (0, 0), "{flags:?}");
        }
    }
    let manifest = handle.manifest();
    assert!(manifest.packs.iter().any(|p| p.tier > 0));
}

/// A request to the settings of `o/r`: the status and the text of the answer.
async fn settings(server: &Server, method: &str, path: &str, text: &str) -> (u16, String) {
    let url = format!("{}/o/r/api/settings{path}", server.base_url);
    let request = reqwest::Client::new()
        .request(method.parse().unwrap(), url)
        .header("Content-Type", "application/toml")
        .body(text.to_owned());
    let answer = step("settings", request.send()).await.unwrap();
    let status = answer.status().as_u16();
    (status, step("read answer", answer.text()).await.unwrap())
}

async fn set_rule(server: &Server, text: &str) {
    let (status, answer) = settings(server, "PUT", "", &format!("[contents]\n{text}\n")).await;
    assert_eq!(status, 200, "{answer}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_settings_accept_only_a_valid_contents_rule() {
    let (server, handle) = empty_front(|_| {}).await;
    let good = "[packs]\nenabled = false\n\n[contents]\nmax_file_bytes = 2097152\n\
                text_only = true\npaths = [\"**\", \"!*.png\"]\n";
    assert_eq!(settings(&server, "PUT", "", good).await.0, 200);
    let before = manifest_bytes(&handle).await;
    let many = format!("paths = [{}]", "\"a\",".repeat(1025));
    let long = format!("paths = [\"{}\"]", "a".repeat(257));
    for wrong in [
        "max_file_bytes = 0",
        "max_file_bytes = -1",
        "max_file_bytes = \"2MiB\"",
        "text_only = 1",
        "paths = [\"!*.png\"]",
        "paths = [\"\"]",
        "extensions = [\"png\"]",
        &many,
        &long,
    ] {
        let text = format!("[contents]\n{wrong}\n");
        let (status, answer) = settings(&server, "PUT", "", &text).await;
        assert_eq!(status, 400, "{wrong}: {answer}");
        let (status, answer) = settings(&server, "POST", "/validate", &text).await;
        let value: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!((status, &value["ok"]), (200, &json!(false)), "{wrong}");
        assert_eq!(value["errors"].as_array().unwrap().len(), 1, "{value}");
    }
    assert_eq!(manifest_bytes(&handle).await, before);

    let (status, saved) = settings(&server, "GET", "", "").await;
    assert!(status == 200 && saved.contains("max_file_bytes"), "{saved}");
    let effective = async || {
        let (status, text) = settings(&server, "GET", "/effective", "").await;
        assert_eq!(status, 200, "{text}");
        text.parse::<toml::Table>().unwrap()
    };
    let of = effective().await;
    let rule = json!({"max_file_bytes": 2_097_152, "text_only": true, "paths": ["**", "!*.png"]});
    assert_eq!(serde_json::to_value(&of["contents"]).unwrap(), rule);
    assert_eq!(of["packs"]["enabled"].as_bool(), Some(false));

    // Without the section the rule is off, and the other section stays.
    let text = "[packs]\nenabled = false\n";
    assert_eq!(settings(&server, "PUT", "", text).await.0, 200);
    let of = effective().await;
    let off = json!({"text_only": false, "paths": []});
    assert_eq!(serde_json::to_value(&of["contents"]).unwrap(), off);
    assert_eq!(of["packs"]["enabled"].as_bool(), Some(false));
    set_rule(&server, "text_only = true").await;
    assert_eq!(settings(&server, "DELETE", "", "").await.0, 200);
    let of = effective().await;
    assert_eq!(serde_json::to_value(&of["contents"]).unwrap(), off);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_that_comes_during_a_push_refuses_the_push() {
    let src = source();
    let tip = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    let binary = blob(&src, &tip, "x.bin");
    let pack = pack_without(&src, &tip, &src.c3, &[]);
    let body = push_body(&[(WS, "", &tip)], &pack);
    let changed = format!("ng {WS} the repository changed during the push; push again");
    for after_upload in [false, true] {
        let (server, handle) = front_with_rule(&src, |_| {}).await;
        let before = stored_keys(&handle, "pack").await;
        let report = if after_upload {
            let (_state, link, base, _cache) = counted(&server).await;
            let gate = link.gate_next("put", keys::MANIFEST);
            let rule = async {
                step("publish", gate.entered()).await;
                set_rule(&server, "text_only = true").await;
                gate.release();
            };
            tokio::join!(send_push(&base, "r", body.clone()), rule).0
        } else {
            let half = HalfPush::send(&server, &handle, body.clone(), pack.len()).await;
            set_rule(&server, "text_only = true").await;
            half.end().await
        };
        assert!(report.contains(&changed), "{after_upload}: {report}");
        // An upload from before the rule can stay, but no manifest names it.
        let more = usize::from(after_upload);
        let keys = stored_keys(&handle, "pack").await;
        assert_eq!(keys.len(), before.len() + more, "{after_upload}");
        drop(step("sync", handle.sync()).await.unwrap());
        assert_eq!(handle.manifest().packs.len(), 1);
        assert_eq!(ref_at(&handle, WS), None);

        assert_ok(&send_push(&server.base_url, "r", body.clone()).await, WS);
        assert_eq!(refused(&handle).await, [(binary.clone(), "binary", 3)]);
        let named = handle.manifest().packs.clone();
        let ids = stored_ids(&handle).await;
        assert_eq!((named.len(), has(&ids, &binary)), (2, after_upload));
        assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_that_comes_during_the_upload_of_an_added_pack_refuses_it() {
    let src = source();
    let (server, handle) = front_with_rule(&src, |_| {}).await;
    let (state, link, _base, _cache) = counted(&server).await;
    let copy = step("open", state.registry.open(handle.id()))
        .await
        .unwrap();
    let id = git(src.dir.path(), &["hash-object", "-w", "--stdin"], "a\0b");
    let dir = tempfile::tempdir().unwrap();
    let (_, pack) = pack_files(&src, dir.path(), &[&id]);
    let idx = pack.with_extension("idx");
    let gate = link.gate_next("put", ".pack");
    let rule = async {
        step("upload", gate.entered()).await;
        set_rule(&server, "text_only = true").await;
        gate.release();
    };
    let (added, ()) = tokio::join!(copy.add_pack(&pack, &idx, 1, None), rule);
    let error = added.unwrap_err();
    assert!(
        matches!(error, walgit_wal::WalError::AbsentConflict),
        "{error}"
    );
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(handle.manifest().packs.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_limit_applies_to_new_contents() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let tip = commit_files(&src, &src.c3, &[("long.txt", Some(&long))]);
    add_to_remote(&src, &url, &[&tip]);
    let id = blob(&src, &tip, "long.txt");
    let (server, handle) = empty_front(|_| {}).await;
    set_rule(&server, "max_file_bytes = 100").await;
    let body = request(&url, &[entry(MAIN, &tip, "", &tip)]);
    fetch(&server, "r", &body).await.unwrap();
    let kept = [(id.clone(), "too_large", 150)];
    assert_eq!(refused(&handle).await, kept);

    // A push cannot bring a content that the client does not send. A fetch brings it.
    set_rule(&server, "max_file_bytes = 1000").await;
    let second = commit_files(&src, &tip, &[("new.txt", Some("new\n"))]);
    let ids = [
        &*second,
        &tree_of(&src, &second),
        &blob(&src, &second, "new.txt"),
    ];
    let body = push_body(&[(WS, "", &second)], &pack_of(&src, &ids));
    assert_ok(&send_push(&server.base_url, "r", body).await, WS);
    assert_eq!(refused(&handle).await, kept);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    let body = request(&url, &[entry(MAIN, &tip, &tip, &tip)]);
    fetch(&server, "r", &body).await.unwrap();
    assert_eq!(refused(&handle).await, []);
    assert!(has(&stored_ids(&handle).await, &id));

    // The smaller limit refuses only the content that is not stored.
    set_rule(&server, "max_file_bytes = 10").await;
    let other = "other text\n";
    let files = [("copy.txt", Some(&*long)), ("other.txt", Some(other))];
    let third = commit_files(&src, &second, &files);
    let pack = pack_of(
        &src,
        &[
            &third,
            &tree_of(&src, &third),
            &id,
            &blob(&src, &third, "other.txt"),
        ],
    );
    let body = push_body(&[(WS, &second, &third)], &pack);
    assert_ok(&send_push(&server.base_url, "r", body).await, WS);
    let new = [(blob(&src, &third, "other.txt"), "too_large", 11)];
    assert_eq!(refused(&handle).await, new);
    let body = request(&url, &[entry(MAIN, &tip, &tip, &tip)]);
    fetch(&server, "r", &body).await.unwrap();
    let (compacted, _) = op(&server.state, "r", "compact", &["force", "base"]).await;
    compacted.unwrap();
    assert_eq!(refused(&handle).await, new);
    let stored = stored_ids(&handle).await;
    assert!(has(&stored, &id) && !has(&stored, &new[0].0));
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!((found.missing.len(), found.problems), (0, 0));
}

/// The rule is in the manifest, so only a new record costs a request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rule_needs_no_request_of_its_own() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, _handle) = front_with_rule(&src, |_| {}).await;
    let warm = commit_files(&src, &src.c3, &[("n.txt", Some("warm\n"))]);
    let text = commit_files(&src, &warm, &[("n.txt", Some("text\n"))]);
    let binary = commit_files(&src, &text, &[("n.bin", Some("n\0"))]);
    let after = commit_files(&src, &binary, &[("n.txt", Some("after\n"))]);
    add_to_remote(&src, &url, &[&after]);
    let mut pushes = Vec::new();
    let mut fetches = Vec::new();
    for (name, rule) in [("off", false), ("on", true)] {
        step("put repo", server.put_repo("o", name)).await.unwrap();
        let handle = open(&server, name).await;
        if rule {
            let text = "[contents]\ntext_only = true\n";
            step("settings", handle.publish_settings(text, "t", ""))
                .await
                .unwrap();
        }
        let (_state, link, base, _cache) = counted(&server).await;
        let count = || link.stats().ops.load(Ordering::Relaxed);
        let mut old = "";
        for tip in [&src.c3, &warm, &text, &binary, &after] {
            let ids = pack_for(&src, &["--revs"], &format!("{tip}\n"));
            let before = count();
            let report = send_push(&base, name, push_body(&[(WS, old, tip)], &ids)).await;
            assert_ok(&report, WS);
            pushes.push(count() - before);
            old = tip;
        }
        let name = format!("{name}-fetch");
        step("put repo", server.put_repo("o", &name)).await.unwrap();
        let handle = open(&server, &name).await;
        if rule {
            let text = "[contents]\ntext_only = true\n";
            step("settings", handle.publish_settings(text, "t", ""))
                .await
                .unwrap();
        }
        let mut old = "";
        for tip in [&src.c3, &binary, &after, &after] {
            let before = count();
            let body = request(&url, &[entry(MAIN, tip, old, &src.c3)]);
            fetch_at(&base, &name, &body).await.unwrap();
            fetches.push(count() - before);
            old = tip;
        }
    }
    // The first request of each handle also reads the log entry of the settings.
    let (off, on) = pushes.split_at(5);
    assert_eq!(off[1..], [6, 6, 6, 6], "{pushes:?}");
    assert_eq!(on[1..], [6, 6, 7, 6], "{pushes:?}");
    let (off, on) = fetches.split_at(4);
    assert_eq!(off[1..], on[1..], "{fetches:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_that_changes_during_a_push_tests_the_contents_again() {
    let src = source();
    let (server, handle) = front_with_rule(&src, |_| {}).await;
    set_rule(&server, "max_file_bytes = 100").await;
    let tip = commit_files(&src, &src.c3, &[("x.bin", Some("a\0b"))]);
    let binary = blob(&src, &tip, "x.bin");
    let body = push_body(&[(WS, "", &tip)], &pack_without(&src, &tip, &src.c3, &[]));
    let (_state, link, base, _cache) = counted(&server).await;
    let gate = link.gate_next("put", keys::MANIFEST);
    let rule = async {
        step("publish", gate.entered()).await;
        set_rule(&server, "max_file_bytes = 100\ntext_only = true").await;
        gate.release();
    };
    let (report, ()) = tokio::join!(send_push(&base, "r", body), rule);
    assert_ok(&report, WS);
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(refused(&handle).await, [(binary.clone(), "binary", 3)]);
    // The upload of the first attempt can stay, but no manifest names it.
    let (_, link, base, _new_cache) = counted(&server).await;
    drop(link);
    let url = format!("{base}/o/r/api/blob/{tip}/x.bin");
    let answer = step("read", reqwest::get(url)).await.unwrap();
    let value: Value = answer.json().await.unwrap();
    assert_eq!(value["binary"], json!(true), "{value}");
    assert!(value.get("contents").is_none(), "{value}");
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// The host at `base` gives the same answers as a host that never had the content.
async fn assert_not_served(base: &str, tip: &str, id: &str, size: u64) {
    let branch = WS.strip_prefix("refs/heads/").unwrap();
    for at in [tip, branch] {
        for query in ["", "?raw"] {
            let url = format!("{base}/o/r/api/blob/{at}/x.txt{query}");
            let answer = step("read blob", reqwest::get(&url)).await.unwrap();
            assert_eq!(answer.status(), 200, "{url}");
            assert_eq!(answer.headers()["cache-control"], "no-store", "{url}");
            assert!(!answer.headers().contains_key("etag"), "{url}");
            let value: Value = answer.json().await.unwrap();
            assert_eq!(value["too_large"], json!(true), "{url}: {value}");
            assert_eq!(value["size"], json!(size), "{url}: {value}");
            assert!(value.get("contents").is_none(), "{url}: {value}");
        }
        let url = format!("{base}/o/r/api/tree/{at}");
        let answer = step("read tree", reqwest::get(&url)).await.unwrap();
        let value: Value = answer.json().await.unwrap();
        let entries = value["entries"].as_array().unwrap();
        let entry = entries.iter().find(|e| e["name"] == "x.txt").unwrap();
        assert_eq!(entry["size"], json!(-1), "{url}: {value}");
    }
    for version in ["protocol.version=2", "protocol.version=0"] {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-q", "--bare", "."], "");
        let mut command = tokio::process::Command::new("git");
        command.current_dir(dir.path());
        command.args(["-c", version, "fetch", "-q", &format!("{base}/o/r"), id]);
        let out = step("fetch", command.output()).await.unwrap();
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{version}: {text}");
        assert!(text.contains("not our ref"), "{version}: {text}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_host_of_a_push_does_not_serve_a_refused_content() {
    let src = source();
    let long = "a line of the text\n".repeat(20);
    let tip = commit_files(&src, &src.c3, &[("x.txt", Some(&long))]);
    let id = blob(&src, &tip, "x.txt");
    let body = push_body(&[(WS, "", &tip)], &pack_without(&src, &tip, &src.c3, &[]));
    for first in [None, Some("max_file_bytes = 1000")] {
        let (server, handle) = front_with_rule(&src, |_| {}).await;
        if let Some(rule) = first {
            set_rule(&server, rule).await;
        }
        let (_state, link, base, _cache) = counted(&server).await;
        let gate = link.gate_next("put", keys::MANIFEST);
        let rule = async {
            step("publish", gate.entered()).await;
            set_rule(&server, "max_file_bytes = 100").await;
            gate.release();
        };
        let (report, ()) = tokio::join!(send_push(&base, "r", body.clone()), rule);
        if first.is_some() {
            assert_ok(&report, WS);
        } else {
            assert!(report.contains("push again"), "{report}");
            assert_ok(&send_push(&base, "r", body.clone()).await, WS);
        }
        assert_eq!(refused(&handle).await, [(id.clone(), "too_large", 380)]);
        assert_not_served(&base, &tip, &id, 380).await;
    }
}

/// The record can name a content that a live pack has. The content then wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_content_that_the_record_names_stays_readable() {
    let src = source();
    let (server, handle) = front_with_rule(&src, |_| {}).await;
    let long = "a line of the text\n".repeat(20);
    let tip = commit_files(&src, &src.c3, &[("x.txt", Some(&long))]);
    let id = blob(&src, &tip, "x.txt");
    assert_ok(&push_commit(&server, &src, WS, "", &tip).await, WS);

    let manifest = handle.manifest();
    let refusal = Refusal {
        reason: RefusalReason::TooLarge,
        size: 380,
    };
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(&[&id])),
        refused: Arc::new([(oid(&id), refusal)].into_iter().collect()),
        ranges: Vec::new(),
        paths: Vec::new(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let txn = ref_update(TAG, "", &tip);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("publish record", published).await.unwrap();
    assert_eq!(refused(&handle).await, [(id.clone(), "too_large", 380)]);
    assert!(has(&stored_ids(&handle).await, &id));

    for at in [tip.as_str(), "ws"] {
        let (status, _, text) = blob_answer(&server, &format!("{at}/x.txt")).await;
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!((status, &value["contents"]), (200, &json!(long)), "{value}");
        let (status, _, text) = blob_answer(&server, &format!("{at}/x.txt?raw")).await;
        assert_eq!((status, &*text), (200, &*long));
    }
}

/// A repository that knows `c3` without one content. All contents are in the record.
async fn known_without_contents(server: &Server, src: &Source) -> Arc<RepoHandle> {
    let absent = [&*src.a1, &src.a2, &src.a3, &src.b3, &src.old1, &src.x1];
    known_without(server, src, &absent).await
}

/// A repository that knows `c3` without these contents. No ref has a range.
async fn known_without(server: &Server, src: &Source, absent: &[&str]) -> Arc<RepoHandle> {
    let handle = store_with(server, src, "r", absent).await;
    let manifest = handle.manifest();
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(absent)),
        refused: Arc::default(),
        ranges: Vec::new(),
        paths: Vec::new(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let txn = ref_update("refs/heads/known", "", &src.c3);
    let published = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    step("known", published).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    handle
}

/// The sent contents of the tree of `c3` that the push did not store.
async fn lost_of(src: &Source, name: &str, old: &str, tip: &str) -> (String, Vec<String>) {
    let server = front_with(|_| {}).await;
    let handle = known_without_contents(&server, src).await;
    // The pack has all objects of the tip, also the contents that the repository lacks.
    let all = git(
        src.dir.path(),
        &["rev-list", "--objects", "--no-object-names", tip],
        "",
    );
    let ids: Vec<&str> = all.lines().collect();
    let body = push_body(&[(name, old, tip)], &pack_of(src, &ids));
    let report = send_push(&server.base_url, "r", body).await;
    let saved = record(&handle).await;
    let stored = objects(&handle);
    let mut lost = Vec::new();
    for (path, id, line) in [
        ("a.txt", &src.a3, "a3\n"),
        ("b.txt", &src.b3, "b3\n"),
        ("dir/x.txt", &src.x1, "x1\n"),
    ] {
        let present = stored.iter().any(|line| line.starts_with(id.as_str()));
        let branch = name.strip_prefix("refs/heads/").unwrap();
        let (status, _, text) = blob_answer(&server, &format!("{branch}/{path}?raw")).await;
        let read = (status, &*text) == (200, line);
        if !present || !read || saved.absent.contains(id) {
            lost.push(path.to_owned());
        }
    }
    (report, lost)
}

#[tokio::test]
async fn a_push_keeps_the_sent_contents_of_a_known_commit() {
    let src = source();
    let child = commit_on(&src, &src.c3, "new.txt", "new");
    let mut wrong = Vec::new();
    for (case, name, old, tip) in [
        (
            "a new branch at the known commit",
            "refs/heads/work",
            "",
            &src.c3,
        ),
        (
            "a new branch on the known commit",
            "refs/heads/work",
            "",
            &child,
        ),
        (
            "the same ref with the same commit",
            "refs/heads/known",
            src.c3.as_str(),
            &src.c3,
        ),
    ] {
        let (report, lost) = lost_of(&src, name, old, tip).await;
        eprintln!(
            "CASE {case}: accepted={} lost={lost:?}",
            report.contains(&format!("ok {name}\n"))
        );
        if !lost.is_empty() {
            wrong.push(case);
        }
    }
    assert!(wrong.is_empty(), "lost contents: {wrong:?}");
}

/// Both pushes change the record, so one of them starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_each_bring_an_absent_content() {
    let src = source();
    let server = front_with(|_| {}).await;
    let handle = known_without_contents(&server, &src).await;
    let send = |name: &'static str, id: &str| {
        let body = push_body(&[(name, "", &src.c3)], &pack_of(&src, &[&*src.c3, id]));
        let url = server.base_url.clone();
        async move { assert_ok(&send_push(&url, "r", body).await, name) }
    };
    tokio::join!(send(WS, &src.a3), send("refs/heads/second", &src.b3));
    let (saved, stored) = (record(&handle).await, stored_ids(&handle).await);
    for id in [&src.a3, &src.b3] {
        assert!(has(&stored, id) && !saved.absent.contains(id));
    }
    assert!(saved.absent.contains(&src.x1));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tag_without_a_commit_does_not_stop_the_other_refs() {
    let src = source();
    let work = src.dir.path();
    let tree = git(work, &["rev-parse", &format!("{}^{{tree}}", src.c4)], "");
    git(work, &["tag", "-a", "-m", "blob", "blob", &src.a3], "");
    git(work, &["tag", "-a", "-m", "tree", "tree", &tree], "");
    git(work, &["tag", "light", &src.a2], "");
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(work, &["push", "-q", &url, "blob", "tree", "light"], "");
    let (server, handle) = empty_front(|_| {}).await;
    let tag = |name: &str| git(work, &["rev-parse", &format!("refs/tags/{name}")], "");
    let ids: Vec<String> = ["blob", "tree", "light"].map(tag).into();
    let mut old = String::new();
    // The second and the third fetch find the tag objects of the first one.
    for tip in [&src.c3, &src.c4, &src.c4] {
        let refs = [
            entry(MAIN, tip, &old, &src.c3),
            entry("refs/tags/blob", &ids[0], "", &src.c3),
            entry("refs/tags/tree", &ids[1], "", &src.c3),
            entry("refs/tags/light", &ids[2], "", &src.c3),
        ];
        let value = fetch(&server, "r", &request(&url, &refs)).await.unwrap();
        eprintln!("ANSWER {value}");
        for n in 1..4 {
            assert_eq!(value["refs"][n]["result"], "skipped");
        }
        assert_eq!(ref_at(&handle, MAIN), Some(tip.clone()));
        assert_eq!(ref_at(&handle, "refs/tags/blob"), None);
        let stored = objects(&handle);
        assert!(!stored.iter().any(|line| line.starts_with(src.a2.as_str())));
        old.clone_from(tip);
    }
}

fn bare(name: &str, sha: &str, expected_old: &str) -> Value {
    json!({ "name": name, "sha": sha, "expected_old": expected_old, "contents": false })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_without_contents_moves_and_gets_its_contents_later() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let trace = Trace::new();
    let (server, handle) = empty_front(|c| c.git.binary = trace.git()).await;
    let other = "refs/heads/other";

    // `MAIN` gets contents, `other` gets none.
    let refs = [entry(MAIN, &src.c3, "", &src.c3), bare(other, &src.c4, "")];
    let value = fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    eprintln!("MIXED {value}");
    assert_eq!(ref_at(&handle, other), Some(src.c4.clone()));
    let only = blob(&src, &src.c4, "a.txt");
    assert!(!has(&stored_ids(&handle).await, &only));
    assert!(has(&stored_ids(&handle).await, &src.a3));
    let (report, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(report.problems, 0);

    // The known history does not come again.
    let same = request(&url, &[bare(other, &src.c4, &src.c4)]);
    let value = fetch(&server, "r", &same).await.unwrap();
    eprintln!("SAME {value}");
    assert_eq!((&value["seq"], &value["bytes"]), (&json!(0), &json!(0)));

    // Only the entry of `side` knows `s1`, so the remote sends only the new commit.
    let side = "refs/heads/side";
    let first = request(&url, &[bare(side, &src.s1, "")]);
    fetch(&server, "r", &first).await.unwrap();
    let s2 = commit_on(&src, &src.s1, "side.txt", "s2");
    add_to_remote(&src, &url, &[&s2]);
    trace.clear();
    let next = request(&url, &[bare(side, &s2, &src.s1)]);
    fetch(&server, "r", &next).await.unwrap();
    assert_eq!(ref_at(&handle, side), Some(s2));
    let haves = trace.haves();
    assert!(haves.contains(&src.s1), "{haves:?}");

    // A fast-forward of a ref with contents: the old contents stay, the new ones do not come.
    let next = request(&url, &[bare(MAIN, &src.c4, &src.c3)]);
    let value = fetch(&server, "r", &next).await.unwrap();
    eprintln!("FORWARD {value}");
    assert_eq!(value["blobs_fetched"], 0);
    assert_eq!(ref_at(&handle, MAIN), Some(src.c4.clone()));
    let stored = stored_ids(&handle).await;
    assert!(has(&stored, &src.a3) && !has(&stored, &only));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // The same commit with contents.
    let full = request(&url, &[entry(other, &src.c4, &src.c4, &src.c4)]);
    let value = fetch(&server, "r", &full).await.unwrap();
    eprintln!("LATER {value}");
    assert_eq!(value["blobs_fetched"], 1);
    assert!(has(&stored_ids(&handle).await, &only));
    assert!(!record(&handle).await.absent.contains(&only));

    for (wrong, text) in [
        (
            json!({ "name": other, "sha": src.c4, "expected_old": src.c4 }),
            "content_from is missing",
        ),
        (
            json!({ "name": other, "sha": src.c4, "expected_old": src.c4, "contents": false, "content_from": src.c4 }),
            "content_from does not agree with contents",
        ),
    ] {
        let (status, got) = fetch(&server, "r", &request(&url, &[wrong]))
            .await
            .unwrap_err();
        assert!(status == 400 && got.contains(text), "{got}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_on_a_ref_without_contents_keeps_what_it_sends() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let other = "refs/heads/other";
    fetch(&server, "r", &request(&url, &[bare(other, &src.c4, "")]))
        .await
        .unwrap();
    let child = commit_on(&src, &src.c4, "new.txt", "new");
    let only = blob(&src, &src.c4, "a.txt");
    // A push that does not send the contents, then the same ref with all of them.
    let ids = [
        &*child,
        &tree_of(&src, &child),
        &blob(&src, &child, "new.txt"),
    ];
    let body = push_body(&[(other, &src.c4, &child)], &pack_of(&src, &ids));
    assert_ok(&send_push(&server.base_url, "r", body).await, other);
    assert!(record(&handle).await.absent.contains(&only));
    let all = git(
        src.dir.path(),
        &["rev-list", "--objects", "--no-object-names", &child],
        "",
    );
    let all: Vec<&str> = all.lines().collect();
    let body = push_body(&[(other, &child, &child)], &pack_of(&src, &all));
    assert_ok(&send_push(&server.base_url, "r", body).await, other);
    assert!(has(&stored_ids(&handle).await, &only));
    assert!(record(&handle).await.absent.is_empty());
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_and_a_moved_tag_need_no_contents() {
    let src = source();
    let work = src.dir.path();
    for (name, tip) in [("one", &src.c3), ("two", &src.c4)] {
        git(work, &["tag", "-a", "-m", name, name, tip], "");
    }
    let tag = |name: &str| git(work, &["rev-parse", &format!("refs/tags/{name}")], "");
    let (one, two) = (tag("one"), tag("two"));
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(work, &["push", "-q", &url, "one", "two"], "");
    let (server, handle) = empty_front(|_| {}).await;
    let refs = [bare(MAIN, &src.c3, ""), bare("refs/tags/v", &one, "")];
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    let refs = [
        accept(bare(MAIN, &src.r1, &src.c3)),
        accept(bare("refs/tags/v", &two, &one)),
    ];
    let value = fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    assert_eq!(value["blobs_fetched"], 0);
    assert_eq!(ref_at(&handle, MAIN), Some(src.r1.clone()));
    assert_eq!(ref_at(&handle, "refs/tags/v"), Some(two));
    assert_eq!(ref_at(&handle, "refs/staging/heads/main"), None);
    let all = git(
        work,
        &[
            "rev-list",
            "--objects",
            "--filter=object:type=blob",
            "--no-object-names",
            "--filter-provided-objects",
            &src.r1,
            &src.c4,
        ],
        "",
    );
    let stored = stored_ids(&handle).await;
    assert!(all.lines().count() > 3 && all.lines().all(|id| !has(&stored, id)));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_brings_a_refused_content_only_under_a_wider_rule() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let long = "long\n".repeat(30);
    let files = [("long.txt", Some(&*long)), ("unsent.txt", Some("unsent\n"))];
    let tip = commit_files(&src, &src.c3, &files);
    add_to_remote(&src, &url, &[&tip]);
    let (id, unsent) = (blob(&src, &tip, "long.txt"), blob(&src, &tip, "unsent.txt"));
    let child = commit_files(&src, &tip, &[("new.txt", Some("new\n"))]);
    let sent = [
        &*child,
        &tree_of(&src, &child),
        &blob(&src, &child, "new.txt"),
        &id,
    ];
    // Without a push under the small limit, the push under the larger one has a new commit.
    let cases = [(MAIN, &tip), (MAIN, &child), (WS, &child)];
    for ((name, new), small) in cases.iter().flat_map(|c| [(*c, true), (*c, false)]) {
        let (server, handle) = empty_front(|_| {}).await;
        set_rule(&server, "max_file_bytes = 100").await;
        let full = request(&url, &[entry(MAIN, &tip, "", &tip)]);
        fetch(&server, "r", &full).await.unwrap();
        let kept = [(id.clone(), "too_large", 150)];
        let mut old = if name == MAIN { &*tip } else { "" };
        if small {
            let body = push_body(&[(name, old, new)], &pack_of(&src, &sent));
            assert_ok(&send_push(&server.base_url, "r", body).await, name);
            old = new;
        }
        assert_eq!(refused(&handle).await, kept);
        assert!(!has(&stored_ids(&handle).await, &id));

        set_rule(&server, "max_file_bytes = 1000").await;
        let body = push_body(&[(name, old, new)], &pack_of(&src, &sent));
        assert_ok(&send_push(&server.base_url, "r", body).await, name);
        assert_eq!(refused(&handle).await, []);
        assert!(has(&stored_ids(&handle).await, &id));
        assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    }

    // A content that the client does not send stays absent.
    let (server, handle) = empty_front(|_| {}).await;
    let none = request(&url, &[bare(MAIN, &tip, "")]);
    fetch(&server, "r", &none).await.unwrap();
    let body = push_body(&[(WS, "", &child)], &pack_of(&src, &sent));
    assert_ok(&send_push(&server.base_url, "r", body).await, WS);
    assert!(has(&stored_ids(&handle).await, &id));
    assert!(record(&handle).await.absent.contains(&unsent));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thousand_refs_without_contents_fit_in_one_request() {
    let src = source();
    let work = src.dir.path();
    let per_ref: usize = std::env::var("BLOBS").map_or(3, |n| n.parse().unwrap());
    let mut lines = Vec::new();
    for n in 0..1000 {
        let who = "committer a <a@example.org> 1 +0000";
        lines.push(format!("commit refs/heads/many/{n}\n{who}\ndata 1\nx"));
        for k in 0..per_ref {
            let data = format!("{n} {k}");
            lines.push(format!("M 100644 inline f{k}\ndata {}\n{data}", data.len()));
        }
    }
    let text = lines.join("\n") + "\n";
    git(work, &["fast-import", "--quiet"], &text);
    let (_remote, url) = remote_with(&src, |_| {}).await;
    git(
        work,
        &["push", "-q", &url, "refs/heads/many/*:refs/heads/many/*"],
        "",
    );
    let list = git(
        work,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            "refs/heads/many",
        ],
        "",
    );
    let refs: Vec<(&str, &str)> = list.lines().map(|l| l.split_once(' ').unwrap()).collect();
    let (server, handle) = empty_front(|_| {}).await;
    for old in [false, true] {
        let entries: Vec<Value> = refs
            .iter()
            .map(|(name, sha)| bare(name, sha, if old { sha } else { "" }))
            .collect();
        let start = std::time::Instant::now();
        let value = fetch(&server, "r", &request(&url, &entries)).await.unwrap();
        let named = handle.manifest().absent_blobs.clone().unwrap();
        eprintln!(
            "MANY again={old} seconds={:.2} absent={} bytes={} record={named:?}",
            start.elapsed().as_secs_f64(),
            value["absent_count"],
            value["bytes"]
        );
        assert_eq!(value["absent_count"], 1000 * per_ref);
    }
    let start = std::time::Instant::now();
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak = status.lines().find(|l| l.starts_with("VmHWM")).unwrap();
    eprintln!("AUDIT {:.2} {peak}", start.elapsed().as_secs_f64());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_that_moves_an_unsent_absent_content_is_refused() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let none = request(&url, &[bare(MAIN, &src.c4, "")]);
    fetch(&server, "r", &none).await.unwrap();
    let only = blob(&src, &src.c4, "a.txt");
    let text = git(src.dir.path(), &["cat-file", "blob", &only], "");
    let text = format!("{text}\n");
    let moved = commit_files(
        &src,
        &src.c4,
        &[("a.txt", None), ("moved.txt", Some(&text))],
    );
    let same = blob(&src, &moved, "moved.txt") == only;
    let tree = tree_of(&src, &moved);
    let body = push_body(&[(WS, "", &moved)], &pack_of(&src, &[&*moved, &tree]));
    let report = send_push(&server.base_url, "r", body).await;
    eprintln!("RENAME same={same} {report:?}");
    assert_eq!(ref_at(&handle, WS), None);
    // The present commit of this ref already needs the content.
    let body = push_body(
        &[(MAIN, &src.c4, &moved)],
        &pack_of(&src, &[&*moved, &tree]),
    );
    assert_ok(&send_push(&server.base_url, "r", body).await, MAIN);
    assert!(record(&handle).await.absent.contains(&only));
    let body = push_body(
        &[(WS, "", &moved)],
        &pack_of(&src, &[&*moved, &tree, &only]),
    );
    assert_ok(&send_push(&server.base_url, "r", body).await, WS);
    assert!(has(&stored_ids(&handle).await, &only));
}

/// The ranges of the record, sorted by name.
async fn ranges(handle: &RepoHandle) -> Vec<ContentRange> {
    drop(step("sync", handle.sync()).await.unwrap());
    let loaded = step("load record", handle.load_absent(&handle.manifest())).await;
    let mut ranges = loaded.unwrap().unwrap().ranges.clone();
    ranges.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    ranges
}

/// The push publishes while the fetch waits directly before its CAS, so the fetch starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_brings_an_absent_content_during_a_fetch_without_contents() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let first = request(&url, &[bare(MAIN, &src.c3, "")]);
    fetch(&server, "r", &first).await.unwrap();
    let (_state, link, base, _cache) = counted(&server).await;

    let gate = link.gate_next("put", keys::MANIFEST);
    let push = async {
        step("publish", gate.entered()).await;
        let body = push_body(&[(WS, "", &src.c3)], &pack_of(&src, &[&*src.c3, &src.a3]));
        assert_ok(&send_push(&server.base_url, "r", body).await, WS);
        gate.release();
    };
    let next = request(&url, &[bare(MAIN, &src.c5, &src.c3)]);
    let (value, ()) = tokio::join!(fetch_at(&base, "r", &next), push);
    assert_eq!(value.unwrap()["refs"][0]["result"], "updated");

    let (saved, stored) = (record(&handle).await, stored_ids(&handle).await);
    assert_eq!(ref_at(&handle, MAIN), Some(src.c5.clone()));
    assert_eq!(ref_at(&handle, WS), Some(src.c3.clone()));
    assert!(has(&stored, &src.a3) && !saved.absent.contains(&src.a3));
    let absent = [
        &*src.a1,
        &src.a2,
        &src.b3,
        &src.old1,
        &src.x1,
        &blob(&src, &src.c5, "a.txt"),
    ];
    assert_eq!(saved.absent, sorted(&absent));
    assert!(ranges(&handle).await[0].no_contents);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// Compaction, base rebuild, audit and repair, with a ref of each kind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_keeps_a_ref_without_contents() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let upstream = url.clone();
    let (server, handle) = empty_front(|c| {
        c.upstream.git = Some(upstream);
        c.maintenance.checkpoints = false;
    })
    .await;
    let other = "refs/heads/other";
    let refs = [entry(MAIN, &src.c3, "", &src.c3), bare(other, &src.c4, "")];
    fetch(&server, "r", &request(&url, &refs)).await.unwrap();
    let next = request(&url, &[bare(other, &src.c5, &src.c4)]);
    fetch(&server, "r", &next).await.unwrap();
    let edited = blob(&src, &src.c5, "a.txt");
    let absent = sorted(&[&src.a1, &src.a2, &src.old1, &edited]);
    let kinds = ranges(&handle).await;
    assert_eq!(kinds.len(), 2);
    assert!(!kinds[0].no_contents && kinds[1].no_contents, "{kinds:?}");
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    let listed = objects(&handle);
    let fold = CompactRequest {
        force: true,
        rebuild_base: false,
    };
    let outcome = compact(&handle, fold).await;
    assert!(
        matches!(outcome, Ok(CompactOutcome::Published { .. })),
        "{outcome:?}"
    );
    assert_eq!(record(&handle).await.absent, absent);
    assert_eq!(objects(&handle), listed);
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    // A ref with a lost content: the repair gets this content and no absent one.
    let tip = commit_files(&src, &src.c3, &[("lost.txt", Some("lost\n"))]);
    add_to_remote(&src, &url, &[&tip]);
    let lost = blob(&src, &tip, "lost.txt");
    add_ids(&handle, &src, &[&tip, &tree_of(&src, &tip)]).await;
    point(&handle, WS, &tip).await;
    let (found, _) = audit(&server.state, &handle, &[]).await;
    assert_eq!(found.missing, std::slice::from_ref(&lost));
    let (value, log) = op(&server.state, "r", "repair", &[]).await;
    assert_eq!(value.unwrap()["objects"], 1, "{log:#?}");
    assert!(has(&stored_ids(&handle).await, &lost));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);

    drop(step("sync", handle.sync()).await.unwrap());
    let listed = objects(&handle);
    let outcome = compact(&handle, FULL).await;
    assert!(
        matches!(outcome, Ok(CompactOutcome::Published { .. })),
        "{outcome:?}"
    );
    assert_eq!(record(&handle).await.absent, absent);
    assert_eq!(ranges(&handle).await, kinds);
    assert_eq!(objects(&handle), listed);
    let stored = stored_ids(&handle).await;
    for id in [&src.a3, &src.b3, &src.x1, &lost] {
        assert!(has(&stored, id), "{id} got lost");
    }
    for id in &absent {
        assert!(!has(&stored, id), "{id} came back");
    }
    for flags in BOTH_MODES {
        let (found, log) = audit(&server.state, &handle, flags).await;
        assert_eq!(found.problems, 0, "{log:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repository_with_sha256_can_have_a_ref_without_contents() {
    let src = source_in("sha256");
    let sha256 = |c: &mut Config| c.git.object_format = walgit_config::ObjectFormat::Sha256;
    let (_remote, url) = remote_with(&src, sha256).await;
    let (server, handle) = empty_front(sha256).await;
    let other = "refs/heads/other";
    let none = [bare(MAIN, &src.c3, ""), bare(other, &src.c3, "")];
    let value = fetch(&server, "r", &request(&url, &none)).await.unwrap();
    assert_eq!(value["blobs_fetched"], 0);
    let all = sorted(&[&src.a1, &src.a2, &src.a3, &src.b3, &src.old1, &src.x1]);
    assert_eq!(record(&handle).await.absent, all);
    assert!(ranges(&handle).await.iter().all(|range| range.no_contents));

    // The push brings one absent content of a known commit.
    let caps = "\0report-status object-format=sha256 agent=raw/1";
    let pack = pack_of(&src, &[&*src.c3, &src.b3]);
    let body = push_body_with(caps, &[(other, &src.c3, &src.c3)], &pack);
    assert_ok(&send_push(&server.base_url, "r", body).await, other);
    let rest = sorted(&[&src.a1, &src.a2, &src.a3, &src.old1, &src.x1]);
    assert_eq!(record(&handle).await.absent, rest);
    assert!(has(&stored_ids(&handle).await, &src.b3));

    // The later fetch gets only the contents that are still absent.
    let full = request(&url, &[entry(MAIN, &src.c3, &src.c3, &src.c3)]);
    let value = fetch(&server, "r", &full).await.unwrap();
    assert_eq!(value["blobs_fetched"], 2);
    let old = [&*src.a1, &src.a2, &src.old1];
    assert_eq!(record(&handle).await.absent, sorted(&old));
    drop(step("sync", handle.sync()).await.unwrap());
    assert_eq!(objects(&handle), reachable(&src, &[&src.c3], &old));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}

/// The pack has no tree, and no ref has a range, so only the search in the history of the
/// pushed ref shows that the content is a `.gitmodules`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_checks_a_special_file_of_a_known_commit() {
    let mut src = source();
    let text = bad_modules("known commit");
    src.c3 = commit_files(&src, &src.c3, &[(".gitmodules", Some(&text))]);
    let bad = blob(&src, &src.c3, ".gitmodules");
    for check in [false, true] {
        let server = front_with(|c| c.wal.fsck_objects = check).await;
        let handle = known_without(&server, &src, &[&bad]).await;
        let body = push_body(&[(NEXT, "", &src.c3)], &pack_of(&src, &[&bad]));
        let report = send_push(&server.base_url, "r", body).await;
        let saved = record(&handle).await;
        let stored = has(&stored_ids(&handle).await, &bad);
        if check {
            let refused = report.lines().find(|l| l.contains(&format!("ng {NEXT} ")));
            let error = format!("{bad}: gitmodulesName");
            assert!(refused.is_some_and(|l| l.contains(&error)), "{report}");
            assert_eq!(ref_at(&handle, NEXT), None);
            assert!(!stored);
            assert_eq!(saved.absent, std::slice::from_ref(&bad));
        } else {
            assert_ok(&report, NEXT);
            assert!(stored && saved.absent.is_empty(), "{saved:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_keeps_a_content_behind_more_than_a_thousand_commits() {
    let mut src = source();
    let work = src.dir.path();
    let commit = |n: usize| {
        let (path, text) = if n == 0 {
            ("deep.txt", "deep".to_owned())
        } else {
            ("new.txt", n.to_string())
        };
        let head = "commit refs/heads/deep\ncommitter a <a@example.org> 1 +0000\ndata 1\nx\n";
        let size = text.len();
        format!("{head}M 100644 inline {path}\ndata {size}\n{text}\n")
    };
    let lines: String = (0..1100).map(commit).collect();
    git(work, &["fast-import", "--quiet"], &lines);
    src.c3 = git(work, &["rev-parse", "refs/heads/deep"], "");
    let deep = blob(&src, &src.c3, "deep.txt");
    let server = front_with(|_| {}).await;
    let handle = known_without(&server, &src, &[&deep]).await;
    let body = push_body(&[(NEXT, "", &src.c3)], &pack_of(&src, &[&deep]));
    assert_ok(&send_push(&server.base_url, "r", body).await, NEXT);
    assert!(record(&handle).await.absent.is_empty());
    assert!(has(&stored_ids(&handle).await, &deep));
}

/// A new path list makes the contents of each range necessary, but not those of a ref
/// without contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_path_list_needs_no_contents_of_a_ref_without_contents() {
    let src = source();
    let (_remote, url) = remote_with(&src, |_| {}).await;
    let (server, handle) = empty_front(|_| {}).await;
    let other = "refs/heads/other";
    let refs = [entry(MAIN, &src.c3, "", &src.c3), bare(other, &src.c5, "")];
    let mut first = request(&url, &refs);
    first["paths"] = json!(["**", "!b.txt"]);
    fetch(&server, "r", &first).await.unwrap();
    let only = blob(&src, &src.c5, "a.txt");
    let absent = record(&handle).await.absent;
    assert!(absent.contains(&only) && absent.contains(&src.b3));
    let before = ranges(&handle).await;

    let mut wider = request(&url, &[entry("refs/heads/side", &src.s1, "", &src.s1)]);
    wider["paths"] = json!(["**"]);
    fetch(&server, "r", &wider).await.unwrap();
    let saved = record(&handle).await;
    assert!(!saved.absent.contains(&src.b3), "{saved:?}");
    assert!(saved.absent.contains(&only), "{saved:?}");
    let after = ranges(&handle).await;
    assert!(
        before.iter().all(|range| after.contains(range)),
        "{after:?}"
    );
    assert_eq!(ref_at(&handle, other), Some(src.c5.clone()));
    assert_eq!(audit(&server.state, &handle, &[]).await.0.problems, 0);
}
