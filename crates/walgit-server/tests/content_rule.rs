// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! A repository whose manifest names blobs that can be absent (D50): each check
//! accepts these blobs and still reports every other absent object.

mod harness;

use std::collections::HashMap;
use std::future::Future;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use gix_hash::ObjectId;
use harness::Server;
use prost::Message;
use walgit_git::content_rule::{PathList, missing_contents, select_contents};
use walgit_git::{AbsentMode, AbsentSet, GitError, RepoId};
use walgit_proto::keys;
use walgit_proto::v1::{ContentRange, RefTransaction, RefUpdate};
use walgit_server::ops::{self, CompactOutcome, CompactRequest, compact_repo};
use walgit_server::pack_lifecycle::{Phase, TEST_ABORT_AFTER, Work, plan};
use walgit_store::{ObjectStore, ObjectStoreExt, PutMode};
use walgit_wal::{AbsentRecord, AbsentUpdate, RepoHandle};

const MAIN: &str = "refs/heads/main";
const FULL: CompactRequest = CompactRequest {
    force: true,
    rebuild_base: true,
};

/// Every await is bounded so a hang names the step instead of stalling CI.
async fn step<T>(name: &str, work: impl Future<Output = T>) -> T {
    let limited = tokio::time::timeout(Duration::from_secs(30), work).await;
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

/// Three commits. `a.txt` changes in each one, `old.txt` is only in the first,
/// `b.txt` only in the third, and `dir/x.txt` never changes.
struct Source {
    dir: tempfile::TempDir,
    c2: String,
    c3: String,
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
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path();
    git(work, &["init", "-q", "-b", "main"], "");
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
    let id = |commit: &str, path: &str| git(work, &["rev-parse", &format!("{commit}:{path}")], "");
    Source {
        a1: id(&c1, "a.txt"),
        a2: id(&c2, "a.txt"),
        a3: id(&c3, "a.txt"),
        b3: id(&c3, "b.txt"),
        old1: id(&c1, "old.txt"),
        x1: id(&c1, "dir/x.txt"),
        subtree: id(&c1, "dir"),
        c2,
        c3,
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
    let published = handle.publish_push_synced(None, txn, HashMap::new());
    step("point", published).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
}

/// Creates the ref together with a record whose one range starts at `tip`.
async fn permit(handle: &RepoHandle, name: &str, tip: &str, blobs: &[&str], paths: &[&str]) {
    let manifest = handle.manifest();
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(set_of(blobs)),
        ranges: vec![ContentRange {
            name: name.into(),
            content_from: tip.into(),
            ..Default::default()
        }],
        paths: paths.iter().map(ToString::to_string).collect(),
    };
    let update = AbsentUpdate::new(&manifest, record);
    let txn = ref_update(name, "", tip);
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

/// Runs one op as a task. The error is the text that the task reports.
async fn op(server: &Server, name: &str, op: &str, flags: &[&str]) -> Result<(), String> {
    let id = RepoId::new("o", name).unwrap();
    let params = flags.iter().map(|f| (f.to_string(), "1".to_owned()));
    let started = ops::start(server.state.clone(), id, op, params.collect()).await;
    assert!(started.is_ok(), "op {op} did not start");
    let task = started.ok().unwrap();
    assert!(task.wait_done(Duration::from_mins(1)).await, "{op}");
    task.outcome()
        .unwrap()
        .map(|_| ())
        .map_err(|(_, text)| text)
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
    };
    let with_b3 = [&old[..], &[src.b3.as_str()]].concat();
    vec![
        case("control", None, false),
        Case {
            required: None,
            ..case("tree", Some(&src.subtree), true)
        },
        case("commit", Some(&src.c2), true),
        Case {
            absent: vec![&src.b3],
            ..case("blob", Some(&src.b3), true)
        },
        // The record names a blob that the range needs: only the lookup sees it.
        Case {
            record: with_b3.clone(),
            absent: vec![&src.b3],
            ..case("wrong-record", Some(&src.b3), false)
        },
        Case {
            record: with_b3,
            paths: &["*", "!b.txt"],
            required: Some(vec![&src.a3, &src.x1]),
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
    let work = tokio::task::spawn_blocking(move || {
        let paths = PathList::parse(&patterns)?;
        let selected = select_contents(&git_dir, &tip, &tip, &paths)?;
        let absent = missing_contents(&git_dir, &selected.required)?;
        Ok::<_, GitError>((selected, absent))
    });
    let found = step("required", work).await.unwrap();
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

async fn compact(handle: &RepoHandle, request: CompactRequest) -> anyhow::Result<CompactOutcome> {
    step("compact", Box::pin(compact_repo(handle, request, &|_| {}))).await
}

async fn check_compaction(handle: &RepoHandle, case: &Case<'_>) {
    let name = case.name;
    let before = handle.manifest();
    let bytes = manifest_bytes(handle).await;
    let listed = objects(handle);
    let outcome = compact(handle, FULL).await;
    if case.refused {
        let error = format!("{:#}", outcome.unwrap_err());
        let expected = format!("references unavailable object {}", case.lost.unwrap());
        assert!(error.contains(&expected), "{name}: {error}");
        assert_eq!(manifest_bytes(handle).await, bytes, "{name}");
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
        check_compaction(&handle, &case).await;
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
        let bytes = manifest_bytes(&handle).await;

        // A warm handle has the decoded record in memory, so use a cold instance.
        let cold = step("sibling", server.start_sibling_with(|_| {})).await;
        let cold = cold.unwrap();
        let error = op(&cold, kind, "compact", &["force", "base"]).await;
        let error = error.unwrap_err();
        assert!(error.contains("absent-blob record"), "{kind}: {error}");
        assert_eq!(manifest_bytes(&handle).await, bytes, "{kind}");
    }
}

/// A resumed attempt checks its captured packs with the record of their manifest.
/// Without that record it would discard its scratch and start again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_compaction_resumes_with_its_record() {
    let src = source();
    let server = start().await;
    let old = [src.a1.as_str(), &src.a2, &src.old1];
    let handle = store_with(&server, &src, "resume", &old).await;
    permit(&handle, MAIN, &src.c3, &old, &[]).await;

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
