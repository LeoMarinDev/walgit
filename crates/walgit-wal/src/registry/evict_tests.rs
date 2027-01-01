//! Tests of the cache cleanup that need a hook or a private part of the registry.

use std::io::{Seek, Write};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use walgit_git::IngestOptions;
use walgit_proto::v1::{RefTransaction, RefUpdate};
use walgit_store::memory::MemoryStore;

use super::*;

/// A step that does not end is a failure, not a slow test.
const LIMIT: Duration = Duration::from_secs(20);
/// Shorter than [`LIMIT`]: only a test that still waits drives the timer of a step.
const STEP_LIMIT: Duration = Duration::from_secs(10);

fn git(dir: &Path, args: &[&str], input: &str) -> Result<String> {
    let mut stdin = tempfile::tempfile()?;
    stdin.write_all(input.as_bytes())?;
    stdin.rewind()?;
    let out = Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=Test", "-c", "user.email=t@example.invalid"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .stdin(stdin)
        .output()?;
    let error = String::from_utf8_lossy(&out.stderr);
    ensure!(out.status.success(), "git {args:?}: {error}");
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn registry(store: &DynStore, cache: &Path, idle_after: Duration) -> Arc<Registry> {
    let mut cfg = walgit_config::Config::default();
    cfg.store.bucket = "test".into();
    cfg.cache.dir = cache.to_path_buf();
    cfg.cache.max_bytes = walgit_config::ByteSize::b(0);
    cfg.cache.evict_idle_after = idle_after;
    cfg.wal.prefetch_packs = false;
    cfg.wal.freshness_ttl = Duration::ZERO;
    Registry::new(store.clone(), Arc::new(cfg))
}

/// One pushed repository, and a second cache that has its packs. The second
/// cache never published: a push starts a task that pins the packs for a moment.
struct Fixture {
    id: RepoId,
    head: String,
    pack: Vec<u8>,
    store: DynStore,
    cache: tempfile::TempDir,
    reader: Arc<Registry>,
}

impl Fixture {
    async fn new(idle_after: Duration) -> Result<Self> {
        let work = tempfile::tempdir()?;
        git(work.path(), &["init", "-q"], "")?;
        std::fs::write(work.path().join("file"), "content\n")?;
        git(work.path(), &["add", "file"], "")?;
        git(work.path(), &["commit", "-q", "-m", "one"], "")?;
        let head = git(work.path(), &["rev-parse", "HEAD"], "")?;
        git(work.path(), &["pack-objects", "--revs", "out"], &head)?;
        let pack = std::fs::read_dir(work.path())?
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "pack"))
            .context("git wrote no pack")?;

        let store: DynStore = MemoryStore::shared();
        let cache = tempfile::tempdir()?;
        let fixture = Self {
            id: RepoId::new("test", "evict")?,
            head,
            pack: std::fs::read(pack)?,
            reader: registry(&store, cache.path(), idle_after),
            store,
            cache,
        };
        let writer = tempfile::tempdir()?;
        fixture
            .push(&registry(&fixture.store, writer.path(), idle_after))
            .await?;
        drop(fixture.reader.open(&fixture.id).await?.sync().await?);
        ensure!(fixture.has_pack(), "the second cache has no pack");
        Ok(fixture)
    }

    /// Create the repository and push its one commit.
    async fn push(&self, registry: &Registry) -> Result<()> {
        let handle = registry.create(&self.id, ObjectFormat::Sha1).await?;
        let options = IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        };
        let pack = std::io::Cursor::new(self.pack.clone());
        let pack = handle.local().ingest_pack(pack, options).await?;
        let update = RefUpdate {
            name: "refs/heads/main".into(),
            new_oid: self.head.clone(),
            ..Default::default()
        };
        let txn = RefTransaction {
            updates: vec![update],
            ..Default::default()
        };
        handle.publish_push(pack, txn, HashMap::new(), None).await?;
        Ok(())
    }

    fn has_pack(&self) -> bool {
        let Some(handle) = self.reader.repos.get(&self.id).map(|h| h.clone()) else {
            return false;
        };
        std::fs::read_dir(handle.local.path().join("objects/pack")).is_ok_and(|entries| {
            entries
                .flatten()
                .any(|e| e.path().extension().is_some_and(|x| x == "pack"))
        })
    }
}

fn set_hook(hook: &crate::handle::TestHook, step: impl Fn() + Send + Sync + 'static) {
    *hook.lock() = Some(Arc::new(step));
}

/// The result of a step in a hook. It is empty if the hook did not run.
type StepResult = Arc<parking_lot::Mutex<Option<Result<()>>>>;

/// Runs `step` in the first call of `hook`. The pass can hold a lock that the step
/// needs, so the step has a limit. Without it, the end of the runtime waits for the hook.
fn set_step(
    hook: &crate::handle::TestHook,
    step: impl Future<Output = Result<()>> + Send + 'static,
) -> StepResult {
    let runtime = tokio::runtime::Handle::current();
    let step = parking_lot::Mutex::new(Some(step));
    let result = StepResult::default();
    let slot = result.clone();
    set_hook(hook, move || {
        let Some(step) = step.lock().take() else {
            return;
        };
        let ended = runtime.block_on(async { tokio::time::timeout(STEP_LIMIT, step).await });
        let ended = ended.context("the step in the hook does not end");
        *slot.lock() = Some(ended.flatten());
    });
    result
}

fn check_step(result: &StepResult) -> Result<()> {
    result.lock().take().context("the hook did not run")?
}

#[tokio::test]
async fn a_sync_repeats_the_pack_phase_after_an_eviction_before_its_guard() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let evicted = Arc::new(AtomicUsize::new(0));
    let first = AtomicBool::new(true);
    let (registry, count) = (f.reader.clone(), evicted.clone());
    set_hook(&handle.before_read_guard, move || {
        if first.swap(false, Ordering::SeqCst) {
            let removed = registry.evict_idle_blocking().map_or(0, |r| r.evicted);
            count.store(removed, Ordering::SeqCst);
        }
    });
    let guard = tokio::time::timeout(LIMIT, handle.sync())
        .await
        .context("the sync does not end")??;
    ensure!(
        evicted.load(Ordering::SeqCst) == 1,
        "the pass in the hook removed nothing"
    );
    ensure!(
        f.has_pack() && handle.packs_ready(),
        "a guard without the packs"
    );
    drop(guard);
    Ok(())
}

#[tokio::test]
async fn a_pass_does_not_touch_a_repository_that_was_created_again() -> Result<()> {
    let f = Arc::new(Fixture::new(Duration::ZERO).await?);
    let again = f.clone();
    let step = set_step(&f.reader.after_idle_list, async move {
        again.reader.delete(&again.id).await?;
        again.push(&again.reader).await
    });
    let report = tokio::time::timeout(LIMIT, f.reader.evict_idle())
        .await
        .context("the pass does not end")??;
    check_step(&step)?;
    ensure!(
        report.evicted == 0 && f.has_pack(),
        "the pass took the packs of the new repository: {report:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_pass_skips_a_repository_that_a_request_opens() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let gate = f.reader.opening.entry(f.id.clone()).or_default().clone();
    let opening = gate.lock().await;
    let report = tokio::time::timeout(LIMIT, f.reader.evict_idle())
        .await
        .context("the pass waits for the gate")??;
    ensure!(report.evicted == 0 && f.has_pack(), "{report:?}");
    drop(opening);
    // Only the gate kept the packs.
    let report = f.reader.evict_idle().await?;
    ensure!(report.evicted == 1 && !f.has_pack(), "{report:?}");
    Ok(())
}

#[tokio::test]
async fn a_read_after_the_list_of_candidates_keeps_the_packs() -> Result<()> {
    let idle = Duration::from_secs(1);
    let f = Fixture::new(idle).await?;
    let handle = f.reader.open(&f.id).await?;
    tokio::time::sleep(idle + Duration::from_millis(100)).await;
    let step = set_step(&f.reader.after_idle_list, async move {
        drop(handle.sync().await?);
        Ok(())
    });
    let report = f.reader.evict_idle().await?;
    check_step(&step)?;
    ensure!(report.evicted == 0 && f.has_pack(), "{report:?}");
    // Without a new read, the same pass takes them.
    tokio::time::sleep(idle + Duration::from_millis(100)).await;
    let report = f.reader.evict_idle().await?;
    ensure!(report.evicted == 1 && !f.has_pack(), "{report:?}");
    Ok(())
}

#[test]
fn each_evicted_directory_gets_a_new_name() {
    let root = Path::new("cache");
    let names = [evicted_path(root), evicted_path(root)];
    assert_ne!(names[0], names[1]);
    for name in names {
        assert_eq!(name.parent(), Some(evicted_dir(root).as_path()));
        let name = name.file_name().and_then(|n| n.to_str());
        assert!(name.is_some_and(|n| n.starts_with(EVICTED_PREFIX)));
    }
}

/// Without the distance of 10 %, each pass would free a few bytes only.
#[test]
fn a_full_disk_is_emptied_to_ten_percent_below_the_watermark() {
    assert_eq!(bytes_above_low_watermark(900, 1000, 0.75), 250);
    // A low watermark below zero is an empty disk.
    assert_eq!(bytes_above_low_watermark(900, 1000, 0.05), 900);
    assert_eq!(bytes_above_low_watermark(100, 1000, 0.75), 0);
}

/// A request can open a repository after the pass made its list of directories.
#[tokio::test]
async fn a_pass_keeps_a_directory_that_a_request_opened_after_the_list() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    // A new process on the same cache: no directory has a handle.
    let restarted = registry(&f.store, f.cache.path(), Duration::ZERO);
    let older = RepoId::new("test", "older")?.local_dir(f.cache.path());
    let packs = older.join("objects/pack");
    std::fs::create_dir_all(&packs)?;
    let state = crate::state::state_path(&older);
    std::fs::write(&state, "{}")?;
    let old = std::time::SystemTime::now() - Duration::from_hours(1);
    for path in [packs, state] {
        std::fs::File::open(path)?.set_modified(old)?;
    }
    let (opener, id) = (restarted.clone(), f.id.clone());
    // The older directory goes first, and the other one gets its handle there.
    let step = set_step(&restarted.before_directory_rename, async move {
        opener.open(&id).await?;
        Ok(())
    });
    let report = tokio::time::timeout(LIMIT, restarted.evict_idle())
        .await
        .context("the pass does not end")??;
    check_step(&step)?;
    ensure!(!older.exists(), "the older directory stays: {report:?}");
    ensure!(
        report.removed_directories == 1 && f.has_pack(),
        "the pass took the directory of an open repository: {report:?}"
    );
    Ok(())
}

/// A delete that failed leaves its directory, and only a start removed it before.
#[tokio::test]
async fn a_pass_deletes_or_counts_the_directories_of_an_earlier_pass() -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    const BYTES: usize = 5000;
    let cache = tempfile::tempdir()?;
    let store: DynStore = MemoryStore::shared();
    let registry = registry(&store, cache.path(), Duration::ZERO);
    let [goes, stays] = [0, 1].map(|_| evicted_path(&registry.cache_root));
    for dir in [&goes, &stays] {
        std::fs::create_dir_all(dir)?;
        std::fs::write(dir.join("pack"), vec![0; BYTES])?;
    }
    // Without the permission to write, nobody can remove the file in the directory.
    let set_mode = |mode| std::fs::set_permissions(&stays, std::fs::Permissions::from_mode(mode));
    set_mode(0o500)?;
    let blocked = registry.evict_idle().await;
    set_mode(0o700)?;
    let blocked = blocked?;
    ensure!(!goes.exists(), "the pass left an old directory");
    ensure!(
        stays.exists(),
        "setup: the pass removed the closed directory"
    );
    ensure!(
        blocked.remaining_bytes == BYTES as u64,
        "the total does not have the directory that stays: {blocked:?}"
    );

    let report = registry.evict_idle().await?;
    ensure!(!stays.exists(), "the next pass left the directory");
    ensure!(report.remaining_bytes == 0, "{report:?}");
    Ok(())
}

/// The size of a directory is free only after its delete.
#[tokio::test]
async fn a_pass_counts_the_rest_of_a_failed_delete() -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    let cache = tempfile::tempdir()?;
    let store: DynStore = MemoryStore::shared();
    let registry = registry(&store, cache.path(), Duration::ZERO);
    let dir = RepoId::new("test", "closed")?.local_dir(cache.path());
    let packs = dir.join("objects/pack");
    std::fs::create_dir_all(&packs)?;
    std::fs::write(crate::state::state_path(&dir), "{}")?;
    std::fs::write(packs.join("pack-1.pack"), vec![0; 5000])?;
    std::fs::set_permissions(&packs, std::fs::Permissions::from_mode(0o500))?;
    let report = registry.evict_idle().await?;
    ensure!(!dir.exists(), "the directory was not taken: {report:?}");
    let left = dir_size(&evicted_dir(cache.path()));
    for entry in std::fs::read_dir(evicted_dir(cache.path()))? {
        let packs = entry?.path().join("objects/pack");
        std::fs::set_permissions(packs, std::fs::Permissions::from_mode(0o700))?;
    }
    ensure!(left >= 5000, "setup: the delete did not fail");
    ensure!(
        report.remaining_bytes == left,
        "{left} bytes are left: {report:?}"
    );
    Ok(())
}

#[tokio::test]
async fn an_open_waits_while_a_pass_takes_the_old_directory() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    // A new process on the same cache: the directory has no handle.
    let restarted = registry(&f.store, f.cache.path(), Duration::ZERO);
    let (opened, result) = std::sync::mpsc::channel();
    let result = parking_lot::Mutex::new(result);
    let early = Arc::new(parking_lot::Mutex::new(None));
    let (runtime, opener, id, seen) = (
        tokio::runtime::Handle::current(),
        restarted.clone(),
        f.id.clone(),
        early.clone(),
    );
    set_hook(&restarted.before_directory_rename, move || {
        let (opener, id, opened) = (opener.clone(), id.clone(), opened.clone());
        runtime.spawn(async move { opened.send(opener.open(&id).await.is_ok()) });
        // A short wait: with the gate, the `open` cannot end before this step.
        let ended = result.lock().recv_timeout(Duration::from_millis(500));
        *seen.lock() = Some(ended.is_ok());
    });
    let report = tokio::time::timeout(LIMIT, restarted.evict_idle())
        .await
        .context("the pass does not end")??;
    ensure!(report.removed_directories == 1, "{report:?}");
    let early = early.lock().take().context("the hook did not run")?;
    ensure!(!early, "the open did not wait for the gate");

    let handle = tokio::time::timeout(LIMIT, restarted.open(&f.id))
        .await
        .context("the open does not end")??;
    drop(handle.sync().await?);
    ensure!(f.has_pack(), "the repository has no packs after the open");
    Ok(())
}

/// The caller can go away during the read, for example with a web client.
#[tokio::test]
async fn a_ref_read_without_its_caller_keeps_the_packs() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let (started, start) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let read = move |_: &walgit_git::LocalRepo| {
        let _ = started.send(());
        let _ = wait.recv_timeout(LIMIT);
        Ok(())
    };
    let caller = tokio::spawn(async move { handle.read_refs(read).await });
    tokio::time::timeout(LIMIT, start).await??;
    caller.abort();
    let stopped = tokio::time::timeout(LIMIT, caller).await?;
    ensure!(
        stopped.is_err_and(|e| e.is_cancelled()),
        "the read blocked its caller"
    );
    let report = f.reader.evict_idle().await?;
    ensure!(
        report.evicted == 0 && f.has_pack(),
        "the pass took the packs under a read: {report:?}"
    );

    drop(release);
    // Only the read kept them.
    let evicted = async {
        while f.reader.evict_idle().await?.evicted == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(LIMIT, evicted).await??;
    ensure!(!f.has_pack(), "the packs stay after the read");
    Ok(())
}

const NEXT: &str = "refs/heads/next";

async fn add_ref(handle: &RepoHandle, head: &str) -> Result<()> {
    let update = RefUpdate {
        name: NEXT.into(),
        new_oid: head.into(),
        ..Default::default()
    };
    let txn = RefTransaction {
        updates: vec![update],
        ..Default::default()
    };
    let done = handle.publish_ref_update(txn, HashMap::new(), None).await?;
    ensure!(done.per_ref.iter().all(|(_, r)| r.is_ok()), "no new ref");
    Ok(())
}

fn has_ref(local: &LocalRepo, name: &str) -> Result<bool> {
    Ok(local.refs_arc()?.refs.iter().any(|r| r.name == name))
}

/// Stops the first write of the refs until the drop of the sender.
fn stop_write(
    hook: &crate::handle::TestHook,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (started, start) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let stop = parking_lot::Mutex::new(Some((started, wait)));
    set_hook(hook, move || {
        let Some((started, wait)) = stop.lock().take() else {
            return;
        };
        let _ = started.send(());
        let _ = wait.recv_timeout(LIMIT);
    });
    (start, release)
}

#[tokio::test]
async fn a_publish_writes_the_refs_on_a_blocking_thread() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let seen = Arc::new(parking_lot::Mutex::new(None));
    let (slot, local) = (seen.clone(), handle.local().clone());
    set_hook(&handle.before_ref_write, move || {
        let early = has_ref(&local, NEXT).unwrap_or(true);
        slot.lock()
            .get_or_insert((std::thread::current().id(), early));
    });
    add_ref(&handle, &f.head).await?;
    let (thread, early) = seen.lock().take().context("the hook did not run")?;
    // This runtime has one thread for all async work.
    ensure!(thread != std::thread::current().id(), "a write on a worker");
    ensure!(!early, "the ref was there before the blocking write");
    ensure!(has_ref(handle.local(), NEXT)?, "the publish wrote no ref");
    Ok(())
}

/// The caller can go away during the write, for example at the limit of a request.
#[tokio::test]
async fn a_sync_without_its_caller_keeps_the_lock_until_the_refs_are_written() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let cache = tempfile::tempdir()?;
    let writer = registry(&f.store, cache.path(), Duration::ZERO);
    let writer = writer.open(&f.id).await?;
    // `git update-ref` needs the object of the new ref.
    drop(writer.sync().await?);
    add_ref(&writer, &f.head).await?;
    let head_seq = writer.manifest().head_seq;

    let (start, release) = stop_write(&handle.before_ref_write);
    let reader = handle.clone();
    let caller = tokio::spawn(async move { reader.sync_refs().await.map(drop) });
    tokio::time::timeout(LIMIT, start).await??;
    caller.abort();
    let stopped = tokio::time::timeout(LIMIT, caller).await?;
    ensure!(
        stopped.is_err_and(|e| e.is_cancelled()),
        "the write blocked its caller"
    );
    ensure!(
        handle.sync_mutex.try_lock().is_err(),
        "the lock is free during the write"
    );

    drop(release);
    let _sync = tokio::time::timeout(LIMIT, handle.sync_mutex.lock()).await?;
    ensure!(has_ref(handle.local(), NEXT)?, "the write did not end");
    let seqs = (handle.applied_seq(), handle.manifest().head_seq);
    ensure!(seqs == (head_seq, head_seq), "old state: {seqs:?}");
    Ok(())
}

/// The refs phase and the pack phase can store the state at the same time.
#[tokio::test]
async fn two_writers_of_the_state_file_do_not_share_the_temporary_file() -> Result<()> {
    const CHANGED: u64 = 77;
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let (start, release) = stop_write(&handle.before_state_commit);
    let writer = handle.clone();
    let first = tokio::task::spawn_blocking(move || writer.save_state());
    tokio::time::timeout(LIMIT, start).await??;
    ensure!(
        handle.state_file.try_lock().is_none(),
        "the lock is free before the rename"
    );

    handle.state.lock().packs_revision = CHANGED;
    let writer = handle.clone();
    let second = tokio::task::spawn_blocking(move || writer.save_state());
    drop(release);
    tokio::time::timeout(LIMIT, first).await???;
    tokio::time::timeout(LIMIT, second).await???;
    let dir = handle.local.path();
    let stored = crate::state::load_state(dir).packs_revision;
    ensure!(stored == CHANGED, "an older state landed last: {stored}");
    ensure!(
        !dir.join("walgit-state.json.tmp").exists(),
        "the temporary file is still there"
    );
    Ok(())
}

#[tokio::test]
async fn an_open_without_its_caller_keeps_the_gate_until_the_refs_are_written() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let cache = tempfile::tempdir()?;
    let opener = registry(&f.store, cache.path(), Duration::ZERO);
    let (start, release) = stop_write(&opener.before_ref_write);
    let (first, id) = (opener.clone(), f.id.clone());
    let caller = tokio::spawn(async move { first.open(&id).await.map(drop) });
    tokio::time::timeout(LIMIT, start).await??;
    caller.abort();
    let stopped = tokio::time::timeout(LIMIT, caller).await?;
    ensure!(
        stopped.is_err_and(|e| e.is_cancelled()),
        "the write blocked its caller"
    );
    let gate = opener.opening.entry(f.id.clone()).or_default().clone();
    ensure!(
        gate.try_lock().is_err(),
        "the gate is open during the write"
    );

    drop(release);
    let handle = tokio::time::timeout(LIMIT, opener.open(&f.id)).await??;
    ensure!(has_ref(handle.local(), "refs/heads/main")?, "no refs");
    Ok(())
}

/// The directory of a deleted repository has no handle in the map while a reader holds it.
#[tokio::test]
async fn a_pass_keeps_the_directory_of_a_deleted_repository_for_its_reader() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let dir = handle.local.path().to_path_buf();
    let guard = handle.sync().await?;
    f.reader.delete(&f.id).await?;
    let old = std::time::SystemTime::now() - Duration::from_hours(1);
    for path in [dir.join("objects/pack"), crate::state::state_path(&dir)] {
        std::fs::File::open(path)?.set_modified(old)?;
    }
    let report = tokio::time::timeout(LIMIT, f.reader.evict_idle())
        .await
        .context("the pass does not end")??;
    ensure!(
        report.removed_directories == 0 && dir.exists(),
        "the pass took the directory under a reader: {report:?}"
    );
    drop(guard);
    let removed = async {
        while dir.exists() || !f.reader.retired.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(LIMIT, removed)
        .await
        .context("the directory stays after its reader")
}

/// A request can take a second read lock under the guard of its sync. A delete between the
/// two must not queue as a writer, because the request and the writer then wait forever.
#[tokio::test]
async fn a_delete_does_not_block_the_second_read_lock_of_a_reader() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let dir = handle.local.path().to_path_buf();
    let guard = handle.sync().await?;
    f.reader.delete(&f.id).await?;
    // The task of the delete looks for the last reader now.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let refs = tokio::time::timeout(STEP_LIMIT, handle.refs_and_manifest()).await;
    let pin = tokio::time::timeout(STEP_LIMIT, handle.pin_local_objects()).await;
    ensure!(
        refs.is_ok() && pin.is_ok(),
        "a second read lock waits: refs {}, pin {}",
        refs.is_err(),
        pin.is_err()
    );
    refs??;
    ensure!(dir.exists(), "the directory went under its reader");
    drop((guard, pin));
    let removed = async {
        while dir.exists() || !f.reader.retired.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(LIMIT, removed)
        .await
        .context("the directory stays after its last reader")
}

/// A stop can leave the directory of a deleted repository.
#[tokio::test]
async fn a_pass_removes_the_directory_of_an_old_storage_id() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let old = f.reader.open(&f.id).await?.local.path().to_path_buf();
    let cache = tempfile::tempdir()?;
    let other = registry(&f.store, cache.path(), Duration::ZERO);
    other.delete(&f.id).await?;
    other.create(&f.id, ObjectFormat::Sha1).await?;
    let restarted = registry(&f.store, f.cache.path(), Duration::ZERO);
    let next = restarted.open(&f.id).await?.local.path().to_path_buf();
    ensure!(next != old && old.exists(), "setup: {}", next.display());
    let time = std::time::SystemTime::now() - Duration::from_hours(1);
    for path in [old.join("objects/pack"), crate::state::state_path(&old)] {
        std::fs::File::open(path)?.set_modified(time)?;
    }
    let report = tokio::time::timeout(LIMIT, restarted.evict_idle())
        .await
        .context("the pass does not end")??;
    ensure!(!old.exists(), "the old directory stays: {report:?}");
    ensure!(next.exists(), "the pass took the open directory");
    Ok(())
}

/// A handle can end while the store still has its repository, for example after a wrong
/// answer. An `open` then finds the directory that waits for its last reader.
#[tokio::test]
async fn an_open_does_not_use_a_directory_that_waits_for_its_last_reader() -> Result<()> {
    let f = Fixture::new(Duration::ZERO).await?;
    let handle = f.reader.open(&f.id).await?;
    let dir = handle.local.path().to_path_buf();
    let mut objects = Vec::new();
    for key in walgit_store::fault::snapshot_keys(&f.store, "")
        .await?
        .into_keys()
    {
        let (_, body) = f.store.get_bytes(&key).await?.context("no object")?;
        objects.push((key, body));
    }
    let guard = handle.sync().await?;
    f.reader.delete(&f.id).await?;
    // The same storage ID is live again.
    for (key, body) in objects {
        f.store.put_bytes(&key, body, PutMode::Overwrite).await?;
    }

    let opened = tokio::time::timeout(LIMIT, f.reader.open(&f.id)).await?;
    let opened = opened.map(|h| h.local.path().to_path_buf());
    ensure!(
        matches!(opened, Err(WalError::Replaced)),
        "an open under the last reader gives {opened:?}"
    );
    ensure!(dir.exists(), "the directory went under its reader");

    drop(guard);
    let removed = async {
        while !f.reader.retired.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(LIMIT, removed).await?;
    let next = tokio::time::timeout(LIMIT, f.reader.open(&f.id)).await??;
    ensure!(!Arc::ptr_eq(&next, &handle), "the old handle is back");
    ensure!(has_ref(next.local(), "refs/heads/main")?, "no refs");
    Ok(())
}
