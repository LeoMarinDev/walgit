// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! The stored request for a base rebuild: the manifest has it, any unit serves it, and it ends.

mod harness;

use harness::{Server, git, git_in};
use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime};
use walgit_git::RepoId;
use walgit_proto::v1::{Lease, Manifest};
use walgit_server::AppState;
use walgit_server::maintain::{Unit, next_unit, run_pass};
use walgit_server::ops::{self, CompactOutcome, CompactRequest, StartError, compact_repo};
use walgit_server::pack_lifecycle::{Work, plan};
use walgit_store::fault::{FaultPlan, FaultStore};
use walgit_store::{ObjectStoreExt, PutMode};
use walgit_wal::tasks::TaskState;
use walgit_wal::{BaseRequestState, MAX_LOST_ATTEMPTS, RepoHandle, base_request_state};

const BOUND: Duration = Duration::from_mins(1);

fn maintainer(c: &mut walgit_config::Config) {
    use walgit_config::Role;
    c.server.roles = vec![Role::Serve, Role::Maintain, Role::Compact];
    c.maintenance.disk = walgit_config::MaintainerDisk::Ssd;
    c.maintenance.checkpoints = false;
    c.maintenance.fsck_interval = Duration::ZERO;
    c.maintenance.interval = Duration::from_millis(20);
    c.cache.mode = walgit_config::CacheMode::Disk;
    c.packs.fold_when_fresh_packs_reach = 2;
    c.packs.frozen_coverage_target = 0.0;
}

struct Fixture {
    server: Server,
    handle: Arc<RepoHandle>,
    src: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with(maintainer).await
    }

    async fn with(tweak: impl FnOnce(&mut walgit_config::Config)) -> Self {
        let server = Server::start_with_tweak(tweak).await.unwrap();
        server.put_repo("o", "r").await.unwrap();
        let src = tempfile::tempdir().unwrap();
        git_in(src.path(), &["init", "-q", "-b", "main"]).unwrap();
        git_in(src.path(), &["config", "user.email", "t@t"]).unwrap();
        git_in(src.path(), &["config", "user.name", "Tester"]).unwrap();
        let handle = open(&server).await;
        Self {
            server,
            handle,
            src,
        }
    }

    /// One push gives one fresh pack without a class.
    fn push(&self, name: &str) {
        let dir = self.src.path();
        std::fs::write(dir.join(name), format!("{name}\n")).unwrap();
        git_in(dir, &["add", "."]).unwrap();
        git_in(dir, &["commit", "-q", "-m", name]).unwrap();
        git(
            &["push", "-q", &self.server.repo_url("o", "r"), "main"],
            dir,
        )
        .unwrap();
    }

    /// Two classified fresh packs, so that the next normal unit is a fold.
    async fn with_due_fold() -> Self {
        let f = Self::new().await;
        f.push("one");
        f.push("two");
        unit(&f.handle).await.unwrap();
        assert!(matches!(due(&f.handle).await, Some(Work::Fold(_))));
        f
    }
}

async fn open(server: &Server) -> Arc<RepoHandle> {
    let id = RepoId::new("o", "r").unwrap();
    server.state.registry.open(&id).await.unwrap()
}

async fn unit(handle: &RepoHandle) -> anyhow::Result<CompactOutcome> {
    let unit = compact_repo(handle, CompactRequest::default(), &|_| {});
    tokio::time::timeout(BOUND, unit).await.expect("unit")
}

async fn manifest(handle: &RepoHandle) -> Arc<Manifest> {
    drop(handle.sync_refs().await.unwrap());
    handle.manifest()
}

async fn due(handle: &RepoHandle) -> Option<Work> {
    let manifest = manifest(handle).await;
    let cfg = handle.validated_effective_config().unwrap();
    plan(&manifest, &cfg, SystemTime::now())
}

async fn state(handle: &RepoHandle, request: u64) -> BaseRequestState {
    let manifest = manifest(handle).await;
    base_request_state(&manifest, request)
}

/// The lost attempts in sequence of the stored request.
async fn lost(handle: &RepoHandle) -> u32 {
    manifest(handle).await.base_rebuild.as_ref().unwrap().lost
}

fn is_whole_cut(outcome: &CompactOutcome) -> bool {
    matches!(outcome, CompactOutcome::Published { rebuild_base, .. } if *rebuild_base)
}

/// Give the lease of the compaction to a different holder.
async fn replace_lease(handle: &RepoHandle, expires_at: SystemTime) {
    let lease = Lease {
        holder: "other".into(),
        expires_at: Some(walgit_proto::time::from_system(expires_at)),
        ..Lease::default()
    };
    let key = walgit_proto::keys::lease_key("compact");
    let body = lease.encode_to_vec();
    let put = handle.store().put_bytes(&key, body, PutMode::Overwrite);
    put.await.unwrap();
}

/// A unit that stops at the first log line with `line`, which comes after its capture.
struct Stopped {
    go: mpsc::Sender<()>,
    unit: tokio::task::JoinHandle<anyhow::Result<CompactOutcome>>,
}

impl Stopped {
    async fn at(handle: &Arc<RepoHandle>, line: &'static str) -> Self {
        let (go, wait) = mpsc::channel::<()>();
        let (reached, is_reached) = tokio::sync::oneshot::channel();
        let gate = parking_lot::Mutex::new(Some((reached, wait)));
        let handle = handle.clone();
        let unit = tokio::spawn(async move {
            let log = move |text: String| {
                if text.contains(line)
                    && let Some((reached, wait)) = gate.lock().take()
                {
                    reached.send(()).unwrap();
                    // An error is a dropped sender: the test failed, so the unit goes on.
                    let _ = tokio::task::block_in_place(|| wait.recv());
                }
            };
            compact_repo(&handle, CompactRequest::default(), &log).await
        });
        let reached = tokio::time::timeout(BOUND, is_reached).await;
        reached.expect("the unit reaches the line").unwrap();
        Self { go, unit }
    }

    /// End the unit as a killed process does: its lease stays and expires.
    async fn die(self, f: &Fixture) {
        // Before the abort: the guard then finds a different lease and does not release it.
        replace_lease(&f.handle, SystemTime::now() - Duration::from_hours(1)).await;
        self.unit.abort();
        drop(self.go);
        assert!(self.unit.await.unwrap_err().is_cancelled());
        // A blocking worker of the unit can still run here. In a killed process it cannot.
        let attempts = f
            .server
            .state
            .cfg
            .cache
            .dir
            .join("_pack-lifecycle/attempts");
        for attempt in std::fs::read_dir(attempts).into_iter().flatten() {
            let Ok(lock) = std::fs::File::open(attempt.unwrap().path().join(".lock")) else {
                continue;
            };
            tokio::task::spawn_blocking(move || wait_for_worker(&lock))
                .await
                .unwrap()
                .unwrap();
        }
    }

    async fn finish(self) -> CompactOutcome {
        self.go.send(()).unwrap();
        let done = tokio::time::timeout(BOUND, self.unit).await;
        done.expect("unit").unwrap().unwrap()
    }

    async fn fail(self) -> String {
        self.go.send(()).unwrap();
        let done = tokio::time::timeout(BOUND, self.unit).await;
        format!("{:#}", done.expect("unit").unwrap().unwrap_err())
    }
}

/// Wait for the worker that holds the scratch. The explicit unlock also frees the lock for a
/// copy of the descriptor that a child of another test has until its `exec`.
fn wait_for_worker(lock: &std::fs::File) -> std::io::Result<()> {
    lock.lock()?;
    lock.unlock()
}

#[test]
fn the_wait_for_a_worker_frees_the_lock_for_a_forked_copy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(".lock");
    let lock = std::fs::File::create(&path).unwrap();
    // As in a forked child, the copy has the same open file description.
    let copy = lock.try_clone().unwrap();
    wait_for_worker(&lock).unwrap();
    drop(lock);
    let next = std::fs::File::open(&path).unwrap();
    next.try_lock().expect("the copy does not keep the lock");
    drop(copy);
}

/// Other due units can go before the request, but it does not end without its rebuild.
async fn serve(handle: &RepoHandle, request: u64) {
    for _ in 0..3 {
        unit(handle).await.unwrap();
        if state(handle, request).await == BaseRequestState::Served {
            return;
        }
    }
    panic!("no unit serves the request");
}

/// A different host with its own link to the store. Its cache directory must outlive it.
async fn behind_link(f: &Fixture) -> (Arc<FaultStore>, Arc<AppState>, tempfile::TempDir) {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*f.server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    let link = FaultStore::new(f.server.store.clone(), "client", 1);
    let state = AppState::new(Arc::new(cfg), link.clone()).await.unwrap();
    (link, state, cache)
}

fn base_params() -> HashMap<String, String> {
    HashMap::from([("base".to_string(), "1".to_string())])
}

/// The observer of a `base=1` request, and whether this call started it.
async fn observe(server: &Server) -> (Arc<TaskState>, bool) {
    let id = RepoId::new("o", "r").unwrap();
    match ops::start(server.state.clone(), id, "compact", base_params()).await {
        Ok(task) => (task, true),
        Err(StartError::AlreadyRunning(task)) => (task, false),
        Err(StartError::UnknownOp) => panic!("unknown op"),
        Err(StartError::Refused(why) | StartError::Failed(why)) => panic!("no request: {why}"),
    }
}

async fn result(task: &TaskState) -> Result<String, (u16, String)> {
    assert!(task.wait_done(BOUND).await, "the observer ends");
    task.outcome().unwrap().map(|outcome| outcome.task.summary)
}

/// The order of the user: a request that arrives during a normal unit is not lost, and its
/// client gets the result of its own rebuild.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_during_a_normal_unit_gets_its_own_rebuild() {
    let f = Fixture::with_due_fold().await;
    let fold = Stopped::at(&f.handle, "packing family").await;

    let url = format!("{}/o/r/api/ops/compact?base=1", f.server.base_url);
    let answer = reqwest::Client::new().post(url).send().await.unwrap();
    assert_eq!(answer.status(), 200);
    let request = manifest(&f.handle).await.base_rebuild.clone().unwrap();
    assert_eq!(
        state(&f.handle, request.requested).await,
        BaseRequestState::Open
    );

    assert!(!is_whole_cut(&fold.finish().await));
    let stream = tokio::time::timeout(BOUND, answer.text()).await;
    let stream = stream.expect("the stream ends").unwrap();
    assert!(!stream.contains("event: error"), "{stream}");
    let served = format!("base rebuild request {} is served", request.requested);
    assert!(stream.contains(&served), "{stream}");

    let m = manifest(&f.handle).await;
    assert_eq!(
        base_request_state(&m, request.requested),
        BaseRequestState::Served
    );
    assert!(
        m.packs
            .iter()
            .all(|p| p.tier == 2 && p.derived_from.is_empty())
    );
}

/// The capture of a running whole cut does not have the later push, so its seal must not serve
/// the later request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_during_a_whole_cut_stays_open_after_its_seal() {
    let f = Fixture::with_due_fold().await;
    let first = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    f.push("three");
    let second = f.handle.request_base_rebuild().await.unwrap();
    assert!(second > first);

    assert!(is_whole_cut(&cut.finish().await));
    assert_eq!(state(&f.handle, first).await, BaseRequestState::Served);
    assert_eq!(state(&f.handle, second).await, BaseRequestState::Open);
    assert!(is_whole_cut(&unit(&f.handle).await.unwrap()));
    assert_eq!(state(&f.handle, second).await, BaseRequestState::Served);
}

/// Equal requests share one number and one observer. A push between two requests gives a second
/// number, and one rebuild serves both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_requests_join_and_one_rebuild_serves_all_open_requests() {
    let f = Fixture::with_due_fold().await;
    let fold = Stopped::at(&f.handle, "packing family").await;
    let (first, started) = observe(&f.server).await;
    assert!(started);
    let revision = manifest(&f.handle).await.revision;
    let (same, started) = observe(&f.server).await;
    assert!(!started);
    assert_eq!(first.id(), same.id());
    assert_eq!(
        manifest(&f.handle).await.revision,
        revision,
        "no second write"
    );
    f.push("three");
    let (second, started) = observe(&f.server).await;
    assert!(started, "the newer request has its own observer");

    fold.finish().await;
    for task in [first, second] {
        result(&task).await.unwrap();
    }
    let cuts = f.server.state.registry.tasks().recent("o/r");
    let cuts = cuts.iter().filter(|r| r.summary.contains("whole-cut"));
    assert_eq!(cuts.count(), 1);
}

/// The client and the first process go away. A different host serves the request from its
/// normal maintenance pass, and an observer on a host without space only waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_survives_its_process_and_a_different_host_serves_it() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "capturing").await;

    let small = |c: &mut walgit_config::Config| {
        maintainer(c);
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = bytesize::ByteSize::b(1);
    };
    let small = f.server.start_sibling_with(small).await.unwrap();
    let (observer, _) = observe(&small).await;
    let other = f.server.start_sibling_with(maintainer).await.unwrap();
    // The holder lives: the pass of the other host ends at once and changes nothing.
    let pass = tokio::time::timeout(BOUND, run_pass(&other.state)).await;
    pass.expect("a held lease does not block the pass").unwrap();
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);

    cut.die(&f).await;
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    // The dead attempt gave no result, so the due fold goes first.
    for _ in 0..2 {
        assert!(!observer.wait_done(Duration::ZERO).await);
        run_pass(&other.state).await.unwrap();
    }
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Served);
    let summary = result(&observer).await.unwrap();
    assert!(summary.contains("is served"), "{summary}");
}

/// A rebuild that kills its process each time ends after a fixed number of attempts, and one
/// other due unit runs after each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_always_kills_its_process_ends_and_starves_no_unit() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    for attempt in 1..=MAX_LOST_ATTEMPTS {
        assert!(matches!(due(&f.handle).await, Some(Work::Resegment)));
        let cut = Stopped::at(&f.handle, "capturing").await;
        cut.die(&f).await;
        if attempt < MAX_LOST_ATTEMPTS {
            f.push(&format!("push-{attempt}"));
            let other = due(&f.handle).await;
            assert!(!matches!(other, None | Some(Work::Resegment)), "{other:?}");
            assert!(!is_whole_cut(&unit(&f.handle).await.unwrap()));
            assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
        }
    }
    assert!(!is_whole_cut(&unit(&f.handle).await.unwrap()));
    let BaseRequestState::Failed(why) = state(&f.handle, request).await else {
        panic!("the request did not end");
    };
    assert!(why.contains("its process ended"), "{why}");
    assert!(!matches!(due(&f.handle).await, Some(Work::Resegment)));

    let (again, started) = observe(&f.server).await;
    assert!(started);
    result(&again).await.unwrap();
}

/// An attempt with progress goes on before the due fold: the fold would retire its inputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_with_progress_goes_on_before_other_units() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    cut.die(&f).await;
    assert!(is_whole_cut(&unit(&f.handle).await.unwrap()));
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Served);
}

/// The packs and the refs are equal, but the scratch has a capture from before the new request.
/// Its seal would not serve the new request, so a second whole cut would follow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newer_request_does_not_resume_the_scratch_of_an_older_one() {
    let f = Fixture::with_due_fold().await;
    let first = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    cut.die(&f).await;
    f.handle.end_base_request(first, "cancelled").await.unwrap();
    let second = f.handle.request_base_rebuild().await.unwrap();
    assert!(second > first);
    assert!(is_whole_cut(&unit(&f.handle).await.unwrap()));
    assert_eq!(state(&f.handle, second).await, BaseRequestState::Served);
}

/// An error that the next attempt gives again ends the request with its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permanent_error_ends_the_request_and_frees_the_other_units() {
    let f = Fixture::with_due_fold().await;
    let m = manifest(&f.handle).await;
    let bytes: u64 = m.packs.iter().map(|p| p.pack_size + p.idx_size).sum();
    let tight = |c: &mut walgit_config::Config| {
        maintainer(c);
        c.cache.mode = walgit_config::CacheMode::Budget;
        c.cache.max_bytes = bytesize::ByteSize::b(bytes * 2);
    };
    let tight = f.server.start_sibling_with(tight).await.unwrap();
    let (observer, _) = observe(&tight).await;
    let (status, why) = result(&observer).await.unwrap_err();
    assert_eq!(status, 500);
    assert!(why.contains("isolated input/output headroom"), "{why}");
    assert!(matches!(due(&f.handle).await, Some(Work::Fold(_))));

    let (again, _) = observe(&f.server).await;
    result(&again).await.unwrap();
}

/// A store error can go away, so only a sequence of them ends the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_attempts_end_the_request_only_in_sequence_without_progress() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    for _ in 1..MAX_LOST_ATTEMPTS {
        f.handle
            .lose_base_attempt(request, "refused")
            .await
            .unwrap();
    }
    let number = f
        .handle
        .start_base_attempt(request, 1, false)
        .await
        .unwrap();
    assert_eq!(number, request);
    assert_eq!(lost(&f.handle).await, 0);
    for lost in 1..=MAX_LOST_ATTEMPTS {
        assert_eq!(
            state(&f.handle, request).await,
            BaseRequestState::Open,
            "{lost}"
        );
        // The same progress again is no progress.
        f.handle
            .start_base_attempt(request, 1, false)
            .await
            .unwrap();
        f.handle
            .lose_base_attempt(request, "refused")
            .await
            .unwrap();
    }
    let BaseRequestState::Failed(why) = state(&f.handle, request).await else {
        panic!("the request did not end");
    };
    assert!(why.ends_with("refused"), "{why}");
}

/// The exit code of Git does not tell why it failed, so one failure does not end the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_child_process_is_one_lost_attempt() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cache = f.server.state.cfg.cache.dir.clone();
    let log = |line: String| {
        if line.contains("packing family") {
            harness::break_scratch(&cache);
        }
    };
    let error = compact_repo(&f.handle, CompactRequest::default(), &log).await;
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("pack-objects"), "{error}");
    // The options of each `git` would hide the subcommand in a cut text.
    assert!(!error.contains("core.hooksPath"), "{error}");
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    assert_eq!(lost(&f.handle).await, 1);

    // The capture of the attempt was complete, which is progress, so the request keeps its turn.
    assert!(is_whole_cut(&unit(&f.handle).await.unwrap()));
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Served);
}

/// The next holder of the lease counts the attempt, so the earlier one must not count it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_without_its_lease_records_no_result() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    replace_lease(&f.handle, SystemTime::now() + Duration::from_hours(1)).await;
    harness::break_scratch(&f.server.state.cfg.cache.dir);
    let error = cut.fail().await;
    assert!(error.contains("pack-objects"), "{error}");
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    assert_eq!(lost(&f.handle).await, 0);
}

/// After an attempt without a result, an audit goes before the request and uses the turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_low_priority_unit_gets_the_turn_after_a_lost_attempt() {
    let f = Fixture::with(|c| {
        maintainer(c);
        c.maintenance.fsck_interval = Duration::from_hours(1);
    })
    .await;
    f.push("one");
    unit(&f.handle).await.unwrap();
    let id = RepoId::new("o", "r").unwrap();
    let request = f.handle.request_base_rebuild().await.unwrap();
    assert_eq!(
        next_unit(&f.server.state, &id).await.unwrap(),
        Unit::Compact
    );
    let cut = Stopped::at(&f.handle, "capturing").await;
    cut.die(&f).await;
    let next = next_unit(&f.server.state, &id).await.unwrap();
    assert!(matches!(next, Unit::Fsck(_)), "{next:?}");
    run_pass(&f.server.state).await.unwrap();
    let record = manifest(&f.handle).await.base_rebuild.clone().unwrap();
    assert!(!record.yields, "the audit used the turn");
    run_pass(&f.server.state).await.unwrap();
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Served);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_operator_can_cancel_an_open_request() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let id = RepoId::new("o", "r").unwrap();
    let cancel = ops::start(f.server.state.clone(), id, "cancel-base", HashMap::new()).await;
    let Ok(cancel) = cancel else {
        panic!("the operation starts");
    };
    result(&cancel).await.unwrap();
    let ended = BaseRequestState::Failed("cancelled".into());
    assert_eq!(state(&f.handle, request).await, ended);
    assert!(matches!(due(&f.handle).await, Some(Work::Fold(_))));
}

/// The server does not accept a request that no unit can serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_without_a_possible_unit_gets_409_and_no_write() {
    let empty = Fixture::new().await;
    let disabled = Fixture::with(|c| {
        maintainer(c);
        c.packs.enabled = false;
    })
    .await;
    disabled.push("one");
    for f in [empty, disabled] {
        let url = format!("{}/o/r/api/ops/compact?base=1", f.server.base_url);
        let answer = reqwest::Client::new().post(url).send().await.unwrap();
        assert_eq!(answer.status(), 409);
        assert!(manifest(&f.handle).await.base_rebuild.is_none());
    }
}

/// The answer of the store can be lost after the write. That is no refusal, and a repeat joins the
/// stored request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_error_gets_500_and_a_repeat_joins_the_stored_request() {
    let f = Fixture::with_due_fold().await;
    let (link, state, _cache) = behind_link(&f).await;
    let id = RepoId::new("o", "r").unwrap();
    let fail = |before, after| {
        let plan = FaultPlan {
            p_err_before: before,
            p_err_after: after,
            ..FaultPlan::default()
        };
        link.set(plan.with_only(&["manifest"]));
    };

    // The first error is in the open of the repository, and the second one is in the accept.
    for _ in 0..2 {
        fail(1.0, 0.0);
        let started = ops::start(state.clone(), id.clone(), "compact", base_params()).await;
        assert!(matches!(started, Err(StartError::Failed(_))));
        link.heal();
        state.registry.open(&id).await.unwrap();
    }
    assert!(manifest(&f.handle).await.base_rebuild.is_none());

    fail(0.0, 1.0);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = walgit_server::router(state);
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    let url = format!("{base}/o/r/api/ops/compact?base=1");
    let answer = reqwest::Client::new().post(url).send().await.unwrap();
    assert_eq!(answer.status(), 500);
    let text = answer.text().await.unwrap();
    assert!(text.contains("the request can be stored"), "{text}");
    assert!(text.contains("safe to send it again"), "{text}");

    let stored = manifest(&f.handle).await.base_rebuild.clone().unwrap();
    link.heal();
    let repeated = f.handle.request_base_rebuild().await.unwrap();
    assert_eq!(repeated, stored.requested);
}

/// Without a request, no push and no unit writes the record. An older binary drops it, and the
/// client of the request then ends too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_record_exists_only_for_a_request_and_its_loss_ends_the_client() {
    let f = Fixture::with_due_fold().await;
    unit(&f.handle).await.unwrap();
    let m = manifest(&f.handle).await;
    assert!(m.base_rebuild.is_none());
    let state = base_request_state(&m, m.revision);
    assert!(matches!(state, BaseRequestState::Failed(_)), "{state:?}");
}

/// Each push and each fetch reads the manifest, so a stored error has a limit. Its start names
/// the command, and Git writes the cause last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_error_has_a_limit_and_keeps_its_start_and_its_end() {
    const LIMIT: usize = 2048;
    let f = Fixture::with_due_fold().await;
    let h = &f.handle;
    let exact = "x".repeat(LIMIT);
    let request = h.request_base_rebuild().await.unwrap();
    h.end_base_request(request, &exact).await.unwrap();
    assert_eq!(state(h, request).await, BaseRequestState::Failed(exact));

    // The offsets move the two cuts through each byte of a character.
    for offset in 0..4 {
        let (before, long) = ("x".repeat(offset), "\u{1f980}".repeat(16 * 1024));
        let text = format!("{before}start{long}{before}cause");
        let ended = h.request_base_rebuild().await.unwrap();
        h.end_base_request(ended, &text).await.unwrap();
        let ended = state(h, ended).await;
        let lost = h.request_base_rebuild().await.unwrap();
        for _ in 0..MAX_LOST_ATTEMPTS {
            h.lose_base_attempt(lost, &text).await.unwrap();
        }
        for end in [ended, state(h, lost).await] {
            let BaseRequestState::Failed(why) = end else {
                panic!("the request did not end");
            };
            assert!((LIMIT - 8..=LIMIT).contains(&why.len()), "{}", why.len());
            assert!(why.contains("start"), "{why}");
            assert!(why.ends_with("cause"), "{why}");
        }
    }
}

/// A freeze also writes tier 2, but it rewrites one pack, so it serves no request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_freeze_does_not_serve_the_request() {
    let f = Fixture::with(|c| {
        maintainer(c);
        c.packfile_uri.uri_min_bytes = bytesize::ByteSize::b(1);
        c.packs.freeze_when_settled = Duration::from_millis(1);
    })
    .await;
    f.push("one");
    f.push("two");
    for _ in 0..2 {
        unit(&f.handle).await.unwrap();
    }
    let request = f.handle.request_base_rebuild().await.unwrap();
    // The dead attempt gives the turn to the freeze.
    let cut = Stopped::at(&f.handle, "capturing").await;
    cut.die(&f).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let work = due(&f.handle).await;
    assert!(matches!(work, Some(Work::Freeze(_))), "{work:?}");
    let frozen = unit(&f.handle).await.unwrap();
    assert!(
        matches!(frozen, CompactOutcome::Published { tier: 2, .. }),
        "{frozen:?}"
    );
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    serve(&f.handle, request).await;
}

/// The client library of the store can repeat a write that landed. The repeat gets a 412, and
/// that must not count the same attempt again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_landed_write_with_a_412_counts_one_lost_attempt() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let (link, linked, _cache) = behind_link(&f).await;
    let id = RepoId::new("o", "r").unwrap();
    let client = linked.registry.open(&id).await.unwrap();
    let plan = FaultPlan {
        p_cas_fail_after: 1.0,
        ..FaultPlan::default()
    };
    link.set(plan.with_only(&["manifest"]));
    client.lose_base_attempt(request, "refused").await.unwrap();
    link.heal();
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    assert_eq!(lost(&f.handle).await, 1);
}

/// The worker of an attempt without a lease can still hold the scratch. The unit that finds it
/// busy did not start an attempt, so it must not count one or end the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_scratch_is_no_attempt() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    replace_lease(&f.handle, SystemTime::now() - Duration::from_hours(1)).await;
    let error = format!("{:#}", unit(&f.handle).await.unwrap_err());
    assert!(error.contains("maintenance attempt is busy"), "{error}");
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    assert_eq!(lost(&f.handle).await, 0);

    cut.die(&f).await;
    serve(&f.handle, request).await;
}

/// The outputs of the attempt have the old policy. A new capture has the current one, so the
/// request stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_packing_policy_stops_the_attempt_and_not_the_request() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let cut = Stopped::at(&f.handle, "packing family").await;
    let packs = manifest(&f.handle).await.packs.clone();
    let settings = "[refs.packfiles.code]\ninclude = [\"refs/heads/*\"]\n";
    f.handle
        .publish_settings(settings, "operator", "new policy")
        .await
        .unwrap();
    let error = cut.fail().await;
    assert!(error.contains("packing policy changed"), "{error}");
    assert_eq!(manifest(&f.handle).await.packs, packs, "no output is live");
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Open);
    assert_eq!(lost(&f.handle).await, 0);
    serve(&f.handle, request).await;
}

/// The overview shows the count, so a served request must not keep the attempts before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_served_request_has_no_lost_attempts() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    f.handle
        .lose_base_attempt(request, "refused")
        .await
        .unwrap();
    assert_eq!(lost(&f.handle).await, 1);
    assert!(is_whole_cut(&unit(&f.handle).await.unwrap()));
    assert_eq!(state(&f.handle, request).await, BaseRequestState::Served);
    assert_eq!(lost(&f.handle).await, 0);
}

/// The cancel lands after the unit read the request and before the unit records its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unit_for_a_cancelled_request_publishes_nothing() {
    let f = Fixture::with_due_fold().await;
    let request = f.handle.request_base_rebuild().await.unwrap();
    let (link, linked, _cache) = behind_link(&f).await;
    let id = RepoId::new("o", "r").unwrap();
    let client = linked.registry.open(&id).await.unwrap();
    let start = link.gate_next("put", "manifest");
    let cancel = async {
        let entered = tokio::time::timeout(BOUND, start.entered()).await;
        entered.expect("the unit records its start");
        f.handle
            .end_base_request(request, "cancelled")
            .await
            .unwrap();
        let cancelled = manifest(&f.handle).await;
        start.release();
        cancelled
    };
    let (outcome, cancelled) = tokio::join!(unit(&client), cancel);
    let outcome = outcome.unwrap();
    assert!(
        matches!(outcome, CompactOutcome::NotTriggered { .. }),
        "{outcome:?}"
    );
    assert_eq!(manifest(&f.handle).await, cancelled);
}
