//! Marks for unused contents: the request, and its work beside pushes and fetches.

// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

mod harness;

use std::collections::BTreeSet;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use harness::Server;
use serde_json::{Value, json};
use walgit_config::Config;
use walgit_git::RepoId;
use walgit_proto::keys;
use walgit_server::{AppState, ops};
use walgit_store::ObjectStoreExt;
use walgit_store::fault::FaultStore;
use walgit_wal::RepoHandle;

const MAIN: &str = "refs/heads/main";
const SIDE: &str = "refs/heads/side";

/// Every await is bounded so a hang names the step instead of stalling CI.
async fn step<T>(name: &str, work: impl Future<Output = T>) -> T {
    let limited = tokio::time::timeout(Duration::from_mins(2), work).await;
    assert!(limited.is_ok(), "step timed out: {name}");
    limited.unwrap()
}

/// Runs `git` with a fixed identity and fixed dates, so each run gives equal IDs.
fn try_git(dir: &Path, args: &[&str], input: &str) -> Output {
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
    child.wait_with_output().unwrap()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = try_git(dir, args, "");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "git {args:?}: {stderr}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// Three commits on `main`: `a.txt` changes in each one, `old.txt` is only in the first,
/// and `x.txt` never changes. `s1` is a commit on `c1` with the file `side.txt`.
struct Source {
    dir: tempfile::TempDir,
    c1: String,
    c2: String,
    c3: String,
    s1: String,
    a1: String,
    a2: String,
    a3: String,
    old1: String,
    x1: String,
    side1: String,
}

/// A commit on `parent` that writes `files`. No ref gets it.
fn commit_on(dir: &Path, parent: &str, files: &[(&str, &str)]) -> String {
    git(dir, &["checkout", "-q", "--detach", parent]);
    for (name, text) in files {
        std::fs::write(dir.join(name), format!("{text}\n")).unwrap();
    }
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", files[0].1]);
    git(dir, &["rev-parse", "HEAD"])
}

fn blob(dir: &Path, commit: &str, path: &str) -> String {
    git(dir, &["rev-parse", &format!("{commit}:{path}")])
}

fn source() -> Source {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path();
    git(work, &["init", "-q", "-b", "main"]);
    for (name, text) in [("a.txt", "a1"), ("old.txt", "old1"), ("x.txt", "x1")] {
        std::fs::write(work.join(name), format!("{text}\n")).unwrap();
    }
    git(work, &["add", "-A"]);
    git(work, &["commit", "-q", "-m", "c1"]);
    let c1 = git(work, &["rev-parse", "HEAD"]);
    git(work, &["rm", "-q", "old.txt"]);
    std::fs::write(work.join("a.txt"), "a2\n").unwrap();
    git(work, &["add", "-A"]);
    git(work, &["commit", "-q", "-m", "c2"]);
    let c2 = git(work, &["rev-parse", "HEAD"]);
    let c3 = commit_on(work, &c2, &[("a.txt", "a3")]);
    let s1 = commit_on(work, &c1, &[("side.txt", "side1")]);
    let id = |commit: &str, path: &str| blob(work, commit, path);
    Source {
        a1: id(&c1, "a.txt"),
        a2: id(&c2, "a.txt"),
        a3: id(&c3, "a.txt"),
        old1: id(&c1, "old.txt"),
        x1: id(&c1, "x.txt"),
        side1: id(&s1, "side.txt"),
        c1,
        c2,
        c3,
        s1,
        dir,
    }
}

fn tweak(c: &mut Config) {
    c.cache.mode = walgit_config::CacheMode::Disk;
    c.packs.frozen_coverage_target = 0.0;
    c.git.allow_any_sha1_in_want = true;
    c.content_fetch.private_hosts = vec!["127.0.0.1".into(), "localhost".into()];
}

/// A server with the empty repository `o/r`, and the remote `o/up` with all commits.
struct Front {
    server: Server,
    handle: Arc<RepoHandle>,
    remote: String,
}

async fn front(src: &Source) -> Front {
    let server = step("start", Server::start_with_tweak(tweak))
        .await
        .unwrap();
    for name in ["r", "up"] {
        step("put repo", server.put_repo("o", name)).await.unwrap();
    }
    let remote = server.repo_url("o", "up");
    for (commit, name) in [(&src.c3, MAIN), (&src.s1, SIDE)] {
        push(src, &remote, &[&format!("{commit}:{name}")])
            .await
            .unwrap();
    }
    let handle = open(&server.state).await;
    Front {
        server,
        handle,
        remote,
    }
}

async fn open(state: &Arc<AppState>) -> Arc<RepoHandle> {
    let id = RepoId::new("o", "r").unwrap();
    let handle = step("open", state.registry.open(&id)).await.unwrap();
    drop(step("sync", handle.sync()).await.unwrap());
    handle
}

/// A force push of `specs`, or the text of `git`.
async fn push(src: &Source, url: &str, specs: &[&str]) -> Result<(), String> {
    let dir = src.dir.path().to_owned();
    let mut args = vec!["push".to_owned(), "-q".into(), "-f".into(), url.to_owned()];
    args.extend(specs.iter().map(ToString::to_string));
    let run = tokio::task::spawn_blocking(move || {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        try_git(&dir, &args, "")
    });
    let out = step("push", run).await.unwrap();
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    if out.status.success() {
        Ok(())
    } else {
        Err(text)
    }
}

/// The value of the task, or the status and the text of the error.
async fn post(base: &str, route: &str, body: &Value) -> Result<Value, (u64, String)> {
    let url = format!("{base}/o/r/api/{route}");
    let sent = reqwest::Client::new()
        .post(url)
        .body(body.to_string())
        .send();
    let answer = step("send", sent).await.unwrap();
    let status = answer.status();
    let text = step("read", answer.text()).await.unwrap();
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

impl Front {
    async fn sync(&self) {
        drop(step("sync", self.handle.sync()).await.unwrap());
    }

    fn url(&self) -> String {
        self.server.repo_url("o", "r")
    }

    /// Fetches `name` at `sha` with the contents from `from`.
    async fn fetch(&self, name: &str, sha: &str, old: &str, from: &str) -> Result<Value, String> {
        let entry = json!({"name": name, "sha": sha, "expected_old": old,
            "content_from": from, "rewrite": "accept"});
        let body = json!({"remote": self.remote, "refs": [entry]});
        let fetched = post(&self.server.base_url, "content-fetch", &body).await;
        self.sync().await;
        fetched.map_err(|(_, text)| text)
    }

    async fn state(&self) -> u64 {
        self.sync().await;
        self.handle.manifest().content_state
    }

    async fn mark_at(&self, state: u64, refs: &[Value]) -> Result<Value, (u64, String)> {
        let body = json!({"state": state, "dry_run": false, "refs": refs});
        let answer = post(&self.server.base_url, "unused-contents", &body).await;
        self.sync().await;
        answer
    }

    /// Marks at the present number. The first request on a repository only writes a number.
    async fn mark(&self, refs: &[Value]) -> Value {
        if self.state().await == 0 {
            let (status, text) = self.mark_at(0, refs).await.unwrap_err();
            assert_eq!((status, code(&text)), (409, "state_changed"));
        }
        let state = self.state().await;
        self.mark_at(state, refs).await.unwrap()
    }

    async fn marks(&self) -> BTreeSet<String> {
        self.sync().await;
        let loaded = self.handle.load_unused(&self.handle.manifest()).await;
        let marks = loaded.unwrap();
        let ids = marks.iter().flat_map(|marks| marks.ids());
        ids.map(|id| id.to_string()).collect()
    }

    fn has(&self, id: &str) -> bool {
        let out = try_git(self.handle.local().path(), &["cat-file", "-e", id], "");
        out.status.success()
    }

    async fn manifest_bytes(&self) -> Vec<u8> {
        let read = self.handle.store().get_bytes(keys::MANIFEST);
        step("manifest", read).await.unwrap().unwrap().1.to_vec()
    }
}

fn code(text: &str) -> &str {
    text.split(':').next().unwrap()
}

fn starts(name: &str, sha: &str, starts: &[&str]) -> Value {
    json!({"name": name, "sha": sha, "starts": starts})
}

fn keep(name: &str, sha: &str, keep: &str) -> Value {
    json!({"name": name, "sha": sha, "keep": keep})
}

fn ids(ids: &[&String]) -> BTreeSet<String> {
    ids.iter().map(ToString::to_string).collect()
}

/// T1 and T20: the contents of a deleted ref and those before the start get a mark, and
/// each of them stays readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_marks_the_contents_that_no_ref_needs() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    push(&src, &front.url(), &[&format!(":{SIDE}")])
        .await
        .unwrap();

    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    assert_eq!(front.state().await, 0);
    let answer = front.mark(&refs).await;
    let unused = [&src.a1, &src.a2, &src.old1, &src.side1];
    assert_eq!(front.marks().await, ids(&unused));
    assert_eq!(answer["marked"]["objects"], 4, "{answer}");
    assert_eq!(
        (&answer["new_marks"], &answer["removed_marks"]),
        (&json!(4), &json!(0))
    );
    assert_eq!(answer["state"], front.state().await);
    assert!(unused.iter().all(|id| front.has(id)));
    assert!(front.has(&src.s1), "the commit stays");

    // A second request with equal refs keeps the time of each mark.
    let before = front.handle.load_unused(&front.handle.manifest()).await;
    let before = before.unwrap().unwrap();
    let again = front.mark(&refs).await;
    assert_eq!(
        (&again["new_marks"], &again["removed_marks"]),
        (&json!(0), &json!(0))
    );
    let after = front.handle.load_unused(&front.handle.manifest()).await;
    let after = after.unwrap().unwrap();
    assert!(
        before
            .ids()
            .all(|id| before.unused_at(&id) == after.unused_at(&id))
    );
}

/// T2: a ref that has only pushes keeps all its contents, with and without its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_with_only_pushes_keeps_its_contents() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    push(&src, &front.url(), &[&format!("{}:{SIDE}", src.s1)])
        .await
        .unwrap();
    let main = starts(MAIN, &src.c3, &[&src.c3]);
    for refs in [
        vec![main.clone()],
        vec![main, keep(SIDE, &src.s1, "commit")],
    ] {
        front.mark(&refs).await;
        assert_eq!(front.marks().await, ids(&[&src.a2]), "{refs:?}");
    }
}

/// T6: no mark changes if the caller does not know the present commit of a ref.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_commit_of_a_named_ref_refuses_the_request() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c2])]).await;
    let before = front.manifest_bytes().await;
    let state = front.state().await;
    let refs = [starts(MAIN, &src.c2, &[&src.c2])];
    let (status, text) = front.mark_at(state, &refs).await.unwrap_err();
    assert_eq!((status, code(&text)), (409, "state_changed"));
    assert_eq!(front.manifest_bytes().await, before);
}

/// T5: each change of a ref or a range makes an older number wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_number_refuses_the_request() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    front.mark(&refs).await;
    for change in ["push", "fetch", "request"] {
        let old = front.state().await;
        match change {
            "push" => {
                // Without a parent, so that it needs no content with a mark.
                let tree = format!("{}^{{tree}}", src.c3);
                let new = git(src.dir.path(), &["commit-tree", &tree, "-m", "new"]);
                let spec = format!("{new}:refs/heads/new");
                push(&src, &front.url(), &[&spec]).await.unwrap();
            }
            "fetch" => {
                let fetched = front.fetch(MAIN, &src.c3, &src.c3, &src.c3).await;
                fetched.unwrap();
            }
            _ => drop(front.mark(&refs).await),
        }
        let key = |front: &Front| front.handle.manifest().unused_blobs.clone().unwrap().key;
        let before = key(&front);
        let (status, text) = front.mark_at(old, &refs).await.unwrap_err();
        assert_eq!((status, code(&text)), (409, "state_changed"), "{change}");
        assert_eq!(key(&front), before, "{change}");
    }
}

/// T8: a ref that comes back within the delay removes the marks of its contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_that_comes_back_removes_the_marks_of_its_contents() {
    let src = source();
    for by_fetch in [false, true] {
        let front = front(&src).await;
        front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
        front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
        push(&src, &front.url(), &[&format!(":{SIDE}")])
            .await
            .unwrap();
        front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
        assert!(front.marks().await.contains(&src.side1));
        if by_fetch {
            let value = front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
            assert_eq!(value["blobs_fetched"], 0, "{value}");
        } else {
            let spec = format!("{}:{SIDE}", src.s1);
            push(&src, &front.url(), &[&spec]).await.unwrap();
        }
        // Only the content between the two commits has no ref now.
        assert_eq!(front.marks().await, ids(&[&src.a2]), "fetch: {by_fetch}");
    }
}

/// T11: `keep` for a branch and a tag, and a fetched ref without its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_named_ref_keeps_the_stated_contents() {
    const TAG: &str = "refs/tags/v1";
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.fetch(TAG, &src.c2, "", &src.c1).await.unwrap();
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    let both = |part: &str| [keep(MAIN, &src.c3, part), keep(TAG, &src.c2, part)];
    let answer = front.mark(&both("all")).await;
    assert_eq!(front.marks().await, ids(&[&src.side1]));
    assert_eq!(answer["refs_without_contents"], 1, "{answer}");
    let answer = front.mark(&both("commit")).await;
    let unused = [&src.a1, &src.old1, &src.side1];
    assert_eq!(front.marks().await, ids(&unused));
    assert_eq!(answer["refs_without_contents"], 0, "{answer}");

    let record = front.handle.load_absent(&front.handle.manifest()).await;
    let record = record.unwrap().unwrap();
    let side = record.ranges.iter().find(|range| range.name == SIDE);
    let side = side.unwrap();
    assert!(side.no_contents);
    assert_eq!(
        (side.fetched.as_str(), side.remote.is_empty()),
        (src.s1.as_str(), false)
    );
}

/// T12: a dry run gives the numbers of the request, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_writes_nothing() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    let before = front.manifest_bytes().await;
    let body = json!({"state": 0, "dry_run": true, "refs": refs});
    let dry = post(&front.server.base_url, "unused-contents", &body).await;
    let dry = dry.unwrap();
    assert_eq!(front.manifest_bytes().await, before);
    let real = front.mark(&refs).await;
    assert_eq!(dry["marked"], real["marked"]);
    // The texts "a1", "a2" and "old1", each with a line end.
    let expected = (&json!(3), &json!(11));
    assert_eq!(
        (&dry["marked"]["objects"], &dry["marked"]["bytes"]),
        expected
    );
}

/// T12: only an admin can mark, but each reader gets the numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_without_the_admin_permission_marks_nothing() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    let sibling = front.server.start_sibling_with(|c| {
        tweak(c);
        c.server.auth.mode = walgit_config::AuthMode::Token;
        c.server.auth.tokens = vec![walgit_config::StaticToken {
            principal: "writer".into(),
            token: "writer-token".into(),
            token_env: None,
            write: true,
            admin: false,
        }];
    });
    let sibling = step("start sibling", sibling).await.unwrap();
    let before = front.manifest_bytes().await;
    let url = format!("{}/o/r/api/unused-contents", sibling.base_url);
    let client = reqwest::Client::new();
    let sent = client.post(&url).bearer_auth("writer-token").body("{}");
    assert_eq!(step("post", sent.send()).await.unwrap().status(), 403);
    assert_eq!(front.manifest_bytes().await, before);

    let read = step("get", client.get(&url).bearer_auth("writer-token").send());
    let text = read.await.unwrap().text().await.unwrap();
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        (&value["marked"]["objects"], &value["expiring"]["packs"]),
        (&json!(3), &json!(0))
    );
    assert!(value["oldest_unused_at"].is_string(), "{value}");
    assert_eq!(value["state"], front.state().await);
}

/// T18: a request cannot keep a content that is absent. A fetch from this start helps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_range_needs_its_contents() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c3).await.unwrap();
    let refs = [starts(MAIN, &src.c3, &[&src.c1])];
    assert_eq!(front.mark_at(0, &refs).await.unwrap_err().0, 409);
    let state = front.state().await;
    let (status, text) = front.mark_at(state, &refs).await.unwrap_err();
    let expected = "content_absent: the kept ranges need 3 absent contents";
    assert_eq!((status, text.as_str()), (409, expected));
    assert_eq!(front.state().await, state);
    front.fetch(MAIN, &src.c3, &src.c3, &src.c1).await.unwrap();
    assert_eq!(front.mark(&refs).await["marked"]["objects"], 0);
}

/// T19: a push that creates a fetched ref again can have the only copy of its contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_that_a_push_creates_again_has_no_range() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    push(&src, &front.url(), &[&format!(":{SIDE}")])
        .await
        .unwrap();
    let own = commit_on(src.dir.path(), &src.s1, &[("own.txt", "own")]);
    push(&src, &front.url(), &[&format!("{own}:{SIDE}")])
        .await
        .unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    assert_eq!(front.marks().await, ids(&[&src.a2]));
}

/// T21: the new tip takes unchanged files from a commit before the start of its range.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_force_push_outside_the_range_needs_the_complete_tree() {
    let src = source();
    let front = front(&src).await;
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    let unused = [&src.a1, &src.a2, &src.old1];
    assert_eq!(front.marks().await, ids(&unused));
    let new = commit_on(src.dir.path(), &src.c1, &[("new.txt", "new")]);
    push(&src, &front.url(), &[&format!("{new}:{MAIN}")])
        .await
        .unwrap();
    assert_eq!(front.marks().await, ids(&[&src.a2]));
}

/// A second host with its own cache. Its link to the store can hold one operation.
struct Host {
    base: String,
    state: Arc<AppState>,
    link: Arc<FaultStore>,
    _cache: tempfile::TempDir,
}

async fn second_host(front: &Front) -> Host {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*front.server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_owned();
    let link = FaultStore::new(front.server.store.clone(), "second", 1);
    let state = step("state", AppState::new(Arc::new(cfg), link.clone())).await;
    let state = state.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = walgit_server::router(state.clone());
    let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });
    open(&state).await;
    Host {
        base,
        state,
        link,
        _cache: cache,
    }
}

/// `second` calculates, and waits before its CAS until `first` is complete.
fn in_pair<A, B>(
    host: &Host,
    second: impl Future<Output = A>,
    first: impl Future<Output = B>,
) -> impl Future<Output = (A, B)> {
    // The futures of a request are too large for the stack of a test.
    let (second, first) = (Box::pin(second), Box::pin(first));
    let gate = host.link.gate_next("put", keys::MANIFEST);
    async move {
        let first = async {
            step("second writer at its CAS", gate.entered()).await;
            let done = first.await;
            gate.release();
            done
        };
        tokio::join!(second, first)
    }
}

impl Front {
    /// `main` is at `c3` with all contents, and the repository has a state number.
    async fn with_state(src: &Source) -> Self {
        let front = front(src).await;
        front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
        front.mark_at(0, &[]).await.unwrap_err();
        front
    }

    /// The audit reads each content that a ref needs.
    async fn check(&self) {
        for flags in [&[][..], &["connectivity"]] {
            let id = RepoId::new("o", "r").unwrap();
            let flags = flags.iter().map(|f| ((*f).to_owned(), "1".to_owned()));
            let state = self.server.state.clone();
            let task = ops::start(state, id, "fsck", flags.collect()).await;
            let task = task.ok().unwrap();
            assert!(task.wait_done(Duration::from_mins(1)).await);
            let value = task.outcome().unwrap().unwrap().value.unwrap();
            assert_eq!((&value["ok"], &value["missing"]), (&json!(true), &json!(0)));
        }
        self.sync().await;
    }

    fn ref_at(&self, name: &str) -> Option<String> {
        self.handle.local().ref_view().unwrap().get(name)
    }
}

const OTHER: &str = "refs/heads/other";

fn mark_body(state: u64, refs: &[Value]) -> Value {
    json!({"state": state, "dry_run": false, "refs": refs})
}

/// C1: the push needs contents that the held request would mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_before_the_cas_refuses_the_request() {
    let src = source();
    let front = Front::with_state(&src).await;
    let host = second_host(&front).await;
    let body = mark_body(front.state().await, &[starts(MAIN, &src.c3, &[&src.c3])]);
    let (url, spec) = (front.url(), format!("{}:{OTHER}", src.c2));
    let request = post(&host.base, "unused-contents", &body);
    let (refused, pushed) = in_pair(&host, request, push(&src, &url, &[&spec])).await;
    pushed.unwrap();
    let (status, text) = refused.unwrap_err();
    assert_eq!((status, code(&text)), (409, "state_changed"));
    assert_eq!(front.marks().await, ids(&[]));
    front.check().await;
}

/// C2: the held push needs contents that get a mark. It sends no object, or one commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marks_before_the_cas_of_a_push_go() {
    let src = source();
    let new = commit_on(src.dir.path(), &src.c2, &[("new.txt", "new")]);
    for tip in [&src.c2, &new] {
        let front = Front::with_state(&src).await;
        let host = second_host(&front).await;
        let state = front.state().await;
        let url = format!("{}/o/r.git", host.base);
        let spec = format!("{tip}:{OTHER}");
        let refs = [starts(MAIN, &src.c3, &[&src.c3])];
        let request = front.mark_at(state, &refs);
        let specs = [spec.as_str()];
        let pushed = push(&src, &url, &specs);
        let (pushed, marked) = in_pair(&host, pushed, request).await;
        assert_eq!(marked.unwrap()["marked"]["objects"], 3);
        pushed.unwrap();
        assert_eq!(front.marks().await, ids(&[]));
        assert_eq!(front.ref_at(OTHER).as_ref(), Some(tip));
        front.check().await;
    }
}

fn fetch_body(front: &Front, name: &str, sha: &str, old: &str, from: &str) -> Value {
    let entry = json!({"name": name, "sha": sha, "expected_old": old, "content_from": from});
    json!({"remote": front.remote, "refs": [entry]})
}

/// C3: also a fetch that changes nothing makes the number of the held request wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_before_the_cas_refuses_the_request() {
    let src = source();
    for (name, sha, old) in [(OTHER, &src.c2, ""), (MAIN, &src.c3, &src.c3)] {
        let front = Front::with_state(&src).await;
        let host = second_host(&front).await;
        let body = mark_body(front.state().await, &[starts(MAIN, &src.c3, &[&src.c3])]);
        let request = post(&host.base, "unused-contents", &body);
        let fetched = front.fetch(name, sha, old, &src.c1);
        let (refused, fetched) = in_pair(&host, request, fetched).await;
        fetched.unwrap();
        let (status, text) = refused.unwrap_err();
        assert_eq!((status, code(&text)), (409, "state_changed"), "{name}");
        assert_eq!(front.marks().await, ids(&[]), "{name}");
        front.check().await;
    }
}

/// C4: the held fetch needs contents that get a mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marks_before_the_cas_of_a_fetch_go() {
    let src = source();
    let front = Front::with_state(&src).await;
    let host = second_host(&front).await;
    let state = front.state().await;
    let body = fetch_body(&front, OTHER, &src.c2, "", &src.c2);
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    let fetched = post(&host.base, "content-fetch", &body);
    let (fetched, marked) = in_pair(&host, fetched, front.mark_at(state, &refs)).await;
    assert_eq!(marked.unwrap()["marked"]["objects"], 3);
    fetched.unwrap();
    assert_eq!(front.marks().await, ids(&[&src.a1, &src.old1]));
    front.check().await;
}

/// C5: of two requests with one number, only the first one marks contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_of_two_requests_is_refused() {
    let src = source();
    let front = Front::with_state(&src).await;
    let host = second_host(&front).await;
    let state = front.state().await;
    let body = mark_body(state, &[starts(MAIN, &src.c3, &[&src.c3])]);
    let refs = [starts(MAIN, &src.c3, &[&src.c2])];
    let second = post(&host.base, "unused-contents", &body);
    let (refused, marked) = in_pair(&host, second, front.mark_at(state, &refs)).await;
    marked.unwrap();
    let (status, text) = refused.unwrap_err();
    assert_eq!((status, code(&text)), (409, "state_changed"));
    assert_eq!(front.marks().await, ids(&[&src.a1, &src.old1]));
}

/// C6: a compaction and a request do not change the result of each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_beside_a_request_keeps_the_marks() {
    let src = source();
    let unused = [&src.a1, &src.a2, &src.old1];
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    for compaction_first in [true, false] {
        let front = Front::with_state(&src).await;
        let host = second_host(&front).await;
        let state = front.state().await;
        let packs = front.handle.manifest().packs.clone();
        if compaction_first {
            let body = mark_body(state, &refs);
            let request = post(&host.base, "unused-contents", &body);
            let compaction = compact(&front.server.state);
            let (marked, ()) = in_pair(&host, request, compaction).await;
            marked.unwrap();
        } else {
            let request = front.mark_at(state, &refs);
            let ((), marked) = in_pair(&host, compact(&host.state), request).await;
            marked.unwrap();
        }
        assert_eq!(front.marks().await, ids(&unused), "{compaction_first}");
        assert_ne!(front.handle.manifest().packs, packs, "{compaction_first}");
        front.check().await;
    }
}

async fn compact(state: &Arc<AppState>) {
    let id = RepoId::new("o", "r").unwrap();
    let flags = ["force", "base"].map(|f| (f.to_owned(), "1".to_owned()));
    let task = ops::start(state.clone(), id, "compact", flags.into()).await;
    let task = task.ok().unwrap();
    assert!(task.wait_done(Duration::from_mins(1)).await);
    task.outcome().unwrap().unwrap();
}

/// T4: only a request makes a mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_force_push_makes_no_mark() {
    let src = source();
    let front = Front::with_state(&src).await;
    push(&src, &front.url(), &[&format!("{}:{MAIN}", src.s1)])
        .await
        .unwrap();
    compact(&front.server.state).await;
    front.sync().await;
    assert_eq!(front.handle.manifest().unused_blobs, None);
    assert!([&src.a2, &src.a3, &src.x1].iter().all(|id| front.has(id)));
}

/// A file whose text the `git` script of this process runs before each call. The first call
/// has no script: it runs the test again in an own process, because `PATH` is global.
fn git_script(test: &str) -> Option<PathBuf> {
    const HOOK: &str = "before-git";
    let path = std::env::var("PATH").unwrap();
    let hook = PathBuf::from(path.split(':').next().unwrap()).join(HOOK);
    if hook.exists() {
        return Some(hook);
    }
    let tools = tempfile::tempdir().unwrap();
    let dir = tools.path().display();
    std::fs::write(tools.path().join(HOOK), ":").unwrap();
    let program = tools.path().join("git");
    let text = format!(
        "#!/bin/sh\n[ \"$1\" = probe ] && exit 0\nPATH=\"${{PATH#*:}}\"\n. '{dir}/{HOOK}'\n\
         exec git \"$@\"\n"
    );
    std::fs::write(&program, text).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = Command::new(&program).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env("PATH", format!("{dir}:{path}"))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    let passed = child.status.success() && text.contains("1 passed");
    assert!(passed, "{text}{}", String::from_utf8_lossy(&child.stderr));
    None
}

/// The text of a hook that runs `action` in each call with the argument `arg`.
fn on(arg: &str, action: &str) -> String {
    format!("case \" $* \" in *\" {arg} \"*) {action};; esac")
}

/// T14: a killed `git` gives no result, and thus no mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_git_process_marks_nothing() {
    let Some(hook) = git_script("a_stopped_git_process_marks_nothing") else {
        return;
    };
    let src = source();
    let front = Front::with_state(&src).await;
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    push(&src, &front.url(), &[&format!("{}:{OTHER}", src.c1)])
        .await
        .unwrap();
    let state = front.state().await;
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    let before = front.manifest_bytes().await;
    // The list of the contents, the walk of the complete refs, and each other walk.
    for arg in ["--batch-all-objects", "--no-object-names", "rev-list"] {
        for action in ["kill -KILL $$", "exit 1"] {
            std::fs::write(&hook, on(arg, action)).unwrap();
            let answer = front.mark_at(state, &refs).await;
            std::fs::write(&hook, ":").unwrap();
            let (status, text) = answer.unwrap_err();
            assert_eq!((status, code(&text)), (500, "incomplete"), "{arg}: {text}");
            assert_eq!(front.manifest_bytes().await, before, "{arg}");
        }
    }
    front.mark_at(state, &refs).await.unwrap();
    // `other` has no range, so it keeps `a1` and `old1`.
    assert_eq!(front.marks().await, ids(&[&src.a2, &src.side1]));
}

/// T14: a tree that `git` cannot read gives no result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_object_marks_nothing() {
    let src = source();
    let front = Front::with_state(&src).await;
    let state = front.state().await;
    let before = front.manifest_bytes().await;
    let tree = git(
        src.dir.path(),
        &["rev-parse", &format!("{}^{{tree}}", src.c2)],
    );
    assert!(damage(front.handle.local().path(), &tree) > 0);
    let answer = front.mark_at(state, &[keep(MAIN, &src.c3, "all")]).await;
    let (status, text) = answer.unwrap_err();
    assert_eq!((status, code(&text)), (500, "incomplete"), "{text}");
    assert_eq!(front.manifest_bytes().await, before);
}

/// Changes the bytes of an object in each local pack that has it.
fn damage(repo: &Path, id: &str) -> usize {
    let mut damaged = 0;
    for entry in std::fs::read_dir(repo.join("objects/pack")).unwrap() {
        let index = entry.unwrap().path();
        if index.extension().is_none_or(|e| e != "idx") {
            continue;
        }
        let list = git(repo, &["verify-pack", "-v", index.to_str().unwrap()]);
        let Some(line) = list.lines().find(|line| line.starts_with(id)) else {
            continue;
        };
        let fields: Vec<&str> = line.split_whitespace().collect();
        let [size, offset] = [3, 4].map(|n| fields[n].parse::<usize>().unwrap());
        let pack = index.with_extension("pack");
        let mut bytes = std::fs::read(&pack).unwrap();
        for byte in &mut bytes[offset + 2..offset + size] {
            *byte ^= 0xff;
        }
        std::fs::remove_file(&pack).unwrap();
        std::fs::write(&pack, bytes).unwrap();
        damaged += 1;
    }
    damaged
}

/// T16: the walk of the needs does not end. After its limit, the push removes all marks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_with_a_slow_walk_removes_all_marks() {
    let Some(hook) = git_script("a_push_with_a_slow_walk_removes_all_marks") else {
        return;
    };
    let src = source();
    let front = Front::with_state(&src).await;
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    assert_eq!(front.marks().await.len(), 3);
    // The new ref needs none of the contents with a mark.
    let tree = format!("{}^{{tree}}", src.c3);
    let new = git(src.dir.path(), &["commit-tree", &tree, "-m", "new"]);
    std::fs::write(&hook, on("--no-object-names", "exec sleep 100")).unwrap();
    let started = std::time::Instant::now();
    let pushed = push(&src, &front.url(), &[&format!("{new}:{OTHER}")]).await;
    let took = started.elapsed();
    std::fs::write(&hook, ":").unwrap();
    pushed.unwrap();
    let limit = Duration::from_secs(30);
    assert!(took >= limit && took < 3 * limit, "{took:?}");
    assert_eq!(front.marks().await, ids(&[]));
    assert_eq!(front.ref_at(OTHER), Some(new));
}

/// The marks cost a push no request while it leaves them as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_marks_need_few_requests() {
    let src = source();
    let front = Front::with_state(&src).await;
    let host = second_host(&front).await;
    let count = || host.link.stats().ops.load(Ordering::Relaxed);
    let url = format!("{}/o/r.git", host.base);
    let tree = format!("{}^{{tree}}", src.c3);
    let new = |text: &str| git(src.dir.path(), &["commit-tree", &tree, "-m", text]);
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    let mut counts = Vec::new();

    // The first push of a host also reads its cold state.
    for (name, tip) in [("cold", new("cold")), ("without", new("without"))] {
        let before = count();
        push(&src, &url, &[&format!("{tip}:refs/heads/{name}")])
            .await
            .unwrap();
        counts.push((name, count() - before));
    }
    for name in ["mark", "equal mark"] {
        let body = mark_body(front.state().await, &refs);
        let before = count();
        post(&host.base, "unused-contents", &body).await.unwrap();
        counts.push((name, count() - before));
    }
    // The tree of `c2` needs one of the three contents with a mark.
    let tree = format!("{}^{{tree}}", src.c2);
    let part = git(src.dir.path(), &["commit-tree", &tree, "-m", "part"]);
    for (name, tip) in [("kept", new("kept")), ("part", part)] {
        let before = count();
        push(&src, &url, &[&format!("{tip}:refs/heads/{name}")])
            .await
            .unwrap();
        counts.push((name, count() - before));
    }
    let before = count();
    let body = fetch_body(&front, MAIN, &src.c3, &src.c3, &src.c3);
    post(&host.base, "content-fetch", &body).await.unwrap();
    counts.push(("equal fetch", count() - before));
    let expected = [
        ("cold", 8),
        ("without", 7),
        ("mark", 6),
        ("equal mark", 5),
        ("kept", 7),
        ("part", 8),
        ("equal fetch", 6),
    ];
    assert_eq!(counts, expected);
}
