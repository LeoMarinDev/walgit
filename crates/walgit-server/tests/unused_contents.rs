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
use walgit_proto::v1::{UnusedBlobs, UnusedGroup};
use walgit_server::maintain::Unit;
use walgit_server::{AppState, ops};
use walgit_store::fault::FaultStore;
use walgit_store::{ObjectStore, ObjectStoreExt, PutMode};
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
    git(dir, &["commit", "-q", "-m", files[0].0]);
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
    c.refs.advertise.push("refs/custom/*".into());
    // No loop runs in these servers, so only `delete` uses this delay.
    c.maintenance.unused_contents_delay = Duration::from_millis(1);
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

/// A push of `name` whose old and new ID are `commit`, with a pack of `ids`.
async fn send_again(front: &Front, src: &Source, name: &str, commit: &str, ids: &[&str]) {
    send(front, src, name, [commit, commit], ids).await;
}

/// A push of `name` from the first to the second ID, with a pack of only `ids`.
async fn send(front: &Front, src: &Source, name: &str, [old, new]: [&str; 2], ids: &[&str]) {
    let list: String = ids.iter().flat_map(|id| [*id, "\n"]).collect();
    let pack = try_git(src.dir.path(), &["pack-objects", "-q", "--stdout"], &list);
    assert!(pack.status.success(), "{pack:?}");
    let line = format!("{old} {new} {name}\0report-status agent=raw/1\n");
    let mut body = format!("{:04x}{line}0000", line.len() + 4).into_bytes();
    body.extend(pack.stdout);
    let sent = reqwest::Client::new()
        .post(format!("{}/git-receive-pack", front.url()))
        .header("Content-Type", "application/x-git-receive-pack-request")
        .body(body)
        .send();
    let answer = step("send push", sent).await.unwrap();
    let report = step("read report", answer.text()).await.unwrap();
    assert!(report.contains(&format!("ok {name}")), "{report}");
}

/// A push sends contents of a known commit that are present and have a mark. The client
/// relies on them after the push, so a later batch must not delete them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sent_content_with_a_mark_stays() {
    let src = source();
    // A ref whose range starts later, and a ref without contents.
    for (name, commit, sent) in [(MAIN, &src.c3, &src.a1), (SIDE, &src.s1, &src.side1)] {
        let front = front(&src).await;
        front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
        front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
        front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
        let marked = ids(&[&src.a1, &src.a2, &src.old1, &src.side1]);
        assert_eq!(front.marks().await, marked);

        send_again(&front, &src, name, commit, &[commit, sent]).await;
        let rest = &marked - &ids(&[sent]);
        assert_eq!(front.marks().await, rest, "{name}");
        delete(&front.server.state).await.unwrap();
        front.check_deleted(&rest).await;
        assert!(front.stored(true).await.contains(sent), "{name}");
    }
}

/// A ref with two starts becomes a ref without contents. It then needs nothing, but another
/// ref keeps its own contents, also those that both had.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_that_loses_its_contents_leaves_those_of_another_ref() {
    let src = source();
    let front = front(&src).await;
    let work = src.dir.path();
    git(work, &["checkout", "-q", "--detach", &src.c3]);
    git(work, &["merge", "-q", "--no-edit", &src.s1]);
    let merge = git(work, &["rev-parse", "HEAD"]);
    push(&src, &front.remote, &[&format!("{merge}:{MAIN}")])
        .await
        .unwrap();
    front.fetch(MAIN, &merge, "", &src.c1).await.unwrap();
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    front
        .mark(&[starts(MAIN, &merge, &[&src.c3, &src.s1])])
        .await;
    assert_eq!(front.marks().await, ids(&[&src.a2]));
    let range = async || {
        let record = front.handle.load_absent(&front.handle.manifest()).await;
        let record = record.unwrap().unwrap();
        let range = record.ranges.iter().find(|range| range.name == MAIN);
        range.unwrap().clone()
    };
    assert_eq!(range().await.more_starts.len(), 1);

    let entry = json!({"name": MAIN, "sha": merge, "expected_old": merge, "contents": false});
    let body = json!({"remote": front.remote, "refs": [entry]});
    let fetched = post(&front.server.base_url, "content-fetch", &body).await;
    fetched.unwrap();
    front.sync().await;
    let bare = range().await;
    assert!(bare.no_contents && bare.more_starts.is_empty(), "{bare:?}");

    front.mark(&[starts(SIDE, &src.s1, &[&src.s1])]).await;
    let unused = ids(&[&src.a2, &src.a3]);
    assert_eq!(front.marks().await, unused);
    delete(&front.server.state).await.unwrap();
    front.check_deleted(&unused).await;
    let kept = ids(&[&src.a1, &src.old1, &src.x1, &src.side1]);
    assert!(kept.is_subset(&front.stored(true).await));
}

const POINTER: &str = "refs/tags/t";
/// The server fills the peeled ID only for `refs/tags/`, so no seal protects this target.
const CUSTOM: &str = "refs/custom/t";

/// An annotated tag of `target`. No ref gets it.
fn tag_of(dir: &Path, kind: &str, target: &str) -> String {
    let who = "Test <test@example.invalid> 1700000000 +0000";
    let text = format!("object {target}\ntype {kind}\ntag t\ntagger {who}\n\nt\n");
    let made = try_git(dir, &["mktag"], &text);
    assert!(made.status.success(), "{made:?}");
    String::from_utf8(made.stdout).unwrap().trim().to_owned()
}

/// A blob that no commit has, and five objects that lead to it without a commit.
fn pointers(src: &Source) -> (String, [(&'static str, String); 5]) {
    let work = src.dir.path();
    std::fs::write(work.join("only.txt"), "only\n").unwrap();
    let only = git(work, &["hash-object", "-w", "only.txt"]);
    let made = try_git(
        work,
        &["mktree"],
        &format!("100644 blob {only}\tonly.txt\n"),
    );
    assert!(made.status.success(), "{made:?}");
    let tree = String::from_utf8(made.stdout).unwrap().trim().to_owned();
    let tag = tag_of(work, "blob", &only);
    let tips = [
        ("tag of a tag", tag_of(work, "tag", &tag)),
        ("tag of a blob", tag),
        ("tag of a tree", tag_of(work, "tree", &tree)),
        ("tree", tree),
        ("blob", only.clone()),
    ];
    (only, tips)
}

/// Fetches only the ref `name` into an empty repository, so no other content has an effect.
async fn fetch_only(url: String, name: &'static str) -> Result<(), String> {
    let run = tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-q", "."]);
        let spec = format!("{name}:{name}");
        let args = ["fetch", "-q", "--no-tags", &url, &spec];
        let done = try_git(dir.path(), &args, "");
        let text = String::from_utf8_lossy(&done.stderr).into_owned();
        if done.status.success() {
            Ok(())
        } else {
            Err(text)
        }
    });
    step("fetch only one ref", run).await.unwrap()
}

/// Moves the ref `name` to `tip`, then marks and deletes. Returns what is wrong after it.
async fn lost_after_a_batch(
    front: &Front,
    src: &Source,
    (name, tip): (&'static str, &str),
    only: &String,
) -> Vec<String> {
    push(src, &front.url(), &[&format!("{tip}:{name}")])
        .await
        .unwrap();
    fetch_only(front.url(), name).await.unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    let mut wrong = Vec::new();
    if front.marks().await.contains(only) {
        wrong.push("marked".to_owned());
    }
    // The batch also has another content, so it always has work.
    if let Err(e) = delete(&front.server.state).await {
        wrong.push(format!("batch: {e}"));
    }
    if front.stored(true).await.contains(&src.a1) {
        wrong.push("the batch deleted nothing".to_owned());
    }
    if !front.stored(true).await.contains(only) {
        wrong.push("deleted".to_owned());
    }
    if let Err(e) = fetch_only(front.url(), name).await {
        wrong.push(format!("fetch: {e}"));
    }
    wrong
}

/// `main` has all contents, and the ref `name` is at `c3` without contents.
async fn with_bare(src: &Source, name: &str) -> Front {
    let front = front(src).await;
    push(src, &front.remote, &[&format!("{}:{name}", src.c3)])
        .await
        .unwrap();
    front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
    let entry = json!({"name": name, "sha": src.c3, "expected_old": "", "contents": false});
    let body = json!({"remote": front.remote, "refs": [entry]});
    let fetched = post(&front.server.base_url, "content-fetch", &body).await;
    fetched.unwrap();
    front
}

/// The target of a ref is never permitted to be absent, also if the ref had no contents
/// before a push moved it to an object that is not a commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_without_contents_keeps_a_target_that_is_not_a_commit() {
    let src = source();
    let (only, tips) = pointers(&src);
    let mut lost = Vec::new();
    for (kind, tip) in &tips {
        let front = with_bare(&src, POINTER).await;
        let wrong = lost_after_a_batch(&front, &src, (POINTER, tip), &only).await;
        if !wrong.is_empty() {
            lost.push((*kind, wrong));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// As above, for a ref outside `refs/tags/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tag_outside_the_tags_keeps_its_target() {
    let src = source();
    let (only, tips) = pointers(&src);
    let mut lost = Vec::new();
    for (kind, tip) in tips.iter().filter(|(kind, _)| kind.starts_with("tag")) {
        let front = with_bare(&src, CUSTOM).await;
        let wrong = lost_after_a_batch(&front, &src, (CUSTOM, tip), &only).await;
        if !wrong.is_empty() {
            lost.push((*kind, wrong));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// The batch calculates the needs again, so also a wrong mark does not delete such a target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_keeps_a_target_that_is_not_a_commit() {
    let src = source();
    let (only, tips) = pointers(&src);
    let mut lost = Vec::new();
    for (kind, tip) in &tips {
        let front = with_bare(&src, POINTER).await;
        front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
        push(&src, &front.url(), &[&format!("{tip}:{POINTER}")])
            .await
            .unwrap();
        front.sync().await;
        front.set_marks(&[(&only, 1), (&src.a1, 1)]).await;
        let done = delete(&front.server.state).await;
        let stored = front.stored(true).await;
        let correct = stored.contains(&only) && !stored.contains(&src.a1);
        if done.is_err() || !correct || fetch_only(front.url(), POINTER).await.is_err() {
            lost.push((*kind, done));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// As above, but a mark request that does not name the ref removes its contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ref_that_a_request_left_without_contents_keeps_a_later_blob() {
    let src = source();
    let (only, tips) = pointers(&src);
    let mut lost = Vec::new();
    for (kind, tip) in &tips {
        let front = front(&src).await;
        push(&src, &front.remote, &[&format!("{}:{POINTER}", src.c3)])
            .await
            .unwrap();
        front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
        front.fetch(POINTER, &src.c3, "", &src.c3).await.unwrap();
        let answer = front.mark(&[keep(MAIN, &src.c3, "all")]).await;
        assert_eq!(answer["refs_without_contents"], 1, "{answer}");
        let wrong = lost_after_a_batch(&front, &src, (POINTER, tip), &only).await;
        if !wrong.is_empty() {
            lost.push((*kind, wrong));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// A push moves a ref without contents to an object that the repository has. The pack is
/// empty, so only the needs of the ref can remove the marks of its contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_to_a_present_target_removes_the_marks_of_its_contents() {
    let src = source();
    let tree = git(
        src.dir.path(),
        &["rev-parse", &format!("{}^{{tree}}", src.c1)],
    );
    for (tip, needed) in [
        (&src.a1, ids(&[&src.a1])),
        (&tree, ids(&[&src.a1, &src.old1])),
    ] {
        let front = front(&src).await;
        push(&src, &front.remote, &[&format!("{}:{POINTER}", src.c3)])
            .await
            .unwrap();
        front.fetch(MAIN, &src.c3, "", &src.c1).await.unwrap();
        front.fetch(POINTER, &src.c3, "", &src.c3).await.unwrap();
        front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
        let marked = ids(&[&src.a1, &src.a2, &src.old1]);
        assert_eq!(front.marks().await, marked);

        send(&front, &src, POINTER, [&src.c3, tip], &[]).await;
        let rest = &marked - &needed;
        assert_eq!(front.marks().await, rest);
        delete(&front.server.state).await.unwrap();
        front.check_deleted(&rest).await;
        fetch_only(front.url(), POINTER).await.unwrap();
    }
}

/// A range with more than one start is only for a ref that leads to a commit, so
/// `walgit wal downgrade-record` can write the target of the ref as its one start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_cannot_move_a_ref_with_two_starts_to_another_object() {
    let src = source();
    let work = src.dir.path();
    let (_, tips) = pointers(&src);
    // A history with two first commits.
    let root = git(
        work,
        &["commit-tree", &format!("{}^{{tree}}", src.s1), "-m", "r"],
    );
    let tree = format!("{}^{{tree}}", src.c3);
    let args = ["commit-tree", &tree, "-p", &src.c3, "-p", &root, "-m", "m"];
    let merge = git(work, &args);
    let front = front(&src).await;
    push(&src, &front.remote, &[&format!("{merge}:{POINTER}")])
        .await
        .unwrap();
    front.fetch(POINTER, &merge, "", &src.c1).await.unwrap();
    // The second start needs contents that the first fetch did not get.
    front.fetch(POINTER, &merge, &merge, &root).await.unwrap();
    front.mark(&[keep(POINTER, &merge, "all")]).await;
    let more = async || {
        let record = front.handle.load_absent(&front.handle.manifest()).await;
        record.unwrap().unwrap().ranges[0].more_starts.len()
    };
    assert_eq!(more().await, 1);
    for (kind, tip) in &tips {
        let pushed = push(&src, &front.url(), &[&format!("{tip}:{POINTER}")]).await;
        eprintln!("{kind}: {pushed:?}");
        assert!(pushed.is_err(), "{kind}");
        front.sync().await;
        assert_eq!(front.ref_at(POINTER).as_ref(), Some(&merge), "{kind}");
        assert_eq!(more().await, 1, "{kind}");
    }
}

/// A mark request can run for an hour, and a fetch counts its wait against its time limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mark_requests_and_fetches_do_not_wait_for_each_other() {
    let src = source();
    let front = front(&src).await;
    let state = &front.server.state;
    let marks = state.marks.acquire_many(4).await.unwrap();
    let fetched = front.fetch(MAIN, &src.c3, "", &src.c1);
    step("fetch", fetched).await.unwrap();
    drop(marks);
    let _fetches = state.fetches.acquire_many(4).await.unwrap();
    let refs = [starts(MAIN, &src.c3, &[&src.c3])];
    let marked = step("mark", front.mark(&refs)).await;
    assert_eq!(marked["marked"]["objects"], 3);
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
    second_host_with(front, |_| {}).await
}

async fn second_host_with(front: &Front, tweak: impl FnOnce(&mut Config)) -> Host {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = (*front.server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_owned();
    tweak(&mut cfg);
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
    held_at(host, keys::MANIFEST, second, first)
}

/// `second` waits before its next write of a key with the text `key`.
fn held_at<A, B>(
    host: &Host,
    key: &str,
    second: impl Future<Output = A>,
    first: impl Future<Output = B>,
) -> impl Future<Output = (A, B)> {
    // The futures of a request are too large for the stack of a test.
    let (second, first) = (Box::pin(second), Box::pin(first));
    let gate = host.link.gate_next("put", key);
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

/// Runs one batch, as the maintenance unit does.
async fn delete(state: &Arc<AppState>) -> Result<Value, String> {
    let id = RepoId::new("o", "r").unwrap();
    let task = ops::start(state.clone(), id, "delete-unused", [].into()).await;
    let task = task.ok().unwrap();
    assert!(task.wait_done(Duration::from_mins(1)).await);
    let done = task.outcome().unwrap();
    done.map(|done| done.value.unwrap())
        .map_err(|e| format!("{e:?}"))
}

impl Front {
    /// The IDs in the packs of the store, by their index files.
    async fn stored(&self, live_only: bool) -> BTreeSet<String> {
        let store = self.handle.store();
        let list = store.list("wal/", None);
        let objects: Vec<_> = step("list", futures::TryStreamExt::try_collect(list))
            .await
            .unwrap();
        self.sync().await;
        let manifest = self.handle.manifest();
        let mut stored = BTreeSet::new();
        for object in objects {
            let is_live = |p: &walgit_proto::v1::PackRef| object.key.contains(&p.checksum);
            let left_out = live_only && !manifest.packs.iter().any(is_live);
            if object.key.strip_suffix(".idx").is_none() || left_out {
                continue;
            }
            let (_, bytes) = store.get_bytes(&object.key).await.unwrap().unwrap();
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&bytes).unwrap();
            std::io::Seek::rewind(&mut file).unwrap();
            let list = Command::new("git").arg("show-index").stdin(file).output();
            let list = String::from_utf8(list.unwrap().stdout).unwrap();
            let ids = list.lines().map(|line| line.split(' ').nth(1).unwrap());
            stored.extend(ids.map(ToOwned::to_owned));
        }
        stored
    }

    /// The IDs of the record.
    async fn absent(&self) -> BTreeSet<String> {
        self.sync().await;
        let record = self.handle.load_absent(&self.handle.manifest()).await;
        let record = record.unwrap();
        let ids = record.iter().flat_map(|r| r.blobs.as_slice());
        ids.map(ToString::to_string).collect()
    }

    /// `main` needs only the contents of `c3`, and the others have a mark.
    async fn with_marks(src: &Source) -> Self {
        let front = Self::with_state(src).await;
        front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
        assert_eq!(front.marks().await, unused(src));
        front
    }

    /// Exactly `deleted` is absent, and no mark is left for it.
    async fn check_deleted(&self, deleted: &BTreeSet<String>) {
        assert_eq!(&self.absent().await, deleted);
        assert!(self.stored(true).await.is_disjoint(deleted));
        assert!(self.marks().await.is_disjoint(deleted));
        self.check().await;
    }
}

fn unused(src: &Source) -> BTreeSet<String> {
    ids(&[&src.a1, &src.a2, &src.old1])
}

/// T1: a batch deletes the marked contents from the live packs. The commits and the trees
/// stay, and no later maintenance brings a content back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_deletes_the_marked_contents() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let before = front.stored(true).await;
    let done = delete(&front.server.state).await.unwrap();
    assert_eq!(
        (&done["result"], &done["objects"]),
        (&json!("deleted"), &json!(3))
    );
    front.check_deleted(&unused(&src)).await;
    let after = front.stored(true).await;
    assert_eq!(&before - &after, unused(&src));
    assert!(front.stored(false).await.is_superset(&unused(&src)));
    assert!(!front.has(&src.a1) && front.has(&src.c1));

    compact(&front.server.state).await;
    front.check_deleted(&unused(&src)).await;
    assert_eq!(front.stored(true).await, after);
    // A second batch has no work.
    let done = delete(&front.server.state).await.unwrap();
    assert_eq!(done["result"], "not_due");
}

/// A repository of an older version has format 1 and no storage ID. The first batch writes
/// its first record, and each other host must still read the repository.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_keeps_a_repository_of_an_older_version_readable() {
    let src = source();
    let server = step("start", Server::start_with_tweak(tweak))
        .await
        .unwrap();
    let manifest = walgit_proto::v1::Manifest {
        format_version: walgit_proto::WAL_FORMAT_VERSION,
        repo: "o/r".into(),
        object_format: "sha1".into(),
        revision: 1,
        ..Default::default()
    };
    let bytes = prost::Message::encode_to_vec(&manifest);
    let key = format!("repos/o/r/{}", keys::MANIFEST);
    let put = server.store.put_bytes(&key, bytes, PutMode::Create);
    step("put manifest", put).await.unwrap();
    let front = Front {
        handle: open(&server.state).await,
        remote: String::new(),
        server,
    };
    let (main, side) = (format!("{}:{MAIN}", src.c3), format!("{}:{SIDE}", src.s1));
    push(&src, &front.url(), &[&main, &side]).await.unwrap();
    push(&src, &front.url(), &[&format!(":{SIDE}")])
        .await
        .unwrap();
    front.mark(&[]).await;
    assert_eq!(front.marks().await, ids(&[&src.side1]));
    assert_eq!(front.handle.manifest().format_version, 1);

    let done = delete(&front.server.state).await.unwrap();
    assert_eq!(
        (&done["result"], &done["objects"]),
        (&json!("deleted"), &json!(1))
    );
    let host = second_host(&front).await;
    let new = commit_on(src.dir.path(), &src.c3, &[("new.txt", "new")]);
    let url = format!("{}/o/r.git", host.base);
    push(&src, &url, &[&format!("{new}:{MAIN}")]).await.unwrap();
    front.check_deleted(&ids(&[&src.side1])).await;
    assert_eq!(front.ref_at(MAIN), Some(new));
    let format = front.handle.manifest().format_version;
    assert_eq!(format, walgit_proto::WAL_FORMAT_VERSION_ABSENT);
}

/// T10: a fetch and a push bring a deleted content back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_content_can_come_back() {
    let src = source();
    for by_fetch in [true, false] {
        let front = Front::with_marks(&src).await;
        delete(&front.server.state).await.unwrap();
        if by_fetch {
            front.fetch(OTHER, &src.c2, "", &src.c1).await.unwrap();
        } else {
            // Without a common commit, the client sends each content.
            let tip = root(&src, &src.c1);
            push(&src, &front.url(), &[&format!("{tip}:{OTHER}")])
                .await
                .unwrap();
        }
        let back = if by_fetch {
            unused(&src)
        } else {
            ids(&[&src.a1, &src.old1])
        };
        assert_eq!(
            front.absent().await,
            &unused(&src) - &back,
            "fetch: {by_fetch}"
        );
        assert!(front.stored(true).await.is_superset(&back));
        front.check().await;
    }
}

/// A commit without a parent that has the tree of `commit`.
fn root(src: &Source, commit: &str) -> String {
    let tree = format!("{commit}^{{tree}}");
    git(src.dir.path(), &["commit-tree", &tree, "-m", "root"])
}

/// A batch of the second host that waits between its tests and its CAS. Its outputs are
/// live before that.
async fn batch_after<B>(host: &Host, first: impl Future<Output = B>) -> (Value, B) {
    let batch = delete(&host.state);
    let (done, first) = held_at(host, keys::ABSENT_DIR, batch, first).await;
    (done.unwrap(), first)
}

/// C7: the push needs contents that the held batch would delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_before_the_seal_keeps_its_contents() {
    let src = source();
    let new = commit_on(src.dir.path(), &src.c2, &[("new.txt", "new")]);
    for tip in [&src.c2, &new] {
        let front = Front::with_marks(&src).await;
        let host = second_host(&front).await;
        let (url, spec) = (front.url(), format!("{tip}:{OTHER}"));
        let (done, pushed) = batch_after(&host, push(&src, &url, &[&spec])).await;
        pushed.unwrap();
        assert_eq!(done["result"], "not_due", "{done}");
        front.check_deleted(&ids(&[])).await;
        assert!(front.stored(true).await.is_superset(&unused(&src)));
    }
}

/// C8: the held push relies on contents that a batch deletes. It sends no object, or one
/// commit without these contents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_the_seal_does_not_lose_a_content() {
    let src = source();
    let new = commit_on(src.dir.path(), &src.c2, &[("new.txt", "new")]);
    for tip in [&src.c2, &new] {
        let front = Front::with_marks(&src).await;
        let host = second_host(&front).await;
        let url = format!("{}/o/r.git", host.base);
        let spec = format!("{tip}:{OTHER}");
        let specs = [spec.as_str()];
        let pushed = push(&src, &url, &specs);
        let (pushed, done) = in_pair(&host, pushed, delete(&front.server.state)).await;
        assert_eq!(done.unwrap()["objects"], 3);
        let text = pushed.unwrap_err();
        assert!(
            text.contains("missing content for permitted paths"),
            "{text}"
        );
        front.sync().await;
        assert_eq!(front.ref_at(OTHER), None);
        front.check_deleted(&unused(&src)).await;
    }
}

/// C9: the held push sends contents that a batch deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_the_seal_brings_its_contents_back() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let url = format!("{}/o/r.git", host.base);
    let tip = root(&src, &src.c1);
    let spec = format!("{tip}:{OTHER}");
    let specs = [spec.as_str()];
    let pushed = push(&src, &url, &specs);
    let (pushed, done) = in_pair(&host, pushed, delete(&front.server.state)).await;
    assert_eq!(done.unwrap()["objects"], 3);
    pushed.unwrap();
    front.check_deleted(&ids(&[&src.a2])).await;
    assert_eq!(front.ref_at(OTHER), Some(tip));
}

/// C10: the fetch needs one of the contents that the held batch would delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_before_the_seal_keeps_its_contents() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let fetched = front.fetch(OTHER, &src.c2, "", &src.c2);
    let (done, fetched) = batch_after(&host, fetched).await;
    fetched.unwrap();
    assert_eq!(done["objects"], 2, "{done}");
    front.check_deleted(&ids(&[&src.a1, &src.old1])).await;
}

/// C11: the held fetch relies on contents that a batch deletes, so it gets them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_after_the_seal_gets_its_contents() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let body = fetch_body(&front, OTHER, &src.c2, "", &src.c1);
    let fetched = post(&host.base, "content-fetch", &body);
    let (fetched, done) = in_pair(&host, fetched, delete(&front.server.state)).await;
    assert_eq!(done.unwrap()["objects"], 3);
    fetched.unwrap();
    front.check_deleted(&ids(&[])).await;
}

/// C12 and C15: only one batch or compaction runs, and a second batch has no work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_and_a_compaction_do_not_run_together() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let others = async {
        let second = delete(&front.server.state).await.unwrap();
        let packs = front.handle.manifest().packs.clone();
        // With `base`, a compaction waits for the lease.
        let flags = [("force".to_owned(), "1".to_owned())];
        let state = front.server.state.clone();
        let id = RepoId::new("o", "r").unwrap();
        let task = ops::start(state, id, "compact", flags.into()).await;
        let task = task.ok().unwrap();
        assert!(task.wait_done(Duration::from_mins(1)).await);
        let refused = task.outcome().unwrap().unwrap();
        assert!(format!("{refused:?}").contains("lease held"), "{refused:?}");
        front.sync().await;
        assert_eq!(front.handle.manifest().packs, packs, "no compaction ran");
        second
    };
    let (done, second) = batch_after(&host, others).await;
    assert_eq!(
        (&done["objects"], &second["result"]),
        (&json!(3), &json!("lease_held"))
    );
    let second = delete(&front.server.state).await.unwrap();
    assert_eq!(second["result"], "not_due");
    front.check_deleted(&unused(&src)).await;
}

/// C13: a request changes the range of `main`, so it needs one of the contents again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_before_the_seal_changes_the_batch() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let refs = [starts(MAIN, &src.c3, &[&src.c2])];
    let (done, _) = batch_after(&host, front.mark(&refs)).await;
    assert_eq!(done["objects"], 2, "{done}");
    front.check_deleted(&ids(&[&src.a1, &src.old1])).await;
}

/// C14: the held request found contents that a batch deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_after_the_seal_marks_no_absent_content() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let body = mark_body(front.state().await, &[starts(MAIN, &src.c3, &[&src.c3])]);
    let request = post(&host.base, "unused-contents", &body);
    let (marked, done) = in_pair(&host, request, delete(&front.server.state)).await;
    assert_eq!(done.unwrap()["objects"], 3);
    assert_eq!(marked.unwrap()["marked"]["objects"], 0);
    front.check_deleted(&unused(&src)).await;
}

/// C16: each of two pushes removes only its marks, and none comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_pushes_remove_the_marks_of_both() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let (own, other) = (format!("{}/o/r.git", host.base), front.url());
    let specs = [&src.c1, &src.c2].map(|c| root(&src, c));
    let specs = [
        format!("{}:{OTHER}", specs[0]),
        format!("{}:{SIDE}", specs[1]),
    ];
    let (first, second) = ([specs[0].as_str()], [specs[1].as_str()]);
    let pushes = (push(&src, &own, &first), push(&src, &other, &second));
    let (first, second) = in_pair(&host, pushes.0, pushes.1).await;
    first.unwrap();
    second.unwrap();
    assert_eq!(front.marks().await, ids(&[]));
    front.check().await;
}

/// C19: a change of a ref that needs no deleted content does not stop the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_continues_after_a_change_of_another_ref() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let kept = root(&src, &src.c3);
    let url = front.url();
    push(&src, &url, &[&format!("{kept}:{OTHER}")])
        .await
        .unwrap();
    let host = second_host(&front).await;
    let removed = format!(":{OTHER}");
    let (done, pushed) = batch_after(&host, push(&src, &url, &[&removed])).await;
    pushed.unwrap();
    assert_eq!(done["objects"], 3, "{done}");
    front.check_deleted(&unused(&src)).await;
}

/// C22: the held request keeps a range whose contents a batch deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_after_the_seal_cannot_keep_an_absent_content() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let body = mark_body(front.state().await, &[starts(MAIN, &src.c3, &[&src.c1])]);
    let request = post(&host.base, "unused-contents", &body);
    let (marked, done) = in_pair(&host, request, delete(&front.server.state)).await;
    assert_eq!(done.unwrap()["objects"], 3);
    let (status, text) = marked.unwrap_err();
    assert_eq!((status, code(&text)), (409, "content_absent"), "{text}");
    front.check_deleted(&unused(&src)).await;
}

/// T9: a batch keeps the reason and the size of a content that was refused before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_keeps_the_refusals_of_the_record() {
    let src = source();
    let front = Front::with_state(&src).await;
    let binary = commit_on(src.dir.path(), &src.c3, &[("b.bin", "\0binary")]);
    push(&src, &front.remote, &[&format!("{binary}:{SIDE}")])
        .await
        .unwrap();
    let host = second_host_with(&front, |c| c.contents.text_only = true).await;
    let body = fetch_body(&front, SIDE, &binary, "", &binary);
    post(&host.base, "content-fetch", &body).await.unwrap();
    let refused = async || {
        front.sync().await;
        let record = front.handle.load_absent(&front.handle.manifest()).await;
        record.unwrap().unwrap().refused.clone()
    };
    let before = refused().await;
    assert_eq!(before.len(), 1);
    let refs = [
        starts(MAIN, &src.c3, &[&src.c3]),
        starts(SIDE, &binary, &[&binary]),
    ];
    front.mark(&refs).await;
    assert_eq!(delete(&host.state).await.unwrap()["objects"], 3);
    assert_eq!(refused().await, before);
    let absent = blob(src.dir.path(), &binary, "b.bin");
    assert_eq!(front.absent().await, &unused(&src) | &ids(&[&absent]));
}

/// T13: after the second period, no object of the store and no cache has a deleted content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bytes_leave_the_store_and_an_idle_host() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let idle = second_host(&front).await;
    let batch = second_host_with(&front, |c| {
        c.maintenance.deleted_contents_retention = Duration::from_millis(1);
    });
    delete(&batch.await.state).await.unwrap();
    let copy = open_quiet(&idle.state).await;
    let has = |id: &str| {
        let out = try_git(copy.local().path(), &["cat-file", "-e", id], "");
        out.status.success()
    };
    assert!(has(&src.a1), "the idle host still has its old packs");
    front.sync().await;
    let report = front.handle.expire_packs().await.unwrap();
    assert!(report.purged > 0 && report.remaining == 0);
    assert!(front.stored(false).await.is_disjoint(&unused(&src)));
    let waiting = step("pass", idle.state.registry.remove_ended_packs()).await;
    assert_eq!(waiting.unwrap(), 0);
    assert!(unused(&src).iter().all(|id| !has(id)));
    front.check_deleted(&unused(&src)).await;
}

/// The handle without a sync.
async fn open_quiet(state: &Arc<AppState>) -> Arc<RepoHandle> {
    let id = RepoId::new("o", "r").unwrap();
    step("open", state.registry.open(&id)).await.unwrap()
}

/// T14: a killed `git` ends the batch without a change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_git_process_deletes_nothing() {
    let Some(hook) = git_script("a_stopped_git_process_deletes_nothing") else {
        return;
    };
    let src = source();
    let front = Front::with_marks(&src).await;
    let before = front.manifest_bytes().await;
    for arg in ["rev-list", "pack-objects"] {
        for action in ["kill -KILL $$", "exit 1"] {
            std::fs::write(&hook, on(arg, action)).unwrap();
            let done = delete(&front.server.state).await;
            std::fs::write(&hook, ":").unwrap();
            assert!(done.is_err(), "{arg}: {done:?}");
            assert_eq!(front.manifest_bytes().await, before, "{arg}");
        }
    }
    delete(&front.server.state).await.unwrap();
    front.check_deleted(&unused(&src)).await;
}

impl Front {
    /// Replaces the marks. Each ID gets a mark with its time in seconds.
    async fn set_marks(&self, marks: &[(&String, i64)]) {
        let mut groups = std::collections::BTreeMap::<i64, BTreeSet<Vec<u8>>>::new();
        for (id, seconds) in marks {
            let id = walgit_git::ObjectId::from_hex(id.as_bytes()).unwrap();
            groups
                .entry(*seconds)
                .or_default()
                .insert(id.as_slice().to_vec());
        }
        let groups = groups.into_iter().map(|(seconds, ids)| UnusedGroup {
            unused_at: Some(prost_types::Timestamp { seconds, nanos: 0 }),
            oids: ids.into_iter().flatten().collect::<Vec<u8>>().into(),
        });
        let file = UnusedBlobs {
            version: 1,
            object_format: "sha1".into(),
            groups: groups.collect(),
        };
        let bytes = prost::Message::encode_to_vec(&file);
        let (key, size) = (keys::unused_blobs_key(&bytes), bytes.len() as u64);
        let store = self.handle.store();
        store
            .put_bytes(&key, bytes, PutMode::Overwrite)
            .await
            .unwrap();
        let changed = self.handle.change_manifest(|m| {
            let descriptor = m.unused_blobs.as_mut().unwrap();
            descriptor.key.clone_from(&key);
            (descriptor.size, descriptor.count) = (size, marks.len() as u64);
            true
        });
        assert!(changed.await.unwrap());
    }

    /// The checksums of the live packs.
    async fn live(&self) -> BTreeSet<String> {
        self.sync().await;
        let manifest = self.handle.manifest();
        manifest.packs.iter().map(|p| p.checksum.clone()).collect()
    }
}

/// A mark that is not old enough stays, also if a batch deletes an older one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_deletes_only_the_contents_whose_delay_is_over() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let now = walgit_proto::time::now().seconds;
    let marks = [(&src.a1, now - 7200), (&src.a2, now), (&src.old1, now)];
    front.set_marks(&marks).await;
    let host = second_host_with(&front, |c| {
        c.maintenance.unused_contents_delay = Duration::from_hours(1);
    });
    let host = host.await;
    let done = delete(&host.state).await.unwrap();
    assert_eq!(done["objects"], 1, "{done}");
    front.check_deleted(&ids(&[&src.a1])).await;
    assert_eq!(front.marks().await, ids(&[&src.a2, &src.old1]));
    assert_eq!(delete(&host.state).await.unwrap()["result"], "not_due");
}

/// A mark on a needed content is a fault of another part. A batch removes only the mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_keeps_a_needed_content_with_a_mark() {
    let src = source();
    let front = Front::with_marks(&src).await;
    front
        .set_marks(&[(&src.a1, 1), (&src.a3, 1), (&src.x1, 2)])
        .await;
    let done = delete(&front.server.state).await.unwrap();
    assert_eq!(done["objects"], 1, "{done}");
    front.check_deleted(&ids(&[&src.a1])).await;
    assert_eq!(front.marks().await, ids(&[]));
    assert!(front.has(&src.a3) && front.has(&src.x1));
}

/// Another live pack gets a deleted content while the batch waits at its CAS. A repeat of
/// the seal cannot succeed, so the batch makes new packs at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_pack_with_a_deleted_content_starts_the_batch_again() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let scratch = tempfile::tempdir().unwrap();
    let extra = blob(src.dir.path(), &src.s1, "side.txt");
    let list = format!("{}\n{extra}\n", src.a1);
    let base = scratch.path().join("pack");
    let made = try_git(
        src.dir.path(),
        &["pack-objects", "-q", base.to_str().unwrap()],
        &list,
    );
    let checksum = String::from_utf8(made.stdout).unwrap().trim().to_owned();
    let path = scratch.path().join(format!("pack-{checksum}.pack"));
    let size = |path: &Path| std::fs::metadata(path).unwrap().len();
    let manifest = front.handle.manifest();
    let pack = walgit_proto::v1::PackRef {
        checksum: checksum.clone(),
        pack_size: size(&path),
        idx_size: size(&path.with_extension("idx")),
        object_count: 2,
        published_at: Some(walgit_proto::time::now()),
        ref_policy: manifest.packs[0].ref_policy.clone(),
        pack_groups: manifest.packs[0].pack_groups.clone(),
        audience: manifest.packs[0].audience,
        ..Default::default()
    };
    let class = walgit_wal::PackClassification::from_pack(&pack);
    let count = || host.link.stats().ops.load(Ordering::Relaxed);
    let (done, (live, before)) = batch_after(&host, async {
        let publish = front.handle.publish_prepared_pack(&path, &pack, class, &[]);
        publish.await.unwrap();
        (front.live().await, count())
    })
    .await;
    assert!(live.contains(&checksum));
    let requests = count() - before;
    assert_eq!(done["objects"], 3, "{done}");
    assert!(!front.live().await.contains(&checksum));
    front.check_deleted(&unused(&src)).await;
    // 32 requests. Repeats of the seal before the new packs need 52.
    assert!(requests < 42, "{requests} requests");
}

/// The bytes of a deleted pack can still go away, so a batch with an equal output gives it
/// another checksum.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_never_makes_a_deleted_pack_live() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let host = second_host(&front).await;
    let before = front.live().await;
    // The outputs are live, and the batch is before its CAS.
    let (stopped, outputs) = held_at(&host, keys::ABSENT_DIR, delete(&host.state), async {
        let outputs = &front.live().await - &before;
        let changed = front.handle.change_manifest(|m| {
            m.packs.retain(|p| !outputs.contains(&p.checksum));
            for checksum in &outputs {
                m.retired_packs.push(walgit_proto::v1::RetiredPack {
                    checksum: checksum.clone(),
                    delete_after: Some(walgit_proto::time::now()),
                    deleted: true,
                    ..Default::default()
                });
            }
            true
        });
        assert!(changed.await.unwrap());
        outputs
    })
    .await;
    assert!(!outputs.is_empty());
    stopped.unwrap_err();
    let done = delete(&host.state).await.unwrap();
    assert_eq!(done["objects"], 3, "{done}");
    assert!(front.live().await.is_disjoint(&outputs));
    front.check_deleted(&unused(&src)).await;
}

/// T15: more marks than one batch can delete need more batches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn several_batches_delete_all_marked_contents() {
    let src = source();
    let front = Front::with_state(&src).await;
    front.fetch(SIDE, &src.s1, "", &src.s1).await.unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c3])]).await;
    let all = &unused(&src) | &ids(&[&src.side1]);
    assert_eq!(front.marks().await, all);
    let host = second_host_with(&front, |c| {
        c.maintenance.unused_batch_bytes = bytesize::ByteSize::b(1);
    });
    let host = host.await;
    let mut batches = 0;
    while delete(&host.state).await.unwrap()["result"] == "deleted" {
        batches += 1;
        let (marks, absent) = (front.marks().await, front.absent().await);
        assert_eq!(&marks | &absent, all);
        assert!(marks.is_disjoint(&absent));
    }
    assert!(batches > 1, "{batches}");
    front.check_deleted(&all).await;
}

/// T24: a reader keeps a loose object that the record names, and a new reader never waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loose_object_goes_without_a_wait_for_a_reader() {
    let src = source();
    let front = Front::with_marks(&src).await;
    delete(&front.server.state).await.unwrap();
    front.sync().await;
    let text = src.dir.path().join("loose");
    std::fs::write(&text, "a1\n").unwrap();
    let args = ["hash-object", "-w", text.to_str().unwrap()];
    assert_eq!(git(front.handle.local().path(), &args), src.a1);
    let registry = &front.server.state.registry;

    let reader = front.handle.sync_full().await.unwrap();
    let pass = step("pass", registry.remove_ended_packs()).await;
    assert_eq!(pass.unwrap(), 1);
    assert!(front.has(&src.a1));
    drop(step("new reader", front.handle.sync_full()).await.unwrap());
    drop(reader);
    let pass = step("pass", registry.remove_ended_packs()).await;
    assert_eq!(pass.unwrap(), 0);
    assert!(!front.has(&src.a1));
}

/// C18: an upstream has a ref that needs contents with a mark. The follow round is held, or
/// it runs before the seal of a held batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_beside_a_batch_loses_no_content() {
    let src = source();
    for batch_first in [true, false] {
        // A follow needs a repository without a record, so all refs come from pushes.
        let front = front(&src).await;
        for tip in [&src.c3, &root(&src, &src.c3)] {
            let spec = format!("{tip}:{MAIN}");
            push(&src, &front.url(), &[&spec]).await.unwrap();
        }
        front.mark(&[]).await;
        assert_eq!(front.marks().await, unused(&src));
        assert_eq!(front.handle.manifest().absent_blobs, None);
        let spec = format!("{}:{OTHER}", src.c2);
        push(&src, &front.remote, &[&spec]).await.unwrap();
        let follows = second_host_with(&front, |c| {
            c.server.roles = vec![walgit_config::Role::Serve, walgit_config::Role::Maintain];
            c.upstream.git = Some(front.remote.clone());
            c.upstream.follow = vec![OTHER.into()];
        });
        let follows = follows.await;
        let round = walgit_server::follow::run_pass(&follows.state);
        if batch_first {
            let (round, done) = in_pair(&follows, round, delete(&front.server.state)).await;
            assert_eq!(done.unwrap()["objects"], 3);
            assert_eq!(round.unwrap().failed, 1);
            front.sync().await;
            assert_eq!(front.ref_at(OTHER), None);
            front.check_deleted(&unused(&src)).await;
        } else {
            let host = second_host(&front).await;
            let (done, round) = batch_after(&host, round).await;
            assert_eq!(round.unwrap().published, 1);
            assert_eq!(done["result"], "not_due", "{done}");
            front.sync().await;
            assert_eq!(front.ref_at(OTHER).as_ref(), Some(&src.c2));
            front.check_deleted(&ids(&[])).await;
        }
    }
}

/// A batch that stops before each of its writes, or whose CAS gets no answer, gives the
/// same result as a batch without a stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_host_completes_a_stopped_batch() {
    let src = source();
    let whole = Front::with_marks(&src).await;
    delete(&whole.server.state).await.unwrap();
    let expected = whole.stored(true).await;
    // The output, its publish, the record and the seal.
    for writes in [
        &["wal/"][..],
        &[keys::MANIFEST],
        &[keys::ABSENT_DIR],
        &[keys::ABSENT_DIR, "log/"],
        &[keys::ABSENT_DIR, keys::MANIFEST],
    ] {
        let front = Front::with_marks(&src).await;
        let host = second_host(&front).await;
        let mut gate = host.link.gate_next("put", writes[0]);
        let id = RepoId::new("o", "r").unwrap();
        let task = ops::start(host.state.clone(), id, "delete-unused", [].into()).await;
        let task = task.ok().unwrap();
        for (n, key) in writes.iter().enumerate() {
            step(key, gate.entered()).await;
            if let Some(next) = writes.get(n + 1) {
                let next = host.link.gate_next("put", next);
                gate.release();
                gate = next;
            }
        }
        assert!(task.interrupt());
        assert!(task.wait_done(Duration::from_mins(1)).await);
        assert_eq!(front.marks().await, unused(&src), "{writes:?}");
        // The lease of a stopped host ends after its time.
        let lease = keys::lease_key("compact");
        front.handle.store().delete(&lease, None).await.unwrap();
        delete(&front.server.state).await.unwrap();
        front.check_deleted(&unused(&src)).await;
        assert_eq!(front.stored(true).await, expected, "{writes:?}");
    }
}

/// T9: a present content that the rule refuses later has no reason. A batch deletes it and
/// keeps the reason of another content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_deletes_a_refused_content() {
    let src = source();
    let dir = src.dir.path();
    let front = Front::with_state(&src).await;
    let old = commit_on(dir, &src.c3, &[("b.bin", "\0binary")]);
    let new = commit_on(dir, &old, &[("c.bin", "\0other")]);
    let (present, absent) = (blob(dir, &old, "b.bin"), blob(dir, &new, "c.bin"));
    let specs = [format!("{old}:{SIDE}"), format!("{new}:{OTHER}")];
    push(&src, &front.remote, &[&specs[0], &specs[1]])
        .await
        .unwrap();
    front.fetch(SIDE, &old, "", &old).await.unwrap();
    let host = second_host_with(&front, |c| c.contents.text_only = true).await;
    let body = fetch_body(&front, OTHER, &new, "", &new);
    post(&host.base, "content-fetch", &body).await.unwrap();
    assert!(front.stored(true).await.contains(&present));
    let refused = async || {
        front.sync().await;
        let record = front.handle.load_absent(&front.handle.manifest()).await;
        record.unwrap().unwrap().refused.clone()
    };
    let before = refused().await;
    let names: Vec<_> = before.keys().map(ToString::to_string).collect();
    assert_eq!(names, [absent.as_str()]);
    let specs = [format!(":{SIDE}"), format!(":{OTHER}")];
    push(&src, &front.url(), &[&specs[0], &specs[1]])
        .await
        .unwrap();
    front.mark(&[starts(MAIN, &src.c3, &[&src.c1])]).await;
    assert_eq!(front.marks().await, ids(&[&present]));
    assert_eq!(delete(&host.state).await.unwrap()["objects"], 1);
    assert_eq!(refused().await, before);
    front.check_deleted(&ids(&[&present, &absent])).await;
}

/// T15: without space for the new packs, a batch changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_without_space_changes_nothing() {
    let src = source();
    let front = Front::with_marks(&src).await;
    let changed = front.handle.change_manifest(|m| {
        m.packs[0].pack_size = 1 << 60;
        true
    });
    assert!(changed.await.unwrap());
    let before = front.manifest_bytes().await;
    let error = delete(&front.server.state).await.unwrap_err();
    assert!(error.contains("no space for new packs"), "{error}");
    assert_eq!(front.manifest_bytes().await, before);
}

/// A batch that fails in each pass must not stop the audit of its repository.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_does_not_stop_the_audit() {
    let src = source();
    for damaged in [false, true] {
        let front = Front::with_marks(&src).await;
        // This host reads the packs before the damage.
        let host = second_host_with(&front, |c| {
            c.packs.enabled = false;
            c.maintenance.checkpoints = false;
        })
        .await;
        if damaged {
            let marks = front.handle.manifest().unused_blobs.clone().unwrap();
            let put = front
                .handle
                .store()
                .put_bytes(&marks.key, "x", PutMode::Overwrite);
            put.await.unwrap();
        } else {
            let changed = front.handle.change_manifest(|m| {
                m.packs[0].pack_size = 1 << 60;
                true
            });
            assert!(changed.await.unwrap());
        }
        let id = RepoId::new("o", "r").unwrap();
        let unit = walgit_server::maintain::next_unit(&host.state, &id).await;
        assert_eq!(unit.unwrap(), Unit::DeleteUnused, "damaged: {damaged}");
        let pass = walgit_server::maintain::run_pass(&host.state);
        let report = step("pass", pass).await.unwrap();
        assert!(report.skipped > 0, "the batch did not fail: {report:?}");
        let audit = front.handle.store().get_bytes(keys::FSCK).await.unwrap();
        assert!(audit.is_some(), "no audit, damaged: {damaged}");
        assert!(front.handle.manifest().unused_blobs.is_some());
    }
}

/// A new local copy after a batch has no deleted content, and no error follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_local_copy_has_no_deleted_content() {
    let src = source();
    let front = Front::with_marks(&src).await;
    delete(&front.server.state).await.unwrap();
    let id = RepoId::new("o", "r").unwrap();
    let state = front.server.state.clone();
    let task = ops::start(state, id, "rematerialize", [].into()).await;
    let task = task.ok().unwrap();
    assert!(task.wait_done(Duration::from_mins(1)).await);
    task.outcome().unwrap().unwrap();
    front.check_deleted(&unused(&src)).await;
    assert!(unused(&src).iter().all(|id| !front.has(id)));
}

/// A batch does not start with a record or marks that it cannot read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_file_deletes_nothing() {
    let src = source();
    for of_marks in [true, false] {
        let front = Front::with_marks(&src).await;
        if !of_marks {
            // The first batch writes a record. Then `a3` gets a mark.
            delete(&front.server.state).await.unwrap();
            let spec = format!("+{}:{MAIN}", root(&src, &src.s1));
            push(&src, &front.url(), &[&spec]).await.unwrap();
            front.mark(&[]).await;
            assert!(!front.marks().await.is_empty());
        }
        let manifest = front.handle.manifest();
        let key = if of_marks {
            manifest.unused_blobs.as_ref().unwrap().key.clone()
        } else {
            manifest.absent_blobs.as_ref().unwrap().key.clone()
        };
        let store = front.handle.store();
        let put = store.put_bytes(&key, b"damaged".to_vec(), PutMode::Overwrite);
        step("damage", put).await.unwrap();
        let before = front.manifest_bytes().await;
        // The first host has the decoded files in memory.
        let host = second_host(&front).await;
        delete(&host.state).await.unwrap_err();
        assert_eq!(front.manifest_bytes().await, before, "{of_marks}");
    }
}
