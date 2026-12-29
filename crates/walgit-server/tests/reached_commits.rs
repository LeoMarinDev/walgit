// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

//! `POST /{owner}/{repo}/api/reached-commits`.

mod harness;

use futures::StreamExt;
use harness::{Server, TestRepo, fifo_writer, git_in};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use walgit_store::ObjectStore;
use walgit_store::fault::{FaultPlan, FaultStore};

type TestResult = anyhow::Result<()>;

async fn call(server: &Server, body: &Value) -> anyhow::Result<(u16, String)> {
    let answer = post(&server.base_url, "r", body).await?;
    Ok((answer.status, answer.text))
}

struct Answer {
    status: u16,
    retry_after: Option<String>,
    text: String,
}

async fn post(base_url: &str, repo: &str, body: &Value) -> anyhow::Result<Answer> {
    let url = format!("{base_url}/o/{repo}/api/reached-commits");
    let resp = reqwest::Client::new().post(url).json(body).send().await?;
    let retry_after = resp.headers().get("retry-after");
    Ok(Answer {
        status: resp.status().as_u16(),
        retry_after: retry_after.map(|v| v.to_str().unwrap().to_owned()),
        text: resp.text().await?,
    })
}

/// Another host on the store of a server, with its own link to the store.
struct Host {
    base_url: String,
    link: Arc<FaultStore>,
    state: Arc<walgit_server::AppState>,
    _cache: tempfile::TempDir,
}

async fn behind_link(
    server: &Server,
    tweak: impl FnOnce(&mut walgit_config::Config),
) -> anyhow::Result<Host> {
    let cache = tempfile::tempdir()?;
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    tweak(&mut cfg);
    let link = FaultStore::new(server.store.clone(), "host", 1);
    let state = walgit_server::AppState::new(Arc::new(cfg), link.clone()).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let app = walgit_server::router(state.clone())
        .into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(Host {
        base_url,
        link,
        state,
        _cache: cache,
    })
}

const REPOS: [&str; 4] = ["r0", "r1", "r2", "r3"];
/// For a test that uses all places of the process.
static ALL_PLACES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Pushes one history to `repos`, and gives its last commit.
async fn push_to(server: &Server, repos: &[&str]) -> anyhow::Result<(TestRepo, String)> {
    let source = TestRepo::synthetic(3, 1)?;
    for repo in repos {
        server.put_repo("o", repo).await?;
        let url = server.repo_url("o", repo);
        git_in(&source, &["push", "-q", &url, "HEAD:refs/heads/main"])?;
    }
    let head = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    Ok((source, head))
}

/// Repeats `look` until it gives a value.
async fn until<T>(mut look: impl FnMut() -> Option<T>) -> anyhow::Result<T> {
    let found = async {
        loop {
            if let Some(value) = look() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    Ok(tokio::time::timeout(Duration::from_secs(20), found).await?)
}

async fn ask(server: &Server, refs: &[&str], commits: &[&str]) -> anyhow::Result<Vec<String>> {
    let (status, text) = call(server, &json!({ "refs": refs, "commits": commits })).await?;
    anyhow::ensure!(status == 200, "{status}: {text}");
    let answer: Value = serde_json::from_str(&text)?;
    Ok(serde_json::from_value(answer["reached"].clone())?)
}

fn commit(src: &Path, text: &str) -> anyhow::Result<String> {
    git_in(src, &["commit", "-q", "--allow-empty", "-m", text])?;
    Ok(git_in(src, &["rev-parse", "HEAD"])?.trim().to_owned())
}

fn reader(token: &str) -> walgit_config::StaticToken {
    walgit_config::StaticToken {
        principal: "reader".into(),
        token: token.into(),
        token_env: None,
        write: false,
        admin: false,
    }
}

const BOTH: [&str; 2] = ["refs/heads/", "refs/tags/"];
const UNKNOWN: &str = "1111111111111111111111111111111111111111";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_ref_kind_has_its_answer() -> TestResult {
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let repo = TestRepo::synthetic(3, 1)?;
    let src: &Path = &repo;
    let url = big.repo_url("o", "r");
    let push = |specs: &[&str]| {
        let mut args = vec!["push", "-q", "-f", url.as_str()];
        args.extend(specs);
        git_in(src, &args)
    };
    let root = git_in(src, &["rev-list", "--max-parents=0", "HEAD"])?;
    let root = root.trim();
    let main = git_in(src, &["rev-parse", "HEAD"])?.trim().to_owned();
    let old = commit(src, "only main-old")?;
    push(&[
        &format!("{main}:refs/heads/main"),
        "HEAD:refs/heads/main-old",
    ])?;
    let tagged = commit(src, "only a tag")?;
    git_in(src, &["tag", "-a", "v1", "-m", "v1"])?;
    push(&["refs/tags/v1"])?;
    let private = commit(src, "only private")?;
    push(&["HEAD:refs/private/x"])?;
    git_in(src, &["reset", "-q", "--hard", &main])?;
    let gone = commit(src, "deleted branch")?;
    push(&["HEAD:refs/heads/gone"])?;
    push(&[":refs/heads/gone"])?;
    let small = big
        .start_sibling_with(|cfg| cfg.cache.max_bytes = bytesize::ByteSize::b(1))
        .await?;
    for server in [&big, &small] {
        let all = [root, &main, &old, &tagged, &private, &gone, UNKNOWN];
        assert_eq!(
            ask(server, &BOTH, &all).await?,
            [root, &main, &old, &tagged]
        );
        assert_eq!(
            ask(server, &["refs/heads/main"], &all).await?,
            [root, &main]
        );
        assert_eq!(
            ask(server, &["refs/tags/v1"], &[&tagged]).await?,
            [tagged.as_str()]
        );
        assert!(ask(server, &["refs/heads/absent"], &all).await?.is_empty());
        assert!(ask(server, &["refs/heads/"], &[&tagged]).await?.is_empty());
        assert_eq!(
            ask(server, &["refs/private/"], &[&private]).await?,
            [private.as_str()]
        );
    }
    assert!(!small.registry_has_packs("o", "r").await);
    // A push is visible in the next answer.
    push(&[&format!("{gone}:refs/heads/new")])?;
    for server in [&big, &small] {
        assert_eq!(ask(server, &BOTH, &[&gone]).await?, [gone.as_str()]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damage_and_limits_are_errors() -> TestResult {
    let server = Server::start_with_tweak(|cfg| cfg.git.commit_graph = false).await?;
    server.put_repo("o", "r").await?;
    let repo = TestRepo::synthetic(3, 1)?;
    let src: &Path = &repo;
    let head = git_in(src, &["rev-parse", "HEAD"])?.trim().to_owned();
    git_in(
        src,
        &[
            "push",
            "-q",
            &server.repo_url("o", "r"),
            "HEAD:refs/heads/main",
        ],
    )?;
    assert_eq!(ask(&server, &BOTH, &[&head]).await?, [head.as_str()]);
    let bad = [
        (
            json!({ "refs": BOTH, "commits": vec![UNKNOWN; 10_001] }),
            413,
        ),
        (
            json!({ "refs": vec!["refs/heads/x"; 1001], "commits": [] }),
            413,
        ),
        (json!({ "refs": [], "commits": [head] }), 400),
        (json!({ "refs": ["refs/"], "commits": [head] }), 400),
        (json!({ "refs": ["main"], "commits": [head] }), 400),
        (json!({ "refs": BOTH, "commits": ["abc"] }), 400),
        (
            json!({ "refs": BOTH, "commits": [head], "timeout_seconds": 61 }),
            400,
        ),
        (json!({ "refs": BOTH, "commits": [head], "other": 1 }), 400),
    ];
    for (body, status) in bad {
        let (got, text) = call(&server, &body).await?;
        assert_eq!(got, status, "{text}");
        assert!(!text.contains("reached\":"), "{text}");
    }
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    for entry in std::fs::read_dir(handle.local().path().join("objects/pack"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "idx") {
            std::fs::remove_file(&path)?;
            std::fs::write(&path, "garbage")?;
        }
    }
    // The object database opened the good index. A new process sees the damaged one.
    handle.local().refresh()?;
    let (status, text) = call(&server, &json!({ "refs": BOTH, "commits": [head] })).await?;
    assert_eq!(status, 500, "{text}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moved_and_staged_refs() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let repo = TestRepo::synthetic(3, 1)?;
    let src: &Path = &repo;
    let url = server.repo_url("o", "r");
    let base = git_in(src, &["rev-parse", "HEAD"])?.trim().to_owned();
    let old = commit(src, "before the force push")?;
    git_in(src, &["push", "-q", &url, "HEAD:refs/heads/main"])?;
    assert_eq!(ask(&server, &BOTH, &[&old]).await?, [old.as_str()]);
    git_in(src, &["reset", "-q", "--hard", &base])?;
    let new = commit(src, "after the force push")?;
    git_in(src, &["push", "-q", "-f", &url, "HEAD:refs/heads/main"])?;
    let staged = commit(src, "staged")?;
    git_in(src, &["push", "-q", &url, "HEAD:refs/staging/heads/main"])?;
    let all = [old.as_str(), &new, &staged, &new];
    assert_eq!(ask(&server, &BOTH, &all).await?, [new.as_str()]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_and_store_failure() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let repo = TestRepo::synthetic(3, 1)?;
    let src: &Path = &repo;
    let head = git_in(src, &["rev-parse", "HEAD"])?.trim().to_owned();
    git_in(
        src,
        &[
            "push",
            "-q",
            &server.repo_url("o", "r"),
            "HEAD:refs/heads/main",
        ],
    )?;
    let body = json!({ "refs": BOTH, "commits": [head] });
    let closed = server
        .start_sibling_with(|cfg| {
            cfg.server.auth.mode = walgit_config::AuthMode::Token;
            cfg.server.auth.anonymous_read = false;
            cfg.server.auth.tokens = vec![reader("secret")];
        })
        .await?;
    assert_eq!(call(&closed, &body).await?.0, 401);
    let url = format!("{}/o/r/api/reached-commits", closed.base_url);
    let request = reqwest::Client::new().post(&url).bearer_auth("secret");
    assert_eq!(request.json(&body).send().await?.status().as_u16(), 200);
    let absent = format!("{}/o/none/api/reached-commits", server.base_url);
    let request = reqwest::Client::new().post(&absent).json(&body);
    assert_eq!(request.send().await?.status().as_u16(), 404);

    // The packs are gone from the store, and this host has no copy.
    let mut keys = server.store.list("", None);
    let mut packs = 0;
    while let Some(entry) = keys.next().await {
        let key = entry?.key;
        if Path::new(&key).extension().is_some_and(|e| e == "pack") {
            server.store.delete(&key, None).await?;
            packs += 1;
        }
    }
    assert!(packs > 0);
    let small = server
        .start_sibling_with(|cfg| cfg.cache.max_bytes = bytesize::ByteSize::b(1))
        .await?;
    let (status, text) = call(&small, &body).await?;
    assert!(status >= 500, "{status}: {text}");
    Ok(())
}

#[test]
fn a_hung_read_gives_its_place_back() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(async { tokio::spawn(hung_reads()).await });
    // The usual end of a runtime waits for its blocking threads. If a read does not end, the
    // test must fail and not hang.
    runtime.shutdown_background();
    result?
}

async fn hung_reads() -> TestResult {
    let _all = ALL_PLACES.lock().await;
    let server = Server::start().await?;
    let (_source, head) = push_to(&server, &REPOS).await?;
    let host = behind_link(&server, |cfg| {
        cfg.cache.max_bytes = bytesize::ByteSize::b(1);
    })
    .await?;
    let body =
        |seconds: u64| json!({ "refs": BOTH, "commits": [head], "timeout_seconds": seconds });
    let absent = json!({ "refs": BOTH, "commits": [UNKNOWN] });
    for repo in REPOS {
        // This opens the repository, but reads no pack.
        assert_eq!(post(&host.base_url, repo, &absent).await?.status, 200);
    }
    let hang = FaultPlan {
        p_hang: 1.0,
        ..FaultPlan::default()
    };
    host.link.set(hang.with_only(&[".pack"]));
    let hangs = |n: u64| (host.link.stats().hang.load(Ordering::Relaxed) >= n).then_some(());
    let start = |seconds: u64| {
        REPOS.map(|repo| {
            let (url, body) = (host.base_url.clone(), body(seconds));
            tokio::spawn(async move { post(&url, repo, &body).await })
        })
    };

    let calls = start(60);
    until(|| hangs(4)).await?;
    let full = post(&server.base_url, "r0", &body(1)).await?;
    assert_eq!(full.status, 504, "{}", full.text);
    for call in calls {
        // This closes the connection.
        call.abort();
    }
    let free = post(&server.base_url, "r0", &body(5)).await?;
    assert_eq!(free.status, 200, "after the close: {}", free.text);

    let calls = start(2);
    until(|| hangs(8)).await?;
    for call in calls {
        assert_eq!(call.await??.status, 504);
    }
    let free = post(&server.base_url, "r0", &body(5)).await?;
    assert_eq!(free.status, 200, "after the time limit: {}", free.text);
    host.link.heal();
    let healed = post(&host.base_url, "r0", &body(10)).await?;
    assert_eq!(healed.status, 200, "{}", healed.text);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_error_that_a_retry_corrects() -> TestResult {
    let server = Server::start().await?;
    let (_source, head) = push_to(&server, &["r"]).await?;
    let host = behind_link(&server, |cfg| {
        cfg.cache.max_bytes = bytesize::ByteSize::b(1);
    })
    .await?;
    let absent = json!({ "refs": BOTH, "commits": [UNKNOWN] });
    assert_eq!(post(&host.base_url, "r", &absent).await?.status, 200);
    let body = json!({ "refs": BOTH, "commits": [head] });
    for key in [".pack", "manifest.pb"] {
        let refused = FaultPlan {
            p_err_before: 1.0,
            ..FaultPlan::default()
        };
        host.link.set(refused.with_only(&[key]));
        let answer = post(&host.base_url, "r", &body).await?;
        assert_eq!(answer.status, 503, "{key}: {}", answer.text);
        assert_eq!(answer.retry_after.as_deref(), Some("15"), "{key}");
    }
    host.link.heal();
    assert_eq!(post(&host.base_url, "r", &body).await?.status, 200);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_between_the_sync_and_the_refs() -> TestResult {
    let server = Server::start().await?;
    let (source, head) = push_to(&server, &["r"]).await?;
    let host = behind_link(&server, |cfg| cfg.wal.prefetch_packs = false).await?;
    let body = json!({ "refs": BOTH, "commits": [head] });
    assert_eq!(post(&host.base_url, "r", &body).await?.status, 200);
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = host.state.registry.open(&id).await?;

    let new = commit(&source, "between")?;
    let first = host.link.gate_next("get", "manifest.pb");
    let url = host.base_url.clone();
    let body = json!({ "refs": BOTH, "commits": [new] });
    let call = tokio::spawn(async move { post(&url, "r", &body).await });
    first.entered().await;
    // This sync waits for the lock of the first one, and it gets the lock before the walk
    // can read the refs.
    let mut sync = Box::pin(async move { handle.sync_refs().await.map(drop) });
    assert!(futures::poll!(&mut sync).is_pending());
    let second = host.link.gate_next("get", "manifest.pb");
    first.release();
    let sync = tokio::spawn(sync);
    second.entered().await;
    let url = server.repo_url("o", "r");
    git_in(&source, &["push", "-q", &url, "HEAD:refs/heads/main"])?;
    second.release();
    sync.await??;
    // The refs name the new commit, but the first sync did not bring its pack.
    let answer = call.await??;
    assert_eq!(answer.status, 200, "{}", answer.text);
    assert!(answer.text.contains(&new), "{}", answer.text);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_keeps_its_packs_and_its_place() -> TestResult {
    let _all = ALL_PLACES.lock().await;
    let server = Server::start_with_tweak(|cfg| {
        cfg.cache.max_bytes = bytesize::ByteSize::b(0);
        cfg.cache.evict_idle_after = Duration::ZERO;
        // The commit-graph task of a push also keeps the packs.
        cfg.git.commit_graph = false;
    })
    .await?;
    let (_source, head) = push_to(&server, &REPOS).await?;
    let other = Server::start().await?;
    push_to(&other, &["r"]).await?;
    let body =
        |seconds: u64| json!({ "refs": BOTH, "commits": [head], "timeout_seconds": seconds });
    let mut fifos = Vec::new();
    for repo in REPOS {
        assert_eq!(post(&server.base_url, repo, &body(10)).await?.status, 200);
        let id = walgit_git::RepoId::new("o", repo)?;
        let handle = server.state.registry.open(&id).await?;
        let dir = handle.local().path().join("objects/info/commit-graphs");
        std::fs::create_dir_all(&dir)?;
        // The walk reads this file first, and waits until its writer closes it.
        let fifo = dir.join("commit-graph-chain");
        let made = std::process::Command::new("mkfifo").arg(&fifo).status()?;
        anyhow::ensure!(made.success(), "mkfifo {}", fifo.display());
        fifos.push(fifo);
    }
    let calls = REPOS.map(|repo| {
        let (url, body) = (server.base_url.clone(), body(2));
        tokio::spawn(async move { post(&url, repo, &body).await })
    });
    let mut writers = Vec::new();
    for fifo in &fifos {
        writers.push(until(|| fifo_writer(fifo).unwrap()).await?);
    }
    for call in calls {
        let answer = call.await??;
        assert_eq!(answer.status, 504, "{}", answer.text);
        assert!(answer.text.starts_with("limit_exceeded"), "{}", answer.text);
    }
    // The callers are gone, but the walks still run.
    let report = server.state.registry.evict_idle().await?;
    assert_eq!(report.evicted, 0, "{report:?}");
    let full = post(&other.base_url, "r", &body(1)).await?;
    assert_eq!(full.status, 504, "{}", full.text);

    for fifo in &fifos {
        std::fs::remove_file(fifo)?;
    }
    drop(writers);
    for repo in REPOS {
        let answer = post(&server.base_url, repo, &body(10)).await?;
        assert_eq!(answer.status, 200, "{}", answer.text);
        assert!(answer.text.contains(&head), "{}", answer.text);
    }
    let report = server.state.registry.evict_idle().await?;
    assert_eq!(report.evicted, REPOS.len(), "{report:?}");
    Ok(())
}
