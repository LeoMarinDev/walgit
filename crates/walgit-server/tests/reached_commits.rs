// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

//! `POST /{owner}/{repo}/api/reached-commits`.

mod harness;

use futures::StreamExt;
use harness::{Server, TestRepo, git_in};
use serde_json::{Value, json};
use std::path::Path;
use walgit_store::ObjectStore;

type TestResult = anyhow::Result<()>;

async fn call(server: &Server, body: &Value) -> anyhow::Result<(u16, String)> {
    let url = format!("{}/o/r/api/reached-commits", server.base_url);
    let resp = reqwest::Client::new().post(url).json(body).send().await?;
    Ok((resp.status().as_u16(), resp.text().await?))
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
