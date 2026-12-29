// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! `POST /api/v1/remote-commits` against other servers and against raw listeners.
//!
//! `remote_refs.rs` has the test of the start after a crash: both routes use one directory.

mod harness;
mod remote_common;

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use base64::Engine;
use harness::{Server, TestRepo, git_in};
use remote_common::{
    LogBuffer, Logins, PATIENCE, Reply, SilentRemote, closed_port, front, front_with,
    has_private_directory, post, protected, random_text, remote_with_refs, send, ssh_key,
    static_token, wait_until,
};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use walgit_config::AuthMode;

const ROUTE: &str = "/api/v1/remote-commits";
const MAIN: &str = "refs/heads/main";

/// All calls of the process share the places. A test that fills them or that has a short limit
/// writes, so it runs alone. Each other test with a contact reads.
static PLACES_IN_USE: RwLock<()> = RwLock::const_new(());

async fn call(front: &Server, body: &Value) -> Reply {
    send(post(front, ROUTE, body.to_string())).await
}

fn json_of(reply: &Reply) -> Value {
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
    serde_json::from_str(&reply.text).unwrap()
}

fn rev(repo: &TestRepo, name: &str) -> String {
    let id = git_in(&repo.dir, &["rev-parse", name]).unwrap();
    id.trim().to_owned()
}

/// A program in place of `git` that runs `text` before the real one.
fn git_after(dir: &Path, text: &str) -> PathBuf {
    let path = dir.join("git");
    let text = format!("#!/bin/sh\n[ \"$1\" = probe ] && exit 0\n{text}\nexec git \"$@\"\n");
    std::fs::write(&path, text).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = std::process::Command::new(&path).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
    path
}

// T15.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_answer_has_one_result_for_each_entry_in_sequence() {
    let _shared = PLACES_IN_USE.read().await;
    let (remote, repo) = remote_with_refs().await;
    let front = front().await;
    let objects = front.store.len();
    let (tip, old) = (rev(&repo, "main"), rev(&repo, "main~1"));
    let absent = "7".repeat(40);
    let body = json!({
        "remote": remote.repo_url("o", "r"),
        "entries": [
            {"sha": old.to_uppercase(), "ref": MAIN},
            {"sha": absent, "ref": MAIN},
            {"sha": tip},
            {"sha": tip, "ref": "refs/heads/side"},
            {"sha": tip, "ref": "refs/heads/absent"},
        ],
    });
    let reply = call(&front, &body).await;
    assert_eq!(reply.cache_control, "no-store");
    let mut answer = json_of(&reply);
    assert!(answer["bytes"].as_u64().unwrap() > 0);
    answer["bytes"] = json!(1);
    let expected = json!({
        "entries": [
            {"sha": old, "exists": "yes", "ref": MAIN, "ref_commit": tip, "contained": "yes"},
            {"sha": absent, "exists": "no", "ref": MAIN, "ref_commit": tip,
             "contained": "unknown", "contained_reason": "commit_absent"},
            {"sha": tip, "exists": "yes"},
            {"sha": tip, "exists": "yes", "ref": "refs/heads/side", "ref_commit": old,
             "contained": "no"},
            {"sha": tip, "exists": "yes", "ref": "refs/heads/absent", "contained": "ref_absent"},
        ],
        "bytes": 1,
    });
    assert_eq!(answer, expected);
    assert_eq!(front.store.len(), objects);
    assert!(!has_private_directory(&front));

    let discovery = front.get_text("/api/v1", &[]).await.unwrap();
    assert!(discovery.contains("\"POST /api/v1/remote-commits\""));
}

// T16.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_request_does_not_contact_the_remote() {
    let _shared = PLACES_IN_USE.read().await;
    let silent = SilentRemote::start().await;
    let (reader, writer) = (random_text(), random_text());
    let front = front_with(|cfg| {
        cfg.server.auth.mode = AuthMode::Token;
        cfg.server.auth.tokens = vec![
            static_token("reader", &reader, false),
            static_token("writer", &writer, true),
        ];
    })
    .await;
    let sha = "7".repeat(40);
    let body = |entries: Value| json!({"remote": silent.url(), "entries": entries});
    let one = body(json!([{"sha": sha}]));
    let with = |key: &str, value: Value| {
        let mut body = one.clone();
        body[key] = value;
        body
    };
    let many = |count: usize| body(json!(vec![json!({"sha": sha}); count]));

    let mut wrong = vec![many(0), many(51), json!({"remote": silent.url()})];
    for id in [
        "",
        "7777777",
        &"g".repeat(40),
        &"0".repeat(40),
        &"0".repeat(64),
    ] {
        wrong.push(body(json!([{"sha": sha}, {"sha": id}])));
    }
    let long = format!("refs/heads/{}", "a".repeat(1024));
    for name in ["", "HEAD", "main", "refs/heads/*", "refs/heads/a..b", &long] {
        wrong.push(body(json!([{"sha": sha, "ref": name}])));
    }
    wrong.extend([
        with("timeout_seconds", json!(0)),
        with("timeout_seconds", json!(301)),
        with("max_bytes", json!(0)),
        with("max_bytes", json!(-1)),
        with("other", json!(1)),
        body(json!([{"sha": sha, "other": 1}])),
    ]);
    for body in wrong {
        let reply = send(post(&front, ROUTE, body.to_string()).bearer_auth(&writer)).await;
        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "{body}: {}",
            reply.text
        );
        assert!(
            reply.text.starts_with("invalid_request: "),
            "{}",
            reply.text
        );
    }
    let reply = send(post(&front, ROUTE, one.to_string()).bearer_auth(&reader)).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    let reply = send(post(&front, ROUTE, " ".repeat(256 * 1024 + 1)).bearer_auth(&writer)).await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);

    // Without the host in the configuration, its address is refused.
    let strict = Server::start_with_tweak(|_| {}).await.unwrap();
    let reply = call(&strict, &one).await;
    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(reply.text.starts_with("remote_refused: "), "{}", reply.text);
    assert_eq!(silent.connections(), 0);
}

// T17.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_keeps_the_proven_results() {
    let _alone = PLACES_IN_USE.write().await;
    let (remote, repo) = remote_with_refs().await;
    let dir = tempfile::tempdir().unwrap();
    // The list and the fetch of the commit pass. The fetch of the ref waits.
    let wait = "case \" $* \" in *\" --depth=1 \"*) ;; *\" fetch \"*) exec sleep 60 ;; esac";
    let binary = git_after(dir.path(), wait);
    let front = front_with(|cfg| cfg.git.binary.clone_from(&binary)).await;
    let old = rev(&repo, "main~1");
    let body = |seconds: u64, max_bytes: u64| {
        json!({
            "remote": remote.repo_url("o", "r"),
            "timeout_seconds": seconds,
            "max_bytes": max_bytes,
            "entries": [{"sha": old, "ref": MAIN}],
        })
    };
    let entry = json_of(&call(&front, &body(4, 1 << 30)).await)["entries"][0].clone();
    assert_eq!(entry["exists"], "yes", "{entry}");
    assert_eq!(entry["contained"], "unknown", "{entry}");
    assert_eq!(entry["contained_reason"], "time", "{entry}");
    assert!(!has_private_directory(&front));

    // The size limit of the request, and the one of the host for a larger request.
    let small = front_with(|cfg| {
        cfg.git.binary = binary;
        cfg.content_fetch.remote_commits_max_bytes = walgit_config::ByteSize::b(1);
    })
    .await;
    for (front, max_bytes) in [(&front, 1), (&small, 1 << 30)] {
        let entry = json_of(&call(front, &body(20, max_bytes)).await)["entries"][0].clone();
        assert_eq!(entry["contained_reason"], "bytes", "{entry}");
        assert!(!has_private_directory(front));
    }
}

// T18, T20 and T23.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_remote_cannot_hold_a_call_or_all_places() {
    const PLACES: usize = 4;
    let _alone = PLACES_IN_USE.write().await;
    let front = Arc::new(front().await);
    let body = |remote: &SilentRemote, seconds: u64| {
        let entries = json!([{"sha": "7".repeat(40), "ref": MAIN}]);
        json!({"remote": remote.url(), "timeout_seconds": seconds, "entries": entries})
    };
    let hold = |remote: &SilentRemote| {
        let (front, body) = (front.clone(), body(remote, 60));
        tokio::spawn(async move { call(&front, &body).await })
    };
    let closed = |remote: &SilentRemote| remote.closed.load(Ordering::SeqCst);

    // The time limit before the end of the list.
    let silent = SilentRemote::start().await;
    let started = Instant::now();
    let reply = call(&front, &body(&silent, 2)).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(reply.text, "limit_exceeded: time limit reached");
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(silent.connections(), 1);
    assert!(!has_private_directory(&front));
    wait_until("end after the limit", || closed(&silent) == 1).await;

    // A client that goes away ends its call and the processes.
    let gone = hold(&silent);
    wait_until("second connection", || silent.connections() == 2).await;
    assert!(has_private_directory(&front));
    gone.abort();
    wait_until("end after the client", || closed(&silent) == 2).await;
    wait_until("removal of the directory", || {
        !has_private_directory(&front)
    })
    .await;

    // The wait for a place counts against the limit of the call.
    let busy = SilentRemote::start().await;
    let calls: Vec<_> = (0..PLACES).map(|_| hold(&busy)).collect();
    wait_until("full use of the places", || busy.connections() == PLACES).await;
    let started = Instant::now();
    let reply = call(&front, &body(&busy, 1)).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(busy.connections(), PLACES);

    // The other route has its own places.
    let (remote, _repo) = remote_with_refs().await;
    let list = json!({"remote": remote.repo_url("o", "r"), "timeout_seconds": 10});
    let reply = send(post(&front, "/api/v1/remote-refs", list.to_string())).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);

    // A call that ends gives its place back.
    let next = hold(&busy);
    for call in calls {
        call.abort();
    }
    wait_until("use of a free place", || busy.connections() == PLACES + 1).await;
    next.abort();
    wait_until("end of all calls", || closed(&busy) == PLACES + 1).await;
}

/// The value of the `Authorization` header for the user `robot`.
fn login(token: &str) -> String {
    let pair = base64::engine::general_purpose::STANDARD.encode(format!("robot:{token}"));
    format!("Basic {pair}")
}

// T21.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_remote_gets_only_its_own_token() {
    let _shared = PLACES_IN_USE.read().await;
    let front = front().await;
    let mut remotes = Vec::new();
    for _ in 0..2 {
        let (open, repo) = remote_with_refs().await;
        let (token, logins) = (random_text(), Logins::default());
        let (server, url) = protected(&open, &token, &logins).await;
        let body = json!({
            "remote": url,
            "credential": {"kind": "https_token", "username": "robot", "token": token},
            "entries": [{"sha": rev(&repo, "main~1"), "ref": MAIN}],
        });
        remotes.push((body, token, logins, open, server));
    }
    let (first, second) = tokio::join!(call(&front, &remotes[0].0), call(&front, &remotes[1].0));
    for (reply, (_, token, logins, ..)) in [first, second].iter().zip(&remotes) {
        let entry = json_of(reply)["entries"][0].clone();
        assert_eq!(
            (&entry["exists"], &entry["contained"]),
            (&json!("yes"), &json!("yes"))
        );
        let logins = logins.lock().unwrap();
        assert!(!logins.is_empty());
        assert!(logins.iter().all(|l| *l == login(token)));
    }
}

// T22.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_log_no_answer_and_no_argument_has_a_credential() {
    let _shared = PLACES_IN_USE.read().await;
    let log = LogBuffer::default();
    let writer = log.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .try_init()
        .unwrap();

    let (open, repo) = remote_with_refs().await;
    let (valid, wrong, key) = (random_text(), random_text(), random_text());
    let (_remote, url) = protected(&open, &valid, &Logins::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let arguments = dir.path().join("arguments");
    let record = format!("printf '%s\\n' \"$*\" >>'{}'", arguments.display());
    let binary = git_after(dir.path(), &record);
    // The log has the lines of all tests of the process, so this test has its own principal.
    let caller = random_text();
    let front = front_with(|cfg| {
        cfg.git.binary = binary;
        cfg.server.auth.mode = AuthMode::Token;
        cfg.server.auth.tokens = vec![static_token("log-reader", &caller, true)];
    })
    .await;
    let old = rev(&repo, "main~1");
    let body = |remote: &str, credential: Value| {
        let entries = json!([{"sha": old, "ref": MAIN}]);
        json!({"remote": remote, "credential": credential, "entries": entries})
    };
    let token = |token: &str| {
        body(
            &url,
            json!({"kind": "https_token", "username": "robot", "token": token}),
        )
    };
    let ssh = format!("ssh://git@127.0.0.1:{}/r", closed_port().await);

    let mut texts = Vec::new();
    for (body, status) in [
        (token(&valid), StatusCode::OK),
        (token(&wrong), StatusCode::BAD_GATEWAY),
        (body(&ssh, ssh_key(&key)), StatusCode::BAD_GATEWAY),
        (body(&url, json!(valid)), StatusCode::BAD_REQUEST),
    ] {
        let reply = send(post(&front, ROUTE, body.to_string()).bearer_auth(&caller)).await;
        assert_eq!(reply.status, status, "{}", reply.text);
        texts.push(reply.text);
    }
    assert_eq!(texts[1], "remote_auth_failed: authentication failed");
    let arguments = std::fs::read_to_string(arguments).unwrap();
    assert!(arguments.contains(" fetch "), "{arguments}");
    texts.push(arguments);
    let log = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
    for text in texts.iter().chain([&log]) {
        for secret in [&valid, &wrong, &key, &caller] {
            assert!(!text.contains(secret.as_str()));
            assert!(!text.contains(login(secret).trim_start_matches("Basic ")));
        }
    }
    assert!(!has_private_directory(&front));

    let lines = log.lines().filter(|l| l.contains(" remote commits "));
    let events: Vec<_> = lines.filter(|l| l.contains("by=log-reader")).collect();
    assert_eq!(events.len(), 4, "{events:?}");
    let has = |parts: &[&str]| events.iter().any(|l| parts.iter().all(|p| l.contains(p)));
    assert!(has(&[
        &url,
        "\"https_token\"",
        "\"ok\"",
        "entries=1",
        "bytes=",
        "elapsed_ms="
    ]));
    assert!(has(&[&url, "\"https_token\"", "\"remote_auth_failed\""]));
    assert!(has(&["\"ssh_key\"", "\"remote_unreachable\""]));
    // The log has no ID and no name of a ref from the request.
    assert!(
        events
            .iter()
            .all(|l| !l.contains(&old) && !l.contains(MAIN))
    );
}
