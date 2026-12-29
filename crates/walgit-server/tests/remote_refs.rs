// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! `POST /api/v1/remote-refs` against a second server and against raw listeners.

mod harness;

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use harness::{Server, TestRepo, git, git_in};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use walgit_config::{AuthMode, Config, StaticToken};
use walgit_server::remote_refs::access_dir;

const ROUTE: &str = "/api/v1/remote-refs";
const PATIENCE: Duration = Duration::from_secs(5);

fn random_text() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn static_token(principal: &str, token: &str, write: bool) -> StaticToken {
    StaticToken {
        principal: principal.into(),
        token: token.into(),
        token_env: None,
        write,
        admin: false,
    }
}

/// The server that gets the calls. It can contact the servers of the tests.
async fn front() -> Server {
    front_with(|_| {}).await
}

async fn front_with(tweak: impl FnOnce(&mut Config)) -> Server {
    Server::start_with_tweak(|cfg| {
        cfg.content_fetch.private_hosts = vec!["other.example".into(), "127.0.0.1".into()];
        tweak(cfg);
    })
    .await
    .unwrap()
}

struct Reply {
    status: StatusCode,
    cache_control: String,
    text: String,
}

async fn send(request: reqwest::RequestBuilder) -> Reply {
    let answer = request.send().await.unwrap();
    Reply {
        status: answer.status(),
        cache_control: answer
            .headers()
            .get("cache-control")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default(),
        text: answer.text().await.unwrap(),
    }
}

fn request(front: &Server, body: impl Into<reqwest::Body>) -> reqwest::RequestBuilder {
    reqwest::Client::new()
        .post(format!("{}{ROUTE}", front.base_url))
        .body(body)
}

async fn call(front: &Server, body: &Value) -> Reply {
    send(request(front, body.to_string())).await
}

/// Accepts each connection, reads it and never answers.
struct SilentRemote {
    port: u16,
    connections: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

impl SilentRemote {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let connections = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let (opens, ends) = (connections.clone(), closed.clone());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                opens.fetch_add(1, Ordering::SeqCst);
                let ends = ends.clone();
                tokio::spawn(async move {
                    let mut buffer = [0; 1024];
                    while matches!(stream.read(&mut buffer).await, Ok(n) if n > 0) {}
                    ends.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        Self {
            port,
            connections,
            closed,
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}/r.git", self.port)
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let end = Instant::now() + PATIENCE;
    while !condition() {
        assert!(Instant::now() < end, "no {what} in {PATIENCE:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn has_private_directory(front: &Server) -> bool {
    std::fs::read_dir(access_dir(&front.state.cfg)).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("access-"))
    })
}

/// An open server with two branches, an annotated tag and one ref of another kind.
async fn remote_with_refs() -> (Server, TestRepo) {
    let remote = Server::start_with_tweak(|_| {}).await.unwrap();
    remote.put_repo("o", "r").await.unwrap();
    let repo = TestRepo::synthetic(2, 1).unwrap();
    git(&["tag", "-a", "v1", "-m", "v1"], &repo.dir).unwrap();
    let url = remote.repo_url("o", "r");
    let push = [
        "push",
        "-q",
        &url,
        "main",
        "main~1:refs/heads/side",
        "main:refs/notes/n",
        "v1",
    ];
    git(&push, &repo.dir).unwrap();
    (remote, repo)
}

/// The same repositories behind a token. This server offers only `Bearer`, and `git` sends
/// a user name and a token only to a server that offers `Basic`, as other hosts do.
async fn protected(open: &Server, token: &str) -> (Server, String) {
    let server = open
        .start_sibling_with(|cfg| {
            cfg.server.auth.mode = AuthMode::Token;
            cfg.server.auth.anonymous_read = false;
            cfg.server.auth.tokens = vec![static_token("robot", token, false)];
        })
        .await
        .unwrap();
    let app = walgit_server::router(server.state.clone()).layer(axum::middleware::map_response(
        |mut answer: axum::response::Response| async move {
            if let Some(offer) = answer.headers_mut().get_mut("www-authenticate") {
                *offer = "Basic realm=\"test\"".parse().unwrap();
            }
            answer
        },
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/o/r.git", listener.local_addr().unwrap());
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    (server, url)
}

/// The branches and tags that upstream `git` lists, in the form of the answer.
fn upstream_list(repo: &TestRepo, url: &str) -> Value {
    let mut head = Value::Null;
    let mut refs: Vec<Value> = Vec::new();
    let output = git_in(&repo.dir, &["ls-remote", "--symref", url]).unwrap();
    for line in output.lines() {
        let (id, name) = line.split_once('\t').unwrap();
        if let Some(target) = id.strip_prefix("ref: ") {
            head = json!(target);
        } else if let Some(tag) = name.strip_suffix("^{}") {
            let last = refs.last_mut().unwrap();
            assert_eq!(last["name"], tag);
            last["peeled"] = json!(id);
        } else if name.starts_with("refs/heads/") || name.starts_with("refs/tags/") {
            refs.push(json!({"name": name, "sha": id, "peeled": null}));
        }
    }
    json!({"head": head, "refs": refs})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_list_is_equal_to_the_list_of_upstream_git() {
    let (remote, repo) = remote_with_refs().await;
    let front = front().await;
    let objects = front.store.len();
    let url = remote.repo_url("o", "r");

    let reply = call(&front, &json!({"remote": url})).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
    assert_eq!(reply.cache_control, "no-store");
    let list: Value = serde_json::from_str(&reply.text).unwrap();
    assert_eq!(list, upstream_list(&repo, &url));
    assert_eq!(list["head"], "refs/heads/main");
    let names: Vec<_> = list["refs"].as_array().unwrap().iter().collect();
    assert_eq!(names.len(), 3, "{list}");
    assert_eq!(names[2]["name"], "refs/tags/v1");
    assert!(names[2]["peeled"].is_string());

    remote.put_repo("o", "empty").await.unwrap();
    let body = json!({"remote": remote.repo_url("o", "empty"), "credential": {"kind": "none"}});
    let reply = call(&front, &body).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
    let list: Value = serde_json::from_str(&reply.text).unwrap();
    assert_eq!(list["refs"], json!([]));

    assert_eq!(front.store.len(), objects);
    assert!(!has_private_directory(&front));

    let discovery = front.get_text("/api/v1", &[]).await.unwrap();
    assert!(discovery.contains("\"POST /api/v1/remote-refs\""));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_opens_a_protected_remote() {
    let (open, repo) = remote_with_refs().await;
    let secret = random_text();
    let (_remote, url) = protected(&open, &secret).await;
    let front = front().await;
    let body = |token: &str| {
        json!({
            "remote": url,
            "credential": {"kind": "https_token", "username": "robot", "token": token},
        })
    };

    let reply = call(&front, &body(&secret)).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
    let list: Value = serde_json::from_str(&reply.text).unwrap();
    assert_eq!(list, upstream_list(&repo, &open.repo_url("o", "r")));

    let wrong = random_text();
    let reply = call(&front, &body(&wrong)).await;
    assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
    assert_eq!(reply.text, "remote_auth_failed: authentication failed");
    let reply = call(&front, &json!({"remote": url})).await;
    assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
    assert_eq!(reply.text, "remote_auth_failed: authentication failed");
}

/// A port of this host that no process listens on.
async fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_and_an_absent_remote_have_their_codes() {
    let (remote, _repo) = remote_with_refs().await;
    let front = front().await;
    let port = closed_port().await;
    let unreachable = "remote_unreachable: connection failed";
    let mut cases = vec![
        (
            json!({"remote": "https://absent.invalid/r.git"}),
            "remote_unreachable: the host name does not resolve",
        ),
        (
            json!({"remote": remote.repo_url("o", "absent")}),
            "remote_not_found: repository not found",
        ),
        (
            json!({
                "remote": format!("ssh://git@127.0.0.1:{port}/r"),
                "credential": ssh_key(&random_text()),
            }),
            unreachable,
        ),
    ];
    for path in ["r.git", "SSL_x/", "x'%20not%20found/r"] {
        for scheme in ["http", "https"] {
            let url = format!("{scheme}://127.0.0.1:{port}/{path}");
            cases.push((json!({"remote": url}), unreachable));
        }
    }
    for (body, text) in cases {
        let reply = call(&front, &body).await;
        assert_eq!(reply.status, StatusCode::BAD_GATEWAY, "{}", body["remote"]);
        assert_eq!(reply.text, text, "{}", body["remote"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_principal_with_write_can_call() {
    let (remote, _repo) = remote_with_refs().await;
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

    let body = json!({"remote": silent.url(), "timeout_seconds": 1}).to_string();
    let reply = send(request(&front, body.clone())).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    let reply = send(request(&front, body.clone()).bearer_auth(&reader)).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    // The permission comes before the body.
    let reply = send(request(&front, "no json").bearer_auth(&reader)).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    // A page of another site cannot use the session of a signed-in user.
    let foreign = request(&front, body)
        .bearer_auth(&writer)
        .header("Origin", "https://other.example");
    assert_eq!(send(foreign).await.status, StatusCode::FORBIDDEN);
    assert_eq!(silent.connections(), 0);

    let body = json!({"remote": remote.repo_url("o", "r")}).to_string();
    let reply = send(request(&front, body).bearer_auth(&writer)).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
}

fn ssh_key(secret: &str) -> Value {
    json!({
        "kind": "ssh_key",
        "private_key": format!("-----BEGIN TEST KEY-----\n{secret}\n-----END TEST KEY-----\n"),
        "known_hosts": "h.example ssh-ed25519 AAAA\n",
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_address_that_is_not_public_is_refused() {
    let silent = SilentRemote::start().await;
    let front = Server::start_with_tweak(|_| {}).await.unwrap();
    let port = silent.port;
    let none = json!({"kind": "none"});
    for (remote, credential) in [
        (format!("https://127.0.0.1:{port}/r"), &none),
        (format!("https://localhost:{port}/r"), &none),
        (format!("https://[::1]:{port}/r"), &none),
        (format!("https://[::ffff:127.0.0.1]:{port}/r"), &none),
        (format!("https://0x7f.1:{port}/r"), &none),
        (format!("http://127.0.0.1:{port}/r"), &none),
        (
            format!("ssh://git@127.0.0.1:{port}/r"),
            &ssh_key(&random_text()),
        ),
    ] {
        let body = json!({"remote": remote, "credential": credential, "timeout_seconds": 10});
        let reply = call(&front, &body).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{remote}: {}",
            reply.text
        );
        assert!(reply.text.starts_with("remote_refused: "), "{}", reply.text);
    }
    assert_eq!(silent.connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_body_is_refused_without_its_values() {
    const MAX_BODY: usize = 256 * 1024;
    let front = Server::start_with_tweak(|_| {}).await.unwrap();
    let secret = random_text();
    let remote = "https://127.0.0.1/r";
    for body in [
        format!("{{\"remote\": {secret}"),
        json!({"remote": remote, "password": secret}).to_string(),
        json!({"remote": remote, "credential": secret}).to_string(),
        json!({"remote": remote, "credential": {"kind": secret}}).to_string(),
        json!({"remote": remote, "credential": {"kind": "https_token", "username": secret, "token": 7}})
            .to_string(),
        json!({"credential": {"kind": "https_token", "username": "u", "token": secret}}).to_string(),
        json!({"remote": remote, "timeout_seconds": secret}).to_string(),
        json!({"remote": remote, "timeout_seconds": 0}).to_string(),
        json!({"remote": remote, "timeout_seconds": 301}).to_string(),
        json!({"remote": remote, "credential": ssh_key(&secret)}).to_string(),
        json!({"remote": format!("https://u:{secret}@h.example/r")}).to_string(),
    ] {
        let reply = send(request(&front, body.clone())).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{body}: {}", reply.text);
        assert!(reply.text.starts_with("invalid_request: "), "{}", reply.text);
        assert!(!reply.text.contains(&secret), "{}", reply.text);
    }

    let mut body = json!({"remote": remote}).to_string();
    body.push_str(&" ".repeat(MAX_BODY - body.len()));
    let reply = send(request(&front, body.clone())).await;
    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    body.push(' ');
    let reply = send(request(&front, body)).await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(reply.text, "limit_exceeded: size limit reached");
}

/// One test, because all calls of the process share the places: calls that fill them
/// would take the time of another test that has a short limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_remote_cannot_hold_a_call_or_all_places() {
    const PLACES: usize = 8;
    let front = Arc::new(front().await);
    let hold = |remote: &SilentRemote| {
        let (front, body) = (front.clone(), json!({"remote": remote.url()}));
        tokio::spawn(async move { call(&front, &body).await })
    };

    // The time limit ends the call and its processes.
    let silent = SilentRemote::start().await;
    let started = Instant::now();
    let reply = call(
        &front,
        &json!({"remote": silent.url(), "timeout_seconds": 2}),
    )
    .await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(reply.text, "limit_exceeded: time limit reached");
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(silent.connections(), 1);
    let closed = |remote: &SilentRemote| remote.closed.load(Ordering::SeqCst);
    wait_until("end after the limit", || closed(&silent) == 1).await;
    assert!(!has_private_directory(&front));

    // The limit includes the wait for the directory of the call.
    let lock = std::fs::File::open(access_dir(&front.state.cfg).join(".lock")).unwrap();
    lock.lock().unwrap();
    let started = Instant::now();
    let body = json!({"remote": silent.url(), "timeout_seconds": 1});
    let reply = tokio::time::timeout(PATIENCE, call(&front, &body)).await;
    lock.unlock().unwrap();
    let reply = reply.unwrap();
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(silent.connections(), 1);

    // A client that goes away does the same.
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
    let reply = call(&front, &json!({"remote": busy.url(), "timeout_seconds": 1})).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(reply.text, "limit_exceeded: time limit reached");
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(busy.connections(), PLACES);

    // A call that ends gives its place back.
    for call in calls {
        call.abort();
    }
    wait_until("end of all calls", || closed(&busy) == PLACES).await;
    let next = hold(&busy);
    wait_until("use of a free place", || busy.connections() == PLACES + 1).await;
    next.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_deletes_the_files_of_a_crashed_process() {
    let front = front_with(|cfg| {
        let old = access_dir(cfg).join("access-old");
        std::fs::create_dir_all(&old).unwrap();
        std::fs::write(old.join("key"), "old").unwrap();
    })
    .await;
    assert!(access_dir(&front.state.cfg).is_dir());
    assert!(!has_private_directory(&front));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_error_is_a_server_error_and_does_not_stop_the_start() {
    let silent = SilentRemote::start().await;
    let secret = random_text();
    let body = json!({
        "remote": silent.url(),
        "credential": {"kind": "https_token", "username": "u", "token": secret},
    });
    let blocked = front_with(|cfg| std::fs::write(access_dir(cfg), "a file").unwrap()).await;
    let no_git = front_with(|cfg| cfg.git.binary = "/nonexistent/git".into()).await;
    for front in [blocked, no_git] {
        let reply = call(&front, &body).await;
        assert_eq!(reply.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(reply.text.contains("remote access: "), "{}", reply.text);
        assert!(!reply.text.contains(&secret), "{}", reply.text);
    }
    assert_eq!(silent.connections(), 0);
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_log_and_no_answer_has_a_credential() {
    let log = LogBuffer::default();
    let writer = log.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .try_init()
        .unwrap();

    let (open, _repo) = remote_with_refs().await;
    let (valid, wrong, key) = (random_text(), random_text(), random_text());
    let (_remote, url) = protected(&open, &valid).await;
    let front = front().await;
    let token = |token: &str| {
        let credential = json!({"kind": "https_token", "username": "robot", "token": token});
        json!({"remote": url, "credential": credential})
    };
    let port = closed_port().await;
    let ssh = json!({
        "remote": format!("ssh://git@127.0.0.1:{port}/r"),
        "credential": ssh_key(&key),
    });

    let mut texts = Vec::new();
    for (body, status) in [
        (token(&valid), StatusCode::OK),
        (token(&wrong), StatusCode::BAD_GATEWAY),
        (ssh, StatusCode::BAD_GATEWAY),
        (
            json!({"remote": url, "credential": valid}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let reply = call(&front, &body).await;
        assert_eq!(reply.status, status, "{}", reply.text);
        texts.push(reply.text);
    }
    assert!(texts[2].starts_with("remote_unreachable: "), "{}", texts[2]);
    texts.push(String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned());

    for secret in [&valid, &wrong, &key] {
        let pair = base64::engine::general_purpose::STANDARD.encode(format!("robot:{secret}"));
        for text in &texts {
            assert!(!text.contains(secret.as_str()));
            assert!(!text.contains(&pair));
        }
    }
    assert!(!has_private_directory(&front));

    let events: Vec<_> = texts[4]
        .lines()
        .filter(|l| l.contains(" remote refs ") && l.contains("by=anon"))
        .collect();
    let has = |parts: &[&str]| events.iter().any(|l| parts.iter().all(|p| l.contains(p)));
    assert!(has(&[
        &url,
        "\"https_token\"",
        "\"ok\"",
        "refs=3",
        "elapsed_ms="
    ]));
    assert!(has(&[&url, "\"https_token\"", "\"remote_auth_failed\""]));
    assert!(has(&["ssh://git@127.0.0.1", "\"ssh_key\""]));
}
