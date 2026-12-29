//! Helpers of the tests for the routes that contact a remote.

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use walgit_config::{AuthMode, Config, StaticToken};
use walgit_server::remote_refs::access_dir;

use crate::harness::{Server, TestRepo, git};

pub const PATIENCE: Duration = Duration::from_secs(5);

pub fn random_text() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

pub fn static_token(principal: &str, token: &str, write: bool) -> StaticToken {
    StaticToken {
        principal: principal.into(),
        token: token.into(),
        token_env: None,
        write,
        admin: false,
    }
}

/// The server that gets the calls. It can contact the servers of the tests.
pub async fn front() -> Server {
    front_with(|_| {}).await
}

pub async fn front_with(tweak: impl FnOnce(&mut Config)) -> Server {
    Server::start_with_tweak(|cfg| {
        cfg.content_fetch.private_hosts = vec!["other.example".into(), "127.0.0.1".into()];
        tweak(cfg);
    })
    .await
    .unwrap()
}

pub struct Reply {
    pub status: StatusCode,
    pub cache_control: String,
    pub text: String,
}

pub async fn send(request: reqwest::RequestBuilder) -> Reply {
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

pub fn post(
    front: &Server,
    route: &str,
    body: impl Into<reqwest::Body>,
) -> reqwest::RequestBuilder {
    reqwest::Client::new()
        .post(format!("{}{route}", front.base_url))
        .body(body)
}

/// Accepts each connection, reads it and never answers.
pub struct SilentRemote {
    pub port: u16,
    connections: Arc<AtomicUsize>,
    pub closed: Arc<AtomicUsize>,
}

impl SilentRemote {
    pub async fn start() -> Self {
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

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}/r.git", self.port)
    }

    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

pub async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let end = Instant::now() + PATIENCE;
    while !condition() {
        assert!(Instant::now() < end, "no {what} in {PATIENCE:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn has_private_directory(front: &Server) -> bool {
    std::fs::read_dir(access_dir(&front.state.cfg)).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("access-"))
    })
}

/// An open server with two branches, an annotated tag and one ref of another kind.
pub async fn remote_with_refs() -> (Server, TestRepo) {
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

/// The `Authorization` headers that a remote got.
pub type Logins = Arc<Mutex<Vec<String>>>;

/// The same repositories behind a token. This server offers only `Bearer`, and `git` sends
/// a user name and a token only to a server that offers `Basic`, as other hosts do.
/// `logins` gets each `Authorization` header.
pub async fn protected(open: &Server, token: &str, logins: &Logins) -> (Server, String) {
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
    let logins = logins.clone();
    let app = app.layer(axum::middleware::map_request(
        move |request: axum::extract::Request| {
            if let Some(login) = request.headers().get("authorization") {
                logins
                    .lock()
                    .unwrap()
                    .push(login.to_str().unwrap().to_owned());
            }
            std::future::ready(request)
        },
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/o/r.git", listener.local_addr().unwrap());
    let service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await });
    (server, url)
}

/// A port of this host that no process listens on.
pub async fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

pub fn ssh_key(secret: &str) -> Value {
    json!({
        "kind": "ssh_key",
        "private_key": format!("-----BEGIN TEST KEY-----\n{secret}\n-----END TEST KEY-----\n"),
        "known_hosts": "h.example ssh-ed25519 AAAA\n",
    })
}

#[derive(Clone, Default)]
pub struct LogBuffer(pub Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
