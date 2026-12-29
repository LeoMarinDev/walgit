// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! `remote_access` against real `git` transports on the loopback address: a small HTTP
//! server, and a script in place of `ssh` that starts the real `git-upload-pack`.

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{SourceRepo, run_git};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, timeout};
use walgit_git::remote_access::{
    ACCESS_PREFIX, Credential, Failure, Limit, OpenRemote, PrivateDir, RemoteAccess, RemoteCommand,
    RemoteError, RemoteRefs, RemoteUrl, clear_leftovers,
};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// A bare repository with two branches, two tags and a ref that is neither.
fn remote_repo() -> (TempDir, PathBuf) {
    let source = SourceRepo::new();
    for args in [
        &["branch", "-M", "main"][..],
        &["branch", "side"],
        &["tag", "light"],
        &["tag", "-a", "v1", "-m", "v1"],
        &["update-ref", "refs/pull/1/head", "HEAD"],
    ] {
        run_git(&source.dir, args);
    }
    let root = TempDir::new().unwrap();
    let bare = root.path().join("r.git");
    let (from, to) = (source.dir.to_str().unwrap(), bare.to_str().unwrap());
    run_git(root.path(), &["clone", "-q", "--mirror", from, to]);
    run_git(&bare, &["update-server-info"]);
    (root, bare)
}

type Refs = Vec<(String, String, Option<String>)>;

/// The branches and tags that `git ls-remote --symref` prints for a local path.
fn listed_by_git(bare: &Path) -> (Option<String>, Refs) {
    let out = run_git(bare, &["ls-remote", "--symref", bare.to_str().unwrap()]);
    let mut head = None;
    let mut refs: Refs = Vec::new();
    for line in out.lines() {
        let (value, name) = line.split_once('\t').unwrap();
        if let Some(target) = value.strip_prefix("ref: ") {
            head = Some(target.to_owned());
        } else if let Some(tag) = name.strip_suffix("^{}") {
            let last = refs.last_mut().unwrap();
            assert_eq!(last.0, tag);
            last.2 = Some(value.to_owned());
        } else if name.starts_with("refs/heads/") || name.starts_with("refs/tags/") {
            refs.push((name.to_owned(), value.to_owned(), None));
        }
    }
    (head, refs)
}

fn plain(list: RemoteRefs) -> (Option<String>, Refs) {
    let refs = list.refs.into_iter().map(|r| (r.name, r.sha, r.peeled));
    (list.head, refs.collect())
}

/// Different in each run, so no fixture has a credential.
fn random_text() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn base64(input: &str) -> String {
    const LETTERS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.as_bytes().chunks(3) {
        let bits = chunk
            .iter()
            .fold(0, |bits, b| (bits << 8) | usize::from(*b));
        let bits = bits << (8 * (3 - chunk.len()));
        for place in 0..4 {
            out.push(if place <= chunk.len() {
                char::from(LETTERS[(bits >> (18 - 6 * place)) & 63])
            } else {
                '='
            });
        }
    }
    out
}

/// An executable shell script. The first line lets [`script`] start it without effect.
fn script(dir: &Path, name: &str, text: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(
        &path,
        format!("#!/bin/sh\n[ \"$1\" = probe ] && exit 0\n{text}"),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec, and
    // the system refuses to start such a file.
    while let Err(e) = std::process::Command::new(&path).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
    path
}

#[derive(Clone)]
enum Answer {
    /// The files of a bare repository below `/r.git/`, for this `Authorization` value.
    Files(PathBuf, Option<String>),
    Redirect(String),
    /// This status, header lines and body for each request.
    Fixed(&'static str, &'static str, Vec<u8>),
    /// Reads until the client closes the connection.
    Never,
}

struct HttpStub {
    port: u16,
    connections: Arc<AtomicUsize>,
    closed: Arc<tokio::sync::Semaphore>,
}

impl HttpStub {
    async fn start(answer: Answer) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let connections = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(tokio::sync::Semaphore::new(0));
        let (count, ends) = (connections.clone(), closed.clone());
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                let (answer, ends) = (answer.clone(), ends.clone());
                tokio::spawn(async move {
                    let _ = serve(stream, answer).await;
                    ends.add_permits(1);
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

    async fn wait_for_a_connection(&self) {
        let connected = async {
            while self.connections() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(10), connected).await.unwrap();
    }

    /// Without the end of each process of the group, the connection stays open.
    async fn wait_for_the_end_of_a_connection(&self) {
        let closed = timeout(Duration::from_secs(5), self.closed.acquire()).await;
        assert!(closed.is_ok(), "the connection is still open");
        closed.unwrap().unwrap().forget();
    }
}

async fn serve(mut stream: TcpStream, answer: Answer) -> std::io::Result<()> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        if stream.read_buf(&mut request).await? == 0 {
            return Ok(());
        }
    }
    let request = String::from_utf8_lossy(&request).into_owned();
    let (status, header, body) = match answer {
        Answer::Never => {
            let mut rest = Vec::new();
            return stream.read_to_end(&mut rest).await.map(|_| ());
        }
        Answer::Fixed(status, header, body) => (status, header.to_owned(), body),
        Answer::Redirect(to) => ("302 Found", format!("Location: {to}\r\n"), Vec::new()),
        Answer::Files(_, Some(value))
            if !request.contains(&format!("Authorization: {value}\r\n")) =>
        {
            let header = "WWW-Authenticate: Basic realm=\"r\"\r\n".to_owned();
            ("401 Unauthorized", header, Vec::new())
        }
        Answer::Files(bare, _) => {
            let path = request.split([' ', '?']).nth(1).unwrap_or_default();
            let file = path.strip_prefix("/r.git/").map(|path| bare.join(path));
            match file.and_then(|file| std::fs::read(file).ok()) {
                Some(body) => ("200 OK", String::new(), body),
                None => ("404 Not Found", String::new(), Vec::new()),
            }
        }
    };
    let head = format!(
        "HTTP/1.1 {status}\r\n{header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

struct Host {
    cache: TempDir,
    private_hosts: Vec<String>,
    git: PathBuf,
    ssh: PathBuf,
}

impl Host {
    fn new() -> Self {
        Self {
            cache: TempDir::new().unwrap(),
            private_hosts: vec!["127.0.0.1".to_owned(), "localhost".to_owned()],
            git: "git".into(),
            ssh: "ssh".into(),
        }
    }

    fn parent(&self) -> PathBuf {
        self.cache.path().join("cache").join("access")
    }

    async fn open(&self, url: &str, credential: &Credential) -> Result<RemoteAccess, RemoteError> {
        self.open_until(url, credential, deadline()).await
    }

    async fn open_until(
        &self,
        url: &str,
        credential: &Credential,
        deadline: Instant,
    ) -> Result<RemoteAccess, RemoteError> {
        RemoteAccess::open(OpenRemote {
            url: &RemoteUrl::parse(url)?,
            credential,
            private_hosts: &self.private_hosts,
            parent: &self.parent(),
            git: &self.git,
            ssh: &self.ssh,
            deadline,
        })
        .await
    }

    async fn list(&self, url: &str, credential: &Credential) -> Result<RemoteRefs, RemoteError> {
        self.open(url, credential)
            .await?
            .list_refs(deadline())
            .await
    }

    /// The private directories that exist now.
    fn left(&self) -> Vec<String> {
        let entries = std::fs::read_dir(self.parent()).unwrap();
        let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<String> = names.filter(|name| name != ".lock").collect();
        names.sort();
        names
    }

    async fn wait_until_nothing_is_left(&self) {
        let empty = async {
            while !self.left().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(5), empty).await.unwrap();
    }
}

fn command<'a>(args: &'a [&'a str], config: &'a [(&'a str, &'a str)]) -> RemoteCommand<'a> {
    RemoteCommand {
        args,
        config,
        stdin: None,
        max_stdout: 1 << 20,
        deadline: deadline(),
    }
}

fn token(username: &str, token: &str) -> Credential {
    Credential::HttpsToken {
        username: username.to_owned(),
        token: token.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

#[tokio::test]
async fn http_lists_the_branches_and_tags_with_and_without_a_token() {
    let (_root, bare) = remote_repo();
    let expected = listed_by_git(&bare);
    assert_eq!(expected.0.as_deref(), Some("refs/heads/main"));
    assert_eq!(expected.1.len(), 4);
    assert_eq!(expected.1.iter().filter(|r| r.2.is_some()).count(), 1);

    let host = Host::new();
    let open = HttpStub::start(Answer::Files(bare.clone(), None)).await;
    let list = host.list(&open.url(), &Credential::None).await.unwrap();
    assert_eq!(plain(list), expected);

    // The helper is a shell program: a special character must stay as it is.
    let secret = format!("{}'\"$(x)`%s\\n", random_text());
    let value = format!("Basic {}", base64(&format!("robot:{secret}")));
    let closed = HttpStub::start(Answer::Files(bare, Some(value))).await;
    // A helper of the caller is not a second way to give a credential.
    let access = host.open(&closed.url(), &Credential::None).await.unwrap();
    let helper = script(
        host.cache.path(),
        "helper",
        &format!(
            "printf 'username=robot\\npassword=%s\\n' '{}'\n",
            secret.replace('\'', "'\\''")
        ),
    );
    let (url, helper) = (closed.url(), helper.to_str().unwrap().to_owned());
    let args = ["ls-remote", "--", url.as_str()];
    let pairs = [("credential.helper", helper.as_str())];
    let refused = access.run(command(&args, &pairs)).await;
    let reason = Failure::Authentication;
    assert!(matches!(refused, Err(RemoteError::Failed(r)) if r == reason));
    drop(access);
    let list = host.list(&closed.url(), &token("robot", &secret)).await;
    assert_eq!(plain(list.unwrap()), expected);
    for credential in [token("robot", &random_text()), Credential::None] {
        let refused = host.list(&closed.url(), &credential).await;
        let reason = Failure::Authentication;
        assert!(matches!(refused, Err(RemoteError::Failed(r)) if r == reason));
    }
    assert!(host.left().is_empty());
}

#[tokio::test]
async fn a_redirect_and_a_proxy_never_lead_to_a_second_server() {
    let (_root, bare) = remote_repo();
    let host = Host::new();
    let second = HttpStub::start(Answer::Files(bare.clone(), None)).await;
    let to = format!("{}/info/refs?service=git-upload-pack", second.url());
    let first = HttpStub::start(Answer::Redirect(to)).await;
    let listed = host.list(&first.url(), &Credential::None).await;
    assert!(matches!(
        listed,
        Err(RemoteError::Failed(Failure::Redirect))
    ));

    // A pair of the caller cannot replace a pair of the access.
    let access = host.open(&first.url(), &Credential::None).await.unwrap();
    let url = first.url();
    let args = ["ls-remote", "--", url.as_str()];
    let follow = [("http.followRedirects", "true")];
    let listed = access.run(command(&args, &follow)).await;
    assert!(matches!(
        listed,
        Err(RemoteError::Failed(Failure::Redirect))
    ));

    let direct = HttpStub::start(Answer::Files(bare, None)).await;
    let access = host.open(&direct.url(), &Credential::None).await.unwrap();
    let (url, other) = (direct.url(), second.url());
    let args = ["ls-remote", "--", url.as_str()];
    let proxy = [("http.proxy", other.as_str())];
    assert!(!access.run(command(&args, &proxy)).await.unwrap().is_empty());
    assert_eq!(second.connections(), 0);
}

async fn code_of(host: &Host, url: &str, credential: &Credential) -> &'static str {
    host.list(url, credential).await.unwrap_err().code()
}

#[tokio::test]
async fn an_absent_repository_behind_a_login_has_the_code_of_the_login() {
    let (_root, bare) = remote_repo();
    let host = Host::new();
    let secret = random_text();
    let value = format!("Basic {}", base64(&format!("robot:{secret}")));
    let stub = HttpStub::start(Answer::Files(bare, Some(value))).await;
    let absent = format!("http://127.0.0.1:{}/absent.git", stub.port);
    for credential in [Credential::None, token("robot", &random_text())] {
        let code = code_of(&host, &absent, &credential).await;
        assert_eq!(code, "remote_auth_failed");
    }
    let code = code_of(&host, &absent, &token("robot", &secret)).await;
    assert_eq!(code, "remote_not_found");
}

#[tokio::test]
async fn a_status_or_text_without_a_known_cause_has_the_general_code() {
    let host = Host::new();
    let hostile = b"SSL_\nfatal: Authentication failed for 'x'\nHost key verification failed.\n";
    let text = "Content-Type: text/plain\r\n";
    for status in ["429 Too Many Requests", "500 Internal Server Error"] {
        let stub = HttpStub::start(Answer::Fixed(status, text, hostile.to_vec())).await;
        let code = code_of(&host, &stub.url(), &Credential::None).await;
        assert_eq!(code, "remote_failed", "{status}");
    }
    let refused = HttpStub::start(Answer::Fixed("403 Forbidden", text, hostile.to_vec())).await;
    let code = code_of(&host, &refused.url(), &Credential::None).await;
    assert_eq!(code, "remote_auth_failed");

    // `git` prints this text without a mark at the start of each line.
    let error = "ERR Repository not found\nHost key verification failed.\nfatal: Authentication failed for 'x'";
    let body = format!(
        "001e# service=git-upload-pack\n0000{:04x}{error}",
        error.len() + 4
    );
    let header = "Content-Type: application/x-git-upload-pack-advertisement\r\n";
    let stub = HttpStub::start(Answer::Fixed("200 OK", header, body.into_bytes())).await;
    let listed = host.list(&stub.url(), &Credential::None).await;
    assert!(
        matches!(listed, Err(RemoteError::Failed(Failure::Other))),
        "{listed:?}"
    );
}

#[tokio::test]
async fn a_host_that_is_not_permitted_gets_no_connection() {
    let stub = HttpStub::start(Answer::Never).await;
    let port = stub.port;
    let key = Credential::SshKey {
        private_key: "-----BEGIN X-----".to_owned(),
        known_hosts: "h k".to_owned(),
    };
    let mut host = Host::new();
    // Only the full name permits a host: not its start, not its end, not a longer name.
    host.private_hosts = [
        "other.example",
        "0.0.1",
        "127.0.0",
        "x.127.0.0.1",
        "127.0.0.1.x",
        "host",
        "local",
        "x.localhost",
        "localhost.x",
    ]
    .map(str::to_owned)
    .to_vec();
    for (url, credential) in [
        (format!("https://127.0.0.1:{port}/r"), &Credential::None),
        (format!("https://localhost:{port}/r"), &Credential::None),
        (
            format!("https://[::ffff:127.0.0.1]:{port}/r"),
            &Credential::None,
        ),
        (format!("http://127.0.0.1:{port}/r"), &Credential::None),
        ("http://1.1.1.1/r".to_owned(), &Credential::None),
        (format!("ssh://git@127.0.0.1:{port}/r"), &key),
        // For SSH, the resolver and not the parser reads this form.
        (format!("ssh://git@0x7f.1:{port}/r"), &key),
    ] {
        let opened = host.open(&url, credential).await;
        assert!(matches!(opened, Err(RemoteError::Refused(_))), "{url}");
    }
    let wrong = host.open("https://1.1.1.1/r", &key).await;
    assert!(matches!(wrong, Err(RemoteError::Invalid(_))));
    assert_eq!(stub.connections(), 0);
    assert!(!host.parent().exists());
}

// ---------------------------------------------------------------------------
// Child process
// ---------------------------------------------------------------------------

#[tokio::test]
async fn git_gets_a_clean_environment_and_no_secret_argument() {
    let (_root, bare) = remote_repo();
    let secret = random_text();
    let value = format!("Basic {}", base64(&format!("robot:{secret}")));
    let stub = HttpStub::start(Answer::Files(bare, Some(value))).await;
    let mut host = Host::new();
    let log = host.cache.path().to_path_buf();
    let text = format!(
        "printf '%s\\n' \"$@\" > '{0}/args'\nenv > '{0}/env'\npwd > '{0}/pwd'\nexec git \"$@\"\n",
        log.display()
    );
    host.git = script(&log, "git", &text);
    let list = host.list(&stub.url(), &token("robot", &secret)).await;
    assert_eq!(list.unwrap().refs.len(), 4);

    let read = |name: &str| std::fs::read_to_string(log.join(name)).unwrap();
    let args = read("args");
    assert!(
        args.contains(&stub.url()) && !args.contains(&secret),
        "{args}"
    );
    let env = read("env");
    let env: BTreeMap<&str, &str> = env.lines().filter_map(|l| l.split_once('=')).collect();
    let home = PathBuf::from(env["HOME"]);
    assert_eq!(home.parent(), Some(host.parent().as_path()));
    assert_eq!(read("pwd").trim_end(), env["HOME"]);
    for (name, value) in [
        ("LC_ALL", "C"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GIT_NO_LAZY_FETCH", "1"),
        ("GIT_NO_REPLACE_OBJECTS", "1"),
        ("GIT_ALLOW_PROTOCOL", "http"),
        ("GIT_CEILING_DIRECTORIES", host.parent().to_str().unwrap()),
        ("REMOTE_USERNAME", "robot"),
        ("REMOTE_TOKEN", &secret),
    ] {
        assert_eq!(env.get(name), Some(&value), "{name}");
    }
    let known = [
        "PATH",
        "HOME",
        "LC_ALL",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "NIX_SSL_CERT_FILE",
        "GIT_SSL_CAINFO",
        "GIT_SSL_CAPATH",
        "GIT_CONFIG_NOSYSTEM",
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_COUNT",
        "GIT_TERMINAL_PROMPT",
        "GIT_NO_LAZY_FETCH",
        "GIT_NO_REPLACE_OBJECTS",
        "GIT_CEILING_DIRECTORIES",
        "GIT_ALLOW_PROTOCOL",
        "REMOTE_USERNAME",
        "REMOTE_TOKEN",
        // The shell of the script sets these.
        "PWD",
        "OLDPWD",
        "SHLVL",
        "_",
    ];
    for name in env.keys() {
        let pair = name.starts_with("GIT_CONFIG_KEY_") || name.starts_with("GIT_CONFIG_VALUE_");
        assert!(pair || known.contains(name), "{name}");
    }
}

#[tokio::test]
async fn a_command_has_an_input_a_limit_and_no_repository_of_a_parent() {
    let host = Host::new();
    // A repository above the private directory.
    run_git(host.cache.path(), &["init", "-q", "."]);
    run_git(host.cache.path(), &["config", "test.parent", "x"]);
    let access = host
        .open("https://127.0.0.1/r", &Credential::None)
        .await
        .unwrap();
    assert_eq!(access.url().as_str(), "https://127.0.0.1/r");
    let parent = access
        .run(command(&["config", "--get", "test.parent"], &[]))
        .await;
    assert!(matches!(parent, Err(RemoteError::Failed(Failure::Other))));

    let pairs = [("test.pair", "a"), ("test.pair", "b")];
    let both = command(&["config", "--get-all", "test.pair"], &pairs);
    assert_eq!(access.run(both).await.unwrap(), b"a\nb\n");

    let hash = |input: &[u8], max_stdout: usize| RemoteCommand {
        stdin: Some(input.to_vec()),
        max_stdout,
        ..command(&["hash-object", "--stdin"], &[])
    };
    let id = access.run(hash(b"hello\n", 41)).await.unwrap();
    assert_eq!(id, b"ce013625030ba8dba906f756967f9e9ca394464a\n");
    let long = access.run(hash(b"hello\n", 40)).await;
    assert!(matches!(long, Err(RemoteError::Limit(Limit::Bytes))));
    // `git version` ends without a read of its input.
    let early = RemoteCommand {
        stdin: Some(vec![0; 4 << 20]),
        ..command(&["version"], &[])
    };
    assert!(access.run(early).await.unwrap().starts_with(b"git version"));

    // The list of refs has its own limit of 16 MiB.
    let mut long = Host::new();
    let text = "exec head -c 16777217 /dev/zero\n";
    long.git = script(long.cache.path(), "git", text);
    let listed = long.list("https://127.0.0.1/r", &Credential::None).await;
    assert!(matches!(listed, Err(RemoteError::Limit(Limit::Bytes))));

    let mut absent = Host::new();
    absent.git = "/nonexistent/git".into();
    let local = absent.list("https://127.0.0.1/r", &Credential::None).await;
    assert!(matches!(local, Err(RemoteError::Local(_))));
}

// ---------------------------------------------------------------------------
// SSH
// ---------------------------------------------------------------------------

/// Not a key. The script in place of `ssh` never reads it as one.
fn ssh_key() -> (String, String, Credential) {
    let key = format!(
        "-----BEGIN TEST KEY-----\n{}\n-----END TEST KEY-----",
        random_text()
    );
    let hosts = format!("localhost {}\n", random_text());
    let credential = Credential::SshKey {
        private_key: key.clone(),
        known_hosts: hosts.clone(),
    };
    (key, hosts, credential)
}

#[tokio::test]
async fn ssh_gets_the_checked_address_and_private_key_files() {
    let (_root, bare) = remote_repo();
    let expected = listed_by_git(&bare);
    let (key, hosts, credential) = ssh_key();
    let mut host = Host::new();
    let log = host.cache.path().to_path_buf();
    // `ssh -G` prints the options that the real program reads from these arguments.
    let text = format!(
        "printf '%s\\n' \"$@\" > '{0}/args'\n\
         ls -ld \"$HOME\" \"$HOME/key\" \"$HOME/known_hosts\" > '{0}/modes'\n\
         cat \"$HOME/key\" > '{0}/key'\ncat \"$HOME/known_hosts\" > '{0}/hosts'\n\
         ssh -G \"$@\" > '{0}/options' || exit 99\n\
         for last; do :; done\nexec sh -c \"$last\"\n",
        log.display()
    );
    // `git` must not guess from the name which options the program has.
    host.ssh = script(&log, "client", &text);
    let read = |name: &str| std::fs::read_to_string(log.join(name)).unwrap();

    for (url, port, alias) in [
        (
            format!("ssh://git@localhost:2222{}", bare.display()),
            "2222",
            "[localhost]:2222",
        ),
        (
            format!("git@localhost:{}", bare.display()),
            "22",
            "localhost",
        ),
    ] {
        let list = host.list(&url, &credential).await.unwrap();
        assert_eq!(plain(list), expected, "{url}");
        let args = read("args");
        assert!(!args.contains(key.lines().nth(1).unwrap()), "{args}");
        assert!(
            args.lines()
                .any(|arg| arg == format!("HostKeyAlias={alias}")),
            "{args}"
        );
        let options = read("options");
        let option = |name: &str| {
            let mut lines = options.lines().filter_map(|line| line.split_once(' '));
            lines.find(|(key, _)| *key == name).map(|(_, value)| value)
        };
        let address: std::net::IpAddr = option("hostname").unwrap().parse().unwrap();
        assert!(address.is_loopback());
        assert_eq!(option("port"), Some(port));
        assert_eq!(option("hostkeyalias"), Some(alias));
        assert_eq!(option("stricthostkeychecking"), Some("true"));
        assert_eq!(option("identitiesonly"), Some("yes"));
        assert_eq!(option("identityagent"), Some("none"));
        assert_eq!(option("batchmode"), Some("yes"));
        assert_eq!(option("globalknownhostsfile"), Some("/dev/null"));
        assert_eq!(option("connecttimeout"), Some("15"));
        // A higher level prints text that the host sends before the login.
        assert_eq!(option("loglevel"), Some("ERROR"));
        let known = option("userknownhostsfile").unwrap();
        assert!(
            known.starts_with(host.parent().to_str().unwrap()),
            "{known}"
        );
        assert!(known.ends_with("/known_hosts"), "{known}");
        // Defaults of a new `ssh`, but not of each version.
        for text in ["UpdateHostKeys=no", "CheckHostIP=no"] {
            assert!(args.lines().any(|arg| arg == text), "{args}");
        }
        // Without it, `ssh` reads the configuration of the user of this process.
        assert!(args.starts_with("-F\n/dev/null\n"), "{args}");
        let modes = read("modes");
        let modes: Vec<&str> = modes.lines().filter_map(|line| line.get(..10)).collect();
        assert_eq!(modes, ["drwx------", "-rw-------", "-rw-------"]);
        // `ssh` refuses a key without a line end.
        assert_eq!(read("key"), format!("{key}\n"));
        assert_eq!(read("hosts"), hosts);
        assert!(host.left().is_empty());
    }
}

#[tokio::test]
async fn an_ssh_failure_has_its_reason() {
    let (_, _, credential) = ssh_key();
    let mut host = Host::new();
    for (name, text, reason) in [
        (
            "denied",
            "git@h: Permission denied (publickey).",
            Failure::Authentication,
        ),
        ("changed", "Host key verification failed.", Failure::HostKey),
    ] {
        let text = format!("echo '{text}' >&2\nexit 255\n");
        host.ssh = script(host.cache.path(), name, &text);
        let listed = host.list("git@localhost:r", &credential).await;
        assert!(
            matches!(listed, Err(RemoteError::Failed(r)) if r == reason),
            "{name}"
        );
        assert!(host.left().is_empty());
    }
}

// ---------------------------------------------------------------------------
// End of life
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_deadline_ends_each_process_of_the_command() {
    let stub = HttpStub::start(Answer::Never).await;
    let host = Host::new();
    let access = host.open(&stub.url(), &Credential::None).await.unwrap();
    let started = Instant::now();
    let listed = access.list_refs(started + Duration::from_secs(1)).await;
    assert!(matches!(listed, Err(RemoteError::Limit(Limit::Time))));
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(stub.connections(), 1);
    stub.wait_for_the_end_of_a_connection().await;
    assert_eq!(host.left().len(), 1);
    drop(access);
    assert!(host.left().is_empty());
}

#[tokio::test]
async fn a_dropped_call_ends_each_process_and_deletes_the_files() {
    let stub = HttpStub::start(Answer::Never).await;
    let host = Host::new();
    let access = host.open(&stub.url(), &Credential::None).await.unwrap();
    let call = tokio::spawn(async move { access.list_refs(deadline()).await.is_ok() });
    stub.wait_for_a_connection().await;
    call.abort();
    stub.wait_for_the_end_of_a_connection().await;
    host.wait_until_nothing_is_left().await;

    let (_, _, credential) = ssh_key();
    let mut host = Host::new();
    let started = host.cache.path().join("started");
    let text = format!("echo x > '{}'\nexec sleep 60\n", started.display());
    host.ssh = script(host.cache.path(), "ssh", &text);
    let access = host.open("git@localhost:r", &credential).await.unwrap();
    let call = tokio::spawn(async move { access.list_refs(deadline()).await.is_ok() });
    let running = async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(10), running).await.unwrap();
    assert_eq!(host.left().len(), 1);
    call.abort();
    host.wait_until_nothing_is_left().await;
}

#[test]
fn the_deadline_also_limits_the_name_lookup() {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().max_blocking_threads(1).build();
    runtime.unwrap().block_on(async {
        // The resolver waits for the only blocking thread.
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let busy = tokio::task::spawn_blocking(move || wait.recv().is_err());
        let host = Host::new();
        let end = Instant::now() + Duration::from_millis(100);
        let opened = host.open_until("https://localhost/r", &Credential::None, end);
        let opened = timeout(Duration::from_secs(10), opened).await;
        drop(release);
        assert!(busy.await.unwrap());
        assert!(matches!(
            opened.unwrap(),
            Err(RemoteError::Limit(Limit::Time))
        ));
        assert!(!host.parent().exists());
    });
}

#[tokio::test]
async fn the_deadline_also_limits_the_wait_for_the_directory() {
    let host = Host::new();
    let parent = host.parent();
    drop(PrivateDir::create(&parent, ACCESS_PREFIX).unwrap());
    let lock = std::fs::File::open(parent.join(".lock")).unwrap();
    lock.lock().unwrap();
    let end = Instant::now() + Duration::from_millis(100);
    let opened = host.open_until("https://127.0.0.1/r", &Credential::None, end);
    let opened = timeout(Duration::from_secs(10), opened).await;
    lock.unlock().unwrap();
    assert!(matches!(
        opened.unwrap(),
        Err(RemoteError::Limit(Limit::Time))
    ));
    host.wait_until_nothing_is_left().await;
}

#[tokio::test]
async fn leftovers_go_away_only_if_no_process_uses_the_directory() {
    let host = Host::new();
    let parent = host.parent();
    clear_leftovers(&parent, ACCESS_PREFIX).await.unwrap();
    assert!(!parent.exists());

    let access = host
        .open("https://127.0.0.1/r", &Credential::None)
        .await
        .unwrap();
    let mode = std::fs::metadata(&parent).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
    std::fs::create_dir(parent.join("access-x")).unwrap();
    std::fs::write(parent.join("access-x").join("key"), "x").unwrap();
    std::fs::write(parent.join("access-file"), "x").unwrap();
    std::fs::write(parent.join("other"), "x").unwrap();
    std::fs::write(parent.join("old-access-x"), "x").unwrap();
    clear_leftovers(&parent, ACCESS_PREFIX).await.unwrap();
    assert_eq!(host.left().len(), 5);
    drop(access);
    clear_leftovers(&parent, ACCESS_PREFIX).await.unwrap();
    assert_eq!(host.left(), ["old-access-x", "other"]);

    // Two users of the directory do not wait for each other. The second one has its own
    // thread, so a wait for the lock fails the test and does not hold it.
    let first = PrivateDir::create(&parent, "a-").unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let shared = parent.clone();
    std::thread::spawn(move || sender.send(PrivateDir::create(&shared, "b-")));
    let second = receiver.recv_timeout(Duration::from_secs(5));
    let second = second.unwrap().unwrap();
    drop(first);
    clear_leftovers(&parent, "b-").await.unwrap();
    assert!(second.path().exists());
}
