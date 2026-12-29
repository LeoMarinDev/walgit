//! One checked way to contact a remote Git repository that a caller names (D51).
//!
//! The host resolves one time. An address that is not public is refused, and `git`
//! and `ssh` get only the checked addresses. A redirect is an error, and a proxy has
//! no effect. A credential is in the environment of the child or in a private file:
//! never in an argument, a log line or an error.

use std::ffi::OsString;
use std::fmt;
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use gix_hash::ObjectId;
use rustix::process::{Pid, Signal, kill_process_group, test_kill_process_group};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{Child, ChildStdin, Command};
use tokio::time::{Instant, timeout_at};

use crate::GitError;
use crate::git_command::{enter, git_program};
use crate::push_filter::{DELETE_ATTEMPTS, DELETE_PAUSE};
use crate::stop::task_failed;

/// Name prefix of the directories of [`RemoteAccess`], for [`clear_leftovers`].
pub const ACCESS_PREFIX: &str = "access-";

const LOCK_FILE: &str = ".lock";
const MAX_URL: usize = 2048;
const MAX_TOKEN: usize = 8 * 1024;
const MAX_KEY_FILE: usize = 64 * 1024;
const MAX_REFS: usize = 100_000;
pub(crate) const MAX_REF_OUTPUT: usize = 16 * 1024 * 1024;
const STDERR_KEEP: usize = 64 * 1024;
const MAX_TRACE: u64 = 1024 * 1024;
/// `git fetch` over `ssh` records the protocol version at the depth 3, and the default is 2.
const TRACE_DEPTH: &str = "4";
/// How long [`RemoteAccess::close`] waits for the end of the killed processes.
const END_WAIT: Duration = Duration::from_secs(5);
const END_PAUSE: Duration = Duration::from_millis(10);

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Each text is a constant: no input value and no output of `git` gets into it.
#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("{0}")]
    Refused(&'static str),
    #[error("{0}")]
    Failed(Failure),
    #[error("{0}")]
    Limit(Limit),
    #[error("local error: {0}")]
    Local(#[from] std::io::Error),
}

impl RemoteError {
    pub fn code(&self) -> &'static str {
        match self {
            RemoteError::Invalid(_) => "invalid_request",
            RemoteError::Refused(_) => "remote_refused",
            RemoteError::Failed(failure) => failure.code(),
            RemoteError::Limit(_) => "limit_exceeded",
            RemoteError::Local(_) => "internal",
        }
    }
}

/// Why the remote gave no result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Authentication,
    HostKey,
    Redirect,
    NotFound,
    Resolve,
    Connect,
    Tls,
    Protocol,
    Other,
}

impl Failure {
    /// Each cause that a caller can correct has its own code.
    pub fn code(self) -> &'static str {
        match self {
            Failure::Authentication => "remote_auth_failed",
            Failure::HostKey => "remote_host_key_mismatch",
            Failure::NotFound => "remote_not_found",
            Failure::Resolve | Failure::Connect => "remote_unreachable",
            Failure::Tls => "remote_tls_failed",
            Failure::Redirect | Failure::Protocol | Failure::Other => "remote_failed",
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Failure::Authentication => "authentication failed",
            Failure::HostKey => "the host key does not match the known hosts",
            Failure::Redirect => "the remote answered with a redirect",
            Failure::NotFound => "repository not found",
            Failure::Resolve => "the host name does not resolve",
            Failure::Connect => "connection failed",
            Failure::Tls => "the TLS connection failed",
            Failure::Protocol => "the answer is not valid",
            Failure::Other => "the remote command failed",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    Time,
    Bytes,
    Refs,
}

impl fmt::Display for Limit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Limit::Time => "time limit reached",
            Limit::Bytes => "size limit reached",
            Limit::Refs => "too many refs",
        })
    }
}

// ---------------------------------------------------------------------------
// Input of a caller
// ---------------------------------------------------------------------------

/// How to authenticate at a remote. `Debug` prints only the kind.
#[derive(Default, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Credential {
    #[default]
    None,
    HttpsToken {
        username: String,
        token: String,
    },
    SshKey {
        private_key: String,
        known_hosts: String,
    },
}

impl Credential {
    pub fn kind(&self) -> &'static str {
        match self {
            Credential::None => "none",
            Credential::HttpsToken { .. } => "https_token",
            Credential::SshKey { .. } => "ssh_key",
        }
    }

    fn check(&self, scheme: Scheme) -> Result<(), RemoteError> {
        let ssh = scheme == Scheme::Ssh;
        match self {
            Credential::None if ssh => Err(RemoteError::Invalid("an SSH URL needs an SSH key")),
            Credential::None => Ok(()),
            Credential::HttpsToken { .. } if ssh => {
                Err(RemoteError::Invalid("a token is only for an HTTPS URL"))
            }
            Credential::HttpsToken { username, token } => {
                // A line end would add a line to the answer of the credential helper.
                let valid = |text: &str| {
                    !text.is_empty() && text.len() <= MAX_TOKEN && !text.contains(char::is_control)
                };
                if valid(username) && valid(token) {
                    Ok(())
                } else {
                    Err(RemoteError::Invalid(
                        "the user name or the token is not valid",
                    ))
                }
            }
            Credential::SshKey { .. } if !ssh => {
                Err(RemoteError::Invalid("an SSH key is only for an SSH URL"))
            }
            Credential::SshKey {
                private_key,
                known_hosts,
            } => {
                let valid = |text: &str| text.len() <= MAX_KEY_FILE && !text.contains('\0');
                if !valid(private_key) || !private_key.starts_with("-----BEGIN ") {
                    Err(RemoteError::Invalid("the private key is not valid"))
                } else if !valid(known_hosts) || known_hosts.trim().is_empty() {
                    Err(RemoteError::Invalid("the known hosts are not valid"))
                } else {
                    Ok(())
                }
            }
        }
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scheme {
    Https,
    Http,
    Ssh,
}

impl Scheme {
    fn name(self) -> &'static str {
        match self {
            Scheme::Https => "https",
            Scheme::Http => "http",
            Scheme::Ssh => "ssh",
        }
    }
}

/// A checked URL. It never has a password, a query or a fragment.
#[derive(Debug, Clone)]
pub struct RemoteUrl {
    text: String,
    scheme: Scheme,
    host: String,
    port: u16,
}

impl RemoteUrl {
    /// Accepts `https://`, `http://`, `ssh://` and the short form `user@host:path`.
    pub fn parse(raw: &str) -> Result<Self, RemoteError> {
        // Before the parser: it removes tabs and line ends.
        if raw.len() > MAX_URL || raw.contains(char::is_control) || raw.trim() != raw {
            return Err(RemoteError::Invalid("the URL is not valid"));
        }
        if raw.contains("://") {
            Self::parse_url(raw)
        } else {
            Self::parse_short(raw)
        }
    }

    fn parse_url(raw: &str) -> Result<Self, RemoteError> {
        let url = url::Url::parse(raw).map_err(|_| RemoteError::Invalid("the URL is not valid"))?;
        let (scheme, default_port) = match url.scheme() {
            "https" => (Scheme::Https, 443),
            "http" => (Scheme::Http, 80),
            "ssh" => (Scheme::Ssh, 22),
            _ => return Err(RemoteError::Refused("the scheme must be https or ssh")),
        };
        if url.query().is_some() || url.fragment().is_some() {
            return Err(RemoteError::Invalid(
                "the URL must not have a query or a fragment",
            ));
        }
        if has_encoded_control(url.path()) {
            return Err(RemoteError::Invalid("the path of the URL is not valid"));
        }
        if url.password().is_some() || (scheme != Scheme::Ssh && !url.username().is_empty()) {
            return Err(RemoteError::Invalid("the URL must not have a credential"));
        }
        if scheme == Scheme::Ssh {
            check_user(url.username())?;
            if url.path().is_empty() {
                return Err(RemoteError::Invalid("the path of the URL is not valid"));
            }
        }
        let host = match url.host() {
            Some(url::Host::Domain(name)) => host_name(name)?,
            Some(url::Host::Ipv4(ip)) => ip.to_string(),
            Some(url::Host::Ipv6(ip)) => ip.to_string(),
            None => return Err(RemoteError::Invalid("the URL needs a host")),
        };
        let port = url.port().unwrap_or(default_port);
        if port == 0 {
            return Err(RemoteError::Invalid("the port of the URL is not valid"));
        }
        Ok(Self {
            text: url.into(),
            scheme,
            host,
            port,
        })
    }

    fn parse_short(raw: &str) -> Result<Self, RemoteError> {
        const FORM: RemoteError = RemoteError::Invalid("the URL is not valid");
        let (user, rest) = raw.split_once('@').ok_or(FORM)?;
        check_user(user)?;
        let (host, path) = if let Some(rest) = rest.strip_prefix('[') {
            let (ip, path) = rest.split_once("]:").ok_or(FORM)?;
            let ip: Ipv6Addr = ip.parse().map_err(|_| FORM)?;
            (ip.to_string(), path)
        } else {
            let (name, path) = rest.split_once(':').ok_or(FORM)?;
            (host_name(name)?, path)
        };
        if path.is_empty() || path.starts_with(['-', ':']) {
            return Err(RemoteError::Invalid("the path of the URL is not valid"));
        }
        let text = if host.contains(':') {
            format!("{user}@[{host}]:{path}")
        } else {
            format!("{user}@{host}:{path}")
        };
        Ok(Self {
            text,
            scheme: Scheme::Ssh,
            host,
            port: 22,
        })
    }

    /// The form for `git` and for a log line.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Lowercase. An IPv6 address has no brackets.
    pub fn host(&self) -> &str {
        &self.host
    }
}

fn check_user(user: &str) -> Result<(), RemoteError> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
    if user.is_empty() || user.starts_with('-') || !user.bytes().all(valid) {
        return Err(RemoteError::Invalid("an SSH URL needs a valid user"));
    }
    Ok(())
}

/// `curl` could miss the pinned address of a name with a dot at its end.
fn host_name(name: &str) -> Result<String, RemoteError> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
    if name.is_empty() || name.starts_with('-') || name.ends_with('.') || !name.bytes().all(valid) {
        return Err(RemoteError::Invalid("the host of the URL is not valid"));
    }
    Ok(name.to_ascii_lowercase())
}

fn has_encoded_control(path: &str) -> bool {
    path.as_bytes().windows(3).any(|w| {
        matches!(w, [b'%', b'0' | b'1', d] if d.is_ascii_hexdigit())
            || matches!(w, [b'%', b'7', b'f' | b'F'])
    })
}

// ---------------------------------------------------------------------------
// Address check
// ---------------------------------------------------------------------------

/// One address that is not public refuses the remote, whatever the others are.
fn check_addresses(addresses: &[SocketAddr], private: bool) -> Result<(), RemoteError> {
    if addresses.is_empty() {
        return Err(RemoteError::Failed(Failure::Resolve));
    }
    if private || addresses.iter().all(|a| is_public(a.ip())) {
        return Ok(());
    }
    Err(RemoteError::Refused(
        "the address of the remote is not public",
    ))
}

fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map_or_else(|| is_public_v6(ip), is_public_v4),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !matches!(
        (a, b, c),
        (0 | 10 | 127 | 224.., _, _)
            | (100, 64..=127, _)
            | (169, 254, _)
            | (172, 16..=31, _)
            | (192, 0, 0 | 2)
            | (192, 88, 99)
            | (192, 168, _)
            | (198, 18 | 19, _)
            | (198, 51, 100)
            | (203, 0, 113)
    )
}

/// A list of the permitted range: each form that carries an IPv4 address (NAT64,
/// 6to4, Teredo, IPv4-compatible) is outside of it and needs no decoder.
fn is_public_v6(ip: Ipv6Addr) -> bool {
    let [a, b, ..] = ip.segments();
    let reserved = matches!(
        (a, b),
        (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, 0..=0x0fff)
    );
    (0x2000..=0x3fff).contains(&a) && !reserved
}

// ---------------------------------------------------------------------------
// Private directory
// ---------------------------------------------------------------------------

/// A directory with mode 0700 below `parent`, and a shared lock on `<parent>/.lock`.
/// Drop deletes the directory first and then gives up the lock.
pub struct PrivateDir {
    dir: tempfile::TempDir,
    _lock: HeldLock,
}

struct HeldLock(std::fs::File);

impl Drop for HeldLock {
    fn drop(&mut self) {
        // The child of another thread can hold a copy of the descriptor until its exec.
        let _ = self.0.unlock();
    }
}

impl PrivateDir {
    /// Blocks: call it on a blocking thread.
    pub fn create(parent: &Path, prefix: &str) -> std::io::Result<Self> {
        let parent = std::path::absolute(parent)?;
        if let Some(above) = parent.parent() {
            std::fs::create_dir_all(above)?;
        }
        match std::fs::DirBuilder::new().mode(0o700).create(&parent) {
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
            _ => {}
        }
        let lock = open_lock(&parent)?;
        lock.lock_shared()?;
        let lock = HeldLock(lock);
        let dir = tempfile::Builder::new()
            .prefix(prefix)
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(&parent)?;
        Ok(Self { dir, _lock: lock })
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Blocks. Unlike the drop, it repeats a failed delete and reports the last error.
    fn delete(self) -> std::io::Result<()> {
        let mut result = Ok(());
        for _ in 0..DELETE_ATTEMPTS {
            result = match std::fs::remove_dir_all(self.path()) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
                _ => return Ok(()),
            };
            std::thread::sleep(DELETE_PAUSE);
        }
        result
    }
}

fn open_lock(parent: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(parent.join(LOCK_FILE))
}

/// Deletes each entry of `parent` with this prefix that an earlier process left. It
/// deletes nothing while a [`PrivateDir`] below `parent` exists, also in another process.
pub async fn clear_leftovers(parent: &Path, prefix: &'static str) -> std::io::Result<()> {
    let parent = parent.to_path_buf();
    tokio::task::spawn_blocking(move || clear_leftovers_blocking(&parent, prefix))
        .await
        .map_err(task_failed)?
}

fn clear_leftovers_blocking(parent: &Path, prefix: &str) -> std::io::Result<()> {
    if !parent.try_exists()? {
        return Ok(());
    }
    let lock = open_lock(parent)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(()),
        Err(std::fs::TryLockError::Error(e)) => return Err(e),
    }
    let _lock = HeldLock(lock);
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        if !entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_bytes())
        {
            continue;
        }
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(entry.path())?;
        } else {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Access
// ---------------------------------------------------------------------------

/// Variables of this process that a child keeps. Everything else is removed, so a
/// proxy, a trace, an agent or an askpass program of the host has no effect.
const KEPT_VARIABLES: &[&str] = &[
    "PATH",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NIX_SSL_CERT_FILE",
    "GIT_SSL_CAINFO",
    "GIT_SSL_CAPATH",
];

/// Constant, because `git` gives it to a shell. The values are variables of the child.
const CREDENTIAL_HELPER: &str = r#"!f() { test "$1" = get && printf "username=%s\npassword=%s\n" "$REMOTE_USERNAME" "$REMOTE_TOKEN"; }; f"#;

/// `git` with a clean environment and no configuration of the host. It has no
/// credential, so it is also for local commands. `home` is a private directory.
/// A start in a repository uses [`base_command_in`].
pub(crate) fn base_command(git: &Path, home: &Path) -> Command {
    let mut command = Command::from(git_program(git));
    command.env_clear();
    for name in KEPT_VARIABLES {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
        .env("HOME", home)
        .env("LC_ALL", "C")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1");
    if let Some(above) = home.parent() {
        command.env("GIT_CEILING_DIRECTORIES", above);
    }
    command
}

/// [`base_command`] in the repository `git_dir`, after the check of its configuration.
pub fn base_command_in(git: &Path, home: &Path, git_dir: &Path) -> Result<Command, GitError> {
    let mut command = base_command(git, home);
    enter(command.as_std_mut(), git_dir)?;
    Ok(command)
}

pub struct OpenRemote<'a> {
    pub url: &'a RemoteUrl,
    pub credential: &'a Credential,
    /// Hosts that can have a private address or use `http`.
    pub private_hosts: &'a [String],
    /// Parent of the private directory.
    pub parent: &'a Path,
    pub git: &'a Path,
    pub ssh: &'a Path,
    pub deadline: Instant,
}

/// One remote with checked and pinned addresses. Drop deletes the key files.
pub struct RemoteAccess {
    url: RemoteUrl,
    git: PathBuf,
    env: Vec<(&'static str, OsString)>,
    config: Vec<(&'static str, String)>,
    dir: PrivateDir,
    /// Process groups without a normal end so far, for [`RemoteAccess::close`].
    groups: Mutex<Vec<Pid>>,
}

pub struct RemoteCommand<'a> {
    pub args: &'a [&'a str],
    /// More configuration pairs. The pairs of the access come after them and win.
    pub config: &'a [(&'a str, &'a str)],
    pub stdin: Option<Vec<u8>>,
    pub max_stdout: usize,
    pub deadline: Instant,
}

impl RemoteAccess {
    pub async fn open(req: OpenRemote<'_>) -> Result<Self, RemoteError> {
        req.credential.check(req.url.scheme)?;
        let private = req
            .private_hosts
            .iter()
            .any(|host| host.eq_ignore_ascii_case(req.url.host()));
        if req.url.scheme == Scheme::Http && !private {
            return Err(RemoteError::Refused("the scheme must be https or ssh"));
        }
        let lookup = tokio::net::lookup_host((req.url.host(), req.url.port));
        let addresses: Vec<SocketAddr> = timeout_at(req.deadline, lookup)
            .await
            .map_err(|_| RemoteError::Limit(Limit::Time))?
            .map_err(|_| RemoteError::Failed(Failure::Resolve))?
            .collect();
        check_addresses(&addresses, private)?;
        Self::prepare(&req, &addresses).await
    }

    /// The part of `open` after the address check.
    async fn prepare(req: &OpenRemote<'_>, addresses: &[SocketAddr]) -> Result<Self, RemoteError> {
        let parent = req.parent.to_path_buf();
        let files = match req.credential {
            Credential::SshKey {
                private_key,
                known_hosts,
            } => Some((private_key.clone(), known_hosts.clone())),
            _ => None,
        };
        // If the caller goes away, the task still ends and its result is dropped.
        let create = tokio::task::spawn_blocking(move || {
            let dir = PrivateDir::create(&parent, ACCESS_PREFIX)?;
            if let Some((mut key, known_hosts)) = files {
                if !key.ends_with('\n') {
                    key.push('\n');
                }
                write_private(&dir.path().join("key"), &key)?;
                write_private(&dir.path().join("known_hosts"), &known_hosts)?;
            }
            Ok::<_, std::io::Error>(dir)
        });
        let dir = timeout_at(req.deadline, create)
            .await
            .map_err(|_| RemoteError::Limit(Limit::Time))?
            .map_err(task_failed)??;

        let mut env = vec![("GIT_ALLOW_PROTOCOL", req.url.scheme.name().into())];
        let mut config = Vec::new();
        if req.url.scheme == Scheme::Ssh {
            let command = ssh_command(req.ssh, dir.path(), req.url, addresses)?;
            env.push(("GIT_SSH_VARIANT", "ssh".into()));
            env.push(("GIT_SSH_COMMAND", command.into()));
        } else {
            // An empty value removes each earlier helper.
            config.push(("credential.helper", String::new()));
            if let Credential::HttpsToken { username, token } = req.credential {
                config.push(("credential.helper", CREDENTIAL_HELPER.to_owned()));
                env.push(("REMOTE_USERNAME", username.into()));
                env.push(("REMOTE_TOKEN", token.into()));
            }
            config.push(("http.followRedirects", "false".to_owned()));
            config.push(("http.proxy", String::new()));
            if req.url.host().parse::<IpAddr>().is_err() {
                config.push(("http.curloptResolve", curl_resolve(req.url, addresses)));
            }
        }
        Ok(Self {
            url: req.url.clone(),
            git: req.git.to_path_buf(),
            env,
            config,
            dir,
            groups: Mutex::new(Vec::new()),
        })
    }

    pub fn url(&self) -> &RemoteUrl {
        &self.url
    }
}

fn write_private(path: &Path, text: &str) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(text.as_bytes())
}

/// `<host>:<port>:<address>[,<address>]`: `curl` then asks no resolver for this name.
fn curl_resolve(url: &RemoteUrl, addresses: &[SocketAddr]) -> String {
    let list: Vec<String> = addresses
        .iter()
        .map(|address| match address.ip() {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        })
        .collect();
    format!("{}:{}:{}", url.host, url.port, list.join(","))
}

/// The value of `GIT_SSH_COMMAND`. A shell reads it, so each value is in single quotes.
fn ssh_command(
    ssh: &Path,
    dir: &Path,
    url: &RemoteUrl,
    addresses: &[SocketAddr],
) -> Result<String, RemoteError> {
    // `HostName` takes one address, and many hosts have no IPv6 route.
    let address = addresses
        .iter()
        .find(|address| address.is_ipv4())
        .or_else(|| addresses.first())
        .ok_or(RemoteError::Failed(Failure::Resolve))?
        .ip();
    let ssh = plain_path(ssh)?;
    let dir = plain_path(dir)?;
    // The form of an entry in a known hosts file.
    let alias = if url.port == 22 {
        url.host.clone()
    } else {
        format!("[{}]:{}", url.host, url.port)
    };
    // A higher log level prints text that the host sends before the login.
    Ok(format!(
        "'{ssh}' -F /dev/null -i '{dir}/key' -o IdentitiesOnly=yes -o IdentityAgent=none \
         -o BatchMode=yes -o StrictHostKeyChecking=yes \
         -o 'UserKnownHostsFile={dir}/known_hosts' -o GlobalKnownHostsFile=/dev/null \
         -o UpdateHostKeys=no -o CheckHostIP=no -o 'HostName={address}' \
         -o 'HostKeyAlias={alias}' -o ConnectTimeout=15 -o LogLevel=ERROR"
    ))
}

/// A shell reads the path, and `ssh` splits a value at a space.
fn plain_path(path: &Path) -> Result<&str, RemoteError> {
    let valid = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-');
    path.to_str()
        .filter(|text| text.bytes().all(valid))
        .ok_or_else(|| {
            RemoteError::Local(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "the path of the cache or of ssh has a character that ssh cannot use",
            ))
        })
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// Kills the process group of a child. A kill of `git` alone leaves its transport
/// helper alive, and that helper keeps the connection open.
pub(crate) struct GroupGuard<'a> {
    access: &'a RemoteAccess,
    group: Option<Pid>,
}

impl GroupGuard<'_> {
    /// After the normal end of the child: there is no process to kill or to wait for.
    pub(crate) fn finish(mut self) {
        if let Some(group) = self.group.take() {
            self.access.groups().retain(|other| *other != group);
        }
    }
}

impl Drop for GroupGuard<'_> {
    fn drop(&mut self) {
        if let Some(group) = self.group {
            let _ = kill_process_group(group, Signal::KILL);
        }
    }
}

/// The end of one `git`. Its stderr does not leave this module.
struct Ended {
    out: Vec<u8>,
    message: Vec<u8>,
    status: ExitStatus,
}

/// Result of a fetch by ID. It has no text of the remote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fetched {
    Done,
    /// The remote does not have the object.
    NotOurRef,
    /// The remote refuses the ID. It can still have the object.
    RefusedById,
    Failed(Failure),
}

impl RemoteAccess {
    fn groups(&self) -> MutexGuard<'_, Vec<Pid>> {
        self.groups.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn dir(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn git(&self) -> &Path {
        &self.git
    }

    /// A local command in a repository below the private directory. It has no credential.
    pub(crate) fn local(&self, git_dir: &Path) -> Result<Command, GitError> {
        base_command_in(&self.git, self.dir(), git_dir)
    }

    /// Starts `command` in its own process group. Declare the guard after the child, so
    /// that it drops first: the group exists until the child is reaped.
    pub(crate) fn start(&self, command: &mut Command) -> std::io::Result<(Child, GroupGuard<'_>)> {
        let child = command
            .current_dir(self.dir())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()?;
        let id = child.id().and_then(|id| i32::try_from(id).ok());
        let group = id.and_then(Pid::from_raw);
        self.groups().extend(group);
        Ok((
            child,
            GroupGuard {
                access: self,
                group,
            },
        ))
    }

    /// Runs `git` and returns its stdout. The working directory is the private
    /// directory. Drop of the future kills `git` and each process that it started.
    pub async fn run(&self, cmd: RemoteCommand<'_>) -> Result<Vec<u8>, RemoteError> {
        let end = self.finish(cmd, None).await?;
        if end.status.success() {
            return Ok(end.out);
        }
        Err(RemoteError::Failed(self.cause(&end)))
    }

    fn cause(&self, end: &Ended) -> Failure {
        let reason = classify(&end.message, &self.url);
        tracing::info!(host = %self.url.host, exit = ?end.status.code(), %reason, "remote git failed");
        reason
    }

    /// Runs a `git fetch` of the object `id`. `trace` is a new file in the private
    /// directory, for the version of the protocol.
    pub(crate) async fn fetch_id(
        &self,
        cmd: RemoteCommand<'_>,
        id: &ObjectId,
        trace: &Path,
    ) -> Result<Fetched, RemoteError> {
        let end = self.finish(cmd, Some(trace)).await?;
        if end.status.success() {
            return Ok(Fetched::Done);
        }
        let path = trace.to_path_buf();
        let trace = tokio::task::spawn_blocking(move || read_trace(&path))
            .await
            .map_err(task_failed)?;
        Ok(refusal(&end.message, &trace, id).unwrap_or_else(|| Fetched::Failed(self.cause(&end))))
    }

    async fn finish(
        &self,
        cmd: RemoteCommand<'_>,
        trace: Option<&Path>,
    ) -> Result<Ended, RemoteError> {
        let mut command = base_command(&self.git, self.dir());
        let own = self
            .config
            .iter()
            .map(|(key, value)| (*key, value.as_str()));
        let mut count = 0_usize;
        for (key, value) in cmd.config.iter().copied().chain(own) {
            command
                .env(format!("GIT_CONFIG_KEY_{count}"), key)
                .env(format!("GIT_CONFIG_VALUE_{count}"), value);
            count += 1;
        }
        // A configuration pair has no effect on the trace.
        if let Some(trace) = trace {
            command
                .env("GIT_TRACE2_EVENT", trace)
                .env("GIT_TRACE2_EVENT_NESTING", TRACE_DEPTH);
        }
        let input = if cmd.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        };
        command
            .args(cmd.args)
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .env("GIT_CONFIG_COUNT", count.to_string())
            .stdin(input)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (mut child, group) = self.start(&mut command)?;
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(std::io::Error::other("git pipes unavailable").into());
        };
        let stdin = child.stdin.take();
        let work = async {
            let (out, message, ()) = tokio::try_join!(
                read_limited(stdout, cmd.max_stdout),
                read_message(stderr),
                write_input(stdin, cmd.stdin),
            )?;
            // Not beside the pipes: a helper can still hold them after the end of `git`,
            // and the guard must not kill a group whose leader is reaped.
            let status = child.wait().await?;
            Ok::<_, RemoteError>(Ended {
                out,
                message,
                status,
            })
        };
        let end = timeout_at(cmd.deadline, work)
            .await
            .map_err(|_| RemoteError::Limit(Limit::Time))??;
        group.finish();
        Ok(end)
    }

    /// Waits for the end of each killed process and deletes the private directory. A
    /// killed process can still end one system call, so the drop alone can leave files.
    /// `self` by value: no command runs any more.
    pub async fn close(self) -> std::io::Result<()> {
        let mut groups = self
            .groups
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let end = Instant::now() + END_WAIT;
        loop {
            groups.retain(|group| test_kill_process_group(*group) != Err(rustix::io::Errno::SRCH));
            if groups.is_empty() {
                break;
            }
            if Instant::now() >= end {
                tracing::warn!(groups = groups.len(), "processes of a remote access stay");
                break;
            }
            tokio::time::sleep(END_PAUSE).await;
        }
        let dir = self.dir;
        tokio::task::spawn_blocking(move || dir.delete())
            .await
            .map_err(task_failed)?
    }

    /// The branches and tags of the remote, in the sequence of `git ls-remote`.
    pub async fn list_refs(&self, deadline: Instant) -> Result<RemoteRefs, RemoteError> {
        let args = [
            "ls-remote",
            "--symref",
            "--",
            self.url.as_str(),
            "HEAD",
            "refs/heads/*",
            "refs/tags/*",
        ];
        let out = self
            .run(RemoteCommand {
                args: &args,
                config: &[],
                stdin: None,
                max_stdout: MAX_REF_OUTPUT,
                deadline,
            })
            .await?;
        let (refs, skipped) = parse_refs(&out)?;
        if skipped > 0 {
            tracing::warn!(host = %self.url.host, skipped, "remote refs with an invalid name");
        }
        Ok(refs)
    }
}

/// `pipe` until its end, or an error at the first byte above `max`.
async fn read_limited(pipe: impl AsyncRead + Unpin, max: usize) -> Result<Vec<u8>, RemoteError> {
    let mut out = Vec::new();
    let limit = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1);
    pipe.take(limit).read_to_end(&mut out).await?;
    if out.len() > max {
        return Err(RemoteError::Limit(Limit::Bytes));
    }
    Ok(out)
}

/// The text of `pipe`, or nothing if it is too long: without its start it proves nothing.
async fn read_message(pipe: impl AsyncRead + Unpin) -> Result<Vec<u8>, RemoteError> {
    let (text, cut) = read_end(pipe).await?;
    Ok(if cut { Vec::new() } else { text })
}

/// The trace of one `git`, or nothing if it is absent or too long.
fn read_trace(path: &Path) -> Vec<u8> {
    use std::io::Read as _;
    let mut text = Vec::new();
    let read =
        std::fs::File::open(path).and_then(|file| file.take(MAX_TRACE + 1).read_to_end(&mut text));
    match read {
        Ok(size) if u64::try_from(size).is_ok_and(|size| size <= MAX_TRACE) => text,
        _ => Vec::new(),
    }
}

/// How the remote refused the object `id`, if stderr has exactly this line. With protocol 0,
/// a remote can give the first text for an object that it has but that no ref names, so
/// only protocol 2 makes it a proof.
fn refusal(stderr: &[u8], trace: &[u8], id: &ObjectId) -> Option<Fetched> {
    let absent = format!("fatal: remote error: upload-pack: not our ref {id}");
    let refused = format!("error: Server does not allow request for unadvertised object {id}");
    let text = String::from_utf8_lossy(stderr);
    if text.lines().any(|line| line == absent) {
        return Some(if is_protocol_2(trace) {
            Fetched::NotOurRef
        } else {
            Fetched::RefusedById
        });
    }
    text.lines()
        .any(|line| line == refused)
        .then_some(Fetched::RefusedById)
}

/// The trace names the version 2 and no other version.
fn is_protocol_2(trace: &[u8]) -> bool {
    let text = String::from_utf8_lossy(trace);
    let mut versions = text
        .lines()
        .filter(|line| line.contains(r#""key":"negotiated-version""#))
        .peekable();
    versions.peek().is_some() && versions.all(|line| line.contains(r#""value":"2""#))
}

/// The end of `pipe`, at most `2 * STDERR_KEEP` bytes, and `true` if its start is lost.
/// It reads to the end, because a full pipe blocks the child.
pub(crate) async fn read_end(mut pipe: impl AsyncRead + Unpin) -> std::io::Result<(Vec<u8>, bool)> {
    let mut tail = Vec::new();
    let mut cut = false;
    while pipe.read_buf(&mut tail).await? > 0 {
        if tail.len() > 2 * STDERR_KEEP {
            tail.drain(..tail.len() - STDERR_KEEP);
            cut = true;
        }
    }
    Ok((tail, cut))
}

async fn write_input(pipe: Option<ChildStdin>, input: Option<Vec<u8>>) -> Result<(), RemoteError> {
    if let (Some(mut pipe), Some(input)) = (pipe, input) {
        match pipe.write_all(&input).await {
            // `git` ended early. Its exit code tells the reason.
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            written => written?,
        }
    }
    Ok(())
}

/// The start of a cause that `git` prints after the URL. The first row that matches wins.
const HTTP_CAUSES: &[(&str, Failure)] = &[
    (
        "The requested URL returned error: 401",
        Failure::Authentication,
    ),
    (
        "The requested URL returned error: 403",
        Failure::Authentication,
    ),
    ("The requested URL returned error: 30", Failure::Redirect),
    ("Could not resolve host", Failure::Resolve),
    ("Failed to connect to ", Failure::Connect),
    ("Connection timed out", Failure::Connect),
    ("Recv failure: Connection reset", Failure::Connect),
    ("Send failure: Connection reset", Failure::Connect),
    ("Empty reply from server", Failure::Connect),
    ("server verification failed", Failure::Tls),
    ("SSL certificate", Failure::Tls),
    ("SSL: ", Failure::Tls),
    ("GnuTLS, handshake failed", Failure::Tls),
    ("TLS connect error", Failure::Tls),
    ("OpenSSL SSL_connect", Failure::Tls),
];

/// The start of a line of `ssh`, or of a host over SSH.
const SSH_LINES: &[(&str, Failure)] = &[
    // The server writes the rest of this line and can add more lines.
    ("Received disconnect from ", Failure::Other),
    ("Host key verification failed", Failure::HostKey),
    ("ssh: connect to host ", Failure::Connect),
    ("Connection timed out", Failure::Connect),
    ("Connection reset by ", Failure::Connect),
    ("Connection closed by ", Failure::Connect),
    (
        "kex_exchange_identification: Connection closed",
        Failure::Connect,
    ),
    (
        "kex_exchange_identification: read: Connection reset",
        Failure::Connect,
    ),
    ("ERROR: Repository not found", Failure::NotFound),
];

const PROTOCOL_ERRORS: &[&str] = &[
    "protocol error",
    "bad line length",
    "invalid server response",
];

/// Maps stderr to a fixed reason. The text itself goes nowhere: the remote controls a
/// part of it, and it could send a credential back. A text without a known cause gives
/// [`Failure::Other`], because a code must not claim more than the text proves.
fn classify(stderr: &[u8], url: &RemoteUrl) -> Failure {
    let text = String::from_utf8_lossy(stderr);
    let mut lines = text.lines();
    let cause = if url.scheme == Scheme::Ssh {
        lines.find_map(ssh_cause)
    } else {
        lines.find_map(|line| http_cause(line, url.as_str()))
    };
    cause.unwrap_or(Failure::Other)
}

fn starts(text: &str, rows: &[(&str, Failure)]) -> Option<Failure> {
    rows.iter()
        .find(|(start, _)| text.starts_with(start))
        .map(|(_, failure)| *failure)
}

fn is_protocol_error(text: &str) -> bool {
    PROTOCOL_ERRORS.iter().any(|start| text.starts_with(start))
}

/// The reason of the first error line of `git`. Text of the remote can follow that line
/// without a mark, so no later line counts.
fn http_cause(line: &str, url: &str) -> Option<Failure> {
    if let Some(rest) = line.strip_prefix("error: RPC failed; ") {
        let cause = rest
            .split_once("curl ")
            .and_then(|(_, rest)| rest.split_once(' '));
        return Some(
            cause
                .and_then(|(_, cause)| starts(cause, HTTP_CAUSES))
                .unwrap_or(Failure::Other),
        );
    }
    Some(fatal_cause(line.strip_prefix("fatal: ")?, url))
}

fn fatal_cause(text: &str, url: &str) -> Failure {
    // `git` adds a `/` at the end. The URL is not a part of the cause.
    let after_url = |start: &str| {
        let rest = text.strip_prefix(start)?.strip_prefix(url)?;
        Some(rest.strip_prefix('/').unwrap_or(rest))
    };
    if let Some(cause) = after_url("unable to access '").and_then(|rest| rest.strip_prefix("': ")) {
        return starts(cause, HTTP_CAUSES).unwrap_or(Failure::Other);
    }
    if after_url("repository '").is_some_and(|rest| rest == "' not found") {
        return Failure::NotFound;
    }
    if [
        "Authentication failed for '",
        "could not read Username for '",
        "could not read Password for '",
    ]
    .iter()
    .any(|start| text.starts_with(start))
    {
        return Failure::Authentication;
    }
    let not_git = after_url("").is_some_and(|rest| rest.starts_with("info/refs not valid: "));
    if not_git || is_protocol_error(text) {
        return Failure::Protocol;
    }
    Failure::Other
}

/// `ssh` gives text of the host without a mark after the login, so that text can match.
fn ssh_cause(line: &str) -> Option<Failure> {
    let refused = line
        .split_once(": Permission denied (")
        .is_some_and(|(login, _)| login.contains('@') && !login.contains(' '));
    if refused {
        return Some(Failure::Authentication);
    }
    if let Some(text) = line.strip_prefix("fatal: ") {
        if text.starts_with('\'') && text.ends_with("' does not appear to be a git repository") {
            return Some(Failure::NotFound);
        }
        return is_protocol_error(text).then_some(Failure::Protocol);
    }
    starts(line, SSH_LINES)
}

// ---------------------------------------------------------------------------
// Refs
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Serialize)]
pub struct RemoteRefs {
    /// The target of `HEAD`. None if the remote is empty or its `HEAD` is detached.
    pub head: Option<String>,
    pub refs: Vec<RemoteRef>,
}

#[derive(Debug, Serialize)]
pub struct RemoteRef {
    pub name: String,
    pub sha: String,
    /// The object that an annotated tag names.
    pub peeled: Option<String>,
}

/// Reads the output of `git ls-remote --symref`. Returns also the number of names that
/// this server cannot store.
fn parse_refs(out: &[u8]) -> Result<(RemoteRefs, usize), RemoteError> {
    const INVALID: RemoteError = RemoteError::Failed(Failure::Protocol);
    let mut list = RemoteRefs::default();
    let mut skipped = 0;
    for line in out.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let tab = line.iter().position(|b| *b == b'\t').ok_or(INVALID)?;
        let (value, name) = line.split_at(tab);
        let name = name.strip_prefix(b"\t").unwrap_or(name);
        if let Some(target) = value.strip_prefix(b"ref: ") {
            if name == b"HEAD" {
                list.head = std::str::from_utf8(target)
                    .ok()
                    .filter(|target| crate::validate_ref_name(target).is_ok())
                    .map(str::to_owned);
            }
            continue;
        }
        // The pattern `HEAD` also matches the end of another name.
        if !name.starts_with(b"refs/heads/") && !name.starts_with(b"refs/tags/") {
            continue;
        }
        let sha = std::str::from_utf8(value)
            .ok()
            .filter(|sha| crate::validate_oid(sha).is_ok() && sha.bytes().any(|b| b != b'0'))
            .ok_or(INVALID)?;
        if let Some(tag) = name.strip_suffix(b"^{}") {
            if let Some(last) = list.refs.last_mut()
                && last.name.as_bytes() == tag
            {
                last.peeled = Some(sha.to_owned());
            }
            continue;
        }
        let Some(name) = std::str::from_utf8(name)
            .ok()
            .filter(|name| crate::validate_ref_name(name).is_ok())
        else {
            skipped += 1;
            continue;
        };
        if list.refs.len() == MAX_REFS {
            return Err(RemoteError::Limit(Limit::Refs));
        }
        list.refs.push(RemoteRef {
            name: name.to_owned(),
            sha: sha.to_owned(),
            peeled: None,
        });
    }
    Ok((list, skipped))
}

#[cfg(test)]
mod tests {
    use serde::de::value::{Error as ValueError, MapDeserializer};

    use super::*;

    fn invalid(raw: &str) -> bool {
        matches!(RemoteUrl::parse(raw), Err(RemoteError::Invalid(_)))
    }

    #[test]
    fn a_url_keeps_its_host_and_port() {
        for (raw, text, host, port) in [
            (
                "https://h.example/r.git",
                "https://h.example/r.git",
                "h.example",
                443,
            ),
            (
                "https://H.example:8443/r",
                "https://h.example:8443/r",
                "h.example",
                8443,
            ),
            ("http://h.example/r", "http://h.example/r", "h.example", 80),
            (
                "https://[2606:4700::1111]/r",
                "https://[2606:4700::1111]/r",
                "2606:4700::1111",
                443,
            ),
            ("https://0x7f.1/r", "https://127.0.0.1/r", "127.0.0.1", 443),
            (
                "ssh://git@h.example:2222/r.git",
                "ssh://git@h.example:2222/r.git",
                "h.example",
                2222,
            ),
            (
                "ssh://git@h.example/r.git",
                "ssh://git@h.example/r.git",
                "h.example",
                22,
            ),
            (
                "git@H.example:o/r.git",
                "git@h.example:o/r.git",
                "h.example",
                22,
            ),
            (
                "git@[2606:4700::1111]:o/r",
                "git@[2606:4700::1111]:o/r",
                "2606:4700::1111",
                22,
            ),
        ] {
            let url = RemoteUrl::parse(raw).unwrap();
            assert_eq!(
                (url.as_str(), url.host(), url.port),
                (text, host, port),
                "{raw}"
            );
        }
    }

    #[test]
    fn a_url_with_another_scheme_is_refused() {
        for raw in [
            "file:///srv/r.git",
            "git://h.example/r",
            "ftp://h.example/r",
        ] {
            let parsed = RemoteUrl::parse(raw);
            assert!(matches!(parsed, Err(RemoteError::Refused(_))), "{raw}");
        }
    }

    #[test]
    fn a_url_with_a_dangerous_part_is_invalid() {
        for raw in [
            "",
            " https://h.example/r",
            "https://h.example/r ",
            "https://h.example/\tr",
            "https://h.example/r\n",
            "/srv/r.git",
            "ext::sh -c x",
            "https://user:pass@h.example/r",
            "https://user@h.example/r",
            "https://:pass@h.example/r",
            "ssh://user:pass@h.example/r",
            "ssh://h.example/r",
            "ssh://-oX@h.example/r",
            "ssh://g%20t@h.example/r",
            "ssh://git@h.example",
            "https://-h.example/r",
            "ssh://git@-h.example/r",
            "https://h.example./r",
            "https://h.example:0/r",
            "https://h.example/r?token=x",
            "https://h.example/r#x",
            "https://h.example/r%0a",
            "https://h.example/r%1F",
            "https://h.example/r%7f",
            "-oX@h.example:r",
            "g$t@h.example:r",
            "git@h.example:-r",
            "git@h.example::r",
            "git@h.example:",
            "git@:r",
            "git@-h.example:r",
            "git@h.example.:r",
            "git@h example:r",
            "git@[h.example]:r",
            "a@b@h.example:r",
        ] {
            assert!(invalid(raw), "{raw:?}");
        }
        let long = |len: usize| format!("https://h.example/{}", "r".repeat(len - 18));
        assert!(RemoteUrl::parse(&long(2048)).is_ok());
        assert!(invalid(&long(2049)));
    }

    #[test]
    fn only_a_public_address_is_public() {
        for (first, last) in [
            ("0.0.0.0", "0.255.255.255"),
            ("10.0.0.0", "10.255.255.255"),
            ("100.64.0.0", "100.127.255.255"),
            ("127.0.0.0", "127.255.255.255"),
            ("169.254.0.0", "169.254.255.255"),
            ("172.16.0.0", "172.31.255.255"),
            ("192.0.0.0", "192.0.0.255"),
            ("192.0.2.0", "192.0.2.255"),
            ("192.88.99.0", "192.88.99.255"),
            ("192.168.0.0", "192.168.255.255"),
            ("198.18.0.0", "198.19.255.255"),
            ("198.51.100.0", "198.51.100.255"),
            ("203.0.113.0", "203.0.113.255"),
            ("224.0.0.0", "239.255.255.255"),
            ("240.0.0.0", "255.255.255.255"),
        ] {
            for ip in [first, last] {
                let ip: Ipv4Addr = ip.parse().unwrap();
                assert!(!is_public(ip.into()), "{ip}");
                assert!(!is_public(ip.to_ipv6_mapped().into()), "mapped {ip}");
            }
        }
        for ip in [
            "::",
            "::1",
            "::a00:1",
            "fe80::1",
            "fc00::1",
            "fdff::1",
            "ff02::1",
            "64:ff9b::a00:1",
            "2001::1",
            "2001:1ff::1",
            "2001:db8::1",
            "2002:a00:1::1",
            "3fff::1",
            "3fff:fff::1",
            "1fff::1",
            "4000::1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "1.1.1.1",
            "9.255.255.255",
            "11.0.0.0",
            "100.63.255.255",
            "100.128.0.1",
            "126.0.0.1",
            "128.0.0.1",
            "169.253.0.1",
            "172.15.0.1",
            "172.32.0.1",
            "192.0.1.1",
            "192.167.0.1",
            "198.17.0.1",
            "198.20.0.1",
            "223.255.255.255",
            "::ffff:1.1.1.1",
            "2001:200::1",
            "2606:4700::1111",
            "3fff:1000::1",
        ] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn one_private_address_refuses_the_remote() {
        let public: SocketAddr = "1.1.1.1:443".parse().unwrap();
        let private: SocketAddr = "10.0.0.1:443".parse().unwrap();
        assert!(check_addresses(&[public], false).is_ok());
        for list in [[public, private], [private, public]] {
            let refused = check_addresses(&list, false);
            assert!(matches!(refused, Err(RemoteError::Refused(_))));
            assert!(check_addresses(&list, true).is_ok());
        }
        for permitted in [false, true] {
            let empty = check_addresses(&[], permitted);
            assert!(matches!(empty, Err(RemoteError::Failed(Failure::Resolve))));
        }
    }

    fn reason(url: &str, stderr: &str) -> Failure {
        classify(stderr.as_bytes(), &RemoteUrl::parse(url).unwrap())
    }

    #[test]
    fn each_cause_that_a_caller_can_correct_has_a_code() {
        for (failure, code) in [
            (Failure::Authentication, "remote_auth_failed"),
            (Failure::HostKey, "remote_host_key_mismatch"),
            (Failure::NotFound, "remote_not_found"),
            (Failure::Resolve, "remote_unreachable"),
            (Failure::Connect, "remote_unreachable"),
            (Failure::Tls, "remote_tls_failed"),
            (Failure::Redirect, "remote_failed"),
            (Failure::Protocol, "remote_failed"),
            (Failure::Other, "remote_failed"),
        ] {
            assert_eq!(RemoteError::Failed(failure).code(), code, "{failure:?}");
        }
    }

    #[test]
    fn the_cause_after_the_url_gives_the_reason() {
        for (cause, failure) in [
            (
                "The requested URL returned error: 401",
                Failure::Authentication,
            ),
            (
                "The requested URL returned error: 403",
                Failure::Authentication,
            ),
            ("The requested URL returned error: 302", Failure::Redirect),
            ("The requested URL returned error: 429", Failure::Other),
            ("The requested URL returned error: 500", Failure::Other),
            ("Could not resolve host: h", Failure::Resolve),
            (
                "Failed to connect to h port 443 after 0 ms: Could not connect to server",
                Failure::Connect,
            ),
            ("Recv failure: Connection reset by peer", Failure::Connect),
            ("Send failure: Connection reset by peer", Failure::Connect),
            ("Empty reply from server", Failure::Connect),
            (
                "Connection timed out after 300000 milliseconds",
                Failure::Connect,
            ),
            (
                "server verification failed: certificate signer not trusted. (CAfile: /ca CRLfile: none)",
                Failure::Tls,
            ),
            (
                "server verification failed: certificate has expired. (CAfile: /ca CRLfile: none)",
                Failure::Tls,
            ),
            (
                "SSL certificate problem: self-signed certificate",
                Failure::Tls,
            ),
            (
                "SSL: certificate subject name (x) does not match target hostname 'h'",
                Failure::Tls,
            ),
            (
                "GnuTLS, handshake failed: An unexpected TLS packet was received.",
                Failure::Tls,
            ),
            (
                "TLS connect error: error:0A00010B:SSL routines::wrong version number",
                Failure::Tls,
            ),
            (
                "OpenSSL SSL_connect: SSL_ERROR_SYSCALL in connection to h:443",
                Failure::Tls,
            ),
            (
                "GnuTLS recv error (-110): The TLS connection was non-properly terminated.",
                Failure::Other,
            ),
            (
                "Problem with the SSL CA cert (path? access rights?)",
                Failure::Other,
            ),
            ("something new", Failure::Other),
        ] {
            let line = format!("fatal: unable to access 'https://h/r/': {cause}\n");
            for url in ["https://h/r", "https://h/r/"] {
                assert_eq!(reason(url, &line), failure, "{cause}");
            }
            // The body of an answer is text of the remote, and it comes first.
            let marked = format!("remote: {line}remote: \rfatal: Authentication failed for 'x'\n");
            assert_eq!(reason("https://h/r", &marked), Failure::Other, "{cause}");
            assert_eq!(reason("https://h/r", &(marked + &line)), failure, "{cause}");
        }
    }

    #[test]
    fn the_first_line_of_git_gives_the_reason() {
        for (stderr, failure) in [
            (
                "fatal: Authentication failed for 'https://h/r/'\n",
                Failure::Authentication,
            ),
            (
                "fatal: could not read Username for 'https://h': terminal prompts disabled\n",
                Failure::Authentication,
            ),
            (
                "fatal: could not read Password for 'https://u@h': terminal prompts disabled\n",
                Failure::Authentication,
            ),
            (
                "warning: x\nfatal: repository 'https://h/r/' not found\n",
                Failure::NotFound,
            ),
            (
                "fatal: https://h/r/info/refs not valid: is this a git repository?\n",
                Failure::Protocol,
            ),
            (
                "fatal: protocol error: bad line length character: zzzz\n",
                Failure::Protocol,
            ),
            (
                "fatal: invalid server response; got 'x'\n",
                Failure::Protocol,
            ),
            (
                "error: RPC failed; HTTP 403 curl 22 The requested URL returned error: 403\nfatal: expected 'packfile'\n",
                Failure::Authentication,
            ),
            (
                "error: RPC failed; HTTP 500 curl 22 The requested URL returned error: 500\nfatal: Authentication failed for 'x'\n",
                Failure::Other,
            ),
            // A remote wrote the text after `remote error: `, also the next lines.
            (
                "fatal: remote error: Repository not found\n",
                Failure::Other,
            ),
            (
                "fatal: remote error: x\nfatal: Authentication failed for 'x'\nHost key verification failed.\n",
                Failure::Other,
            ),
            ("fatal: something else\n", Failure::Other),
            ("", Failure::Other),
        ] {
            assert_eq!(reason("https://h/r", stderr), failure, "{stderr}");
        }
        let https = RemoteUrl::parse("https://h/r").unwrap();
        assert_eq!(classify(b"\xff\xfe", &https), Failure::Other);
    }

    #[test]
    fn the_url_has_no_effect_on_the_reason() {
        for path in [
            "SSL_x/",
            "x'%20not%20found/r",
            "x':SSL_",
            "Authentication%20failed",
            "x':%20SSL:%20",
        ] {
            let url = format!("https://h:1/{path}");
            let shown = url.trim_end_matches('/');
            let line = format!(
                "fatal: unable to access '{shown}/': Failed to connect to h port 1 after 0 ms: Could not connect to server\n"
            );
            assert_eq!(reason(&url, &line), Failure::Connect, "{url}");
            let line = format!("fatal: unable to access '{shown}/': something new\n");
            assert_eq!(reason(&url, &line), Failure::Other, "{url}");
        }
    }

    #[test]
    fn an_ssh_line_gives_the_reason() {
        const END: &str = "fatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights\nand the repository exists.\n";
        // `ssh` ends its lines with `\r\n`.
        let changed = "@@@@@@@@@@\r\n@    WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!     @\r\n@@@@@@@@@@\r\n\
             The fingerprint for the ED25519 key sent by the remote host is\nSHA256:x.\r\n\
             Host key for [h]:2222 has changed and you have requested strict checking.\r\nHost key verification failed.\r\n";
        for (text, failure) in [
            (changed, Failure::HostKey),
            (
                "No ED25519 host key is known for [h]:2222 and you have requested strict checking.\r\nHost key verification failed.\r\n",
                Failure::HostKey,
            ),
            (
                "git@192.0.2.1: Permission denied (publickey).\r\n",
                Failure::Authentication,
            ),
            (
                "fatal: '/r' does not appear to be a git repository\n",
                Failure::NotFound,
            ),
            ("ERROR: Repository not found.\n", Failure::NotFound),
            (
                "ssh: connect to host 192.0.2.1 port 1: Connection refused\r\n",
                Failure::Connect,
            ),
            (
                "ssh: connect to host 192.0.2.1 port 22: Network is unreachable\r\n",
                Failure::Connect,
            ),
            (
                "Connection timed out during banner exchange\r\n",
                Failure::Connect,
            ),
            (
                "kex_exchange_identification: read: Connection reset by peer\r\n",
                Failure::Connect,
            ),
            (
                "kex_exchange_identification: Connection closed by remote host\r\n",
                Failure::Connect,
            ),
            (
                "Connection reset by 192.0.2.1 port 22\r\n",
                Failure::Connect,
            ),
            // The first line counts.
            (
                "Connection closed by 192.0.2.1 port 22\r\nHost key verification failed.\r\n",
                Failure::Connect,
            ),
            // The server writes the text of a disconnect, also the next lines.
            (
                "Received disconnect from 192.0.2.1 port 22:2: x\nHost key verification failed.\ngit@h: Permission denied (publickey).\r\n",
                Failure::Other,
            ),
            (
                "Protocol major versions differ: 2 vs. 9\r\n",
                Failure::Other,
            ),
            ("remote: ERROR: Repository not found.\n", Failure::Other),
            ("x: Permission denied (publickey).\n", Failure::Other),
            // SSH has no TLS.
            ("fatal: unable to access 'x': SSL_connect\n", Failure::Other),
            ("SSL certificate problem\n", Failure::Other),
            ("", Failure::Other),
        ] {
            for url in ["ssh://git@h:2222/r", "git@h:r"] {
                assert_eq!(reason(url, &format!("{text}{END}")), failure, "{text}");
            }
            assert_eq!(reason("https://h/r", text), Failure::Other, "{text}");
        }
    }

    #[tokio::test]
    async fn a_cut_stderr_proves_no_reason() {
        let first = b"fatal: remote error: x\n".to_vec();
        let line = b"fatal: Authentication failed for 'x'\n";
        let text = [first, line.repeat(8 * STDERR_KEEP / line.len())].concat();
        let message = read_message(text.as_slice()).await.unwrap();
        assert!(message.is_empty());
        assert_eq!(reason("https://h/r", ""), Failure::Other);
        assert_eq!(read_message(&b"short"[..]).await.unwrap(), b"short");
    }

    #[tokio::test]
    async fn the_end_of_one_long_line_is_not_empty() {
        let mut text = vec![b'x'; 8 * STDERR_KEEP];
        text.extend_from_slice(b" the cause");
        let (end, cut) = read_end(text.as_slice()).await.unwrap();
        assert!(cut && end.len() <= 2 * STDERR_KEEP && end.ends_with(b"x the cause"));
        let short = read_end(&b"short"[..]).await.unwrap();
        assert_eq!(short, (b"short".to_vec(), false));
    }

    #[tokio::test]
    async fn the_output_has_a_limit() {
        assert_eq!(read_limited(&b"1234"[..], 4).await.unwrap(), b"1234");
        let long = read_limited(&b"12345"[..], 4).await;
        assert!(matches!(long, Err(RemoteError::Limit(Limit::Bytes))));
    }

    const ID: &str = "1111111111111111111111111111111111111111";
    const PEELED: &str = "2222222222222222222222222222222222222222";

    #[test]
    fn the_list_has_only_branches_and_tags() {
        let out = format!(
            "ref: refs/heads/main\tHEAD\n{ID}\tHEAD\n\
             ref: refs/remotes/origin/x\trefs/remotes/origin/HEAD\n\
             ref: refs/heads/x\tHEADS\n{ID}\trefs/heads/main\n\
             {ID}\trefs/pull/1/head\n{ID}\trefs/remotes/origin/HEAD\n\
             {ID}\trefs/x/refs/heads/a\n{ID}\trefs/x/refs/tags/a\n\
             {ID}\trefs/tags/v1\n{PEELED}\trefs/tags/v1^{{}}\n"
        );
        let (list, skipped) = parse_refs(out.as_bytes()).unwrap();
        assert_eq!(list.head.as_deref(), Some("refs/heads/main"));
        assert_eq!(skipped, 0);
        let refs: Vec<_> = list
            .refs
            .iter()
            .map(|r| (r.name.as_str(), r.sha.as_str(), r.peeled.as_deref()))
            .collect();
        assert_eq!(
            refs,
            [
                ("refs/heads/main", ID, None),
                ("refs/tags/v1", ID, Some(PEELED))
            ]
        );
    }

    #[test]
    fn an_empty_remote_and_a_detached_head_have_no_head() {
        let (list, _) = parse_refs(b"").unwrap();
        assert!(list.head.is_none() && list.refs.is_empty());
        let out = format!("{ID}\tHEAD\n{ID}\trefs/heads/main\n");
        let (list, _) = parse_refs(out.as_bytes()).unwrap();
        assert!(list.head.is_none() && list.refs.len() == 1);
        let (list, _) = parse_refs(b"ref: refs/heads/a..b\tHEAD\n").unwrap();
        assert!(list.head.is_none());
    }

    #[test]
    fn a_name_that_cannot_be_stored_is_left_out() {
        let mut out = format!("{ID}\trefs/heads/a").into_bytes();
        out.extend_from_slice(b"\xff\n");
        let rest = format!(
            "{ID}\trefs/heads/d\n{ID}\trefs/tags/bb\n{PEELED}\trefs/tags/b^{{}}\n\
             {ID}\trefs/tags/bb..c\n{PEELED}\trefs/tags/bb..c^{{}}\n"
        );
        out.extend_from_slice(rest.as_bytes());
        let (list, skipped) = parse_refs(&out).unwrap();
        assert_eq!(skipped, 2);
        let names: Vec<&str> = list.refs.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, ["refs/heads/d", "refs/tags/bb"]);
        assert!(list.refs.iter().all(|r| r.peeled.is_none()));
    }

    #[test]
    fn an_answer_that_is_not_valid_is_an_error() {
        let long = "a".repeat(64);
        assert!(parse_refs(format!("{long}\trefs/heads/a\n").as_bytes()).is_ok());
        let zeros = "0".repeat(40);
        for out in [
            format!("{}\trefs/heads/a\n", "1".repeat(39)),
            format!("{zeros}\trefs/heads/a\n"),
            "\trefs/heads/a\n".to_owned(),
            format!("{ID} refs/heads/a\n"),
        ] {
            let parsed = parse_refs(out.as_bytes());
            assert!(
                matches!(parsed, Err(RemoteError::Failed(Failure::Protocol))),
                "{out}"
            );
        }
        let many = |count: usize| {
            let lines: Vec<String> = (0..count)
                .map(|n| format!("{ID}\trefs/heads/{n}\n"))
                .collect();
            parse_refs(lines.concat().as_bytes())
        };
        assert_eq!(many(100_000).unwrap().0.refs.len(), 100_000);
        assert!(matches!(
            many(100_001),
            Err(RemoteError::Limit(Limit::Refs))
        ));
    }

    fn credential(fields: &[(&'static str, &'static str)]) -> Result<Credential, ValueError> {
        Credential::deserialize(MapDeserializer::new(fields.iter().copied()))
    }

    #[test]
    fn a_credential_has_exactly_its_fields_and_prints_only_its_kind() {
        let none = credential(&[("kind", "none")]).unwrap();
        let token = [
            ("kind", "https_token"),
            ("username", "secret-u"),
            ("token", "secret-t"),
        ];
        let key = [
            ("kind", "ssh_key"),
            ("private_key", "secret-k"),
            ("known_hosts", "secret-h"),
        ];
        let more = |fields: &[(&'static str, &'static str)]| {
            credential(&[fields, &[("other", "x")]].concat())
        };
        assert_eq!(format!("{none:?}"), "none");
        assert_eq!(format!("{:?}", credential(&token).unwrap()), "https_token");
        assert_eq!(format!("{:?}", credential(&key).unwrap()), "ssh_key");
        assert!(more(&token).is_err() && more(&key).is_err());
        assert!(credential(&token[..2]).is_err() && credential(&key[..2]).is_err());
        assert!(credential(&[("kind", "password")]).is_err());
        assert!(matches!(Credential::default(), Credential::None));
    }

    #[test]
    fn a_credential_must_fit_the_scheme_and_the_limits() {
        const KEY: &str = "-----BEGIN X-----";
        let token = |username: &str, token: &str| Credential::HttpsToken {
            username: username.to_owned(),
            token: token.to_owned(),
        };
        let key = |private_key: &str, known_hosts: &str| Credential::SshKey {
            private_key: private_key.to_owned(),
            known_hosts: known_hosts.to_owned(),
        };
        for scheme in [Scheme::Https, Scheme::Http] {
            assert!(Credential::None.check(scheme).is_ok());
            assert!(token("u", &"t".repeat(8192)).check(scheme).is_ok());
            assert!(key(KEY, "h k").check(scheme).is_err());
        }
        assert!(Credential::None.check(Scheme::Ssh).is_err());
        assert!(token("u", "t").check(Scheme::Ssh).is_err());
        assert!(key(KEY, "h k").check(Scheme::Ssh).is_ok());

        let long = "t".repeat(8193);
        for (user, secret) in [
            ("", "t"),
            ("u", ""),
            ("u\npassword=x", "t"),
            ("u", "t\n"),
            ("u", "t\0"),
            (&long, "t"),
            ("u", &long),
        ] {
            let checked = token(user, secret).check(Scheme::Https);
            assert!(matches!(checked, Err(RemoteError::Invalid(_))));
        }
        let pad = |start: &str, len: usize| format!("{start}{}", "k".repeat(len - start.len()));
        assert!(
            key(&pad(KEY, 65_536), &pad("h", 65_536))
                .check(Scheme::Ssh)
                .is_ok()
        );
        for (private_key, known_hosts) in [
            ("", "h k"),
            ("key", "h k"),
            ("x\n-----BEGIN X-----", "h k"),
            ("-----BEGIN X-----\0", "h k"),
            (&pad(KEY, 65_537), "h k"),
            (KEY, ""),
            (KEY, " \n"),
            (KEY, "h\0k"),
            (KEY, &pad("h", 65_537)),
        ] {
            let checked = key(private_key, known_hosts).check(Scheme::Ssh);
            assert!(matches!(checked, Err(RemoteError::Invalid(_))));
        }
    }

    #[test]
    fn a_copy_of_the_descriptor_does_not_hold_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let lock = open_lock(dir.path()).unwrap();
        lock.lock_shared().unwrap();
        let held = HeldLock(lock);
        let copy = held.0.try_clone().unwrap();
        assert!(open_lock(dir.path()).unwrap().try_lock().is_err());
        drop(held);
        open_lock(dir.path()).unwrap().try_lock().unwrap();
        drop(copy);
    }

    #[test]
    fn ssh_gets_one_address_and_the_name_of_the_known_hosts_entry() {
        let v6: SocketAddr = "[2606:4700::1111]:22".parse().unwrap();
        let v4: SocketAddr = "1.1.1.1:22".parse().unwrap();
        let command = |raw: &str, ssh: &str, addresses: &[SocketAddr]| {
            let url = RemoteUrl::parse(raw).unwrap();
            ssh_command(Path::new(ssh), Path::new("/c/d"), &url, addresses)
        };
        let short = command("git@h.example:r", "ssh", &[v6, v4]).unwrap();
        assert!(short.contains("'HostName=1.1.1.1'"), "{short}");
        assert!(short.contains("'HostKeyAlias=h.example'"), "{short}");
        let port = command("ssh://git@h.example:2222/r", "ssh", &[v6]).unwrap();
        assert!(port.contains("'HostName=2606:4700::1111'"), "{port}");
        assert!(port.contains("'HostKeyAlias=[h.example]:2222'"), "{port}");
        for ssh in ["/a b/ssh", "/a'b/ssh", "/a$b/ssh"] {
            let refused = command("git@h.example:r", ssh, &[v4]);
            assert!(matches!(refused, Err(RemoteError::Local(_))), "{ssh}");
        }
    }

    #[tokio::test]
    async fn git_gets_each_checked_address_of_the_host() {
        let cache = tempfile::tempdir().unwrap();
        let req = OpenRemote {
            url: &RemoteUrl::parse("https://h.example:8443/r").unwrap(),
            credential: &Credential::None,
            private_hosts: &[],
            parent: &cache.path().join("access"),
            git: Path::new("git"),
            ssh: Path::new("ssh"),
            deadline: Instant::now() + Duration::from_secs(20),
        };
        let addresses = ["1.1.1.1:8443", "[2606:4700::1111]:8443"].map(|a| a.parse().unwrap());
        let access = RemoteAccess::prepare(&req, &addresses).await.unwrap();
        let pins = access.config.iter();
        let pins: Vec<&str> = pins
            .filter(|(key, _)| *key == "http.curloptResolve")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(pins, ["h.example:8443:1.1.1.1,[2606:4700::1111]"]);
    }

    #[test]
    fn a_start_in_a_repository_checks_its_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let start = || base_command_in(Path::new("git"), Path::new("/c/d"), dir.path());
        let command = start().unwrap();
        let pair = ("GIT_DIR".as_ref(), Some(dir.path().as_os_str()));
        assert!(command.as_std().get_envs().any(|env| env == pair));

        let config = dir.path().join("config");
        std::fs::write(&config, "[hook \"a\"]\n\tcommand = true\n").unwrap();
        let refused = start().map(|_| ());
        assert!(
            matches!(&refused, Err(GitError::RefusedConfiguration { path }) if *path == config),
            "{refused:?}"
        );
    }

    /// A test cannot set a variable of its own process, so it starts itself again.
    #[test]
    fn git_keeps_the_path_and_each_variable_for_certificates() {
        const NAMES: [&str; 6] = [
            "PATH",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
            "NIX_SSL_CERT_FILE",
            "GIT_SSL_CAINFO",
            "GIT_SSL_CAPATH",
        ];
        const CHILD: &str = "REMOTE_ACCESS_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let command = base_command(Path::new("git"), Path::new("/c/d"));
            let kept: Vec<_> = command.as_std().get_envs().collect();
            for name in NAMES {
                let pair = (name.as_ref(), Some(name.as_ref()));
                assert!(kept.contains(&pair), "{name}");
            }
            assert!(kept.iter().all(|(name, _)| *name != CHILD));
            return;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "remote_access::tests::git_keeps_the_path_and_each_variable_for_certificates",
            ])
            .env(CHILD, "1")
            .envs(NAMES.map(|name| (name, name)))
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && text.contains("1 passed"),
            "{text}"
        );
    }

    /// The name has no DNS entry, so a request proves that `git` used the given address.
    #[tokio::test]
    async fn git_connects_to_the_checked_address_without_a_resolver() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert!(stream.read_buf(&mut request).await.unwrap() > 0);
            }
            let answer =
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            stream.write_all(answer).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        let cache = tempfile::tempdir().unwrap();
        let url = RemoteUrl::parse(&format!("http://pinned.invalid:{}/r.git", address.port()));
        let deadline = Instant::now() + Duration::from_secs(20);
        let req = OpenRemote {
            url: &url.unwrap(),
            credential: &Credential::None,
            private_hosts: &[],
            parent: &cache.path().join("access"),
            git: Path::new("git"),
            ssh: Path::new("ssh"),
            deadline,
        };
        let access = RemoteAccess::prepare(&req, &[address]).await.unwrap();
        let listed = access.list_refs(deadline).await;
        assert!(
            matches!(listed, Err(RemoteError::Failed(Failure::NotFound))),
            "{listed:?}"
        );
        let request = server.await.unwrap().to_ascii_lowercase();
        let host = format!("host: pinned.invalid:{}\r\n", address.port());
        assert!(request.contains(&host), "{request}");
    }

    /// The lines of `git` 2.98.0 for a fetch by ID.
    #[test]
    fn only_a_refusal_over_protocol_2_proves_an_absent_object() {
        let id = ObjectId::from_hex(&[b'a'; 40]).unwrap();
        let other = "b".repeat(40);
        let version = |v| {
            format!(
                r#"{{"event":"data","category":"transfer","key":"negotiated-version","value":"{v}"}}"#
            ) + "\n"
        };
        let (v2, v0) = (version("2"), version("0"));
        let line = format!("fatal: remote error: upload-pack: not our ref {id}\n");
        let check = |text: &str, trace: &str| refusal(text.as_bytes(), trace.as_bytes(), &id);

        assert_eq!(check(&line, &v2), Some(Fetched::NotOurRef));
        for trace in [
            &v0,
            &(v2.clone() + &v0),
            &(v0.clone() + &v2),
            &String::new(),
        ] {
            assert_eq!(check(&line, trace), Some(Fetched::RefusedById), "{trace}");
        }
        let unadvertised =
            format!("error: Server does not allow request for unadvertised object {id}\n");
        assert_eq!(check(&unadvertised, &v2), Some(Fetched::RefusedById));
        for text in [
            format!("fatal: remote error: upload-pack: not our ref {other}\n"),
            format!("remote: {line}"),
            format!("{} and more\n", line.trim_end()),
            "fatal: the remote end hung up unexpectedly\n".to_owned(),
            String::new(),
        ] {
            assert_eq!(check(&text, &v2), None, "{text}");
        }
    }

    #[test]
    fn an_absent_or_too_long_trace_has_no_version() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("trace");
        assert!(read_trace(&path).is_empty());
        let line = br#""key":"negotiated-version","value":"2""#;
        std::fs::write(&path, line).unwrap();
        assert!(is_protocol_2(&read_trace(&path)));
        let mut long = line.to_vec();
        long.resize(usize::try_from(MAX_TRACE).unwrap() + 1, b' ');
        std::fs::write(&path, long).unwrap();
        assert!(!is_protocol_2(&read_trace(&path)));
    }

    #[tokio::test]
    async fn close_waits_for_the_end_of_each_recorded_group() {
        let parent = tempfile::tempdir().unwrap();
        let access = RemoteAccess::open(OpenRemote {
            url: &RemoteUrl::parse("https://localhost/r.git").unwrap(),
            credential: &Credential::None,
            private_hosts: &["localhost".to_owned()],
            parent: parent.path(),
            git: Path::new("git"),
            ssh: Path::new("ssh"),
            deadline: Instant::now() + Duration::from_secs(30),
        })
        .await
        .unwrap();
        let dir = access.dir().to_path_buf();
        assert!(dir.exists());
        let mut command = Command::new("sleep");
        let mut child = command.arg("0.5").process_group(0).spawn().unwrap();
        let group = Pid::from_raw(child.id().unwrap().try_into().unwrap()).unwrap();
        access.groups().push(group);
        // A group exists until its last process is reaped.
        let reaped = tokio::spawn(async move { child.wait().await });

        access.close().await.unwrap();
        let end = test_kill_process_group(group);
        assert_eq!(end, Err(rustix::io::Errno::SRCH));
        assert!(reaped.await.unwrap().unwrap().success());
        assert!(!dir.exists());
    }
}
