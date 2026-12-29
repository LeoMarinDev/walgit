//! `POST /api/v1/remote-commits`: does a remote have commits, and does a ref of the remote
//! contain them (D77)?
//!
//! The route needs no repository, reads nothing from the store and writes nothing to it.
//! The work is in its own task, so a client that goes away does not skip the cleanup.

use std::path::Path;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, oneshot};
use tokio::time::Instant;
use walgit_config::Config;
use walgit_git::ObjectId;
use walgit_git::remote_access::{
    Credential, Limit, OpenRemote, RemoteAccess, RemoteError, RemoteUrl,
};
use walgit_git::remote_commits::{Contained, Exists, Finding, Question, Tested, test_commits};

use crate::AppState;
use crate::remote_refs::{CallError, MAX_BODY, Seen, access_dir, time_limit};

const MAX_ENTRIES: usize = 50;
const MAX_REF_NAME: usize = 1024;
const MAX_CALLS: usize = 4;

/// Each call can use much disk and memory, so it has fewer places than `remote-refs`.
static CALLS: Semaphore = Semaphore::const_new(MAX_CALLS);

/// No `Debug`: the credential must not get into a log.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteCommitsRequest {
    remote: String,
    #[serde(default)]
    credential: Credential,
    #[serde(default)]
    timeout_seconds: Option<u64>,
    #[serde(default)]
    max_bytes: Option<u64>,
    entries: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    sha: String,
    #[serde(default, rename = "ref")]
    reference: Option<String>,
}

#[derive(Serialize)]
struct RemoteCommits {
    entries: Vec<EntryResult>,
    bytes: u64,
}

#[derive(Serialize)]
struct EntryResult {
    sha: String,
    exists: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    exists_reason: Option<&'static str>,
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    reference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ref_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contained: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contained_reason: Option<&'static str>,
}

impl EntryResult {
    fn new(question: Question, finding: Finding) -> Self {
        let (exists, exists_reason) = match finding.exists {
            Exists::Yes => ("yes", None),
            Exists::No => ("no", None),
            Exists::Unknown(reason) => ("unknown", Some(reason)),
        };
        let (contained, contained_reason) = match finding.contained {
            None => (None, None),
            Some(Contained::Yes) => (Some("yes"), None),
            Some(Contained::No) => (Some("no"), None),
            Some(Contained::RefAbsent) => (Some("ref_absent"), None),
            Some(Contained::Unknown(reason)) => (Some("unknown"), Some(reason)),
        };
        Self {
            sha: question.sha.to_string(),
            exists,
            exists_reason,
            reference: question.reference,
            ref_commit: finding.ref_commit.map(|id| id.to_string()),
            contained,
            contained_reason,
        }
    }
}

/// A checked request.
struct Call {
    url: RemoteUrl,
    credential: Credential,
    questions: Vec<Question>,
    max_bytes: u64,
    deadline: Instant,
}

pub async fn remote_commits(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let principal = match st.auth.require_write(&headers).await {
        Ok(p) => p,
        Err(e) => return crate::web::api::auth_err(e).into_response(),
    };
    let mut line = LogLine {
        by: principal.name,
        started: Instant::now(),
        seen: Seen::default(),
        entries: 0,
    };
    let call = match read(&st.cfg, body, &mut line).await {
        Ok(call) => call,
        Err(e) => {
            line.write(e.code(), 0, None);
            return e.into_response();
        }
    };
    let (mut answer, result) = oneshot::channel();
    tokio::spawn(async move {
        let done = work(&st.cfg, &call, &mut answer).await;
        match &done {
            Some(Ok(tested)) => line.write("ok", tested.bytes, tested.limit),
            Some(Err(e)) => line.write(e.code(), 0, None),
            None => line.write("client_closed", 0, None),
        }
        // Without a client, nobody reads the answer.
        let _ = answer.send(done.map(|done| done.map(|tested| in_json(call.questions, tested))));
    });
    match result.await {
        Ok(Some(Ok(list))) => {
            ([(header::CACHE_CONTROL, "no-store")], axum::Json(list)).into_response()
        }
        Ok(Some(Err(e))) => CallError::from(e).into_response(),
        // Only a panic of the task: a closed client does not wait here.
        Ok(None) | Err(_) => {
            let e = std::io::Error::other("the work ended without a result");
            CallError::from(RemoteError::Local(e)).into_response()
        }
    }
}

/// What the log can name: no ID, no name of a ref and no text of the remote.
struct LogLine {
    by: String,
    started: Instant,
    seen: Seen,
    entries: usize,
}

impl LogLine {
    fn write(&self, code: &str, bytes: u64, limit: Option<&str>) {
        tracing::info!(
            by = %self.by,
            remote = self.seen.remote.as_ref().map(RemoteUrl::as_str),
            credential = self.seen.credential,
            code,
            entries = self.entries,
            bytes,
            limit = limit.unwrap_or_default(),
            elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "remote commits"
        );
    }
}

/// Reads and checks the request, before the wait for a place and before a contact.
async fn read(cfg: &Config, body: Body, line: &mut LogLine) -> Result<Call, CallError> {
    let bytes = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|_| RemoteError::Limit(Limit::Bytes))?;
    let req: RemoteCommitsRequest =
        serde_json::from_slice(&bytes).map_err(|e| CallError::Json {
            line: e.line(),
            column: e.column(),
        })?;
    line.seen.credential = req.credential.kind();
    line.entries = req.entries.len();
    // The limit includes the wait for a free place, the name lookup and `git`.
    let deadline = Instant::now() + time_limit(req.timeout_seconds)?;
    let url = line
        .seen
        .remote
        .insert(RemoteUrl::parse(&req.remote)?)
        .clone();
    let most = cfg.content_fetch.remote_commits_max_bytes.as_u64();
    let max_bytes = req.max_bytes.unwrap_or(most).min(most);
    if max_bytes == 0 {
        return Err(RemoteError::Invalid("max_bytes must be greater than 0").into());
    }
    if !(1..=MAX_ENTRIES).contains(&req.entries.len()) {
        return Err(RemoteError::Invalid("entries must have 1 to 50 items").into());
    }
    let questions = req.entries.into_iter().map(question);
    Ok(Call {
        url,
        credential: req.credential,
        questions: questions.collect::<Result<_, _>>()?,
        max_bytes,
        deadline,
    })
}

fn question(entry: Entry) -> Result<Question, RemoteError> {
    let sha = ObjectId::from_hex(entry.sha.as_bytes())
        .ok()
        .filter(|id| !id.is_null())
        .ok_or(RemoteError::Invalid("sha is not the ID of a commit"))?;
    let valid = |name: &String| {
        name.starts_with("refs/")
            && name.len() <= MAX_REF_NAME
            && walgit_git::validate_ref_name(name).is_ok()
    };
    if entry.reference.as_ref().is_some_and(|name| !valid(name)) {
        return Err(RemoteError::Invalid("ref is not the full name of a ref"));
    }
    Ok(Question {
        sha,
        reference: entry.reference,
    })
}

/// None if the client goes away. No process and no private file stays after the return, with one
/// exception: if the work ends during [`RemoteAccess::open`], the directory can still exist for a
/// short time. Its drop deletes it, and no process exists at that point.
async fn work<T>(
    cfg: &Config,
    call: &Call,
    client: &mut oneshot::Sender<T>,
) -> Option<Result<Tested, RemoteError>> {
    // The task keeps the place until the end of the cleanup.
    let place = tokio::select! {
        () = client.closed() => return None,
        place = tokio::time::timeout_at(call.deadline, CALLS.acquire()) => place,
    };
    let Ok(Ok(_place)) = place else {
        return Some(Err(RemoteError::Limit(Limit::Time)));
    };
    let parent = access_dir(cfg);
    let open = RemoteAccess::open(OpenRemote {
        url: &call.url,
        credential: &call.credential,
        private_hosts: &cfg.content_fetch.private_hosts,
        parent: &parent,
        git: &cfg.git.binary,
        ssh: Path::new("ssh"),
        deadline: call.deadline,
    });
    let access = tokio::select! {
        () = client.closed() => return None,
        access = open => match access {
            Ok(access) => access,
            Err(e) => return Some(Err(e)),
        },
    };
    let result = tokio::select! {
        () = client.closed() => None,
        result = test_commits(&access, &call.questions, call.max_bytes, call.deadline) => {
            Some(result)
        }
    };
    match access.close().await {
        Ok(()) => result,
        Err(e) => {
            tracing::warn!(error = %e, "the files of a remote access stay");
            Some(Err(RemoteError::Local(e)))
        }
    }
}

fn in_json(questions: Vec<Question>, tested: Tested) -> RemoteCommits {
    let pairs = questions.into_iter().zip(tested.findings);
    RemoteCommits {
        entries: pairs
            .map(|(question, finding)| EntryResult::new(question, finding))
            .collect(),
        bytes: tested.bytes,
    }
}
