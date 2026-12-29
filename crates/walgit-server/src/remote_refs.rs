//! `POST /api/v1/remote-refs`: the branches and tags of a remote that the caller names.
//!
//! The route needs no repository, reads nothing from the store and writes nothing to it.
//! `walgit_git::remote_access` checks the address and holds the credential (D51).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use walgit_config::Config;
use walgit_git::remote_access::{
    Credential, Limit, OpenRemote, RemoteAccess, RemoteError, RemoteRefs, RemoteUrl,
};

use crate::AppState;
use crate::error::ApiError;

pub(crate) const MAX_BODY: usize = 256 * 1024;
const DEFAULT_SECONDS: u64 = 60;
const MAX_SECONDS: u64 = 300;
const MAX_CALLS: usize = 8;

/// Each call starts processes, so all callers share one limit.
static CALLS: Semaphore = Semaphore::const_new(MAX_CALLS);

/// No `Debug`: the credential must not get into a log.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteRefsRequest {
    remote: String,
    #[serde(default)]
    credential: Credential,
    #[serde(default)]
    timeout_seconds: Option<u64>,
}

pub(crate) enum CallError {
    /// The text of a JSON error repeats the wrong value, which can be the credential.
    Json {
        line: usize,
        column: usize,
    },
    Remote(RemoteError),
}

impl From<RemoteError> for CallError {
    fn from(e: RemoteError) -> Self {
        CallError::Remote(e)
    }
}

impl CallError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            CallError::Json { .. } => "invalid_request",
            CallError::Remote(e) => e.code(),
        }
    }
}

impl IntoResponse for CallError {
    fn into_response(self) -> Response {
        let code = self.code();
        let (status, text) = match self {
            CallError::Json { line, column } => (
                StatusCode::BAD_REQUEST,
                format!("the body is not valid at line {line} column {column}"),
            ),
            CallError::Remote(e) => {
                let status = match &e {
                    RemoteError::Invalid(_) => StatusCode::BAD_REQUEST,
                    RemoteError::Refused(_) => StatusCode::UNPROCESSABLE_ENTITY,
                    RemoteError::Failed(_) => StatusCode::BAD_GATEWAY,
                    RemoteError::Limit(Limit::Time) => StatusCode::GATEWAY_TIMEOUT,
                    RemoteError::Limit(_) => StatusCode::PAYLOAD_TOO_LARGE,
                    RemoteError::Local(e) => {
                        return ApiError::Internal(format!("remote access: {e}")).into_response();
                    }
                };
                (status, e.to_string())
            }
        };
        (status, format!("{code}: {text}")).into_response()
    }
}

/// What the log can name. The credential gives only its kind.
#[derive(Default)]
pub(crate) struct Seen {
    pub(crate) remote: Option<RemoteUrl>,
    pub(crate) credential: &'static str,
}

pub async fn remote_refs(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let principal = match st.auth.require_write(&headers).await {
        Ok(p) => p,
        Err(e) => return crate::web::api::auth_err(e).into_response(),
    };
    let started = Instant::now();
    let mut seen = Seen::default();
    let result = list(&st.cfg, body, &mut seen).await;
    let (code, refs) = match &result {
        Ok(list) => ("ok", list.refs.len()),
        Err(e) => (e.code(), 0),
    };
    tracing::info!(
        by = %principal.name,
        remote = seen.remote.as_ref().map(RemoteUrl::as_str),
        credential = seen.credential,
        code,
        refs,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "remote refs"
    );
    match result {
        Ok(list) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(list)).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn list(cfg: &Config, body: Body, seen: &mut Seen) -> Result<RemoteRefs, CallError> {
    let bytes = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|_| RemoteError::Limit(Limit::Bytes))?;
    let req: RemoteRefsRequest = serde_json::from_slice(&bytes).map_err(|e| CallError::Json {
        line: e.line(),
        column: e.column(),
    })?;
    seen.credential = req.credential.kind();
    // The limit includes the wait for a free place, the name lookup and `git`.
    let deadline = Instant::now() + time_limit(req.timeout_seconds)?;
    let url = seen.remote.insert(RemoteUrl::parse(&req.remote)?);
    let Ok(Ok(_place)) = tokio::time::timeout_at(deadline, CALLS.acquire()).await else {
        return Err(RemoteError::Limit(Limit::Time).into());
    };
    let access = RemoteAccess::open(OpenRemote {
        url,
        credential: &req.credential,
        private_hosts: &cfg.content_fetch.private_hosts,
        parent: &access_dir(cfg),
        git: &cfg.git.binary,
        ssh: Path::new("ssh"),
        deadline,
    })
    .await?;
    Ok(access.list_refs(deadline).await?)
}

pub(crate) fn time_limit(seconds: Option<u64>) -> Result<Duration, RemoteError> {
    let seconds = seconds.unwrap_or(DEFAULT_SECONDS);
    if !(1..=MAX_SECONDS).contains(&seconds) {
        return Err(RemoteError::Invalid("timeout_seconds must be 1 to 300"));
    }
    Ok(Duration::from_secs(seconds))
}

/// Parent of the private directories of a remote access. No owner name can start with a
/// dot, so this directory is never the copy of a repository.
pub fn access_dir(cfg: &Config) -> PathBuf {
    cfg.cache.dir.join(".remote-access")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_limit_has_a_default_and_exact_bounds() {
        let seconds = |value| time_limit(value).map(|d| d.as_secs()).ok();
        assert_eq!(seconds(None), Some(60));
        assert_eq!(seconds(Some(1)), Some(1));
        assert_eq!(seconds(Some(300)), Some(300));
        assert_eq!(seconds(Some(0)), None);
        assert_eq!(seconds(Some(301)), None);
    }
}
