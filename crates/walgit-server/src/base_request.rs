//! The client side of a base rebuild request. The manifest has the request, and each unit that
//! `pack_lifecycle::plan` selects can serve it. A client commits the request and then only
//! observes it: it holds no `compact` task and no lease while it waits.

use std::collections::HashMap;
use std::sync::Arc;

use walgit_git::RepoId;
use walgit_wal::tasks::{INTERRUPTED, TaskState, draining};
use walgit_wal::{BaseRequestState, Begin, RepoHandle, WalError, base_request_state};

use crate::AppState;
use crate::ops::{Log, StartError, start_task};

/// The task kind of an observer.
pub const KIND: &str = "base-rebuild";

/// What an observer does next.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Served,
    /// The observer ends. The text tells if the request is still stored.
    Ended(String),
    /// Run one unit on this host.
    Unit,
    /// This host cannot hold the packs, so a different host does the work.
    Wait,
}

/// Why a client gets no request number.
#[derive(Debug, thiserror::Error)]
pub enum AcceptError {
    /// No unit can serve a request of this repository. Nothing is stored.
    #[error("{0}")]
    Refused(&'static str),
    /// The write can land although its answer is lost. A repeat then joins the stored request.
    #[error("{0}; the request can be stored all the same, and it is safe to send it again")]
    Unknown(#[from] WalError),
}

/// Commit a request and return its number.
pub async fn accept(handle: &RepoHandle) -> Result<u64, AcceptError> {
    drop(handle.sync_refs().await?);
    if !handle.validated_effective_config()?.packs.enabled {
        return Err(AcceptError::Refused(
            "pack maintenance is disabled by the effective repository settings",
        ));
    }
    if handle.manifest().packs.is_empty() {
        return Err(AcceptError::Refused("the repository has no pack"));
    }
    Ok(handle.request_base_rebuild().await?)
}

/// Read the state of `request` from the store.
pub async fn next(handle: &RepoHandle, request: u64) -> Result<Next, String> {
    let stored = |e: String| format!("{e}; base rebuild request {request} stays stored");
    let synced = handle
        .sync_refs()
        .await
        .map_err(|e| stored(e.to_string()))?;
    drop(synced);
    match base_request_state(&handle.manifest(), request) {
        BaseRequestState::Served => return Ok(Next::Served),
        BaseRequestState::Failed(why) => return Ok(Next::Ended(why)),
        BaseRequestState::Open => {}
    }
    let cfg = handle
        .validated_effective_config()
        .map_err(|e| stored(e.to_string()))?;
    Ok(if !cfg.packs.enabled {
        Next::Ended(stored("packs.enabled is false now".into()))
    } else if handle.packs_fit() {
        Next::Unit
    } else {
        Next::Wait
    })
}

/// Commit a request and start its observer. A second client of the same request joins it.
pub(crate) async fn start(
    state: Arc<AppState>,
    id: RepoId,
    handle: &RepoHandle,
    params: HashMap<String, String>,
) -> Result<Arc<TaskState>, StartError> {
    let request = accept(handle).await.map_err(|error| match error {
        AcceptError::Refused(why) => StartError::Refused(why.into()),
        AcceptError::Unknown(_) => StartError::Failed(error.to_string()),
    })?;
    let task = match handle.begin_keyed_task(KIND, &format!("{KIND}:{request}"), params) {
        Begin::Started(task) => task,
        Begin::AlreadyRunning(task) => return Err(StartError::AlreadyRunning(task)),
    };
    Ok(start_task(task, KIND, id.clone(), move |log| async move {
        observe(&state, &id, request, &*log).await
    }))
}

async fn observe(
    state: &Arc<AppState>,
    id: &RepoId,
    request: u64,
    log: Log<'_>,
) -> Result<(String, serde_json::Value), (u16, String)> {
    log(format!(
        "base rebuild request {request} is stored; it stays stored if this stream ends"
    ));
    let fail = |why: String| (500, why);
    let handle = state.registry.open(id).await;
    let handle = handle.map_err(|e| fail(e.to_string()))?;
    let mut pause = false;
    loop {
        // The interrupt of a drain occurs one time, and this task can start after it.
        if draining() {
            return Err((503, INTERRUPTED.to_string()));
        }
        let next = next(&handle, request).await.map_err(fail)?;
        match next {
            Next::Served => {
                return Ok((
                    format!("base rebuild request {request} is served"),
                    serde_json::json!({ "outcome": "served", "request": request }),
                ));
            }
            Next::Ended(why) => return Err(fail(why)),
            Next::Unit if !pause => pause = !run_unit(state, id, log).await,
            Next::Unit | Next::Wait => {
                tokio::time::sleep(state.cfg.maintenance.interval).await;
                pause = false;
            }
        }
    }
}

/// Run one normal unit, or wait for the one that runs. Returns whether it published packs.
async fn run_unit(state: &Arc<AppState>, id: &RepoId, log: Log<'_>) -> bool {
    let started =
        crate::ops::start_unit(state.clone(), id.clone(), "compact", HashMap::new()).await;
    let (Ok(task) | Err(StartError::AlreadyRunning(task))) = started else {
        return false;
    };
    log(format!("waiting for compaction task {}", task.id()));
    let _ = task.done_rx().wait_for(|done| *done).await;
    match task.outcome() {
        Some(Ok(outcome)) => {
            log(outcome.task.summary);
            outcome
                .value
                .is_some_and(|v| v.get("outcome").is_some_and(|o| o == "published"))
        }
        Some(Err((_, error))) => {
            log(format!("the compaction failed: {error}"));
            false
        }
        None => false,
    }
}
