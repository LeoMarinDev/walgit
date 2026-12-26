//! The end of blocking work at a time limit, or when nobody waits for it any more.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::GitError;

/// Tells blocking work to end. The drop of a future does not end its blocking thread,
/// so the work must examine this signal.
#[derive(Debug, Default)]
pub struct StopSignal {
    deadline: Option<Instant>,
    dropped: Arc<AtomicBool>,
}

impl StopSignal {
    /// For work without a time limit whose caller always waits.
    pub fn never() -> Self {
        Self::default()
    }

    /// An error stays an error: no later call gives `Ok` again.
    pub fn check(&self) -> Result<(), GitError> {
        let late = self.deadline.is_some_and(|end| Instant::now() >= end);
        if late || self.dropped.load(Ordering::Relaxed) {
            return Err(GitError::TimeLimit);
        }
        Ok(())
    }
}

/// Lives in the future that waits for the work.
struct Waiting(Arc<AtomicBool>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The error of a task that gave no result. The log gets the full cause with the text of
/// a panic. The returned error has a fixed text, because it can go to a client.
pub fn task_failed(e: tokio::task::JoinError) -> std::io::Error {
    tracing::error!(error = %e, "a task gave no result");
    e.into()
}

/// Runs `work` on a blocking thread. Its signal stops at `deadline` and when the caller
/// drops this future. None is no time limit.
pub async fn stoppable<T, E>(
    deadline: Option<Instant>,
    work: impl FnOnce(&StopSignal) -> Result<T, E> + Send + 'static,
) -> Result<T, E>
where
    T: Send + 'static,
    E: From<GitError> + Send + 'static,
{
    let signal = StopSignal {
        deadline,
        dropped: Arc::default(),
    };
    let _waiting = Waiting(Arc::clone(&signal.dropped));
    tokio::task::spawn_blocking(move || work(&signal))
        .await
        .map_err(|e| GitError::from(task_failed(e)))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_task_has_a_fixed_text() {
        let work = |_: &StopSignal| -> Result<(), GitError> { panic!("private text") };
        let error = stoppable(None, work).await.unwrap_err();
        assert_eq!(error.to_string(), "io error: task panicked");

        let task = tokio::spawn(std::future::pending::<()>());
        task.abort();
        let error = task_failed(task.await.unwrap_err());
        assert_eq!(error.to_string(), "task was cancelled");
    }
}
