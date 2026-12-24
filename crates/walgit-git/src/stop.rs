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
        .map_err(|e| GitError::from(std::io::Error::other(e)))?
}
