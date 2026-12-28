//! The end of blocking work at a time limit, or when nobody waits for it any more.

use std::convert::Infallible;
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::GitError;

/// Tells blocking work to end. The drop of a future does not end its blocking thread,
/// so the work must examine this signal.
#[derive(Debug, Default)]
pub struct StopSignal {
    deadline: Option<Instant>,
    dropped: Arc<AtomicBool>,
    progress: Option<Arc<Progress>>,
}

impl StopSignal {
    /// For work without a time limit whose caller always waits.
    pub fn never() -> Self {
        Self::default()
    }

    /// An error stays an error: no later call gives `Ok` again.
    pub fn check(&self) -> Result<(), GitError> {
        self.check_end()?;
        self.step();
        Ok(())
    }

    /// As [`Self::check`], but a wait is no progress.
    fn check_end(&self) -> Result<(), GitError> {
        let late = self.deadline.is_some_and(|end| Instant::now() >= end);
        if late || self.dropped.load(Ordering::Relaxed) {
            return Err(GitError::TimeLimit);
        }
        Ok(())
    }

    fn step(&self) {
        if let Some(progress) = &self.progress {
            progress.step();
        }
    }
}

/// For a blocking wait for the process `pid`. Only its CPU time is progress.
pub(crate) struct ChildClock<'a> {
    stop: &'a StopSignal,
    pid: u32,
    readable: bool,
    seen: Option<u64>,
    looked: Instant,
}

impl<'a> ChildClock<'a> {
    pub(crate) fn new(stop: &'a StopSignal, pid: u32) -> Self {
        Self {
            stop,
            pid,
            // Without `/proc`, nobody can see a hang, so the work must continue.
            readable: cpu_time(std::process::id()).is_some(),
            seen: None,
            looked: Instant::now(),
        }
    }

    pub(crate) fn check(&mut self) -> Result<(), GitError> {
        self.stop.check_end()?;
        if self.stop.progress.is_none() || self.looked.elapsed() < CPU_INTERVAL {
            return Ok(());
        }
        self.looked = Instant::now();
        let time = cpu_time(self.pid);
        if !self.readable || (time.is_some() && time != self.seen) {
            self.seen = time;
            self.stop.step();
        }
        Ok(())
    }
}

const CPU_INTERVAL: Duration = Duration::from_secs(1);

tokio::task_local! {
    static PROGRESS: Arc<Progress>;
}

/// The progress of the work in [`watched`].
#[derive(Debug, Default)]
struct Progress {
    steps: AtomicU64,
    pauses: AtomicUsize,
}

impl Progress {
    fn current() -> Option<Arc<Self>> {
        PROGRESS.try_with(Arc::clone).ok()
    }

    fn step(&self) {
        self.steps.fetch_add(1, Ordering::Relaxed);
    }

    /// Ends after `limit` without a step and without a pause.
    async fn stopped(&self, limit: Duration) {
        let every = (limit / 10).clamp(Duration::from_millis(1), Duration::from_secs(1));
        let mut seen = self.steps.load(Ordering::Relaxed);
        let mut since = Instant::now();
        while since.elapsed() < limit {
            tokio::time::sleep(every).await;
            let steps = self.steps.load(Ordering::Relaxed);
            if steps != seen || self.pauses.load(Ordering::Relaxed) > 0 {
                seen = steps;
                since = Instant::now();
            }
        }
    }
}

/// Runs `work`, and drops it after `limit` without progress. Then the result is None. One
/// task polls both, so the drop cannot come between the start of a pause and its next step.
pub async fn watched<T>(limit: Duration, work: impl Future<Output = T>) -> Option<T> {
    let progress = Arc::new(Progress::default());
    let work = PROGRESS.scope(Arc::clone(&progress), work);
    tokio::select! {
        biased;
        result = work => Some(result),
        () = progress.stopped(limit) => None,
    }
}

/// The clock of [`watched`] stops until the drop of this value.
#[must_use]
pub struct Pause(Option<Arc<Progress>>);

/// For a wait that is not a check of this work. Without [`watched`], it has no effect.
pub fn pause() -> Pause {
    let progress = Progress::current();
    if let Some(progress) = &progress {
        progress.pauses.fetch_add(1, Ordering::Relaxed);
    }
    Pause(progress)
}

impl Drop for Pause {
    fn drop(&mut self) {
        if let Some(progress) = &self.0 {
            // Also a pause between two looks of the clock starts it again.
            progress.step();
            progress.pauses.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Runs `command` to its end. The drop of the future ends the process.
pub(crate) async fn child_output(command: &mut tokio::process::Command) -> std::io::Result<Output> {
    let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = command.kill_on_drop(true).spawn()?;
    let pid = child.id();
    with_cpu_steps(pid, Box::pin(child.wait_with_output())).await
}

/// Runs `work`, which waits for the process `pid`. Its CPU time is progress.
pub(crate) async fn with_cpu_steps<T>(pid: Option<u32>, work: impl Future<Output = T>) -> T {
    let Some(progress) = Progress::current() else {
        return work.await;
    };
    progress.step();
    tokio::select! {
        biased;
        result = work => result,
        never = count_cpu(pid, &progress) => match never {},
    }
}

async fn count_cpu(pid: Option<u32>, progress: &Progress) -> Infallible {
    // Without `/proc`, nobody can see a hang, so the work must continue.
    let readable = cpu_time(std::process::id()).is_some();
    let mut seen = None;
    loop {
        tokio::time::sleep(CPU_INTERVAL).await;
        let time = pid.and_then(cpu_time);
        if !readable || (time.is_some() && time != seen) {
            seen = time;
            progress.step();
        }
    }
}

/// The user time and the system time of all threads, in clock ticks.
fn cpu_time(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The name of the program can have spaces and brackets.
    let mut words = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
    let user: u64 = words.next()?.parse().ok()?;
    let system: u64 = words.next()?.parse().ok()?;
    Some(user + system)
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
        progress: Progress::current(),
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

    const BOUND: Duration = Duration::from_secs(20);

    async fn bounded<T>(work: impl Future<Output = T>) -> T {
        let result = tokio::time::timeout(BOUND, work).await;
        result.expect("the work has no end")
    }

    #[tokio::test]
    async fn work_without_progress_ends() {
        let limit = Duration::from_millis(300);
        let start = Instant::now();
        let result = bounded(watched(limit, std::future::pending::<()>())).await;
        assert_eq!(result, None);
        assert!(start.elapsed() >= limit);
        assert_eq!(bounded(watched(limit, async { 1 })).await, Some(1));
    }

    /// Each part takes three times the limit.
    #[tokio::test]
    async fn progress_and_pauses_keep_the_work() {
        const LIMIT: Duration = Duration::from_secs(1);
        const PART: Duration = Duration::from_millis(100);
        let walk = stoppable(None, |stop| {
            for _ in 0..30 {
                stop.check()?;
                std::thread::sleep(PART);
            }
            Ok::<_, GitError>(())
        });
        assert!(bounded(watched(LIMIT, walk)).await.is_some(), "walk");

        // The clock does not see these pauses, only their ends.
        let short = async {
            for _ in 0..30 {
                drop(pause());
                tokio::time::sleep(PART).await;
            }
        };
        assert!(
            bounded(watched(LIMIT, short)).await.is_some(),
            "short pauses"
        );

        let task = crate::content_fetch::blocking(|| {
            std::thread::sleep(3 * LIMIT);
            Ok(())
        });
        assert!(
            bounded(watched(LIMIT, task)).await.is_some(),
            "blocking task"
        );
    }

    /// The first child uses 5 s of CPU time, and then the kernel ends it.
    #[tokio::test]
    async fn a_child_needs_cpu_time() {
        const LIMIT: Duration = Duration::from_secs(3);
        let shell = |script: String| {
            let mut command = tokio::process::Command::new("sh");
            command.arg("-c").arg(script);
            command
        };
        let mut busy = shell("ulimit -t 5; while :; do :; done".into());
        let result = bounded(watched(LIMIT, child_output(&mut busy))).await;
        assert!(result.is_some(), "a child with progress");

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pid");
        let mut idle = shell(format!("echo $$ > '{}'; exec sleep 60", file.display()));
        let result = bounded(watched(LIMIT, child_output(&mut idle))).await;
        assert!(result.is_none(), "a child without progress");
        let pid: u32 = std::fs::read_to_string(&file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // A process without CPU counters is gone, or nobody waited for it yet.
        let ended = || {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"));
            stat.map_or(true, |stat| stat.contains(") Z "))
        };
        for _ in 0..500 {
            if ended() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the child stays");
    }

    /// A blocking wait looks at the limit often. Only the work of the child is progress.
    #[tokio::test]
    async fn a_blocking_wait_is_no_progress() {
        const LIMIT: Duration = Duration::from_secs(3);
        let wait = |script: &'static str| {
            stoppable(None, move |stop| {
                let mut child = std::process::Command::new("sh")
                    .args(["-c", script])
                    .spawn()?;
                let mut clock = ChildClock::new(stop, child.id());
                let result = loop {
                    if child.try_wait()?.is_some() {
                        break Ok(());
                    }
                    if let Err(e) = clock.check() {
                        break Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                };
                let _ = child.kill();
                child.wait()?;
                result
            })
        };
        let busy = bounded(watched(LIMIT, wait("ulimit -t 5; while :; do :; done"))).await;
        assert!(busy.is_some(), "a child with progress");
        let idle = bounded(watched(LIMIT, wait("exec sleep 60"))).await;
        assert!(idle.is_none(), "a child without progress");
    }
}
