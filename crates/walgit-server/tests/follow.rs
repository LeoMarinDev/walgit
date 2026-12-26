//! Upstream follow (`[upstream] follow`, `walgit_server::follow`): the maintaining
//! host brings followed refs up to an upstream git host's through the WAL — the
//! same PUSH entry a push produces — fast-forward only. The upstream here is a
//! second walgit instance (smart HTTP v2 over 127.0.0.1, real `git fetch`).

mod harness;

use harness::{Server, git, git_in};

macro_rules! step {
    ($name:literal, $e:expr) => {
        tokio::time::timeout(std::time::Duration::from_mins(1), $e)
            .await
            .unwrap_or_else(|_| panic!("step timed out: {}", $name))
    };
}

fn commit(work: &std::path::Path, name: &str) -> anyhow::Result<String> {
    std::fs::write(work.join(name), name)?;
    git_in(work, &["add", "."])?;
    git_in(work, &["commit", "-q", "-m", name])?;
    Ok(git_in(work, &["rev-parse", "HEAD"])?.trim().to_string())
}

/// `git ls-remote <url>` → (ref → oid), peeled lines included as `<ref>^{}`.
fn ls_remote(url: &str) -> anyhow::Result<std::collections::HashMap<String, String>> {
    let out = std::process::Command::new("git")
        .args(["ls-remote", url])
        .output()?;
    anyhow::ensure!(
        out.status.success(),
        "ls-remote: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| {
            l.split_once('\t')
                .map(|(o, n)| (n.to_string(), o.to_string()))
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follows_upstream_refs_through_the_wal_fast_forward_only() -> anyhow::Result<()> {
    // Upstream: its own instance and store, repo u/src with 3 commits and an annotated tag.
    let up = step!("start upstream", Server::start())?;
    step!("put upstream repo", up.put_repo("u", "src"))?;
    let up_url = up.repo_url("u", "src");
    let work = tempfile::tempdir()?;
    git_in(work.path(), &["init", "-q", "-b", "main"])?;
    git_in(work.path(), &["config", "user.email", "t@t"])?;
    git_in(work.path(), &["config", "user.name", "Tester"])?;
    let c1 = commit(work.path(), "a")?;
    let c2 = commit(work.path(), "b")?;
    let c3 = commit(work.path(), "c")?;
    git_in(work.path(), &["tag", "-a", "v1", "-m", "v1", &c2])?;
    git(&["push", "-q", &up_url, "main", "v1"], work.path())?;

    // Follower: maintainer of everything, o/r follows u/src's main and v1.
    let fo = step!(
        "start follower",
        Server::start_with_tweak(|c| {
            c.server.roles = vec![walgit_config::Role::Serve, walgit_config::Role::Maintain];
            c.upstream.git = Some(up_url.clone());
            c.upstream.follow = vec!["refs/heads/main".into(), "refs/tags/v1".into()];
            c.packs.enabled = false;
            c.wal.snapshot_every_entries = 0;
        })
    )?;
    step!("put follower repo", fo.put_repo("o", "r"))?;
    let fo_url = fo.repo_url("o", "r");
    let id = walgit_git::RepoId::new("o", "r")?;

    // Round 1: the whole history, both refs, one PUSH entry by `upstream`.
    let r = step!("round 1", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!(
        (r.repos, r.behind, r.published, r.failed),
        (1, 1, 1, 0),
        "{r:?}"
    );
    let refs = ls_remote(&fo_url)?;
    assert_eq!(refs.get("refs/heads/main"), Some(&c3));
    assert_eq!(
        refs.get("refs/tags/v1^{}"),
        Some(&c2),
        "peeled tag advertised: {refs:?}"
    );
    let h = step!("open", fo.state.registry.open(&id))?;
    assert_eq!(h.manifest().head_seq, 1);
    let entries = step!("log", h.read_log(1, None))?;
    assert_eq!(
        entries[0].meta.get("principal").map(String::as_str),
        Some("upstream")
    );
    assert_eq!(
        entries[0].meta.get("upstream").map(String::as_str),
        Some(up_url.as_str())
    );
    assert!(
        entries[0].pack.is_some(),
        "the delta travels as a pack in the entry"
    );
    let tasks = step!("tasks", fo.get_text("/o/r/api/tasks", &[]))?;
    assert!(tasks.contains("\"follow\""), "{tasks}");

    // Round 2: nothing moved — no entry, no task.
    let r = step!("round 2", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!((r.behind, r.published, r.failed), (0, 0, 0), "{r:?}");
    assert_eq!(h.manifest().head_seq, 1);
    assert_eq!(
        tasks.matches("\"follow\"").count(),
        step!("tasks again", fo.get_text("/o/r/api/tasks", &[]))?
            .matches("\"follow\"")
            .count()
    );

    // Upstream moves forward: the delta (one commit) is published.
    let c4 = commit(work.path(), "d")?;
    git(&["push", "-q", &up_url, "main"], work.path())?;
    let r = step!("round 3", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!((r.behind, r.published, r.failed), (1, 1, 0), "{r:?}");
    assert_eq!(ls_remote(&fo_url)?.get("refs/heads/main"), Some(&c4));
    assert_eq!(h.manifest().head_seq, 2);

    // Upstream rewinds main to c2: refused (not a fast-forward), nothing published, visible as a failed round.
    git(
        &[
            "push",
            "-q",
            "--force",
            &up_url,
            &format!("{c2}:refs/heads/main"),
        ],
        work.path(),
    )?;
    let r = step!("round 4", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!((r.behind, r.published, r.failed), (1, 0, 1), "{r:?}");
    assert_eq!(ls_remote(&fo_url)?.get("refs/heads/main"), Some(&c4));
    assert_eq!(h.manifest().head_seq, 2);

    // Upstream goes forward again past our tip: followed.
    git_in(work.path(), &["reset", "-q", "--hard", &c4])?;
    let c5 = commit(work.path(), "e")?;
    git(&["push", "-q", "--force", &up_url, "main"], work.path())?;
    let r = step!("round 5", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!((r.behind, r.published, r.failed), (1, 1, 0), "{r:?}");
    assert_eq!(ls_remote(&fo_url)?.get("refs/heads/main"), Some(&c5));

    // The Settings tab sees the configuration and this instance's last round.
    let d: serde_json::Value = serde_json::from_str(&step!(
        "describe",
        fo.get_text("/o/r/api/settings/describe", &[])
    )?)?;
    assert_eq!(d["upstream"]["git"], serde_json::json!(up_url));
    assert_eq!(
        d["upstream"]["follow"],
        serde_json::json!(["refs/heads/main", "refs/tags/v1"])
    );
    assert_eq!(
        d["upstream"]["last_round"]["outcome"], "published",
        "{}",
        d["upstream"]
    );
    assert_eq!(
        d["upstream"]["last_round"]["upstream"]["refs/heads/main"],
        serde_json::json!(c5)
    );

    // The manual op (UI/CLI) fetches itself; in sync now.
    let task = step!("op", crate::start_op(&fo, &id)).map_err(|e| anyhow::anyhow!(e))?;
    assert!(task.wait_done(std::time::Duration::from_secs(30)).await);
    let outcome = task.outcome().expect("finished");
    assert!(
        outcome
            .as_ref()
            .is_ok_and(|o| o.task.summary.contains("in sync")),
        "{outcome:?}"
    );

    // What the follower serves is complete: a fresh clone has the whole history.
    let clone = tempfile::tempdir()?;
    git(&["clone", "-q", &fo_url, "c"], clone.path())?;
    assert_eq!(
        git_in(&clone.path().join("c"), &["rev-parse", "HEAD"])?.trim(),
        c5
    );
    assert_eq!(
        git_in(&clone.path().join("c"), &["rev-list", "--count", "HEAD"])?.trim(),
        "5"
    );
    let _ = c1;
    Ok(())
}

async fn start_op(
    fo: &Server,
    id: &walgit_git::RepoId,
) -> Result<std::sync::Arc<walgit_wal::tasks::TaskState>, String> {
    match walgit_server::ops::start(
        fo.state.clone(),
        id.clone(),
        "follow",
        std::collections::HashMap::new(),
    )
    .await
    {
        Ok(t) | Err(walgit_server::ops::StartError::AlreadyRunning(t)) => Ok(t),
        Err(walgit_server::ops::StartError::UnknownOp) => Err("unknown op".into()),
        Err(
            walgit_server::ops::StartError::Refused(why)
            | walgit_server::ops::StartError::Failed(why),
        ) => Err(why),
    }
}

/// A round reads the objects also when no ref moved, because the next fetch
/// from the upstream uses the packs. A followed repository is thus never idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followed_repository_keeps_its_packs() -> anyhow::Result<()> {
    const IDLE_AFTER: std::time::Duration = std::time::Duration::from_secs(2);
    let up = step!("start upstream", Server::start())?;
    step!("put upstream repo", up.put_repo("u", "src"))?;
    let up_url = up.repo_url("u", "src");
    let work = tempfile::tempdir()?;
    git_in(work.path(), &["init", "-q", "-b", "main"])?;
    git_in(work.path(), &["config", "user.email", "t@t"])?;
    git_in(work.path(), &["config", "user.name", "Tester"])?;
    commit(work.path(), "a")?;
    git(&["push", "-q", &up_url, "main"], work.path())?;

    let fo = step!(
        "start follower",
        Server::start_with_tweak(|c| {
            c.server.roles = vec![walgit_config::Role::Serve, walgit_config::Role::Maintain];
            c.upstream.git = Some(up_url.clone());
            c.upstream.follow = vec!["refs/heads/main".into()];
            c.packs.enabled = false;
            c.wal.prefetch_packs = false;
            c.cache.mode = walgit_config::CacheMode::Budget;
            c.cache.max_bytes = walgit_config::ByteSize::b(0);
            c.cache.evict_idle_after = IDLE_AFTER;
        })
    )?;
    step!("put follower repo", fo.put_repo("o", "r"))?;
    let r = step!("first round", walgit_server::follow::run_pass(&fo.state))?;
    assert_eq!((r.published, r.failed), (1, 0), "{r:?}");
    let id = walgit_git::RepoId::new("o", "r")?;
    let h = step!("open", fo.state.registry.open(&id))?;
    let packs = || h.local().packs().map(|p| p.len());
    assert_eq!(packs()?, 1);

    let started = std::time::Instant::now();
    while started.elapsed() <= IDLE_AFTER + IDLE_AFTER / 4 {
        tokio::time::sleep(IDLE_AFTER / 4).await;
        let r = step!("round", walgit_server::follow::run_pass(&fo.state))?;
        assert_eq!((r.repos, r.behind, r.failed), (1, 0, 0), "{r:?}");
    }
    let report = step!("pass", fo.state.registry.evict_idle())?;
    assert_eq!((report.evicted, packs()?), (0, 1), "{report:?}");

    // Only the rounds kept them.
    tokio::time::sleep(IDLE_AFTER + IDLE_AFTER / 4).await;
    let report = step!("pass without rounds", fo.state.registry.evict_idle())?;
    assert_eq!((report.evicted, packs()?), (1, 0), "{report:?}");
    Ok(())
}

/// Without its guard, a round does not keep the packs, so it reads the target of a tag
/// before the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_during_a_round_does_not_hide_the_target_of_a_tag() -> anyhow::Result<()> {
    let up = step!("start upstream", Server::start())?;
    step!("put upstream repo", up.put_repo("u", "src"))?;
    let up_url = up.repo_url("u", "src");
    let fo = step!(
        "start follower",
        Server::start_with_tweak(|c| {
            c.upstream.git = Some(up_url.clone());
            c.upstream.follow = vec!["refs/tags/v1".into()];
            c.packs.enabled = false;
            c.cache.mode = walgit_config::CacheMode::Budget;
            c.cache.max_bytes = walgit_config::ByteSize::b(0);
            c.cache.evict_idle_after = std::time::Duration::ZERO;
            // Its pin also keeps the packs.
            c.git.commit_graph = false;
            // The walk of the check loads the index with the target.
            c.wal.check_connectivity = false;
        })
    )?;
    step!("put follower repo", fo.put_repo("o", "r"))?;
    let fo_url = fo.repo_url("o", "r");
    let work = tempfile::tempdir()?;
    git_in(work.path(), &["init", "-q", "-b", "main"])?;
    git_in(work.path(), &["config", "user.email", "t@t"])?;
    git_in(work.path(), &["config", "user.name", "Tester"])?;
    let target = commit(work.path(), "a")?;
    git_in(work.path(), &["tag", "-a", "v1", "-m", "v1"])?;
    git(&["push", "-q", &up_url, "main", "v1"], work.path())?;
    // The follower has all objects already, the commit and the tag in two packs.
    git(&["push", "-q", &fo_url, "main"], work.path())?;
    git(&["push", "-q", &fo_url, "v1:refs/tags/old"], work.path())?;

    let id = walgit_git::RepoId::new("o", "r")?;
    let h = step!("open", fo.state.registry.open(&id))?;
    drop(step!("sync", h.sync())?);
    let manifest = h.manifest();
    assert_eq!(manifest.packs.len(), 2);
    let round = async {
        let params = std::collections::HashMap::new();
        let task = walgit_server::ops::start(fo.state.clone(), id, "follow", params).await;
        let task = task.map_err(|_| anyhow::anyhow!("the round did not start"))?;
        task.wait_done(std::time::Duration::from_mins(1)).await;
        anyhow::ensure!(
            matches!(task.outcome(), Some(Ok(_))),
            "{:?}",
            task.outcome()
        );
        Ok(())
    };
    let commits = &manifest.packs[0].checksum;
    step!(
        "round",
        harness::evict_in_each_lookup(&fo, &h, commits, round)
    )??;
    let log = step!("log", h.read_log(1, None))?;
    let update = log.last().and_then(|e| e.txn.as_ref()?.updates.first());
    let update = update.map(|u| (u.name.as_str(), u.new_peeled.as_str()));
    assert_eq!(update, Some(("refs/tags/v1", target.as_str())));
    Ok(())
}
