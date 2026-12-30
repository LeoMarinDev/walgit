//! `walgit serve` — run the HTTP server and configured maintenance loops.
//!
//! Opens the object store and constructs the WAL registry, authenticator,
//! semaphores and metrics. The maintain role runs bounded maintenance tasks
//! and upstream following; otherwise the compact role runs bounded pack lifecycle units.
//! Every role runs the cache cleanup.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::signal;
use tracing::{info, warn};

use walgit_config::{Config, Role};
use walgit_git::content_rule::ContentRule;
use walgit_server::{AppState, serve};
use walgit_store::open_store;

/// Time between two passes of the cache cleanup.
const EVICT_INTERVAL: Duration = Duration::from_mins(10);
/// Time between two passes that remove ended packs from the caches of this host.
const ENDED_PACKS_INTERVAL: Duration = Duration::from_hours(1);

pub async fn run(cfg: &Arc<Config>) -> Result<()> {
    // A wrong pattern of the host stops the start, not the first push.
    ContentRule::parse(&cfg.contents).context("contents.paths")?;
    info!(backend = ?cfg.store.backend, "opening store");
    let store = open_store(cfg).await?;
    info!(backend = store.backend(), "store ready");

    // Ensure the cache directory exists.
    std::fs::create_dir_all(&cfg.cache.dir).ok();

    // AppState::new constructs the registry, auth, semaphores, metrics.
    let state = AppState::new(cfg.clone(), store).await?;

    // Every role fills the cache, so the cleanup does not depend on a role.
    let mut bg_handles = vec![tokio::spawn(evict_loop(
        state.registry.clone(),
        EVICT_INTERVAL,
    ))];

    // Without a limit of the cache too: deleted contents must also leave this host.
    bg_handles.push(tokio::spawn(ended_packs_loop(state.registry.clone())));

    let maintainer = cfg.has_role(Role::Maintain);
    if maintainer {
        let st = state.clone();
        bg_handles.push(tokio::spawn(async move {
            walgit_server::maintain::run_loop(st).await;
        }));
        // Ingress from upstream hosts (`[upstream] follow`): its own loop, so a long
        // maintenance unit never delays it (D28: the maintaining host is the writer).
        let st = state.clone();
        bg_handles.push(tokio::spawn(async move {
            walgit_server::follow::run_loop(st).await;
        }));
    }

    if !maintainer && cfg.has_role(Role::Compact) {
        let reg = state.registry.clone();
        let c = cfg.clone();
        bg_handles.push(tokio::spawn(async move {
            compact_loop(reg, c).await;
        }));
    }

    // Graceful shutdown on SIGTERM / SIGINT.
    let shutdown = async {
        #[cfg(unix)]
        {
            let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
            let mut sigint = signal::unix::signal(signal::unix::SignalKind::interrupt())
                .expect("install SIGINT handler");
            tokio::select! {
                _ = sigterm.recv() => info!("received SIGTERM, shutting down"),
                _ = sigint.recv() => info!("received SIGINT, shutting down"),
            }
        }
        #[cfg(not(unix))]
        {
            signal::ctrl_c().await.expect("ctrl_c");
            info!("received Ctrl-C, shutting down");
        }
    };

    info!(listen = %cfg.server.listen, "starting server");
    serve(state, shutdown).await?;

    // Cancel background loops.
    for h in bg_handles {
        h.abort();
    }

    Ok(())
}

/// One pass at the start, then one after each [`ENDED_PACKS_INTERVAL`].
async fn ended_packs_loop(registry: Arc<walgit_wal::Registry>) {
    loop {
        if let Err(e) = registry.remove_ended_packs().await {
            warn!(error = %e, "removal of ended packs failed; the next pass tries again");
        }
        tokio::time::sleep(ENDED_PACKS_INTERVAL).await;
    }
}

/// Cache cleanup: one pass at the start, then one after each `interval`.
async fn evict_loop(registry: Arc<walgit_wal::Registry>, interval: Duration) {
    let cfg = registry.config();
    // As for the size check of one repository, 0 means "no limit" here.
    if !cfg.cache_is_disk() && cfg.cache.max_bytes.as_u64() == 0 {
        info!("cache.max_bytes is 0, so the cache has no limit and no cleanup");
        return;
    }
    loop {
        if let Err(e) = registry.evict_idle().await {
            warn!(error = %e, "cache cleanup failed; the next pass tries again");
        }
        tokio::time::sleep(interval).await;
    }
}

/// Compaction loop: every 60s, check each repo for compaction triggers.
async fn compact_loop(registry: Arc<walgit_wal::Registry>, cfg: Arc<Config>) {
    if !cfg.packs.enabled {
        info!("pack maintenance disabled by config, loop exiting");
        return;
    }
    let interval = std::time::Duration::from_mins(1);
    loop {
        tokio::time::sleep(interval).await;
        if let Err(e) = run_compaction_pass(&registry).await {
            warn!(error = %e, "compaction pass failed");
        }
    }
}

async fn run_compaction_pass(registry: &walgit_wal::Registry) -> anyhow::Result<()> {
    let repos = registry.list().await?;
    for id in repos {
        let handle = match registry.open(&id).await {
            Ok(h) => h,
            Err(e) => {
                warn!(repo = %id, error = %e, "failed to open repo for compaction");
                continue;
            }
        };
        // Repositories whose pack set cannot live on this instance are compacted
        // on a larger or SSD-backed maintainer; skip quietly every pass.
        if !handle.packs_fit() {
            continue;
        }
        let log = |line: String| info!(repo = %id, "{line}");
        match walgit_server::ops::compact_repo(
            &handle,
            walgit_server::ops::CompactRequest::default(),
            &log,
        )
        .await
        {
            Ok(outcome) => info!(repo = %id, "{}", outcome.summary()),
            Err(e) => warn!(repo = %id, error = %e, "compaction failed"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use walgit_git::{IngestOptions, ObjectFormat, RepoId};
    use walgit_proto::v1::{RefTransaction, RefUpdate};
    use walgit_wal::Registry;

    const SHORT_INTERVAL: Duration = Duration::from_millis(20);

    /// A cache in budget mode where each repository is idle at once.
    fn config(cache: &Path, max_bytes: u64) -> Config {
        let mut cfg = Config::default();
        cfg.cache.dir = cache.to_path_buf();
        cfg.cache.mode = walgit_config::CacheMode::Budget;
        cfg.cache.max_bytes = walgit_config::ByteSize::b(max_bytes);
        cfg.cache.evict_idle_after = Duration::ZERO;
        cfg.store.backend = walgit_config::StoreBackend::Memory;
        cfg.store.bucket = "test".into();
        cfg.wal.fsck_objects = false;
        cfg.wal.check_connectivity = false;
        cfg.wal.prefetch_packs = false;
        cfg
    }

    fn git(dir: &Path, args: &[&str]) -> Vec<u8> {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }

    /// Push one commit to a new repository. Its pack is then in the directory of the result.
    async fn push_one_pack(registry: &Arc<Registry>) -> PathBuf {
        let id = RepoId::new("t", "loop").unwrap();
        let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
        let work = tempfile::tempdir().unwrap();
        git(work.path(), &["init", "-q"]);
        git(work.path(), &["commit", "-q", "--allow-empty", "-m", "c"]);
        let tip = String::from_utf8(git(work.path(), &["rev-parse", "HEAD"])).unwrap();
        let pack = git(work.path(), &["pack-objects", "--all", "--stdout", "-q"]);
        let options = IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        };
        let pack = std::io::Cursor::new(pack);
        let ingested = handle.local().ingest_pack(pack, options).await.unwrap();
        let txn = RefTransaction {
            updates: vec![RefUpdate {
                name: "refs/heads/main".into(),
                new_oid: tip.trim().into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        handle
            .publish_push(ingested, txn, HashMap::new(), None)
            .await
            .unwrap();
        handle.local().path().to_path_buf()
    }

    fn has_pack(repo: &Path) -> bool {
        std::fs::read_dir(repo.join("objects/pack"))
            .unwrap()
            .any(|e| e.unwrap().path().extension().is_some_and(|x| x == "pack"))
    }

    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(SHORT_INTERVAL).await;
        }
    }

    #[tokio::test]
    async fn a_later_pass_of_the_loop_removes_the_packs() {
        let cache = tempfile::tempdir().unwrap();
        let store = walgit_store::memory::MemoryStore::shared();
        let registry = Registry::new(store, Arc::new(config(cache.path(), 1)));
        let cleanup = tokio::spawn(evict_loop(registry.clone(), SHORT_INTERVAL));
        // The first pass finds an empty cache.
        tokio::time::sleep(SHORT_INTERVAL * 5).await;
        let repo = push_one_pack(&registry).await;
        wait_until("no later pass removed the packs", || !has_pack(&repo)).await;
        assert!(!cleanup.is_finished());
        cleanup.abort();
    }

    #[tokio::test]
    async fn a_budget_without_a_limit_has_no_cleanup() {
        let cache = tempfile::tempdir().unwrap();
        let store = walgit_store::memory::MemoryStore::shared();
        let registry = Registry::new(store, Arc::new(config(cache.path(), 0)));
        let repo = push_one_pack(&registry).await;
        let cleanup = evict_loop(registry.clone(), SHORT_INTERVAL);
        let ended = tokio::time::timeout(SHORT_INTERVAL * 10, cleanup).await;
        assert!(has_pack(&repo), "the loop removed the packs");
        assert!(ended.is_ok(), "the loop runs without a limit");
    }

    /// Disk mode has no budget, so 0 does not mean "no limit" there.
    #[tokio::test]
    async fn disk_mode_without_a_budget_has_a_cleanup() {
        let cache = tempfile::tempdir().unwrap();
        let store = walgit_store::memory::MemoryStore::shared();
        let mut cfg = config(cache.path(), 0);
        cfg.cache.mode = walgit_config::CacheMode::Disk;
        cfg.cache.disk_high_watermark = f64::MIN_POSITIVE;
        let registry = Registry::new(store, Arc::new(cfg));
        let repo = push_one_pack(&registry).await;
        let cleanup = tokio::spawn(evict_loop(registry.clone(), SHORT_INTERVAL));
        wait_until("no pass removed the packs", || {
            assert!(!cleanup.is_finished(), "disk mode has no cleanup");
            !has_pack(&repo)
        })
        .await;
        cleanup.abort();
    }

    #[tokio::test]
    async fn a_server_with_only_the_serve_role_cleans_its_cache() {
        let cache = tempfile::tempdir().unwrap();
        let old = RepoId::new("t", "old").unwrap().local_dir(cache.path());
        std::fs::create_dir_all(old.join("objects/pack")).unwrap();
        std::fs::write(old.join("walgit-state.json"), "{}").unwrap();
        let mut cfg = config(cache.path(), 1);
        cfg.server.listen = "127.0.0.1:0".parse().unwrap();
        cfg.server.roles = vec![Role::Serve];
        let server = tokio::spawn(async move { run(&Arc::new(cfg)).await });
        wait_until("the old directory stays", || {
            assert!(!server.is_finished(), "the server stopped");
            !old.exists()
        })
        .await;
        server.abort();
    }
}
