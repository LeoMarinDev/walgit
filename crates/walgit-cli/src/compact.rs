//! `walgit compact [REPO|--all] [--once]` — trigger compaction manually.
//! Shares the decision/lease/repack/publish logic with the serve loop and the
//! web UI (`walgit_server::ops::compact_repo`).

use std::sync::Arc;

use anyhow::{Result, bail};
use tracing::{info, warn};

use walgit_config::Config;
use walgit_server::base_request::{self, Next};
use walgit_server::ops::{CompactOutcome, CompactRequest, compact_repo};
use walgit_store::open_store;
use walgit_wal::Registry;

use crate::cli::parse_repo_id;

pub async fn run(
    repo: Option<String>,
    all: bool,
    once: bool,
    base: bool,
    cfg: &Arc<Config>,
) -> Result<()> {
    if !cfg.packs.enabled {
        bail!("pack maintenance is disabled in config");
    }

    let store = open_store(cfg).await?;
    std::fs::create_dir_all(&cfg.cache.dir).ok();
    let registry = Registry::new(store, cfg.clone());

    let target_repos: Vec<walgit_git::RepoId> = if all {
        registry.list().await?
    } else if let Some(r) = repo {
        let (owner, name) = parse_repo_id(&r)?;
        vec![walgit_git::RepoId::new(owner, name)?]
    } else {
        bail!("specify a repo or --all");
    };

    if base {
        anyhow::ensure!(once || !all, "--base runs once per repo: pass --once");
    }
    loop {
        for id in &target_repos {
            match compact_one(&registry, id, base, cfg).await {
                Ok(summary) => println!("{id}: {summary}"),
                Err(e) => warn!(repo = %id, error = %e, "compaction failed"),
            }
        }
        if once {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_mins(1)).await;
    }
    Ok(())
}

async fn compact_one(
    registry: &Registry,
    id: &walgit_git::RepoId,
    base: bool,
    cfg: &Config,
) -> Result<String> {
    let handle = registry.open(id).await?;
    let log = |line: String| {
        info!(repo = %id, "{line}");
        println!("{id}: {line}");
    };
    if !base {
        let outcome = compact_repo(&handle, CompactRequest::default(), &log).await?;
        return Ok(outcome.summary());
    }
    let request = base_request::accept(&handle).await?;
    log(format!(
        "base rebuild request {request} is stored; it stays stored if this command stops"
    ));
    loop {
        match base_request::next(&handle, request).await {
            Ok(Next::Served) => break,
            Ok(Next::Unit) => match compact_repo(&handle, CompactRequest::default(), &log).await {
                Ok(outcome) => {
                    log(outcome.summary());
                    if matches!(outcome, CompactOutcome::Published { .. }) {
                        continue;
                    }
                }
                Err(error) => log(format!("the compaction failed: {error:#}")),
            },
            Ok(Next::Wait) => log("the packs do not fit this host; waiting for another".into()),
            Ok(Next::Ended(why)) | Err(why) => bail!(why),
        }
        tokio::time::sleep(cfg.maintenance.interval).await;
    }
    // Checkpoint the rebuilt pack set so cold readers can install it directly.
    let cp = handle.write_checkpoint().await?;
    let summary = format!(
        "base rebuild request {request} is served; checkpoint at seq {}",
        cp.seq
    );
    Ok(summary)
}
