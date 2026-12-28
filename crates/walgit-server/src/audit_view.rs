//! The private repository that the audit of a repository with an absent-blob record reads
//! (D50).
//!
//! It has the live packs and the refs of one manifest. The serving copy can have more
//! packs, for example the pack of a push that lost its publish. No other host gets such a
//! pack, so an object that only this pack has is lost.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use walgit_config::Config;
use walgit_git::content_rule::ContentRule;
use walgit_git::live_packs::{link_live_packs, live_packs};
use walgit_git::remote_access::PrivateDir;
use walgit_git::stop::task_failed;
use walgit_git::{GitError, LocalRepo};
use walgit_store::util::backoff;
use walgit_wal::{AbsentRecord, PublicationView, ReadGuard, RepoHandle, WalError};

/// Name prefix of the directories of the audits, for
/// [`clear_leftovers`](walgit_git::remote_access::clear_leftovers).
pub const AUDIT_PREFIX: &str = "audit-";

/// Another request can bring a manifest whose packs are not here yet. Then the audit syncs
/// again.
const MAX_ATTEMPTS: u32 = 3;

/// Parent of the private directories. No owner name can start with a dot.
pub fn audit_dir(cfg: &Config) -> PathBuf {
    cfg.cache.dir.join(".audit")
}

/// Drop deletes the repository.
pub(crate) struct AuditView {
    pub repo: LocalRepo,
    /// The head of the manifest that names the packs and the refs.
    pub seq: u64,
    pub record: Arc<AbsentRecord>,
    /// The contents rule of the same manifest.
    pub rule: ContentRule,
    /// None only during the drop.
    dir: Option<PrivateDir>,
}

impl Drop for AuditView {
    fn drop(&mut self) {
        let dir = self.dir.take();
        // The delete of a large directory must not block the async runtime.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || drop(dir));
        }
    }
}

impl AuditView {
    /// `guard` keeps the packs in their place until the last link exists. After that, a
    /// compaction can replace them. An absent live pack is an error and not a finding: it
    /// does not prove that the store lost the pack.
    pub async fn create<'a>(
        cfg: &Config,
        handle: &'a RepoHandle,
        mut guard: ReadGuard<'a>,
    ) -> Result<Self, WalError> {
        let mut attempt = 1;
        loop {
            let made = Self::of_present_state(cfg, handle).await;
            drop(guard);
            match made {
                Err(WalError::Git(GitError::AbsentPack { .. })) if attempt < MAX_ATTEMPTS => {}
                made => return made,
            }
            attempt += 1;
            let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
            tokio::time::sleep(wait).await;
            guard = handle.sync().await?;
        }
    }

    async fn of_present_state(cfg: &Config, handle: &RepoHandle) -> Result<Self, WalError> {
        let PublicationView { manifest, refs, .. } = handle.publication_view().await?;
        let Some(record) = handle.load_absent(&manifest).await? else {
            return Err(WalError::Invalid(
                "the repository has no absent-blob record".into(),
            ));
        };
        let rule = ContentRule::parse(&*handle.contents_for(&manifest)?)?;
        let (parent, local) = (audit_dir(cfg), handle.local().clone());
        let made = tokio::task::spawn_blocking(move || {
            let live = live_packs(&local, &manifest.packs)?;
            let dir = PrivateDir::create(&parent, AUDIT_PREFIX)?;
            let repo = LocalRepo::init(dir.path(), local.id(), local.object_format())?;
            link_live_packs(&live, &repo.path().join("objects/pack"))?;
            // `git fsck` starts at the refs on the disk.
            repo.load_ref_snapshot(&refs)?;
            Ok::<_, GitError>(Self {
                repo,
                seq: manifest.head_seq,
                record,
                rule,
                dir: Some(dir),
            })
        });
        let made = made.await.map_err(task_failed)?;
        Ok(made?)
    }
}
