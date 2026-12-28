//! Registry: process-wide map of `RepoId` -> Arc<RepoHandle>.
#![allow(clippy::unnecessary_wraps)]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures::StreamExt;
use prost::Message;
use tokio::sync::mpsc;
use tracing::Instrument;
use walgit_git::stop::task_failed;
use walgit_git::{LocalRepo, ObjectFormat, RepoId};
use walgit_proto::WAL_FORMAT_VERSION;
use walgit_proto::keys;
use walgit_proto::v1::Manifest;
use walgit_store::{DynStore, ObjectStore, Prefixed, PutBody, PutMode, StoreError};

use crate::error::WalError;
use crate::handle::{Eviction, RepoHandle};
use crate::state::{RepoState, load_state, save_state};
use crate::store_proto::get_message;

#[cfg(test)]
mod evict_tests;

/// Failed reads that wait for the task of the server. A full channel drops a read,
/// because a later read of the same pack comes again.
const FAILED_READS: usize = 64;

/// A read of a pack or of its index that failed on this host.
#[derive(Debug)]
pub struct FailedRead {
    pub repo: RepoId,
    pub pack: String,
    pub key: String,
    /// The first byte that the store did not give.
    pub offset: u64,
}

pub struct Registry {
    store: DynStore,
    cfg: Arc<walgit_config::Config>,
    cache_root: std::path::PathBuf,
    repos: DashMap<RepoId, Arc<RepoHandle>>,
    /// Per-repo single-flight guard for open/create so two concurrent first
    /// requests never both `git init` / materialize the same repo.
    opening: DashMap<RepoId, Arc<tokio::sync::Mutex<()>>>,
    /// Background task log + (repo, kind) locks for this instance.
    tasks: Arc<crate::tasks::Tasks>,
    /// Pack-data block cache shared by every remote reader.
    blocks: Arc<crate::remote::BlockCache>,
    /// `list()` answer + when it was computed (`LIST_TTL`); single-flight refresh.
    listing: tokio::sync::Mutex<Option<(Instant, Arc<Vec<RepoId>>)>>,
    /// Start of this registry. After a restart no directory has a handle, so the
    /// cache cleanup gives each one an idle period before it removes it.
    started: Instant,
    failed_reads: mpsc::Sender<FailedRead>,
    /// The server takes it one time.
    failed_reads_out: parking_lot::Mutex<Option<mpsc::Receiver<FailedRead>>>,
    /// Runs in the cleanup between the list of the idle repositories and the first gate.
    #[cfg(test)]
    after_idle_list: crate::handle::TestHook,
    /// Each handle that `open` makes gets this hook.
    #[cfg(test)]
    before_ref_write: crate::handle::TestHook,
    /// Runs in the cleanup under the gate of a directory without a handle.
    #[cfg(test)]
    before_directory_rename: crate::handle::TestHook,
}

/// How long a repository listing is served from memory before the bucket is asked again.
/// Owner/repo pages, the maintainer's pass and the bridge all call `list()`; a new repository
/// created on another host appears within this on every instance (on this one immediately).
const LIST_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// Name prefix of a repository directory that the cache cleanup took out of use.
pub const EVICTED_PREFIX: &str = "evicted-";

/// Where the cache cleanup puts a directory before it deletes it. The start of
/// the server and each pass clear what a stop or a failed delete left here.
pub fn evicted_dir(cache_root: &std::path::Path) -> std::path::PathBuf {
    cache_root.join(".evicted")
}

/// Result of one pass of the cache cleanup.
#[derive(Default, Debug)]
pub struct EvictReport {
    /// Open repositories that lost one or more files of a named pack.
    pub evicted: usize,
    /// Bytes of all repository directories after the pass, also of the removed ones
    /// that a failed delete left below [`evicted_dir`].
    pub remaining_bytes: u64,
    /// Directories that no request opened since the start, and that are gone now.
    pub removed_directories: usize,
    /// Bytes of the packs that no manifest names. The cleanup never removes them.
    pub unnamed_pack_bytes: u64,
}

impl Registry {
    pub fn new(store: DynStore, cfg: Arc<walgit_config::Config>) -> Arc<Self> {
        let cache_root = cfg.cache.dir.clone();
        let blocks = crate::remote::BlockCache::new(cfg.cache.remote_block_bytes.as_u64());
        let (failed_reads, failed_reads_out) = mpsc::channel(FAILED_READS);
        Arc::new(Registry {
            store,
            cfg,
            cache_root,
            repos: DashMap::new(),
            opening: DashMap::new(),
            tasks: crate::tasks::Tasks::new(),
            blocks,
            listing: tokio::sync::Mutex::new(None),
            started: Instant::now(),
            failed_reads,
            failed_reads_out: parking_lot::Mutex::new(Some(failed_reads_out)),
            #[cfg(test)]
            after_idle_list: parking_lot::Mutex::new(None),
            #[cfg(test)]
            before_ref_write: parking_lot::Mutex::new(None),
            #[cfg(test)]
            before_directory_rename: parking_lot::Mutex::new(None),
        })
    }

    pub fn store(&self) -> &DynStore {
        &self.store
    }

    pub fn tasks(&self) -> &Arc<crate::tasks::Tasks> {
        &self.tasks
    }

    pub fn blocks(&self) -> &Arc<crate::remote::BlockCache> {
        &self.blocks
    }

    pub fn config(&self) -> &Arc<walgit_config::Config> {
        &self.cfg
    }

    pub fn take_failed_reads(&self) -> Option<mpsc::Receiver<FailedRead>> {
        self.failed_reads_out.lock().take()
    }

    fn repo_store(&self, id: &RepoId) -> Prefixed {
        let (repo, reads) = (id.clone(), self.failed_reads.clone());
        let watch = move |key: &str, offset: u64| {
            let file = key.strip_prefix(keys::WAL_DIR);
            let Some((pack, "pack" | "idx")) = file.and_then(|f| f.rsplit_once('.')) else {
                return;
            };
            // It never waits, because it runs in a request.
            _ = reads.try_send(FailedRead {
                repo: repo.clone(),
                pack: pack.to_owned(),
                key: key.to_owned(),
                offset,
            });
        };
        Prefixed::new(self.store.clone(), id.store_prefix()).watched(Arc::new(watch))
    }

    /// Open an existing repo. Err(NotFound) if manifest.pb absent.
    pub async fn open(&self, id: &RepoId) -> Result<Arc<RepoHandle>, WalError> {
        // Every request that touches a repo goes through here: tag the
        // enclosing `http.request` span (no-op outside one).
        tracing::Span::current().record("repo", tracing::field::display(id));
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }
        let gate = self.opening.entry(id.clone()).or_default().clone();
        // A write of the refs owns a copy: no second `open` starts before its end.
        let guard: crate::handle::WriteGuard = Arc::new(gate.lock_owned().await);
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }

        let prefixed = self.repo_store(id);

        // Read manifest (NotFound if absent)
        let Some((meta, manifest)) = get_message::<Manifest>(&prefixed, keys::MANIFEST).await?
        else {
            return Err(WalError::NotFound);
        };

        crate::validate_manifest(&manifest)?;

        // Open or init local repo (LocalRepo joins owner/name.git onto the root).
        let local = if let Some(l) = LocalRepo::open(&self.cache_root, id)? {
            l
        } else {
            let format = parse_object_format(&manifest.object_format);
            LocalRepo::init(&self.cache_root, id, format)?
        };

        // Load state
        let mut state = load_state(local.path());
        // A persisted readiness counter is not evidence that inherited files
        // are intact. Reconcile nonempty inventories once after process open.
        state.packs_revision = 0;

        let state_is_behind =
            state.applied_seq < manifest.head_seq || state.revision != manifest.revision;
        let manifest_version = meta.version.clone();

        let handle = RepoHandle::new(
            id.clone(),
            local,
            prefixed,
            self.cfg.clone(),
            manifest.clone(),
            Some(manifest_version.clone()),
            state,
            self.tasks.clone(),
            self.blocks.clone(),
        );

        let handle = Arc::new(handle);
        handle.set_self_arc(handle.clone());

        #[cfg(test)]
        {
            *handle.before_ref_write.lock() = self.before_ref_write.lock().clone();
        }

        // The manifest GET above is already fresh. Apply that exact value
        // directly instead of issuing a second manifest GET merely to learn
        // what we already hold. Cold open remains one manifest round, followed
        // by checkpoint/log objects in parallel/sequence as required.
        if state_is_behind {
            crate::sync::apply_delta(&handle, &guard, &handle.manifest(), &manifest_version)
                .await?;
        }

        if manifest.packs.is_empty() {
            let mut state = handle.state.lock();
            state.packs_revision = state.revision;
            state.packs_evicted = false;
        }
        self.repos.insert(id.clone(), handle.clone());
        Ok(handle)
    }

    /// Delete a repository: every object under its store prefix, the cached
    /// handle and the local copy. Err(NotFound) if the manifest does not exist.
    /// Other instances notice on their next freshness check (manifest GET -> 404).
    /// A lost answer does not end it while the manifest is gone, because nothing
    /// finds the objects that stay. For the same reason it runs to its end when
    /// the caller drops this future. A stop of the process ends it.
    pub async fn delete(&self, id: &RepoId) -> Result<(), WalError> {
        // Until the local directory is gone. A `create` of the same name would
        // otherwise lose its new directory to this removal.
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let gate = gate.lock_owned().await;
        let prefixed = Prefixed::new(self.store.clone(), id.store_prefix());
        if get_message::<Manifest>(&prefixed, keys::MANIFEST)
            .await?
            .is_none()
        {
            return Err(WalError::NotFound);
        }
        // Drop the handle first so no request on this instance publishes into a
        // prefix that is being removed; in-flight requests hold their own Arc.
        self.repos.remove(id);
        self.invalidate_listing();
        // The task owns the gate and the work: when the client goes away, this future is
        // dropped, but nothing would find the objects that a stopped delete leaves.
        let work = delete_repository(prefixed, id.local_dir(&self.cache_root), gate);
        let span = tracing::info_span!("wal.delete_repo", repo = %id);
        let task = async move {
            let deleted = work.await;
            if let Err(error) = &deleted {
                tracing::error!(%error, "the delete of a repository did not finish");
            }
            deleted
        };
        tokio::spawn(task.instrument(span))
            .await
            .map_err(task_failed)?
    }

    /// CAS-create manifest.pb (`PutMode::Create`). Err(AlreadyExists) on 412.
    pub async fn create(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }

        let prefixed = self.repo_store(id);

        // Create manifest with PutMode::Create
        let manifest = Manifest {
            format_version: WAL_FORMAT_VERSION,
            repo: id.to_string(),
            object_format: format.as_str().to_string(),
            head_seq: 0,
            min_seq: 0,
            checkpoint: None,
            log_segments: vec![],
            packs: vec![],
            updated_at: Some(walgit_proto::time::now()),
            writer: crate::handle::instance_id(),
            revision: 1,
            settings: None,
            retired_packs: Vec::new(),
            absent_blobs: None,
            base_rebuild: None,
        };

        let buf = manifest.encode_to_vec();
        match prefixed
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(buf)),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(meta) => {
                // Init local repo
                let local = LocalRepo::init(&self.cache_root, id, format)?;

                let state = RepoState {
                    manifest_version: Some(meta.version.as_str().to_string()),
                    revision: manifest.revision,
                    packs_revision: manifest.revision,
                    ..Default::default()
                };
                save_state(local.path(), &state)?;

                let handle = RepoHandle::new(
                    id.clone(),
                    local,
                    prefixed,
                    self.cfg.clone(),
                    manifest,
                    Some(meta.version),
                    state,
                    self.tasks.clone(),
                    self.blocks.clone(),
                );
                let handle = Arc::new(handle);
                handle.set_self_arc(handle.clone());

                self.repos.insert(id.clone(), handle.clone());
                self.invalidate_listing();
                Ok(handle)
            }
            Err(StoreError::PreconditionFailed { .. }) => Err(WalError::AlreadyExists),
            Err(e) => Err(WalError::Store(e)),
        }
    }

    /// Open or create.
    pub async fn open_or_create(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        match self.open(id).await {
            Ok(h) => Ok(h),
            Err(WalError::NotFound) => self.create(id, format).await,
            Err(e) => Err(e),
        }
    }

    /// Every repository (sorted owner, name), from memory for `LIST_TTL`, else recomputed with
    /// **delimited** listings — `repos/` → owners, `repos/<o>/` → names (one round, all owners
    /// in parallel) — and one HEAD of `manifest.pb` per candidate (parallel, one round) so a
    /// prefix whose manifest is gone (deleted repository) is not a repository. Never a walk over
    /// the objects under `repos/`: that was 122 k keys and 8–9 s per owners page (2026-08-22).
    pub async fn list(&self) -> Result<Vec<RepoId>, WalError> {
        let mut slot = self.listing.lock().await;
        if let Some((at, repos)) = slot.as_ref()
            && at.elapsed() < LIST_TTL
        {
            return Ok(repos.as_ref().clone());
        }
        let repos = Arc::new(self.list_uncached().await?);
        *slot = Some((Instant::now(), repos.clone()));
        Ok(repos.as_ref().clone())
    }

    /// Forget the cached listing (after this host created or deleted a repository).
    fn invalidate_listing(&self) {
        if let Ok(mut slot) = self.listing.try_lock() {
            *slot = None;
        }
    }

    async fn list_uncached(&self) -> Result<Vec<RepoId>, WalError> {
        let owners = self.store.list_prefixes("repos/").await?;
        let per_owner = futures::stream::iter(owners)
            .map(|owner_prefix| {
                let store = self.store.clone();
                async move { store.list_prefixes(&owner_prefix).await }
            })
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await;
        let mut candidates = Vec::new();
        for r in per_owner {
            for repo_prefix in r? {
                // repos/<owner>/<repo>/
                if let Some(id) = repo_prefix
                    .strip_prefix("repos/")
                    .and_then(|s| s.strip_suffix('/'))
                    .and_then(|s| RepoId::from_str(s).ok())
                {
                    candidates.push(id);
                }
            }
        }
        let present = futures::stream::iter(candidates)
            .map(|id| {
                let store = self.store.clone();
                async move {
                    let key = format!("{}{}", id.store_prefix(), keys::MANIFEST);
                    store.head(&key).await.map(|m| m.map(|_| id))
                }
            })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await;
        let mut repos = Vec::new();
        for r in present {
            if let Some(id) = r? {
                repos.push(id);
            }
        }
        repos.sort_by(|a, b| {
            a.owner()
                .cmp(b.owner())
                .then_with(|| a.name().cmp(b.name()))
        });
        Ok(repos)
    }

    /// Disk cache maintenance: evict idle repos beyond `cache.max_bytes` / `evict_idle_after`.
    pub async fn evict_idle(self: &Arc<Self>) -> Result<EvictReport, WalError> {
        let registry = Arc::clone(self);
        tokio::task::spawn_blocking(move || registry.evict_idle_blocking())
            .await
            .map_err(task_failed)?
    }

    fn evict_idle_blocking(&self) -> Result<EvictReport, WalError> {
        let idle_after = self.cfg.cache.evict_idle_after;
        let undeleted = delete_evicted_directories(&self.cache_root);
        let sizes = self.cached_repositories()?;
        let total = undeleted + sizes.values().sum::<u64>();
        let mut report = EvictReport {
            remaining_bytes: total,
            ..Default::default()
        };
        // Copies: no step below may hold a reference into the map while it takes a lock.
        let open: Vec<(RepoId, Arc<RepoHandle>)> = self
            .repos
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let mut in_use = 0usize;
        let mut idle = Vec::new();
        for (id, handle) in open {
            let files = match handle.pack_files() {
                Ok(files) => files,
                Err(error) => {
                    tracing::warn!(repo = %id, %error, "cache cleanup cannot read the packs");
                    continue;
                }
            };
            report.unnamed_pack_bytes += files.unnamed_bytes;
            let last = handle.last_object_access();
            if last.elapsed() <= idle_after {
                in_use += 1;
            } else if files.named > 0 || handle.has_download_scratch() {
                idle.push((last, id, handle));
            }
        }
        if let Some(target) = self.eviction_target(total)
            && total > target
        {
            self.remove_unopened(&sizes, target, &mut report);
            in_use += self.evict_open(idle, &sizes, target, &mut report);
            if report.remaining_bytes > target {
                tracing::warn!(
                    bytes = report.remaining_bytes,
                    target,
                    in_use,
                    unnamed_pack_bytes = report.unnamed_pack_bytes,
                    "cache stays above its limit after the cleanup"
                );
            }
        }
        #[expect(clippy::cast_precision_loss, reason = "a gauge is approximate")]
        {
            metrics::gauge!("walgit_cache_bytes").set(report.remaining_bytes as f64);
            metrics::gauge!("walgit_cache_unnamed_pack_bytes")
                .set(report.unnamed_pack_bytes as f64);
        }
        metrics::counter!("walgit_cache_evicted_total").increment(report.evicted as u64);
        Ok(report)
    }

    /// Bytes that the repository directories may keep. `None` when the disk has
    /// room (D25: disk mode evicts only above `disk_high_watermark`, then down to
    /// the watermark - 10 %; budget mode evicts past `cache.max_bytes`).
    #[expect(
        clippy::cast_precision_loss,
        reason = "a disk watermark is an approximate fraction"
    )]
    fn eviction_target(&self, cache_bytes: u64) -> Option<u64> {
        if !self.cfg.cache_is_disk() {
            return Some(self.cfg.cache.max_bytes.as_u64());
        }
        let watermark = self.cfg.cache.disk_high_watermark;
        let (used, total) = disk_usage(&self.cfg.cache.dir)?;
        if total == 0 || watermark <= 0.0 {
            return None;
        }
        let fraction = used as f64 / total as f64;
        metrics::gauge!("walgit_cache_disk_used_fraction").set(fraction);
        if fraction <= watermark {
            return None;
        }
        let over = bytes_above_low_watermark(used, total, watermark);
        tracing::warn!(
            used,
            total,
            over,
            "cache disk above high watermark: evicting idle repositories"
        );
        Some(cache_bytes.saturating_sub(over))
    }

    /// Size of each repository directory below the cache root, also of those that
    /// no request opened since the start.
    fn cached_repositories(&self) -> std::io::Result<HashMap<RepoId, u64>> {
        let mut sizes = HashMap::new();
        for owner in std::fs::read_dir(&self.cache_root)? {
            let owner = owner?;
            let owner_name = owner.file_name();
            // The server keeps its own files below names that start with a dot.
            let Some(owner_name) = owner_name.to_str().filter(|n| !n.starts_with('.')) else {
                continue;
            };
            let Ok(entries) = std::fs::read_dir(owner.path()) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(id) = name
                    .to_str()
                    .and_then(|n| n.strip_suffix(".git"))
                    .and_then(|n| RepoId::new(owner_name, n).ok())
                else {
                    continue;
                };
                let path = entry.path();
                if crate::state::state_path(&path).exists() {
                    sizes.insert(id, dir_size(&path));
                }
            }
        }
        Ok(sizes)
    }

    /// Remove directories without a handle, the oldest first. The packs of such a
    /// directory are of no use to a request before an `open`, which makes it again.
    fn remove_unopened(&self, sizes: &HashMap<RepoId, u64>, target: u64, report: &mut EvictReport) {
        let idle_after = self.cfg.cache.evict_idle_after;
        if self.started.elapsed() <= idle_after {
            return;
        }
        let mut old: Vec<_> = sizes
            .iter()
            .filter(|(id, _)| !self.repos.contains_key(*id))
            .filter_map(|(id, bytes)| {
                let changed = unchanged_since(&id.local_dir(&self.cache_root), idle_after)?;
                Some((changed, id, *bytes))
            })
            .collect();
        old.sort_by_key(|(changed, _, _)| *changed);
        for (_, id, bytes) in old {
            if report.remaining_bytes <= target {
                break;
            }
            match self.remove_unopened_directory(id) {
                Ok(Some(undeleted)) => {
                    report.removed_directories += 1;
                    report.remaining_bytes =
                        report.remaining_bytes.saturating_sub(bytes) + undeleted;
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(repo = %id, %error, "cache cleanup did not remove an unused directory");
                }
            }
        }
    }

    /// Returns the bytes that a failed delete left, or `None` if a request opened
    /// the repository or opens it now.
    fn remove_unopened_directory(&self, id: &RepoId) -> std::io::Result<Option<u64>> {
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let Ok(guard) = gate.try_lock() else {
            return Ok(None);
        };
        if self.repos.contains_key(id) {
            return Ok(None);
        }
        #[cfg(test)]
        crate::handle::run_test_hook(&self.before_directory_rename);
        // The rename is short, so an `open` does not wait for the delete.
        let evicted = evicted_path(&self.cache_root);
        std::fs::create_dir_all(evicted_dir(&self.cache_root))?;
        std::fs::rename(id.local_dir(&self.cache_root), &evicted)?;
        drop(guard);
        Ok(Some(delete_evicted_directory(&evicted)))
    }

    /// Remove the packs of idle repositories, the oldest object access first.
    /// Returns how many of them a request uses after all.
    fn evict_open(
        &self,
        mut idle: Vec<(Instant, RepoId, Arc<RepoHandle>)>,
        sizes: &HashMap<RepoId, u64>,
        target: u64,
        report: &mut EvictReport,
    ) -> usize {
        #[cfg(test)]
        crate::handle::run_test_hook(&self.after_idle_list);
        idle.sort_by_key(|(last, _, _)| *last);
        let mut in_use = 0;
        for (_, id, handle) in idle {
            if report.remaining_bytes <= target {
                break;
            }
            let gate = self.opening.entry(id.clone()).or_default().clone();
            let Ok(guard) = gate.try_lock() else {
                in_use += 1;
                continue;
            };
            // After a `delete` and a `create`, the directory belongs to a new handle.
            let current = self
                .repos
                .get(&id)
                .is_some_and(|h| Arc::ptr_eq(h.value(), &handle));
            if !current {
                continue;
            }
            match handle.evict_packs(self.cfg.cache.evict_idle_after) {
                Ok(Eviction::InUse) => {
                    in_use += 1;
                    continue;
                }
                Ok(Eviction::Removed) => report.evicted += 1,
                Ok(Eviction::Nothing) => {}
                Err(error) => {
                    tracing::warn!(repo = %id, %error, "cache cleanup did not remove the packs");
                }
            }
            drop(guard);
            let before = sizes.get(&id).copied().unwrap_or(0);
            let after = dir_size(handle.local.path());
            report.remaining_bytes = report.remaining_bytes.saturating_sub(before) + after;
        }
        in_use
    }
}

/// The part of [`Registry::delete`] that must run to its end. `gate` stays closed until the
/// local directory is gone: a `create` of the same name would otherwise lose its new directory.
async fn delete_repository(
    store: Prefixed,
    local_dir: std::path::PathBuf,
    gate: tokio::sync::OwnedMutexGuard<()>,
) -> Result<(), WalError> {
    // Manifest first: it is the linearization point, so the repo disappears
    // atomically for readers; remaining objects are unreferenced garbage.
    if let Err(error) = store.delete(keys::MANIFEST, None).await {
        // Without an answer the manifest can be gone. A second delete would then find no
        // repository, so only this one can remove the other objects.
        let unknown = error.is_retryable();
        if !unknown
            || get_message::<Manifest>(&store, keys::MANIFEST)
                .await?
                .is_some()
        {
            return Err(error.into());
        }
    }
    delete_objects(&store).await?;
    // A shutdown can drop this future, but not the removal: the guard moves into it.
    tokio::task::spawn_blocking(move || {
        let _gate = gate;
        match std::fs::remove_dir_all(&local_dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(WalError::Io(e)),
            _ => Ok(()),
        }
    })
    .await
    .map_err(task_failed)?
}

/// Repeats after failures in a row while the objects of a deleted repository go.
const SWEEP_REPEATS: u32 = 2;

/// Delete every object of a repository whose manifest is gone. Nothing finds the objects that
/// stay, so a lost answer must not end this. A new listing comes before each repeat: a delete
/// that landed is not sent again, because it could remove an object of a new repository.
async fn delete_objects(store: &Prefixed) -> Result<(), StoreError> {
    let mut after: Option<String> = None;
    let mut failures = 0;
    loop {
        let mut objects = store.list("", after.as_deref());
        let mut found = false;
        let mut failed = None;
        while let Some(object) = objects.next().await {
            let deleted = match object {
                Ok(meta) => store.delete(&meta.key, None).await.map(|()| meta.key),
                Err(error) => Err(error),
            };
            match deleted {
                Ok(key) => {
                    after = Some(key);
                    found = true;
                    failures = 0;
                }
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        match failed {
            Some(error) if !error.is_retryable() || failures == SWEEP_REPEATS => return Err(error),
            Some(error) => {
                tracing::warn!(%error, "repeating the delete of a repository's objects");
                let (base, max) = (Duration::from_secs(1), Duration::from_secs(20));
                tokio::time::sleep(walgit_store::util::backoff(failures, base, max)).await;
                failures += 1;
            }
            None if found => {}
            None => return Ok(()),
        }
    }
}

/// Bytes to free on a filesystem above its high watermark, down to 10 % of its size
/// below the watermark. Other data on the filesystem counts against us.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "Disk watermarks are approximate nonnegative fractions, with truncation to whole bytes"
)]
fn bytes_above_low_watermark(used: u64, total: u64, watermark: f64) -> u64 {
    let low = ((watermark - 0.10).max(0.0) * total as f64) as u64;
    used.saturating_sub(low)
}

/// A new name below [`evicted_dir`]. A delete that failed can have left an older one.
fn evicted_path(cache_root: &std::path::Path) -> std::path::PathBuf {
    evicted_dir(cache_root).join(format!("{EVICTED_PREFIX}{}", uuid::Uuid::new_v4()))
}

/// Delete what an earlier pass left below [`evicted_dir`]. Returns the bytes that stay.
fn delete_evicted_directories(cache_root: &std::path::Path) -> u64 {
    // The first removal of a directory makes the parent.
    let Ok(entries) = std::fs::read_dir(evicted_dir(cache_root)) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            name.as_encoded_bytes()
                .starts_with(EVICTED_PREFIX.as_bytes())
        })
        .map(|entry| delete_evicted_directory(&entry.path()))
        .sum()
}

/// Returns the bytes that stay, which is 0 after a complete delete.
fn delete_evicted_directory(dir: &std::path::Path) -> u64 {
    let Err(error) = std::fs::remove_dir_all(dir) else {
        return 0;
    };
    let bytes = dir_size(dir);
    tracing::warn!(dir = %dir.display(), bytes, %error, "an evicted directory stays; the next pass tries again");
    bytes
}

/// Last change of a repository directory, or `None` if it is not older than
/// `idle_after`. A CLI import into the same cache has no handle in this process,
/// and only these times show that its directory is new.
fn unchanged_since(
    dir: &std::path::Path,
    idle_after: std::time::Duration,
) -> Option<std::time::SystemTime> {
    let modified = |path: std::path::PathBuf| std::fs::metadata(path).ok()?.modified().ok();
    let changed = modified(crate::state::state_path(dir))?.max(modified(dir.join("objects/pack"))?);
    // A time in the future gives an error, so the directory stays.
    (changed.elapsed().ok()? > idle_after).then_some(changed)
}

fn parse_object_format(s: &str) -> ObjectFormat {
    match s {
        "sha256" => ObjectFormat::Sha256,
        _ => ObjectFormat::Sha1,
    }
}

/// Bytes a repo directory occupies: symlinks (mount-linked base packs) count
/// as their link size, hard links (the pack index shared between the Serve
/// level and the remote reader) once.
fn dir_size(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    fn walk(p: &std::path::Path, seen: &mut std::collections::HashSet<(u64, u64)>) -> u64 {
        let mut total = 0;
        if let Ok(entries) = std::fs::read_dir(p) {
            for entry in entries.flatten() {
                let path = entry.path();
                // `DirEntry::metadata` does not follow symlinks: a linked base
                // pack is a few bytes here, as it should be.
                let Ok(meta) = entry.metadata() else { continue };
                if meta.is_dir() {
                    total += walk(&path, seen);
                } else if meta.nlink() <= 1 || seen.insert((meta.dev(), meta.ino())) {
                    total += meta.len();
                }
            }
        }
        total
    }
    walk(path, &mut std::collections::HashSet::new())
}

/// (used, total) bytes of the filesystem holding `path` (statvfs).
// statvfs's block fields are u32 on macOS and u64 on Linux, so `as u64` is the one spelling
// that is lossless on both; `From` would be a useless conversion on Linux.
#[allow(clippy::cast_lossless)]
fn disk_usage(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c = CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statvfs is a C integer struct; all-zero is a valid initialized value.
    #[allow(unsafe_code)]
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: c is NUL-terminated and live; st is aligned writable storage for statvfs.
    #[allow(unsafe_code)]
    let result = unsafe { libc::statvfs(c.as_ptr(), &raw mut st) };
    if result != 0 {
        return None;
    }
    let total = st.f_blocks as u64 * st.f_frsize as u64;
    let avail = st.f_bavail as u64 * st.f_frsize as u64;
    Some((total.saturating_sub(avail), total))
}
