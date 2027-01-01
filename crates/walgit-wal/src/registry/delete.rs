//! Delete of a repository, removal of its objects, and the end of a handle.
//!
//! A delete never removes `manifest.pb`. It replaces it with a deleted entry that lists
//! the storage IDs to remove. A listed ID never becomes live again, so the removal
//! cannot reach an object of a live repository, also not with a late request.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use prost::Message;
use tracing::Instrument;
use walgit_git::RepoId;
use walgit_git::stop::task_failed;
use walgit_proto::v1::Manifest;
use walgit_proto::{WAL_FORMAT_VERSION_STORAGE, keys};
use walgit_store::{ObjectStore, Prefixed, PutBody, PutMode, StoreError};

use super::{Registry, delete_evicted_directory, evicted_dir, evicted_path};
use crate::error::WalError;
use crate::handle::RepoHandle;
use crate::store_proto::get_message;

/// The pause between two checks for the last reader of a deleted repository.
const LAST_READER_PAUSE: Duration = Duration::from_millis(100);

impl Registry {
    /// Delete a repository without a check of its storage ID. See [`Self::delete_if`].
    pub async fn delete(self: &Arc<Self>, id: &RepoId) -> Result<(), WalError> {
        self.delete_if(id, None).await
    }

    /// Delete a repository: its name, its objects and the local copy. With `expected`, only
    /// the repository with this storage ID (empty: one without a folder); another live one
    /// gives [`WalError::StorageMismatch`]. `NotFound` if there is nothing to delete.
    ///
    /// The deleted entry is the commit point. A repeated call after a stop continues the
    /// removal. The work runs to its end also when the caller drops this future.
    pub async fn delete_if(
        self: &Arc<Self>,
        id: &RepoId,
        expected: Option<&str>,
    ) -> Result<(), WalError> {
        let (registry, repo) = (Arc::clone(self), id.clone());
        let expected = expected.map(str::to_owned);
        let work = async move {
            let deleted = registry.delete_and_remove(&repo, expected.as_deref()).await;
            if let Err(error) = &deleted
                && !matches!(error, WalError::NotFound | WalError::StorageMismatch)
            {
                tracing::error!(%error, "the delete of a repository did not finish");
            }
            deleted
        };
        let span = tracing::info_span!("wal.delete_repo", repo = %id);
        tokio::spawn(work.instrument(span))
            .await
            .map_err(task_failed)?
    }

    async fn delete_and_remove(&self, id: &RepoId, expected: Option<&str>) -> Result<(), WalError> {
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let gate = gate.lock_owned().await;
        let store = Prefixed::new(self.store.clone(), id.store_prefix());
        if !mark_deleted(&store, expected, self.cfg.wal.cas_max_retries).await? {
            return Ok(());
        }
        let handle = self.repos.get(id).map(|h| h.value().clone());
        if let Some(handle) = handle {
            self.retire(&handle);
        }
        self.invalidate_listing();
        // An `open` gives `NotFound` during the removal, and does not wait for it.
        drop(gate);
        self.remove_old(id).await
    }

    /// Remove the objects that the deleted entry of `id` lists, and empty the list. The
    /// caller must not hold the gate `opening`. The removal continues in its task when the
    /// caller goes away.
    pub(super) async fn remove_old(&self, id: &RepoId) -> Result<(), WalError> {
        let lock = self.removals.entry(id.clone()).or_default().clone();
        let store = Prefixed::new(self.store.clone(), id.store_prefix());
        let attempts = self.cfg.wal.cas_max_retries;
        let work = async move {
            let _lock = lock.lock_owned().await;
            remove_deleted_objects(&store, attempts).await
        };
        let span = tracing::info_span!("wal.remove_old", repo = %id);
        tokio::spawn(work.instrument(span))
            .await
            .map_err(task_failed)?
    }

    /// The open handle of `id`. A handle whose repository is gone leaves the map.
    pub(super) fn current(&self, id: &RepoId) -> Option<Arc<RepoHandle>> {
        let handle = self.repos.get(id).map(|h| h.value().clone())?;
        if handle.is_gone() {
            self.retire(&handle);
            return None;
        }
        Some(handle)
    }

    /// Take a handle out of use. Its directory goes after the last reader, so a clone in
    /// progress keeps its files.
    pub(super) fn retire(&self, handle: &Arc<RepoHandle>) {
        let dir = handle.local.path().to_path_buf();
        {
            // One lock for both steps: the cleanup must find the directory in one of the two.
            let mut retired = self.retired.lock();
            let same = |_: &RepoId, h: &Arc<RepoHandle>| Arc::ptr_eq(h, handle);
            if self.repos.remove_if(&handle.id, same).is_none() {
                return;
            }
            retired.insert(dir.clone());
        }
        handle
            .gone
            .store(true, std::sync::atomic::Ordering::Release);
        let scratch = follow_scratch_dir(&self.cache_root, &handle.id, &handle.storage_id);
        let (retired, cache_root) = (self.retired.clone(), self.cache_root.clone());
        let readers = handle.rw.clone();
        tokio::spawn(async move {
            // A writer that waits blocks each new reader, also the second read lock of a task
            // that holds the first one. Neither of the two then ends.
            let last = loop {
                if let Ok(last) = readers.clone().try_write_owned() {
                    break last;
                }
                tokio::time::sleep(LAST_READER_PAUSE).await;
            };
            let removed = tokio::task::spawn_blocking(move || {
                let _last = last;
                for path in [&dir, &scratch] {
                    if let Err(error) = remove_directory(&cache_root, path) {
                        tracing::warn!(dir = %path.display(), %error, "the directory of a deleted repository stays");
                    }
                }
                retired.lock().remove(&dir);
            });
            _ = removed.await;
        });
    }
}

/// The persistent scratch of a follow over the serving copy of one storage ID.
pub fn follow_scratch_dir(
    cache_root: &std::path::Path,
    id: &RepoId,
    storage_id: &str,
) -> std::path::PathBuf {
    id.storage_dir(&cache_root.join("follow"), storage_id)
}

/// The rename comes first: a late writer in the directory cannot make the delete fail
/// halfway, and the next cleanup pass finds what stays.
fn remove_directory(cache_root: &std::path::Path, dir: &std::path::Path) -> std::io::Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    let evicted = evicted_path(cache_root);
    std::fs::create_dir_all(evicted_dir(cache_root))?;
    std::fs::rename(dir, &evicted)?;
    delete_evicted_directory(&evicted);
    Ok(())
}

/// A deleted entry with a correct format.
pub(super) fn is_deleted(manifest: &Manifest) -> Result<bool, WalError> {
    match crate::validate_manifest(manifest) {
        Ok(()) => Ok(false),
        Err(WalError::NotFound) => Ok(true),
        Err(e) => Err(e),
    }
}

/// The error says nothing about the present manifest: read it again.
async fn must_read_again(error: StoreError, attempt: u32) -> Result<(), WalError> {
    if error.is_precondition_failed() || error.is_conflict() {
        return Ok(());
    }
    if !error.is_retryable() {
        return Err(error.into());
    }
    let (base, max) = (Duration::from_millis(100), Duration::from_secs(2));
    tokio::time::sleep(walgit_store::util::backoff(attempt, base, max)).await;
    Ok(())
}

/// Replace the live manifest with a deleted entry. `false`: the repository of this request
/// is gone already, and the name can have a new one. The target is the storage ID of the
/// first read, so a repeat after a lost answer never deletes a newer repository.
async fn mark_deleted(
    store: &Prefixed,
    expected: Option<&str>,
    attempts: u32,
) -> Result<bool, WalError> {
    let Some((mut meta, mut manifest)) = get_message::<Manifest>(store, keys::MANIFEST).await?
    else {
        return Err(WalError::NotFound);
    };
    if is_deleted(&manifest)? {
        let listed = &manifest.removed_storage;
        let ours = expected.is_none_or(|e| listed.iter().any(|id| id == e));
        if listed.is_empty() || !ours {
            return Err(WalError::NotFound);
        }
        return Ok(true);
    }
    if expected.is_some_and(|e| e != manifest.storage_id) {
        return Err(WalError::StorageMismatch);
    }
    let target = manifest.storage_id.clone();
    for attempt in 0..attempts {
        let mut removed = manifest.removed_storage.clone();
        if !removed.contains(&target) {
            removed.push(target.clone());
        }
        let entry = Manifest {
            format_version: WAL_FORMAT_VERSION_STORAGE,
            repo: manifest.repo.clone(),
            object_format: manifest.object_format.clone(),
            revision: manifest.revision + 1,
            removed_storage: removed,
            deleted: uuid::Uuid::new_v4().to_string(),
            ..Default::default()
        };
        let mode = PutMode::Update(meta.version);
        let Err(error) = put_manifest(store, &entry, mode).await else {
            return Ok(true);
        };
        must_read_again(error, attempt).await?;
        let Some(read) = get_message::<Manifest>(store, keys::MANIFEST).await? else {
            return Ok(false);
        };
        (meta, manifest) = read;
        if is_deleted(&manifest)? {
            return Ok(!manifest.removed_storage.is_empty());
        }
        if manifest.storage_id != target {
            return Ok(false);
        }
    }
    Err(WalError::Retry { attempts })
}

pub(super) async fn put_manifest(
    store: &Prefixed,
    manifest: &Manifest,
    mode: PutMode,
) -> Result<walgit_store::ObjectMeta, StoreError> {
    let body = PutBody::Bytes(manifest.encode_to_vec().into());
    store.put(keys::MANIFEST, body, mode.into()).await
}

/// Remove the objects of each storage ID that the deleted entry lists, then empty the list.
/// Without a deleted entry, or with an empty list, there is no work. `store` is the store
/// of the name. Two servers can do this at the same time.
pub async fn remove_deleted_objects(store: &Prefixed, attempts: u32) -> Result<(), WalError> {
    for attempt in 0..attempts {
        let Some((meta, mut entry)) = get_message::<Manifest>(store, keys::MANIFEST).await? else {
            return Ok(());
        };
        if !is_deleted(&entry)? || entry.removed_storage.is_empty() {
            return Ok(());
        }
        for storage_id in &entry.removed_storage {
            delete_objects(&store.with_storage(storage_id), storage_id.is_empty()).await?;
        }
        entry.removed_storage.clear();
        entry.revision += 1;
        match put_manifest(store, &entry, PutMode::Update(meta.version)).await {
            Ok(_) => return Ok(()),
            Err(error) => must_read_again(error, attempt).await?,
        }
    }
    Err(WalError::Retry { attempts })
}

/// Repeats after failures in a row while the objects of a deleted repository go.
const SWEEP_REPEATS: u32 = 2;

/// Delete every object of one storage ID. `at_name`: the objects are directly below the
/// name, so the manifest and the folders of other storage IDs stay. A lost answer does not
/// end the work. A new listing comes before each repeat.
async fn delete_objects(store: &Prefixed, at_name: bool) -> Result<(), StoreError> {
    let mut after: Option<String> = None;
    let mut failures = 0;
    loop {
        let mut objects = store.list("", after.as_deref());
        let mut found = false;
        let mut failed = None;
        while let Some(object) = objects.next().await {
            let deleted = match object {
                Ok(meta)
                    if at_name
                        && (meta.key == keys::MANIFEST
                            || meta.key.starts_with(keys::STORAGE_DIR)) =>
                {
                    continue;
                }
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
