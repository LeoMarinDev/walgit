//! The end of the bytes of a retired pack: first in the store, then in each cache.
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use futures::TryStreamExt;
use walgit_git::stop::task_failed;
use walgit_proto::keys;
use walgit_proto::v1::Manifest;
use walgit_store::ObjectStore;

use crate::publish::delete_pack_objects;
use crate::store_proto::get_message;
use crate::sync::SyncLevel;
use crate::{Registry, RepoHandle, WalError};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ExpiryReport {
    /// Packs whose objects are not in the store any more.
    pub purged: usize,
    /// Packs that still have an object after the delete. The next pass tries again.
    pub remaining: usize,
}

/// A retired pack whose bytes no reader can use any more.
fn ended_packs(manifest: &Manifest, now: SystemTime) -> impl Iterator<Item = &str> {
    manifest
        .retired_packs
        .iter()
        .filter(move |p| p.deleted || p.is_expired(now))
        .map(|p| p.checksum.as_str())
        .filter(|checksum| !manifest.has_live_pack(checksum))
}

impl RepoHandle {
    /// Delete the objects of each retired pack whose end time is reached. The manifest has
    /// each step, so another host can continue after a stop.
    ///
    /// The store has no conditional delete. So the tombstone comes first, with the CAS that
    /// each publish also uses: after it, no publish makes the pack live.
    pub async fn expire_packs(&self) -> Result<ExpiryReport, WalError> {
        let now = SystemTime::now();
        self.change_manifest(|manifest| {
            let due: BTreeSet<String> = manifest
                .expired_packs(now)
                .filter(|p| !p.deleted)
                .map(|p| p.checksum.clone())
                .collect();
            for checksum in &due {
                if manifest.has_live_pack(checksum) {
                    manifest.revive_pack(checksum);
                }
            }
            for pack in &mut manifest.retired_packs {
                pack.deleted |= due.contains(&pack.checksum);
            }
            !due.is_empty()
        })
        .await?;

        let manifest = self.manifest();
        self.delete_late_uploads(&manifest).await?;
        let mut report = ExpiryReport::default();
        let mut gone = BTreeSet::new();
        for pack in manifest
            .retired_packs
            .iter()
            .filter(|p| p.deleted && !p.purged)
        {
            delete_pack_objects(&self.store, &pack.checksum).await?;
            if self.has_pack_object(&pack.checksum).await? {
                report.remaining += 1;
            } else {
                gone.insert(pack.checksum.clone());
            }
        }
        report.purged = gone.len();
        self.change_manifest(|manifest| {
            let mut changed = false;
            for pack in &mut manifest.retired_packs {
                if pack.deleted && !pack.purged && gone.contains(&pack.checksum) {
                    pack.purged = true;
                    changed = true;
                }
            }
            changed
        })
        .await?;
        Ok(report)
    }

    async fn has_pack_object(&self, checksum: &str) -> Result<bool, WalError> {
        for key in keys::pack_object_keys(checksum) {
            if self.store.head(&key).await?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A publisher can upload a pack before it reads the tombstone, also after the delete.
    async fn delete_late_uploads(&self, manifest: &Manifest) -> Result<(), WalError> {
        let purged: HashSet<String> = manifest
            .retired_packs
            .iter()
            .filter(|p| p.deleted && p.purged)
            .flat_map(|p| keys::pack_object_keys(&p.checksum))
            .collect();
        if purged.is_empty() {
            return Ok(());
        }
        let mut objects = self.store.list(keys::WAL_DIR, None);
        while let Some(object) = objects.try_next().await? {
            if purged.contains(&object.key) {
                self.store.delete(&object.key, None).await?;
            }
        }
        Ok(())
    }

    /// Remove the local files of `packs` that the applied manifest does not name as live.
    /// Returns false if a reader or a sync is active. Blocks.
    fn remove_ended_files(&self, packs: &[gix_hash::ObjectId]) -> Result<bool, WalError> {
        // Each lock is only tried: a waiting writer would block every new reader.
        let Ok(_sync) = self.sync_mutex.try_lock() else {
            return Ok(false);
        };
        let Ok(_packs) = self.pack_mutex.try_lock() else {
            return Ok(false);
        };
        let Ok(_write) = self.rw.try_write() else {
            return Ok(false);
        };
        let manifest = self.manifest();
        let ended: Vec<_> = packs
            .iter()
            .filter(|id| !manifest.has_live_pack(&id.to_string()))
            .copied()
            .collect();
        let removed = self.local.remove_packs(&ended);
        // Also after an error: the old memory maps keep the disk space.
        let refreshed = self.local.refresh();
        removed.and(refreshed)?;
        Ok(true)
    }
}

impl Registry {
    /// Remove the ended packs of each cached repository from the disk and from the memory,
    /// also if no request uses the repository. Returns the number of repositories whose
    /// files stay until the next pass.
    pub async fn remove_ended_packs(self: &Arc<Self>) -> Result<usize, WalError> {
        let registry = Arc::clone(self);
        let cached = tokio::task::spawn_blocking(move || registry.cached_repositories())
            .await
            .map_err(task_failed)??;
        let mut blocks = HashSet::new();
        let mut waiting = 0;
        for (id, storage_id) in cached.into_keys() {
            match self.remove_ended_of(&id, &storage_id, &mut blocks).await {
                Ok(true) | Err(WalError::NotFound | WalError::Replaced) => {}
                Ok(false) => waiting += 1,
                Err(error) => {
                    waiting += 1;
                    tracing::warn!(repo = %id, %error, "ended packs stay in the cache; the next pass tries again");
                }
            }
        }
        self.blocks().remove_objects(&blocks).await;
        metrics::gauge!("walgit_cache_ended_packs_waiting")
            .set(f64::from(u32::try_from(waiting).unwrap_or(u32::MAX)));
        Ok(waiting)
    }

    async fn remove_ended_of(
        self: &Arc<Self>,
        id: &walgit_git::RepoId,
        storage_id: &str,
        blocks: &mut HashSet<String>,
    ) -> Result<bool, WalError> {
        // Not `open`: a handle keeps the directory from the cache cleanup.
        let store = self.repo_store(id);
        let Some((_, manifest)) = get_message::<Manifest>(&store, keys::MANIFEST).await? else {
            return Ok(true);
        };
        if manifest.storage_id != storage_id {
            return Ok(true);
        }
        let store = store.with_storage(storage_id);
        let dir = self.cached_dir(&(id.clone(), storage_id.to_owned()));
        let mut files = Vec::new();
        for checksum in ended_packs(&manifest, SystemTime::now()) {
            blocks.insert(format!("{}{}", store.prefix(), keys::pack_key(checksum)));
            let pack = dir.join(format!("objects/pack/pack-{checksum}.pack"));
            let present = |ext: &&str| pack.with_extension(ext).exists();
            if walgit_git::PACK_FILE_EXTENSIONS.iter().any(present) {
                let id = gix_hash::ObjectId::from_hex(checksum.as_bytes())
                    .map_err(|e| WalError::Corrupt(format!("invalid pack checksum: {e}")))?;
                files.push(id);
            }
        }
        if files.is_empty() {
            return Ok(true);
        }
        let handle = self.open(id).await?;
        // The applied manifest can still name such a pack as live.
        drop(handle.sync_level(SyncLevel::Refs).await?);
        tokio::task::spawn_blocking(move || handle.remove_ended_files(&files))
            .await
            .map_err(task_failed)?
    }
}
