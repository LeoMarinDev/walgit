//! The end of the bytes of a retired pack: first in the store, then in each cache.
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use futures::TryStreamExt;
use walgit_git::AbsentSet;
use walgit_git::stop::task_failed;
use walgit_proto::keys;
use walgit_proto::v1::{Manifest, PackRef};
use walgit_store::ObjectStore;

use crate::content_delete::end_unnamed_packs;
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

/// The loose files that one write lock deletes at most.
const LOOSE_FILES_PER_LOCK: usize = 1000;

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
        self.end_new_uploads(&manifest, now).await?;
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

    /// The packs of the store that need an end time, because they have a blob of `absent` or
    /// no usable index: retired packs without an end time, and packs that `manifest` does not
    /// name. An upload in progress can be one of them; its publish removes the end time.
    pub async fn packs_to_expire(
        &self,
        manifest: &Manifest,
        absent: &AbsentSet,
    ) -> Result<BTreeSet<String>, WalError> {
        let mut packs = self.unnamed_packs(manifest).await?;
        let retired = manifest.retired_packs.iter();
        let retired = retired.filter(|p| !p.deleted && p.delete_after.is_none());
        packs.extend(retired.map(|p| p.checksum.clone()));
        packs.retain(|checksum| !manifest.has_live_pack(checksum));
        self.with_absent_blob(packs, absent).await
    }

    async fn unnamed_packs(&self, manifest: &Manifest) -> Result<BTreeSet<String>, WalError> {
        let live = manifest.packs.iter().map(|p| p.checksum.as_str());
        let retired = manifest.retired_packs.iter().map(|p| p.checksum.as_str());
        let named: HashSet<&str> = live.chain(retired).collect();
        let mut unnamed = BTreeSet::new();
        let mut objects = self.store.list(keys::WAL_DIR, None);
        while let Some(object) = objects.try_next().await? {
            let name = object.key.strip_prefix(keys::WAL_DIR);
            let name = name.and_then(|name| name.split_once('.'));
            if let Some((checksum, _)) = name
                && !named.contains(checksum)
                && gix_hash::ObjectId::from_hex(checksum.as_bytes()).is_ok()
            {
                unnamed.insert(checksum.to_owned());
            }
        }
        Ok(unnamed)
    }

    async fn with_absent_blob(
        &self,
        packs: BTreeSet<String>,
        absent: &AbsentSet,
    ) -> Result<BTreeSet<String>, WalError> {
        let mut found = BTreeSet::new();
        for checksum in packs {
            // Only an absent object proves an absent index. Each other error ends the work.
            let key = keys::idx_key(&checksum);
            let Some(meta) = self.store.head(&key).await? else {
                found.insert(checksum);
                continue;
            };
            let dir = tokio::task::spawn_blocking(tempfile::tempdir);
            let dir = dir.await.map_err(task_failed)??;
            let path = dir.path().join("pack.idx");
            crate::sync::download_object(&self.store, &key, &path, Some(meta.size), None).await?;
            let (hash, ids) = (self.local.object_format().kind(), absent.clone());
            let pack = PackRef {
                checksum: checksum.clone(),
                ..Default::default()
            };
            let has = tokio::task::spawn_blocking(move || {
                let _dir = dir;
                walgit_git::object_links::verified_index(&path, &pack, hash)
                    .map_or(true, |index| index.iter().any(|e| ids.contains(&e.oid)))
            });
            if has.await.map_err(task_failed)? {
                found.insert(checksum);
            }
        }
        Ok(found)
    }

    /// A stopped unit can upload a pack with an absent content after the last delete. It gets
    /// its own complete period.
    async fn end_new_uploads(&self, manifest: &Manifest, now: SystemTime) -> Result<(), WalError> {
        let Some(record) = self.load_absent(manifest).await? else {
            return Ok(());
        };
        let packs = self.unnamed_packs(manifest).await?;
        let packs = self.with_absent_blob(packs, &record.blobs).await?;
        if packs.is_empty() {
            return Ok(());
        }
        let end = now + self.cfg.maintenance.deleted_contents_retention;
        let end = walgit_proto::time::from_system(end);
        self.change_manifest(|manifest| end_unnamed_packs(manifest, &packs, end))
            .await?;
        Ok(())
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

    /// Delete the loose files of `ids`. A read from the store can have written them.
    /// Returns false if a reader is active. Blocks.
    fn remove_loose_files(&self, ids: &[gix_hash::ObjectId]) -> Result<bool, WalError> {
        for ids in ids.chunks(LOOSE_FILES_PER_LOCK) {
            // Only tried, as in `remove_ended_files`.
            let Ok(_write) = self.rw.try_write() else {
                return Ok(false);
            };
            for id in ids {
                match std::fs::remove_file(loose_path(self.local.path(), id)) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
            }
        }
        Ok(true)
    }
}

fn loose_path(repo: &Path, id: &gix_hash::ObjectId) -> PathBuf {
    let hex = id.to_string();
    let (dir, file) = hex.split_at(2);
    repo.join("objects").join(dir).join(file)
}

/// The loose objects of the repository at `repo`. Blocks.
fn loose_objects(repo: &Path) -> std::io::Result<Vec<gix_hash::ObjectId>> {
    let mut found = Vec::new();
    for prefix in 0..=u8::MAX {
        let prefix = format!("{prefix:02x}");
        let files = match std::fs::read_dir(repo.join("objects").join(&prefix)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            files => files?,
        };
        for file in files {
            let name = file?.file_name();
            let hex = format!("{prefix}{}", name.to_string_lossy());
            // Also a temporary file can be here.
            found.extend(gix_hash::ObjectId::from_hex(hex.as_bytes()));
        }
    }
    Ok(found)
}

impl Registry {
    /// Remove the ended packs of each cached repository from the disk and from the memory,
    /// and the loose objects that the record of absent blobs names, also if no request uses the repository. Returns the number of repositories whose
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
        let mut loose = Vec::new();
        if manifest.absent_blobs.is_some() {
            let listed = tokio::task::spawn_blocking(move || loose_objects(&dir));
            loose = listed.await.map_err(task_failed)??;
        }
        if files.is_empty() && loose.is_empty() {
            return Ok(true);
        }
        let handle = self.open(id).await?;
        // The applied manifest can still name such a pack as live.
        drop(handle.sync_level(SyncLevel::Refs).await?);
        let record = handle.load_absent(&handle.manifest()).await?;
        loose.retain(|id| record.as_ref().is_some_and(|r| r.blobs.contains(id)));
        tokio::task::spawn_blocking(move || {
            let packs = files.is_empty() || handle.remove_ended_files(&files)?;
            Ok(handle.remove_loose_files(&loose)? && packs)
        })
        .await
        .map_err(task_failed)?
    }
}
