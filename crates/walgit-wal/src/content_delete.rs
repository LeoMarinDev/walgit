//! The delete of marked blobs in the seal of a replacement. One manifest CAS retires the
//! packs, writes the IDs into the absent-blob record and removes the marks.
use std::collections::BTreeSet;
use std::sync::Arc;

use prost_types::Timestamp;
use walgit_config::ContentsConfig;
use walgit_git::AbsentSet;
use walgit_proto::v1::{ContentRange, Manifest, RefSnapshot, RetiredPack};

use crate::absent::{AbsentRecord, EncodedRecord, blocking};
use crate::snapshots::put_snapshot;
use crate::unused::{EncodedMarks, MarkedSet};
use crate::{RepoHandle, WalError};

/// All that decides which contents the refs need.
#[derive(Clone, Debug)]
pub struct NeedsView {
    refs: Arc<RefSnapshot>,
    ranges: Vec<ContentRange>,
    paths: Vec<String>,
    rule: Arc<ContentsConfig>,
}

impl NeedsView {
    /// `refs` are the refs of `manifest`.
    pub async fn of(
        handle: &RepoHandle,
        manifest: &Manifest,
        refs: &Arc<RefSnapshot>,
    ) -> Result<Self, WalError> {
        let record = handle.load_absent(manifest).await?;
        let (ranges, paths) =
            record.map_or_else(Default::default, |r| (r.ranges.clone(), r.paths.clone()));
        Ok(Self {
            refs: Arc::clone(refs),
            ranges,
            paths,
            rule: handle.contents_for(manifest)?,
        })
    }

    /// The sequence of the snapshot has no effect on the needs.
    fn agrees(&self, other: &Self) -> bool {
        self.refs.refs == other.refs.refs
            && self.ranges == other.ranges
            && self.paths == other.paths
            && self.rule == other.rule
    }
}

/// The contents that a replacement loses, and what follows from it.
#[derive(Clone, Debug)]
pub struct ContentDelete {
    /// Exactly the blobs that the inputs have and the outputs do not have, each with the
    /// time of its mark in the captured view.
    pub deleted: Arc<MarkedSet>,
    /// The state for which the caller proved that no ref needs a blob of `deleted`.
    pub tested: Arc<NeedsView>,
    /// Older packs that also have an absent content: retired ones, and packs in the store
    /// that no manifest entry names.
    pub expire: BTreeSet<String>,
    /// The bytes of the retired packs leave the store after this time.
    pub delete_after: Timestamp,
}

/// The record and the marks after the delete, already in the store.
pub(crate) struct DeletedFiles {
    record: EncodedRecord,
    marks: Option<EncodedMarks>,
}

impl ContentDelete {
    pub(crate) fn ids(&self) -> AbsentSet {
        AbsentSet::from_unsorted(self.deleted.ids().collect())
    }

    /// Tests the marks and the needs against the manifest of this attempt, and uploads the
    /// new files. The caller has no log slot yet, so an error leaves only unnamed objects.
    pub(crate) async fn prepare(
        &self,
        handle: &RepoHandle,
        current: &Manifest,
        refs: &Arc<RefSnapshot>,
    ) -> Result<DeletedFiles, WalError> {
        let marks = handle.load_unused(current).await?.unwrap_or_default();
        let marked = |id| marks.unused_at(&id) == self.deleted.unused_at(&id);
        if self.deleted.is_empty() || !self.deleted.ids().all(marked) {
            return Err(WalError::StateChanged);
        }
        let now = NeedsView::of(handle, current, refs).await?;
        if !self.tested.agrees(&now) {
            return Err(WalError::StateChanged);
        }
        let record = handle.load_absent(current).await?;
        let (format, deleted) = (current.object_format.clone(), self.ids());
        let encoded = blocking(move || {
            let record = record.map_or_else(
                || AbsentRecord {
                    object_format: format.clone(),
                    blobs: Arc::default(),
                    refused: Arc::default(),
                    ranges: Vec::new(),
                    paths: Vec::new(),
                },
                Arc::unwrap_or_clone,
            );
            let mut blobs = record.blobs.as_slice().to_vec();
            blobs.extend_from_slice(deleted.as_slice());
            let record = record
                .with_blobs(AbsentSet::from_unsorted(blobs))
                .encode()?;
            let kept = marks.without(&deleted);
            let marks = if kept.is_empty() {
                None
            } else {
                Some(Arc::new(kept).encode(&format)?)
            };
            Ok::<_, WalError>(DeletedFiles { record, marks })
        });
        let files = encoded.await??;
        put_snapshot(&handle.store, &files.record.key, files.record.bytes.clone()).await?;
        if let Some(marks) = &files.marks {
            put_snapshot(&handle.store, &marks.key, marks.bytes.clone()).await?;
        }
        Ok(files)
    }

    /// The end time of each pack that has a deleted blob. A present end time stays.
    /// `holders` are the live packs with such a blob.
    pub(crate) fn expire(&self, updated: &mut Manifest, holders: &BTreeSet<String>) {
        for pack in &mut updated.retired_packs {
            let has = holders.contains(&pack.checksum) || self.expire.contains(&pack.checksum);
            if has && pack.delete_after.is_none() {
                pack.delete_after = Some(self.delete_after);
            }
        }
        end_unnamed_packs(updated, &self.expire, self.delete_after);
    }
}

/// An entry for each pack of `packs` that the manifest does not name. No reader had a route
/// to it, so its `retired_seq` is 0. Returns whether the manifest changed.
pub(crate) fn end_unnamed_packs(
    manifest: &mut Manifest,
    packs: &BTreeSet<String>,
    delete_after: Timestamp,
) -> bool {
    let before = manifest.retired_packs.len();
    for checksum in packs {
        let retired = |m: &Manifest| m.retired_packs.iter().any(|p| p.checksum == *checksum);
        if !manifest.has_live_pack(checksum) && !retired(manifest) {
            manifest.retired_packs.push(RetiredPack {
                checksum: checksum.clone(),
                retired_at: Some(walgit_proto::time::now()),
                delete_after: Some(delete_after),
                ..Default::default()
            });
        }
    }
    manifest.retired_packs.len() > before
}

impl RepoHandle {
    /// Remove the marks of `ids` from the marks that `captured` names. A removed mark is
    /// always safe. Returns false if the marks changed since then.
    pub async fn drop_marks(&self, captured: &Manifest, ids: &AbsentSet) -> Result<bool, WalError> {
        let Some(old) = captured.unused_blobs.as_ref() else {
            return Ok(false);
        };
        let marks = self.load_unused(captured).await?.unwrap_or_default();
        let kept = marks.without(ids);
        if kept.len() == marks.len() {
            return Ok(false);
        }
        let format = captured.object_format.clone();
        let encoded = if kept.is_empty() {
            None
        } else {
            Some(blocking(move || Arc::new(kept).encode(&format)).await??)
        };
        if let Some(marks) = &encoded {
            put_snapshot(&self.store, &marks.key, marks.bytes.clone()).await?;
        }
        self.change_manifest(|manifest| {
            let current = manifest.unused_blobs.take();
            if current.as_ref().is_none_or(|marks| marks.key != old.key) {
                manifest.unused_blobs = current;
                return false;
            }
            manifest.unused_blobs = encoded.as_ref().map(|m| m.descriptor(current.as_ref()));
            true
        })
        .await
    }
}

impl DeletedFiles {
    /// Call it after the new `revision` is set: only a delete raises `deleted_revision`.
    pub(crate) fn name_in(&self, updated: &mut Manifest, seq: u64) {
        let mut record = self.record.descriptor(seq, updated.absent_blobs.as_ref());
        record.deleted_revision = updated.revision;
        updated.absent_blobs = Some(record);
        // The first record of a repository without a storage ID also changes its format.
        if updated.format_version == walgit_proto::WAL_FORMAT_VERSION {
            updated.format_version = walgit_proto::WAL_FORMAT_VERSION_ABSENT;
        }
        let old = updated.unused_blobs.take();
        updated.unused_blobs = self.marks.as_ref().map(|m| m.descriptor(old.as_ref()));
    }

    pub(crate) fn published(&self, handle: &RepoHandle, seq: u64) {
        self.record.log_published(handle, seq);
        handle.remember_absent(&self.record);
    }
}
