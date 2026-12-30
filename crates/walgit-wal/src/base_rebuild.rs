//! The stored request for a base rebuild. It is in the manifest, so each maintainer finds it.
//!
//! A request gets the manifest revision that commits it. A whole cut serves each request that its
//! capture includes, and its seal records this in the same CAS.

use crate::error::WalError;
use crate::handle::RepoHandle;
use crate::shorten::shorten;
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use walgit_proto::v1::{BaseRebuild, Manifest};
use walgit_proto::{keys, time};
use walgit_store::coord::get_message;
use walgit_store::{ObjectStore, PutBody, PutMode, StoreError};

/// A request ends after this number of attempts in sequence that gave no result and made no
/// progress. A rebuild that always kills its process would otherwise repeat without an end.
pub const MAX_LOST_ATTEMPTS: u32 = 3;

/// The limit of a stored error. Each push and each fetch reads the manifest, and one Git child
/// can write 64 KiB of errors.
const MAX_ERROR_BYTES: usize = 2048;

/// The result of one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseRequestState {
    Open,
    Served,
    Failed(String),
}

/// The record of the open request, if there is one.
pub fn open_base_request(manifest: &Manifest) -> Option<&BaseRebuild> {
    manifest
        .base_rebuild
        .as_ref()
        .filter(|r| r.requested > r.served.max(r.failed))
}

/// The state of the request that revision `request` committed. An older binary drops the record
/// when it writes the manifest, so an absent request ends its client too.
pub fn base_request_state(manifest: &Manifest, request: u64) -> BaseRequestState {
    match &manifest.base_rebuild {
        Some(r) if r.served >= request => BaseRequestState::Served,
        Some(r) if r.failed >= request => BaseRequestState::Failed(r.error.clone()),
        Some(r) if r.requested >= request => BaseRequestState::Open,
        _ => BaseRequestState::Failed("the manifest does not have the request".into()),
    }
}

/// Record a whole cut with a capture at revision `captured`. A later request stays open.
pub(crate) fn serve_base_requests(manifest: &mut Manifest, captured: u64) {
    if let Some(r) = manifest.base_rebuild.as_mut() {
        r.served = r.served.max(captured.min(r.requested));
        clear_attempts(r);
    }
}

/// Count an attempt that gave no result. The last permitted one ends the request.
fn count_lost(record: &mut BaseRebuild, reason: &str) {
    record.lost = record.lost.saturating_add(1);
    record.started = false;
    if record.lost >= MAX_LOST_ATTEMPTS {
        let error = format!(
            "{MAX_LOST_ATTEMPTS} attempts in sequence gave no result and no progress; the last one: {reason}"
        );
        end(record, record.requested, &error);
    }
}

/// End each open request up to `request` with an error.
fn end(record: &mut BaseRebuild, request: u64, error: &str) {
    record.failed = request;
    record.error = shorten(error, MAX_ERROR_BYTES);
    clear_attempts(record);
}

fn clear_attempts(record: &mut BaseRebuild) {
    record.lost = 0;
    record.progress = 0;
    record.yields = false;
    record.started = false;
}

impl RepoHandle {
    /// Commit a request for a base rebuild and return its number. An open request with the same
    /// log head has the same result, so it gets no second number.
    pub async fn request_base_rebuild(&self) -> Result<u64, WalError> {
        let mut number = 0;
        self.change_base_rebuild(|record, revision, head_seq| {
            let open = record.requested > record.served.max(record.failed);
            if open && record.head_seq == head_seq {
                number = record.requested;
                return false;
            }
            number = revision;
            record.requested = revision;
            record.head_seq = head_seq;
            record.requested_at = Some(time::now());
            clear_attempts(record);
            true
        })
        .await?;
        Ok(number)
    }

    /// Record the start of an attempt and return the number of its request, 0 if no request is
    /// open. `progress` is that of a journal for `request`. `took_over` tells that the holder
    /// before this one did not release the lease.
    pub async fn start_base_attempt(
        &self,
        request: u64,
        progress: u32,
        took_over: bool,
    ) -> Result<u64, WalError> {
        let mut number = 0;
        self.change_base_rebuild(|record, _, _| {
            number = 0;
            if record.requested <= record.served.max(record.failed) {
                return false;
            }
            let progress = if record.requested == request {
                progress
            } else {
                0
            };
            if progress > record.progress {
                // The maximum, so that a repeat of the same families cannot clear `lost` again.
                record.progress = progress;
                record.lost = 0;
            } else if record.started && took_over {
                count_lost(record, "its process ended");
                if record.failed == record.requested {
                    return true;
                }
            }
            record.started = true;
            record.yields = true;
            number = record.requested;
            true
        })
        .await?;
        Ok(number)
    }

    /// Record an attempt that ended with an error that can go away.
    pub async fn lose_base_attempt(&self, request: u64, reason: &str) -> Result<(), WalError> {
        self.change_base_rebuild(|record, _, _| {
            if record.requested != request || record.served.max(record.failed) >= request {
                return false;
            }
            count_lost(record, reason);
            true
        })
        .await
    }

    /// Record the start of a different compaction unit, so that the open request is next again.
    pub async fn start_other_unit(&self, took_over: bool) -> Result<(), WalError> {
        self.change_base_rebuild(|record, _, _| {
            if !record.started && !record.yields {
                return false;
            }
            if record.started && took_over {
                count_lost(record, "its process ended");
            }
            record.started = false;
            record.yields = false;
            true
        })
        .await
    }

    /// Record the start of a unit that does not take the lease of the compaction.
    pub async fn end_base_yield(&self) -> Result<(), WalError> {
        self.change_base_rebuild(|record, _, _| std::mem::take(&mut record.yields))
            .await
    }

    /// End each open request up to `request` without a rebuild.
    pub async fn end_base_request(&self, request: u64, reason: &str) -> Result<(), WalError> {
        self.change_base_rebuild(|record, _, _| {
            if record.served.max(record.failed) >= request {
                return false;
            }
            end(record, request, reason);
            true
        })
        .await
    }

    /// Change the record with one manifest CAS and no log entry, as a checkpoint does. `change`
    /// gets the new revision and the log head, and returns false if there is nothing to write.
    async fn change_base_rebuild(
        &self,
        mut change: impl FnMut(&mut BaseRebuild, u64, u64) -> bool,
    ) -> Result<(), WalError> {
        self.change_manifest(|manifest| {
            let (revision, head_seq) = (manifest.revision, manifest.head_seq);
            let record = manifest.base_rebuild.get_or_insert_default();
            change(record, revision, head_seq)
        })
        .await
        .map(|_| ())
    }

    /// Change the manifest with one CAS and no log entry. `change` gets a copy with the new
    /// revision, and returns false if there is nothing to write. It runs again after each
    /// lost CAS. Returns true if a changed manifest is in the store.
    pub async fn change_manifest(
        &self,
        mut change: impl FnMut(&mut Manifest) -> bool,
    ) -> Result<bool, WalError> {
        let attempts = self.cfg.wal.cas_max_retries;
        for attempt in 0..attempts {
            self.sync_impl_level(crate::sync::SyncLevel::Refs).await?;
            let (current, version) = self.manifest_pair();
            let mut updated = (*current).clone();
            updated.revision += 1;
            if !change(&mut updated) {
                return Ok(false);
            }
            updated.updated_at = Some(time::now());
            updated.writer = crate::handle::instance_id();
            let body = PutBody::Bytes(updated.encode_to_vec().into());
            let mode = version.map_or(PutMode::Create, PutMode::Update);
            match self.store.put(keys::MANIFEST, body, mode.into()).await {
                Ok(meta) => {
                    self.adopt_changed_manifest(updated, meta.version).await?;
                    return Ok(true);
                }
                Err(StoreError::PreconditionFailed { .. } | StoreError::Conflict { .. }) => {
                    // The store can answer a repeat of our own write that landed. A second
                    // change would then count one lost attempt two times.
                    let stored = get_message::<Manifest>(&self.store, keys::MANIFEST).await?;
                    if let Some((meta, stored)) = stored
                        && stored == updated
                    {
                        self.adopt_changed_manifest(updated, meta.version).await?;
                        return Ok(true);
                    }
                    // As for the class of a pack: the other writers need time to finish.
                    let pause = Duration::from_millis(5 + u64::from(attempt) * 7);
                    tokio::time::sleep(pause).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Err(WalError::Retry { attempts })
    }

    /// A content fetch without another change: the present content state number becomes the
    /// new revision, so an older request for marks is refused. Without a number, nothing
    /// changes. `base_revision` is of the manifest against which the caller tested its objects.
    pub async fn touch_content_state(&self, base_revision: u64) -> Result<bool, WalError> {
        let mut conflict = false;
        let changed = self
            .change_manifest(|manifest| {
                let marked = manifest.unused_blobs.as_ref();
                let deleted = manifest.absent_blobs.as_ref();
                conflict = marked.is_some_and(|marks| marks.marked_revision > base_revision)
                    || deleted.is_some_and(|record| record.deleted_revision > base_revision);
                if conflict || manifest.content_state == 0 {
                    return false;
                }
                manifest.content_state = manifest.revision;
                true
            })
            .await?;
        if conflict {
            return Err(WalError::AbsentConflict);
        }
        Ok(changed)
    }

    /// Writes the first content state number. Before it, a fetch without another change
    /// leaves no trace, so nobody can prove that a list of refs is current.
    pub async fn start_content_state(&self) -> Result<(), WalError> {
        self.change_manifest(|manifest| {
            if manifest.content_state > 0 {
                return false;
            }
            manifest.content_state = manifest.revision;
            true
        })
        .await
        .map(|_| ())
    }

    async fn adopt_changed_manifest(
        &self,
        updated: Manifest,
        version: walgit_store::Version,
    ) -> Result<(), WalError> {
        let _sync = self.sync_mutex.lock().await;
        let (head_seq, revision) = (updated.head_seq, updated.revision);
        if !self.adopt_manifest(Arc::new(updated), version.clone()) {
            return Ok(());
        }
        {
            let mut state = self.state.lock();
            let ready = state.packs_ready();
            state.manifest_version = Some(version.as_str().to_string());
            state.applied_seq = head_seq;
            state.revision = revision;
            if ready {
                state.packs_revision = revision;
            }
        }
        self.save_state()
    }
}
