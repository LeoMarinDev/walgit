//! Parts of the routes that read objects without a change of the repository: the packs of
//! one manifest with their pin, objects from the store, and the errors of both.

use std::sync::Arc;
use std::time::Duration;

use gix_hash::ObjectId;
use tokio::runtime::Handle;
use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use walgit_git::reached::redundant;
use walgit_git::{GitError, RefSnapshotData};
use walgit_proto::v1::Manifest;
use walgit_wal::remote::RemotePacks;
use walgit_wal::{CoordError, ObjectAccess, RepoHandle, WalError};

use crate::error::ApiError;

/// A push between the sync and the read of the refs can name a pack that is not here.
const MAX_SYNCS: usize = 3;

/// The unit of the memory limit. A permit count of `u32` is then sufficient for 4 TiB.
const UNIT_BYTES: u64 = 1024;

/// The memory for the contents that all requests decode at the same time.
///
/// A reader takes one part and waits for no other limit while it holds it, so readers cannot
/// block each other for ever.
pub struct DecodeMemory {
    units: Arc<Semaphore>,
    limit: u32,
}

/// The size of a part that the limit can give.
pub(crate) struct PartSize(u32);

impl DecodeMemory {
    pub(crate) fn new(bytes: u64) -> Self {
        let limit = u32::try_from(bytes / UNIT_BYTES).unwrap_or(u32::MAX);
        let units = Arc::new(Semaphore::new(limit as usize));
        Self { units, limit }
    }

    /// `None` if `cost` is above the complete limit, so that no wait can help.
    pub(crate) fn part(&self, cost: u64) -> Option<PartSize> {
        let units = u32::try_from(cost.div_ceil(UNIT_BYTES)).ok()?;
        (units <= self.limit).then_some(PartSize(units))
    }

    /// Waits for a part. The caller must have a time limit. Blocking work can outlive its
    /// request, so it owns its part.
    pub(crate) async fn take(&self, part: PartSize) -> Result<OwnedSemaphorePermit, ApiError> {
        let taken = self.units.clone().acquire_many_owned(part.0).await;
        taken.map_err(|e| ApiError::Internal(format!("decode memory: {e}")))
    }

    /// Takes the part for the only content of an answer, or gives the error of the answer.
    pub(crate) async fn take_within(
        &self,
        cost: u64,
        wait: Duration,
    ) -> Result<OwnedSemaphorePermit, ApiError> {
        // Not 503: a repeat cannot help. Not 404: the content is present.
        let part = self.part(cost).ok_or_else(|| {
            ApiError::Internal(
                "the read of this content needs more memory than server.max_decode_bytes".into(),
            )
        })?;
        let taken = tokio::time::timeout(wait, self.take(part)).await;
        taken.unwrap_or_else(|_| {
            Err(ApiError::ServiceUnavailable(
                "other reads use the memory for contents; retry".into(),
            ))
        })
    }
}

pub(crate) enum ReadError {
    /// The time limit of the request.
    Time,
    Api(ApiError),
}

impl From<ApiError> for ReadError {
    fn from(e: ApiError) -> Self {
        ReadError::Api(e)
    }
}

impl From<WalError> for ReadError {
    fn from(e: WalError) -> Self {
        let e = match e {
            // A read of the manifest. `wal_err` finds a retryable error only in `Store`.
            WalError::Coord(CoordError::Store(e)) => WalError::Store(e),
            e => e,
        };
        ReadError::Api(crate::smart::wal_err(e))
    }
}

/// `what` starts the text of an internal error.
pub(crate) fn git_error(what: &'static str, e: GitError) -> ReadError {
    match e {
        GitError::TimeLimit => ReadError::Time,
        // `RemoteObjects` gives the error of the store in this variant.
        GitError::Gix(e) => match e.downcast::<WalError>() {
            Ok(e) => (*e).into(),
            Err(e) => ApiError::Internal(format!("{what}: {e}")).into(),
        },
        e => ApiError::Internal(format!("{what}: {e}")).into(),
    }
}

/// The refs and the packs of one manifest.
pub(crate) struct SyncedPacks {
    pub(crate) refs: Arc<RefSnapshotData>,
    pub(crate) manifest: Arc<Manifest>,
    pub(crate) access: ObjectAccess,
    /// Keeps the packs on this host. Blocking work can outlive its request, so it must own
    /// the pin.
    pub(crate) pin: OwnedRwLockReadGuard<()>,
}

pub(crate) async fn synced_packs(handle: &RepoHandle) -> Result<SyncedPacks, ReadError> {
    for _ in 0..MAX_SYNCS {
        let (guard, access) = handle.sync_objects().await?;
        let (refs, manifest) = handle.refs_and_manifest().await?;
        if !complete(handle, &access, &manifest) {
            continue;
        }
        // The guard keeps the packs until the pin exists.
        let pin = handle.pin_local_objects().await;
        drop(guard);
        return Ok(SyncedPacks {
            refs,
            manifest,
            access,
            pin,
        });
    }
    Err(ApiError::ServiceUnavailable("the packs of the repository change; retry".into()).into())
}

/// Whether `access` has each pack of `manifest`.
fn complete(handle: &RepoHandle, access: &ObjectAccess, manifest: &Manifest) -> bool {
    match access {
        ObjectAccess::Remote(packs) => packs.revision == manifest.revision,
        ObjectAccess::Local => manifest.packs.iter().filter(|p| !redundant(p)).all(|p| {
            ObjectId::from_hex(p.checksum.as_bytes()).is_ok_and(|id| handle.local().has_pack(&id))
        }),
    }
}

/// Reads objects from the store. Use it only on a blocking thread.
pub(crate) struct RemoteObjects {
    pub(crate) packs: Arc<RemotePacks>,
    runtime: Handle,
    ended: CancellationToken,
}

impl RemoteObjects {
    /// `ended` ends a read that hangs.
    pub(crate) fn new(packs: Arc<RemotePacks>, runtime: Handle, ended: CancellationToken) -> Self {
        Self {
            packs,
            runtime,
            ended,
        }
    }

    /// Waits for `read`, but not longer than the caller of the work waits.
    pub(crate) fn wait<T>(
        &self,
        read: impl Future<Output = Result<T, WalError>>,
    ) -> Result<T, gix_object::find::Error> {
        let done = self.runtime.block_on(self.ended.run_until_cancelled(read));
        Ok(done.ok_or(GitError::TimeLimit)??)
    }
}

impl gix_object::Find for RemoteObjects {
    fn try_find<'b>(
        &self,
        id: &gix_hash::oid,
        buffer: &'b mut Vec<u8>,
    ) -> Result<Option<gix_object::Data<'b>>, gix_object::find::Error> {
        let Some(object) = self.wait(self.packs.find(id))? else {
            return Ok(None);
        };
        buffer.clear();
        buffer.extend_from_slice(&object.data);
        Ok(Some(gix_object::Data {
            kind: object.kind,
            object_hash: id.kind(),
            data: buffer,
        }))
    }
}

impl gix_object::FindHeader for RemoteObjects {
    fn try_header(
        &self,
        id: &gix_hash::oid,
    ) -> Result<Option<gix_object::Header>, gix_object::find::Error> {
        let header = self.wait(self.packs.header(id))?;
        Ok(header.map(|(kind, size)| gix_object::Header { kind, size }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_can_have_the_complete_limit_but_no_more() {
        let memory = DecodeMemory::new(4 * UNIT_BYTES);
        for (cost, units) in [(0, 0), (1, 1), (UNIT_BYTES, 1), (4 * UNIT_BYTES, 4)] {
            assert_eq!(memory.part(cost).unwrap().0, units);
        }
        for cost in [4 * UNIT_BYTES + 1, u64::MAX] {
            assert!(memory.part(cost).is_none());
        }
    }

    #[tokio::test]
    async fn a_wait_for_memory_has_an_end() {
        let memory = DecodeMemory::new(4 * UNIT_BYTES);
        let take = |cost| memory.take_within(cost, Duration::from_millis(20));
        let taken = take(3 * UNIT_BYTES).await.unwrap();
        drop(take(UNIT_BYTES).await.unwrap());
        let wait = tokio::time::timeout(Duration::from_secs(5), take(2 * UNIT_BYTES));
        let error = wait.await.unwrap().unwrap_err();
        assert!(matches!(error, ApiError::ServiceUnavailable(_)));
        let error = take(4 * UNIT_BYTES + 1).await.unwrap_err();
        assert!(matches!(error, ApiError::Internal(_)));
        drop(taken);
        drop(take(4 * UNIT_BYTES).await.unwrap());
    }
}
