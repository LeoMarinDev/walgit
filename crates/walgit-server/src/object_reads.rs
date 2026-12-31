//! Parts of the routes that read objects without a change of the repository: the packs of
//! one manifest with their pin, objects from the store, and the errors of both.

use std::sync::Arc;
use std::time::Duration;

use gix_hash::ObjectId;
use gix_object::Kind;
use tokio::runtime::Handle;
use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use walgit_git::pack_contents::{Copy, PackContents};
use walgit_git::reached::{redundant, verify};
use walgit_git::stop::task_failed;
use walgit_git::{GitError, LocalRepo, RefSnapshotData};
use walgit_proto::v1::Manifest;
use walgit_wal::remote::RemotePacks;
use walgit_wal::{CoordError, ObjectAccess, RepoHandle, WalError};

use crate::error::ApiError;
use crate::web::objects::Pin;

/// A push between the sync and the read of the refs can name a pack that is not here.
const MAX_SYNCS: usize = 3;

/// The unit of the memory limit. A permit count of `u32` is then sufficient for 4 TiB.
const UNIT_BYTES: u64 = 1024;

/// The most time that a content waits for the memory of other reads. A read of many blobs has
/// a time limit that ends before.
const MEMORY_WAIT: Duration = Duration::from_mins(1);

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
    async fn take(&self, part: PartSize) -> Result<OwnedSemaphorePermit, ApiError> {
        let taken = self.units.clone().acquire_many_owned(part.0).await;
        taken.map_err(|e| ApiError::Internal(format!("decode memory: {e}")))
    }

    pub(crate) async fn take_within(
        &self,
        part: PartSize,
        wait: Duration,
    ) -> Result<OwnedSemaphorePermit, ContentError> {
        let taken = tokio::time::timeout(wait, self.take(part)).await;
        let taken = taken.map_err(|_| ContentError::NoMemory)?;
        taken.map_err(|e| ContentError::Read(e.into()))
    }
}

/// Why a content has no bytes.
pub(crate) enum ContentError {
    /// No copy is here.
    Absent,
    /// The read needs more than the complete limit, so a repeat cannot help.
    TooCostly,
    /// Other reads kept the memory for [`MEMORY_WAIT`].
    NoMemory,
    /// No copy is readable.
    Read(ReadError),
}

/// Reads contents with a known memory. Not with `git cat-file`: git selects the copy that it
/// reads, so its memory is not known before the read.
pub(crate) enum Contents {
    Local(Arc<LocalContents>),
    Store(Arc<RemotePacks>),
}

pub(crate) struct LocalContents {
    packs: PackContents,
    /// Blocking work can outlive its request, so it owns the pin.
    _pin: Pin,
}

impl Contents {
    /// Opens the indexes. Use it only on a blocking thread.
    pub(crate) fn local(repo: &LocalRepo, pin: Pin) -> Result<Self, GitError> {
        let packs = PackContents::open(repo)?;
        Ok(Self::Local(Arc::new(LocalContents { packs, _pin: pin })))
    }

    /// The copies in the order of their cost. Without a copy the object is absent.
    pub(crate) async fn find(&self, id: ObjectId) -> Result<Vec<Copy>, ReadError> {
        match self {
            Self::Local(local) => {
                let local = local.clone();
                let copies = blocking(move || local.packs.copies(&id)).await?;
                copies.map_err(|e| git_error("contents", e))
            }
            Self::Store(packs) => Ok(packs.content_copies(&id).await?),
        }
    }

    /// Reads the first good copy and proves its hash. Each copy gets its own part of the
    /// memory limit, which goes back at the end of its read.
    pub(crate) async fn read(
        &self,
        id: ObjectId,
        copies: Vec<Copy>,
        memory: &DecodeMemory,
    ) -> Result<Vec<u8>, ContentError> {
        let mut result = ContentError::Absent;
        for copy in copies {
            // Each later copy costs more.
            let part = memory.part(copy.cost).ok_or(ContentError::TooCostly)?;
            let taken = memory.take_within(part, MEMORY_WAIT).await?;
            match self.decode(id, copy, taken).await {
                Ok(data) => return Ok(data),
                // This says nothing about the copy, so a later copy must not hide it.
                Err(e) if e.is_temporary() => return Err(ContentError::Read(e)),
                Err(e) => {
                    let error = e.text();
                    tracing::warn!(%id, error, "a copy of a content is not readable");
                    result = ContentError::Read(e);
                }
            }
        }
        Err(result)
    }

    async fn decode(
        &self,
        id: ObjectId,
        copy: Copy,
        taken: OwnedSemaphorePermit,
    ) -> Result<Vec<u8>, ReadError> {
        let good = move |data: Vec<u8>| verify(&id, Kind::Blob, &data).map(|()| data);
        let data = match self {
            Self::Local(local) => {
                let local = local.clone();
                let read = move || local.packs.read(&id, &copy).and_then(good);
                blocking_with(taken, read).await?
            }
            Self::Store(packs) => {
                let _taken = taken;
                good(packs.read_content(&copy).await?)
            }
        };
        data.map_err(|e| git_error("contents", e))
    }
}

/// The work can outlive its request, so it owns `taken` until its end.
async fn blocking_with<T: Send + 'static>(
    taken: OwnedSemaphorePermit,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
    let work = move || {
        let result = work();
        drop(taken);
        result
    };
    blocking(work).await
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|e| ApiError::Internal(format!("contents: {}", task_failed(e))))
}

pub(crate) enum ReadError {
    /// The time limit of the request.
    Time,
    Api(ApiError),
}

impl ReadError {
    fn is_temporary(&self) -> bool {
        matches!(
            self,
            Self::Time | Self::Api(ApiError::ServiceUnavailable(_))
        )
    }

    /// The text for the log. It can name a local path.
    pub(crate) fn text(&self) -> String {
        match self {
            Self::Time => "the time limit".into(),
            Self::Api(e) => e.message(),
        }
    }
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
    async fn blocking_work_keeps_its_memory_until_its_end() {
        let memory = DecodeMemory::new(4 * UNIT_BYTES);
        let part = memory.part(4 * UNIT_BYTES).unwrap();
        let taken = memory.take(part).await.unwrap();
        let units = memory.units.clone();
        let free = blocking_with(taken, move || units.available_permits()).await;
        assert_eq!(free.unwrap(), 0);
        assert_eq!(memory.units.available_permits(), 4);
    }

    #[tokio::test]
    async fn a_wait_for_memory_has_an_end() {
        let memory = DecodeMemory::new(4 * UNIT_BYTES);
        let take = |cost| {
            let part = memory.part(cost).unwrap();
            memory.take_within(part, Duration::from_millis(20))
        };
        let taken = take(3 * UNIT_BYTES).await.ok().unwrap();
        drop(take(UNIT_BYTES).await.ok().unwrap());
        let wait = tokio::time::timeout(Duration::from_secs(5), take(2 * UNIT_BYTES));
        let error = wait.await.unwrap().err().unwrap();
        assert!(matches!(error, ContentError::NoMemory));
        drop(taken);
        drop(take(4 * UNIT_BYTES).await.ok().unwrap());
    }
}
