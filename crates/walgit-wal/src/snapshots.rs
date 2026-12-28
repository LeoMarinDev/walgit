//! Exact committed ref snapshots and coherent producer inputs.
use std::sync::Arc;

use prost::Message;
use walgit_git::stop::task_failed;
use walgit_git::{GitError, LocalRepo};
use walgit_proto::v1::{Checkpoint, CheckpointRef, Manifest, RefSnapshot};
use walgit_store::{ObjectStoreExt, Prefixed, PutMode, StoreError, Version};

use crate::{RepoHandle, WalError};

/// One committed generation, including the refs and policy used by a producer.
#[derive(Clone)]
pub struct PublicationView {
    pub manifest: Arc<Manifest>,
    pub version: Option<Version>,
    pub refs: Arc<RefSnapshot>,
    pub config: Arc<walgit_config::Config>,
}

/// A request's already-synced manifest and name-indexed refs, captured together.
/// Unlike producer snapshots, this does not materialize the full current ref list.
pub struct FetchView {
    pub manifest: Arc<Manifest>,
    pub refs: walgit_git::RefView,
    pub config: Arc<walgit_config::Config>,
}

/// Uploaded candidate. It acquires authority only when a manifest CAS names it.
#[derive(Clone, Debug)]
pub struct CoverageSnapshot {
    pub(crate) key: String,
    pub(crate) snapshot: Arc<RefSnapshot>,
    pub(crate) repo: String,
}

impl CoverageSnapshot {
    pub fn key(&self) -> &str {
        &self.key
    }
    pub fn snapshot(&self) -> &RefSnapshot {
        &self.snapshot
    }
}

/// Reject unsupported durable formats instead of guessing their meaning. This
/// cannot fence an older binary that never enforced `format_version`.
/// A deleted entry with a correct format gives [`WalError::NotFound`].
pub fn validate_manifest(manifest: &Manifest) -> Result<(), WalError> {
    let format = manifest.format_version;
    let expects_absent = match format {
        walgit_proto::WAL_FORMAT_VERSION => false,
        walgit_proto::WAL_FORMAT_VERSION_ABSENT => true,
        walgit_proto::WAL_FORMAT_VERSION_STORAGE => manifest.absent_blobs.is_some(),
        _ => {
            return Err(WalError::Corrupt(format!(
                "unsupported manifest format {format}"
            )));
        }
    };
    if manifest.absent_blobs.is_some() != expects_absent {
        return Err(WalError::Corrupt(format!(
            "manifest format {format} disagrees with its absent-blob descriptor"
        )));
    }
    validate_storage(manifest)?;
    if !matches!(manifest.object_format.as_str(), "sha1" | "sha256") {
        return Err(WalError::Corrupt(
            "unsupported manifest object format".into(),
        ));
    }
    if let Some(cp) = &manifest.checkpoint
        && (cp.seq > manifest.head_seq || cp.key.is_empty())
    {
        return Err(WalError::Corrupt(
            "invalid committed checkpoint descriptor".into(),
        ));
    }
    if manifest.deleted.is_empty() {
        Ok(())
    } else {
        Err(WalError::NotFound)
    }
}

/// An ID is a part of a store key and of a local path, so its form is a safety check.
pub fn is_storage_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn validate_storage(manifest: &Manifest) -> Result<(), WalError> {
    let (id, removed) = (&manifest.storage_id, &manifest.removed_storage);
    let valid = if manifest.format_version != walgit_proto::WAL_FORMAT_VERSION_STORAGE {
        id.is_empty() && removed.is_empty() && manifest.deleted.is_empty()
    } else if manifest.deleted.is_empty() {
        is_storage_id(id)
    } else {
        id.is_empty()
            && manifest.absent_blobs.is_none()
            && uuid::Uuid::parse_str(&manifest.deleted).is_ok()
    };
    if valid && removed.iter().all(|r| r.is_empty() || is_storage_id(r)) {
        return Ok(());
    }
    Err(WalError::Corrupt(
        "the storage fields of the manifest are not valid".into(),
    ))
}

/// [`validate_manifest`] for a reader that belongs to one storage ID. The manifest of
/// another repository with the same name gives [`WalError::Replaced`].
pub(crate) fn check_manifest(manifest: &Manifest, storage_id: &str) -> Result<(), WalError> {
    validate_manifest(manifest)?;
    if manifest.storage_id == storage_id {
        Ok(())
    } else {
        Err(WalError::Replaced)
    }
}

pub(crate) async fn put_snapshot(
    store: &Prefixed,
    key: &str,
    bytes: Vec<u8>,
) -> Result<(), WalError> {
    match store.put_bytes(key, bytes.clone(), PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(e @ (StoreError::PreconditionFailed { .. } | StoreError::Conflict { .. })) => {
            let Some((_, existing)) = store.get_bytes(key).await? else {
                return Err(if e.is_conflict() {
                    e.into()
                } else {
                    WalError::Corrupt(format!("snapshot disappeared: {key}"))
                });
            };
            if existing.as_ref() != bytes {
                return Err(WalError::Corrupt(format!(
                    "snapshot content mismatch: {key}"
                )));
            }
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

pub(crate) async fn read_snapshot(
    store: &Prefixed,
    key: &str,
    seq: u64,
    format: &str,
) -> Result<RefSnapshot, WalError> {
    let (_, bytes) = store
        .get_bytes(key)
        .await?
        .ok_or_else(|| WalError::Corrupt(format!("missing committed refs snapshot {key}")))?;
    let (key, format) = (key.to_string(), format.to_string());
    tokio::task::spawn_blocking(move || decode_snapshot(&key, seq, &format, &bytes))
        .await
        .map_err(task_failed)?
}

/// Decodes and checks all refs of a stored snapshot. Call it on a blocking thread.
fn decode_snapshot(
    key: &str,
    seq: u64,
    format: &str,
    bytes: &[u8],
) -> Result<RefSnapshot, WalError> {
    let mut snapshot = if key.starts_with("checkpoints/refs/") {
        walgit_proto::snapshot::decode_verified(key, bytes)
            .map_err(|e| WalError::Corrupt(format!("refs snapshot: {e}")))?
    } else {
        // Old snapshots did not consistently carry seq/object_format. The
        // committed checkpoint supplies those facts; never infer its refs key.
        let mut s = RefSnapshot::decode(bytes)
            .map_err(|e| WalError::Corrupt(format!("refs snapshot decode: {e}")))?;
        if s.seq == 0 {
            s.seq = seq;
            s.object_format = format.to_string();
        }
        if s.object_format.is_empty() {
            s.object_format = format.to_string();
        }
        walgit_proto::snapshot::validate(&s)
            .map_err(|e| WalError::Corrupt(format!("refs snapshot: {e}")))?;
        s
    };
    if snapshot.seq != seq || snapshot.object_format != format {
        return Err(WalError::Corrupt(format!(
            "refs snapshot generation/format mismatch: {key}"
        )));
    }
    snapshot.created_at = None;
    Ok(snapshot)
}

/// The canonical bytes of a snapshot and their key, made on a blocking thread.
pub(crate) async fn encode_snapshot(
    refs: Arc<RefSnapshot>,
) -> Result<anyhow::Result<(String, Vec<u8>)>, WalError> {
    let done = tokio::task::spawn_blocking(move || {
        let bytes = walgit_proto::snapshot::encode(&refs)?;
        Ok((walgit_proto::snapshot::key(&bytes), bytes))
    });
    Ok(done.await.map_err(task_failed)?)
}

pub(crate) async fn checkpoint_snapshot(
    store: &Prefixed,
    cp: &CheckpointRef,
    format: &str,
) -> Result<RefSnapshot, WalError> {
    let key = if cp.refs_key.is_empty() {
        let (_, bytes) = store
            .get_bytes(&cp.key)
            .await?
            .ok_or_else(|| WalError::Corrupt(format!("missing committed checkpoint {}", cp.key)))?;
        let checkpoint = Checkpoint::decode(bytes.as_ref())
            .map_err(|e| WalError::Corrupt(format!("checkpoint decode: {e}")))?;
        if checkpoint.seq != cp.seq
            || checkpoint.object_format != format
            || checkpoint.refs_key.is_empty()
        {
            return Err(WalError::Corrupt("checkpoint descriptor mismatch".into()));
        }
        checkpoint.refs_key
    } else {
        cp.refs_key.clone()
    };
    read_snapshot(store, &key, cp.seq, format).await
}

impl RepoHandle {
    /// Reads the local refs on a blocking thread, because it can read all of them from the disk.
    /// The read continues after its caller goes away. It thus owns a pin, because it can need
    /// the packs for the tags. The caller holds the guard of a sync, or `sync_mutex`. The pin
    /// is a second read lock, which is safe only because each writer uses `try_write()`.
    pub async fn read_refs<T: Send + 'static>(
        &self,
        read: impl FnOnce(&LocalRepo) -> Result<T, GitError> + Send + 'static,
    ) -> Result<T, WalError> {
        let pin = self.pin_local_objects().await;
        let local = self.local.clone();
        let done = tokio::task::spawn_blocking(move || {
            let _pin = pin;
            read(&local)
        });
        Ok(done.await.map_err(task_failed)??)
    }

    /// All local refs and the manifest of the same state, without a request to the store.
    /// A publish and a sync change the refs before the manifest, both under this lock.
    pub async fn refs_and_manifest(
        &self,
    ) -> Result<(Arc<walgit_git::RefSnapshotData>, Arc<Manifest>), WalError> {
        let _sync = self.sync_mutex.lock().await;
        let manifest = self.manifest();
        let refs = self.read_refs(LocalRepo::refs_arc).await?;
        Ok((refs, manifest))
    }

    pub async fn fetch_view(&self) -> Result<FetchView, WalError> {
        let _sync = self.sync_mutex.lock().await;
        let manifest = self.manifest();
        let refs = self.read_refs(LocalRepo::ref_view).await?;
        let config = self.validated_config_for_manifest(&manifest)?;
        Ok(FetchView {
            manifest,
            refs,
            config,
        })
    }

    /// Read exactly the descriptor in the request's captured manifest. Never
    /// search a newer manifest by sequence or substitute another candidate key.
    pub async fn read_coverage_snapshot(
        &self,
        view: &FetchView,
        key: &str,
        seq: u64,
    ) -> Result<RefSnapshot, WalError> {
        if view.manifest.repo != self.id.to_string()
            || !view
                .manifest
                .packs
                .iter()
                .flat_map(|p| &p.group_coverages)
                .any(|p| p.refs_key == key && p.covers_seq == seq)
        {
            return Err(WalError::Invalid(
                "snapshot is outside captured coverage authority".into(),
            ));
        }
        read_snapshot(&self.store, key, seq, &view.manifest.object_format).await
    }

    /// Revalidate and capture one committed manifest/token/refs/policy view.
    /// No pack materialization, and no refs lock survives the returned value.
    pub async fn publication_view(&self) -> Result<PublicationView, WalError> {
        let guard = self.lock_sync().await;
        self.sync_locked_inner(&guard, &tracing::Span::current())
            .await?;
        let (manifest, version) = self.manifest_pair();
        let captured = manifest.clone();
        let refs = self
            .read_refs(move |local| {
                let mut snapshot: RefSnapshot = local.refs()?.into();
                snapshot.seq = captured.head_seq;
                snapshot.object_format.clone_from(&captured.object_format);
                snapshot.created_at = None;
                Ok(walgit_proto::snapshot::canonicalize(&snapshot))
            })
            .await?
            .map_err(|e| WalError::Corrupt(e.to_string()))?;
        let refs = Arc::new(refs);
        let config = self.validated_config_for_manifest(&manifest)?;
        Ok(PublicationView {
            manifest,
            version,
            refs,
            config,
        })
    }

    /// Upload immutable refs prepared from a coherent committed producer view.
    pub async fn prepare_coverage_snapshot(
        &self,
        view: &PublicationView,
    ) -> Result<CoverageSnapshot, WalError> {
        if view.manifest.repo != self.id.to_string()
            || view.refs.seq != view.manifest.head_seq
            || view.refs.object_format != view.manifest.object_format
        {
            return Err(WalError::Invalid(
                "coverage view does not match repository/generation".into(),
            ));
        }
        let (key, bytes) = encode_snapshot(view.refs.clone())
            .await?
            .map_err(|e| WalError::Invalid(e.to_string()))?;
        put_snapshot(&self.store, &key, bytes).await?;
        Ok(CoverageSnapshot {
            key,
            snapshot: view.refs.clone(),
            repo: view.manifest.repo.clone(),
        })
    }

    /// Resolve only an exact descriptor already named by the live manifest.
    /// An uncommitted candidate at the same sequence is never a substitute.
    pub async fn pin_coverage_refs(&self, seq: u64) -> Result<RefSnapshot, WalError> {
        let manifest = self.manifest();
        if let Some(key) = manifest
            .packs
            .iter()
            .flat_map(|p| &p.group_coverages)
            .find(|c| c.covers_seq == seq)
            .map(|c| c.refs_key.as_str())
        {
            return read_snapshot(&self.store, key, seq, &manifest.object_format).await;
        }
        if let Some(cp) = &manifest.checkpoint
            && cp.seq == seq
        {
            return checkpoint_snapshot(&self.store, cp, &manifest.object_format).await;
        }
        crate::log_reader::refs_at_seq(self, seq).await
    }
}

#[cfg(test)]
mod storage_tests {
    use super::*;
    use walgit_proto::{WAL_FORMAT_VERSION_ABSENT, WAL_FORMAT_VERSION_STORAGE};

    const ID: &str = "0123456789abcdef0123456789abcdef";

    fn manifest(
        format_version: u32,
        storage_id: &str,
        removed: &[&str],
        deleted: &str,
    ) -> Manifest {
        Manifest {
            format_version,
            object_format: "sha1".into(),
            storage_id: storage_id.into(),
            removed_storage: removed.iter().map(ToString::to_string).collect(),
            deleted: deleted.into(),
            ..Default::default()
        }
    }

    fn with_absent(mut manifest: Manifest) -> Manifest {
        manifest.absent_blobs = Some(walgit_proto::v1::AbsentBlobsRef::default());
        manifest
    }

    #[test]
    fn each_kind_of_manifest_has_its_fields() {
        let uuid = uuid::Uuid::new_v4().to_string();
        let new = WAL_FORMAT_VERSION_STORAGE;
        let live = [
            manifest(1, "", &[], ""),
            with_absent(manifest(WAL_FORMAT_VERSION_ABSENT, "", &[], "")),
            manifest(new, ID, &[], ""),
            manifest(new, ID, &["", ID], ""),
            with_absent(manifest(new, ID, &[], "")),
        ];
        for m in live {
            assert!(validate_manifest(&m).is_ok(), "{m:?}");
            assert!(check_manifest(&m, &m.storage_id).is_ok());
            let other = check_manifest(&m, &"f".repeat(32));
            assert!(matches!(other, Err(WalError::Replaced)), "{other:?}");
        }
        for removed in [&[][..], &["", ID]] {
            let entry = validate_manifest(&manifest(new, "", removed, &uuid));
            assert!(matches!(entry, Err(WalError::NotFound)), "{entry:?}");
        }
        let mut corrupt = vec![
            manifest(new, "", &[], ""),
            manifest(new, ID, &[], &uuid),
            manifest(new, "", &[], "no-uuid"),
            with_absent(manifest(new, "", &[], &uuid)),
        ];
        let upper = ID.to_uppercase();
        let long = format!("{ID}0");
        let slash = format!("{}/{}", "a".repeat(15), "a".repeat(16));
        let parent = format!("../{}", "a".repeat(29));
        let short = "a".repeat(31);
        for id in [&upper, &long, &slash, &parent, &short] {
            corrupt.push(manifest(new, id, &[], ""));
            corrupt.push(manifest(new, ID, &[id], ""));
            corrupt.push(manifest(new, "", &[id], &uuid));
        }
        for old in [1, WAL_FORMAT_VERSION_ABSENT] {
            for m in [
                manifest(old, ID, &[], ""),
                manifest(old, "", &[""], ""),
                manifest(old, "", &[], &uuid),
            ] {
                corrupt.push(if old == 1 { m } else { with_absent(m) });
            }
        }
        for m in corrupt {
            let checked = validate_manifest(&m);
            assert!(matches!(checked, Err(WalError::Corrupt(_))), "{m:?}");
        }
    }
}
