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
pub fn validate_manifest(manifest: &Manifest) -> Result<(), WalError> {
    let format = manifest.format_version;
    let expects_absent = match format {
        walgit_proto::WAL_FORMAT_VERSION => false,
        walgit_proto::WAL_FORMAT_VERSION_ABSENT => true,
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
    Ok(())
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
