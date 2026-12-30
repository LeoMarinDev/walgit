//! D50: the record of the blobs that a repository permits to be absent. The object
//! is immutable and content-addressed; only a manifest CAS gives it authority.
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use gix_hash::ObjectId;
use gix_pack::index::File;
use prost::Message;
use walgit_config::ContentsConfig;
use walgit_git::AbsentSet;
use walgit_git::content_rule::PathList;
use walgit_git::content_test::{Refusal, RefusalReason, Refusals};
use walgit_git::object_links::verified_index;
use walgit_git::stop::task_failed;
use walgit_proto::keys;
use walgit_proto::v1::{
    self, AbsentBlobs, AbsentBlobsRef, ContentRange, Manifest, PackRef, RefusedBlob,
};
use walgit_store::ObjectStoreExt;

use crate::publish::{PublishRequest, pack_ref_from_ingested};
use crate::snapshots::put_snapshot;
use crate::{RepoHandle, Reporter, WalError};

const RECORD_VERSION: u32 = 1;
/// Only for a record with a refused blob, so an older reader can read each other one.
const RECORD_VERSION_REFUSED: u32 = 2;
/// Only for a record with a range that [`needs_last_version`].
const RECORD_VERSION_RANGES: u32 = 3;
/// About 13 million SHA-1 IDs.
const MAX_RECORD_BYTES: u64 = 256 * 1024 * 1024;
const MAX_REMOTE_BYTES: usize = 2048;

/// The decoded record: the blobs that can be absent, and the rule that made them so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbsentRecord {
    /// Equal to `Manifest.object_format`.
    pub object_format: String,
    pub blobs: Arc<AbsentSet>,
    /// The IDs of `blobs` that failed the test of their content.
    pub refused: Arc<Refusals>,
    pub ranges: Vec<ContentRange>,
    /// Ordered path list, see [`PathList`].
    pub paths: Vec<String>,
}

/// A new record, and the generation from which the caller calculated it.
#[derive(Clone, Debug)]
pub struct AbsentUpdate {
    base_key: Option<String>,
    base_seq: u64,
    base_revision: u64,
    record: AbsentRecord,
    rule: Arc<ContentsConfig>,
    clears_content_state: bool,
    needs: crate::Needs,
}

impl AbsentUpdate {
    /// `base` is the captured manifest from which the caller calculated `record`.
    pub fn new(base: &Manifest, record: AbsentRecord) -> Self {
        Self {
            base_key: base.absent_blobs.as_ref().map(|r| r.key.clone()),
            base_seq: base.head_seq,
            base_revision: base.revision,
            record,
            rule: Arc::default(),
            clears_content_state: false,
            needs: crate::Needs::Unknown,
        }
    }

    /// The marked blobs that the changed refs and ranges need. Without this call, the
    /// publisher removes all marks.
    #[must_use]
    pub fn needing(self, needs: crate::Needs) -> Self {
        Self { needs, ..self }
    }

    pub(crate) fn needs(&self) -> crate::Needs {
        self.needs.clone()
    }

    /// The CAS of this record also removes the content state number, for a return to a
    /// version that does not know it. The publisher removes all marks with it.
    #[must_use]
    pub fn clear_content_state(self) -> Self {
        Self {
            clears_content_state: true,
            ..self
        }
    }

    pub(crate) fn clears_content_state(&self) -> bool {
        self.clears_content_state
    }

    /// `rule` is the contents rule with which the caller tested the pack. Without this
    /// call the pack is not tested, which is correct only while the rule is off.
    #[must_use]
    pub fn tested(self, rule: Arc<ContentsConfig>) -> Self {
        Self { rule, ..self }
    }

    pub(crate) fn base_revision(&self) -> u64 {
        self.base_revision
    }

    /// Refuses a wrong record before it reaches a batch with other requests.
    pub(crate) async fn checked(self, object_format: &str) -> Result<Self, WalError> {
        if self.record.object_format != object_format {
            return Err(WalError::Invalid(
                "absent-blob record: another object format".into(),
            ));
        }
        blocking(move || self.record.encode().map(|_| self)).await?
    }
}

/// The bytes of one record version, ready for the store and the manifest.
#[derive(Debug)]
pub(crate) struct EncodedRecord {
    pub(crate) key: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) record: Arc<AbsentRecord>,
    /// How many IDs a new pack took out of the record.
    pub(crate) removed: usize,
}

impl EncodedRecord {
    /// The descriptor that replaces `current`. The revision of the last delete never goes back.
    pub(crate) fn descriptor(&self, seq: u64, current: Option<&AbsentBlobsRef>) -> AbsentBlobsRef {
        AbsentBlobsRef {
            key: self.key.clone(),
            count: self.record.blobs.len() as u64,
            size: self.bytes.len() as u64,
            seq,
            deleted_revision: current.map_or(0, |record| record.deleted_revision),
        }
    }

    pub(crate) fn log_published(&self, handle: &RepoHandle, seq: u64) {
        tracing::info!(
            repo = %handle.id,
            seq,
            key = %self.key,
            count = self.record.blobs.len(),
            removed = self.removed,
            "absent-blob record published"
        );
    }
}

impl AbsentRecord {
    /// Equal content gives equal bytes and thus an equal key.
    pub(crate) fn encode(&self) -> Result<EncodedRecord, WalError> {
        let invalid = |reason: String| WalError::Invalid(format!("absent-blob record: {reason}"));
        let mut record = self.clone();
        record.ranges.sort_by(|a, b| a.name.cmp(&b.name));
        let hash = record.check().map_err(invalid)?;
        let mut oids = Vec::with_capacity(record.blobs.len() * hash.len_in_bytes());
        for id in record.blobs.as_slice() {
            if id.kind() != hash {
                return Err(invalid("an object ID with a wrong length".into()));
            }
            oids.extend_from_slice(id.as_slice());
        }
        let refused = encode_refused(&record.blobs, &record.refused).map_err(invalid)?;
        let message = AbsentBlobs {
            version: if record.ranges.iter().any(needs_last_version) {
                RECORD_VERSION_RANGES
            } else if refused.is_empty() {
                RECORD_VERSION
            } else {
                RECORD_VERSION_REFUSED
            },
            object_format: record.object_format.clone(),
            oids: oids.into(),
            ranges: record.ranges.clone(),
            paths: record.paths.clone(),
            refused,
        };
        if message.encoded_len() as u64 > MAX_RECORD_BYTES {
            return Err(invalid(format!("larger than {MAX_RECORD_BYTES} bytes")));
        }
        let bytes = message.encode_to_vec();
        Ok(EncodedRecord {
            key: keys::absent_blobs_key(&bytes),
            bytes,
            record: Arc::new(record),
            removed: 0,
        })
    }

    fn decode(
        bytes: &[u8],
        descriptor: &AbsentBlobsRef,
        object_format: &str,
    ) -> Result<Self, String> {
        if bytes.len() as u64 != descriptor.size {
            return Err("another size than its descriptor".into());
        }
        if keys::absent_blobs_key(bytes) != descriptor.key {
            return Err("the content does not give the key".into());
        }
        let message = AbsentBlobs::decode(bytes).map_err(|e| e.to_string())?;
        let new_range = message.ranges.iter().any(needs_last_version);
        let version = match message.version {
            RECORD_VERSION => message.refused.is_empty() && !new_range,
            RECORD_VERSION_REFUSED => !message.refused.is_empty() && !new_range,
            RECORD_VERSION_RANGES => new_range,
            other => return Err(format!("unsupported version {other}")),
        };
        if !version {
            return Err("the version does not agree with the content".into());
        }
        if message.object_format != object_format {
            return Err("another object format".into());
        }
        let id_len = hash_kind(object_format)?.len_in_bytes();
        if !message.oids.len().is_multiple_of(id_len) {
            return Err("an object ID with a wrong length".into());
        }
        let raw = || message.oids.chunks_exact(id_len);
        if raw().zip(raw().skip(1)).any(|(a, b)| a >= b) {
            return Err("the object IDs are not sorted and unique".into());
        }
        if raw().len() as u64 != descriptor.count {
            return Err("another count than its descriptor".into());
        }
        let ids = raw()
            .map(|id| gix_hash::oid::try_from_bytes(id).map(ToOwned::to_owned))
            .collect::<Result<Vec<ObjectId>, _>>()
            .map_err(|e| e.to_string())?;
        let refused = decode_refused(&ids, &message.refused)?;
        let record = Self {
            object_format: message.object_format,
            blobs: Arc::new(AbsentSet::from_unsorted(ids)),
            refused: Arc::new(refused),
            ranges: message.ranges,
            paths: message.paths,
        };
        record.check()?;
        Ok(record)
    }

    /// The rules for the writer and for the reader. A reason never has the text of
    /// a pattern or of a URL.
    fn check(&self) -> Result<gix_hash::Kind, String> {
        let hash = hash_kind(&self.object_format)?;
        let is_id =
            |hex: &str| ObjectId::from_hex(hex.as_bytes()).is_ok_and(|id| id.kind() == hash);
        let next = self.ranges.iter().skip(1);
        if self.ranges.iter().zip(next).any(|(a, b)| a.name >= b.name) {
            return Err("the ranges are not sorted and unique".into());
        }
        for (n, range) in (1..).zip(&self.ranges) {
            let reason = if range.no_contents && !range.content_from.is_empty() {
                "`content_from` of a range without contents"
            } else if !range.no_contents && !is_id(&range.content_from) {
                "`content_from` is not an object ID"
            } else if range.no_contents && !range.more_starts.is_empty() {
                "`more_starts` of a range without contents"
            } else if !range.more_starts.iter().all(|start| is_id(start)) {
                "`more_starts` has a value that is not an object ID"
            } else if !range.starts().is_sorted_by(|a, b| a < b) {
                "the starts are not sorted and unique"
            } else if range.fetched.is_empty() != range.remote.is_empty() {
                "only one of `fetched` and `remote`"
            } else if !range.fetched.is_empty() && !is_id(&range.fetched) {
                "`fetched` is not an object ID"
            } else if range.remote.len() > MAX_REMOTE_BYTES {
                "`remote` is too long"
            } else if range.remote.chars().any(char::is_control) {
                "a control character in `remote`"
            } else {
                continue;
            };
            return Err(format!("range {n}: {reason}"));
        }
        PathList::parse(&self.paths).map_err(|e| e.to_string())?;
        Ok(hash)
    }

    /// The record with other blobs. Each blob that stays keeps its reason.
    #[must_use]
    pub fn with_blobs(&self, blobs: AbsentSet) -> Self {
        let mut refused = Arc::clone(&self.refused);
        if refused.keys().any(|id| !blobs.contains(id)) {
            Arc::make_mut(&mut refused).retain(|id, _| blobs.contains(id));
        }
        Self {
            blobs: Arc::new(blobs),
            refused,
            ..self.clone()
        }
    }

    /// The record without the blobs that the packs have.
    fn encode_without(&self, indexes: &[Arc<File>]) -> Result<EncodedRecord, WalError> {
        let ids = self.blobs.as_slice().iter().copied();
        let absent = ids.filter(|id| !indexes.iter().any(|i| i.lookup(id).is_some()));
        let blobs = AbsentSet::from_unsorted(absent.collect());
        let removed = self.blobs.len() - blobs.len();
        let mut encoded = self.with_blobs(blobs).encode()?;
        encoded.removed = removed;
        Ok(encoded)
    }
}

/// An older binary would drop these fields, so it must refuse the record.
fn needs_last_version(range: &ContentRange) -> bool {
    range.no_contents || !range.more_starts.is_empty()
}

fn encode_refused(blobs: &AbsentSet, refused: &Refusals) -> Result<Vec<RefusedBlob>, String> {
    if refused.is_empty() {
        return Ok(Vec::new());
    }
    let mut message = Vec::with_capacity(refused.len());
    for (index, id) in (0..).zip(blobs.as_slice()) {
        if let Some(refusal) = refused.get(id) {
            let reason = match refusal.reason {
                RefusalReason::TooLarge => v1::RefusalReason::TooLarge,
                RefusalReason::Binary => v1::RefusalReason::Binary,
            };
            message.push(RefusedBlob {
                index,
                reason: reason.into(),
                size: refusal.size,
            });
        }
    }
    if message.len() != refused.len() {
        return Err("a refused blob that is not in the record".into());
    }
    Ok(message)
}

/// `ids` has the order of the message.
fn decode_refused(ids: &[ObjectId], message: &[RefusedBlob]) -> Result<Refusals, String> {
    let next = message.iter().skip(1);
    if message.iter().zip(next).any(|(a, b)| a.index >= b.index) {
        return Err("the refused blobs are not sorted and unique".into());
    }
    let refusal = |blob: &RefusedBlob| {
        let index = usize::try_from(blob.index).ok();
        let id = index.and_then(|index| ids.get(index));
        let id = id.ok_or("a refused blob after the last object ID")?;
        let reason = match v1::RefusalReason::try_from(blob.reason) {
            Ok(v1::RefusalReason::TooLarge) => RefusalReason::TooLarge,
            Ok(v1::RefusalReason::Binary) => RefusalReason::Binary,
            _ => return Err("a refused blob with an unknown reason"),
        };
        let size = blob.size;
        Ok((*id, Refusal { reason, size }))
    };
    let refused = message.iter().map(refusal).collect::<Result<_, _>>()?;
    Ok(refused)
}

impl RepoHandle {
    /// The record that `manifest` names, or `None` for a repository without one. An
    /// error means that nobody knows which blobs can be absent: stop without a change.
    pub async fn load_absent(
        &self,
        manifest: &Manifest,
    ) -> Result<Option<Arc<AbsentRecord>>, WalError> {
        let Some(descriptor) = manifest.absent_blobs.clone() else {
            return Ok(None);
        };
        let key = descriptor.key.clone();
        let corrupt =
            |reason: &str| WalError::Corrupt(format!("absent-blob record {key}: {reason}"));
        if descriptor.seq > manifest.head_seq {
            return Err(corrupt("its log entry is after the head"));
        }
        let known = self.absent.lock().clone();
        if let Some((_, record)) = known.filter(|(known, _)| *known == key) {
            return Ok(Some(record));
        }
        if descriptor.size > MAX_RECORD_BYTES {
            return Err(corrupt("larger than the limit"));
        }
        let Some((_, bytes)) = self.store.get_bytes(&key).await? else {
            return Err(corrupt("the object is missing"));
        };
        let format = manifest.object_format.clone();
        let decoded = blocking(move || AbsentRecord::decode(&bytes, &descriptor, &format)).await?;
        let record = Arc::new(decoded.map_err(|reason| corrupt(&reason))?);
        *self.absent.lock() = Some((key.clone(), record.clone()));
        Ok(Some(record))
    }

    pub(crate) fn remember_absent(&self, encoded: &EncodedRecord) {
        *self.absent.lock() = Some((encoded.key.clone(), encoded.record.clone()));
    }
}

/// The record during one attempt of a batch. Without a record in the manifest and
/// without an update it does no work.
#[derive(Default)]
pub(crate) struct AbsentBatch {
    current: Option<String>,
    /// The contents rule of the manifest.
    rule: Arc<ContentsConfig>,
    /// The manifest names marks for unused contents.
    marked: bool,
    /// Live packs that are newer than the base of an update.
    live: Vec<(u64, Arc<File>)>,
    /// The packs of the batch, by checksum.
    own: HashMap<String, Arc<File>>,
    landed: Vec<Arc<File>>,
    changed: Option<EncodedRecord>,
}

impl AbsentBatch {
    /// The caller has no log slot yet, so an error leaves nothing in the store.
    pub(crate) async fn prepare(
        handle: &RepoHandle,
        manifest: &Manifest,
        batch: &[PublishRequest],
    ) -> Result<Self, WalError> {
        let mut state = Self {
            current: manifest.absent_blobs.as_ref().map(|r| r.key.clone()),
            marked: manifest.unused_blobs.is_some(),
            ..Self::default()
        };
        let brings = |req: &PublishRequest| req.pack.is_some() || req.absent.is_some();
        if batch.iter().any(brings) {
            state.rule = handle.contents_for(manifest)?;
        }
        let updates = batch.iter().filter_map(|req| req.absent.as_ref());
        let usable = updates.filter(|update| update.base_key == state.current);
        let Some(base_seq) = usable.map(|update| update.base_seq).min() else {
            return Ok(state);
        };
        for held in batch.iter().filter_map(|req| req.pack.as_ref()) {
            let descriptor = pack_ref_from_ingested(&held.pack, 0);
            let index = open_index(handle, held.pack.idx_path.clone(), &descriptor).await?;
            state.own.insert(descriptor.checksum, index);
        }
        let newer = manifest.packs.iter().filter(|pack| pack.seq > base_seq);
        let newer: Vec<PackRef> = newer.cloned().collect();
        if !newer.is_empty() {
            // `load` deletes each cached index that the second list does not name.
            let loaded = crate::index_cache::load(
                &handle.store,
                handle.local.path(),
                &newer,
                &manifest.packs,
                handle.local.object_format().kind(),
                &Reporter::for_repo(handle.progress.clone()),
            )
            .await?;
            let loaded = loaded
                .into_iter()
                .map(|(p, index)| (p.seq, Arc::new(index)));
            state.live = loaded.collect();
        }
        Ok(state)
    }

    /// Whether the request does not know the contents rule or the record that applies
    /// to it. A pack without an update is such a request: nobody compared it with them.
    pub(crate) fn conflicts(&self, req: &PublishRequest) -> bool {
        let tested = match &req.absent {
            Some(update) => update.rule == self.rule,
            None => req.pack.is_none() || !self.rule.is_on(),
        };
        if !tested {
            return true;
        }
        match &req.absent {
            Some(update) => update.base_key != self.current || self.changed.is_some(),
            None => req.pack.is_some() && (self.current.is_some() || self.changed.is_some()),
        }
    }

    /// Accepts a request without a conflict. Returns whether it changes the record.
    /// At most one request of an attempt does, because each later one conflicts.
    pub(crate) async fn apply(&mut self, req: &PublishRequest) -> Result<bool, WalError> {
        let own = req.pack.as_ref().map(|held| held.pack.checksum.to_string());
        self.landed
            .extend(own.and_then(|id| self.own.get(&id).cloned()));
        let Some(update) = &req.absent else {
            return Ok(false);
        };
        // A blob can arrive without a change of the key: the current record does not
        // name it, but this update still does.
        let newer = self.live.iter().filter(|(seq, _)| *seq > update.base_seq);
        let mut indexes: Vec<Arc<File>> = newer.map(|(_, index)| index.clone()).collect();
        indexes.extend(self.landed.iter().cloned());
        let record = update.record.clone();
        let encoded = blocking(move || record.encode_without(&indexes)).await??;
        if self.current.as_ref() == Some(&encoded.key) {
            return Ok(false);
        }
        // With a rule or with marks, each push has an update. The first record waits for
        // its first blob.
        let new = &encoded.record;
        let empty = new.blobs.is_empty() && new.ranges.is_empty() && new.paths.is_empty();
        if (self.rule.is_on() || self.marked) && self.current.is_none() && empty {
            return Ok(false);
        }
        self.changed = Some(encoded);
        Ok(true)
    }

    pub(crate) fn changed(&self) -> Option<&EncodedRecord> {
        self.changed.as_ref()
    }
}

/// Takes the blobs of one pack out of the record, for a publisher without a batch.
pub(crate) struct PackRemoval {
    idx_path: PathBuf,
    pack: PackRef,
    index: Option<Arc<File>>,
    uploaded: Option<String>,
}

impl PackRemoval {
    pub(crate) fn new(idx_path: PathBuf, pack: PackRef) -> Self {
        Self {
            idx_path,
            pack,
            index: None,
            uploaded: None,
        }
    }

    /// The new record for this generation, already in the store, or `None` if the
    /// record does not change. Call it before the slot claim: an error then leaves
    /// no log segment.
    pub(crate) async fn apply(
        &mut self,
        handle: &RepoHandle,
        manifest: &Manifest,
    ) -> Result<Option<EncodedRecord>, WalError> {
        let Some(record) = handle.load_absent(manifest).await? else {
            return Ok(None);
        };
        let index = match &self.index {
            Some(index) => index.clone(),
            None => open_index(handle, self.idx_path.clone(), &self.pack).await?,
        };
        self.index = Some(index.clone());
        let encoded = blocking(move || record.encode_without(&[index])).await??;
        if encoded.removed == 0 {
            return Ok(None);
        }
        if self.uploaded.as_ref() != Some(&encoded.key) {
            put_snapshot(&handle.store, &encoded.key, encoded.bytes.clone()).await?;
            self.uploaded = Some(encoded.key.clone());
        }
        Ok(Some(encoded))
    }
}

async fn open_index(
    handle: &RepoHandle,
    path: PathBuf,
    pack: &PackRef,
) -> Result<Arc<File>, WalError> {
    let hash = handle.local.object_format().kind();
    let pack = pack.clone();
    let index = blocking(move || verified_index(&path, &pack, hash)).await??;
    Ok(Arc::new(index))
}

pub(crate) fn hash_kind(object_format: &str) -> Result<gix_hash::Kind, String> {
    match object_format {
        "sha1" => Ok(gix_hash::Kind::Sha1),
        "sha256" => Ok(gix_hash::Kind::Sha256),
        _ => Err("unknown object format".into()),
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, WalError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| task_failed(e).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "https://host.example/hidden-part";

    fn id(n: u8) -> ObjectId {
        ObjectId::from_bytes_or_panic(&[n; 20])
    }

    fn range(name: &str) -> ContentRange {
        ContentRange {
            name: name.into(),
            content_from: id(9).to_string(),
            ..Default::default()
        }
    }

    fn record() -> AbsentRecord {
        AbsentRecord {
            object_format: "sha1".into(),
            blobs: Arc::new(AbsentSet::from_unsorted(vec![id(2), id(1)])),
            refused: Arc::default(),
            ranges: vec![range("refs/heads/b"), range("refs/heads/a")],
            paths: vec!["docs/**".into()],
        }
    }

    fn refusal(reason: RefusalReason, size: u64) -> Refusal {
        Refusal { reason, size }
    }

    /// Four blobs, two of them with a reason.
    fn refused_record() -> AbsentRecord {
        let refused = Refusals::from([
            (id(4), refusal(RefusalReason::Binary, 0)),
            (id(2), refusal(RefusalReason::TooLarge, u64::MAX)),
        ]);
        AbsentRecord {
            blobs: Arc::new(AbsentSet::from_unsorted((1..=4).map(id).collect())),
            refused: Arc::new(refused),
            ..record()
        }
    }

    fn message() -> AbsentBlobs {
        let encoded = record().encode().unwrap();
        AbsentBlobs::decode(encoded.bytes.as_slice()).unwrap()
    }

    /// Decodes a message whose descriptor is correct for its bytes.
    fn decode(message: &AbsentBlobs) -> Result<AbsentRecord, String> {
        let bytes = message.encode_to_vec();
        let descriptor = AbsentBlobsRef {
            key: keys::absent_blobs_key(&bytes),
            count: (message.oids.len() / 20) as u64,
            size: bytes.len() as u64,
            seq: 1,
            deleted_revision: 0,
        };
        AbsentRecord::decode(&bytes, &descriptor, "sha1")
    }

    /// The keys are from the version without `no_contents`.
    #[test]
    fn a_record_without_the_new_field_keeps_its_key() {
        let plain = "87a0cad316281e2ce5586fd733fd27760cb232df9b922b96def41126eaf07aa2";
        let refused = "6cde386eba00dea1ae625c12f80916365306bdd843e84af26ffe98a3f54fc951";
        for (record, hash) in [(record(), plain), (refused_record(), refused)] {
            let encoded = record.encode().unwrap();
            assert_eq!(encoded.key, format!("absent/{hash}.pb"));
        }
    }

    #[test]
    fn only_a_range_without_contents_needs_the_third_version() {
        for mut record in [record(), refused_record()] {
            record.ranges[0].no_contents = true;
            assert!(record.encode().is_err());
            record.ranges[0].content_from.clear();
            record.ranges.sort_by(|a, b| a.name.cmp(&b.name));
            let encoded = record.encode().unwrap();
            let good = AbsentBlobs::decode(encoded.bytes.as_slice()).unwrap();
            assert_eq!(good.version, 3);
            assert_eq!(decode(&good).unwrap(), record);
            for version in [1, 2] {
                let error = decode(&AbsentBlobs {
                    version,
                    ..good.clone()
                })
                .unwrap_err();
                assert!(error.contains("does not agree"), "{error}");
            }
        }
        let error = decode(&AbsentBlobs {
            version: 3,
            ..message()
        })
        .unwrap_err();
        assert!(error.contains("does not agree"), "{error}");
    }

    #[test]
    fn more_than_one_start_needs_the_third_version_and_one_order() {
        let with = |starts: &[u8]| {
            let mut record = record();
            record.ranges.sort_by(|a, b| a.name.cmp(&b.name));
            record.ranges[0].more_starts = starts.iter().map(|n| id(*n).to_string()).collect();
            record
        };
        let good = with(&[10, 11]);
        let bytes = good.encode().unwrap().bytes;
        let message = AbsentBlobs::decode(bytes.as_slice()).unwrap();
        assert_eq!(message.version, 3);
        assert_eq!(decode(&message).unwrap(), good);
        let starts: Vec<_> = good.ranges[0].starts().collect();
        assert_eq!(starts, [9, 10, 11].map(|n| id(n).to_string()));
        for version in [1, 2] {
            let error = decode(&AbsentBlobs {
                version,
                ..message.clone()
            });
            assert!(error.unwrap_err().contains("does not agree"));
        }

        // `content_from` is 9.
        for wrong in [&[8][..], &[9], &[11, 10], &[10, 10]] {
            let error = with(wrong).encode().unwrap_err().to_string();
            assert!(error.contains("starts are not sorted"), "{error}");
        }
        let mut name = with(&[]);
        name.ranges[0].more_starts = vec!["main".into()];
        let error = name.encode().unwrap_err().to_string();
        assert!(error.contains("not an object ID"), "{error}");
        let mut without = with(&[10]);
        without.ranges[0].no_contents = true;
        without.ranges[0].content_from.clear();
        let error = without.encode().unwrap_err().to_string();
        assert!(error.contains("without contents"), "{error}");
    }

    #[test]
    fn equal_content_has_one_key() {
        let encoded = record().encode().unwrap();
        let mut other = record();
        other.ranges.reverse();
        assert_eq!(encoded.key, other.encode().unwrap().key);

        let descriptor = encoded.descriptor(7, None);
        assert_eq!((descriptor.count, descriptor.seq), (2, 7));
        let decoded = AbsentRecord::decode(&encoded.bytes, &descriptor, "sha1").unwrap();
        assert_eq!(decoded, *encoded.record);
        assert_eq!(decoded.ranges[0].name, "refs/heads/a");
        assert_eq!(decoded.blobs.as_slice(), [id(1), id(2)]);
    }

    #[test]
    fn only_a_refused_blob_needs_the_second_version() {
        let old = message();
        assert_eq!((old.version, old.refused.len()), (1, 0));
        assert!(decode(&old).unwrap().refused.is_empty());

        let encoded = refused_record().encode().unwrap();
        let new = AbsentBlobs::decode(encoded.bytes.as_slice()).unwrap();
        let entries: Vec<_> = new.refused.iter().map(|r| (r.index, r.reason)).collect();
        assert_eq!((new.version, entries), (2, vec![(1, 1), (3, 2)]));
        assert_eq!(decode(&new).unwrap(), *encoded.record);

        let blobs = |ids: &[u8]| AbsentSet::from_unsorted(ids.iter().copied().map(id).collect());
        let one = refused_record().with_blobs(blobs(&[1, 4]));
        let binary = refusal(RefusalReason::Binary, 0);
        assert_eq!(*one.refused, Refusals::from([(id(4), binary)]));
        assert_eq!(one.encode().unwrap().record.blobs.len(), 2);
        let none = refused_record().with_blobs(blobs(&[1, 3]));
        let bytes = none.encode().unwrap().bytes;
        assert_eq!(AbsentBlobs::decode(bytes.as_slice()).unwrap().version, 1);
    }

    #[test]
    fn wrong_refused_blobs_are_refused() {
        type Change = fn(&mut AbsentBlobs);
        let cases: [(&str, Change); 9] = [
            ("does not agree", |m| m.version = 1),
            ("does not agree", |m| m.refused.clear()),
            ("unsupported version 4", |m| m.version = 4),
            ("after the last", |m| m.refused[1].index = 4),
            ("after the last", |m| m.refused[1].index = u32::MAX),
            ("not sorted and unique", |m| m.refused.reverse()),
            ("not sorted and unique", |m| {
                m.refused[1].index = m.refused[0].index;
            }),
            ("unknown reason", |m| m.refused[0].reason = 0),
            ("unknown reason", |m| m.refused[0].reason = 3),
        ];
        let bytes = refused_record().encode().unwrap().bytes;
        let good = AbsentBlobs::decode(bytes.as_slice()).unwrap();
        for (reason, change) in cases {
            let mut wrong = good.clone();
            change(&mut wrong);
            let error = decode(&wrong).unwrap_err();
            assert!(error.contains(reason), "{reason}: {error}");
        }
    }

    #[test]
    fn wrong_bytes_or_descriptor_are_refused() {
        let encoded = record().encode().unwrap();
        let good = encoded.descriptor(1, None);
        let decode = |bytes: &[u8], descriptor: &AbsentBlobsRef| {
            AbsentRecord::decode(bytes, descriptor, "sha1").unwrap_err()
        };
        let mut wrong = good.clone();
        wrong.size += 1;
        assert!(decode(&encoded.bytes, &wrong).contains("size"));
        let mut wrong = good.clone();
        wrong.count += 1;
        assert!(decode(&encoded.bytes, &wrong).contains("count"));
        let mut damaged = encoded.bytes.clone();
        damaged[8] ^= 1;
        assert!(decode(&damaged, &good).contains("does not give the key"));
        let garbage = AbsentBlobsRef {
            key: keys::absent_blobs_key(&[0xff]),
            size: 1,
            ..good
        };
        assert!(!decode(&[0xff], &garbage).is_empty());
    }

    #[test]
    fn wrong_messages_are_refused() {
        type Change = fn(&mut AbsentBlobs);
        assert!(decode(&message()).is_ok());
        let cases: [(&str, Change); 14] = [
            ("unsupported version 4", |m| m.version = 4),
            ("another object format", |m| {
                m.object_format = "sha256".into();
            }),
            ("wrong length", |m| m.oids = vec![1; 21].into()),
            ("not sorted and unique", |m| {
                m.oids = [[2; 20], [1; 20]].concat().into();
            }),
            ("not sorted and unique", |m| m.oids = vec![1; 40].into()),
            ("ranges are not sorted", |m| m.ranges.reverse()),
            ("ranges are not sorted", |m| {
                m.ranges[1] = m.ranges[0].clone();
            }),
            ("`content_from`", |m| m.ranges[1].content_from.clear()),
            ("only one of", |m| m.ranges[1].fetched = id(3).to_string()),
            ("only one of", |m| m.ranges[1].remote = SECRET.into()),
            ("`fetched` is not", |m| {
                m.ranges[1].fetched = "main".into();
                m.ranges[1].remote = SECRET.into();
            }),
            ("control character", |m| {
                m.ranges[1].fetched = id(3).to_string();
                m.ranges[1].remote = format!("{SECRET}\n");
            }),
            ("too long", |m| {
                m.ranges[1].fetched = id(3).to_string();
                m.ranges[1].remote = SECRET.repeat(100);
            }),
            ("path pattern 1", |m| m.paths = vec!["/hidden-part".into()]),
        ];
        for (reason, change) in cases {
            let mut wrong = message();
            change(&mut wrong);
            let error = decode(&wrong).unwrap_err();
            assert!(error.contains(reason), "{reason}: {error}");
            assert!(!error.contains("hidden-part"), "{error}");
        }
    }

    #[test]
    fn the_writer_refuses_what_a_reader_refuses() {
        type Change = fn(&mut AbsentRecord);
        let cases: [(&str, Change); 6] = [
            ("unknown object format", |r| r.object_format = "md5".into()),
            ("wrong length", |r| {
                let long = ObjectId::null(gix_hash::Kind::Sha256);
                r.blobs = Arc::new(AbsentSet::from_unsorted(vec![long]));
            }),
            ("ranges are not sorted", |r| {
                r.ranges = vec![range("a"), range("a")];
            }),
            ("only one of", |r| r.ranges[0].remote = SECRET.into()),
            ("not in the record", |r| {
                let binary = refusal(RefusalReason::Binary, 1);
                r.refused = Arc::new(Refusals::from([(id(3), binary)]));
            }),
            ("path pattern 1", |r| r.paths = vec!["/hidden-part".into()]),
        ];
        for (reason, change) in cases {
            let mut wrong = record();
            change(&mut wrong);
            let Err(WalError::Invalid(error)) = wrong.encode() else {
                panic!("{reason}: accepted");
            };
            assert!(error.contains(reason), "{reason}: {error}");
            assert!(!error.contains("hidden-part"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_panic_in_a_record_task_has_a_fixed_text() {
        let work = || -> () { panic!("private text") };
        let error = blocking(work).await.unwrap_err().to_string();
        assert_eq!(error, "task panicked");
    }

    #[tokio::test]
    async fn the_size_limit_comes_before_the_read() {
        let cache = tempfile::tempdir().unwrap();
        let mut cfg = walgit_config::Config::default();
        cfg.cache.dir = cache.path().to_path_buf();
        cfg.store.bucket = "test".into();
        let store = walgit_store::memory::MemoryStore::shared();
        let registry = crate::Registry::new(store, Arc::new(cfg));
        let repo = walgit_git::RepoId::new("test", "limit").unwrap();
        let format = walgit_git::ObjectFormat::Sha1;
        let handle = registry.create(&repo, format).await.unwrap();

        let mut manifest = (*handle.manifest()).clone();
        for (size, reason) in [
            (MAX_RECORD_BYTES + 1, "larger than the limit"),
            (MAX_RECORD_BYTES, "the object is missing"),
        ] {
            manifest.absent_blobs = Some(AbsentBlobsRef {
                key: keys::absent_blobs_key(&[]),
                size,
                ..Default::default()
            });
            let error = handle.load_absent(&manifest).await.unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        }
    }
}
