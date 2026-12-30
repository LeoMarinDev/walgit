//! The marks of the present blobs that no ref needs. A mark changes no read. The object is
//! immutable and content-addressed; only a manifest CAS gives it authority.
use std::collections::BTreeMap;
use std::sync::Arc;

use gix_hash::ObjectId;
use prost::Message;
use prost_types::Timestamp;
use walgit_git::AbsentSet;
use walgit_proto::keys;
use walgit_proto::v1::{Manifest, UnusedBlobs, UnusedBlobsRef, UnusedGroup};
use walgit_store::ObjectStoreExt;

use crate::absent::{blocking, hash_kind};
use crate::{RepoHandle, WalError};

const MARKS_VERSION: u32 = 1;
/// About 13 million SHA-1 IDs.
const MAX_MARKS_BYTES: u64 = 256 * 1024 * 1024;
const NANOS_PER_SECOND: i32 = 1_000_000_000;

/// Seconds and nanoseconds, in the order of time.
type Time = (i64, i32);

/// The marked blobs, each with the time from which no ref needed it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkedSet {
    /// Strictly ascending by ID.
    marks: Vec<(ObjectId, Time)>,
}

impl MarkedSet {
    /// An ID that occurs more than one time keeps its oldest time.
    pub fn new(marks: impl IntoIterator<Item = (ObjectId, Timestamp)>) -> Self {
        let marks = marks.into_iter();
        let mut marks: Vec<_> = marks.map(|(id, at)| (id, (at.seconds, at.nanos))).collect();
        marks.sort_unstable();
        marks.dedup_by_key(|(id, _)| *id);
        Self { marks }
    }

    pub fn len(&self) -> usize {
        self.marks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.marks.is_empty()
    }

    pub fn ids(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.marks.iter().map(|(id, _)| *id)
    }

    /// The time of the mark, or `None` for a blob without a mark.
    pub fn unused_at(&self, id: &ObjectId) -> Option<Timestamp> {
        let index = self.marks.binary_search_by_key(id, |(id, _)| *id).ok()?;
        let (seconds, nanos) = self.marks.get(index)?.1;
        Some(Timestamp { seconds, nanos })
    }

    pub fn oldest(&self) -> Option<Timestamp> {
        let (seconds, nanos) = self.marks.iter().map(|(_, at)| *at).min()?;
        Some(Timestamp { seconds, nanos })
    }

    /// The marks whose blob is not in `needed`.
    #[must_use]
    pub fn without(&self, needed: &AbsentSet) -> Self {
        let kept = self.marks.iter().filter(|(id, _)| !needed.contains(id));
        Self {
            marks: kept.copied().collect(),
        }
    }

    /// Equal content gives equal bytes and thus an equal key.
    pub(crate) fn encode(self: Arc<Self>, object_format: &str) -> Result<EncodedMarks, WalError> {
        let invalid = |reason: &str| WalError::Invalid(format!("unused-blob marks: {reason}"));
        let hash = hash_kind(object_format).map_err(|e| invalid(&e))?;
        let mut groups: BTreeMap<Time, Vec<u8>> = BTreeMap::new();
        for (id, at) in &self.marks {
            if id.kind() != hash {
                return Err(invalid("an object ID with a wrong length"));
            }
            if !(0..NANOS_PER_SECOND).contains(&at.1) {
                return Err(invalid("a wrong time"));
            }
            groups.entry(*at).or_default().extend(id.as_slice());
        }
        let groups = groups.into_iter().map(|((seconds, nanos), oids)| {
            let unused_at = Some(Timestamp { seconds, nanos });
            let oids = oids.into();
            UnusedGroup { unused_at, oids }
        });
        let message = UnusedBlobs {
            version: MARKS_VERSION,
            object_format: object_format.to_owned(),
            groups: groups.collect(),
        };
        if message.encoded_len() as u64 > MAX_MARKS_BYTES {
            return Err(WalError::TooManyMarks);
        }
        let bytes = message.encode_to_vec();
        Ok(EncodedMarks {
            key: keys::unused_blobs_key(&bytes),
            bytes,
            marks: self,
        })
    }

    fn decode(
        bytes: &[u8],
        descriptor: &UnusedBlobsRef,
        object_format: &str,
    ) -> Result<Self, String> {
        if bytes.len() as u64 != descriptor.size {
            return Err("another size than its descriptor".into());
        }
        if keys::unused_blobs_key(bytes) != descriptor.key {
            return Err("the content does not give the key".into());
        }
        let message = UnusedBlobs::decode(bytes).map_err(|e| e.to_string())?;
        if message.version != MARKS_VERSION {
            return Err(format!("unsupported version {}", message.version));
        }
        if message.object_format != object_format {
            return Err("another object format".into());
        }
        let id_len = hash_kind(object_format)?.len_in_bytes();
        let mut marks = Vec::new();
        let mut last: Option<Time> = None;
        for group in &message.groups {
            let at = group.unused_at.as_ref().ok_or("a group without a time")?;
            let at = (at.seconds, at.nanos);
            if !(0..NANOS_PER_SECOND).contains(&at.1) {
                return Err("a wrong time".into());
            }
            if last.is_some_and(|last| last >= at) {
                return Err("the groups are not sorted and unique".into());
            }
            last = Some(at);
            if group.oids.is_empty() || !group.oids.len().is_multiple_of(id_len) {
                return Err("a group with a wrong length".into());
            }
            let raw = || group.oids.chunks_exact(id_len);
            if raw().zip(raw().skip(1)).any(|(a, b)| a >= b) {
                return Err("the object IDs are not sorted and unique".into());
            }
            for id in raw() {
                let id = gix_hash::oid::try_from_bytes(id).map_err(|e| e.to_string())?;
                marks.push((id.to_owned(), at));
            }
        }
        marks.sort_unstable();
        let next = marks.iter().skip(1);
        if marks.iter().zip(next).any(|((a, _), (b, _))| a == b) {
            return Err("an object ID in two groups".into());
        }
        if marks.is_empty() || marks.len() as u64 != descriptor.count {
            return Err("another count than its descriptor".into());
        }
        Ok(Self { marks })
    }
}

/// The bytes of one version of the marks, ready for the store and the manifest.
#[derive(Debug)]
pub(crate) struct EncodedMarks {
    pub(crate) key: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) marks: Arc<MarkedSet>,
}

impl EncodedMarks {
    /// The descriptor that replaces `current`. Its revision never goes back.
    pub(crate) fn descriptor(&self, current: Option<&UnusedBlobsRef>) -> UnusedBlobsRef {
        UnusedBlobsRef {
            key: self.key.clone(),
            count: self.marks.len() as u64,
            size: self.bytes.len() as u64,
            marked_revision: current.map_or(0, |marks| marks.marked_revision),
        }
    }
}

/// The marked blobs that the changed refs of a request need.
#[derive(Clone, Debug)]
pub enum Needs {
    /// The request sets no ref and no range.
    None,
    /// Exactly calculated, or a larger set.
    Ids(Arc<AbsentSet>),
    /// Not calculated. The publisher removes all marks.
    Unknown,
}

/// Marks each blob of `unused` and removes each other mark.
#[derive(Clone, Debug)]
pub struct MarkRequest {
    /// `Manifest.content_state` for which the caller collected its refs. An equal number
    /// proves that no ref, no range and no mark changed.
    pub state: u64,
    pub unused: Arc<AbsentSet>,
}

/// The marks during one attempt of a batch. Without marks in the manifest it does no work.
#[derive(Default)]
pub(crate) struct MarksBatch {
    marked_revision: u64,
    deleted_revision: u64,
    current: Option<Arc<MarkedSet>>,
    changed: bool,
    /// A request of this attempt added a mark.
    added: bool,
    /// The number of the manifest, or `None` after an accepted request of this attempt.
    state: Option<u64>,
}

impl MarksBatch {
    pub(crate) async fn prepare(
        handle: &RepoHandle,
        manifest: &Manifest,
    ) -> Result<Self, WalError> {
        let (marks, record) = (&manifest.unused_blobs, &manifest.absent_blobs);
        Ok(Self {
            marked_revision: marks.as_ref().map_or(0, |marks| marks.marked_revision),
            deleted_revision: record.as_ref().map_or(0, |record| record.deleted_revision),
            current: handle.load_unused(manifest).await?,
            changed: false,
            added: false,
            state: Some(manifest.content_state).filter(|state| *state > 0),
        })
    }

    /// Whether the refs, the ranges and the marks are those of the caller.
    pub(crate) fn knows(&self, mark: &MarkRequest) -> bool {
        self.state == Some(mark.state)
    }

    /// The accepted request changes a ref, a range or the marks.
    pub(crate) fn state_changes(&mut self) {
        self.state = None;
    }

    /// Replaces the marks. An old mark keeps its time. A delete after the calculation of
    /// `mark` is a conflict, so each blob of it is still present.
    pub(crate) fn replace(&mut self, mark: &MarkRequest) {
        let now = walgit_proto::time::now();
        let old = |id: &ObjectId| self.current.as_ref().and_then(|marks| marks.unused_at(id));
        let unused = mark.unused.as_slice().iter();
        let mut added = false;
        let marks = MarkedSet::new(unused.map(|id| {
            let old = old(id);
            added |= old.is_none();
            (*id, old.unwrap_or(now))
        }));
        let before = self.current.as_ref().map_or(0, |marks| marks.len());
        // Without a new mark, an equal count proves equal marks.
        if added || marks.len() != before {
            self.changed = true;
            self.current = Some(Arc::new(marks));
        }
        if added {
            self.added = true;
            // Each later writer of this attempt tested its objects before these marks.
            self.marked_revision = u64::MAX;
        }
    }

    /// The descriptor for the manifest with this revision.
    pub(crate) fn descriptor(
        &self,
        marks: &EncodedMarks,
        current: Option<&UnusedBlobsRef>,
        revision: u64,
    ) -> UnusedBlobsRef {
        let mut next = marks.descriptor(current);
        if self.added {
            next.marked_revision = revision;
        }
        next
    }

    /// Whether a request that sets a ref or a range tested its objects before the last new
    /// mark or the last delete. Without a base, nobody knows it after a delete.
    pub(crate) fn conflicts(&self, base_revision: Option<u64>) -> bool {
        base_revision.map_or(self.deleted_revision > 0, |base| {
            self.marked_revision.max(self.deleted_revision) > base
        })
    }

    /// Returns whether a mark goes away. The caller must then write a manifest, also for a
    /// request that changes nothing else.
    pub(crate) fn apply(&mut self, needs: &Needs) -> bool {
        let Some(current) = &self.current else {
            return false;
        };
        let kept = match needs {
            Needs::None => return false,
            Needs::Ids(ids) => current.without(ids),
            Needs::Unknown => MarkedSet::default(),
        };
        let removes = kept.len() < current.len();
        if removes {
            self.changed = true;
            self.current = Some(Arc::new(kept));
        }
        removes
    }

    /// The marks for the next manifest: the outer `None` for no change, the inner one if
    /// no mark is left.
    pub(crate) async fn changed(
        &self,
        object_format: &str,
    ) -> Result<Option<Option<EncodedMarks>>, WalError> {
        if !self.changed {
            return Ok(None);
        }
        let Some(marks) = self.current.clone().filter(|marks| !marks.is_empty()) else {
            return Ok(Some(None));
        };
        let format = object_format.to_owned();
        let encoded = blocking(move || marks.encode(&format)).await??;
        Ok(Some(Some(encoded)))
    }
}

impl RepoHandle {
    /// The marks that `manifest` names, or `None` if no blob has a mark.
    pub async fn load_unused(
        &self,
        manifest: &Manifest,
    ) -> Result<Option<Arc<MarkedSet>>, WalError> {
        let Some(descriptor) = manifest.unused_blobs.clone() else {
            return Ok(None);
        };
        let key = descriptor.key.clone();
        let corrupt =
            |reason: &str| WalError::Corrupt(format!("unused-blob marks {key}: {reason}"));
        let known = self.unused.lock().clone();
        if let Some((_, marks)) = known.filter(|(known, _)| *known == key) {
            return Ok(Some(marks));
        }
        if descriptor.size > MAX_MARKS_BYTES {
            return Err(corrupt("larger than the limit"));
        }
        let Some((_, bytes)) = self.store.get_bytes(&key).await? else {
            return Err(corrupt("the object is missing"));
        };
        let format = manifest.object_format.clone();
        let decoded = blocking(move || MarkedSet::decode(&bytes, &descriptor, &format)).await?;
        let marks = Arc::new(decoded.map_err(|reason| corrupt(&reason))?);
        *self.unused.lock() = Some((key.clone(), marks.clone()));
        Ok(Some(marks))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> ObjectId {
        ObjectId::from_bytes_or_panic(&[n; 20])
    }

    fn at(seconds: i64) -> Timestamp {
        Timestamp { seconds, nanos: 5 }
    }

    fn marks() -> Arc<MarkedSet> {
        Arc::new(MarkedSet::new([
            (id(3), at(1)),
            (id(1), at(2)),
            (id(2), at(1)),
            (id(1), at(9)),
        ]))
    }

    /// Decodes a message whose descriptor is correct for its bytes.
    fn decode(message: &UnusedBlobs) -> Result<MarkedSet, String> {
        let bytes = message.encode_to_vec();
        let ids: usize = message.groups.iter().map(|g| g.oids.len() / 20).sum();
        let descriptor = UnusedBlobsRef {
            key: keys::unused_blobs_key(&bytes),
            count: ids as u64,
            size: bytes.len() as u64,
            marked_revision: 1,
        };
        MarkedSet::decode(&bytes, &descriptor, "sha1")
    }

    #[test]
    fn the_file_has_each_mark_one_time_with_its_oldest_time() {
        let encoded = marks().encode("sha1").unwrap();
        let message = UnusedBlobs::decode(encoded.bytes.as_slice()).unwrap();
        assert_eq!(message.groups.len(), 2);
        let decoded = decode(&message).unwrap();
        assert_eq!(decoded, *marks());
        assert_eq!(decoded.unused_at(&id(1)), Some(at(2)));
        assert_eq!(
            (decoded.unused_at(&id(4)), decoded.oldest()),
            (None, Some(at(1)))
        );
        assert!(marks().encode("sha256").is_err());
    }

    #[test]
    fn a_new_descriptor_keeps_the_revision() {
        let encoded = marks().encode("sha1").unwrap();
        let first = encoded.descriptor(None);
        assert_eq!((first.count, first.marked_revision), (3, 0));
        let old = UnusedBlobsRef {
            marked_revision: 7,
            ..first
        };
        assert_eq!(encoded.descriptor(Some(&old)).marked_revision, 7);
    }

    #[test]
    fn wrong_messages_are_refused() {
        type Change = fn(&mut UnusedBlobs);
        let bytes = marks().encode("sha1").unwrap().bytes;
        let good = UnusedBlobs::decode(bytes.as_slice()).unwrap();
        let cases: [(&str, Change); 9] = [
            ("unsupported version 2", |m| m.version = 2),
            ("another object format", |m| {
                m.object_format = "sha256".into();
            }),
            ("without a time", |m| m.groups[0].unused_at = None),
            ("a wrong time", |m| {
                m.groups[0].unused_at = Some(Timestamp {
                    seconds: 1,
                    nanos: -1,
                });
            }),
            ("groups are not sorted", |m| m.groups.reverse()),
            ("wrong length", |m| m.groups[0].oids = vec![1; 21].into()),
            ("IDs are not sorted", |m| {
                m.groups[0].oids = vec![1; 40].into();
            }),
            ("in two groups", |m| m.groups[0].oids = vec![1; 20].into()),
            ("another count", |m| m.groups.clear()),
        ];
        for (reason, change) in cases {
            let mut wrong = good.clone();
            change(&mut wrong);
            let error = decode(&wrong).unwrap_err();
            assert!(error.contains(reason), "{reason}: {error}");
        }
    }

    #[test]
    fn only_a_base_after_the_last_mark_and_delete_is_current() {
        let state = |marked_revision, deleted_revision| MarksBatch {
            marked_revision,
            deleted_revision,
            ..MarksBatch::default()
        };
        assert!(!state(0, 0).conflicts(None) && !state(0, 0).conflicts(Some(0)));
        assert!(!state(5, 0).conflicts(None) && !state(5, 0).conflicts(Some(5)));
        assert!(state(5, 0).conflicts(Some(4)));
        assert!(state(0, 5).conflicts(None) && state(0, 5).conflicts(Some(4)));
        assert!(!state(4, 5).conflicts(Some(5)));
    }

    #[test]
    fn a_request_removes_only_the_marks_that_it_needs() {
        let mut state = MarksBatch {
            current: Some(marks()),
            ..MarksBatch::default()
        };
        let ids = |n| Needs::Ids(Arc::new(AbsentSet::from_unsorted(vec![id(n)])));
        assert!(!state.apply(&Needs::None) && !state.apply(&ids(4)));
        assert!(!state.changed);
        assert!(state.apply(&ids(1)) && state.apply(&ids(2)));
        let left: Vec<_> = state.current.iter().flat_map(|m| m.ids()).collect();
        assert_eq!((left, state.changed), (vec![id(3)], true));
        assert!(state.apply(&Needs::Unknown) && !state.apply(&Needs::Unknown));
        assert!(state.current.unwrap().is_empty());
    }
}
