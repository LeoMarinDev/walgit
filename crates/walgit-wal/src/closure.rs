//! Exact indexed inventory checks. Local readability and retired membership are
//! not publication evidence. Callers bind these mappings to their CAS snapshot.
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use gix_hash::ObjectId;
use walgit_git::AbsentSet;
use walgit_git::stop::task_failed;
use walgit_proto::v1::{Manifest, PackRef, RefSnapshot};

use crate::{RepoHandle, WalError, classification::same_pack_bytes, progress::Reporter};

/// Merge sorted index OIDs with one cursor per pack, never a set per object.
struct IndexUnion<'a> {
    indexes: Vec<&'a gix_pack::index::File>,
    cursors: BinaryHeap<Reverse<(ObjectId, usize, u32)>>,
    previous: Option<ObjectId>,
}
impl<'a> IndexUnion<'a> {
    fn new(indexes: Vec<&'a gix_pack::index::File>) -> Self {
        let cursors = indexes
            .iter()
            .enumerate()
            .filter(|(_, index)| index.num_objects() > 0)
            .map(|(i, index)| Reverse((index.oid_at_index(0).to_owned(), i, 0)))
            .collect();
        Self {
            indexes,
            cursors,
            previous: None,
        }
    }
}
impl Iterator for IndexUnion<'_> {
    type Item = ObjectId;
    #[allow(
        clippy::indexing_slicing,
        reason = "Heap positions come only from enumeration of the immutable index vector"
    )]
    fn next(&mut self) -> Option<Self::Item> {
        while let Some(Reverse((oid, pack, position))) = self.cursors.pop() {
            let index = self.indexes[pack];
            if position + 1 < index.num_objects() {
                self.cursors.push(Reverse((
                    index.oid_at_index(position + 1).to_owned(),
                    pack,
                    position + 1,
                )));
            }
            if self.previous != Some(oid) {
                self.previous = Some(oid);
                return Some(oid);
            }
        }
        None
    }
}

/// The inventory check of one replacement across the attempts of its seal.
///
/// The bytes of a pack never change, so a later attempt repeats only what a new manifest can
/// change. The inputs and the outputs stay the same for the life of this value, and the seal
/// compares their descriptors with the live manifest before each call of [`Self::verify`]. One
/// comparison of their objects is thus sufficient. The tips have no such rule: each attempt checks
/// all of them against the packs of its own result.
pub(crate) struct ReplacementInventory {
    inputs: Vec<String>,
    outputs: Vec<String>,
    /// The validated indexes of the live packs of the last attempt.
    indexes: Vec<(PackRef, gix_pack::index::File)>,
    /// The blobs that the outputs must not have. Empty for a replacement that loses nothing.
    deleted: AbsentSet,
    /// The outputs have each object of the inputs, without `deleted`.
    conserved: bool,
    /// The checksum of a pack that has the tip. It is evidence only while the result has this pack.
    covering: HashMap<ObjectId, String>,
}

impl ReplacementInventory {
    pub(crate) fn new(inputs: &[String], outputs: &[PackRef], deleted: AbsentSet) -> Self {
        Self {
            inputs: inputs.to_vec(),
            outputs: outputs.iter().map(|p| p.checksum.clone()).collect(),
            indexes: Vec::new(),
            deleted,
            conserved: false,
            covering: HashMap::new(),
        }
    }

    /// Check one attempt: `current` is its live manifest with the tips `refs`, and `result` is the
    /// manifest that it wants to commit. An error consumes the value, so no partial check stays.
    pub(crate) async fn verify(
        mut self,
        handle: &RepoHandle,
        current: &Manifest,
        result: &Manifest,
        refs: &Arc<RefSnapshot>,
    ) -> Result<Self, WalError> {
        let reporter = Reporter::for_repo(handle.progress.clone());
        reporter.notice(if self.conserved {
            "Verifying current tips of the replacement"
        } else {
            "Verifying replacement object conservation and current tips"
        });
        // An index is evidence only for the exact descriptor that validated it.
        let live: HashMap<_, _> = current
            .packs
            .iter()
            .map(|p| (p.checksum.as_str(), p))
            .collect();
        self.indexes.retain(|(known, _)| {
            live.get(known.checksum.as_str())
                .is_some_and(|p| same_pack_bytes(p, known))
        });
        let known: HashSet<_> = self
            .indexes
            .iter()
            .map(|(p, _)| p.checksum.as_str())
            .collect();
        let missing: Vec<_> = current
            .packs
            .iter()
            .filter(|p| !known.contains(p.checksum.as_str()))
            .cloned()
            .collect();
        // The cache deletes each index that its second list does not name.
        let loaded = crate::index_cache::load(
            &handle.store,
            handle.local.path(),
            &missing,
            &current.packs,
            handle.local.object_format().kind(),
            &reporter,
        )
        .await?;
        self.indexes.extend(loaded);
        let retained: HashSet<_> = result.packs.iter().map(|p| p.checksum.clone()).collect();
        let refs = refs.clone();
        tokio::task::spawn_blocking(move || {
            if !self.conserved {
                self.check_conservation(&reporter)?;
                self.conserved = true;
            }
            self.check_tips(&retained, &refs)?;
            Ok(self)
        })
        .await
        .map_err(task_failed)?
    }

    fn indexes_of(&self, checksums: &[String]) -> Vec<&gix_pack::index::File> {
        self.indexes
            .iter()
            .filter(|(p, _)| checksums.contains(&p.checksum))
            .map(|(_, i)| i)
            .collect()
    }

    /// The packs of the last attempt that have a deleted blob. Another live pack with one is
    /// newer than the plan, and the delete would not remove its blob.
    pub(crate) fn holders(&self) -> Result<BTreeSet<String>, WalError> {
        let mut holders = BTreeSet::new();
        for (pack, index) in &self.indexes {
            let ids = self.deleted.as_slice();
            if !ids.iter().any(|id| index.lookup(id).is_some()) {
                continue;
            }
            if !self.inputs.contains(&pack.checksum) {
                return Err(WalError::StateChanged);
            }
            holders.insert(pack.checksum.clone());
        }
        Ok(holders)
    }

    /// Each object of the inputs must be in an output, or a deleted blob in none.
    fn check_conservation(&self, reporter: &Reporter) -> Result<(), WalError> {
        let mut output_objects = IndexUnion::new(self.indexes_of(&self.outputs)).peekable();
        let mut checked = 0u64;
        let mut lost = 0;
        for oid in IndexUnion::new(self.indexes_of(&self.inputs)) {
            checked += 1;
            if checked.is_multiple_of(262_144) {
                reporter.bar(
                    "Verifying replacement conservation",
                    checked,
                    None,
                    "objects",
                );
            }
            while output_objects.peek().is_some_and(|next| *next < oid) {
                output_objects.next();
            }
            let kept = output_objects.peek() == Some(&oid);
            if self.deleted.contains(&oid) {
                if kept {
                    return Err(WalError::Invalid(format!(
                        "replacement keeps deleted object {oid}"
                    )));
                }
                lost += 1;
            } else if !kept {
                return Err(WalError::Invalid(format!(
                    "replacement loses indexed object {oid}"
                )));
            }
        }
        if lost != self.deleted.len() {
            return Err(WalError::Invalid(
                "a deleted object is not in the replacement inputs".into(),
            ));
        }
        reporter.bar(
            "Verifying replacement conservation",
            checked,
            Some(checked),
            "objects",
        );
        Ok(())
    }

    /// Each tip must be in a pack of the result, which has the checksums `retained`.
    fn check_tips(
        &mut self,
        retained: &HashSet<String>,
        refs: &RefSnapshot,
    ) -> Result<(), WalError> {
        let parse = |hex: &str| {
            ObjectId::from_hex(hex.as_bytes()).map_err(|e| WalError::Corrupt(e.to_string()))
        };
        for reference in &refs.refs {
            let oid = parse(&reference.oid)?;
            // The packs have the tag object, so only this test sees a deleted target. It reads
            // only deleted IDs: a replacement that loses nothing cannot fail here.
            if !self.deleted.is_empty()
                && !reference.peeled.is_empty()
                && self.deleted.contains(&parse(&reference.peeled)?)
            {
                return Err(WalError::Invalid(format!(
                    "replacement deletes the target of {}",
                    reference.name
                )));
            }
            if self
                .covering
                .get(&oid)
                .is_some_and(|pack| retained.contains(pack))
            {
                continue;
            }
            let Some((pack, _)) = self
                .indexes
                .iter()
                .find(|(p, i)| retained.contains(&p.checksum) && i.lookup(oid).is_some())
            else {
                return Err(WalError::Invalid(format!(
                    "replacement does not cover current tip {} ({oid})",
                    reference.name
                )));
            };
            self.covering.insert(oid, pack.checksum.clone());
        }
        Ok(())
    }
}
