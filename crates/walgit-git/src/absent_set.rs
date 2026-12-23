//! Blobs that a connectivity walk accepts as absent. Commits, trees and ref
//! targets are never part of this exception.

use std::sync::Arc;

use gix_hash::ObjectId;

/// Sorted, unique object IDs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AbsentSet {
    ids: Vec<ObjectId>,
}

impl AbsentSet {
    pub fn from_unsorted(mut ids: Vec<ObjectId>) -> Self {
        // By raw bytes, the order that `contains` searches.
        ids.sort_unstable_by(|a, b| a.as_slice().cmp(b.as_slice()));
        ids.dedup();
        Self { ids }
    }

    pub fn contains(&self, id: &gix_hash::oid) -> bool {
        self.ids
            .binary_search_by(|probe| probe.as_slice().cmp(id.as_bytes()))
            .is_ok()
    }

    pub fn as_slice(&self) -> &[ObjectId] {
        &self.ids
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

/// What a connectivity walk does with a blob that the repository does not have.
#[derive(Clone, Debug, Default)]
pub enum AbsentMode {
    /// Every absent object is an error.
    #[default]
    Strict,
    /// A blob of the set may be absent; every other absent object is an error.
    Permit(Arc<AbsentSet>),
    /// Every absent blob is collected; every other absent object is an error.
    Collect,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> ObjectId {
        ObjectId::Sha1([byte; 20])
    }

    #[test]
    fn set_is_sorted_and_unique() {
        let set = AbsentSet::from_unsorted(vec![id(9), id(1), id(9), id(4)]);
        assert_eq!(set.as_slice(), [id(1), id(4), id(9)]);
        assert_eq!(set.len(), 3);
        assert!(!set.is_empty());
        for present in [1, 4, 9] {
            assert!(set.contains(&id(present)));
        }
        for other in [0, 2, 255] {
            assert!(!set.contains(&id(other)));
        }
        assert!(AbsentSet::default().is_empty());
        assert!(!AbsentSet::default().contains(&id(1)));
    }
}
