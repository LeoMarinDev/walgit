//! Exact membership helpers. Retired inventory is download history, never live proof.
use std::collections::BTreeSet;
use std::time::SystemTime;

use crate::v1::{ContentRange, Manifest, RetiredPack};

impl RetiredPack {
    /// The end time of the pack is reached.
    pub fn is_expired(&self, now: SystemTime) -> bool {
        self.delete_after
            .as_ref()
            .is_some_and(|end| crate::time::to_system(end) <= now)
    }

    fn is_served(&self, now: SystemTime) -> bool {
        !self.deleted && self.retired_seq != 0 && !self.is_expired(now)
    }
}

impl ContentRange {
    /// Each first commit with contents, ascending. Nothing for a ref without contents.
    pub fn starts(&self) -> impl Iterator<Item = &str> {
        let first = Some(self.content_from.as_str()).filter(|start| !start.is_empty());
        first
            .into_iter()
            .chain(self.more_starts.iter().map(String::as_str))
    }
}

impl Manifest {
    /// A live pack, or a retired pack whose bytes still have a route at `now`.
    pub fn serves_pack(&self, checksum: &str, now: SystemTime) -> bool {
        self.has_live_pack(checksum)
            || self
                .retired_packs
                .iter()
                .any(|p| p.checksum == checksum && p.is_served(now))
    }

    pub fn has_live_pack(&self, checksum: &str) -> bool {
        self.packs.iter().any(|p| p.checksum == checksum)
    }

    /// The bytes of this checksum are being deleted, so it must never become live again.
    pub fn is_deleted_pack(&self, checksum: &str) -> bool {
        self.retired_packs
            .iter()
            .any(|p| p.checksum == checksum && p.deleted)
    }

    /// A pack that becomes live loses its end time. A tombstone stays.
    pub fn revive_pack(&mut self, checksum: &str) {
        self.retired_packs
            .retain(|p| p.checksum != checksum || p.deleted || p.delete_after.is_none());
    }

    /// The entries whose bytes must leave the store now.
    pub fn expired_packs(&self, now: SystemTime) -> impl Iterator<Item = &RetiredPack> {
        self.retired_packs
            .iter()
            .filter(move |p| !p.purged && (p.deleted || p.is_expired(now)))
    }

    /// Record currently live members before removing them. Never expires or truncates history.
    pub fn retire_packs(&mut self, checksums: &[String], seq: u64) {
        self.retire_packs_at(checksums, seq, crate::time::now());
    }

    pub fn retire_packs_at(&mut self, checksums: &[String], seq: u64, at: prost_types::Timestamp) {
        let requested: BTreeSet<_> = checksums.iter().collect();
        let mut recorded: BTreeSet<_> = self
            .retired_packs
            .iter()
            .map(|p| p.checksum.clone())
            .collect();
        for pack in &self.packs {
            if requested.contains(&pack.checksum) && recorded.insert(pack.checksum.clone()) {
                self.retired_packs.push(RetiredPack {
                    checksum: pack.checksum.clone(),
                    retired_seq: seq,
                    retired_at: Some(at),
                    ..Default::default()
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use crate::{
        Message,
        v1::{Manifest, PackRef, RetiredPack},
    };

    #[test]
    fn an_end_time_and_a_tombstone_stop_the_route_of_a_retired_pack() {
        let now = SystemTime::now();
        let end = crate::time::from_system(now + Duration::from_mins(1));
        let id = "a".repeat(40);
        let mut m = Manifest {
            retired_packs: vec![RetiredPack {
                checksum: id.clone(),
                retired_seq: 3,
                delete_after: Some(end),
                ..Default::default()
            }],
            ..Default::default()
        };
        let after = now + Duration::from_secs(61);
        assert!(m.serves_pack(&id, now));
        assert!(!m.serves_pack(&id, after));
        assert_eq!(m.expired_packs(now).count(), 0);
        assert_eq!(m.expired_packs(after).count(), 1);

        let mut never_live = m.clone();
        never_live.retired_packs[0].retired_seq = 0;
        assert!(!never_live.serves_pack(&id, now));

        let mut revived = m.clone();
        revived.revive_pack(&id);
        assert!(revived.retired_packs.is_empty());

        m.retired_packs[0].deleted = true;
        assert!(!m.serves_pack(&id, now));
        m.revive_pack(&id);
        assert!(m.is_deleted_pack(&id), "a tombstone stays");
        m.retired_packs[0].purged = true;
        assert_eq!(m.expired_packs(after).count(), 0);
        assert!(m.is_deleted_pack(&id));
    }

    #[test]
    fn retirement_is_exact_deduplicated_and_survives_reencoding() {
        let mut m = Manifest {
            packs: vec![PackRef {
                checksum: "a".repeat(40),
                ..Default::default()
            }],
            ..Default::default()
        };
        m.retire_packs(&["a".repeat(40), "b".repeat(40)], 7);
        m.retire_packs(&["a".repeat(40)], 9);
        m.packs.clear();
        let m = Manifest::decode(m.encode_to_vec().as_slice()).unwrap();
        assert_eq!(m.retired_packs.len(), 1);
        assert_eq!(m.retired_packs[0].retired_seq, 7);
        assert!(m.serves_pack(&"a".repeat(40), SystemTime::now()));
        assert!(!m.serves_pack(&"b".repeat(40), SystemTime::now()));
    }
    #[test]
    fn old_wire_messages_keep_new_fields_empty() {
        // Synthetic pre-extension wire bytes: format_version=1, object_format=sha1/sha256.
        for format in ["sha1", "sha256"] {
            let mut bytes = vec![8, 1, 26, u8::try_from(format.len()).unwrap()];
            bytes.extend_from_slice(format.as_bytes());
            let m = Manifest::decode(bytes.as_slice()).unwrap();
            assert_eq!(m.object_format, format);
            assert!(m.retired_packs.is_empty());
            assert!(m.absent_blobs.is_none());
            assert_eq!(m.encode_to_vec(), bytes);
        }
        let p = PackRef::decode(&[56, 7, 64, 2][..]).unwrap();
        assert_eq!(p.seq, 7);
        assert_eq!(p.tier, 2);
        assert!(p.group_coverages.is_empty());
        assert_eq!(p.audience, 0);
    }
}
