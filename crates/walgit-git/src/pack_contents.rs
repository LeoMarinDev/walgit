//! Reads a content from the local packs, with its memory known before the read.
//!
//! An object can have more than one copy, and a small copy says nothing about a large one.
//! [`Copy`] thus names one entry, and the read decodes exactly this entry.

use std::cell::OnceCell;
use std::path::PathBuf;

use gix_hash::ObjectId;
use gix_pack::data::decode::entry::ResolvedBase;
use gix_pack::data::entry::Header;
use gix_pack::data::{Entry, File};

use crate::{GitError, LocalRepo};

/// The most deltas between an object and its base.
const MAX_DELTA_CHAIN: usize = 4096;
/// The two sizes at the start of a delta have at most 10 bytes each.
const DELTA_SIZES_BYTES: usize = 20;

struct Pack {
    path: PathBuf,
    index: gix_pack::index::File,
    data: OnceCell<File>,
}

/// The packs and the loose objects that were on the disk at the time of [`Self::open`].
pub struct PackContents {
    hash: gix_hash::Kind,
    packs: Vec<Pack>,
    loose: gix_odb::loose::Store,
}

enum Place {
    Pack { pack: usize, offset: u64 },
    Loose,
}

/// One copy of an object.
pub struct Copy {
    place: Place,
    /// The most bytes that the read of this copy decodes at the same time.
    pub cost: u64,
}

impl PackContents {
    /// Opens the indexes without a comparison of their checksums. An absent object is thus
    /// no proof, and the caller must compare the hash of each content.
    pub fn open(repo: &LocalRepo) -> Result<Self, GitError> {
        let hash = repo.object_format().kind();
        let mut packs = Vec::new();
        for entry in std::fs::read_dir(repo.objects_pack_dir())? {
            let path = entry?.path();
            if path.extension().is_none_or(|e| e != "idx") {
                continue;
            }
            // A cleanup can remove a pack now, and a damaged index has no usable copy.
            match gix_pack::index::File::at(&path, hash) {
                Ok(index) => packs.push(Pack {
                    path: path.with_extension("pack"),
                    index,
                    data: OnceCell::new(),
                }),
                Err(e) => tracing::warn!(path = %path.display(), error = %e, "unreadable index"),
            }
        }
        let options = gix_odb::loose::Options {
            object_hash: hash,
            ..Default::default()
        };
        let loose = gix_odb::loose::Store::at(repo.path().join("objects"), options);
        Ok(Self { hash, packs, loose })
    }

    /// The readable copy with the smallest cost. If there is none, but a copy has an error,
    /// this gives the error.
    pub fn cheapest(&self, id: &ObjectId) -> Result<Option<Copy>, GitError> {
        let mut copies = Vec::new();
        let mut error = None;
        for (pack, p) in self.packs.iter().enumerate() {
            let Some(position) = p.index.lookup(id) else {
                continue;
            };
            let offset = p.index.pack_offset_at_index(position);
            match self.cost(p, offset) {
                Ok(cost) => copies.push(Copy {
                    place: Place::Pack { pack, offset },
                    cost,
                }),
                Err(e) => error = Some(e),
            }
        }
        match self.loose.try_header(id) {
            // The read holds the decoded buffer and the result.
            Ok(Some((size, _))) => copies.push(Copy {
                place: Place::Loose,
                cost: size.saturating_mul(2),
            }),
            Ok(None) => {}
            Err(e) => error = Some(gix(e)),
        }
        match (copies.into_iter().min_by_key(|copy| copy.cost), error) {
            (None, Some(e)) => Err(e),
            (copy, _) => Ok(copy),
        }
    }

    /// Decodes a copy. The result keeps no memory above its size. Its hash has no proof here.
    pub fn read(&self, id: &ObjectId, copy: &Copy) -> Result<Vec<u8>, GitError> {
        let mut out = Vec::new();
        match copy.place {
            Place::Loose => {
                let found = self.loose.try_find(id, &mut out).map_err(gix)?;
                let found = found.ok_or_else(|| damaged("a loose object is gone"))?;
                return Ok(found.data.to_vec());
            }
            Place::Pack { pack, offset } => {
                let pack = self.packs.get(pack);
                let pack = pack.ok_or_else(|| damaged("an unknown pack"))?;
                // One allocation: a buffer that grows would exist two times for a moment.
                let cost = usize::try_from(copy.cost).map_err(gix)?;
                out.try_reserve_exact(cost).map_err(gix)?;
                self.decode(pack, offset, &mut out)?;
            }
        }
        out.shrink_to_fit();
        Ok(out)
    }

    fn decode(&self, pack: &Pack, offset: u64, out: &mut Vec<u8>) -> Result<(), GitError> {
        let data = self.data(pack)?;
        let resolve = |id: &gix_hash::oid, _: &mut Vec<u8>| {
            let position = pack.index.lookup(id)?;
            let entry = data.entry(pack.index.pack_offset_at_index(position));
            Some(ResolvedBase::InPack(entry.ok()?))
        };
        let outcome = data
            .decode_entry(
                data.entry(offset).map_err(gix)?,
                out,
                &mut gix::zlib::Inflate::default(),
                &resolve,
                &mut gix_pack::cache::Never,
            )
            .map_err(gix)?;
        out.truncate(usize::try_from(outcome.object_size).map_err(gix)?);
        Ok(())
    }

    fn data<'a>(&self, pack: &'a Pack) -> Result<&'a File, GitError> {
        if let Some(data) = pack.data.get() {
            return Ok(data);
        }
        let data = File::at(&pack.path, self.hash).map_err(gix)?;
        Ok(pack.data.get_or_init(|| data))
    }

    /// The decoder of an entry with a delta holds two buffers for the largest object of the
    /// chain, and all deltas.
    fn cost(&self, pack: &Pack, offset: u64) -> Result<u64, GitError> {
        let data = self.data(pack)?;
        let mut entry = data.entry(offset).map_err(gix)?;
        let (mut largest, mut deltas) = (0, 0u64);
        for _ in 0..=MAX_DELTA_CHAIN {
            let size = entry.decompressed_size;
            let base = match entry.header {
                Header::OfsDelta { base_distance } => entry.checked_base_pack_offset(base_distance),
                Header::RefDelta { base_id } => {
                    let position = pack.index.lookup(base_id);
                    position.map(|p| pack.index.pack_offset_at_index(p))
                }
                _ if deltas == 0 => return Ok(size),
                _ => return Ok(size.max(largest).saturating_mul(2).saturating_add(deltas)),
            };
            let (base_size, result_size) = delta_sizes(data, &entry)?;
            largest = largest.max(base_size).max(result_size);
            deltas = deltas.saturating_add(size);
            let base = base.ok_or_else(|| damaged("a delta without its base"))?;
            entry = data.entry(base).map_err(gix)?;
        }
        Err(damaged("a delta chain is too deep"))
    }
}

/// The sizes of the base and of the result, from the first bytes of a delta.
fn delta_sizes(data: &File, entry: &Entry) -> Result<(u64, u64), GitError> {
    let input = data.entry_slice(entry.data_offset..data.pack_end() as u64);
    let input = input.ok_or_else(|| damaged("an entry outside its pack"))?;
    let mut start = [0; DELTA_SIZES_BYTES];
    let inflated = gix::zlib::Inflate::default().once(input, &mut start);
    let (_, _, written) = inflated.map_err(gix)?;
    let mut bytes = start.iter().take(written);
    let sizes = size(&mut bytes).zip(size(&mut bytes));
    sizes.ok_or_else(|| damaged("a delta without its sizes"))
}

fn size<'a>(bytes: &mut impl Iterator<Item = &'a u8>) -> Option<u64> {
    let mut size = 0;
    for shift in (0..u64::BITS).step_by(7) {
        let byte = bytes.next()?;
        size |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(size);
        }
    }
    None
}

fn gix(e: impl std::error::Error + Send + Sync + 'static) -> GitError {
    GitError::Gix(Box::new(e))
}

fn damaged(what: &str) -> GitError {
    GitError::InvalidInput(format!("the local packs have {what}"))
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::process::{Command, Stdio};

    use gix_object::Kind;

    use super::*;
    use crate::{ObjectFormat, RepoId};

    fn git(repo: &LocalRepo, args: &[&str], input: &[u8]) -> String {
        let mut child = Command::new("git")
            .arg("--git-dir")
            .arg(repo.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "git {args:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    #[test]
    fn the_cost_is_the_memory_of_the_decoder() {
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let dir = tempfile::tempdir().unwrap();
            let id = RepoId::new("o", "r").unwrap();
            let repo = LocalRepo::init(dir.path(), &id, format).unwrap();
            // Each version is shorter, so the pack has a chain that starts at the longest one.
            let text: Vec<u8> = (0..60_000u32).flat_map(u32::to_le_bytes).collect();
            let versions: Vec<&[u8]> = (0..4).map(|n| &text[..text.len() - n * 40_000]).collect();
            let write = |data: &&[u8]| git(&repo, &["hash-object", "-w", "--stdin"], data);
            let ids: Vec<String> = versions.iter().map(write).collect();
            let prefix = repo.objects_pack_dir().join("pack");
            let prefix = prefix.to_str().unwrap();
            let checksum = git(
                &repo,
                &["pack-objects", "-q", prefix],
                ids.join("\n").as_bytes(),
            );
            let index = format!("{prefix}-{checksum}.idx");
            git(&repo, &["prune-packed", "-q"], b"");
            let list = git(&repo, &["verify-pack", "-v", &index], b"");
            let fields = |id: &str| -> Vec<String> {
                let line = list.lines().find(|line| line.starts_with(id)).unwrap();
                line.split_whitespace().map(str::to_owned).collect()
            };
            let mut chains = 0;
            for (id, data) in ids.iter().zip(&versions) {
                // `verify-pack` gives the size of a delta, its depth and its base.
                let (mut deltas, mut entry) = (0u64, fields(id));
                while let Some(base) = entry.get(6) {
                    deltas += entry[2].parse::<u64>().unwrap();
                    entry = fields(base);
                }
                let largest: u64 = entry[2].parse().unwrap();
                let expected = match deltas {
                    0 => largest,
                    _ => 2 * largest + deltas,
                };
                chains += usize::from(deltas > 0);
                let oid = ObjectId::from_hex(id.as_bytes()).unwrap();
                let contents = PackContents::open(&repo).unwrap();
                let copy = contents.cheapest(&oid).unwrap().unwrap();
                assert_eq!(copy.cost, expected);
                let same = contents.read(&oid, &copy).unwrap() == *data;
                assert!(same, "wrong bytes");

                // The decoder does not need more than the cost: the buffer stays in its place.
                let Place::Pack { pack, offset } = copy.place else {
                    panic!("not in a pack");
                };
                let mut out = Vec::new();
                out.reserve_exact(usize::try_from(copy.cost).unwrap());
                let before = (out.as_ptr(), out.capacity());
                contents
                    .decode(&contents.packs[pack], offset, &mut out)
                    .unwrap();
                assert_eq!((out.as_ptr(), out.capacity()), before);

                // A loose copy needs less than a delta of a larger object.
                repo.write_loose_object(Kind::Blob, &oid, data).unwrap();
                let copy = contents.cheapest(&oid).unwrap().unwrap();
                assert_eq!(copy.cost, expected.min(2 * data.len() as u64));
                let same = contents.read(&oid, &copy).unwrap() == *data;
                assert!(same, "wrong bytes");
            }
            assert!(chains > 0, "the pack has no delta");
        }
    }
}
