//! Links to the live packs, which are the packs that a manifest names.
//!
//! The serving copy can have more packs, for example the pack of a push that lost its
//! publish. No other host gets such a pack. A check that must hold for the store thus
//! reads a directory with links to the live packs, and not the serving copy.

use std::path::{Path, PathBuf};

use gix_hash::ObjectId;
use walgit_proto::v1::{PackKind, PackRef};

use crate::{GitError, LocalRepo, ge};

/// The local files of a pack that the manifest names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivePack {
    pub checksum: ObjectId,
    pub pack: PathBuf,
    pub idx: PathBuf,
}

/// The local files of `packs`. A derived history pack repeats the commits and trees of
/// another live pack and can come later, so it can be absent. Each other absent pack is
/// [`GitError::AbsentPack`]. Blocking.
pub fn live_packs(repo: &LocalRepo, packs: &[PackRef]) -> Result<Vec<LivePack>, GitError> {
    let mut live = Vec::with_capacity(packs.len());
    for p in packs {
        let checksum = ObjectId::from_hex(p.checksum.as_bytes()).map_err(ge)?;
        let pack = repo.pack_path(&checksum);
        let idx = pack.with_extension("idx");
        let derived = p.kind == PackKind::History as i32
            && p.pack_groups.is_empty()
            && !p.derived_from.is_empty();
        if pack.is_file() && idx.is_file() {
            live.push(LivePack {
                checksum,
                pack,
                idx,
            });
        } else if !derived {
            return Err(GitError::AbsentPack {
                checksum: p.checksum.clone(),
            });
        }
    }
    Ok(live)
}

/// Replaces the content of `dir` with links to `packs`. The caller keeps the packs in
/// their place until the return. A link keeps the data after an unlink. Blocking.
pub fn link_live_packs(packs: &[LivePack], dir: &Path) -> Result<(), GitError> {
    empty_dir(dir)?;
    for LivePack { pack, idx, .. } in packs {
        link_into(dir, pack)?;
        let rev = pack.with_extension("rev");
        if rev.try_exists()? {
            link_into(dir, &rev)?;
        }
        // Last, because `git` finds a pack by its index.
        link_into(dir, idx)?;
    }
    Ok(())
}

/// A link in `dir` with the file name of `file`. For a symlink, this is a symlink to its
/// target: the target can be relative, or on a file system that permits no hard link.
fn link_into(dir: &Path, file: &Path) -> Result<(), GitError> {
    let name = file
        .file_name()
        .ok_or_else(|| GitError::InvalidInput("a pack path without a file name".into()))?;
    let target = dir.join(name);
    if std::fs::symlink_metadata(file)?.is_symlink() {
        std::os::unix::fs::symlink(std::fs::canonicalize(file)?, target)?;
    } else {
        std::fs::hard_link(file, target)?;
    }
    Ok(())
}

pub(crate) fn empty_dir(dir: &Path) -> std::io::Result<()> {
    if dir.try_exists()? {
        std::fs::remove_dir_all(dir)?;
    }
    std::fs::create_dir_all(dir)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::{ObjectFormat, RepoId};

    fn repository() -> (tempfile::TempDir, LocalRepo) {
        let root = tempfile::tempdir().unwrap();
        let id = RepoId::new("o", "r").unwrap();
        let repo = LocalRepo::init(root.path(), &id, ObjectFormat::Sha1).unwrap();
        (root, repo)
    }

    fn named(digit: &str) -> PackRef {
        PackRef {
            checksum: digit.repeat(40),
            kind: PackKind::Objects as i32,
            ..Default::default()
        }
    }

    /// Writes the files of the pack. The content of each file is its extension.
    fn write(repo: &LocalRepo, pack: &PackRef, extensions: &[&str]) {
        let id = ObjectId::from_hex(pack.checksum.as_bytes()).unwrap();
        let path = repo.pack_path(&id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        for extension in extensions {
            std::fs::write(path.with_extension(extension), extension).unwrap();
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let name = |e: std::io::Result<std::fs::DirEntry>| e.unwrap().file_name();
        let mut names: Vec<String> = entries.map(|e| name(e).into_string().unwrap()).collect();
        names.sort_unstable();
        names
    }

    fn files(digit: &str, extensions: &[&str]) -> Vec<String> {
        let name = |e: &&str| format!("pack-{}.{e}", digit.repeat(40));
        extensions.iter().map(name).collect()
    }

    /// Only a history pack that repeats a live pack can be absent.
    #[test]
    fn each_pack_with_own_objects_must_be_local() {
        let (_root, repo) = repository();
        let one = std::slice::from_ref::<PackRef>;
        let derived = PackRef {
            kind: PackKind::History as i32,
            derived_from: "2".repeat(40),
            ..named("1")
        };
        let kind = |kind: PackKind| PackRef {
            kind: kind as i32,
            ..derived.clone()
        };
        let segment = PackRef {
            pack_groups: vec!["code".into()],
            ..derived.clone()
        };
        let no_source = PackRef {
            derived_from: String::new(),
            ..derived.clone()
        };
        assert_eq!(live_packs(&repo, one(&derived)).unwrap(), []);
        let own = [
            ("objects", kind(PackKind::Objects)),
            ("blobs", kind(PackKind::Blobs)),
            ("a segment", segment),
            ("no source", no_source),
        ];
        for (name, pack) in &own {
            let found = live_packs(&repo, one(pack));
            let absent = |e: &GitError| matches!(e, GitError::AbsentPack { checksum } if *checksum == pack.checksum);
            assert!(found.as_ref().is_err_and(absent), "{name}: {found:?}");
        }

        // A pack without its index is absent, also a derived one.
        write(&repo, &derived, &["pack"]);
        assert!(live_packs(&repo, one(&own[0].1)).is_err());
        assert_eq!(live_packs(&repo, one(&derived)).unwrap(), []);
        write(&repo, &derived, &["idx"]);
        for pack in own.map(|(_, pack)| pack).into_iter().chain([derived]) {
            let found = live_packs(&repo, &[pack]).unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].checksum.to_string(), "1".repeat(40));
        }
    }

    #[test]
    fn the_links_show_only_the_named_packs() {
        let (root, repo) = repository();
        let (one, two, three) = (named("1"), named("2"), named("3"));
        write(&repo, &one, &["pack", "idx", "rev", "bitmap", "promisor"]);
        write(&repo, &two, &["pack", "idx"]);
        write(&repo, &three, &["pack", "idx", "rev"]);
        let dir = root.path().join("live/pack");
        let link = |packs: &[&PackRef]| {
            let packs: Vec<PackRef> = packs.iter().copied().cloned().collect();
            let live = live_packs(&repo, &packs).unwrap();
            link_live_packs(&live, &dir).unwrap();
            live
        };

        let live = link(&[&one, &two]);
        let first = files("1", &["idx", "pack", "rev"]);
        let expected = [first.clone(), files("2", &["idx", "pack"])].concat();
        assert_eq!(names(&dir), expected);

        // A link keeps the data after the delete of the pack.
        for pack in &live {
            std::fs::remove_file(&pack.pack).unwrap();
            std::fs::remove_file(&pack.idx).unwrap();
        }
        for name in &expected {
            let extension = name.rsplit('.').next().unwrap();
            assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), extension);
        }

        // The next call replaces the links.
        link(&[&three]);
        assert_eq!(names(&dir), files("3", &["idx", "pack", "rev"]));
        link(&[]);
        assert!(names(&dir).is_empty());
    }

    /// The target can be relative, or on a file system that permits no hard link.
    #[test]
    fn the_link_of_a_symlink_is_a_symlink_to_its_target() {
        let (root, repo) = repository();
        let pack = named("1");
        write(&repo, &pack, &["idx"]);
        let id = ObjectId::from_hex(pack.checksum.as_bytes()).unwrap();
        let shown = repo.pack_path(&id);
        let target = shown.with_file_name("mounted");
        std::fs::write(&target, "pack").unwrap();
        std::os::unix::fs::symlink("mounted", &shown).unwrap();

        let dir = root.path().join("live/pack");
        link_live_packs(&live_packs(&repo, &[pack]).unwrap(), &dir).unwrap();
        let link = dir.join(shown.file_name().unwrap());
        let to = std::fs::read_link(&link).unwrap();
        assert_eq!(to, std::fs::canonicalize(&target).unwrap());
        assert_eq!(std::fs::read_to_string(&link).unwrap(), "pack");
    }
}
