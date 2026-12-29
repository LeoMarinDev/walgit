//! Packs that wait for their publish outside the serving copy.
//!
//! Each reader of the serving copy sees all of `objects/pack`. A pack that no manifest
//! names must thus never be there: the publish can still refuse its contents.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::AsyncRead;

use crate::content_fetch::{blocking, filter};
use crate::push_filter::{ScratchDir, view_with_refs};
use crate::remote_access::{PrivateDir, base_command_in};
use crate::{
    GitError, IngestOptions, IngestedPack, LocalRepo, check_configuration, ge, idx_object_count,
};

/// Prefix of the directory of one staged pack.
pub const STAGE_PREFIX: &str = "pack-";

/// Each level gives other pack bytes for the same objects, and thus another checksum.
const OTHER_LEVELS: [u8; 5] = [1, 9, 3, 6, 0];

/// Parent of the private directories. No owner name can start with a dot.
pub fn stage_dir(cache: &Path) -> PathBuf {
    cache.join(".ingest")
}

/// A received pack that the serving copy does not have.
pub struct StagedPack {
    /// Sees the pack and the serving copy.
    pub view: LocalRepo,
    /// None if the client sent no object.
    pub pack: Option<IngestedPack>,
    _dir: Option<Arc<ScratchDir>>,
}

/// Own links to the files of a pack, so the owner of the pack can delete it.
pub struct HeldPack {
    pub pack: IngestedPack,
    _dir: Option<ScratchDir>,
}

impl HeldPack {
    /// A pack that `serving` has needs no links.
    pub async fn new(
        serving: &LocalRepo,
        parent: &Path,
        pack: IngestedPack,
    ) -> Result<Self, GitError> {
        if serving.has_installed(&pack) {
            return Ok(Self { pack, _dir: None });
        }
        let parent = parent.to_path_buf();
        blocking(move || {
            let dir = ScratchDir::new(PrivateDir::create(&parent, STAGE_PREFIX)?);
            let pack = link_files(&pack, dir.path())?;
            Ok(Self {
                pack,
                _dir: Some(dir),
            })
        })
        .await
    }

    /// The same objects in a pack whose checksum `refused` does not name. `None` if no
    /// compression level gives such a pack.
    pub async fn with_other_checksum(
        &self,
        serving: &LocalRepo,
        parent: &Path,
        refused: impl Fn(&str) -> bool,
    ) -> Result<Option<Self>, GitError> {
        let (repo, parent, source) = (serving.clone(), parent.to_path_buf(), self.pack.clone());
        let (dir, ids) = blocking(move || {
            let dir = ScratchDir::new(PrivateDir::create(&parent, STAGE_PREFIX)?);
            repo.make_stage(dir.path())?;
            link_files(&source, &dir.path().join("objects/pack"))?;
            let kind = repo.object_format().kind();
            let index = gix_pack::index::File::at(&source.idx_path, kind).map_err(ge)?;
            let mut ids = Vec::new();
            for entry in index.iter() {
                writeln!(ids, "{}", entry.oid)?;
            }
            Ok((dir, ids))
        })
        .await?;
        for level in OTHER_LEVELS {
            let out_dir = dir.path().join(format!("level-{level}"));
            tokio::fs::create_dir(&out_dir).await?;
            let mut command = base_command_in(Path::new("git"), dir.path(), dir.path())?;
            command
                .args(["-c", "pack.writeReverseIndex=true"])
                .args(["-c", &format!("pack.compression={level}")])
                .args(["pack-objects", "-q", "--threads=4", "--window-memory=64m"])
                .args(["--delta-base-offset", "--no-reuse-object"])
                .arg(out_dir.join("pack"));
            let out = filter(command, "pack-objects", ids.clone(), Stdio::piped()).await?;
            let checksum = gix_hash::ObjectId::from_hex(out.trim_ascii()).map_err(ge)?;
            if refused(&checksum.to_string()) {
                continue;
            }
            let pack_path = out_dir.join(format!("pack-{checksum}.pack"));
            let idx_path = pack_path.with_extension("idx");
            let pack = IngestedPack {
                checksum,
                pack_size: tokio::fs::metadata(&pack_path).await?.len(),
                idx_size: tokio::fs::metadata(&idx_path).await?.len(),
                object_count: idx_object_count(&idx_path)?,
                pack_path,
                idx_path,
            };
            if pack.object_count != self.pack.object_count {
                return Err(GitError::InvalidInput(
                    "the new pack has another number of objects".into(),
                ));
            }
            return Ok(Some(Self {
                pack,
                _dir: Some(dir),
            }));
        }
        Ok(None)
    }
}

impl LocalRepo {
    fn has_installed(&self, pack: &IngestedPack) -> bool {
        pack.pack_path == self.pack_path(&pack.checksum)
    }

    /// As [`ingest_pack`](Self::ingest_pack), but the pack stays in a private directory
    /// below `parent`.
    pub async fn stage_pack<R: AsyncRead + Unpin + Send + 'static>(
        &self,
        parent: &Path,
        pack: R,
        opts: IngestOptions,
    ) -> Result<StagedPack, GitError> {
        let (repo, parent) = (self.clone(), parent.to_path_buf());
        let dir = blocking(move || {
            let dir = ScratchDir::new(PrivateDir::create(&parent, STAGE_PREFIX)?);
            repo.make_stage(dir.path())?;
            Ok(Arc::new(dir))
        })
        .await?;
        let Some(pack) = self.ingest(pack, opts, Some(Arc::clone(&dir))).await? else {
            return Ok(StagedPack {
                view: self.clone(),
                pack: None,
                _dir: None,
            });
        };
        let (repo, owner) = (self.clone(), Arc::clone(&dir));
        let view = blocking(move || {
            let refs = repo.refs_arc()?;
            view_with_refs(&repo, owner.path().to_path_buf(), refs)
        })
        .await?;
        Ok(StagedPack {
            view,
            pack: Some(pack),
            _dir: Some(dir),
        })
    }

    /// A git directory whose alternate is this repository.
    fn make_stage(&self, dir: &Path) -> Result<(), GitError> {
        check_configuration(self.path())?;
        let info = dir.join("objects/info");
        std::fs::create_dir_all(&info)?;
        std::fs::create_dir_all(dir.join("objects/pack"))?;
        std::fs::create_dir_all(dir.join("refs"))?;
        std::fs::write(dir.join("HEAD"), "ref: refs/heads/main\n")?;
        std::fs::copy(self.path().join("config"), dir.join("config"))?;
        let objects = std::path::absolute(self.path())?.join("objects");
        // `gix` reads no commit-graph of an alternate, and the walk is slow without it.
        let graphs = objects.join("info/commit-graphs");
        if graphs.is_dir() {
            std::os::unix::fs::symlink(graphs, info.join("commit-graphs"))?;
        }
        let mut line = objects.into_os_string();
        line.push("\n");
        std::fs::write(info.join("alternates"), line.as_encoded_bytes())?;
        Ok(())
    }

    /// Gives a pack that the manifest names to this serving copy. The source stays.
    /// Blocks, and does not refresh.
    pub fn adopt_pack(&self, pack: &IngestedPack) -> Result<(), GitError> {
        if self.has_installed(pack) {
            return Ok(());
        }
        let dir = self.objects_pack_dir();
        std::fs::create_dir_all(&dir)?;
        link_files(pack, &dir).map(|_| ())
    }
}

/// Links the files of a pack into `dir`, the pack last: a reader that sees the pack also
/// finds its index. A file that is there has the same content.
pub(crate) fn link_files(pack: &IngestedPack, dir: &Path) -> Result<IngestedPack, GitError> {
    let pack_path = dir.join(format!("pack-{}.pack", pack.checksum));
    for extension in ["idx", "rev", "pack"] {
        let source = pack.pack_path.with_extension(extension);
        if extension == "rev" && !source.exists() {
            continue;
        }
        let target = pack_path.with_extension(extension);
        match std::fs::hard_link(&source, &target) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                let copy = tempfile::NamedTempFile::new_in(dir)?;
                std::fs::copy(&source, copy.path())?;
                copy.persist(&target).map_err(|e| e.error)?;
            }
            linked => linked?,
        }
    }
    Ok(IngestedPack {
        idx_path: pack_path.with_extension("idx"),
        pack_path,
        ..pack.clone()
    })
}
