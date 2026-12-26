//! Verified multi-pack bitmaps for a complete installed pack inventory.
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use tracing::warn;

use crate::git_command::describe;
use crate::stop::task_failed;
use crate::{GitError, LocalRepo, ObjectId, ge, git_command_in};

#[derive(Debug)]
pub struct VerifiedMidx {
    pub checksum: ObjectId,
    pub bitmap_path: PathBuf,
}

fn checked(command: &mut Command, input: Option<&[u8]>) -> Result<(), GitError> {
    let description = describe(command);
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(input) = input {
        child
            .stdin
            .take()
            .ok_or_else(|| std::io::Error::other("missing git stdin"))?
            .write_all(input)?;
    } else {
        drop(child.stdin.take());
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(GitError::Subprocess {
            cmd: description,
            status: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    Ok(())
}

/// Remove a `multi-pack-index.lock` left behind by a crashed writer.
///
/// The age is the only check. Git holds the lock for the complete write, and it does
/// not touch the file while it computes the bitmap. A live write of more than one hour
/// thus loses its lock to a second writer; `verify_files` then refuses a mix of files.
pub(crate) fn clear_stale_midx_lock(repo: &LocalRepo) {
    let lock = repo.path().join("objects/pack/multi-pack-index.lock");
    let Ok(meta) = std::fs::metadata(&lock) else {
        return;
    };
    let stale = meta
        .modified()
        .ok()
        .and_then(|at| at.elapsed().ok())
        .is_some_and(|age| age > Duration::from_hours(1));
    if stale {
        let _ = std::fs::remove_file(&lock);
    }
}

/// Walk the graph from `commit` and compare the result with the bitmap.
///
/// Git's bitmap writer selects a subset of commits, so a branch tip is not guaranteed
/// to have a bitmap. That leaves ordinary traversal available and must not fail the
/// caller's pack lifecycle. Each other failure can be a bitmap that disagrees with the
/// graph, which would give a client an incomplete pack.
fn test_bitmap(repo: &LocalRepo, commit: &ObjectId) -> Result<(), GitError> {
    let walk = checked(
        git_command_in(repo.path())?
            .env("LC_ALL", "C") // the text of the error is compared below
            .arg("-C")
            .arg(repo.path())
            .args(["rev-list", "--test-bitmap", &commit.to_string()]),
        None,
    );
    match walk {
        Err(GitError::Subprocess { stderr, .. })
            if stderr.contains("doesn't have an indexed bitmap") =>
        {
            warn!(%commit, "no MIDX bitmap for this commit; ordinary traversal remains active");
            Ok(())
        }
        other => other,
    }
}

fn file_digest(path: &Path, kind: gix_hash::Kind) -> Result<ObjectId, GitError> {
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let hash_len = kind.len_in_bytes();
    let payload = size
        .checked_sub(hash_len as u64)
        .ok_or_else(|| GitError::InvalidInput("truncated index checksum".into()))?;
    let mut hashing = gix_hash::io::Write::new(std::io::sink(), kind);
    if std::io::copy(&mut (&mut file).take(payload), &mut hashing)? != payload {
        return Err(GitError::InvalidInput("truncated index contents".into()));
    }
    let digest = hashing.hash.try_finalize().map_err(ge)?;
    file.seek(SeekFrom::Start(payload))?;
    let mut trailer = vec![0; hash_len];
    file.read_exact(&mut trailer)?;
    if digest.as_bytes() != trailer {
        return Err(GitError::InvalidInput("index checksum mismatch".into()));
    }
    Ok(digest)
}

/// Check the exact MIDX and its named bitmap, including both file digests and
/// bitmap-to-MIDX linkage. Existence or a successful Git write is insufficient.
pub fn verify_files(repo: &LocalRepo) -> Result<VerifiedMidx, GitError> {
    let dir = repo.path().join("objects/pack");
    let kind = repo.object_format().kind();
    let index_path = dir.join("multi-pack-index");
    let checksum = file_digest(&index_path, kind)?;
    let mut index_header = [0; 8];
    std::fs::File::open(&index_path)?.read_exact(&mut index_header)?;
    let hash_id = match kind {
        gix_hash::Kind::Sha1 => 1,
        gix_hash::Kind::Sha256 => 2,
        _ => {
            return Err(GitError::InvalidInput(
                "unsupported bitmap object format".into(),
            ));
        }
    };
    if index_header.get(..4) != Some(b"MIDX".as_slice())
        || index_header.get(4) != Some(&1)
        || index_header.get(5) != Some(&hash_id)
    {
        return Err(GitError::InvalidInput(
            "unsupported MIDX header or object format".into(),
        ));
    }
    let bitmap_path = dir.join(format!("multi-pack-index-{checksum}.bitmap"));
    file_digest(&bitmap_path, kind)?;
    let mut file = std::fs::File::open(&bitmap_path)?;
    let mut header = [0; 12];
    file.read_exact(&mut header)?;
    if header.get(..6) != Some(b"BITM\0\x01".as_slice()) || header.get(8..12) == Some(&[0; 4]) {
        return Err(GitError::InvalidInput(
            "missing supported nonempty MIDX bitmap".into(),
        ));
    }
    let mut mapping = vec![0; kind.len_in_bytes()];
    file.read_exact(&mut mapping)?;
    if checksum.as_bytes() != mapping {
        return Err(GitError::InvalidInput(
            "bitmap belongs to another MIDX".into(),
        ));
    }
    Ok(VerifiedMidx {
        checksum,
        bitmap_path,
    })
}

impl LocalRepo {
    /// In-memory cache mode, restored from the manifest on every reconciliation.
    /// It prevents older derived-history maintenance from replacing a full MIDX.
    pub fn set_segmented_midx_mode(&self, enabled: bool) {
        self.inner
            .segmented_midx
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    /// Remove the MIDX, its bitmaps and its `.rev` files. Caller runs off the async runtime.
    ///
    /// An active reader can continue: an open file stays readable, and each pack keeps its own
    /// index. A caller that also removes a pack must exclude readers for that reason.
    pub fn invalidate_midx(&self) -> Result<(), GitError> {
        let dir = self.path().join("objects/pack");
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name == "multi-pack-index"
                || (name.starts_with("multi-pack-index-")
                    && (name.ends_with(".bitmap") || name.ends_with(".rev")))
            {
                match std::fs::remove_file(entry.path()) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }

    /// Build over exactly these installed packs, then check file hashes, Git's
    /// index verification, and a real bitmap graph walk at the captured commit.
    /// The owned pin moves into the worker so cancellation cannot unpin live
    /// files while Git still reads them. Isolated scratch callers can pass `()`.
    pub async fn write_verified_midx<P: Send + 'static>(
        &self,
        packs: &[ObjectId],
        commit: ObjectId,
        pin: P,
    ) -> Result<VerifiedMidx, GitError> {
        let repo = self.clone();
        let packs = packs.to_vec();
        tokio::task::spawn_blocking(move || {
            let _pin = pin;
            if packs.is_empty()
                || commit.kind() != repo.object_format().kind()
                || packs.iter().any(|p| p.kind() != commit.kind())
            {
                return Err(GitError::InvalidInput(
                    "invalid bitmap inventory or commit format".into(),
                ));
            }
            let mut names: Vec<_> = packs.iter().map(|id| format!("pack-{id}.idx")).collect();
            names.sort();
            names.dedup();
            for id in &packs {
                if !repo.pack_path(id).is_file()
                    || !repo.pack_path(id).with_extension("idx").is_file()
                {
                    return Err(GitError::InvalidInput(
                        "bitmap requires every selected pack locally readable".into(),
                    ));
                }
            }
            clear_stale_midx_lock(&repo);
            let input = format!("{}\n", names.join("\n"));
            checked(
                git_command_in(repo.path())?
                    .arg("-C")
                    .arg(repo.path())
                    .args(["multi-pack-index", "write", "--bitmap", "--stdin-packs"]),
                Some(input.as_bytes()),
            )?;
            let verified = verify_files(&repo)
                .and_then(|verified| {
                    checked(
                        git_command_in(repo.path())?
                            .arg("-C")
                            .arg(repo.path())
                            .args(["multi-pack-index", "verify"]),
                        None,
                    )?;
                    Ok(verified)
                })
                .inspect_err(|_| {
                    // Git uses each index and each bitmap that it finds, also a damaged one.
                    if let Err(error) = repo.invalidate_midx() {
                        let path = repo.path().display();
                        warn!(%path, %error, "a refused MIDX stays on the disk");
                    }
                })?;
            if let Err(refused) = test_bitmap(&repo, &commit) {
                // Git uses each bitmap that it finds. The index stays, because it passed its check.
                if let Err(error) = std::fs::remove_file(&verified.bitmap_path) {
                    let path = verified.bitmap_path.display();
                    warn!(%path, %error, "a refused MIDX bitmap stays on the disk");
                }
                return Err(refused);
            }
            checked(
                git_command_in(repo.path())?
                    .arg("-C")
                    .arg(repo.path())
                    .args(["config", "pack.allowPackReuse", "single"]),
                None,
            )?;
            repo.refresh()?;
            Ok(verified)
        })
        .await
        .map_err(task_failed)?
    }
}
