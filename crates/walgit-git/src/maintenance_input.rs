//! Attempt-owned maintenance repositories containing only captured committed inputs.
//!
//! Callers supply an owned reader pin covering the source files. It is moved into
//! the blocking task, so cancellation cannot release it while files are copied.
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use walgit_proto::v1::{PackRef, RefSnapshot};

use crate::stop::task_failed;
use crate::{AbsentSet, GitError, LocalRepo, ObjectFormat, RepoId, ge, git_command_in};

pub struct MaintenanceInput {
    pub repo: LocalRepo,
    pub packs: Vec<PackRef>,
    pub refs: RefSnapshot,
    /// Blobs that the captured view permits to be absent; empty unless the caller sets it.
    pub absent: Arc<AbsentSet>,
    /// Blobs of the selected packs that no output gets; empty unless the caller sets it.
    pub deleted: Arc<AbsentSet>,
    // Drop the repository handles before removing its attempt directory.
    attempt_dir: Option<tempfile::TempDir>,
    root: PathBuf,
    lock: std::fs::File,
}

impl Drop for MaintenanceInput {
    fn drop(&mut self) {
        // Explicit unlock also releases transient fork-inherited descriptors;
        // correctness must not wait for another thread's child to reach exec.
        let _ = self.lock.unlock();
    }
}

impl MaintenanceInput {
    /// Opt into reusable scratch. The caller owns cleanup; this is never durable
    /// repository state and may be deleted to restart from committed inputs.
    pub fn persist(&mut self) -> PathBuf {
        if let Some(attempt) = self.attempt_dir.take() {
            let _ = attempt.keep();
        }
        self.root.clone()
    }
    pub fn scratch_root(&self) -> &Path {
        &self.root
    }
}

/// Reopen disposable scratch only against caller-supplied captured authority.
/// Revalidates original pack bytes and rejects injected objects/alternates.
pub async fn reopen(
    root: PathBuf,
    packs: Vec<PackRef>,
    refs: impl Into<Arc<RefSnapshot>>,
) -> Result<MaintenanceInput, GitError> {
    let refs = refs.into();
    tokio::task::spawn_blocking(move || {
        let refs = Arc::unwrap_or_clone(refs);
        let lock = lock_attempt(&root)?;
        walgit_proto::snapshot::validate(&refs)
            .map_err(|e| GitError::InvalidInput(e.to_string()))?;
        let repo = LocalRepo::open(&root, &RepoId::new("maintenance", "input")?)?
            .ok_or_else(|| GitError::InvalidInput("missing maintenance input".into()))?;
        if repo.object_format().as_str() != refs.object_format {
            return Err(GitError::InvalidInput(
                "scratch object format mismatch".into(),
            ));
        }
        let mut expected = HashSet::new();
        for pack in &packs {
            let oid = gix_hash::ObjectId::from_hex(pack.checksum.as_bytes()).map_err(ge)?;
            if oid.kind() != repo.object_format().kind() || oid.to_string() != pack.checksum {
                return Err(GitError::InvalidInput(
                    "invalid scratch pack checksum".into(),
                ));
            }
            for (ext, required) in [
                ("pack", true),
                ("idx", true),
                ("rev", pack.has_rev),
                ("bitmap", pack.has_bitmap),
                ("commit-graph", pack.has_commit_graph),
            ] {
                if required && !expected.insert(format!("pack-{}.{ext}", pack.checksum)) {
                    return Err(GitError::InvalidInput("duplicate scratch pack".into()));
                }
            }
            verify(&repo, pack, repo.object_format())?;
        }
        let objects = repo.path().join("objects");
        for entry in std::fs::read_dir(&objects)? {
            let entry = entry?;
            if entry.file_name() != "pack" && entry.file_name() != "info" {
                return Err(GitError::InvalidInput(
                    "unexpected loose scratch objects".into(),
                ));
            }
        }
        for entry in std::fs::read_dir(objects.join("pack"))? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || !expected.remove(&entry.file_name().to_string_lossy().into_owned())
            {
                return Err(GitError::InvalidInput(
                    "unexpected scratch pack file".into(),
                ));
            }
        }
        if !expected.is_empty() || std::fs::read_dir(objects.join("info"))?.next().is_some() {
            return Err(GitError::InvalidInput(
                "incomplete scratch files or unexpected object info".into(),
            ));
        }
        repo.load_ref_snapshot(&refs)?;
        repo.refresh()?;
        Ok(MaintenanceInput {
            repo,
            packs,
            refs,
            absent: Arc::default(),
            deleted: Arc::default(),
            root,
            attempt_dir: None,
            lock,
        })
    })
    .await
    .map_err(task_failed)?
}

fn lock_attempt(root: &Path) -> Result<std::fs::File, GitError> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".lock"))?;
    file.try_lock()
        .map_err(|e| GitError::InvalidInput(format!("maintenance attempt is busy: {e}")))?;
    Ok(file)
}

const ATTEMPT_PREFIX: &str = "maintenance-input-";

/// Excludes a sweep between the creation of an attempt directory and its lock.
fn lock_parent(parent: &Path) -> std::io::Result<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(parent.join(".lock"))?;
    file.lock()?;
    Ok(file)
}

/// Result of one sweep. An attempt that cannot be removed does not stop the others.
#[derive(Debug, Default)]
pub struct Swept {
    pub removed: usize,
    /// The first error, with its path.
    pub error: Option<std::io::Error>,
}

impl Swept {
    /// Another process can remove an attempt first, so a missing path is no error.
    fn fail(&mut self, path: &Path, error: &std::io::Error) {
        if error.kind() != std::io::ErrorKind::NotFound && self.error.is_none() {
            let message = format!("{}: {error}", path.display());
            self.error = Some(std::io::Error::new(error.kind(), message));
        }
    }
}

/// Remove each attempt directory that no process owns and no journal names.
/// `named` gives the directory names of the usable journals. The sweep reads them
/// again under the lock of the attempt, because an owner writes its journal under it.
pub fn sweep(
    parent: &Path,
    named: impl Fn() -> std::io::Result<HashSet<std::ffi::OsString>>,
) -> Swept {
    let mut swept = Swept::default();
    let start = std::fs::read_dir(parent).and_then(|entries| Ok((entries, named()?)));
    let (entries, before) = match start {
        Ok(start) => start,
        Err(error) => {
            swept.fail(parent, &error);
            return swept;
        }
    };
    for entry in entries {
        match entry.and_then(|entry| sweep_attempt(parent, &entry, &before, &named)) {
            Ok(removed) => swept.removed += usize::from(removed),
            Err(error) => swept.fail(parent, &error),
        }
    }
    swept
}

/// Returns true if this call removed the attempt.
fn sweep_attempt(
    parent: &Path,
    entry: &std::fs::DirEntry,
    before: &HashSet<std::ffi::OsString>,
    named: &impl Fn() -> std::io::Result<HashSet<std::ffi::OsString>>,
) -> std::io::Result<bool> {
    let name = entry.file_name();
    if !name.to_string_lossy().starts_with(ATTEMPT_PREFIX)
        || !entry.file_type()?.is_dir()
        || before.contains(&name)
    {
        return Ok(false);
    }
    let path = entry.path();
    let at = |e: std::io::Error| std::io::Error::new(e.kind(), format!("{}: {e}", path.display()));
    let gate = lock_parent(parent)?;
    let _owner = match lock_attempt(&path) {
        Ok(owner) => owner,
        Err(GitError::Io(error)) => return Err(at(error)),
        Err(_) => return Ok(false),
    };
    drop(gate);
    if named()?.contains(&name) {
        return Ok(false);
    }
    std::fs::remove_dir_all(&path).map_err(at)?;
    Ok(true)
}

/// Build and verify an isolated input ODB on a blocking worker. `source` is the
/// bare repository directory. No loose objects, alternates, MIDX, or uncommitted
/// packs from that directory enter the attempt. Scratch is disposable progress.
pub async fn prepare<P: Send + 'static>(
    source: PathBuf,
    scratch_parent: PathBuf,
    packs: Vec<PackRef>,
    refs: impl Into<Arc<RefSnapshot>>,
    reader_pin: P,
) -> Result<MaintenanceInput, GitError> {
    let refs = refs.into();
    tokio::task::spawn_blocking(move || {
        let refs = Arc::unwrap_or_clone(refs);
        let _pin = reader_pin;
        prepare_blocking(&source, &scratch_parent, packs, refs)
    })
    .await
    .map_err(task_failed)?
}

fn prepare_blocking(
    source: &Path,
    scratch_parent: &Path,
    packs: Vec<PackRef>,
    refs: RefSnapshot,
) -> Result<MaintenanceInput, GitError> {
    walgit_proto::snapshot::validate(&refs).map_err(|e| GitError::InvalidInput(e.to_string()))?;
    let format = match refs.object_format.as_str() {
        "sha1" => ObjectFormat::Sha1,
        "sha256" => ObjectFormat::Sha256,
        _ => unreachable!("validated snapshot"),
    };
    let mut seen = HashSet::new();
    for pack in &packs {
        if pack.checksum.len() != format.kind().len_in_hex()
            || !pack
                .checksum
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !seen.insert(&pack.checksum)
        {
            return Err(GitError::InvalidInput(
                "invalid or duplicate committed pack checksum".into(),
            ));
        }
    }
    std::fs::create_dir_all(scratch_parent)?;
    let gate = lock_parent(scratch_parent)?;
    let attempt = tempfile::Builder::new()
        .prefix(ATTEMPT_PREFIX)
        .tempdir_in(scratch_parent)?;
    let lock = lock_attempt(attempt.path())?;
    drop(gate);
    let repo = LocalRepo::init(
        attempt.path(),
        &RepoId::new("maintenance", "input")?,
        format,
    )?;
    for descriptor in &packs {
        let name = format!("pack-{}", descriptor.checksum);
        for (ext, required) in [
            ("pack", true),
            ("idx", true),
            ("rev", descriptor.has_rev),
            ("bitmap", descriptor.has_bitmap),
            ("commit-graph", descriptor.has_commit_graph),
        ] {
            if !required {
                continue;
            }
            let from = source.join("objects/pack").join(format!("{name}.{ext}"));
            // Copy, rather than hard-link, so subsequent scratch tools cannot
            // mutate serving inodes, including side files.
            if !std::fs::metadata(&from)?.is_file() {
                return Err(GitError::InvalidInput(
                    "committed input is not a file".into(),
                ));
            }
            std::fs::copy(
                from,
                repo.path()
                    .join("objects/pack")
                    .join(format!("{name}.{ext}")),
            )?;
        }
        verify(&repo, descriptor, format)?;
    }
    repo.load_ref_snapshot(&refs)?;
    repo.refresh()?;
    Ok(MaintenanceInput {
        repo,
        packs,
        refs,
        absent: Arc::default(),
        deleted: Arc::default(),
        root: attempt.path().to_path_buf(),
        attempt_dir: Some(attempt),
        lock,
    })
}

pub(crate) fn verify(
    repo: &LocalRepo,
    expected: &PackRef,
    format: ObjectFormat,
) -> Result<(), GitError> {
    let path = repo
        .path()
        .join("objects/pack")
        .join(format!("pack-{}.pack", expected.checksum));
    let idx_path = path.with_extension("idx");
    if std::fs::metadata(&path)?.len() != expected.pack_size
        || std::fs::metadata(&idx_path)?.len() != expected.idx_size
    {
        return Err(GitError::InvalidInput(
            "committed pack/index size mismatch".into(),
        ));
    }
    let index = gix_pack::index::File::at(&idx_path, format.kind()).map_err(ge)?;
    let pack = gix_pack::data::File::at(&path, format.kind()).map_err(ge)?;
    let stop = AtomicBool::new(false);
    let mut progress = gix_features::progress::Discard;
    index.verify_checksum(&mut progress, &stop).map_err(ge)?;
    let actual = pack.verify_checksum(&mut progress, &stop).map_err(ge)?;
    if actual.to_string() != expected.checksum
        || index.pack_checksum() != actual
        || u64::from(index.num_objects()) != expected.object_count
        || index.num_objects() != pack.num_objects()
    {
        return Err(GitError::InvalidInput(
            "committed pack/index inventory mismatch".into(),
        ));
    }
    // Git verifies every index entry against the decoded object, including CRCs
    // and delta dependencies. No verbose object inventory is collected in RAM.
    let output = git_command_in(repo.path())?
        .arg("-C")
        .arg(repo.path())
        .args(["verify-pack"])
        .arg(&idx_path)
        .stdout(Stdio::null())
        .output()?;
    if !output.status.success() {
        return Err(GitError::Subprocess {
            cmd: "git verify-pack".into(),
            status: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::process::Command;

    fn git(repo: &LocalRepo, args: &[&str], input: &str) -> String {
        let mut child = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    fn add_pack(repo: &LocalRepo, text: &str) -> (PackRef, String) {
        let oid = git(repo, &["hash-object", "-w", "--stdin"], text);
        let prefix = repo.path().join("objects/pack/pack");
        let checksum = git(
            repo,
            &["pack-objects", prefix.to_str().unwrap()],
            &format!("{oid}\n"),
        );
        let path = prefix.with_file_name(format!("pack-{checksum}.pack"));
        (
            PackRef {
                checksum,
                pack_size: std::fs::metadata(&path).unwrap().len(),
                idx_size: std::fs::metadata(path.with_extension("idx")).unwrap().len(),
                object_count: 1,
                ..Default::default()
            },
            oid,
        )
    }

    #[tokio::test]
    async fn exact_inventory_conserves_unreachable_objects_and_excludes_uncommitted_inputs() {
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let root = tempfile::tempdir().unwrap();
            let source =
                LocalRepo::init(root.path(), &RepoId::new("test", "source").unwrap(), format)
                    .unwrap();
            let (committed, oid) = add_pack(&source, "committed unreachable blob");
            let (extra, _) = add_pack(&source, "uncommitted blob");
            let snap = RefSnapshot {
                object_format: format.as_str().into(),
                head_target: "refs/heads/main".into(),
                ..Default::default()
            };
            let input = prepare(
                source.path().to_path_buf(),
                root.path().join("scratch"),
                vec![committed.clone()],
                snap.clone(),
                (),
            )
            .await
            .unwrap();
            assert_eq!(input.packs, vec![committed]);
            assert_eq!(input.refs, snap);
            assert_eq!(
                git(&input.repo, &["cat-file", "blob", &oid], ""),
                "committed unreachable blob"
            );
            let pack_dir = input.repo.path().join("objects/pack");
            assert_eq!(std::fs::read_dir(&pack_dir).unwrap().count(), 2);
            assert!(
                !pack_dir
                    .join(format!("pack-{}.pack", extra.checksum))
                    .exists()
            );
            assert!(!input.repo.path().join("objects/info/alternates").exists());
            let path = input.repo.path().to_path_buf();
            drop(input);
            assert!(!path.exists());
            assert!(source.path().exists());
        }
    }

    #[tokio::test]
    async fn missing_corrupt_or_mismatched_committed_inputs_fail_closed() {
        let root = tempfile::tempdir().unwrap();
        let source = LocalRepo::init(
            root.path(),
            &RepoId::new("test", "source").unwrap(),
            ObjectFormat::Sha1,
        )
        .unwrap();
        let (pack, _) = add_pack(&source, "committed blob");
        let snapshot = RefSnapshot {
            object_format: "sha1".into(),
            ..Default::default()
        };
        let mut cases = Vec::new();
        let mut bad = pack.clone();
        bad.checksum = "../escape".into();
        cases.push(bad);
        let mut bad = pack.clone();
        bad.object_count += 1;
        cases.push(bad);
        let mut bad = pack.clone();
        bad.has_bitmap = true;
        cases.push(bad);
        for bad in cases {
            assert!(
                prepare(
                    source.path().to_path_buf(),
                    root.path().join("scratch"),
                    vec![bad],
                    snapshot.clone(),
                    ()
                )
                .await
                .is_err()
            );
        }
        let path = source
            .path()
            .join("objects/pack")
            .join(format!("pack-{}.pack", pack.checksum));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[12] ^= 1;
        std::fs::remove_file(&path).unwrap();
        std::fs::write(path, bytes).unwrap();
        assert!(
            prepare(
                source.path().to_path_buf(),
                root.path().join("scratch"),
                vec![pack],
                snapshot,
                ()
            )
            .await
            .is_err()
        );
    }
}

#[cfg(test)]
mod sweep_tests {
    use super::*;

    #[test]
    fn a_sweep_removes_only_attempts_without_an_owner_and_a_journal() {
        let parent = tempfile::tempdir().unwrap();
        let make = |name: &str| {
            let path = parent.path().join(name);
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join("data"), "x").unwrap();
            path
        };
        let [free, owned, named, late, other] = [
            "maintenance-input-free",
            "maintenance-input-owned",
            "maintenance-input-named",
            "maintenance-input-late",
            "journals",
        ]
        .map(make);
        let owner = lock_attempt(&owned).unwrap();
        let reads = std::cell::Cell::new(0);
        let names = || {
            reads.set(reads.get() + 1);
            let mut names = HashSet::from(["maintenance-input-named".into()]);
            // The owner of `late` writes its journal and stops during the sweep.
            if reads.get() > 1 {
                names.insert("maintenance-input-late".into());
            }
            Ok(names)
        };
        let swept = sweep(parent.path(), names);
        assert!(swept.error.is_none(), "{:?}", swept.error);
        assert_eq!(swept.removed, 1);
        assert!(!free.exists());
        for kept in [&owned, &named, &late, &other] {
            assert!(kept.join("data").exists(), "{}", kept.display());
        }
        // No sweep takes the lock of a named attempt, so a resume never finds it busy.
        assert!(!named.join(".lock").exists());
        drop(owner);
        // A child of another test can hold a copy of the lock until its `exec`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut removed = 0;
        while removed < 3 && std::time::Instant::now() < deadline {
            removed += sweep(parent.path(), || Ok(HashSet::new())).removed;
        }
        assert_eq!(removed, 3);
        assert!(other.exists());
    }

    /// Root ignores the mode of a directory, so this test needs an ordinary user.
    #[cfg(unix)]
    #[test]
    fn a_sweep_continues_after_an_attempt_that_it_cannot_remove() {
        use std::os::unix::fs::PermissionsExt;
        let parent = tempfile::tempdir().unwrap();
        let mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        // `read_dir` has no fixed order, so blocked attempts alternate with free ones.
        let attempts: Vec<_> = (0..16)
            .map(|n| parent.path().join(format!("maintenance-input-{n}")))
            .collect();
        for (n, path) in attempts.iter().enumerate() {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join(".lock"), "").unwrap();
            std::fs::write(path.join("data"), "x").unwrap();
            mode(path, if n % 2 == 0 { 0o500 } else { 0o700 });
        }
        let swept = sweep(parent.path(), || Ok(HashSet::new()));
        for path in attempts.iter().step_by(2) {
            assert!(path.join("data").exists(), "{}", path.display());
            mode(path, 0o700);
        }
        assert_eq!(swept.removed, 8);
        let error = swept.error.expect("the sweep reports the blocked attempt");
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        assert!(error.to_string().contains("maintenance-input-"), "{error}");
    }

    #[test]
    fn a_missing_attempt_is_no_error_of_a_sweep() {
        let parent = tempfile::tempdir().unwrap();
        for n in 0..4 {
            std::fs::create_dir(parent.path().join(format!("maintenance-input-{n}"))).unwrap();
        }
        let reads = std::cell::Cell::new(0);
        let names = || {
            reads.set(reads.get() + 1);
            // Another process removes each attempt after the sweep has its lock.
            if reads.get() > 1 {
                for n in 0..4 {
                    let _ = std::fs::remove_dir_all(
                        parent.path().join(format!("maintenance-input-{n}")),
                    );
                }
            }
            Ok(HashSet::new())
        };
        let swept = sweep(parent.path(), names);
        assert!(swept.error.is_none(), "{:?}", swept.error);
        assert_eq!(swept.removed, 0);
    }

    #[test]
    fn a_sweep_waits_for_the_creation_of_an_attempt() {
        let parent = tempfile::tempdir().unwrap();
        let gate = lock_parent(parent.path()).unwrap();
        let path = parent.path().join("maintenance-input-new");
        std::fs::create_dir(&path).unwrap();
        let root = parent.path().to_path_buf();
        let swept = std::thread::spawn(move || sweep(&root, || Ok(HashSet::new())));
        std::thread::sleep(std::time::Duration::from_millis(200));
        let _owner = lock_attempt(&path).unwrap();
        drop(gate);
        assert_eq!(swept.join().unwrap().removed, 0);
        assert!(path.exists());
    }

    #[test]
    fn the_creation_of_an_attempt_waits_for_a_sweep() {
        let parent = tempfile::tempdir().unwrap();
        let attempts = || {
            std::fs::read_dir(parent.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter(|name| name.to_string_lossy().starts_with(ATTEMPT_PREFIX))
                .count()
        };
        let refs = RefSnapshot {
            object_format: "sha1".into(),
            head_target: "refs/heads/main".into(),
            ..Default::default()
        };
        // A sweep holds this lock while it takes the lock of an attempt.
        let gate = lock_parent(parent.path()).unwrap();
        let root = parent.path().to_path_buf();
        let prepared = std::thread::spawn(move || prepare_blocking(&root, &root, Vec::new(), refs));
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while !prepared.is_finished() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(attempts(), 0, "an attempt exists without the parent lock");
        assert!(!prepared.is_finished());
        drop(gate);
        let input = prepared.join().unwrap().unwrap();
        assert!(input.scratch_root().exists());
        assert_eq!(attempts(), 1);
    }
}
