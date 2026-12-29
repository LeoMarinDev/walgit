//! Fetch of a history in two steps: first all commits and trees, then only the file
//! contents that the caller names.
//!
//! All work is in a private directory. This module knows no manifest, no record and no
//! policy: the caller installs and publishes the joined pack.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::Instant;

use crate::live_packs::{LivePack, link_live_packs};
use crate::remote_access::{
    Limit, PrivateDir, RemoteAccess, RemoteCommand, RemoteError, base_command, base_command_in,
};
use crate::special_files::{self, SpecialFiles};
use crate::stop::{child_output, pause, task_failed, with_cpu_steps};
use crate::{AbsentSet, GitError, IngestedPack, LocalRepo, ObjectId, RepoId, check_configuration};

/// Name prefix of the directories of [`Scratch`], for
/// [`clear_leftovers`](crate::remote_access::clear_leftovers).
pub const FETCH_PREFIX: &str = "fetch-";

/// Limits of one fetch. `stop` ends the work without a result.
pub struct Watch<'a> {
    pub deadline: Instant,
    /// For the received files, for the joined pack and for the result, each one alone.
    pub max_bytes: u64,
    pub stop: &'a (dyn Fn() -> bool + Send + Sync),
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error(transparent)]
    Remote(#[from] RemoteError),
    #[error(transparent)]
    Git(#[from] GitError),
    /// `index-pack` refused the objects of the remote.
    #[error("the received objects are not valid")]
    InvalidPack(#[source] GitError),
    #[error("the remote sent file contents in the first step")]
    FilterUnsupported,
    #[error("size limit reached")]
    TooLarge,
    #[error("interrupted")]
    Interrupted,
}

/// Private directory of one fetch. Drop deletes it. Each blocking closure owns a clone
/// of the `Arc`, so the directory stays until the last of them ends.
pub struct Scratch {
    /// None only during the drop.
    dir: Option<PrivateDir>,
    root: PathBuf,
    git: PathBuf,
    id: RepoId,
    format: gix_hash::Kind,
    /// Packs that the last call of `fetch_history` made.
    history_packs: Mutex<Vec<PathBuf>>,
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let dir = self.dir.take();
        // The delete of a large directory must not block the async runtime.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || drop(dir));
        }
    }
}

impl Scratch {
    /// Makes the directory below `parent`, and in it an empty repository for the packs.
    pub async fn create(
        parent: &Path,
        git: &Path,
        id: &RepoId,
        format: gix_hash::Kind,
    ) -> Result<Arc<Self>, GitError> {
        let parent = parent.to_path_buf();
        let dir = blocking(move || Ok(PrivateDir::create(&parent, FETCH_PREFIX)?)).await?;
        let scratch = Arc::new(Self {
            root: dir.path().to_path_buf(),
            dir: Some(dir),
            git: git.to_path_buf(),
            id: id.clone(),
            format,
            history_packs: Mutex::new(Vec::new()),
        });
        scratch.init(&scratch.fetch_dir()).await?;
        // `git` then accepts that objects are absent, and marks each received pack.
        for (key, value) in [
            ("remote.origin.promisor", "true"),
            ("remote.origin.partialCloneFilter", "blob:none"),
        ] {
            let mut command = scratch.command(&scratch.fetch_dir())?;
            command.args(["config", key, value]);
            output(command, "config").await?;
        }
        Ok(scratch)
    }

    /// The repository that receives the packs.
    pub fn fetch_dir(&self) -> PathBuf {
        self.root.join("fetch.git")
    }

    fn live_dir(&self) -> PathBuf {
        self.root.join("live")
    }

    /// A local command. It cannot contact a remote and has no credential.
    fn command(&self, git_dir: &Path) -> Result<Command, GitError> {
        let mut command = base_command_in(&self.git, &self.root, git_dir)?;
        command.current_dir(&self.root).kill_on_drop(true);
        Ok(command)
    }

    /// An empty bare repository with the live packs as its only alternate.
    async fn init(self: &Arc<Self>, git_dir: &Path) -> Result<(), GitError> {
        check_configuration(git_dir)?;
        let mut command = base_command(&self.git, &self.root);
        command
            .args(["init", "--quiet", "--bare", "--template="])
            .arg(format!("--object-format={}", self.format))
            .arg(git_dir)
            .current_dir(&self.root)
            .kill_on_drop(true);
        output(command, "init").await?;
        let scratch = Arc::clone(self);
        let info = git_dir.join("objects/info");
        blocking(move || {
            std::fs::create_dir_all(scratch.live_dir().join("pack"))?;
            std::fs::create_dir_all(&info)?;
            let mut line = scratch.live_dir().into_os_string();
            line.push("\n");
            std::fs::write(info.join("alternates"), line.as_encoded_bytes())?;
            Ok(())
        })
        .await
    }

    /// Replaces the links in `live` with links to `packs`. `guard` keeps the packs in
    /// their place until the last link exists. A link keeps the data after an unlink.
    pub async fn link_live(
        self: &Arc<Self>,
        packs: Vec<LivePack>,
        guard: impl Send + 'static,
    ) -> Result<(), GitError> {
        let scratch = Arc::clone(self);
        blocking(move || {
            let live = scratch.live_dir().join("pack");
            link_live_packs(&packs, &live)?;
            for LivePack { checksum, .. } in &packs {
                // Without this mark, `git` copies local objects that a received pack
                // names into a second pack, and that pack has file contents.
                std::fs::write(live.join(format!("pack-{checksum}.promisor")), b"")?;
            }
            drop(guard);
            Ok(())
        })
        .await
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, GitError> + Send + 'static,
) -> Result<T, GitError> {
    // Nothing can end this task, and a refresh of a large repository can take many minutes.
    let _pause = pause();
    tokio::task::spawn_blocking(work)
        .await
        .map_err(task_failed)?
}

/// Runs a local command to its end and returns its stdout.
pub(crate) async fn output(command: Command, name: &str) -> Result<Vec<u8>, GitError> {
    run(command, name, Stdio::null()).await
}

async fn run(mut command: Command, name: &str, stdin: Stdio) -> Result<Vec<u8>, GitError> {
    let out = child_output(command.stdin(stdin)).await?;
    checked(out, name)
}

/// As [`output`], with `input` on stdin.
pub(crate) async fn filter(
    mut command: Command,
    name: &str,
    input: Vec<u8>,
    stdout: Stdio,
) -> Result<Vec<u8>, GitError> {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(stdout)
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let stdin = child.stdin.take();
    let write = async move {
        let Some(mut stdin) = stdin else {
            return Ok(());
        };
        match stdin.write_all(&input).await {
            // The command ended early. Its exit code and its message have the reason.
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
            other => other,
        }
    };
    let pid = child.id();
    let both = async { tokio::try_join!(child.wait_with_output(), write) };
    let (out, ()) = with_cpu_steps(pid, Box::pin(both)).await?;
    checked(out, name)
}

fn checked(out: std::process::Output, name: &str) -> Result<Vec<u8>, GitError> {
    if out.status.success() {
        return Ok(out.stdout);
    }
    Err(GitError::Subprocess {
        cmd: format!("git {name}"),
        status: out.status.code(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    })
}

/// How often a running fetch looks at its limits.
pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis(200);

/// Runs `work` until its end or until a limit of `watch`. `git` has no limit for the
/// size of a fetch, so this measures the files below `objects`. The drop of `work`
/// ends its processes.
async fn watched<T>(
    objects: &Path,
    watch: &Watch<'_>,
    work: impl Future<Output = Result<T, FetchError>>,
) -> Result<T, FetchError> {
    let result = tokio::select! {
        biased;
        end = limit_reached(objects, watch) => return Err(end),
        result = work => result?,
    };
    // A fast remote can end between two looks.
    check_size(objects, watch.max_bytes).await?;
    Ok(result)
}

async fn limit_reached(objects: &Path, watch: &Watch<'_>) -> FetchError {
    loop {
        if (watch.stop)() {
            return FetchError::Interrupted;
        }
        if Instant::now() >= watch.deadline {
            return RemoteError::Limit(Limit::Time).into();
        }
        if let Err(end) = check_size(objects, watch.max_bytes).await {
            return end;
        }
        let next = Instant::now() + WATCH_INTERVAL;
        tokio::time::sleep_until(next.min(watch.deadline)).await;
    }
}

async fn check_size(objects: &Path, max_bytes: u64) -> Result<(), FetchError> {
    let objects = objects.to_path_buf();
    if blocking(move || Ok(size_below(&objects)?)).await? > max_bytes {
        return Err(FetchError::TooLarge);
    }
    Ok(())
}

/// The size of all files below `dir`. `git` renames and deletes files at the same
/// time, so an absent entry counts as empty.
pub(crate) fn size_below(dir: &Path) -> std::io::Result<u64> {
    let Some(entries) = if_present(std::fs::read_dir(dir))? else {
        return Ok(0);
    };
    let mut size = 0_u64;
    for entry in entries {
        let entry = entry?;
        let Some(data) = if_present(entry.metadata())? else {
            continue;
        };
        size = size.saturating_add(if data.is_dir() {
            size_below(&entry.path())?
        } else {
            data.len()
        });
    }
    Ok(size)
}

fn if_present<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The name of the pack in the output of `index-pack`. With `--fsck-objects`, other
/// IDs can come before this line.
fn pack_name(out: &[u8]) -> Result<ObjectId, GitError> {
    out.split(|b| *b == b'\n')
        .find_map(|line| {
            line.strip_prefix(b"pack\t")
                .or_else(|| line.strip_prefix(b"keep\t"))
        })
        .and_then(|hex| ObjectId::from_hex(hex).ok())
        .ok_or_else(|| GitError::Protocol("index-pack gave no pack name".into()))
}

/// `git fetch --quiet` writes nothing to stdout.
pub(crate) const MAX_FETCH_OUTPUT: usize = 64 * 1024;

pub(crate) const FETCH_OPTIONS: &[&str] = &[
    "--no-tags",
    "--no-write-fetch-head",
    "--no-auto-gc",
    "--no-recurse-submodules",
    "--quiet",
];

/// The configuration of each `git fetch` from `access`.
pub(crate) fn fetch_config(access: &RemoteAccess) -> Vec<(&str, &str)> {
    vec![
        ("remote.origin.url", access.url().as_str()),
        // Without it, `git` sends the ID of each ref of an alternate to the remote.
        ("core.alternateRefsPrefixes", "refs/none/"),
        ("protocol.version", "2"),
        ("fetch.unpackLimit", "1"),
        ("transfer.unpackLimit", "1"),
        ("fetch.writeCommitGraph", "false"),
        ("gc.auto", "0"),
    ]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Found {
    Absent,
    Blob,
    Other,
}

impl Scratch {
    /// First step: all commits, trees and tags of `tips`. The remote learns only the IDs
    /// `haves`, and only those that are present. Returns the tips that were absent before.
    pub async fn fetch_history(
        self: &Arc<Self>,
        access: &RemoteAccess,
        haves: &[ObjectId],
        tips: &[ObjectId],
        watch: &Watch<'_>,
    ) -> Result<Vec<ObjectId>, FetchError> {
        let dir = self.fetch_dir();
        let work = async {
            let found = self.find(&dir, tips).await?;
            let absent = with_state(&found, |state| state == Found::Absent);
            let known = self.find(&dir, haves).await?;
            let known = with_state(&known, |state| state != Found::Absent);
            self.replace_refs(&dir, "refs/have/", &known).await?;

            let before = self.packs().await?;
            let names: Vec<String> = tips.iter().map(ToString::to_string).collect();
            let mut args = vec!["--filter=blob:none", "origin"];
            args.extend(names.iter().map(String::as_str));
            self.fetch(access, &args, &[], None, watch.deadline).await?;
            let mut packs = self.packs().await?;
            packs.retain(|pack| !before.contains(pack));
            *self.history_packs() = packs;
            Ok(absent)
        };
        watched(&dir.join("objects"), watch, work).await
    }

    /// [`FetchError::FilterUnsupported`] if a pack of the last `fetch_history` call has
    /// a blob that is not in `named`: the remote ignored the filter. It always sends a blob
    /// that a tip names, for example a tag of a blob.
    pub async fn check_no_contents(&self, named: &AbsentSet) -> Result<(), FetchError> {
        let packs = self.history_packs().clone();
        for pack in &packs {
            let ids = self.pack_ids(pack).await?;
            let found = self.find(&self.fetch_dir(), &ids).await?;
            let other = |id: &ObjectId, state: Found| state == Found::Blob && !named.contains(id);
            if found.iter().any(|(id, state)| other(id, *state)) {
                return Err(FetchError::FilterUnsupported);
            }
        }
        Ok(())
    }

    /// Second step: exactly these blobs. An empty set starts no process.
    pub async fn fetch_contents(
        &self,
        access: &RemoteAccess,
        ids: &AbsentSet,
        watch: &Watch<'_>,
    ) -> Result<(), FetchError> {
        if ids.is_empty() {
            return Ok(());
        }
        // The remote has nothing to compare with a blob, so it gets no `have` line.
        let config = [("fetch.negotiationAlgorithm", "noop")];
        let input = Some(lines(ids.as_slice()));
        let work = self.fetch(
            access,
            &["--stdin", "origin"],
            &config,
            input,
            watch.deadline,
        );
        watched(&self.fetch_dir().join("objects"), watch, work).await
    }

    async fn fetch(
        &self,
        access: &RemoteAccess,
        args: &[&str],
        config: &[(&str, &str)],
        stdin: Option<Vec<u8>>,
        deadline: Instant,
    ) -> Result<(), FetchError> {
        let dir = self.fetch_dir();
        check_configuration(&dir)?;
        let dir = dir
            .to_str()
            .ok_or_else(|| GitError::InvalidInput("the cache path is not UTF-8".into()))?;
        let mut all = vec!["--git-dir", dir, "fetch"];
        all.extend(FETCH_OPTIONS);
        all.extend(args);
        let mut pairs = fetch_config(access);
        pairs.extend(config);
        let command = RemoteCommand {
            args: &all,
            config: &pairs,
            stdin,
            max_stdout: MAX_FETCH_OUTPUT,
            deadline,
        };
        access.run(command).await?;
        Ok(())
    }
}

impl Scratch {
    fn history_packs(&self) -> MutexGuard<'_, Vec<PathBuf>> {
        self.history_packs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The received packs, without the live packs.
    async fn packs(&self) -> Result<Vec<PathBuf>, GitError> {
        let dir = self.fetch_dir().join("objects/pack");
        blocking(move || {
            let mut packs = Vec::new();
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if path.extension().is_some_and(|ext| ext == "pack") {
                    packs.push(path);
                }
            }
            packs.sort_unstable();
            Ok(packs)
        })
        .await
    }

    async fn pack_ids(&self, pack: &Path) -> Result<Vec<ObjectId>, GitError> {
        let idx = tokio::fs::File::open(pack.with_extension("idx")).await?;
        let mut command = self.command(&self.fetch_dir())?;
        command
            .arg("show-index")
            .arg(format!("--object-format={}", self.format));
        let out = run(command, "show-index", idx.into_std().await.into()).await?;
        // `<offset> <id> (<crc>)`
        text_lines(&out)
            .map(|line| {
                line.split(|b| *b == b' ')
                    .nth(1)
                    .and_then(|hex| ObjectId::from_hex(hex).ok())
                    .ok_or_else(|| GitError::Protocol("unexpected show-index line".into()))
            })
            .collect()
    }

    /// The state of each ID in `git_dir` and its alternates, in the sequence of `ids`.
    async fn find(
        &self,
        git_dir: &Path,
        ids: &[ObjectId],
    ) -> Result<Vec<(ObjectId, Found)>, GitError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut command = self.command(git_dir)?;
        command.args(["cat-file", "--batch-check", "--buffer"]);
        let out = filter(command, "cat-file", lines(ids), Stdio::piped()).await?;
        let unexpected = || GitError::Protocol("unexpected cat-file line".into());
        let mut found = Vec::with_capacity(ids.len());
        let mut answers = text_lines(&out);
        for id in ids {
            // `<id> <type> <size>` or `<id> missing`
            let mut words = answers.next().ok_or_else(unexpected)?.split(|b| *b == b' ');
            if words.next() != Some(id.to_string().as_bytes()) {
                return Err(unexpected());
            }
            let state = match words.next() {
                Some(b"missing") => Found::Absent,
                Some(b"blob") => Found::Blob,
                Some(b"commit" | b"tree" | b"tag") => Found::Other,
                _ => return Err(unexpected()),
            };
            found.push((*id, state));
        }
        Ok(found)
    }

    /// Makes `<prefix><n>` for each of `ids` the only refs below `prefix`.
    async fn replace_refs(
        &self,
        git_dir: &Path,
        prefix: &str,
        ids: &[ObjectId],
    ) -> Result<(), GitError> {
        let mut command = self.command(git_dir)?;
        command.args(["for-each-ref", "--format=%(refname)", prefix]);
        let old = output(command, "for-each-ref").await?;
        let (prefix, ids) = (prefix.to_string(), ids.to_vec());
        let input = blocking(move || Ok(ref_commands(&prefix, &ids, &old))).await?;
        if input.is_empty() {
            return Ok(());
        }
        let mut command = self.command(git_dir)?;
        command.args(["update-ref", "--stdin"]);
        filter(command, "update-ref", input, Stdio::piped()).await?;
        Ok(())
    }
}

/// The input of `git update-ref` that replaces the refs `old` with `<prefix><n>` for each of
/// `ids`. It examines all refs, so call it on a blocking thread.
fn ref_commands(prefix: &str, ids: &[ObjectId], old: &[u8]) -> Vec<u8> {
    let new: Vec<String> = (0..ids.len()).map(|n| format!("{prefix}{n}")).collect();
    let kept: HashSet<&[u8]> = new.iter().map(String::as_bytes).collect();
    let mut input = Vec::new();
    for name in text_lines(old).filter(|name| !kept.contains(name)) {
        input.extend_from_slice(b"delete ");
        input.extend_from_slice(name);
        input.push(b'\n');
    }
    for (name, id) in new.iter().zip(ids) {
        input.extend_from_slice(format!("update {name} {id}\n").as_bytes());
    }
    input
}

impl Scratch {
    /// Joins the received packs in a new repository that has the live packs as its
    /// alternate. A blob that `required` does not name stays out. The refs of the new
    /// repository are `present`. `None`: the live packs have each object.
    pub async fn join(
        self: &Arc<Self>,
        required: &AbsentSet,
        present: &[ObjectId],
        fsck: bool,
        watch: &Watch<'_>,
    ) -> Result<(LocalRepo, Option<IngestedPack>), FetchError> {
        // The joined pack can be much larger than the received files: a received delta can
        // have a live base.
        let dir = self.root.join("joined");
        let joined = dir.join("joined.pack");
        let (scratch, new) = (Arc::clone(self), dir.clone());
        let work = async {
            blocking(move || {
                let _scratch = scratch;
                Ok(std::fs::create_dir_all(new)?)
            })
            .await?;
            Ok(self.write_joined(required, &joined).await?)
        };
        let count = watched(&dir, watch, work).await?;

        let result = self.root.join("result");
        let root = result.clone();
        let work = async {
            let git_dir = self.id.local_dir(&root);
            let (scratch, old) = (Arc::clone(self), root.clone());
            blocking(move || {
                let _scratch = scratch;
                if_present(std::fs::remove_dir_all(old))?;
                Ok(())
            })
            .await?;
            self.init(&git_dir).await?;
            self.replace_refs(&git_dir, "refs/present/", present)
                .await?;

            let pack = if count == 0 {
                None
            } else {
                let opts = IndexPackOptions { fsck, thin: false };
                let pack = index_pack_with_absent(&self.git, &git_dir, &joined, opts).await;
                Some(pack.map_err(|e| match e {
                    e @ GitError::Subprocess { .. } => FetchError::InvalidPack(e),
                    e => FetchError::Git(e),
                })?)
            };
            let scratch = Arc::clone(self);
            let repo = blocking(move || LocalRepo::open(&root, &scratch.id)).await?;
            let repo = repo.ok_or_else(|| {
                GitError::Io(std::io::Error::other("the joined repository is absent"))
            })?;
            Ok((repo, pack))
        };
        watched(&result, watch, work).await
    }

    /// Checks the special files that `pack` has. `index-pack` checks such a file only
    /// beside its tree, which can be in a live pack. `repo` and `pack` are the result of
    /// [`join`](Self::join).
    pub async fn check_special(
        self: &Arc<Self>,
        repo: &LocalRepo,
        pack: &IngestedPack,
        mut files: SpecialFiles,
        watch: &Watch<'_>,
    ) -> Result<(), FetchError> {
        if files.is_empty() {
            return Ok(());
        }
        let dir = self.root.join("check.git");
        let work = async {
            let ids = self.pack_ids(&pack.pack_path).await?;
            let ids: HashSet<ObjectId> = ids.into_iter().collect();
            files.retain(|(id, _)| ids.contains(id));
            match special_files::check(&self.git, &dir, self, repo, &files).await? {
                Some(e) => Err(FetchError::InvalidPack(e)),
                None => Ok(()),
            }
        };
        watched(&dir, watch, work).await
    }

    /// The IDs of `required` that a received pack has.
    pub async fn received_contents(&self, required: &AbsentSet) -> Result<Vec<ObjectId>, GitError> {
        let mut ids = Vec::new();
        for pack in self.packs().await? {
            let received = self.pack_ids(&pack).await?.into_iter();
            ids.extend(received.filter(|id| required.contains(id)));
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// Writes one pack with the received objects that no live pack has. Returns their
    /// number.
    async fn write_joined(&self, required: &AbsentSet, file: &Path) -> Result<u32, GitError> {
        let mut ids = Vec::new();
        for pack in self.packs().await? {
            let found = self
                .find(&self.fetch_dir(), &self.pack_ids(&pack).await?)
                .await?;
            ids.extend(
                found
                    .into_iter()
                    .filter(|(id, state)| *state != Found::Blob || required.contains(id))
                    .map(|(id, _)| id),
            );
        }
        ids.sort_unstable();
        ids.dedup();

        let mut command = self.command(&self.fetch_dir())?;
        command.args([
            "pack-objects",
            "--quiet",
            "--local",
            "--delta-base-offset",
            "--stdout",
        ]);
        let out = tokio::fs::File::create(file).await?.into_std().await;
        filter(command, "pack-objects", lines(&ids), out.into()).await?;

        // `PACK`, the version, then the number of objects.
        let mut header = [0_u8; 12];
        let mut pack = tokio::fs::File::open(file).await?;
        pack.read_exact(&mut header).await?;
        let [.., a, b, c, d] = header;
        Ok(u32::from_be_bytes([a, b, c, d]))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct IndexPackOptions {
    pub fsck: bool,
    pub thin: bool,
}

/// Indexes a pack file in `git_dir`, a private repository: after an error, a part of
/// the pack can stay there. `HOME` is the parent of `git_dir`. With `fsck`, a tree can
/// name a `.gitattributes` or `.gitmodules` blob that is absent.
pub async fn index_pack_with_absent(
    git: &Path,
    git_dir: &Path,
    pack: &Path,
    opts: IndexPackOptions,
) -> Result<IngestedPack, GitError> {
    let input = tokio::fs::File::open(pack).await?.into_std().await;
    let home = git_dir.parent().unwrap_or(git_dir);
    let mut command = base_command_in(git, home, git_dir)?;
    command
        .args(["index-pack", "--stdin", "--rev-index", "--threads=0"])
        .kill_on_drop(true);
    if opts.thin {
        command.arg("--fix-thin");
    }
    if opts.fsck {
        command.arg("--fsck-objects=gitattributesMissing=ignore,gitmodulesMissing=ignore");
    }
    let out = run(command, "index-pack", input.into()).await?;
    let checksum = pack_name(&out)?;
    let dir = git_dir.join("objects/pack");
    blocking(move || {
        let pack_path = dir.join(format!("pack-{checksum}.pack"));
        let idx_path = dir.join(format!("pack-{checksum}.idx"));
        Ok(IngestedPack {
            checksum,
            pack_size: std::fs::metadata(&pack_path)?.len(),
            idx_size: std::fs::metadata(&idx_path)?.len(),
            object_count: crate::idx_object_count(&idx_path)?,
            pack_path,
            idx_path,
        })
    })
    .await
}

fn with_state(found: &[(ObjectId, Found)], keep: impl Fn(Found) -> bool) -> Vec<ObjectId> {
    found
        .iter()
        .filter(|(_, state)| keep(*state))
        .map(|(id, _)| *id)
        .collect()
}

/// One ID in each line.
fn lines(ids: &[ObjectId]) -> Vec<u8> {
    ids.iter()
        .flat_map(|id| format!("{id}\n").into_bytes())
        .collect()
}

fn text_lines(out: &[u8]) -> impl Iterator<Item = &[u8]> {
    out.split(|b| *b == b'\n').filter(|line| !line.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_access::clear_leftovers;

    #[test]
    fn the_name_of_a_pack_follows_its_prefix() {
        let name = "a1".repeat(20);
        let other = "b2".repeat(20);
        for out in [
            format!("pack\t{name}\n"),
            format!("keep\t{name}\n"),
            format!("{other}\n{other}\npack\t{name}\n"),
        ] {
            assert_eq!(pack_name(out.as_bytes()).unwrap().to_string(), name);
        }
        for out in ["", "pack\t\n", &format!("{other}\n"), &format!("x{name}\n")] {
            assert!(matches!(
                pack_name(out.as_bytes()),
                Err(GitError::Protocol(_))
            ));
        }
    }

    #[tokio::test]
    async fn each_limit_ends_the_work() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("pack")).unwrap();
        std::fs::write(dir.path().join("pack/tmp_pack_1"), [0_u8; 600]).unwrap();
        std::fs::write(dir.path().join("loose"), [0_u8; 400]).unwrap();
        let far = Instant::now() + Duration::from_secs(30);
        let end = async |max_bytes: u64, stop: bool, deadline: Instant| {
            let stop = move || stop;
            let watch = Watch {
                deadline,
                max_bytes,
                stop: &stop,
            };
            let never = std::future::pending::<Result<(), FetchError>>();
            let work = watched(dir.path(), &watch, never);
            tokio::time::timeout(Duration::from_secs(10), work)
                .await
                .unwrap()
                .unwrap_err()
        };
        assert!(matches!(end(999, false, far).await, FetchError::TooLarge));
        assert!(matches!(
            end(1000, true, far).await,
            FetchError::Interrupted
        ));
        for wait in [Duration::ZERO, Duration::from_millis(300)] {
            assert!(matches!(
                end(1000, false, Instant::now() + wait).await,
                FetchError::Remote(RemoteError::Limit(Limit::Time))
            ));
        }

        // Work that ends before the first look has the same limit.
        for (max_bytes, permitted) in [(1000, true), (999, false)] {
            let watch = Watch {
                deadline: far,
                max_bytes,
                stop: &|| false,
            };
            let result = watched(dir.path(), &watch, async { Ok(()) }).await;
            assert_eq!(result.is_ok(), permitted, "{result:?}");
        }
    }

    async fn wait_until_absent(path: &Path) {
        for _ in 0..100 {
            if !path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} is still present", path.display());
    }

    /// Its drop waits for a message.
    struct Gate(std::sync::mpsc::Receiver<()>);

    impl Drop for Gate {
        fn drop(&mut self) {
            let _ = self.0.recv_timeout(Duration::from_secs(10));
        }
    }

    #[tokio::test]
    async fn the_directory_stays_until_its_last_user_ends() {
        let home = tempfile::tempdir().unwrap();
        let parent = home.path().join("fetches");
        let id = RepoId::new("acme", "one").unwrap();
        let git = Path::new("git");
        let scratch = Scratch::create(&parent, git, &id, gix_hash::Kind::Sha1)
            .await
            .unwrap();
        let dir = scratch.fetch_dir();
        let old = parent.join("fetch-x");
        std::fs::create_dir(&old).unwrap();
        clear_leftovers(&parent, "fetch-").await.unwrap();
        assert!(old.exists() && dir.exists(), "a fetch uses the directory");

        // The caller goes away, and the thread that makes the links still works.
        let (open, gate) = std::sync::mpsc::channel();
        let links = scratch.link_live(Vec::new(), Gate(gate));
        let wait = Duration::from_millis(200);
        assert!(tokio::time::timeout(wait, links).await.is_err());
        drop(scratch);
        tokio::time::sleep(wait).await;
        assert!(dir.exists(), "a thread uses the directory");
        open.send(()).unwrap();
        wait_until_absent(dir.parent().unwrap()).await;

        // The lock goes away after the directory.
        for _ in 0..100 {
            clear_leftovers(&parent, "fetch-").await.unwrap();
            if !old.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the old directory is still present");
    }

    /// The output of [`filter`] for a shell script. The limit is 3 s without progress.
    async fn watched_filter(script: &str) -> Option<Result<Vec<u8>, GitError>> {
        let mut command = Command::new("sh");
        command.arg("-c").arg(script);
        let work = filter(command, "test", b"input".to_vec(), Stdio::piped());
        crate::stop::watched(Duration::from_secs(3), work).await
    }

    /// The kernel sends the signal after 5 s of CPU time.
    #[tokio::test]
    async fn a_filter_that_uses_cpu_time_keeps_its_output() {
        let script = "trap 'cat; exit' XCPU; ulimit -S -t 5; while :; do :; done";
        let out = watched_filter(script)
            .await
            .expect("the child has progress");
        assert_eq!(out.unwrap(), b"input");
    }

    #[tokio::test]
    async fn a_filter_that_hangs_ends_with_its_process() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pid");
        let script = format!("echo $$ > '{}'; exec sleep 60", file.display());
        let out = watched_filter(&script).await;
        assert!(out.is_none(), "a child without progress");
        let pid = std::fs::read_to_string(&file).unwrap();
        let stat = format!("/proc/{}/stat", pid.trim());
        for _ in 0..100 {
            // A zombie has ended, but nobody waited for it yet.
            if std::fs::read_to_string(&stat).map_or(true, |stat| stat.contains(") Z ")) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the child stays");
    }
}
