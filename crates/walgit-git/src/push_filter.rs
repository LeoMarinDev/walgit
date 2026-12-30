//! The filter of a pushed pack for a repository with an absent-blob record (D50).
//!
//! The received pack stays in a private directory. The serving copy gets only a pack
//! without the blobs that the path list excludes, after all checks of the push.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gix_hash::ObjectId;
use gix_object::bstr::BString;
use gix_object::{CommitRef, Find as _, Kind, TreeRefIter};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use crate::content_fetch::{IndexPackOptions, blocking, index_pack_with_absent};
use crate::content_rule::{ContentRule, PathList};
use crate::content_test::{Refusals, refused_contents};
use crate::live_packs::{LivePack, empty_dir, link_live_packs};
use crate::remote_access::{PrivateDir, base_command, base_command_in};
use crate::special_files::{self, SpecialFiles};
use crate::staged_pack::link_files;
use crate::stop::{StopSignal, child_output, pause, stoppable};
use crate::{
    AbsentSet, GitError, IngestOptions, IngestedPack, Inner, LocalRepo, RefSnapshotData,
    RefsCached, check_configuration, ge, idx_object_count, peel_tip, refs_key,
};

/// Prefix of the directory of one push.
pub const PUSH_PREFIX: &str = "push-";

/// As the default of `core.maxTreeDepth` of `git`.
const MAX_TREE_DEPTH: usize = 2048;

pub(crate) const DELETE_ATTEMPTS: usize = 10;
pub(crate) const DELETE_PAUSE: Duration = Duration::from_millis(100);

/// A private directory. Drop deletes it. Each blocking closure that writes into it owns
/// its `Arc`, so the directory stays until the last of them ends.
pub(crate) struct ScratchDir {
    /// None only during the drop.
    dir: Option<PrivateDir>,
    path: PathBuf,
}

impl ScratchDir {
    pub(crate) fn new(dir: PrivateDir) -> Self {
        Self {
            path: dir.path().to_path_buf(),
            dir: Some(dir),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let Some(dir) = self.dir.take() else {
            return;
        };
        // The delete of a large directory must not block the async runtime.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || delete(dir));
            }
            Err(_) => delete(dir),
        }
    }
}

/// Private directory of one push. Each blocking closure owns a clone of the `Arc`.
pub struct PushScratch {
    _dir: ScratchDir,
    root: PathBuf,
    git: PathBuf,
    serving: LocalRepo,
}

/// A killed `git` can still end one system call, so the first delete can fail.
fn delete(dir: PrivateDir) {
    for _ in 0..DELETE_ATTEMPTS {
        match std::fs::remove_dir_all(dir.path()) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => std::thread::sleep(DELETE_PAUSE),
            _ => break,
        }
    }
    drop(dir);
}

impl PushScratch {
    /// Makes the directory below `parent`, and in it one repository for the received
    /// pack and one for the filtered pack. Both see only `packs`, never the complete
    /// serving copy: it can have the pack of a lost push, which the store does not name.
    pub async fn create(
        parent: &Path,
        git: &Path,
        serving: &LocalRepo,
        packs: Vec<LivePack>,
    ) -> Result<Arc<Self>, GitError> {
        let parent = parent.to_path_buf();
        let dir = blocking(move || Ok(PrivateDir::create(&parent, PUSH_PREFIX)?)).await?;
        let scratch = Arc::new(Self {
            root: dir.path().to_path_buf(),
            _dir: ScratchDir::new(dir),
            git: git.to_path_buf(),
            serving: serving.clone(),
        });
        let live = Arc::clone(&scratch);
        blocking(move || live.link_live(&packs)).await?;
        for git_dir in [scratch.received_dir(), scratch.result_dir()] {
            scratch.init(git_dir).await?;
        }
        Ok(scratch)
    }

    fn received_dir(&self) -> PathBuf {
        self.root.join("received.git")
    }

    fn result_dir(&self) -> PathBuf {
        self.root.join("result.git")
    }

    /// The only alternate of both repositories.
    fn live_dir(&self) -> PathBuf {
        self.root.join("live")
    }

    fn link_live(&self, packs: &[LivePack]) -> Result<(), GitError> {
        link_live_packs(packs, &self.live_dir().join("pack"))
    }

    async fn init(self: &Arc<Self>, git_dir: PathBuf) -> Result<(), GitError> {
        let format = self.serving.inner.format.as_str();
        check_configuration(&git_dir)?;
        let mut command = base_command(&self.git, &self.root);
        command
            .args(["init", "--quiet", "--bare", "--template="])
            .arg(format!("--object-format={format}"))
            .arg(&git_dir)
            .current_dir(&self.root)
            .stdin(Stdio::null());
        checked(child_output(&mut command).await?, "init")?;
        let scratch = Arc::clone(self);
        blocking(move || {
            let info = git_dir.join("objects/info");
            std::fs::create_dir_all(&info)?;
            // `gix` reads no commit-graph of an alternate, and the walks are slow without it. A
            // sync can replace or remove the graph at any time: a walk then reads the packs. The
            // directory can also come later, so the link does not need it now.
            let graphs = std::path::absolute(scratch.serving.path())?;
            let graphs = graphs.join("objects/info/commit-graphs");
            std::os::unix::fs::symlink(graphs, info.join("commit-graphs"))?;
            let mut line = std::path::absolute(scratch.live_dir())?.into_os_string();
            line.push("\n");
            std::fs::write(info.join("alternates"), line.as_encoded_bytes())?;
            Ok(())
        })
        .await
    }
}

/// The received pack, completed with the bases that a thin pack leaves out.
pub struct ReceivedPack {
    /// Sees the received objects and the live packs.
    pub view: LocalRepo,
    /// None for an empty body.
    pack: Option<IngestedPack>,
    /// Sorted. Without the bases that `--fix-thin` took from the live packs.
    sent: Arc<[ObjectId]>,
    pub received_bytes: u64,
}

impl ReceivedPack {
    pub fn sent(&self) -> &[ObjectId] {
        &self.sent
    }
}

impl PushScratch {
    /// Reads and indexes the pack of a push. The serving copy does not change.
    pub async fn receive(
        self: &Arc<Self>,
        pack: impl AsyncRead + Unpin + Send,
        opts: IngestOptions,
    ) -> Result<ReceivedPack, GitError> {
        let raw = self.root.join("raw.pack");
        // The upload is no check of this push.
        let upload = pause();
        let mut file = tokio::fs::File::create(&raw).await?;
        let limit = opts.max_bytes.unwrap_or(u64::MAX);
        let mut pack = pack.take(limit.saturating_add(1));
        let received_bytes = tokio::io::copy(&mut pack, &mut file).await?;
        if received_bytes > limit {
            return Err(GitError::InvalidInput(format!(
                "pack exceeds max_bytes {limit}"
            )));
        }
        file.flush().await?;
        drop(file);
        drop(upload);

        let mut indexed = None;
        if received_bytes > 0 {
            let options = IndexPackOptions {
                fsck: opts.fsck,
                thin: opts.thin,
            };
            let git_dir = self.received_dir();
            indexed = Some(index_pack_with_absent(&self.git, &git_dir, &raw, options).await?);
        }
        tokio::fs::remove_file(&raw).await?;

        let scratch = Arc::clone(self);
        blocking(move || {
            let sent = match &indexed {
                Some(pack) => scratch.sent_objects(&pack.idx_path, received_bytes)?,
                None => Vec::new(),
            }
            .into();
            Ok(ReceivedPack {
                view: scratch.open_view(scratch.received_dir(), scratch.serving.refs_arc()?)?,
                pack: indexed,
                sent,
                received_bytes,
            })
        })
        .await
    }

    /// `index-pack` writes the appended bases over the old trailer and after it.
    fn sent_objects(&self, idx: &Path, received_bytes: u64) -> Result<Vec<ObjectId>, GitError> {
        let kind = self.serving.inner.format.kind();
        let end = received_bytes.saturating_sub(kind.len_in_bytes() as u64);
        let index = gix_pack::index::File::at(idx, kind).map_err(ge)?;
        Ok(index
            .iter()
            .filter(|entry| entry.pack_offset < end)
            .map(|entry| entry.oid)
            .collect())
    }

    /// Replaces the live packs and gives `received` these refs. A ref whose commit is in
    /// none of `packs` hides nothing, so both must be from the same state.
    pub async fn reopen(
        self: &Arc<Self>,
        received: &mut ReceivedPack,
        refs: Arc<RefSnapshotData>,
        packs: Vec<LivePack>,
    ) -> Result<(), GitError> {
        let scratch = Arc::clone(self);
        received.view = blocking(move || {
            scratch.link_live(&packs)?;
            scratch.open_view(scratch.received_dir(), refs)
        })
        .await?;
        Ok(())
    }

    /// A repository of this directory with these refs.
    fn open_view(&self, path: PathBuf, refs: Arc<RefSnapshotData>) -> Result<LocalRepo, GitError> {
        view_with_refs(&self.serving, path, refs)
    }
}

/// The repository at `path` with these refs. It has the name and the format of `serving`.
pub(crate) fn view_with_refs(
    serving: &LocalRepo,
    path: PathBuf,
    refs: Arc<RefSnapshotData>,
) -> Result<LocalRepo, GitError> {
    let tsr = gix::ThreadSafeRepository::open(&path).map_err(ge)?;
    let cached = RefsCached {
        key: refs_key(&path, 0),
        data: refs,
        pending: Vec::new(),
    };
    Ok(LocalRepo {
        inner: Arc::new(Inner {
            id: serving.inner.id.clone(),
            path,
            format: serving.inner.format,
            tsr: parking_lot::Mutex::new(tsr),
            ingest_lock: Arc::default(),
            refs_cache: parking_lot::Mutex::new(Some(cached)),
            refs_gen: std::sync::atomic::AtomicU64::new(0),
            refs_parses: std::sync::atomic::AtomicU64::new(0),
            segmented_midx: std::sync::atomic::AtomicBool::new(false),
        }),
    })
}

/// What a push brings for its permitted tips.
pub struct PushSelection {
    /// Sorted: the sent tags, commits, trees and blobs that the store gets.
    pub keep: Vec<ObjectId>,
    /// Blobs that the store must have.
    pub required: AbsentSet,
    /// Blobs with only excluded paths, also those that the client did not send.
    pub excluded: AbsentSet,
    /// The special files of the new entries, also those that the client did not send.
    pub special: SpecialFiles,
    /// Each tip that is a blob or an annotated tag of one, and this blob.
    pub blob_tips: Vec<(ObjectId, ObjectId)>,
}

impl PushScratch {
    /// Checks `files`, which `received` must have. `Some` is the refusal of `git`.
    /// [`receive`](Self::receive) checks a special file only beside its tree.
    pub async fn check_special(
        self: &Arc<Self>,
        received: &ReceivedPack,
        files: &SpecialFiles,
    ) -> Result<Option<GitError>, GitError> {
        let dir = self.root.join("check.git");
        special_files::check(&self.git, &dir, self, &received.view, files).await
    }

    /// Walks the commits that `tips` add to the refs of the serving copy. An absent
    /// commit or tree is an error. An absent blob is not: the caller judges it. The walk
    /// is by path, so a few objects can need any time: it ends at `deadline`.
    pub async fn select(
        self: &Arc<Self>,
        received: &ReceivedPack,
        tips: Vec<ObjectId>,
        paths: PathList,
        deadline: Option<Instant>,
    ) -> Result<PushSelection, GitError> {
        let scratch = Arc::clone(self);
        let view = received.view.clone();
        let sent = Arc::clone(&received.sent);
        stoppable(deadline, move |stop| {
            let _directory = scratch;
            select(&view, &sent, &tips, &paths, stop)
        })
        .await
    }

    /// Those of `ids` that have an allowed path in the history of a commit of `tips`, and
    /// the special files among them. Without `ids`, this starts no process.
    pub async fn permitted_in_history(
        self: &Arc<Self>,
        received: &ReceivedPack,
        tips: Vec<ObjectId>,
        ids: Vec<ObjectId>,
        paths: PathList,
        deadline: Option<Instant>,
    ) -> Result<(AbsentSet, SpecialFiles), GitError> {
        if ids.is_empty() {
            return Ok(Default::default());
        }
        let scratch = Arc::clone(self);
        let view = received.view.clone();
        stoppable(deadline, move |stop| {
            let _directory = scratch;
            let (repo, mut buf) = (view.gix(), Vec::new());
            let mut commits = Vec::new();
            for tip in tips {
                if let (Kind::Commit, id) = peel_tip(&repo, tip, &mut HashSet::new(), &mut buf)? {
                    commits.push(id);
                }
            }
            crate::content_rule::permitted_in_history(view.path(), &commits, &ids, &paths, stop)
        })
        .await
    }

    /// The tests of these blobs, which the received pack or a live pack has.
    pub async fn refused(
        self: &Arc<Self>,
        received: &ReceivedPack,
        blobs: Vec<ObjectId>,
        rule: ContentRule,
        deadline: Option<Instant>,
    ) -> Result<Refusals, GitError> {
        let scratch = Arc::clone(self);
        let git_dir = received.view.path().to_path_buf();
        stoppable(deadline, move |stop| {
            let _directory = scratch;
            refused_contents(&git_dir, &blobs, &rule, stop)
        })
        .await
    }

    /// The first of `tips` that is the absent object `id` or an annotated tag of it.
    pub async fn tip_of_absent(
        self: &Arc<Self>,
        received: &ReceivedPack,
        tips: Vec<ObjectId>,
        id: ObjectId,
    ) -> Result<Option<ObjectId>, GitError> {
        let scratch = Arc::clone(self);
        let view = received.view.clone();
        blocking(move || {
            let _directory = scratch;
            let (repo, id, mut buf) = (view.gix(), id.to_string(), Vec::new());
            Ok(tips.into_iter().find(|tip| {
                let end = peel_tip(&repo, *tip, &mut HashSet::new(), &mut buf);
                matches!(end, Err(GitError::MissingObject { oid }) if oid == id)
            }))
        })
        .await
    }
}

fn select(
    view: &LocalRepo,
    sent: &[ObjectId],
    tips: &[ObjectId],
    paths: &PathList,
    stop: &StopSignal,
) -> Result<PushSelection, GitError> {
    let mut walk = Walk {
        repo: view.gix(),
        paths,
        stop,
        visited: HashSet::new(),
        contents: HashMap::new(),
        special: SpecialFiles::new(),
    };
    let mut buf = Vec::new();
    let mut commits = Vec::new();
    let mut blob_tips = HashSet::new();
    let mut named_blobs = Vec::new();
    for tip in tips {
        stop.check()?;
        match peel_tip(&walk.repo, *tip, &mut walk.visited, &mut buf)? {
            (Kind::Commit, id) => commits.push(id),
            (Kind::Tree, id) => walk.new_entries(id, Vec::new())?,
            (_, id) => {
                blob_tips.insert(id);
                named_blobs.push((*tip, id));
            }
        }
    }
    let refs = view.refs_arc()?;
    let hidden = ref_commits(&walk.repo, &refs, stop)?;
    let repo = walk.repo.clone();
    let new_commits = repo.rev_walk(commits).with_hidden(hidden).all();
    for commit in new_commits.map_err(ge)? {
        let id = commit.map_err(ge)?.id;
        walk.visited.insert(id);
        let (tree, parents) = walk.commit(id)?;
        let mut parent_trees = Vec::with_capacity(parents.len());
        for parent in parents {
            parent_trees.push(walk.commit(parent)?.0);
        }
        walk.new_entries(tree, parent_trees)?;
    }

    // A list cannot judge a content without a path, so such a tip is not kept.
    if *paths == PathList::default() {
        walk.contents.extend(blob_tips.iter().map(|id| (*id, true)));
    }
    let allowed = |id: &ObjectId| walk.contents.get(id) == Some(&true);
    let keep = sent
        .iter()
        .filter(|id| walk.visited.contains(*id) || allowed(id))
        .copied()
        .collect();
    let (required, excluded) = walk
        .contents
        .keys()
        .chain(&blob_tips)
        .partition(|id| allowed(id) || blob_tips.contains(*id));
    Ok(PushSelection {
        keep,
        required: AbsentSet::from_unsorted(required),
        excluded: AbsentSet::from_unsorted(excluded),
        special: walk.special,
        blob_tips: named_blobs,
    })
}

/// The commits of the refs. A ref without a readable commit hides nothing.
fn ref_commits(
    repo: &gix::Repository,
    refs: &RefSnapshotData,
    stop: &StopSignal,
) -> Result<Vec<ObjectId>, GitError> {
    let mut buf = Vec::new();
    let mut seen = HashSet::new();
    let mut commits = Vec::new();
    for r in &refs.refs {
        stop.check()?;
        if let Ok(id) = ObjectId::from_hex(r.oid.as_bytes())
            && seen.insert(id)
            && let Ok((Kind::Commit, commit)) = peel_tip(repo, id, &mut HashSet::new(), &mut buf)
        {
            commits.push(commit);
        }
    }
    Ok(commits)
}

struct Walk<'a> {
    repo: gix::Repository,
    paths: &'a PathList,
    stop: &'a StopSignal,
    /// Tags, commits and trees.
    visited: HashSet<ObjectId>,
    /// Each blob of a new entry, and whether one of its paths is allowed.
    contents: HashMap<ObjectId, bool>,
    special: SpecialFiles,
}

struct TreeAt {
    id: ObjectId,
    path: BString,
    depth: usize,
    /// The trees that the parents of the commit have at this path.
    parents: Vec<ObjectId>,
}

impl Walk<'_> {
    /// Visits each entry that no parent has at the same path.
    fn new_entries(&mut self, root: ObjectId, parents: Vec<ObjectId>) -> Result<(), GitError> {
        let kind = self.repo.object_hash();
        let mut pending = vec![TreeAt {
            id: root,
            path: BString::default(),
            depth: 0,
            parents,
        }];
        while let Some(at) = pending.pop() {
            if at.parents.contains(&at.id) {
                continue;
            }
            let mut old: HashMap<BString, Vec<(ObjectId, bool)>> = HashMap::new();
            for parent in &at.parents {
                for entry in TreeRefIter::from_bytes(&self.object(*parent, Kind::Tree)?, kind) {
                    let entry = entry.map_err(ge)?;
                    let same_name = old.entry(entry.filename.to_owned()).or_default();
                    same_name.push((entry.oid.to_owned(), entry.mode.is_tree()));
                }
            }
            for entry in TreeRefIter::from_bytes(&self.object(at.id, Kind::Tree)?, kind) {
                self.stop.check()?;
                let entry = entry.map_err(ge)?;
                let before = old.get(entry.filename).map_or(&[][..], Vec::as_slice);
                if entry.mode.is_commit() || before.iter().any(|(id, _)| *id == entry.oid) {
                    continue;
                }
                let mut path = at.path.clone();
                if !path.is_empty() {
                    path.push(b'/');
                }
                path.extend_from_slice(entry.filename);
                let id = entry.oid.to_owned();
                if !entry.mode.is_tree() {
                    if !entry.mode.is_link() {
                        special_files::note(&mut self.special, id, &path);
                    }
                    let allowed = self.contents.entry(id).or_insert(false);
                    *allowed = *allowed || self.paths.allows(path.as_ref());
                    continue;
                }
                if at.depth == MAX_TREE_DEPTH {
                    return Err(GitError::InvalidInput(format!(
                        "tree {root} has more than {MAX_TREE_DEPTH} levels"
                    )));
                }
                let trees = before.iter().filter(|(_, is_tree)| *is_tree);
                pending.push(TreeAt {
                    id,
                    path,
                    depth: at.depth + 1,
                    parents: trees.map(|(id, _)| *id).collect(),
                });
            }
            self.visited.insert(at.id);
        }
        Ok(())
    }

    /// The tree and the parents of a commit.
    fn commit(&self, id: ObjectId) -> Result<(ObjectId, Vec<ObjectId>), GitError> {
        let data = self.object(id, Kind::Commit)?;
        let commit = CommitRef::from_bytes(&data, self.repo.object_hash()).map_err(ge)?;
        Ok((commit.tree(), commit.parents().collect()))
    }

    fn object(&self, id: ObjectId, kind: Kind) -> Result<Vec<u8>, GitError> {
        self.stop.check()?;
        let mut buf = Vec::new();
        let found = self.repo.objects.try_find(&id, &mut buf);
        let object = found
            .map_err(GitError::Gix)?
            .ok_or_else(|| GitError::MissingObject {
                oid: id.to_string(),
            })?;
        if object.kind != kind {
            return Err(GitError::InvalidInput(format!("{id} is not a {kind}")));
        }
        Ok(object.data.to_vec())
    }
}

/// The pack that the store gets.
pub struct FilteredPack {
    /// Sees the filtered pack and the live packs, but not the received pack.
    pub view: LocalRepo,
    pack: Option<IngestedPack>,
    keep: Vec<ObjectId>,
}

impl FilteredPack {
    /// None if the push brings no object that the store gets.
    pub fn pack(&self) -> Option<&IngestedPack> {
        self.pack.as_ref()
    }
}

impl PushScratch {
    /// Makes a pack with exactly the objects of `keep`. The files of `last` stay if
    /// their objects are the same.
    pub async fn filter(
        self: &Arc<Self>,
        received: &ReceivedPack,
        keep: Vec<ObjectId>,
        last: Option<FilteredPack>,
    ) -> Result<FilteredPack, GitError> {
        let pack = match (last, &received.pack) {
            (Some(last), _) if last.keep == keep => last.pack,
            (_, Some(all)) if !keep.is_empty() => {
                self.clear_result().await?;
                if all.object_count == keep.len() as u64 {
                    Some(self.link_result(all.clone()).await?)
                } else {
                    Some(self.pack_objects(&keep).await?)
                }
            }
            _ => {
                self.clear_result().await?;
                None
            }
        };
        let scratch = Arc::clone(self);
        // The present refs of the serving copy can be newer than the live packs.
        let serving = received.view.clone();
        let view = blocking(move || {
            let refs = serving.refs_arc()?;
            scratch.open_view(scratch.result_dir(), refs)
        })
        .await?;
        Ok(FilteredPack { view, pack, keep })
    }

    /// The walk on the result must not see a pack of an earlier attempt.
    async fn clear_result(self: &Arc<Self>) -> Result<(), GitError> {
        let scratch = Arc::clone(self);
        blocking(move || Ok(empty_dir(&scratch.result_dir().join("objects/pack"))?)).await
    }

    async fn link_result(self: &Arc<Self>, pack: IngestedPack) -> Result<IngestedPack, GitError> {
        let scratch = Arc::clone(self);
        blocking(move || link_files(&pack, &scratch.result_dir().join("objects/pack"))).await
    }

    async fn pack_objects(self: &Arc<Self>, keep: &[ObjectId]) -> Result<IngestedPack, GitError> {
        let list = self.root.join("keep");
        let ids: Vec<u8> = keep
            .iter()
            .flat_map(|id| format!("{id}\n").into_bytes())
            .collect();
        tokio::fs::write(&list, ids).await?;
        let stdin = tokio::fs::File::open(&list).await?.into_std().await;
        let mut command = base_command_in(&self.git, &self.root, &self.received_dir())?;
        command
            .args(["-c", "pack.writeReverseIndex=true"])
            // The window memory applies to each thread.
            .args(["pack-objects", "-q", "--threads=4", "--window-memory=64m"])
            .arg("--delta-base-offset")
            .arg(self.result_dir().join("objects/pack/pack"))
            .current_dir(&self.root)
            .stdin(stdin);
        let out = checked(child_output(&mut command).await?, "pack-objects")?;
        let checksum = ObjectId::from_hex(out.trim_ascii()).map_err(ge)?;
        let scratch = Arc::clone(self);
        blocking(move || {
            let pack_dir = scratch.result_dir().join("objects/pack");
            let pack_path = pack_dir.join(format!("pack-{checksum}.pack"));
            let idx_path = pack_path.with_extension("idx");
            Ok(IngestedPack {
                checksum,
                pack_size: std::fs::metadata(&pack_path)?.len(),
                idx_size: std::fs::metadata(&idx_path)?.len(),
                object_count: idx_object_count(&idx_path)?,
                pack_path,
                idx_path,
            })
        })
        .await
    }
}

/// The IDs of `ids` that a pack of `live` has. It asks the local indexes of these packs
/// and not the object database, which can have packs that the store does not have.
pub async fn in_live_packs(
    repo: &LocalRepo,
    live: Vec<ObjectId>,
    ids: Vec<ObjectId>,
) -> Result<AbsentSet, GitError> {
    let repo = repo.clone();
    blocking(move || {
        let mut open = ids;
        let mut found = Vec::new();
        for checksum in live {
            if open.is_empty() {
                break;
            }
            let path = repo.pack_path(&checksum).with_extension("idx");
            let index = gix_pack::index::File::at(&path, repo.inner.format.kind()).map_err(ge)?;
            if index.pack_checksum() != checksum {
                return Err(GitError::InvalidInput(format!(
                    "the index of pack {checksum} is for another pack"
                )));
            }
            open.retain(|id| {
                let absent = index.lookup(id).is_none();
                if !absent {
                    found.push(*id);
                }
                absent
            });
        }
        Ok(AbsentSet::from_unsorted(found))
    })
    .await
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    #[test]
    fn a_failed_delete_starts_again() -> std::io::Result<()> {
        let parent = tempfile::TempDir::new()?;
        let dir = PrivateDir::create(parent.path(), PUSH_PREFIX)?;
        let path = dir.path().to_path_buf();
        let closed = path.join("closed");
        std::fs::create_dir(&closed)?;
        std::fs::write(closed.join("file"), "text")?;
        let set_mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        };
        set_mode(&closed, 0o500)?;
        std::thread::scope(|scope| {
            let opened = scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(250));
                set_mode(&closed, 0o700)
            });
            delete(dir);
            opened.join().map_err(|_| std::io::Error::other("thread"))?
        })?;
        assert!(!path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn a_panic_in_a_step_has_a_fixed_text() {
        let step = || -> Result<(), GitError> { panic!("private text") };
        let error = blocking(step).await.unwrap_err();
        assert_eq!(error.to_string(), "io error: task panicked");
    }
}
