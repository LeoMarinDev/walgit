//! The contents that a repository has, and those that its refs need, at one manifest.
//!
//! An error or a stop gives no result: a part of the needed contents is never an answer,
//! because each content that is not in it can be deleted.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use walgit_config::ContentsConfig;
use walgit_git::content_fetch::Scratch;
use walgit_git::content_rule::{ContentRule, PathList, select_contents};
use walgit_git::live_packs::live_packs;
use walgit_git::stop::{StopSignal, stoppable, task_failed};
use walgit_git::stored_contents::{all_in_history, commits_of, objects_of_tips};
use walgit_git::{AbsentSet, GitError, ObjectId};
use walgit_proto::v1::{ContentRange, Manifest};
use walgit_wal::{AbsentRecord, Needs, PublicationView, RepoHandle, WalError};

use crate::AppState;

/// The refs, the record and the live packs of one manifest. `git` sees only these packs.
pub(crate) struct ContentsView {
    pub manifest: Arc<Manifest>,
    /// The same manifest with its refs, for a seal.
    pub publication: PublicationView,
    /// Name and value of each ref.
    pub refs: Vec<(String, ObjectId)>,
    pub record: Option<Arc<AbsentRecord>>,
    /// The contents rule of the manifest.
    pub config: Arc<ContentsConfig>,
    /// The path list of the record together with the rule.
    pub paths: PathList,
    pub scratch: Arc<Scratch>,
}

impl ContentsView {
    pub(crate) async fn capture(st: &AppState, handle: &RepoHandle) -> Result<Self, WalError> {
        // The view comes first: the sync then gets each pack that the view names.
        let view = handle.publication_view().await?;
        let synced = handle.sync_full().await?;
        // The pin starts before the guard ends, so no pack goes before its link exists.
        let pin = handle.pin_local_objects().await;
        drop(synced);
        let manifest = Arc::clone(&view.manifest);
        let record = handle.load_absent(&manifest).await?;
        let config = handle.contents_for(&manifest)?;
        let own = record.as_ref().map(|record| record.paths.as_slice());
        let paths = PathList::parse(own.unwrap_or_default())?;
        let paths = ContentRule::parse(&config)?.paths_with(&paths);

        let (repo, named) = (handle.local().clone(), Arc::clone(&manifest));
        let packs = tokio::task::spawn_blocking(move || live_packs(&repo, &named.packs));
        let packs = packs.await.map_err(task_failed)??;
        let parent = crate::content_fetch::fetch_dir(&st.cfg);
        let format = handle.local().object_format().kind();
        let scratch = Scratch::create(&parent, &st.cfg.git.binary, handle.id(), format).await?;
        scratch.link_live(packs, pin).await?;

        let refs = view.refs.refs.iter().map(|r| {
            let id = parse_id(&r.oid)?;
            Ok((r.name.clone(), id))
        });
        let refs = refs.collect::<Result<_, GitError>>()?;
        Ok(Self {
            manifest,
            publication: view,
            refs,
            record,
            config,
            paths,
            scratch,
        })
    }
}

/// Which contents a ref needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Keep {
    /// The contents from these first commits.
    From(Vec<ObjectId>),
    Nothing,
    /// Each content of the history. Also for a ref to a blob or a tree.
    All,
}

impl Keep {
    /// `range` is the range of the ref. A ref without a range can have the only copy of
    /// its contents.
    pub(crate) fn of(range: Option<&ContentRange>) -> Result<Self, GitError> {
        let Some(range) = range else {
            return Ok(Self::All);
        };
        if range.no_contents {
            return Ok(Self::Nothing);
        }
        let starts = range.starts().map(parse_id).collect::<Result<_, _>>()?;
        Ok(Self::From(starts))
    }
}

/// The contents that these refs need, also those that the rule refuses: a refused content
/// that is present stays while a ref needs it. The result can also have IDs of commits and
/// trees. `absent` has the contents that can be absent. Blocks: call it on a blocking thread.
pub(crate) fn needed_contents(
    git_dir: &Path,
    refs: &[(ObjectId, Keep)],
    paths: &PathList,
    absent: &AbsentSet,
    stop: &StopSignal,
) -> Result<AbsentSet, GitError> {
    let mut needed = Vec::new();
    let tips: Vec<_> = refs.iter().map(|(tip, _)| *tip).collect();
    let commits = commits_of(git_dir, &tips, stop)?;
    let mut complete = Vec::new();
    for ((tip, keep), commit) in refs.iter().zip(commits) {
        match (keep, commit) {
            (Keep::Nothing, Some(_)) => {}
            (Keep::From(starts), Some(commit)) => {
                let selected = select_contents(git_dir, starts, &commit, paths, stop)?;
                needed.extend_from_slice(selected.required.as_slice());
                if !starts_in_history(git_dir, starts, &commit, stop)? {
                    // After a force push, the tip can take files from a commit that is in
                    // no part of the range.
                    let tree = select_contents(git_dir, &[commit], &commit, paths, stop)?;
                    needed.extend_from_slice(tree.required.as_slice());
                }
            }
            // A range of a ref without a commit has no meaning, and the target of a ref must
            // never be absent.
            (Keep::All, _) | (_, None) => complete.push(*tip),
        }
    }
    let objects = objects_of_tips(git_dir, &complete, &[], absent, stop)?;
    needed.extend_from_slice(objects.as_slice());
    Ok(AbsentSet::from_unsorted(needed))
}

/// Whether one of `starts` is `tip` or its ancestor.
pub(crate) fn starts_in_history(
    git_dir: &Path,
    starts: &[ObjectId],
    tip: &ObjectId,
    stop: &StopSignal,
) -> Result<bool, GitError> {
    // Almost always, all of them are.
    if all_in_history(git_dir, starts, tip, stop)? {
        return Ok(true);
    }
    if starts.len() > 1 {
        for start in starts {
            if all_in_history(git_dir, &[*start], tip, stop)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The time limit for the needs of a push or a fetch. More removed marks are always safe.
const NEEDS_LIMIT: Duration = Duration::from_secs(30);

/// The objects that the changed refs of a request need, or `Unknown` after an error.
pub(crate) async fn needs_of(
    work: impl FnOnce(&StopSignal) -> Result<AbsentSet, GitError> + Send + 'static,
) -> Needs {
    let deadline = Instant::now() + NEEDS_LIMIT;
    match stoppable(Some(deadline), work).await {
        Ok(ids) => Needs::Ids(Arc::new(ids)),
        Err(e) => {
            tracing::warn!(error = %e, "the needed contents are not known; all marks go");
            Needs::Unknown
        }
    }
}

fn parse_id(hex: &str) -> Result<ObjectId, GitError> {
    ObjectId::from_hex(hex.as_bytes()).map_err(|e| GitError::Protocol(format!("object ID: {e}")))
}
