//! The blobs that a repository has, and the objects that its refs need.

use std::path::Path;

use gix::bstr::ByteSlice;
use gix_hash::ObjectId;

use crate::content_rule::{PathList, git_records, tree_contents};
use crate::stop::StopSignal;
use crate::{AbsentSet, GitError};

/// A blob of the repository or of its alternates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredBlob {
    pub id: ObjectId,
    /// Bytes of the content.
    pub size: u64,
    /// Bytes in the pack. Of a blob in two packs, `git` gives the bytes of one of them.
    pub stored_size: u64,
}

/// The blobs of `ids`, or all blobs of the repository and its alternates, ascending by ID.
/// An absent ID is an error. Blocks: call it on a blocking thread.
pub fn stored_blobs(
    git_dir: &Path,
    ids: Option<&AbsentSet>,
    stop: &StopSignal,
) -> Result<Vec<StoredBlob>, GitError> {
    let mut blobs = Vec::new();
    let args = [
        "cat-file",
        "--batch-check=%(objecttype) %(objectname) %(objectsize) %(objectsize:disk)",
        if ids.is_some() {
            "--buffer"
        } else {
            "--batch-all-objects"
        },
    ];
    let input = ids.map(|ids| lines(ids.as_slice(), "")).unwrap_or_default();
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        match record.split(|b| *b == b' ').collect::<Vec<_>>()[..] {
            [b"blob", id, size, stored_size] => blobs.push(StoredBlob {
                id: parse_id(id, "cat-file")?,
                size: number(size)?,
                stored_size: number(stored_size)?,
            }),
            [b"commit" | b"tree" | b"tag", _, _, _] => {}
            // For example an object that `git` cannot read.
            _ => return Err(unexpected("cat-file")),
        }
        Ok(())
    })?;
    blobs.sort_unstable_by_key(|blob| blob.id);
    blobs.dedup_by_key(|blob| blob.id);
    Ok(blobs)
}

/// All objects to which `tips` lead, also commits, trees and tags, without the objects of
/// `known`. An absent object is an error, except if `absent` names it.
/// Blocks: call it on a blocking thread.
pub fn objects_of_tips(
    git_dir: &Path,
    tips: &[ObjectId],
    known: &[ObjectId],
    absent: &AbsentSet,
    stop: &StopSignal,
) -> Result<AbsentSet, GitError> {
    if tips.is_empty() {
        return Ok(AbsentSet::default());
    }
    let args = [
        "rev-list",
        "--objects",
        "--no-object-names",
        "--missing=print",
        "--stdin",
    ];
    let mut objects = Vec::new();
    let known = known.iter().map(|id| format!("^{id}\n"));
    let input = lines(tips, "") + &known.collect::<String>();
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        let missing = record.strip_prefix(b"?");
        let id = parse_id(missing.unwrap_or(record), "rev-list")?;
        if missing.is_some() && !absent.contains(&id) {
            return Err(GitError::MissingObject {
                oid: id.to_string(),
            });
        }
        objects.push(id);
        Ok(())
    })?;
    Ok(AbsentSet::from_unsorted(objects))
}

/// The commit to which each ID leads, in the sequence of `ids`. None for another object
/// and for an absent one. Blocks: call it on a blocking thread.
pub fn commits_of(
    git_dir: &Path,
    ids: &[ObjectId],
    stop: &StopSignal,
) -> Result<Vec<Option<ObjectId>>, GitError> {
    peeled(git_dir, ids, "^{commit}", stop)
}

/// The blobs of `absent` that a ref of `tips` needs because it does not lead to a commit: a
/// blob target, and each blob with an allowed path in a tree target. Another absent object is
/// an error. Blocks: call it on a blocking thread.
pub fn absent_in_targets(
    git_dir: &Path,
    tips: &[ObjectId],
    paths: &PathList,
    absent: &AbsentSet,
    stop: &StopSignal,
) -> Result<AbsentSet, GitError> {
    let commits = commits_of(git_dir, tips, stop)?;
    let others = tips.iter().zip(commits);
    let others = others.filter_map(|(tip, commit)| commit.is_none().then_some(*tip));
    let others = AbsentSet::from_unsorted(others.collect());
    let trees = peeled(git_dir, others.as_slice(), "^{tree}", stop)?;
    let (mut named, mut roots) = (Vec::new(), Vec::new());
    for (tip, tree) in others.as_slice().iter().zip(trees) {
        match tree {
            Some(tree) => roots.push(tree),
            None => named.push(*tip),
        }
    }
    let objects = objects_of_tips(git_dir, &named, &[], absent, stop)?;
    let mut needed = objects.as_slice().to_vec();
    for tree in AbsentSet::from_unsorted(roots).as_slice() {
        tree_contents(git_dir, tree, stop, &mut |_, id, path| {
            if paths.allows(path.as_bstr()) {
                needed.push(id);
            }
        })?;
    }
    needed.retain(|id| absent.contains(id));
    Ok(AbsentSet::from_unsorted(needed))
}

/// What `git` gives for each ID with `suffix`, or None.
fn peeled(
    git_dir: &Path,
    ids: &[ObjectId],
    suffix: &str,
    stop: &StopSignal,
) -> Result<Vec<Option<ObjectId>>, GitError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let input = lines(ids, suffix);
    let args = ["cat-file", "--batch-check=%(objectname)", "--buffer"];
    let mut found = Vec::with_capacity(ids.len());
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        // `<name> missing` for each other answer.
        found.push(ObjectId::from_hex(record).ok());
        Ok(())
    })?;
    if found.len() != ids.len() {
        return Err(unexpected("cat-file"));
    }
    Ok(found)
}

/// Whether each of `commits` is `tip` or its ancestor.
/// Blocks: call it on a blocking thread.
pub fn all_in_history(
    git_dir: &Path,
    commits: &[ObjectId],
    tip: &ObjectId,
    stop: &StopSignal,
) -> Result<bool, GitError> {
    let input = format!("{}^{tip}\n", lines(commits, ""));
    let args = ["rev-list", "--max-count=1", "--stdin"];
    let mut inside = true;
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |_| {
        inside = false;
        Ok(())
    })?;
    Ok(inside)
}

/// The commits without a parent in the history of `tip`.
/// Blocks: call it on a blocking thread.
pub fn root_commits(
    git_dir: &Path,
    tip: &ObjectId,
    stop: &StopSignal,
) -> Result<Vec<ObjectId>, GitError> {
    let mut roots = Vec::new();
    let args = ["rev-list", "--max-parents=0", &tip.to_string()];
    git_records(git_dir, &args, b"", b'\n', stop, |record| {
        roots.push(parse_id(record, "rev-list")?);
        Ok(())
    })?;
    Ok(roots)
}

fn lines(ids: &[ObjectId], suffix: &str) -> String {
    let lines: Vec<_> = ids.iter().map(|id| format!("{id}{suffix}\n")).collect();
    lines.concat()
}

fn parse_id(hex: &[u8], command: &str) -> Result<ObjectId, GitError> {
    ObjectId::from_hex(hex).map_err(|_| unexpected(command))
}

fn number(text: &[u8]) -> Result<u64, GitError> {
    let text = std::str::from_utf8(text).ok();
    text.and_then(|text| text.parse().ok())
        .ok_or_else(|| unexpected("cat-file"))
}

fn unexpected(command: &str) -> GitError {
    GitError::Protocol(format!("unexpected output of git {command}"))
}
