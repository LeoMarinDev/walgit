//! Fetch exactly the given objects from an upstream git remote and pack them.
//!
//! The maintainer's `repair` unit (desired state: every object reachable from
//! refs is in a live pack) turns an fsck missing list into one pack that the
//! WAL publishes as a COMPACT entry. Scratch repository per call (`dir`), never
//! the serving copy; the remote must serve wants by SHA (GitHub does, for
//! commits, trees and blobs reachable from any ref — verified 2026-08-21).
//! Token (optional) goes through a one-shot credential helper, never argv.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Instant;

use gix_hash::ObjectId;
use tempfile::TempDir;

use crate::content_rule::{ContentRule, allowed_in_history, git_records};
use crate::content_test::{Refusals, refused_contents};
use crate::stop::{StopSignal, stoppable};
use crate::{AbsentSet, GitError, LocalRepo, RefSnapshotData, git_command_in};

/// What the upstream gave.
pub struct Fetched {
    /// The scratch repository, which has also the refused contents. Its drop removes it.
    pub dir: TempDir,
    /// The contents that the rule refuses. `pack` does not have them.
    pub refused: Refusals,
    /// The contents that have only excluded paths. `pack` does not have them.
    pub excluded: Vec<ObjectId>,
    /// The contents without a known path, if the rule has patterns. `pack` does not have
    /// them. Empty if `pack` brings commits or trees that can show their paths.
    pub without_path: Vec<ObjectId>,
    /// None if the rule permits no object.
    pub pack: Option<RepairPack>,
}

pub struct RepairPack {
    pub pack: PathBuf,
    pub idx: PathBuf,
    pub objects: u64,
    pub bytes: u64,
}

/// Fetch every oid in `oids` from `upstream` into a scratch repo under `dir`,
/// then `pack-objects` those oids that `rule` permits into `pack-<sha>.pack` + `.idx`.
/// `history` shows the paths of the contents. Its packs must stay until the end.
/// `limit` is the time for the test of the contents.
/// Wants are sent in batches (argv length, server limits).
pub async fn fetch_objects_as_pack(
    upstream: &str,
    token: Option<&str>,
    oids: &[String],
    dir: &Path,
    rule: &ContentRule,
    history: (&LocalRepo, &RefSnapshotData),
    limit: std::time::Duration,
) -> Result<Fetched, GitError> {
    tokio::fs::create_dir_all(dir).await.map_err(GitError::Io)?;
    let holder = tempfile::Builder::new().prefix("repair-").tempdir_in(dir)?;
    let scratch = holder.path().to_path_buf();
    let git = |args: &[&str]| {
        let mut c = tokio::process::Command::from(git_command_in(&scratch)?);
        c.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok::<_, GitError>(c)
    };
    let ok = |out: std::process::Output, what: &str| -> Result<std::process::Output, GitError> {
        if out.status.success() {
            Ok(out)
        } else {
            Err(GitError::Subprocess {
                cmd: what.to_string(),
                status: out.status.code(),
                stderr: String::from_utf8_lossy(&out.stderr).trim().to_string(),
            })
        }
    };
    ok(
        git(&["init", "-q", "--bare", "--template="])?
            .output()
            .await
            .map_err(GitError::Io)?,
        "git init",
    )?;
    let helper = token
        .map(|t| {
            format!(
                "!f(){{ echo username=x-access-token; echo 'password={}'; }}; f",
                t.replace('\'', "")
            )
        })
        .unwrap_or_default();

    for chunk in oids.chunks(FETCH_BATCH) {
        let mut args: Vec<&str> = vec![
            "-c",
            "fetch.negotiationAlgorithm=noop",
            "-c",
            "protocol.version=2",
        ];
        let helper_arg = format!("credential.helper={helper}");
        if token.is_some() {
            args.extend(["-c", helper_arg.as_str()]);
        }
        args.extend([
            "fetch",
            "--no-tags",
            "--no-write-fetch-head",
            // A detached maintenance process must not work in a scratch that this function reads.
            "--no-auto-gc",
            "--quiet",
            "--depth=1",
            upstream,
        ]);
        args.extend(chunk.iter().map(String::as_str));
        ok(
            git(&args)?.output().await.map_err(GitError::Io)?,
            "git fetch <upstream> <oids>",
        )?;
    }

    let deadline = Instant::now().checked_add(limit);
    let Verdict {
        refused,
        excluded,
        mut without_path,
        undecided,
    } = test(&scratch, oids, rule, history, deadline).await?;
    let mut left_out: HashSet<ObjectId> = refused.keys().copied().collect();
    left_out.extend(excluded.iter().chain(&without_path).chain(&undecided));
    let oids: Vec<&str> = oids
        .iter()
        .map(String::as_str)
        .filter(|hex| ObjectId::from_hex(hex.as_bytes()).map_or(true, |id| !left_out.contains(&id)))
        .collect();
    if oids.is_empty() {
        // No new commit or tree will show the paths.
        without_path.extend(undecided);
        return Ok(Fetched {
            dir: holder,
            refused,
            excluded,
            without_path,
            pack: None,
        });
    }

    // Pack exactly the permitted objects (no --revs: no closure, what was asked).
    let pack_base = scratch.join("pack");
    let mut child = git(&[
        "pack-objects",
        "--no-reuse-delta",
        "--compression=6",
        pack_base.to_str().unwrap_or("pack"),
    ])?
    .stdin(Stdio::piped())
    .spawn()
    .map_err(GitError::Io)?;
    {
        use tokio::io::AsyncWriteExt;
        let mut stdin = child.stdin.take().ok_or_else(|| {
            GitError::InvalidInput("git pack-objects stdin unavailable".to_owned())
        })?;
        let mut input = oids.join("\n");
        input.push('\n');
        stdin
            .write_all(input.as_bytes())
            .await
            .map_err(GitError::Io)?;
    }
    let out = ok(
        child.wait_with_output().await.map_err(GitError::Io)?,
        "git pack-objects",
    )?;
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if sha.len() < 40 {
        return Err(GitError::Protocol(format!(
            "pack-objects printed no checksum: {sha:?}"
        )));
    }
    let pack = scratch.join(format!("pack-{sha}.pack"));
    let idx = scratch.join(format!("pack-{sha}.idx"));
    let bytes = tokio::fs::metadata(&pack)
        .await
        .map_err(GitError::Io)?
        .len();
    // Every requested object must be in the pack (a want the server refused is a hole left open).
    let index = gix_pack::index::File::at(&idx, gix_hash::Kind::Sha1)
        .map_err(|e| GitError::Gix(Box::new(e)))?;
    let mut objects = 0u64;
    let mut first_missing = None;
    for o in &oids {
        match gix_hash::ObjectId::from_hex(o.as_bytes()) {
            Ok(id) if index.lookup(id).is_some() => objects += 1,
            _ => {
                first_missing.get_or_insert(*o);
            }
        }
    }
    if let Some(m) = first_missing {
        return Err(GitError::Protocol(format!(
            "upstream served {objects} of {} requested objects (first missing: {m})",
            oids.len()
        )));
    }
    Ok(Fetched {
        dir: holder,
        refused,
        excluded,
        without_path,
        pack: Some(RepairPack {
            pack,
            idx,
            objects,
            bytes,
        }),
    })
}

/// What the rule says about the received blobs.
#[derive(Default)]
struct Verdict {
    refused: Refusals,
    excluded: Vec<ObjectId>,
    without_path: Vec<ObjectId>,
    /// An absent commit or tree can hide paths of these blobs.
    undecided: Vec<ObjectId>,
}

/// Tests the blobs of `oids`. The list can also have trees and commits.
async fn test(
    scratch: &Path,
    oids: &[String],
    rule: &ContentRule,
    history: (&LocalRepo, &RefSnapshotData),
    deadline: Option<Instant>,
) -> Result<Verdict, GitError> {
    if !rule.tests_contents() && rule.paths().is_none() {
        return Ok(Verdict::default());
    }
    let (dir, rule) = (scratch.to_path_buf(), rule.clone());
    let names = oids.join("\n") + "\n";
    let (local, refs) = history;
    let objects = std::path::absolute(local.path())?.join("objects");
    let tips = refs.refs.iter().map(|r| format!("{}\n", r.oid));
    let tips: String = tips.collect();
    stoppable(deadline, move |stop| {
        let mut blobs = Vec::new();
        let args = [
            "cat-file",
            "--batch-check=%(objecttype) %(objectname)",
            "--buffer",
        ];
        git_records(&dir, &args, names.as_bytes(), b'\n', stop, |record| {
            if let Some(hex) = record.strip_prefix(b"blob ") {
                blobs.push(ObjectId::from_hex(hex).map_err(|e| GitError::Gix(Box::new(e)))?);
            }
            Ok(())
        })?;
        let mut verdict = Verdict::default();
        if let Some(paths) = rule.paths().filter(|_| !blobs.is_empty()) {
            see_history(&dir, &objects)?;
            match allowed_in_history(&dir, &tips, &blobs, paths, stop)? {
                None => verdict.undecided = std::mem::take(&mut blobs),
                Some(allowed) => blobs.retain(|id| match allowed.get(id) {
                    Some(true) => true,
                    Some(false) => {
                        verdict.excluded.push(*id);
                        false
                    }
                    None => {
                        verdict.without_path.push(*id);
                        false
                    }
                }),
            }
        }
        if rule.tests_contents() {
            verdict.refused = refused_contents(&dir, &blobs, &rule, stop)?;
        }
        Ok(verdict)
    })
    .await
}

/// Lets `scratch` read `objects`. Its fetch had a depth, which would hide older commits.
fn see_history(scratch: &Path, objects: &Path) -> Result<(), GitError> {
    match std::fs::remove_file(scratch.join("shallow")) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let mut line = objects.as_os_str().to_owned();
    line.push("\n");
    let info = scratch.join("objects/info");
    std::fs::create_dir_all(&info)?;
    std::fs::write(info.join("alternates"), line.as_encoded_bytes())?;
    Ok(())
}

/// Each ref that names one of `ids`, directly or through tags. The peeled ID of a ref is
/// not sufficient: it is empty if the target was absent. A tag can be in `scratch`.
/// Blocks: call it on a blocking thread.
pub fn refs_to(
    local: &LocalRepo,
    scratch: &Path,
    refs: &RefSnapshotData,
    ids: &AbsentSet,
    stop: &StopSignal,
) -> Result<Vec<(String, ObjectId)>, GitError> {
    let gix_error = |e: gix::open::Error| GitError::Gix(Box::new(e));
    let repos = [local.gix(), gix::open(scratch).map_err(gix_error)?];
    let mut found = Vec::new();
    for r in &refs.refs {
        let Ok(mut id) = ObjectId::from_hex(r.oid.as_bytes()) else {
            continue;
        };
        loop {
            stop.check()?;
            if ids.contains(&id) {
                found.push((r.name.clone(), id));
                break;
            }
            let object = |repo: &gix::Repository| {
                let header = repo.find_header(id).ok()?;
                if header.kind() != gix_object::Kind::Tag {
                    return Some(None);
                }
                let data = repo.find_object(id).ok()?.detach().data;
                let tag = gix_object::TagRef::from_bytes(&data, id.kind()).ok()?;
                Some(Some(tag.target()))
            };
            match repos.iter().find_map(object) {
                Some(Some(target)) => id = target,
                Some(None) => break,
                None => {
                    let text = format!("cannot read object {id} of {}", r.name);
                    return Err(GitError::Fsck(text));
                }
            }
        }
    }
    Ok(found)
}

const FETCH_BATCH: usize = 500;
