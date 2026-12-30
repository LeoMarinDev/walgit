//! `walgit import --from GITDIR OWNER/NAME` — import an existing git repo.
//!
//! Creates the repo in the store if it doesn't exist, then streams
//! `git pack-objects --all --stdout` output into `LocalRepo::ingest_pack`,
//! and publishes a ref snapshot from the source repo's refs.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt as _;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use tracing::info;

use walgit_config::Config;
use walgit_git::{IngestOptions, ObjectFormat, check_configuration, git_command, git_command_in};
use walgit_store::{DynStore, open_store};
use walgit_wal::Registry;

use crate::cli::parse_repo_id;

/// Which of the source's refs are published. No globs: `refs/heads/*` and
/// `refs/tags/*` (plus HEAD's target), never `refs/remotes/*`, `refs/pull/*`,
/// `refs/notes/*` or anything else — a mirror of a 466 k-ref monorepo must not
/// become 466 k WAL refs. With globs: exactly the refs matching one of them
/// (`*` matches any run of characters, including `/`; e.g. `refs/heads/main`,
/// `refs/tags/v*`). HEAD's target is always kept when it exists in the source.
pub struct RefFilter {
    globs: Vec<String>,
}

impl RefFilter {
    pub fn new(globs: Vec<String>) -> Self {
        RefFilter { globs }
    }
    pub fn keep(&self, name: &str, head_target: &str) -> bool {
        if !head_target.is_empty() && name == head_target {
            return true;
        }
        if self.globs.is_empty() {
            return name.starts_with("refs/heads/") || name.starts_with("refs/tags/");
        }
        self.globs.iter().any(|g| glob_match(g, name))
    }
}

/// Tiny glob: `*` matches any characters (including `/`), everything else literal.
pub fn glob_match(pattern: &str, s: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == s;
    }
    let mut pos = 0usize;
    for (i, part) in parts.iter().enumerate() {
        if i == 0 {
            if !s.starts_with(part) {
                return false;
            }
            pos = part.len();
        } else if i == parts.len() - 1 {
            return s.len() >= pos && s[pos..].ends_with(part);
        } else if part.is_empty() {
            continue;
        } else {
            match s[pos..].find(part) {
                Some(at) => pos += at + part.len(),
                None => return false,
            }
        }
    }
    true
}

pub async fn run(
    from: PathBuf,
    repo: String,
    reuse_packs: bool,
    refs: Vec<String>,
    cfg: &Arc<Config>,
) -> Result<()> {
    let (owner, name) = parse_repo_id(&repo)?;
    let id = walgit_git::RepoId::new(owner, name)?;

    // Resolve the git dir (support both working trees and bare repos).
    let git_dir = resolve_git_dir(&from)?;
    check_repository(&git_dir)?;
    info!(git_dir = %git_dir.display(), "importing from");

    // Detect object format.
    let format = detect_object_format(&git_dir)?;
    info!(format = ?format, "object format");

    let store = open_store(cfg).await?;
    import_into(store, id, git_dir, format, reuse_packs, refs, cfg).await
}

async fn import_into(
    store: DynStore,
    id: walgit_git::RepoId,
    git_dir: PathBuf,
    format: ObjectFormat,
    reuse_packs: bool,
    refs: Vec<String>,
    cfg: &Arc<Config>,
) -> Result<()> {
    // Create the repo.
    std::fs::create_dir_all(&cfg.cache.dir).ok();
    let registry = Registry::new(store, cfg.clone());

    let handle = registry.open_or_create(&id, format).await?;
    // Ensure a newly-created repo is materialized before ingesting, then
    // release the read guard. Keeping it across publish would deadlock WAL's
    // writer path waiting for the local repository lock.
    let guard = handle.sync().await?;
    // One copy for all tests of the import, also for its publishes.
    let base = handle.manifest();
    drop(guard);
    // D50: the imported packs could bring blobs that the record names, or miss others.
    if base.absent_blobs.is_some() {
        bail!("{id} has an absent-blob record; an import cannot keep it");
    }
    if handle.contents_for(&base)?.is_on() {
        bail!("{id} has a contents rule; an import cannot keep it");
    }
    // Collect refs from the source repo.
    let refs_output = git_command_in(&git_dir)?
        .args(["for-each-ref", "--format=%(objectname) %(refname)"])
        .current_dir(&git_dir)
        .output()
        .context("running git for-each-ref")?;
    if !refs_output.status.success() {
        bail!(
            "git for-each-ref failed: {}",
            String::from_utf8_lossy(&refs_output.stderr)
        );
    }
    let refs_text = String::from_utf8_lossy(&refs_output.stdout);

    // HEAD target first: the filter always keeps it.
    let head_probe = git_command_in(&git_dir)?
        .args(["symbolic-ref", "HEAD"])
        .current_dir(&git_dir)
        .output()?;
    let head_for_filter = if head_probe.status.success() {
        String::from_utf8_lossy(&head_probe.stdout)
            .trim()
            .to_string()
    } else {
        String::new()
    };
    let filter = RefFilter::new(refs);

    // Build a RefTransaction from the source refs.
    let mut updates = Vec::new();
    let mut dropped = 0usize;
    for line in refs_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let (oid, name) = line
            .split_once(' ')
            .ok_or_else(|| anyhow::anyhow!("bad for-each-ref line: {line}"))?;
        if !filter.keep(name, &head_for_filter) {
            dropped += 1;
            continue;
        }
        updates.push(walgit_proto::v1::RefUpdate {
            name: name.to_string(),
            old_oid: "0".repeat(40),
            new_oid: oid.to_string(),
            new_symbolic_target: String::new(),
            new_peeled: String::new(),
        });
    }

    println!(
        "refs: publishing {} ({dropped} dropped by the ref filter)",
        updates.len()
    );
    // Also capture HEAD target.
    let head_output = git_command_in(&git_dir)?
        .args(["symbolic-ref", "HEAD"])
        .current_dir(&git_dir)
        .output()?;
    let head_target = if head_output.status.success() {
        String::from_utf8_lossy(&head_output.stdout)
            .trim()
            .to_string()
    } else {
        String::new()
    };

    // Add HEAD symbolic ref if it points to a branch.
    if !head_target.is_empty() {
        updates.push(walgit_proto::v1::RefUpdate {
            name: "HEAD".to_string(),
            old_oid: String::new(),
            new_oid: String::new(),
            new_symbolic_target: head_target.clone(),
            new_peeled: String::new(),
        });
    }

    if reuse_packs {
        return import_reusing_packs(&handle, &id, &git_dir, updates, base.revision).await;
    }

    // Stream `git pack-objects --all --stdout` into ingest_pack.
    // Do not pass `--revs`: that mode reads an explicit revision list from
    // stdin, while `--all` already enumerates every ref in the source repo.
    let pack_started = Instant::now();
    let mut pack_child = tokio::process::Command::from(git_command_in(&git_dir)?)
        .args(["pack-objects", "--all", "--stdout"])
        .current_dir(&git_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("spawning git pack-objects")?;

    let stdout = pack_child
        .stdout
        .take()
        .context("no stdout from git pack-objects")?;

    // tokio::process::ChildStdout implements AsyncRead — stream directly into
    // index-pack rather than buffering a potentially multi-gigabyte pack.
    let local = handle.local();
    let ingested = local
        .ingest_pack(
            stdout,
            IngestOptions {
                fsck: cfg.wal.fsck_objects,
                max_bytes: Some(cfg.server.max_push_bytes.as_u64()),
                thin: false,
            },
        )
        .await?;

    // Wait for pack-objects to finish so failures cannot be hidden by a
    // successful index-pack (for example if the source ODB is corrupt).
    let status = pack_child
        .wait()
        .await
        .context("waiting for git pack-objects")?;
    if !status.success() {
        bail!("git pack-objects failed (exit {status})");
    }
    let pack_elapsed_ms = pack_started.elapsed().as_secs_f64() * 1_000.0;

    if let Some(pack) = ingested {
        info!(
            checksum = %pack.checksum,
            objects = pack.object_count,
            pack_size = pack.pack_size,
            elapsed_ms = pack_elapsed_ms,
            "pack ingested"
        );
        println!(
            "pack: {} bytes, {} objects, {:.0} ms",
            pack.pack_size, pack.object_count, pack_elapsed_ms
        );

        // Publish the push with the ref transaction.
        let txn = walgit_proto::v1::RefTransaction {
            updates,
            push_options: Vec::new(),
            atomic: true,
        };

        let result = handle
            .publish_push(
                Some(pack),
                txn,
                std::collections::HashMap::from([(
                    "imported_from".to_string(),
                    git_dir.display().to_string(),
                )]),
                Some(base.revision),
            )
            .await?;

        report_publish(&id, &result)?;

        // Make the imported repository a proper base: one fully delta-compressed
        // pack with a reachability bitmap (+ .rev), published as a COMPACT entry
        // superseding the import pack. Replicas download the bitmap instead of
        // computing reachability, which dominates `upload-pack` on large repos.
        let repack_started = Instant::now();
        let result = handle
            .local()
            .repack(walgit_git::RepackOptions {
                mode: walgit_git::RepackMode::Full,
                write_bitmap: true,
                write_midx: false,
                keep: Vec::new(),
            })
            .await?;
        for new_pack in &result.new_packs {
            // Commit-graph layer next to the base: readers install it as their
            // chain base and walk history without the pack's data.
            let mut new_pack = new_pack.clone();
            if cfg.git.commit_graph {
                handle
                    .local()
                    .write_pack_commit_graph(&new_pack.checksum, true)
                    .await?;
                new_pack.has_commit_graph = true;
            }
            let new_pack = &new_pack;
            let seq = handle
                .publish_compact(new_pack.clone(), result.removed.clone(), 2)
                .await?;
            info!(
                seq,
                pack = %new_pack.checksum,
                pack_size = new_pack.pack_size,
                has_bitmap = new_pack.has_bitmap,
                elapsed_ms = u64::try_from(repack_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "base pack published"
            );
            println!(
                "base: {} bytes, bitmap={}, commit-graph={}, seq {}, {:.0} ms",
                new_pack.pack_size,
                new_pack.has_bitmap,
                new_pack.has_commit_graph,
                seq,
                repack_started.elapsed().as_secs_f64() * 1_000.0
            );
        }
    } else {
        // Empty pack — repo has no objects, just publish ref updates.
        let txn = walgit_proto::v1::RefTransaction {
            updates,
            push_options: Vec::new(),
            atomic: true,
        };
        let result = handle
            .publish_ref_update(txn, std::collections::HashMap::new(), Some(base.revision))
            .await?;
        report_publish(&id, &result)?;
    }

    Ok(())
}

/// Resolve a path to a `.git` directory (supports working trees and bare repos).
pub(crate) fn resolve_git_dir(path: &std::path::Path) -> Result<PathBuf> {
    if path.join(".git").is_dir() {
        Ok(path.join(".git"))
    } else if path.join("HEAD").exists() && path.join("objects").is_dir() {
        // Looks like a bare repo or .git directory itself.
        Ok(path.to_path_buf())
    } else {
        bail!(
            "{} is not a git repository (no .git or bare layout)",
            path.display()
        );
    }
}

/// Checks a repository of the operator before the first start of `git` in it.
///
/// `git_command_in` gives `GIT_DIR`, and Git then does not check the owner of the directory
/// (`safe.directory`). So Git finds this repository one time without it.
pub(crate) fn check_repository(git_dir: &std::path::Path) -> Result<()> {
    check_configuration(git_dir)?;
    let out = git_command()
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .arg("-C")
        .arg(git_dir)
        .args(["rev-parse", "--absolute-git-dir"])
        .output()
        .context("running git rev-parse")?;
    if !out.status.success() {
        bail!(
            "git refuses the repository {}: {}",
            git_dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let found = PathBuf::from(OsStr::from_bytes(out.stdout.trim_ascii_end()));
    if found.canonicalize()? != git_dir.canonicalize()? {
        bail!(
            "{} is not a git repository: git finds {}",
            git_dir.display(),
            found.display()
        );
    }
    Ok(())
}

/// Detect the object format (sha1/sha256) from a git directory.
pub(crate) fn detect_object_format(git_dir: &std::path::Path) -> Result<ObjectFormat> {
    let config_path = git_dir.join("config");
    if config_path.exists() {
        let config = std::fs::read_to_string(&config_path)?;
        for line in config.lines() {
            let trimmed = line.trim();
            if let Some(val) = trimmed.strip_prefix("objectformat = ") {
                return match val {
                    "sha256" => Ok(ObjectFormat::Sha256),
                    _ => Ok(ObjectFormat::Sha1),
                };
            }
        }
    }
    Ok(ObjectFormat::Sha1)
}

/// Print the publish outcome; an import where any ref was rejected is a failure.
fn report_publish(id: &walgit_git::RepoId, result: &walgit_wal::PublishResult) -> Result<()> {
    let rejected: Vec<_> = result
        .per_ref
        .iter()
        .filter_map(|(name, r)| r.as_ref().err().map(|e| (name, e)))
        .collect();
    info!(
        seq = result.seq,
        refs = result.per_ref.len(),
        rejected = rejected.len(),
        "import published"
    );
    println!(
        "imported {} ({} refs, {} rejected, seq {})",
        id,
        result.per_ref.len(),
        rejected.len(),
        result.seq
    );
    if !rejected.is_empty() {
        for (name, err) in rejected.iter().take(20) {
            eprintln!("  rejected {name}: {err:?}");
        }
        if rejected.len() > 20 {
            eprintln!("  ... {} more", rejected.len() - 20);
        }
        bail!("{} ref update(s) rejected during import", rejected.len());
    }
    if result.seq == 0 {
        bail!("import published nothing (seq 0)");
    }
    Ok(())
}

/// Import by copying the source's packfiles verbatim (no re-delta, no index-pack).
/// Loose objects are packed into one extra pack first so nothing is lost. Packs are
/// published as PUSH entries; the last one carries the ref transaction.
async fn import_reusing_packs(
    handle: &Arc<walgit_wal::RepoHandle>,
    id: &walgit_git::RepoId,
    git_dir: &std::path::Path,
    updates: Vec<walgit_proto::v1::RefUpdate>,
    base_revision: u64,
) -> Result<()> {
    let started = Instant::now();
    // Loose objects (if any) -> one pack inside the source repo.
    let loose = git_command_in(git_dir)?
        .args(["count-objects"])
        .current_dir(git_dir)
        .output()
        .context("git count-objects")?;
    let loose_count: u64 = String::from_utf8_lossy(&loose.stdout)
        .split_whitespace()
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    if loose_count > 0 {
        info!(loose_count, "packing loose objects in source");
        let st = git_command_in(git_dir)?
            .args(["repack", "-d"])
            .current_dir(git_dir)
            .status()
            .context("git repack -d")?;
        anyhow::ensure!(st.success(), "git repack -d failed in source");
    }
    let pack_dir = git_dir.join("objects").join("pack");
    let mut packs: Vec<PathBuf> = std::fs::read_dir(&pack_dir)
        .with_context(|| format!("reading {}", pack_dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "pack"))
        .collect();
    packs.sort();
    anyhow::ensure!(!packs.is_empty(), "source has no packfiles");
    let local = handle.local();
    let n = packs.len();
    for (i, pack_path) in packs.iter().enumerate() {
        let idx_path = pack_path.with_extension("idx");
        anyhow::ensure!(idx_path.exists(), "missing {}", idx_path.display());
        let stem = pack_path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let hex = stem.strip_prefix("pack-").unwrap_or(stem);
        let checksum = walgit_git::gix_hash::ObjectId::from_hex(hex.as_bytes())
            .with_context(|| format!("pack name is not a checksum: {stem}"))?;
        let pack_size = std::fs::metadata(pack_path)?.len();
        let idx_size = std::fs::metadata(&idx_path)?.len();
        // Object count from the idx fanout (last fanout entry at offset 8 + 255*4).
        let object_count = {
            use std::io::{Read, Seek, SeekFrom};
            let mut f = std::fs::File::open(&idx_path)?;
            f.seek(SeekFrom::Start(8 + 255 * 4))?;
            let mut b = [0u8; 4];
            f.read_exact(&mut b)?;
            u64::from(u32::from_be_bytes(b))
        };
        // Copy (not move) into a staging dir with the FINAL file names, then let
        // install_pack rename them into objects/pack (it keeps file names).
        let dst_pack = local.pack_path(&checksum);
        let dst_idx = dst_pack.with_extension("idx");
        let staging = local.path().join("objects").join("import-staging");
        std::fs::create_dir_all(&staging)?;
        let file_name = |ext: &str| staging.join(format!("pack-{}.{ext}", checksum.to_hex()));
        let tmp_pack = file_name("pack");
        let tmp_idx = file_name("idx");
        info!(pack = %checksum, pack_size, object_count, "copying pack into local repo");
        tokio::fs::copy(pack_path, &tmp_pack).await?;
        tokio::fs::copy(&idx_path, &tmp_idx).await?;
        let mut extra = Vec::new();
        for ext in ["rev", "bitmap"] {
            let src = pack_path.with_extension(ext);
            if src.exists() {
                let tmp = file_name(ext);
                tokio::fs::copy(&src, &tmp).await?;
                extra.push(tmp);
            }
        }
        local.install_pack(&tmp_pack, &tmp_idx, &extra).await?;
        anyhow::ensure!(dst_pack.exists() && dst_idx.exists(), "pack install failed");
        let ingested = walgit_git::IngestedPack {
            checksum,
            pack_path: dst_pack,
            idx_path: dst_idx,
            pack_size,
            idx_size,
            object_count,
        };
        let txn = walgit_proto::v1::RefTransaction {
            updates: if i + 1 == n {
                updates.clone()
            } else {
                Vec::new()
            },
            push_options: Vec::new(),
            atomic: true,
        };
        let result = handle
            .publish_push(
                Some(ingested),
                txn,
                std::collections::HashMap::from([(
                    "imported_from".to_string(),
                    git_dir.display().to_string(),
                )]),
                Some(base_revision),
            )
            .await?;
        println!(
            "pack {}/{}: {} bytes, {} objects, seq {}, {:.0} s",
            i + 1,
            n,
            pack_size,
            object_count,
            result.seq,
            started.elapsed().as_secs_f64()
        );
        if i + 1 == n {
            report_publish(id, &result)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod ref_filter_tests {
    use super::*;

    #[test]
    fn default_keeps_heads_and_tags_only() {
        let f = RefFilter::new(vec![]);
        assert!(f.keep("refs/heads/main", "refs/heads/main"));
        assert!(f.keep("refs/heads/feature/x", ""));
        assert!(f.keep("refs/tags/v1.0", ""));
        assert!(!f.keep("refs/remotes/origin/main", ""));
        assert!(!f.keep("refs/pull/1/head", ""));
        assert!(!f.keep("refs/notes/commits", ""));
        // HEAD's target is kept even when unusual.
        assert!(f.keep("refs/weird/head", "refs/weird/head"));
    }

    #[test]
    fn globs_select_exactly() {
        let f = RefFilter::new(vec![
            "refs/heads/main".into(),
            "refs/tags/v*".into(),
            "refs/heads/release-*".into(),
        ]);
        assert!(f.keep("refs/heads/main", ""));
        assert!(!f.keep("refs/heads/dev", ""));
        assert!(f.keep("refs/tags/v1.2.3", ""));
        assert!(!f.keep("refs/tags/nightly", ""));
        assert!(f.keep("refs/heads/release-2026/08", ""));
        assert!(glob_match("a*c*e", "abcde"));
        assert!(!glob_match("a*c*e", "abcdf"));
        assert!(glob_match("*", "anything/at/all"));
        assert!(glob_match("refs/heads/*", "refs/heads/x/y"));
    }
}

#[cfg(test)]
mod absent_record_tests {
    use super::*;
    use futures::TryStreamExt;
    use std::process::Command;
    use walgit_proto::prost::Message;
    use walgit_proto::{keys, v1::Manifest};
    use walgit_store::{ObjectStoreExt, Prefixed, PutMode};

    fn git(dir: &std::path::Path, args: &[&str]) {
        let status = Command::new("git").args(args).current_dir(dir).status();
        assert!(status.unwrap().success(), "git {args:?}");
    }

    async fn stored_keys(store: &DynStore) -> Vec<String> {
        let listed = store.list("", None).map_ok(|meta| meta.key);
        listed.try_collect().await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_import_refuses_a_repository_with_a_record_or_a_contents_rule() {
        let src = tempfile::tempdir().unwrap();
        git(src.path(), &["init", "-q", "-b", "main", "."]);
        git(src.path(), &["config", "user.email", "t@t"]);
        git(src.path(), &["config", "user.name", "T"]);
        std::fs::write(src.path().join("a.txt"), "a").unwrap();
        git(src.path(), &["add", "."]);
        git(src.path(), &["commit", "-q", "-m", "c1"]);
        git(src.path(), &["repack", "-adq"]);

        let store: DynStore = walgit_store::memory::MemoryStore::shared();
        let scoped = Prefixed::new(store.clone(), "repos/t/absent/");
        let recorded = Manifest {
            format_version: walgit_proto::WAL_FORMAT_VERSION_ABSENT,
            repo: "t/absent".into(),
            object_format: "sha1".into(),
            absent_blobs: Some(walgit_proto::v1::AbsentBlobsRef::default()),
            ..Default::default()
        };
        let bytes = recorded.encode_to_vec();
        let put = scoped.put_bytes(keys::MANIFEST, bytes.clone(), PutMode::Create);
        put.await.unwrap();
        let before = stored_keys(&store).await;

        for reuse_packs in [false, true] {
            let cache = tempfile::tempdir().unwrap();
            let mut cfg = Config::default();
            cfg.cache.dir = cache.path().to_path_buf();
            let error = import_into(
                store.clone(),
                walgit_git::RepoId::new("t", "absent").unwrap(),
                resolve_git_dir(src.path()).unwrap(),
                ObjectFormat::Sha1,
                reuse_packs,
                vec![],
                &Arc::new(cfg),
            )
            .await
            .unwrap_err();
            let text = format!("{error:#}");
            assert!(
                text.contains("t/absent has an absent-blob record"),
                "{text}"
            );
        }
        let after = scoped.get_bytes(keys::MANIFEST).await.unwrap().unwrap().1;
        assert_eq!(after.to_vec(), bytes);
        assert_eq!(stored_keys(&store).await, before);

        // A contents rule stops the import also without a record.
        for reuse_packs in [false, true] {
            let cache = tempfile::tempdir().unwrap();
            let mut cfg = Config::default();
            cfg.cache.dir = cache.path().to_path_buf();
            cfg.contents.text_only = true;
            let cfg = Arc::new(cfg);
            let imported = import_into(
                store.clone(),
                walgit_git::RepoId::new("t", "ruled").unwrap(),
                resolve_git_dir(src.path()).unwrap(),
                ObjectFormat::Sha1,
                reuse_packs,
                vec![],
                &cfg,
            );
            let text = format!("{:#}", imported.await.unwrap_err());
            let expected = "t/ruled has a contents rule; an import cannot keep it";
            assert!(text.contains(expected), "{text}");
        }
        let keys = stored_keys(&store).await;
        assert!(!keys.iter().any(|key| key.contains(".pack")), "{keys:?}");
    }

    /// The import has all contents, but a delete can remove a marked one after the import read
    /// the manifest. So marks that are newer than this read stop the import.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn marks_during_an_import_stop_it() {
        use walgit_proto::v1::{UnusedBlobs, UnusedBlobsRef, UnusedGroup};

        let src = tempfile::tempdir().unwrap();
        git(src.path(), &["init", "-q", "-b", "main", "."]);
        git(src.path(), &["config", "user.email", "t@t"]);
        git(src.path(), &["config", "user.name", "T"]);
        std::fs::write(src.path().join("a.txt"), "a").unwrap();
        git(src.path(), &["add", "."]);
        git(src.path(), &["commit", "-q", "-m", "c1"]);
        git(src.path(), &["repack", "-adq"]);
        // The ID of a blob with the text `a`.
        let blob = hex::decode("2e65efe2a145dda7ee51d1741299f848e5bf752e").unwrap();

        for reuse_packs in [false, true] {
            let store = walgit_store::fault::FaultStore::new(
                walgit_store::memory::MemoryStore::shared(),
                "import",
                1,
            );
            let id = walgit_git::RepoId::new("t", "marked").unwrap();
            let config = || {
                let cache = tempfile::tempdir().unwrap();
                let mut cfg = Config::default();
                cfg.cache.dir = cache.path().to_path_buf();
                (Arc::new(cfg), cache)
            };
            let (other, _other_cache) = config();
            let other = Registry::new(store.clone(), other);
            let other = other.create(&id, ObjectFormat::Sha1).await.unwrap();

            let (cfg, _cache) = config();
            let gate = store.gate_next("put", "/log/");
            let git_dir = resolve_git_dir(src.path()).unwrap();
            let (shared, repo) = (store.clone(), id.clone());
            let import = tokio::spawn(async move {
                let format = ObjectFormat::Sha1;
                import_into(shared, repo, git_dir, format, reuse_packs, vec![], &cfg).await
            });
            let limit = std::time::Duration::from_secs(30);
            tokio::time::timeout(limit, gate.entered()).await.unwrap();

            let marks = UnusedBlobs {
                version: 1,
                object_format: "sha1".into(),
                groups: vec![UnusedGroup {
                    unused_at: Some(std::time::SystemTime::now().into()),
                    oids: blob.clone().into(),
                }],
            };
            let bytes = marks.encode_to_vec();
            let (key, size) = (keys::unused_blobs_key(&bytes), bytes.len() as u64);
            let put = other.store().put_bytes(&key, bytes, PutMode::Create);
            put.await.unwrap();
            let change = |manifest: &mut Manifest| {
                manifest.content_state = manifest.revision;
                manifest.unused_blobs = Some(UnusedBlobsRef {
                    key: key.clone(),
                    count: 1,
                    size,
                    marked_revision: manifest.revision,
                });
                true
            };
            assert!(other.change_manifest(change).await.unwrap());
            gate.release();

            let error = import.await.unwrap().unwrap_err();
            let error = error.downcast::<walgit_wal::WalError>().unwrap();
            let is_conflict = matches!(error, walgit_wal::WalError::AbsentConflict);
            assert!(is_conflict, "{reuse_packs}: {error}");
            drop(other.sync_refs().await.unwrap());
            let manifest = other.manifest();
            assert!(manifest.packs.is_empty(), "{reuse_packs}");
            assert!(manifest.unused_blobs.is_some(), "{reuse_packs}");
        }
    }
}

#[cfg(test)]
mod source_tests {
    use super::*;

    fn git(dir: &std::path::Path, args: &[&str]) {
        let run = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output();
        assert!(run.unwrap().status.success(), "git {args:?}");
    }

    #[test]
    fn only_a_repository_without_hooks_in_its_configuration_is_a_source() {
        let tmp = tempfile::tempdir().unwrap();
        git(tmp.path(), &["init", "-q", "work"]);
        let work = tmp.path().join("work");
        let git_dir = resolve_git_dir(&work).unwrap();
        check_repository(&git_dir).unwrap();

        // Git finds the repository above this directory.
        let below = work.join("below");
        std::fs::create_dir(&below).unwrap();
        let error = check_repository(&below).unwrap_err().to_string();
        assert!(error.contains("is not a git repository"), "{error}");

        for (key, value) in [("hook.a.command", "true"), ("include.path", "other")] {
            git(&work, &["config", key, value]);
            let error = check_repository(&git_dir).unwrap_err().to_string();
            assert!(error.contains("can define a git hook"), "{key}: {error}");
            git(&work, &["config", "--unset", key]);
            let section = key.split_once('.').unwrap().0;
            let text = std::fs::read_to_string(git_dir.join("config")).unwrap();
            assert!(!text.contains(&format!("[{section}")), "{text}");
        }
        check_repository(&git_dir).unwrap();
    }

    /// Both forms of the import check the source before all other work. Only this check names the
    /// repository that Git finds in place of the source.
    #[tokio::test]
    async fn each_import_checks_its_source_first() {
        let tmp = tempfile::tempdir().unwrap();
        git(tmp.path(), &["init", "-q", "work"]);
        // This directory has no `refs`, so Git uses the repository above it.
        let from = tmp.path().join("work/part");
        std::fs::create_dir_all(from.join("objects")).unwrap();
        std::fs::write(from.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        let mut cfg = Config::default();
        cfg.store.backend = walgit_config::StoreBackend::Memory;
        cfg.cache.dir = tmp.path().join("cache");
        let cfg = Arc::new(cfg);

        for reuse_packs in [false, true] {
            let done = run(from.clone(), "t/r".into(), reuse_packs, vec![], &cfg).await;
            let error = format!("{:#}", done.unwrap_err());
            assert!(error.contains("git finds"), "{reuse_packs}: {error}");
        }
        assert!(!cfg.cache.dir.exists());

        let options = crate::import_direct::DirectOptions {
            from,
            repo: "t/r".into(),
            packs: None,
            replace: false,
            parallelism: 1,
            commit_graph: false,
            refs: vec![],
            history_pack: false,
            verify_closure: false,
        };
        let store = walgit_store::memory::MemoryStore::shared();
        let done = crate::import_direct::run_with_store(options, store, false).await;
        let error = format!("{:#}", done.unwrap_err());
        assert!(error.contains("git finds"), "{error}");
    }
}
