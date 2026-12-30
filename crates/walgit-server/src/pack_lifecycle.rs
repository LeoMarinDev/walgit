//! Maintenance choices from committed pack inventory. Layout thresholds are
//! independent of graph certificates: a missing proof never requests a full cut.
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use walgit_config::{Config, packs::FoldInventory};
use walgit_proto::v1::{Manifest, PackKind, PackRef};
use walgit_wal::MAX_REPLACEMENT_PACKS;

/// One bounded maintenance decision. The worker captures and rechecks inputs
/// again under its lease; these checksums are never publication authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Work {
    Classify(Vec<String>),
    Fold(Vec<String>),
    Freeze(String),
    FirstFreeze,
    Resegment,
    RepairCoverage,
}

#[cfg(test)]
mod planner_tests {
    use super::*;
    use walgit_proto::v1::{AbsentBlobsRef, BaseRebuild, Ref, RefSnapshot};

    /// Runs `work` while the only blocking thread is busy. The result is true if `work` waited for it.
    async fn waits_for_blocking_thread<T>(work: impl Future<Output = T>) -> (bool, T) {
        let (started, start) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let busy = tokio::task::spawn_blocking(move || {
            let _ = started.send(());
            let _ = wait.recv();
        });
        start.await.unwrap();
        let mut work = std::pin::pin!(work);
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut work).await;
        drop(release);
        busy.await.unwrap();
        match early {
            Ok(done) => (false, done),
            Err(_) => (true, work.await),
        }
    }

    #[test]
    fn a_journal_check_does_not_block_a_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let snapshot = |oid: &str| RefSnapshot {
            seq: 1,
            object_format: "sha1".into(),
            refs: vec![Ref {
                name: "refs/heads/main".into(),
                oid: oid.repeat(40),
                ..Default::default()
            }],
            ..Default::default()
        };
        let manifest = Manifest {
            repo: "test/journal".into(),
            head_seq: 1,
            object_format: "sha1".into(),
            format_version: walgit_proto::WAL_FORMAT_VERSION,
            ..Default::default()
        };
        let config = Arc::new(Config::default());
        let journal = |refs: &RefSnapshot| Journal {
            root: PathBuf::new(),
            manifest: manifest.encode_to_vec(),
            refs: refs.encode_to_vec(),
            policy: config.refs.policy_identity(),
            tuning: "tuning".into(),
            selected: Vec::new(),
            tier: 0,
            global: false,
            metadata: false,
            receipts: Vec::new(),
            request: 0,
        };
        let current = PublicationView {
            manifest: Arc::new(manifest.clone()),
            version: None,
            refs: Arc::new(snapshot("1")),
            config: config.clone(),
        };
        runtime.block_on(async {
            let same = journal(&current.refs);
            let work = compatible(&same, &current, "tuning");
            let (waited, captured) = waits_for_blocking_thread(work).await;
            assert_eq!(captured.unwrap().refs, current.refs);
            assert!(waited, "the check ran on the worker");

            let changed = journal(&snapshot("2"));
            let result = compatible(&changed, &current, "tuning").await;
            let error = result.err().expect("different refs");
            assert_eq!(error.to_string(), "scratch refs changed");
        });
    }

    /// As `waits_for_blocking_thread`, but the first blocking call of `work` ends before the
    /// thread is busy.
    async fn waits_after_first_call<T>(work: impl Future<Output = T>) -> (bool, T) {
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let _first = tokio::task::spawn_blocking(move || {
            let _ = wait.recv();
        });
        let mut work = std::pin::pin!(work);
        assert!(futures::poll!(work.as_mut()).is_pending());
        drop(release);
        waits_for_blocking_thread(work).await
    }

    fn one_blocking_thread() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
    }

    fn sample_journal(root: PathBuf) -> Journal {
        Journal {
            root,
            manifest: vec![1, 2],
            refs: vec![0, 10, 255],
            policy: "policy".into(),
            tuning: "tuning".into(),
            selected: vec!["a".into()],
            tier: 1,
            global: true,
            metadata: false,
            receipts: Vec::new(),
            request: 7,
        }
    }

    #[test]
    fn a_journal_read_does_not_block_a_worker() {
        one_blocking_thread().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("r.json");
            let stored = serde_json::to_vec(&sample_journal("/attempt".into())).unwrap();
            std::fs::write(&path, &stored).unwrap();
            let (waited, journal) = waits_after_first_call(read_journal(&path)).await;
            assert_eq!(serde_json::to_vec(&journal.unwrap()).unwrap(), stored);
            assert!(waited, "the parse ran on the worker");

            std::fs::write(&path, "{").unwrap();
            assert!(read_journal(&path).await.is_none());
        });
    }

    #[test]
    fn a_journal_save_does_not_block_a_worker() {
        use std::os::unix::ffi::OsStringExt;
        one_blocking_thread().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("o/r.json");
            let journal = sample_journal("/attempt".into());
            let expected = serde_json::to_vec(&journal).unwrap();
            let journal = save_journal(&path, journal).await.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), expected);
            assert_eq!(serde_json::to_vec(&journal).unwrap(), expected);

            let broken = sample_journal(OsString::from_vec(vec![0xff]).into());
            let (waited, result) = waits_after_first_call(save_journal(&path, broken)).await;
            let error = result.err().expect("a root that is not UTF-8");
            assert!(error.is::<serde_json::Error>(), "{error:#}");
            assert_eq!(
                std::fs::read(&path).unwrap(),
                expected,
                "the old journal stays"
            );
            assert!(!path.with_extension("json.tmp").exists());
            assert!(waited, "the conversion ran on the worker");
        });
    }

    #[test]
    fn count_trigger_does_not_rewrite_a_disproportionately_large_buffer() {
        let cfg = Config::default();
        let policy = cfg.refs.policy_identity();
        let mut manifest = Manifest::default();
        for n in 0..16 {
            manifest.packs.push(PackRef {
                checksum: format!("{n:040x}"),
                pack_size: 100,
                pack_groups: vec!["code".into()],
                ref_policy: policy.clone(),
                ..Default::default()
            });
        }
        for (n, bytes) in [(16, 2000), (17, 1_000_000)] {
            manifest.packs.push(PackRef {
                checksum: format!("{n:040x}"),
                pack_size: bytes,
                tier: 1,
                pack_groups: vec!["code".into()],
                ref_policy: policy.clone(),
                ..Default::default()
            });
        }
        let Some(Work::Fold(selected)) = plan(&manifest, &cfg, SystemTime::now()) else {
            panic!("fresh count should trigger a fold");
        };
        assert_eq!(selected.len(), 17);
        assert!(selected.contains(&format!("{:040x}", 16)));
        assert!(!selected.contains(&format!("{:040x}", 17)));
    }

    fn packs(
        range: std::ops::Range<usize>,
        tier: u32,
        kind: PackKind,
        group: &str,
    ) -> Vec<PackRef> {
        let policy = Config::default().refs.policy_identity();
        let groups: Vec<String> = (!group.is_empty())
            .then(|| group.into())
            .into_iter()
            .collect();
        range
            .map(|n| PackRef {
                checksum: format!("{n:040x}"),
                pack_size: 100,
                tier,
                kind: kind as i32,
                pack_groups: groups.clone(),
                ref_policy: policy.clone(),
                ..Default::default()
            })
            .collect()
    }

    fn planned(packs: &[Vec<PackRef>]) -> Option<Work> {
        let manifest = Manifest {
            packs: packs.concat(),
            ..Default::default()
        };
        plan(&manifest, &Config::default(), SystemTime::now())
    }

    #[test]
    fn a_due_fold_comes_before_classification() {
        let open = || packs(100..101, 0, PackKind::Objects, "");
        let fresh = |n| packs(0..n, 0, PackKind::Objects, "code");
        let Some(Work::Fold(selected)) = planned(&[open(), fresh(16)]) else {
            panic!("a new push must not delay a due fold");
        };
        assert_eq!(selected.len(), 16);
        assert!(!selected.contains(&format!("{:040x}", 100)));
        assert!(matches!(planned(&[open(), fresh(15)]), Some(Work::Classify(p)) if p.len() == 1));
    }

    #[test]
    fn an_open_request_goes_first_and_gives_one_turn_away() {
        let selected = |number: usize, yields, enabled| {
            let manifest = Manifest {
                packs: packs(0..number, 0, PackKind::Objects, "code"),
                // With a record of absent blobs, no repair of the coverage is due.
                absent_blobs: Some(AbsentBlobsRef::default()),
                base_rebuild: Some(BaseRebuild {
                    requested: 7,
                    progress: 1,
                    yields,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut cfg = Config::default();
            cfg.packs.enabled = enabled;
            [0, 1, 2].map(|progress| select(&manifest, &cfg, SystemTime::now(), progress))
        };
        let whole = || Some(Work::Resegment);
        assert_eq!(selected(16, false, true), [whole(), whole(), whole()]);
        let [none, same, more] = selected(16, true, true);
        assert!(matches!(none, Some(Work::Fold(_))));
        assert!(matches!(same, Some(Work::Fold(_))));
        assert_eq!(
            more,
            whole(),
            "a fold would retire the inputs of the scratch"
        );
        // No other unit is due, so the turn stays with the request.
        assert_eq!(selected(1, true, true), [whole(), whole(), whole()]);
        assert_eq!(selected(16, false, false), [None, None, None]);
        assert_eq!(selected(0, false, true), [None, None, None]);
        let [first, ..] = selected(MAX_REPLACEMENT_PACKS + 1, false, true);
        assert!(
            matches!(first, Some(Work::Fold(_))),
            "the seal refuses so many packs"
        );
    }

    #[test]
    fn only_an_error_that_occurs_again_ends_a_request() {
        let wal = |e: WalError| anyhow::Error::new(e).context("unit");
        // A signal gives no status. A child of Git that a signal stops gives status 1.
        let git = |status| GitError::Subprocess {
            cmd: "git pack-objects".into(),
            status,
            stderr: String::new(),
        };
        for (error, expected) in [
            (wal(CoordError::LeaseLost.into()), Verdict::Stopped),
            (anyhow::Error::new(CoordError::Aborted), Verdict::Stopped),
            (wal(WalError::Retry { attempts: 1 }), Verdict::Lost),
            (std::io::Error::other("disk full").into(), Verdict::Lost),
            (
                wal(std::io::Error::other("disk full").into()),
                Verdict::Lost,
            ),
            (anyhow::Error::new(git(None)), Verdict::Lost),
            (anyhow::Error::new(git(Some(1))), Verdict::Lost),
            (wal(git(None).into()), Verdict::Lost),
            (anyhow::anyhow!("no headroom"), Verdict::Failed),
        ] {
            assert_eq!(verdict(&error), expected, "{error:#}");
        }
    }

    #[test]
    fn packs_without_a_current_class_never_fold() {
        assert!(matches!(
            planned(&[packs(0..200, 0, PackKind::Objects, "")]),
            Some(Work::Classify(p)) if p.len() == 128
        ));
        let mut old = packs(0..16, 0, PackKind::Objects, "code");
        for pack in &mut old {
            pack.ref_policy = "old".into();
        }
        assert!(matches!(planned(&[old]), Some(Work::Classify(p)) if p.len() == 16));
    }

    #[test]
    fn a_fold_takes_the_buffers_of_all_kinds() {
        let Some(Work::Fold(selected)) = planned(&[
            packs(0..16, 0, PackKind::Objects, "code"),
            packs(16..17, 1, PackKind::History, "code"),
            packs(17..18, 1, PackKind::Blobs, "code"),
            packs(18..19, 1, PackKind::Blobs, "_retained"),
        ]) else {
            panic!("fresh count should trigger a fold");
        };
        assert_eq!(selected.len(), 18);
        assert!(!selected.contains(&format!("{:040x}", 18)));
    }

    #[test]
    fn a_fold_stays_below_the_limit_of_the_seal() {
        for fresh in [4090, 5000] {
            let Some(Work::Fold(selected)) = planned(&[
                packs(0..fresh, 0, PackKind::Objects, "code"),
                packs(5000..5010, 1, PackKind::Blobs, "code"),
            ]) else {
                panic!("fresh count should trigger a fold");
            };
            assert_eq!(selected.len(), 4096);
        }
    }

    /// Packs that almost fill the budget leave a few bytes: `sort` would write one
    /// temporary file for each small group of lines.
    #[test]
    fn the_sort_buffer_stays_in_a_useful_range() {
        const MIB: u64 = 1024 * 1024;
        for (available, buffer) in [
            (1, MIB),
            (MIB - 1, MIB),
            (5 * MIB, 5 * MIB),
            (u64::MAX, 64 * MIB),
        ] {
            assert_eq!(sort_memory(available), buffer, "{available}");
        }
    }
}

/// Below this, `sort` writes a temporary file for each small group of lines.
const MIN_SORT_MEMORY_BYTES: u64 = 1024 * 1024;
const MAX_SORT_MEMORY_BYTES: u64 = 64 * 1024 * 1024;

/// The buffer of `sort`, from the bytes that the packs leave in the budget.
fn sort_memory(available: u64) -> u64 {
    available.clamp(MIN_SORT_MEMORY_BYTES, MAX_SORT_MEMORY_BYTES)
}

fn age(pack: &PackRef, manifest: &Manifest, now: SystemTime) -> Duration {
    // Old descriptors have no publication timestamp. The last committed
    // manifest mutation is a conservative lower bound on their age.
    pack.published_at
        .or(manifest.updated_at)
        .as_ref()
        .map(walgit_proto::time::to_system)
        .and_then(|at| now.duration_since(at).ok())
        .unwrap_or_default()
}

fn redundant_history(pack: &PackRef) -> bool {
    pack.kind == PackKind::History as i32
        && pack.pack_groups.is_empty()
        && !pack.derived_from.is_empty()
}

/// Select one unit. An open request for a base rebuild comes first, but after an attempt
/// without a result one other due unit has the turn.
pub fn plan(manifest: &Manifest, cfg: &Config, now: SystemTime) -> Option<Work> {
    select(manifest, cfg, now, 0)
}

/// `progress` is the progress of the journal on this host. If the last attempt made some, the
/// rebuild continues, because another unit retires the inputs of the journal.
fn select(manifest: &Manifest, cfg: &Config, now: SystemTime, progress: u32) -> Option<Work> {
    let due = || plan_due(manifest, cfg, now);
    let request = open_base_request(manifest);
    let Some(request) = request.filter(|_| cfg.packs.enabled && !manifest.packs.is_empty()) else {
        return due();
    };
    // The seal refuses more packs, so the folds come first.
    let fits = manifest.packs.len() <= MAX_REPLACEMENT_PACKS;
    if fits && (!request.yields || progress > request.progress) {
        return Some(Work::Resegment);
    }
    due().or(Some(Work::Resegment))
}

/// Whether a unit that is not a compaction has the turn before the open request.
pub async fn rebuild_yields(handle: &RepoHandle, cfg: &Config) -> bool {
    let manifest = handle.manifest();
    let Some(request) = open_base_request(&manifest).filter(|r| r.yields) else {
        return false;
    };
    let journal = read_journal(&journal_path(handle, cfg)).await;
    progress_for(journal.as_ref(), request.requested) <= request.progress
        && plan_due(&manifest, cfg, SystemTime::now()).is_none()
}

/// Select one unit from the pack layout, with separate fold families for each group and
/// audience. A fold writes history and blob packs, so a family has all kinds: a later fold must
/// find them. Frozen packs never enter a fold, and an idle repository is not recut by age.
fn plan_due(manifest: &Manifest, cfg: &Config, now: SystemTime) -> Option<Work> {
    if !cfg.packs.enabled || manifest.packs.is_empty() {
        return None;
    }
    let policy = cfg.refs.policy_identity();
    let open = |p: &PackRef| {
        p.pack_groups.is_empty() || (p.pack_groups != ["_retained"] && p.ref_policy != policy)
    };

    let live_bytes = manifest
        .packs
        .iter()
        .filter(|p| !redundant_history(p))
        .map(|p| p.pack_size)
        .sum();
    let floor = cfg.packfile_uri.uri_min_bytes.as_u64();
    let mut families: BTreeMap<(Vec<String>, i32), Vec<&PackRef>> = BTreeMap::new();
    for pack in manifest
        .packs
        .iter()
        .filter(|p| p.tier < 2 && !redundant_history(p) && !open(p))
    {
        families
            .entry((pack.pack_groups.clone(), pack.audience))
            .or_default()
            .push(pack);
    }
    for packs in families.values() {
        let fresh: Vec<_> = packs.iter().filter(|p| p.tier == 0).collect();
        let inventory = FoldInventory {
            live_bytes,
            fresh_bytes: fresh.iter().map(|p| p.pack_size).sum(),
            fresh_packs: fresh.len(),
            oldest_fresh_age: fresh
                .iter()
                .map(|p| age(p, manifest, now))
                .max()
                .unwrap_or_default(),
        };
        if cfg.packs.fold_reason(&inventory, floor).is_some() {
            let mut selected: Vec<_> = fresh
                .iter()
                .take(MAX_REPLACEMENT_PACKS)
                .map(|p| p.checksum.clone())
                .collect();
            let mut size: u64 = fresh.iter().map(|p| p.pack_size).sum();
            let mut buffers: Vec<_> = packs.iter().filter(|p| p.tier == 1).collect();
            buffers.sort_by_key(|p| p.pack_size);
            for buffer in buffers {
                let limit = size.saturating_mul(u64::from(cfg.packs.geometric_factor));
                if selected.len() == MAX_REPLACEMENT_PACKS || buffer.pack_size > limit {
                    break;
                }
                size = size.saturating_add(buffer.pack_size);
                selected.push(buffer.checksum.clone());
            }
            return Some(Work::Fold(selected));
        }
    }
    // Each push adds a pack without a class, so a due fold comes first. A fold takes only
    // packs with a class, so it cannot keep the classification waiting.
    let unclassified: Vec<_> = manifest
        .packs
        .iter()
        .filter(|p| !redundant_history(p) && open(p))
        .take(128)
        .map(|p| p.checksum.clone())
        .collect();
    if !unclassified.is_empty() {
        return Some(Work::Classify(unclassified));
    }
    for pack in manifest.packs.iter().filter(|p| p.tier == 1) {
        if cfg
            .packs
            .freeze_reason(pack.pack_size, age(pack, manifest, now), floor)
            .is_some()
        {
            return Some(Work::Freeze(pack.checksum.clone()));
        }
    }
    let frozen: Vec<_> = manifest
        .packs
        .iter()
        .filter(|p| p.tier == 2 && !redundant_history(p))
        .collect();
    let frozen_bytes = frozen.iter().map(|p| p.pack_size).sum();
    if cfg.packs.first_freeze_due(live_bytes, frozen_bytes, floor) {
        return Some(Work::FirstFreeze);
    }
    let global_bytes = frozen
        .iter()
        .filter(|p| p.derived_from.is_empty())
        .map(|p| p.pack_size)
        .sum();
    let fold_bytes = frozen
        .iter()
        .filter(|p| !p.derived_from.is_empty())
        .map(|p| p.pack_size)
        .sum();
    if cfg.packs.resegment_due(global_bytes, fold_bytes) {
        return Some(Work::Resegment);
    }

    // Proof repair is its own metadata unit. Full graph validation belongs to
    // that unit; this cheap hint does not claim readiness or pick a URI set.
    // With an absent-blob record that unit writes no proof, so never ask for it.
    let missing_proof = manifest.absent_blobs.is_none()
        && cfg.refs.packfiles.iter().any(|(name, group)| {
            !group.include.is_empty()
                && manifest.packs.iter().any(|p| p.pack_groups.contains(name))
                && !manifest
                    .packs
                    .iter()
                    .flat_map(|p| &p.group_coverages)
                    .any(|c| c.group == *name && c.ref_policy == policy)
        });
    missing_proof.then_some(Work::RepairCoverage)
}

use crate::ops::Log;
use anyhow::{Context, ensure};
use prost::Message;
use std::path::{Path, PathBuf};
use walgit_git::stop::task_failed;
use walgit_git::{AbsentSet, GitError, maintenance_input, pack_segments};
use walgit_proto::v1::{PackAudience, PackGroupCoverage};
use walgit_store::StoreError;
use walgit_store::coord::CoordError;
use walgit_wal::{PackClassification, PublicationView, RepoHandle, WalError, open_base_request};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Prepared,
    Step,
    Graph,
    Sealed,
}
pub static TEST_ABORT_AFTER: parking_lot::Mutex<Option<(String, Phase)>> =
    parking_lot::Mutex::new(None);
fn abort_after(handle: &RepoHandle, phase: Phase) -> anyhow::Result<()> {
    if TEST_ABORT_AFTER
        .lock()
        .as_ref()
        .is_some_and(|(repo, p)| *repo == handle.id().to_string() && *p == phase)
    {
        // As a stop from outside: it gives no verdict about an open request.
        return Err(anyhow::Error::new(CoordError::Aborted).context(format!(
            "pack lifecycle aborted by test hook after {phase:?}"
        )));
    }
    Ok(())
}

pub struct Outcome {
    pub packs: Vec<String>,
    pub superseded: usize,
    pub tier: u32,
    /// The unit replaced all packs. A resumed unit does the work of its journal, not the
    /// work of the request.
    pub whole_cut: bool,
    pub resumed: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Receipt {
    group: String,
    kind: i32,
    outputs: Vec<OutputReceipt>,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct OutputReceipt {
    descriptor: Vec<u8>,
    path: PathBuf,
    exceeds_target: bool,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Journal {
    root: PathBuf,
    manifest: Vec<u8>,
    refs: Vec<u8>,
    policy: String,
    tuning: String,
    selected: Vec<String>,
    tier: u32,
    global: bool,
    metadata: bool,
    receipts: Vec<Receipt>,
    /// The request that this whole cut serves, 0 without one. An equal number proves that the
    /// capture includes the request.
    #[serde(default)]
    request: u64,
}

/// 0 without a journal of `request`, else 1 + its completed families.
fn progress_for(journal: Option<&Journal>, request: u64) -> u32 {
    journal.filter(|j| j.request == request).map_or(0, |j| {
        u32::try_from(j.receipts.len())
            .unwrap_or(u32::MAX)
            .saturating_add(1)
    })
}

async fn read_journal(path: &Path) -> Option<Journal> {
    let bytes = tokio::fs::read(path).await.ok()?;
    let journal = tokio::task::spawn_blocking(move || serde_json::from_slice(&bytes).ok());
    journal.await.map_err(task_failed).ok()?
}

fn journal_path(handle: &RepoHandle, cfg: &Config) -> PathBuf {
    cfg.cache
        .dir
        .join("_pack-lifecycle")
        .join(handle.id().owner())
        .join(format!("{}.json", handle.id().name()))
}

/// A journal older than this does not protect its directory. A unit that stops after the
/// seal can leave a journal that no later unit reads.
const JOURNAL_MAX_AGE: Duration = Duration::from_hours(24);

/// Directory names of the usable journals of all repositories. Removes the old journals.
fn named_attempts(lifecycle: &Path) -> std::io::Result<HashSet<OsString>> {
    let mut names = HashSet::new();
    for owner in std::fs::read_dir(lifecycle)? {
        let owner = owner?;
        if !owner.file_type()?.is_dir() {
            continue;
        }
        for file in std::fs::read_dir(owner.path())? {
            let path = file?.path();
            if path.extension().is_none_or(|e| e != "json") {
                continue;
            }
            let read = std::fs::read(&path)
                .and_then(|bytes| Ok((bytes, std::fs::metadata(&path)?.modified()?)));
            let (bytes, written) = match read {
                Ok(found) => found,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let age = SystemTime::now().duration_since(written);
            if age.unwrap_or_default() > JOURNAL_MAX_AGE {
                let _ = std::fs::remove_file(&path);
                continue;
            }
            if let Ok(journal) = serde_json::from_slice::<Journal>(&bytes)
                && let Some(name) = journal.root.file_name()
            {
                names.insert(name.to_owned());
            }
        }
    }
    Ok(names)
}

/// Remove the scratch of the stopped units of all repositories of this cache.
pub async fn sweep_scratch(cache: &Path) -> maintenance_input::Swept {
    let lifecycle = cache.join("_pack-lifecycle");
    let sweep = move || {
        maintenance_input::sweep(&lifecycle.join("attempts"), || named_attempts(&lifecycle))
    };
    match tokio::task::spawn_blocking(sweep).await {
        Ok(swept) => swept,
        Err(error) => maintenance_input::Swept {
            removed: 0,
            error: Some(error.into()),
        },
    }
}

/// Gives the journal back, because a blocking thread owns it during the conversion to JSON.
async fn save_journal(path: &Path, journal: Journal) -> anyhow::Result<Journal> {
    tokio::fs::create_dir_all(path.parent().context("journal parent")?).await?;
    let tmp = path.with_extension("json.tmp");
    let made = tokio::task::spawn_blocking(move || {
        let bytes = serde_json::to_vec(&journal)?;
        Ok::<_, serde_json::Error>((journal, bytes))
    });
    let (journal, bytes) = made.await.map_err(task_failed)??;
    tokio::fs::write(&tmp, bytes).await?;
    tokio::fs::rename(tmp, path).await?;
    Ok(journal)
}
async fn compatible(
    journal: &Journal,
    current: &PublicationView,
    tuning: &str,
) -> anyhow::Result<PublicationView> {
    ensure!(
        journal.policy == current.config.refs.policy_identity() && journal.tuning == tuning,
        "scratch policy/tuning changed"
    );
    let manifest = Manifest::decode(journal.manifest.as_slice())?;
    walgit_wal::validate_manifest(&manifest)?;
    ensure!(
        manifest.repo == current.manifest.repo
            && manifest.storage_id == current.manifest.storage_id,
        "scratch repository changed"
    );
    let (bytes, live) = (journal.refs.clone(), current.refs.clone());
    let refs = tokio::task::spawn_blocking(move || {
        let refs = walgit_proto::v1::RefSnapshot::decode(bytes.as_slice())?;
        walgit_proto::snapshot::validate(&refs)?;
        ensure!(
            refs.refs == live.refs
                && refs.head_target == live.head_target
                && refs.object_format == live.object_format
                && refs.seq <= live.seq,
            "scratch refs changed"
        );
        anyhow::Ok(refs)
    });
    let refs = Arc::new(refs.await.map_err(task_failed)??);
    // Every original input remains exact and committed. Additive outputs from
    // this attempt are harmless; other new inputs require a fresh capture.
    let output_ids = journal
        .receipts
        .iter()
        .flat_map(|r| &r.outputs)
        .map(|r| PackRef::decode(r.descriptor.as_slice()).map(|p| p.checksum))
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    for pack in &manifest.packs {
        ensure!(
            current.manifest.packs.iter().any(|p| p == pack),
            "scratch input changed or retired"
        );
    }
    ensure!(
        current.manifest.packs.iter().all(|p| manifest
            .packs
            .iter()
            .any(|old| old.checksum == p.checksum)
            || output_ids.contains(&p.checksum)),
        "new committed inputs require replanning"
    );
    Ok(PublicationView {
        manifest: std::sync::Arc::new(manifest),
        version: current.version.clone(),
        refs,
        config: current.config.clone(),
    })
}
fn receipts(journal: &Journal, cfg: &Config) -> anyhow::Result<Vec<pack_segments::StepReceipt>> {
    journal
        .receipts
        .iter()
        .map(|r| {
            let audience = cfg.refs.packfiles.get(&r.group).map(|g| g.kind);
            Ok(pack_segments::StepReceipt {
                group: r.group.clone(),
                kind: PackKind::try_from(r.kind)?,
                outputs: r
                    .outputs
                    .iter()
                    .map(|o| {
                        Ok(pack_segments::SegmentOutput {
                            group: r.group.clone(),
                            audience,
                            dependencies: Vec::new(),
                            pack: PackRef::decode(o.descriptor.as_slice())?,
                            path: o.path.clone(),
                            exceeds_target: o.exceeds_target,
                        })
                    })
                    .collect::<anyhow::Result<_>>()?,
            })
        })
        .collect()
}

/// Blobs that the captured manifest permits to be absent; empty without a record.
async fn permitted(handle: &RepoHandle, manifest: &Manifest) -> anyhow::Result<Arc<AbsentSet>> {
    let record = handle.load_absent(manifest).await?;
    Ok(record.map_or_else(Arc::default, |r| r.blobs.clone()))
}

/// What an error of an attempt says about its request.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Something outside the attempt stopped it. The next attempt can succeed.
    Stopped,
    /// The store, the disk or a child process failed, which can go away. The attempts have a
    /// limit. The exit code of Git cannot tell a stopped child, too little memory or a full disk
    /// from a damaged pack, so each of them is here.
    Lost,
    /// The next attempt gives the same error.
    Failed,
}

fn verdict(error: &anyhow::Error) -> Verdict {
    for cause in error.chain() {
        let coord = match cause.downcast_ref::<WalError>() {
            Some(WalError::Coord(coord)) => Some(coord),
            // These variants are transparent, so the chain does not have the error in them.
            Some(
                WalError::Store(_)
                | WalError::Io(_)
                | WalError::Retry { .. }
                | WalError::CommitUnknown(_)
                | WalError::Git(GitError::Subprocess { .. } | GitError::Io(_)),
            ) => return Verdict::Lost,
            _ => cause.downcast_ref::<CoordError>(),
        };
        match coord {
            Some(CoordError::Aborted | CoordError::LeaseLost | CoordError::Other(_)) => {
                return Verdict::Stopped;
            }
            Some(_) => return Verdict::Lost,
            None if cause.is::<StoreError>()
                || cause.is::<std::io::Error>()
                || matches!(cause.downcast_ref(), Some(GitError::Subprocess { .. })) =>
            {
                return Verdict::Lost;
            }
            None => {}
        }
    }
    Verdict::Failed
}

/// One isolated, conserving unit. The lease heartbeat is managed by the caller;
/// every publication also renews synchronously so a lost lease aborts the seal.
/// An error of an attempt for a base rebuild goes to its request before the lease ends.
pub async fn run(
    handle: &RepoHandle,
    cfg: &Config,
    force: bool,
    log: Log<'_>,
    lease: &tokio::sync::Mutex<walgit_store::coord::LeaseGuard>,
) -> anyhow::Result<Option<Outcome>> {
    let mut request = 0;
    let result = run_unit(handle, cfg, force, log, lease, &mut request).await;
    if let Err(error) = &result
        && request > 0
    {
        let reason = format!("{error:#}");
        let mut verdict = verdict(error);
        // A drain and the loss of the lease can also show as an error of a child process. After
        // the loss, the next holder counts this attempt.
        if verdict != Verdict::Stopped {
            let renewed = lease.lock().await.heartbeat(cfg.packs.lease_ttl).await;
            if renewed.is_err() || walgit_wal::tasks::draining() {
                verdict = Verdict::Stopped;
            }
        }
        let recorded = match verdict {
            Verdict::Stopped => Ok(()),
            Verdict::Lost => handle.lose_base_attempt(request, &reason).await,
            Verdict::Failed => handle.end_base_request(request, &reason).await,
        };
        if let Err(error) = recorded {
            log(format!(
                "the result of base rebuild request {request} is not stored: {error}"
            ));
        }
    }
    result
}

/// `request` gets the number of the request that this unit works for.
async fn run_unit(
    handle: &RepoHandle,
    cfg: &Config,
    force: bool,
    log: Log<'_>,
    lease: &tokio::sync::Mutex<walgit_store::coord::LeaseGuard>,
    request: &mut u64,
) -> anyhow::Result<Option<Outcome>> {
    drop(handle.sync_refs().await?);
    let initial = handle.publication_view().await?;
    let path = journal_path(handle, cfg);
    let old = read_journal(&path).await;
    let open = open_base_request(&initial.manifest).map_or(0, |r| r.requested);
    let progress = progress_for(old.as_ref(), open);
    let now = SystemTime::now();
    let mut work = select(&initial.manifest, &initial.config, now, progress);
    if work.is_none() && force {
        // A forced fold needs no fresh pack, and it writes one pack for each kind. The kind
        // is thus a part of this key, or each call folds the same packs again without an end.
        let mut families: BTreeMap<_, Vec<String>> = BTreeMap::new();
        for p in initial
            .manifest
            .packs
            .iter()
            .filter(|p| p.tier < 2 && !redundant_history(p))
        {
            families
                .entry((p.pack_groups.clone(), p.kind, p.audience))
                .or_default()
                .push(p.checksum.clone());
        }
        work = families
            .into_values()
            .find(|p| p.len() >= 2)
            .map(Work::Fold);
    }
    let Some(work) = work else {
        return Ok(None);
    };
    let whole_cut = matches!(work, Work::FirstFreeze | Work::Resegment);
    if open > 0 {
        // Before each check that can fail, so that a unit that always fails also uses its turn,
        // and before the capture, so that the capture includes the request.
        let took_over = lease.lock().await.took_over();
        if whole_cut {
            *request = handle.start_base_attempt(open, progress, took_over).await?;
            if *request == 0 {
                log(format!("base rebuild request {open} is not open any more"));
                return Ok(None);
            }
        } else {
            handle.start_other_unit(took_over).await?;
        }
    }
    let bytes: u64 = initial
        .manifest
        .packs
        .iter()
        .map(|p| p.pack_size.saturating_add(p.idx_size))
        .sum();
    // Serving copy + isolated inputs + outputs coexist until the seal. This is
    // conservative even when the filesystem supports reflinks.
    let budget = cfg.cache_budget_bytes();
    ensure!(
        budget == 0 || bytes.saturating_mul(3) < budget,
        "pack lifecycle needs isolated input/output headroom: {} bytes, budget {}",
        bytes.saturating_mul(3),
        budget
    );
    log(format!(
        "pack lifecycle {work:?}: capturing {bytes} committed bytes in isolated scratch"
    ));
    // The view comes first: the full sync then downloads each pack that the view
    // names. In the opposite order, a push on another host between the two calls
    // gives a view with a pack that is not on this disk. More packs on the disk
    // than in the view do no harm.
    let current = handle.publication_view().await?;
    // The pin starts before the guard ends, so the cache cleanup cannot remove
    // the packs before the copy of the inputs.
    let synced = handle.sync_full().await?;
    let pin = handle.pin_local_objects().await;
    drop(synced);
    // A damaged record stops the unit here, before the copy of the packs.
    let absent = permitted(handle, &current.manifest).await?;
    let resources = resources(cfg, bytes)?;
    let tuning = format!(
        "{}\n{}:{}:{}",
        toml::to_string(&cfg.packs)?,
        resources.sort_memory_bytes,
        resources.delta_memory_bytes,
        resources.threads
    );
    let root = cfg.cache.dir.join("_pack-lifecycle").join("attempts");
    tokio::fs::create_dir_all(&root).await?;
    let mut resumed = false;
    let mut restored = None;
    if let Some(journal) = old {
        let attempt = async {
            ensure!(
                journal
                    .root
                    .canonicalize()?
                    .starts_with(root.canonicalize()?),
                "scratch root outside lifecycle directory"
            );
            // A whole cut reads all packs, so the result of a smaller unit saves it no work.
            ensure!(
                journal.global || !whole_cut,
                "a whole cut replaces the stopped smaller unit"
            );
            ensure!(
                journal.request == *request,
                "the stopped unit belongs to a different base rebuild request"
            );
            let captured = compatible(&journal, &current, &tuning).await?;
            // The record of the captured packs, which can be older than the current one.
            let absent = permitted(handle, &captured.manifest).await?;
            let mut input = maintenance_input::reopen(
                journal.root.clone(),
                captured.manifest.packs.clone(),
                captured.refs.clone(),
            )
            .await?;
            input.absent = absent;
            let selected = if journal.metadata {
                captured
                    .manifest
                    .packs
                    .iter()
                    .map(|p| p.checksum.clone())
                    .collect()
            } else {
                journal.selected.clone()
            };
            let plan = pack_segments::resume(
                input,
                selected,
                cfg.refs.clone(),
                resources,
                receipts(&journal, cfg)?,
            )
            .await?;
            Ok::<_, anyhow::Error>((journal, captured, plan))
        }
        .await;
        match attempt {
            Ok(value) => {
                restored = Some(value);
                resumed = true;
            }
            Err(error) if error.to_string().contains("maintenance attempt is busy") => {
                // The worker of the stopped attempt still runs, so this is not an attempt.
                *request = 0;
                return Err(error);
            }
            Err(error) => log(format!(
                "scratch cannot resume ({error:#}); starting a fresh isolated attempt"
            )),
        }
    }
    if restored.is_none() {
        // No unit can use this journal any more, so it must not protect its directory.
        let _ = tokio::fs::remove_file(&path).await;
    }
    // Before the copy of the inputs, because the copy needs the disk space.
    let swept = sweep_scratch(&cfg.cache.dir).await;
    if swept.removed > 0 {
        log(format!(
            "removed {} abandoned scratch directories",
            swept.removed
        ));
    }
    if let Some(error) = swept.error {
        log(format!("scratch sweep failed: {error}"));
    }
    let (mut journal, captured, mut physical) = if let Some(value) = restored {
        // A resumed unit reads its own copy.
        drop(pin);
        value
    } else {
        let selected = match &work {
            Work::Fold(ids) | Work::Classify(ids) => ids.clone(),
            Work::Freeze(id) => vec![id.clone()],
            _ => current
                .manifest
                .packs
                .iter()
                .map(|p| p.checksum.clone())
                .collect(),
        };
        let tier = match work {
            Work::Fold(_) => 1,
            Work::Classify(_) | Work::RepairCoverage => 0,
            _ => 2,
        };
        let mut input = maintenance_input::prepare(
            handle.local().path().to_path_buf(),
            root,
            current.manifest.packs.clone(),
            current.refs.clone(),
            pin,
        )
        .await?;
        input.absent = absent;
        let scratch = input.persist();
        // Classification uses the whole captured inventory; rewrite selection
        // is narrowed only after every object has an exact family assignment.
        let planning_ids = if matches!(work, Work::Classify(_) | Work::RepairCoverage) {
            current
                .manifest
                .packs
                .iter()
                .map(|p| p.checksum.clone())
                .collect()
        } else {
            selected.clone()
        };
        let physical =
            pack_segments::plan(input, planning_ids, cfg.refs.clone(), resources).await?;
        let refs = current.refs.clone();
        let refs = tokio::task::spawn_blocking(move || refs.encode_to_vec())
            .await
            .map_err(task_failed)?;
        let journal = Journal {
            root: scratch,
            manifest: current.manifest.encode_to_vec(),
            refs,
            policy: cfg.refs.policy_identity(),
            tuning,
            selected,
            tier,
            global: whole_cut,
            metadata: matches!(work, Work::Classify(_) | Work::RepairCoverage),
            receipts: Vec::new(),
            request: *request,
        };
        let journal = save_journal(&path, journal).await?;
        abort_after(handle, Phase::Prepared)?;
        (journal, current, physical)
    };
    let mut scoped = None;
    if journal.metadata {
        let (returned, classification) = pack_segments::classify(physical).await?;
        physical = returned;
        let mixed: Vec<_> = classification
            .packs
            .iter()
            .filter(|p| p.mixed && journal.selected.contains(&p.checksum))
            .take(MAX_REPLACEMENT_PACKS)
            .map(|p| p.checksum.clone())
            .collect();
        if mixed.is_empty() {
            let outcome =
                repair_metadata(handle, &captured, classification, lease, cfg, log).await?;
            drop(physical);
            let _ = tokio::fs::remove_file(&path).await;
            // Failed/cancelled blocking workers own their scratch; only the
            // completed plan above permits successful-path cleanup here.
            let _ = tokio::fs::remove_dir_all(&journal.root).await;
            return Ok(Some(outcome));
        }
        journal.selected = mixed;
        journal.metadata = false;
        physical = pack_segments::plan(
            physical.input,
            journal.selected.clone(),
            cfg.refs.clone(),
            resources,
        )
        .await?;
        journal = save_journal(&path, journal).await?;
        scoped = Some(classification);
    }
    for family in 0..physical.families.len() {
        if physical.families[family].completed {
            continue;
        }
        let group = physical.families[family].group.clone();
        let kind = physical.families[family].kind;
        log(format!(
            "packing family {group} {kind:?} ({}/{})",
            family + 1,
            physical.families.len()
        ));
        physical = pack_segments::step(physical, family, cfg.packs.clone()).await?;
        let outputs = physical
            .outputs
            .iter()
            .filter(|o| o.group == group && o.pack.kind == kind as i32)
            .map(|o| OutputReceipt {
                descriptor: o.pack.encode_to_vec(),
                path: o.path.clone(),
                exceeds_target: o.exceeds_target,
            })
            .collect();
        journal.receipts.push(Receipt {
            group,
            kind: kind as i32,
            outputs,
        });
        journal = save_journal(&path, journal).await?;
        abort_after(handle, Phase::Step)?;
    }
    let finished = pack_segments::finish(physical).await?;
    let origin = if journal.global {
        ""
    } else {
        journal.selected.first().map_or("", String::as_str)
    };
    let made = Made {
        tier: journal.tier,
        policy: &journal.policy,
        origin,
    };
    let mut outputs = made.descriptors(&finished.outputs, log)?;
    if journal.global
        && cfg.git.commit_graph
        && let Some((pack, source)) = outputs
            .values_mut()
            .find(|(p, _)| p.kind == PackKind::History as i32)
    {
        let oid = gix_hash::ObjectId::from_hex(pack.checksum.as_bytes())?;
        finished
            .input
            .repo
            .write_pack_commit_graph(&oid, cfg.git.commit_graph_changed_paths)
            .await?;
        let generated = finished
            .input
            .repo
            .pack_path(&oid)
            .with_extension("commit-graph");
        // Git makes the file read-only, so a copy cannot replace the file of a stopped unit.
        tokio::fs::rename(&generated, source.with_extension("commit-graph")).await?;
        pack.has_commit_graph = true;
        let info = finished
            .input
            .repo
            .path()
            .join("objects/info/commit-graphs");
        if info.exists() {
            tokio::fs::remove_dir_all(info).await?;
        }
    }
    abort_after(handle, Phase::Graph)?;
    let mut classes = Vec::new();
    let mut unattached = Vec::new();
    for (pack, source) in outputs.values() {
        lease.lock().await.heartbeat(cfg.packs.lease_ttl).await?;
        let mut sealed = pack.clone();
        let live = handle
            .manifest()
            .packs
            .iter()
            .find(|p| p.checksum == pack.checksum)
            .cloned();
        if let Some(live) = live {
            // The seal compares the side files with the live entry, so it gets the live flags.
            let absent = |made: bool, has: bool, ext: &str| {
                (made && !has).then(|| source.with_extension(ext))
            };
            let rev = absent(pack.has_rev, live.has_rev, "rev");
            let bitmap = absent(pack.has_bitmap, live.has_bitmap, "bitmap");
            let graph = absent(pack.has_commit_graph, live.has_commit_graph, "commit-graph");
            if rev.is_some() || bitmap.is_some() || graph.is_some() {
                unattached.push((pack.checksum.clone(), rev, bitmap, graph));
            }
            sealed.has_rev = live.has_rev;
            sealed.has_bitmap = live.has_bitmap;
            sealed.has_commit_graph = live.has_commit_graph;
        } else {
            let class = PackClassification::from_pack(pack);
            let inputs = &journal.selected;
            handle
                .publish_prepared_pack(source, pack, class, inputs)
                .await?;
            log(format!("committed additive pack {}", pack.checksum));
        }
        classes.push(sealed);
    }
    let final_ids = captured
        .manifest
        .packs
        .iter()
        .filter(|p| !journal.selected.contains(&p.checksum))
        .map(|p| p.checksum.clone())
        .chain(outputs.keys().cloned())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|id| gix_hash::ObjectId::from_hex(id.as_bytes()))
        .collect::<Result<Vec<_>, _>>()?;
    // A bitmap needs the full closure, which a repository with a record can lack.
    if handle.manifest().absent_blobs.is_none()
        && let Some(commit) = captured
            .refs
            .refs
            .iter()
            .find(|r| r.name.starts_with("refs/heads/"))
    {
        let oid = gix_hash::ObjectId::from_hex(commit.oid.as_bytes())?;
        handle.local().set_segmented_midx_mode(true);
        let pin = handle.pin_local_objects().await;
        // A MIDX only makes reads faster. A push can move the branch or hold the lock of the
        // MIDX, and an error here would leave the outputs live beside their inputs.
        if let Err(error) = handle
            .local()
            .write_verified_midx(&final_ids, oid, pin)
            .await
        {
            log(format!(
                "segmented MIDX unavailable ({error}); ordinary traversal remains active"
            ));
        }
    }
    lease.lock().await.heartbeat(cfg.packs.lease_ttl).await?;
    handle
        .seal_pack_replacement(&captured, &journal.selected, &classes, &[], lease, None)
        .await?;
    abort_after(handle, Phase::Sealed)?;
    for (checksum, rev, bitmap, graph) in unattached {
        // A side file only makes reads faster, and the seal is already durable.
        if let Err(error) = handle.annotate_pack(&checksum, rev, bitmap, graph).await {
            log(format!(
                "side files of pack {checksum} not attached: {error}"
            ));
        }
    }
    let outcome = Outcome {
        packs: outputs.into_keys().collect(),
        superseded: journal.selected.len(),
        tier: journal.tier,
        whole_cut: journal.global,
        resumed,
    };
    drop(finished);
    let _ = tokio::fs::remove_file(path).await;
    let _ = tokio::fs::remove_dir_all(journal.root).await;
    // The other packs of the batch get their class only now: a resume compares each captured
    // descriptor, so an earlier change would make the journal of a stopped unit useless.
    if let Some(classification) = scoped
        && let Err(error) =
            repair_metadata(handle, &captured, classification, lease, cfg, log).await
    {
        log(format!(
            "classification of the other packs failed: {error:#}"
        ));
    }
    Ok(Some(outcome))
}

/// The limits of the child processes, from what `bytes` of packs leave in the budget.
pub(crate) fn resources(cfg: &Config, bytes: u64) -> anyhow::Result<pack_segments::Resources> {
    let budget = cfg.cache_budget_bytes();
    let cpu = std::thread::available_parallelism().map_or(1, usize::from);
    let memory = if budget == 0 {
        cfg.packs.segment_delta_window_memory.as_u64()
    } else {
        budget.saturating_sub(bytes.saturating_mul(3)).max(1)
    };
    let delta = cfg.packs.delta_budget(cpu, memory)?;
    Ok(pack_segments::Resources {
        sort_memory_bytes: sort_memory(memory),
        delta_memory_bytes: delta
            .window_memory_per_thread
            .saturating_mul(delta.threads as u64),
        threads: delta.threads,
    })
}

/// What the descriptors of all outputs of one unit have in common.
pub(crate) struct Made<'a> {
    pub tier: u32,
    pub policy: &'a str,
    /// The first input, or empty for a whole cut.
    pub origin: &'a str,
}

impl Made<'_> {
    /// One descriptor and file for each checksum. Two families can give the same pack.
    pub(crate) fn descriptors(
        &self,
        made: &[pack_segments::SegmentOutput],
        log: Log<'_>,
    ) -> anyhow::Result<BTreeMap<String, (PackRef, PathBuf)>> {
        let mut outputs: BTreeMap<String, (PackRef, PathBuf)> = BTreeMap::new();
        for output in made {
            ensure!(
                !output.exceeds_target || output.pack.object_count > 0,
                "empty oversized output"
            );
            if output.exceeds_target {
                log(format!(
                    "pack {} exceeds size target; Git may retain an indivisible oversized object",
                    output.pack.checksum
                ));
            }
            let audience = match output.audience {
                Some(walgit_config::PackGroupKind::Code) => PackAudience::Code,
                Some(walgit_config::PackGroupKind::Meta) => PackAudience::Meta,
                None => PackAudience::Retained,
            };
            let entry = outputs
                .entry(output.pack.checksum.clone())
                .or_insert_with(|| {
                    let mut pack = output.pack.clone();
                    pack.tier = self.tier;
                    pack.audience = audience as i32;
                    self.policy.clone_into(&mut pack.ref_policy);
                    pack.pack_groups.clear();
                    pack.group_coverages.clear();
                    self.origin.clone_into(&mut pack.derived_from);
                    (pack, output.path.clone())
                });
            if audience == PackAudience::Code {
                entry.0.audience = PackAudience::Code as i32;
            }
            if !entry.0.pack_groups.contains(&output.group) {
                entry.0.pack_groups.push(output.group.clone());
                entry.0.pack_groups.sort();
            }
        }
        Ok(outputs)
    }
}

async fn repair_metadata(
    handle: &RepoHandle,
    captured: &PublicationView,
    classification: pack_segments::Classification,
    lease: &tokio::sync::Mutex<walgit_store::coord::LeaseGuard>,
    cfg: &Config,
    log: Log<'_>,
) -> anyhow::Result<Outcome> {
    let snapshot = handle.prepare_coverage_snapshot(captured).await?;
    let policy = cfg.refs.policy_identity();
    let mut updates = Vec::new();
    for member in &classification.packs {
        if member.mixed {
            continue;
        }
        let audience = match member.audience {
            Some(walgit_config::PackGroupKind::Code) => PackAudience::Code,
            Some(walgit_config::PackGroupKind::Meta) => PackAudience::Meta,
            None => PackAudience::Retained,
        };
        updates.push(PackClassification {
            checksum: member.checksum.clone(),
            kind: member.kind as i32,
            audience: audience as i32,
            ref_policy: policy.clone(),
            pack_groups: member.groups.clone(),
            covers_seq: captured.refs.seq,
            coverage_refs_key: snapshot.key().to_string(),
            group_coverages: Vec::new(),
        });
    }
    // Metadata refresh can exceed one CAS batch. No partial batch carries a
    // proof; the final carrier update checks all same-generation members live.
    for batch in updates.chunks(128) {
        lease.lock().await.heartbeat(cfg.packs.lease_ttl).await?;
        handle.reclassify_packs(batch, &[]).await?;
    }
    let (groups, refs) = (cfg.refs.clone(), captured.refs.clone());
    let roots = tokio::task::spawn_blocking(move || {
        let refs = walgit_git::RefSnapshotData::from(Arc::unwrap_or_clone(refs));
        walgit_git::pack_groups::resolve_groups(&groups, &refs)
    });
    let roots = roots.await.map_err(task_failed)??;
    let members: BTreeMap<String, Vec<String>> = cfg
        .refs
        .packfiles
        .keys()
        .map(|group| {
            (
                group.clone(),
                updates
                    .iter()
                    .filter(|p| p.pack_groups.contains(group))
                    .map(|p| p.checksum.clone())
                    .collect(),
            )
        })
        .collect();
    // A certificate lets a client take static packs without a further check, so a
    // group that can lack blobs never gets one.
    let complete = |group: &str| {
        captured.manifest.absent_blobs.is_none()
            && classification.group_complete.get(group) == Some(&true)
            && members.get(group).is_some_and(|p| !p.is_empty())
    };
    let mut carriers: BTreeMap<String, PackClassification> = BTreeMap::new();
    for (group, root) in roots {
        if !complete(&group) || !root.dependencies.iter().all(|d| complete(d)) {
            continue;
        }
        let ids = members.get(&group).context("missing group members")?;
        let carrier = updates
            .iter()
            .find(|p| p.checksum == ids[0])
            .context("missing coverage carrier")?;
        carriers
            .entry(carrier.checksum.clone())
            .or_insert_with(|| carrier.clone())
            .group_coverages
            .push(PackGroupCoverage {
                group,
                ref_policy: policy.clone(),
                covers_seq: captured.refs.seq,
                packs: ids.clone(),
                refs_key: snapshot.key().to_string(),
            });
    }
    // Dependency sets must commit together. Bounded policy cardinality keeps
    // this one batch; exceeding it leaves metadata classified but uncertified.
    ensure!(
        carriers.len() <= 128,
        "coverage has more than 128 carriers; reduce group count"
    );
    if !carriers.is_empty() {
        lease.lock().await.heartbeat(cfg.packs.lease_ttl).await?;
        handle
            .reclassify_packs(&carriers.into_values().collect::<Vec<_>>(), &[snapshot])
            .await?;
    }
    log(format!(
        "classified {} packs and repaired provable group coverage without rewriting pack bytes",
        updates.len()
    ));
    Ok(Outcome {
        packs: updates.into_iter().map(|p| p.checksum).collect(),
        superseded: 0,
        tier: 0,
        whole_cut: false,
        resumed: false,
    })
}
