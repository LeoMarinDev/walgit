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

/// Select one unit, with separate fold families for each group and audience. A fold
/// writes history and blob packs, so a family has all kinds: a later fold must find them.
/// Frozen packs never enter a fold, and an idle repository is not recut by age.
pub fn plan(manifest: &Manifest, cfg: &Config, now: SystemTime) -> Option<Work> {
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
use anyhow::{Context, bail, ensure};
use prost::Message;
use std::path::{Path, PathBuf};
use walgit_git::{AbsentSet, maintenance_input, pack_segments};
use walgit_proto::v1::{PackAudience, PackGroupCoverage};
use walgit_wal::{PackClassification, PublicationView, RepoHandle};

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
        bail!("pack lifecycle aborted by test hook after {phase:?}");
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

async fn save_journal(path: &Path, journal: &Journal) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(path.parent().context("journal parent")?).await?;
    let tmp = path.with_extension("json.tmp");
    tokio::fs::write(&tmp, serde_json::to_vec(journal)?).await?;
    tokio::fs::rename(tmp, path).await?;
    Ok(())
}
fn compatible(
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
        manifest.repo == current.manifest.repo,
        "scratch repository changed"
    );
    let refs = walgit_proto::v1::RefSnapshot::decode(journal.refs.as_slice())?;
    walgit_proto::snapshot::validate(&refs)?;
    ensure!(
        refs.refs == current.refs.refs
            && refs.head_target == current.refs.head_target
            && refs.object_format == current.refs.object_format
            && refs.seq <= current.refs.seq,
        "scratch refs changed"
    );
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

/// One isolated, conserving unit. The lease heartbeat is managed by the caller;
/// every publication also renews synchronously so a lost lease aborts the seal.
pub async fn run(
    handle: &RepoHandle,
    cfg: &Config,
    force: bool,
    forced_full: bool,
    log: Log<'_>,
    lease: &tokio::sync::Mutex<walgit_store::coord::LeaseGuard>,
) -> anyhow::Result<Option<Outcome>> {
    drop(handle.sync_refs().await?);
    let initial = handle.publication_view().await?;
    let mut work = if forced_full {
        Some(Work::Resegment)
    } else {
        plan(&initial.manifest, &initial.config, SystemTime::now())
    };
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
    let cpu = std::thread::available_parallelism().map_or(1, usize::from);
    let memory = if budget == 0 {
        cfg.packs.segment_delta_window_memory.as_u64()
    } else {
        budget.saturating_sub(bytes.saturating_mul(3)).max(1)
    };
    let delta = cfg.packs.delta_budget(cpu, memory)?;
    let resources = pack_segments::Resources {
        sort_memory_bytes: sort_memory(memory),
        delta_memory_bytes: delta
            .window_memory_per_thread
            .saturating_mul(delta.threads as u64),
        threads: delta.threads,
    };
    let tuning = format!(
        "{}\n{}:{}:{}",
        toml::to_string(&cfg.packs)?,
        resources.sort_memory_bytes,
        resources.delta_memory_bytes,
        resources.threads
    );
    let path = journal_path(handle, cfg);
    let root = cfg.cache.dir.join("_pack-lifecycle").join("attempts");
    tokio::fs::create_dir_all(&root).await?;
    let old = tokio::fs::read(&path)
        .await
        .ok()
        .and_then(|b| serde_json::from_slice::<Journal>(&b).ok());
    let whole_cut = matches!(work, Work::FirstFreeze | Work::Resegment);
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
            let captured = compatible(&journal, &current, &tuning)?;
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
        let journal = Journal {
            root: scratch,
            manifest: current.manifest.encode_to_vec(),
            refs: current.refs.encode_to_vec(),
            policy: cfg.refs.policy_identity(),
            tuning,
            selected,
            tier,
            global: whole_cut,
            metadata: matches!(work, Work::Classify(_) | Work::RepairCoverage),
            receipts: Vec::new(),
        };
        save_journal(&path, &journal).await?;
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
        save_journal(&path, &journal).await?;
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
        save_journal(&path, &journal).await?;
        abort_after(handle, Phase::Step)?;
    }
    let finished = pack_segments::finish(physical).await?;
    let mut outputs: BTreeMap<String, (PackRef, PathBuf)> = BTreeMap::new();
    for output in &finished.outputs {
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
                pack.tier = journal.tier;
                pack.audience = audience as i32;
                pack.ref_policy.clone_from(&journal.policy);
                pack.pack_groups.clear();
                pack.group_coverages.clear();
                pack.derived_from = if journal.global {
                    String::new()
                } else {
                    journal.selected.first().cloned().unwrap_or_default()
                };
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
            handle.publish_prepared_pack(source, pack, class).await?;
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
        .seal_pack_replacement(&captured, &journal.selected, &classes, &[], lease)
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
    let roots = walgit_git::pack_groups::resolve_groups(
        &cfg.refs,
        &walgit_git::RefSnapshotData::from(captured.refs.clone()),
    )?;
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
