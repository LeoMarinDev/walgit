//! Delete the contents whose marks are older than `maintenance.unused_contents_delay`.
//!
//! A batch writes the packs that have such contents again without them. The marks are its
//! only state, so any host can start again after a stop. No log line has an object ID.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{Context, ensure};
use walgit_config::Config;
use walgit_git::object_links::verified_index;
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::{AbsentSet, GitError, IngestedPack, ObjectId, maintenance_input, pack_segments};
use walgit_proto::v1::{Manifest, PackRef};
use walgit_wal::{
    ContentDelete, MAX_REPLACEMENT_PACKS, MarkedSet, NeedsView, PackClassification, RepoHandle,
    WalError,
};

use crate::AppState;
use crate::needed_contents::{ContentsView, Keep, needed_contents};
use crate::ops::{Log, PackLease};
use crate::pack_lifecycle::{Made, resources};

/// A round starts again if the repository changed too much for its new packs.
const MAX_ROUNDS: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum DeleteOutcome {
    /// No mark is old enough.
    NotDue,
    LeaseHeld,
    /// The disk has no space for the new packs.
    NoSpace,
    /// The repository changed in each round. The next pass tries again.
    Changed,
    Deleted {
        objects: usize,
        packs: usize,
        superseded: usize,
    },
}

/// Whether the oldest mark of the manifest is old enough.
pub async fn due(handle: &RepoHandle, cfg: &Config, now: SystemTime) -> Result<bool, WalError> {
    let marks = handle.load_unused(&handle.manifest()).await?;
    let oldest = marks.and_then(|marks| marks.oldest());
    Ok(oldest.is_some_and(|at| is_due(&at, cfg, now)))
}

fn is_due(at: &prost_types::Timestamp, cfg: &Config, now: SystemTime) -> bool {
    let age = now.duration_since(walgit_proto::time::to_system(at));
    age.is_ok_and(|age| age >= cfg.maintenance.unused_contents_delay)
}

/// Run one batch under the lease of the compaction.
pub async fn delete_unused(
    st: &AppState,
    handle: &RepoHandle,
    log: Log<'_>,
) -> anyhow::Result<DeleteOutcome> {
    drop(handle.sync_refs().await?);
    let cfg = handle.validated_effective_config()?;
    if !due(handle, &cfg, SystemTime::now()).await? {
        return Ok(DeleteOutcome::NotDue);
    }
    ensure!(handle.packs_fit(), "this host has no space for all packs");
    let Some(lease) = PackLease::acquire(handle, &cfg, "delete unused contents").await? else {
        return Ok(DeleteOutcome::LeaseHeld);
    };
    let result = rounds(st, handle, &cfg, log, &lease).await;
    lease.release(log).await;
    result
}

async fn rounds(
    st: &AppState,
    handle: &RepoHandle,
    cfg: &Config,
    log: Log<'_>,
    lease: &PackLease,
) -> anyhow::Result<DeleteOutcome> {
    for _ in 0..MAX_ROUNDS {
        if let Some(outcome) = round(st, handle, cfg, log, lease).await? {
            return Ok(outcome);
        }
        log("the repository changed; the batch starts again".into());
    }
    Ok(DeleteOutcome::Changed)
}

/// The contents that no ref of `view` needs, from `ids`.
async fn unneeded(view: &ContentsView, ids: AbsentSet) -> Result<AbsentSet, GitError> {
    let record = view.record.as_deref();
    let ranges = record.map(|r| r.ranges.as_slice()).unwrap_or_default();
    let ranges: HashMap<_, _> = ranges.iter().map(|r| (r.name.as_str(), r)).collect();
    let refs = view.refs.iter();
    let refs = refs.map(|(name, tip)| Ok((*tip, Keep::of(ranges.get(name.as_str()).copied())?)));
    let refs = refs.collect::<Result<Vec<_>, GitError>>()?;
    let absent = record.map(|r| Arc::clone(&r.blobs)).unwrap_or_default();
    let (dir, paths) = (view.scratch.fetch_dir(), view.paths.clone());
    stoppable(None, move |stop: &StopSignal| {
        let needed = needed_contents(&dir, &refs, &paths, &absent, stop)?;
        let free = ids.as_slice().iter().filter(|id| !needed.contains(id));
        Ok(AbsentSet::from_unsorted(free.copied().collect()))
    })
    .await
}

/// One batch for one captured view. `None` if the repository changed too much.
async fn round(
    st: &AppState,
    handle: &RepoHandle,
    cfg: &Config,
    log: Log<'_>,
    lease: &PackLease,
) -> anyhow::Result<Option<DeleteOutcome>> {
    let view = ContentsView::capture(st, handle).await?;
    let marks = handle.load_unused(&view.manifest).await?;
    let marks = marks.unwrap_or_default();
    let now = SystemTime::now();
    let old = |id: &ObjectId| marks.unused_at(id).is_some_and(|at| is_due(&at, cfg, now));
    let marked = AbsentSet::from_unsorted(marks.ids().filter(old).collect());
    if marked.is_empty() {
        return Ok(Some(DeleteOutcome::NotDue));
    }
    let free = unneeded(&view, marked.clone()).await?;
    if free.len() < marked.len() {
        let needed = marked.len() - free.len();
        tracing::error!(repo = %handle.id(), needed, "marked contents are needed; their marks go");
    }

    // A pack that went away since the capture makes the view too old.
    let synced = handle.sync_full().await?;
    let pin = handle.pin_local_objects().await;
    drop(synced);
    let Some(packs) = holders(handle, &view.manifest.packs, free).await? else {
        return Ok(None);
    };
    let stored: BTreeSet<ObjectId> = packs.iter().flat_map(|p| p.ids.iter().copied()).collect();
    let gone = marked.as_slice().iter().filter(|id| !stored.contains(*id));
    let gone = AbsentSet::from_unsorted(gone.copied().collect());
    if !gone.is_empty() && !handle.drop_marks(&view.manifest, &gone).await? {
        return Ok(None);
    }
    if stored.is_empty() {
        return Ok(Some(DeleteOutcome::NotDue));
    }

    let batch = select(&packs, cfg.maintenance.unused_batch_bytes.as_u64())?;
    let (live, necessary) = necessary_space(&view.manifest.packs, &batch.inputs);
    let space = walgit_wal::free_space(&cfg.cache.dir);
    if space.is_some_and(|space| space < necessary) {
        tracing::warn!(repo = %handle.id(), necessary, space, "no space to delete unused contents");
        return Ok(Some(DeleteOutcome::NoSpace));
    }
    log(format!(
        "writing {} packs again without {} contents",
        batch.inputs.len(),
        batch.deleted.len()
    ));
    let outputs = new_packs(handle, &view, &batch, live, pin, log).await?;
    let mut sealed = Vec::new();
    for (pack, source) in outputs.packs.values() {
        lease
            .guard
            .lock()
            .await
            .heartbeat(cfg.packs.lease_ttl)
            .await?;
        sealed.push(publish(handle, source, pack, &batch.inputs).await?);
    }
    let marked = batch.deleted.as_slice().iter();
    let marked = marked.filter_map(|id| Some((*id, marks.unused_at(id)?)));
    let deleted = Arc::new(MarkedSet::new(marked));
    seal(st, handle, cfg, lease, &view, &batch, &sealed, deleted).await
}

/// The bytes of the live packs, and the free bytes that a batch with `inputs` needs.
fn necessary_space(packs: &[PackRef], inputs: &[String]) -> (u64, u64) {
    let (mut live, mut chosen) = (0u64, 0u64);
    for pack in packs {
        let bytes = pack.pack_size.saturating_add(pack.idx_size);
        live = live.saturating_add(bytes);
        if inputs.contains(&pack.checksum) {
            chosen = chosen.saturating_add(bytes);
        }
    }
    // The scratch has a copy of each live pack. The new packs are there and in the cache.
    (live, live.saturating_add(chosen.saturating_mul(2)))
}

/// Seals the new packs. After a change of the repository, the same packs stay correct if
/// no ref needs a deleted content and no other live pack has one.
#[allow(clippy::too_many_arguments)]
async fn seal(
    st: &AppState,
    handle: &RepoHandle,
    cfg: &Config,
    lease: &PackLease,
    view: &ContentsView,
    batch: &Batch,
    sealed: &[PackRef],
    deleted: Arc<MarkedSet>,
) -> anyhow::Result<Option<DeleteOutcome>> {
    let mut newer: Option<ContentsView> = None;
    for _ in 0..MAX_ROUNDS {
        let tested = newer.as_ref().unwrap_or(view);
        let mut absent = batch.deleted.as_slice().to_vec();
        if let Some(record) = &tested.record {
            absent.extend_from_slice(record.blobs.as_slice());
        }
        let absent = AbsentSet::from_unsorted(absent);
        let expire = handle.packs_to_expire(&tested.manifest, &absent).await?;
        let refs = &tested.publication.refs;
        let end = SystemTime::now() + cfg.maintenance.deleted_contents_retention;
        let delete = ContentDelete {
            deleted: Arc::clone(&deleted),
            tested: Arc::new(NeedsView::of(handle, &tested.manifest, refs).await?),
            expire,
            delete_after: walgit_proto::time::from_system(end),
        };
        let captured = &view.publication;
        let result = handle.seal_pack_replacement(
            captured,
            &batch.inputs,
            sealed,
            &[],
            &lease.guard,
            Some(&delete),
        );
        match result.await {
            Ok(_) => {
                return Ok(Some(DeleteOutcome::Deleted {
                    objects: deleted.len(),
                    packs: sealed.len(),
                    superseded: batch.inputs.len(),
                }));
            }
            Err(WalError::StateChanged) => {}
            Err(e) => return Err(e.into()),
        }
        let next = ContentsView::capture(st, handle).await?;
        if !still_correct(handle, view, &next, batch, sealed, &deleted).await? {
            return Ok(None);
        }
        newer = Some(next);
    }
    Ok(None)
}

async fn still_correct(
    handle: &RepoHandle,
    old: &ContentsView,
    new: &ContentsView,
    batch: &Batch,
    sealed: &[PackRef],
    deleted: &MarkedSet,
) -> anyhow::Result<bool> {
    let paths = |view: &ContentsView| view.record.as_ref().map(|r| r.paths.clone());
    let marks = handle.load_unused(&new.manifest).await?.unwrap_or_default();
    let marked = |id: ObjectId| marks.unused_at(&id) == deleted.unused_at(&id);
    if paths(old).unwrap_or_default() != paths(new).unwrap_or_default()
        || old.config != new.config
        || !deleted.ids().all(marked)
        || !batch.inputs.iter().all(|id| new.manifest.has_live_pack(id))
    {
        return Ok(false);
    }
    let known = |p: &&PackRef| {
        !batch.inputs.contains(&p.checksum) && !sealed.iter().any(|s| s.checksum == p.checksum)
    };
    let others: Vec<_> = new.manifest.packs.iter().filter(known).cloned().collect();
    let others = holders(handle, &others, batch.deleted.clone()).await?;
    if others.is_none_or(|packs| packs.iter().any(|p| !p.ids.is_empty())) {
        return Ok(false);
    }
    let free = unneeded(new, batch.deleted.clone()).await?;
    Ok(free.len() == batch.deleted.len())
}

/// A live pack and its contents that can go.
struct Holder {
    checksum: String,
    bytes: u64,
    ids: Vec<ObjectId>,
    /// The pack also has an object that stays.
    keeps: bool,
}

/// `None` if a pack is not on this disk any more.
async fn holders(
    handle: &RepoHandle,
    packs: &[PackRef],
    ids: AbsentSet,
) -> Result<Option<Vec<Holder>>, GitError> {
    let (repo, packs) = (handle.local().clone(), packs.to_vec());
    stoppable(None, move |_: &StopSignal| {
        let mut found = Vec::with_capacity(packs.len());
        for pack in packs {
            let checksum = ObjectId::from_hex(pack.checksum.as_bytes())
                .map_err(|e| GitError::Protocol(format!("pack checksum: {e}")))?;
            let path = repo.pack_path(&checksum).with_extension("idx");
            if !path.try_exists()? {
                return Ok(None);
            }
            let index = verified_index(&path, &pack, repo.object_format().kind())?;
            let all = index.iter().map(|entry| entry.oid);
            let ids: Vec<_> = all.filter(|id| ids.contains(id)).collect();
            found.push(Holder {
                keeps: ids.len() < index.num_objects() as usize,
                bytes: pack.pack_size.saturating_add(pack.idx_size),
                checksum: pack.checksum,
                ids,
            });
        }
        Ok(Some(found))
    })
    .await
}

struct Batch {
    inputs: Vec<String>,
    /// The contents of which each live pack is an input.
    deleted: AbsentSet,
}

/// The packs of the first content, then those of more contents up to `limit` bytes.
fn select(packs: &[Holder], limit: u64) -> anyhow::Result<Batch> {
    let mut by_id: BTreeMap<ObjectId, Vec<usize>> = BTreeMap::new();
    for (n, pack) in packs.iter().enumerate() {
        for id in &pack.ids {
            by_id.entry(*id).or_default().push(n);
        }
    }
    let mut inputs = BTreeSet::new();
    let mut bytes = 0u64;
    let mut deleted = Vec::new();
    let mut too_many = 0usize;
    for (id, holders) in by_id {
        if holders.len() >= MAX_REPLACEMENT_PACKS {
            too_many += 1;
            continue;
        }
        let new = holders.iter().filter(|n| !inputs.contains(*n));
        let new: Vec<usize> = new.copied().collect();
        let more: u64 = new.iter().map(|n| packs[*n].bytes).sum();
        // One place stays free for a pack that has a kept object.
        let fits =
            bytes.saturating_add(more) <= limit && inputs.len() + new.len() < MAX_REPLACEMENT_PACKS;
        if new.is_empty() || inputs.is_empty() || fits {
            bytes = bytes.saturating_add(more);
            inputs.extend(new);
            deleted.push(id);
        }
    }
    if too_many > 0 {
        tracing::warn!(
            contents = too_many,
            "unused contents are in too many packs for one batch; compaction must merge the packs"
        );
    }
    ensure!(
        !deleted.is_empty(),
        "each unused content is in too many packs for one batch"
    );
    // A seal needs an output. Each content of another pack stays.
    if !inputs.iter().any(|n| packs[*n].keeps) {
        let others = (0..packs.len()).filter(|n| !inputs.contains(n) && packs[*n].keeps);
        let smallest = others.min_by_key(|n| packs[*n].bytes);
        inputs.insert(smallest.context("the repository has no object that stays")?);
    }
    Ok(Batch {
        inputs: inputs.iter().map(|n| packs[*n].checksum.clone()).collect(),
        deleted: AbsentSet::from_unsorted(deleted),
    })
}

/// The new packs. Their files go away with this value.
struct NewPacks {
    packs: BTreeMap<String, (PackRef, PathBuf)>,
    _input: pack_segments::SegmentedInput,
    _other: Vec<walgit_git::staged_pack::HeldPack>,
}

async fn new_packs<P: Send + 'static>(
    handle: &RepoHandle,
    view: &ContentsView,
    batch: &Batch,
    live_bytes: u64,
    pin: P,
    log: Log<'_>,
) -> anyhow::Result<NewPacks> {
    let cfg = &view.publication.config;
    let manifest = &view.manifest;
    // A normal attempt directory: the sweep removes it after a stop.
    let root = cfg.cache.dir.join("_pack-lifecycle").join("attempts");
    let source = handle.local().path().to_path_buf();
    let refs = Arc::clone(&view.publication.refs);
    let input = maintenance_input::prepare(source, root, manifest.packs.clone(), refs, pin);
    let mut input = input.await?;
    // The trees that stay also name the deleted contents.
    let mut absent = batch.deleted.as_slice().to_vec();
    if let Some(record) = &view.record {
        absent.extend_from_slice(record.blobs.as_slice());
    }
    input.absent = Arc::new(AbsentSet::from_unsorted(absent));
    input.deleted = Arc::new(batch.deleted.clone());
    let limits = resources(cfg, live_bytes)?;
    let inputs = batch.inputs.clone();
    let mut plan = pack_segments::plan(input, inputs, cfg.refs.clone(), limits).await?;
    for family in 0..plan.families.len() {
        if !plan.families[family].completed {
            plan = pack_segments::step(plan, family, cfg.packs.clone()).await?;
        }
    }
    // It proves that the new packs have each object of the inputs except the deleted ones.
    let finished = pack_segments::finish(plan).await?;
    let selected = manifest.packs.iter();
    let selected = selected.filter(|p| batch.inputs.contains(&p.checksum));
    let made = Made {
        tier: selected.map(|p| p.tier).max().unwrap_or_default(),
        policy: &cfg.refs.policy_identity(),
        origin: batch.inputs.first().map_or("", String::as_str),
    };
    let made = made.descriptors(&finished.outputs, log)?;
    let mut new = NewPacks {
        packs: BTreeMap::new(),
        _input: finished,
        _other: Vec::new(),
    };
    let current = handle.manifest();
    for (checksum, (pack, path)) in made {
        if current.is_deleted_pack(&checksum) {
            let (held, pack) =
                with_other_checksum(handle, &cfg.cache.dir, &current, pack, path).await?;
            let path = held.pack.pack_path.clone();
            new.packs.insert(pack.checksum.clone(), (pack, path));
            new._other.push(held);
        } else {
            new.packs.insert(checksum, (pack, path));
        }
    }
    Ok(new)
}

/// The checksum of a deleted pack must never become live again.
async fn with_other_checksum(
    handle: &RepoHandle,
    cache: &std::path::Path,
    manifest: &Manifest,
    mut pack: PackRef,
    path: PathBuf,
) -> anyhow::Result<(walgit_git::staged_pack::HeldPack, PackRef)> {
    let parent = walgit_git::staged_pack::stage_dir(cache);
    let old = IngestedPack {
        checksum: ObjectId::from_hex(pack.checksum.as_bytes())?,
        idx_path: path.with_extension("idx"),
        pack_path: path,
        pack_size: pack.pack_size,
        idx_size: pack.idx_size,
        object_count: pack.object_count,
    };
    let held = walgit_git::staged_pack::HeldPack::new(handle.local(), &parent, old).await?;
    let refused = |checksum: &str| manifest.is_deleted_pack(checksum);
    let other = held.with_other_checksum(handle.local(), &parent, refused);
    let other = other.await?.context("each checksum of a pack is deleted")?;
    pack.checksum = other.pack.checksum.to_string();
    pack.pack_size = other.pack.pack_size;
    pack.idx_size = other.pack.idx_size;
    pack.has_bitmap = false;
    pack.has_commit_graph = false;
    Ok((other, pack))
}

/// Makes a new pack live beside its inputs. Returns its descriptor for the seal, which
/// compares the side files with the live entry.
async fn publish(
    handle: &RepoHandle,
    source: &std::path::Path,
    pack: &PackRef,
    inputs: &[String],
) -> anyhow::Result<PackRef> {
    let mut sealed = pack.clone();
    let manifest = handle.manifest();
    if let Some(live) = manifest.packs.iter().find(|p| p.checksum == pack.checksum) {
        sealed.has_rev = live.has_rev;
        sealed.has_bitmap = live.has_bitmap;
        sealed.has_commit_graph = live.has_commit_graph;
    } else {
        let class = PackClassification::from_pack(pack);
        handle
            .publish_prepared_pack(source, pack, class, inputs)
            .await?;
    }
    Ok(sealed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(name: &str, bytes: u64, ids: &[u8], keeps: bool) -> Holder {
        Holder {
            checksum: name.into(),
            bytes,
            ids: ids.iter().map(|n| id(*n)).collect(),
            keeps,
        }
    }

    fn id(n: u8) -> ObjectId {
        ObjectId::from_bytes_or_panic(&[n; 20])
    }

    #[test]
    fn a_batch_deletes_only_contents_of_which_it_has_each_pack() {
        let packs = [
            pack("a", 10, &[1, 2], true),
            pack("b", 10, &[1], true),
            pack("c", 50, &[2, 3], true),
        ];
        // The first content can be larger than the limit.
        let batch = select(&packs, 5).unwrap();
        assert_eq!(batch.inputs, ["a", "b"]);
        assert_eq!(batch.deleted.as_slice(), [id(1)]);
        let batch = select(&packs, 70).unwrap();
        assert_eq!(batch.inputs, ["a", "b", "c"]);
        assert_eq!(batch.deleted.len(), 3);
    }

    /// The seal refuses more packs, so such a content must not stop the others.
    #[test]
    fn a_content_in_too_many_packs_does_not_stop_the_batch() {
        let mut packs: Vec<_> = (0..MAX_REPLACEMENT_PACKS)
            .map(|n| pack(&format!("p{n}"), 1, &[1], true))
            .collect();
        assert!(select(&packs, 100).is_err());
        packs.push(pack("other", 1, &[2], true));
        let batch = select(&packs, 100).unwrap();
        assert_eq!(batch.inputs, ["other"]);
        assert_eq!(batch.deleted.as_slice(), [id(2)]);
        // One pack less is possible.
        let batch = select(&packs[1..], u64::MAX).unwrap();
        assert!(batch.deleted.contains(&id(1)) && batch.inputs.len() <= MAX_REPLACEMENT_PACKS);
    }

    #[test]
    fn a_batch_needs_space_for_all_live_packs_and_two_copies_of_its_inputs() {
        let pack = |name: &str, pack_size, idx_size| PackRef {
            checksum: name.into(),
            pack_size,
            idx_size,
            ..Default::default()
        };
        let mut packs = vec![pack("a", 1000, 24), pack("b", 300, 12), pack("c", 50, 6)];
        let inputs = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(necessary_space(&packs, &inputs(&["b"])), (1392, 2016));
        assert_eq!(necessary_space(&packs, &inputs(&["a", "c"])), (1392, 3552));
        // A wrong size gives too much space, not an overflow.
        packs.push(pack("d", u64::MAX, 1));
        assert_eq!(
            necessary_space(&packs, &inputs(&["d"])),
            (u64::MAX, u64::MAX)
        );
    }

    #[test]
    fn a_batch_has_an_object_that_stays() {
        let packs = [
            pack("a", 10, &[1], false),
            pack("b", 30, &[], true),
            pack("c", 20, &[], true),
        ];
        assert_eq!(select(&packs, 100).unwrap().inputs, ["a", "c"]);
        assert!(select(&packs[..1], 100).is_err());
    }
}
