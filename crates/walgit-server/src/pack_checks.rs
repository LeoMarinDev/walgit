//! Compares the live packs in the object store with their checksums (`pack-checks.pb`).

use std::ops::Range;
use std::sync::Weak;

use bytes::Bytes;
use futures::StreamExt;
use gix_hash::ObjectId;
use prost::Message;
use tokio::sync::mpsc;
use tracing::warn;
use walgit_proto::keys;
use walgit_proto::v1::{FullAudit, Manifest, PackCheck, PackChecks, PackRef, ReadFailure};
use walgit_store::{
    GetOptions, GetResult, ObjectStore, ObjectStoreExt, Prefixed, PutMode, StoreError, Version,
};
use walgit_wal::{FailedRead, RepoHandle};

use crate::AppState;
use crate::ops::Log;

/// Small in the unit tests, so that a short file has more than one range.
const RANGE: u64 = if cfg!(test) { 64 } else { 16 << 20 };
const PARALLEL: usize = 4;
/// A maintenance unit starts no further pack after this many bytes.
const UNIT_BYTES: u64 = 8 << 30;
/// A stop loses at most the reads of this many bytes and of one pack.
const SAVE_BYTES: u64 = 1 << 30;
const CAS_ATTEMPTS: u32 = 8;

enum Failure {
    /// The bytes in the store are wrong.
    Damage(String),
    /// The store did not give the bytes.
    Store(ReadFailure),
}

impl From<ReadFailure> for Failure {
    fn from(failure: ReadFailure) -> Self {
        Failure::Store(failure)
    }
}

fn failed(key: &str, offset: u64, error: &impl ToString) -> ReadFailure {
    ReadFailure {
        key: key.to_owned(),
        offset,
        error: error.to_string(),
    }
}

/// Reads one range. An answer with fewer bytes is an error.
async fn read_range(store: &Prefixed, key: &str, range: Range<u64>) -> Result<Bytes, ReadFailure> {
    let (start, size) = (range.start, range.end - range.start);
    let opts = GetOptions {
        range: Some(range),
        ..Default::default()
    };
    let read = async {
        match store.get(key, opts).await? {
            GetResult::Object { body, .. } => {
                walgit_store::util::collect(body, usize::try_from(size).unwrap_or(0)).await
            }
            GetResult::NotModified { .. } => {
                Err(StoreError::other(anyhow::anyhow!("unexpected status 304")))
            }
        }
    };
    let bytes = read.await.map_err(|e| failed(key, start, &e))?;
    if bytes.len() as u64 != size {
        let error = format!("{} bytes in place of {size}", bytes.len());
        return Err(failed(key, start, &error));
    }
    Ok(bytes)
}

/// Compares a file with the checksum at its end. Returns its last two IDs.
async fn check_file(
    store: &Prefixed,
    key: &str,
    kind: gix_hash::Kind,
    expected: u64,
) -> Result<[ObjectId; 2], Failure> {
    let id = kind.len_in_bytes() as u64;
    let meta = store.head(key).await.map_err(|e| failed(key, 0, &e))?;
    let size = meta
        .ok_or_else(|| Failure::Damage(format!("{key} is absent")))?
        .size;
    // A `PackRef` with the size 0 has no known size.
    if size < 2 * id || (expected > 0 && size != expected) {
        let text = format!("{key} has {size} bytes in place of {expected}");
        return Err(Failure::Damage(text));
    }
    let end = size - id;
    let starts = (0..end).step_by(RANGE as usize);
    let reads = starts.map(|start| read_range(store, key, start..(start + RANGE).min(end)));
    // In sequence, because the checksum needs the bytes in sequence.
    let mut ranges = futures::stream::iter(reads).buffered(PARALLEL);
    let mut hasher = gix_hash::hasher(kind);
    while let Some(bytes) = ranges.next().await {
        let bytes = bytes?;
        let work = tokio::task::spawn_blocking(move || {
            hasher.update(&bytes);
            hasher
        });
        hasher = work.await.map_err(|e| failed(key, 0, &e))?;
    }
    let actual = hasher
        .try_finalize()
        .map_err(|e| Failure::Damage(format!("{key}: {e}")))?;
    let tail = read_range(store, key, size - 2 * id..size).await?;
    let (before, own) = tail.split_at(kind.len_in_bytes());
    let [before, own] = [before, own].map(ObjectId::from_bytes_or_panic);
    if own != actual {
        let text = format!("{key} has the checksum {actual}, but it ends with {own}");
        return Err(Failure::Damage(text));
    }
    Ok([before, own])
}

/// Returns the checksum of the pack. An import can use a different name for it.
async fn check_pack(
    store: &Prefixed,
    pack: &PackRef,
    kind: gix_hash::Kind,
) -> Result<ObjectId, Failure> {
    let idx = keys::idx_key(&pack.checksum);
    let [named, _] = check_file(store, &idx, kind, pack.idx_size).await?;
    let key = keys::pack_key(&pack.checksum);
    let [_, actual] = check_file(store, &key, kind, pack.pack_size).await?;
    if named != actual {
        let text = format!("{idx} is the index of the pack {named}, but {key} is {actual}");
        return Err(Failure::Damage(text));
    }
    Ok(actual)
}

/// What a second read shows after a failed one.
#[derive(Debug, PartialEq)]
enum Seen {
    /// The first error was a short fault.
    Good,
    Absent,
    Unreadable(ReadFailure),
    /// The store also cannot give a different object.
    Outage(String),
}

/// Reads at most one range again, from the first byte that the store did not give.
async fn confirm(store: &Prefixed, key: &str, offset: u64) -> Seen {
    // An error of this read must not start the next event.
    let store = store.unwatched();
    let again = async {
        let meta = store.head(key).await.map_err(|e| failed(key, offset, &e))?;
        let Some(meta) = meta else {
            return Ok(false);
        };
        let start = offset.min(meta.size.saturating_sub(1));
        let end = (start + RANGE).min(meta.size);
        if start < end {
            read_range(&store, key, start..end).await?;
        }
        Ok::<bool, ReadFailure>(true)
    };
    let failure = match again.await {
        Ok(true) => return Seen::Good,
        Ok(false) => return Seen::Absent,
        Err(failure) => failure,
    };
    match store.get_bytes(keys::MANIFEST).await {
        Ok(_) => Seen::Unreadable(failure),
        Err(e) => Seen::Outage(e.to_string()),
    }
}

/// The result of the check of one live pack.
#[derive(Debug, PartialEq)]
enum Checked {
    Clean(ObjectId),
    Damaged(String),
    /// `true`: the stored finding is still correct, so no write is necessary.
    Unreadable(ReadFailure, bool),
    /// A short fault. The pack stays due.
    Unknown(String),
    Outage(String),
}

impl Checked {
    /// The bytes that count for the limit of a unit. A known failure costs one range.
    fn cost(&self, pack: &PackRef) -> u64 {
        match self {
            Checked::Unreadable(_, true) => 0,
            _ => pack.pack_size + pack.idx_size,
        }
    }
}

/// `known` is the stored read failure of the pack. The check reads this place first.
async fn check_live_pack(
    store: &Prefixed,
    pack: &PackRef,
    kind: gix_hash::Kind,
    known: Option<&ReadFailure>,
) -> Checked {
    let store = &store.unwatched();
    if let Some(known) = known {
        match confirm(store, &known.key, known.offset).await {
            Seen::Good | Seen::Absent => {}
            Seen::Unreadable(_) => return Checked::Unreadable(known.clone(), true),
            Seen::Outage(error) => return Checked::Outage(error),
        }
    }
    let failure = match check_pack(store, pack, kind).await {
        Ok(actual) => return Checked::Clean(actual),
        Err(Failure::Damage(text)) => return Checked::Damaged(text),
        Err(Failure::Store(failure)) => failure,
    };
    match confirm(store, &failure.key, failure.offset).await {
        Seen::Good => Checked::Unknown(failure.error),
        Seen::Absent => Checked::Damaged(format!("{} is absent", failure.key)),
        Seen::Unreadable(failure) => Checked::Unreadable(failure, false),
        Seen::Outage(error) => Checked::Outage(error),
    }
}

/// The stored results, and their version for the CAS. No object: no results.
pub async fn read(handle: &RepoHandle) -> Result<(PackChecks, Option<Version>), String> {
    let found = handle.store().get_bytes(keys::PACK_CHECKS).await;
    let Some((meta, bytes)) = found.map_err(|e| format!("reading pack-checks.pb: {e}"))? else {
        return Ok((PackChecks::default(), None));
    };
    // A new check makes the records again, so a damaged object stops nothing.
    let checks = PackChecks::decode(bytes.as_ref()).unwrap_or_else(|error| {
        warn!(repo = %handle.id(), %error, "pack-checks.pb is damaged, so each live pack is due");
        PackChecks::default()
    });
    Ok((checks, Some(meta.version)))
}

fn record<'a>(checks: &'a PackChecks, pack: &str) -> Option<&'a PackCheck> {
    checks.packs.iter().find(|c| c.checksum == pack)
}

fn has_finding(check: &PackCheck) -> bool {
    !check.damage.is_empty() || check.unreadable.is_some()
}

/// The live packs that no check could read to the end.
pub fn due<'a>(manifest: &'a Manifest, checks: &PackChecks) -> Vec<&'a PackRef> {
    let open = |p: &&PackRef| {
        let record = record(checks, &p.checksum);
        record.is_none_or(|c| c.unreadable.is_some())
    };
    manifest.packs.iter().filter(open).collect()
}

/// The live packs with wrong bytes. A pack that left the manifest has no finding.
pub fn damaged<'a>(manifest: &Manifest, checks: &'a PackChecks) -> Vec<&'a PackCheck> {
    let live = manifest
        .packs
        .iter()
        .filter_map(|p| record(checks, &p.checksum));
    live.filter(|c| !c.damage.is_empty()).collect()
}

/// The live packs that the store does not give.
pub fn unreadable<'a>(
    manifest: &Manifest,
    checks: &'a PackChecks,
) -> Vec<(&'a PackCheck, &'a ReadFailure)> {
    let live = manifest
        .packs
        .iter()
        .filter_map(|p| record(checks, &p.checksum));
    live.filter_map(|c| Some((c, c.unreadable.as_ref()?)))
        .collect()
}

pub fn set_gauges(handle: &RepoHandle, manifest: &Manifest, checks: &PackChecks) {
    let (damaged, unreadable) = (damaged(manifest, checks), unreadable(manifest, checks));
    metrics::gauge!("walgit_repo_damaged_packs", "repo" => handle.id().to_string())
        .set(damaged.len() as f64);
    metrics::gauge!("walgit_repo_unreadable_packs", "repo" => handle.id().to_string())
        .set(unreadable.len() as f64);
}

/// Applies `change` to the stored results with CAS, and keeps only records of live packs.
/// If `change` returns `false`, there is nothing to write.
async fn update(
    handle: &RepoHandle,
    change: impl Fn(&mut PackChecks) -> bool,
) -> Result<(), String> {
    for _ in 0..CAS_ATTEMPTS {
        let (mut checks, version) = read(handle).await?;
        if !change(&mut checks) {
            return Ok(());
        }
        // A pack can leave the manifest while the check reads it.
        drop(handle.sync_refs().await.map_err(|e| e.to_string())?);
        let manifest = handle.manifest();
        checks
            .packs
            .retain(|c| manifest.packs.iter().any(|p| p.checksum == c.checksum));
        let mode = version.map_or(PutMode::Create, PutMode::Update);
        let body = checks.encode_to_vec();
        match handle
            .store()
            .put_bytes(keys::PACK_CHECKS, body, mode)
            .await
        {
            Ok(_) => return Ok(()),
            Err(StoreError::PreconditionFailed { .. } | StoreError::Conflict { .. }) => {}
            Err(e) => return Err(format!("writing pack-checks.pb: {e}")),
        }
    }
    Err("pack-checks.pb changed during each attempt to write it".into())
}

async fn save(handle: &RepoHandle, new: &[PackCheck]) -> Result<(), String> {
    if new.is_empty() {
        return Ok(());
    }
    let add = |checks: &mut PackChecks| {
        for check in new {
            let mut check = check.clone();
            // An error of the store does not show that the damage is gone.
            if check.unreadable.is_some()
                && let Some(old) = record(checks, &check.checksum)
            {
                check.damage.clone_from(&old.damage);
            }
            checks.packs.retain(|c| c.checksum != check.checksum);
            checks.packs.push(check);
        }
        true
    };
    update(handle, add).await
}

/// Stores the result of an audit without `connectivity=1`. After a problem, each clean
/// pack is due again: the check then shows if the store or only this host has the damage.
pub async fn save_full_audit(handle: &RepoHandle, audit: &FullAudit) -> Result<(), String> {
    let add = |checks: &mut PackChecks| {
        if audit.problems > 0 {
            checks.packs.retain(has_finding);
        }
        checks.full_audit = Some(audit.clone());
        true
    };
    update(handle, add).await
}

/// The packs to read, with their known read failures. New packs go first, and a large
/// pack that nobody can read must not stop the small ones.
fn queue<'a>(
    manifest: &'a Manifest,
    checks: &'a PackChecks,
    only_due: bool,
) -> Vec<(&'a PackRef, Option<&'a ReadFailure>)> {
    let packs = if only_due {
        due(manifest, checks)
    } else {
        manifest.packs.iter().collect()
    };
    let known = |p: &PackRef| record(checks, &p.checksum)?.unreadable.as_ref();
    let mut packs: Vec<_> = packs.into_iter().map(|p| (p, known(p))).collect();
    packs.sort_by_key(|(p, known)| (known.is_some(), p.pack_size));
    packs
}

/// Reads each live pack in the store, or with `only_due` only the due packs.
pub async fn run(
    host: &str,
    handle: &RepoHandle,
    only_due: bool,
    log: Log<'_>,
) -> Result<(String, serde_json::Value), String> {
    drop(handle.sync_refs().await.map_err(|e| e.to_string())?);
    let manifest = handle.manifest();
    let (before, _) = read(handle).await?;
    let kind = handle.local().object_format().kind();
    let (mut new, mut wrong, mut outage) = (Vec::new(), Vec::new(), None);
    let (mut bytes, mut unsaved, mut clean, mut unread) = (0, 0, 0, 0);
    for (pack, known) in queue(&manifest, &before, only_due) {
        if walgit_wal::tasks::draining() || (only_due && bytes >= UNIT_BYTES) {
            break;
        }
        let name = &pack.checksum;
        let result = check_live_pack(handle.store(), pack, kind, known).await;
        bytes += result.cost(pack);
        unsaved += result.cost(pack);
        let mut check = PackCheck {
            checksum: name.clone(),
            at: Some(walgit_proto::time::now()),
            host: host.to_owned(),
            ..Default::default()
        };
        match result {
            Checked::Clean(actual) => {
                if actual.to_string() != *name {
                    log(format!(
                        "pack {name} is clean, but its checksum is {actual}"
                    ));
                }
                clean += 1;
            }
            Checked::Damaged(text) => {
                log(format!("pack {name} is damaged: {text}"));
                wrong.push(name.clone());
                check.damage = text;
            }
            Checked::Unreadable(failure, stored) => {
                let ReadFailure { key, offset, error } = &failure;
                log(format!(
                    "the store cannot read {key} from byte {offset}: {error}"
                ));
                unread += 1;
                if stored {
                    continue;
                }
                check.unreadable = Some(failure);
            }
            Checked::Unknown(error) => {
                log(format!(
                    "pack {name} stays due after a short fault: {error}"
                ));
                unread += 1;
                continue;
            }
            Checked::Outage(error) => {
                outage = Some(error);
                break;
            }
        }
        new.push(check);
        if unsaved >= SAVE_BYTES {
            save(handle, &new).await?;
            new.clear();
            unsaved = 0;
        }
    }
    save(handle, &new).await?;
    if let Some(error) = outage {
        return Err(format!("the store does not answer: {error}"));
    }
    // Without the packs that left the manifest during the check.
    let (checks, _) = read(handle).await?;
    let manifest = handle.manifest();
    let live = damaged(&manifest, &checks);
    let found = live.iter().filter(|c| wrong.contains(&c.checksum)).count();
    let left = due(&manifest, &checks).len();
    let summary =
        format!("{clean} pack(s) clean, {found} damaged, {unread} not readable, {left} still due");
    if found > 0 || unread > 0 {
        return Err(summary);
    }
    Ok((
        summary,
        serde_json::json!({"clean": clean, "due": left, "bytes": bytes}),
    ))
}

/// Handles the failed reads of this host in sequence and outside of the requests.
pub async fn watch_reads(state: Weak<AppState>, mut reads: mpsc::Receiver<FailedRead>) {
    while let Some(read) = reads.recv().await {
        let Some(state) = state.upgrade() else {
            return;
        };
        if walgit_wal::tasks::draining() {
            return;
        }
        if let Err(error) = check_read(&state, &read).await {
            warn!(repo = %read.repo, key = %read.key, %error, "a failed read gives no finding");
            // In an outage each waiting read has the same error. A later read comes again.
            while reads.try_recv().is_ok() {}
        }
    }
}

/// Stores a finding if the store gives other objects, but not this one.
async fn check_read(state: &AppState, failed_read: &FailedRead) -> Result<(), String> {
    let FailedRead {
        repo,
        pack,
        key,
        offset,
    } = failed_read;
    let handle = state.registry.open(repo).await.map_err(|e| e.to_string())?;
    // Without this, a finding could go into the folder of a deleted repository.
    drop(handle.sync_refs().await.map_err(|e| e.to_string())?);
    if !handle.manifest().packs.iter().any(|p| p.checksum == *pack) {
        return Ok(());
    }
    let known = |checks: &PackChecks| record(checks, pack).is_some_and(has_finding);
    if known(&read(&handle).await?.0) {
        return Ok(());
    }
    let failure = match confirm(handle.store(), key, *offset).await {
        Seen::Good => return Ok(()),
        Seen::Absent => failed(key, 0, &"is absent"),
        Seen::Unreadable(failure) => failure,
        Seen::Outage(error) => return Err(error),
    };
    let check = PackCheck {
        checksum: pack.clone(),
        at: Some(walgit_proto::time::now()),
        host: crate::maintain::host_name(state),
        unreadable: Some(failure),
        ..Default::default()
    };
    let add = |checks: &mut PackChecks| {
        // A different host can be faster.
        if known(checks) {
            return false;
        }
        checks.packs.retain(|c| c.checksum != *pack);
        checks.packs.push(check.clone());
        true
    };
    update(&handle, add).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use walgit_store::fault::{FaultPlan, FaultStore};
    use walgit_store::memory::MemoryStore;

    use super::*;

    fn sealed(mut body: Vec<u8>) -> Vec<u8> {
        let mut hasher = gix_hash::hasher(gix_hash::Kind::Sha1);
        hasher.update(&body);
        body.extend_from_slice(hasher.try_finalize().unwrap().as_slice());
        body
    }

    /// An index with the checksum of `pack`.
    fn index_of(pack: &[u8]) -> Vec<u8> {
        sealed([&[3; 100], &pack[pack.len() - 20..]].concat())
    }

    #[tokio::test]
    async fn a_check_finds_each_damage_of_a_pack() {
        let body: Vec<u8> = (0..200).collect();
        let pack = sealed(body.clone());
        let idx = index_of(&pack);
        let flip = |file: &[u8], at: usize| {
            let mut file = file.to_vec();
            file[at] ^= 1;
            file
        };
        let other = index_of(&sealed(vec![9; 200]));
        // The files in the store, and a part of the finding.
        let cases = [
            ("clean", Some(pack.clone()), idx.clone(), None),
            (
                "first range",
                Some(flip(&pack, 5)),
                idx.clone(),
                Some("ends with"),
            ),
            (
                "last range",
                Some(flip(&pack, 199)),
                idx.clone(),
                Some("ends with"),
            ),
            (
                "trailer",
                Some(flip(&pack, 219)),
                idx.clone(),
                Some("ends with"),
            ),
            (
                "truncated",
                Some(pack[..150].to_vec()),
                idx.clone(),
                Some("150 bytes"),
            ),
            ("absent", None, idx.clone(), Some("is absent")),
            (
                "index",
                Some(pack.clone()),
                flip(&idx, 5),
                Some("ends with"),
            ),
            (
                "other index",
                Some(pack.clone()),
                other,
                Some("is the index of"),
            ),
        ];
        let name = "a".repeat(40);
        let entry = PackRef {
            checksum: name.clone(),
            pack_size: pack.len() as u64,
            idx_size: idx.len() as u64,
            ..Default::default()
        };
        for (case, pack_file, idx_file, damage) in cases {
            let store = Prefixed::new(Arc::new(MemoryStore::new()), "r/");
            let put = |key, body| store.put_bytes(key, body, PutMode::Create);
            let (pack_key, idx_key) = (keys::pack_key(&name), keys::idx_key(&name));
            if let Some(file) = pack_file {
                put(&pack_key, file).await.unwrap();
            }
            put(&idx_key, idx_file).await.unwrap();
            match (
                check_pack(&store, &entry, gix_hash::Kind::Sha1).await,
                damage,
            ) {
                // The name is not the checksum, and this is no damage.
                (Ok(actual), None) => assert_ne!(actual.to_string(), name),
                (Err(Failure::Damage(text)), Some(part)) => {
                    assert!(text.contains(part), "{case}: {text}");
                }
                _ => panic!("{case}: wrong result"),
            }
        }

        let fault = |plan: FaultPlan| async {
            let link = FaultStore::new(MemoryStore::shared(), "a", 1);
            let store = Prefixed::new(link.clone(), "r/");
            for (key, body) in [(keys::pack_key(&name), &pack), (keys::idx_key(&name), &idx)] {
                let put = store.put_bytes(&key, body.clone(), PutMode::Create);
                put.await.unwrap();
            }
            link.set(plan);
            store
        };
        let refused = FaultPlan {
            p_err_before: 1.0,
            ..Default::default()
        };
        let store = fault(refused.with_only(&[&keys::pack_key(&name)])).await;
        let result = check_pack(&store, &entry, gix_hash::Kind::Sha1).await;
        assert!(matches!(result, Err(Failure::Store(_))));
        // The ranges arrive in a different sequence.
        let late = FaultPlan {
            delay: Some((Duration::ZERO, Duration::from_millis(20))),
            ..Default::default()
        };
        let store = fault(late).await;
        for _ in 0..10 {
            let result = check_pack(&store, &entry, gix_hash::Kind::Sha1).await;
            assert!(result.is_ok());
        }
    }

    /// A clean pack with 220 bytes. The store counts the reads that it reports.
    struct Bench {
        store: Prefixed,
        link: Arc<FaultStore>,
        reports: Arc<AtomicUsize>,
        entry: PackRef,
        key: String,
    }

    async fn bench() -> Bench {
        let pack = sealed((0..200).collect());
        let idx = index_of(&pack);
        let entry = PackRef {
            checksum: "a".repeat(40),
            pack_size: pack.len() as u64,
            idx_size: idx.len() as u64,
            ..Default::default()
        };
        let link = FaultStore::new(MemoryStore::shared(), "a", 1);
        let reports = Arc::new(AtomicUsize::new(0));
        let count = reports.clone();
        let watch = move |_: &str, _: u64| {
            count.fetch_add(1, Ordering::Relaxed);
        };
        let store = Prefixed::new(link.clone(), "r/").watched(Arc::new(watch));
        let key = keys::pack_key(&entry.checksum);
        let idx_key = keys::idx_key(&entry.checksum);
        for (key, body) in [(&*key, pack), (&*idx_key, idx), (keys::MANIFEST, vec![1])] {
            store.put_bytes(key, body, PutMode::Create).await.unwrap();
        }
        Bench {
            store,
            link,
            reports,
            entry,
            key,
        }
    }

    fn no_bytes_from(from: u64) -> FaultPlan {
        FaultPlan {
            unreadable_from: Some(from),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn an_error_is_a_finding_only_if_the_store_gives_other_objects() {
        let b = bench().await;
        assert_eq!(confirm(&b.store, &b.key, 100).await, Seen::Good);
        // All bytes arrived before the error.
        assert_eq!(confirm(&b.store, &b.key, 220).await, Seen::Good);
        assert_eq!(confirm(&b.store, "wal/b.pack", 0).await, Seen::Absent);

        b.link.set(no_bytes_from(100).with_only(&[".pack"]));
        assert_eq!(confirm(&b.store, &b.key, 0).await, Seen::Good);
        let seen = confirm(&b.store, &b.key, 100).await;
        let Seen::Unreadable(failure) = seen else {
            panic!("{seen:?}");
        };
        assert_eq!((&failure.key, failure.offset), (&b.key, 100));

        // An outage. In the first one, HEAD is good.
        let refused = FaultPlan {
            p_err_before: 1.0,
            ..Default::default()
        };
        for plan in [no_bytes_from(0), refused] {
            b.link.set(plan);
            let seen = confirm(&b.store, &b.key, 100).await;
            assert!(matches!(seen, Seen::Outage(_)), "{seen:?}");
        }
        // A report of its own read would start the next read.
        assert_eq!(b.reports.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_known_failure_costs_one_range() {
        let b = bench().await;
        let check = |known| check_live_pack(&b.store, &b.entry, gix_hash::Kind::Sha1, known);
        b.link.set(no_bytes_from(100).with_only(&[".pack"]));
        let first = check(None).await;
        assert_eq!(first.cost(&b.entry), 360);
        let Checked::Unreadable(failure, false) = first else {
            panic!("{first:?}");
        };
        // The start of the range that has the byte 100.
        assert_eq!((&failure.key, failure.offset), (&b.key, 64));

        let requests = || b.link.stats().ops.load(Ordering::Relaxed);
        let before = requests();
        let again = check(Some(&failure)).await;
        assert_eq!(again, Checked::Unreadable(failure.clone(), true));
        assert_eq!(again.cost(&b.entry), 0);
        // HEAD, the range and the control read.
        assert_eq!(requests() - before, 3);

        b.link.heal();
        let clean = check(Some(&failure)).await;
        assert!(matches!(clean, Checked::Clean(_)), "{clean:?}");

        // The known place is good again, but a different range has a wrong byte.
        let (_, good) = b.store.get_bytes(&b.key).await.unwrap().unwrap();
        let mut wrong = good.to_vec();
        wrong[5] ^= 1;
        let put = |body| b.store.put_bytes(&b.key, body, PutMode::Overwrite);
        put(wrong).await.unwrap();
        let damaged = check(Some(&failure)).await;
        assert!(matches!(damaged, Checked::Damaged(_)), "{damaged:?}");
        put(good.to_vec()).await.unwrap();

        // The fault ends between the first read and the second read.
        b.link.set(no_bytes_from(100).with_only(&[".pack"]));
        let first_read = b.link.gate_next("get", ".pack");
        let steps = async {
            first_read.entered().await;
            let second_read = b.link.gate_next("head", ".pack");
            first_read.release();
            second_read.entered().await;
            b.link.heal();
            second_read.release();
        };
        let both = async { tokio::join!(check(None), steps) };
        let limited = tokio::time::timeout(Duration::from_secs(20), both).await;
        let (short, ()) = limited.expect("the check does not come to the second read");
        assert!(matches!(short, Checked::Unknown(_)), "{short:?}");
        assert_eq!(b.reports.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn new_packs_go_before_unreadable_packs() {
        let pack = |name: &str, pack_size| PackRef {
            checksum: name.into(),
            pack_size,
            ..Default::default()
        };
        let check = |name: &str, unreadable| PackCheck {
            checksum: name.into(),
            unreadable,
            ..Default::default()
        };
        let packs = [("bad", 1), ("clean", 2), ("large", 9), ("small", 3)];
        let manifest = Manifest {
            packs: packs.map(|(name, size)| pack(name, size)).to_vec(),
            ..Default::default()
        };
        let checks = PackChecks {
            packs: vec![
                check("clean", None),
                check("bad", Some(ReadFailure::default())),
            ],
            ..Default::default()
        };
        let names = |only_due| {
            let packs = queue(&manifest, &checks, only_due).into_iter();
            packs.map(|(p, _)| p.checksum.as_str()).collect::<Vec<_>>()
        };
        assert_eq!(names(true), ["small", "large", "bad"]);
        assert_eq!(names(false), ["clean", "small", "large", "bad"]);
    }

    /// Another server deleted one of two repositories. A pack of each is absent.
    #[tokio::test]
    async fn a_failed_read_of_a_deleted_repository_gives_no_finding() {
        let truth: walgit_store::DynStore = MemoryStore::shared();
        let link = FaultStore::new(truth.clone(), "old", 1);
        let caches = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [cfg, other_cfg] = caches.each_ref().map(|cache| {
            let mut cfg = walgit_config::Config::default();
            cfg.cache.dir = cache.path().to_path_buf();
            cfg.wal.prefetch_packs = false;
            Arc::new(cfg)
        });
        let state = AppState::new(cfg, link.clone()).await.unwrap();
        let other = walgit_wal::Registry::new(truth.clone(), other_cfg);
        let pack = "a".repeat(40);
        let mut reads = Vec::new();
        for name in ["live", "deleted"] {
            let repo = walgit_git::RepoId::new("o", name).unwrap();
            let format = walgit_git::ObjectFormat::Sha1;
            let created = other.create(&repo, format).await.unwrap();
            let mut manifest = (*created.manifest()).clone();
            manifest.revision += 1;
            manifest.packs.push(PackRef {
                checksum: pack.clone(),
                ..Default::default()
            });
            let store = Prefixed::new(truth.clone(), repo.store_prefix());
            let put = store.put_bytes(keys::MANIFEST, manifest.encode_to_vec(), PutMode::Overwrite);
            put.await.unwrap();
            let handle = state.registry.open(&repo).await.unwrap();
            assert_eq!(handle.manifest().packs.len(), 1);
            reads.push(FailedRead {
                repo,
                pack: pack.clone(),
                key: keys::pack_key(&pack),
                offset: 0,
            });
        }
        let findings = async || {
            let keys = walgit_store::fault::snapshot_keys(&truth, "").await;
            let mut keys: Vec<_> = keys.unwrap().into_keys().collect();
            keys.retain(|key| key.ends_with(keys::PACK_CHECKS));
            keys
        };

        check_read(&state, &reads[0]).await.unwrap();
        let live = findings().await;
        assert_eq!(live.len(), 1, "{live:?}");
        assert!(live[0].starts_with("repos/o/live/"), "{live:?}");

        other.delete(&reads[1].repo).await.unwrap();
        let requests = || link.stats().ops.load(Ordering::Relaxed);
        let before = requests();
        let result = check_read(&state, &reads[1]).await;
        assert_eq!(findings().await, live, "a finding of a deleted repository");
        assert!(result.is_err());
        // The read of the manifest. No request goes to the folder of the deleted repository.
        assert_eq!(requests() - before, 1);
    }
}
