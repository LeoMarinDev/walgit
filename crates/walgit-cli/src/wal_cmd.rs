//! `walgit wal ls|show|materialize|drop-refusals` — WAL inspection, rewind and return.

use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use gix_hash::ObjectId;
use tracing::info;

use walgit_config::Config;
use walgit_git::ObjectFormat;
use walgit_proto::Message;
use walgit_proto::v1::{AbsentBlobs, ContentRange, Manifest};
use walgit_store::{ObjectStoreExt, open_store};
use walgit_wal::{AbsentRecord, AbsentUpdate, Registry, RepoHandle, WalError};

use crate::WalAction;
use crate::cli::{parse_repo_id, println_kv};

const RECORD_ATTEMPTS: u32 = 5;

pub async fn run(action: WalAction, cfg: &Arc<Config>) -> Result<()> {
    let store = open_store(cfg).await?;
    std::fs::create_dir_all(&cfg.cache.dir).ok();
    let registry = Registry::new(store, cfg.clone());

    match action {
        WalAction::Ls { repo, from, to } => {
            let (owner, name) = parse_repo_id(&repo)?;
            let id = walgit_git::RepoId::new(owner, name)?;
            let handle = registry.open(&id).await?;
            let entries = handle.read_log(from.unwrap_or(0), to).await?;

            if entries.is_empty() {
                println!("(no WAL entries)");
                return Ok(());
            }

            println!(
                "{:<6} {:<10} {:<12} {:<10} refs",
                "seq", "kind", "pack", "supersedes"
            );
            for e in &entries {
                let kind = format!("{:?}", e.kind);
                let pack = e
                    .pack
                    .as_ref()
                    .map(|p| p.checksum[..12].to_string())
                    .unwrap_or_default();
                let supersedes = e.supersedes.len();
                let ref_count = e.txn.as_ref().map_or(0, |t| t.updates.len());
                println!(
                    "{:<6} {:<10} {:<12} {:<10} {}",
                    e.seq, kind, pack, supersedes, ref_count
                );
            }
        }
        WalAction::AddPack {
            repo,
            pack,
            history_of,
            tier,
        } => {
            add_pack(&registry, &repo, &pack, history_of, tier).await?;
        }
        WalAction::RevIndex { idx, out } => {
            let out = out.unwrap_or_else(|| idx.with_extension("rev"));
            let t0 = std::time::Instant::now();
            walgit_git::write_rev_from_idx(&idx, &out, gix_hash::Kind::Sha1)?;
            println!(
                "{} ({} bytes) in {:.1}s",
                out.display(),
                std::fs::metadata(&out).map_or(0, |m| m.len()),
                t0.elapsed().as_secs_f64()
            );
        }
        WalAction::AnnotatePack {
            repo,
            checksum,
            commit_graph,
            rev,
            bitmap,
        } => {
            let (owner, name) = parse_repo_id(&repo)?;
            let id = walgit_git::RepoId::new(owner, name)?;
            if commit_graph.is_none() && rev.is_none() && bitmap.is_none() {
                bail!("nothing to attach: pass --commit-graph / --rev / --bitmap");
            }
            if let Some(g) = &commit_graph {
                let head = std::fs::read(g)?;
                anyhow::ensure!(
                    head.len() > 8 && &head[..4] == b"CGPH",
                    "{} is not a commit-graph file",
                    g.display()
                );
            }
            let handle = registry.open(&id).await?;
            let p = handle
                .annotate_pack(&checksum, rev, bitmap, commit_graph)
                .await?;
            println!(
                "pack {} now advertises rev={} bitmap={} commit_graph={} (manifest revision {})",
                p.checksum,
                p.has_rev,
                p.has_bitmap,
                p.has_commit_graph,
                handle.manifest().revision
            );
        }
        WalAction::Show { repo, seq } => {
            let (owner, name) = parse_repo_id(&repo)?;
            let id = walgit_git::RepoId::new(owner, name)?;
            let handle = registry.open(&id).await?;
            let entries = handle.read_log(seq, Some(seq)).await?;

            let entry = entries
                .into_iter()
                .find(|e| e.seq == seq)
                .ok_or_else(|| anyhow::anyhow!("no WAL entry at seq {seq}"))?;

            println_kv("seq", entry.seq);
            println_kv("kind", format!("{:?}", entry.kind));
            println_kv("writer", &entry.writer);
            println_kv(
                "created_at",
                entry.created_at.as_ref().map_or_else(
                    || "(none — predates the field)".into(),
                    |t| {
                        humantime::format_rfc3339_seconds(walgit_proto::time::to_system(t))
                            .to_string()
                    },
                ),
            );

            if let Some(pack) = &entry.pack {
                println_kv("pack_checksum", &pack.checksum);
                println_kv("pack_size", pack.pack_size);
                println_kv("pack_objects", pack.object_count);
                println_kv("pack_tier", pack.tier);
            }

            if !entry.supersedes.is_empty() {
                println!("supersedes:");
                for s in &entry.supersedes {
                    println!("  {s}");
                }
            }

            if let Some(txn) = &entry.txn {
                println!("ref_updates:");
                for u in &txn.updates {
                    println!("  {} {} -> {}", u.name, u.old_oid, u.new_oid);
                }
                if !txn.push_options.is_empty() {
                    println!("push_options: {:?}", txn.push_options);
                }
                println_kv("atomic", txn.atomic);
            }

            if let Some(cp) = &entry.checkpoint {
                println_kv("checkpoint_seq", cp.seq);
                println_kv("checkpoint_key", &cp.key);
            }

            if !entry.meta.is_empty() {
                println!("meta:");
                for (k, v) in &entry.meta {
                    println!("  {k} = {v}");
                }
            }
        }
        WalAction::Materialize { repo, at_seq, out } => {
            let (owner, name) = parse_repo_id(&repo)?;
            let id = walgit_git::RepoId::new(owner, name)?;
            materialize_at(&registry, &id, at_seq, &out).await?;
        }
        WalAction::DropRefusals { repo, apply } => {
            drop_refusals(&registry, &repo, apply, &mut std::io::stdout()).await?;
        }
        WalAction::DowngradeRecord { repo, apply } => {
            downgrade_record(&registry, &repo, apply, &mut std::io::stdout()).await?;
        }
    }
    Ok(())
}

/// Publishes the absent-blob record again without the reasons of its refused contents. Such a
/// record has version 1, so a version without the contents rule can read it. The IDs stay, so
/// the contents stay permitted to be absent.
async fn drop_refusals(
    registry: &Arc<Registry>,
    repo: &str,
    apply: bool,
    out: &mut impl Write,
) -> Result<()> {
    let (owner, name) = parse_repo_id(repo)?;
    let id = walgit_git::RepoId::new(owner, name)?;
    let handle = registry.open(&id).await?;
    let mut seen = BTreeSet::new();
    for _ in 0..RECORD_ATTEMPTS {
        drop(handle.sync_refs().await?);
        let manifest = handle.manifest();
        let rule = handle.contents_for(&manifest)?;
        // The next push could add a reason again.
        anyhow::ensure!(
            !rule.is_on(),
            "{id} has a contents rule; remove it from the settings of the repository and of the host first"
        );
        // An older version refuses the section itself, also if it turns nothing on.
        let settings = manifest.settings.as_ref().map_or("", |s| s.toml.as_str());
        let settings: toml::Table = settings
            .parse()
            .with_context(|| format!("the settings of {id} are not readable"))?;
        anyhow::ensure!(
            !settings.contains_key("contents"),
            "{id} has a contents rule section in its settings; remove the section [contents] first, also if it turns nothing on"
        );
        let record = handle.load_absent(&manifest).await?;
        let Some(record) = record.filter(|record| !record.refused.is_empty()) else {
            writeln!(out, "{id} has no refused content: nothing to do")?;
            return Ok(());
        };
        // Without the reasons, an audit reports the refused contents of a range as lost.
        if !record.ranges.is_empty() {
            let names: Vec<&str> = record.ranges.iter().map(|r| r.name.as_str()).collect();
            bail!(
                "{id} has content ranges ({}); fetch their contents without a contents rule first",
                names.join(", ")
            );
        }
        // The only copy of the reasons after the change, so it must be complete before it.
        list_refusals(out, &id, &manifest, &record)?;
        if !apply {
            writeln!(out, "no change; use --apply to remove the reasons")?;
            return Ok(());
        }
        seen.extend(record.blobs.as_slice().iter().copied());

        let next = AbsentRecord {
            refused: Arc::default(),
            ..(*record).clone()
        };
        let update = AbsentUpdate::new(&manifest, next.clone()).tested(rule);
        let txn = walgit_proto::v1::RefTransaction::default();
        let meta = HashMap::from([("agent".to_owned(), "walgit wal drop-refusals".to_owned())]);
        // The refs are fresh and the publish has no pack, so it needs no pack of the repository.
        let published = handle.publish_push_with_absent(None, txn, meta, update, true);
        let seq = match published.await {
            Ok(result) => result.seq,
            Err(WalError::AbsentConflict) => {
                writeln!(out, "the record or the rule changed; reading it again")?;
                continue;
            }
            Err(error @ WalError::CommitUnknown(_)) => {
                return Err(error).with_context(|| {
                    format!(
                        "it is not known if the record of {id} changed; keep this output, because a second run does not always list the reasons again, then run the command again: this is safe"
                    )
                });
            }
            Err(error) => return Err(error.into()),
        };
        let arrived = verify_record(&handle, seq, &next, &seen).await?;
        writeln!(
            out,
            "removed {} reasons at seq {seq}; {arrived} contents arrived in a pack",
            record.refused.len()
        )?;
        return Ok(());
    }
    bail!("the record of {id} changed {RECORD_ATTEMPTS} times; stop its writers and try again")
}

fn list_refusals(
    out: &mut impl Write,
    id: &walgit_git::RepoId,
    manifest: &Manifest,
    record: &AbsentRecord,
) -> std::io::Result<()> {
    let key = manifest.absent_blobs.as_ref().map_or("", |r| &r.key);
    writeln!(out, "repository: {id}\nrecord: {key}")?;
    writeln!(out, "absent: {}", record.blobs.len())?;
    writeln!(out, "refused: {}", record.refused.len())?;
    for (blob, refusal) in record.refused.iter() {
        writeln!(out, "{blob} {} {}", refusal.reason.as_str(), refusal.size)?;
    }
    out.flush()
}

/// Removes what an older version does not know: the ranges without contents, each start of a
/// range after the first one, the marks and the content state number. The record then has
/// version 1 or 2. A range with more starts gets the present commit of its ref as its one
/// start, because only the tree of this commit is complete for each version.
async fn downgrade_record(
    registry: &Arc<Registry>,
    repo: &str,
    apply: bool,
    out: &mut impl Write,
) -> Result<()> {
    let (owner, name) = parse_repo_id(repo)?;
    let id = walgit_git::RepoId::new(owner, name)?;
    let handle = registry.open(&id).await?;
    let mut seen = BTreeSet::new();
    for attempt in 0..RECORD_ATTEMPTS {
        drop(handle.sync_refs().await?);
        let manifest = handle.manifest();
        let marks = manifest
            .unused_blobs
            .as_ref()
            .map_or(0, |marks| marks.count);
        let state = manifest.content_state;
        let retired = manifest.retired_packs.iter();
        let waiting = retired.filter(|r| r.delete_after.is_some() && !r.purged);
        let waiting = waiting.count();
        if attempt == 0 {
            writeln!(out, "retired packs that wait for their delete: {waiting}")?;
        }
        let rule = handle.contents_for(&manifest)?;
        let record = handle.load_absent(&manifest).await?;
        let new = |range: &ContentRange| range.no_contents || !range.more_starts.is_empty();
        let record = record.filter(|record| record.ranges.iter().any(new));
        if record.is_none() && marks == 0 && state == 0 {
            write!(
                out,
                "{id} has nothing that is new in this version: nothing to do"
            )?;
            if waiting > 0 {
                write!(
                    out,
                    ", but {waiting} retired packs wait for their delete; wait for them before you \
                     start the older version"
                )?;
            }
            writeln!(out)?;
            return Ok(());
        }
        if marks > 0 || state > 0 {
            writeln!(out, "{marks} marks, content state number {state}")?;
        }
        let Some(record) = record else {
            if !apply {
                writeln!(
                    out,
                    "no change; use --apply to remove the marks and the number"
                )?;
                return Ok(());
            }
            let clear = |manifest: &mut Manifest| {
                let found = manifest.unused_blobs.take().is_some() || manifest.content_state > 0;
                manifest.content_state = 0;
                found
            };
            handle.change_manifest(clear).await?;
            writeln!(out, "removed the marks and the number")?;
            // Another writer can have added a range since the read above.
            continue;
        };
        let next = known_ranges(&record, &handle.local().refs()?.refs, out)?;
        let changed = record.ranges.iter().filter(|range| new(range)).count();
        if !apply {
            writeln!(
                out,
                "no change; use --apply to remove or change {changed} entries"
            )?;
            return Ok(());
        }
        seen.extend(record.blobs.as_slice().iter().copied());
        let update = AbsentUpdate::new(&manifest, next.clone()).tested(rule);
        let update = update.clear_content_state();
        let txn = walgit_proto::v1::RefTransaction::default();
        let agent = "walgit wal downgrade-record".to_owned();
        let meta = HashMap::from([("agent".to_owned(), agent)]);
        let published = handle.publish_push_with_absent(None, txn, meta, update, true);
        let seq = match published.await {
            Ok(result) => result.seq,
            Err(WalError::AbsentConflict) => {
                writeln!(out, "the record or the rule changed; reading it again")?;
                continue;
            }
            Err(error) => {
                return Err(error).context("run the command again: this is safe");
            }
        };
        let arrived = verify_record(&handle, seq, &next, &seen).await?;
        writeln!(
            out,
            "removed or changed {changed} entries at seq {seq}; {arrived} contents arrived in a pack"
        )?;
        return Ok(());
    }
    bail!("the record of {id} changed {RECORD_ATTEMPTS} times; stop its writers and try again")
}

/// The record with only the ranges that an older version knows. It writes each change to `out`.
fn known_ranges(
    record: &AbsentRecord,
    refs: &[walgit_git::Ref],
    out: &mut impl Write,
) -> Result<AbsentRecord> {
    let mut next = record.clone();
    next.ranges.clear();
    for range in &record.ranges {
        let mut range = range.clone();
        if range.no_contents {
            writeln!(out, "{} {} {}", range.name, range.fetched, range.remote)?;
            continue;
        }
        if !range.more_starts.is_empty() {
            let starts = range.starts().collect::<Vec<_>>().join(" ");
            writeln!(out, "{} starts {starts}", range.name)?;
            let Some(tip) = refs.iter().find(|r| r.name == range.name) else {
                continue;
            };
            let commit = if tip.peeled.is_empty() {
                &tip.oid
            } else {
                &tip.peeled
            };
            range.content_from.clone_from(commit);
            range.more_starts.clear();
        }
        next.ranges.push(range);
    }
    Ok(next)
}

/// Compares the record in the store with `expected`. An ID of `seen` can be absent from it only
/// if a pack has the content. Returns the number of these IDs.
async fn verify_record(
    handle: &RepoHandle,
    seq: u64,
    expected: &AbsentRecord,
    seen: &BTreeSet<ObjectId>,
) -> Result<usize> {
    // The handle does not have the new manifest if its own commit of the refs failed.
    drop(handle.sync_refs().await?);
    let manifest = handle.manifest();
    let named = manifest.absent_blobs.as_ref().filter(|r| r.seq == seq);
    let named = named.with_context(|| {
        format!("published at seq {seq}, but another writer changed the record; run it again")
    })?;
    // From the store: the handle remembers the record that it published.
    let object = handle.store().get_bytes(&named.key).await?;
    let (_, bytes) = object.with_context(|| format!("{} is missing", named.key))?;
    let stored = AbsentBlobs::decode(bytes)?;
    anyhow::ensure!(
        stored.version == if stored.refused.is_empty() { 1 } else { 2 },
        "{} has another version",
        named.key
    );
    anyhow::ensure!(
        stored.paths == expected.paths && stored.ranges == expected.ranges,
        "{} has other paths or ranges",
        named.key
    );
    let ids = stored
        .oids
        .chunks(handle.local().object_format().kind().len_in_bytes());
    let ids: BTreeSet<ObjectId> = ids.map(ObjectId::try_from).collect::<Result<_, _>>()?;
    anyhow::ensure!(
        ids.iter().all(|id| expected.blobs.contains(id)),
        "{} has new IDs",
        named.key
    );
    // A content that arrived in a pack takes its reason out of the record.
    let refused = expected.refused.keys().filter(|id| ids.contains(*id));
    anyhow::ensure!(
        stored.refused.len() == refused.count(),
        "{} has other refused contents",
        named.key
    );
    let gone: Vec<&ObjectId> = seen.difference(&ids).collect();
    if !gone.is_empty() {
        let packs = handle.remote_reader().await?;
        let lost = gone.iter().filter(|id| !packs.contains(id)).count();
        anyhow::ensure!(
            lost == 0,
            "{} does not have {lost} IDs whose content is in no pack",
            named.key
        );
    }
    Ok(gone.len())
}

async fn add_pack(
    registry: &Arc<Registry>,
    repo: &str,
    pack: &std::path::Path,
    history_of: Option<String>,
    tier: u32,
) -> Result<()> {
    let (owner, name) = parse_repo_id(repo)?;
    let id = walgit_git::RepoId::new(owner, name)?;
    let idx = pack.with_extension("idx");
    anyhow::ensure!(
        pack.is_file() && idx.is_file(),
        "need {} and {}",
        pack.display(),
        idx.display()
    );
    let handle = registry.open(&id).await?;
    drop(handle.sync_refs().await?);
    // D50: the repair path keeps the record; an operator must not change it by hand.
    anyhow::ensure!(
        handle.manifest().absent_blobs.is_none(),
        "{id} has an absent-blob record; add-pack cannot keep it"
    );
    anyhow::ensure!(
        !handle.contents_for(&handle.manifest())?.is_on(),
        "{id} has a contents rule; add-pack cannot keep it"
    );
    if let Some(b) = &history_of {
        anyhow::ensure!(
            handle
                .manifest()
                .packs
                .iter()
                .any(|p| &p.checksum == b && p.tier == 2),
            "--history-of {b} is not a live tier-2 pack of {id}"
        );
    }
    let t = std::time::Instant::now();
    let seq = handle
        .add_pack(pack, &idx, tier, history_of.clone())
        .await?;
    println!(
        "published {} as tier {tier}{} at seq {seq} in {:.1}s",
        pack.display(),
        history_of
            .map(|b| format!(" (history pack of {b})"))
            .unwrap_or_default(),
        t.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Rebuild `id` as it was at `at_seq` into `out`: refs from the newest
/// checkpoint ≤ `at_seq` (or from seq 0) + replayed log entries, packs from the
/// local serving copy when present (copied, never moved) or fetched from the
/// store. Works on any machine with bucket access (cold rewind).
pub async fn materialize_at(
    registry: &Registry,
    id: &walgit_git::RepoId,
    at_seq: u64,
    out: &std::path::Path,
) -> Result<()> {
    use walgit_store::ObjectStoreExt;

    use walgit_proto::prost::Message;

    let handle = registry.open(id).await?;

    // Read log entries up to at_seq and replay into a fresh LocalRepo.
    if out.exists() {
        bail!("output directory {} already exists", out.display());
    }
    std::fs::create_dir_all(out)?;

    let manifest = handle.manifest();
    let format = match manifest.object_format.as_str() {
        "sha1" => ObjectFormat::Sha1,
        "sha256" => ObjectFormat::Sha256,
        other => bail!("unknown object format in manifest: {other}"),
    };

    let local = walgit_git::LocalRepo::init(out, id, format)?;

    // Start from the newest checkpoint at or before `at_seq` when the
    // log before it has been folded (min_seq), else from seq 0.
    let mut start_seq = 0u64;
    let mut pack_set: Vec<walgit_proto::v1::PackRef> = Vec::new();
    if let Some(cp) = manifest.checkpoint.as_ref().filter(|c| c.seq <= at_seq) {
        let (_, bytes) = handle
            .store()
            .get_bytes(&cp.key)
            .await?
            .ok_or_else(|| anyhow::anyhow!("checkpoint object {} missing", cp.key))?;
        let cpo = walgit_proto::v1::Checkpoint::decode(bytes.as_ref())?;
        let (_, rb) = handle
            .store()
            .get_bytes(&cpo.refs_key)
            .await?
            .ok_or_else(|| anyhow::anyhow!("checkpoint refs {} missing", cpo.refs_key))?;
        let snap = walgit_proto::v1::RefSnapshot::decode(rb.as_ref())?;
        local.load_ref_snapshot(&snap)?;
        pack_set = cpo.packs.clone();
        start_seq = cp.seq;
        info!(
            seq = cp.seq,
            packs = pack_set.len(),
            refs = snap.refs.len(),
            "starting from checkpoint"
        );
    }

    // Replay (start_seq, at_seq]: pack set + ref transactions. Entries
    // older than the manifest's log window (folded into a checkpoint) are
    // probed directly as `log/<seq>.pb` objects — they stay in the store
    // until GC'd, so a cold rewind usually still works.
    let entries = if manifest.min_seq > 0 && start_seq + 1 < manifest.min_seq {
        let mut found = Vec::new();
        let mut seq = start_seq + 1;
        while seq <= at_seq.min(manifest.min_seq.saturating_sub(1)) {
            let key = walgit_proto::keys::log_segment_key(seq);
            match handle.store().get_bytes(&key).await? {
                Some((_, bytes)) => {
                    let (es, _) = walgit_proto::frame::decode_entries(&bytes)?;
                    let last = es.last().map_or(seq, |e| e.seq);
                    found.extend(es);
                    seq = last + 1;
                }
                None => bail!(
                    "history before seq {} is folded into a checkpoint and log/{seq:016x}.pb is gone; the oldest rewindable state is seq {}",
                    manifest.min_seq,
                    manifest
                        .checkpoint
                        .as_ref()
                        .map_or(manifest.min_seq, |c| c.seq)
                ),
            }
        }
        if at_seq >= manifest.min_seq {
            found.extend(handle.read_log(manifest.min_seq, Some(at_seq)).await?);
        }
        found
    } else {
        handle.read_log(start_seq + 1, Some(at_seq)).await?
    };
    info!(entries = entries.len(), "replaying log entries");
    for entry in &entries {
        if entry.seq <= start_seq || entry.seq > at_seq {
            continue;
        }
        if let Some(pack) = &entry.pack {
            pack_set.push(pack.clone());
        }
        pack_set.retain(|p| !entry.supersedes.contains(&p.checksum));
    }

    // Packs live at `at_seq`: copy from the local serving copy when it
    // has them, else fetch from the store (never move the live copy).
    let tmp = out.join(".walgit-tmp");
    std::fs::create_dir_all(&tmp)?;
    for p in &pack_set {
        let checksum = gix_hash::ObjectId::from_hex(p.checksum.as_bytes())?;
        let src = handle.local().pack_path(&checksum);
        if src.is_file() && !src.is_symlink() {
            for ext in ["pack", "idx", "rev", "bitmap", "commit-graph"] {
                let f = src.with_extension(ext);
                if f.is_file() {
                    std::fs::copy(&f, tmp.join(f.file_name().unwrap()))?;
                }
            }
            println!("pack {}: copied from the local copy", p.checksum);
        } else {
            println!(
                "pack {}: fetching {} from the store",
                p.checksum, p.pack_size
            );
            handle.fetch_pack_into(p, &tmp).await.map_err(|e| {
                anyhow::anyhow!(
                    "pack {} is not in the store any more (superseded and past retention?): {e}",
                    p.checksum
                )
            })?;
        }
        let pack_path = tmp.join(format!("pack-{}.pack", p.checksum));
        let idx_path = tmp.join(format!("pack-{}.idx", p.checksum));
        let extra: Vec<std::path::PathBuf> = ["rev", "bitmap", "commit-graph"]
            .iter()
            .map(|e| tmp.join(format!("pack-{}.{e}", p.checksum)))
            .filter(|f| f.is_file())
            .collect();
        local.install_pack(&pack_path, &idx_path, &extra).await?;
    }
    let _ = std::fs::remove_dir_all(&tmp);

    // Refs last (git checks the objects exist).
    for entry in &entries {
        if entry.seq <= start_seq || entry.seq > at_seq {
            continue;
        }
        if let Some(txn) = &entry.txn {
            local.apply_ref_txn(txn, false)?;
        }
    }

    local.refresh()?;
    info!(out = %out.display(), "materialized at seq {at_seq}");
    println!(
        "materialized {} at seq {} into {}",
        id,
        at_seq,
        out.display()
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use walgit_config::ContentsConfig;
    use walgit_git::AbsentSet;
    use walgit_git::content_test::{Refusal, RefusalReason};

    fn run_git(dir: &std::path::Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// Cold rewind: a registry with an empty cache materializes seq 2 (before
    /// the compaction: packs fetched from the store) and head (after it) into
    /// fresh directories; refs and objects match, the live copy is untouched.
    #[tokio::test]
    async fn materialize_at_seq_fetches_packs_from_the_store() {
        let cache = tempfile::tempdir().unwrap();
        let store = walgit_store::memory::MemoryStore::shared();
        let mut cfg = Config::default();
        cfg.cache.dir = cache.path().to_path_buf();
        cfg.store.bucket = "test".into();
        cfg.wal.fsck_objects = false;
        cfg.wal.check_connectivity = false;
        cfg.wal.freshness_ttl = std::time::Duration::ZERO;
        cfg.wal.snapshot_every_entries = 0;
        cfg.wal.checkpoint_interval = std::time::Duration::ZERO;
        cfg.wal.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
        let cfg = Arc::new(cfg);
        let registry = Registry::new(store.clone(), cfg.clone());
        let id = walgit_git::RepoId::new("t", "rewind").unwrap();
        let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
        let work = tempfile::tempdir().unwrap();
        run_git(work.path(), &["init", "-q", "-b", "main"]);
        run_git(work.path(), &["config", "user.email", "t@t"]);
        run_git(work.path(), &["config", "user.name", "t"]);
        let mut prev = String::new();
        let mut tips = Vec::new();
        for i in 0..3 {
            std::fs::write(work.path().join(format!("f{i}")), format!("{i}\n")).unwrap();
            run_git(work.path(), &["add", "."]);
            run_git(work.path(), &["commit", "-q", "-m", &format!("c{i}")]);
            let c = run_git(work.path(), &["rev-parse", "HEAD"]);
            let out = std::process::Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "git rev-list --objects {c} {} | git pack-objects --stdout",
                    if prev.is_empty() {
                        String::new()
                    } else {
                        format!("^{prev}")
                    }
                ))
                .current_dir(work.path())
                .output()
                .unwrap();
            let ingested = handle
                .local()
                .ingest_pack(
                    std::io::Cursor::new(out.stdout),
                    walgit_git::IngestOptions {
                        fsck: false,
                        max_bytes: None,
                        thin: false,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            handle
                .publish_push(
                    Some(ingested),
                    walgit_proto::v1::RefTransaction {
                        updates: vec![walgit_proto::v1::RefUpdate {
                            name: "refs/heads/main".into(),
                            old_oid: prev.clone(),
                            new_oid: c.clone(),
                            new_symbolic_target: String::new(),
                            new_peeled: String::new(),
                        }],
                        push_options: vec![],
                        atomic: true,
                    },
                    HashMap::new(),
                    None,
                )
                .await
                .unwrap();
            prev = c.clone();
            tips.push(c);
        }
        // Compact into a base (seq 4) and checkpoint there.
        let repack = handle
            .local()
            .repack(walgit_git::RepackOptions {
                mode: walgit_git::RepackMode::Full,
                write_bitmap: false,
                write_midx: false,
                keep: vec![],
            })
            .await
            .unwrap();
        let base = repack.new_packs[0].clone();
        let base_seq = handle
            .publish_compact(base, repack.removed.clone(), 2)
            .await
            .unwrap();
        assert_eq!(base_seq, 4);
        handle.write_checkpoint().await.unwrap();

        // Cold registry (no local packs at all).
        let cache2 = tempfile::tempdir().unwrap();
        let mut cfg2 = (*cfg).clone();
        cfg2.cache.dir = cache2.path().to_path_buf();
        let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
        let outs = tempfile::tempdir().unwrap();

        // Head: from the checkpoint (base pack fetched from the store).
        let out_head = outs.path().join("head");
        materialize_at(&registry2, &id, base_seq, &out_head)
            .await
            .unwrap();
        let g = out_head.join("t").join("rewind.git");
        assert_eq!(run_git(&g, &["rev-parse", "refs/heads/main"]), tips[2]);
        assert!(
            std::process::Command::new("git")
                .current_dir(&g)
                .args(["fsck", "--connectivity-only"])
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(
            std::fs::read_dir(g.join("objects/pack"))
                .unwrap()
                .filter(|e| e
                    .as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "pack"))
                .count(),
            1
        );

        // Seq 2: before the compaction; the two push packs still exist in the
        // store (retention) and refs replay to the second commit.
        let out_2 = outs.path().join("two");
        materialize_at(&registry2, &id, 2, &out_2).await.unwrap();
        let g2 = out_2.join("t").join("rewind.git");
        assert_eq!(run_git(&g2, &["rev-parse", "refs/heads/main"]), tips[1]);
        assert!(
            std::process::Command::new("git")
                .current_dir(&g2)
                .args(["fsck", "--connectivity-only"])
                .status()
                .unwrap()
                .success()
        );
        // The writer's live copy kept its packs.
        assert!(!handle.local().packs().unwrap().is_empty());
    }

    #[tokio::test]
    async fn add_pack_refuses_a_repository_with_an_absent_record() {
        let cache = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.cache.dir = cache.path().to_path_buf();
        cfg.store.bucket = "test".into();
        let store = walgit_store::memory::MemoryStore::shared();
        let registry = Registry::new(store, Arc::new(cfg));
        let id = walgit_git::RepoId::new("t", "absent").unwrap();
        let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
        let record = walgit_wal::AbsentRecord {
            object_format: "sha1".into(),
            blobs: Arc::default(),
            refused: Arc::default(),
            ranges: vec![],
            paths: vec![],
        };
        let update = walgit_wal::AbsentUpdate::new(&handle.manifest(), record);
        let txn = walgit_proto::v1::RefTransaction::default();
        handle
            .publish_push_with_absent(None, txn, HashMap::new(), update, false)
            .await
            .unwrap();
        let before = handle.manifest();
        assert!(before.absent_blobs.is_some());

        let pack = cache.path().join("pack-00.pack");
        std::fs::write(&pack, "").unwrap();
        std::fs::write(pack.with_extension("idx"), "").unwrap();
        let error = add_pack(&registry, "t/absent", &pack, None, 1)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("absent-blob record"), "{error}");
        assert_eq!(handle.manifest().head_seq, before.head_seq);
    }

    #[tokio::test]
    async fn add_pack_refuses_a_repository_with_a_contents_rule() {
        let cache = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.cache.dir = cache.path().to_path_buf();
        cfg.store.bucket = "test".into();
        cfg.contents.text_only = true;
        let store = walgit_store::memory::MemoryStore::shared();
        let registry = Registry::new(store, Arc::new(cfg));
        let id = walgit_git::RepoId::new("t", "ruled").unwrap();
        let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
        let before = handle.manifest().head_seq;
        let pack = cache.path().join("pack-00.pack");
        std::fs::write(&pack, "").unwrap();
        std::fs::write(pack.with_extension("idx"), "").unwrap();
        let error = add_pack(&registry, "t/ruled", &pack, None, 1).await;
        let error = error.unwrap_err().to_string();
        assert_eq!(
            error,
            "t/ruled has a contents rule; add-pack cannot keep it"
        );
        assert_eq!(handle.manifest().head_seq, before);
    }

    const LARGE: u8 = 1;
    const BINARY: u8 = 2;
    const EXCLUDED: u8 = 3;
    const RULE: &str = "[contents]\ntext_only = true\n";

    fn blob(n: u8) -> ObjectId {
        ObjectId::from_bytes_or_panic(&[n; 20])
    }

    /// `blobs` are absent; `LARGE` and `BINARY` also have a reason.
    fn absent_record(blobs: &[ObjectId]) -> AbsentRecord {
        let reasons = [
            (LARGE, RefusalReason::TooLarge, 7_000_001),
            (BINARY, RefusalReason::Binary, 42),
        ];
        let refused = reasons
            .into_iter()
            .map(|(n, reason, size)| (blob(n), Refusal { reason, size }))
            .filter(|(id, _)| blobs.contains(id));
        AbsentRecord {
            object_format: "sha1".into(),
            blobs: Arc::new(AbsentSet::from_unsorted(blobs.to_vec())),
            refused: Arc::new(refused.collect()),
            ranges: vec![],
            paths: vec!["docs/**".into()],
        }
    }

    /// One host with its own cache on a common store.
    struct Host {
        registry: Arc<Registry>,
        _cache: tempfile::TempDir,
    }

    impl Host {
        fn new(store: walgit_store::DynStore, contents: ContentsConfig) -> Self {
            let cache = tempfile::tempdir().unwrap();
            let mut cfg = Config::default();
            cfg.cache.dir = cache.path().to_path_buf();
            cfg.store.bucket = "test".into();
            cfg.wal.freshness_ttl = std::time::Duration::ZERO;
            // Only the commands of a test copy packs, no background task.
            cfg.wal.prefetch_packs = false;
            cfg.contents = contents;
            Self {
                registry: Registry::new(store, Arc::new(cfg)),
                _cache: cache,
            }
        }

        async fn open(&self) -> Arc<RepoHandle> {
            let id = walgit_git::RepoId::new("t", "r").unwrap();
            let handle = self.registry.open(&id).await.unwrap();
            drop(handle.sync_refs().await.unwrap());
            handle
        }

        async fn run(&self, apply: bool) -> Result<String> {
            let mut out = Vec::new();
            drop_refusals(&self.registry, "t/r", apply, &mut out).await?;
            Ok(String::from_utf8(out).unwrap())
        }

        async fn downgrade(&self) -> Result<String> {
            let mut out = Vec::new();
            downgrade_record(&self.registry, "t/r", true, &mut out).await?;
            Ok(String::from_utf8(out).unwrap())
        }
    }

    async fn publish_record(handle: &RepoHandle, record: AbsentRecord) {
        let update = AbsentUpdate::new(&handle.manifest(), record);
        let txn = walgit_proto::v1::RefTransaction::default();
        let result = handle.publish_push_with_absent(None, txn, HashMap::new(), update, false);
        assert!(result.await.unwrap().seq > 0);
    }

    /// Pushes a commit with one file to a new branch, together with this record. Returns the
    /// ID of the content.
    async fn push_file(handle: &RepoHandle, text: &str, record: Option<AbsentRecord>) -> ObjectId {
        let work = tempfile::tempdir().unwrap();
        let format = match handle.local().object_format() {
            ObjectFormat::Sha256 => "--object-format=sha256",
            ObjectFormat::Sha1 => "--object-format=sha1",
        };
        run_git(work.path(), &["init", "-q", "-b", "main", format]);
        std::fs::write(work.path().join("f"), text).unwrap();
        run_git(work.path(), &["add", "."]);
        run_git(work.path(), &["commit", "-q", "-m", "first"]);
        let tip = run_git(work.path(), &["rev-parse", "HEAD"]);
        let blob = run_git(work.path(), &["rev-parse", "HEAD:f"]);
        let pack = std::process::Command::new("sh")
            .arg("-c")
            .arg("git rev-list --objects HEAD | git pack-objects --stdout")
            .current_dir(work.path())
            .output()
            .unwrap();
        let options = walgit_git::IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        };
        let pack = std::io::Cursor::new(pack.stdout);
        let pack = handle.local().ingest_pack(pack, options).await.unwrap();
        let txn = walgit_proto::v1::RefTransaction {
            updates: vec![walgit_proto::v1::RefUpdate {
                name: format!("refs/heads/{blob}"),
                new_oid: tip,
                ..Default::default()
            }],
            ..Default::default()
        };
        let pushed = match record {
            None => handle.publish_push(pack, txn, HashMap::new(), None).await,
            Some(record) => {
                let update = AbsentUpdate::new(&handle.manifest(), record);
                handle
                    .publish_push_with_absent(pack, txn, HashMap::new(), update, false)
                    .await
            }
        };
        assert!(pushed.unwrap().seq > 0);
        ObjectId::from_hex(blob.as_bytes()).unwrap()
    }

    /// `t/r` with one pack, one branch and this record.
    async fn with_record(record: Option<AbsentRecord>) -> (walgit_store::DynStore, Host) {
        with_record_of(ObjectFormat::Sha1, record).await
    }

    async fn with_record_of(
        format: ObjectFormat,
        record: Option<AbsentRecord>,
    ) -> (walgit_store::DynStore, Host) {
        let store: walgit_store::DynStore = walgit_store::memory::MemoryStore::shared();
        let host = Host::new(store.clone(), ContentsConfig::default());
        let id = walgit_git::RepoId::new("t", "r").unwrap();
        let handle = host.registry.create(&id, format).await.unwrap();
        push_file(&handle, "text\n", None).await;
        if let Some(record) = record {
            publish_record(&handle, record).await;
        }
        (store, host)
    }

    fn all_blobs() -> Vec<ObjectId> {
        vec![blob(LARGE), blob(BINARY), blob(EXCLUDED)]
    }

    fn line_of(n: u8) -> String {
        match n {
            LARGE => format!("{} too_large 7000001\n", blob(n)),
            _ => format!("{} binary 42\n", blob(n)),
        }
    }

    async fn stored_record(handle: &RepoHandle) -> (u32, AbsentRecord) {
        let manifest = handle.manifest();
        let key = &manifest.absent_blobs.as_ref().unwrap().key;
        let (_, bytes) = handle.store().get_bytes(key).await.unwrap().unwrap();
        let version = AbsentBlobs::decode(bytes).unwrap().version;
        let record = handle.load_absent(&manifest).await.unwrap().unwrap();
        (version, (*record).clone())
    }

    #[tokio::test]
    async fn drop_refusals_without_apply_only_lists() {
        let (store, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let before = host.open().await.manifest();
        let out = host.run(false).await.unwrap();
        for n in [LARGE, BINARY] {
            assert!(out.contains(&line_of(n)), "{out}");
        }
        assert!(!out.contains(&blob(EXCLUDED).to_string()), "{out}");
        assert!(
            out.contains("absent: 3\n") && out.contains("refused: 2\n"),
            "{out}"
        );
        let cold = Host::new(store, ContentsConfig::default());
        assert_eq!(*cold.open().await.manifest(), *before);
    }

    #[tokio::test]
    async fn drop_refusals_removes_only_the_reasons() {
        let (store, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let handle = host.open().await;
        let before = handle.manifest();
        let refs = handle.local().refs().unwrap().refs;
        assert_eq!(stored_record(&handle).await.0, 2);
        let out = host.run(true).await.unwrap();
        for n in [LARGE, BINARY] {
            assert!(out.contains(&line_of(n)), "{out}");
        }

        let cold = Host::new(store, ContentsConfig::default());
        let handle = cold.open().await;
        let after = handle.manifest();
        let mut expected = absent_record(&all_blobs());
        expected.refused = Arc::default();
        assert_eq!(stored_record(&handle).await, (1, expected));
        assert_eq!(after.head_seq, before.head_seq + 1);
        assert_eq!(after.packs, before.packs);
        assert_eq!(handle.local().refs().unwrap().refs, refs);

        // A second run has no work.
        let out = cold.run(true).await.unwrap();
        assert!(out.contains("nothing to do"), "{out}");
        assert_eq!(*cold.open().await.manifest(), *after);
    }

    struct ClosedPipe;

    impl std::io::Write for ClosedPipe {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn drop_refusals_keeps_the_reasons_if_the_output_fails() {
        let (_, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let before = host.open().await.manifest();
        let result = drop_refusals(&host.registry, "t/r", true, &mut ClosedPipe).await;
        let error = result.unwrap_err();
        let error = error.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(*host.open().await.manifest(), *before);
    }

    /// Takes `left` bytes. It never confirms that they arrived.
    struct FullDisk {
        left: usize,
    }

    impl std::io::Write for FullDisk {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let taken = bytes.len().min(self.left);
            if taken == 0 && !bytes.is_empty() {
                return Err(std::io::ErrorKind::StorageFull.into());
            }
            self.left -= taken;
            Ok(taken)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::ErrorKind::StorageFull.into())
        }
    }

    #[tokio::test]
    async fn drop_refusals_needs_the_complete_list_in_the_output() {
        let (_, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let before = host.open().await.manifest();
        let list = host.run(false).await.unwrap();
        let first = list.find(&line_of(LARGE)).unwrap() + line_of(LARGE).len();
        let all = list.find("no change;").unwrap();
        // After the first reason, inside the last line, and at the flush.
        for left in [first, all - 1, all] {
            let mut out = FullDisk { left };
            let result = drop_refusals(&host.registry, "t/r", true, &mut out).await;
            let error = result.unwrap_err();
            let error = error.downcast_ref::<std::io::Error>().unwrap();
            assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
            assert_eq!(out.left, 0);
            assert_eq!(*host.open().await.manifest(), *before);
        }
    }

    #[tokio::test]
    async fn drop_refusals_works_with_sha256() {
        let ids = [LARGE, EXCLUDED].map(|n| ObjectId::from_bytes_or_panic(&[n; 32]));
        let refusal = Refusal {
            reason: RefusalReason::TooLarge,
            size: 9,
        };
        let record = AbsentRecord {
            object_format: "sha256".into(),
            blobs: Arc::new(AbsentSet::from_unsorted(ids.to_vec())),
            refused: Arc::new([(ids[0], refusal)].into_iter().collect()),
            ranges: vec![],
            paths: vec!["docs/**".into()],
        };
        let (store, host) = with_record_of(ObjectFormat::Sha256, Some(record.clone())).await;
        let out = host.run(true).await.unwrap();
        assert!(out.contains(&format!("{} too_large 9\n", ids[0])), "{out}");
        let cold = Host::new(store, ContentsConfig::default());
        let expected = AbsentRecord {
            refused: Arc::default(),
            ..record
        };
        assert_eq!(stored_record(&*cold.open().await).await, (1, expected));
    }

    #[tokio::test]
    async fn drop_refusals_copies_no_pack() {
        let (store, _host) = with_record(Some(absent_record(&all_blobs()))).await;
        let cold = Host::new(store, ContentsConfig::default());
        cold.run(true).await.unwrap();
        let handle = cold.open().await;
        assert_eq!(stored_record(&handle).await.0, 1);
        assert!(!handle.manifest().packs.is_empty());
        let packs = std::fs::read_dir(handle.local().path().join("objects/pack"));
        let packs = packs.map_or(0, |files| {
            let names = files.map(|file| file.unwrap().path());
            names
                .filter(|p| p.extension().is_some_and(|e| e == "pack"))
                .count()
        });
        assert_eq!(packs, 0);
    }

    /// The handle of the command can miss its own publish, for example after a failed commit
    /// of its refs.
    #[tokio::test]
    async fn drop_refusals_checks_the_newest_manifest() {
        let (store, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let behind = Host::new(store, ContentsConfig::default());
        let id = walgit_git::RepoId::new("t", "r").unwrap();
        let handle = behind.registry.open(&id).await.unwrap();
        drop(handle.sync_refs().await.unwrap());
        host.run(true).await.unwrap();
        let record = host.open().await.manifest().absent_blobs.clone().unwrap();
        assert_ne!(handle.manifest().absent_blobs.as_ref(), Some(&record));
        let seen = BTreeSet::from_iter(all_blobs());
        let mut expected = absent_record(&all_blobs());
        expected.refused = Arc::default();
        let arrived = verify_record(&handle, record.seq, &expected, &seen).await;
        assert_eq!(arrived.unwrap(), 0);
    }

    #[tokio::test]
    async fn drop_refusals_explains_an_unknown_result() {
        use walgit_store::fault::{FaultPlan, FaultStore};
        let (store, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let link = FaultStore::new(store, "command", 1);
        let command = Host::new(link.clone(), ContentsConfig::default());
        command.open().await;
        // The store applies the CAS after the read that must find it.
        link.set(FaultPlan {
            p_cas_conflict_late: 1.0,
            only_keys: Some(vec![walgit_proto::keys::MANIFEST.into()]),
            ..Default::default()
        });
        let error = command.run(true).await.unwrap_err();
        link.heal();
        assert!(matches!(
            error.downcast_ref::<WalError>(),
            Some(WalError::CommitUnknown(_))
        ));
        let error = error.to_string();
        for part in [
            "not known",
            "keep this output",
            "run the command again: this is safe",
        ] {
            assert!(error.contains(part), "{error}");
        }
        // Here it did land, and the second run does not list the reasons again.
        assert_eq!(stored_record(&*host.open().await).await.0, 1);
        let out = command.run(true).await.unwrap();
        assert!(out.contains("nothing to do"), "{out}");
    }

    #[tokio::test]
    async fn drop_refusals_stops_after_five_changes() {
        let (store, writer) = with_record(Some(absent_record(&all_blobs()))).await;
        let link = walgit_store::fault::FaultStore::new(store, "command", 1);
        let command = Host::new(link.clone(), ContentsConfig::default());
        command.open().await;
        let mut gate = link.gate_next("put", walgit_proto::keys::MANIFEST);
        let mut out = Vec::new();
        let changes = async {
            for n in 0..RECORD_ATTEMPTS {
                gate.entered().await;
                let blobs = [blob(LARGE), blob(u8::try_from(n).unwrap() + 10)];
                publish_record(&*writer.open().await, absent_record(&blobs)).await;
                let next = link.gate_next("put", walgit_proto::keys::MANIFEST);
                std::mem::replace(&mut gate, next).release();
            }
        };
        let run = drop_refusals(&command.registry, "t/r", true, &mut out);
        let both = async { tokio::join!(run, changes) };
        let limit = std::time::Duration::from_secs(30);
        let (result, ()) = tokio::time::timeout(limit, both).await.unwrap();
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains("changed 5 times; stop its writers"),
            "{error}"
        );
        let out = String::from_utf8(out).unwrap();
        assert_eq!(out.matches(&line_of(LARGE)).count(), 5, "{out}");
        let last = absent_record(&[blob(LARGE), blob(14)]);
        assert_eq!(stored_record(&*writer.open().await).await, (2, last));
    }

    #[tokio::test]
    async fn drop_refusals_needs_a_rule_that_is_off() {
        let (store, host) = with_record(Some(absent_record(&all_blobs()))).await;
        let before = host.open().await.manifest();
        let on = ContentsConfig {
            text_only: true,
            ..Default::default()
        };
        let ruled = Host::new(store, on);
        let error = ruled.run(true).await.unwrap_err().to_string();
        assert!(error.contains("t/r has a contents rule"), "{error}");
        assert_eq!(*host.open().await.manifest(), *before);

        let handle = host.open().await;
        handle.publish_settings(RULE, "t", "on").await.unwrap();
        let before = host.open().await.manifest();
        let error = host.run(true).await.unwrap_err().to_string();
        assert!(error.contains("t/r has a contents rule"), "{error}");
        assert_eq!(*host.open().await.manifest(), *before);
    }

    /// An older version refuses the section itself, so its values do not matter.
    #[tokio::test]
    async fn drop_refusals_needs_settings_without_the_section() {
        for settings in ["[contents]\ntext_only = false\n", "[contents]\n"] {
            let (_, host) = with_record(Some(absent_record(&all_blobs()))).await;
            let handle = host.open().await;
            handle.publish_settings(settings, "t", "off").await.unwrap();
            let before = host.open().await.manifest();
            let error = host.run(true).await.unwrap_err().to_string();
            assert!(error.contains("t/r has a contents rule"), "{error}");
            assert!(error.contains("remove the section [contents]"), "{error}");
            assert_eq!(*host.open().await.manifest(), *before);
        }
    }

    #[tokio::test]
    async fn drop_refusals_refuses_a_record_with_a_range() {
        let mut record = absent_record(&all_blobs());
        record.ranges.push(walgit_proto::v1::ContentRange {
            name: "refs/heads/main".into(),
            content_from: blob(9).to_string(),
            ..Default::default()
        });
        let (_, host) = with_record(Some(record)).await;
        let before = host.open().await.manifest();
        let error = host.run(true).await.unwrap_err().to_string();
        assert!(error.contains("refs/heads/main"), "{error}");
        assert_eq!(*host.open().await.manifest(), *before);
    }

    #[tokio::test]
    async fn downgrade_record_removes_only_the_entries_without_contents() {
        let range = |name: &str, bare: bool| walgit_proto::v1::ContentRange {
            name: name.into(),
            content_from: if bare {
                String::new()
            } else {
                blob(9).to_string()
            },
            fetched: blob(8).to_string(),
            remote: "https://git.example/r.git".into(),
            no_contents: bare,
            more_starts: Vec::new(),
        };
        for (blobs, version) in [(all_blobs(), 2), (vec![blob(EXCLUDED)], 1)] {
            let mut record = absent_record(&blobs);
            record.ranges = vec![range("refs/heads/a", true), range("refs/heads/b", false)];
            let (store, host) = with_record(Some(record.clone())).await;
            let handle = host.open().await;
            let before = handle.manifest();
            let refs = handle.local().refs().unwrap().refs;
            assert_eq!(stored_record(&handle).await.0, 3);
            let run = async |apply| {
                let mut out = Vec::new();
                let done = downgrade_record(&host.registry, "t/r", apply, &mut out).await;
                done.unwrap();
                String::from_utf8(out).unwrap()
            };
            let out = run(false).await;
            assert!(
                out.contains("refs/heads/a ") && !out.contains("refs/heads/b"),
                "{out}"
            );
            assert_eq!(*host.open().await.manifest(), *before);

            run(true).await;
            let cold = Host::new(store, ContentsConfig::default());
            let handle = cold.open().await;
            record.ranges.remove(0);
            assert_eq!(stored_record(&handle).await, (version, record));
            assert_eq!(handle.manifest().packs, before.packs);
            assert_eq!(handle.local().refs().unwrap().refs, refs);
            assert!(run(true).await.contains("nothing to do"));
        }
    }

    /// A range of `name`. Without `from`, the ref has no contents.
    fn range_of(
        name: &str,
        from: Option<ObjectId>,
        tip: ObjectId,
    ) -> walgit_proto::v1::ContentRange {
        walgit_proto::v1::ContentRange {
            name: name.into(),
            content_from: from.map(|id| id.to_string()).unwrap_or_default(),
            fetched: tip.to_string(),
            remote: "https://git.example/r.git".into(),
            no_contents: from.is_none(),
            more_starts: Vec::new(),
        }
    }

    #[tokio::test]
    async fn downgrade_record_reads_a_changed_record_again() {
        let mut first = absent_record(&[blob(LARGE), blob(EXCLUDED)]);
        first.ranges = vec![range_of("refs/heads/a", None, blob(8))];
        let mut changed = absent_record(&all_blobs());
        changed.ranges = vec![
            range_of("refs/heads/a", None, blob(8)),
            range_of("refs/heads/b", Some(blob(9)), blob(8)),
            range_of("refs/heads/c", None, blob(8)),
        ];
        let newer = changed.clone();
        let run = async |command: Host| command.downgrade().await;
        let (result, writer) = run_beside(first, run, async |handle| {
            publish_record(&handle, newer).await;
        })
        .await;
        let out = result.unwrap();
        assert_eq!(out.matches("refs/heads/a ").count(), 2, "{out}");
        assert_eq!(out.matches("refs/heads/c ").count(), 1, "{out}");
        assert!(out.contains("removed or changed 2 entries"), "{out}");
        // The entry and the ID that the other writer added stay.
        changed.ranges.retain(|range| !range.no_contents);
        assert_eq!(stored_record(&*writer.open().await).await, (2, changed));
    }

    #[tokio::test]
    async fn downgrade_record_works_with_sha256() {
        let id = |n: u8| ObjectId::from_bytes_or_panic(&[n; 32]);
        let mut record = AbsentRecord {
            object_format: "sha256".into(),
            blobs: Arc::new(AbsentSet::from_unsorted(vec![id(LARGE), id(EXCLUDED)])),
            refused: Arc::default(),
            ranges: vec![
                range_of("refs/heads/a", None, id(8)),
                range_of("refs/heads/b", Some(id(9)), id(8)),
            ],
            paths: vec!["docs/**".into()],
        };
        let (store, host) = with_record_of(ObjectFormat::Sha256, Some(record.clone())).await;
        assert_eq!(stored_record(&*host.open().await).await.0, 3);
        let out = host.downgrade().await.unwrap();
        assert!(out.contains(&format!("refs/heads/a {} ", id(8))), "{out}");
        let cold = Host::new(store, ContentsConfig::default());
        record.ranges.remove(0);
        assert_eq!(stored_record(&*cold.open().await).await, (1, record));
    }

    /// Sets a number and one mark as a request does.
    async fn add_marks(handle: &RepoHandle) {
        use walgit_proto::v1::{UnusedBlobs, UnusedBlobsRef, UnusedGroup};
        let marks = UnusedBlobs {
            version: 1,
            object_format: "sha1".into(),
            groups: vec![UnusedGroup {
                unused_at: Some(walgit_proto::time::now()),
                oids: blob(EXCLUDED).as_slice().to_vec().into(),
            }],
        };
        let bytes = marks.encode_to_vec();
        let (key, size) = (
            walgit_proto::keys::unused_blobs_key(&bytes),
            bytes.len() as u64,
        );
        let mode = walgit_store::PutMode::Overwrite;
        let put = handle.store().put_bytes(&key, bytes, mode).await;
        put.unwrap();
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
        assert!(handle.change_manifest(change).await.unwrap());
    }

    /// One command removes a ref without contents, the second start of a range and the marks.
    #[tokio::test]
    async fn downgrade_record_changes_all_kinds_of_new_entries_together() {
        let (store, host) = with_record(None).await;
        let handle = host.open().await;
        let refs = handle.local().refs().unwrap().refs;
        let tip = ObjectId::from_hex(refs[0].oid.as_bytes()).unwrap();
        let mut starts = range_of(&refs[0].name, Some(blob(6)), blob(8));
        starts.more_starts = vec![blob(7).to_string()];
        let mut record = absent_record(&[blob(EXCLUDED)]);
        record.ranges = vec![
            range_of("refs/heads/bare", None, blob(8)),
            starts,
            range_of("refs/heads/one", Some(blob(6)), blob(8)),
        ];
        publish_record(&handle, record.clone()).await;
        add_marks(&handle).await;
        assert_eq!(stored_record(&handle).await.0, 3);

        let out = host.downgrade().await.unwrap();
        assert!(out.contains("removed or changed 2 entries"), "{out}");
        let cold = Host::new(store, ContentsConfig::default());
        let manifest = cold.open().await.manifest();
        assert_eq!((&manifest.unused_blobs, manifest.content_state), (&None, 0));
        record.ranges = vec![
            range_of(&refs[0].name, Some(tip), blob(8)),
            range_of("refs/heads/one", Some(blob(6)), blob(8)),
        ];
        assert_eq!(stored_record(&*cold.open().await).await, (1, record));
        assert!(host.downgrade().await.unwrap().contains("nothing to do"));
    }

    #[tokio::test]
    async fn downgrade_record_removes_the_starts_the_marks_and_the_number() {
        let range = |name: &str, starts: &[u8]| ContentRange {
            name: name.into(),
            content_from: blob(starts[0]).to_string(),
            fetched: blob(8).to_string(),
            remote: "https://git.example/r.git".into(),
            no_contents: false,
            more_starts: starts[1..].iter().map(|n| blob(*n).to_string()).collect(),
        };
        let (store, host) = with_record(None).await;
        let handle = host.open().await;
        let refs = handle.local().refs().unwrap().refs;
        let (main, tip) = (refs[0].name.as_str(), &refs[0].oid);
        let gone = "refs/heads/gone";
        let mut record = absent_record(&[blob(EXCLUDED)]);
        record.ranges = vec![
            range(gone, &[6, 7]),
            range(main, &[6, 7]),
            range("refs/heads/one", &[6]),
        ];
        publish_record(&handle, record.clone()).await;
        assert_eq!(stored_record(&handle).await.0, 3);
        let run = async |apply| {
            let mut out = Vec::new();
            let done = downgrade_record(&host.registry, "t/r", apply, &mut out).await;
            done.unwrap();
            String::from_utf8(out).unwrap()
        };

        add_marks(&handle).await;
        let before = host.open().await.manifest();
        let out = run(false).await;
        assert!(out.contains("1 marks") && out.contains(gone), "{out}");
        assert_eq!(*host.open().await.manifest(), *before);

        run(true).await;
        let cold = Host::new(store, ContentsConfig::default());
        let manifest = cold.open().await.manifest();
        assert_eq!((&manifest.unused_blobs, manifest.content_state), (&None, 0));
        assert_eq!(manifest.head_seq, before.head_seq + 1, "one log entry");
        record.ranges.remove(0);
        record.ranges[0].content_from.clone_from(tip);
        record.ranges[0].more_starts.clear();
        assert_eq!(stored_record(&*cold.open().await).await, (1, record));
        assert!(run(true).await.contains("nothing to do"));

        // Without a range to change, no log entry is necessary.
        let handle = host.open().await;
        add_marks(&handle).await;
        assert!(run(false).await.contains("no change"));
        assert!(host.open().await.manifest().unused_blobs.is_some());
        assert!(run(true).await.contains("removed the marks"));
        let after = host.open().await.manifest();
        assert_eq!((&after.unused_blobs, after.content_state), (&None, 0));
        assert_eq!(after.head_seq, manifest.head_seq);

        // The older version drops the end time of a pack, so the last line must say it.
        let retire = |purged| {
            handle.change_manifest(move |m| {
                m.retired_packs = vec![walgit_proto::v1::RetiredPack {
                    checksum: "ab".repeat(20),
                    delete_after: Some(walgit_proto::time::now()),
                    purged,
                    ..Default::default()
                }];
                true
            })
        };
        retire(false).await.unwrap();
        let out = run(true).await;
        let last = out.lines().last().unwrap();
        assert!(
            last.contains("nothing to do") && last.contains("wait for"),
            "{out}"
        );
        retire(true).await.unwrap();
        let out = run(true).await;
        assert!(
            out.contains("nothing to do") && !out.contains("wait for them"),
            "{out}"
        );
    }

    #[tokio::test]
    async fn drop_refusals_without_a_refused_content_has_no_work() {
        for record in [None, Some(absent_record(&[blob(EXCLUDED)]))] {
            let (_, host) = with_record(record).await;
            let before = host.open().await.manifest();
            let out = host.run(true).await.unwrap();
            assert!(out.contains("nothing to do"), "{out}");
            assert_eq!(*host.open().await.manifest(), *before);
        }
    }

    /// Runs the command on another host. `change` lands after the command read the
    /// repository and before its CAS.
    async fn run_with_change(
        first: &[ObjectId],
        change: impl AsyncFnOnce(Arc<RepoHandle>),
    ) -> (Result<String>, Host) {
        let run = async |command: Host| command.run(true).await;
        run_beside(absent_record(first), run, change).await
    }

    async fn run_beside(
        first: AbsentRecord,
        run: impl AsyncFnOnce(Host) -> Result<String>,
        change: impl AsyncFnOnce(Arc<RepoHandle>),
    ) -> (Result<String>, Host) {
        let (store, writer) = with_record(Some(first)).await;
        let link = walgit_store::fault::FaultStore::new(store, "command", 1);
        let command = Host::new(link.clone(), ContentsConfig::default());
        command.open().await;
        let gate = link.gate_next("put", walgit_proto::keys::MANIFEST);
        let between = async {
            gate.entered().await;
            change(writer.open().await).await;
            gate.release();
        };
        let both = async { tokio::join!(run(command), between) };
        let limit = std::time::Duration::from_secs(30);
        let (result, ()) = tokio::time::timeout(limit, both).await.unwrap();
        (result, writer)
    }

    #[tokio::test]
    async fn drop_refusals_reads_a_changed_record_again() {
        let first = [blob(LARGE), blob(EXCLUDED)];
        let (result, writer) = run_with_change(&first, async |handle| {
            publish_record(&handle, absent_record(&all_blobs())).await;
        })
        .await;
        let out = result.unwrap();
        // The first list, then the complete list of the new record.
        assert_eq!(out.matches(&line_of(LARGE)).count(), 2, "{out}");
        assert_eq!(out.matches(&line_of(BINARY)).count(), 1, "{out}");
        let handle = writer.open().await;
        let (version, record) = stored_record(&handle).await;
        assert_eq!((version, record.blobs.len()), (1, 3));
        assert!(record.refused.is_empty());
    }

    #[tokio::test]
    async fn drop_refusals_counts_a_content_that_arrived() {
        // The ID of the content "late\n".
        let late = ObjectId::from_hex(b"7f39ac4c6e16534411f5d94b2c7b32c8d12e0dd2").unwrap();
        let first = [blob(LARGE), blob(EXCLUDED), late];
        let (result, writer) = run_with_change(&first, async |handle| {
            let pushed = push_file(&handle, "late\n", Some(absent_record(&first))).await;
            assert_eq!(pushed, late);
        })
        .await;
        let out = result.unwrap();
        assert!(out.contains("; 1 contents arrived in a pack\n"), "{out}");
        let handle = writer.open().await;
        let (version, record) = stored_record(&handle).await;
        assert_eq!((version, record.blobs.len()), (1, 2));

        // The same record without an ID whose content is in no pack.
        let seq = handle.manifest().absent_blobs.as_ref().unwrap().seq;
        let seen = BTreeSet::from([blob(BINARY)]);
        let error = verify_record(&handle, seq, &record, &seen).await;
        let error = error.unwrap_err().to_string();
        assert!(
            error.contains("1 IDs whose content is in no pack"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn drop_refusals_stops_if_the_rule_comes_on() {
        let (result, writer) = run_with_change(&all_blobs(), async |handle| {
            handle.publish_settings(RULE, "t", "on").await.unwrap();
        })
        .await;
        let error = result.unwrap_err().to_string();
        assert!(error.contains("t/r has a contents rule"), "{error}");
        let handle = writer.open().await;
        let (version, record) = stored_record(&handle).await;
        assert_eq!((version, record), (2, absent_record(&all_blobs())));
    }
}
