//! A push to a repository with an absent-blob record (D50) or a contents rule.
//!
//! The received pack stays in a private directory until all checks pass. The serving
//! copy and the store get only the filtered pack. Its record lands in the same CAS.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gix_hash::ObjectId;
use tokio::io::AsyncRead;
use tracing::Instrument;
use walgit_config::{Config, ContentsConfig};
use walgit_git::content_rule::{ContentRule, PathList, select_contents};
use walgit_git::content_test::{RefusalReason, Refusals};
use walgit_git::live_packs::{LivePack, live_packs};
use walgit_git::push_filter::{PushScratch, PushSelection, ReceivedPack, in_live_packs};
use walgit_git::receive::ReceiveCaps;
use walgit_git::stop::{pause, stoppable, task_failed};
use walgit_git::stored_contents::objects_of_tips;
use walgit_git::{
    AbsentMode, AbsentSet, GitError, IngestOptions, LocalRepo, RefSnapshotData, RefView,
};
use walgit_proto::v1::{Manifest, RefTransaction};
use walgit_store::util::backoff;
use walgit_wal::{AbsentRecord, AbsentUpdate, MarkedSet, Needs, ReadGuard, RepoHandle, WalError};

use crate::AppState;
use crate::auth::Principal;
use crate::error::ApiError;
use crate::needed_contents::{needs_of, starts_in_history};
use crate::policy::{self, Eval, RefOp};
use crate::smart::{build_report, push_meta, refusal_report, wal_err};

/// Each lost attempt needs one change of the record by another writer. Also the limit of
/// the syncs for a live pack that is not on the host.
const MAX_ATTEMPTS: u32 = 10;
/// IDs in the text of one refusal.
const MAX_NAMED: usize = 20;

pub(crate) const CHANGED: &str = "the repository changed during the push; push again";

const WALK_LIMIT: &str = "the walk through the trees of the push reached the time limit";
const TEST_LIMIT: &str = "the test of the contents of the push reached the time limit";

/// Parent of the private directories. No owner name can start with a dot.
pub fn push_dir(cfg: &Config) -> PathBuf {
    cfg.cache.dir.join(".push")
}

/// Why a push ends without a publish.
enum Stop {
    /// The label of the counter, and the text for each ref.
    Refused(&'static str, String),
    Failed(ApiError),
}

impl From<ApiError> for Stop {
    fn from(e: ApiError) -> Self {
        Self::Failed(e)
    }
}

fn internal(e: GitError) -> Stop {
    Stop::Failed(ApiError::Internal(format!("push filter: {e}")))
}

fn disconnected(e: GitError) -> Stop {
    match e {
        GitError::TimeLimit => Stop::Refused("time_limit", WALK_LIMIT.into()),
        e => Stop::Refused("connectivity", format!("connectivity: {e}")),
    }
}

fn untested(e: GitError) -> Stop {
    match e {
        GitError::TimeLimit => Stop::Refused("time_limit", TEST_LIMIT.into()),
        e => Stop::Refused("connectivity", format!("test of the contents: {e}")),
    }
}

/// The results of the content test, which stay correct while the rule stays.
#[derive(Default)]
struct Tested {
    config: Arc<ContentsConfig>,
    rule: ContentRule,
    ids: HashSet<ObjectId>,
    refused: Refusals,
}

/// The number of contents that a publish refuses for the first time.
#[derive(Default)]
pub(crate) struct NewRefusals(BTreeMap<RefusalReason, u64>);

impl NewRefusals {
    pub(crate) fn of(old: &Refusals, new: &Refusals) -> Self {
        let mut counts = BTreeMap::new();
        for (_, refusal) in new.iter().filter(|(id, _)| !old.contains_key(*id)) {
            *counts.entry(refusal.reason).or_default() += 1;
        }
        Self(counts)
    }

    pub(crate) fn total(&self) -> u64 {
        self.0.values().sum()
    }

    /// Call it after the publish.
    pub(crate) fn count(&self) {
        for (reason, count) in &self.0 {
            metrics::counter!("walgit_contents_refused_total", "reason" => reason.as_str())
                .increment(*count);
        }
    }
}

fn object_id(hex: &str) -> Result<ObjectId, Stop> {
    ObjectId::from_hex(hex.as_bytes())
        .map_err(|e| Stop::Refused("connectivity", format!("connectivity: {e}")))
}

/// What the repository knows about contents at the manifest of one attempt.
#[derive(Clone, Copy)]
struct KnownContents<'a> {
    record: &'a AbsentRecord,
    marks: Option<&'a MarkedSet>,
}

struct Push<'a> {
    st: &'a AppState,
    handle: &'a Arc<RepoHandle>,
    txn: &'a RefTransaction,
    caps: &'a ReceiveCaps,
    principal: &'a Principal,
    request_id: &'a Option<String>,
}

/// One state of the repository. The guard keeps the files of `packs` in their place.
struct Live<'a> {
    guard: ReadGuard<'a>,
    manifest: Arc<Manifest>,
    refs: Arc<RefSnapshotData>,
    packs: Vec<LivePack>,
}

/// Everything after the sync for a repository with a record or a contents rule. The
/// arguments and the result are those of `receive_pack_process`.
pub(crate) async fn process(
    st: &AppState,
    handle: &Arc<RepoHandle>,
    guard: ReadGuard<'_>,
    txn: RefTransaction,
    caps: ReceiveCaps,
    pack_reader: Box<dyn AsyncRead + Unpin + Send>,
    principal: &Principal,
    request_id: Option<String>,
) -> Result<Vec<u8>, ApiError> {
    let push = Push {
        st,
        handle,
        txn: &txn,
        caps: &caps,
        principal,
        request_id: &request_id,
    };
    match push.run(guard, pack_reader).await {
        Ok(report) => Ok(report),
        Err(Stop::Failed(e)) => Err(e),
        Err(Stop::Refused(reason, text)) => {
            // A line break ends the report line of a ref.
            let text = text.trim().replace(['\r', '\n'], " ");
            tracing::warn!(repo = %handle.id(), reason, error = %text, "receive-pack refused");
            metrics::counter!("walgit_push_refused_total", "reason" => reason).increment(1);
            Ok(refusal_report(&caps, &txn, &text).await)
        }
    }
}

impl<'a> Push<'a> {
    async fn run(
        &self,
        guard: ReadGuard<'a>,
        pack_reader: Box<dyn AsyncRead + Unpin + Send>,
    ) -> Result<Vec<u8>, Stop> {
        let started = Instant::now();
        let cfg = &self.st.cfg;
        let local = self.handle.local();
        let parent = push_dir(cfg);
        // For the bases of a thin pack. The checks use the state of their attempt.
        let Live { guard, packs, .. } = self.live(guard).await?;
        let scratch = PushScratch::create(&parent, &cfg.git.binary, local, packs);
        let scratch = scratch.await.map_err(internal)?;
        let opts = IngestOptions {
            fsck: cfg.wal.fsck_objects,
            max_bytes: Some(cfg.server.max_push_bytes.as_u64()),
            // A client can have an advertisement from before the record or the rule.
            thin: true,
        };
        let mut received = scratch
            .receive(pack_reader, opts)
            .instrument(tracing::info_span!("receive.ingest"))
            .await
            .map_err(|e| Stop::Refused("unpack", format!("unpack failed: {e}")))?;

        // One limit for the walks of all attempts. A limit without an end is no limit.
        let deadline = Instant::now().checked_add(cfg.content_fetch.timeout);
        let mut first = Some(guard);
        let mut last = None;
        let mut tested = Tested::default();
        let mut start: Option<(u64, Arc<AbsentSet>)> = None;
        for attempt in 1..=MAX_ATTEMPTS {
            let guard = if let Some(guard) = first.take() {
                guard
            } else {
                let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
                tokio::time::sleep(wait).await;
                let _sync = pause();
                self.handle.sync().await.map_err(wal_err)?
            };
            // Also in the first attempt, because the upload can take minutes.
            let Live {
                guard,
                manifest,
                refs,
                packs,
            } = self.live(guard).await?;
            let checksums = packs.iter().map(|pack| pack.checksum).collect();
            let present = Arc::clone(&refs);
            let opened = scratch.reopen(&mut received, refs, packs);
            opened.await.map_err(internal)?;
            let record = self.handle.load_absent(&manifest).await.map_err(wal_err)?;
            let record = record.unwrap_or_else(|| {
                Arc::new(AbsentRecord {
                    object_format: manifest.object_format.clone(),
                    blobs: Arc::default(),
                    refused: Arc::default(),
                    ranges: Vec::new(),
                    paths: Vec::new(),
                })
            });
            let record = without_stale_ranges(record, self.txn, &present);
            let marks = self.handle.load_unused(&manifest).await.map_err(wal_err)?;
            let known_contents = KnownContents {
                record: &record,
                marks: marks.as_deref(),
            };
            let (base, known) =
                start.get_or_insert_with(|| (manifest.revision, Arc::clone(&record.blobs)));
            let deleted = manifest.absent_blobs.as_ref();
            let deleted = deleted.is_some_and(|record| record.deleted_revision > *base);
            let config = self.handle.contents_for(&manifest).map_err(wal_err)?;
            if tested.config != config {
                tested = Tested {
                    rule: ContentRule::parse(&config).map_err(internal)?,
                    config: Arc::clone(&config),
                    ..Tested::default()
                };
            }
            let paths = PathList::parse(&record.paths).map_err(internal)?;
            let paths = tested.rule.paths_with(&paths);

            let Eval {
                publish: txn,
                mut per_ref,
            } = self.evaluate(&received.view).await?;
            if txn.updates.is_empty() {
                return Ok(build_report(self.caps, Ok(()), &per_ref).await);
            }
            let mut selected = self
                .select(
                    &scratch,
                    &received,
                    known_contents,
                    &paths,
                    &txn,
                    &tested,
                    deadline,
                )
                .instrument(tracing::info_span!("receive.select"))
                .await?;
            // Before the check of the special files: the store does not get a refused one.
            let refused = self
                .test(&scratch, &received, &mut selected, &mut tested, deadline)
                .instrument(tracing::info_span!("receive.contents"))
                .await?;
            if cfg.wal.fsck_objects {
                let refusal = scratch.check_special(&received, &selected.special).await;
                if let Some(e) = refusal.map_err(internal)? {
                    return Err(Stop::Refused("unpack", format!("unpack failed: {e}")));
                }
            }
            let after = After {
                record: &record,
                selected: &selected,
                refused,
                paths: &paths,
                txn: &txn,
                deadline,
            };
            // The contents that went away after the first attempt, not by this push.
            let mut lost = Vec::new();
            if deleted {
                let own = |id: &ObjectId| {
                    known.contains(id)
                        || after.refused.contains_key(id)
                        || selected.excluded.contains(id)
                };
                let absent = record.blobs.as_slice().iter();
                lost.extend(absent.filter(|id| !own(id)).copied());
            }
            let next = self.next_record(&scratch, &received, checksums, after);
            let next = next.await?;
            let needs = if deleted || manifest.unused_blobs.is_some() {
                let needs = self.needs(&scratch, &received, &next, &selected, &paths, &txn);
                let needs = needs.await?;
                // The client can rely on a content that it did not send.
                lost.retain(|id| next.blobs.contains(id));
                match &needs {
                    Needs::Ids(ids) => lost.retain(|id| ids.contains(id)),
                    _ if lost.is_empty() => {}
                    _ => return Err(Stop::Refused("absent_conflict", CHANGED.into())),
                }
                if !lost.is_empty() {
                    let lost: Vec<_> = lost.iter().collect();
                    return Err(Stop::Refused("absent_content", missing_text(&lost)));
                }
                needs
            } else {
                // A mark after this manifest is a conflict.
                Needs::Ids(Arc::default())
            };
            let excluded = selected.excluded.len();
            let kept = selected.keep.len();
            let filtered = scratch
                .filter(&received, selected.keep, last.take())
                .instrument(tracing::info_span!("receive.filter"))
                .await
                .map_err(internal)?;
            // The walk sees what the store gets, not what the client sent.
            filtered
                .view
                .check_connectivity_with_async(
                    new_tips(&txn)?,
                    true,
                    AbsentMode::Permit(Arc::clone(&next.blobs)),
                    deadline,
                )
                .instrument(tracing::info_span!("receive.connectivity"))
                .await
                .map_err(disconnected)?;
            // The publisher gives it to the serving copy after the CAS.
            let pack = filtered.pack().cloned();
            let result_bytes = pack.as_ref().map_or(0, |pack| pack.pack_size);
            // It reads the packs, so it comes before the release of the guard.
            let txn = filtered.view.fill_peeled_async(txn).await;
            let txn = txn.map_err(internal)?;
            // A guard that stays blocks no publish, but it delays the delete of replaced packs.
            drop(guard);

            let meta = push_meta(self.caps, self.principal, &txn, self.request_id);
            let old = record.blobs.as_slice().iter();
            let kept_names = old.filter(|id| next.blobs.contains(id)).count();
            let absent_added = next.blobs.len() - kept_names;
            let new_refused = NewRefusals::of(&record.refused, &next.refused);
            // All are off only if the rule or the marks went away during the push.
            let marked = manifest.unused_blobs.is_some();
            let plain = manifest.absent_blobs.is_none() && !config.is_on() && !marked;
            let update = AbsentUpdate::new(&manifest, next).tested(config);
            let update = update.needing(needs);
            // To the end of this attempt: only the CAS decides about the result.
            let _publish = pause();
            let publish = async {
                if plain {
                    let base = Some(manifest.revision);
                    let publish = self.handle.publish_push_synced(pack, txn, meta, base);
                    publish.await
                } else {
                    let publish = self
                        .handle
                        .publish_push_with_absent(pack, txn, meta, update, true);
                    publish.await
                }
            };
            let published = publish
                .instrument(tracing::info_span!("receive.publish"))
                .await;
            let published = match published {
                Ok(published) => published,
                Err(WalError::AbsentConflict) => {
                    last = Some(filtered);
                    continue;
                }
                Err(e) => {
                    tracing::error!(error = ?e, "receive-pack publish failed");
                    return Err(wal_err(e).into());
                }
            };
            new_refused.count();
            tracing::info!(
                repo = %self.handle.id(),
                seq = published.seq,
                attempts = attempt,
                received_objects = received.sent().len(),
                kept_objects = kept,
                excluded,
                absent_added,
                received_bytes = received.received_bytes,
                result_bytes,
                ms = started.elapsed().as_millis() as u64,
                refused = new_refused.total(),
                "receive-pack filtered"
            );
            for (name, result) in published.per_ref {
                let result = result.map_err(|e| e.to_string());
                if let Some(slot) = per_ref.iter_mut().find(|(known, _)| *known == name) {
                    slot.1 = result;
                }
            }
            return Ok(build_report(self.caps, Ok(()), &per_ref).await);
        }
        Err(Stop::Refused("absent_conflict", CHANGED.into()))
    }

    /// The refs, the manifest and its packs. Another request can bring a manifest whose
    /// packs are not here yet: then this syncs again.
    async fn live(&self, mut guard: ReadGuard<'a>) -> Result<Live<'a>, Stop> {
        let mut attempt = 1;
        loop {
            self.check_host()?;
            let state = self.handle.refs_and_manifest().await;
            let (refs, manifest) = state.map_err(wal_err)?;
            let (repo, named) = (self.handle.local().clone(), Arc::clone(&manifest));
            let found = {
                let _found = pause();
                let found = tokio::task::spawn_blocking(move || live_packs(&repo, &named.packs));
                found
                    .await
                    .map_err(|e| ApiError::Internal(format!("live packs: {}", task_failed(e))))?
            };
            match found {
                Ok(packs) => {
                    return Ok(Live {
                        guard,
                        manifest,
                        refs,
                        packs,
                    });
                }
                Err(GitError::AbsentPack { .. }) if attempt < MAX_ATTEMPTS => {}
                Err(e) => return Err(internal(e)),
            }
            attempt += 1;
            // A guard delays the delete of replaced packs.
            drop(guard);
            let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
            tokio::time::sleep(wait).await;
            guard = {
                let _sync = pause();
                self.handle.sync().await.map_err(wal_err)?
            };
        }
    }

    /// The checks need the objects and the index of each live pack.
    fn check_host(&self) -> Result<(), Stop> {
        if self.handle.remote_served().is_empty() {
            return Ok(());
        }
        let text = format!(
            "walgit: this host cannot hold {}'s serving copy; push to a host that can",
            self.handle.id()
        );
        Err(Stop::Refused("wrong_host", text))
    }

    /// The ref policy for all updates of the push. `view` has the new commits.
    async fn evaluate(&self, view: &LocalRepo) -> Result<Eval, Stop> {
        let policy = policy::load(self.handle.store())
            .await
            .map_err(|e| ApiError::Internal(format!("load policy: {e}")))?;
        let baseline = self.st.policy_baseline.as_ref();
        let mut forces = HashSet::new();
        if policy::needs_force_check(baseline, &policy) {
            for u in &self.txn.updates {
                if policy::classify(&u.old_oid, &u.new_oid) == RefOp::Update
                    && !matches!(view.is_ancestor(&u.old_oid, &u.new_oid).await, Ok(true))
                {
                    forces.insert(u.name.as_str());
                }
            }
        }
        let is_force = |u: &walgit_proto::v1::RefUpdate| forces.contains(u.name.as_str());
        Ok(policy::evaluate(
            baseline,
            &policy,
            &self.principal.name,
            self.txn,
            is_force,
        ))
    }

    /// The objects and the contents of the permitted updates.
    async fn select(
        &self,
        scratch: &Arc<PushScratch>,
        received: &ReceivedPack,
        KnownContents { record, marks }: KnownContents<'_>,
        paths: &PathList,
        txn: &RefTransaction,
        tested: &Tested,
        deadline: Option<Instant>,
    ) -> Result<PushSelection, Stop> {
        let selected = scratch.select(received, new_tips(txn)?, paths.clone(), deadline);
        let selected = match selected.await {
            Ok(selected) => selected,
            Err(e) => {
                if let GitError::MissingObject { oid } = &e
                    && let Ok(id) = ObjectId::from_hex(oid.as_bytes())
                    && let Some(refusal) = record.refused.get(&id)
                {
                    let tip = scratch.tip_of_absent(received, new_tips(txn)?, id);
                    if let Some(tip) = tip.await.map_err(internal)? {
                        return Err(refused_tip(txn, &tip, &id, refusal.reason));
                    }
                }
                return Err(disconnected(e));
            }
        };
        let blob_tips = selected.blob_tips;
        let mut keep = selected.keep;
        let mut required = selected.required.as_slice().to_vec();
        let mut excluded = selected.excluded.as_slice().to_vec();
        let mut special = selected.special;

        // A range needs the contents of all its commits, also of those that are not new.
        for u in txn.updates.iter().filter(|u| !u.new_oid.is_empty()) {
            let range = record.ranges.iter().find(|r| r.name == u.name);
            let Some(range) = range.filter(|range| !range.no_contents) else {
                continue;
            };
            let view = &received.view;
            // A start that only the new commits have can take unchanged files from a commit
            // without contents, so then the old commit is not sufficient.
            let mut grows = !u.old_oid.is_empty();
            for start in range.starts() {
                grows = grows && matches!(view.is_ancestor(start, &u.old_oid).await, Ok(true));
            }
            let from = if grows {
                vec![object_id(&u.old_oid)?]
            } else {
                range.starts().map(object_id).collect::<Result<_, _>>()?
            };
            let tip = object_id(&u.new_oid)?;
            let (directory, git_dir) = (Arc::clone(scratch), view.path().to_path_buf());
            let paths = paths.clone();
            let range = stoppable(deadline, move |stop| {
                let _directory = directory;
                select_contents(&git_dir, &from, &tip, &paths, stop)
            })
            .await
            .map_err(disconnected)?;
            // The new entries of the push do not have to name such a content.
            let sent = received.sent().iter();
            keep.extend(sent.filter(|id| range.required.contains(id)));
            required.extend(range.required.as_slice());
            excluded.extend(range.excluded.as_slice());
            special.extend(range.special);
        }
        // The repository can know the commits of a sent content without this content, or with
        // a mark on it. The client relies on what it sent, so the mark must go.
        let rule = &tested.rule;
        let known: HashSet<ObjectId> = required.iter().copied().collect();
        let sent = received.sent().iter().copied();
        let marked = |id: &ObjectId| marks.is_some_and(|marks| marks.unused_at(id).is_some());
        let sent = sent.filter(|id| record.blobs.contains(id) || marked(id));
        let sent = sent.filter(|id| !known.contains(id));
        let sent = sent.filter(|id| {
            record
                .refused
                .get(id)
                .is_none_or(|r| !rule.still_refuses(r))
        });
        let found = scratch
            .permitted_in_history(
                received,
                new_tips(txn)?,
                sent.collect(),
                paths.clone(),
                deadline,
            )
            .await
            .map_err(disconnected)?;
        // A live pack has each marked content.
        let absent = found.0.as_slice().iter();
        keep.extend(absent.filter(|id| record.blobs.contains(id)));
        required.extend(found.0.as_slice());
        special.extend(found.1);
        keep.sort_unstable();
        keep.dedup();
        special.retain(|(id, _)| keep.binary_search(id).is_ok());
        let required = AbsentSet::from_unsorted(required);
        excluded.retain(|id| !required.contains(id));
        Ok(PushSelection {
            keep,
            required,
            excluded: AbsentSet::from_unsorted(excluded),
            special,
            blob_tips,
        })
    }

    /// Tests the blobs that the store would get, and takes out the refused ones.
    async fn test(
        &self,
        scratch: &Arc<PushScratch>,
        received: &ReceivedPack,
        selected: &mut PushSelection,
        tested: &mut Tested,
        deadline: Option<Instant>,
    ) -> Result<Refusals, Stop> {
        if !tested.rule.tests_contents() {
            return Ok(Refusals::new());
        }
        let blobs = selected.keep.iter();
        let blobs = blobs.filter(|id| selected.required.contains(id));
        let new = blobs.filter(|id| !tested.ids.contains(*id));
        let new: Vec<ObjectId> = new.copied().collect();
        if !new.is_empty() {
            let started = Instant::now();
            let refused = scratch.refused(received, new.clone(), tested.rule.clone(), deadline);
            let refused = refused.await.map_err(untested)?;
            tracing::info!(
                repo = %self.handle.id(),
                tested = new.len(),
                refused = refused.len(),
                ms = started.elapsed().as_millis() as u64,
                "receive-pack tested the contents"
            );
            tested.ids.extend(new);
            tested.refused.extend(refused);
        }
        let refused = tested.refused.iter();
        let refused = refused.filter(|(id, _)| selected.keep.binary_search(id).is_ok());
        let refused: Refusals = refused.map(|(id, refusal)| (*id, *refusal)).collect();
        selected.keep.retain(|id| !refused.contains_key(id));
        selected.special.retain(|(id, _)| !refused.contains_key(id));
        Ok(refused)
    }

    /// The record after the push. A required content that neither the push nor a live
    /// pack has is an error, except if the repository already accepted that it is absent.
    async fn next_record(
        &self,
        scratch: &Arc<PushScratch>,
        received: &ReceivedPack,
        live: Vec<ObjectId>,
        after: After<'_>,
    ) -> Result<AbsentRecord, Stop> {
        let (record, selected) = (after.record, after.selected);
        let kept = |id: &ObjectId| selected.keep.binary_search(id).is_ok();
        let required = selected.required.as_slice().iter();
        let not_kept: Vec<ObjectId> = required.filter(|id| !kept(id)).copied().collect();
        let excluded = selected.excluded.as_slice();
        let ids = not_kept.iter().chain(excluded).copied().collect();
        // The view of the received pack also has the excluded blobs that the client sent.
        let stored = in_live_packs(self.handle.local(), live, ids);
        let stored = stored.await.map_err(internal)?;

        let not_stored = not_kept.iter().filter(|id| !stored.contains(id));
        let not_stored: AbsentSet = AbsentSet::from_unsorted(not_stored.copied().collect());
        let refusal = |id: &ObjectId| after.refused.get(id).or_else(|| record.refused.get(id));
        for (tip, id) in &selected.blob_tips {
            if let Some(refusal) = refusal(id).filter(|_| not_stored.contains(id)) {
                return Err(refused_tip(after.txn, tip, id, refusal.reason));
            }
        }
        let missing = not_stored.as_slice().iter();
        let mut missing: Vec<&ObjectId> = missing.filter(|id| refusal(id).is_none()).collect();
        if !missing.is_empty() && missing.iter().all(|id| record.blobs.contains(id)) {
            let before = self.needed_before(scratch, received, &after).await?;
            missing.retain(|id| !before.contains(*id));
        }
        if !missing.is_empty() {
            return Err(Stop::Refused("absent_content", missing_text(&missing)));
        }
        let old = record.blobs.as_slice().iter();
        let stay = old.filter(|id| !selected.required.contains(id) || not_stored.contains(id));
        let new = excluded.iter().filter(|id| !stored.contains(id));
        let new_refused = after.refused.iter().filter(|(id, _)| !stored.contains(id));
        let new = new.chain(new_refused.clone().map(|(id, _)| id));
        let blobs = AbsentSet::from_unsorted(stay.chain(new).copied().collect());
        let mut refused = Arc::clone(&record.refused);
        let new_refused: Refusals = new_refused.map(|(id, refusal)| (*id, *refusal)).collect();
        if !new_refused.is_empty() {
            Arc::make_mut(&mut refused).extend(new_refused);
        }
        let record = AbsentRecord {
            refused,
            ..record.clone()
        };
        Ok(record.with_blobs(blobs))
    }

    /// The contents that the refs of the push need after it. The refs that do not change
    /// need theirs also before it, so these have no mark.
    async fn needs(
        &self,
        scratch: &Arc<PushScratch>,
        received: &ReceivedPack,
        next: &AbsentRecord,
        selected: &PushSelection,
        paths: &PathList,
        txn: &RefTransaction,
    ) -> Result<Needs, Stop> {
        let ranges: HashMap<_, _> = next.ranges.iter().map(|r| (r.name.as_str(), r)).collect();
        let (mut ranged, mut complete) = (Vec::new(), Vec::new());
        for u in txn.updates.iter().filter(|u| !u.new_oid.is_empty()) {
            let tip = object_id(&u.new_oid)?;
            match ranges.get(u.name.as_str()) {
                Some(range) => {
                    let starts = range.starts().map(object_id);
                    ranged.push((tip, starts.collect::<Result<Vec<_>, _>>()?));
                }
                None => complete.push(tip),
            }
        }
        let present = received.view.refs().map_err(internal)?;
        let known = present.refs.iter();
        let known = known.filter(|r| !ranges.contains_key(r.name.as_str()));
        let known = known.map(|r| object_id(&r.oid));
        let known = known.collect::<Result<Vec<_>, _>>()?;

        let (directory, git_dir) = (Arc::clone(scratch), received.view.path().to_path_buf());
        let (absent, paths) = (Arc::clone(&next.blobs), paths.clone());
        let mut needed = selected.required.as_slice().to_vec();
        let needs = needs_of(move |stop| {
            let _directory = directory;
            for (tip, starts) in ranged {
                // After a force push, the tip can take files from a commit outside its range.
                if !starts.is_empty() && !starts_in_history(&git_dir, &starts, &tip, stop)? {
                    let tree = select_contents(&git_dir, &[tip], &tip, &paths, stop)?;
                    needed.extend_from_slice(tree.required.as_slice());
                }
            }
            let objects = objects_of_tips(&git_dir, &complete, &known, &absent, stop)?;
            needed.extend_from_slice(objects.as_slice());
            Ok(AbsentSet::from_unsorted(needed))
        });
        Ok(needs.await)
    }

    /// The contents that the refs of the push already needed before it, by the present
    /// paths. An older list of paths can have excluded some of them, and a push cannot
    /// bring them back: that needs a fetch.
    async fn needed_before(
        &self,
        scratch: &Arc<PushScratch>,
        received: &ReceivedPack,
        after: &After<'_>,
    ) -> Result<HashSet<ObjectId>, Stop> {
        let mut needed = HashSet::new();
        for u in &after.txn.updates {
            if u.old_oid.is_empty() || u.new_oid.is_empty() {
                continue;
            }
            let old = object_id(&u.old_oid)?;
            let range = after.record.ranges.iter().find(|r| r.name == u.name);
            let range = range.filter(|range| !range.no_contents);
            let from = match range {
                Some(range) => range.starts().map(object_id).collect::<Result<_, _>>()?,
                None => vec![old],
            };
            let git_dir = received.view.path().to_path_buf();
            let (directory, paths) = (Arc::clone(scratch), after.paths.clone());
            let before = stoppable(after.deadline, move |stop| {
                let _directory = directory;
                select_contents(&git_dir, &from, &old, &paths, stop)
            });
            match before.await {
                Ok(before) => needed.extend(before.required.as_slice()),
                Err(GitError::TimeLimit) => return Err(disconnected(GitError::TimeLimit)),
                // For example a ref that is not a commit: it permits no absent content.
                Err(e) => tracing::debug!(name = %u.name, error = %e, "no earlier contents"),
            }
        }
        Ok(needed)
    }
}

/// The range of a deleted ref stays until the next fetch. A push that creates this ref again
/// can bring the only copy of its contents, so the range must not apply to it.
fn without_stale_ranges(
    record: Arc<AbsentRecord>,
    txn: &RefTransaction,
    present: &Arc<RefSnapshotData>,
) -> Arc<AbsentRecord> {
    let present = RefView::new(Arc::clone(present));
    let creates = |name: &str| {
        let mut updates = txn.updates.iter();
        updates.any(|u| u.name == name && !u.new_oid.is_empty()) && present.get(name).is_none()
    };
    if !record.ranges.iter().any(|range| creates(&range.name)) {
        return record;
    }
    let mut record = AbsentRecord::clone(&record);
    record.ranges.retain(|range| !creates(&range.name));
    Arc::new(record)
}

/// What [`Push::next_record`] compares.
struct After<'a> {
    record: &'a AbsentRecord,
    selected: &'a PushSelection,
    /// The blobs of the push that failed the test.
    refused: Refusals,
    paths: &'a PathList,
    txn: &'a RefTransaction,
    deadline: Option<Instant>,
}

fn refused_tip(txn: &RefTransaction, tip: &ObjectId, id: &ObjectId, reason: RefusalReason) -> Stop {
    let tip = tip.to_string();
    let update = txn.updates.iter().find(|u| u.new_oid == tip);
    let name = update.map_or(tip.as_str(), |u| u.name.as_str());
    let reason = reason.as_str();
    let text = format!("{name} points to content that the repository refuses: {id} ({reason})");
    Stop::Refused("refused_content", text)
}

fn missing_text(missing: &[&ObjectId]) -> String {
    let named: Vec<String> = missing
        .iter()
        .take(MAX_NAMED)
        .map(ToString::to_string)
        .collect();
    let text = format!("missing content for permitted paths: {}", named.join(", "));
    match missing.len().saturating_sub(MAX_NAMED) {
        0 => text,
        more => format!("{text} (+{more} more)"),
    }
}

/// The new commits of the updates, without the deletes.
fn new_tips(txn: &RefTransaction) -> Result<Vec<ObjectId>, Stop> {
    let updates = txn.updates.iter().filter(|u| !u.new_oid.is_empty());
    updates.map(|u| object_id(&u.new_oid)).collect()
}
