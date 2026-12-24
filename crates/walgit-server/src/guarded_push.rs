//! A push to a repository with an absent-blob record (D50).
//!
//! The received pack stays in a private directory until all checks pass. The serving
//! copy and the store get only the filtered pack. Its record lands in the same CAS.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gix_hash::ObjectId;
use tokio::io::AsyncRead;
use tracing::Instrument;
use walgit_config::Config;
use walgit_git::content_rule::{PathList, select_contents};
use walgit_git::push_filter::{PushScratch, PushSelection, ReceivedPack, in_live_packs};
use walgit_git::receive::ReceiveCaps;
use walgit_git::stop::stoppable;
use walgit_git::{AbsentMode, AbsentSet, GitError, IngestOptions, LocalRepo};
use walgit_proto::v1::{Manifest, PackKind, RefTransaction};
use walgit_store::util::backoff;
use walgit_wal::{AbsentRecord, AbsentUpdate, ReadGuard, RepoHandle, WalError};

use crate::AppState;
use crate::auth::Principal;
use crate::error::ApiError;
use crate::policy::{self, Eval, RefOp};
use crate::smart::{build_report, push_meta, refusal_report, wal_err};

/// Each lost attempt needs one change of the record by another writer.
const MAX_ATTEMPTS: u32 = 10;
/// IDs in the text of one refusal.
const MAX_NAMED: usize = 20;

pub(crate) const CHANGED: &str = "the repository changed during the push; push again";

const WALK_LIMIT: &str = "the walk through the trees of the push reached the time limit";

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

fn object_id(hex: &str) -> Result<ObjectId, Stop> {
    ObjectId::from_hex(hex.as_bytes())
        .map_err(|e| Stop::Refused("connectivity", format!("connectivity: {e}")))
}

struct Push<'a> {
    st: &'a AppState,
    handle: &'a Arc<RepoHandle>,
    txn: &'a RefTransaction,
    caps: &'a ReceiveCaps,
    principal: &'a Principal,
    request_id: &'a Option<String>,
}

/// Everything after the sync for a repository with a record. The arguments and the
/// result are those of `receive_pack_process`.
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

impl Push<'_> {
    async fn run(
        &self,
        guard: ReadGuard<'_>,
        pack_reader: Box<dyn AsyncRead + Unpin + Send>,
    ) -> Result<Vec<u8>, Stop> {
        let started = Instant::now();
        let cfg = &self.st.cfg;
        self.check_host()?;
        let local = self.handle.local();
        let parent = push_dir(cfg);
        let scratch = PushScratch::create(&parent, &cfg.git.binary, local);
        let scratch = scratch.await.map_err(internal)?;
        let opts = IngestOptions {
            fsck: cfg.wal.fsck_objects,
            max_bytes: Some(cfg.server.max_push_bytes.as_u64()),
            // A client can have an advertisement from before the record.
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
        for attempt in 1..=MAX_ATTEMPTS {
            let guard = if let Some(guard) = first.take() {
                guard
            } else {
                let wait = backoff(attempt, Duration::from_millis(50), Duration::from_secs(2));
                tokio::time::sleep(wait).await;
                let guard = self.handle.sync().await.map_err(wal_err)?;
                self.check_host()?;
                scratch.reopen(&mut received).await.map_err(internal)?;
                guard
            };
            let manifest = guard.manifest();
            let record = self.handle.load_absent(&manifest).await.map_err(wal_err)?;
            let record = record
                .ok_or_else(|| ApiError::Internal("the absent-blob record is gone".into()))?;

            let Eval {
                publish: mut txn,
                mut per_ref,
            } = self.evaluate(&received.view).await?;
            if txn.updates.is_empty() {
                return Ok(build_report(self.caps, Ok(()), &per_ref).await);
            }
            let selected = self
                .select(&scratch, &received, &record, &txn, deadline)
                .instrument(tracing::info_span!("receive.select"))
                .await?;
            let next = self.next_record(&manifest, &record, &selected);
            let next = next.await?;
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
            let pack = scratch.install(&filtered).await.map_err(internal)?;
            let result_bytes = pack.as_ref().map_or(0, |pack| pack.pack_size);
            // A guard that stays blocks no publish, but it delays the delete of replaced packs.
            drop(guard);

            local.fill_peeled(&mut txn);
            let meta = push_meta(self.caps, self.principal, &txn, self.request_id);
            let old = record.blobs.as_slice().iter();
            let kept_names = old.filter(|id| next.blobs.contains(id)).count();
            let absent_added = next.blobs.len() - kept_names;
            let update = AbsentUpdate::new(&manifest, next);
            let published = self
                .handle
                .publish_push_with_absent(pack, txn, meta, update, true)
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
                    return Err(ApiError::Internal(format!("publish failed: {e}")).into());
                }
            };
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
        let policy = policy::load(&self.st.store, self.handle.id())
            .await
            .map_err(|e| ApiError::Internal(format!("load policy: {e}")))?;
        let mut forces = HashSet::new();
        if policy.has_protect() {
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
        record: &AbsentRecord,
        txn: &RefTransaction,
        deadline: Option<Instant>,
    ) -> Result<PushSelection, Stop> {
        let paths = PathList::parse(&record.paths).map_err(internal)?;
        let selected = scratch.select(received, new_tips(txn)?, paths.clone(), deadline);
        let selected = selected.await.map_err(disconnected)?;
        let mut keep = selected.keep;
        let mut required = selected.required.as_slice().to_vec();
        let mut excluded = selected.excluded.as_slice().to_vec();

        // A range needs the contents of all its commits, also of those that are not new.
        for u in txn.updates.iter().filter(|u| !u.new_oid.is_empty()) {
            let Some(range) = record.ranges.iter().find(|r| r.name == u.name) else {
                continue;
            };
            let view = &received.view;
            let grows = !u.old_oid.is_empty()
                && matches!(
                    view.is_ancestor(&range.content_from, &u.old_oid).await,
                    Ok(true)
                );
            let from = object_id(if grows {
                &u.old_oid
            } else {
                &range.content_from
            })?;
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
        }
        keep.sort_unstable();
        keep.dedup();
        let required = AbsentSet::from_unsorted(required);
        excluded.retain(|id| !required.contains(id));
        Ok(PushSelection {
            keep,
            required,
            excluded: AbsentSet::from_unsorted(excluded),
        })
    }

    /// The record after the push. A required content that neither the push nor a live
    /// pack has is an error.
    async fn next_record(
        &self,
        manifest: &Manifest,
        record: &AbsentRecord,
        selected: &PushSelection,
    ) -> Result<AbsentRecord, Stop> {
        let kept = |id: &ObjectId| selected.keep.binary_search(id).is_ok();
        let required = selected.required.as_slice().iter();
        let not_kept: Vec<ObjectId> = required.filter(|id| !kept(id)).copied().collect();
        let excluded = selected.excluded.as_slice();
        let ids = not_kept.iter().chain(excluded).copied().collect();
        // The serving copy can also have a pack of a lost push, which the store does not
        // have.
        let stored = in_live_packs(self.handle.local(), live_packs(manifest)?, ids);
        let stored = stored.await.map_err(internal)?;

        let missing: Vec<&ObjectId> = not_kept.iter().filter(|id| !stored.contains(id)).collect();
        if !missing.is_empty() {
            return Err(Stop::Refused("absent_content", missing_text(&missing)));
        }
        let old = record.blobs.as_slice().iter();
        let stay = old.filter(|id| !selected.required.contains(id));
        let new = excluded.iter().filter(|id| !stored.contains(id));
        Ok(AbsentRecord {
            blobs: Arc::new(AbsentSet::from_unsorted(stay.chain(new).copied().collect())),
            ..record.clone()
        })
    }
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

/// The packs that can have a content. A derived history pack has only commits and
/// trees, and its local copy can come later.
fn live_packs(manifest: &Manifest) -> Result<Vec<ObjectId>, Stop> {
    let derived = |p: &walgit_proto::v1::PackRef| {
        p.kind == PackKind::History as i32 && p.pack_groups.is_empty() && !p.derived_from.is_empty()
    };
    let packs = manifest.packs.iter().filter(|p| !derived(p));
    let ids = packs.map(|p| ObjectId::from_hex(p.checksum.as_bytes()));
    let ids: Result<Vec<_>, _> = ids.collect();
    ids.map_err(|e| Stop::Failed(ApiError::Internal(format!("checksum of a live pack: {e}"))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use walgit_proto::v1::PackRef;

    #[test]
    fn only_a_derived_history_pack_without_groups_is_left_out() {
        let pack = |n: u8, kind: PackKind, base: &str, groups: &[&str]| PackRef {
            checksum: format!("{n:02x}").repeat(20),
            kind: kind as i32,
            derived_from: base.into(),
            pack_groups: groups.iter().map(ToString::to_string).collect(),
            ..Default::default()
        };
        let manifest = Manifest {
            packs: vec![
                pack(1, PackKind::Objects, "", &[]),
                pack(2, PackKind::History, "base", &[]),
                pack(3, PackKind::History, "base", &["group"]),
                pack(4, PackKind::History, "", &[]),
                pack(5, PackKind::Objects, "base", &[]),
            ],
            ..Default::default()
        };
        let live = live_packs(&manifest).ok().unwrap();
        let first: Vec<u8> = live.iter().map(|id| id.as_bytes()[0]).collect();
        assert_eq!(first, [1, 3, 4, 5]);
    }
}
