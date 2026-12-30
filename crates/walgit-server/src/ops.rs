//! Repository maintenance operations ("make the repo great"): fsck, compaction,
//! checkpoints, re-materialize. Shared by the background loops
//! (`walgit serve` roles), the CLI, and the web UI's `POST …/ops/{op}` route,
//! which streams the op's log as SSE and records the outcome per instance.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tracing::Instrument;

use prost::Message;
use serde::Serialize;

use walgit_git::content_rule::{ContentRule, PathList, missing_contents, select_contents};
use walgit_git::repair::refs_to;
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::stored_contents::absent_in_targets;
use walgit_git::{AbsentSet, GitError, RefView, RepoId};
use walgit_proto::v1::Manifest;
use walgit_store::ObjectStoreExt;
use walgit_wal::{AbsentRecord, AbsentUpdate, RepoHandle};

use crate::AppState;
use crate::audit_view::AuditView;
use crate::fsck_findings::Findings;
use crate::guarded_push::NewRefusals;

/// Callback that receives human-readable progress lines.
pub type Log<'a> = &'a (dyn Fn(String) + Send + Sync);

pub fn noop_log(_: String) {}

// ---------------------------------------------------------------------------
// Catalogue
// ---------------------------------------------------------------------------

/// Ops the UI can trigger. `id` is the URL segment.
#[derive(Serialize, Clone)]
pub struct OpSpec {
    pub id: &'static str,
    pub label: &'static str,
    pub description: &'static str,
    /// Query parameters the op accepts (documentation for the UI).
    pub params: &'static [&'static str],
    /// Whether this op changes the WAL (everything but fsck/sync is a write).
    pub mutating: bool,
}

/// How many missing oids one `fsck.pb` carries (the repair unit works through them;
/// the next fsck finds whatever is left).
pub const FSCK_MISSING_LIST_MAX: usize = 100_000;

/// How many findings that `git fsck` did not show the audit logs one by one.
const REVEALED_LOG_MAX: usize = 100;

/// Whether a task kind is a maintenance op (the units the D31 maintenance drain
/// waits for; request-driven tasks — sync, prewarm, history-pack install — are not).
pub fn is_op(kind: &str) -> bool {
    kind == crate::base_request::KIND
        || kind == crate::unused_contents::KIND
        || OPS.iter().any(|o| o.id == kind)
}

pub const OPS: &[OpSpec] = &[
    OpSpec {
        id: "fsck",
        label: "fsck",
        description: "git fsck --full --strict on this instance's copy (deep object/connectivity check). \
                      connectivity=1 skips object content checks. Records the verdict at fsck.pb \
                      (missing objects feed the repair unit).",
        params: &["connectivity"],
        mutating: false,
    },
    OpSpec {
        id: "verify-packs",
        label: "Verify packs",
        description: "Read each live pack in the object store and compare it with its checksums. Needs no local \
                      copy. Records the result at pack-checks.pb. due=1 reads only packs that no check read to the end.",
        params: &["due"],
        mutating: false,
    },
    OpSpec {
        id: "repair",
        label: "Repair",
        description: "Fetch the objects the last fsck found missing from upstream.git and publish them \
                      as a pack (COMPACT entry, no ref change).",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "follow",
        label: "Follow upstream",
        description: "Bring the refs in upstream.follow up to upstream.git's now: fetch the delta over this copy's \
                      objects, ingest it like a push, fast-forward only, one PUSH entry (principal=upstream). The \
                      maintaining host runs this every maintenance.follow_interval when a ref moved.",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "rev-index",
        label: "Reverse index",
        description: "Build pack-<sha>.rev for a published pack that has none (git < 2.41 wrote none), upload it \
                      as the side-file and advertise it in the manifest (has_rev). Without it git rebuilds the \
                      reverse index in memory on every pack-objects (a large repository's base: 2.85 s per fetch).",
        params: &["pack"],
        mutating: true,
    },
    OpSpec {
        id: "compact",
        label: "Compact",
        description: "Run one conserving pack lifecycle unit under the per-repository lease. \
                      force=1 ignores fold thresholds. base=1 stores a request for a whole-cut \
                      re-segmentation in the manifest and waits until a unit serves it.",
        params: &["force", "base"],
        mutating: true,
    },
    OpSpec {
        id: "cancel-base",
        label: "Cancel base rebuild",
        description: "End the open base rebuild request without a rebuild. A unit that already runs continues.",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "checkpoint",
        label: "Checkpoint",
        description: "Write a checkpoint (pack set + ref snapshot) at the current head so cold materialize starts from here.",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "expire-packs",
        label: "Expire packs",
        description: "Delete the objects of each retired pack whose end time in the manifest is reached. \
                      Needs no local copy.",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "delete-unused",
        label: "Delete unused contents",
        description: "Write the packs again without the contents that no ref needed for \
                      maintenance.unused_contents_delay. One batch for each run.",
        params: &[],
        mutating: true,
    },
    OpSpec {
        id: "sync",
        label: "Sync",
        description: "Revalidate the manifest and catch this instance's local copy up to the WAL head.",
        params: &[],
        mutating: false,
    },
    OpSpec {
        id: "rematerialize",
        label: "Re-materialize",
        description: "Throw away this instance's local copy and rebuild it from the store (repair).",
        params: &[],
        mutating: false,
    },
];

pub fn spec(id: &str) -> Option<&'static OpSpec> {
    OPS.iter().find(|o| o.id == id)
}

// ---------------------------------------------------------------------------
// Running an op = a walgit_wal task (unique id, (repo, kind) lock, log,
// attachable stream at GET …/tasks/{id})
// ---------------------------------------------------------------------------

pub enum StartError {
    UnknownOp,
    /// The same op is already running here; attach to this task instead.
    AlreadyRunning(Arc<walgit_wal::tasks::TaskState>),
    /// Nothing started, because the state of the repository does not permit it.
    Refused(String),
    /// Nothing started, because of an error of this host or of the store.
    Failed(String),
}

/// Start `op` for `id` on this instance as a background task and return its
/// state (stream it with [`crate::sse::task_stream`]). The op keeps running if
/// every client goes away.
pub async fn start(
    state: Arc<AppState>,
    id: RepoId,
    op: &str,
    params: HashMap<String, String>,
) -> Result<Arc<walgit_wal::tasks::TaskState>, StartError> {
    if op == "compact" && flag(&params, "base") {
        let handle = state.registry.open(&id).await;
        let handle = handle.map_err(|e| StartError::Failed(e.to_string()))?;
        return crate::base_request::start(state, id, &handle, params).await;
    }
    start_unit(state, id, op, params).await
}

/// [`start`] without the observer of a base rebuild request, which uses this function.
pub(crate) async fn start_unit(
    state: Arc<AppState>,
    id: RepoId,
    op: &str,
    params: HashMap<String, String>,
) -> Result<Arc<walgit_wal::tasks::TaskState>, StartError> {
    let spec = spec(op).ok_or(StartError::UnknownOp)?;
    let handle = state
        .registry
        .open(&id)
        .await
        .map_err(|_| StartError::UnknownOp)?;
    let task = match handle.begin_task(spec.id, params.clone()) {
        walgit_wal::Begin::Started(t) => t,
        walgit_wal::Begin::AlreadyRunning(s) => return Err(StartError::AlreadyRunning(s)),
    };
    let op_id = spec.id;
    Ok(start_task(task, op_id, id.clone(), move |log| async move {
        let result = run(&state, &id, op_id, &params, &*log).await;
        result.map_err(|e| (500, e))
    }))
}

/// Run `work` as `task`. `work` gets the log of the task.
pub(crate) fn start_task<F, W>(
    task: walgit_wal::tasks::TaskHandle,
    op: &'static str,
    id: RepoId,
    work: F,
) -> Arc<walgit_wal::tasks::TaskState>
where
    F: FnOnce(Box<dyn Fn(String) + Send + Sync>) -> W + Send + 'static,
    W: Future<Output = Result<(String, serde_json::Value), (u16, String)>> + Send,
{
    let task_state = task.state.clone();
    let span = task.span();
    let join = tokio::spawn(
        async move {
            let reporter = task.reporter();
            let log = move |line: String| {
                tracing::info!(repo = %id, op, "{line}");
                reporter.notice(line);
            };
            match work(Box::new(log)).await {
                Ok((summary, value)) => task.finish_ok(summary, Some(value)),
                Err((status, error)) => task.finish_err(status, error),
            };
        }
        .instrument(span),
    );
    task_state.set_abort_handle(join.abort_handle());
    task_state
}

/// The last connectivity audit of `handle`'s repository, if any.
pub async fn read_fsck(
    handle: &RepoHandle,
) -> Result<Option<walgit_proto::v1::FsckReport>, String> {
    use walgit_store::ObjectStoreExt;
    match handle.store().get_bytes(walgit_proto::keys::FSCK).await {
        Ok(Some((_, bytes))) => walgit_proto::v1::FsckReport::decode(bytes.as_ref())
            .map(Some)
            .map_err(|e| e.to_string()),
        Ok(None) => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

/// Shows an audit in the gauges. After a repair they are 0 until the next audit.
pub(crate) fn show_fsck(id: &RepoId, fsck: &walgit_proto::v1::FsckReport) {
    let open = |count: u64| {
        if fsck.repaired_seq > 0 {
            0.0
        } else {
            count as f64
        }
    };
    metrics::gauge!("walgit_repo_missing_objects", "repo" => id.to_string())
        .set(open(fsck.missing_total));
    metrics::gauge!("walgit_repo_fsck_problems", "repo" => id.to_string()).set(open(fsck.problems));
}

/// The record changed after this audit, so the audit can list blobs that are now
/// permitted.
pub(crate) fn audit_predates_record(
    fsck: &walgit_proto::v1::FsckReport,
    manifest: &Manifest,
) -> bool {
    let record = manifest.absent_blobs.as_ref();
    fsck.repaired_seq == 0 && record.is_some_and(|r| r.seq > fsck.seq)
}

/// What the absent-blob record says about the live packs.
#[derive(Default)]
struct ContentCheck {
    permitted: Arc<AbsentSet>,
    /// Blobs that the content ranges and the targets of the refs need. The record cannot
    /// excuse them.
    required: AbsentSet,
    /// The part of `required` that no live pack has.
    lost: AbsentSet,
    /// Checks without an answer. Each one is a problem of the audit.
    failures: Vec<String>,
    notes: Vec<String>,
}

impl ContentCheck {
    /// The repository of `view` has only the live packs. Blocking.
    fn run(view: &AuditView, stop: &StopSignal) -> Result<Self, GitError> {
        let (repo, record) = (&view.repo, &view.record);
        let mut check = Self {
            permitted: record.blobs.clone(),
            ..Self::default()
        };
        let paths = view.rule.paths_with(&PathList::parse(&record.paths)?);
        let all_refs = repo.refs_arc()?;
        let refs = RefView::new(Arc::clone(&all_refs));
        let id = |hex: &str| {
            gix_hash::ObjectId::from_hex(hex.as_bytes()).map_err(|e| GitError::Gix(Box::new(e)))
        };
        let mut required = Vec::new();
        // No range excuses the target of a ref that does not lead to a commit. This
        // comes first, because the walk through a range can use all the time.
        let tips: Result<Vec<_>, _> = all_refs.refs.iter().map(|r| id(&r.oid)).collect();
        let targets = tips
            .and_then(|tips| absent_in_targets(repo.path(), &tips, &paths, &record.blobs, stop));
        match targets {
            Ok(needed) => required.extend_from_slice(needed.as_slice()),
            Err(e) => check
                .failures
                .push(format!("cannot list the contents of the ref targets: {e}")),
        }
        // Each content of a range without contents can be absent.
        for range in record.ranges.iter().filter(|range| !range.no_contents) {
            let Some(tip) = refs.get(&range.name) else {
                continue;
            };
            let starts: Result<Vec<_>, _> = range.starts().map(id).collect();
            let selected = starts
                .and_then(|starts| select_contents(repo.path(), &starts, &id(&tip)?, &paths, stop));
            match selected {
                Ok(selection) => required.extend_from_slice(selection.required.as_slice()),
                Err(e) => check.failures.push(format!(
                    "cannot list the required contents of {}: {e}",
                    range.name
                )),
            }
        }
        // The rule refused these contents, so nothing can need them.
        required.retain(|id| !record.refused.contains_key(id));
        check.required = AbsentSet::from_unsorted(required);
        match missing_contents(repo.path(), &check.required, stop) {
            Ok(lost) => check.lost = lost,
            Err(e) => check
                .failures
                .push(format!("cannot look up the required contents: {e}")),
        }
        // Not a problem: a returned blob that the record still names.
        let absent = missing_contents(repo.path(), &record.blobs, stop);
        check.notes.push(match absent {
            Ok(absent) => format!(
                "{} blob(s) of the absent-blob record are present in live packs",
                record.blobs.len() - absent.len()
            ),
            Err(e) => format!("cannot count the present blobs of the absent-blob record: {e}"),
        });
        Ok(check)
    }
}

fn flag(params: &HashMap<String, String>, key: &str) -> bool {
    params
        .get(key)
        .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes" | "on"))
}

/// Desired state: every object reachable from refs is in a live pack.
/// Input: fsck.pb's missing list (the audit); source: upstream.git
/// (GitHub serves blob/tree wants by SHA); output: one pack published as
/// a COMPACT entry superseding nothing (exactly what `wal add-pack --tier 0`
/// did by hand for a large repository's 1,952 blobs, the original large-repository measurements).
/// The contents that the contents rule refuses or excludes go into the absent-blob record.
async fn repair(
    state: &Arc<AppState>,
    handle: &Arc<RepoHandle>,
    log: Log<'_>,
) -> Result<(String, serde_json::Value), String> {
    let id = handle.id();
    let cfg = handle.effective_config();
    let upstream = cfg
        .upstream
        .git
        .clone()
        .ok_or("repair: no upstream.git for this repository")?;
    let fsck = read_fsck(handle)
        .await?
        .ok_or("repair: no fsck.pb (run fsck first)")?;
    // Such an audit can list blobs that must stay absent.
    drop(handle.sync_refs().await.map_err(|e| e.to_string())?);
    let (refs, manifest) = handle
        .refs_and_manifest()
        .await
        .map_err(|e| e.to_string())?;
    if audit_predates_record(&fsck, &manifest) {
        return Err("repair: the audit predates the absent-blob record (run fsck first)".into());
    }
    if fsck.missing.is_empty() {
        return Ok((
            "nothing to repair".into(),
            serde_json::json!({"missing": 0}),
        ));
    }
    if fsck.missing_total as usize > fsck.missing.len() {
        log(format!(
            "fsck listed {} of {} missing objects; repairing those, the next fsck finds the rest",
            fsck.missing.len(),
            fsck.missing_total
        ));
    }
    let contents = handle.contents_for(&manifest).map_err(|e| e.to_string())?;
    let rule = ContentRule::parse(&contents).map_err(|e| e.to_string())?;
    let record = handle.load_absent(&manifest).await;
    let record = record.map_err(|e| e.to_string())?.unwrap_or_else(|| {
        Arc::new(AbsentRecord {
            object_format: manifest.object_format.clone(),
            blobs: Arc::default(),
            refused: Arc::default(),
            ranges: Vec::new(),
            paths: Vec::new(),
        })
    });
    let token = match cfg.upstream.token_env.as_deref() {
        Some(name) => Some(
            state
                .lfs_upstream
                .secret(name)
                .await
                .map_err(|e| format!("upstream token: {e}"))?,
        ),
        None => None,
    };
    let t0 = Instant::now();
    log(format!(
        "fetching {} object(s) from {upstream}",
        fsck.missing.len()
    ));
    let limit = state.cfg.content_fetch.timeout;
    // The paths of the contents are in the trees of the packs, which the guard keeps.
    let guard = match rule.paths() {
        Some(_) => Some(handle.sync().await.map_err(|e| e.to_string())?),
        None => None,
    };
    let fetched = walgit_git::repair::fetch_objects_as_pack(
        &upstream,
        token.as_deref(),
        &fsck.missing,
        &state.cfg.cache.dir.join("repair"),
        &rule,
        (handle.local(), &refs),
        limit,
    )
    .await
    .map_err(|e| match e {
        GitError::TimeLimit => "repair: the test of the contents reached the time limit".into(),
        e => format!("repair fetch: {e}"),
    })?;

    drop(guard);

    let mut refused = fetched.refused;
    let mut excluded = fetched.excluded;
    let without_path = fetched.without_path.iter();
    let mut targets: Vec<String> = without_path
        .map(|id| format!("no path of the missing content {id} is known, so it stays absent"))
        .collect();
    if !excluded.is_empty() {
        log(format!(
            "repair: {} content(s) excluded by the paths of the contents rule",
            excluded.len()
        ));
    }
    if !refused.is_empty() || !excluded.is_empty() {
        if !refused.is_empty() {
            log(format!(
                "repair: {} content(s) refused by the contents rule",
                refused.len()
            ));
        }
        // The record cannot permit an absent ref target. The guard keeps the tags readable.
        let guard = handle.sync().await.map_err(|e| e.to_string())?;
        let (local, dir) = (handle.local().clone(), fetched.dir.path().to_path_buf());
        let ids = refused.keys().chain(&excluded).copied().collect();
        let ids = AbsentSet::from_unsorted(ids);
        let named = stoppable(Instant::now().checked_add(limit), move |stop| {
            refs_to(&local, &dir, &refs, &ids, stop)
        });
        let named = named.await.map_err(|e| format!("repair: {e}"))?;
        for (name, id) in &named {
            let reason = refused.get(id).map(|refusal| refusal.reason.as_str());
            targets.push(format!(
                "{name} points to content that the repository refuses: {id} ({})",
                reason.unwrap_or("excluded path")
            ));
        }
        drop(guard);
        for (_, id) in &named {
            refused.remove(id);
        }
        excluded.retain(|id| named.iter().all(|(_, target)| target != id));
    }

    let known = |(id, refusal)| record.refused.get(id) == Some(refusal);
    let publishes =
        !refused.iter().all(known) || !excluded.iter().all(|id| record.blobs.contains(id));
    // Without a publish, a new audit starts only if no ref target is refused.
    let mut seq = if targets.is_empty() {
        manifest.head_seq
    } else {
        0
    };
    // The record comes first: after a stop here, the audit is older than the record, so
    // the next unit is an audit.
    if publishes {
        let mut reasons = Arc::clone(&record.refused);
        Arc::make_mut(&mut reasons).extend(refused);
        let blobs = record.blobs.as_slice().iter().chain(reasons.keys());
        let blobs = blobs.chain(&excluded);
        let blobs = AbsentSet::from_unsorted(blobs.copied().collect());
        let next = AbsentRecord {
            refused: reasons,
            ..AbsentRecord::clone(&record)
        };
        let next = next.with_blobs(blobs);
        let new = NewRefusals::of(&record.refused, &next.refused);
        let absent = AbsentUpdate::new(&manifest, next).tested(Arc::clone(&contents));
        let meta = HashMap::from([("agent".to_owned(), "walgit repair".to_owned())]);
        let txn = walgit_proto::v1::RefTransaction::default();
        let result = handle
            .publish_push_with_absent(None, txn, meta, absent, true)
            .await
            .map_err(|e| format!("publish of the record: {e}"))?;
        new.count();
        seq = result.seq;
    }
    let (mut objects, mut bytes) = (0, 0);
    if let Some(pack) = &fetched.pack {
        (objects, bytes) = (pack.objects, pack.bytes);
        log(format!(
            "packed {objects} object(s), {bytes} bytes in {:.1}s; publishing",
            t0.elapsed().as_secs_f64()
        ));
        seq = handle
            .add_tested_pack(&pack.pack, &pack.idx, 0, None, &contents)
            .await
            .map_err(|e| format!("publish: {e}"))?;
    }
    drop(fetched.dir);
    if seq > 0 {
        // Record the repair on the audit so the unit is not due again until the
        // next fsck re-verifies (it will: the plan compares seqs).
        let done = walgit_proto::v1::FsckReport {
            repaired_seq: seq,
            ..fsck
        };
        handle
            .store()
            .put_bytes(
                walgit_proto::keys::FSCK,
                done.encode_to_vec(),
                walgit_store::PutMode::Overwrite,
            )
            .await
            .map_err(|e| format!("writing fsck.pb: {e}"))?;
        metrics::counter!("walgit_repair_objects_total", "repo" => id.to_string())
            .increment(objects);
        tracing::info!(repo = %id, seq, objects, bytes, %upstream, elapsed_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX), "repair published");
    }
    // Only a change of the ref or of the rule helps. Without a publish the audit stays as
    // it is, so audit and repair do not start each other.
    if !targets.is_empty() {
        return Err(format!("repair: {}", targets.join("; ")));
    }
    Ok((
        format!("repaired {objects} object(s) ({bytes} bytes) from upstream at seq {seq}"),
        serde_json::json!({"seq": seq, "objects": objects, "bytes": bytes}),
    ))
}

async fn run(
    state: &Arc<AppState>,
    id: &RepoId,
    op: &str,
    params: &HashMap<String, String>,
    log: Log<'_>,
) -> Result<(String, serde_json::Value), String> {
    let handle = state.registry.open(id).await.map_err(|e| e.to_string())?;
    match op {
        "fsck" => {
            let connectivity = flag(params, "connectivity");
            let guard = handle.sync().await.map_err(|e| e.to_string())?;
            // Without a readable record nobody knows which blobs can be absent.
            let (view, guard) = if guard.manifest().absent_blobs.is_some() {
                let view = AuditView::create(&state.cfg, &handle, guard).await;
                (Some(view.map_err(|e| format!("fsck: {e}"))?), None)
            } else {
                (None, Some(guard))
            };
            let (repo, seq, hide) = match &view {
                Some(view) => (&view.repo, view.seq, view.record.blobs.clone()),
                None => (handle.local(), handle.applied_seq(), Arc::default()),
            };
            log(format!(
                "local copy at seq {} (manifest head {}), running git fsck{}",
                seq,
                handle.manifest().head_seq,
                if connectivity {
                    " --connectivity-only"
                } else {
                    " --full --strict"
                }
            ));
            let t0 = Instant::now();
            let mut lines = 0u64;
            let mut findings = Findings::new(hide);
            let report = repo
                .fsck_streaming(connectivity, |l| {
                    lines += 1;
                    findings.push(l, log);
                })
                .await
                .map_err(|e| e.to_string())?;
            drop(guard);
            // The first record can come while `git fsck` reads the serving copy.
            let view = if view.is_none() && handle.manifest().absent_blobs.is_some() {
                let guard = handle.sync().await.map_err(|e| format!("fsck: {e}"))?;
                let view = AuditView::create(&state.cfg, &handle, guard).await;
                Some(view.map_err(|e| format!("fsck: {e}"))?)
            } else {
                view
            };
            let recorded = view.is_some();
            let check = if let Some(view) = view {
                // The limit is for the walks through all ranges.
                let deadline = Instant::now().checked_add(state.cfg.content_fetch.timeout);
                let work = stoppable(deadline, move |stop| ContentCheck::run(&view, stop));
                work.await.map_err(|e| format!("fsck: {e}"))?
            } else {
                ContentCheck::default()
            };
            let mut verdict =
                findings.finish(&report, &check.permitted, &check.required, &check.lost, log);
            verdict.problems += check.failures.len() as u64;
            verdict.ok &= check.failures.is_empty();
            for id in verdict.revealed.iter().take(REVEALED_LOG_MAX) {
                log(format!("missing blob {id}"));
            }
            if let Some(more @ 1..) = verdict.revealed.len().checked_sub(REVEALED_LOG_MAX) {
                log(format!("{more} more missing blob(s)"));
            }
            if recorded {
                log(format!("{} permitted absent blob(s)", verdict.permitted));
            }
            for line in check.failures.into_iter().chain(check.notes) {
                log(line);
            }
            let missing = verdict.missing;
            // The audit result lives in the bucket (not the WAL): the repair unit and
            // the gauge read it; every host sees the same verdict.
            let fsck = walgit_proto::v1::FsckReport {
                seq,
                at: Some(walgit_proto::time::now()),
                host: crate::maintain::host_name(state),
                missing_total: missing.len() as u64,
                missing: missing
                    .iter()
                    .take(FSCK_MISSING_LIST_MAX)
                    .cloned()
                    .collect(),
                problems: verdict.problems,
                elapsed_secs: t0.elapsed().as_secs_f64(),
                repaired_seq: 0,
            };
            if !connectivity {
                let audit = walgit_proto::v1::FullAudit {
                    seq,
                    at: fsck.at,
                    host: fsck.host.clone(),
                    problems: verdict.problems,
                };
                crate::pack_checks::save_full_audit(&handle, &audit).await?;
            }
            handle
                .store()
                .put_bytes(
                    walgit_proto::keys::FSCK,
                    fsck.encode_to_vec(),
                    walgit_store::PutMode::Overwrite,
                )
                .await
                .map_err(|e| format!("writing fsck.pb: {e}"))?;
            show_fsck(id, &fsck);
            tracing::info!(repo = %id, seq, missing = missing.len(), problems = verdict.problems, elapsed_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX), "fsck recorded");
            let summary = if verdict.ok {
                format!(
                    "fsck clean ({lines} lines, {:.0}s)",
                    t0.elapsed().as_secs_f64()
                )
            } else {
                format!(
                    "fsck found {} problem(s) ({} missing object(s)), exit {:?}",
                    verdict.problems,
                    missing.len(),
                    report.exit_code
                )
            };
            let value = serde_json::json!({"ok": verdict.ok, "problems": verdict.problems, "missing": missing.len(), "seq": seq});
            // Missing objects are a *finding*, not a failure of the unit: the repair
            // unit is the response (plan shows it). Corrupt objects stay a failure.
            if verdict.ok || !missing.is_empty() {
                Ok((summary, value))
            } else {
                Err(summary)
            }
        }
        "verify-packs" => {
            let host = crate::maintain::host_name(state);
            crate::pack_checks::run(&host, &handle, flag(params, "due"), log).await
        }
        "repair" => repair(state, &handle, log).await,
        "follow" => crate::follow::op(state, &handle, id, params, log).await,
        "rev-index" => {
            // Desired state: every pack in the manifest advertises a `.rev`.
            let checksum = params
                .get("pack")
                .cloned()
                .ok_or("rev-index: missing `pack` (checksum)")?;
            let oid = gix_hash::ObjectId::from_hex(checksum.as_bytes())
                .map_err(|e| format!("rev-index: bad checksum {checksum}: {e}"))?;
            // The pin keeps the pack and the new file on the disk until the upload ends.
            let synced = handle.sync().await;
            let synced = synced.map_err(|e| format!("rev-index: sync: {e}"))?;
            let pin = handle.pin_local_objects().await;
            drop(synced);
            let t0 = Instant::now();
            let rev = handle
                .local()
                .write_rev_index(&oid)
                .await
                .map_err(|e| format!("rev-index: {e}"))?;
            let bytes = std::fs::metadata(&rev).map_or(0, |m| m.len());
            log(format!(
                "pack-{checksum}.rev: {bytes} bytes in {:.1}s; publishing",
                t0.elapsed().as_secs_f64()
            ));
            handle
                .annotate_pack(&checksum, Some(rev), None, None)
                .await
                .map_err(|e| format!("rev-index publish: {e}"))?;
            drop(pin);
            tracing::info!(repo = %id, pack = %checksum, bytes, elapsed_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX), "rev index published");
            Ok((
                format!("pack-{checksum}.rev ({bytes} bytes) published"),
                serde_json::json!({"pack": checksum, "bytes": bytes}),
            ))
        }
        "expire-packs" => {
            let report = handle.expire_packs().await.map_err(|e| e.to_string())?;
            if report.remaining > 0 {
                return Err(format!(
                    "{} packs still have objects in the store; the next pass tries again",
                    report.remaining
                ));
            }
            Ok((
                format!("{} packs are not in the store any more", report.purged),
                serde_json::json!({ "purged": report.purged }),
            ))
        }
        "delete-unused" => {
            use crate::delete_unused::DeleteOutcome;
            let outcome = crate::delete_unused::delete_unused(state, &handle, log);
            let outcome = outcome.await.map_err(|e| format!("{e:#}"))?;
            let summary = match &outcome {
                DeleteOutcome::NotDue => "no unused content is old enough".to_string(),
                DeleteOutcome::LeaseHeld => "another host has the lease".to_string(),
                DeleteOutcome::NoSpace => return Err("the disk has no space for new packs".into()),
                DeleteOutcome::Changed => {
                    return Err("the repository changed; the next pass tries again".into());
                }
                DeleteOutcome::Deleted {
                    objects,
                    packs,
                    superseded,
                } => format!("{objects} contents deleted: {superseded} packs became {packs}"),
            };
            Ok((summary, serde_json::to_value(&outcome).unwrap_or_default()))
        }
        "cancel-base" => {
            drop(handle.sync_refs().await.map_err(|e| e.to_string())?);
            let manifest = handle.manifest();
            let request = walgit_wal::open_base_request(&manifest).map(|r| r.requested);
            let Some(request) = request else {
                let value = serde_json::json!({ "cancelled": null });
                return Ok(("no base rebuild request is open".into(), value));
            };
            let ended = handle.end_base_request(request, "cancelled").await;
            ended.map_err(|e| e.to_string())?;
            Ok((
                format!("base rebuild request {request} is cancelled"),
                serde_json::json!({ "cancelled": request }),
            ))
        }
        "compact" => {
            let force = flag(params, "force");
            let out = compact_repo(
                &handle,
                CompactRequest {
                    force,
                    // `start` gives a request to its observer.
                    rebuild_base: false,
                },
                log,
            )
            .await
            .map_err(|e| e.to_string())?;
            let summary = out.summary();
            Ok((summary, serde_json::to_value(&out).unwrap_or_default()))
        }
        "checkpoint" => {
            // Refs-level: a checkpoint is manifest + ref snapshot, it never
            // needs the packs on this instance (works for a large repository on a front).
            let guard = handle.sync_refs().await.map_err(|e| e.to_string())?;
            drop(guard);
            log(format!(
                "writing checkpoint at seq {}",
                handle.manifest().head_seq
            ));
            let cp = handle.write_checkpoint().await.map_err(|e| e.to_string())?;
            Ok((
                format!("checkpoint written at seq {}", cp.seq),
                serde_json::json!({ "at_seq": cp.seq }),
            ))
        }
        "sync" => {
            let before = handle.applied_seq();
            let guard = handle.sync().await.map_err(|e| e.to_string())?;
            drop(guard);
            let after = handle.applied_seq();
            let summary = format!(
                "synced: local seq {before} → {after}, manifest {}",
                handle
                    .manifest_version()
                    .map(|v| v.to_string())
                    .unwrap_or_default()
            );
            Ok((
                summary,
                serde_json::json!({ "before": before, "after": after }),
            ))
        }
        "rematerialize" => {
            log("discarding local copy and rebuilding from the store".into());
            handle.rematerialize().await.map_err(|e| e.to_string())?;
            Ok((
                format!("re-materialized at seq {}", handle.applied_seq()),
                serde_json::json!({ "seq": handle.applied_seq() }),
            ))
        }
        _ => Err("unknown op".into()),
    }
}

// ---------------------------------------------------------------------------
// Compaction (shared with the serve loop and the CLI)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
pub struct CompactRequest {
    /// Ignore the trigger thresholds.
    pub force: bool,
    /// First store a request for a conserving re-segmentation of the committed object set.
    /// The unit can be a different one: the request then stays stored.
    pub rebuild_base: bool,
}

#[derive(Debug, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CompactOutcome {
    NotTriggered {
        tier0_packs: usize,
        tier0_bytes: u64,
    },
    LeaseHeld,
    Published {
        rebuild_base: bool,
        tier: u32,
        packs: Vec<String>,
        superseded: usize,
    },
}

impl CompactOutcome {
    pub fn summary(&self) -> String {
        match self {
            CompactOutcome::NotTriggered {
                tier0_packs,
                tier0_bytes,
            } => format!(
                "compaction not triggered ({tier0_packs} fresh packs, {tier0_bytes} bytes); use force=1"
            ),
            CompactOutcome::LeaseHeld => "compaction lease held by another instance".into(),
            CompactOutcome::Published {
                rebuild_base,
                tier,
                packs,
                superseded,
            } => format!(
                "{} published: {} pack(s) at tier {tier}, superseding {superseded}",
                if *rebuild_base {
                    "whole-cut re-segmentation"
                } else {
                    "pack lifecycle unit"
                },
                packs.len()
            ),
        }
    }
}

/// The lease of the units that replace packs, with its heartbeat. A cancelled operation drops
/// it, which stops the heartbeat, so that the lease can expire.
pub(crate) struct PackLease {
    pub guard: Arc<tokio::sync::Mutex<walgit_store::coord::LeaseGuard>>,
    heartbeat: Heartbeat,
}

struct Heartbeat(tokio::task::JoinHandle<()>);

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl PackLease {
    /// None if another unit has the lease.
    pub(crate) async fn acquire(
        handle: &RepoHandle,
        cfg: &walgit_config::Config,
        purpose: &str,
    ) -> anyhow::Result<Option<Self>> {
        let store: walgit_store::DynStore = Arc::new(handle.store().clone());
        let Some(lease) = walgit_store::coord::try_acquire(
            store,
            &walgit_proto::keys::lease_key("compact"),
            walgit_store::coord::instance_id(),
            purpose,
            cfg.packs.lease_ttl,
        )
        .await?
        else {
            return Ok(None);
        };
        let guard = Arc::new(tokio::sync::Mutex::new(lease));
        let heartbeat = Heartbeat(walgit_store::coord::LeaseGuard::spawn_heartbeat(
            guard.clone(),
            (cfg.packs.lease_ttl / 3).max(std::time::Duration::from_millis(1)),
            cfg.packs.lease_ttl,
        ));
        Ok(Some(Self { guard, heartbeat }))
    }

    pub(crate) async fn release(self, log: Log<'_>) {
        let Self {
            guard,
            mut heartbeat,
        } = self;
        heartbeat.0.abort();
        let _ = (&mut heartbeat.0).await;
        if let Ok(lease) = Arc::try_unwrap(guard)
            && let Err(error) = lease.into_inner().release().await
        {
            log(format!("lease release failed: {error}"));
        }
    }
}

/// Run one desired-state pack unit under the repository lease. Planning reads
/// validated committed settings before any bulk materialization.
pub async fn compact_repo(
    handle: &RepoHandle,
    req: CompactRequest,
    log: Log<'_>,
) -> anyhow::Result<CompactOutcome> {
    drop(handle.sync_refs().await?);
    let cfg = handle.validated_effective_config()?;
    anyhow::ensure!(
        cfg.packs.enabled,
        "pack maintenance is disabled by the effective repository settings"
    );
    let manifest = handle.manifest();
    let fresh: Vec<_> = manifest.packs.iter().filter(|p| p.tier == 0).collect();
    let not_triggered = || CompactOutcome::NotTriggered {
        tier0_packs: fresh.len(),
        tier0_bytes: fresh.iter().map(|p| p.pack_size).sum(),
    };
    if req.rebuild_base && !manifest.packs.is_empty() {
        handle.request_base_rebuild().await?;
    } else if !req.force
        && crate::pack_lifecycle::plan(&manifest, &cfg, std::time::SystemTime::now()).is_none()
    {
        return Ok(not_triggered());
    }
    let Some(lease) = PackLease::acquire(handle, &cfg, "pack lifecycle").await? else {
        return Ok(CompactOutcome::LeaseHeld);
    };
    log("lease acquired; running one isolated pack lifecycle unit".into());
    let result = crate::pack_lifecycle::run(handle, &cfg, req.force, log, &lease.guard).await;
    lease.release(log).await;
    match result? {
        None => Ok(not_triggered()),
        Some(out) => {
            if out.resumed {
                log("resumed validated pack lifecycle progress".into());
            }
            Ok(CompactOutcome::Published {
                rebuild_base: out.whole_cut,
                tier: out.tier,
                packs: out.packs,
                superseded: out.superseded,
            })
        }
    }
}
