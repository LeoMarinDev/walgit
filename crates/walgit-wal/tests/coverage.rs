#![allow(clippy::unwrap_used, clippy::field_reassign_with_default)]
//! Authority tests use small manifest fixtures. Retirement tests also use real
//! Git indexes to exercise conservation independently of producer assertions.
use prost::Message;
use std::sync::Arc;
use walgit_config::{Config, PackGroupConfig, PackGroupKind};
use walgit_git::{ObjectFormat, RepoId};
use walgit_proto::v1::{
    Checkpoint, CheckpointRef, Manifest, PackAudience, PackGroupCoverage, PackKind, PackRef, Ref,
    RefSnapshot, RefTransaction, RefUpdate, UnusedBlobs, UnusedBlobsRef, UnusedGroup,
};
use walgit_store::{
    ObjectStoreExt, PutMode,
    fault::{FaultPlan, FaultStore},
    memory::MemoryStore,
};
use walgit_wal::{
    ContentDelete, CoverageSnapshot, MarkedSet, NeedsView, PackClassification, Registry, RepoHandle,
};

fn config(dir: &std::path::Path) -> Config {
    let mut cfg = Config::default();
    cfg.cache.dir = dir.to_path_buf();
    cfg.wal.freshness_ttl = std::time::Duration::ZERO;
    cfg
}
fn id() -> RepoId {
    RepoId::new("test", "coverage").unwrap()
}
fn pack(n: u8) -> PackRef {
    PackRef {
        checksum: format!("{n:040x}"),
        seq: 1,
        kind: PackKind::Objects as i32,
        ..Default::default()
    }
}
async fn seed(store: &Arc<MemoryStore>, manifest: &Manifest) {
    store
        .put_bytes(
            &format!("{}manifest.pb", id().store_prefix()),
            manifest.encode_to_vec(),
            PutMode::Overwrite,
        )
        .await
        .unwrap();
}
/// The folder of the objects of the committed repository.
async fn folder(store: &Arc<MemoryStore>) -> String {
    let key = format!("{}manifest.pb", id().store_prefix());
    let (_, bytes) = store.get_bytes(&key).await.unwrap().unwrap();
    let manifest = Manifest::decode(bytes.as_ref()).unwrap();
    format!("{}storage/{}/", id().store_prefix(), manifest.storage_id)
}
async fn fresh(store: &Arc<MemoryStore>, cfg: Config) -> Arc<RepoHandle> {
    Registry::new(store.clone(), Arc::new(cfg))
        .open(&id())
        .await
        .unwrap()
}
fn classify(
    pack: &PackRef,
    group: &str,
    policy: &str,
    snapshot: &CoverageSnapshot,
    members: &[PackRef],
) -> PackClassification {
    PackClassification {
        checksum: pack.checksum.clone(),
        kind: PackKind::Objects as i32,
        audience: PackAudience::Code as i32,
        ref_policy: policy.to_string(),
        pack_groups: vec![group.to_string()],
        covers_seq: snapshot.snapshot().seq,
        coverage_refs_key: snapshot.key().to_string(),
        group_coverages: vec![PackGroupCoverage {
            group: group.to_string(),
            ref_policy: policy.to_string(),
            covers_seq: snapshot.snapshot().seq,
            packs: members.iter().map(|p| p.checksum.clone()).collect(),
            refs_key: snapshot.key().to_string(),
        }],
    }
}

async fn real_pack(store: &Arc<MemoryStore>, blobs: &[&str]) -> PackRef {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str], input: &str| {
        let mut child = Command::new("git")
            .arg("-C")
            .arg(dir.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    run(&["init", "--bare"], "");
    let objects = blobs
        .iter()
        .map(|blob| run(&["hash-object", "-w", "--stdin"], blob))
        .collect::<Vec<_>>()
        .join("\n");
    let checksum = run(
        &["pack-objects", "objects/pack/pack"],
        &format!("{objects}\n"),
    );
    let pack = std::fs::read(
        dir.path()
            .join(format!("objects/pack/pack-{checksum}.pack")),
    )
    .unwrap();
    let index =
        std::fs::read(dir.path().join(format!("objects/pack/pack-{checksum}.idx"))).unwrap();
    let descriptor = PackRef {
        checksum: checksum.clone(),
        pack_size: pack.len() as u64,
        idx_size: index.len() as u64,
        object_count: blobs.len() as u64,
        ..Default::default()
    };
    for (ext, bytes) in [("pack", pack), ("idx", index)] {
        store
            .put_bytes(
                &format!("{}wal/{checksum}.{ext}", folder(store).await),
                bytes,
                PutMode::Overwrite,
            )
            .await
            .unwrap();
    }
    descriptor
}

// Seed an exact committed checkpoint, including intentionally damaged ref
// provenance, without using the publication API whose admission is under test.
async fn seed_next_refs(store: &Arc<MemoryStore>, h: &RepoHandle, refs: Vec<Ref>) {
    seed_refs(store, (*h.manifest()).clone(), refs).await;
}

/// Commit `manifest` as the next sequence, with a checkpoint that has exactly `refs`.
async fn seed_refs(store: &Arc<MemoryStore>, mut manifest: Manifest, refs: Vec<Ref>) {
    let seq = manifest.head_seq + 1;
    let snapshot = RefSnapshot {
        seq,
        object_format: "sha1".into(),
        refs,
        ..Default::default()
    };
    let refs_key = format!("checkpoints/{seq}/refs.pb");
    store
        .put_bytes(
            &format!("{}{refs_key}", folder(store).await),
            snapshot.encode_to_vec(),
            PutMode::Create,
        )
        .await
        .unwrap();
    manifest.head_seq = seq;
    manifest.min_seq = seq + 1;
    manifest.log_segments.clear();
    manifest.revision += 1;
    manifest.checkpoint = Some(CheckpointRef {
        seq,
        key: format!("checkpoints/{seq}/checkpoint.pb"),
        refs_key,
        ..Default::default()
    });
    seed(store, &manifest).await;
}

#[tokio::test]
async fn replacement_seal_requires_exact_outputs_and_keeps_inputs_until_success() {
    let store = MemoryStore::shared();
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new(store.clone(), Arc::new(config(dir.path())));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "generation").await.unwrap();
    let mut manifest = (*h.manifest()).clone();
    let input = real_pack(&store, &["conserved"]).await;
    let mut output = real_pack(&store, &["conserved", "extra"]).await;
    output.published_at = Some(walgit_proto::time::now());
    output.pack_groups = vec!["_retained".into()];
    output.audience = PackAudience::Retained as i32;
    output.ref_policy = h.effective_config().refs.policy_identity();
    manifest.packs = vec![input.clone()];
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let captured = h.publication_view().await.unwrap();
    // The producer commits output bytes additively before asking to retire inputs.
    manifest.packs.push(output.clone());
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let lease = tokio::sync::Mutex::new(
        walgit_store::coord::try_acquire(
            store.clone(),
            "test-seal-lease",
            "test",
            "seal",
            std::time::Duration::from_mins(1),
        )
        .await
        .unwrap()
        .unwrap(),
    );
    let inputs = vec![input.checksum.clone()];
    let mut wrong = output.clone();
    wrong.idx_size += 1;
    let error = h
        .seal_pack_replacement(&captured, &inputs, &[wrong], &[], &lease, None)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("output descriptor changed"),
        "{error}"
    );
    assert!(
        h.manifest()
            .packs
            .iter()
            .any(|p| p.checksum == input.checksum)
    );
    assert!(h.manifest().retired_packs.is_empty());
    // Even plausible descriptors and already-committed bytes cannot justify
    // dropping an unreachable indexed object from the captured input.
    let lossy = real_pack(&store, &["unrelated"]).await;
    manifest.packs.push(lossy.clone());
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let error = h
        .seal_pack_replacement(
            &captured,
            &inputs,
            std::slice::from_ref(&lossy),
            &[],
            &lease,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("loses indexed object"),
        "{error}"
    );
    assert!(h.manifest().retired_packs.is_empty());
    seed_next_refs(
        &store,
        &h,
        vec![Ref {
            name: "refs/heads/new-after-plan".into(),
            oid: "a".repeat(40),
            ..Default::default()
        }],
    )
    .await;
    let error = h
        .seal_pack_replacement(&captured, &inputs, &[output.clone()], &[], &lease, None)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not cover current tip"),
        "{error}"
    );
    assert!(h.manifest().retired_packs.is_empty());
    seed_next_refs(&store, &h, vec![]).await;
    let seq = h
        .seal_pack_replacement(&captured, &inputs, &[output.clone()], &[], &lease, None)
        .await
        .unwrap();
    assert_eq!(h.manifest().packs, vec![output.clone(), lossy]);
    assert!(
        h.manifest()
            .retired_packs
            .iter()
            .any(|p| p.checksum == input.checksum)
    );
    assert_eq!(
        h.seal_pack_replacement(&captured, &inputs, &[output], &[], &lease, None)
            .await
            .unwrap(),
        seq
    );
}

/// What [`seal_under`] leaves behind.
struct Sealed {
    store: Arc<MemoryStore>,
    handle: Arc<RepoHandle>,
    /// Checksum of the pack that the seal retires.
    replaced: String,
    result: Result<u64, walgit_wal::WalError>,
    _cache: tempfile::TempDir,
}

/// Seal the replacement of one pack while the store follows `plan` and `meanwhile` runs beside it.
async fn seal_under(
    plan: FaultPlan,
    meanwhile: impl AsyncFnOnce(&Arc<MemoryStore>, &FaultStore, &Arc<RepoHandle>),
) -> Sealed {
    let store = MemoryStore::shared();
    let dir = tempfile::tempdir().unwrap();
    let link = FaultStore::new(store.clone(), "seal", 1);
    let registry = Registry::new(link.clone(), Arc::new(config(dir.path())));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "generation").await.unwrap();
    let mut manifest = (*h.manifest()).clone();
    let input = real_pack(&store, &["conserved"]).await;
    let mut output = real_pack(&store, &["conserved", "extra"]).await;
    output.published_at = Some(walgit_proto::time::now());
    output.pack_groups = vec!["_retained".into()];
    output.audience = PackAudience::Retained as i32;
    output.ref_policy = h.effective_config().refs.policy_identity();
    manifest.packs = vec![input.clone()];
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let captured = h.publication_view().await.unwrap();
    manifest.packs.push(output.clone());
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let lease = tokio::sync::Mutex::new(
        walgit_store::coord::try_acquire(
            link.clone(),
            "test-seal-lease",
            "test",
            "seal",
            std::time::Duration::from_mins(1),
        )
        .await
        .unwrap()
        .unwrap(),
    );
    link.set(plan);
    // `meanwhile` comes first: it arms its gates before the seal touches the store.
    let ((), result) = futures::join!(
        meanwhile(&store, &link, &h),
        h.seal_pack_replacement(
            &captured,
            std::slice::from_ref(&input.checksum),
            std::slice::from_ref(&output),
            &[],
            &lease,
            None,
        )
    );
    link.heal();
    Sealed {
        store,
        handle: h,
        replaced: input.checksum,
        result,
        _cache: dir,
    }
}

/// `plan` for the manifest only.
fn on_manifest(plan: FaultPlan) -> FaultPlan {
    FaultPlan {
        only_keys: Some(vec!["manifest.pb".into()]),
        ..plan
    }
}

/// The committed manifest, after a check that each segment it lists exists.
async fn committed_manifest(store: &Arc<MemoryStore>) -> Manifest {
    let (_, bytes) = store
        .get_bytes(&format!("{}manifest.pb", id().store_prefix()))
        .await
        .unwrap()
        .unwrap();
    let committed = Manifest::decode(bytes.as_ref()).unwrap();
    for segment in &committed.log_segments {
        assert!(
            store
                .get_bytes(&format!("{}{}", folder(store).await, segment.key))
                .await
                .unwrap()
                .is_some(),
            "manifest lists {} but it is gone",
            segment.key
        );
    }
    committed
}

/// A client library retrying the seal's manifest CAS after its first reply was lost gets 412 from
/// the seal's own landed write. Like every other publisher, the seal must find its segment listed
/// and keep it: deleting it leaves the committed manifest pointing at a missing log segment.
#[tokio::test]
async fn a_landed_seal_answered_412_keeps_the_commit() {
    let sealed = seal_under(
        on_manifest(FaultPlan {
            p_cas_fail_after: 1.0,
            ..Default::default()
        }),
        async |_, _, _| {},
    )
    .await;
    let committed = committed_manifest(&sealed.store).await;
    let seq = sealed.result.expect("a durable seal must be acknowledged");
    assert_eq!(committed.head_seq, seq);
    assert!(
        committed
            .retired_packs
            .iter()
            .any(|p| p.checksum == sealed.replaced)
    );
    let reader_dir = tempfile::tempdir().unwrap();
    let reader = fresh(&sealed.store, config(reader_dir.path())).await;
    drop(reader.sync_refs().await.unwrap());
    assert_eq!(reader.manifest().head_seq, seq);
}

/// The store answers 409 while an earlier attempt of the seal's CAS is in flight, and that attempt
/// lands after the seal has read the manifest. The outcome is unknown, so the segment stays.
#[tokio::test]
async fn a_seal_answered_409_that_lands_later_keeps_its_segment() {
    let sealed = seal_under(
        on_manifest(FaultPlan {
            p_cas_conflict_late: 1.0,
            ..Default::default()
        }),
        async |_, _, _| {},
    )
    .await;
    let committed = committed_manifest(&sealed.store).await;
    assert!(
        committed
            .retired_packs
            .iter()
            .any(|p| p.checksum == sealed.replaced)
    );
    assert!(matches!(
        sealed.result,
        Err(walgit_wal::WalError::CommitUnknown(_))
    ));
}

/// The CAS answers 412 and the manifest read that must explain it fails: the seal cannot know
/// whether it landed, and says so.
#[tokio::test]
async fn a_seal_that_cannot_read_the_manifest_back_is_unknown() {
    let sealed = seal_under(
        on_manifest(FaultPlan {
            p_cas_fail: 1.0,
            after_cas_fault: Some(Box::new(on_manifest(FaultPlan {
                p_err_before: 1.0,
                ..Default::default()
            }))),
            ..Default::default()
        }),
        async |_, _, _| {},
    )
    .await;
    assert!(
        matches!(sealed.result, Err(walgit_wal::WalError::CommitUnknown(_))),
        "{:?}",
        sealed.result
    );
}

/// The seal lands, another commit lands on top, and the replay of that commit fails. The seal is
/// durable, so it is acknowledged; the next sync repairs the local copy.
#[tokio::test]
async fn a_landed_seal_is_acknowledged_when_its_catch_up_fails() {
    let sealed = seal_under(
        on_manifest(FaultPlan {
            p_cas_fail_after: 1.0,
            ..Default::default()
        }),
        async |store, link, _| {
            let cas = link.gate_next("put", "manifest.pb");
            cas.entered().await;
            let evidence = link.gate_next("get", "manifest.pb");
            cas.release();
            evidence.entered().await;
            let cache = tempfile::tempdir().unwrap();
            let other = fresh(store, config(cache.path())).await;
            other.publish_settings("", "test", "on top").await.unwrap();
            let on_top = committed_manifest(store).await.log_segments.pop().unwrap();
            link.set(FaultPlan {
                p_err_before: 1.0,
                only_keys: Some(vec![on_top.key]),
                ..Default::default()
            });
            evidence.release();
        },
    )
    .await;
    let committed = committed_manifest(&sealed.store).await;
    let seq = sealed.result.expect("a durable seal must be acknowledged");
    assert_eq!(committed.head_seq, seq + 1);
    drop(sealed.handle.sync_refs().await.unwrap());
    assert_eq!(sealed.handle.manifest().head_seq, seq + 1);
}

/// Push a new tag for the blob "conserved" of [`seal_under`], and return the sequence of the push.
async fn push_tag(handle: &RepoHandle, n: u32) -> u64 {
    let update = RefUpdate {
        name: format!("refs/tags/t{n}"),
        new_oid: "36bd89f6b9eaa8f9ac71d4793ad78a353c540695".into(),
        ..Default::default()
    };
    let txn = RefTransaction {
        updates: vec![update],
        atomic: true,
        ..Default::default()
    };
    let pushed = handle
        .publish_push(None, txn, std::collections::HashMap::new(), None)
        .await
        .unwrap();
    assert!(pushed.per_ref.iter().all(|(_, result)| result.is_ok()));
    pushed.seq
}

/// Pushes on the host of a seal take the log slot of its first three attempts. The fourth attempt
/// holds back these pushes, so the seal gets its slot and the push commits after it.
#[tokio::test]
async fn a_push_on_the_same_host_waits_for_the_fourth_seal_attempt() {
    use std::time::Duration;
    use tokio::time::timeout;
    let limit = Duration::from_secs(20);
    let mut last_push = 0;
    let sealed = seal_under(FaultPlan::default(), async |_, link, handle| {
        let mut claim = link.gate_next("put", "/log/");
        for n in 1..=3 {
            timeout(limit, claim.entered()).await.expect("no claim");
            timeout(limit, push_tag(handle, n))
                .await
                .expect("a push waits for an early attempt");
            let next = link.gate_next("put", "/log/");
            claim.release();
            claim = next;
        }
        timeout(limit, claim.entered()).await.expect("no claim");
        let next = link.gate_next("put", "/log/");
        let order = async {
            let waits = timeout(Duration::from_millis(500), next.entered())
                .await
                .is_err();
            claim.release();
            if waits {
                next.entered().await;
            }
            next.release();
            waits
        };
        let both = async { tokio::join!(push_tag(handle, 4), order) };
        let (seq, waits) = timeout(limit, both).await.expect("the push never commits");
        assert!(waits, "a push claimed a log slot during the fourth attempt");
        last_push = seq;
    })
    .await;
    let seq = sealed.result.expect("the fourth attempt must seal");
    assert_eq!(last_push, seq + 1);
    let committed = committed_manifest(&sealed.store).await;
    assert_eq!(committed.head_seq, last_push);
    assert!(
        committed
            .retired_packs
            .iter()
            .any(|p| p.checksum == sealed.replaced)
    );
    // D19: the wait of the push is visible. No other test of this file waits for this lock.
    let waits = walgit_wal::lockwait::snapshot_for(&id());
    let gate = waits.iter().find(|(lock, _)| *lock == "publish_gate");
    assert!(
        gate.is_some_and(|(_, max_ms)| *max_ms >= 250),
        "the wait for `publish_gate` is not recorded: {waits:?}"
    );
}

/// From its fourth attempt, a seal waits for a running push of this host and only then reads the
/// manifest. If it reads first, the push takes the slot. A commit on another host takes the slot of
/// the fourth attempt here, because the fifth attempt must also wait.
#[tokio::test]
async fn each_late_seal_attempt_waits_for_a_running_push() {
    use futures::FutureExt;
    let limit = std::time::Duration::from_secs(20);
    let mut last_push = 0;
    let seal = seal_under(FaultPlan::default(), async |store, link, handle| {
        let mut claim = link.gate_next("put", "/log/");
        for n in 1..=2 {
            claim.entered().await;
            push_tag(handle, n).await;
            let next = link.gate_next("put", "/log/");
            claim.release();
            claim = next;
        }
        claim.entered().await;
        push_tag(handle, 3).await;
        for attempt in 4..=5 {
            // The renewal of the lease is the first request of an attempt.
            let start = link.gate_next("put", "test-seal-lease");
            claim.release();
            start.entered().await;
            let pushed = link.gate_next("put", "/log/");
            let order = async {
                pushed.entered().await;
                let view = link.gate_next("get", "manifest.pb");
                start.release();
                // The seal runs in this task, so it goes as far as it can in each of these turns.
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                let waits = view.entered().now_or_never().is_none();
                assert!(
                    waits,
                    "attempt {attempt} read the manifest during a push of the same host"
                );
                pushed.release();
                view
            };
            let (seq, view) = tokio::join!(push_tag(handle, attempt), order);
            last_push = seq;
            view.entered().await;
            claim = link.gate_next("put", "/log/");
            view.release();
            claim.entered().await;
            if attempt == 4 {
                let cache = tempfile::tempdir().unwrap();
                let other = fresh(store, config(cache.path())).await;
                other.publish_settings("", "test", "other").await.unwrap();
            }
        }
        claim.release();
    });
    let sealed = tokio::time::timeout(limit, seal)
        .await
        .expect("the seal and the pushes wait for each other");
    let seq = sealed.result.expect("the fifth attempt must seal");
    assert_eq!(seq, last_push + 1);
    let committed = committed_manifest(&sealed.store).await;
    assert_eq!(committed.head_seq, seq);
    assert!(
        committed
            .retired_packs
            .iter()
            .any(|p| p.checksum == sealed.replaced)
    );
}

/// Commit as a foreign writer: `tips` become the refs, and `change` edits the live packs.
async fn land(
    store: &Arc<MemoryStore>,
    tips: &[(&str, &str)],
    change: impl FnOnce(&mut Vec<PackRef>),
) {
    land_manifest(store, tips, |manifest| change(&mut manifest.packs)).await;
}

/// As [`land`], but `change` edits the complete manifest.
async fn land_manifest(
    store: &Arc<MemoryStore>,
    tips: &[(&str, &str)],
    change: impl FnOnce(&mut Manifest),
) {
    let mut manifest = committed_manifest(store).await;
    change(&mut manifest);
    // Without this object, a seal could claim the slot of this commit.
    let segment = walgit_proto::keys::log_segment_key(manifest.head_seq + 1);
    store
        .put_bytes(
            &format!("{}{segment}", folder(store).await),
            b"foreign".to_vec(),
            PutMode::Create,
        )
        .await
        .unwrap();
    let refs = tips
        .iter()
        .map(|(name, oid)| Ref {
            name: (*name).into(),
            oid: (*oid).into(),
            ..Default::default()
        })
        .collect();
    seed_refs(store, manifest, refs).await;
}

/// The blob "tip" of [`real_pack`].
const TIP: &str = "71c9f5d5abb0a6d0e0ca6a5fc18fcdb7a1dddc50";

/// What [`contended_seal`] leaves behind.
struct Contended {
    sealed: Sealed,
    /// The manifest of the commit that took the slot of the first attempt.
    foreign: Manifest,
    progress: Vec<walgit_wal::Progress>,
}

/// A seal that loses its first attempt. That attempt sees the commits of `before`, and the commit
/// of `during` takes its log slot.
async fn contended_seal(
    before: impl AsyncFnOnce(&Arc<MemoryStore>),
    during: impl AsyncFnOnce(&Arc<MemoryStore>),
) -> Contended {
    use tokio::time::timeout;
    let limit = std::time::Duration::from_secs(20);
    let mut seen = None;
    let sealed = seal_under(FaultPlan::default(), async |store, link, handle| {
        let progress = handle.subscribe_progress();
        let view = link.gate_next("get", "manifest.pb");
        timeout(limit, view.entered()).await.unwrap();
        before(store).await;
        let claim = link.gate_next("put", "/log/");
        view.release();
        timeout(limit, claim.entered()).await.unwrap();
        during(store).await;
        seen = Some((progress, committed_manifest(store).await));
        claim.release();
    })
    .await;
    let (mut progress, foreign) = seen.unwrap();
    Contended {
        sealed,
        foreign,
        progress: std::iter::from_fn(|| progress.try_recv().ok()).collect(),
    }
}

/// The seal must refuse for `reason`, and the manifest of the foreign commit must stay.
async fn assert_refused(contended: &Contended, reason: &str) {
    let result = &contended.sealed.result;
    assert!(
        matches!(result, Err(error) if error.to_string().contains(reason)),
        "expected the refusal `{reason}`, got {result:?}"
    );
    let committed = committed_manifest(&contended.sealed.store).await;
    assert!(committed.retired_packs.is_empty(), "{reason}");
    assert_eq!(committed, contended.foreign, "{reason}");
}

/// The seal must refuse, and the pack that it wanted to retire must stay live.
async fn assert_uncovered(contended: &Contended) {
    assert_refused(contended, "does not cover current tip").await;
    let live = &contended.foreign.packs;
    assert!(live.iter().any(|p| p.checksum == contended.sealed.replaced));
}

/// The second attempt must seal, and only the replaced pack goes from the live packs.
async fn assert_sealed(contended: &Contended) {
    let sealed = &contended.sealed;
    let committed = committed_manifest(&sealed.store).await;
    let result = &sealed.result;
    assert_eq!(
        result.as_ref().ok(),
        Some(&committed.head_seq),
        "{result:?}"
    );
    assert!(
        committed
            .retired_packs
            .iter()
            .any(|p| p.checksum == sealed.replaced)
    );
    let mut live = contended.foreign.packs.clone();
    live.retain(|p| p.checksum != sealed.replaced);
    let checksums =
        |packs: &[PackRef]| -> Vec<String> { packs.iter().map(|p| p.checksum.clone()).collect() };
    assert_eq!(checksums(&committed.packs), checksums(&live));
}

/// A seal keeps the result of its conservation check, because each attempt compares its inputs and
/// outputs with the live manifest. The commit that takes the slot of the first attempt changes or
/// removes one of them.
#[tokio::test]
async fn a_contended_seal_refuses_a_changed_input_or_output() {
    type Change = fn(&mut Vec<PackRef>);
    // The live packs are the input and then the output.
    let cases: [(&str, Change); 5] = [
        ("replacement output is not committed", |packs| {
            packs.remove(1);
        }),
        ("replacement output descriptor changed", |packs| {
            packs[1].pack_size += 1;
        }),
        ("replacement input scope changed during work", |packs| {
            packs[0].pack_size += 1;
        }),
        ("replacement input scope changed during work", |packs| {
            packs[0].group_coverages.push(PackGroupCoverage::default());
        }),
        ("replacement input retired during work", |packs| {
            packs.remove(0);
        }),
    ];
    for (reason, change) in cases {
        let contended = contended_seal(
            async |_| {},
            async |store| {
                land(store, &[], change).await;
            },
        )
        .await;
        assert_refused(&contended, reason).await;
    }
}

/// The first attempt finds the tip of `main` in a pack. The commit that takes its slot keeps this
/// tip and adds a later one that no pack has. A known tip must not end the check of the others.
#[tokio::test]
async fn a_contended_seal_refuses_a_new_uncovered_tip() {
    let absent = "a".repeat(40);
    let known = ("refs/heads/main", TIP);
    let contended = contended_seal(
        async |store| {
            let pack = real_pack(store, &["tip"]).await;
            land(store, &[known], |packs| packs.push(pack)).await;
        },
        async |store| {
            land(store, &[known, ("refs/tags/absent", &absent)], |_| {}).await;
        },
    )
    .await;
    assert_uncovered(&contended).await;
}

/// The first attempt finds the object of a ref in a pack. The commit that takes its slot moves
/// this ref to an object that no pack has. The pack stays live.
#[tokio::test]
async fn a_contended_seal_refuses_a_known_ref_at_an_uncovered_object() {
    let absent = "a".repeat(40);
    let contended = contended_seal(
        async |store| {
            let pack = real_pack(store, &["tip"]).await;
            land(store, &[("refs/heads/main", TIP)], |packs| packs.push(pack)).await;
        },
        async |store| {
            land(store, &[("refs/heads/main", &absent)], |_| {}).await;
        },
    )
    .await;
    assert_uncovered(&contended).await;
}

/// The first attempt finds the tip in a pack. The commit that takes its slot removes this pack.
#[tokio::test]
async fn a_contended_seal_refuses_a_tip_that_lost_its_pack() {
    let tip = [("refs/tags/tip", TIP)];
    let mut only = String::new();
    let only_pack = &mut only;
    let contended = contended_seal(
        async |store| {
            let pack = real_pack(store, &["tip"]).await;
            only_pack.clone_from(&pack.checksum);
            land(store, &tip, |packs| packs.push(pack)).await;
        },
        async |store| {
            land(store, &tip, |packs| {
                packs.pop().expect("the pack of the tip is the last one");
            })
            .await;
        },
    )
    .await;
    let committed = committed_manifest(&contended.sealed.store).await;
    assert!(committed.packs.iter().all(|p| p.checksum != only));
    assert_uncovered(&contended).await;
}

/// The first attempt finds the tip in a pack. The commit that takes its slot replaces this pack
/// with a different pack that also has the tip.
#[tokio::test]
async fn a_contended_seal_finds_a_tip_in_a_different_pack() {
    let tip = [("refs/heads/main", TIP)];
    let contended = contended_seal(
        async |store| {
            let pack = real_pack(store, &["tip"]).await;
            land(store, &tip, |packs| packs.push(pack)).await;
        },
        async |store| {
            let pack = real_pack(store, &["tip", "new"]).await;
            land(store, &tip, |packs| {
                let last = packs
                    .last_mut()
                    .expect("the pack of the tip is the last one");
                assert_ne!(last.checksum, pack.checksum);
                *last = pack;
            })
            .await;
        },
    )
    .await;
    assert_sealed(&contended).await;
}

/// The commit that takes the slot of the first attempt adds a pack and a tip in this pack.
#[tokio::test]
async fn a_contended_seal_completes_with_a_new_pack() {
    let tip = [("refs/tags/new", "3e5126c4e761fd09582fc517918a1601b218dff0")];
    let contended = contended_seal(
        async |_| {},
        async |store| {
            let pack = real_pack(store, &["new"]).await;
            land(store, &tip, |packs| packs.push(pack)).await;
        },
    )
    .await;
    assert_sealed(&contended).await;
    let committed = committed_manifest(&contended.sealed.store).await;
    assert_eq!(committed.packs.len(), 2);
}

/// Packs are immutable, so a repeated attempt does not compare the inputs with the outputs again.
/// Its notice names only the check that it does.
#[tokio::test]
async fn a_contended_seal_checks_conservation_one_time() {
    use walgit_wal::Progress;
    let contended = contended_seal(
        async |_| {},
        async |store| {
            land(store, &[], |_| {}).await;
        },
    )
    .await;
    assert_sealed(&contended).await;
    let is_check = |event: &&Progress| {
        matches!(event, Progress::Progress { label, total: Some(_), .. }
            if label == "Verifying replacement conservation")
    };
    assert_eq!(contended.progress.iter().filter(is_check).count(), 1);
    let notices: Vec<_> = contended
        .progress
        .iter()
        .filter_map(|event| match event {
            Progress::Notice { text } if text.contains("current tips") => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        [
            "Verifying replacement object conservation and current tips",
            "Verifying current tips of the replacement",
        ]
    );
}

/// The commit that takes the slot of the first attempt changes the descriptor of a live pack. The
/// index that the first attempt validated is then no evidence for this descriptor.
#[tokio::test]
async fn a_contended_seal_validates_a_changed_descriptor_again() {
    let contended = contended_seal(
        async |store| {
            let pack = real_pack(store, &["new"]).await;
            land(store, &[], |packs| packs.push(pack)).await;
        },
        async |store| {
            land(store, &[], |packs| {
                let last = packs.last_mut().expect("the new pack is the last one");
                last.object_count += 1;
            })
            .await;
        },
    )
    .await;
    assert_refused(&contended, "pack index identity mismatch").await;
}

/// A repeated attempt opens only the indexes of new packs, but the cache on the disk keeps the
/// index of each live pack. Without it, the next check can need a download of the index.
#[tokio::test]
async fn a_contended_seal_keeps_the_cached_indexes() {
    let contended = contended_seal(
        async |_| {},
        async |store| {
            let pack = real_pack(store, &["new"]).await;
            land(store, &[], |packs| packs.push(pack)).await;
        },
    )
    .await;
    assert_sealed(&contended).await;
    let sealed = contended.sealed;
    let cache = walgit_wal::remote::idx_dir(sealed.handle.local().path());
    let committed = committed_manifest(&sealed.store).await;
    assert_eq!(committed.packs.len(), 2);
    for pack in &committed.packs {
        let index = cache.join(format!("{}.idx", pack.checksum));
        assert!(index.exists(), "the cache lost the index of a live pack");
    }
}

#[tokio::test]
async fn exact_snapshot_is_not_authority_until_cas_and_corruption_is_rejected() {
    let store = MemoryStore::shared();
    let d = tempfile::tempdir().unwrap();
    let registry = Registry::new(store.clone(), Arc::new(config(d.path())));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "generation one")
        .await
        .unwrap();
    let mut manifest = (*h.manifest()).clone();
    manifest.packs = vec![pack(1)];
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let view = h.publication_view().await.unwrap();
    let snapshot = h.prepare_coverage_snapshot(&view).await.unwrap();
    assert!(h.manifest().packs[0].group_coverages.is_empty());
    let c = classify(
        &pack(1),
        "code",
        &view.config.refs.policy_identity(),
        &snapshot,
        &[pack(1)],
    );
    assert!(
        h.reclassify_packs(std::slice::from_ref(&c), &[])
            .await
            .is_err()
    );
    let d2 = tempfile::tempdir().unwrap();
    let second = fresh(&store, config(d2.path())).await;
    assert!(second.manifest().packs[0].group_coverages.is_empty());
    h.reclassify_packs(&[c], std::slice::from_ref(&snapshot))
        .await
        .unwrap();
    assert_eq!(h.manifest().head_seq, view.manifest.head_seq);
    assert!(h.manifest().revision > view.manifest.revision);
    assert_eq!(h.pin_coverage_refs(1).await.unwrap(), *snapshot.snapshot());
    // A second reader must adopt metadata even with the same WAL head.
    second.sync_refs().await.unwrap();
    assert_eq!(second.manifest().packs[0].group_coverages.len(), 1);
    store
        .put_bytes(
            &format!("{}{}", folder(&store).await, snapshot.key()),
            b"corrupt".to_vec(),
            PutMode::Overwrite,
        )
        .await
        .unwrap();
    assert!(second.pin_coverage_refs(1).await.is_err());
    // A duplicate candidate upload validates existing immutable bytes, too.
    assert!(h.prepare_coverage_snapshot(&view).await.is_err());
}

#[tokio::test]
async fn complete_same_generation_dependencies_and_live_scope_are_required() {
    let store = MemoryStore::shared();
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path());
    cfg.refs.packfiles.insert(
        "extra".into(),
        PackGroupConfig {
            kind: PackGroupKind::Code,
            include: vec!["refs/heads/*".into()],
            subtract: vec!["code".into()],
        },
    );
    let registry = Registry::new(store.clone(), Arc::new(cfg.clone()));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "generation one")
        .await
        .unwrap();
    let mut manifest = (*h.manifest()).clone();
    manifest.packs = vec![pack(1), pack(2)];
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let view = h.publication_view().await.unwrap();
    let snapshot = h.prepare_coverage_snapshot(&view).await.unwrap();
    let policy = cfg.refs.policy_identity();
    let base = classify(&pack(1), "code", &policy, &snapshot, &[pack(1)]);
    let extra = classify(&pack(2), "extra", &policy, &snapshot, &[pack(2)]);
    assert!(
        h.reclassify_packs(
            std::slice::from_ref(&extra),
            std::slice::from_ref(&snapshot)
        )
        .await
        .is_err()
    );
    h.reclassify_packs(
        &[base.clone(), extra.clone()],
        std::slice::from_ref(&snapshot),
    )
    .await
    .unwrap();
    let mut wrong = base.clone();
    wrong.covers_seq += 1;
    assert!(
        h.reclassify_packs(&[wrong], std::slice::from_ref(&snapshot))
            .await
            .is_err()
    );
    let mut missing = base.clone();
    missing.group_coverages[0].packs.push(pack(99).checksum);
    assert!(
        h.reclassify_packs(&[missing], std::slice::from_ref(&snapshot))
            .await
            .is_err()
    );
    let mut stale = base.clone();
    stale.ref_policy = "old-policy".into();
    assert!(
        h.reclassify_packs(&[stale], std::slice::from_ref(&snapshot))
            .await
            .is_err()
    );
    // Reclassification revokes dependent proofs rather than leaving them usable.
    h.reclassify_packs(
        &[PackClassification {
            checksum: pack(1).checksum,
            kind: PackKind::Objects as i32,
            audience: PackAudience::Retained as i32,
            pack_groups: vec!["_retained".into()],
            ..Default::default()
        }],
        &[],
    )
    .await
    .unwrap();
    assert!(
        h.manifest()
            .packs
            .iter()
            .all(|p| p.group_coverages.is_empty())
    );
    assert!(h.reclassify_packs(&[extra], &[snapshot]).await.is_err());
}

#[tokio::test]
async fn old_checkpoint_uses_its_committed_custom_key_including_sha256_placeholders() {
    let store = MemoryStore::shared();
    let d = tempfile::tempdir().unwrap();
    let registry = Registry::new(store.clone(), Arc::new(config(d.path())));
    let h = registry.create(&id(), ObjectFormat::Sha256).await.unwrap();
    let snapshot = RefSnapshot {
        seq: 0,
        object_format: "sha1".into(),
        refs: vec![Ref {
            name: "refs/heads/main".into(),
            oid: "a".repeat(64),
            peeled: String::new(),
        }],
        head_target: "refs/heads/main".into(),
        created_at: None,
    };
    let refs_key = "old/custom/refs.pb";
    let cp_key = "old/custom/checkpoint.pb";
    let cp = Checkpoint {
        seq: 1,
        object_format: "sha256".into(),
        refs_key: refs_key.into(),
        ref_count: 1,
        ..Default::default()
    };
    for (key, bytes) in [
        (refs_key, snapshot.encode_to_vec()),
        (cp_key, cp.encode_to_vec()),
    ] {
        store
            .put_bytes(
                &format!("{}{key}", folder(&store).await),
                bytes,
                PutMode::Create,
            )
            .await
            .unwrap();
    }
    let mut manifest = (*h.manifest()).clone();
    manifest.head_seq = 1;
    manifest.min_seq = 2;
    manifest.revision += 1;
    manifest.checkpoint = Some(CheckpointRef {
        seq: 1,
        key: cp_key.into(),
        ..Default::default()
    });
    seed(&store, &manifest).await;
    let d2 = tempfile::tempdir().unwrap();
    let reader = fresh(&store, config(d2.path())).await;
    let view = reader.publication_view().await.unwrap();
    assert_eq!(view.refs.object_format, "sha256");
    assert_eq!(view.refs.refs[0].oid, "a".repeat(64));
    assert_eq!(view.refs.seq, 1);
}

#[tokio::test]
async fn canonical_checkpoint_and_strict_format_validation() {
    let store = MemoryStore::shared();
    let d = tempfile::tempdir().unwrap();
    let registry = Registry::new(store.clone(), Arc::new(config(d.path())));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "one").await.unwrap();
    let cp = h.write_checkpoint().await.unwrap();
    assert!(cp.refs_key.starts_with("checkpoints/refs/"));
    assert!(cp.key.contains("attempts/"));
    assert_eq!(h.pin_coverage_refs(cp.seq).await.unwrap().seq, cp.seq);
    let mut manifest = (*h.manifest()).clone();
    manifest.format_version = 999;
    seed(&store, &manifest).await;
    let d2 = tempfile::tempdir().unwrap();
    let reader = Registry::new(store.clone(), Arc::new(config(d2.path())));
    assert!(reader.open(&id()).await.is_err());
    assert!(h.sync_refs().await.is_err());
}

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
fn stored_ref_snapshots_do_not_block_a_worker() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = MemoryStore::shared();
        let d = tempfile::tempdir().unwrap();
        let registry = Registry::new(store.clone(), Arc::new(config(d.path())));
        let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
        h.publish_settings("", "test", "generation one")
            .await
            .unwrap();
        let mut manifest = (*h.manifest()).clone();
        manifest.packs = vec![pack(1)];
        manifest.revision += 1;
        seed(&store, &manifest).await;
        let view = h.publication_view().await.unwrap();
        let snapshot = h.prepare_coverage_snapshot(&view).await.unwrap();
        let policy = view.config.refs.policy_identity();
        let c = classify(&pack(1), "code", &policy, &snapshot, &[pack(1)]);
        h.reclassify_packs(&[c], std::slice::from_ref(&snapshot))
            .await
            .unwrap();

        let (read, refs) = waits_for_blocking_thread(h.pin_coverage_refs(1)).await;
        assert_eq!(refs.unwrap(), *snapshot.snapshot());
        let (encode, again) = waits_for_blocking_thread(h.prepare_coverage_snapshot(&view)).await;
        assert_eq!(again.unwrap().key(), snapshot.key());
        assert_eq!([read, encode], [true; 2], "read, encode");
    });
}

/// Store marks for `ids`, each with its time in seconds, and return their descriptor.
async fn put_marks(store: &Arc<MemoryStore>, ids: &[(&str, i64)]) -> UnusedBlobsRef {
    let groups = ids.iter().map(|(id, seconds)| UnusedGroup {
        unused_at: Some(at(*seconds)),
        oids: oid(id).as_slice().to_vec().into(),
    });
    let marks = UnusedBlobs {
        version: 1,
        object_format: "sha1".into(),
        groups: groups.collect(),
    };
    let bytes = marks.encode_to_vec();
    let descriptor = UnusedBlobsRef {
        key: walgit_proto::keys::unused_blobs_key(&bytes),
        count: ids.len() as u64,
        size: bytes.len() as u64,
        marked_revision: 1,
    };
    let key = format!("{}{}", folder(store).await, descriptor.key);
    store
        .put_bytes(&key, bytes, PutMode::Overwrite)
        .await
        .unwrap();
    descriptor
}

fn oid(id: &str) -> gix_hash::ObjectId {
    id.parse().unwrap()
}

fn at(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

/// The blob "conserved" of [`real_pack`].
const CONSERVED: &str = "36bd89f6b9eaa8f9ac71d4793ad78a353c540695";

/// The blob "new" of [`real_pack`].
const NEW: &str = "3e5126c4e761fd09582fc517918a1601b218dff0";

/// What [`delete_under`] leaves behind.
struct Deleted {
    store: Arc<MemoryStore>,
    handle: Arc<RepoHandle>,
    result: Result<u64, walgit_wal::WalError>,
    /// The manifest directly before the last attempt.
    foreign: Manifest,
    input: String,
    _cache: tempfile::TempDir,
}

/// Replace a pack with the blobs "conserved" and "tip" by a pack with `kept`, and delete `ids`.
/// The marks of "tip" and "new" have the times 1 and 2. `during` takes the slot of the first
/// attempt.
async fn delete_under(
    kept: &[&str],
    ids: &[(&str, i64)],
    during: Option<impl AsyncFnOnce(&Arc<MemoryStore>)>,
) -> Deleted {
    delete_beside(kept, ids, async |store, link, _| {
        if let Some(during) = during {
            let claim = link.gate_next("put", "/log/");
            let limit = std::time::Duration::from_secs(20);
            tokio::time::timeout(limit, claim.entered()).await.unwrap();
            during(store).await;
            claim.release();
        }
    })
    .await
}

/// As [`delete_under`], but `meanwhile` runs beside the delete and arms its own gates.
async fn delete_beside(
    kept: &[&str],
    ids: &[(&str, i64)],
    meanwhile: impl AsyncFnOnce(&Arc<MemoryStore>, &FaultStore, &Arc<RepoHandle>),
) -> Deleted {
    delete_with_refs(Vec::new(), kept, ids, meanwhile).await
}

/// As [`delete_beside`], in a repository with `refs`.
async fn delete_with_refs(
    refs: Vec<Ref>,
    kept: &[&str],
    ids: &[(&str, i64)],
    meanwhile: impl AsyncFnOnce(&Arc<MemoryStore>, &FaultStore, &Arc<RepoHandle>),
) -> Deleted {
    let store = MemoryStore::shared();
    let dir = tempfile::tempdir().unwrap();
    let link = FaultStore::new(store.clone(), "delete", 1);
    let registry = Registry::new(link.clone(), Arc::new(config(dir.path())));
    let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
    h.publish_settings("", "test", "generation").await.unwrap();
    let mut manifest = (*h.manifest()).clone();
    let input = real_pack(&store, &["conserved", "tip"]).await;
    let mut output = real_pack(&store, kept).await;
    output.published_at = Some(walgit_proto::time::now());
    output.pack_groups = vec!["_retained".into()];
    output.audience = PackAudience::Retained as i32;
    output.ref_policy = h.effective_config().refs.policy_identity();
    manifest.packs = vec![input.clone()];
    manifest.unused_blobs = Some(put_marks(&store, &[(TIP, 1), (NEW, 2)]).await);
    manifest.revision += 1;
    if refs.is_empty() {
        seed(&store, &manifest).await;
    } else {
        seed_refs(&store, manifest, refs).await;
        manifest = committed_manifest(&store).await;
    }
    let captured = h.publication_view().await.unwrap();
    let tested = NeedsView::of(&h, &captured.manifest, &captured.refs)
        .await
        .unwrap();
    manifest.packs.push(output.clone());
    manifest.revision += 1;
    seed(&store, &manifest).await;
    let lease = walgit_store::coord::try_acquire(
        link.clone(),
        "test-seal-lease",
        "test",
        "seal",
        std::time::Duration::from_mins(1),
    );
    let lease = tokio::sync::Mutex::new(lease.await.unwrap().unwrap());
    let delete = ContentDelete {
        deleted: Arc::new(MarkedSet::new(
            ids.iter().map(|(id, seconds)| (oid(id), at(*seconds))),
        )),
        tested: Arc::new(tested),
        expire: std::collections::BTreeSet::new(),
        delete_after: at(100),
    };
    // It comes first in the join, so it arms its gates before the delete touches the store.
    let contend = async {
        meanwhile(&store, &link, &h).await;
        committed_manifest(&store).await
    };
    let inputs = std::slice::from_ref(&input.checksum);
    let outputs = std::slice::from_ref(&output);
    let (foreign, result) = futures::join!(
        contend,
        h.seal_pack_replacement(&captured, inputs, outputs, &[], &lease, Some(&delete)),
    );
    Deleted {
        store,
        handle: h,
        result,
        foreign,
        input: input.checksum,
        _cache: dir,
    }
}

type NoRival = fn(&Arc<MemoryStore>) -> std::future::Ready<()>;

/// One CAS retires the pack with its end time, names the blob in the record and removes its mark.
/// Another commit without an effect on the needs only costs one attempt.
#[tokio::test]
async fn a_delete_commits_the_packs_the_record_and_the_marks() {
    let deleted = delete_under(
        &["conserved"],
        &[(TIP, 1)],
        Some(async |store: &Arc<MemoryStore>| {
            let pack = real_pack(store, &["other"]).await;
            land(store, &[], |packs| packs.push(pack)).await;
        }),
    )
    .await;
    let seq = deleted.result.unwrap();
    let committed = committed_manifest(&deleted.store).await;
    assert_eq!(committed.head_seq, seq);
    let retired = &committed.retired_packs;
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].checksum, deleted.input);
    assert_eq!(retired[0].delete_after, Some(at(100)));
    let record = committed.absent_blobs.as_ref().unwrap();
    assert_eq!(record.deleted_revision, committed.revision);
    let record = deleted.handle.load_absent(&committed).await.unwrap();
    assert_eq!(record.unwrap().blobs.as_slice(), [oid(TIP)]);
    let marks = deleted.handle.load_unused(&committed).await.unwrap();
    assert_eq!(marks.unwrap().ids().collect::<Vec<_>>(), [oid(NEW)]);
    assert_eq!(committed.unused_blobs.unwrap().marked_revision, 1);
}

/// The next pass can repeat a delete, so a late attempt holds back no push of its host.
#[tokio::test]
async fn a_push_does_not_wait_for_a_late_attempt_of_a_delete() {
    let limit = std::time::Duration::from_secs(20);
    let deleted = delete_beside(&["conserved"], &[(TIP, 1)], async |store, link, handle| {
        let mut claim = link.gate_next("put", "/log/");
        // These commits change no ref, so the plan of the delete stays correct.
        for _ in 1..=3 {
            tokio::time::timeout(limit, claim.entered()).await.unwrap();
            land(store, &[], |_| {}).await;
            let next = link.gate_next("put", "/log/");
            claim.release();
            claim = next;
        }
        tokio::time::timeout(limit, claim.entered()).await.unwrap();
        let pushed = tokio::time::timeout(limit, push_tag(handle, 1)).await;
        claim.release();
        pushed.expect("a push waits for the fourth attempt of a delete");
    })
    .await;
    // The new ref ends the delete.
    let result = &deleted.result;
    assert!(
        matches!(result, Err(walgit_wal::WalError::StateChanged)),
        "{result:?}"
    );
    assert_eq!(committed_manifest(&deleted.store).await, deleted.foreign);
}

/// The outputs have the tag object, so only its target shows that the tag loses its content.
/// The caller of this seal wrongly states that no ref needs the blob.
#[tokio::test]
async fn a_delete_refuses_the_target_of_a_tag() {
    for (target, refused) in [(TIP, true), (CONSERVED, false)] {
        let tag = Ref {
            name: "refs/tags/t".into(),
            oid: CONSERVED.into(),
            peeled: target.into(),
        };
        let none = async |_: &Arc<MemoryStore>, _: &FaultStore, _: &Arc<RepoHandle>| {};
        let deleted = delete_with_refs(vec![tag], &["conserved"], &[(TIP, 1)], none).await;
        if refused {
            let error = deleted.result.unwrap_err().to_string();
            let expected = "replacement deletes the target of refs/tags/t";
            assert!(error.contains(expected), "{error}");
            assert_eq!(committed_manifest(&deleted.store).await, deleted.foreign);
        } else {
            deleted.result.unwrap();
        }
    }
}

/// The outputs lose exactly the blobs of the delete.
#[tokio::test]
async fn a_delete_refuses_another_loss() {
    type Case = (
        &'static [&'static str],
        &'static [(&'static str, i64)],
        &'static str,
    );
    let cases: [Case; 3] = [
        (&["extra"], &[(TIP, 1)], "loses indexed object"),
        (
            &["conserved", "tip", "extra"],
            &[(TIP, 1)],
            "keeps deleted object",
        ),
        (
            &["conserved"],
            &[(TIP, 1), (NEW, 2)],
            "is not in the replacement inputs",
        ),
    ];
    for (kept, ids, reason) in cases {
        let deleted = delete_under(kept, ids, None::<NoRival>).await;
        let error = deleted.result.unwrap_err().to_string();
        assert!(error.contains(reason), "{reason}: {error}");
        assert_eq!(committed_manifest(&deleted.store).await, deleted.foreign);
    }
}

/// The commit that takes the slot of the first attempt makes the plan of the delete too old.
#[tokio::test]
async fn a_contended_delete_refuses_an_old_plan() {
    for case in ["mark gone", "no marks", "mark time", "ref", "pack"] {
        let deleted = delete_under(
            &["conserved"],
            &[(TIP, 1)],
            Some(async |store: &Arc<MemoryStore>| {
                let marks = match case {
                    "mark gone" => Some(put_marks(store, &[(NEW, 2)]).await),
                    "mark time" => Some(put_marks(store, &[(TIP, 3)]).await),
                    "no marks" => None,
                    _ => committed_manifest(store).await.unused_blobs,
                };
                let mut tips = Vec::new();
                if case == "ref" {
                    tips.push(("refs/heads/main", CONSERVED));
                }
                let pack = real_pack(store, &["tip", "other"]).await;
                land_manifest(store, &tips, |manifest| {
                    manifest.unused_blobs = marks;
                    if case == "pack" {
                        manifest.packs.push(pack);
                    }
                })
                .await;
            }),
        )
        .await;
        let result = &deleted.result;
        assert!(
            matches!(result, Err(walgit_wal::WalError::StateChanged)),
            "{case}: {result:?}"
        );
        let committed = committed_manifest(&deleted.store).await;
        assert_eq!(committed, deleted.foreign, "{case}");
    }
}

/// A stalled unit publishes its output after a delete retired its input. The output still has
/// the deleted blob, so no attempt may make it live.
#[tokio::test]
async fn an_output_of_a_retired_input_never_becomes_live() {
    for retired in [false, true] {
        let store = MemoryStore::shared();
        let dir = tempfile::tempdir().unwrap();
        let link = FaultStore::new(store.clone(), "stalled", 1);
        let registry = Registry::new(link.clone(), Arc::new(config(dir.path())));
        let h = registry.create(&id(), ObjectFormat::Sha1).await.unwrap();
        h.publish_settings("", "test", "generation").await.unwrap();
        let input = real_pack(&store, &["conserved", "tip"]).await;
        let kept = real_pack(&store, &["conserved"]).await;
        let output = real_pack(&store, &["conserved", "tip", "extra"]).await;
        land(&store, &[], |packs| packs.push(input.clone())).await;
        drop(h.sync_refs().await.unwrap());
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch
            .path()
            .join(format!("pack-{}.pack", output.checksum));
        for ext in ["pack", "idx"] {
            let key = format!("{}wal/{}.{ext}", folder(&store).await, output.checksum);
            let (_, bytes) = store.get_bytes(&key).await.unwrap().unwrap();
            std::fs::write(path.with_extension(ext), bytes).unwrap();
        }
        let class = PackClassification::from_pack(&output);
        let inputs = std::slice::from_ref(&input.checksum);
        let claim = link.gate_next("put", "/log/");
        let rival = async {
            claim.entered().await;
            land(&store, &[], |packs| {
                if retired {
                    *packs = vec![kept.clone()];
                }
            })
            .await;
            claim.release();
        };
        let publish = h.publish_prepared_pack(&path, &output, class, inputs);
        let both = Box::pin(async { futures::join!(rival, publish) });
        let limit = std::time::Duration::from_secs(20);
        let ((), result) = tokio::time::timeout(limit, both).await.unwrap();
        let live = committed_manifest(&store).await.packs;
        let is_live = live.iter().any(|p| p.checksum == output.checksum);
        assert_eq!(
            (result.is_err(), is_live),
            (retired, !retired),
            "{result:?}"
        );
        if let Err(error) = result {
            assert!(error.to_string().contains("input retired"), "{error}");
        }
    }
}

/// A stopped unit can leave a pack that no manifest names. It gets an end time only if it has
/// an absent blob or no index, and a publish can still make it live.
#[tokio::test]
async fn an_unnamed_pack_with_an_absent_blob_gets_an_end_time() {
    let deleted = delete_under(&["conserved"], &[(TIP, 1)], None::<NoRival>).await;
    deleted.result.unwrap();
    let (store, h) = (&deleted.store, &deleted.handle);
    let holder = real_pack(store, &["tip", "other"]).await.checksum;
    let clean = real_pack(store, &["other"]).await.checksum;
    let no_index = "ab".repeat(20);
    let key = walgit_proto::keys::pack_key(&no_index);
    let body = walgit_store::PutBody::Bytes(b"part".to_vec().into());
    let mode = walgit_store::PutMode::Create;
    walgit_store::ObjectStore::put(h.store(), &key, body, mode.into())
        .await
        .unwrap();

    let expected = std::collections::BTreeSet::from([holder.clone(), no_index]);
    let absent = walgit_git::AbsentSet::from_unsorted(vec![oid(TIP)]);
    let found = h.packs_to_expire(&h.manifest(), &absent).await.unwrap();
    assert_eq!(found, expected);

    // The input of the delete is past its end time, and the new entries are not.
    let report = h.expire_packs().await.unwrap();
    assert_eq!((report.purged, report.remaining), (1, 0));
    let manifest = h.manifest();
    let named: std::collections::BTreeSet<_> = manifest
        .retired_packs
        .iter()
        .filter(|p| !p.deleted)
        .map(|p| p.checksum.clone())
        .collect();
    assert_eq!(named, expected);
    let now = std::time::SystemTime::now();
    for pack in manifest.retired_packs.iter().filter(|p| !p.deleted) {
        assert!(pack.delete_after.is_some() && !pack.is_expired(now));
        assert!(!manifest.serves_pack(&pack.checksum, now), "never live");
    }
    assert!(!manifest.retired_packs.iter().any(|p| p.checksum == clean));

    let revision = manifest.revision;
    h.expire_packs().await.unwrap();
    assert_eq!(h.manifest().revision, revision, "nothing to write");
}

/// The removal of a mark never touches marks that a later calculation wrote.
#[tokio::test]
async fn a_removed_mark_needs_the_marks_that_the_caller_read() {
    let deleted = delete_under(&["conserved"], &[(TIP, 1)], None::<NoRival>).await;
    deleted.result.unwrap();
    let (store, h) = (&deleted.store, &deleted.handle);
    let captured = h.manifest();
    let one = walgit_git::AbsentSet::from_unsorted(vec![oid(NEW)]);
    let none = walgit_git::AbsentSet::from_unsorted(vec![oid(CONSERVED)]);
    assert!(!h.drop_marks(&captured, &none).await.unwrap());

    let newer = put_marks(store, &[(NEW, 5)]).await;
    land_manifest(store, &[], |m| m.unused_blobs = Some(newer.clone())).await;
    assert!(!h.drop_marks(&captured, &one).await.unwrap());
    assert_eq!(committed_manifest(store).await.unused_blobs, Some(newer));

    let captured = h.manifest();
    assert!(h.drop_marks(&captured, &one).await.unwrap());
    let committed = committed_manifest(store).await;
    assert_eq!(committed.unused_blobs, None);
    assert_eq!(committed.content_state, captured.content_state);
}
