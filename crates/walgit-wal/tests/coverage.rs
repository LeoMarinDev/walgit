#![allow(clippy::unwrap_used, clippy::field_reassign_with_default)]
//! Authority tests use small manifest fixtures. Retirement tests also use real
//! Git indexes to exercise conservation independently of producer assertions.
use prost::Message;
use std::sync::Arc;
use walgit_config::{Config, PackGroupConfig, PackGroupKind};
use walgit_git::{ObjectFormat, RepoId};
use walgit_proto::v1::{
    Checkpoint, CheckpointRef, Manifest, PackAudience, PackGroupCoverage, PackKind, PackRef, Ref,
    RefSnapshot, RefTransaction, RefUpdate,
};
use walgit_store::{
    ObjectStoreExt, PutMode,
    fault::{FaultPlan, FaultStore},
    memory::MemoryStore,
};
use walgit_wal::{CoverageSnapshot, PackClassification, Registry, RepoHandle};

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
        .seal_pack_replacement(&captured, &inputs, &[wrong], &[], &lease)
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
        .seal_pack_replacement(&captured, &inputs, &[output.clone()], &[], &lease)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not cover current tip"),
        "{error}"
    );
    assert!(h.manifest().retired_packs.is_empty());
    seed_next_refs(&store, &h, vec![]).await;
    let seq = h
        .seal_pack_replacement(&captured, &inputs, &[output.clone()], &[], &lease)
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
        h.seal_pack_replacement(&captured, &inputs, &[output], &[], &lease)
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
    let mut manifest = committed_manifest(store).await;
    change(&mut manifest.packs);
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
