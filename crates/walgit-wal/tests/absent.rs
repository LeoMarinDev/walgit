// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! The absent-blob record in the publish paths (D50).

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use gix_hash::ObjectId;
use prost::Message;
use walgit_config::ContentsConfig;
use walgit_git::{AbsentSet, IngestOptions, IngestedPack, ObjectFormat, RepoId};
use walgit_proto::keys;
use walgit_proto::v1::{
    ContentRange, Manifest, RefTransaction, RefUpdate, UnusedBlobs, UnusedBlobsRef, UnusedGroup,
};
use walgit_store::fault::{FaultPlan, FaultStore, snapshot_keys};
use walgit_store::memory::MemoryStore;
use walgit_store::{DynStore, ObjectStore, ObjectStoreExt, PutMode};
use walgit_wal::{AbsentRecord, AbsentUpdate, PublishResult, Registry, RepoHandle, WalError};

const MAIN: &str = "refs/heads/main";
/// Blobs that no pack has.
const Y: &str = "1111111111111111111111111111111111111111";
const Z: &str = "2222222222222222222222222222222222222222";

struct WorkRepo {
    dir: tempfile::TempDir,
}

impl WorkRepo {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let work = Self { dir };
        work.git(&["init", "-q"], "");
        work
    }

    fn git(&self, args: &[&str], input: &str) -> Vec<u8> {
        let mut child = Command::new("git")
            .args(["-c", "user.name=Test", "-c", "user.email=test@test.com"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(self.dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(input.as_bytes()).unwrap();
        drop(stdin);
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "git {args:?}");
        out.stdout
    }

    /// Adds one file. Returns the commit and the blob.
    fn commit(&self, name: &str) -> (String, String) {
        std::fs::write(self.dir.path().join(name), name).unwrap();
        self.git(&["add", "."], "");
        self.git(&["commit", "-q", "-m", name], "");
        let parse = |rev: &str| {
            let out = self.git(&["rev-parse", rev], "");
            String::from_utf8(out).unwrap().trim().to_owned()
        };
        (parse("HEAD"), parse(&format!("HEAD:{name}")))
    }

    /// `revs` as for `git rev-list --stdin`.
    fn pack(&self, revs: &str) -> Vec<u8> {
        self.git(&["pack-objects", "-q", "--stdout", "--revs"], revs)
    }

    /// The same as files, for `add_pack`.
    fn pack_files(&self, revs: &str) -> (PathBuf, PathBuf) {
        let args = ["pack-objects", "-q", "--revs", "extra/pack"];
        std::fs::create_dir_all(self.dir.path().join("extra")).unwrap();
        let name = String::from_utf8(self.git(&args, revs)).unwrap();
        let file = format!("extra/pack-{}.pack", name.trim());
        let pack = self.dir.path().join(file);
        (pack.clone(), pack.with_extension("idx"))
    }
}

struct Instance {
    handle: Arc<RepoHandle>,
    _registry: Arc<Registry>,
    _cache: tempfile::TempDir,
}

fn make_config(cache_dir: &Path) -> walgit_config::Config {
    let mut cfg = walgit_config::Config::default();
    cfg.cache.dir = cache_dir.to_path_buf();
    cfg.wal.batch_window = Duration::from_millis(200);
    cfg.wal.freshness_ttl = Duration::ZERO;
    cfg.wal.fsck_objects = false;
    cfg.wal.check_connectivity = false;
    cfg.wal.snapshot_every_entries = 0;
    cfg.wal.checkpoint_interval = Duration::ZERO;
    cfg.wal.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
    cfg.store.bucket = "test".to_string();
    cfg
}

fn repo_id() -> RepoId {
    RepoId::new("test", "absent").unwrap()
}

async fn create(store: DynStore) -> Instance {
    create_with(store, &ContentsConfig::default()).await
}

/// `rule` is the contents rule of the host.
async fn create_with(store: DynStore, rule: &ContentsConfig) -> Instance {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = make_config(cache.path());
    cfg.contents = rule.clone();
    let registry = Registry::new(store, Arc::new(cfg));
    let handle = registry.create(&repo_id(), ObjectFormat::Sha1).await;
    Instance {
        handle: handle.unwrap(),
        _registry: registry,
        _cache: cache,
    }
}

/// Another instance: the same store, an empty cache.
async fn open(store: DynStore) -> Result<Instance, WalError> {
    let cache = tempfile::tempdir().unwrap();
    let registry = Registry::new(store, Arc::new(make_config(cache.path())));
    let handle = registry.open(&repo_id()).await?;
    Ok(Instance {
        handle,
        _registry: registry,
        _cache: cache,
    })
}

async fn ingest(handle: &RepoHandle, pack: Vec<u8>) -> IngestedPack {
    let options = IngestOptions {
        fsck: false,
        max_bytes: None,
        thin: false,
    };
    let pack = std::io::Cursor::new(pack);
    let ingested = handle.local().ingest_pack(pack, options).await;
    ingested.unwrap().unwrap()
}

fn txn(name: &str, old: &str, new: &str) -> RefTransaction {
    RefTransaction {
        updates: vec![RefUpdate {
            name: name.to_owned(),
            old_oid: old.to_owned(),
            new_oid: new.to_owned(),
            ..Default::default()
        }],
        push_options: vec![],
        atomic: true,
    }
}

fn record(blobs: &[&str]) -> AbsentRecord {
    let ids = blobs.iter().map(|b| ObjectId::from_hex(b.as_bytes()));
    AbsentRecord {
        object_format: "sha1".into(),
        blobs: Arc::new(AbsentSet::from_unsorted(ids.map(Result::unwrap).collect())),
        refused: Arc::default(),
        ranges: vec![ContentRange {
            name: MAIN.into(),
            content_from: Z.into(),
            ..Default::default()
        }],
        paths: vec![],
    }
}

/// Publishes with an update that the caller calculated from the current manifest.
async fn publish(
    handle: &RepoHandle,
    pack: Option<IngestedPack>,
    txn: RefTransaction,
    record: AbsentRecord,
) -> Result<PublishResult, WalError> {
    let update = AbsentUpdate::new(&handle.manifest(), record);
    handle
        .publish_push_with_absent(pack, txn, HashMap::new(), update, false)
        .await
}

/// A repository with `main` at the first commit and a record with these blobs.
async fn with_record(store: DynStore, work: &WorkRepo, blobs: &[&str]) -> (Instance, String) {
    let one = create(store).await;
    let (c1, _) = work.commit("first");
    let pack = ingest(&one.handle, work.pack(&c1)).await;
    let result = publish(&one.handle, Some(pack), txn(MAIN, "", &c1), record(blobs)).await;
    assert_eq!(result.unwrap().seq, 1);
    (one, c1)
}

/// The blobs of the record as another instance reads it from the store.
async fn stored_blobs(store: DynStore) -> Vec<String> {
    let cold = open(store).await.unwrap();
    let record = cold.handle.load_absent(&cold.handle.manifest()).await;
    let record = record.unwrap().unwrap();
    let ids = record.blobs.as_slice().iter();
    ids.map(ToString::to_string).collect()
}

async fn has_pack(handle: &RepoHandle, checksum: &str) -> bool {
    let found = handle.store().head(&keys::pack_key(checksum)).await;
    found.unwrap().is_some()
}

fn local_ref(handle: &RepoHandle, name: &str) -> Option<String> {
    let refs = handle.local().refs().unwrap().refs;
    refs.into_iter().find(|r| r.name == name).map(|r| r.oid)
}

#[tokio::test]
async fn first_record_lands_with_pack_and_refs() {
    let store = MemoryStore::shared();
    let work = WorkRepo::new();
    let (one, c1) = with_record(store.clone(), &work, &[Z]).await;

    let manifest = (*one.handle.manifest()).clone();
    let log = one.handle.read_log(1, None).await.unwrap();
    assert_eq!((manifest.head_seq, log.len()), (1, 1));
    assert!(log[0].pack.is_some() && log[0].txn.is_some());
    assert_eq!(local_ref(&one.handle, MAIN), Some(c1));
    assert_eq!(manifest.format_version, 1002);
    let named = manifest.absent_blobs.clone().unwrap();
    assert_eq!((named.seq, named.count), (1, 1));
    let object = one.handle.store().get_bytes(&named.key).await.unwrap();
    let (_, bytes) = object.unwrap();
    assert_eq!(named.key, keys::absent_blobs_key(&bytes));
    assert_eq!(named.size, bytes.len() as u64);
    assert_eq!(stored_blobs(store.clone()).await, [Z]);

    // The versions 1 and 1001 have their objects directly below the name.
    let objects: walgit_store::DynStore = store.clone();
    let folder = one.handle.store().prefix();
    let name = one.handle.id().store_prefix();
    for key in snapshot_keys(&objects, folder).await.unwrap().keys() {
        let (_, bytes) = store.get_bytes(key).await.unwrap().unwrap();
        let key = key.replacen(folder, &name, 1);
        let put = store.put_bytes(&key, bytes, PutMode::Create);
        put.await.unwrap();
    }
    for (format_version, absent_blobs, opens) in [
        (1, None, true),
        (1001, Some(named.clone()), true),
        (1002, Some(named.clone()), true),
        (1002, None, true),
        (1, Some(named), false),
        (1001, None, false),
        (2, None, false),
    ] {
        let case = format!("{format_version}, {}", absent_blobs.is_some());
        let changed = Manifest {
            format_version,
            absent_blobs,
            storage_id: if format_version == 1002 {
                manifest.storage_id.clone()
            } else {
                String::new()
            },
            ..manifest.clone()
        };
        let bytes = changed.encode_to_vec();
        let put = one
            .handle
            .store()
            .put_bytes(keys::MANIFEST, bytes, PutMode::Overwrite);
        put.await.unwrap();
        match open(store.clone()).await {
            Ok(_) => assert!(opens, "{case}"),
            Err(WalError::Corrupt(_)) => assert!(!opens, "{case}"),
            Err(other) => panic!("{case}: {other}"),
        }
    }
}

/// The CAS of a changed record lands, but the store answers 412. The push is durable, so the
/// writer must keep its segment and its record.
#[tokio::test]
async fn a_landed_cas_answered_412_keeps_the_record() {
    let truth = MemoryStore::shared();
    let link = FaultStore::new(truth.clone(), "landed-412", 1);
    let work = WorkRepo::new();
    let (one, c1) = with_record(link.clone(), &work, &[Z]).await;
    let handle = &one.handle;
    let (c2, _) = work.commit("second");
    let pack = ingest(handle, work.pack(&format!("{c2}\n^{c1}\n"))).await;

    let landed_412 = FaultPlan {
        p_cas_fail_after: 1.0,
        ..Default::default()
    };
    link.set(landed_412.with_only(&[keys::MANIFEST]));
    let pushed = publish(handle, Some(pack), txn(MAIN, &c1, &c2), record(&[Z, Y])).await;
    link.heal();

    let cold = open(truth.clone()).await.unwrap();
    let manifest = cold.handle.manifest();
    for segment in &manifest.log_segments {
        let found = cold.handle.store().head(&segment.key).await.unwrap();
        assert!(found.is_some(), "the manifest lists {}", segment.key);
    }
    assert_eq!(pushed.unwrap().seq, 2);
    assert_eq!(manifest.head_seq, 2);
    assert_eq!(manifest.absent_blobs, handle.manifest().absent_blobs);
    assert_eq!(stored_blobs(truth.clone()).await, [Y, Z]);

    // The writer holds the record that landed, so its next change is not a conflict.
    let next = txn("refs/heads/next", "", &c2);
    let again = publish(handle, None, next, record(&[Z])).await;
    assert_eq!(again.unwrap().seq, 3);
    assert_eq!(stored_blobs(truth).await, [Z]);
}

#[tokio::test]
async fn second_update_of_a_batch_conflicts() {
    let link = FaultStore::new(MemoryStore::shared(), "one", 1);
    let work = WorkRepo::new();
    let (one, c1) = with_record(link.clone(), &work, &[Z]).await;
    let handle = &one.handle;
    let names = ["refs/heads/a", "refs/heads/b"];
    let (c2, _) = work.commit("a");
    let (c3, _) = work.commit("b");
    let packs = [
        work.pack(&format!("{c2}\n^{c1}\n")),
        work.pack(&format!("{c3}\n^{c2}\n")),
    ];
    let a = ingest(handle, packs[0].clone()).await;
    let b = ingest(handle, packs[1].clone()).await;
    let checksums = [a.checksum.to_string(), b.checksum.to_string()];

    // The publisher waits in the CAS of another request while these three queue up.
    let gate = link.gate_next("put", keys::MANIFEST);
    let blocker = handle.publish_push(None, txn("refs/heads/x", "", &c1), HashMap::new(), None);
    let queue = async {
        gate.entered().await;
        let release = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            gate.release();
        };
        tokio::join!(
            publish(handle, Some(a), txn(names[0], "", &c2), record(&[Z, Y])),
            publish(handle, Some(b), txn(names[1], "", &c3), record(&[Y])),
            handle.publish_push(None, txn("refs/heads/c", "", &c1), HashMap::new(), None),
            release,
        )
    };
    let (blocked, (a, b, c, ())) = tokio::join!(blocker, queue);
    assert_eq!(blocked.unwrap().seq, 2);
    assert!(c.unwrap().seq > 2);
    let lost = usize::from(a.is_ok());
    let (winner, loser) = if lost == 1 { (a, b) } else { (b, a) };
    assert!(winner.unwrap().seq > 2);
    assert!(matches!(loser, Err(WalError::AbsentConflict)));

    let manifest = handle.manifest();
    assert_eq!((manifest.head_seq, manifest.log_segments.len()), (4, 3));
    assert_eq!(local_ref(handle, names[lost]), None);
    assert!(local_ref(handle, names[1 - lost]).is_some());
    assert!(!has_pack(handle, &checksums[lost]).await);
    assert!(has_pack(handle, &checksums[1 - lost]).await);

    let pack = ingest(handle, packs[lost].clone()).await;
    let tip = [&c2, &c3][lost];
    let again = publish(handle, Some(pack), txn(names[lost], "", tip), record(&[Y])).await;
    assert_eq!(again.unwrap().seq, 5);
    assert!(has_pack(handle, &checksums[lost]).await);
}

#[tokio::test]
async fn own_pack_leaves_the_record() {
    let store = MemoryStore::shared();
    let work = WorkRepo::new();
    let (c2, x) = {
        work.commit("first");
        work.commit("x")
    };
    let work = (work, WorkRepo::new());
    let (one, c1) = with_record(store.clone(), &work.1, &[&x, Z]).await;
    let handle = &one.handle;
    assert_eq!(handle.manifest().absent_blobs.as_ref().unwrap().count, 2);

    let pack = ingest(handle, work.0.pack(&c2)).await;
    let update = txn(MAIN, &c1, &c2);
    let result = publish(handle, Some(pack), update, record(&[&x, Z])).await;
    assert_eq!(result.unwrap().seq, 2);
    let named = handle.manifest().absent_blobs.clone().unwrap();
    assert_eq!((named.count, named.seq), (1, 2));
    assert_eq!(stored_blobs(store).await, [Z]);

    let before = handle.manifest();
    let same = publish(handle, None, txn(MAIN, &c2, &c2), record(&[Z])).await;
    assert_eq!(same.unwrap().seq, 0);
    assert_eq!(*handle.manifest(), *before);
}

#[tokio::test]
async fn stale_update_drops_blobs_that_landed() {
    let store = MemoryStore::shared();
    let work = WorkRepo::new();
    let (one, c1) = with_record(store.clone(), &work, &[Z]).await;
    let two = open(store.clone()).await.unwrap();
    let base = two.handle.manifest();
    assert_eq!(base.head_seq, 1);
    let first = ObjectId::from_hex(base.packs[0].checksum.as_bytes()).unwrap();
    let dir = walgit_wal::remote::idx_dir(two.handle.local().path());
    std::fs::create_dir_all(&dir).unwrap();
    let cached = dir.join(format!("{first}.idx"));
    let index = one.handle.local().pack_path(&first).with_extension("idx");
    std::fs::copy(index, &cached).unwrap();

    let (c2, x) = work.commit("x");
    let pack = ingest(&one.handle, work.pack(&format!("{c2}\n^{c1}\n"))).await;
    let result = publish(&one.handle, Some(pack), txn(MAIN, &c1, &c2), record(&[Z])).await;
    assert_eq!(result.unwrap().seq, 2);
    // The key did not move, so only the index of the new pack shows the blob.
    let key = |handle: &RepoHandle| handle.manifest().absent_blobs.clone().unwrap().key;
    assert_eq!(key(&one.handle), key(&two.handle));

    let update = AbsentUpdate::new(&base, record(&[&x, Y, Z]));
    let new_ref = txn("refs/heads/two", "", &c1);
    let result = two
        .handle
        .publish_push_with_absent(None, new_ref, HashMap::new(), update, true)
        .await;
    assert_eq!(result.unwrap().seq, 3, "the first attempt is stale");
    assert_eq!(stored_blobs(store).await, [Y, Z]);
    assert!(cached.exists(), "the cache keeps the index of a live pack");
}

#[tokio::test]
async fn unguarded_pack_is_refused() {
    let store = MemoryStore::shared();
    let work = WorkRepo::new();
    let (one, c1) = with_record(store, &work, &[Z]).await;
    let (c2, _) = work.commit("second");
    let bytes = work.pack(&format!("{c2}\n^{c1}\n"));
    let pack = ingest(&one.handle, bytes.clone()).await;
    let checksum = pack.checksum.to_string();
    let push = one
        .handle
        .publish_push(Some(pack), txn(MAIN, &c1, &c2), HashMap::new(), None);
    assert!(matches!(push.await, Err(WalError::AbsentConflict)));
    assert!(!has_pack(&one.handle, &checksum).await);
    let refs_only = txn("refs/heads/two", "", &c1);
    let push = one
        .handle
        .publish_push(None, refs_only, HashMap::new(), None);
    assert_eq!(push.await.unwrap().seq, 2);

    // The first record lands after the push captured its manifest.
    let store = MemoryStore::shared();
    let one = create(store.clone()).await;
    let pack = ingest(&one.handle, work.pack(&c1)).await;
    let push = one
        .handle
        .publish_push(Some(pack), txn(MAIN, "", &c1), HashMap::new(), None);
    assert_eq!(push.await.unwrap().seq, 1);
    let two = open(store.clone()).await.unwrap();
    let first = publish(&two.handle, None, txn(MAIN, &c1, &c1), record(&[Z])).await;
    assert_eq!(first.unwrap().seq, 2);
    assert_eq!(one.handle.manifest().head_seq, 1);
    let pack = ingest(&one.handle, bytes).await;
    let update = txn(MAIN, &c1, &c2);
    let push = one
        .handle
        .publish_push_synced(Some(pack), update, HashMap::new(), None);
    assert!(matches!(push.await, Err(WalError::AbsentConflict)));
    let cold = open(store).await.unwrap();
    let manifest = cold.handle.manifest();
    assert_eq!(manifest.head_seq, 2);
    assert!(manifest.packs.iter().all(|p| p.checksum != checksum));
    assert_eq!(local_ref(&one.handle, MAIN), Some(c1));
}

#[tokio::test]
async fn added_pack_leaves_the_record() {
    let store = MemoryStore::shared();
    let work = WorkRepo::new();
    let source = WorkRepo::new();
    let (c2, x) = source.commit("x");
    let (one, _) = with_record(store.clone(), &work, &[&x, Z]).await;
    let handle = &one.handle;

    let (pack, idx) = source.pack_files(&c2);
    let seq = handle.add_pack(&pack, &idx, 1, None).await.unwrap();
    let manifest = handle.manifest();
    let named = manifest.absent_blobs.clone().unwrap();
    assert_eq!((named.seq, named.count, manifest.head_seq), (seq, 1, seq));
    assert_eq!(manifest.format_version, 1002);
    assert_eq!(stored_blobs(store.clone()).await, [Z]);
    let known = handle.load_absent(&manifest).await.unwrap().unwrap();
    assert_eq!(known.blobs.len(), 1);

    let (c3, _) = source.commit("other");
    let (pack, idx) = source.pack_files(&format!("{c3}\n^{c2}\n"));
    let next = handle.add_pack(&pack, &idx, 1, None).await.unwrap();
    let manifest = handle.manifest();
    assert_eq!((next, manifest.head_seq), (seq + 1, seq + 1));
    assert_eq!(manifest.absent_blobs, Some(named));
}

#[tokio::test]
async fn wrong_record_does_not_fail_its_batch() {
    let work = WorkRepo::new();
    let one = create(MemoryStore::shared()).await;
    let (c1, _) = work.commit("first");
    let pack = ingest(&one.handle, work.pack(&c1)).await;
    let mut wrong = record(&[Z]);
    wrong.ranges.push(wrong.ranges[0].clone());
    let (refused, landed) = tokio::join!(
        publish(&one.handle, None, txn("refs/heads/two", "", &c1), wrong),
        one.handle
            .publish_push(Some(pack), txn(MAIN, "", &c1), HashMap::new(), None),
    );
    assert!(matches!(refused, Err(WalError::Invalid(_))));
    assert_eq!(landed.unwrap().seq, 1);
    assert!(one.handle.manifest().absent_blobs.is_none());
    assert_eq!(one.handle.manifest().format_version, 1002);
}

#[tokio::test]
async fn damaged_record_stops_writers_only() {
    for case in ["missing", "changed", "late"] {
        let store = MemoryStore::shared();
        let work = WorkRepo::new();
        let (one, c1) = with_record(store.clone(), &work, &[Z]).await;
        let objects = one.handle.store();
        let mut manifest = (*one.handle.manifest()).clone();
        let named = manifest.absent_blobs.as_mut().unwrap();
        let key = named.key.clone();
        let (_, bytes) = objects.get_bytes(&key).await.unwrap().unwrap();
        let mut bytes = bytes.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        named.seq = 9;
        let late = manifest.encode_to_vec();
        match case {
            "missing" => objects.delete(&key, None).await.unwrap(),
            "changed" => drop(
                objects
                    .put_bytes(&key, bytes, PutMode::Overwrite)
                    .await
                    .unwrap(),
            ),
            _ => drop(
                objects
                    .put_bytes(keys::MANIFEST, late, PutMode::Overwrite)
                    .await
                    .unwrap(),
            ),
        }
        let before = objects.get_bytes(keys::MANIFEST).await.unwrap().unwrap().1;

        let two = open(store).await.unwrap();
        let load = two
            .handle
            .load_absent(&two.handle.manifest())
            .await
            .map(drop);
        let (c2, _) = work.commit("second");
        let (pack, idx) = work.pack_files(&format!("{c2}\n^{c1}\n"));
        let add = two.handle.add_pack(&pack, &idx, 1, None).await.map(drop);
        for result in [load, add] {
            let Err(WalError::Corrupt(reason)) = result else {
                panic!("{case}: {result:?}");
            };
            assert!(reason.contains(&key), "{case}: {reason}");
        }
        let after = objects.get_bytes(keys::MANIFEST).await.unwrap().unwrap().1;
        assert_eq!(before, after, "{case}");
        assert_eq!(objects.list("log/", None).count().await, 1, "{case}");
        drop(two.handle.sync_refs().await.unwrap());
        assert_eq!(local_ref(&two.handle, MAIN), Some(c1), "{case}");
    }
}

fn text_only() -> ContentsConfig {
    ContentsConfig {
        text_only: true,
        ..Default::default()
    }
}

/// One attempt with a valid request beside a pack that nobody tested. The refs of the
/// pack are wrong too, so the request gets a conflict of its refs, but the pack must stay out.
#[tokio::test]
async fn an_untested_pack_with_a_wrong_ref_stays_out_of_the_store() {
    let work = WorkRepo::new();
    let one = create_with(MemoryStore::shared(), &text_only()).await;
    let handle = &one.handle;
    let (c1, _) = work.commit("first");
    let (c2, _) = work.commit("second");
    let tested = ingest(handle, work.pack(&c1)).await;
    let empty = AbsentRecord {
        ranges: vec![],
        ..record(&[])
    };
    let update = AbsentUpdate::new(&handle.manifest(), empty).tested(Arc::new(text_only()));
    let pushed = handle
        .publish_push_with_absent(
            Some(tested),
            txn(MAIN, "", &c1),
            HashMap::new(),
            update,
            false,
        )
        .await;
    assert_eq!(pushed.unwrap().seq, 1);
    let manifest = handle.manifest();
    assert!(manifest.absent_blobs.is_none(), "no blob is absent");

    let pack = ingest(handle, work.pack(&format!("{c2}\n^{c1}\n"))).await;
    let checksum = pack.checksum.to_string();
    let (refused, landed) = tokio::join!(
        handle.publish_push(Some(pack), txn(MAIN, &c2, &c2), HashMap::new(), None),
        handle.publish_push(None, txn("refs/heads/two", "", &c1), HashMap::new(), None),
    );
    assert!(refused.unwrap().per_ref[0].1.is_err());
    assert_eq!(landed.unwrap().seq, 2);
    assert!(!has_pack(handle, &checksum).await);
}

#[tokio::test]
async fn a_pack_needs_the_test_of_the_present_rule() {
    let work = WorkRepo::new();
    let one = create_with(MemoryStore::shared(), &text_only()).await;
    let handle = &one.handle;
    let (c1, _) = work.commit("first");
    let bytes = work.pack(&c1);
    let pack = ingest(handle, bytes.clone()).await;
    let checksum = pack.checksum.to_string();
    let push = handle.publish_push(Some(pack), txn(MAIN, "", &c1), HashMap::new(), None);
    assert!(matches!(push.await, Err(WalError::AbsentConflict)));
    let other = ContentsConfig {
        max_file_bytes: Some(1),
        ..text_only()
    };
    for (rule, passes) in [
        (ContentsConfig::default(), false),
        (other, false),
        (text_only(), true),
    ] {
        let pack = ingest(handle, bytes.clone()).await;
        let update = AbsentUpdate::new(&handle.manifest(), record(&[Z])).tested(Arc::new(rule));
        let main = txn(MAIN, "", &c1);
        let push = handle.publish_push_with_absent(Some(pack), main, HashMap::new(), update, false);
        match push.await {
            Ok(_) => assert!(passes),
            Err(WalError::AbsentConflict) => assert!(!passes),
            Err(other) => panic!("{other}"),
        }
        assert_eq!(has_pack(handle, &checksum).await, passes);
    }

    let (c2, _) = work.commit("second");
    let (pack, idx) = work.pack_files(&format!("{c2}\n^{c1}\n"));
    let name = pack.file_stem().unwrap().to_str().unwrap();
    let checksum = name.strip_prefix("pack-").unwrap();
    let added = handle.add_pack(&pack, &idx, 1, None).await;
    assert!(matches!(added, Err(WalError::AbsentConflict)));
    let local = handle.local().packs().unwrap();
    assert!(local.iter().all(|p| p.checksum.to_string() != checksum));
    assert!(!has_pack(handle, checksum).await);
    let rule = text_only();
    let added = handle.add_tested_pack(&pack, &idx, 1, None, &rule);
    assert_eq!(added.await.unwrap(), 2);
    assert!(has_pack(handle, checksum).await);
}

#[tokio::test]
async fn wrong_saved_settings_do_not_turn_the_rule_off() {
    for (saved, lands) in [
        ("[contents]\nmax_file_bytes = 0\n", false),
        ("[contents\n", false),
        ("[packs]\nunknown = 1\n", true),
    ] {
        let store = MemoryStore::shared();
        let work = WorkRepo::new();
        let first = create(store.clone()).await;
        let settings = "[packs]\nenabled = true\n";
        let set = first.handle.publish_settings(settings, "operator", "seed");
        set.await.unwrap();
        let mut manifest = (*first.handle.manifest()).clone();
        manifest.settings.as_mut().unwrap().toml = saved.into();
        let bytes = manifest.encode_to_vec();
        let prefixed = first.handle.store();
        let put = prefixed.put_bytes(keys::MANIFEST, bytes, PutMode::Overwrite);
        put.await.unwrap();

        let one = open(store).await.unwrap();
        let (handle, manifest) = (&one.handle, one.handle.manifest());
        let known = [
            handle.contents_for(&manifest),
            handle.contents_for(&manifest),
        ];
        match &known {
            [Ok(a), Ok(b)] => assert!(lands && Arc::ptr_eq(a, b), "{saved}: parsed again"),
            [Err(WalError::Invalid(_)), Err(WalError::Invalid(_))] => assert!(!lands, "{saved}"),
            other => panic!("{saved}: {other:?}"),
        }
        let (c1, _) = work.commit("first");
        let pack = ingest(handle, work.pack(&c1)).await;
        let checksum = pack.checksum.to_string();
        let push = handle.publish_push(Some(pack), txn(MAIN, "", &c1), HashMap::new(), None);
        match push.await {
            Ok(_) => assert!(lands, "{saved}"),
            Err(WalError::Invalid(_)) => assert!(!lands, "{saved}"),
            Err(other) => panic!("{saved}: {other}"),
        }
        assert_eq!(has_pack(handle, &checksum).await, lands, "{saved}");
    }
}

/// The state after a batch that deleted contents. Returns the revision before it.
async fn after_a_delete(handle: &RepoHandle) -> u64 {
    let before = handle.manifest().revision;
    let changed = handle
        .change_manifest(|manifest| {
            let revision = manifest.revision;
            manifest.absent_blobs.as_mut().unwrap().deleted_revision = revision;
            true
        })
        .await;
    assert!(changed.unwrap());
    before
}

/// The state after a request that marked these blobs.
async fn with_marks(handle: &RepoHandle, blobs: &[&str]) {
    let mut ids: Vec<_> = blobs
        .iter()
        .map(|b| ObjectId::from_hex(b.as_bytes()).unwrap())
        .collect();
    ids.sort_unstable();
    let oids: Vec<u8> = ids.iter().flat_map(|id| id.as_slice().to_vec()).collect();
    let bytes = UnusedBlobs {
        version: 1,
        object_format: "sha1".into(),
        groups: vec![UnusedGroup {
            unused_at: Some(walgit_proto::time::now()),
            oids: oids.into(),
        }],
    }
    .encode_to_vec();
    let key = keys::unused_blobs_key(&bytes);
    let size = bytes.len() as u64;
    let put = handle.store().put_bytes(&key, bytes, PutMode::Create).await;
    put.unwrap();
    let changed = handle
        .change_manifest(|manifest| {
            manifest.content_state = manifest.revision;
            manifest.unused_blobs = Some(UnusedBlobsRef {
                key: key.clone(),
                count: ids.len() as u64,
                size,
                marked_revision: manifest.revision,
            });
            true
        })
        .await;
    assert!(changed.unwrap());
}

/// Each entry point that sets a ref without a record. `name` keeps the refs apart.
async fn each_entry_point(
    handle: &RepoHandle,
    name: &str,
    tip: &str,
    base: Option<u64>,
) -> Vec<Result<PublishResult, WalError>> {
    let new = |n: u8| txn(&format!("refs/heads/{name}{n}"), "", tip);
    let meta = HashMap::new;
    let now = std::time::SystemTime::now;
    vec![
        handle.publish_push(None, new(1), meta(), base).await,
        handle.publish_push_synced(None, new(2), meta(), base).await,
        handle
            .publish_push_at(None, new(3), meta(), now(), base)
            .await,
        handle.publish_ref_update(new(4), meta(), base).await,
    ]
}

#[tokio::test]
async fn a_test_from_before_a_delete_sets_no_ref() {
    let work = WorkRepo::new();
    let (one, c1) = with_record(MemoryStore::shared(), &work, &[Z]).await;
    let handle = &one.handle;
    for result in each_entry_point(handle, "without", &c1, None).await {
        let result = result.unwrap();
        assert!(result.seq > 0, "{:?}", result.per_ref);
    }

    let old = handle.manifest();
    let before = after_a_delete(handle).await;
    let deleted = handle.manifest();
    for base in [None, Some(before)] {
        for result in each_entry_point(handle, "old", &c1, base).await {
            assert!(matches!(result, Err(WalError::AbsentConflict)), "{base:?}");
        }
    }
    let new_ref = txn("refs/heads/old5", "", &c1);
    let update = AbsentUpdate::new(&old, record(&[Z]));
    let result = handle
        .publish_push_with_absent(None, new_ref, HashMap::new(), update, false)
        .await;
    assert!(matches!(result, Err(WalError::AbsentConflict)));
    assert_eq!(*handle.manifest(), *deleted);
    assert_eq!(local_ref(handle, "refs/heads/old1"), None);

    for result in each_entry_point(handle, "new", &c1, Some(deleted.revision)).await {
        assert!(result.unwrap().seq > 0);
    }
    // A delete of a ref needs no contents.
    let delete = txn("refs/heads/new1", &c1, "");
    let result = handle.publish_push(None, delete, HashMap::new(), None);
    assert!(result.await.unwrap().seq > 0);
}

#[tokio::test]
async fn each_later_record_keeps_the_revision_of_the_last_delete() {
    let source = WorkRepo::new();
    let (c1, x) = source.commit("x");
    let (c2, y) = source.commit("y");
    let work = WorkRepo::new();
    let store = MemoryStore::shared();
    let (one, main) = with_record(store.clone(), &work, &[&x, &y]).await;
    let handle = &one.handle;
    let before = after_a_delete(handle).await;
    let deleted = handle.manifest().absent_blobs.clone().unwrap();
    let check = async |count: u64| {
        let named = handle.manifest().absent_blobs.clone().unwrap();
        assert_eq!(named.count, count);
        assert_eq!(named.deleted_revision, deleted.deleted_revision);
        for base in [None, Some(before)] {
            for result in each_entry_point(handle, "old", &main, base).await {
                assert!(matches!(result, Err(WalError::AbsentConflict)));
            }
        }
    };
    check(2).await;

    let pack = ingest(handle, source.pack(&c1)).await;
    let update = txn("refs/heads/x", "", &c1);
    let result = publish(handle, Some(pack), update, record(&[&x, &y])).await;
    assert!(result.unwrap().seq > 0);
    check(1).await;

    let (pack, idx) = source.pack_files(&format!("{c2}\n^{c1}\n"));
    handle.add_pack(&pack, &idx, 1, None).await.unwrap();
    check(0).await;

    let again = txn("refs/heads/again", "", &c2);
    let result = publish(handle, None, again, record(&[Z])).await;
    assert!(result.unwrap().seq > 0);
    check(1).await;
    assert_eq!(stored_blobs(store).await, [Z]);
}

#[tokio::test]
async fn a_new_ref_without_a_calculation_removes_all_marks() {
    let work = WorkRepo::new();
    let (one, c1) = with_record(MemoryStore::shared(), &work, &[Z]).await;
    let handle = &one.handle;
    let before = handle.manifest().revision;
    with_marks(handle, &[Y, Z]).await;
    let marked = handle.manifest();
    for result in each_entry_point(handle, "old", &c1, Some(before)).await {
        assert!(matches!(result, Err(WalError::AbsentConflict)));
    }
    assert_eq!(*handle.manifest(), *marked);

    let source = WorkRepo::new();
    let (tip, _) = source.commit("other");
    let (pack, idx) = source.pack_files(&tip);
    handle.add_pack(&pack, &idx, 1, None).await.unwrap();
    let packed = handle.manifest();
    assert_eq!(packed.unused_blobs, marked.unused_blobs);
    assert_eq!(packed.content_state, marked.content_state);

    let new = txn("refs/heads/new", "", &c1);
    let push = handle.publish_push(None, new, HashMap::new(), Some(packed.revision));
    assert!(push.await.unwrap().seq > 0);
    let pushed = handle.manifest();
    assert_eq!(pushed.unused_blobs, None);
    assert_eq!(pushed.content_state, pushed.revision);

    with_marks(handle, &[Y]).await;
    let marks = handle.manifest().unused_blobs.clone();
    let delete = txn("refs/heads/new", &c1, "");
    let push = handle.publish_push(None, delete, HashMap::new(), None);
    assert!(push.await.unwrap().seq > 0);
    let after = handle.manifest();
    assert_eq!(after.unused_blobs, marks, "a delete keeps each mark");
    assert_eq!(after.content_state, after.revision);
}

#[tokio::test]
async fn an_equal_fetch_raises_only_a_present_number() {
    let work = WorkRepo::new();
    let (one, _) = with_record(MemoryStore::shared(), &work, &[Z]).await;
    let handle = &one.handle;
    let first = handle.manifest();
    assert!(!handle.touch_content_state(first.revision).await.unwrap());
    assert_eq!(*handle.manifest(), *first);

    with_marks(handle, &[Y]).await;
    let marked = handle.manifest();
    let old = handle.touch_content_state(first.revision).await;
    assert!(matches!(old, Err(WalError::AbsentConflict)));
    assert!(handle.touch_content_state(marked.revision).await.unwrap());
    let touched = handle.manifest();
    assert_eq!(touched.content_state, touched.revision);
    assert!(touched.content_state > marked.content_state);
    assert_eq!(touched.unused_blobs, marked.unused_blobs);
    assert_eq!(touched.head_seq, marked.head_seq);

    let before = after_a_delete(handle).await;
    let old = handle.touch_content_state(before).await;
    assert!(matches!(old, Err(WalError::AbsentConflict)));
}

/// A repository without a request for marks has no byte of the new fields.
#[tokio::test]
async fn without_a_request_the_stored_bytes_have_no_new_field() {
    let store: DynStore = MemoryStore::shared();
    let work = WorkRepo::new();
    let (one, c1) = with_record(store.clone(), &work, &[Z]).await;
    let handle = &one.handle;
    let (c2, _) = work.commit("second");
    let pack = ingest(handle, work.pack(&format!("{c2}\n^{c1}\n"))).await;
    let push = publish(handle, Some(pack), txn(MAIN, &c1, &c2), record(&[Z])).await;
    assert!(push.unwrap().seq > 0);
    let new = txn("refs/heads/new", "", &c1);
    let push = handle.publish_push(None, new, HashMap::new(), None).await;
    assert!(push.unwrap().seq > 0);
    let stored = handle.store().get_bytes(keys::MANIFEST).await;
    let bytes = stored.unwrap().unwrap().1;
    let mut old = Manifest::decode(bytes.clone()).unwrap();
    old.content_state = 0;
    old.unused_blobs = None;
    old.absent_blobs.as_mut().unwrap().deleted_revision = 0;
    for pack in &mut old.retired_packs {
        pack.delete_after = None;
        pack.deleted = false;
        pack.purged = false;
    }
    assert_eq!(old.encode_to_vec(), bytes);
    let listed = snapshot_keys(&store, "").await.unwrap();
    assert!(listed.keys().any(|key| key.ends_with(keys::MANIFEST)));
    assert!(listed.keys().all(|key| !key.contains(keys::UNUSED_DIR)));
}
