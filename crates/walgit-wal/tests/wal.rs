#![allow(
    clippy::cast_sign_loss,
    clippy::field_reassign_with_default,
    clippy::unreadable_literal,
    clippy::zombie_processes
)]
// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used)]

//! Integration tests for walgit-wal.
//!
//! Uses `MemoryStore` + real `LocalRepo` tempdir + upstream git to create
//! objects/packs.

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use walgit_git::{IngestOptions, ObjectFormat, RepoId};
use walgit_proto::v1::{EntryKind, RefTransaction, RefUpdate};
use walgit_store::ObjectStore;
use walgit_store::memory::MemoryStore;
use walgit_wal::{Registry, WalError};

use std::io::Write;

// ---- test helpers ----

struct WorkRepo {
    dir: tempfile::TempDir,
}

impl WorkRepo {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        Command::new("git")
            .args(["config", "user.name", "Test"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        Command::new("git")
            .args(["config", "user.email", "test@test.com"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        Command::new("git")
            .args(["config", "commit.gpgsign", "false"])
            .current_dir(dir.path())
            .output()
            .unwrap();
        WorkRepo { dir }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn commit(&self, msg: &str, content: &str) -> String {
        let fname = format!("file_{}.txt", msg.replace(' ', "_"));
        std::fs::write(self.path().join(&fname), content).unwrap();
        Command::new("git")
            .args(["add", "."])
            .current_dir(self.path())
            .output()
            .unwrap();
        Command::new("git")
            .args(["commit", "-q", "-m", msg])
            .current_dir(self.path())
            .output()
            .unwrap();
        self.head()
    }

    fn head(&self) -> String {
        let out = Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(self.path())
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    #[allow(dead_code)]
    fn rev_parse(&self, ref_name: &str) -> String {
        let out = Command::new("git")
            .args(["rev-parse", ref_name])
            .current_dir(self.path())
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    /// Create a pack containing all objects reachable from HEAD.
    fn create_pack(&self) -> Vec<u8> {
        let head = self.head();
        let revs = format!("{head}\n");
        let mut child = Command::new("git")
            .args(["pack-objects", "--stdout", "--revs"])
            .current_dir(self.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(revs.as_bytes()).unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "pack-objects failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }

    /// Create a pack containing objects reachable from `head` but not from `base`.
    fn create_incremental_pack(&self, head: &str, base: &str) -> Vec<u8> {
        // Use rev-list to enumerate objects, pipe to pack-objects.
        let rev_list = Command::new("git")
            .args(["rev-list", "--objects", head, "--not", base])
            .current_dir(self.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let pack = Command::new("git")
            .args(["pack-objects", "--stdout"])
            .current_dir(self.path())
            .stdin(rev_list.stdout.unwrap())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let out = pack.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "pack-objects failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }
}

fn make_txn(updates: Vec<(&str, &str, &str)>) -> RefTransaction {
    RefTransaction {
        updates: updates
            .into_iter()
            .map(|(name, old, new)| RefUpdate {
                name: name.to_string(),
                old_oid: old.to_string(),
                new_oid: new.to_string(),
                new_symbolic_target: String::new(),
                new_peeled: String::new(),
            })
            .collect(),
        push_options: vec![],
        atomic: true,
    }
}

fn make_config(cache_dir: &Path, batch_window_ms: u64) -> walgit_config::Config {
    let mut cfg = walgit_config::Config::default();
    cfg.cache.dir = cache_dir.to_path_buf();
    cfg.wal.batch_window = Duration::from_millis(batch_window_ms);
    cfg.wal.freshness_ttl = Duration::ZERO;
    cfg.wal.fsck_objects = false;
    cfg.wal.check_connectivity = false;
    cfg.wal.snapshot_every_entries = 0; // disable auto checkpoint in most tests
    cfg.wal.checkpoint_interval = Duration::ZERO;
    cfg.wal.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
    cfg.store.bucket = "test".to_string();
    cfg
}

async fn ingest_pack_data(
    handle: &walgit_wal::RepoHandle,
    pack_bytes: Vec<u8>,
) -> Option<walgit_git::IngestedPack> {
    let cursor = std::io::Cursor::new(pack_bytes);
    handle
        .local()
        .ingest_pack(
            cursor,
            IngestOptions {
                fsck: false,
                max_bytes: None,
                thin: false,
            },
        )
        .await
        .unwrap()
}

fn repo_id(owner: &str, name: &str) -> RepoId {
    RepoId::new(owner, name).unwrap()
}

// ---- tests ----

#[tokio::test]
async fn test_create_and_three_pushes() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "repo1");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // First push
    let work = WorkRepo::new();
    let c1 = work.commit("first", "hello");
    let pack1 = work.create_pack();
    let ingested1 = ingest_pack_data(&handle, pack1).await.unwrap();
    let txn1 = make_txn(vec![("refs/heads/main", "", &c1)]);
    let result1 = handle
        .publish_push(Some(ingested1), txn1, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(result1.seq, 1);
    assert!(result1.per_ref.iter().all(|(_, r)| r.is_ok()));

    // Second push
    let c2 = work.commit("second", "world");
    let pack2 = work.create_incremental_pack(&c2, &c1);
    let ingested2 = ingest_pack_data(&handle, pack2).await.unwrap();
    let txn2 = make_txn(vec![("refs/heads/main", &c1, &c2)]);
    let result2 = handle
        .publish_push(Some(ingested2), txn2, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(result2.seq, 2);
    assert!(result2.per_ref.iter().all(|(_, r)| r.is_ok()));

    // Third push
    let c3 = work.commit("third", "again");
    let pack3 = work.create_incremental_pack(&c3, &c2);
    let ingested3 = ingest_pack_data(&handle, pack3).await.unwrap();
    let txn3 = make_txn(vec![("refs/heads/main", &c2, &c3)]);
    let result3 = handle
        .publish_push(Some(ingested3), txn3, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(result3.seq, 3);
    assert!(result3.per_ref.iter().all(|(_, r)| r.is_ok()));

    // Check manifest
    let manifest = handle.manifest();
    assert_eq!(manifest.head_seq, 3);
    assert_eq!(manifest.packs.len(), 3);

    // Check log is readable
    let log = handle.read_log(1, None).await.unwrap();
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].seq, 1);
    assert_eq!(log[1].seq, 2);
    assert_eq!(log[2].seq, 3);

    // Check local refs updated
    let refs = handle.local().refs().unwrap();
    let main_ref = refs.refs.iter().find(|r| r.name == "refs/heads/main");
    assert!(main_ref.is_some());
    assert_eq!(main_ref.unwrap().oid, c3);
}

#[tokio::test]
async fn test_two_registries_cross_sync() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg_a = make_config(&cache.path().join("a"), 0);
    let cfg_b = make_config(&cache.path().join("b"), 0);
    let registry_a = Registry::new(store.clone(), Arc::new(cfg_a));
    let registry_b = Registry::new(store.clone(), Arc::new(cfg_b));

    let id = repo_id("test", "cross");

    // Create on A
    let handle_a = registry_a.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Push on A
    let work = WorkRepo::new();
    let c1 = work.commit("init", "data");
    let pack = work.create_pack();
    let ingested = ingest_pack_data(&handle_a, pack).await.unwrap();
    let txn = make_txn(vec![("refs/heads/main", "", &c1)]);
    let result = handle_a
        .publish_push(Some(ingested), txn, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(result.seq, 1);

    // Open on B (sync should materialize from store)
    let handle_b = registry_b.open(&id).await.unwrap();
    let _g = handle_b.sync().await.unwrap();

    // B should see refs + objects
    let refs = handle_b.local().refs().unwrap();
    let main_ref = refs.refs.iter().find(|r| r.name == "refs/heads/main");
    assert!(main_ref.is_some(), "B should see refs/heads/main");
    assert_eq!(main_ref.unwrap().oid, c1);

    // B should have the objects
    let oid = gix_hash::ObjectId::from_hex(c1.as_bytes()).unwrap();
    assert!(
        handle_b.local().has_object(&oid),
        "B should have the commit object"
    );
}

#[tokio::test]
async fn test_concurrent_different_refs() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 50);
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "concurrent_diff");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Create a working repo with a base commit
    let work = WorkRepo::new();
    let c0 = work.commit("base", "base");

    // Push base
    let pack0 = work.create_pack();
    let ingested0 = ingest_pack_data(&handle, pack0).await.unwrap();
    let txn0 = make_txn(vec![("refs/heads/main", "", &c0)]);
    handle
        .publish_push(Some(ingested0), txn0, HashMap::new(), None)
        .await
        .unwrap();

    // Two concurrent pushes to different branches
    let work_a = WorkRepo::new();
    let _ca = work_a.commit("branch_a", "a");
    let ca = work_a.head();
    // Clone work_a repo and make a different commit on a different branch
    let work_b = WorkRepo::new();
    let _cb = work_b.commit("branch_b", "b");
    let cb = work_b.head();

    let pack_a = work_a.create_pack();
    let pack_b = work_b.create_pack();

    let handle_a = handle.clone();
    let handle_b = handle.clone();

    let txn_a = make_txn(vec![("refs/heads/branch_a", "", &ca)]);
    let txn_b = make_txn(vec![("refs/heads/branch_b", "", &cb)]);

    let ingested_a = ingest_pack_data(&handle, pack_a).await.unwrap();
    let ingested_b = ingest_pack_data(&handle, pack_b).await.unwrap();

    let (res_a, res_b) = tokio::join!(
        handle_a.publish_push(Some(ingested_a), txn_a, HashMap::new(), None),
        handle_b.publish_push(Some(ingested_b), txn_b, HashMap::new(), None),
    );

    let res_a = res_a.unwrap();
    let res_b = res_b.unwrap();

    // Both should succeed with distinct seqs
    assert!(
        res_a.per_ref.iter().all(|(_, r)| r.is_ok()),
        "A should succeed"
    );
    assert!(
        res_b.per_ref.iter().all(|(_, r)| r.is_ok()),
        "B should succeed"
    );
    assert_ne!(res_a.seq, res_b.seq, "Should have distinct seqs");
}

#[tokio::test]
async fn test_concurrent_same_ref_conflict() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 50);
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "concurrent_same");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Base commit
    let work = WorkRepo::new();
    let c0 = work.commit("base", "base");
    let pack0 = work.create_pack();
    let ingested0 = ingest_pack_data(&handle, pack0).await.unwrap();
    let txn0 = make_txn(vec![("refs/heads/main", "", &c0)]);
    handle
        .publish_push(Some(ingested0), txn0, HashMap::new(), None)
        .await
        .unwrap();

    // Two concurrent pushes to the same ref with the same old value
    let work_a = WorkRepo::new();
    let _ca = work_a.commit("a_change", "aaa");
    let ca = work_a.head();
    let work_b = WorkRepo::new();
    let _cb = work_b.commit("b_change", "bbb");
    let cb = work_b.head();

    let pack_a = work_a.create_pack();
    let pack_b = work_b.create_pack();

    let ingested_a = ingest_pack_data(&handle, pack_a).await.unwrap();
    let ingested_b = ingest_pack_data(&handle, pack_b).await.unwrap();

    let handle_a = handle.clone();
    let handle_b = handle.clone();

    // Both push to refs/heads/main with old=c0
    let txn_a = make_txn(vec![("refs/heads/main", &c0, &ca)]);
    let txn_b = make_txn(vec![("refs/heads/main", &c0, &cb)]);

    let (res_a, res_b) = tokio::join!(
        handle_a.publish_push(Some(ingested_a), txn_a, HashMap::new(), None),
        handle_b.publish_push(Some(ingested_b), txn_b, HashMap::new(), None),
    );

    let res_a = res_a.unwrap();
    let res_b = res_b.unwrap();

    // One should succeed, the other should get a conflict
    let a_ok = res_a.per_ref.iter().all(|(_, r)| r.is_ok());
    let b_ok = res_b.per_ref.iter().all(|(_, r)| r.is_ok());

    assert!(a_ok || b_ok, "At least one should succeed");
    assert!(!a_ok || !b_ok, "Not both should succeed");

    // The winner should have a valid seq
    if a_ok {
        assert!(res_a.seq > 0);
    }
    if b_ok {
        assert!(res_b.seq > 0);
    }
}

#[tokio::test]
async fn test_batching_50_concurrent() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let mut cfg = make_config(cache.path(), 100); // 100ms batch window
    cfg.wal.max_batch = 64;
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "batching");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // 50 concurrent publishes to different refs.
    // Use a barrier so all tasks send their requests simultaneously,
    // ensuring they overlap within the batch window.
    let barrier = Arc::new(tokio::sync::Barrier::new(50));
    let mut handles = Vec::new();
    for i in 0..50u32 {
        let work = WorkRepo::new();
        let c = work.commit(&format!("commit_{i}"), &format!("content_{i}"));
        let pack = work.create_pack();
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        let txn = make_txn(vec![(&format!("refs/heads/branch_{i}"), "", &c)]);

        let h = handle.clone();
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            h.publish_push(Some(ingested), txn, HashMap::new(), None)
                .await
        }));
    }

    let mut results = Vec::new();
    for h in handles {
        results.push(h.await.unwrap().unwrap());
    }

    // All should succeed
    for r in &results {
        assert!(
            r.per_ref.iter().all(|(_, rr)| rr.is_ok()),
            "All pushes should succeed"
        );
        assert!(r.seq > 0);
    }

    // Manifest revision should be < 50 (batching coalesces)
    let manifest = handle.manifest();
    assert_eq!(manifest.head_seq, 50);
    assert!(
        manifest.revision < 50 + 1, // +1 for create
        "revision {} should be < 51 due to batching",
        manifest.revision
    );
    tracing::info!("batching: revision = {} for 50 pushes", manifest.revision);
}

#[tokio::test]
async fn test_checkpoint_materialize() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let mut cfg = make_config(cache.path(), 0);
    cfg.wal.snapshot_every_entries = 0; // manual checkpoint
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "checkpoint");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Push 3 entries
    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..3 {
        let c = work.commit(&format!("cp_{i}"), &format!("data_{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        let txn = make_txn(vec![("refs/heads/main", &prev, &c)]);
        handle
            .publish_push(Some(ingested), txn, HashMap::new(), None)
            .await
            .unwrap();
        prev = c;
    }

    assert_eq!(handle.manifest().head_seq, 3);

    // Write checkpoint
    let cp_ref = handle.write_checkpoint().await.unwrap();
    assert_eq!(cp_ref.seq, 3);

    // Push one more entry (tail after checkpoint)
    let c4 = work.commit("cp_3", "data_3");
    let pack4 = work.create_incremental_pack(&c4, &prev);
    let ingested4 = ingest_pack_data(&handle, pack4).await.unwrap();
    let txn4 = make_txn(vec![("refs/heads/main", &prev, &c4)]);
    handle
        .publish_push(Some(ingested4), txn4, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(handle.manifest().head_seq, 4);

    // Fresh registry materializes from checkpoint + tail
    let cache2 = tempfile::tempdir().unwrap();
    let cfg2 = make_config(cache2.path(), 0);
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    let _g = handle2.sync().await.unwrap();

    // Should see the latest ref
    let refs = handle2.local().refs().unwrap();
    let main_ref = refs.refs.iter().find(|r| r.name == "refs/heads/main");
    assert!(
        main_ref.is_some(),
        "Fresh registry should see refs/heads/main"
    );
    assert_eq!(main_ref.unwrap().oid, c4);

    // Should have objects
    let oid = gix_hash::ObjectId::from_hex(c4.as_bytes()).unwrap();
    assert!(
        handle2.local().has_object(&oid),
        "Should have the latest commit"
    );
}

#[tokio::test]
async fn test_compact_replays_on_other_registry() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "compact");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Push 3 packs
    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..3 {
        let c = work.commit(&format!("compact_{i}"), &format!("d_{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        let txn = make_txn(vec![("refs/heads/main", &prev, &c)]);
        handle
            .publish_push(Some(ingested), txn, HashMap::new(), None)
            .await
            .unwrap();
        prev = c;
    }

    assert_eq!(handle.manifest().packs.len(), 3);

    // Repack: create a single new pack superseding all 3
    let repack_result = handle
        .local()
        .repack(walgit_git::RepackOptions {
            mode: walgit_git::RepackMode::Full,
            write_bitmap: false,
            write_midx: false,
            keep: vec![],
        })
        .await
        .unwrap();

    assert!(
        !repack_result.new_packs.is_empty(),
        "repack should produce new packs"
    );

    let new_pack = repack_result.new_packs[0].clone();
    let supersedes = repack_result.removed.clone();

    // Publish compact
    let seq = handle
        .publish_compact(new_pack.clone(), supersedes.clone(), 2)
        .await
        .unwrap();
    assert!(seq > 3);

    // Check manifest on A
    let manifest = handle.manifest();
    assert!(manifest.packs.len() < 4, "compact should reduce pack count");

    // Open on B (fresh registry)
    let cache2 = tempfile::tempdir().unwrap();
    let cfg2 = make_config(cache2.path(), 0);
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    let _g = handle2.sync().await.unwrap();

    // B should have the new pack installed and superseded removed
    let b_packs = handle2.local().packs().unwrap();
    let b_checksums: std::collections::HashSet<String> =
        b_packs.iter().map(|p| p.checksum.to_string()).collect();
    assert!(
        b_checksums.contains(&new_pack.checksum.to_string()),
        "B should have the new compacted pack"
    );
    for s in &supersedes {
        assert!(
            !b_checksums.contains(&s.to_string()),
            "B should not have superseded pack {s}"
        );
    }

    // Retirement is durable across restart and other manifest writers; static
    // readers can finish previously issued downloads after compaction.
    let retired = handle2.manifest().retired_packs.clone();
    for old in &supersedes {
        let checksum = old.to_string();
        assert!(retired.iter().any(|p| p.checksum == checksum));
        assert!(
            handle2
                .manifest()
                .serves_pack(&checksum, std::time::SystemTime::now())
        );
        assert!(
            store
                .head(&format!(
                    "{}{}",
                    handle2.store().prefix(),
                    walgit_proto::keys::pack_key(&checksum)
                ))
                .await
                .unwrap()
                .is_some()
        );
    }
    handle2
        .publish_settings("", "test", "preserve retirement")
        .await
        .unwrap();
    handle2.write_checkpoint().await.unwrap();
    assert_eq!(handle2.manifest().retired_packs, retired);

    // Objects should be readable
    let oid = gix_hash::ObjectId::from_hex(prev.as_bytes()).unwrap();
    assert!(
        handle2.local().has_object(&oid),
        "B should have objects from compacted pack"
    );
}

/// A tier-2 base published with a commit-graph layer: followers download the
/// side-file, install it as their chain base, and fold later pushes in as
/// incremental layers (commit-graph maintenance is async after a push).
#[tokio::test]
async fn test_commit_graph_travels_with_base_and_grows_on_push() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));
    let id = repo_id("test", "cgraph");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..6 {
        let c = work.commit(&format!("base_{i}"), &format!("d_{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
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
    let mut base = repack.new_packs[0].clone();
    handle
        .local()
        .write_pack_commit_graph(&base.checksum, true)
        .await
        .unwrap();
    base.has_commit_graph = true;
    handle
        .publish_compact(base.clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    let m = handle.manifest();
    let pr = m
        .packs
        .iter()
        .find(|p| p.checksum == base.checksum.to_string())
        .unwrap();
    assert!(
        pr.has_commit_graph,
        "manifest advertises the commit-graph side-file"
    );
    assert!(
        handle
            .store()
            .head(&walgit_proto::keys::commit_graph_key(&pr.checksum))
            .await
            .unwrap()
            .is_some(),
        "side-file uploaded"
    );

    // Follower B: base layer installed by the full sync.
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let handle2 = registry2.open(&id).await.unwrap();
    {
        let _g = handle2.sync().await.unwrap();
    }
    let chain = handle2.local().commit_graph_chain().unwrap();
    assert_eq!(
        chain,
        handle.local().commit_graph_chain().unwrap(),
        "B installed A's base layer"
    );
    assert_eq!(chain.len(), 1);
    assert!(
        handle2
            .local()
            .pack_path(&base.checksum)
            .with_extension("commit-graph")
            .exists()
    );

    // A push through B grows B's chain by an incremental layer (async).
    let c = work.commit("after_base", "x");
    let pack = work.create_incremental_pack(&c, &prev);
    let ingested = ingest_pack_data(&handle2, pack).await.unwrap();
    handle2
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &prev, &c)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let chain2 = handle2.local().commit_graph_chain().unwrap();
        if chain2.len() == 2 {
            assert_eq!(chain2[0], chain[0], "base layer untouched");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "chain did not grow: {chain2:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let out = std::process::Command::new("git")
        .arg("--git-dir")
        .arg(handle2.local().path())
        .args(["commit-graph", "verify"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // A (which published the base) sees the push on its next full sync and
    // folds it in too.
    {
        let _g = handle.sync().await.unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while handle.local().commit_graph_chain().unwrap().len() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "A's chain did not grow"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn test_orphan_log_invisible_and_cleaned() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));

    let id = repo_id("test", "orphan");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    // Write an orphan log object (not referenced by manifest)
    let orphan_entry = walgit_proto::v1::LogEntry {
        seq: 99,
        kind: EntryKind::Push as i32,
        pack: None,
        txn: Some(make_txn(vec![("refs/heads/orphan", "", "deadbeef")])),
        supersedes: vec![],
        checkpoint: None,
        created_at: Some(walgit_proto::time::now()),
        writer: "orphan_test".to_string(),
        meta: HashMap::new(),
        settings: None,
    };
    let orphan_bytes = walgit_proto::frame::encode_entries(std::iter::once(&orphan_entry));
    let orphan_key = walgit_proto::keys::log_segment_key(99);
    handle
        .store()
        .put(
            &orphan_key,
            orphan_bytes.into(),
            walgit_store::PutMode::Create.into(),
        )
        .await
        .unwrap();

    // Push a real entry
    let work = WorkRepo::new();
    let c1 = work.commit("real", "data");
    let pack = work.create_pack();
    let ingested = ingest_pack_data(&handle, pack).await.unwrap();
    let txn = make_txn(vec![("refs/heads/main", "", &c1)]);
    handle
        .publish_push(Some(ingested), txn, HashMap::new(), None)
        .await
        .unwrap();

    // B opens and syncs
    let cache2 = tempfile::tempdir().unwrap();
    let cfg2 = make_config(cache2.path(), 0);
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    let _g = handle2.sync().await.unwrap();

    // B should NOT see the orphan ref
    let refs = handle2.local().refs().unwrap();
    assert!(
        !refs.refs.iter().any(|r| r.name == "refs/heads/orphan"),
        "Orphan ref should not be visible"
    );

    // B should see only the real ref
    assert!(
        refs.refs
            .iter()
            .any(|r| r.name == "refs/heads/main" && r.oid == c1),
        "Real ref should be visible"
    );

    // Orphan log entry should not appear in read_log
    let log = handle2.read_log(1, None).await.unwrap();
    assert!(
        !log.iter().any(|e| e.seq == 99),
        "Orphan entry should not be in log"
    );
}

#[tokio::test]
async fn test_zero_oid_means_absent_for_create_and_delete() {
    // The proto documents the all-zero id as "does not exist"; the server
    // normalizes it to "" but the CLI (import) and other writers send zeros.
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));
    let id = repo_id("test", "zero");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let zero = "0".repeat(40);
    let work = WorkRepo::new();
    let c1 = work.commit("first", "hello");
    let pack = work.create_pack();
    let ingested = ingest_pack_data(&handle, pack).await.unwrap();
    let txn = make_txn(vec![
        ("refs/heads/main", &zero, &c1),
        ("refs/tags/t", &zero, &c1),
    ]);
    let r = handle
        .publish_push(Some(ingested), txn, HashMap::new(), None)
        .await
        .unwrap();
    assert_eq!(r.seq, 1);
    assert!(r.per_ref.iter().all(|(_, r)| r.is_ok()), "{:?}", r.per_ref);

    // Creating again with zero old must conflict; deleting with zero new must work.
    let r = handle
        .publish_ref_update(
            make_txn(vec![("refs/tags/t", &zero, &c1)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref[0].1.is_err());
    let r = handle
        .publish_ref_update(
            make_txn(vec![("refs/tags/t", &c1, &zero)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref[0].1.is_ok(), "{:?}", r.per_ref);
    assert!(
        handle
            .local()
            .refs()
            .unwrap()
            .refs
            .iter()
            .all(|x| x.name != "refs/tags/t")
    );
}

/// Serve level with a store mount: a sibling whose `cache.max_bytes` cannot
/// hold the base pack still serves it — side-files local, `pack-<sha>.pack` a
/// symlink into the mounted bucket — and fetch (upload-pack) / push work.
#[tokio::test]
async fn test_serve_level_links_base_from_store_mount() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let cfg = make_config(cache.path(), 0);
    let registry = Registry::new(store.clone(), Arc::new(cfg));
    let id = repo_id("test", "mounted");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let work = WorkRepo::new();
    let mut prev = String::new();
    // Incompressible-ish content so the base pack dwarfs its side-files.
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for i in 0..8 {
        let mut body = String::new();
        for _ in 0..1024 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            {
                let _ = std::fmt::Write::write_fmt(&mut body, format_args!("{x:016x}"));
            };
        }
        let c = work.commit(&format!("base_{i}"), &body);
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    let repack = handle
        .local()
        .repack(walgit_git::RepackOptions {
            mode: walgit_git::RepackMode::Full,
            write_bitmap: true,
            write_midx: false,
            keep: vec![],
        })
        .await
        .unwrap();
    let mut base = repack.new_packs[0].clone();
    handle
        .local()
        .write_pack_commit_graph(&base.checksum, true)
        .await
        .unwrap();
    base.has_commit_graph = true;
    handle
        .publish_compact(base.clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    let base_tip_for_tree = prev.clone();
    // One more small push on top of the base (tier 0, must be copied locally).
    let top = work.commit("after_base", "x");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&top, &prev))
        .await
        .unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &prev, &top)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();

    // Simulated Cloud Storage volume: bucket layout under a read-only directory.
    let mount = tempfile::tempdir().unwrap();
    let base_hex = base.checksum.to_string();
    let mounted_pack = mount
        .path()
        .join(handle.config().store_prefix())
        .join(handle.store().prefix())
        .join(walgit_proto::keys::pack_key(&base_hex));
    std::fs::create_dir_all(mounted_pack.parent().unwrap()).unwrap();
    std::fs::copy(handle.local().pack_path(&base.checksum), &mounted_pack).unwrap();

    // Sibling B: cache far too small for the base pack, mount configured.
    let cache2 = tempfile::tempdir().unwrap();
    let mut cfg2 = make_config(cache2.path(), 0);
    cfg2.cache.max_bytes = walgit_config::ByteSize::b(base.pack_size / 2);
    cfg2.cache.store_mount = Some(mount.path().to_path_buf());
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    assert!(!handle2.packs_fit(), "a full copy must not fit");
    assert!(
        handle2.serve_fits(),
        "a serving copy (side-files + link) fits"
    );
    match handle2.sync_full().await {
        Err(walgit_wal::WalError::TooLarge { .. }) => {}
        other => panic!("sync_full must refuse: {:?}", other.map(|_| ())),
    }
    {
        let _g = handle2.sync().await.unwrap();
    }
    let link = handle2.local().pack_path(&base.checksum);
    assert!(link.is_symlink(), "base pack is a symlink, not a copy");
    assert_eq!(std::fs::read_link(&link).unwrap(), mounted_pack);
    for ext in ["idx", "rev", "bitmap", "commit-graph"] {
        let p = link.with_extension(ext);
        assert!(p.is_file() && !p.is_symlink(), "{ext} is a real local file");
    }
    // Sibling C has the link without its index: that pack is not installed.
    let cache3 = tempfile::tempdir().unwrap();
    let mut cfg3 = walgit_config::Config::clone(handle2.config());
    cfg3.cache.dir = cache3.path().to_path_buf();
    let registry3 = Registry::new(store.clone(), Arc::new(cfg3));
    let handle3 = registry3.open(&id).await.unwrap();
    let link3 = handle3.local().pack_path(&base.checksum);
    std::os::unix::fs::symlink(&mounted_pack, &link3).unwrap();
    drop(handle3.sync().await.unwrap());
    assert!(link3.with_extension("idx").is_file(), "no index");
    // Base layer + one incremental layer for the tier-0 pack.
    assert_eq!(handle2.local().commit_graph_chain().unwrap().len(), 2);
    let top_oid = gix_hash::ObjectId::from_hex(top.as_bytes()).unwrap();
    assert!(handle2.local().has_object(&top_oid));
    // Tier-0 pack is a real copy.
    let m = handle2.manifest();
    let t0 = m.packs.iter().find(|p| p.tier == 0).unwrap();
    let t0_oid = gix_hash::ObjectId::from_hex(t0.checksum.as_bytes()).unwrap();
    assert!(
        handle2.local().pack_path(&t0_oid).is_file()
            && !handle2.local().pack_path(&t0_oid).is_symlink()
    );
    // History pack next to the linked base: midx over both, history preferred,
    // so a tree resolves to the history pack (never through the mount).
    let hp = handle
        .local()
        .write_history_pack(&base.checksum)
        .await
        .unwrap();
    let hp_path = handle.local().pack_path(&hp.checksum);
    handle
        .add_pack(
            &hp_path,
            &hp_path.with_extension("idx"),
            2,
            Some(base.checksum.to_string()),
        )
        .await
        .unwrap();
    {
        let _g = handle2.sync().await.unwrap();
    }
    let midx = handle2
        .local()
        .pack_path(&hp.checksum)
        .parent()
        .unwrap()
        .join("multi-pack-index");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !midx.is_file() {
        assert!(std::time::Instant::now() < deadline, "history pack install");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Effect: with the mounted base unreadable, a tree still resolves (from
    // the history pack through the midx) while a blob does not.
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("--git-dir")
            .arg(handle2.local().path())
            .args(args)
            .output()
            .unwrap()
    };
    let tree = String::from_utf8_lossy(
        &git(&["rev-parse", &format!("{base_tip_for_tree}^{{tree}}")]).stdout,
    )
    .trim()
    .to_string();
    let blob = String::from_utf8_lossy(
        &git(&["rev-parse", &format!("{base_tip_for_tree}:file_base_0.txt")]).stdout,
    )
    .trim()
    .to_string();
    assert!(tree.len() == 40 && blob.len() == 40, "{tree} {blob}");
    let mut perms = std::fs::metadata(&mounted_pack).unwrap().permissions();
    let orig = perms.clone();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o000);
    std::fs::set_permissions(&mounted_pack, perms).unwrap();
    let tree_ok = git(&["cat-file", "-t", &tree]).status.success();
    let blob_ok = git(&["cat-file", "-t", &blob]).status.success();
    std::fs::set_permissions(&mounted_pack, orig).unwrap();
    assert!(
        tree_ok,
        "tree must come from the local history pack, not the mount"
    );
    assert!(!blob_ok, "blob lives only in the (now unreadable) base");
    assert!(git(&["multi-pack-index", "verify"]).status.success());

    // Fetch through B's upload-pack: base objects resolve via the link.
    let first = gix_hash::ObjectId::from_hex(
        std::process::Command::new("git")
            .args(["rev-list", "--max-parents=0", "HEAD"])
            .current_dir(work.path())
            .output()
            .unwrap()
            .stdout
            .trim_ascii(),
    )
    .unwrap();
    let mut out = Vec::new();
    let stats = handle2
        .local()
        .upload_pack(
            walgit_git::UploadPackRequest {
                wants: vec![top_oid],
                haves: vec![first],
                done: true,
                thin_pack: false,
                no_progress: true,
                include_tag: false,
                ofs_delta: true,
                sideband_all: false,
                wait_for_done: false,
                filter: None,
                deepen: None,
                deepen_since: None,
                deepen_not: vec![],
                shallow: vec![],
                want_refs: vec![],
                packfile_uris_protocols: vec![],
                packfile_indexes: false,
            },
            &mut out,
        )
        .await
        .unwrap();
    assert!(stats.objects > 0, "fetch produced objects: {stats:?}");

    // Push through B (receive side): connectivity against linked base objects.
    let c2 = work.commit("via_b", "y");
    let ingested = ingest_pack_data(&handle2, work.create_incremental_pack(&c2, &top))
        .await
        .unwrap();
    let r = handle2
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &top, &c2)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref.iter().all(|(_, r)| r.is_ok()), "{:?}", r.per_ref);
    {
        let _g = handle.sync().await.unwrap();
    }
    assert!(
        handle
            .local()
            .has_object(&gix_hash::ObjectId::from_hex(c2.as_bytes()).unwrap())
    );
}

/// `checkpoint_due`: entries / tail-bytes / age triggers, each independently
/// switchable; nothing due at head 0 or when the checkpoint is at head.
#[test]
fn checkpoint_due_triggers() {
    use walgit_proto::v1::{CheckpointRef, LogSegmentRef, Manifest};
    use walgit_wal::{CheckpointTrigger, checkpoint_due};
    let mut cfg = walgit_config::WalConfig::default();
    cfg.snapshot_every_entries = 10;
    cfg.checkpoint_interval = Duration::from_hours(1);
    cfg.checkpoint_tail_bytes = walgit_config::ByteSize::kib(1);
    let seg = |first: u64, last: u64, size: u64| LogSegmentRef {
        key: String::new(),
        first_seq: first,
        last_seq: last,
        size,
        sealed: true,
    };
    let mut m = Manifest::default();
    assert_eq!(checkpoint_due(&m, &cfg), None, "empty repo");

    m.head_seq = 5;
    m.updated_at = Some(walgit_proto::time::now());
    m.log_segments = vec![seg(1, 5, 100)];
    assert_eq!(
        checkpoint_due(&m, &cfg),
        None,
        "5 fresh small entries, no trigger"
    );

    m.head_seq = 10;
    m.log_segments = vec![seg(1, 10, 100)];
    assert_eq!(checkpoint_due(&m, &cfg), Some(CheckpointTrigger::Entries));

    m.head_seq = 3;
    m.log_segments = vec![seg(1, 3, 4096)];
    assert_eq!(checkpoint_due(&m, &cfg), Some(CheckpointTrigger::TailBytes));

    m.log_segments = vec![seg(1, 3, 100)];
    let old = std::time::SystemTime::now() - Duration::from_hours(2);
    m.updated_at = Some(walgit_proto::time::from_system(old));
    assert_eq!(
        checkpoint_due(&m, &cfg),
        Some(CheckpointTrigger::Age),
        "never checkpointed, writes older than interval"
    );

    // Checkpoint at head: nothing due regardless.
    m.checkpoint = Some(CheckpointRef {
        seq: 3,
        key: String::new(),
        created_at: Some(walgit_proto::time::from_system(old)),
        ..Default::default()
    });
    assert_eq!(checkpoint_due(&m, &cfg), None);
    // Old checkpoint + new entries: age.
    m.head_seq = 4;
    m.log_segments = vec![seg(4, 4, 10)];
    assert_eq!(checkpoint_due(&m, &cfg), Some(CheckpointTrigger::Age));
    // Fresh checkpoint: not due; only tail after the checkpoint counts.
    m.checkpoint = Some(CheckpointRef {
        seq: 3,
        key: String::new(),
        created_at: Some(walgit_proto::time::now()),
        ..Default::default()
    });
    m.log_segments = vec![seg(1, 3, 4096), seg(4, 4, 10)];
    assert_eq!(checkpoint_due(&m, &cfg), None);
    // Triggers off.
    cfg.snapshot_every_entries = 0;
    cfg.checkpoint_interval = Duration::ZERO;
    cfg.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
    m.head_seq = 1000;
    m.checkpoint = Some(CheckpointRef {
        seq: 1,
        key: String::new(),
        created_at: Some(walgit_proto::time::from_system(old)),
        ..Default::default()
    });
    m.log_segments = vec![seg(2, 1000, 1 << 30)];
    assert_eq!(checkpoint_due(&m, &cfg), None);
}

/// A checkpoint is refs-level work: an instance whose cache cannot hold the
/// repo's packs writes it (pack set with side-file inventory from the
/// manifest, ref snapshot from the refs sync), and a cold reader then starts
/// from checkpoint + tail.
#[tokio::test]
async fn test_checkpoint_from_refs_level_instance() {
    use prost::Message;

    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "refscp");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..3 {
        let c = work.commit(&format!("c{i}"), &format!("d{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    // Mark a pack as carrying a commit-graph so the inventory is observable.
    let repack = handle
        .local()
        .repack(walgit_git::RepackOptions {
            mode: walgit_git::RepackMode::Full,
            write_bitmap: true,
            write_midx: false,
            keep: vec![],
        })
        .await
        .unwrap();
    let mut base = repack.new_packs[0].clone();
    handle
        .local()
        .write_pack_commit_graph(&base.checksum, false)
        .await
        .unwrap();
    base.has_commit_graph = true;
    handle
        .publish_compact(base.clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    let head = handle.manifest().head_seq;

    // Tiny instance: cannot hold the packs, still checkpoints.
    let cache2 = tempfile::tempdir().unwrap();
    let mut cfg2 = make_config(cache2.path(), 0);
    cfg2.cache.max_bytes = walgit_config::ByteSize::b(1);
    cfg2.wal.remote_objects = false; // no remote serving either: nothing but refs work here
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    assert!(!handle2.packs_fit());
    assert!(matches!(
        handle2.sync().await,
        Err(walgit_wal::WalError::TooLarge { .. })
    ));
    let cp = handle2.write_checkpoint().await.unwrap();
    assert_eq!(cp.seq, head);
    assert!(cp.created_at.is_some());
    assert!(
        handle2.local().packs().unwrap().is_empty(),
        "no pack was downloaded"
    );
    let m = handle2.manifest();
    assert_eq!(m.checkpoint.as_ref().unwrap().seq, head);
    assert!(
        m.log_segments.is_empty(),
        "log folded: {:?}",
        m.log_segments
    );
    assert_eq!(handle2.checkpoint_due(), None);

    // The checkpoint object carries the pack inventory with side-file flags.

    let (_, bytes) = walgit_store::ObjectStoreExt::get_bytes(handle2.store(), &cp.key)
        .await
        .unwrap()
        .unwrap();
    let cpo = walgit_proto::v1::Checkpoint::decode(bytes.as_ref()).unwrap();
    assert_eq!(cpo.packs.len(), 1);
    assert!(cpo.packs[0].has_commit_graph && cpo.packs[0].has_bitmap && cpo.packs[0].tier == 2);
    assert_eq!(cpo.ref_count, 1);

    // Cold reader: refs from checkpoint (no log segments left), objects on demand.
    let cache3 = tempfile::tempdir().unwrap();
    let registry3 = Registry::new(store.clone(), Arc::new(make_config(cache3.path(), 0)));
    let handle3 = registry3.open(&id).await.unwrap();
    let _g = handle3.sync_refs().await.unwrap();
    let refs = handle3.local().refs().unwrap();
    assert!(
        refs.refs
            .iter()
            .any(|r| r.name == "refs/heads/main" && r.oid == prev)
    );
}

/// Serve level without a store mount on a set that does not fit: the tier-2
/// base is **remote-served** (commit-graph layer local, no data), tier-0 packs
/// are real copies, and the gix upload-pack engine with the remote-reader
/// faulter answers a diff-sized fetch.
#[tokio::test]
async fn test_serve_level_remote_serves_base_without_mount() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "remoteserve");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let work = WorkRepo::new();
    let mut prev = String::new();
    let mut x: u64 = 0x1234_5678_9abc_def1;
    for i in 0..8 {
        let mut body = String::new();
        for _ in 0..1024 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            {
                let _ = std::fmt::Write::write_fmt(&mut body, format_args!("{x:016x}"));
            };
        }
        let c = work.commit(&format!("base_{i}"), &body);
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    let repack = handle
        .local()
        .repack(walgit_git::RepackOptions {
            mode: walgit_git::RepackMode::Full,
            write_bitmap: true,
            write_midx: false,
            keep: vec![],
        })
        .await
        .unwrap();
    let mut base = repack.new_packs[0].clone();
    handle
        .local()
        .write_pack_commit_graph(&base.checksum, false)
        .await
        .unwrap();
    base.has_commit_graph = true;
    handle
        .publish_compact(base.clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    let base_tip = prev.clone();
    let top = work.commit("after_base", "x");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&top, &prev))
        .await
        .unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &prev, &top)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();

    // Sibling B: tiny cache, no mount.
    let cache2 = tempfile::tempdir().unwrap();
    let mut cfg2 = make_config(cache2.path(), 0);
    cfg2.cache.max_bytes = walgit_config::ByteSize::b(base.pack_size / 2);
    assert!(cfg2.wal.remote_objects);
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    assert!(!handle2.packs_fit());
    assert!(handle2.serve_fits(), "remote-served base costs no tmpfs");
    {
        let _g = handle2.sync().await.unwrap();
    }
    assert_eq!(handle2.remote_served(), vec![base.checksum.to_string()]);
    assert!(
        !handle2.local().pack_path(&base.checksum).exists(),
        "no base data"
    );
    assert!(
        handle2
            .local()
            .pack_path(&base.checksum)
            .with_extension("commit-graph")
            .exists()
    );
    assert!(
        !handle2.local().commit_graph_chain().unwrap().is_empty(),
        "chain installed from the layer"
    );
    let m = handle2.manifest();
    let t0 = m.packs.iter().find(|p| p.tier == 0).unwrap();
    let t0_oid = gix_hash::ObjectId::from_hex(t0.checksum.as_bytes()).unwrap();
    assert!(
        handle2.local().pack_path(&t0_oid).is_file(),
        "tier-0 pack is a real copy"
    );
    // Second sync is a no-op (plan stable).
    {
        let _g = handle2.sync().await.unwrap();
    }
    assert_eq!(handle2.remote_served().len(), 1);

    // gix fetch: want top, have base tip; base objects through the faulter.
    let reader = handle2.remote_reader().await.unwrap();
    let faulter = walgit_wal::remote::Faulter::new(reader, handle2.local().clone());
    let want = gix_hash::ObjectId::from_hex(top.as_bytes()).unwrap();
    let have = gix_hash::ObjectId::from_hex(base_tip.as_bytes()).unwrap();
    let mut out = Vec::new();
    let stats = handle2
        .local()
        .upload_pack_gix_with(
            walgit_git::UploadPackRequest {
                wants: vec![want],
                haves: vec![have],
                done: true,
                thin_pack: false,
                no_progress: true,
                include_tag: false,
                ofs_delta: true,
                sideband_all: true,
                wait_for_done: false,
                filter: None,
                deepen: None,
                deepen_since: None,
                deepen_not: vec![],
                shallow: vec![],
                want_refs: vec![],
                packfile_uris_protocols: vec![],
                packfile_indexes: false,
            },
            &mut out,
            Some(&faulter),
        )
        .await
        .unwrap();
    // 1 commit, 1 tree, 1 blob.
    assert_eq!(stats.objects, 3, "{stats:?}");
    let (faulted, rounds) = faulter.stats();
    assert!(
        (1..=3).contains(&faulted),
        "faulted {faulted} (parent commit + root tree)"
    );
    assert!(rounds <= 3);
}

/// Retrofitting side-files: `annotate_pack` uploads the layer and flips the
/// manifest flag; a follower's next Serve sync installs it as the chain base.
#[tokio::test]
async fn test_annotate_pack_retrofits_commit_graph() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    // The publish below folds the pack into the commit-graph chain in the background; this test
    // builds the layer by hand and would race it for `commit-graph-chain.lock` (flaky ~50 %).
    let mut cfg = make_config(cache.path(), 0);
    cfg.git.commit_graph = false;
    let registry = Registry::new(store.clone(), Arc::new(cfg));
    let id = repo_id("test", "annotate");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c = work.commit("one", "1");
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    let pushed = handle.manifest().packs[0].clone();
    assert!(!pushed.has_commit_graph);
    let checksum = gix_hash::ObjectId::from_hex(pushed.checksum.as_bytes()).unwrap();
    // Build the layer after the fact and attach it.
    handle
        .local()
        .write_pack_commit_graph(&checksum, false)
        .await
        .unwrap();
    let layer = handle
        .local()
        .pack_path(&checksum)
        .with_extension("commit-graph");
    let p = handle
        .annotate_pack(&pushed.checksum, None, None, Some(layer))
        .await
        .unwrap();
    assert!(p.has_commit_graph);
    assert!(
        store
            .head(&format!(
                "{}{}",
                handle.store().prefix(),
                walgit_proto::keys::commit_graph_key(&pushed.checksum)
            ))
            .await
            .unwrap()
            .is_some()
    );
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let handle2 = registry2.open(&id).await.unwrap();
    {
        let _g = handle2.sync().await.unwrap();
    }
    assert_eq!(
        handle2.local().commit_graph_chain().unwrap(),
        handle.local().commit_graph_chain().unwrap()
    );
}

/// A refs-level request must never wait behind a pack materialization: the
/// pack phase runs under its own mutex, the refs phase under the sync mutex,
/// so `sync_refs()` on a cold instance answers while packs still download.
#[tokio::test]
async fn test_refs_sync_is_not_blocked_by_pack_materialization() {
    use futures::StreamExt;

    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "unblocked");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..12 {
        let c = work.commit(&format!("c{i}"), &format!("d{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    // Slow store for the sibling: every object read costs 150 ms. 12 packs
    // now fetch pack ∥ idx (no HEAD) so wall is a few waves, not
    // 12 × 4 serial ops — still long enough that refs must not wait on it.
    let mut slow = MemoryStore::shared();
    {
        let inner = Arc::get_mut(&mut slow).unwrap();
        inner.latency = Some(Duration::from_millis(150));
    }
    // Copy the data over.

    let mut keys = store.list("", None);
    while let Some(m) = keys.next().await {
        let m = m.unwrap();
        let (_, bytes) = walgit_store::ObjectStoreExt::get_bytes(&*store, &m.key)
            .await
            .unwrap()
            .unwrap();
        walgit_store::ObjectStoreExt::put_bytes(
            &*slow,
            &m.key,
            bytes.to_vec(),
            walgit_store::PutMode::Overwrite,
        )
        .await
        .unwrap();
    }
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(slow.clone(), Arc::new(make_config(cache2.path(), 0)));
    let handle2 = registry2.open(&id).await.unwrap();
    let h = handle2.clone();
    let packs = tokio::spawn(async move {
        let t = std::time::Instant::now();
        let _g = h.sync().await.unwrap();
        t.elapsed()
    });
    tokio::time::sleep(Duration::from_millis(400)).await; // the pack phase is under way
    let t = std::time::Instant::now();
    let g = tokio::time::timeout(Duration::from_secs(5), handle2.sync_refs())
        .await
        .expect("refs sync must not wait for packs")
        .unwrap();
    let refs_ms = t.elapsed().as_millis();
    assert!(
        g.local()
            .refs()
            .unwrap()
            .refs
            .iter()
            .any(|r| r.name == "refs/heads/main")
    );
    drop(g);
    let pack_time = packs.await.unwrap();
    assert!(
        pack_time.as_millis() > 200,
        "materialization should have hit the slow store: {pack_time:?}"
    );
    assert!(
        refs_ms < 700,
        "refs sync took {refs_ms} ms while packs were materializing ({pack_time:?})"
    );
}

/// D18 history pack: a tier-2 base gets a derived commits+trees pack; a
/// sibling too small for the base keeps the history pack as a real local pack
/// (remote-served base), so a diff-sized gix fetch faults no trees — only what
/// it must from the base — and a depth-1 blob:none fetch faults nothing.
#[tokio::test]
async fn test_history_pack_keeps_tree_walks_local() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "history");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let mut prev = String::new();
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    for i in 0..6 {
        let mut body = String::new();
        for _ in 0..2048 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            {
                let _ = std::fmt::Write::write_fmt(&mut body, format_args!("{x:016x}"));
            };
        }
        std::fs::create_dir_all(work.path().join(format!("d{i}/sub"))).unwrap();
        std::fs::write(work.path().join(format!("d{i}/sub/big.bin")), &body).unwrap();
        let c = work.commit(&format!("base_{i}"), "x");
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    let repack = handle
        .local()
        .repack(walgit_git::RepackOptions {
            mode: walgit_git::RepackMode::Full,
            write_bitmap: true,
            write_midx: false,
            keep: vec![],
        })
        .await
        .unwrap();
    let mut base = repack.new_packs[0].clone();
    handle
        .local()
        .write_pack_commit_graph(&base.checksum, false)
        .await
        .unwrap();
    base.has_commit_graph = true;
    handle
        .publish_compact(base.clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    let hp = handle
        .local()
        .write_history_pack(&base.checksum)
        .await
        .unwrap();
    assert_eq!(
        hp.history_of.as_deref(),
        Some(base.checksum.to_string().as_str())
    );
    assert!(
        hp.pack_size < base.pack_size / 4,
        "history pack ({}) must be small next to the blobs ({})",
        hp.pack_size,
        base.pack_size
    );
    // Publish through the generic add_pack path (what `walgit wal add-pack
    // --history-of` uses for a base imported before D18).
    let hp_path = handle.local().pack_path(&hp.checksum);
    let seq = handle
        .add_pack(
            &hp_path,
            &hp_path.with_extension("idx"),
            2,
            Some(base.checksum.to_string()),
        )
        .await
        .unwrap();
    assert!(seq > 0);
    let m = handle.manifest();
    let hp_ref = m
        .packs
        .iter()
        .find(|p| p.checksum == hp.checksum.to_string())
        .unwrap();
    assert_eq!(hp_ref.kind, walgit_proto::v1::PackKind::History as i32);
    assert_eq!(hp_ref.derived_from, base.checksum.to_string());
    let base_tip = prev.clone();
    let top = work.commit("after", "y");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&top, &prev))
        .await
        .unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &prev, &top)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();

    // Sibling: base remote-served, history pack local.
    let cache2 = tempfile::tempdir().unwrap();
    let mut cfg2 = make_config(cache2.path(), 0);
    cfg2.cache.max_bytes = walgit_config::ByteSize::b(base.pack_size / 2);
    let registry2 = Registry::new(store.clone(), Arc::new(cfg2));
    let handle2 = registry2.open(&id).await.unwrap();
    assert!(handle2.serve_fits());
    {
        let _g = handle2.sync().await.unwrap();
    }
    assert_eq!(handle2.remote_served(), vec![base.checksum.to_string()]);
    // The history pack is installed by a background task (serving does not
    // wait for it); give it a moment.
    let hp_local = handle2.local().pack_path(&hp.checksum);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !(hp_local.is_file()
        && hp_local
            .parent()
            .unwrap()
            .join("multi-pack-index")
            .is_file())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "history pack not installed in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        hp_local.is_file() && !hp_local.is_symlink(),
        "history pack is a real local pack"
    );
    assert!(hp_local.with_extension("history").exists());
    assert!(
        hp_local
            .parent()
            .unwrap()
            .join("multi-pack-index")
            .is_file(),
        "midx over the history pack makes it the first lookup"
    );
    // With the base remote-served there is no base idx locally: the midx
    // covers the history pack alone.
    {
        let out = std::process::Command::new("git")
            .arg("--git-dir")
            .arg(handle2.local().path())
            .args(["multi-pack-index", "verify"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert!(
        std::process::Command::new("git")
            .arg("--git-dir")
            .arg(handle2.local().path())
            .args(["multi-pack-index", "verify"])
            .status()
            .unwrap()
            .success()
    );
    assert!(!handle2.local().pack_path(&base.checksum).exists());
    let reader = handle2.remote_reader().await.unwrap();
    assert_eq!(
        reader.pack_count(),
        2,
        "remote reader indexes base + push pack, not the history pack"
    );

    // Diff fetch: trees come from the history pack; nothing faulted.
    let faulter = walgit_wal::remote::Faulter::new(reader.clone(), handle2.local().clone());
    let want = gix_hash::ObjectId::from_hex(top.as_bytes()).unwrap();
    let have = gix_hash::ObjectId::from_hex(base_tip.as_bytes()).unwrap();
    let mk = |wants, haves, deepen, filter| walgit_git::UploadPackRequest {
        wants,
        haves,
        done: true,
        thin_pack: false,
        no_progress: true,
        include_tag: false,
        ofs_delta: true,
        sideband_all: false,
        wait_for_done: false,
        filter,
        deepen,
        deepen_since: None,
        deepen_not: vec![],
        shallow: vec![],
        want_refs: vec![],
        packfile_uris_protocols: vec![],
        packfile_indexes: false,
    };
    let mut out = Vec::new();
    let stats = handle2
        .local()
        .upload_pack_gix_with(
            mk(vec![want], vec![have], None, None),
            &mut out,
            Some(&faulter),
        )
        .await
        .unwrap();
    assert_eq!(stats.objects, 3, "{stats:?}");
    assert_eq!(
        faulter.stats(),
        (0, 0),
        "diff against a local parent tree: zero faults"
    );

    // CI's depth-1 blob:none of the base tip: all trees local → zero faults.
    let faulter2 = walgit_wal::remote::Faulter::new(reader, handle2.local().clone());
    let mut out2 = Vec::new();
    let stats2 = handle2
        .local()
        .upload_pack_gix_with(
            mk(vec![have], vec![], Some(1), Some("blob:none".into())),
            &mut out2,
            Some(&faulter2),
        )
        .await
        .unwrap();
    // 1 commit + root + 6 × (d{i} + sub) trees
    assert_eq!(stats2.objects, 1 + 1 + 12, "{stats2:?}");
    assert_eq!(faulter2.stats().0, 0, "no base reads for a tree-only fetch");
}

/// A long-lived read guard (a clone streaming for minutes) plus a pack
/// removal that wants the write lock must not block new refs-level syncs:
/// a queued writer on a tokio `RwLock` stalls every new reader (prod: info/refs
/// waited 60–680 s behind one 24-minute clone). Removal is try-only now.
#[tokio::test]
async fn test_refs_sync_never_waits_behind_a_long_read_guard() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "longread");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let mut prev = String::new();
    for i in 0..3 {
        let c = work.commit(&format!("c{i}"), &format!("d{i}"));
        let pack = if prev.is_empty() {
            work.create_pack()
        } else {
            work.create_incremental_pack(&c, &prev)
        };
        let ingested = ingest_pack_data(&handle, pack).await.unwrap();
        handle
            .publish_push(
                Some(ingested),
                make_txn(vec![("refs/heads/main", &prev, &c)]),
                HashMap::new(),
                None,
            )
            .await
            .unwrap();
        prev = c;
    }
    // Sibling B with its packs installed, then a long-lived read guard (the clone).
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let handle2 = registry2.open(&id).await.unwrap();
    let long_guard = handle2.sync().await.unwrap();
    // Meanwhile A compacts: B's next pack phase wants to remove 3 superseded packs.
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
    handle
        .publish_compact(repack.new_packs[0].clone(), repack.removed.clone(), 2)
        .await
        .unwrap();
    // B: a Serve sync (would queue the removal writer) then refs syncs: all fast.
    let h = handle2.clone();
    let serve = tokio::spawn(async move {
        let g = tokio::time::timeout(Duration::from_secs(5), h.sync())
            .await
            .expect("serve sync must not hang")
            .unwrap();
        drop(g);
    });
    for _ in 0..5 {
        let t = std::time::Instant::now();
        let g = tokio::time::timeout(Duration::from_secs(2), handle2.sync_refs())
            .await
            .expect("refs sync must not wait for the long reader")
            .unwrap();
        assert!(
            t.elapsed() < Duration::from_millis(500),
            "refs sync took {:?}",
            t.elapsed()
        );
        drop(g);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    serve.await.unwrap();
    // D19 observability: whatever these refs syncs queued on (`sync_mutex`, `rw.read`), they never
    // waited behind the long reader — the recorded maximum stays far below the 1 s warn threshold.
    for (lock, max_ms) in walgit_wal::lockwait::snapshot_for(&id) {
        if lock == "sync_mutex" || lock == "rw.read" {
            assert!(
                max_ms < 10,
                "{lock}: a refs-level request waited {max_ms} ms behind a long read guard"
            );
        }
    }
    // Superseded packs are still on disk while the long reader lives …
    let superseded = &repack.removed;
    assert!(
        superseded
            .iter()
            .any(|o| handle2.local().pack_path(o).exists()),
        "removal deferred while a reader is active"
    );
    drop(long_guard);
    // … and go on the next pack phase.
    {
        let _g = handle2.sync().await.unwrap();
    }
    assert!(
        superseded
            .iter()
            .all(|o| !handle2.local().pack_path(o).exists()),
        "removed once readers are gone"
    );
}

/// History replay: entries published with an explicit `created_at` carry it
/// (the WAL's time order = history), must be monotonic (an older time is
/// rejected with the reason), and non-ancestral moves of `main` are fine at
/// the WAL level (fast-forward is receive-pack/policy). `refs_as_of` then
/// answers per slot.
#[tokio::test]
async fn test_publish_at_explicit_monotonic_created_at() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "replay");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c1 = work.commit("one", "1");
    let c2 = work.commit("two", "2");
    // Branch off c1 (non-ancestral to c2).
    std::process::Command::new("git")
        .args(["checkout", "-q", "-b", "side", &c1])
        .current_dir(work.path())
        .output()
        .unwrap();
    let c3 = work.commit("three-side", "3");
    // One pack with every commit (HEAD is on `side`; include main's c2 too).
    let pack = work.create_incremental_pack(&c3, "");
    let pack = {
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "git rev-list --objects {c2} {c3} | git pack-objects --stdout"
            ))
            .current_dir(work.path())
            .output()
            .unwrap();
        let _ = pack;
        out.stdout
    };
    let ingested = ingest_pack_data(&handle, pack).await.unwrap();
    let t = |s: &str| {
        std::time::UNIX_EPOCH
            + Duration::from_secs(
                chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp() as u64
            )
    };
    // Slot 1: main = c1 at Aug 10.
    handle
        .publish_push_at(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            t("2026-08-10T23:00:00Z"),
            None,
        )
        .await
        .unwrap();
    // Slot 2: main = c2 at Aug 11.
    let r = handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c1, &c2)]),
            HashMap::new(),
            t("2026-08-11T23:00:00Z"),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref.iter().all(|(_, r)| r.is_ok()), "{:?}", r.per_ref);
    // Older than head: rejected with the reason; nothing published.
    let r = handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c2, &c3)]),
            HashMap::new(),
            t("2026-08-09T00:00:00Z"),
            None,
        )
        .await
        .unwrap();
    assert!(
        r.per_ref.iter().all(
            |(_, r)| matches!(r, Err(walgit_wal::RefError::Rejected(m)) if m.contains("monotonic"))
        ),
        "{:?}",
        r.per_ref
    );
    assert_eq!(handle.manifest().head_seq, 2);
    // Non-ancestral move (c2 -> c3) at a later time: allowed at the WAL level.
    let r = handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c2, &c3)]),
            HashMap::new(),
            t("2026-08-12T23:00:00Z"),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref.iter().all(|(_, r)| r.is_ok()), "{:?}", r.per_ref);
    // Entry times are the explicit ones, in order.
    let log = handle.read_log(1, None).await.unwrap();
    let times: Vec<i64> = log
        .iter()
        .map(|e| e.created_at.as_ref().unwrap().seconds)
        .collect();
    assert_eq!(times, vec![1786402800, 1786489200, 1786575600]);
    // As-of cuts per slot.
    let (s, seq) = handle.refs_as_of(t("2026-08-11T23:30:00Z")).await.unwrap();
    assert_eq!(seq, 2);
    assert_eq!(
        s.refs
            .iter()
            .find(|r| r.name == "refs/heads/main")
            .unwrap()
            .oid,
        c2
    );
    let (s, seq) = handle.refs_as_of(t("2026-08-10T23:30:00Z")).await.unwrap();
    assert_eq!((seq, s.refs[0].oid.as_str()), (1, c1.as_str()));
    // A plain publish (now) after explicit times is fine (now > Aug 12).
    let c4 = work.commit("four", "4");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&c4, &c3))
        .await
        .unwrap();
    let r = handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &c3, &c4)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert!(r.per_ref.iter().all(|(_, r)| r.is_ok()));
}

/// D24: settings are validated at publish (whole-document, allowed sections
/// only), land as a SETTINGS log entry + the manifest's inline copy, every
/// replica's next refs sync sees them, and the effective config is the host
/// config ⊕ settings.
#[tokio::test]
async fn test_repo_settings_publish_and_effective_config() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "settings");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    assert!(handle.settings().is_none());
    assert_eq!(
        handle.effective_config().packs.geometric_factor,
        make_config(cache.path(), 0).packs.geometric_factor
    );

    // Rejected: forbidden section; unknown key.
    let e = handle
        .publish_settings("[server]\nlisten = \"0.0.0.0:1\"\n", "alice", "")
        .await
        .unwrap_err();
    assert!(matches!(e, walgit_wal::WalError::Invalid(_)), "{e}");
    assert!(
        handle
            .publish_settings("[bundles]\nnope = 1\n", "alice", "")
            .await
            .is_err()
    );
    assert_eq!(handle.manifest().head_seq, 0, "nothing published");

    // Accepted.
    let rev = handle
        .publish_settings("[packs]\ngeometric_factor = 3\n", "alice", "small repo")
        .await
        .unwrap();
    assert_eq!(rev, 1);
    assert_eq!(handle.manifest().head_seq, 1);
    assert_eq!(handle.effective_config().packs.geometric_factor, 3);
    let log = handle.read_log(1, None).await.unwrap();
    assert_eq!(log[0].kind(), walgit_proto::v1::EntryKind::Settings);
    assert_eq!(log[0].settings.as_ref().unwrap().author, "alice");

    // A replica sees it after a refs sync.
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let h2 = registry2.open(&id).await.unwrap();
    h2.sync_refs().await.unwrap();
    assert_eq!(h2.settings().unwrap().revision, 1);
    assert_eq!(h2.effective_config().packs.geometric_factor, 3);

    // Second publish bumps the revision; clearing restores the host config.
    assert_eq!(
        handle
            .publish_settings("[packs]\ngeometric_factor = 9\n", "alice", "")
            .await
            .unwrap(),
        2
    );
    assert_eq!(handle.effective_config().packs.geometric_factor, 9);
    assert_eq!(
        handle.publish_settings("", "alice", "clear").await.unwrap(),
        3
    );
    assert_eq!(
        handle.effective_config().packs.geometric_factor,
        make_config(cache.path(), 0).packs.geometric_factor
    );
}

/// Old bucket settings keep their supported overrides and original audit record.
#[tokio::test]
async fn test_repo_settings_bundle_removal_replays_without_losing_overrides() {
    use prost::Message;
    use walgit_store::ObjectStoreExt;
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "saved-settings");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let supported = "[packs]\ngeometric_factor = 3\n[upstream]\ngit = \"https://git.example.com/acme/source.git\"\nfollow = [\"refs/heads/release\"]\n";
    handle
        .publish_settings(supported, "alice", "preserve scope")
        .await
        .unwrap();
    let saved = format!(
        "# Historical configuration\n[bundles]\nenabled = false\n{}",
        supported.replace("[packs]\ngeometric_factor", "[compaction]\nfactor")
    );

    // Encode the manifest and log as an older writer did. New writes cannot
    // introduce this document, so seed persisted bytes rather than a shim API.
    let mkey = format!("{}{}", id.store_prefix(), walgit_proto::keys::MANIFEST);
    let (_, bytes) = store.get_bytes(&mkey).await.unwrap().unwrap();
    let mut manifest = walgit_proto::v1::Manifest::decode(bytes.as_ref()).unwrap();
    manifest.settings.as_mut().unwrap().toml = saved.clone();
    let segment = &mut manifest.log_segments[0];
    let lkey = format!("{}{}", handle.store().prefix(), segment.key);
    let (_, bytes) = store.get_bytes(&lkey).await.unwrap().unwrap();
    let (mut entries, _) = walgit_proto::frame::decode_entries(&bytes).unwrap();
    entries[0].settings.as_mut().unwrap().toml = saved.clone();
    let log_bytes = walgit_proto::frame::encode_entries(entries.iter());
    segment.size = log_bytes.len() as u64;
    store
        .put_bytes(&lkey, log_bytes, walgit_store::PutMode::Overwrite)
        .await
        .unwrap();
    store
        .put_bytes(
            &mkey,
            manifest.encode_to_vec(),
            walgit_store::PutMode::Overwrite,
        )
        .await
        .unwrap();

    let cache2 = tempfile::tempdir().unwrap();
    let reader = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let replayed = reader.open(&id).await.unwrap();
    replayed.sync_refs().await.unwrap();
    let effective = replayed.effective_config();
    assert_eq!(effective.packs.geometric_factor, 3);
    assert_eq!(
        effective.upstream.git.as_deref(),
        Some("https://git.example.com/acme/source.git")
    );
    assert_eq!(effective.upstream.follow, ["refs/heads/release"]);
    assert_eq!(replayed.settings().unwrap().toml, saved);
    let log = replayed.read_log(1, None).await.unwrap();
    assert_eq!(log[0].settings.as_ref().unwrap().toml, saved);
    assert!(
        replayed
            .publish_settings(&saved, "bob", "new write")
            .await
            .is_err()
    );
    assert_eq!(replayed.settings().unwrap().revision, 1);
    assert_eq!(replayed.manifest().head_seq, 1);
}

/// D22 provenance on the checkpoint: `first_state_at` = the earliest entry
/// ever (carried forward across checkpoints), `as_of` = the newest folded
/// entry — so a maintainer cold-starting from the checkpoint still knows the
/// repository existed before the checkpoint was written (slots stay
/// backfillable, not "unavailable"), and `refs_as_of` trusts the checkpoint
/// for any cut at/after its `as_of`, not only after its write time.
#[tokio::test]
async fn test_checkpoint_carries_first_state_and_as_of() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "cpprov");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c1 = work.commit("one", "1");
    let c2 = work.commit("two", "2");
    let t = |s: &str| {
        std::time::UNIX_EPOCH
            + Duration::from_secs(
                chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp() as u64
            )
    };
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push_at(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            t("2026-08-01T10:00:00Z"),
            None,
        )
        .await
        .unwrap();
    handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c1, &c2)]),
            HashMap::new(),
            t("2026-08-05T10:00:00Z"),
            None,
        )
        .await
        .unwrap();
    let cp = handle.write_checkpoint().await.unwrap();
    assert_eq!(
        walgit_proto::time::to_system(cp.first_state_at.as_ref().unwrap()),
        t("2026-08-01T10:00:00Z")
    );
    assert_eq!(
        walgit_proto::time::to_system(cp.as_of.as_ref().unwrap()),
        t("2026-08-05T10:00:00Z")
    );
    assert!(
        walgit_proto::time::to_system(cp.created_at.as_ref().unwrap()) > t("2026-08-05T10:00:00Z")
    );

    // A cold replica (new cache, no in-memory entry times) sees the same.
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let h2 = registry2.open(&id).await.unwrap();
    h2.sync_refs().await.unwrap();
    assert_eq!(
        h2.first_state_time(),
        Some(t("2026-08-01T10:00:00Z")),
        "first state survives the checkpoint"
    );
    // refs_as_of between as_of and the write time: the checkpoint applies.
    let (snap, seq) = h2.refs_as_of(t("2026-08-06T00:00:00Z")).await.unwrap();
    assert_eq!(seq, 2);
    assert_eq!(
        snap.refs
            .iter()
            .find(|r| r.name == "refs/heads/main")
            .unwrap()
            .oid,
        c2
    );

    // A second checkpoint carries first_state_at forward.
    let c3 = work.commit("three", "3");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&c3, &c2))
        .await
        .unwrap();
    handle
        .publish_push_at(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &c2, &c3)]),
            HashMap::new(),
            t("2026-08-09T10:00:00Z"),
            None,
        )
        .await
        .unwrap();
    let cp2 = handle.write_checkpoint().await.unwrap();
    assert_eq!(
        walgit_proto::time::to_system(cp2.first_state_at.as_ref().unwrap()),
        t("2026-08-01T10:00:00Z")
    );
    assert_eq!(
        walgit_proto::time::to_system(cp2.as_of.as_ref().unwrap()),
        t("2026-08-09T10:00:00Z")
    );
}

/// A large repository's shape on 2026-08-21: a checkpoint written before `first_state_at`
/// existed (seq 1, the import), log entries without `created_at` behind it, and
/// the first timestamped entry hours later. The checkpoint *is* state as of its
/// write time, so `first_state_time` must not jump to the first timestamped
/// entry (every slot in between planned as "unavailable" in prod).
#[tokio::test]
async fn test_first_state_time_uses_the_checkpoint_when_early_entries_are_untimestamped() {
    use walgit_store::ObjectStoreExt;

    use prost::Message;

    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "oldcp");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c1 = work.commit("one", "1");
    let c2 = work.commit("two", "2");
    let t = |s: &str| {
        std::time::UNIX_EPOCH
            + Duration::from_secs(
                chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp() as u64
            )
    };
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push_at(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            t("2026-08-01T10:00:00Z"),
            None,
        )
        .await
        .unwrap();
    handle.write_checkpoint().await.unwrap();
    handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c1, &c2)]),
            HashMap::new(),
            t("2026-08-20T10:00:00Z"),
            None,
        )
        .await
        .unwrap();

    // Rewrite the bucket the way 2026-08-19 wrote it: checkpoint ref without
    // first_state_at/as_of, created on 08-02; log entry 2 without created_at.

    let mkey = format!("{}{}", id.store_prefix(), walgit_proto::keys::MANIFEST);
    let (_, bytes) = store.get_bytes(&mkey).await.unwrap().unwrap();
    let mut m = walgit_proto::v1::Manifest::decode(bytes.as_ref()).unwrap();
    {
        let cp = m.checkpoint.as_mut().unwrap();
        cp.first_state_at = None;
        cp.as_of = None;
        cp.created_at = Some(walgit_proto::time::from_system(t("2026-08-02T00:00:00Z")));
    }
    let seg = m
        .log_segments
        .iter_mut()
        .find(|s| s.first_seq == 2)
        .unwrap();
    let lkey = format!("{}{}", handle.store().prefix(), seg.key);
    let (_, bytes) = store.get_bytes(&lkey).await.unwrap().unwrap();
    let (mut entries, _) = walgit_proto::frame::decode_entries(&bytes).unwrap();
    for e in &mut entries {
        e.created_at = None;
    }
    let legacy = walgit_proto::frame::encode_entries(entries.iter());
    // The writer of that era recorded the size of the bytes it wrote.
    seg.size = legacy.len() as u64;
    store
        .put_bytes(&lkey, legacy, walgit_store::PutMode::Overwrite)
        .await
        .unwrap();
    store
        .put_bytes(&mkey, m.encode_to_vec(), walgit_store::PutMode::Overwrite)
        .await
        .unwrap();

    // A cold replica: no timestamped entry at all → the checkpoint's write time.
    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let h2 = registry2.open(&id).await.unwrap();
    h2.sync_refs().await.unwrap();
    assert_eq!(h2.first_state_time(), Some(t("2026-08-02T00:00:00Z")));

    // A later timestamped entry must not move it forward.
    let c3 = work.commit("three", "3");
    let ingested = ingest_pack_data(&h2, work.create_incremental_pack(&c3, &c2))
        .await
        .unwrap();
    h2.publish_push_at(
        Some(ingested),
        make_txn(vec![("refs/heads/main", &c2, &c3)]),
        HashMap::new(),
        t("2026-08-21T03:22:00Z"),
        None,
    )
    .await
    .unwrap();
    let cache3 = tempfile::tempdir().unwrap();
    let registry3 = Registry::new(store.clone(), Arc::new(make_config(cache3.path(), 0)));
    let h3 = registry3.open(&id).await.unwrap();
    h3.sync_refs().await.unwrap();
    assert_eq!(
        h3.first_state_time(),
        Some(t("2026-08-02T00:00:00Z")),
        "the checkpoint is the earliest witness"
    );
}

/// A large repository's import checkpoint: the manifest's `CheckpointRef` has no times, only
/// the checkpoint object does. `first_state_time` and `refs_as_of` must learn
/// them from the object — otherwise a slot after the import resolved to "no
/// state" and the bundler cut it from today's main (prod 2026-08-21 04:2xZ).
#[tokio::test]
async fn test_checkpoint_times_come_from_the_object_when_the_ref_has_none() {
    use walgit_store::ObjectStoreExt;

    use prost::Message;

    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "importcp");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c1 = work.commit("one", "1");
    let c2 = work.commit("two", "2");
    let t = |s: &str| {
        std::time::UNIX_EPOCH
            + Duration::from_secs(
                chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp() as u64
            )
    };
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push_at(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            t("2026-08-19T21:00:00Z"),
            None,
        )
        .await
        .unwrap();
    handle.write_checkpoint().await.unwrap();
    handle
        .publish_push_at(
            None,
            make_txn(vec![("refs/heads/main", &c1, &c2)]),
            HashMap::new(),
            t("2026-08-21T03:22:00Z"),
            None,
        )
        .await
        .unwrap();

    // Strip the ref's times (08-19 import shape); stamp the object 08-19 21:33Z.

    let mkey = format!("{}{}", id.store_prefix(), walgit_proto::keys::MANIFEST);
    let (_, bytes) = store.get_bytes(&mkey).await.unwrap().unwrap();
    let mut m = walgit_proto::v1::Manifest::decode(bytes.as_ref()).unwrap();
    let cp_key = {
        let cp = m.checkpoint.as_mut().unwrap();
        cp.created_at = None;
        cp.first_state_at = None;
        cp.as_of = None;
        format!("{}{}", handle.store().prefix(), cp.key)
    };
    store
        .put_bytes(&mkey, m.encode_to_vec(), walgit_store::PutMode::Overwrite)
        .await
        .unwrap();
    let (_, bytes) = store.get_bytes(&cp_key).await.unwrap().unwrap();
    let mut cpo = walgit_proto::v1::Checkpoint::decode(bytes.as_ref()).unwrap();
    cpo.created_at = Some(walgit_proto::time::from_system(t("2026-08-19T21:33:00Z")));
    store
        .put_bytes(
            &cp_key,
            cpo.encode_to_vec(),
            walgit_store::PutMode::Overwrite,
        )
        .await
        .unwrap();

    let cache2 = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cache2.path(), 0)));
    let h2 = registry2.open(&id).await.unwrap();
    h2.sync_refs().await.unwrap();
    assert_eq!(
        h2.first_state_time(),
        Some(t("2026-08-19T21:33:00Z")),
        "learned from the checkpoint object"
    );
    // A slot after the import but before the next entry = the import state (seq 1), never "nothing".
    let (snap, seq) = h2.refs_as_of(t("2026-08-19T23:00:00Z")).await.unwrap();
    assert_eq!(seq, 1);
    assert_eq!(
        snap.refs
            .iter()
            .find(|r| r.name == "refs/heads/main")
            .unwrap()
            .oid,
        c1
    );
    // Before the import: nothing.
    let (_, seq) = h2.refs_as_of(t("2026-08-19T20:00:00Z")).await.unwrap();
    assert_eq!(seq, 0);
    // After the later entry: that entry.
    let (snap, seq) = h2.refs_as_of(t("2026-08-21T04:00:00Z")).await.unwrap();
    assert_eq!(seq, 2);
    assert_eq!(
        snap.refs
            .iter()
            .find(|r| r.name == "refs/heads/main")
            .unwrap()
            .oid,
        c2
    );
}

/// The WAL commit is the truth. When the manifest CAS landed but applying the ref txn to THIS copy
/// fails (here: a stale `refs/heads/main.lock`, the lock collision the rig hit once in 2 450 rounds,
/// 2026-08-23), the pusher is still answered `ok` — the push is durable — and the copy repairs itself
/// on the next sync (the version was not advertised, so the sync replays the entry). Answering an
/// error produced a durable push that git reported as failed.
#[tokio::test]
async fn a_landed_cas_is_ok_even_when_the_local_apply_fails_and_the_next_sync_repairs_it() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "lockedref");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c0 = work.commit("c0", "d0");
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c0)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    drop(handle.sync_refs().await.unwrap());

    // Make the local apply fail: git refuses to take a ref lock that already exists.
    let lock = handle.local().path().join("refs/heads/main.lock");
    std::fs::create_dir_all(lock.parent().unwrap()).unwrap();
    std::fs::write(&lock, "stale\n").unwrap();

    let c1 = work.commit("c1", "d1");
    let ingested = ingest_pack_data(&handle, work.create_incremental_pack(&c1, &c0))
        .await
        .unwrap();
    let res = handle
        .publish_push_synced(
            Some(ingested),
            make_txn(vec![("refs/heads/main", &c0, &c1)]),
            HashMap::new(),
            None,
        )
        .await;
    assert!(
        res.is_ok(),
        "the CAS landed: the push is durable and must be acknowledged: {:?}",
        res.err().map(|e| e.to_string())
    );
    // The bucket has it …
    let (_, m) = walgit_store::coord::get_message::<walgit_proto::v1::Manifest>(
        handle.store(),
        walgit_proto::keys::MANIFEST,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(m.head_seq, 2);
    // … the local copy is behind (the lock blocked update-ref) …
    assert_eq!(
        handle
            .local()
            .ref_view()
            .unwrap()
            .get("refs/heads/main")
            .unwrap_or_default(),
        c0
    );
    // … and the next sync repairs it once the lock is gone.
    std::fs::remove_file(&lock).unwrap();
    drop(handle.sync_refs().await.unwrap());
    assert_eq!(
        handle
            .local()
            .ref_view()
            .unwrap()
            .get("refs/heads/main")
            .unwrap_or_default(),
        c1
    );
    assert_eq!(handle.applied_seq(), 2);
}

#[tokio::test]
async fn equal_pack_is_listed_once() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store, Arc::new(make_config(cache.path(), 200)));
    let handle = registry
        .create(&repo_id("test", "equal_pack"), ObjectFormat::Sha1)
        .await
        .unwrap();
    let work = WorkRepo::new();

    // The same pack again, in a later publish.
    let c1 = work.commit("first", "hello");
    let first = work.create_pack();
    for name in ["refs/heads/main", "refs/heads/two"] {
        let pack = ingest_pack_data(&handle, first.clone()).await;
        assert!(pack.is_some());
        handle
            .publish_push(pack, make_txn(vec![(name, "", &c1)]), HashMap::new(), None)
            .await
            .unwrap();
    }

    // The same new pack twice, inside one batch.
    let c2 = work.commit("second", "world");
    let second = work.create_incremental_pack(&c2, &c1);
    let pack_a = ingest_pack_data(&handle, second.clone()).await;
    let pack_b = ingest_pack_data(&handle, second).await;
    assert!(pack_a.is_some() && pack_b.is_some());
    let (a, b) = tokio::join!(
        handle.publish_push(
            pack_a,
            make_txn(vec![("refs/heads/three", "", &c2)]),
            HashMap::new(),
            None
        ),
        handle.publish_push(
            pack_b,
            make_txn(vec![("refs/heads/four", "", &c2)]),
            HashMap::new(),
            None
        ),
    );
    assert_eq!((a.unwrap().seq, b.unwrap().seq), (3, 4));

    let manifest = handle.manifest();
    assert_eq!(manifest.log_segments.len(), 3, "the last two share a batch");
    let log = handle.read_log(1, None).await.unwrap();
    let logged: Vec<String> = log
        .iter()
        .map(|entry| entry.pack.as_ref().unwrap().checksum.clone())
        .collect();
    assert_eq!(logged.len(), 4, "every log entry keeps its pack");
    assert_eq!(logged[0], logged[1]);
    assert_eq!(logged[2], logged[3]);
    let listed: Vec<String> = manifest.packs.iter().map(|p| p.checksum.clone()).collect();
    assert_eq!(listed, [logged[0].clone(), logged[2].clone()]);

    let refs = handle.local().refs().unwrap();
    for (name, oid) in [
        ("refs/heads/main", &c1),
        ("refs/heads/two", &c1),
        ("refs/heads/three", &c2),
        ("refs/heads/four", &c2),
    ] {
        let found = refs.refs.iter().find(|r| r.name == name);
        assert_eq!(found.map(|r| &r.oid), Some(oid), "{name}");
    }
}

#[tokio::test]
async fn noop_receipts_never_claim_a_siblings_log_entry() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store, Arc::new(make_config(cache.path(), 20)));
    let handle = registry
        .create(&repo_id("o", "noop"), ObjectFormat::Sha1)
        .await
        .unwrap();
    let work = WorkRepo::new();
    let tip = work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    // Empty-ref pack publication is not a back door into the durable inventory.
    let error = handle
        .publish_push(Some(pack), make_txn(vec![]), HashMap::new(), None)
        .await;
    assert!(matches!(error, Err(walgit_wal::WalError::Invalid(_))));
    assert_eq!(handle.manifest().head_seq, 0);
    assert!(handle.manifest().packs.is_empty());
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &tip)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    let unchanged = make_txn(vec![("refs/heads/main", &tip, &tip)]);
    for _ in 0..2 {
        let receipt = handle
            .publish_push(None, unchanged.clone(), HashMap::new(), None)
            .await
            .unwrap();
        assert_eq!(receipt.seq, 0);
        assert!(receipt.per_ref.iter().all(|(_, status)| status.is_ok()));
        assert_eq!(handle.manifest().head_seq, 1);
    }
    let (noop, changed) = tokio::join!(
        handle.publish_push(None, unchanged.clone(), HashMap::new(), None),
        handle.publish_push(
            None,
            make_txn(vec![("refs/heads/other", "", &tip)]),
            HashMap::new(),
            None
        ),
    );
    assert_eq!(noop.unwrap().seq, 0);
    assert_eq!(changed.unwrap().seq, 2);
    let (noop, rejected) = tokio::join!(
        handle.publish_push(None, unchanged, HashMap::new(), None),
        handle.publish_push(
            None,
            make_txn(vec![("refs/heads/main", "", &tip)]),
            HashMap::new(),
            None
        ),
    );
    assert_eq!(noop.unwrap().seq, 0);
    let rejected = rejected.unwrap();
    assert_eq!(rejected.seq, 0);
    assert!(rejected.per_ref.iter().all(|(_, status)| status.is_err()));
    assert_eq!(handle.manifest().head_seq, 2);
    assert_eq!(handle.read_log(1, None).await.unwrap().len(), 2);
    let refused = handle
        .publish_push(
            None,
            make_txn(vec![
                ("refs/heads/partial", "", &tip),
                ("refs/heads/main", "", &tip),
            ]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(refused.seq, 0);
    assert!(refused.per_ref.iter().all(|(_, status)| status.is_err()));
    assert!(
        handle
            .local()
            .ref_view()
            .unwrap()
            .get("refs/heads/partial")
            .is_none()
    );
    let multi = handle
        .publish_push(
            None,
            make_txn(vec![
                ("refs/heads/left", "", &tip),
                ("refs/heads/right", "", &tip),
            ]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(multi.seq, 3);
    assert_eq!(multi.per_ref.len(), 2);
    assert!(multi.per_ref.iter().all(|(_, status)| status.is_ok()));
}

#[tokio::test]
async fn lost_cas_reply_is_resolved_or_unknown_without_losing_the_commit() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    let cache = tempfile::tempdir().unwrap();
    let truth = MemoryStore::shared();
    let link = FaultStore::new(truth, "lost-reply", 1);
    let registry = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)));
    let handle = registry
        .create(&repo_id("o", "unknown"), ObjectFormat::Sha1)
        .await
        .unwrap();
    let work = WorkRepo::new();
    let tip = work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &tip)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    for (name, hide_evidence) in [("resolved", false), ("unknown", true)] {
        link.set(FaultPlan {
            p_err_after: 1.0,
            only_keys: Some(vec!["manifest.pb".into()]),
            deny_keys: if hide_evidence {
                vec!["manifest.pb".into()]
            } else {
                vec![]
            },
            ..Default::default()
        });
        let reference = format!("refs/heads/{name}");
        let result = handle
            .publish_push_synced(
                None,
                make_txn(vec![(&reference, "", &tip)]),
                HashMap::new(),
                None,
            )
            .await;
        if hide_evidence {
            assert!(matches!(
                result,
                Err(walgit_wal::WalError::CommitUnknown(_))
            ));
        } else {
            assert!(
                result
                    .unwrap()
                    .per_ref
                    .iter()
                    .all(|(_, status)| status.is_ok())
            );
        }
        link.heal();
        drop(handle.sync_refs().await.unwrap());
        assert_eq!(
            handle.local().ref_view().unwrap().get(&reference),
            Some(tip.clone())
        );
    }
    assert_eq!(handle.read_log(1, None).await.unwrap().len(), 3);
}

/// A client library that retries a conditional write whose first reply was lost gets 412 from its
/// own landed write. No publisher may read that as a lost race and delete the segment the committed
/// manifest now lists: not a push, a compaction or a settings change.
#[tokio::test]
async fn a_landed_cas_answered_412_keeps_the_commit() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    let landed_412 = || FaultPlan {
        p_cas_fail_after: 1.0,
        only_keys: Some(vec!["manifest.pb".into()]),
        ..Default::default()
    };
    let cache = tempfile::tempdir().unwrap();
    let truth = MemoryStore::shared();
    let link = FaultStore::new(truth.clone(), "landed-412", 1);
    let registry = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("o", "landed");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let intact = |what, tip| assert_intact(&truth, &id, what, tip);

    let work = WorkRepo::new();
    let first = work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    link.set(landed_412());
    let pushed = handle
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &first)]),
            HashMap::new(),
            None,
        )
        .await;
    link.heal();
    intact("push", &first).await;
    assert!(
        pushed
            .unwrap()
            .per_ref
            .iter()
            .all(|(_, status)| status.is_ok()),
        "a durable push must be acknowledged"
    );

    let second = work.commit("second", "more");
    let pack = ingest_pack_data(&handle, work.create_incremental_pack(&second, &first))
        .await
        .unwrap();
    handle
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", &first, &second)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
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
    link.set(landed_412());
    let compacted = handle
        .publish_compact(repack.new_packs[0].clone(), repack.removed.clone(), 2)
        .await;
    link.heal();
    intact("compaction", &second).await;
    assert!(
        compacted.is_ok(),
        "a durable compaction must be acknowledged"
    );

    link.set(landed_412());
    let settings = handle
        .publish_settings("[packs]\nenabled = false\n", "test", "landed 412")
        .await;
    link.heal();
    intact("settings", &second).await;
    assert!(
        settings.is_ok(),
        "a durable settings change must be acknowledged"
    );
}

/// Every segment the manifest lists exists, and a fresh instance syncs `main` to `tip`.
async fn assert_intact(truth: &Arc<MemoryStore>, id: &RepoId, what: &str, tip: &str) {
    use walgit_store::ObjectStoreExt;
    let manifest = truth_manifest(truth, id).await;
    for segment in &manifest.log_segments {
        let key = format!("{}{}", folder(id, &manifest.storage_id), segment.key);
        assert!(
            truth.get_bytes(&key).await.unwrap().is_some(),
            "{what}: manifest lists {} but it is gone",
            segment.key
        );
    }
    let cache = tempfile::tempdir().unwrap();
    let reader = Registry::new(truth.clone(), Arc::new(make_config(cache.path(), 0)))
        .open(id)
        .await
        .unwrap();
    drop(reader.sync_refs().await.unwrap());
    assert_eq!(
        reader.local().ref_view().unwrap().get("refs/heads/main"),
        Some(tip.to_string()),
        "{what}"
    );
}

/// S3 can answer 409 to a retry while the first attempt of the same CAS is still in flight, and
/// that attempt can land after the writer has read the manifest. The writer must keep the segment
/// and answer "commit unknown": a deleted segment leaves a manifest that no instance can replay.
#[tokio::test]
async fn a_cas_answered_409_that_lands_later_keeps_its_segment() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    let conflict = || FaultPlan {
        p_cas_conflict_late: 1.0,
        only_keys: Some(vec!["manifest.pb".into()]),
        ..Default::default()
    };
    let cache = tempfile::tempdir().unwrap();
    let truth = MemoryStore::shared();
    let link = FaultStore::new(truth.clone(), "late-409", 1);
    let registry = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("o", "late");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let work = WorkRepo::new();
    let first = work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    link.set(conflict());
    let pushed = handle
        .publish_push_synced(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &first)]),
            HashMap::new(),
            None,
        )
        .await;
    link.heal();
    assert_intact(&truth, &id, "push", &first).await;
    assert!(matches!(
        pushed,
        Err(walgit_wal::WalError::CommitUnknown(_))
    ));

    drop(handle.sync().await.unwrap());
    let second = work.commit("second", "more");
    let pack = ingest_pack_data(&handle, work.create_incremental_pack(&second, &first))
        .await
        .unwrap();
    handle
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", &first, &second)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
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
    link.set(conflict());
    let compacted = handle
        .publish_compact(repack.new_packs[0].clone(), repack.removed.clone(), 2)
        .await;
    link.heal();
    assert_intact(&truth, &id, "compaction", &second).await;
    assert!(matches!(
        compacted,
        Err(walgit_wal::WalError::CommitUnknown(_))
    ));

    drop(handle.sync_refs().await.unwrap());
    link.set(conflict());
    let settings = handle
        .publish_settings("[packs]\nenabled = false\n", "test", "late 409")
        .await;
    link.heal();
    assert_intact(&truth, &id, "settings", &second).await;
    assert!(matches!(
        settings,
        Err(walgit_wal::WalError::CommitUnknown(_))
    ));
}

/// The CAS answers 412 and the manifest read that must explain it fails. A compaction and a
/// settings change cannot know whether they landed, and say so like a push does.
#[tokio::test]
async fn a_refused_cas_without_a_manifest_read_is_unknown() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    let on_manifest = |plan| FaultPlan {
        only_keys: Some(vec!["manifest.pb".into()]),
        ..plan
    };
    let unexplained = || {
        on_manifest(FaultPlan {
            p_cas_fail: 1.0,
            after_cas_fault: Some(Box::new(on_manifest(FaultPlan {
                p_err_before: 1.0,
                ..Default::default()
            }))),
            ..Default::default()
        })
    };
    let cache = tempfile::tempdir().unwrap();
    let link = FaultStore::new(MemoryStore::shared(), "unexplained-412", 1);
    let handle = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)))
        .create(&repo_id("o", "unexplained"), ObjectFormat::Sha1)
        .await
        .unwrap();
    let work = WorkRepo::new();
    work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();

    link.set(unexplained());
    let compacted = handle
        .publish_compact(handle.local().packs().unwrap()[0].clone(), vec![], 2)
        .await;
    link.heal();
    drop(pack);
    let settings = {
        link.set(unexplained());
        let answer = handle
            .publish_settings("[packs]\nenabled = false\n", "test", "unexplained")
            .await;
        link.heal();
        answer
    };
    for (what, answer) in [("compaction", compacted), ("settings", settings)] {
        assert!(
            matches!(answer, Err(walgit_wal::WalError::CommitUnknown(_))),
            "{what}: {answer:?}"
        );
    }
}

/// One failed upload ends the batch. Each push of the batch learns that the store failed for
/// now, so that its client can try again, and not that the repository is corrupt.
#[tokio::test]
async fn each_waiter_gets_the_type_of_the_error() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    // The upload of the pack fails, then the claim of the log slot.
    for failed in [".pack", "log/"] {
        let cache = tempfile::tempdir().unwrap();
        let link = FaultStore::new(MemoryStore::shared(), "batch", 1);
        let handle = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 50)))
            .create(&repo_id("o", "waiters"), ObjectFormat::Sha1)
            .await
            .unwrap();
        let work = WorkRepo::new();
        let tip = work.commit("first", "content");
        let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
        let plan = FaultPlan {
            p_err_before: 1.0,
            ..Default::default()
        };
        link.set(plan.with_only(&[failed]));
        // Only the first push has a pack: the second fails only as a part of the same batch.
        let (first, second) = tokio::join!(
            handle.publish_push_synced(
                Some(pack),
                make_txn(vec![("refs/heads/main", "", &tip)]),
                HashMap::new(),
                None
            ),
            handle.publish_push_synced(
                None,
                make_txn(vec![("refs/heads/other", "", &tip)]),
                HashMap::new(),
                None
            ),
        );
        for answer in [first, second] {
            let answer = answer.map(|r| r.per_ref);
            assert!(
                matches!(&answer, Err(walgit_wal::WalError::Store(e)) if e.is_retryable()),
                "{failed}: {answer:?}"
            );
        }
    }
}

/// A push that gets no log slot sent no manifest CAS: it did not land, and its answer says so.
#[tokio::test]
async fn a_failed_claim_is_not_an_unknown_result() {
    use walgit_store::fault::{FaultPlan, FaultStore};
    let cache = tempfile::tempdir().unwrap();
    let link = FaultStore::new(MemoryStore::shared(), "claim", 1);
    let handle = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)))
        .create(&repo_id("o", "claim"), ObjectFormat::Sha1)
        .await
        .unwrap();
    let work = WorkRepo::new();
    let tip = work.commit("first", "content");
    let pack = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    let plan = FaultPlan {
        p_err_before: 1.0,
        ..Default::default()
    };
    link.set(plan.with_only(&["log/"]));
    let answer = handle
        .publish_push_synced(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &tip)]),
            HashMap::new(),
            None,
        )
        .await
        .map(|r| r.per_ref);
    assert!(
        matches!(&answer, Err(walgit_wal::WalError::Store(e)) if e.is_retryable()),
        "{answer:?}"
    );
    link.heal();
    drop(handle.sync().await.unwrap());
    assert_eq!(handle.manifest().head_seq, 0);
}

/// The folder of the objects of a repository with a storage ID.
fn folder(id: &RepoId, storage_id: &str) -> String {
    format!("{}storage/{storage_id}/", id.store_prefix())
}

/// The manifest as the bucket holds it, read past every link.
async fn truth_manifest(truth: &MemoryStore, id: &RepoId) -> walgit_proto::v1::Manifest {
    use walgit_store::ObjectStoreExt;
    let key = format!("{}{}", id.store_prefix(), walgit_proto::keys::MANIFEST);
    let (_, bytes) = truth.get_bytes(&key).await.unwrap().unwrap();
    <walgit_proto::v1::Manifest as prost::Message>::decode(bytes.as_ref()).unwrap()
}

/// A landed CAS answered 412, and before the writer reads the manifest back another instance
/// commits on top and a checkpoint folds the log past the writer's entry, dropping its segment
/// descriptor. The manifest then cannot show whether the push landed: the writer must keep the
/// segment and answer "commit unknown", not delete it and report its own durable push as a
/// conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landed_cas_folded_before_the_412_is_resolved_stays_unknown() {
    use walgit_store::ObjectStoreExt;
    use walgit_store::fault::{FaultPlan, FaultStore};
    let truth = MemoryStore::shared();
    let id = repo_id("o", "folded");
    let writer_cache = tempfile::tempdir().unwrap();
    let link = FaultStore::new(truth.clone(), "landed-412-folded", 1);
    let writer = Registry::new(link.clone(), Arc::new(make_config(writer_cache.path(), 0)))
        .create(&id, ObjectFormat::Sha1)
        .await
        .unwrap();

    let work = WorkRepo::new();
    let first = work.commit("first", "content");
    let pack = ingest_pack_data(&writer, work.create_pack()).await.unwrap();
    link.set(FaultPlan {
        p_cas_fail_after: 1.0,
        only_keys: Some(vec!["manifest.pb".into()]),
        ..Default::default()
    });
    // The first manifest read after the CAS is the writer's evidence check: hold it.
    let gate = link.gate_next("get", "manifest.pb");
    let push = {
        let writer = writer.clone();
        let txn = make_txn(vec![("refs/heads/main", "", &first)]);
        tokio::spawn(async move {
            writer
                .publish_push_synced(Some(pack), txn, HashMap::new(), None)
                .await
        })
    };
    gate.entered().await;
    link.heal();
    let landed = truth_manifest(&truth, &id).await;
    assert_eq!(landed.head_seq, 1, "the writer's CAS landed");
    let segment = &landed.log_segments[0].key;
    let segment = format!("{}{segment}", folder(&id, &landed.storage_id));

    // Meanwhile another instance commits on top and folds the log past seq 1.
    let other_cache = tempfile::tempdir().unwrap();
    let other = Registry::new(truth.clone(), Arc::new(make_config(other_cache.path(), 0)))
        .open(&id)
        .await
        .unwrap();
    other
        .publish_push(
            None,
            make_txn(vec![("refs/heads/other", "", &first)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    let cp = other.write_checkpoint().await.unwrap();
    assert_eq!(cp.seq, 2);
    assert!(
        truth_manifest(&truth, &id).await.log_segments.is_empty(),
        "the fold dropped every segment descriptor"
    );
    gate.release();

    let outcome = push.await.unwrap();
    assert!(
        matches!(outcome, Err(walgit_wal::WalError::CommitUnknown(_))),
        "an unprovable outcome is unknown, never a conflict: {:?}",
        outcome.map(|r| r.per_ref)
    );
    assert!(
        truth.get_bytes(&segment).await.unwrap().is_some(),
        "the writer deleted its committed (folded) segment"
    );
    // The push is durable, and the writer itself converges on it.
    drop(writer.sync_refs().await.unwrap());
    assert_eq!(
        writer.local().ref_view().unwrap().get("refs/heads/main"),
        Some(first)
    );
}

#[tokio::test]
async fn readiness_carries_only_proven_inventory_and_rechecks_revision_only_restart() {
    let writer_cache = tempfile::tempdir().unwrap();
    let reader_cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let writer_registry =
        Registry::new(store.clone(), Arc::new(make_config(writer_cache.path(), 0)));
    let id = repo_id("o", "readiness");
    let writer = writer_registry
        .create(&id, ObjectFormat::Sha1)
        .await
        .unwrap();
    assert!(
        writer.packs_ready(),
        "new empty inventory is proven at its birth revision"
    );
    let work = WorkRepo::new();
    let tip = work.commit("first", "content");
    let pack = ingest_pack_data(&writer, work.create_pack()).await.unwrap();
    let checksum = pack.checksum;
    writer
        .publish_push(
            Some(pack),
            make_txn(vec![("refs/heads/main", "", &tip)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert!(writer.packs_ready());
    let reader_registry =
        Registry::new(store.clone(), Arc::new(make_config(reader_cache.path(), 0)));
    let reader = reader_registry.open(&id).await.unwrap();
    assert!(!reader.packs_ready());
    drop(reader.sync().await.unwrap());
    assert!(reader.packs_ready());
    writer
        .publish_settings("[packs]\nenabled = false\n", "test", "unchanged inventory")
        .await
        .unwrap();
    assert!(
        writer.packs_ready(),
        "settings must not invent installation work"
    );
    drop(reader.sync_refs().await.unwrap());
    assert!(
        reader.packs_ready(),
        "refs apply carries only an identical proven inventory"
    );
    drop(reader);
    drop(reader_registry);
    let seq = writer.manifest().head_seq;
    let rev = writer.local().write_rev_index(&checksum).await.unwrap();
    writer
        .annotate_pack(&checksum.to_string(), Some(rev), None, None)
        .await
        .unwrap();
    assert_eq!(
        writer.manifest().head_seq,
        seq,
        "annotation changes revision without log sequence"
    );
    let reopened_registry = Registry::new(store, Arc::new(make_config(reader_cache.path(), 0)));
    let reopened = reopened_registry.open(&id).await.unwrap();
    assert!(
        !reopened.packs_ready(),
        "saved counters must not hide a new side file"
    );
    let local_rev = reopened.local().pack_path(&checksum).with_extension("rev");
    assert!(!local_rev.exists());
    drop(reopened.sync().await.unwrap());
    assert!(reopened.packs_ready());
    assert!(local_rev.is_file());
    drop(reopened.sync().await.unwrap());
    assert!(
        reopened.packs_ready(),
        "reconciliation must settle at the held revision"
    );
}

/// A committed segment was deleted and another writer, still on a stale basis,
/// re-created its key with an entry that never committed. A cold replay must
/// refuse the object rather than apply (and a checkpoint then fold) that entry:
/// it is not the size the manifest committed.
#[tokio::test]
async fn replay_refuses_a_segment_that_is_not_the_committed_size() {
    let cache = tempfile::tempdir().unwrap();
    let store = MemoryStore::shared();
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "phantom");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();

    let work = WorkRepo::new();
    let c1 = work.commit("real", "data");
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    let result = handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(result.seq, 1);

    let stale = walgit_proto::v1::LogEntry {
        seq: 1,
        kind: EntryKind::Push as i32,
        pack: None,
        txn: Some(make_txn(vec![(
            "refs/heads/phantom",
            "",
            "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
        )])),
        supersedes: vec![],
        checkpoint: None,
        created_at: Some(walgit_proto::time::now()),
        writer: "stale_writer".to_string(),
        meta: HashMap::new(),
        settings: None,
    };
    let key = walgit_proto::keys::log_segment_key(1);
    handle.store().delete(&key, None).await.unwrap();
    handle
        .store()
        .put(
            &key,
            walgit_proto::frame::encode_entries(std::iter::once(&stale)).into(),
            walgit_store::PutMode::Create.into(),
        )
        .await
        .unwrap();

    let cold = tempfile::tempdir().unwrap();
    let registry2 = Registry::new(store.clone(), Arc::new(make_config(cold.path(), 0)));
    let synced = match registry2.open(&id).await {
        Ok(h) => {
            let r = h.sync().await.map(drop);
            r.map(|()| h)
        }
        Err(e) => Err(e),
    };
    match synced {
        Err(walgit_wal::WalError::Corrupt(msg)) => {
            assert!(msg.contains("log/0000000000000001.pb"), "{msg}");
        }
        Err(e) => panic!("expected Corrupt, got {e}"),
        Ok(h) => {
            let refs = h.local().refs().unwrap();
            panic!(
                "replayed an uncommitted entry: {:?}",
                refs.refs.iter().map(|r| &r.name).collect::<Vec<_>>()
            );
        }
    }
    assert!(matches!(
        handle.read_log(1, None).await,
        Err(walgit_wal::WalError::Corrupt(_))
    ));
}

/// An answer without a `Content-Length` has the size 0 in its metadata. The committed
/// segment is still the committed segment: only the bytes that arrived count.
#[tokio::test]
async fn a_segment_answered_without_a_length_is_replayed() {
    let cache = tempfile::tempdir().unwrap();
    let link = walgit_store::fault::FaultStore::new(MemoryStore::shared(), "no-length", 1);
    let registry = Registry::new(link.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("test", "no-length");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let c1 = work.commit("real", "data");
    let ingested = ingest_pack_data(&handle, work.create_pack()).await.unwrap();
    handle
        .publish_push(
            Some(ingested),
            make_txn(vec![("refs/heads/main", "", &c1)]),
            HashMap::new(),
            None,
        )
        .await
        .unwrap();

    link.set(
        walgit_store::fault::FaultPlan {
            no_length: true,
            ..Default::default()
        }
        .with_only(&["/log/"]),
    );
    let read = handle.read_log(1, None).await.map(|entries| entries.len());
    let cold = tempfile::tempdir().unwrap();
    let registry = Registry::new(link, Arc::new(make_config(cold.path(), 0)));
    let replayed = match registry.open(&id).await {
        Ok(handle) => handle.sync().await.map(|_| handle.local().refs().unwrap()),
        Err(e) => Err(e),
    };
    assert!(
        matches!(read, Ok(1)) && replayed.is_ok(),
        "read_log: {read:?}, replay: {:?}",
        replayed.err()
    );
    assert!(
        replayed
            .unwrap()
            .refs
            .iter()
            .any(|r| r.name == "refs/heads/main")
    );
}

const STEP: Duration = Duration::from_secs(20);

/// A repository with three more objects, behind a link that can fail.
async fn repo_behind_a_link(
    cache: &Path,
) -> (
    Arc<MemoryStore>,
    Arc<walgit_store::fault::FaultStore>,
    Arc<Registry>,
) {
    use walgit_store::{ObjectStoreExt, PutMode};
    let truth = MemoryStore::shared();
    let link = walgit_store::fault::FaultStore::new(truth.clone(), "delete", 1);
    let registry = Registry::new(link.clone(), Arc::new(make_config(cache, 0)));
    let id = repo_id("o", "gone");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    for name in ["x/1", "x/2", "x/3"] {
        let key = format!("{}{name}", handle.store().prefix());
        let put = truth.put_bytes(&key, b"x".to_vec(), PutMode::Create);
        put.await.unwrap();
    }
    (truth, link, registry)
}

/// The keys below the name, with `manifest.pb`.
async fn keys_left(truth: &Arc<MemoryStore>) -> Vec<String> {
    let truth: walgit_store::DynStore = truth.clone();
    let prefix = repo_id("o", "gone").store_prefix();
    let keys = walgit_store::fault::snapshot_keys(&truth, &prefix).await;
    keys.unwrap().into_keys().collect()
}

async fn objects_left(truth: &Arc<MemoryStore>) -> usize {
    keys_left(truth).await.len()
}

/// Wait for work that nobody can await.
async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let wait = async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    assert!(tokio::time::timeout(STEP, wait).await.is_ok(), "{what}");
}

#[tokio::test]
async fn a_repo_delete_repeats_an_object_that_is_still_there() {
    use walgit_store::fault::FaultPlan;
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let first = link.gate_next("delete", "x/2");
    let delete = tokio::spawn(async move { registry.delete(&repo_id("o", "gone")).await });
    tokio::time::timeout(STEP, first.entered()).await.unwrap();
    let plan = FaultPlan {
        p_err_before: 1.0,
        ..Default::default()
    };
    link.set(plan.with_only(&["x/2"]));
    let second = link.gate_next("delete", "x/2");
    first.release();
    let repeated = tokio::time::timeout(STEP, second.entered()).await;
    repeated.expect("the delete stops after one lost answer");
    link.heal();
    second.release();
    let deleted = tokio::time::timeout(STEP, delete).await.unwrap();
    deleted.unwrap().unwrap();
    assert_eq!(objects_left(&truth).await, 1);
}

#[tokio::test]
async fn a_repo_delete_continues_after_a_delete_that_landed() {
    use walgit_store::fault::FaultPlan;
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let plan = FaultPlan {
        p_err_after: 1.0,
        ..Default::default()
    };
    link.set(plan.with_only(&["manifest.pb", "x/2"]));
    let id = repo_id("o", "gone");
    let deleted = tokio::time::timeout(STEP, registry.delete(&id)).await;
    deleted.unwrap().unwrap();
    assert_eq!(objects_left(&truth).await, 1);
    // The two writes of the entry and one object: a request that landed is not sent again.
    let lost = &link.stats().err_after;
    assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 3);
}

#[tokio::test]
async fn a_repo_delete_that_did_not_start_keeps_the_repo() {
    use walgit_store::fault::FaultPlan;
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let first = link.gate_next("put", "manifest.pb");
    let server = registry.clone();
    let delete = tokio::spawn(async move { server.delete(&repo_id("o", "gone")).await });
    tokio::time::timeout(STEP, first.entered()).await.unwrap();
    let plan = FaultPlan {
        p_err_before: 1.0,
        ..Default::default()
    };
    link.set(plan.with_only(&["manifest.pb"]));
    let read = link.gate_next("get", "manifest.pb");
    first.release();
    let checked = tokio::time::timeout(STEP, read.entered()).await;
    checked.expect("the delete does not read the manifest again");
    read.release();
    let deleted = tokio::time::timeout(STEP, delete).await.unwrap();
    assert!(deleted.unwrap().is_err());
    link.heal();
    assert_eq!(objects_left(&truth).await, 4);
    let handle = registry.open(&repo_id("o", "gone")).await.unwrap();
    drop(handle.sync_refs().await.unwrap());
}

#[tokio::test]
async fn a_repo_delete_continues_without_its_caller() {
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let id = repo_id("o", "gone");
    let handle = registry.open(&id).await.unwrap();
    let dir = handle.local().path().to_path_buf();
    let gate = link.gate_next("delete", "x/2");
    let (first, name) = (registry.clone(), id.clone());
    let caller = tokio::spawn(async move { first.delete(&name).await });
    tokio::time::timeout(STEP, gate.entered()).await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    gate.release();
    // The second delete waits for the removal lock, or it finds an empty list.
    let second = tokio::time::timeout(STEP, registry.delete(&id)).await;
    assert!(matches!(
        second.unwrap(),
        Ok(()) | Err(walgit_wal::WalError::NotFound)
    ));
    assert_eq!(objects_left(&truth).await, 1, "the delete stopped");
    eventually("the local directory stays", async || !dir.exists()).await;
}

/// Start a delete on a runtime of its own, and stop that runtime at the DELETE of `x/2`.
fn stop_a_delete(link: &Arc<walgit_store::fault::FaultStore>, registry: &Arc<Registry>) {
    let process = tokio::runtime::Runtime::new().unwrap();
    let gate = link.gate_next("delete", "x/2");
    let registry = registry.clone();
    process.spawn(async move { registry.delete(&repo_id("o", "gone")).await });
    let entered = async { tokio::time::timeout(STEP, gate.entered()).await };
    process.block_on(entered).unwrap();
    process.shutdown_background();
}

#[tokio::test]
async fn a_repeated_delete_finishes_after_a_stop() {
    let (cache, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let stop = tokio::task::spawn_blocking(move || stop_a_delete(&link, &registry));
    stop.await.unwrap();
    assert!(objects_left(&truth).await > 1, "the stop came too late");
    let next = Registry::new(truth.clone(), Arc::new(make_config(second.path(), 0)));
    let deleted = tokio::time::timeout(STEP, next.delete(&repo_id("o", "gone"))).await;
    deleted.unwrap().expect("the repeated delete");
    assert!(objects_left(&truth).await <= 1, "old objects stay");
}

#[tokio::test]
async fn another_server_finds_a_delete() {
    let (cache, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (truth, _link, registry) = repo_behind_a_link(cache.path()).await;
    let other = Registry::new(truth, Arc::new(make_config(second.path(), 0)));
    let id = repo_id("o", "gone");
    let handle = other.open(&id).await.unwrap();
    registry.delete(&id).await.unwrap();
    let synced = handle.sync_refs().await.map(|_| ());
    assert!(
        matches!(synced, Err(walgit_wal::WalError::NotFound)),
        "{synced:?}"
    );
}

#[tokio::test]
async fn a_create_removes_the_objects_of_a_stopped_delete() {
    let (cache, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let stop = tokio::task::spawn_blocking(move || stop_a_delete(&link, &registry));
    stop.await.unwrap();
    assert!(objects_left(&truth).await > 1, "the stop came too late");
    let next = Registry::new(truth.clone(), Arc::new(make_config(second.path(), 0)));
    let id = repo_id("o", "gone");
    let created = next.create(&id, ObjectFormat::Sha1);
    let created = tokio::time::timeout(STEP, created).await.unwrap().unwrap();
    assert_eq!(objects_left(&truth).await, 1, "old objects stay");
    let entry = truth_manifest(&truth, &id).await;
    assert_eq!(entry.storage_id, created.storage_id());
    assert!(entry.deleted.is_empty() && entry.removed_storage.is_empty());
}

#[tokio::test]
async fn a_repo_delete_counts_only_failures_in_a_row() {
    use walgit_store::fault::FaultPlan;
    use walgit_store::{ObjectStoreExt, PutMode};
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let id = repo_id("o", "gone");
    let handle = registry.open(&id).await.unwrap();
    for name in ["x/4", "x/5"] {
        let key = format!("{}{name}", handle.store().prefix());
        let put = truth.put_bytes(&key, b"x".to_vec(), PutMode::Create);
        put.await.unwrap();
    }
    let plan = FaultPlan {
        p_err_after: 1.0,
        ..Default::default()
    };
    // One failure more than the limit in a row, with a success between them.
    link.set(plan.with_only(&["x/1", "x/3", "x/5"]));
    let deleted = tokio::time::timeout(STEP, registry.delete(&id)).await;
    deleted.unwrap().unwrap();
    assert_eq!(objects_left(&truth).await, 1);
    let lost = &link.stats().err_after;
    assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 3);
}

type Answer<'a, T> = futures::future::BoxFuture<'a, walgit_store::Result<T>>;

/// Runs before (`true`) and after (`false`) each request, with its operation and its key.
/// An error replaces the answer. A hook that never ends is a stopped process.
type Hook = Box<dyn Fn(bool, &'static str, &str) -> Answer<'static, ()> + Send + Sync>;

/// A store with a hook. This crate has no `async-trait`, so the methods have their expanded form.
struct Hooked {
    inner: Arc<MemoryStore>,
    hook: Arc<Hook>,
}

impl Hooked {
    fn new(
        inner: &Arc<MemoryStore>,
        hook: impl Fn(bool, &'static str, &str) -> Answer<'static, ()> + Send + Sync + 'static,
    ) -> Arc<Self> {
        let (inner, hook) = (inner.clone(), Arc::new(Box::new(hook) as Hook));
        Arc::new(Self { inner, hook })
    }

    fn around<'f, T: Send + 'f>(
        &'f self,
        op: &'static str,
        key: &'f str,
        request: Answer<'f, T>,
    ) -> Answer<'f, T> {
        Box::pin(async move {
            (self.hook)(true, op, key).await?;
            let answer = request.await?;
            (self.hook)(false, op, key).await?;
            Ok(answer)
        })
    }
}

impl ObjectStore for Hooked {
    fn backend(&self) -> &'static str {
        "hooked"
    }
    fn get<'s, 'k, 'f>(
        &'s self,
        key: &'k str,
        opts: walgit_store::GetOptions,
    ) -> Answer<'f, walgit_store::GetResult>
    where
        's: 'f,
        'k: 'f,
    {
        self.around("get", key, self.inner.get(key, opts))
    }
    fn head<'s, 'k, 'f>(&'s self, key: &'k str) -> Answer<'f, Option<walgit_store::ObjectMeta>>
    where
        's: 'f,
        'k: 'f,
    {
        self.around("head", key, self.inner.head(key))
    }
    fn put<'s, 'k, 'f>(
        &'s self,
        key: &'k str,
        body: walgit_store::PutBody,
        opts: walgit_store::PutOptions,
    ) -> Answer<'f, walgit_store::ObjectMeta>
    where
        's: 'f,
        'k: 'f,
    {
        self.around("put", key, self.inner.put(key, body, opts))
    }
    fn delete<'s, 'k, 'f>(
        &'s self,
        key: &'k str,
        if_version: Option<walgit_store::Version>,
    ) -> Answer<'f, ()>
    where
        's: 'f,
        'k: 'f,
    {
        self.around("delete", key, self.inner.delete(key, if_version))
    }
    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> walgit_store::BoxStream<'static, walgit_store::Result<walgit_store::ObjectMeta>> {
        use futures::{StreamExt, TryStreamExt};
        let before = (self.hook)(true, "list", prefix);
        let (inner, prefix) = (self.inner.clone(), prefix.to_owned());
        let after = start_after.map(str::to_owned);
        let list = async move { before.await.map(|()| inner.list(&prefix, after.as_deref())) };
        futures::stream::once(list).try_flatten().boxed()
    }
    fn list_prefixes<'s, 'k, 'f>(&'s self, prefix: &'k str) -> Answer<'f, Vec<String>>
    where
        's: 'f,
        'k: 'f,
    {
        self.around("list_prefixes", prefix, self.inner.list_prefixes(prefix))
    }
}

/// Run `work` on a server that stops before its request `limit` + 1. `false`: it ended first.
async fn stops_after<F>(
    truth: &Arc<MemoryStore>,
    limit: usize,
    work: impl FnOnce(Arc<Registry>) -> F + Send + 'static,
) -> bool
where
    F: Future<Output = ()> + Send + 'static,
{
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (sent, stopped) = (AtomicUsize::new(0), Arc::new(tokio::sync::Notify::new()));
    let stop = stopped.clone();
    let store = Hooked::new(truth, move |before, _, _| {
        if before && sent.fetch_add(1, Ordering::SeqCst) >= limit {
            stop.notify_one();
            return Box::pin(futures::future::pending());
        }
        Box::pin(async { Ok(()) })
    });
    let run = move || {
        let cache = tempfile::tempdir().unwrap();
        let process = tokio::runtime::Runtime::new().unwrap();
        let ended = process.block_on(async {
            let registry = Registry::new(store, Arc::new(make_config(cache.path(), 0)));
            let work = tokio::spawn(work(registry));
            let first = async {
                tokio::select! {
                    () = stopped.notified() => true,
                    ended = work => { ended.unwrap(); false }
                }
            };
            tokio::time::timeout(STEP, first).await
        });
        process.shutdown_background();
        ended.unwrap()
    };
    tokio::task::spawn_blocking(run).await.unwrap()
}

#[tokio::test]
async fn a_repo_delete_ends_at_a_permanent_error() {
    use walgit_store::{ObjectStoreExt, PutMode};
    let cache = tempfile::tempdir().unwrap();
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = refused.clone();
    let store = Hooked::new(&MemoryStore::shared(), move |before, op, key| {
        if before && op == "delete" && key.ends_with("x/2") {
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let error = walgit_store::StoreError::other(std::io::Error::other("denied"));
            return Box::pin(async { Err(error) });
        }
        Box::pin(async { Ok(()) })
    });
    let registry = Registry::new(store.clone(), Arc::new(make_config(cache.path(), 0)));
    let id = repo_id("o", "gone");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let key = format!("{}x/2", handle.store().prefix());
    let put = store.put_bytes(&key, b"x".to_vec(), PutMode::Create);
    put.await.unwrap();
    let deleted = tokio::time::timeout(STEP, registry.delete(&id)).await;
    assert!(deleted.unwrap().is_err());
    let refused = refused.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(refused, 1, "a permanent error repeats");
}

/// A server stops after each request of a delete, and another server repeats the delete.
#[tokio::test]
async fn a_repeated_delete_finishes_after_each_stop() {
    let id = repo_id("o", "gone");
    for limit in 0.. {
        let cache = tempfile::tempdir().unwrap();
        let (truth, _, _registry) = repo_behind_a_link(cache.path()).await;
        let stopped = stops_after(&truth, limit, async |server: Arc<Registry>| {
            server.delete(&repo_id("o", "gone")).await.unwrap();
        });
        if !stopped.await {
            // GET, CAS, then GET, LIST, three DELETE, LIST and CAS of the removal.
            assert_eq!(limit, 9, "the number of requests changed");
            return;
        }
        let entry = truth_manifest(&truth, &id).await;
        let cache = tempfile::tempdir().unwrap();
        let next = Registry::new(truth.clone(), Arc::new(make_config(cache.path(), 0)));
        let deleted = tokio::time::timeout(STEP, next.delete(&id)).await.unwrap();
        assert!(entry.deleted.is_empty() == (limit < 2), "stop {limit}");
        deleted.unwrap_or_else(|e| panic!("stop {limit}: {e}"));
        assert_eq!(objects_left(&truth).await, 1, "stop {limit}");
        let third = next.delete(&id).await;
        assert!(matches!(third, Err(WalError::NotFound)), "{third:?}");
    }
}

/// A server stops after each request of a create that removes old objects. The name has no
/// live repository while an old object exists, and the next create finishes the work.
#[tokio::test]
async fn a_repeated_create_finishes_after_each_stop() {
    let id = repo_id("o", "gone");
    for limit in 0.. {
        let cache = tempfile::tempdir().unwrap();
        let (truth, _, _registry) = repo_behind_a_link(cache.path()).await;
        let old = truth_manifest(&truth, &id).await.storage_id;
        let marked = stops_after(&truth, 2, async |server: Arc<Registry>| {
            _ = server.delete(&repo_id("o", "gone")).await;
        });
        assert!(marked.await, "setup: the delete ended");
        assert_eq!(objects_left(&truth).await, 4, "setup: an object is gone");
        let stopped = stops_after(&truth, limit, async |server: Arc<Registry>| {
            let id = repo_id("o", "gone");
            server.create(&id, ObjectFormat::Sha1).await.unwrap();
        });
        let stopped = stopped.await;
        let entry = truth_manifest(&truth, &id).await;
        let live = entry.deleted.is_empty();
        assert!(!live || objects_left(&truth).await == 1, "stop {limit}");
        if !stopped {
            // Refused PUT, GET, then GET, LIST, three DELETE, LIST and CAS of the removal,
            // then GET and CAS.
            assert_eq!(limit, 11, "the number of requests changed");
            assert!(live && entry.storage_id != old && entry.removed_storage.is_empty());
            return;
        }
        let cache = tempfile::tempdir().unwrap();
        let next = Registry::new(truth.clone(), Arc::new(make_config(cache.path(), 0)));
        let created = tokio::time::timeout(STEP, next.create(&id, ObjectFormat::Sha1)).await;
        let created = created.unwrap().map(drop);
        let expected = matches!(created, Err(walgit_wal::WalError::AlreadyExists)) == live;
        assert!(
            expected && (live || created.is_ok()),
            "stop {limit}: {created:?}"
        );
        assert_eq!(objects_left(&truth).await, 1, "stop {limit}");
        let entry = truth_manifest(&truth, &id).await;
        assert!(entry.deleted.is_empty() && entry.storage_id != old);
    }
}

/// A server of its own on `store`. Its cache lives as long as the first value.
fn server(store: walgit_store::DynStore) -> (tempfile::TempDir, Arc<Registry>) {
    let cache = tempfile::tempdir().unwrap();
    let registry = Registry::new(store, Arc::new(make_config(cache.path(), 0)));
    (cache, registry)
}

/// `o/gone` after a delete that stopped behind its first CAS: all old objects stay.
async fn stopped_behind_the_mark() -> Arc<MemoryStore> {
    let cache = tempfile::tempdir().unwrap();
    let (truth, _, _registry) = repo_behind_a_link(cache.path()).await;
    let marked = stops_after(&truth, 2, async |server: Arc<Registry>| {
        _ = server.delete(&repo_id("o", "gone")).await;
    });
    assert!(marked.await, "setup: the delete ended");
    let entry = truth_manifest(&truth, &repo_id("o", "gone")).await;
    assert!(!entry.deleted.is_empty() && entry.removed_storage.len() == 1);
    assert_eq!(objects_left(&truth).await, 4, "setup: an object is gone");
    truth
}

/// Push one commit to `branch`, and return its ID.
async fn push_one(handle: &walgit_wal::RepoHandle, branch: &str) -> Result<String, WalError> {
    let work = WorkRepo::new();
    let tip = work.commit(branch, branch);
    let pack = ingest_pack_data(handle, work.create_pack()).await;
    let txn = make_txn(vec![(&format!("refs/heads/{branch}"), "", &tip)]);
    let pushed = handle.publish_push(pack, txn, HashMap::new(), None).await?;
    assert!(pushed.per_ref.iter().all(|(_, r)| r.is_ok()));
    Ok(tip)
}

/// Each key below `o/gone` with its content.
async fn content(truth: &Arc<MemoryStore>) -> Vec<(String, Vec<u8>)> {
    use walgit_store::ObjectStoreExt;
    let mut all = Vec::new();
    for key in keys_left(truth).await {
        let (_, bytes) = truth.get_bytes(&key).await.unwrap().unwrap();
        all.push((key, bytes.to_vec()));
    }
    all
}

#[tokio::test]
async fn a_new_repository_keeps_all_objects_in_its_folder() {
    use walgit_store::{ObjectStoreExt, PutMode};
    let truth = MemoryStore::shared();
    let (_cache, registry) = server(truth.clone());
    let id = repo_id("o", "gone");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    push_one(&handle, "main").await.unwrap();
    handle.write_checkpoint().await.unwrap();
    let policy = walgit_proto::keys::POLICY;
    let put = handle
        .store()
        .put_bytes(policy, b"{}".to_vec(), PutMode::Create);
    put.await.unwrap();
    let folder = folder(&id, handle.storage_id());
    let (inside, outside): (Vec<_>, Vec<_>) = keys_left(&truth)
        .await
        .into_iter()
        .partition(|key| key.starts_with(&folder));
    assert_eq!(outside, [format!("{}manifest.pb", id.store_prefix())]);
    assert!(inside.len() > 3, "{inside:?}");
}

/// The delete of one server waits before a DELETE. Another server finishes the removal,
/// creates the name again and gets a push. The late requests must not reach it.
#[tokio::test]
async fn a_late_delete_does_not_touch_the_next_repository() {
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let gate = link.gate_next("delete", "x/2");
    let delete = tokio::spawn(async move { registry.delete(&repo_id("o", "gone")).await });
    tokio::time::timeout(STEP, gate.entered()).await.unwrap();
    let (_other_cache, other) = server(truth.clone());
    let id = repo_id("o", "gone");
    let created = other.create(&id, ObjectFormat::Sha1);
    let handle = tokio::time::timeout(STEP, created).await.unwrap().unwrap();
    push_one(&handle, "main").await.unwrap();
    let before = content(&truth).await;
    assert!(before.len() > 2, "setup: the push wrote no objects");
    gate.release();
    let deleted = tokio::time::timeout(STEP, delete).await.unwrap();
    deleted.unwrap().unwrap();
    assert!(before == content(&truth).await, "the late delete wrote");
}

#[tokio::test]
async fn a_delete_reads_again_after_a_push() {
    let cache = tempfile::tempdir().unwrap();
    let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
    let gate = link.gate_next("put", "manifest.pb");
    let delete = tokio::spawn(async move { registry.delete(&repo_id("o", "gone")).await });
    tokio::time::timeout(STEP, gate.entered()).await.unwrap();
    let (_other_cache, other) = server(truth.clone());
    let handle = other.open(&repo_id("o", "gone")).await.unwrap();
    push_one(&handle, "main").await.unwrap();
    gate.release();
    let deleted = tokio::time::timeout(STEP, delete).await.unwrap();
    deleted.unwrap().unwrap();
    assert_eq!(objects_left(&truth).await, 1);
}

#[tokio::test]
async fn another_server_finds_the_next_repository() {
    let truth = MemoryStore::shared();
    let id = repo_id("o", "gone");
    let ((_a, first), (_b, other)) = (server(truth.clone()), server(truth.clone()));
    let handle = first.create(&id, ObjectFormat::Sha1).await.unwrap();
    push_one(&handle, "old").await.unwrap();
    let old = other.open(&id).await.unwrap();
    drop(old.sync().await.unwrap());
    first.delete(&id).await.unwrap();
    first.create(&id, ObjectFormat::Sha1).await.unwrap();

    let log = old.read_log(1, None).await.map(|entries| entries.len());
    assert!(matches!(log, Err(WalError::Replaced)), "{log:?}");
    let synced = old.sync_refs().await.map(|_| ());
    assert!(matches!(synced, Err(WalError::Replaced)), "{synced:?}");
    let next = other.open(&id).await.unwrap();
    drop(next.sync().await.unwrap());
    assert_ne!(next.storage_id(), old.storage_id());
    assert!(next.local().refs().unwrap().refs.is_empty(), "an old ref");
}

/// `waits`: the push is between its log segment and its CAS when the name changes.
#[tokio::test]
async fn a_push_to_an_old_handle_never_reaches_the_next_repository() {
    for waits in [false, true] {
        let cache = tempfile::tempdir().unwrap();
        let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
        let id = repo_id("o", "gone");
        let old = registry.open(&id).await.unwrap();
        let (_other_cache, other) = server(truth.clone());
        let replace = async || {
            other.delete(&id).await.unwrap();
            other.create(&id, ObjectFormat::Sha1).await.unwrap();
            truth_manifest(&truth, &id).await
        };
        let (pushed, next) = if waits {
            let gate = link.gate_next("put", "manifest.pb");
            let push = tokio::spawn(async move { push_one(&old, "main").await });
            tokio::time::timeout(STEP, gate.entered()).await.unwrap();
            let next = replace().await;
            gate.release();
            let pushed = tokio::time::timeout(STEP, push).await.unwrap();
            (pushed.unwrap(), next)
        } else {
            let next = replace().await;
            (push_one(&old, "main").await, next)
        };
        let expected = match &pushed {
            Err(WalError::CommitUnknown(_)) => waits,
            Err(WalError::Replaced) => !waits,
            _ => false,
        };
        assert!(expected, "waits {waits}: {pushed:?}");
        assert_eq!(truth_manifest(&truth, &id).await, next, "waits {waits}");
    }
}

#[tokio::test]
async fn a_create_ignores_an_open_handle_of_a_deleted_repository() {
    let truth = MemoryStore::shared();
    let id = repo_id("o", "gone");
    let ((_a, first), (_b, other)) = (server(truth.clone()), server(truth.clone()));
    first.create(&id, ObjectFormat::Sha1).await.unwrap();
    let old = other.open(&id).await.unwrap();
    first.delete(&id).await.unwrap();
    let created = other.create(&id, ObjectFormat::Sha1).await.unwrap();
    assert_ne!(created.storage_id(), old.storage_id());
    let entry = truth_manifest(&truth, &id).await;
    assert_eq!(entry.storage_id, created.storage_id());
}

/// A repository of an older version: its objects are directly below the name.
async fn put_legacy(truth: &Arc<MemoryStore>, id: &RepoId) {
    use walgit_store::{ObjectStoreExt, PutMode};
    let manifest = walgit_proto::v1::Manifest {
        format_version: walgit_proto::WAL_FORMAT_VERSION,
        repo: id.to_string(),
        object_format: "sha1".into(),
        revision: 1,
        ..Default::default()
    };
    let bytes = prost::Message::encode_to_vec(&manifest);
    let key = format!("{}manifest.pb", id.store_prefix());
    let put = truth.put_bytes(&key, bytes, PutMode::Create);
    put.await.unwrap();
}

/// Its delete must keep the folders of other storage IDs, and must end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_of_an_older_repository_keeps_the_folders() {
    use walgit_store::{ObjectStoreExt, PutMode};
    let truth = MemoryStore::shared();
    let id = repo_id("o", "gone");
    put_legacy(&truth, &id).await;
    let (_cache, registry) = server(truth.clone());
    let handle = registry.open(&id).await.unwrap();
    push_one(&handle, "main").await.unwrap();
    let entry = truth_manifest(&truth, &id).await;
    assert!(entry.format_version == 1 && entry.storage_id.is_empty());
    let at_name = format!("{}log/", id.store_prefix());
    assert!(
        keys_left(&truth)
            .await
            .iter()
            .any(|k| k.starts_with(&at_name))
    );
    // An import in progress has its uploads in such a folder.
    let upload = format!("{}wal/pack", folder(&id, &"a".repeat(32)));
    let put = truth.put_bytes(&upload, b"x".to_vec(), PutMode::Create);
    put.await.unwrap();

    let deleted = tokio::time::timeout(STEP, registry.delete(&id)).await;
    deleted.expect("the delete does not end").unwrap();
    let manifest = format!("{}manifest.pb", id.store_prefix());
    assert_eq!(keys_left(&truth).await, [manifest, upload]);
    let created = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    assert!(!created.storage_id().is_empty());

    // Without a push, each listing has only keys that the delete keeps.
    let id = repo_id("o", "empty");
    put_legacy(&truth, &id).await;
    let upload = format!("{}wal/pack", folder(&id, &"a".repeat(32)));
    let put = truth.put_bytes(&upload, b"x".to_vec(), PutMode::Create);
    put.await.unwrap();
    let link = walgit_store::fault::FaultStore::new(truth.clone(), "empty", 1);
    let (_cache, registry) = server(link.clone());
    let deleted = tokio::time::timeout(STEP, registry.delete(&id)).await;
    // A delete that lists without an end must not keep the runtime of the test alive.
    link.set(walgit_store::fault::FaultPlan::black_hole());
    deleted.expect("the delete does not end").unwrap();
    let store: walgit_store::DynStore = truth;
    let left = walgit_store::fault::snapshot_keys(&store, &id.store_prefix()).await;
    let manifest = format!("{}manifest.pb", id.store_prefix());
    assert!(left.unwrap().into_keys().eq([manifest, upload]));
}

/// Two servers remove the same old objects. One gets the name, and the other must not
/// remove an object of the winner.
#[tokio::test]
async fn one_of_two_creates_gets_a_deleted_name() {
    let truth = stopped_behind_the_mark().await;
    let id = repo_id("o", "gone");
    let link = walgit_store::fault::FaultStore::new(truth.clone(), "create", 1);
    let ((_a, slow), (_b, fast)) = (server(link.clone()), server(truth.clone()));
    let gate = link.gate_next("delete", "x/2");
    let name = id.clone();
    let late = tokio::spawn(async move { slow.create(&name, ObjectFormat::Sha1).await.map(drop) });
    tokio::time::timeout(STEP, gate.entered()).await.unwrap();
    let winner = fast.create(&id, ObjectFormat::Sha1).await.unwrap();
    push_one(&winner, "main").await.unwrap();
    let before = content(&truth).await;
    gate.release();
    let late = tokio::time::timeout(STEP, late).await.unwrap().unwrap();
    assert!(matches!(late, Err(WalError::AlreadyExists)), "{late:?}");
    assert!(before == content(&truth).await, "the late create wrote");

    // The same without an order.
    let truth = stopped_behind_the_mark().await;
    let ((_a, first), (_b, second)) = (server(truth.clone()), server(truth.clone()));
    let (first, second) = tokio::join!(
        first.create(&id, ObjectFormat::Sha1),
        second.create(&id, ObjectFormat::Sha1),
    );
    let (winner, loser) = match (first, second) {
        (Ok(winner), loser) | (loser, Ok(winner)) => (winner, loser.map(drop)),
        _ => panic!("no create got the name"),
    };
    assert!(matches!(loser, Err(WalError::AlreadyExists)), "{loser:?}");
    let entry = truth_manifest(&truth, &id).await;
    assert_eq!(entry.storage_id, winner.storage_id());
}

#[tokio::test]
async fn the_listing_omits_a_deleted_repository() {
    let truth = stopped_behind_the_mark().await;
    let (_a, first) = server(truth.clone());
    let kept = repo_id("o", "kept");
    first.create(&kept, ObjectFormat::Sha1).await.unwrap();
    assert_eq!(first.list().await.unwrap(), std::slice::from_ref(&kept));
    first.delete(&repo_id("o", "gone")).await.unwrap();
    let (_b, second) = server(truth);
    assert_eq!(second.list().await.unwrap(), [kept]);
}

/// The removal belongs to the server, and the new repository belongs to the request.
#[tokio::test]
async fn a_create_without_its_caller_only_finishes_the_removal() {
    let truth = stopped_behind_the_mark().await;
    let id = repo_id("o", "gone");
    let link = walgit_store::fault::FaultStore::new(truth.clone(), "create", 1);
    let (_cache, registry) = server(link.clone());
    let gate = link.gate_next("delete", "x/2");
    let (creator, name) = (registry.clone(), id.clone());
    let caller =
        tokio::spawn(async move { creator.create(&name, ObjectFormat::Sha1).await.map(drop) });
    tokio::time::timeout(STEP, gate.entered()).await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    gate.release();
    eventually("the removal stopped with its caller", async || {
        truth_manifest(&truth, &id).await.removed_storage.is_empty()
    })
    .await;
    assert_eq!(objects_left(&truth).await, 1);
    // Time for a wrong create in a task.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let entry = truth_manifest(&truth, &id).await;
    assert!(!entry.deleted.is_empty(), "a repository without a caller");
}

#[tokio::test]
async fn a_create_keeps_the_list_when_the_store_refuses_a_delete() {
    let truth = stopped_behind_the_mark().await;
    let id = repo_id("o", "gone");
    let before = truth_manifest(&truth, &id).await;
    let store = Hooked::new(&truth, |before, op, key| {
        if before && op == "delete" && key.ends_with("x/2") {
            let error = walgit_store::StoreError::other(std::io::Error::other("denied"));
            return Box::pin(async { Err(error) });
        }
        Box::pin(async { Ok(()) })
    });
    let (_cache, registry) = server(store);
    let created = tokio::time::timeout(STEP, registry.create(&id, ObjectFormat::Sha1)).await;
    let created = created.unwrap().map(drop);
    assert!(matches!(created, Err(WalError::Store(_))), "{created:?}");
    assert_eq!(truth_manifest(&truth, &id).await, before);
}

#[tokio::test]
async fn a_delete_can_name_the_storage_id() {
    let id = repo_id("o", "gone");
    let other = "b".repeat(32);
    let cache = tempfile::tempdir().unwrap();
    let (truth, _link, registry) = repo_behind_a_link(cache.path()).await;
    let storage_id = truth_manifest(&truth, &id).await.storage_id;
    let before = content(&truth).await;
    for wrong in [other.as_str(), ""] {
        let deleted = registry.delete_if(&id, Some(wrong)).await;
        assert!(
            matches!(deleted, Err(WalError::StorageMismatch)),
            "{wrong}: {deleted:?}"
        );
        assert!(before == content(&truth).await, "{wrong}: a write");
    }
    registry.delete_if(&id, Some(&storage_id)).await.unwrap();
    assert_eq!(objects_left(&truth).await, 1);

    // A deleted entry with an ID in its list.
    let truth = stopped_behind_the_mark().await;
    let listed = truth_manifest(&truth, &id).await.removed_storage.remove(0);
    let (_cache, registry) = server(truth.clone());
    let before = content(&truth).await;
    let deleted = registry.delete_if(&id, Some(&other)).await;
    assert!(matches!(deleted, Err(WalError::NotFound)), "{deleted:?}");
    assert!(before == content(&truth).await, "a write");
    registry.delete_if(&id, Some(&listed)).await.unwrap();
    assert_eq!(objects_left(&truth).await, 1);

    // The empty ID names a repository without a folder.
    let truth = MemoryStore::shared();
    put_legacy(&truth, &id).await;
    let (_cache, registry) = server(truth.clone());
    let deleted = registry.delete_if(&id, Some(&other)).await;
    assert!(matches!(deleted, Err(WalError::StorageMismatch)));
    registry.delete_if(&id, Some("")).await.unwrap();
    assert!(!truth_manifest(&truth, &id).await.deleted.is_empty());
}

/// A delete waits before its CAS while another server replaces the repository.
#[tokio::test]
async fn a_waiting_delete_does_not_delete_the_next_repository() {
    for check in [false, true] {
        let cache = tempfile::tempdir().unwrap();
        let (truth, link, registry) = repo_behind_a_link(cache.path()).await;
        let id = repo_id("o", "gone");
        let target = truth_manifest(&truth, &id).await.storage_id;
        let gate = link.gate_next("put", "manifest.pb");
        let name = id.clone();
        let delete = tokio::spawn(async move {
            let expected = check.then_some(target.as_str());
            registry.delete_if(&name, expected).await
        });
        tokio::time::timeout(STEP, gate.entered()).await.unwrap();
        let (_other_cache, other) = server(truth.clone());
        other.delete(&id).await.unwrap();
        let next = other.create(&id, ObjectFormat::Sha1).await.unwrap();
        push_one(&next, "main").await.unwrap();
        let before = content(&truth).await;
        gate.release();
        let deleted = tokio::time::timeout(STEP, delete).await.unwrap();
        deleted.unwrap().unwrap();
        assert!(before == content(&truth).await, "check {check}: a write");
    }
}

/// The store lands the first write of a create and then reports it as refused. A delete
/// between the two lists the ID of that write, so it must never become live again.
#[tokio::test]
async fn a_create_never_uses_a_deleted_storage_id_again() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let truth = MemoryStore::shared();
    let id = repo_id("o", "gone");
    let landed = Arc::new(tokio::sync::Notify::new());
    let answer = Arc::new(tokio::sync::Notify::new());
    let (first, seen, wait) = (AtomicBool::new(true), landed.clone(), answer.clone());
    let store = Hooked::new(&truth, move |before, op, key| {
        if before || op != "put" || !first.swap(false, Ordering::SeqCst) {
            return Box::pin(async { Ok(()) });
        }
        let (seen, wait, key) = (seen.clone(), wait.clone(), key.to_owned());
        Box::pin(async move {
            seen.notify_one();
            wait.notified().await;
            Err(walgit_store::StoreError::PreconditionFailed { key, current: None })
        })
    });
    let (_cache, registry) = server(store);
    let name = id.clone();
    let create = tokio::spawn(async move { registry.create(&name, ObjectFormat::Sha1).await });
    tokio::time::timeout(STEP, landed.notified()).await.unwrap();
    let lost = truth_manifest(&truth, &id).await.storage_id;
    assert!(!lost.is_empty(), "setup: the write did not land");
    let (_other_cache, other) = server(truth.clone());
    other.delete(&id).await.unwrap();
    answer.notify_one();
    let created = tokio::time::timeout(STEP, create).await.unwrap();
    let created = created.unwrap().unwrap();
    assert_ne!(created.storage_id(), lost);
    let entry = truth_manifest(&truth, &id).await;
    assert_eq!(entry.storage_id, created.storage_id());
}

/// A repository with one pushed pack, and the bytes of this pack.
async fn one_pack(truth: &Arc<MemoryStore>) -> (tempfile::TempDir, Arc<Registry>, String, Vec<u8>) {
    let (cache, registry) = server(truth.clone());
    let id = repo_id("test", "expiry");
    let handle = registry.create(&id, ObjectFormat::Sha1).await.unwrap();
    let work = WorkRepo::new();
    let tip = work.commit("first", "hello");
    let bytes = work.create_pack();
    let pack = ingest_pack_data(&handle, bytes.clone()).await;
    let txn = make_txn(vec![("refs/heads/main", "", &tip)]);
    handle
        .publish_push(pack, txn, HashMap::new(), None)
        .await
        .unwrap();
    (cache, registry, tip, bytes)
}

/// Retire each live pack, with an end time that is already reached.
async fn end_all_packs(handle: &walgit_wal::RepoHandle) -> String {
    let checksum = handle.manifest().packs.first().unwrap().checksum.clone();
    let end = std::time::SystemTime::now() - Duration::from_secs(1);
    let changed = handle
        .change_manifest(|m| {
            let live: Vec<_> = m.packs.drain(..).map(|p| p.checksum).collect();
            m.retired_packs = live
                .into_iter()
                .map(|checksum| walgit_proto::v1::RetiredPack {
                    checksum,
                    retired_seq: 1,
                    delete_after: Some(walgit_proto::time::from_system(end)),
                    ..Default::default()
                })
                .collect();
            true
        })
        .await;
    assert!(changed.unwrap());
    checksum
}

async fn pack_objects_left(handle: &walgit_wal::RepoHandle, checksum: &str) -> usize {
    let mut left = 0;
    for key in walgit_proto::keys::pack_object_keys(checksum) {
        left += usize::from(handle.store().head(&key).await.unwrap().is_some());
    }
    left
}

#[tokio::test]
async fn a_push_never_uses_the_checksum_of_a_deleted_pack() {
    let truth = MemoryStore::shared();
    let (_cache, registry, tip, bytes) = one_pack(&truth).await;
    let id = repo_id("test", "expiry");
    let handle = registry.open(&id).await.unwrap();
    let old = end_all_packs(&handle).await;
    assert!(!handle.serves_pack_fresh(&old).await.unwrap());
    assert!(pack_objects_left(&handle, &old).await >= 2);

    let report = handle.expire_packs().await.unwrap();
    assert_eq!((report.purged, report.remaining), (1, 0));
    assert_eq!(pack_objects_left(&handle, &old).await, 0);

    let pack = ingest_pack_data(&handle, bytes).await;
    assert_eq!(pack.as_ref().unwrap().checksum.to_string(), old);
    let txn = make_txn(vec![("refs/heads/two", "", &tip)]);
    handle
        .publish_push(pack, txn, HashMap::new(), None)
        .await
        .unwrap();

    let manifest = handle.manifest();
    assert_eq!(manifest.packs.len(), 1);
    assert_ne!(manifest.packs[0].checksum, old);
    assert!(manifest.is_deleted_pack(&old), "the tombstone stays");
    assert_eq!(pack_objects_left(&handle, &old).await, 0);

    // The new pack is complete for a host that has only the store.
    let (_cache, cold) = server(truth.clone());
    let cold = cold.open(&id).await.unwrap();
    drop(cold.sync_full().await.unwrap());
    let tip = gix_hash::ObjectId::from_hex(tip.as_bytes()).unwrap();
    assert!(cold.local().has_object(&tip));
}

#[tokio::test]
async fn the_expiry_keeps_a_live_pack_and_continues_after_a_stop() {
    let truth = MemoryStore::shared();
    let (_cache, registry, _, _) = one_pack(&truth).await;
    let id = repo_id("test", "expiry");
    let handle = registry.open(&id).await.unwrap();
    let live = handle.manifest().packs.clone();
    let checksum = end_all_packs(&handle).await;

    // A publish made the pack live before the tombstone.
    handle
        .change_manifest(|m| {
            m.packs.clone_from(&live);
            true
        })
        .await
        .unwrap();
    let report = handle.expire_packs().await.unwrap();
    assert_eq!((report.purged, report.remaining), (0, 0));
    assert!(handle.manifest().retired_packs.is_empty());
    assert!(pack_objects_left(&handle, &checksum).await >= 2);

    // A stop after the tombstone: another host deletes the bytes.
    end_all_packs(&handle).await;
    handle
        .change_manifest(|m| {
            m.retired_packs[0].deleted = true;
            true
        })
        .await
        .unwrap();
    let (_cache, second) = server(truth.clone());
    let second = second.open(&id).await.unwrap();
    assert_eq!(second.expire_packs().await.unwrap().purged, 1);
    assert_eq!(pack_objects_left(&second, &checksum).await, 0);
    assert!(second.manifest().retired_packs[0].purged);

    // An upload that comes after the delete goes with the next pass.
    let key = walgit_proto::keys::pack_key(&checksum);
    let late = walgit_store::PutBody::Bytes(b"late".to_vec().into());
    let mode = walgit_store::PutMode::Create;
    second.store().put(&key, late, mode.into()).await.unwrap();
    let revision = second.manifest().revision;
    second.expire_packs().await.unwrap();
    assert_eq!(pack_objects_left(&second, &checksum).await, 0);
    assert_eq!(second.manifest().revision, revision, "nothing to write");
}

#[tokio::test]
async fn an_idle_host_removes_an_ended_pack_without_a_wait_for_a_reader() {
    let truth = MemoryStore::shared();
    let (_cache, registry, _, _) = one_pack(&truth).await;
    let id = repo_id("test", "expiry");
    let handle = registry.open(&id).await.unwrap();
    let (_idle_cache, idle) = server(truth.clone());
    let reader = idle.open(&id).await.unwrap();
    let guard = reader.sync_full().await.unwrap();
    let checksum = end_all_packs(&handle).await;
    let file = reader
        .local()
        .path()
        .join(format!("objects/pack/pack-{checksum}.pack"));
    assert!(file.exists());

    let limit = Duration::from_secs(20);
    let pass = tokio::time::timeout(limit, idle.remove_ended_packs()).await;
    assert_eq!(pass.unwrap().unwrap(), 1, "the reader keeps the files");
    assert!(file.exists());
    drop(guard);
    eventually("the removal of the pack", async || {
        idle.remove_ended_packs().await.unwrap() == 0
    })
    .await;
    assert!(!file.exists());
}
