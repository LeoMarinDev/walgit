// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use walgit_git::{
    AbsentMode, AbsentSet, GitError, IngestOptions, LocalRepo, ObjectFormat, RepoId, gix_hash,
};

mod cm {
    pub use super::common::*;
}

async fn setup() -> (tempfile::TempDir, LocalRepo, String, String) {
    let root = tempfile::TempDir::new().unwrap();
    let id = RepoId::new("acme", "conn").unwrap();
    let repo = LocalRepo::init(root.path(), &id, ObjectFormat::Sha1).unwrap();
    let src = cm::SourceRepo::new();
    let a = src.head();
    let b = src.commit_file("file2.txt", "world\n", "second");
    let pack = src.pack(&["HEAD"], &[], false);
    repo.ingest_pack(
        cm::cursor(pack),
        IngestOptions {
            fsck: true,
            max_bytes: None,
            thin: false,
        },
    )
    .await
    .unwrap()
    .unwrap();
    (root, repo, a, b)
}

#[tokio::test]
async fn connectivity_pass() {
    let (_r, repo, _a, b) = setup().await;
    let b_oid = gix_hash::ObjectId::from_hex(b.as_bytes()).unwrap();
    repo.check_connectivity(&[b_oid], false).unwrap();
}

#[tokio::test]
async fn connectivity_missing_tip() {
    let (_r, repo, _a, _b) = setup().await;
    // A random oid that does not exist.
    let fake = gix_hash::ObjectId::from_hex(b"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef").unwrap();
    let err = repo.check_connectivity(&[fake], false).unwrap_err();
    assert!(matches!(err, GitError::MissingObject { .. }));
}

#[tokio::test]
async fn connectivity_stop_at_existing_refs() {
    let (_r, repo, a, b) = setup().await;
    // Set a ref to A.
    let zero = "0".repeat(40);
    let txn = walgit_proto::v1::RefTransaction {
        updates: vec![walgit_proto::v1::RefUpdate {
            name: "refs/heads/base".into(),
            old_oid: zero,
            new_oid: a.clone(),
            new_symbolic_target: String::new(),
            new_peeled: String::new(),
        }],
        push_options: vec![],
        atomic: true,
    };
    repo.apply_ref_txn(&txn, true).unwrap();
    let b_oid = gix_hash::ObjectId::from_hex(b.as_bytes()).unwrap();
    // B reachable minus A's reachable: only the new commit/tree/blob; all present.
    repo.check_connectivity(&[b_oid], true).unwrap();
}

#[tokio::test]
async fn connectivity_empty_tips_ok() {
    let (_r, repo, _a, _b) = setup().await;
    repo.check_connectivity(&[], false).unwrap();
}

#[tokio::test]
async fn connectivity_annotated_tag_tip_after_commits_exist() {
    // Push 1: commits. Push 2: an annotated tag whose pack contains only the
    // tag object (the commit already exists and is an existing ref tip).
    let root = tempfile::TempDir::new().unwrap();
    let id = RepoId::new("acme", "tagtip").unwrap();
    let repo = LocalRepo::init(root.path(), &id, ObjectFormat::Sha1).unwrap();
    let src = cm::SourceRepo::new();
    let head = src.head();
    let pack = src.pack(&["HEAD"], &[], false);
    repo.ingest_pack(
        cm::cursor(pack),
        IngestOptions {
            fsck: true,
            max_bytes: None,
            thin: false,
        },
    )
    .await
    .unwrap()
    .unwrap();
    repo.apply_ref_txn(
        &walgit_proto::v1::RefTransaction {
            updates: vec![walgit_proto::v1::RefUpdate {
                name: "refs/heads/main".into(),
                old_oid: "0".repeat(40),
                new_oid: head.clone(),
                new_symbolic_target: String::new(),
                new_peeled: String::new(),
            }],
            push_options: vec![],
            atomic: true,
        },
        false,
    )
    .unwrap();

    let tag = src.annotated_tag("v1", &head);
    let pack = src.pack(&["refs/tags/v1"], &["HEAD"], false);
    repo.ingest_pack(
        cm::cursor(pack),
        IngestOptions {
            fsck: true,
            max_bytes: None,
            thin: false,
        },
    )
    .await
    .unwrap()
    .unwrap();
    let tag_oid = gix_hash::ObjectId::from_hex(tag.as_bytes()).unwrap();
    repo.check_connectivity(&[tag_oid], true).unwrap();
    repo.check_connectivity(&[tag_oid], false).unwrap();

    // A tag object pointing at a missing commit must be rejected.
    let dangling = src.commit_file("later.txt", "x\n", "later");
    let tag2 = src.annotated_tag("v2", &dangling);
    let pack = src.pack(&["refs/tags/v2"], &[&dangling], false); // only the tag object
    repo.ingest_pack(
        cm::cursor(pack),
        IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        },
    )
    .await
    .unwrap();
    let tag2_oid = gix_hash::ObjectId::from_hex(tag2.as_bytes()).unwrap();
    assert!(matches!(
        repo.check_connectivity(&[tag2_oid], true),
        Err(GitError::MissingObject { .. })
    ));
}

/// A pushed tree containing a submodule (gitlink) must pass: the gitlink's
/// commit lives in another repository and is never expected here
/// (regression: git/git's sha1collisiondetection made every push fail with
/// "delegate cancelled").
#[tokio::test]
async fn connectivity_tolerates_gitlinks() {
    let root = tempfile::TempDir::new().unwrap();
    let id = RepoId::new("acme", "sub").unwrap();
    let repo = LocalRepo::init(root.path(), &id, ObjectFormat::Sha1).unwrap();
    let src = cm::SourceRepo::new();
    // Add a gitlink entry pointing at a commit that exists nowhere.
    cm::run_git(
        &src.dir,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            "160000,deadbeefdeadbeefdeadbeefdeadbeefdeadbeef,vendor/sub",
        ],
    );
    cm::run_git(
        &src.dir,
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=T",
            "commit",
            "-q",
            "-m",
            "add submodule",
        ],
    );
    let tip = src.head();
    let pack = src.pack(&["HEAD"], &[], false);
    repo.ingest_pack(
        cm::cursor(pack),
        IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        },
    )
    .await
    .unwrap()
    .unwrap();
    let tip_oid = gix_hash::ObjectId::from_hex(tip.as_bytes()).unwrap();
    repo.check_connectivity(&[tip_oid], false).unwrap();
}

fn permit(ids: Vec<gix_hash::ObjectId>) -> AbsentMode {
    AbsentMode::Permit(Arc::new(AbsentSet::from_unsorted(ids)))
}

/// Only a named blob may be absent. A commit, a tree or a tip fails the walk, also
/// when the set has its ID.
#[tokio::test]
async fn permit_never_hides_commits_trees_or_tips() {
    let h = cm::History::new("sha1");
    let tip = [cm::oid(&h.c3)];
    let old_blobs = h.old_blobs();

    let (_root, control) = h.store(&[]).await;
    let met = control
        .check_connectivity_with(&tip, false, permit(old_blobs.clone()))
        .unwrap();
    assert_eq!(met, AbsentSet::from_unsorted(old_blobs.clone()));

    let err = control
        .check_connectivity_with(&[cm::oid(&h.a1)], false, permit(old_blobs.clone()))
        .unwrap_err();
    assert!(err.to_string().contains(&h.a1), "blob tip: {err}");

    let dir_tree = h.src.rev(&format!("{}:dir", h.c3));
    let root_tree = h.src.rev(&format!("{}^{{tree}}", h.c2));
    for (case, id) in [
        ("subtree", &dir_tree),
        ("root tree", &root_tree),
        ("commit", &h.c2),
    ] {
        let (_root, repo) = h.store(&[id]).await;
        let mut named = old_blobs.clone();
        named.push(cm::oid(id));
        for set in [old_blobs.clone(), named] {
            let size = set.len();
            let err = repo
                .check_connectivity_with(&tip, false, permit(set))
                .unwrap_err();
            assert!(err.to_string().contains(id), "{case}, set of {size}: {err}");
        }
    }

    let (_root, repo) = h.store(&[&h.b3]).await;
    let err = repo
        .check_connectivity_with(&tip, false, permit(old_blobs))
        .unwrap_err();
    assert!(err.to_string().contains(&h.b3), "unnamed blob: {err}");
}

#[tokio::test]
async fn collect_returns_exactly_the_absent_blobs() {
    let h = cm::History::new("sha1");
    let tip = [cm::oid(&h.c3)];
    let expected = AbsentSet::from_unsorted(h.old_blobs());

    let (_root, repo) = h.store(&[]).await;
    let collected = repo
        .check_connectivity_with_async(tip.to_vec(), false, AbsentMode::Collect, None)
        .await
        .unwrap();
    assert_eq!(collected, expected);
    repo.check_connectivity_with(&tip, false, AbsentMode::Permit(Arc::new(collected)))
        .unwrap();
    for strict in [
        repo.check_connectivity_with(&tip, false, AbsentMode::Strict)
            .map(|_| ()),
        repo.check_connectivity(&tip, false),
    ] {
        assert!(matches!(strict, Err(GitError::MissingObject { .. })));
    }

    let dir_tree = h.src.rev(&format!("{}:dir", h.c3));
    let (_root, repo) = h.store(&[&dir_tree]).await;
    let err = repo
        .check_connectivity_with(&tip, false, AbsentMode::Collect)
        .unwrap_err();
    assert!(err.to_string().contains(&dir_tree), "{err}");
}

/// A crafted tree can name one absent ID as a blob and as a subtree. The accepted
/// blob must not make the subtree count as checked.
#[tokio::test]
async fn absent_blob_does_not_vouch_for_a_tree() {
    let src = cm::SourceRepo::new();
    let absent = "1234567812345678123456781234567812345678";
    let entries = format!("100644 blob {absent}\ta\n040000 tree {absent}\tb\n");
    let tree = src.git_with_input(&["mktree", "--missing"], &entries);
    let tree = String::from_utf8(tree).unwrap().trim().to_string();
    let commit = cm::run_git(&src.dir, &["commit-tree", "-m", "crafted", &tree]);
    let commit = commit.trim().to_string();
    let pack = src.pack_ids(&[commit.clone(), tree]);
    let (_root, repo) = cm::store_of(ObjectFormat::Sha1, pack).await;

    for mode in [permit(vec![cm::oid(absent)]), AbsentMode::Collect] {
        let label = format!("{mode:?}");
        let result = repo.check_connectivity_with(&[cm::oid(&commit)], false, mode);
        assert!(
            matches!(&result, Err(GitError::MissingObject { oid }) if oid == absent),
            "{label}: {result:?}"
        );
    }
}

#[tokio::test]
async fn the_walk_ends_at_its_time_limit() {
    let src = cm::SourceRepo::new();
    let head = src.head();
    let blob = src.rev("HEAD:file1.txt");
    let empty = src.wide_tree(0, "");
    let blobs = src.wide_tree(300_000, &format!("100644 blob {blob}"));
    let blobs = cm::run_git(&src.dir, &["commit-tree", "-m", "wide", &blobs]);
    let trees = src.wide_tree(300_000, &format!("040000 tree {empty}"));

    // No limit can be shorter than the lookup of one tip.
    let short = Duration::from_millis(10);
    for (case, tip, limit) in [
        ("one tip", blob.as_str(), Duration::ZERO),
        ("commits", &src.many_commits(&head), short),
        ("blobs of a commit", blobs.trim(), short),
        ("subtrees of a tree", &trees, short),
    ] {
        let mut ids = vec![tip.to_owned()];
        if case != "one tip" {
            ids = src.reachable(tip);
        }
        let (_root, repo) = cm::store_of(ObjectFormat::Sha1, src.pack_ids(&ids)).await;
        let deadline = Some(Instant::now() + limit);
        let tips = vec![cm::oid(tip)];
        let walk = repo.check_connectivity_with_async(tips, false, AbsentMode::Collect, deadline);
        let result = walk.await;
        assert!(
            matches!(result, Err(GitError::TimeLimit)),
            "{case}: {result:?}"
        );
    }
}

/// The refs hide the tip, so no commit remains that could see the limit after them.
#[tokio::test]
async fn the_walk_through_many_refs_ends_at_its_time_limit() {
    let src = cm::SourceRepo::new();
    let tip = src.many_commits(&src.head());
    let ids = src.reachable(&tip);
    let (_root, repo) = cm::store_of(ObjectFormat::Sha1, src.pack_ids(&ids)).await;
    let commits = cm::run_git(&src.dir, &["rev-list", &tip]);
    let updates = commits.lines().enumerate();
    let updates = updates.map(|(n, id)| walgit_proto::v1::RefUpdate {
        name: format!("refs/heads/n{n:06}"),
        new_oid: id.to_owned(),
        ..Default::default()
    });
    let txn = walgit_proto::v1::RefTransaction {
        updates: updates.collect(),
        ..Default::default()
    };
    repo.apply_ref_txn(&txn, false).unwrap();
    let check = |deadline| {
        let tips = vec![cm::oid(&tip)];
        repo.check_connectivity_with_async(tips, true, AbsentMode::Collect, deadline)
    };
    assert!(check(None).await.unwrap().is_empty());
    let deadline = Instant::now() + Duration::from_millis(10);
    let result = check(Some(deadline)).await;
    assert!(matches!(result, Err(GitError::TimeLimit)), "{result:?}");
}
