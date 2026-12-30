// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! The filter of a pushed pack, with packs and repositories of the real `git`.

mod common;

use std::fmt::Write as _;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::{SourceRepo, cursor, fresh_bare, oid, run_git, store_of};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::time::{Instant, timeout};
use walgit_git::content_rule::PathList;
use walgit_git::live_packs::LivePack;
use walgit_git::push_filter::{
    FilteredPack, PushScratch, PushSelection, ReceivedPack, in_live_packs,
};
use walgit_git::remote_access::clear_leftovers;
use walgit_git::{
    AbsentMode, AbsentSet, GitError, IngestOptions, LocalRepo, ObjectFormat, ObjectId, RepoId,
    Service,
};
use walgit_proto::v1::{RefTransaction, RefUpdate};

const OPTIONS: IngestOptions = IngestOptions {
    fsck: true,
    max_bytes: None,
    thin: true,
};

fn no_png() -> PathList {
    PathList::parse(&["**".to_owned(), "!*.png".to_owned()]).unwrap()
}

fn sorted(ids: &[&String]) -> Vec<ObjectId> {
    let mut ids: Vec<ObjectId> = ids.iter().map(|id| oid(id)).collect();
    ids.sort_unstable();
    ids
}

fn text(out: Vec<u8>) -> String {
    String::from_utf8(out).unwrap().trim().to_owned()
}

fn blob(src: &SourceRepo, content: &str) -> String {
    text(src.git_with_input(&["hash-object", "-w", "--stdin"], content))
}

/// Each entry is `<mode> <name>` and an ID.
fn tree(src: &SourceRepo, entries: &[(&str, &String)]) -> String {
    let mut input = String::new();
    for (entry, id) in entries {
        let (mode, name) = entry.split_once(' ').unwrap();
        let kind = match mode {
            "040000" => "tree",
            "160000" => "commit",
            _ => "blob",
        };
        writeln!(input, "{mode} {kind} {id}\t{name}").unwrap();
    }
    text(src.git_with_input(&["mktree"], &input))
}

fn commit(src: &SourceRepo, tree: &str, parents: &[&String]) -> String {
    let mut args = vec!["commit-tree", tree, "-m", "text"];
    for parent in parents {
        args.extend(["-p", parent.as_str()]);
    }
    text(src.git_with_input(&args, ""))
}

fn set_ref(repo: &LocalRepo, name: &str, id: &str) {
    let update = RefUpdate {
        name: name.to_owned(),
        new_oid: id.to_owned(),
        ..RefUpdate::default()
    };
    let txn = RefTransaction {
        updates: vec![update],
        ..RefTransaction::default()
    };
    repo.apply_ref_txn(&txn, false).unwrap();
}

/// The serving copy of a repository, and the cache directory that has it.
struct Store {
    cache: TempDir,
    repo: LocalRepo,
}

impl Store {
    /// With one pack, and with `refs/heads/<n>` on each of `heads`.
    async fn new(src: &SourceRepo, pack: Vec<u8>, heads: &[&String]) -> Self {
        let format = match src.rev(heads[0]).len() {
            40 => ObjectFormat::Sha1,
            _ => ObjectFormat::Sha256,
        };
        let (cache, repo) = store_of(format, pack).await;
        for (n, head) in heads.iter().enumerate() {
            set_ref(&repo, &format!("refs/heads/{n}"), head);
        }
        Self { cache, repo }
    }

    /// With each object of `heads`.
    async fn full(src: &SourceRepo, heads: &[&String]) -> Self {
        let names: Vec<&str> = heads.iter().map(|id| id.as_str()).collect();
        Self::new(src, src.pack(&names, &[], false), heads).await
    }

    fn parent(&self) -> PathBuf {
        self.cache.path().join(".push")
    }

    /// Each pack that the serving copy has now.
    fn packs(&self) -> Vec<LivePack> {
        let names = pack_files(&self.repo).into_iter();
        let ids = names.filter_map(|name| {
            let id = name.strip_prefix("pack-")?.strip_suffix(".idx")?;
            Some(oid(id))
        });
        ids.map(|id| live_pack(&self.repo, id)).collect()
    }

    async fn scratch(&self) -> Arc<PushScratch> {
        PushScratch::create(&self.parent(), Path::new("git"), &self.repo, self.packs())
            .await
            .unwrap()
    }
}

fn live_pack(repo: &LocalRepo, checksum: ObjectId) -> LivePack {
    let pack = repo.pack_path(&checksum);
    LivePack {
        checksum,
        idx: pack.with_extension("idx"),
        pack,
    }
}

/// The IDs of the pack that has this path.
fn objects(pack: &Path) -> Vec<ObjectId> {
    let index = pack.with_extension("idx");
    let out = run_git(
        Path::new("/"),
        &["verify-pack", "-v", index.to_str().unwrap()],
    );
    let mut ids: Vec<ObjectId> = out
        .lines()
        .filter(|line| {
            ["commit", "tree", "blob", "tag"]
                .contains(&line.split_whitespace().nth(1).unwrap_or(""))
        })
        .map(|line| oid(line.split(' ').next().unwrap()))
        .collect();
    ids.sort_unstable();
    ids
}

/// The names of the attempts below `parent`.
fn attempts(parent: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(parent)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap() != ".lock")
        .collect()
}

/// The only pack that `git_dir` of the only attempt has.
fn pack_of(store: &Store, git_dir: &str) -> PathBuf {
    let attempt = attempts(&store.parent()).pop().unwrap();
    let mut packs: Vec<PathBuf> = std::fs::read_dir(attempt.join(git_dir).join("objects/pack"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "pack"))
        .collect();
    assert_eq!(packs.len(), 1);
    packs.pop().unwrap()
}

async fn selection_is_exact(format: &str) {
    let src = SourceRepo::empty(format);
    let new = |content: &str| blob(&src, content);
    let (a1, a2, old_png) = (new("a one"), new("a two"), new("old png"));
    let (same_txt, same_png) = (new("same text"), new("same png"));
    let same = tree(
        &src,
        &[("100644 x.png", &same_png), ("100644 x.txt", &same_txt)],
    );
    let (file, mode) = (new("a file, then a directory"), new("not executable"));
    let base_entries = [
        ("100644 a.txt", &a1),
        ("100644 mode.txt", &mode),
        ("100644 old.png", &old_png),
        ("040000 same", &same),
        ("100644 swap", &file),
    ];
    let base = commit(&src, &tree(&src, &base_entries), &[]);
    let (o_png, o_txt) = (new("other png"), new("other text"));
    let mut entries = base_entries.to_vec();
    entries.extend([("100644 o.png", &o_png), ("100644 o.txt", &o_txt)]);
    let other = commit(&src, &tree(&src, &entries), &[&base]);

    // Each kind of entry. `copy.txt` gives an allowed path to a content that had none.
    let (both, run, link) = (new("both"), new("#!/bin/sh"), new("a.txt"));
    // The allowed path of `both` comes last, and the one of `dup` comes first.
    let dup = new("dup");
    let (new_png, inner) = (new("new png"), new("inner"));
    let img = tree(
        &src,
        &[("100644 moved.png", &old_png), ("100644 new.png", &new_png)],
    );
    let swap = tree(&src, &[("100644 in.txt", &inner)]);
    let mut entries = vec![
        ("100644 a.txt", &a2),
        ("100644 both.png", &both),
        ("100644 both.txt", &both),
        ("100644 copy.txt", &same_png),
        ("100644 dup.md", &dup),
        ("100644 dup.png", &dup),
        ("040000 img", &img),
        ("120000 link", &link),
        ("100755 mode.txt", &mode),
        ("100644 old.png", &old_png),
        ("100755 run.sh", &run),
        ("040000 same", &same),
        ("160000 sub", &base),
        ("040000 swap", &swap),
    ];
    let side_tree = tree(&src, &entries);
    let side = commit(&src, &side_tree, &[&base]);
    let merged = new("only in the merge");
    entries.extend([
        ("100644 merged.txt", &merged),
        ("100644 o.png", &o_png),
        ("100644 o.txt", &o_txt),
    ]);
    let merge_tree = tree(&src, &entries);
    let merge = commit(&src, &merge_tree, &[&side, &other]);

    let (root_txt, root_png) = (new("root text"), new("root png"));
    let root_tree = tree(
        &src,
        &[
            ("100644 root.png", &root_png),
            ("100644 root.txt", &root_txt),
            ("040000 same", &same),
        ],
    );
    let root = commit(&src, &root_tree, &[]);
    let (tip_txt, tip_png) = (new("tip text"), new("tip png"));
    let tip_dir = tree(&src, &[("100644 tip.png", &tip_png)]);
    let tip = tree(
        &src,
        &[("040000 dir", &tip_dir), ("100644 tip.txt", &tip_txt)],
    );
    let inner_tag = src.annotated_tag("inner", &merge);
    let outer_tag = src.annotated_tag("outer", &inner_tag);

    let store = Store::full(&src, &[&base, &other]).await;
    // A ref without a commit hides nothing.
    set_ref(&store.repo, "refs/trees/same", &same);
    let required = [
        &a2, &both, &dup, &same_png, &link, &run, &inner, &merged, &root_txt, &same_txt, &tip_txt,
    ];
    let excluded = [&old_png, &new_png, &root_png, &tip_png];
    let kept = [
        &outer_tag,
        &inner_tag,
        &merge,
        &side,
        &root,
        &merge_tree,
        &side_tree,
        &root_tree,
        &img,
        &swap,
        &tip,
        &tip_dir,
        &a2,
        &both,
        &dup,
        &link,
        &run,
        &inner,
        &merged,
        &root_txt,
        &tip_txt,
        // The store has it, but a client can send it again.
        &same_png,
    ];
    // No tip reaches the last two.
    let (stray, stray_tree) = (new("stray"), tree(&src, &[("100644 stray.txt", &a2)]));
    let mut sent = kept.to_vec();
    sent.extend([&new_png, &root_png, &tip_png, &stray, &stray_tree]);
    let ids: Vec<String> = sent.iter().map(|id| (*id).clone()).collect();

    let scratch = store.scratch().await;
    let received = receive(&scratch, src.pack_ids(&ids)).await;
    assert_eq!(received.sent(), sorted(&sent));
    let tips = [&outer_tag, &root, &tip].map(|id| oid(id)).to_vec();
    let selection = scratch
        .select(&received, tips, no_png(), None)
        .await
        .unwrap();
    assert_eq!(selection.required.as_slice(), sorted(&required));
    assert_eq!(selection.excluded.as_slice(), sorted(&excluded));
    assert_eq!(selection.keep, sorted(&kept));
}

#[tokio::test]
async fn selection_has_the_new_entries_of_each_tip() {
    selection_is_exact("sha1").await;
}

#[tokio::test]
async fn selection_has_the_new_entries_of_each_tip_with_sha256() {
    selection_is_exact("sha256").await;
}

/// A repository with one commit, which has `a.txt`.
async fn small_store() -> (SourceRepo, String, Store) {
    let src = SourceRepo::empty("sha1");
    let a = blob(&src, "a one\n");
    let base = commit(&src, &tree(&src, &[("100644 a.txt", &a)]), &[]);
    let store = Store::full(&src, &[&base]).await;
    (src, base, store)
}

async fn receive(scratch: &Arc<PushScratch>, pack: Vec<u8>) -> ReceivedPack {
    scratch.receive(cursor(pack), OPTIONS).await.unwrap()
}

#[tokio::test]
async fn a_pattern_with_a_directory_matches_the_full_path() {
    let (src, base, store) = small_store().await;
    let new = |content: &str| blob(&src, content);
    let (in_root, in_img) = (new("in the root"), new("in img"));
    let (in_old, in_img_old) = (new("in old"), new("in img/old"));
    // Each file has the same name.
    let dir = |id: &String| tree(&src, &[("100644 x.txt", id)]);
    let (old, img_old) = (dir(&in_old), dir(&in_img_old));
    let img = tree(&src, &[("040000 old", &img_old), ("100644 x.txt", &in_img)]);
    let entries = [
        ("040000 img", &img),
        ("040000 old", &old),
        ("100644 x.txt", &in_root),
    ];
    let root = tree(&src, &entries);
    let tip = commit(&src, &root, &[&base]);
    let paths = PathList::parse(&["**".to_owned(), "!img/old/**".to_owned()]).unwrap();

    let scratch = store.scratch().await;
    let received = receive(&scratch, src.pack(&[&tip], &[&base], false)).await;
    let selection = scratch
        .select(&received, vec![oid(&tip)], paths, None)
        .await
        .unwrap();
    let required = [&in_root, &in_img, &in_old];
    assert_eq!(selection.required.as_slice(), sorted(&required));
    assert_eq!(selection.excluded.as_slice(), sorted(&[&in_img_old]));
    let mut kept = vec![&tip, &root, &img, &old, &img_old];
    kept.extend(required);
    assert_eq!(selection.keep, sorted(&kept));
}

/// The store can be without such a content, and the client does not send it.
#[tokio::test]
async fn a_merge_can_take_an_entry_of_each_parent() {
    let src = SourceRepo::empty("sha1");
    let version = |name: &str, parents: &[&String]| {
        let a = blob(&src, &format!("a of {name}"));
        let b = blob(&src, &format!("b of {name}"));
        let root = tree(&src, &[("100644 a.txt", &a), ("100644 b.txt", &b)]);
        (commit(&src, &root, parents), root, a, b)
    };
    let (base, ..) = version("base", &[]);
    let (other, _, other_a, _) = version("other", &[&base]);
    let (side, side_tree, side_a, side_b) = version("side", &[&base]);
    let entries = [("100644 a.txt", &other_a), ("100644 b.txt", &side_b)];
    let merge_tree = tree(&src, &entries);
    // The store has only the second parent.
    let merge = commit(&src, &merge_tree, &[&side, &other]);

    let store = Store::full(&src, &[&other]).await;
    let scratch = store.scratch().await;
    let received = receive(&scratch, src.pack(&[&merge], &[&other], false)).await;
    let selection = scratch
        .select(&received, vec![oid(&merge)], no_png(), None)
        .await
        .unwrap();
    let required = sorted(&[&side_a, &side_b]);
    assert_eq!(selection.required.as_slice(), required);
    assert!(selection.excluded.is_empty());
    let kept = [&merge, &merge_tree, &side, &side_tree, &side_a, &side_b];
    assert_eq!(selection.keep, sorted(&kept));
}

#[tokio::test]
async fn a_list_cannot_judge_a_blob_without_a_path() {
    let (src, _, store) = small_store().await;
    let tip = blob(&src, "a tag can name it");
    let scratch = store.scratch().await;
    let received = receive(&scratch, src.pack_ids(std::slice::from_ref(&tip))).await;
    for (paths, keep) in [(no_png(), vec![]), (PathList::default(), vec![&tip])] {
        let selection = scratch
            .select(&received, vec![oid(&tip)], paths, None)
            .await
            .unwrap();
        assert_eq!(selection.keep, sorted(&keep));
        assert_eq!(selection.required.as_slice(), sorted(&[&tip]));
        assert!(selection.excluded.is_empty());
    }
}

/// `git` has the same limit, and a path of a deep tree needs memory for each level.
#[tokio::test]
async fn a_tree_can_have_2048_levels_below_its_root() {
    let (src, base, store) = small_store().await;
    let file = blob(&src, "deep");
    for (levels, permitted) in [(2048, true), (2049, false)] {
        let path = format!("{}f", "d/".repeat(levels));
        run_git(&src.dir, &["read-tree", "--empty"]);
        let entry = format!("100644,{file},{path}");
        run_git(&src.dir, &["update-index", "--add", "--cacheinfo", &entry]);
        let root = text(src.git_with_input(&["write-tree"], ""));
        let tip = commit(&src, &root, &[&base]);
        let all = run_git(
            &src.dir,
            &[
                "cat-file",
                "--batch-all-objects",
                "--batch-check=%(objectname)",
            ],
        );
        let all: Vec<String> = all.lines().map(str::to_owned).collect();
        let scratch = store.scratch().await;
        let received = receive(&scratch, src.pack_ids(&all)).await;
        let selection = scratch
            .select(&received, vec![oid(&tip)], no_png(), None)
            .await;
        match selection {
            Ok(selection) => {
                assert!(permitted);
                assert_eq!(selection.required.as_slice(), sorted(&[&file]));
            }
            Err(e) => assert!(!permitted && e.to_string().contains("more than 2048 levels")),
        }
    }
}

async fn filtered(
    scratch: &Arc<PushScratch>,
    pack: Vec<u8>,
    tip: &str,
) -> (ReceivedPack, PushSelection, FilteredPack) {
    let received = receive(scratch, pack).await;
    let selection = scratch
        .select(&received, vec![oid(tip)], no_png(), None)
        .await
        .unwrap();
    let result = scratch
        .filter(&received, selection.keep.clone(), None)
        .await
        .unwrap();
    (received, selection, result)
}

/// Large enough for a delta.
fn long_text() -> String {
    let mut text = String::new();
    for n in 0..400 {
        writeln!(text, "line {n} {}", n * 7919).unwrap();
    }
    text
}

#[tokio::test]
async fn the_base_of_a_thin_pack_is_not_a_content_of_the_push() {
    let src = SourceRepo::empty("sha1");
    let (a1, a2) = (
        blob(&src, &long_text()),
        blob(&src, &format!("{}more\n", long_text())),
    );
    let base = commit(&src, &tree(&src, &[("100644 a.txt", &a1)]), &[]);
    let png = blob(&src, "new png");
    // In the first case each sent object is kept.
    for entries in [
        vec![("100644 a.txt", &a2)],
        vec![("100644 a.txt", &a2), ("100644 n.png", &png)],
    ] {
        let store = Store::full(&src, &[&base]).await;
        let root = tree(&src, &entries);
        let tip = commit(&src, &root, &[&base]);
        let scratch = store.scratch().await;
        let pack = src.pack(&[&tip], &[&base], true);
        let (received, selection, result) = filtered(&scratch, pack, &tip).await;
        let completed = objects(&pack_of(&store, "received.git"));
        assert!(completed.contains(&oid(&a1)), "the pack must be thin");
        assert!(!received.sent().contains(&oid(&a1)));
        let kept = sorted(&[&tip, &root, &a2]);
        assert_eq!(selection.keep, kept);
        assert_eq!(objects(&result.pack().unwrap().pack_path), kept);
    }
}

#[tokio::test]
async fn a_kept_blob_does_not_need_an_excluded_base() {
    let (src, base, store) = small_store().await;
    let txt = blob(&src, &long_text());
    let png = blob(&src, &format!("{}more\n", long_text()));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let ids = [&tip, &root, &png, &txt].map(String::clone);
    let scratch = store.scratch().await;
    let (_, _, result) = filtered(&scratch, src.pack_ids(&ids), &tip).await;

    let index = pack_of(&store, "received.git").with_extension("idx");
    let list = run_git(&src.dir, &["verify-pack", "-v", index.to_str().unwrap()]);
    let entry = list.lines().find(|line| line.starts_with(&txt)).unwrap();
    assert!(
        entry.ends_with(&png),
        "the blob must be a delta of the other"
    );

    let pack = &result.pack().unwrap().pack_path;
    assert_eq!(objects(pack), sorted(&[&tip, &root, &txt]));
    let empty = fresh_bare();
    let copy = empty.path().join("objects/pack/pack-copy.pack");
    std::fs::copy(pack, &copy).unwrap();
    run_git(empty.path(), &["index-pack", copy.to_str().unwrap()]);
    let content = run_git(empty.path(), &["cat-file", "blob", &txt]);
    assert_eq!(content, long_text());
}

#[tokio::test]
async fn an_excluded_blob_that_the_client_left_out_is_selected() {
    let (src, base, store) = small_store().await;
    let (txt, png) = (blob(&src, "new text"), blob(&src, "new png"));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let ids = [&tip, &root, &txt].map(String::clone);
    let scratch = store.scratch().await;
    let (received, selection, result) = filtered(&scratch, src.pack_ids(&ids), &tip).await;
    assert_eq!(selection.excluded.as_slice(), sorted(&[&png]));
    assert_eq!(selection.keep, received.sent());
    // The received pack has only kept objects, so its files are used again.
    let inode = |path: &Path| std::fs::metadata(path).unwrap().ino();
    let pack = &result.pack().unwrap().pack_path;
    assert_eq!(inode(pack), inode(&pack_of(&store, "received.git")));
}

#[tokio::test]
async fn an_absent_commit_or_tree_is_always_an_error() {
    let (src, base, store) = small_store().await;
    let file = blob(&src, "new text");
    let dir = tree(&src, &[("100644 x.txt", &file)]);
    let root = tree(&src, &[("040000 dir", &dir)]);
    let middle = commit(&src, &root, &[&base]);
    let tip = commit(&src, &root, &[&middle]);
    for hole in [&dir, &root, &middle, &tip] {
        let mut ids = [&tip, &middle, &root, &dir, &file]
            .map(String::clone)
            .to_vec();
        ids.retain(|id| id != hole);
        let scratch = store.scratch().await;
        let received = receive(&scratch, src.pack_ids(&ids)).await;
        let selection = scratch
            .select(&received, vec![oid(&tip)], no_png(), None)
            .await;
        let error = selection.err().unwrap().to_string();
        assert!(error.contains(hole.as_str()), "{error}");
        let record = Arc::new(AbsentSet::from_unsorted(vec![oid(hole)]));
        received
            .view
            .check_connectivity_with(&[oid(&tip)], true, AbsentMode::Permit(record))
            .unwrap_err();
    }
}

/// An empty blob would else pass as an empty tree.
#[tokio::test]
async fn an_entry_for_a_tree_must_name_a_tree() {
    let (src, base, store) = small_store().await;
    let empty = text(src.git_with_input(&["hash-object", "--stdin"], ""));
    let entry = format!("040000 tree {empty}\tdir\n");
    let root = text(src.git_with_input(&["mktree", "--missing"], &entry));
    assert_eq!(blob(&src, ""), empty);
    let tip = commit(&src, &root, &[&base]);
    let options = IngestOptions {
        fsck: false,
        ..OPTIONS
    };
    let scratch = store.scratch().await;
    let pack = src.pack_ids(&[tip.clone(), root, empty.clone()]);
    let received = scratch.receive(cursor(pack), options).await.unwrap();
    let selection = scratch
        .select(&received, vec![oid(&tip)], no_png(), None)
        .await;
    let error = selection.err().unwrap().to_string();
    assert!(error.contains(&format!("{empty} is not a tree")), "{error}");
}

#[tokio::test]
async fn a_tree_can_name_an_absent_attributes_or_modules_file() {
    let src = SourceRepo::empty("sha1");
    let (attributes, modules) = (blob(&src, "*.x text\n"), blob(&src, "[submodule \"x\"]\n"));
    let old = [
        ("100644 .gitattributes", &attributes),
        ("100644 .gitmodules", &modules),
    ];
    let old_tree = tree(&src, &old);
    let base = commit(&src, &old_tree, &[]);
    let pack = src.pack_ids(&[base.clone(), old_tree]);
    let store = Store::new(&src, pack, &[&base]).await;

    let file = blob(&src, "new text");
    let mut entries = old.to_vec();
    entries.push(("100644 a.txt", &file));
    let root = tree(&src, &entries);
    let tip = commit(&src, &root, &[&base]);
    let scratch = store.scratch().await;
    let pack = src.pack_ids(&[tip.clone(), root, file.clone()]);
    let (_, selection, _) = filtered(&scratch, pack, &tip).await;
    assert_eq!(selection.required.as_slice(), sorted(&[&file]));

    // Each other check of `fsck` stays.
    run_git(&src.dir, &["update-ref", "HEAD", &tip]);
    let damaged = src.pack_ids(&[src.bad_object()]);
    for (fsck, permitted) in [(true, false), (false, true)] {
        let options = IngestOptions { fsck, ..OPTIONS };
        let scratch = store.scratch().await;
        let received = scratch.receive(cursor(damaged.clone()), options).await;
        assert_eq!(received.is_ok(), permitted);
    }
}

async fn eventually(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A `git` that writes its process ID to `started` and then waits in `pack-objects`.
fn slow_git(dir: &Path, started: &Path) -> PathBuf {
    let (text, program) = (dir.join("slow-git.txt"), dir.join("slow-git"));
    let script = format!(
        "#!/bin/sh\ncase \"$*\" in *pack-objects*) echo $$ >'{0}.new'; mv '{0}.new' '{0}'; \
         exec sleep 60;; esac\nexec git \"$@\"\n",
        started.display()
    );
    std::fs::write(&text, script).unwrap();
    // A copy by another process: a child of a parallel test must not inherit a
    // descriptor that can write to the program.
    let copy = std::process::Command::new("cp")
        .args([&text, &program])
        .status();
    assert!(copy.unwrap().success());
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
    program
}

#[tokio::test]
async fn no_attempt_stays_after_its_end() {
    let (src, base, store) = small_store().await;
    let (txt, png) = (blob(&src, "new text"), blob(&src, "new png"));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let pack = src.pack_ids(&[&tip, &root, &txt, &png].map(String::clone));
    let gone = || attempts(&store.parent()).is_empty();

    // The client stops in the middle of the pack.
    let scratch = store.scratch().await;
    let (mut client, server) = tokio::io::duplex(1024);
    client.write_all(&pack[..20]).await.unwrap();
    let receive_all = scratch.receive(server, OPTIONS);
    let ended = timeout(Duration::from_millis(200), receive_all).await;
    assert!(ended.is_err());
    assert!(!gone());
    drop(scratch);
    eventually("after a stop of receive", gone).await;

    // The request ends while `git` makes the filtered pack.
    let started = store.cache.path().join("started");
    let git = slow_git(store.cache.path(), &started);
    let scratch = PushScratch::create(&store.parent(), &git, &store.repo, store.packs())
        .await
        .unwrap();
    let received = receive(&scratch, pack.clone()).await;
    let keep = sorted(&[&tip, &root, &txt]);
    let ended = tokio::select! {
        _ = scratch.filter(&received, keep, None) => true,
        () = eventually("git must start", || started.exists()) => false,
    };
    assert!(!ended);
    drop(scratch);
    eventually("after a stop of filter", gone).await;
    let process = std::fs::read_to_string(&started).unwrap();
    let runs = || {
        let signal = std::process::Command::new("kill")
            .args(["-0", process.trim()])
            .stderr(std::process::Stdio::null())
            .status();
        signal.unwrap().success()
    };
    eventually("git must not stay", || !runs()).await;

    // An error.
    let scratch = store.scratch().await;
    let damaged = scratch.receive(cursor(b"no pack".to_vec()), OPTIONS).await;
    assert!(damaged.is_err());
    drop(scratch);
    eventually("after an error", gone).await;
}

#[test]
fn an_attempt_can_end_without_a_runtime() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (_src, store, scratch) = runtime.block_on(async {
        let (src, _, store) = small_store().await;
        let scratch = store.scratch().await;
        (src, store, scratch)
    });
    drop(runtime);
    assert_eq!(attempts(&store.parent()).len(), 1);
    drop(scratch);
    assert!(attempts(&store.parent()).is_empty());
}

#[tokio::test]
async fn a_start_deletes_only_the_attempts_of_a_dead_process() {
    let (_src, _, store) = small_store().await;
    let id = RepoId::new("_push", "push-x").unwrap();
    let other = LocalRepo::init(store.cache.path(), &id, ObjectFormat::Sha1).unwrap();
    RepoId::new(".push", "push-x").unwrap_err();

    let scratch = store.scratch().await;
    let old = store.parent().join("push-x");
    std::fs::create_dir(&old).unwrap();
    std::fs::write(old.join("raw.pack"), "text").unwrap();
    clear_leftovers(&store.parent(), "push-").await.unwrap();
    assert!(old.exists());
    assert_eq!(attempts(&store.parent()).len(), 2);

    drop(scratch);
    // The lock ends after the directory.
    let end = Instant::now() + Duration::from_secs(10);
    while old.exists() {
        assert!(Instant::now() < end);
        clear_leftovers(&store.parent(), "push-").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(other.path().join("objects").exists());
    assert!(store.repo.path().join("objects").exists());
}

#[tokio::test]
async fn receive_has_a_limit_and_reads_exactly_one_pack() {
    let (src, _, store) = small_store().await;
    let id = blob(&src, "new text");
    let pack = src.pack_ids(std::slice::from_ref(&id));
    let len = pack.len() as u64;
    for (max_bytes, permitted) in [(len, true), (len - 1, false)] {
        let options = IngestOptions {
            max_bytes: Some(max_bytes),
            ..OPTIONS
        };
        let scratch = store.scratch().await;
        match scratch.receive(cursor(pack.clone()), options).await {
            Ok(received) => {
                assert!(permitted);
                assert_eq!(received.received_bytes, len);
                assert_eq!(received.sent(), sorted(&[&id]));
            }
            Err(e) => {
                let expected = format!("pack exceeds max_bytes {max_bytes}");
                assert!(!permitted && e.to_string().contains(&expected), "{e}");
            }
        }
    }
    // More bytes would move the limit between the sent objects and the added bases.
    let mut longer = pack;
    longer.extend_from_slice(b"more");
    let scratch = store.scratch().await;
    let received = scratch.receive(cursor(longer), OPTIONS).await;
    assert!(matches!(received, Err(GitError::Subprocess { .. })));
}

/// The pack can be large, and the rest of the push reads only the indexed copy.
#[tokio::test]
async fn receive_deletes_its_raw_copy_of_the_pack() {
    let (src, _, store) = small_store().await;
    let id = blob(&src, "new text");
    let scratch = store.scratch().await;
    let received = receive(&scratch, src.pack_ids(std::slice::from_ref(&id))).await;
    assert_eq!(received.sent(), sorted(&[&id]));
    let attempt = attempts(&store.parent()).pop().unwrap();
    assert_eq!(file_names(&attempt), ["live", "received.git", "result.git"]);
}

#[tokio::test]
async fn a_push_without_objects_gives_no_pack() {
    let (src, base, store) = small_store().await;
    let no_objects = src.git_with_input(&["pack-objects", "--stdout"], "");
    assert_eq!(no_objects.len(), 32);
    for pack in [Vec::new(), no_objects] {
        let scratch = store.scratch().await;
        let (received, selection, result) = filtered(&scratch, pack, &base).await;
        assert!(received.sent().is_empty() && selection.keep.is_empty());
        assert!(selection.required.is_empty() && selection.excluded.is_empty());
        assert!(result.pack().is_none());
    }
}

fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort_unstable();
    names
}

/// The names of the files in the pack directory of the serving copy.
fn pack_files(repo: &LocalRepo) -> Vec<String> {
    file_names(&repo.path().join("objects/pack"))
}

#[tokio::test]
async fn a_new_attempt_uses_the_new_refs_and_only_its_own_pack() {
    let (src, base, store) = small_store().await;
    let before = pack_files(&store.repo);
    let (txt, png) = (blob(&src, "new text"), blob(&src, "new png"));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let ids = [&tip, &root, &txt, &png].map(String::clone);
    let scratch = store.scratch().await;
    let (mut received, selection, first) = filtered(&scratch, src.pack_ids(&ids), &tip).await;
    let inode = |pack: &FilteredPack| {
        let path = &pack.pack().unwrap().pack_path;
        std::fs::metadata(path).unwrap().ino()
    };
    let has_ref = |view: &LocalRepo| {
        let refs = view.refs().unwrap().refs;
        refs.iter().any(|r| r.name == "refs/heads/new")
    };

    set_ref(&store.repo, "refs/heads/new", &base);
    assert!(!has_ref(&received.view));
    let refs = store.repo.refs_arc().unwrap();
    // A ref that comes later can name a commit that is in no live pack.
    set_ref(&store.repo, "refs/heads/later", &base);
    let opened = scratch.reopen(&mut received, refs, store.packs());
    opened.await.unwrap();
    assert!(has_ref(&received.view));

    // An equal list uses the files again, but with the new refs.
    let first_inode = inode(&first);
    assert!(!has_ref(&first.view));
    let second = scratch
        .filter(&received, selection.keep, Some(first))
        .await
        .unwrap();
    assert_eq!(inode(&second), first_inode);
    assert!(has_ref(&second.view));
    let refs = second.view.refs().unwrap().refs;
    assert!(refs.iter().all(|r| r.name != "refs/heads/later"));
    assert!(second.view.has_object(&oid(&txt)) && second.view.has_object(&oid(&base)));
    assert!(!second.view.has_object(&oid(&png)));

    let keep = sorted(&[&tip, &root]);
    let third = scratch
        .filter(&received, keep.clone(), Some(second))
        .await
        .unwrap();
    assert_eq!(objects(&pack_of(&store, "result.git")), keep);
    assert!(!third.view.has_object(&oid(&txt)));
    let none = scratch
        .filter(&received, vec![], Some(third))
        .await
        .unwrap();
    assert!(none.pack().is_none() && !none.view.has_object(&oid(&tip)));
    assert_eq!(pack_files(&store.repo), before);
}

#[tokio::test]
async fn the_views_see_only_the_live_packs() {
    let (src, base, store) = small_store().await;
    let live = store.packs();
    let (lost, loose) = (blob(&src, "from a lost push"), blob(&src, "loose"));
    let pack = src.pack_ids(std::slice::from_ref(&lost));
    let other = store.repo.ingest_pack(cursor(pack), OPTIONS).await;
    let other = live_pack(&store.repo, other.unwrap().unwrap().checksum);
    let (dir, file) = loose.split_at(2);
    let source = src.dir.join(".git/objects").join(dir);
    let target = store.repo.path().join("objects").join(dir);
    std::fs::create_dir_all(&target).unwrap();
    std::fs::copy(source.join(file), target.join(file)).unwrap();
    for id in [&base, &lost, &loose] {
        assert!(store.repo.has_object(&oid(id)), "{id}");
    }

    let txt = blob(&src, "new text");
    let root = tree(&src, &[("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let ids = [&tip, &root, &txt].map(String::clone);
    let scratch = PushScratch::create(&store.parent(), Path::new("git"), &store.repo, live)
        .await
        .unwrap();
    let (mut received, selection, result) = filtered(&scratch, src.pack_ids(&ids), &tip).await;
    let sees = |view: &LocalRepo| [&txt, &base, &lost, &loose].map(|id| view.has_object(&oid(id)));
    assert_eq!(sees(&received.view), [true, true, false, false]);
    assert_eq!(sees(&result.view), [true, true, false, false]);

    // The next list replaces the first one.
    let refs = store.repo.refs_arc().unwrap();
    let opened = scratch.reopen(&mut received, refs, vec![other]);
    opened.await.unwrap();
    let result = scratch
        .filter(&received, selection.keep, Some(result))
        .await;
    let result = result.unwrap();
    assert_eq!(sees(&received.view), [true, false, true, false]);
    assert_eq!(sees(&result.view), [true, false, true, false]);
}

#[tokio::test]
async fn adopt_gives_only_the_filtered_pack_to_the_serving_copy() {
    let (src, base, store) = small_store().await;
    let before = pack_files(&store.repo);
    let (txt, png) = (blob(&src, "new text"), blob(&src, "new png"));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let ids = [&tip, &root, &txt, &png].map(String::clone);
    let scratch = store.scratch().await;
    let (_, selection, result) = filtered(&scratch, src.pack_ids(&ids), &tip).await;
    assert!(!store.repo.has_object(&oid(&txt)));

    // A second push can bring the same pack.
    for _ in 0..2 {
        let mut pack = result.pack().unwrap().clone();
        store.repo.adopt_pack(&pack).unwrap();
        store.repo.refresh().unwrap();
        pack.pack_path = store.repo.pack_path(&pack.checksum);
        pack.idx_path = pack.pack_path.with_extension("idx");
        assert_eq!(pack.object_count, 3);
        let size = |path: &Path| std::fs::metadata(path).unwrap().len();
        assert_eq!(size(&pack.pack_path), pack.pack_size);
        assert_eq!(size(&pack.idx_path), pack.idx_size);
        assert_eq!(objects(&pack.pack_path), selection.keep);
        assert!(result.pack().unwrap().pack_path.exists());
        let mut expected = before.clone();
        for extension in ["idx", "pack", "rev"] {
            expected.push(format!("pack-{}.{extension}", pack.checksum));
        }
        expected.sort_unstable();
        assert_eq!(pack_files(&store.repo), expected);
    }
    assert!(store.repo.has_object(&oid(&txt)));
    assert!(!store.repo.has_object(&oid(&png)));
}

#[tokio::test]
async fn only_a_live_pack_can_have_a_content() {
    let (src, _, store) = small_store().await;
    let a = oid(&blob(&src, "a one\n"));
    let lost = blob(&src, "from a lost attempt");
    let live = std::fs::read_dir(store.repo.path().join("objects/pack")).unwrap();
    let live = live
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .find_map(|name| Some(oid(name.strip_prefix("pack-")?.strip_suffix(".idx")?)))
        .unwrap();
    let pack = src.pack_ids(std::slice::from_ref(&lost));
    let other = store.repo.ingest_pack(cursor(pack), OPTIONS).await;
    let other = other.unwrap().unwrap();
    let ids = vec![a, oid(&lost), oid(&blob(&src, "in no pack"))];
    assert!(store.repo.has_object(&oid(&lost)));

    let found = |live: Vec<ObjectId>| in_live_packs(&store.repo, live, ids.clone());
    assert!(found(vec![]).await.unwrap().is_empty());
    assert_eq!(found(vec![live]).await.unwrap().as_slice(), [a]);
    let both = found(vec![live, other.checksum]).await.unwrap();
    let mut expected = vec![a, oid(&lost)];
    expected.sort_unstable();
    assert_eq!(both.as_slice(), expected);

    // An index that cannot answer is an error, not an absent content.
    let index = |pack| store.repo.pack_path(pack).with_extension("idx");
    std::fs::remove_file(&other.idx_path).unwrap();
    assert!(found(vec![live, other.checksum]).await.is_err());
    std::fs::copy(index(&live), &other.idx_path).unwrap();
    let error = found(vec![live, other.checksum]).await.err().unwrap();
    assert!(error.to_string().contains("is for another pack"), "{error}");
}

#[tokio::test]
async fn an_advertisement_can_have_more_capabilities() {
    let (_src, base, store) = small_store().await;
    let empty = TempDir::new().unwrap();
    let id = RepoId::new("acme", "empty").unwrap();
    let empty = LocalRepo::init(empty.path(), &id, ObjectFormat::Sha1).unwrap();
    for (repo, first) in [(&store.repo, base.as_str()), (&empty, &"0".repeat(40))] {
        let lines = |extra: &[&str]| {
            let mut out = Vec::new();
            repo.advertise_refs_v0_with(Service::ReceivePack, &mut out, None, extra)
                .unwrap();
            let lines = common::parse_pkt_lines(&out);
            let data = lines.into_iter().filter_map(|line| match line {
                common::PktLine::Data(data) => Some(String::from_utf8(data).unwrap()),
                _ => None,
            });
            data.collect::<Vec<_>>()
        };
        let mut plain = Vec::new();
        repo.advertise_refs_v0(Service::ReceivePack, &mut plain, None)
            .unwrap();
        assert!(!String::from_utf8(plain).unwrap().contains("no-thin"));
        let mut expected = lines(&[]);
        assert!(expected[0].starts_with(first));
        expected[0] = format!("{} no-thin\n", expected[0].trim_end());
        assert_eq!(lines(&["no-thin"]), expected);
    }
}

/// The walk needs much more time than its limit, also on a fast host.
async fn check_limit(store: &Store, pack: Vec<u8>, tip: &str, paths: PathList) {
    let scratch = store.scratch().await;
    let received = receive(&scratch, pack).await;
    let deadline = std::time::Instant::now() + Duration::from_millis(20);
    let selection = scratch
        .select(&received, vec![oid(tip)], paths, Some(deadline))
        .await;
    assert!(
        matches!(selection, Err(GitError::TimeLimit)),
        "{:?}",
        selection.map(|s| s.keep.len())
    );
}

/// A blob has no walk, and a selection without a tip reads only the refs.
#[tokio::test]
async fn the_tips_and_the_refs_also_have_the_time_limit() {
    let (src, base, with_ref) = small_store().await;
    let tip = blob(&src, "a one\n");
    let pack = src.pack(&[&base], &[], false);
    let (cache, repo) = store_of(ObjectFormat::Sha1, pack).await;
    let without_ref = Store { cache, repo };
    for (store, tips) in [(&without_ref, vec![oid(&tip)]), (&with_ref, vec![])] {
        let scratch = store.scratch().await;
        let received = receive(&scratch, Vec::new()).await;
        for (deadline, ended) in [(None, false), (Some(std::time::Instant::now()), true)] {
            let selection = scratch
                .select(&received, tips.clone(), no_png(), deadline)
                .await;
            assert_eq!(matches!(selection, Err(GitError::TimeLimit)), ended);
            assert_eq!(selection.is_ok(), !ended);
        }
    }
}

#[tokio::test]
async fn a_walk_through_many_commits_ends_at_its_time_limit() {
    let (src, base, store) = small_store().await;
    let tip = src.many_commits(&base);
    let pack = src.pack(&[&tip], &[&base], false);
    check_limit(&store, pack, &tip, no_png()).await;
}

#[tokio::test]
async fn a_walk_through_one_large_tree_ends_at_its_time_limit() {
    let (src, base, store) = small_store().await;
    let file = blob(&src, "many names");
    let root = src.wide_tree(20_000, &format!("100644 blob {file}"));
    let tip = commit(&src, &root, &[&base]);
    let pack = src.pack(&[&tip], &[&base], false);
    let patterns: Vec<_> = (0..1000).map(|n| format!("no/{n}/*")).collect();
    check_limit(&store, pack, &tip, PathList::parse(&patterns).unwrap()).await;
}

/// A serving copy with a history of `count` commits and its commit-graph.
async fn store_with_graph(count: usize) -> (SourceRepo, String, Store) {
    let src = SourceRepo::empty("sha1");
    let a = blob(&src, "a one\n");
    let root = tree(&src, &[("100644 a.txt", &a)]);
    let mut tip = commit(&src, &root, &[]);
    for _ in 1..count {
        tip = commit(&src, &root, &[&tip]);
    }
    let store = Store::full(&src, &[&tip]).await;
    let pack = store.packs()[0].checksum;
    let written = store.repo.write_pack_commit_graph(&pack, false).await;
    assert!(written.unwrap() > 0);
    (src, tip, store)
}

/// `gix` reads no commit-graph of an alternate, and the walks are slow without it.
#[tokio::test]
async fn both_views_have_the_commit_graph_of_the_serving_copy() {
    let (src, base, store) = store_with_graph(3).await;
    let chain = store.repo.commit_graph_chain().unwrap();
    assert_eq!(chain.len(), 1);
    let txt = blob(&src, "new text");
    let root = tree(&src, &[("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base]);
    let scratch = store.scratch().await;
    let pack = src.pack_ids(&[tip.clone(), root, txt]);
    let (received, _, result) = filtered(&scratch, pack, &tip).await;
    assert_eq!(received.view.commit_graph_chain().unwrap(), chain);
    assert_eq!(result.view.commit_graph_chain().unwrap(), chain);

    // The end of the attempt removes only its own files.
    drop((received, result, scratch));
    eventually("the attempt", || attempts(&store.parent()).is_empty()).await;
    assert_eq!(store.repo.commit_graph_chain().unwrap(), chain);
    let graphs = store.repo.path().join("objects/info/commit-graphs");
    assert!(graphs.join(format!("graph-{}.graph", chain[0])).is_file());
}

/// The graph can name a commit of a lost push. The live packs decide, not the graph.
#[tokio::test]
async fn a_commit_that_only_the_graph_has_is_absent() {
    let (src, base, store) = store_with_graph(3).await;
    let live = store.packs();
    let root = tree(&src, &[("100644 l.txt", &blob(&src, "lost"))]);
    let lost = commit(&src, &root, &[&base]);
    let pack = cursor(src.pack(&[&lost], &[&base], false));
    let pack = store.repo.ingest_pack(pack, OPTIONS).await.unwrap();
    let added = [pack.unwrap().checksum];
    let update = store.repo.update_commit_graph(&added, false);
    update.await.unwrap();
    let count = run_git(store.repo.path(), &["rev-list", "--count", &lost]);
    assert_eq!(count.trim(), "4");

    let child = commit(&src, &root, &[&lost]);
    let mut checks = 0;
    for (tip, pack) in [
        (&lost, Vec::new()),
        (&child, src.pack_ids(std::slice::from_ref(&child))),
    ] {
        let git = Path::new("git");
        let parent = store.parent();
        let scratch = PushScratch::create(&parent, git, &store.repo, live.clone());
        let scratch = scratch.await.unwrap();
        // `git` can already refuse the pack.
        let Ok(received) = scratch.receive(cursor(pack), OPTIONS).await else {
            continue;
        };
        checks += 1;
        assert!(!received.view.has_object(&oid(&lost)));
        let selected = scratch.select(&received, vec![oid(tip)], no_png(), None);
        assert!(selected.await.is_err(), "{tip}");
        let checked = received.view.check_connectivity(&[oid(tip)], true);
        assert!(checked.is_err(), "{tip}");
    }
    assert!(checks > 0);
}

/// A sync replaces and removes the commit-graph while pushes walk the history.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_push_is_exact_while_the_commit_graph_changes() {
    let (src, base, store) = store_with_graph(300).await;
    let old = src.rev(&format!("{base}~250"));
    let (txt, png) = (blob(&src, "new text"), blob(&src, "new png"));
    let root = tree(&src, &[("100644 n.png", &png), ("100644 n.txt", &txt)]);
    let tip = commit(&src, &root, &[&base, &old]);
    let pack = src.pack_ids(&[&tip, &root, &txt, &png].map(String::clone));
    let expected = sorted(&[&tip, &root, &txt]);
    let base_pack = store.packs()[0].checksum;

    let (stop, stopped) = tokio::sync::watch::channel(false);
    let repo = store.repo.clone();
    let writer = tokio::spawn(async move {
        let mut changes = 0;
        while !*stopped.borrow() {
            repo.remove_commit_graph().unwrap();
            assert!(repo.install_commit_graph_base(&base_pack).unwrap());
            repo.remove_commit_graph().unwrap();
            repo.update_commit_graph(&[base_pack], false).await.unwrap();
            changes += 1;
        }
        changes
    });
    let push = async |round: usize| {
        let scratch = store.scratch().await;
        let (received, selection, result) = filtered(&scratch, pack.clone(), &tip).await;
        assert_eq!(selection.keep, expected, "round {round}");
        assert_eq!(selection.excluded.as_slice(), sorted(&[&png]));
        let absent = AbsentMode::Permit(Arc::new(selection.excluded));
        let checked = result
            .view
            .check_connectivity_with(&[oid(&tip)], true, absent);
        checked.unwrap();
        for (from, to, grows) in [(&old, &tip, true), (&base, &old, false)] {
            let answer = received.view.is_ancestor(from, to).await.unwrap();
            assert_eq!(answer, grows, "round {round}");
        }
    };
    for round in 0..40 {
        push(round).await;
    }
    stop.send(true).unwrap();
    assert!(writer.await.unwrap() > 10);

    // The states in the middle of a change: a chain without its layer, and a damaged layer.
    let graphs = store.repo.path().join("objects/info/commit-graphs");
    let install = || store.repo.install_commit_graph_base(&base_pack).unwrap();
    store.repo.remove_commit_graph().unwrap();
    assert!(install());
    let layer = store.repo.commit_graph_chain().unwrap().remove(0);
    let layer = graphs.join(format!("graph-{layer}.graph"));
    std::fs::remove_file(&layer).unwrap();
    push(100).await;
    std::fs::write(&layer, "no graph").unwrap();
    push(101).await;
}
