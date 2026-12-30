// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used)]

mod common;

use std::path::PathBuf;
use std::time::Instant;

use common::{History, oid, run_git};
use walgit_git::content_rule::{PathList, missing_contents, select_contents};
use walgit_git::stop::{StopSignal, stoppable};
use walgit_git::{AbsentSet, GitError};

fn set(ids: &[&String]) -> AbsentSet {
    AbsentSet::from_unsorted(ids.iter().map(|id| oid(id)).collect())
}

fn list(patterns: &[&str]) -> PathList {
    let patterns: Vec<String> = patterns.iter().map(|p| (*p).to_owned()).collect();
    PathList::parse(&patterns).unwrap()
}

fn git_dir(h: &History) -> PathBuf {
    h.src.dir.join(".git")
}

/// The blobs that every path list must see between two revisions.
fn all_contents(h: &History, from: &str, tip: &str) -> AbsentSet {
    let selection = select_contents(
        &git_dir(h),
        &[oid(from)],
        &oid(tip),
        &list(&[]),
        &StopSignal::never(),
    )
    .unwrap();
    assert!(selection.excluded.is_empty());
    selection.required
}

#[test]
fn selection_covers_side_branches_and_old_tips() {
    for format in ["sha1", "sha256"] {
        let h = History::new(format);
        let dir = &h.src.dir;

        // A side branch that forked before `c3` and merges after it.
        run_git(dir, &["checkout", "-q", "--detach", &h.c1]);
        std::fs::write(dir.join("side.txt"), "side one\n").unwrap();
        let x = h.src.commit_all_at(1_700_000_004, "side");
        let side = h.src.rev(&format!("{x}:side.txt"));
        run_git(dir, &["checkout", "-q", "--detach", &h.c3]);
        run_git(dir, &["merge", "-q", "--no-ff", "-m", "merge", &x]);
        let m = h.src.head();

        let merged = set(&[&h.a1, &h.old1, &h.x1, &h.a3, &h.b3, &side]);
        assert_eq!(all_contents(&h, &h.c3, &m), merged, "{format}: merge");
        let tag = h.src.annotated_tag("v1", &m);
        assert_ne!(tag, m);
        assert_eq!(all_contents(&h, &h.c3, &tag), merged, "{format}: tag");
        assert_eq!(
            all_contents(&h, &h.c3, &h.c1),
            set(&[&h.a3, &h.b3, &h.x1, &h.a1, &h.old1]),
            "{format}: tip behind the start"
        );
        assert_eq!(
            all_contents(&h, &h.c1, &h.c3),
            set(&[&h.a1, &h.a2, &h.a3, &h.b3, &h.old1, &h.x1]),
            "{format}: one line"
        );

        // A submodule, a symbolic link, and one blob with two paths.
        std::fs::write(dir.join("shared.txt"), "shared\n").unwrap();
        std::fs::write(dir.join("dir/shared.txt"), "shared\n").unwrap();
        std::os::unix::fs::symlink("a.txt", dir.join("link")).unwrap();
        run_git(dir, &["add", "--all"]);
        let submodule = "12345678".repeat(m.len() / 8);
        let entry = format!("160000,{submodule},vendor");
        run_git(dir, &["update-index", "--add", "--cacheinfo", &entry]);
        run_git(dir, &["commit", "-q", "-m", "kinds"]);
        let tip = h.src.head();
        let link = h.src.rev(&format!("{tip}:link"));
        let shared = h.src.rev(&format!("{tip}:shared.txt"));
        assert_eq!(shared, h.src.rev(&format!("{tip}:dir/shared.txt")));

        let paths = list(&["*.txt", "!dir/**"]);
        for (from, tip) in [(&m, &tip), (&tip, &tip)] {
            let selection = select_contents(
                &git_dir(&h),
                &[oid(from)],
                &oid(tip),
                &paths,
                &StopSignal::never(),
            )
            .unwrap();
            assert_eq!(
                selection.required,
                set(&[&h.a3, &h.b3, &side, &shared]),
                "{format}: required"
            );
            assert_eq!(
                selection.excluded,
                set(&[&h.x1, &link]),
                "{format}: excluded"
            );
        }
    }
}

#[test]
fn selection_sees_what_only_a_root_or_a_merge_had() {
    let h = History::new("sha1");
    let dir = &h.src.dir;

    // A second root whose file is gone in the next commit.
    run_git(dir, &["checkout", "-q", "--orphan", "other"]);
    run_git(dir, &["rm", "-r", "-q", "-f", "."]);
    std::fs::write(dir.join("root.txt"), "root only\n").unwrap();
    let root = h.src.commit_all_at(1_700_000_004, "root");
    let in_root = h.src.rev(&format!("{root}:root.txt"));
    std::fs::remove_file(dir.join("root.txt")).unwrap();
    std::fs::write(dir.join("next.txt"), "next\n").unwrap();
    let next = h.src.commit_all_at(1_700_000_005, "next");
    let in_next = h.src.rev(&format!("{next}:next.txt"));

    // A merge with a file that no parent has and that is gone in the next commit.
    run_git(dir, &["checkout", "-q", "--detach", &h.c3]);
    let unrelated = "--allow-unrelated-histories";
    run_git(dir, &["merge", "-q", "--no-commit", unrelated, &next]);
    std::fs::write(dir.join("merge.txt"), "merge only\n").unwrap();
    let merge = h.src.commit_all_at(1_700_000_006, "merge");
    let in_merge = h.src.rev(&format!("{merge}:merge.txt"));
    assert_ne!(h.src.rev(&format!("{merge}^2")), merge);
    std::fs::remove_file(dir.join("merge.txt")).unwrap();
    let tip = h.src.commit_all_at(1_700_000_007, "tip");

    assert_eq!(
        all_contents(&h, &h.c3, &tip),
        set(&[&h.a3, &h.b3, &h.x1, &in_root, &in_next, &in_merge])
    );
}

/// The start `x` came only with the merge. Its parent `c1` is before both starts.
#[test]
fn selection_keeps_the_contents_after_each_start() {
    for format in ["sha1", "sha256"] {
        let h = History::new(format);
        let dir = &h.src.dir;
        run_git(dir, &["checkout", "-q", "--detach", &h.c1]);
        std::fs::write(dir.join("side.txt"), "side one\n").unwrap();
        let x = h.src.commit_all_at(1_700_000_004, "side one");
        let one = h.src.rev(&format!("{x}:side.txt"));
        std::fs::write(dir.join("side.txt"), "side two\n").unwrap();
        let y = h.src.commit_all_at(1_700_000_005, "side two");
        let two = h.src.rev(&format!("{y}:side.txt"));
        run_git(dir, &["checkout", "-q", "--detach", &h.c3]);
        run_git(dir, &["merge", "-q", "--no-ff", "-m", "merge", &y]);
        let tip = h.src.head();
        let select = |starts: &[&String]| {
            let starts: Vec<_> = starts.iter().map(|id| oid(id)).collect();
            let never = StopSignal::never();
            select_contents(&git_dir(&h), &starts, &oid(&tip), &list(&[]), &never)
        };
        let required = |starts: &[&String]| select(starts).unwrap().required;

        let both = required(&[&h.c3, &x]);
        for (commit, name) in [
            (&h.c3, "start"),
            (&x, "side start"),
            (&y, "side"),
            (&tip, "tip"),
        ] {
            let tree = all_contents(&h, commit, commit);
            let lost = tree.as_slice().iter().filter(|id| !both.contains(id));
            assert_eq!(lost.count(), 0, "{format}: the tree of the {name}");
        }
        assert!(both.contains(&oid(&one)) && both.contains(&oid(&two)));
        assert!(
            !both.contains(&oid(&h.a2)),
            "{format}: `c2` is before both starts"
        );
        assert_eq!(
            both,
            required(&[&x, &h.c3, &x]),
            "{format}: order and repeat"
        );

        // `y` comes after `x`, and `c3` after `c1`.
        assert_eq!(required(&[&h.c3, &x, &y]), both, "{format}: a later start");
        let from_first = required(&[&h.c1]);
        assert_eq!(
            required(&[&h.c1, &h.c3, &y]),
            from_first,
            "{format}: the first"
        );
        assert!(from_first.contains(&oid(&h.a2)));

        // A tip that no start leads to still has its complete tree.
        let old = select_contents(
            &git_dir(&h),
            &[oid(&h.c3), oid(&x)],
            &oid(&h.c2),
            &list(&[]),
            &StopSignal::never(),
        );
        let old = old.unwrap().required;
        let tree = all_contents(&h, &h.c2, &h.c2);
        assert!(
            tree.as_slice().iter().all(|id| old.contains(id)),
            "{format}"
        );
        assert!(select(&[]).is_err(), "{format}: no start");
    }
}

#[tokio::test]
async fn required_contents_find_a_real_hole() {
    let h = History::new("sha1");
    let c3 = oid(&h.c3);
    let dir_tree = h.src.rev(&format!("{}:dir", h.c3));
    let old_tree = h.src.rev(&format!("{}^{{tree}}", h.c2));

    for (case, without, expected) in [
        ("control", vec![], set(&[])),
        ("old root tree", vec![old_tree.as_str()], set(&[])),
        ("old commit", vec![h.c2.as_str()], set(&[])),
        ("blob", vec![h.b3.as_str()], set(&[&h.b3])),
    ] {
        let (_root, repo) = h.store(&without).await;
        let selection =
            select_contents(repo.path(), &[c3], &c3, &list(&[]), &StopSignal::never()).unwrap();
        assert_eq!(selection.required, set(&[&h.a3, &h.b3, &h.x1]), "{case}");
        let missing =
            missing_contents(repo.path(), &selection.required, &StopSignal::never()).unwrap();
        assert_eq!(missing, expected, "{case}");
    }

    let (_root, repo) = h.store(&[&dir_tree]).await;
    let result = select_contents(repo.path(), &[c3], &c3, &list(&[]), &StopSignal::never());
    assert!(
        matches!(&result, Err(GitError::Subprocess { stderr, .. }) if stderr.contains(&dir_tree)),
        "{result:?}"
    );

    let (_root, repo) = h.store(&[]).await;
    let absent = oid(&h.a1);
    let result = select_contents(
        repo.path(),
        &[c3],
        &absent,
        &list(&[]),
        &StopSignal::never(),
    );
    assert!(
        matches!(&result, Err(GitError::Subprocess { cmd, .. }) if cmd.contains(&h.a1)),
        "{result:?}"
    );
    let result = missing_contents(repo.path(), &set(&[&h.a3, &h.c3]), &StopSignal::never());
    assert!(
        matches!(&result, Err(GitError::Fsck(text)) if text.contains(&h.c3)),
        "{result:?}"
    );

    // More input and more output than a pipe holds.
    let many = (1..=20_000).map(|n| oid(&format!("{n:040x}"))).collect();
    let many = AbsentSet::from_unsorted(many);
    assert_eq!(
        missing_contents(repo.path(), &many, &StopSignal::never()).unwrap(),
        many
    );
}

#[tokio::test]
async fn selection_ignores_replacements_and_promisors() {
    let h = History::new("sha1");
    let (_root, repo) = h.store(&[]).await;
    let source = h.src.dir.to_str().unwrap();
    run_git(repo.path(), &["config", "remote.origin.url", source]);
    run_git(repo.path(), &["config", "remote.origin.promisor", "true"]);
    let absent = set(&[&h.a1]);
    assert_eq!(
        missing_contents(repo.path(), &absent, &StopSignal::never()).unwrap(),
        absent
    );
    repo.refresh().unwrap();
    assert!(!repo.has_object(&oid(&h.a1)), "nothing fetched the blob");

    run_git(&h.src.dir, &["replace", &h.c3, &h.c1]);
    assert_eq!(
        all_contents(&h, &h.c3, &h.c3),
        set(&[&h.a3, &h.b3, &h.x1]),
        "the replacement has other blobs"
    );
}

/// Each `git` ends here before the first look at the signal while it writes nothing.
#[tokio::test]
async fn a_short_walk_also_sees_its_time_limit() {
    let h = History::new("sha1");
    let (dir, c3) = (git_dir(&h), oid(&h.c3));
    let selected = stoppable(Some(Instant::now()), move |stop| {
        select_contents(&dir, &[c3], &c3, &list(&[]), stop)
    });
    let selected = selected.await;
    assert!(matches!(selected, Err(GitError::TimeLimit)), "{selected:?}");

    let (dir, ids) = (git_dir(&h), set(&[&h.a1]));
    let missing = stoppable(Some(Instant::now()), move |stop| {
        missing_contents(&dir, &ids, stop)
    });
    let missing = missing.await;
    assert!(matches!(missing, Err(GitError::TimeLimit)), "{missing:?}");
}
