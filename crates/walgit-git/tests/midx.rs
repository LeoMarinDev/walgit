#![allow(clippy::unwrap_used)]
#[path = "common/mod.rs"]
mod common;

use walgit_git::{IngestOptions, LocalRepo, ObjectFormat, RepoId};

#[tokio::test]
async fn verifies_real_multi_pack_bitmap_and_rejects_missing_or_corrupt_bytes() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let source = common::SourceRepo::with_object_format(match format {
            ObjectFormat::Sha1 => "sha1",
            ObjectFormat::Sha256 => "sha256",
        });
        let first = source.head();
        let root = tempfile::tempdir().unwrap();
        let repo =
            LocalRepo::init(root.path(), &RepoId::new("test", "bitmap").unwrap(), format).unwrap();
        let mut packs = Vec::new();
        for step in 0..2 {
            if step == 1 {
                source.commit_file("nested/next", "next", "next");
            }
            let excludes = if step == 0 {
                vec![]
            } else {
                vec![first.as_str()]
            };
            let pack = repo
                .ingest_pack(
                    common::cursor(source.pack(&["HEAD"], &excludes, false)),
                    IngestOptions {
                        fsck: true,
                        thin: false,
                        max_bytes: None,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            packs.push(pack.checksum);
        }
        let commit = source.head();
        common::run_git(repo.path(), &["update-ref", "refs/heads/main", &commit]);
        common::run_git(repo.path(), &["symbolic-ref", "HEAD", "refs/heads/main"]);
        let verified = repo
            .write_verified_midx(&packs, commit.parse().unwrap(), ())
            .await
            .unwrap();
        assert!(verified.bitmap_path.is_file());
        assert_eq!(
            common::run_git(repo.path(), &["config", "pack.allowPackReuse"]).trim(),
            "single"
        );
        common::run_git(repo.path(), &["fsck", "--strict"]);
        let bytes = std::fs::read(&verified.bitmap_path).unwrap();
        std::fs::remove_file(&verified.bitmap_path).unwrap();
        assert!(walgit_git::midx::verify_files(&repo).is_err());
        let mut corrupt = bytes.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        std::fs::write(&verified.bitmap_path, corrupt).unwrap();
        assert!(walgit_git::midx::verify_files(&repo).is_err());
        std::fs::write(&verified.bitmap_path, bytes).unwrap();
        assert_eq!(
            walgit_git::midx::verify_files(&repo).unwrap().checksum,
            verified.checksum
        );
        repo.set_segmented_midx_mode(true);
        repo.write_history_midx().await.unwrap();
        assert!(
            walgit_git::midx::verify_files(&repo).is_ok(),
            "old history helper must not erase the full bitmap"
        );
        repo.remove_pack(packs.first().unwrap()).unwrap();
        assert!(!repo.path().join("objects/pack/multi-pack-index").exists());
        assert!(!verified.bitmap_path.exists());
    }
}

/// One pack with `commits` commits; returns the first and the last commit.
async fn one_pack(
    root: &std::path::Path,
    commits: usize,
) -> (LocalRepo, [String; 2], Vec<walgit_git::ObjectId>) {
    let source = common::SourceRepo::with_object_format("sha1");
    let first = source.head();
    for step in 1..commits {
        source.commit_file("file", &step.to_string(), "next");
    }
    let id = RepoId::new("test", "bitmap").unwrap();
    let repo = LocalRepo::init(root, &id, ObjectFormat::Sha1).unwrap();
    let options = IngestOptions {
        fsck: true,
        thin: false,
        max_bytes: None,
    };
    let pack = repo
        .ingest_pack(common::cursor(source.pack(&["HEAD"], &[], false)), options)
        .await
        .unwrap()
        .unwrap();
    let last = source.head();
    common::run_git(repo.path(), &["update-ref", "refs/heads/main", &last]);
    (repo, [first, last], vec![pack.checksum])
}

/// Git gives a bitmap to the newest 100 commits and to a selection of the older ones.
#[tokio::test]
async fn a_tip_without_its_own_bitmap_keeps_the_index() {
    use std::fmt::Write as _;
    use std::io::Write as _;
    let root = tempfile::tempdir().unwrap();
    let id = RepoId::new("test", "bitmap").unwrap();
    let repo = LocalRepo::init(root.path(), &id, ObjectFormat::Sha1).unwrap();
    let mut history = String::new();
    for i in 1..=400 {
        let at = 1_700_000_000 + i * 60;
        let text = i.to_string();
        writeln!(
            history,
            "commit refs/heads/main\ncommitter T <t@example.com> {at} +0000\ndata 1\nc\nM 100644 inline f\ndata {}\n{text}",
            text.len()
        )
        .unwrap();
    }
    let mut import = std::process::Command::new("git")
        .arg("-C")
        .arg(repo.path())
        .args(["fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = import.stdin.take().unwrap();
    stdin.write_all(history.as_bytes()).unwrap();
    drop(stdin);
    assert!(import.wait().unwrap().success());
    common::run_git(repo.path(), &["repack", "-adq"]);
    let packs: Vec<walgit_git::ObjectId> = std::fs::read_dir(repo.path().join("objects/pack"))
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            let id = name.strip_prefix("pack-")?.strip_suffix(".idx")?;
            Some(id.parse().unwrap())
        })
        .collect();
    let old = common::run_git(repo.path(), &["rev-list", "--max-parents=0", "main"]);
    repo.write_verified_midx(&packs, old.trim().parse().unwrap(), ())
        .await
        .unwrap();
    walgit_git::midx::verify_files(&repo).unwrap();
}

#[tokio::test]
async fn only_a_stale_index_lock_is_removed() {
    let root = tempfile::tempdir().unwrap();
    let (repo, [_, last], mut packs) = one_pack(root.path(), 2).await;
    let commit = last.parse().unwrap();
    repo.write_verified_midx(&packs, commit, ()).await.unwrap();
    // One more pack: with the same packs, Git 2.98.0 keeps the index and does not take the lock.
    let tree = format!("{last}^{{tree}}");
    let next = ["commit-tree", "-p", &last, "-m", "next", &tree];
    let next = common::run_git(repo.path(), &next);
    common::run_git(repo.path(), &["update-ref", "refs/heads/main", next.trim()]);
    let pack = common::run_git(repo.path(), &["pack-objects", "--all", "objects/pack/pack"]);
    packs.push(pack.trim().parse().unwrap());
    let lock = repo.path().join("objects/pack/multi-pack-index.lock");
    let file = std::fs::File::create(&lock).unwrap();
    assert!(repo.write_verified_midx(&packs, commit, ()).await.is_err());
    assert!(lock.exists(), "a live writer keeps its lock");
    walgit_git::midx::verify_files(&repo).expect("the files of the earlier write stay");
    let old = std::time::SystemTime::now() - std::time::Duration::from_hours(2);
    file.set_modified(old).unwrap();
    repo.write_verified_midx(&packs, commit, ()).await.unwrap();
}

/// A sync writes the index of a history pack, and a stopped writer must not block it either.
#[tokio::test]
async fn only_a_stale_index_lock_is_removed_for_a_history_pack() {
    let root = tempfile::tempdir().unwrap();
    let (repo, _, packs) = one_pack(root.path(), 2).await;
    let history = repo
        .pack_path(packs.first().unwrap())
        .with_extension("history");
    std::fs::write(history, "0".repeat(40)).unwrap();
    repo.refresh().unwrap();
    let lock = repo.path().join("objects/pack/multi-pack-index.lock");
    let file = std::fs::File::create(&lock).unwrap();
    repo.write_history_midx().await.unwrap_err();
    assert!(lock.exists(), "a live writer keeps its lock");
    let old = std::time::SystemTime::now() - std::time::Duration::from_hours(2);
    file.set_modified(old).unwrap();
    repo.write_history_midx().await.unwrap();
    assert!(repo.path().join("objects/pack/multi-pack-index").is_file());
}

/// The maintenance loop runs only this mode. From Git 2.56, `--connectivity-only` ignores these files.
#[tokio::test]
async fn an_audit_of_the_connectivity_finds_damage_beside_the_packs() {
    let root = tempfile::tempdir().unwrap();
    let (repo, [_, last], packs) = one_pack(root.path(), 2).await;
    let pack = packs.first().unwrap();
    let index = repo.write_verified_midx(&packs, last.parse().unwrap(), ());
    let bitmap = index.await.unwrap().bitmap_path;
    let rev = repo.pack_path(pack).with_extension("rev");
    if !rev.exists() {
        repo.write_rev_index(pack).await.unwrap();
    }
    common::run_git(repo.path(), &["commit-graph", "write", "--reachable"]);
    let objects = repo.path().join("objects");
    let report = repo.fsck_streaming(true, |_| {}).await.unwrap();
    assert!(report.ok && report.exit_code == Some(0), "{report:?}");

    for file in [
        rev,
        bitmap,
        objects.join("pack/multi-pack-index"),
        objects.join("info/commit-graph"),
    ] {
        let good = std::fs::read(&file).unwrap();
        let mut damaged = good.clone();
        *damaged.last_mut().unwrap() ^= 1;
        // Git makes these files read-only.
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, damaged).unwrap();
        let mut log = Vec::new();
        let report = repo.fsck_streaming(true, |line| log.push(line)).await;
        let report = report.unwrap();
        assert!(!report.ok, "{}: {log:#?}", file.display());
        assert_ne!(report.exit_code, Some(0), "{}: {log:#?}", file.display());
        std::fs::write(&file, good).unwrap();
    }
    assert!(repo.fsck_streaming(true, |_| {}).await.unwrap().ok);
}

/// `--no-full` does not read the parent commit, so only the first command finds this damage. Git
/// 2.47 prints the error and gives code 0, so the test takes the expected code from Git.
#[tokio::test]
async fn an_audit_of_the_connectivity_keeps_the_exit_code_of_its_first_command() {
    let root = tempfile::tempdir().unwrap();
    let (repo, [first, _], packs) = one_pack(root.path(), 2).await;
    let pack = repo.pack_path(packs.first().unwrap());
    let index = pack.with_extension("idx");
    let list = common::run_git(repo.path(), &["verify-pack", "-v", index.to_str().unwrap()]);
    let line = list.lines().find(|line| line.starts_with(&first)).unwrap();
    let offset: usize = line.split_whitespace().nth(4).unwrap().parse().unwrap();
    let mut bytes = std::fs::read(&pack).unwrap();
    // The compressed data starts after a header of 2 bytes.
    *bytes.get_mut(offset + 8).unwrap() ^= 1;
    // Git makes this file read-only.
    std::fs::remove_file(&pack).unwrap();
    std::fs::write(&pack, bytes).unwrap();

    let code = |mode: &[&str]| {
        let mut git = std::process::Command::new("git");
        git.current_dir(repo.path()).arg("fsck").args(mode);
        git.output().unwrap().status.code()
    };
    let expected = code(&["--full", "--strict", "--connectivity-only"]);
    assert_eq!(code(&["--no-full"]), Some(0));
    let mut log = Vec::new();
    let report = repo.fsck_streaming(true, |line| log.push(line)).await;
    let report = report.unwrap();
    assert!(!report.ok && report.problems > 0, "{report:?} {log:#?}");
    assert_eq!(report.exit_code, expected, "{log:#?}");
}

/// Git only warns about this name. Its line has a byte that is not UTF-8.
#[tokio::test]
async fn a_tag_name_that_is_not_utf8_is_no_problem() {
    let root = tempfile::tempdir().unwrap();
    let (repo, [_, last], _) = one_pack(root.path(), 2).await;
    let start = format!("object {last}\ntype commit\ntag ");
    let end = b"caf\xe9 x\ntagger T <t@example.invalid> 1700000000 +0000\n\nm\n";
    let raw = root.path().join("tag");
    std::fs::write(&raw, [start.as_bytes(), end].concat()).unwrap();
    let raw = raw.to_str().unwrap();
    let args = ["hash-object", "-w", "-t", "tag", "--literally", raw];
    common::run_git(repo.path(), &args);

    let mut log = Vec::new();
    let report = repo.fsck_streaming(false, |line| log.push(line)).await;
    let report = report.unwrap();
    assert!(
        report.ok && report.exit_code == Some(0),
        "{report:?} {log:#?}"
    );
    let named = |l: &String| l.contains("badTagName") && l.contains("caf\u{fffd} x");
    assert!(log.iter().any(named), "{log:#?}");
}

/// A `git` first in `PATH`. A file beside it selects each fault:
/// - `answer`: `rev-list --test-bitmap` fails with this text. Like Git, it gives a translated
///   text in another locale.
/// - `damage-bitmap`: a good write of the index is followed by damage to the bitmap.
/// - `refuse-index`: `multi-pack-index verify` fails.
#[cfg(unix)]
const GIT_WITH_FAULTS: &str = r#"#!/bin/sh
tools="${PATH%%:*}"
PATH="${PATH#*:}"
case " $* " in
*" --test-bitmap "*)
  [ -e "$tools/answer" ] || exec git "$@"
  [ "$LC_ALL" = C ] || { echo "fatal: aucun bitmap" >&2; exit 128; }
  cat "$tools/answer" >&2
  exit 128;;
*" multi-pack-index write "*)
  git "$@" || exit
  [ -e "$tools/damage-bitmap" ] || exit 0
  while [ "$1" != -C ]; do shift; done
  for bitmap in "$2"/objects/pack/multi-pack-index-*.bitmap; do
    chmod u+w "$bitmap" && echo damage >>"$bitmap" || exit
  done
  exit 0;;
*" multi-pack-index verify "*)
  [ ! -e "$tools/refuse-index" ] || { echo "error: refused index" >&2; exit 1; };;
esac
exec git "$@"
"#;

/// Run the test `name` again in a child process that has `GIT_WITH_FAULTS` first in its `PATH`.
/// The process of the other tests keeps its `PATH`. The child gets the directory of the faults,
/// and the parent gets `None` after the child passed.
#[cfg(unix)]
fn in_child_with_faults(name: &str) -> Option<std::path::PathBuf> {
    use std::os::unix::fs::PermissionsExt as _;
    let path = std::env::var("PATH").unwrap();
    let first = std::path::PathBuf::from(path.split(':').next().unwrap());
    if first.join("git-with-faults").exists() {
        return Some(first);
    }
    let tools = tempfile::tempdir().unwrap();
    std::fs::write(tools.path().join("git-with-faults"), "").unwrap();
    let git = tools.path().join("git");
    std::fs::write(&git, GIT_WITH_FAULTS).unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = std::process::Command::new(&git).arg("version").output() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env("PATH", format!("{}:{path}", tools.path().display()))
        .env("LC_ALL", "fr_FR.UTF-8")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    let passed = child.status.success() && text.contains("1 passed");
    assert!(passed, "{text}{}", String::from_utf8_lossy(&child.stderr));
    None
}

/// The names of the index, its bitmaps and its `.rev` files.
#[cfg(unix)]
fn index_files(repo: &LocalRepo) -> Vec<String> {
    let files = std::fs::read_dir(repo.path().join("objects/pack")).unwrap();
    let mut names: Vec<_> = files
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("multi-pack-index"))
        .collect();
    names.sort();
    names
}

/// Only a tip without its own bitmap is harmless. A bitmap that disagrees with the graph
/// would give a client an incomplete pack, and Git uses each bitmap that it finds.
#[cfg(unix)]
#[tokio::test]
async fn a_bitmap_that_fails_its_graph_walk_is_refused() {
    let Some(tools) = in_child_with_faults("a_bitmap_that_fails_its_graph_walk_is_refused") else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let (repo, [_, last], packs) = one_pack(root.path(), 2).await;
    let commit: walgit_git::ObjectId = last.parse().unwrap();
    let no_own_bitmap = format!("fatal: commit '{commit}' doesn't have an indexed bitmap");
    for (answer, accepted) in [
        (no_own_bitmap.clone(), true),
        ("fatal: failed to load bitmap indexes".into(), false),
        ("fatal: revision walk setup failed".into(), false),
        ("fatal: mismatch in bitmap results".into(), false),
        // The next good write makes the bitmap again.
        (no_own_bitmap, true),
    ] {
        std::fs::write(tools.join("answer"), &answer).unwrap();
        let result = repo.write_verified_midx(&packs, commit, ()).await;
        assert_eq!(result.is_ok(), accepted, "{answer}: {result:?}");
        let files = index_files(&repo);
        let bitmap = files.iter().any(|name| name.ends_with(".bitmap"));
        assert_eq!(bitmap, accepted, "{answer}: the bitmap file");
        let index = files.iter().any(|name| name == "multi-pack-index");
        assert!(index, "{answer}: the index stays");
    }
}

/// Git uses each index and each bitmap that it finds, also a damaged one. A write with the
/// fault `fault` must fail with `text` and leave none of them, and the next write makes them.
#[cfg(unix)]
async fn a_refused_index_leaves_no_file(tools: &std::path::Path, fault: &str, text: &str) {
    let root = tempfile::tempdir().unwrap();
    let (repo, [_, last], packs) = one_pack(root.path(), 2).await;
    let commit: walgit_git::ObjectId = last.parse().unwrap();
    let good = repo.write_verified_midx(&packs, commit, ()).await.unwrap();
    let files = index_files(&repo);
    assert_eq!(files.len(), 2, "the index and its bitmap: {files:?}");
    // An older Git writes this file beside the bitmap.
    std::fs::write(good.bitmap_path.with_extension("rev"), "").unwrap();

    std::fs::write(tools.join(fault), "").unwrap();
    let refused = repo.write_verified_midx(&packs, commit, ()).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains(text), "{error}");
    assert_eq!(index_files(&repo), Vec::<String>::new());

    std::fs::remove_file(tools.join(fault)).unwrap();
    repo.write_verified_midx(&packs, commit, ()).await.unwrap();
    assert_eq!(index_files(&repo), files);
}

#[cfg(unix)]
#[tokio::test]
async fn a_damaged_bitmap_leaves_no_index_file() {
    if let Some(tools) = in_child_with_faults("a_damaged_bitmap_leaves_no_index_file") {
        a_refused_index_leaves_no_file(&tools, "damage-bitmap", "index checksum mismatch").await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn an_index_that_git_refuses_leaves_no_index_file() {
    if let Some(tools) = in_child_with_faults("an_index_that_git_refuses_leaves_no_index_file") {
        a_refused_index_leaves_no_file(&tools, "refuse-index", "refused index").await;
    }
}
