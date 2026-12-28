// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used)]

mod common;

use std::path::Path;
use std::time::Instant;

use common::{SourceRepo, oid, run_git};
use walgit_config::ContentsConfig;
use walgit_git::GitError;
use walgit_git::content_rule::ContentRule;
use walgit_git::content_test::{Refusal, RefusalReason, Refusals, refused_contents};
use walgit_git::gix_hash::ObjectId;
use walgit_git::stop::{StopSignal, stoppable};

const LIMIT: u64 = 2_097_152;

fn rule(max_file_bytes: Option<u64>, text_only: bool) -> ContentRule {
    ContentRule::parse(&ContentsConfig {
        max_file_bytes,
        text_only,
        paths: Vec::new(),
    })
    .unwrap()
}

fn blob(repo: &SourceRepo, content: &[u8]) -> ObjectId {
    let file = repo.dir.join("content");
    std::fs::write(&file, content).unwrap();
    let id = run_git(&repo.dir, &["hash-object", "-w", "--no-filters", "content"]);
    oid(id.trim())
}

fn refused(repo: &SourceRepo, ids: &[ObjectId], rule: &ContentRule) -> Refusals {
    refused_contents(&repo.dir.join(".git"), ids, rule, &StopSignal::never()).unwrap()
}

#[test]
fn only_a_content_above_the_limit_is_too_large() {
    for format in ["sha1", "sha256"] {
        let repo = SourceRepo::empty(format);
        let limit = usize::try_from(LIMIT).unwrap();
        let ids = [limit - 1, limit, limit + 1].map(|size| blob(&repo, &vec![b'a'; size]));
        let large = Refusal {
            reason: RefusalReason::TooLarge,
            size: LIMIT + 1,
        };
        for text_only in [false, true] {
            let found = refused(&repo, &ids, &rule(Some(LIMIT), text_only));
            assert_eq!(found, Refusals::from([(ids[2], large)]), "{format}");
        }
        assert!(refused(&repo, &ids, &rule(None, true)).is_empty());
    }
}

#[test]
fn a_content_that_is_not_text_is_binary() {
    const BUFFER: usize = 64 * 1024;
    let repo = SourceRepo::empty("sha1");
    let mut late_nul = vec![b'a'; 1 << 20];
    *late_nul.last_mut().unwrap() = 0;
    let utf16: Vec<u8> = "text".encode_utf16().flat_map(u16::to_le_bytes).collect();
    let binary = [
        late_nul,
        b"a\xffb".to_vec(),
        b"end \xe2\x82".to_vec(),
        utf16,
    ];

    let mut texts = vec![Vec::new(), b"line\n".to_vec()];
    // The header is in the same buffer, so each start near the border is a case.
    for character in ["é", "€", "😀"] {
        for start in BUFFER - 70..BUFFER + 4 {
            if start % 7 == 0 || start >= BUFFER - 56 {
                let mut text = vec![b'a'; start];
                text.extend_from_slice(character.as_bytes());
                text.extend_from_slice(b" end");
                texts.push(text);
            }
        }
    }
    let binary_ids: Vec<ObjectId> = binary.iter().map(|b| blob(&repo, b)).collect();
    let mut ids: Vec<ObjectId> = texts.iter().map(|t| blob(&repo, t)).collect();
    // A refused content between two others does not change the next one.
    ids.splice(1..1, binary_ids.iter().copied());

    let expected: Refusals = binary_ids
        .iter()
        .zip(&binary)
        .map(|(id, content)| {
            let reason = RefusalReason::Binary;
            let size = content.len() as u64;
            (*id, Refusal { reason, size })
        })
        .collect();
    assert_eq!(refused(&repo, &ids, &rule(None, true)), expected);
    assert!(refused(&repo, &ids, &rule(Some(LIMIT), false)).is_empty());
}

#[test]
fn the_size_comes_before_the_text() {
    let repo = SourceRepo::empty("sha1");
    let id = blob(&repo, &[0; 11]);
    let found = refused(&repo, &[id], &rule(Some(10), true));
    let reason = RefusalReason::TooLarge;
    assert_eq!(found, Refusals::from([(id, Refusal { reason, size: 11 })]));
}

#[test]
fn an_absent_object_or_a_tree_is_an_error() {
    let repo = SourceRepo::new();
    let tree = oid(&repo.rev("HEAD^{tree}"));
    let absent = oid(&"1".repeat(40));
    for id in [tree, absent] {
        for rule in [rule(Some(1), false), rule(None, true)] {
            let git_dir = repo.dir.join(".git");
            let result = refused_contents(&git_dir, &[id], &rule, &StopSignal::never());
            assert!(matches!(result, Err(GitError::Fsck(_))), "{result:?}");
        }
    }
    // Without a test of the contents, nothing reads the repository.
    let nowhere = Path::new("/nonexistent");
    let off = rule(None, false);
    let result = refused_contents(nowhere, &[absent], &off, &StopSignal::never());
    assert!(result.unwrap().is_empty());
}

/// A `git` that leaves out the last answer of `--batch-check` and reports no error.
#[cfg(unix)]
const GIT_WITHOUT_AN_ANSWER: &str = r#"#!/bin/sh
PATH=${PATH#*:}
case "$*" in
*--batch-check*) git "$@" | sed '$d' ;;
*) exec git "$@" ;;
esac
"#;

/// The test runs again in a child process, so the other tests keep their `PATH`.
#[cfg(unix)]
#[test]
fn an_object_without_an_answer_is_an_error() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::Command;
    const CHILD: &str = "CONTENT_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let repo = SourceRepo::empty("sha1");
        let ids = [blob(&repo, b"first"), blob(&repo, b"second")];
        for rule in [rule(Some(1), false), rule(None, true)] {
            let git_dir = repo.dir.join(".git");
            let result = refused_contents(&git_dir, &ids, &rule, &StopSignal::never());
            let error = result.unwrap_err().to_string();
            let text = format!("no answer for object {}", ids[1]);
            assert!(error.contains(&text), "{error}");
        }
        return;
    }
    let tools = tempfile::tempdir().unwrap();
    let git = tools.path().join("git");
    std::fs::write(&git, GIT_WITHOUT_AN_ANSWER).unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var("PATH").unwrap();
    let path = format!("{}:{path}", tools.path().display());
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = Command::new(&git)
        .arg("version")
        .env("PATH", &path)
        .output()
    {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "an_object_without_an_answer_is_an_error"])
        .env(CHILD, "1")
        .env("PATH", path)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    let passed = child.status.success() && text.contains("1 passed");
    assert!(passed, "{text}{}", String::from_utf8_lossy(&child.stderr));
}

#[tokio::test]
async fn the_test_ends_at_its_time_limit() {
    let repo = SourceRepo::empty("sha1");
    let id = blob(&repo, &vec![b'a'; 1 << 20]);
    let git_dir = repo.dir.join(".git");
    let result = stoppable(Some(Instant::now()), move |stop| {
        refused_contents(&git_dir, &[id], &rule(None, true), stop)
    })
    .await;
    assert!(matches!(result, Err(GitError::TimeLimit)), "{result:?}");
}
