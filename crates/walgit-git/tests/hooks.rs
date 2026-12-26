// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! No hook of a repository directory starts, also if a file is in its `hooks/`
//! or its configuration names another directory or defines a hook.

mod common;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use common::{SourceRepo, cursor, run_git};
use walgit_git::{IngestOptions, LocalRepo, ObjectFormat, RepoId, follow};
use walgit_proto::v1::{RefTransaction, RefUpdate};

const HOOKS: [&str; 10] = [
    "reference-transaction",
    "post-checkout",
    "post-index-change",
    "pre-auto-gc",
    "pre-receive",
    "update",
    "post-receive",
    "post-update",
    "proc-receive",
    "push-to-checkout",
];

/// Active hooks that write their name to a file.
struct Traps {
    dir: tempfile::TempDir,
}

impl Traps {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("other")).unwrap();
        Self { dir }
    }

    fn log(&self) -> PathBuf {
        self.dir.path().join("started")
    }

    fn write(&self, hooks: &Path) {
        std::fs::create_dir_all(hooks).unwrap();
        for name in HOOKS {
            let path = hooks.join(name);
            let text = format!("#!/bin/sh\necho {name} >> '{}'\n", self.log().display());
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    /// Hooks in `hooks/` of the repository.
    fn plant(&self, git_dir: &Path) {
        self.write(&git_dir.join("hooks"));
    }

    /// Hooks in a directory that the configuration of the repository names.
    fn configure(&self, git_dir: &Path) {
        let other = self.dir.path().join("other");
        self.write(&other);
        run_git(
            git_dir,
            &["config", "core.hooksPath", other.to_str().unwrap()],
        );
    }

    /// Hooks that the configuration of the repository defines. Git 2.54 is the first version that
    /// has them, so the result is `false` for an earlier Git.
    fn define(&self, git_dir: &Path) -> bool {
        use std::io::Write as _;
        let version = run_git(git_dir, &["version"]);
        let mut numbers = version.split(['.', ' ']).filter_map(|n| n.parse().ok());
        let version: (u32, u32) = (numbers.next().unwrap(), numbers.next().unwrap());
        let config = std::fs::OpenOptions::new()
            .append(true)
            .open(git_dir.join("config"));
        let (mut config, log) = (config.unwrap(), self.log());
        for name in HOOKS {
            let command = format!("echo {name} >> '{}'; :", log.display());
            let text =
                format!("[hook \"trap-{name}\"]\n\tevent = {name}\n\tcommand = \"{command}\"\n");
            config.write_all(text.as_bytes()).unwrap();
        }
        version >= (2, 54)
    }

    fn started(&self) -> String {
        std::fs::read_to_string(self.log()).unwrap_or_default()
    }

    /// Proves that the traps of this repository work with a plain `git`.
    fn assert_active(&self, git_dir: &Path, oid: &str) {
        run_git(git_dir, &["update-ref", "refs/heads/control", oid]);
        assert!(self.started().contains("reference-transaction"));
        std::fs::remove_file(self.log()).unwrap();
    }
}

fn set(name: &str, new: &str) -> RefTransaction {
    RefTransaction {
        updates: vec![RefUpdate {
            name: name.to_string(),
            old_oid: "0".repeat(40),
            new_oid: new.to_string(),
            new_symbolic_target: String::new(),
            new_peeled: String::new(),
        }],
        push_options: vec![],
        atomic: true,
    }
}

async fn serving_copy(root: &Path, src: &SourceRepo) -> LocalRepo {
    let id = RepoId::new("o", "r").unwrap();
    let repo = LocalRepo::init(root, &id, ObjectFormat::Sha1).unwrap();
    let options = IngestOptions {
        fsck: true,
        max_bytes: None,
        thin: false,
    };
    let pack = src.pack(&["HEAD"], &[], false);
    let done = repo.ingest_pack(cursor(pack), options).await.unwrap();
    done.unwrap();
    repo
}

#[tokio::test]
async fn a_serving_copy_starts_no_hook() {
    let (root, src) = (tempfile::tempdir().unwrap(), SourceRepo::new());
    let repo = serving_copy(root.path(), &src).await;
    let head = src.head();
    for step in ["planted", "configured", "defined"] {
        let traps = Traps::new();
        let active = match step {
            "planted" => {
                traps.plant(repo.path());
                true
            }
            "configured" => {
                traps.configure(repo.path());
                true
            }
            _ => {
                run_git(repo.path(), &["config", "core.hooksPath", "/dev/null"]);
                traps.define(repo.path())
            }
        };
        if active {
            traps.assert_active(repo.path(), &head);
        }

        let name = format!("refs/heads/{step}");
        repo.apply_ref_txn(&set(&name, &head), true).unwrap();
        let other = format!("refs/heads/{step}-git");
        let out = repo.git(&["update-ref", &other, &head]).await.unwrap();
        assert!(out.status.success());
        repo.pack_refs().unwrap();
        assert_eq!(traps.started(), "", "{step}");
    }
}

/// With a token, the fetch replaces the `GIT_CONFIG_*` variables of the host.
#[tokio::test]
async fn a_follow_starts_no_hook() {
    let (root, src) = (tempfile::tempdir().unwrap(), SourceRepo::new());
    run_git(&src.dir, &["branch", "-M", "main"]);
    let repo = serving_copy(root.path(), &src).await;
    let (first, objects) = (src.head(), repo.path().join("objects"));
    let scratch = root.path().join("scratch.git");
    let upstream = src.dir.to_str().unwrap();
    let refs = ["refs/heads/main".to_string()];
    let have = HashMap::from([(refs[0].clone(), first.clone())]);
    follow::fetch_refs(upstream, None, &objects, &have, &refs, &scratch)
        .await
        .unwrap();

    for defined in [false, true] {
        let traps = Traps::new();
        let active = if defined {
            std::fs::remove_dir_all(scratch.join("hooks")).unwrap();
            traps.define(&scratch)
        } else {
            traps.plant(&scratch);
            true
        };
        if active {
            traps.assert_active(&scratch, &first);
        }
        for token in [None, Some("t")] {
            src.commit_file("file2.txt", &format!("{defined} {token:?}\n"), "next");
            follow::fetch_refs(upstream, token, &objects, &have, &refs, &scratch)
                .await
                .unwrap();
            assert_eq!(traps.started(), "", "{defined} {token:?}");
        }
    }
}

#[tokio::test]
async fn a_new_repository_has_no_file_of_a_template() {
    let (root, src) = (tempfile::tempdir().unwrap(), SourceRepo::new());
    let repo = serving_copy(root.path(), &src).await;
    let scratch = root.path().join("scratch.git");
    let objects = repo.path().join("objects");
    let have = HashMap::from([("refs/heads/none".to_string(), src.head())]);
    let upstream = src.dir.to_str().unwrap();
    follow::fetch_refs(upstream, None, &objects, &have, &[], &scratch)
        .await
        .unwrap();
    for dir in [repo.path(), scratch.as_path()] {
        assert!(!dir.join("hooks").exists(), "{}", dir.display());
    }
}

fn rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

/// `git_command` is the only place that names the program, so each call has the block.
#[test]
fn production_code_starts_git_only_with_the_block() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            rust_files(&src, &mut files);
        }
    }
    assert!(files.len() > 50, "{}", files.len());
    let mut direct = Vec::new();
    for file in files {
        let name = file.strip_prefix(crates).unwrap().display().to_string();
        if name == "walgit-git/src/git_command.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        // `rustfmt` puts the end of a top-level module in the first column.
        let (mut in_tests, mut after_cfg) = (false, false);
        for (number, line) in text.lines().enumerate() {
            if after_cfg && line.starts_with("mod ") && line.ends_with('{') {
                in_tests = true;
            }
            after_cfg = line == "#[cfg(test)]" || (after_cfg && line.starts_with("#["));
            if in_tests {
                in_tests = line != "}";
            } else if line.contains("Command::new(\"git\")") || line.contains("Command::new(git)") {
                direct.push(format!("{name}:{}", number + 1));
            }
        }
    }
    assert!(direct.is_empty(), "{direct:#?}");
}
