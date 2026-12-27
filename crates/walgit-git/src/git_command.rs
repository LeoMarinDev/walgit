//! The start of each `git` process.

use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::GitError;

/// Each event of `githooks(5)` in Git 2.98.0. Git has no setting that stops all hooks from the
/// configuration, so each event needs its own.
const HOOK_EVENTS: [&str; 29] = [
    "applypatch-msg",
    "pre-applypatch",
    "post-applypatch",
    "pre-commit",
    "pre-merge-commit",
    "prepare-commit-msg",
    "commit-msg",
    "post-commit",
    "pre-rebase",
    "post-checkout",
    "post-merge",
    "pre-push",
    "pre-receive",
    "update",
    "proc-receive",
    "post-receive",
    "post-update",
    "reference-transaction",
    "receive-report",
    "push-to-checkout",
    "pre-auto-gc",
    "post-rewrite",
    "sendemail-validate",
    "fsmonitor-watchman",
    "p4-changelist",
    "p4-prepare-changelist",
    "p4-post-changelist",
    "p4-pre-submit",
    "post-index-change",
];

/// The files of a repository directory that can have `hook.*` keys.
const CONFIGURATIONS: [&str; 2] = ["config", "config.worktree"];

/// The start of each section that walgit refuses, in lower case. `[include` is also the start of
/// `[includeIf`.
const REFUSED_SECTIONS: [&[u8]; 2] = [b"[hook", b"[include"];

/// `git` from `PATH`, for a start without a repository. A start in a repository uses
/// [`git_command_in`]. It starts no hook, and its texts are English in each locale.
///
/// The argument wins over the configuration of the repository and over the
/// `GIT_CONFIG_*` variables of the host, which some callers replace.
pub fn git_command() -> Command {
    git_program("git")
}

/// [`git_command`] for a program at another path.
pub(crate) fn git_program(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    // walgit compares texts of Git, and Git translates them for the locale of the host.
    command.env("LC_ALL", "C");
    command.args([
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "pack.allowPackReuse=single",
    ]);
    // From Git 2.54, `core.hooksPath` does not stop a hook that the configuration defines. An
    // earlier Git ignores these keys.
    for event in HOOK_EVENTS {
        command.arg("-c").arg(format!("hook.{event}.enabled=false"));
    }
    command
}

/// [`git_command`] in the repository `git_dir`, after [`check_configuration`].
pub fn git_command_in(git_dir: &Path) -> Result<Command, GitError> {
    let mut command = git_command();
    enter(&mut command, git_dir)?;
    Ok(command)
}

/// Checks `git_dir` and makes it the repository of `command`. With `GIT_DIR`, Git does not search
/// for a repository above it. `GIT_COMMON_DIR` would move the configuration.
pub(crate) fn enter(command: &mut Command, git_dir: &Path) -> Result<(), GitError> {
    check_configuration(git_dir)?;
    command
        .env("GIT_DIR", std::path::absolute(git_dir)?)
        .env_remove("GIT_COMMON_DIR");
    Ok(())
}

/// Refuses a repository whose configuration can define a hook. The key `hook.<event>.command`
/// makes Git ignore the switch of the event, and an include can hide the key. walgit writes
/// neither. Git accepts no space and no line end in the start of a section.
pub fn check_configuration(git_dir: &Path) -> Result<(), GitError> {
    if let Some(path) = file_with_section(git_dir, &REFUSED_SECTIONS)? {
        return Err(GitError::RefusedConfiguration { path });
    }
    // This file makes Git read the configuration of another directory.
    let path = git_dir.join("commondir");
    match std::fs::symlink_metadata(&path) {
        Ok(_) => Err(GitError::RefusedConfiguration { path }),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(GitError::Io(e)),
    }
}

/// The first file of the configuration of `git_dir` with one of `sections`. Each section is a text
/// such as `[url` in lower case. A comment or a value with this text also counts.
pub fn file_with_section(git_dir: &Path, sections: &[&[u8]]) -> Result<Option<PathBuf>, GitError> {
    for name in CONFIGURATIONS {
        let path = git_dir.join(name);
        let text = match std::fs::read(&path) {
            Ok(text) => text.to_ascii_lowercase(),
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(GitError::Io(e)),
        };
        let has = |section: &&[u8]| text.windows(section.len()).any(|part| part == *section);
        if sections.iter().any(has) {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

/// The text of a command for an error. Each `git` process gets the same first options. They are
/// longer than the rest of the command, so the text does not have them.
pub(crate) fn describe(command: &Command) -> String {
    let block = git_command();
    let common = block.get_args().len();
    let is_git = command.get_args().take(common).eq(block.get_args());
    let mut text = command.get_program().to_string_lossy().into_owned();
    for arg in command.get_args().skip(if is_git { common } else { 0 }) {
        text.push(' ');
        text.push_str(&arg.to_string_lossy());
    }
    text
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use std::ffi::OsStr;
    use std::path::Path;
    use std::process::Command;

    use super::{
        HOOK_EVENTS, check_configuration, describe, git_command, git_command_in, git_program,
    };
    use crate::GitError;

    /// An existing copy has `multi` in its configuration file.
    #[test]
    fn an_old_copy_with_multi_pack_reuse_reads_single() {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = git_command().arg("-C").arg(dir.path()).args(args).output();
            let out = out.unwrap();
            assert!(out.status.success(), "{args:?}: {out:?}");
            String::from_utf8(out.stdout).unwrap()
        };
        git(&["init", "--bare", "-q", "."]);
        git(&["config", "pack.allowPackReuse", "multi"]);
        assert_eq!(
            git(&["config", "--local", "pack.allowPackReuse"]).trim(),
            "multi"
        );
        assert_eq!(git(&["config", "pack.allowPackReuse"]).trim(), "single");
    }

    /// Runs the hooks of each event and returns the events that started one.
    fn started(dir: &Path, start: fn() -> Command) -> Vec<&'static str> {
        let log = dir.join("started");
        let mut events = Vec::new();
        for event in HOOK_EVENTS {
            let run = ["hook", "run", "--ignore-missing", event];
            // Git 2.55 and 2.56 do not know `receive-report` and refuse it, so an error is permitted.
            start().arg("-C").arg(dir).args(run).output().unwrap();
            if log.exists() {
                std::fs::remove_file(&log).unwrap();
                events.push(event);
            }
        }
        events
    }

    /// `core.hooksPath` has no effect on these hooks. Git 2.54 is the first version that has them.
    #[test]
    fn no_event_starts_a_hook_of_the_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let init = ["init", "--bare", "-q", "--template=", "."];
        let out = git_command().arg("-C").arg(dir.path()).args(init).output();
        assert!(out.unwrap().status.success());
        let mut config = std::fs::read_to_string(dir.path().join("config")).unwrap();
        for event in HOOK_EVENTS {
            let command = format!("echo {event} >>started; :");
            let text =
                format!("[hook \"trap-{event}\"]\nevent = {event}\ncommand = \"{command}\"\n");
            config.push_str(&text);
        }
        std::fs::write(dir.path().join("config"), config).unwrap();

        assert_eq!(started(dir.path(), git_command), Vec::<&str>::new());
        // The control: without the block, the traps work in each Git that has this type of hook.
        let version = Command::new("git").arg("version").output().unwrap();
        let version = String::from_utf8(version.stdout).unwrap();
        let mut numbers = version.split(['.', ' ']).filter_map(|n| n.parse().ok());
        let version: (u32, u32) = (numbers.next().unwrap(), numbers.next().unwrap());
        let control = started(dir.path(), || Command::new("git"));
        let unknown = |event| matches!(version, (2, 55 | 56)) && event == "receive-report";
        let mut absent = HOOK_EVENTS.to_vec();
        absent.retain(|event| !control.contains(event) && !unknown(*event));
        assert!(
            version < (2, 54) || absent.is_empty(),
            "{version:?}: {absent:?} did not start"
        );
    }

    fn bare(dir: &Path) {
        let init = ["init", "--bare", "-q", "--template="];
        let out = git_command().args(init).arg(dir).output().unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    #[test]
    fn each_start_of_git_uses_english() {
        let dir = tempfile::tempdir().unwrap();
        bare(dir.path());
        let remote = crate::remote_access::base_command(Path::new("git"), dir.path());
        let english = (OsStr::new("LC_ALL"), Some(OsStr::new("C")));
        for command in [
            &git_command(),
            &git_program("/other/git"),
            &git_command_in(dir.path()).unwrap(),
            remote.as_std(),
        ] {
            assert!(command.get_envs().any(|env| env == english), "{command:?}");
        }
    }

    /// A hook for `reference-transaction`, and the key that makes Git ignore the switch of the event.
    /// Git ignores the case of `hook`.
    const TRAP: &str = "[Hook \"trap\"]\nevent = reference-transaction\ncommand = \"echo x >>started; :\"\n\
                        [HOOK \"reference-transaction\"]\ncommand = true\n";

    /// Each way to give a repository the trap: a name, the refused file, and the change.
    type Way = (&'static str, &'static str, fn(&Path));
    const WAYS: [Way; 6] = [
        ("key", "config", |dir| append(&dir.join("config"), TRAP)),
        ("include", "config", |dir| {
            append(&dir.join("other"), TRAP);
            append(&dir.join("config"), "[include]\npath = other\n");
        }),
        ("includeIf", "config", |dir| {
            append(&dir.join("other"), TRAP);
            let text = "[core]a=b\n[includeIf \"gitdir:**\"]path = other\n";
            append(&dir.join("config"), text);
        }),
        ("worktree", "config.worktree", |dir| {
            append(&dir.join("config.worktree"), TRAP);
            let text = "[extensions]\nworktreeConfig = true\n";
            append(&dir.join("config"), text);
        }),
        ("commondir", "commondir", |dir| {
            bare(&dir.join("other.git"));
            append(&dir.join("other.git/config"), TRAP);
            append(&dir.join("commondir"), "other.git\n");
        }),
        ("link", "config", |dir| {
            std::fs::rename(dir.join("config"), dir.join("other")).unwrap();
            append(&dir.join("other"), TRAP);
            std::os::unix::fs::symlink("other", dir.join("config")).unwrap();
        }),
    ];

    fn append(path: &Path, text: &str) {
        let old = std::fs::read_to_string(path).unwrap_or_default();
        std::fs::write(path, old + text).unwrap();
    }

    #[test]
    fn a_repository_that_can_define_a_hook_is_refused() {
        let version = Command::new("git").arg("version").output().unwrap();
        let version = String::from_utf8(version.stdout).unwrap();
        let mut numbers = version.split(['.', ' ']).filter_map(|n| n.parse().ok());
        let version: (u32, u32) = (numbers.next().unwrap(), numbers.next().unwrap());
        for (name, file, change) in WAYS {
            let dir = tempfile::tempdir().unwrap();
            bare(dir.path());
            assert!(git_command_in(dir.path()).is_ok(), "{name}");
            change(dir.path());
            match git_command_in(dir.path()) {
                Err(GitError::RefusedConfiguration { path }) => {
                    assert_eq!(path, dir.path().join(file), "{name}");
                }
                other => panic!("{name}: {other:?}"),
            }
            // The control: without the check, the options of `git_command` do not stop this hook.
            let run = ["hook", "run", "--ignore-missing", "reference-transaction"];
            let out = git_command().arg("-C").arg(dir.path()).args(run).output();
            let started = dir.path().join("started").exists();
            assert_eq!(started, version >= (2, 54), "{name}: {out:?}");
        }
    }

    #[test]
    fn a_configuration_without_a_hook_is_permitted() {
        let dir = tempfile::tempdir().unwrap();
        // `git init` makes the file.
        check_configuration(dir.path()).unwrap();
        bare(dir.path());
        let text =
            "[remote \"webhook\"]\nurl = https://example.com/webhook.git\n[core]\nhooksPath = /x\n";
        append(&dir.path().join("config"), text);
        check_configuration(dir.path()).unwrap();
        // A file that walgit cannot read is not a good file.
        std::fs::remove_file(dir.path().join("config")).unwrap();
        std::fs::create_dir(dir.path().join("config")).unwrap();
        let result = check_configuration(dir.path());
        assert!(matches!(result, Err(GitError::Io(_))), "{result:?}");
    }

    /// Git must read the directory that the check read, and not a repository above it.
    #[test]
    fn a_start_uses_exactly_the_checked_repository() {
        let dir = tempfile::tempdir().unwrap();
        bare(dir.path());
        let inner = dir.path().join("inner.git");
        std::fs::create_dir(&inner).unwrap();
        let run = |mut command: Command| {
            let command = command
                .arg("-C")
                .arg(&inner)
                .args(["rev-parse", "--git-dir"]);
            command.output().unwrap().status.success()
        };
        assert!(run(git_command()), "the control finds the repository above");
        assert!(!run(git_command_in(&inner).unwrap()));
        let command = git_command_in(dir.path()).unwrap();
        let removed = command
            .get_envs()
            .any(|pair| pair == ("GIT_COMMON_DIR".as_ref(), None));
        assert!(removed, "{command:?}");
    }

    #[test]
    fn the_text_of_a_command_has_only_its_own_arguments() {
        let args = [
            "-C",
            "/cache/r.git",
            "-c",
            "pack.writeReverseIndex=true",
            "pack-objects",
        ];
        let expected = "git -C /cache/r.git -c pack.writeReverseIndex=true pack-objects";
        assert_eq!(describe(git_command().args(args)), expected);
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            describe(git_command_in(dir.path()).unwrap().args(args)),
            expected
        );
        assert_eq!(
            describe(Command::new("sort").arg("--unique")),
            "sort --unique"
        );
    }
}
