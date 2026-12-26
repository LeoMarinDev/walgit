//! The start of each `git` process.

use std::ffi::OsStr;
use std::process::Command;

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

/// `git` from `PATH`. It starts no hook.
///
/// The argument wins over the configuration of the repository and over the
/// `GIT_CONFIG_*` variables of the host, which some callers replace.
pub fn git_command() -> Command {
    git_program("git")
}

/// [`git_command`] for a program at another path.
pub(crate) fn git_program(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use std::path::Path;
    use std::process::Command;

    use super::{HOOK_EVENTS, git_command};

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
}
