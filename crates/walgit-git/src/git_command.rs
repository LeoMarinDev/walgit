//! The start of each `git` process.

use std::ffi::OsStr;
use std::process::Command;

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
    command
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::git_command;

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
}
