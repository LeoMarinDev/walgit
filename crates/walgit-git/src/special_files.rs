//! The check of `.gitmodules` and `.gitattributes` files that arrive after their tree.
//!
//! `index-pack --fsck-objects` reads such a blob only if the same pack has a tree that
//! names it. With an absent-blob record, the tree can be live a long time before.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use gix::bstr::{BString, ByteSlice};
use gix_hash::ObjectId;

use crate::content_fetch::{IndexPackOptions, blocking, filter, index_pack_with_absent, output};
use crate::remote_access::{base_command, base_command_in};
use crate::{GitError, LocalRepo, check_configuration};

/// Blobs, each with a name that `git` can read as a special name.
pub type SpecialFiles = BTreeSet<(ObjectId, BString)>;

/// Adds the blob if the last component of `path` can be a special name. This permits too
/// many names, and `git` decides: NTFS has short names such as `GITMOD~1`, and HFS
/// ignores some code points.
pub(crate) fn note(files: &mut SpecialFiles, id: ObjectId, path: &[u8]) {
    let name = path.rsplit(|b| *b == b'/').next().unwrap_or(path);
    let ascii: Vec<u8> = name
        .iter()
        .filter(|b| b.is_ascii())
        .map(u8::to_ascii_lowercase)
        .collect();
    let special = [&b"~"[..], b".gitmodules", b".gitattributes"];
    if special.iter().any(|part| ascii.contains_str(part)) {
        files.insert((id, name.into()));
    }
}

/// Lets `index-pack` check the `files`, which `repo` must have. `Some` is its refusal.
/// Without files, this starts no process.
///
/// The work is in a new repository `dir`: a made tree can have the ID of an absent tree,
/// and it must not hide this tree from a walk through `repo`. `owner` keeps the parent of
/// `dir` until the last blocking step ends.
pub(crate) async fn check<T: Send + Sync + 'static>(
    git: &Path,
    dir: &Path,
    owner: &Arc<T>,
    repo: &LocalRepo,
    files: &SpecialFiles,
) -> Result<Option<GitError>, GitError> {
    if files.is_empty() {
        return Ok(None);
    }
    let home = dir.parent().unwrap_or(dir);
    let (owned, old) = (Arc::clone(owner), dir.to_path_buf());
    blocking(move || {
        let _owned = owned;
        match std::fs::remove_dir_all(old) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    })
    .await?;
    check_configuration(dir)?;
    let mut init = base_command(git, home);
    init.args(["init", "--quiet", "--bare", "--template="])
        .arg(format!("--object-format={}", repo.inner.format.as_str()))
        .arg(dir)
        .current_dir(home)
        .kill_on_drop(true);
    output(init, "init").await?;
    let (info, objects) = (dir.join("objects/info"), repo.path().join("objects"));
    let owned = Arc::clone(owner);
    blocking(move || {
        let _owned = owned;
        std::fs::create_dir_all(&info)?;
        let mut line = std::path::absolute(objects)?.into_os_string();
        line.push("\n");
        std::fs::write(info.join("alternates"), line.as_encoded_bytes())?;
        Ok(())
    })
    .await?;

    let command = |args: &[&str]| {
        let mut command = base_command_in(git, home, dir)?;
        command.args(args).current_dir(home).kill_on_drop(true);
        Ok::<_, GitError>(command)
    };
    // One tree for each file. An empty record ends a tree.
    let mut entries = Vec::new();
    for (id, name) in files {
        entries.extend_from_slice(format!("100644 blob {id}\t").as_bytes());
        entries.extend_from_slice(name);
        entries.extend_from_slice(b"\0\0");
    }
    let mktree = command(&["mktree", "-z", "--batch"])?;
    let trees = filter(mktree, "mktree", entries, Stdio::piped()).await?;

    // Without `--local`: it leaves out a made tree that is also live, and gives no error.
    let pack = dir.join("trees.pack");
    let out = tokio::fs::File::create(&pack).await?.into_std().await;
    let objects = command(&["pack-objects", "--quiet", "--stdout"])?;
    filter(objects, "pack-objects", trees, out.into()).await?;

    let opts = IndexPackOptions {
        fsck: true,
        thin: false,
    };
    match index_pack_with_absent(git, dir, &pack, opts).await {
        Ok(_) => Ok(None),
        Err(e @ GitError::Subprocess { .. }) => Ok(Some(e)),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ObjectFormat, RepoId};

    const BAD: &str = "[submodule \"../../x\"]\n\tpath = x\n\turl = https://example.invalid/x\n";
    const GOOD: &str = "[submodule \"x\"]\n\tpath = x\n\turl = https://example.invalid/x\n";

    #[test]
    fn each_form_of_a_special_name_counts() {
        let id = ObjectId::null(gix_hash::Kind::Sha1);
        let named = |path: &str| {
            let mut files = SpecialFiles::new();
            note(&mut files, id, path.as_bytes());
            files.into_iter().map(|(_, name)| name).next()
        };
        for (path, name) in [
            (".gitmodules", ".gitmodules"),
            ("d/.GitAttributes", ".GitAttributes"),
            ("GITMOD~1", "GITMOD~1"),
            ("d/e/~1000000", "~1000000"),
            ("a\\.gitmodules", "a\\.gitmodules"),
            (".gitmodules::$DATA", ".gitmodules::$DATA"),
            (".git\u{200c}modules", ".git\u{200c}modules"),
        ] {
            assert_eq!(named(path), Some(name.into()), "{path}");
        }
        for path in ["a.txt", ".git", "gitmodules", ".gitmodules/a.txt"] {
            assert_eq!(named(path), None, "{path}");
        }
    }

    /// `git` reads each file through the alternate, and the tree of the file is live.
    #[tokio::test]
    async fn a_file_without_its_tree_gets_the_check() -> Result<(), Box<dyn std::error::Error>> {
        let long = format!("*.txt {}\n", "a".repeat(3000));
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let root = tempfile::tempdir()?;
            let owner = Arc::new(());
            let repo = LocalRepo::init(root.path(), &RepoId::new("o", "r")?, format)?;
            let git = Path::new("git");
            let dir = root.path().join("check.git");
            let run = |args: &[&str]| {
                let mut command = base_command(git, root.path());
                command.arg("--git-dir").arg(repo.path()).args(args);
                command
            };
            for (name, text, error) in [
                (".gitmodules", BAD, Some("gitmodulesName")),
                ("GITMOD~1", BAD, Some("gitmodulesName")),
                (".gitattributes", &long, Some("gitattributesLineLength")),
                (".gitmodules", GOOD, None),
                ("a~1", BAD, None),
            ] {
                let input = text.as_bytes().to_vec();
                let write = run(&["hash-object", "-w", "--stdin"]);
                let id = filter(write, "hash-object", input, Stdio::piped()).await?;
                let id = ObjectId::from_hex(id.trim_ascii())?;
                let entry = format!("100644 blob {id}\t{name}\n").into_bytes();
                filter(run(&["mktree"]), "mktree", entry, Stdio::piped()).await?;

                let files = SpecialFiles::from([(id, name.into())]);
                let refusal = check(git, &dir, &owner, &repo, &files).await?;
                let text = refusal.map(|e| e.to_string());
                assert_eq!(text.is_some(), error.is_some(), "{name}: {text:?}");
                if let (Some(text), Some(error)) = (text, error) {
                    assert!(text.contains(&format!("{id}: {error}")), "{text}");
                }
            }
            // The content is correct with the first name and bad with the second one.
            let write = run(&["hash-object", "-w", "--stdin"]);
            let input = BAD.as_bytes().to_vec();
            let id = filter(write, "hash-object", input, Stdio::piped()).await?;
            let id = ObjectId::from_hex(id.trim_ascii())?;
            let names = [".gitattributes", ".gitmodules"];
            let files = SpecialFiles::from(names.map(|name| (id, name.into())));
            let refusal = check(git, &dir, &owner, &repo, &files).await?;
            let text = refusal.map(|e| e.to_string()).unwrap_or_default();
            assert!(text.contains(&format!("{id}: gitmodulesName")), "{text}");

            let absent = Path::new("/absent/git");
            let none = SpecialFiles::new();
            assert!(check(absent, &dir, &owner, &repo, &none).await?.is_none());
        }
        Ok(())
    }
}
