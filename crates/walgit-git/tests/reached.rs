// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::string_slice, clippy::unwrap_used)]

//! The walk from the tips: "not reached" only without an error.

mod common;

use common::{SourceRepo, oid, run_git};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use walgit_git::gix_hash::{self, ObjectId};
use walgit_git::reached::{LocalObjects, reached, verified_graph};
use walgit_git::stop::stoppable;
use walgit_git::{GitError, LocalRepo, ObjectFormat, RepoId};
use walgit_proto::v1::{PackKind, PackRef};

/// A bare repository at the place that the server uses, with one pack.
struct Bare {
    root: tempfile::TempDir,
    packs: Vec<PackRef>,
}

impl Bare {
    fn new(source: &SourceRepo) -> Self {
        let root = tempfile::TempDir::new().unwrap();
        let bare = Bare {
            root,
            packs: Vec::new(),
        };
        let (from, to) = (source.dir.to_str().unwrap(), bare.path());
        let to = to.to_str().unwrap();
        run_git(&source.dir, &["clone", "-q", "--mirror", from, to]);
        run_git(&bare.path(), &["repack", "-adq"]);
        let packs = bare.files("pack").into_iter().map(|p| PackRef {
            checksum: p.file_stem().unwrap().to_str().unwrap()[5..].into(),
            ..Default::default()
        });
        Bare {
            packs: packs.collect(),
            root: bare.root,
        }
    }

    fn path(&self) -> PathBuf {
        self.root.path().join("o/r.git")
    }

    fn files(&self, extension: &str) -> Vec<PathBuf> {
        let dir = std::fs::read_dir(self.path().join("objects/pack")).unwrap();
        let paths = dir.map(|e| e.unwrap().path());
        paths
            .filter(|p| p.extension().is_some_and(|e| e == extension))
            .collect()
    }

    /// The number of reached commits. Each call opens the repository again.
    async fn ask(&self, tips: &[&str], given: &[&str]) -> Result<usize, GitError> {
        self.ask_until(tips, given, None).await
    }

    async fn ask_until(
        &self,
        tips: &[&str],
        given: &[&str],
        deadline: Option<Instant>,
    ) -> Result<usize, GitError> {
        let id = RepoId::new("o", "r")?;
        let repo = LocalRepo::open(self.root.path(), &id)?.unwrap();
        let packs = self.packs.clone();
        let tips: Vec<_> = tips.iter().map(|id| oid(id)).collect();
        let given: Vec<_> = given.iter().map(|id| oid(id)).collect();
        stoppable(deadline, move |stop| {
            let objects = LocalObjects::new(&repo, &packs)?;
            let graph = verified_graph(&repo.path().join("objects"));
            Ok(reached(&objects, graph.as_ref(), &tips, &given, stop)?.len())
        })
        .await
    }
}

fn source(format: &str) -> (SourceRepo, Vec<String>) {
    let source = SourceRepo::empty(format);
    let commit = |i: u64| {
        std::fs::write(source.dir.join("f"), i.to_string()).unwrap();
        // The older commits have the later dates, as with a wrong clock.
        source.commit_all_at(1_700_000_000 - i, "c")
    };
    let commits = (0..10).map(commit).collect();
    (source, commits)
}

fn overwrite(path: &Path, bytes: &[u8]) {
    std::fs::remove_file(path).unwrap();
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn reached_and_absent() {
    for format in ["sha1", "sha256"] {
        let (source, c) = source(format);
        let tag = source.annotated_tag("v1", &c[4]);
        let tree = source.rev("HEAD^{tree}");
        run_git(&source.dir, &["replace", &c[5], &c[0]]);
        let bare = Bare::new(&source);
        // `gix` reads this key the other way round: only `false` loads the replacement refs.
        run_git(&bare.path(), &["config", "core.useReplaceRefs", "false"]);
        let absent = "1".repeat(c[0].len());
        let tip = c[9].as_str();
        for graph in [false, true] {
            if graph {
                run_git(&bare.path(), &["commit-graph", "write", "--reachable"]);
            }
            assert_eq!(bare.ask(&[tip], &[tip, &c[1]]).await.unwrap(), 2);
            assert_eq!(bare.ask(&[tip], &[&absent, &tag, &tree]).await.unwrap(), 0);
            assert_eq!(bare.ask(&[&tag], &[&c[4], &c[5]]).await.unwrap(), 1);
            assert_eq!(bare.ask(&[&tree], &[&c[0]]).await.unwrap(), 0);
            assert_eq!(bare.ask(&[&tag], &[&tag]).await.unwrap(), 0);
            assert_eq!(bare.ask(&[&tree], &[&tree]).await.unwrap(), 0);
            assert_eq!(bare.ask(&[], &[&c[0]]).await.unwrap(), 0);
            bare.ask(&[&absent], &[&c[0]]).await.unwrap_err();
        }
        // A damaged commit-graph is only a slower walk.
        let graph = bare.path().join("objects/info/commit-graph");
        let mut bytes = std::fs::read(&graph).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        overwrite(&graph, &bytes);
        assert_eq!(bare.ask(&[tip], &[&c[1]]).await.unwrap(), 1);
        // The same for a graph that says that `c[5]` has no parent.
        run_git(&bare.path(), &["commit-graph", "write", "--reachable"]);
        let mut bytes = std::fs::read(&graph).unwrap();
        let table = bytes.windows(4).position(|w| w == b"CDAT").unwrap() + 4;
        let data = u64::from_be_bytes(bytes[table..table + 8].try_into().unwrap());
        let row = c.iter().filter(|id| **id < c[5]).count();
        let width = c[0].len() / 2;
        let parent = usize::try_from(data).unwrap() + row * (width + 16) + width;
        bytes[parent..parent + 4].copy_from_slice(&0x7000_0000_u32.to_be_bytes());
        overwrite(&graph, &bytes);
        assert_eq!(bare.ask(&[tip], &[&c[1]]).await.unwrap(), 1);
    }
}

#[tokio::test]
async fn an_absent_history_pack_is_damage_without_its_sources() {
    let (source, c) = source("sha1");
    let mut bare = Bare::new(&source);
    let absent = "1".repeat(40);
    bare.packs.push(PackRef {
        checksum: "2".repeat(40),
        kind: PackKind::History as i32,
        derived_from: bare.packs[0].checksum.clone(),
        ..Default::default()
    });
    assert_eq!(bare.ask(&[&c[9]], &[&absent]).await.unwrap(), 0);
    bare.packs[1].derived_from.clear();
    bare.ask(&[&c[9]], &[&absent]).await.unwrap_err();
}

#[tokio::test]
async fn a_malformed_date_does_not_hide_the_parents() {
    let (source, c) = source("sha1");
    let bare = Bare::new(&source);
    let (tree, tip) = (source.rev("HEAD^{tree}"), &c[9]);
    let write = |lines: &str| {
        let dir = bare.path();
        let args = ["--git-dir", dir.to_str().unwrap(), "hash-object", "-w"];
        let args = [&args[..], &["-t", "commit", "--literally", "--stdin"]].concat();
        let body = format!("tree {tree}\nparent {tip}\n{lines}\n\nbad\n");
        let id = source.git_with_input(&args, &body);
        String::from_utf8(id).unwrap().trim().to_owned()
    };
    for lines in ["author broken", "author t <t@t> 1 +0000\ncommitter broken"] {
        let id = write(lines);
        assert_eq!(bare.ask(&[&id], &[&c[1]]).await.unwrap(), 1, "{lines}");
    }
    let id = write("parent broken\nauthor t <t@t> 1 +0000");
    bare.ask(&[&id], &[&c[1]]).await.unwrap_err();
}

#[tokio::test]
async fn needs_only_commits() {
    let (source, c) = source("sha1");
    let pack = source.pack_ids(&c);
    let (_root, repo) = common::store_of(ObjectFormat::Sha1, pack).await;
    let list = |ids: &[String]| ids.iter().map(|id| oid(id)).collect::<Vec<_>>();
    let packs: Vec<PackRef> = Vec::new();
    let (tips, given) = (list(&c[9..]), list(&c));
    let found = stoppable(None, move |stop| {
        let objects = LocalObjects::new(&repo, &packs)?;
        reached(&objects, None, &tips, &given, stop)
    });
    assert_eq!(found.await.unwrap().len(), 10);
}

#[tokio::test]
async fn damage_is_an_error() {
    let (source, c) = source("sha1");
    let absent = "1".repeat(40);
    let (tip, old) = (c[9].as_str(), c[1].as_str());

    for bytes in [&b"garbage"[..], &[]] {
        let bare = Bare::new(&source);
        overwrite(&bare.files("idx")[0], bytes);
        bare.ask(&[tip], &[old]).await.unwrap_err();
        bare.ask(&[tip], &[&absent]).await.unwrap_err();
    }
    // One wrong ID in the table of the index hides one commit.
    let bare = Bare::new(&source);
    let index = &bare.files("idx")[0];
    let mut bytes = std::fs::read(index).unwrap();
    let id = oid(old);
    let place = bytes.windows(20).position(|w| w == id.as_bytes()).unwrap();
    bytes[place + 19] ^= 1;
    overwrite(index, &bytes);
    bare.ask(&[tip], &[old]).await.unwrap_err();

    let bare = Bare::new(&source);
    std::fs::remove_file(&bare.files("pack")[0]).unwrap();
    bare.ask(&[tip], &[old]).await.unwrap_err();
    std::fs::remove_file(&bare.files("idx")[0]).unwrap();
    bare.ask(&[tip], &[old]).await.unwrap_err();

    // A loose parent that is absent, then damaged.
    let bare = Bare::new(&source);
    let pack = bare.files("pack")[0].clone();
    let aside = bare.root.path().join("aside.pack");
    std::fs::rename(&pack, &aside).unwrap();
    std::fs::remove_file(&bare.files("idx")[0]).unwrap();
    let unpack = format!("git unpack-objects -q <{}", aside.display());
    let status = std::process::Command::new("sh")
        .current_dir(bare.path())
        .args(["-c", &unpack])
        .status();
    assert!(status.unwrap().success());
    let bare = Bare {
        packs: Vec::new(),
        root: bare.root,
    };
    assert_eq!(bare.ask(&[tip], &[old]).await.unwrap(), 1);
    let parent = bare
        .path()
        .join("objects")
        .join(&c[5][..2])
        .join(&c[5][2..]);
    let root = bare.path().join("objects").join(&c[0][..2]);
    // A good commit without a parent, but not the one that the path names.
    overwrite(&parent, &std::fs::read(root.join(&c[0][2..])).unwrap());
    bare.ask(&[tip], &[old]).await.unwrap_err();
    overwrite(&parent, b"garbage");
    bare.ask(&[tip], &[old]).await.unwrap_err();
    bare.ask(&[tip], &[&c[5]]).await.unwrap_err();
    std::fs::remove_file(&parent).unwrap();
    let missing = bare.ask(&[tip], &[old]).await.unwrap_err();
    assert!(matches!(missing, GitError::MissingObject { oid } if oid == c[5]));
}

#[tokio::test]
async fn time_limit_is_an_error() {
    let (source, c) = source("sha1");
    let bare = Bare::new(&source);
    let past = Instant::now().checked_sub(Duration::from_secs(1));
    let late = bare.ask_until(&[&c[9]], &[&c[1]], past).await;
    assert!(matches!(late, Err(GitError::TimeLimit)));
}

/// Reports each read, and waits in the read of `at`.
struct Paused<'a> {
    objects: LocalObjects<'a>,
    at: ObjectId,
    reads: UnboundedSender<ObjectId>,
    go_on: std::sync::mpsc::Receiver<()>,
}

impl gix_object::Find for Paused<'_> {
    fn try_find<'b>(
        &self,
        id: &gix_hash::oid,
        buffer: &'b mut Vec<u8>,
    ) -> Result<Option<gix_object::Data<'b>>, gix_object::find::Error> {
        self.reads.send(id.to_owned())?;
        if self.at.as_ref() == id {
            self.go_on.recv()?;
        }
        self.objects.try_find(id, buffer)
    }
}

impl gix_object::FindHeader for Paused<'_> {
    fn try_header(
        &self,
        id: &gix_hash::oid,
    ) -> Result<Option<gix_object::Header>, gix_object::find::Error> {
        self.objects.try_header(id)
    }
}

#[tokio::test]
async fn a_walk_without_a_caller_ends_at_the_next_commit() {
    let (source, c) = source("sha1");
    let bare = Bare::new(&source);
    let id = RepoId::new("o", "r").unwrap();
    let repo = LocalRepo::open(bare.root.path(), &id).unwrap().unwrap();
    let (tips, given, at) = ([oid(&c[9])], [oid(&c[0])], oid(&c[8]));
    let (reads, mut seen) = unbounded_channel();
    let (release, go_on) = std::sync::mpsc::channel();
    let walk = stoppable(None, move |stop| {
        let objects = Paused {
            objects: LocalObjects::new(&repo, &[])?,
            at,
            reads,
            go_on,
        };
        reached(&objects, None, &tips, &given, stop)
    });
    let paused = async { while seen.recv().await != Some(at) {} };
    // The end of this statement drops the walk, but not its thread.
    tokio::select! {
        _ = walk => panic!("the walk did not wait"),
        () = paused => {}
    }
    release.send(()).unwrap();
    assert_eq!(seen.recv().await, None, "a read after the drop");
}
