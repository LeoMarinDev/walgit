// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! `content_fetch` against the real `git-upload-pack`: a script in place of `ssh`
//! starts it for a bare repository on this machine.

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{History, SourceRepo, cursor, fresh_bare, oid, pack_object_types, run_git};
use tempfile::TempDir;
use tokio::time::{Instant, timeout};
use walgit_git::content_fetch::{
    FetchError, IndexPackOptions, Scratch, Watch, index_pack_with_absent,
};
use walgit_git::content_rule::missing_contents;
use walgit_git::live_packs::LivePack;
use walgit_git::remote_access::{Credential, OpenRemote, RemoteAccess, RemoteUrl};
use walgit_git::stop::StopSignal;
use walgit_git::{
    AbsentMode, AbsentSet, GitError, IngestOptions, LocalRepo, ObjectFormat, ObjectId, RepoId,
    gix_hash,
};

/// Starts the command of the last argument, as the server side of `ssh` does.
const SERVE: &str = "for last; do :; done\nexec sh -c \"$last\"\n";

/// An executable shell script. The first line lets this function start it without effect.
fn script(dir: &Path, name: &str, text: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(
        &path,
        format!("#!/bin/sh\n[ \"$1\" = probe ] && exit 0\n{text}"),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = std::process::Command::new(&path).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
    path
}

/// The commits `c1` to `c3` of [`History`]; `c4` sets `a.txt` back to `a1`, and `c5`
/// edits it. The remote has all of them.
struct Fixture {
    h: History,
    c4: String,
    c5: String,
    remote: PathBuf,
    store: LocalRepo,
    git: PathBuf,
    ssh: PathBuf,
    dir: TempDir,
}

impl Fixture {
    fn new(format: &str) -> Self {
        let h = History::new(format);
        std::fs::write(h.src.dir.join("a.txt"), "a one\n").unwrap();
        let c4 = h.src.commit_all_at(1_700_000_004, "four");
        std::fs::write(h.src.dir.join("a.txt"), "a one, edited\n").unwrap();
        let c5 = h.src.commit_all_at(1_700_000_005, "five");
        let dir = TempDir::new().unwrap();
        let remote = dir.path().join("remote.git");
        let (from, to) = (h.src.dir.to_str().unwrap(), remote.to_str().unwrap());
        run_git(dir.path(), &["clone", "-q", "--mirror", from, to]);
        for key in ["uploadpack.allowFilter", "uploadpack.allowAnySHA1InWant"] {
            run_git(&remote, &["config", key, "true"]);
        }
        let object_format = match format {
            "sha1" => ObjectFormat::Sha1,
            _ => ObjectFormat::Sha256,
        };
        let id = RepoId::new("acme", "store").unwrap();
        Self {
            store: LocalRepo::init(&dir.path().join("store"), &id, object_format).unwrap(),
            ssh: script(dir.path(), "client", SERVE),
            git: "git".into(),
            h,
            c4,
            c5,
            remote,
            dir,
        }
    }

    /// Puts a pack with exactly these objects into the store.
    async fn live(&self, ids: &[String]) -> LivePack {
        let opts = IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        };
        let pack = cursor(self.h.src.pack_ids(ids));
        let pack = self.store.ingest_pack(pack, opts).await.unwrap().unwrap();
        LivePack {
            checksum: pack.checksum,
            pack: pack.pack_path,
            idx: pack.idx_path,
        }
    }

    async fn scratch(&self) -> Arc<Scratch> {
        let format = match self.h.c1.len() {
            40 => gix_hash::Kind::Sha1,
            _ => gix_hash::Kind::Sha256,
        };
        let id = RepoId::new("acme", "store").unwrap();
        Scratch::create(&self.dir.path().join("fetches"), &self.git, &id, format)
            .await
            .unwrap()
    }

    async fn access(&self) -> RemoteAccess {
        // Not a key. The script in place of `ssh` never reads it.
        let text = uuid::Uuid::new_v4().simple().to_string();
        let credential = Credential::SshKey {
            private_key: format!("-----BEGIN TEST KEY-----\n{text}\n-----END TEST KEY-----"),
            known_hosts: format!("localhost {text}\n"),
        };
        let url = format!("ssh://git@localhost:2222{}", self.remote.display());
        RemoteAccess::open(OpenRemote {
            url: &RemoteUrl::parse(&url).unwrap(),
            credential: &credential,
            private_hosts: &["localhost".to_owned()],
            parent: &self.dir.path().join("access"),
            git: &self.git,
            ssh: &self.ssh,
            deadline: watch().deadline,
        })
        .await
        .unwrap()
    }
}

fn watch() -> Watch<'static> {
    Watch {
        deadline: Instant::now() + Duration::from_secs(30),
        max_bytes: 1 << 30,
        stop: &|| false,
    }
}

async fn history(
    scratch: &Arc<Scratch>,
    access: &RemoteAccess,
    haves: &[ObjectId],
    tips: &[ObjectId],
) -> Result<Vec<ObjectId>, FetchError> {
    scratch.fetch_history(access, haves, tips, &watch()).await
}

async fn contents(
    scratch: &Arc<Scratch>,
    access: &RemoteAccess,
    ids: &AbsentSet,
) -> Result<(), FetchError> {
    scratch.fetch_contents(access, ids, &watch()).await
}

fn set(ids: &[&str]) -> AbsentSet {
    AbsentSet::from_unsorted(ids.iter().map(|id| oid(id)).collect())
}

/// The ID and the type of each object in the repository and its alternates.
fn objects(git_dir: &Path) -> BTreeMap<String, String> {
    let out = std::process::Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["cat-file", "--batch-all-objects"])
        .arg("--batch-check=%(objectname) %(objecttype)")
        .env("GIT_NO_LAZY_FETCH", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|line| line.split_once(' ').unwrap())
        .map(|(id, kind)| (id.to_owned(), kind.to_owned()))
        .collect()
}

fn sorted(ids: &[String]) -> Vec<String> {
    let mut ids = ids.to_vec();
    ids.sort();
    ids
}

/// The packs that `git fetch` made.
fn received(scratch: &Scratch) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(scratch.fetch_dir().join("objects/pack")).unwrap();
    let paths = entries.map(|entry| entry.unwrap().path());
    paths
        .filter(|path| path.extension().is_some_and(|ext| ext == "pack"))
        .collect()
}

/// Its drop notes whether the file exists at that time.
struct Guard(PathBuf, Arc<AtomicBool>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.1.store(self.0.exists(), Ordering::SeqCst);
    }
}

#[tokio::test]
async fn the_links_show_only_the_named_packs_and_keep_their_data() {
    let f = Fixture::new("sha1");
    let scratch = f.scratch().await;
    let first = f.h.src.reachable(&f.h.c1);
    let mut rest = f.h.src.reachable(&f.h.c3);
    rest.retain(|id| !first.contains(id));
    let (one, two) = (f.live(&first).await, f.live(&rest).await);
    let known = || -> Vec<String> { objects(&scratch.fetch_dir()).into_keys().collect() };

    let link = scratch.fetch_dir().with_file_name("live").join("pack");
    let link = link.join(one.idx.file_name().unwrap());
    let linked = Arc::new(AtomicBool::new(false));
    let files = [one.pack.clone(), one.idx.clone()];
    let guard = Guard(link, Arc::clone(&linked));
    scratch.link_live(vec![one], guard).await.unwrap();
    assert!(linked.load(Ordering::SeqCst), "the guard ended too early");
    for file in &files {
        std::fs::remove_file(file).unwrap();
    }
    assert_eq!(known(), sorted(&first));

    // A store can have a symlink in place of a file, and its target can be relative.
    let shown = f.dir.path().join("shown");
    std::fs::create_dir(&shown).unwrap();
    let symlink = |file: &Path| {
        let link = shown.join(file.file_name().unwrap());
        let target = Path::new("..").join(file.strip_prefix(f.dir.path()).unwrap());
        std::os::unix::fs::symlink(target, &link).unwrap();
        link
    };
    let (checksum, links) = (two.checksum, [symlink(&two.pack), symlink(&two.idx)]);
    let two = || {
        let [pack, idx] = links.clone();
        LivePack {
            checksum,
            pack,
            idx,
        }
    };
    let both = vec![f.live(&first).await, two()];
    scratch.link_live(both, ()).await.unwrap();
    assert_eq!(known(), sorted(&f.h.src.reachable(&f.h.c3)));

    // The next call replaces the links.
    scratch.link_live(vec![two()], ()).await.unwrap();
    std::fs::remove_dir_all(&shown).unwrap();
    assert_eq!(known(), sorted(&rest));
}

#[tokio::test]
async fn the_first_step_gets_the_history_without_contents() {
    for format in ["sha1", "sha256"] {
        let f = Fixture::new(format);
        let live = f.live(&f.h.src.reachable(&f.h.c3)).await;
        let scratch = f.scratch().await;
        scratch.link_live(vec![live], ()).await.unwrap();
        let access = f.access().await;
        let haves = [oid(&f.h.c3)];

        let tips = [oid(&f.h.c3), oid(&f.c5)];
        assert_eq!(
            history(&scratch, &access, &haves, &tips).await.unwrap(),
            [oid(&f.c5)]
        );
        let packs = received(&scratch);
        assert_eq!(packs.len(), 1, "{packs:?}");
        if format == "sha1" {
            // Blobs, commits, trees and tags.
            let pack = std::fs::read(&packs[0]).unwrap();
            assert_eq!(pack_object_types(&pack), (0, 2, 2, 0));
        }
        scratch
            .check_no_contents(&AbsentSet::default())
            .await
            .unwrap();

        // The contents of an earlier attempt are not an answer to the first step.
        let edited = f.h.src.rev(&format!("{}:a.txt", f.c5));
        let ids = set(&[&edited]);
        contents(&scratch, &access, &ids).await.unwrap();
        assert_eq!(objects(&scratch.fetch_dir())[&edited], "blob");
        assert_eq!(
            history(&scratch, &access, &haves, &tips).await.unwrap(),
            Vec::<ObjectId>::new()
        );
        scratch
            .check_no_contents(&AbsentSet::default())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_remote_that_ignores_the_filter_is_found() {
    let f = Fixture::new("sha1");
    run_git(&f.remote, &["config", "uploadpack.allowFilter", "false"]);
    let scratch = f.scratch().await;
    let access = f.access().await;
    let tips = [oid(&f.h.c3)];
    assert_eq!(history(&scratch, &access, &[], &tips).await.unwrap(), tips);
    let found = scratch.check_no_contents(&AbsentSet::default()).await;
    assert!(
        matches!(found, Err(FetchError::FilterUnsupported)),
        "{found:?}"
    );
}

#[tokio::test]
async fn the_remote_learns_no_private_id() {
    let mut f = Fixture::new("sha1");
    let src = &f.h.src;
    run_git(&src.dir, &["checkout", "-q", "--detach", &f.h.c3]);
    std::fs::write(src.dir.join("private.txt"), "private\n").unwrap();
    let private = src.commit_all_at(1_700_000_006, "private");
    let trace = f.dir.path().join("trace");
    let text = format!(
        "export GIT_TRACE='{0}' GIT_TRACE_PACKET='{0}'\nexec git \"$@\"\n",
        trace.display()
    );
    f.git = script(f.dir.path(), "traced", &text);

    let mut ids = f.h.src.reachable(&private);
    ids.retain(|id| ![&f.h.a1, &f.h.a2, &f.h.old1].contains(&id));
    let live = f.live(&ids).await;
    let scratch = f.scratch().await;
    scratch.link_live(vec![live], ()).await.unwrap();
    // `git` sends the refs of an alternate that is a repository, if no setting stops it.
    run_git(
        f.store.path(),
        &["update-ref", "refs/heads/private", &private],
    );
    let alternates = scratch.fetch_dir().join("objects/info/alternates");
    let mut text = std::fs::read_to_string(&alternates).unwrap();
    text.push_str(f.store.path().join("objects").to_str().unwrap());
    std::fs::write(&alternates, text + "\n").unwrap();
    // The IDs of the `have` lines and of the `want` lines that `git fetch` sent.
    let sent = || {
        let text = std::fs::read_to_string(&trace).unwrap();
        std::fs::remove_file(&trace).unwrap();
        assert!(!text.contains(&private), "{text}");
        // The caller names each ID, so `git` needs no list of the refs. It starts no
        // housekeeping in the private directory.
        for command in ["command=ls-refs", "git maintenance", "git gc"] {
            assert!(!text.contains(command), "{text}");
        }
        assert!(!scratch.fetch_dir().join("FETCH_HEAD").exists());
        ["fetch> have ", "fetch> want "].map(|start| {
            let ids = text.lines().filter_map(|line| line.split_once(start));
            ids.map(|(_, id)| id.trim().to_owned())
                .collect::<Vec<String>>()
        })
    };
    let access = f.access().await;
    let _ = std::fs::remove_file(&trace);

    // The caller can name an ID that no pack has. It is not a `have` line.
    let haves = [oid(&f.h.c2), oid(&"7".repeat(40)), oid(&f.h.c3)];
    assert_eq!(
        history(&scratch, &access, &haves, &[oid(&f.c4)])
            .await
            .unwrap(),
        [oid(&f.c4)]
    );
    let [have, want] = sent();
    assert!(have.contains(&f.h.c3), "{have:?}");
    assert_eq!(want, [f.c4.as_str()]);
    let refs = || {
        let format = "--format=%(refname) %(objectname)";
        run_git(&scratch.fetch_dir(), &["for-each-ref", format])
    };
    let expected = format!("refs/have/0 {}\nrefs/have/1 {}\n", f.h.c2, f.h.c3);
    assert_eq!(refs(), expected);

    let ids = set(&[&f.h.a1, &f.h.a2]);
    contents(&scratch, &access, &ids).await.unwrap();
    let [have, want] = sent();
    assert_eq!(have, [""; 0]);
    assert_eq!(sorted(&want), sorted(&[f.h.a1.clone(), f.h.a2.clone()]));

    // Nothing to get: no connection.
    contents(&scratch, &access, &AbsentSet::default())
        .await
        .unwrap();
    assert!(!trace.exists());

    // A later call replaces the refs of the earlier call.
    history(&scratch, &access, &haves[..1], &[oid(&f.c5)])
        .await
        .unwrap();
    assert_eq!(refs(), format!("refs/have/0 {}\n", f.h.c2));
}

#[tokio::test]
async fn a_refused_content_is_an_error() {
    let mut f = Fixture::new("sha1");
    // Protocol v0 permits only the IDs of refs, without another setting.
    let text = format!("unset GIT_PROTOCOL\n{SERVE}");
    f.ssh = script(f.dir.path(), "old-client", &text);
    let key = "uploadpack.allowAnySHA1InWant";
    run_git(&f.remote, &["config", key, "false"]);
    run_git(&f.remote, &["update-ref", "refs/heads/three", &f.h.c3]);
    let scratch = f.scratch().await;
    let access = f.access().await;
    let tips = [oid(&f.h.c3)];
    assert_eq!(history(&scratch, &access, &[], &tips).await.unwrap(), tips);
    let ids = set(&[&f.h.b3]);
    let result = contents(&scratch, &access, &ids).await;
    assert!(
        matches!(&result, Err(FetchError::Remote(e)) if e.code() == "remote_failed"),
        "{result:?}"
    );
    assert!(!objects(&scratch.fetch_dir()).contains_key(&f.h.b3));
}

#[tokio::test]
async fn each_step_has_the_limits_of_the_caller() {
    let f = Fixture::new("sha1");
    let scratch = f.scratch().await;
    let access = f.access().await;
    let tips = [oid(&f.h.c3)];
    let ids = set(&[&f.h.a3, &f.h.b3, &f.h.x1]);
    let small = || Watch {
        max_bytes: 1,
        ..watch()
    };
    let stopped = || Watch {
        stop: &|| true,
        ..watch()
    };

    let end = scratch.fetch_history(&access, &[], &tips, &stopped()).await;
    assert!(matches!(end, Err(FetchError::Interrupted)), "{end:?}");
    let end = scratch.fetch_history(&access, &[], &tips, &small()).await;
    assert!(matches!(end, Err(FetchError::TooLarge)), "{end:?}");
    history(&scratch, &access, &[], &tips).await.unwrap();

    let end = scratch.fetch_contents(&access, &ids, &stopped()).await;
    assert!(matches!(end, Err(FetchError::Interrupted)), "{end:?}");
    let end = scratch.fetch_contents(&access, &ids, &small()).await;
    assert!(matches!(end, Err(FetchError::TooLarge)), "{end:?}");
    contents(&scratch, &access, &ids).await.unwrap();

    let end = scratch.join(&ids, &[], true, &stopped()).await;
    assert!(matches!(end, Err(FetchError::Interrupted)));
    let end = scratch.join(&ids, &[], true, &small()).await;
    assert!(matches!(end, Err(FetchError::TooLarge)));
    let (_, pack) = scratch.join(&ids, &[], true, &watch()).await.unwrap();
    assert!(pack.is_some());
}

async fn walk(repo: &LocalRepo, tip: &str) -> Result<AbsentSet, GitError> {
    repo.check_connectivity_with_async(vec![oid(tip)], true, AbsentMode::Collect, None)
        .await
}

/// The walk names an absent tree in `MissingObject` and an absent commit in the error of
/// the commit iterator.
fn names(result: &Result<AbsentSet, GitError>, id: &str) -> bool {
    matches!(result, Err(e) if e.to_string().contains(id))
}

#[tokio::test]
async fn the_walk_finds_each_absent_object() {
    let f = Fixture::new("sha1");
    let tree = f.h.src.rev(&format!("{}:dir", f.h.c3));
    for absent in [&tree, &f.h.c2] {
        let (_root, repo) = f.h.store(&[absent]).await;
        let result = walk(&repo, &f.h.c3).await;
        assert!(names(&result, absent), "{result:?}");
    }

    let scratch = f.scratch().await;
    let access = f.access().await;
    history(&scratch, &access, &[], &[oid(&f.h.c3)])
        .await
        .unwrap();
    let ids = set(&[&f.h.a3, &f.h.b3, &f.h.x1]);
    contents(&scratch, &access, &ids).await.unwrap();
    // The caller does not name b3, so it stays out of the joined pack.
    let named = set(&[&f.h.a3, &f.h.x1]);
    let (repo, pack) = scratch.join(&named, &[], true, &watch()).await.unwrap();
    assert!(pack.is_some());
    let absent = walk(&repo, &f.h.c3).await.unwrap();
    assert_eq!(absent, set(&[&f.h.a1, &f.h.a2, &f.h.old1, &f.h.b3]));
    let missing = missing_contents(repo.path(), &ids, &StopSignal::never()).unwrap();
    assert_eq!(missing, set(&[&f.h.b3]));
}

#[tokio::test]
async fn the_joined_pack_has_only_new_objects() {
    let f = Fixture::new("sha1");
    let first = f.h.src.reachable(&f.h.c1);
    let live = f.live(&first).await;
    let scratch = f.scratch().await;
    scratch.link_live(vec![live], ()).await.unwrap();
    let present = [oid(&f.h.c1)];

    // Nothing is new.
    let empty = AbsentSet::default();
    let joined = scratch.join(&empty, &present, true, &watch()).await;
    let (repo, pack) = joined.unwrap();
    assert!(pack.is_none());
    assert_eq!(walk(&repo, &f.h.c1).await.unwrap(), empty);

    let access = f.access().await;
    history(&scratch, &access, &present, &[oid(&f.h.c3)])
        .await
        .unwrap();
    let ids = set(&[&f.h.a3, &f.h.b3]);
    contents(&scratch, &access, &ids).await.unwrap();
    // The second call replaces the repository of the first call.
    let joined = scratch.join(&ids, &present, true, &watch()).await;
    let (repo, pack) = joined.unwrap();
    let pack = pack.unwrap();
    let bytes = std::fs::read(&pack.pack_path).unwrap();
    assert_eq!(pack_object_types(&bytes), (2, 2, 2, 0));
    assert_eq!(pack.object_count, 6);
    assert_eq!(pack.pack_size, bytes.len() as u64);
    assert_eq!(
        pack.idx_size,
        std::fs::metadata(&pack.idx_path).unwrap().len()
    );
    let name = format!("pack-{}.pack", pack.checksum);
    assert_eq!(pack.pack_path.file_name().unwrap(), name.as_str());
    assert!(pack.pack_path.starts_with(repo.path()));
    // The walk stops at the present ref, so it does not name a blob before it.
    assert_eq!(walk(&repo, &f.h.c3).await.unwrap(), set(&[&f.h.a2]));
    let refs = run_git(repo.path(), &["for-each-ref", "--format=%(refname)"]);
    assert_eq!(refs, "refs/present/0\n");

    // Nothing of the earlier repository stays.
    let fewer = set(&[&f.h.a3]);
    let joined = scratch.join(&fewer, &present, true, &watch()).await;
    let (repo, _) = joined.unwrap();
    let absent = walk(&repo, &f.h.c3).await.unwrap();
    assert_eq!(absent, set(&[&f.h.a2, &f.h.b3]));

    // Another writer published the same objects after the fetch.
    let live = f.live(&f.h.src.reachable(&f.h.c3)).await;
    scratch.link_live(vec![live], ()).await.unwrap();
    let joined = scratch.join(&ids, &present, true, &watch()).await;
    let (repo, pack) = joined.unwrap();
    assert!(pack.is_none());
    assert_eq!(walk(&repo, &f.h.c3).await.unwrap(), empty);
}

#[tokio::test]
async fn a_shallow_remote_ends_and_its_absent_parent_is_found() {
    let mut f = Fixture::new("sha1");
    run_git(&f.remote, &["update-ref", "refs/heads/three", &f.h.c3]);
    let shallow = f.dir.path().join("shallow.git");
    let from = format!("file://{}", f.remote.display());
    let mut args = vec!["clone", "-q", "--bare", "--depth=1", "--branch=three"];
    args.extend([from.as_str(), shallow.to_str().unwrap()]);
    run_git(f.dir.path(), &args);
    for key in ["uploadpack.allowFilter", "uploadpack.allowAnySHA1InWant"] {
        run_git(&shallow, &["config", key, "true"]);
    }
    f.remote = shallow;
    let scratch = f.scratch().await;
    let access = f.access().await;
    let tips = [oid(&f.h.c3)];
    let watch = watch();
    let step = scratch.fetch_history(&access, &[], &tips, &watch);
    let step = timeout(Duration::from_secs(10), step).await;
    assert_eq!(step.unwrap().unwrap(), tips);
    let empty = AbsentSet::default();
    let (repo, _) = scratch.join(&empty, &[], true, &watch).await.unwrap();
    let result = walk(&repo, &f.h.c3).await;
    assert!(names(&result, &f.h.c2), "{result:?}");
}

/// Copies a commit of the source into the remote.
fn offer(f: &Fixture, commit: &str) {
    run_git(&f.h.src.dir, &["update-ref", "refs/heads/more", commit]);
    let from = f.h.src.dir.to_str().unwrap();
    let refs = "+refs/heads/more:refs/heads/more";
    run_git(&f.remote, &["fetch", "-q", from, refs]);
}

#[tokio::test]
async fn an_absent_attributes_file_is_not_a_defect() {
    let f = Fixture::new("sha1");
    let src = &f.h.src;
    std::fs::write(src.dir.join(".gitattributes"), "*.txt text\n").unwrap();
    std::fs::write(src.dir.join(".gitmodules"), "# none\n").unwrap();
    src.commit_all_at(1_700_000_007, "add");
    std::fs::remove_file(src.dir.join(".gitattributes")).unwrap();
    std::fs::remove_file(src.dir.join(".gitmodules")).unwrap();
    let tip = src.commit_all_at(1_700_000_008, "remove");
    offer(&f, &tip);
    let empty = AbsentSet::default();
    let scratch = f.scratch().await;
    let access = f.access().await;
    history(&scratch, &access, &[], &[oid(&tip)]).await.unwrap();
    let (_repo, pack) = scratch.join(&empty, &[], true, &watch()).await.unwrap();

    // The same pack with the plain option.
    let bare = fresh_bare();
    let out = std::process::Command::new("git")
        .current_dir(bare.path())
        .args(["index-pack", "--stdin", "--fsck-objects"])
        .stdin(std::fs::File::open(pack.unwrap().pack_path).unwrap())
        .output()
        .unwrap();
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{message}");
    assert!(message.contains("gitattributesMissing"), "{message}");

    // Each other defect stays an error.
    let entry = format!("100644 blob {}\t.git\n", f.h.a1);
    let tree = src.git_with_input(&["mktree"], &entry);
    let tree = String::from_utf8(tree).unwrap();
    let bad = run_git(&src.dir, &["commit-tree", "-m", "bad", tree.trim()]);
    let bad = bad.trim();
    offer(&f, bad);
    let scratch = f.scratch().await;
    history(&scratch, &access, &[], &[oid(bad)]).await.unwrap();
    match scratch.join(&empty, &[], true, &watch()).await {
        Err(FetchError::InvalidPack(GitError::Subprocess {
            cmd,
            status,
            stderr,
        })) => {
            assert_eq!((cmd.as_str(), status), ("git index-pack", Some(128)));
            assert!(stderr.contains("hasDotgit"), "{stderr}");
        }
        other => panic!("{:?}", other.map(|(_, pack)| pack)),
    }
    // Without `fsck`, only the form of the pack counts.
    let joined = scratch.join(&empty, &[], false, &watch()).await;
    assert_eq!(joined.unwrap().1.unwrap().object_count, 2);
}

/// The type number of each entry of a pack: 6 is a delta that names its base by offset,
/// 7 is a delta that names its base by ID.
fn entry_types(pack: &Path) -> Vec<u8> {
    let bytes = std::fs::read(pack).unwrap();
    let out = std::process::Command::new("git")
        .arg("show-index")
        .stdin(std::fs::File::open(pack.with_extension("idx")).unwrap())
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let text = String::from_utf8(out.stdout).unwrap();
    let offsets = text.lines().map(|line| line.split(' ').next().unwrap());
    offsets
        .map(|offset| (bytes[offset.parse::<usize>().unwrap()] >> 4) & 7)
        .collect()
}

#[tokio::test]
async fn a_delta_in_the_joined_pack_names_its_base_by_offset() {
    let f = Fixture::new("sha1");
    let src = &f.h.src;
    let lines: Vec<String> = (0..500).map(|n| format!("line {n}")).collect();
    let mut text = lines.join("\n");
    std::fs::write(src.dir.join("long.txt"), &text).unwrap();
    let first = src.commit_all_at(1_700_000_007, "long");
    text.push_str("\none more\n");
    std::fs::write(src.dir.join("long.txt"), &text).unwrap();
    let tip = src.commit_all_at(1_700_000_008, "longer");
    offer(&f, &tip);
    let ids = [&first, &tip].map(|commit| src.rev(&format!("{commit}:long.txt")));
    let ids = set(&[&ids[0], &ids[1]]);

    let scratch = f.scratch().await;
    let access = f.access().await;
    history(&scratch, &access, &[], &[oid(&tip)]).await.unwrap();
    contents(&scratch, &access, &ids).await.unwrap();
    let joined = scratch.join(&ids, &[], true, &watch()).await;
    let types = entry_types(&joined.unwrap().1.unwrap().pack_path);
    assert!(types.contains(&6), "{types:?}");
    assert!(!types.contains(&7), "{types:?}");
}

/// The remote sends a small delta of a live content, and the joined pack has the complete
/// content.
#[tokio::test]
async fn the_joined_pack_has_the_limit_of_the_caller() {
    let f = Fixture::new("sha1");
    let src = &f.h.src;
    let mut n = 1_u64;
    let noise = std::iter::repeat_with(|| {
        n ^= n << 13;
        n ^= n >> 7;
        n ^= n << 17;
        n.to_le_bytes()
    });
    let mut bytes: Vec<u8> = noise.take(125_000).flatten().collect();
    std::fs::write(src.dir.join("r.bin"), &bytes).unwrap();
    let one = src.commit_all_at(1_700_000_007, "one");
    bytes.extend_from_within(..900_000);
    std::fs::write(src.dir.join("r.bin"), &bytes).unwrap();
    let two = src.commit_all_at(1_700_000_008, "two");

    let live = f.live(&src.reachable(&one)).await;
    let scratch = f.scratch().await;
    scratch.link_live(vec![live], ()).await.unwrap();
    let file = f.dir.path().join("thin.pack");
    std::fs::write(&file, src.pack(&[&two], &[&one], true)).unwrap();
    assert!(std::fs::metadata(&file).unwrap().len() < 10_000);
    let opts = IndexPackOptions {
        fsck: true,
        thin: true,
    };
    let received = index_pack_with_absent(&f.git, &scratch.fetch_dir(), &file, opts).await;
    assert!(received.unwrap().pack_size < 1_100_000);

    let ids = set(&[&src.rev(&format!("{two}:r.bin"))]);
    let present = [oid(&one)];
    let join = async |max_bytes: u64| {
        let watch = Watch {
            max_bytes,
            ..watch()
        };
        let joined = scratch.join(&ids, &present, true, &watch).await;
        joined.map(|(_, pack)| pack.unwrap().pack_size)
    };
    let result = scratch.fetch_dir().with_file_name("result");
    let end = join(1_500_000).await;
    assert!(matches!(end, Err(FetchError::TooLarge)), "{end:?}");
    assert!(!result.exists(), "the joined pack has no limit of its own");
    // The joined pack and the result are not one sum.
    let size = join(2_500_000).await.unwrap();
    assert!(size > 1_800_000, "{size}");
    // Only the result is above this limit: it also has an index.
    std::fs::remove_dir_all(&result).unwrap();
    let end = join(size).await;
    assert!(matches!(end, Err(FetchError::TooLarge)), "{end:?}");
    assert!(result.exists());
}

#[tokio::test]
async fn a_thin_pack_needs_its_option() {
    let src = SourceRepo::empty("sha1");
    let lines: Vec<String> = (0..2000).map(|n| format!("line {n}\n")).collect();
    let text = lines.concat();
    let one = src.commit_file("a.txt", &text, "one");
    let two = src.commit_file("a.txt", &format!("{text}end\n"), "two");
    let (_root, repo) = common::store_of(ObjectFormat::Sha1, src.pack(&[&one], &[], false)).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("thin.pack");
    std::fs::write(&file, src.pack(&[&two], &[&one], true)).unwrap();
    let index = async |thin: bool| {
        let opts = IndexPackOptions { fsck: true, thin };
        index_pack_with_absent(Path::new("git"), repo.path(), &file, opts).await
    };
    let refused = index(false).await;
    assert!(
        matches!(refused, Err(GitError::Subprocess { .. })),
        "{refused:?}"
    );
    let pack = index(true).await.unwrap();
    // One commit, one tree, one blob, and the base of the blob.
    assert_eq!(pack.object_count, 4);
    assert!(objects(repo.path()).contains_key(&two));
}
