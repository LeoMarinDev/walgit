// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

//! `GET /{owner}/{repo}/api/files/{commit}/{path}`.

mod harness;

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::io::Write as _;
use std::os::unix::ffi::OsStrExt as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE_NO_PAD};
use futures::StreamExt;
use gix_hash::ObjectId;
use harness::{Server, TestRepo, git_in};
use serde_json::Value;
use tokio::sync::RwLock;
use walgit_git::content_test::{Refusal, RefusalReason};
use walgit_git::{AbsentSet, RepoId};
use walgit_proto::v1::{ContentRange, RefTransaction, RefUpdate};
use walgit_store::fault::{FaultPlan, FaultStore};
use walgit_store::{ObjectStore, ObjectStoreExt};
use walgit_wal::{AbsentRecord, AbsentUpdate, RepoHandle};

type TestResult = anyhow::Result<()>;

const IMMUTABLE: &str = "private, max-age=31536000, immutable";
const UNKNOWN: &str = "1111111111111111111111111111111111111111";
/// All tests of this process share the places. A test that uses all of them writes.
static PLACES: RwLock<()> = RwLock::const_new(());

struct Answer {
    status: u16,
    retry_after: Option<String>,
    cache_control: Option<String>,
    text: String,
}

/// `rest` is the part of the URL after `files/`.
async fn get(base_url: &str, repo: &str, rest: &str) -> anyhow::Result<Answer> {
    get_with(base_url, &format!("{repo}/api/files/{rest}"), None).await
}

async fn get_with(base_url: &str, rest: &str, token: Option<&str>) -> anyhow::Result<Answer> {
    let mut request = reqwest::Client::new().get(format!("{base_url}/o/{rest}"));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let resp = request.send().await?;
    let header = |name: &str| {
        let value = resp.headers().get(name);
        value.map(|v| v.to_str().unwrap().to_owned())
    };
    Ok(Answer {
        status: resp.status().as_u16(),
        retry_after: header("retry-after"),
        cache_control: header("cache-control"),
        text: resp.text().await?,
    })
}

#[derive(Debug, PartialEq, Eq)]
struct Entry {
    path: Vec<u8>,
    mode: String,
    kind: String,
    id: String,
    size: Option<u64>,
}

struct Page {
    entries: Vec<Entry>,
    next: Option<String>,
    cache_control: String,
}

fn path_of(value: &Value) -> Vec<u8> {
    let Some(path) = value.get("path_base64") else {
        return value["path"].as_str().unwrap().into();
    };
    assert_eq!(value.get("path"), None);
    let path = BASE64_STANDARD.decode(path.as_str().unwrap()).unwrap();
    assert!(std::str::from_utf8(&path).is_err());
    path
}

async fn page(base_url: &str, rest: &str) -> anyhow::Result<Page> {
    let answer = get(base_url, "r", rest).await?;
    anyhow::ensure!(answer.status == 200, "{}: {}", answer.status, answer.text);
    let value: Value = serde_json::from_str(&answer.text)?;
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    assert_eq!(value["commit"].as_str(), rest.split(['/', '?']).next());
    let entries = value["entries"].as_array().unwrap().iter();
    let entries = entries.map(|e| Entry {
        path: path_of(e),
        mode: text(&e["mode"]),
        kind: text(&e["type"]),
        id: text(&e["id"]),
        size: e["size"].as_u64(),
    });
    Ok(Page {
        entries: entries.collect(),
        next: value["next"].as_str().map(ToOwned::to_owned),
        cache_control: answer.cache_control.unwrap(),
    })
}

/// All entries below `directory`, in pages of `n`.
async fn pages(
    base_url: &str,
    commit: &str,
    directory: &[u8],
    n: usize,
) -> anyhow::Result<Vec<Entry>> {
    let base = format!("{commit}/{}?n={n}", encoded(directory));
    let mut entries = Vec::new();
    let mut url = base.clone();
    loop {
        let page = page(base_url, &url).await?;
        assert_eq!(page.cache_control, IMMUTABLE);
        entries.extend(page.entries);
        // A page that repeats an entry must fail, and not start an endless list.
        assert!(entries.is_sorted_by(|a, b| a.path < b.path));
        let Some(next) = page.next else {
            return Ok(entries);
        };
        // The start of the next page is the last path.
        let last = &entries.last().unwrap().path;
        assert_eq!(&BASE64_URL_SAFE_NO_PAD.decode(&next)?, last);
        assert_eq!(entries.len() % n, 0);
        url = format!("{base}&after={next}");
    }
}

fn encoded(path: &[u8]) -> String {
    let mut text = String::new();
    for byte in path {
        if byte.is_ascii_alphanumeric() || *byte == b'/' {
            text.push(char::from(*byte));
        } else {
            write!(text, "%{byte:02x}").unwrap();
        }
    }
    text
}

/// Runs `git` with exact bytes as its last argument, its input and its output.
fn git_bytes(dir: &Path, args: &[&str], last: Option<&[u8]>, input: &[u8]) -> Vec<u8> {
    let mut child = Command::new("git")
        .args(args)
        .args(last.map(OsStr::from_bytes))
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "git {args:?}");
    out.stdout
}

/// The list of Git for the files below `directory`.
fn expected(dir: &Path, commit: &str, directory: &[u8]) -> Vec<Entry> {
    let below = [directory, b"/"].concat();
    let below = (!directory.is_empty()).then_some(below.as_slice());
    let listed = git_bytes(
        dir,
        &["ls-tree", "-r", "-l", "-z", "--", commit],
        below,
        b"",
    );
    let lines = listed.split(|b| *b == 0).filter(|line| !line.is_empty());
    let entries = lines.map(|line| {
        let tab = line.iter().position(|b| *b == b'\t').unwrap();
        let fields = std::str::from_utf8(&line[..tab]).unwrap();
        let fields: Vec<&str> = fields.split_ascii_whitespace().collect();
        Entry {
            path: line[tab + 1..].to_vec(),
            mode: fields[0].into(),
            kind: fields[1].into(),
            id: fields[2].into(),
            size: fields[3].parse().ok(),
        }
    });
    entries.collect()
}

/// One commit with `files`, which replace all files of `source`.
fn commit_files(source: &Path, files: &[(&[u8], &str)]) -> anyhow::Result<String> {
    git_in(source, &["rm", "-rfq", "--ignore-unmatch", "."])?;
    for (name, text) in files {
        let path = source.join(OsStr::from_bytes(name));
        std::fs::create_dir_all(path.parent().unwrap())?;
        std::fs::write(path, text)?;
    }
    git_in(source, &["add", "-A"])?;
    commit_index(source)
}

fn commit_index(source: &Path) -> anyhow::Result<String> {
    git_in(source, &["commit", "-q", "--allow-empty", "-m", "files"])?;
    Ok(git_in(source, &["rev-parse", "HEAD"])?.trim().to_owned())
}

fn push(server: &Server, repo: &str, source: &Path, commit: &str) -> TestResult {
    let url = server.repo_url("o", repo);
    let spec = format!("{commit}:refs/heads/c-{commit}");
    git_in(source, &["push", "-q", &url, &spec])?;
    Ok(())
}

/// A server with local packs, and a host that reads each object from the store.
async fn both_sources() -> anyhow::Result<[Server; 2]> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let remote = remote_host(&server).await?;
    Ok([server, remote])
}

async fn remote_host(server: &Server) -> anyhow::Result<Server> {
    let small = |cfg: &mut walgit_config::Config| cfg.cache.max_bytes = bytesize::ByteSize::b(1);
    server.start_sibling_with(small).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_is_equal_to_the_list_of_git() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let mut files: Vec<(String, String)> = (0..400)
        .map(|f| {
            let (outer, inner) = (f % 12, f % 60);
            (format!("d{outer}/s{inner}/f{f}"), "x".repeat(f))
        })
        .collect();
    for name in ["d1-b", "d1.h", "d10", "d1/s1.c", "d1/s1-b"] {
        files.push((format!("{name}.txt"), name.into()));
    }
    let files: Vec<_> = files
        .iter()
        .map(|(name, text)| (name.as_bytes(), text.as_str()))
        .collect();
    let commit = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, &commit)?;
    let all = expected(&source, &commit, b"");
    assert_eq!(all.len(), files.len());
    for server in &servers {
        assert_eq!(pages(&server.base_url, &commit, b"", 1000).await?, all);
        assert_eq!(pages(&server.base_url, &commit, b"", 7).await?, all);
        let below = expected(&source, &commit, b"d1");
        assert_eq!(pages(&server.base_url, &commit, b"d1", 7).await?, below);
        let browser = format!("r/api-browser/files/{commit}?n=3");
        let browser = get_with(&server.base_url, &browser, None).await?;
        let api = get(&server.base_url, "r", &format!("{commit}?n=3")).await?;
        assert_eq!((browser.status, browser.text), (200, api.text));
    }
    assert!(servers[0].registry_has_packs("o", "r").await);
    assert!(!servers[1].registry_has_packs("o", "r").await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_directory_has_its_list() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let files: [(&[u8], &str); 4] = [
        (b"top", "1"),
        (b"x/a", "22"),
        (b"x/y/b", "333"),
        (b"x/y/z/c", ""),
    ];
    let commit = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, &commit)?;
    let empty = ObjectId::empty_tree(gix_hash::Kind::Sha1).to_string();
    let empty = git_in(&source, &["commit-tree", "-m", "empty", &empty])?;
    let empty = empty.trim();
    push(&servers[0], "r", &source, empty)?;
    for server in &servers {
        for (url, directory, count) in [
            ("", "", 4),
            ("/", "", 4),
            ("/x", "x", 3),
            ("/x/y", "x/y", 2),
            ("/x/y/", "x/y", 2),
            ("/x%2fy", "x/y", 2),
        ] {
            let page = page(&server.base_url, &format!("{commit}{url}")).await?;
            assert_eq!(page.entries.len(), count, "{url}");
            let all = expected(&source, &commit, directory.as_bytes());
            assert_eq!(page.entries, all, "{url}");
            assert_eq!(page.next, None);
        }
        let answer = get(&server.base_url, "r", &format!("{commit}/x/y/")).await?;
        let value: Value = serde_json::from_str(&answer.text)?;
        assert_eq!(value["path"], "x/y");
        let answer = get(&server.base_url, "r", empty).await?;
        let list = format!(r#"{{"commit":"{empty}","path":"","entries":[],"next":null}}"#);
        assert_eq!((answer.status, answer.text), (200, list));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_kind_of_entry_has_its_mode_and_size() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let files: [(&[u8], &str); 4] = [
        (b"d/file", "same"),
        (b"d/twin", "same"),
        (b"empty", ""),
        (b"run", "#!/bin/sh\n"),
    ];
    commit_files(&source, &files)?;
    std::os::unix::fs::symlink("d/file", source.join("to-file"))?;
    std::os::unix::fs::symlink("d", source.join("to-directory"))?;
    git_in(&source, &["add", "-A"])?;
    git_in(&source, &["update-index", "--chmod=+x", "run"])?;
    let module = format!("160000,{UNKNOWN},module");
    git_in(&source, &["update-index", "--add", "--cacheinfo", &module])?;
    let commit = commit_index(&source)?;
    push(&servers[0], "r", &source, &commit)?;
    let all = expected(&source, &commit, b"");
    let modes: Vec<&str> = all.iter().map(|e| e.mode.as_str()).collect();
    let file = "100644";
    let kinds = [file, file, file, "160000", "100755", "120000", "120000"];
    assert_eq!(modes, kinds);
    for server in &servers {
        let list = pages(&server.base_url, &commit, b"", 2).await?;
        assert_eq!(list, all);
        assert_eq!((list[0].size, &list[0].id), (Some(4), &list[1].id));
        assert_eq!(list[2].size, Some(0));
        assert_eq!((list[3].kind.as_str(), list[3].size), ("commit", None));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_path_has_its_exact_bytes() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let names: [&[u8]; 8] = [
        b"-g1234567/a",
        b"a b/c d",
        b"a#b/c?d",
        b"a%2fb/c%",
        b"line\nfeed/x\ny",
        b"z\xff\xfe",
        b"z\xff\xfed/in",
        b"z\xff\xfed/\xff\xfe",
    ];
    let files = names.map(|name| (name, "text"));
    let commit = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, &commit)?;
    let all = expected(&source, &commit, b"");
    assert_eq!(all.len(), names.len());
    for server in &servers {
        // With one entry in each page, each path is also the start of a page.
        assert_eq!(pages(&server.base_url, &commit, b"", 1).await?, all);
        for name in names {
            let Some(end) = name.iter().position(|b| *b == b'/') else {
                continue;
            };
            let directory = &name[..end];
            let below = expected(&source, &commit, directory);
            assert!(!below.is_empty());
            let list = pages(&server.base_url, &commit, directory, 1).await?;
            assert_eq!(list, below, "{}", directory.escape_ascii());
        }
        let url = format!("{commit}/z%ff%fed");
        let answer = get(&server.base_url, "r", &url).await?;
        let value: Value = serde_json::from_str(&answer.text)?;
        assert_eq!(path_of(&value), b"z\xff\xfed");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_input_has_its_status() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let files: [(&[u8], &str); 2] = [(b"a/b", "1"), (b"f", "2")];
    let commit = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, &commit)?;
    let tree = git_in(&source, &["rev-parse", "HEAD^{tree}"])?;
    let tree = tree.trim();
    let long = "1".repeat(64);
    let upper = commit.to_uppercase();
    let after = |path: &[u8]| BASE64_URL_SAFE_NO_PAD.encode(path);
    let (outside, same, nul) = (after(b"f"), after(b"a/"), after(b"a/\0"));
    let far = after(&[b"a/", vec![b'n'; 8 * 1024].as_slice()].concat());
    for server in &servers {
        for id in [UNKNOWN, tree] {
            let answer = get(&server.base_url, "r", id).await?;
            assert_eq!(answer.status, 404, "{id}");
            assert_eq!(answer.text.trim(), format!("not found: commit {id}"));
        }
        for path in ["x", "f", "f/x", "a/x", "a//b", "a/b"] {
            let answer = get(&server.base_url, "r", &format!("{commit}/{path}")).await?;
            assert_eq!(answer.status, 404, "{path}");
            let text = format!("not found: directory {path} in commit {commit}");
            assert_eq!(answer.text.trim(), text);
        }
        for id in [commit.get(..12).unwrap(), &upper, &long, "main"] {
            let answer = get(&server.base_url, "r", id).await?;
            assert_eq!(answer.status, 400, "{id}: {}", answer.text);
        }
        for rest in [
            "a?n=0".to_owned(),
            "a?n=10001".into(),
            "a?n=x".into(),
            "a?timeout_seconds=0".into(),
            "a?timeout_seconds=61".into(),
            "a?other=1".into(),
            "a?after=*".into(),
            format!("a?after={outside}"),
            format!("a?after={same}"),
            format!("a?after={nul}"),
            format!("a?after={far}"),
            "a%00".into(),
            "a%zz".into(),
            "a%2".into(),
        ] {
            let answer = get(&server.base_url, "r", &format!("{commit}/{rest}")).await?;
            assert_eq!(answer.status, 400, "{rest}: {}", answer.text);
        }
    }
    Ok(())
}

/// Adds a pack with the objects of `commit` without `omit`. No check of the connectivity
/// refuses it.
async fn add_objects(
    handle: &RepoHandle,
    source: &Path,
    commit: &str,
    omit: &[&str],
) -> TestResult {
    let all = git_in(source, &["rev-list", "--objects", commit])?;
    let ids = all.lines().map(|line| line.split(' ').next().unwrap());
    let kept: Vec<&str> = ids.filter(|id| !omit.contains(id)).collect();
    add_pack(handle, source, &kept).await
}

async fn add_pack(handle: &RepoHandle, source: &Path, ids: &[&str]) -> TestResult {
    let dir = tempfile::tempdir()?;
    let prefix = dir.path().join("pack");
    let args = ["pack-objects", "-q", prefix.to_str().unwrap()];
    let checksum = git_bytes(source, &args, None, (ids.join("\n") + "\n").as_bytes());
    let checksum = String::from_utf8(checksum)?;
    let pack = dir.path().join(format!("pack-{}.pack", checksum.trim()));
    let index = pack.with_extension("idx");
    handle.add_pack(&pack, &index, 0, None).await?;
    drop(handle.sync().await?);
    Ok(())
}

async fn open(server: &Server) -> anyhow::Result<Arc<RepoHandle>> {
    let handle = server.state.registry.open(&RepoId::new("o", "r")?).await?;
    drop(handle.sync().await?);
    Ok(handle)
}

/// Creates a branch at `tip`, and a record that permits the absence of `blobs`. A blob with
/// a size is refused.
async fn permit(handle: &RepoHandle, tip: &str, blobs: &[(&str, Option<u64>)]) -> TestResult {
    let id = |hex: &str| ObjectId::from_hex(hex.as_bytes()).unwrap();
    let name = "refs/heads/main".to_owned();
    let refused = blobs.iter().filter_map(|(blob, size)| {
        let reason = RefusalReason::TooLarge;
        Some((
            id(blob),
            Refusal {
                reason,
                size: (*size)?,
            },
        ))
    });
    let manifest = handle.manifest();
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(AbsentSet::from_unsorted(
            blobs.iter().map(|(blob, _)| id(blob)).collect(),
        )),
        refused: Arc::new(refused.collect::<BTreeMap<_, _>>()),
        ranges: vec![ContentRange {
            name: name.clone(),
            content_from: tip.into(),
            ..Default::default()
        }],
        paths: Vec::new(),
    };
    let txn = RefTransaction {
        updates: vec![RefUpdate {
            name,
            new_oid: tip.into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let update = AbsentUpdate::new(&manifest, record);
    let publish = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    publish.await?;
    drop(handle.sync().await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absent_content_has_a_size_only_if_it_is_known() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let files: [(&[u8], &str); 3] = [(b"absent", "later"), (b"here", "1"), (b"refused", "large")];
    let commit = commit_files(&source, &files)?;
    let mut all = expected(&source, &commit, b"");
    let (absent, refused) = (all[0].id.clone(), all[2].id.clone());
    let handle = open(&servers[0]).await?;
    add_objects(&handle, &source, &commit, &[&absent, &refused]).await?;
    // The size of the record, which differs from the size of the content here.
    permit(&handle, &commit, &[(&absent, None), (&refused, Some(987))]).await?;
    all[2].size = Some(987);
    all[0].size = None;
    let known = format!(
        "{commit}?n=1&after={}",
        BASE64_URL_SAFE_NO_PAD.encode("here")
    );
    for server in &servers {
        for _ in 0..2 {
            let list = page(&server.base_url, &commit).await?;
            assert_eq!(
                (&list.entries, list.cache_control.as_str()),
                (&all, "no-store")
            );
        }
        let list = page(&server.base_url, &known).await?;
        assert_eq!(list.entries, all[2..]);
        assert_eq!(list.cache_control, IMMUTABLE);
        let answer = get(&server.base_url, "r", &commit).await?;
        assert!(answer.text.contains(r#""size":null"#), "{}", answer.text);
    }

    add_pack(&handle, &source, &[&absent]).await?;
    all[0].size = Some(5);
    for server in &servers {
        let list = page(&server.base_url, &commit).await?;
        assert_eq!(
            (&list.entries, list.cache_control.as_str()),
            (&all, IMMUTABLE)
        );
    }

    // These hosts have no copy of the record.
    let key = &handle.manifest().absent_blobs.clone().unwrap().key;
    handle.store().delete(key, None).await?;
    let hosts = [
        servers[0].start_sibling_with(|_| {}).await?,
        remote_host(&servers[0]).await?,
    ];
    for host in &hosts {
        let answer = get(&host.base_url, "r", &commit).await?;
        assert_eq!(answer.status, 500, "{}", answer.text);
        assert!(!answer.text.contains("entries"), "{}", answer.text);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_that_a_push_did_not_store_has_its_size() -> TestResult {
    let _places = PLACES.read().await;
    let server = Server::start_with_tweak(|cfg| cfg.contents.max_file_bytes = Some(100)).await?;
    server.put_repo("o", "r").await?;
    let remote = remote_host(&server).await?;
    let source = TestRepo::synthetic(1, 1)?;
    let large = "large\n".repeat(50);
    let files: [(&[u8], &str); 3] = [(b"d/large", &large), (b"d/small", "s"), (b"e", &large)];
    let commit = commit_files(&source, &files)?;
    push(&server, "r", &source, &commit)?;
    let handle = open(&server).await?;
    let record = handle.load_absent(&handle.manifest()).await?;
    assert_eq!(record.unwrap().refused.len(), 1);
    let all = expected(&source, &commit, b"");
    for server in [&server, &remote] {
        assert_eq!(pages(&server.base_url, &commit, b"", 1).await?, all);
        assert_eq!(pages(&server.base_url, &commit, b"", 9).await?, all);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sha256_repository_has_its_lists() -> TestResult {
    let _places = PLACES.read().await;
    let server = Server::start().await?;
    let url = format!("{}/o/r?object_format=sha256", server.base_url);
    let created = reqwest::Client::new().put(url).send().await?;
    assert!(created.status().is_success(), "{}", created.status());
    let remote = remote_host(&server).await?;
    let source = tempfile::tempdir()?;
    let source = source.path();
    git_in(source, &["init", "-q", "--object-format=sha256"])?;
    let files: [(&[u8], &str); 4] = [(b"a-b", "1"), (b"a.h", "22"), (b"a/b", ""), (b"a0", "4")];
    let commit = commit_files(source, &files)?;
    push(&server, "r", source, &commit)?;
    let all = expected(source, &commit, b"");
    let empty = ObjectId::empty_tree(gix_hash::Kind::Sha256).to_string();
    let empty = git_in(source, &["commit-tree", "-m", "empty", &empty])?;
    push(&server, "r", source, empty.trim())?;
    for server in [&server, &remote] {
        for n in [1, 2, 9] {
            assert_eq!(pages(&server.base_url, &commit, b"", n).await?, all);
        }
        assert_eq!(page(&server.base_url, empty.trim()).await?.entries, []);
        assert_eq!(get(&server.base_url, "r", UNKNOWN).await?.status, 400);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_page_is_not_in_the_memory_cache() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let blob = git_bytes(&source, &["hash-object", "-w", "--stdin"], None, b"x");
    let blob = String::from_utf8(blob)?;
    let mut index = String::new();
    for f in 0..10_001 {
        let name = "n".repeat(60);
        writeln!(index, "100644 {}\td{}/{name}{f:05}", blob.trim(), f % 100)?;
    }
    git_in(&source, &["read-tree", "--empty"])?;
    let add = ["update-index", "--add", "--index-info"];
    git_bytes(&source, &add, None, index.as_bytes());
    let commit = commit_index(&source)?;
    push(&servers[0], "r", &source, &commit)?;
    let all = expected(&source, &commit, b"");
    for server in &servers {
        let cached = || server.state.caches.api_immutable.iter().count();
        // Without `n`, a page has 10,000 entries.
        let first = page(&server.base_url, &commit).await?;
        assert_eq!(first.entries, all[..10_000]);
        assert_eq!((first.cache_control.as_str(), cached()), (IMMUTABLE, 0));
        page(&server.base_url, &format!("{commit}?n=100")).await?;
        assert_eq!(cached(), 1);
    }
    Ok(())
}

/// The header of the last file is in the block cache, so its read ends first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_file_has_its_own_size() -> TestResult {
    const BLOCK: usize = 1024 * 1024;
    let _places = PLACES.read().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let host = behind_link(&server).await?;
    let source = TestRepo::synthetic(1, 1)?;
    commit_files(&source, &[])?;
    for f in 0..6 {
        // Without compression, each content fills more than one block of the pack.
        let mut content = vec![0; 2 * BLOCK + f];
        std::io::Read::read_exact(&mut std::fs::File::open("/dev/urandom")?, &mut content)?;
        std::fs::write(source.join(format!("f{f}")), content)?;
    }
    git_in(&source, &["add", "-A"])?;
    let commit = commit_index(&source)?;
    push(&server, "r", &source, &commit)?;
    let all = expected(&source, &commit, b"");
    let slow = FaultPlan {
        delay_after: Some(Duration::from_millis(100)),
        ..FaultPlan::default()
    };
    host.link.set(slow.with_only(&[".pack"]));
    let last = BASE64_URL_SAFE_NO_PAD.encode("f4");
    let list = page(&host.base_url, &format!("{commit}?after={last}")).await?;
    assert_eq!(list.entries, all[5..]);
    assert_eq!(page(&host.base_url, &commit).await?.entries, all);
    Ok(())
}

/// Old versions of Git wrote the mode `100664`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_mode_is_shown_as_git_shows_it() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let blob = git_bytes(&source, &["hash-object", "-w", "--stdin"], None, b"text");
    let blob = ObjectId::from_hex(blob.trim_ascii())?;
    let tree = [b"100664 old\0".as_slice(), blob.as_slice()].concat();
    let args = ["hash-object", "-t", "tree", "--literally", "-w", "--stdin"];
    let tree = String::from_utf8(git_bytes(&source, &args, None, &tree))?;
    let commit = git_in(&source, &["commit-tree", "-m", "old", tree.trim()])?;
    let commit = commit.trim();
    let handle = open(&servers[0]).await?;
    add_objects(&handle, &source, commit, &[]).await?;
    let all = expected(&source, commit, b"");
    assert_eq!((all[0].mode.as_str(), all[0].size), ("100644", Some(4)));
    for server in &servers {
        assert_eq!(page(&server.base_url, commit).await?.entries, all);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_tree_is_an_error() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let files: [(&[u8], &str); 3] = [(b"a", "1"), (b"d/e/f", "2"), (b"z", "3")];
    let commit = commit_files(&source, &files)?;
    let tree = git_in(&source, &["rev-parse", "HEAD:d/e"])?;
    let handle = open(&servers[0]).await?;
    add_objects(&handle, &source, &commit, &[tree.trim()]).await?;
    for server in &servers {
        for rest in ["", "/d", "/d/e", "/d/e/x"] {
            let answer = get(&server.base_url, "r", &format!("{commit}{rest}")).await?;
            assert_eq!(answer.status, 500, "{rest}: {}", answer.text);
            assert!(!answer.text.contains("entries"), "{}", answer.text);
        }
        // The only entry comes before the missing tree, but `next` needs the file after it.
        let answer = get(&server.base_url, "r", &format!("{commit}?n=1")).await?;
        assert_eq!(answer.status, 500, "{}", answer.text);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_answer_needs_the_permission() -> TestResult {
    let _places = PLACES.read().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let commit = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    push(&server, "r", &source, &commit)?;
    let closed = server
        .start_sibling_with(|cfg| {
            cfg.server.auth.mode = walgit_config::AuthMode::Token;
            cfg.server.auth.anonymous_read = false;
            cfg.server.auth.tokens = vec![walgit_config::StaticToken {
                principal: "reader".into(),
                token: "secret".into(),
                token_env: None,
                write: false,
                admin: false,
            }];
        })
        .await?;
    let list = format!("r/api/files/{commit}");
    // The second round finds the page of the reader in the cache.
    for _ in 0..2 {
        for token in [None, Some("wrong")] {
            let answer = get_with(&closed.base_url, &list, token).await?;
            assert_eq!(answer.status, 401, "{}", answer.text);
        }
        let answer = get_with(&closed.base_url, &list, Some("secret")).await?;
        assert_eq!(answer.status, 200, "{}", answer.text);
        let unknown = format!("none/api/files/{commit}");
        let answer = get_with(&closed.base_url, &unknown, Some("secret")).await?;
        assert_eq!(answer.status, 404);
        assert_eq!(answer.text.trim(), "not found: repository not found");
        assert_eq!(
            get_with(&closed.base_url, &unknown, None).await?.status,
            401
        );
    }
    assert!(closed.state.caches.api_immutable.iter().next().is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_repository_with_a_name_has_its_own_lists() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let commit = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    push(&servers[0], "r", &source, &commit)?;
    for server in &servers {
        page(&server.base_url, &commit).await?;
    }
    let url = format!("{}/o/r", servers[0].base_url);
    let deleted = reqwest::Client::new().delete(url).send().await?;
    assert!(deleted.status().is_success(), "{}", deleted.status());
    for server in &servers {
        let answer = get(&server.base_url, "r", &commit).await?;
        assert_eq!(answer.status, 404, "{}", answer.text);
    }
    servers[0].put_repo("o", "r").await?;
    for server in &servers {
        let answer = get(&server.base_url, "r", &commit).await?;
        assert_eq!(answer.status, 404, "{}", answer.text);
        assert_eq!(answer.text.trim(), format!("not found: commit {commit}"));
    }
    Ok(())
}

/// Another host on the store of a server, with its own link to the store.
struct Host {
    base_url: String,
    link: Arc<FaultStore>,
    _cache: tempfile::TempDir,
}

/// A host that reads each object from the store.
async fn behind_link(server: &Server) -> anyhow::Result<Host> {
    let cache = tempfile::tempdir()?;
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    cfg.cache.max_bytes = bytesize::ByteSize::b(1);
    let link = FaultStore::new(server.store.clone(), "host", 1);
    let state = walgit_server::AppState::new(Arc::new(cfg), link.clone()).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let app =
        walgit_server::router(state).into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(Host {
        base_url,
        link,
        _cache: cache,
    })
}

/// Repeats `look` until it gives true.
async fn until(mut look: impl FnMut() -> bool) -> TestResult {
    let found = async {
        while !look() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    Ok(tokio::time::timeout(Duration::from_secs(20), found).await?)
}

/// The end of a list gives its place back a short time after the end of its request.
async fn until_free(base_url: &str, rest: &str) -> TestResult {
    let free = async {
        loop {
            let answer = get(base_url, "r0", rest).await?;
            if answer.status == 200 {
                return Ok(());
            }
            anyhow::ensure!(answer.text.contains("all places"), "{}", answer.text);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), free).await?
}

#[test]
fn a_hung_read_gives_its_place_back() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(async { tokio::spawn(hung_reads()).await });
    // The usual end of a runtime waits for its blocking threads. If a read does not end, the
    // test must fail and not hang.
    runtime.shutdown_background();
    result?
}

async fn hung_reads() -> TestResult {
    const REPOS: [&str; 4] = ["r0", "r1", "r2", "r3"];
    let _places = PLACES.write().await;
    let server = Server::start().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let commit = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    let host = behind_link(&server).await?;
    for repo in REPOS {
        server.put_repo("o", repo).await?;
        push(&server, repo, &source, &commit)?;
        // This opens the repository, but reads no pack.
        assert_eq!(get(&host.base_url, repo, UNKNOWN).await?.status, 404);
    }
    let hang = FaultPlan {
        p_hang: 1.0,
        ..FaultPlan::default()
    };
    host.link.set(hang.with_only(&[".pack"]));
    let hangs = || host.link.stats().hang.load(Ordering::Relaxed);
    let start = |seconds: u64| {
        REPOS.map(|repo| {
            let url = host.base_url.clone();
            let rest = format!("{commit}?timeout_seconds={seconds}");
            tokio::spawn(async move { get(&url, repo, &rest).await })
        })
    };

    let calls = start(60);
    until(|| hangs() >= 4).await?;
    let started = Instant::now();
    let full = get(&server.base_url, "r0", &commit).await?;
    assert_eq!(full.status, 503, "{}", full.text);
    assert!(full.text.contains("all places"), "{}", full.text);
    assert_eq!(full.retry_after.as_deref(), Some("15"));
    // The default time limit is 10 s.
    assert!(started.elapsed() < Duration::from_secs(5));
    for call in calls {
        // This closes the connection.
        call.abort();
    }
    // Each page has another `n`, so that none comes from the cache.
    until_free(&server.base_url, &format!("{commit}?n=2")).await?;

    let before = hangs();
    let calls = start(2);
    until(|| hangs() >= before + 4).await?;
    for call in calls {
        let late = tokio::time::timeout(Duration::from_secs(20), call).await???;
        assert_eq!(late.status, 503, "{}", late.text);
        assert!(late.text.contains("time limit"), "{}", late.text);
        assert_eq!(late.retry_after.as_deref(), Some("15"));
    }
    until_free(&server.base_url, &format!("{commit}?n=3")).await?;
    host.link.heal();
    until_free(&host.base_url, &format!("{commit}?n=4")).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_error_that_a_retry_corrects() -> TestResult {
    let _places = PLACES.read().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let commit = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    push(&server, "r", &source, &commit)?;
    let host = behind_link(&server).await?;
    assert_eq!(get(&host.base_url, "r", UNKNOWN).await?.status, 404);
    for key in [".pack", "manifest.pb"] {
        let refused = FaultPlan {
            p_err_before: 1.0,
            ..FaultPlan::default()
        };
        host.link.set(refused.with_only(&[key]));
        let answer = get(&host.base_url, "r", &commit).await?;
        assert_eq!(answer.status, 503, "{key}: {}", answer.text);
        assert_eq!(answer.retry_after.as_deref(), Some("15"), "{key}");
    }
    host.link.heal();
    let list = page(&host.base_url, &commit).await?;
    assert_eq!(list.entries, expected(&source, &commit, b""));
    Ok(())
}

/// The cache cleanup runs while the walk looks for its first object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_keeps_its_packs() -> TestResult {
    let _places = PLACES.read().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let first = git_in(&source, &["rev-parse", "HEAD"])?.trim().to_owned();
    push(&server, "r", &source, &first)?;
    let commit = commit_files(&source, &[(b"d/a", "1"), (b"d/b", "2")])?;
    push(&server, "r", &source, &commit)?;
    let host = server
        .start_sibling_with(|cfg| {
            cfg.wal.prefetch_packs = false;
            cfg.wal.remote_objects = false;
            cfg.cache.mode = walgit_config::CacheMode::Budget;
            cfg.cache.max_bytes = bytesize::ByteSize::b(0);
            cfg.cache.evict_idle_after = Duration::ZERO;
            // The commit-graph task also keeps the packs.
            cfg.git.commit_graph = false;
        })
        .await?;
    let handle = open(&host).await?;
    let hidden = handle.manifest().packs[0].checksum.clone();
    let list = page(&host.base_url, &commit);
    let list = harness::evict_in_each_lookup(&host, &handle, &hidden, list);
    let list = tokio::time::timeout(Duration::from_mins(1), list).await???;
    assert_eq!(list.entries, expected(&source, &commit, b""));
    // Only the list kept them.
    let report = host.state.registry.evict_idle().await?;
    assert_eq!(report.evicted, 1, "{report:?}");
    Ok(())
}

async fn stored(server: &Server) -> anyhow::Result<BTreeMap<String, Vec<u8>>> {
    let mut keys = server.store.list("", None);
    let mut objects = BTreeMap::new();
    while let Some(entry) = keys.next().await {
        let key = entry?.key;
        let (_, bytes) = server.store.get_bytes(&key).await?.unwrap();
        objects.insert(key, bytes.to_vec());
    }
    Ok(objects)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_changes_nothing() -> TestResult {
    let _places = PLACES.read().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let commit = commit_files(&source, &[(b"d/a", "1"), (b"d/b", "2")])?;
    push(&servers[0], "r", &source, &commit)?;
    let handle = open(&servers[0]).await?;
    let refs = || git_in(handle.local().path(), &["for-each-ref"]);
    let before = (stored(&servers[0]).await?, refs()?);
    assert!(before.1.contains(&commit), "{}", before.1);
    for server in &servers {
        for (rest, status) in [("", 200), ("/d", 200), ("/none", 404)] {
            let answer = get(&server.base_url, "r", &format!("{commit}{rest}")).await?;
            assert_eq!(answer.status, status, "{}", answer.text);
        }
    }
    assert_eq!((stored(&servers[0]).await?, refs()?), before);
    Ok(())
}
