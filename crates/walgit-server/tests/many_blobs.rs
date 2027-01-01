// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

//! `POST /{owner}/{repo}/api/blobs`.

mod harness;

use std::collections::{BTreeMap, HashMap};
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::StreamExt;
use gix_hash::ObjectId;
use harness::{Server, TestRepo, git_in};
use reqwest::Response;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use walgit_config::Config;
use walgit_git::content_test::{Refusal, RefusalReason};
use walgit_git::{AbsentSet, RepoId};
use walgit_proto::v1::{ContentRange, RefTransaction, RefUpdate};
use walgit_server::{AppState, ops};
use walgit_store::fault::{FaultPlan, FaultStore};
use walgit_store::{ObjectStore, ObjectStoreExt};
use walgit_wal::{AbsentRecord, AbsentUpdate, RepoHandle};

type TestResult = anyhow::Result<()>;
/// The line of a result, and the bytes after an `ok` line.
type Found = (Value, Vec<u8>);

const UNKNOWN: &str = "1111111111111111111111111111111111111111";
const MIB: usize = 1024 * 1024;
/// More than the buffers of a connection, and less than the limit of one answer.
const MANY: usize = 24;
/// All tests of this process share the 4 places, so they run one after another.
static PLACES: Mutex<()> = Mutex::const_new(());

async fn send(base_url: &str, repo: &str, body: &Value) -> anyhow::Result<Response> {
    let url = format!("{base_url}/o/{repo}/api/blobs");
    let request = reqwest::Client::new().post(url).body(body.to_string());
    Ok(request.send().await?)
}

/// The results of a body, and whether it has its end line. Each other error fails the test.
fn parse(mut rest: &[u8]) -> (Vec<Found>, bool) {
    let mut results = Vec::new();
    while let Some(end) = rest.iter().position(|b| *b == b'\n') {
        let line: Value = serde_json::from_slice(&rest[..end]).unwrap();
        rest = &rest[end + 1..];
        if line.get("end").is_some() {
            assert_eq!(line, json!({"end": true, "results": results.len()}));
            assert!(rest.is_empty(), "bytes after the end line");
            return (results, true);
        }
        let mut data = Vec::new();
        if line["status"] == "ok" {
            let size = usize::try_from(line["size"].as_u64().unwrap()).unwrap();
            if rest.len() <= size {
                break;
            }
            assert_eq!(rest[size], b'\n');
            data = rest[..size].to_vec();
            rest = &rest[size + 1..];
        }
        results.push((line, data));
    }
    (results, false)
}

/// An answer that the client reads in steps.
struct Reading {
    response: Response,
    bytes: Vec<u8>,
}

impl Reading {
    /// Reads the first bytes, and then no more.
    async fn start(response: Response) -> anyhow::Result<Self> {
        anyhow::ensure!(response.status() == 200, "{}", response.text().await?);
        let mut reading = Self {
            response,
            bytes: Vec::new(),
        };
        while !reading.bytes.contains(&b'\n') {
            let chunk = reading.response.chunk().await?.unwrap();
            reading.bytes.extend(chunk);
        }
        Ok(reading)
    }

    /// The results, or those before the break of the connection.
    async fn rest(mut self) -> Result<Vec<Found>, Vec<Found>> {
        loop {
            match self.response.chunk().await {
                Ok(Some(chunk)) => self.bytes.extend(chunk),
                Ok(None) => {
                    let (results, complete) = parse(&self.bytes);
                    assert!(complete, "a normal end without the end line");
                    return Ok(results);
                }
                Err(_) => {
                    let (results, complete) = parse(&self.bytes);
                    assert!(!complete, "an error after the end line");
                    return Err(results);
                }
            }
        }
    }
}

/// The results of a complete answer.
async fn read(base_url: &str, body: &Value) -> anyhow::Result<Vec<Found>> {
    let response = send(base_url, "r", body).await?;
    let reading = Reading::start(response).await?;
    let results = reading.rest().await;
    results.map_err(|_| anyhow::anyhow!("the answer is broken"))
}

/// The status, `Retry-After` and the text of an answer that is not a stream of results.
async fn refusal(response: Response) -> anyhow::Result<(u16, Option<String>, String)> {
    let retry = response.headers().get("retry-after");
    let retry = retry.map(|v| v.to_str().unwrap().to_owned());
    let status = response.status().as_u16();
    let text = response.text().await?;
    assert!(!text.contains("\"status\"") && !text.contains("\"end\""));
    Ok((status, retry, text))
}

fn blobs(ids: &[impl AsRef<str>]) -> Value {
    let ids: Vec<&str> = ids.iter().map(AsRef::as_ref).collect();
    json!({"blobs": ids, "timeout_seconds": 60})
}

fn ok(id: &str, data: &[u8]) -> Found {
    let line = json!({"id": id, "status": "ok", "size": data.len()});
    (line, data.to_vec())
}

fn absent(id: &str) -> Found {
    (json!({"id": id, "status": "absent"}), Vec::new())
}

fn not_sent(id: &str, reason: &str) -> Found {
    let line = json!({"id": id, "status": "not_sent", "reason": reason});
    (line, Vec::new())
}

/// `assert_eq` would write many megabytes for a wrong content.
fn check(found: &[Found], expected: &[Found]) {
    let lines = |list: &[Found]| list.iter().map(|f| f.0.clone()).collect::<Vec<_>>();
    assert_eq!(lines(found), lines(expected));
    assert!(found == expected, "a content has wrong bytes");
}

/// Bytes that no compression makes smaller.
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed + 1;
    let words = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    });
    words.flatten().take(len).collect()
}

/// Runs `git` with exact bytes as its input and its output.
fn git_bytes(dir: &Path, args: &[&str], input: &[u8]) -> Vec<u8> {
    let mut child = Command::new("git")
        .args(args)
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

/// Commits `files`, and gives the IDs of their contents.
fn commit_files(source: &Path, files: &[(&str, &[u8])]) -> anyhow::Result<Vec<String>> {
    for (name, data) in files {
        std::fs::write(source.join(name), data)?;
    }
    git_in(source, &["add", "-A"])?;
    git_in(source, &["commit", "-q", "--allow-empty", "-m", "files"])?;
    let ids = files
        .iter()
        .map(|(name, _)| rev(source, &format!("HEAD:{name}")));
    ids.collect()
}

fn rev(source: &Path, name: &str) -> anyhow::Result<String> {
    Ok(git_in(source, &["rev-parse", name])?.trim().to_owned())
}

/// Commits `MANY` contents of 1 MiB, and gives their results.
fn commit_many(source: &Path) -> anyhow::Result<(Vec<String>, Vec<Found>)> {
    let data: Vec<_> = (0..MANY)
        .map(|n| (format!("many{n}"), noise(n as u64, MIB)))
        .collect();
    let files: Vec<_> = data.iter().map(|(n, d)| (n.as_str(), &d[..])).collect();
    let ids = commit_files(source, &files)?;
    let results = ids.iter().zip(&data).map(|(id, (_, d))| ok(id, d));
    let results = results.collect();
    Ok((ids, results))
}

fn push(server: &Server, repo: &str, source: &Path, spec: &str) -> TestResult {
    let url = server.repo_url("o", repo);
    git_in(source, &["push", "-q", "-f", &url, spec])?;
    Ok(())
}

const MAIN: &str = "HEAD:refs/heads/main";

/// Reads each object from the store.
fn remote(cfg: &mut Config) {
    cfg.cache.max_bytes = bytesize::ByteSize::b(1);
}

/// Keeps local packs only while a request uses them.
fn evicting(cfg: &mut Config) {
    cfg.wal.prefetch_packs = false;
    cfg.wal.remote_objects = false;
    cfg.cache.mode = walgit_config::CacheMode::Budget;
    cfg.cache.max_bytes = bytesize::ByteSize::b(0);
    cfg.cache.evict_idle_after = Duration::ZERO;
    // The commit-graph task also keeps the packs.
    cfg.git.commit_graph = false;
}

/// A server with local packs, and a host that reads each object from the store.
async fn both_sources() -> anyhow::Result<[Server; 2]> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let other = server.start_sibling_with(remote).await?;
    Ok([server, other])
}

/// Another host on the store of a server, with its own link to the store.
struct Host {
    base_url: String,
    link: Arc<FaultStore>,
    state: Arc<AppState>,
    _cache: tempfile::TempDir,
}

async fn behind_link(server: &Server, tweak: impl FnOnce(&mut Config)) -> anyhow::Result<Host> {
    let cache = tempfile::tempdir()?;
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    tweak(&mut cfg);
    let link = FaultStore::new(server.store.clone(), "host", 1);
    let state = AppState::new(Arc::new(cfg), link.clone()).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let app = walgit_server::router(state.clone())
        .into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(Host {
        base_url,
        link,
        state,
        _cache: cache,
    })
}

async fn open(state: &AppState) -> anyhow::Result<Arc<RepoHandle>> {
    let handle = state.registry.open(&RepoId::new("o", "r")?).await?;
    drop(handle.sync().await?);
    Ok(handle)
}

/// Runs a maintenance operation, and waits for its end.
async fn operate(server: &Server, name: &str, flags: &[&str]) -> TestResult {
    let flags = flags.iter().map(|f| ((*f).to_owned(), "1".to_owned()));
    let id = RepoId::new("o", "r")?;
    let task = ops::start(server.state.clone(), id, name, flags.collect()).await;
    let task = task.ok().unwrap();
    assert!(task.wait_done(Duration::from_mins(1)).await);
    task.outcome().unwrap().unwrap();
    Ok(())
}

/// Packs `ids`. The pack and its index are in the directory.
fn pack(source: &Path, ids: &[&str]) -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf)> {
    let dir = tempfile::tempdir()?;
    let prefix = dir.path().join("pack");
    let args = ["pack-objects", "-q", prefix.to_str().unwrap()];
    let checksum = git_bytes(source, &args, (ids.join("\n") + "\n").as_bytes());
    let checksum = String::from_utf8(checksum)?;
    let pack = dir.path().join(format!("pack-{}.pack", checksum.trim()));
    Ok((dir, pack))
}

/// Adds a pack. No check of the connectivity refuses it.
async fn add_pack(handle: &RepoHandle, pack: &Path) -> TestResult {
    let index = pack.with_extension("idx");
    handle.add_pack(pack, &index, 0, None).await?;
    drop(handle.sync().await?);
    Ok(())
}

/// Creates `main` at `tip`, and a record that refuses `blob` with `size`.
async fn refuse(handle: &RepoHandle, tip: &str, blob: &str, size: u64) -> TestResult {
    let blob = ObjectId::from_hex(blob.as_bytes())?;
    let name = "refs/heads/main".to_owned();
    let manifest = handle.manifest();
    let reason = RefusalReason::TooLarge;
    let record = AbsentRecord {
        object_format: manifest.object_format.clone(),
        blobs: Arc::new(AbsentSet::from_unsorted(vec![blob])),
        refused: Arc::new(BTreeMap::from([(blob, Refusal { reason, size })])),
        ranges: vec![ContentRange {
            name: name.clone(),
            content_from: tip.into(),
            ..Default::default()
        }],
        paths: Vec::new(),
    };
    let update = RefUpdate {
        name,
        new_oid: tip.into(),
        ..Default::default()
    };
    let txn = RefTransaction {
        updates: vec![update],
        ..Default::default()
    };
    let update = AbsentUpdate::new(&manifest, record);
    let publish = handle.publish_push_with_absent(None, txn, HashMap::new(), update, true);
    publish.await?;
    drop(handle.sync().await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_content_has_its_exact_bytes() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    std::os::unix::fs::symlink("some/target", source.join("link"))?;
    let end = b"{\"end\":true,\"results\":1}\n";
    let large = noise(1, 200_000);
    let files: [(&str, &[u8]); 6] = [
        ("nul", b"a\0b\xff\n\n"),
        ("crlf", b"a\r\nb\r\n"),
        ("open", b"no line feed"),
        ("empty", b""),
        ("end", end),
        ("large", &large),
    ];
    let mut ids = commit_files(&source, &files)?;
    ids.push(rev(&source, "HEAD:link")?);
    push(&servers[0], "r", &source, MAIN)?;
    let expected: Vec<Found> = ids
        .iter()
        .map(|id| ok(id, &git_bytes(&source, &["cat-file", "blob", id], b"")))
        .collect();
    assert_eq!(expected[6].1, b"some/target");
    for server in &servers {
        check(&read(&server.base_url, &blobs(&ids)).await?, &expected);
        // One result for each ID, at its first position.
        let twice = [&ids[2], &ids[0], &ids[2], &ids[0]];
        let once = [expected[2].clone(), expected[0].clone()];
        check(&read(&server.base_url, &blobs(&twice)).await?, &once);
    }
    assert!(servers[0].registry_has_packs("o", "r").await);
    assert!(!servers[1].registry_has_packs("o", "r").await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_id_has_its_status() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let module = format!("160000,{UNKNOWN},module");
    git_in(&source, &["update-index", "--add", "--cacheinfo", &module])?;
    git_in(&source, &["commit", "-q", "-m", "module"])?;
    std::fs::create_dir(source.join("module"))?;
    let files: [(&str, &[u8]); 3] = [("here", b"1"), ("long", b"12345"), ("refused", b"large")];
    let ids = commit_files(&source, &files)?;
    git_in(&source, &["tag", "-a", "-m", "tag", "v1"])?;
    let [commit, tree, tag] = ["HEAD", "HEAD^{tree}", "v1"].map(|n| rev(&source, n).unwrap());
    assert_eq!(rev(&source, "HEAD:module")?, UNKNOWN);

    let all = git_in(&source, &["rev-list", "--objects", "v1"])?;
    let all = all.lines().map(|line| line.split(' ').next().unwrap());
    let kept: Vec<&str> = all.filter(|id| *id != ids[2]).collect();
    let handle = open(&servers[0].state).await?;
    let (_dir, objects) = pack(&source, &kept)?;
    add_pack(&handle, &objects).await?;
    let long = "1".repeat(64);
    // Without a record, a missing content is absent.
    for server in &servers {
        let found = read(&server.base_url, &blobs(&[&ids[2]])).await?;
        check(&found, &[absent(&ids[2])]);
        let (status, answer) = get_blob(server, &format!("{commit}/refused")).await?;
        assert_eq!(status, 404, "{answer}");
    }
    // The size of the record, which differs from the size of the content here.
    refuse(&handle, &commit, &ids[2], 987).await?;
    let mut body = blobs(&[
        &ids[0], &ids[2], UNKNOWN, &ids[1], &tree, &commit, &tag, &long,
    ]);
    body["max_blob_bytes"] = json!(4);
    let line = |value: Value| (value, Vec::new());
    let expected = [
        ok(&ids[0], b"1"),
        line(json!({"id": ids[2], "status": "refused", "size": 987, "reason": "too_large"})),
        absent(UNKNOWN),
        line(json!({"id": ids[1], "status": "too_large", "size": 5})),
        line(json!({"id": tree, "status": "not_a_blob"})),
        line(json!({"id": commit, "status": "not_a_blob"})),
        line(json!({"id": tag, "status": "not_a_blob"})),
        absent(&long),
    ];
    for server in &servers {
        check(&read(&server.base_url, &body).await?, &expected);
    }

    // These hosts have no copy of the record.
    let key = &handle.manifest().absent_blobs.clone().unwrap().key;
    handle.store().delete(key, None).await?;
    for tweak in [|_: &mut Config| {}, remote] {
        let host = servers[0].start_sibling_with(tweak).await?;
        let answer = refusal(send(&host.base_url, "r", &body).await?).await?;
        assert_eq!(answer.0, 500, "{}", answer.2);
    }
    Ok(())
}

/// The packs of the answer lose their place in the manifest while the client does not read.
/// The host could remove them if the answer did not hold them. It holds them only because
/// the server does not load the complete answer into its memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_during_an_answer_changes_no_result() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    push(&server, "r", &source, MAIN)?;
    let (ids, expected) = commit_many(&source)?;
    push(&server, "r", &source, MAIN)?;
    let local = server.start_sibling_with(evicting).await?;
    let other = server.start_sibling_with(remote).await?;
    let mut readings = Vec::new();
    for host in [&local, &other] {
        let response = send(&host.base_url, "r", &blobs(&ids)).await?;
        readings.push(Reading::start(response).await?);
    }

    let before = open(&server.state).await?.manifest().packs.clone();
    operate(&server, "compact", &["force", "base"]).await?;
    assert_ne!(open(&server.state).await?.manifest().packs, before);
    let report = local.state.registry.evict_idle().await?;
    assert_eq!(report.evicted, 0, "{report:?}");
    for reading in readings {
        check(&reading.rest().await.unwrap(), &expected);
    }
    // Only the answer kept them.
    let report = local.state.registry.evict_idle().await?;
    assert_eq!(report.evicted, 1, "{report:?}");
    Ok(())
}

/// The contents of a deleted branch get a mark, and a batch deletes them from the store
/// during an answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marked_content_is_ok_until_its_delete() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start_with_tweak(|cfg| {
        cfg.cache.mode = walgit_config::CacheMode::Disk;
        cfg.packs.frozen_coverage_target = 0.0;
        cfg.maintenance.unused_contents_delay = Duration::from_millis(1);
        cfg.maintenance.deleted_contents_retention = Duration::from_millis(1);
    })
    .await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    push(&server, "r", &source, MAIN)?;
    let main = rev(&source, "HEAD")?;
    let (ids, expected) = commit_many(&source)?;
    push(&server, "r", &source, "HEAD:refs/heads/side")?;
    push(&server, "r", &source, ":refs/heads/side")?;
    let handle = open(&server.state).await?;
    let refs = json!([{"name": "refs/heads/main", "sha": main, "keep": "all"}]);
    // The first request only writes a number.
    for _ in 0..2 {
        let state = open(&server.state).await?.manifest().content_state;
        let body = json!({"state": state, "dry_run": false, "refs": refs});
        let url = format!("{}/o/r/api/unused-contents", server.base_url);
        let sent = reqwest::Client::new().post(url).body(body.to_string());
        sent.send().await?.text().await?;
    }
    let marks = async || -> anyhow::Result<usize> {
        let manifest = open(&server.state).await?.manifest();
        let marks = handle.load_unused(&manifest).await?;
        Ok(marks.iter().flat_map(|marks| marks.ids()).count())
    };
    assert_eq!(marks().await?, MANY);

    let local = server.start_sibling_with(|_| {}).await?;
    let other = server.start_sibling_with(remote).await?;
    let before = stored(&server).await?;
    for host in [&local, &other] {
        check(&read(&host.base_url, &blobs(&ids)).await?, &expected);
    }
    assert!(stored(&server).await? == before, "a read changed the store");
    assert_eq!(marks().await?, MANY);

    let first = send(&local.base_url, "r", &blobs(&ids)).await?;
    let first = Reading::start(first).await?;
    // Another host, because `other` has the last blocks of its first answer.
    let cold = server.start_sibling_with(remote).await?;
    let second = send(&cold.base_url, "r", &blobs(&ids)).await?;
    let second = Reading::start(second).await?;
    operate(&server, "delete-unused", &[]).await?;
    let report = open(&server.state).await?.expire_packs().await?;
    assert!(report.purged > 0 && report.remaining == 0, "{report:?}");
    for host in [&local, &cold] {
        let copy = host.state.registry.open(&RepoId::new("o", "r")?).await?;
        copy.sync_refs().await?;
        host.state.registry.remove_ended_packs().await?;
    }
    check(&first.rest().await.unwrap(), &expected);
    // The bytes left the store, so this answer has to break.
    let broken = second.rest().await.unwrap_err();
    assert!(broken.len() < MANY);
    check(&broken, &expected[..broken.len()]);
    let gone: Vec<Found> = ids.iter().map(|id| absent(id)).collect();
    for host in [&local, &cold] {
        check(&read(&host.base_url, &blobs(&ids)).await?, &gone);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_request_gets_the_next_contents() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let data = [1, 2, 3].map(|seed| noise(seed, 15 * MIB));
    let files: [(&str, &[u8]); 4] = [
        ("a", &data[0]),
        ("b", &data[1]),
        ("c", &data[2]),
        ("small", b"small"),
    ];
    let ids = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, MAIN)?;
    let all: Vec<Found> = ids.iter().zip(files).map(|(id, f)| ok(id, f.1)).collect();
    for server in &servers {
        let found = read(&server.base_url, &blobs(&ids)).await?;
        check(&found[..2], &all[..2]);
        // Also a small content after the limit waits.
        let left = [not_sent(&ids[2], "bytes"), not_sent(&ids[3], "bytes")];
        check(&found[2..], &left);
        let found = read(&server.base_url, &blobs(&ids[2..])).await?;
        check(&found, &all[2..]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_largest_content_is_ok() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let (largest, above) = (noise(1, 16 * MIB), noise(2, 16 * MIB + 1));
    let files: [(&str, &[u8]); 3] = [("a", &largest), ("b", &above), ("c", b"12345")];
    let ids = commit_files(&source, &files)?;
    push(&servers[0], "r", &source, MAIN)?;
    let too_large = |id: &str, size: usize| {
        let line = json!({"id": id, "status": "too_large", "size": size});
        (line, Vec::new())
    };
    for server in &servers {
        let found = read(&server.base_url, &blobs(&ids[..2])).await?;
        let expected = [ok(&ids[0], &largest), too_large(&ids[1], 16 * MIB + 1)];
        check(&found, &expected);
        let limits = [(5, ok(&ids[2], b"12345")), (4, too_large(&ids[2], 5))];
        for (limit, expected) in limits {
            let mut body = blobs(&ids[2..]);
            body["max_blob_bytes"] = json!(limit);
            check(&read(&server.base_url, &body).await?, &[expected]);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_between_the_sync_and_the_manifest() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    push(&server, "r", &source, MAIN)?;
    for tweak in [|cfg: &mut Config| cfg.wal.prefetch_packs = false, remote] {
        let host = behind_link(&server, tweak).await?;
        read(&host.base_url, &blobs(&[UNKNOWN])).await?;
        let handle = host.state.registry.open(&RepoId::new("o", "r")?).await?;
        let new = format!("between {}", host.base_url);
        let ids = commit_files(&source, &[("new", new.as_bytes())])?;

        let first = host.link.gate_next("get", "manifest.pb");
        let (url, body) = (host.base_url.clone(), blobs(&ids));
        let call = tokio::spawn(async move { read(&url, &body).await });
        first.entered().await;
        // This sync waits for the lock of the first one, and it gets the lock before the
        // read can take the manifest.
        let mut sync = Box::pin(async move { handle.sync_refs().await.map(drop) });
        assert!(futures::poll!(&mut sync).is_pending());
        let second = host.link.gate_next("get", "manifest.pb");
        first.release();
        let sync = tokio::spawn(sync);
        second.entered().await;
        push(&server, "r", &source, MAIN)?;
        second.release();
        sync.await??;
        check(&call.await??, &[ok(&ids[0], new.as_bytes())]);
    }
    Ok(())
}

/// The most memory for the decode of contents that the configuration permits to be the limit.
fn small_memory(cfg: &mut Config) {
    cfg.server.max_decode_bytes = bytesize::ByteSize::mib(32);
}

/// Packs `content` and a base of `base_len` bytes that repeats its first 64 KiB. The pack has
/// the content as a delta, so its read needs the base.
fn pack_delta(
    source: &Path,
    base_len: usize,
    content: &[u8],
) -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf, String)> {
    let start = content[..64 * 1024].iter().copied();
    let base: Vec<u8> = start.cycle().take(base_len).collect();
    let ids = commit_files(source, &[("base", &base), ("content", content)])?;
    let (dir, pack) = pack(source, &[&ids[0], &ids[1]])?;
    let list = git_in(source, &["verify-pack", "-v", pack.to_str().unwrap()])?;
    let line = list.lines().find(|line| line.starts_with(&ids[1])).unwrap();
    // An entry with a delta has 7 fields. The last two are its depth and its base.
    assert!(line.ends_with(&format!(" 1 {}", ids[0])), "{line}");
    Ok((dir, pack, ids[1].clone()))
}

/// A small content can need much memory. This is a final result, and it ends no answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_above_the_memory_limit_is_too_costly() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let content = noise(9, 64 * 1024);
    // Another source, because a push of its history could add a copy that costs less.
    let other = TestRepo::synthetic(1, 1)?;
    let (_dir, pack, id) = pack_delta(&other, 40 * MIB, &content.repeat(32))?;
    let handle = open(&server.state).await?;
    add_pack(&handle, &pack).await?;
    let largest = [1, 2].map(|seed| noise(seed, 16 * MIB));
    let files: [(&str, &[u8]); 4] = [
        ("a", &largest[0]),
        ("b", &largest[1]),
        ("empty", b""),
        ("small", b"1"),
    ];
    let mut ids = commit_files(&source, &files)?;
    push(&server, "r", &source, MAIN)?;
    ids.insert(3, id.clone());
    let costly = json!({"id": id, "status": "too_costly", "size": 2 * MIB});
    // Exactly 32 MiB of contents fit into an answer.
    let expected = [
        ok(&ids[0], &largest[0]),
        ok(&ids[1], &largest[1]),
        ok(&ids[2], b""),
        (costly.clone(), Vec::new()),
        not_sent(&ids[4], "bytes"),
    ];
    let next = [(costly, Vec::new()), ok(&ids[4], b"1"), absent(UNKNOWN)];
    for source in [|_: &mut Config| {}, remote] {
        let limited = server.start_sibling_with(|cfg| {
            source(cfg);
            small_memory(cfg);
        });
        let limited = limited.await?;
        check(&read(&limited.base_url, &blobs(&ids)).await?, &expected);
        let again = [ids[3].as_str(), ids[4].as_str(), UNKNOWN];
        check(&read(&limited.base_url, &blobs(&again)).await?, &next);
        // The default limit is sufficient for the same content.
        let host = server.start_sibling_with(source).await?;
        let found = read(&host.base_url, &blobs(&[&id])).await?;
        check(&found, &[ok(&id, &content.repeat(32))]);
    }
    Ok(())
}

/// The route for one blob has the same limit. Its error is not 404, because the content is
/// present, and not 503, because a repeat cannot help. A listing leaves out such a README, and
/// this is its final answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_blob_above_the_memory_limit_is_an_error() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    // A README must be UTF-8.
    let ascii: Vec<u8> = noise(9, 64 * 1024).iter().map(|byte| byte & 0x7f).collect();
    let content = ascii.repeat(32);
    let (_dir, pack, _) = pack_delta(&source, 40 * MIB, &content)?;
    let text = "a small text\n";
    std::fs::create_dir(source.join("dir"))?;
    commit_files(
        &source,
        &[("small", text.as_bytes()), ("dir/README.md", &content)],
    )?;
    // The push uses the delta again.
    let objects = source.join(".git/objects/pack");
    std::fs::create_dir_all(&objects)?;
    for file in [&pack, &pack.with_extension("idx")] {
        std::fs::copy(file, objects.join(file.file_name().unwrap()))?;
    }
    git_in(&source, &["repack", "-adq"])?;
    push(&server, "r", &source, MAIN)?;
    let get = async |host: &Server, path: &str| -> anyhow::Result<(u16, String)> {
        let url = format!("{}/o/r/api/blob/main/{path}", host.base_url);
        let answer = reqwest::get(url).await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    };
    let listing = async |host: &Server| -> anyhow::Result<Value> {
        let url = format!("{}/o/r/api/tree/main/dir", host.base_url);
        let answer = reqwest::get(url).await?.error_for_status()?;
        assert_ne!(answer.headers()["cache-control"], "no-store");
        let tree: Value = answer.json().await?;
        assert_eq!(tree["entries"][0]["size"], content.len());
        Ok(tree)
    };
    for tweak in [|_: &mut Config| {}, remote] {
        let limited = server.start_sibling_with(|cfg| {
            tweak(cfg);
            small_memory(cfg);
        });
        let limited = limited.await?;
        assert_eq!(listing(&limited).await?.get("readme"), None);
        for path in ["content", "content?raw"] {
            let (status, error) = get(&limited, path).await?;
            assert_eq!(status, 500, "{error}");
            assert!(error.contains("server.max_decode_bytes"), "{error}");
        }
        let small = get(&limited, "small?raw").await?;
        assert_eq!(small, (200, text.to_owned()));
        let host = server.start_sibling_with(tweak).await?;
        let (status, answer) = get(&host, "content").await?;
        assert_eq!(status, 200, "{answer}");
        let answer: Value = serde_json::from_str(&answer)?;
        assert_eq!(answer["size"], content.len());
        assert_eq!(answer["binary"], true);
        let readme = &listing(&host).await?["readme"]["contents"];
        assert_eq!(readme.as_str().map(str::as_bytes), Some(&content[..]));
    }
    Ok(())
}

async fn get_blob(host: &Server, path: &str) -> anyhow::Result<(u16, String)> {
    let url = format!("{}/o/r/api/blob/{path}", host.base_url);
    let answer = reqwest::get(url).await?;
    Ok((answer.status().as_u16(), answer.text().await?))
}

/// The steps of a chain do not live at the same time, so a deep chain needs no more memory
/// than a short one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_content_in_a_deep_chain_is_readable_with_a_small_limit() -> TestResult {
    const VERSIONS: usize = 51;
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let mut text: Vec<u8> = noise(5, 500_000)
        .iter()
        .flat_map(|byte| format!("{byte:02x}").into_bytes())
        .collect();
    let mut versions = Vec::new();
    for n in 0..VERSIONS {
        let at = (n + 1) * (text.len() / (VERSIONS + 2));
        text[at..at + 8].copy_from_slice(format!("{n:08}").as_bytes());
        let ids = commit_files(&source, &[("file.txt", &text)])?;
        versions.push((rev(&source, "HEAD")?, ids[0].clone(), text.clone()));
    }
    let repack = [
        "repack",
        "-adfq",
        "--depth=50",
        "--window=10",
        "--threads=1",
    ];
    git_in(&source, &repack)?;
    push(&server, "r", &source, MAIN)?;
    for tweak in [|_: &mut Config| {}, remote] {
        let limited = server.start_sibling_with(|cfg| {
            tweak(cfg);
            small_memory(cfg);
        });
        let limited = limited.await?;
        for (commit, id, text) in &versions {
            let found = read(&limited.base_url, &blobs(&[id])).await?;
            check(&found, &[ok(id, text)]);
            let (status, answer) = get_blob(&limited, &format!("{commit}/file.txt?raw")).await?;
            assert_eq!(status, 200, "{answer}");
            assert!(answer.as_bytes() == text, "wrong bytes");
        }
    }
    Ok(())
}

fn loose_path(id: &str) -> String {
    let (dir, name) = id.split_at(2);
    format!("objects/{dir}/{name}")
}

/// Puts a loose object of `from` into `repo`, under the name `id`.
fn add_loose(repo: &Path, id: &str, from: &Path, other: &str) -> TestResult {
    let to = repo.join(loose_path(id));
    std::fs::create_dir_all(to.parent().unwrap())?;
    std::fs::copy(from.join(".git").join(loose_path(other)), to)?;
    Ok(())
}

/// Changes the last half of an entry, so that its header stays readable.
fn damage_end(entry: &mut [u8]) {
    let half = entry.len() / 2;
    entry[half..].iter_mut().for_each(|byte| *byte ^= 0xff);
}

/// A host with a local pack that has `content`, the path of its repository, the ID of the
/// content, and a repository with loose objects for `content` and `wrong`.
struct Copies {
    host: Server,
    path: std::path::PathBuf,
    id: String,
    loose: tempfile::TempDir,
    wrong: String,
    _server: Server,
}

const TEXT: &str = "a content with more than one copy\n";

async fn copies() -> anyhow::Result<Copies> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let ids = commit_files(&source, &[("content", TEXT.repeat(5_000).as_bytes())])?;
    push(&server, "r", &source, MAIN)?;
    let host = server.start_sibling_with(|_| {}).await?;
    let path = open(&host.state).await?.local().path().to_owned();
    let loose = tempfile::tempdir()?;
    git_in(loose.path(), &["init", "-q"])?;
    let files: [(&str, &[u8]); 2] = [
        ("wrong", b"other bytes\n"),
        ("content", &TEXT.repeat(5_000).into_bytes()),
    ];
    let wrong = commit_files(loose.path(), &files)?.remove(0);
    let id = ids[0].clone();
    Ok(Copies {
        host,
        path,
        id,
        loose,
        wrong,
        _server: server,
    })
}

/// The damaged copy costs less, so the server reads it first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_good_copy_replaces_a_damaged_one() -> TestResult {
    let _places = PLACES.lock().await;
    let copies = copies().await?;
    add_loose(&copies.path, &copies.id, copies.loose.path(), &copies.id)?;
    damage(&copies.path, &copies.id, damage_end)?;
    let text = TEXT.repeat(5_000);
    let (status, answer) = get_blob(&copies.host, "main/content?raw").await?;
    assert_eq!(status, 200, "{answer}");
    assert!(answer == text, "wrong bytes");
    let found = read(&copies.host.base_url, &blobs(&[&copies.id])).await?;
    check(&found, &[ok(&copies.id, text.as_bytes())]);
    Ok(())
}

/// A present content without a good copy is not 404, and the answer has no internal text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_damaged_blob_is_an_error_without_its_reason() -> TestResult {
    let _places = PLACES.lock().await;
    let copies = copies().await?;
    damage(&copies.path, &copies.id, damage_end)?;
    let answer = get_blob(&copies.host, "main/content").await?;
    let text = "internal error: the content is not readable";
    assert_eq!(answer, (500, text.to_owned()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_with_the_bytes_of_another_object_is_an_error() -> TestResult {
    let _places = PLACES.lock().await;
    let copies = copies().await?;
    // The wrong copy is smaller, so the server reads it first. The pack has a good one.
    add_loose(&copies.path, &copies.id, copies.loose.path(), &copies.wrong)?;
    let (status, answer) = get_blob(&copies.host, "main/content?raw").await?;
    assert_eq!(status, 200, "{answer}");
    assert!(answer == TEXT.repeat(5_000), "wrong bytes");
    damage(&copies.path, &copies.id, damage_end)?;
    let (status, answer) = get_blob(&copies.host, "main/content?raw").await?;
    assert_eq!(status, 500, "{answer}");
    let answer = send(&copies.host.base_url, "r", &blobs(&[&copies.id])).await?;
    let answer = refusal(answer).await?;
    assert_eq!(answer.0, 500, "{}", answer.2);
    Ok(())
}

/// Two packs in the store have the content, and the smaller copy is damaged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_good_copy_in_the_store_replaces_a_damaged_one() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let content = noise(9, 64 * 1024).repeat(2);
    commit_files(&source, &[("content", &content)])?;
    push(&server, "r", &source, MAIN)?;
    let before = pack_keys(&server).await?;
    // The base makes this copy the expensive one.
    let other = TestRepo::synthetic(1, 1)?;
    let (_dir, pack, id) = pack_delta(&other, 4 * MIB, &content)?;
    let handle = open(&server.state).await?;
    add_pack(&handle, &pack).await?;
    let [key] = &before[..] else {
        panic!("{before:?}");
    };
    let (_, bytes) = server.store.get_bytes(key).await?.unwrap();
    let mut bytes = bytes.to_vec();
    // The noise does not become smaller, so the content is most of the pack.
    let half = bytes.len() / 2;
    bytes[half..half + 100]
        .iter_mut()
        .for_each(|byte| *byte ^= 0xff);
    server.store.delete(key, None).await?;
    let mode = walgit_store::PutMode::Overwrite;
    server.store.put_bytes(key, bytes, mode).await?;

    let host = server.start_sibling_with(remote).await?;
    let found = read(&host.base_url, &blobs(&[&id])).await?;
    check(&found, &[ok(&id, &content)]);
    let (status, answer) = get_blob(&host, "main/content").await?;
    assert_eq!(status, 200, "{answer}");

    // The limit is sufficient only for the damaged copy.
    let small = behind_link(&server, |cfg| {
        remote(cfg);
        cfg.server.max_decode_bytes = bytesize::ByteSize::mib(6);
    });
    let found = read(&small.await?.base_url, &blobs(&[&id])).await?;
    let costly = json!({"id": id, "status": "too_costly", "size": content.len()});
    check(&found, &[(costly, Vec::new())]);
    Ok(())
}

/// An error that can go away says nothing about a copy, so the other copy must not hide it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_error_of_a_copy_ends_the_read() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    // This copy is larger than one block, so its header can be in the cache without its end.
    let content = noise(9, 64 * 1024).repeat(32);
    commit_files(&source, &[("content", &content)])?;
    push(&server, "r", &source, MAIN)?;
    let cheap = pack_keys(&server).await?;
    // The base makes this copy the expensive one.
    let other = TestRepo::synthetic(1, 1)?;
    let (_dir, pack, id) = pack_delta(&other, 4 * MIB, &content)?;
    let handle = open(&server.state).await?;
    add_pack(&handle, &pack).await?;

    let host = behind_link(&server, remote).await?;
    // The indexes are on the host after this, but not the headers.
    read(&host.base_url, &blobs(&[UNKNOWN])).await?;
    let handle = host.state.registry.open(&RepoId::new("o", "r")?).await?;
    let packs = handle.remote().unwrap();
    let object = ObjectId::from_hex(id.as_bytes())?;
    let broken = || {
        let plan = FaultPlan {
            p_err_before: 1.0,
            ..FaultPlan::default()
        };
        host.link.set(plan.with_only(&[&cheap[0]]));
    };

    broken();
    assert!(packs.content_copies(&object).await.is_err());
    host.link.heal();
    // Both headers are in the cache after this, so the next error is in the content.
    assert_eq!(packs.content_copies(&object).await?.len(), 2);
    broken();
    let answer = refusal(send(&host.base_url, "r", &blobs(&[&id])).await?).await?;
    assert_eq!(answer.0, 503, "{}", answer.2);
    host.link.heal();
    let found = read(&host.base_url, &blobs(&[&id])).await?;
    check(&found, &[ok(&id, &content)]);
    Ok(())
}

/// The memory is sufficient for one of the two contents. The first read hangs in the store, so
/// the second one waits until its time limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_blob_from_the_store_keeps_its_memory_during_its_read() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    std::fs::create_dir(source.join("dir"))?;
    let (first, second) = (noise(1, 2 * MIB), noise(2, 2 * MIB));
    // Each content has its own pack, so the second read waits for no block of the first one.
    let mut ids = commit_files(&source, &[("dir/README.md", &first)])?;
    push(&server, "r", &source, MAIN)?;
    let [pack] = &pack_keys(&server).await?[..] else {
        panic!("not one pack");
    };
    ids.extend(commit_files(&source, &[("second", &second)])?);
    push(&server, "r", &source, MAIN)?;
    for path in ["blob/main/dir/README.md", "tree/main/dir"] {
        let host = behind_link(&server, |cfg| {
            remote(cfg);
            cfg.server.max_decode_bytes = bytesize::ByteSize::mib(6);
        });
        let host = host.await?;
        // The commits, the trees and the headers are in the cache after this.
        for warm in ["tree/main", "commits?ref=main&path=dir"] {
            let url = format!("{}/o/r/api/{warm}", host.base_url);
            assert_eq!(reqwest::get(url).await?.status(), 200, "{warm}");
        }
        let mut headers = blobs(&ids);
        headers["max_blob_bytes"] = json!(1);
        read(&host.base_url, &headers).await?;

        let gate = host.link.gate_next("get", pack);
        let url = format!("{}/o/r/api/{path}", host.base_url);
        let hangs = tokio::spawn(reqwest::get(url));
        tokio::time::timeout(Duration::from_secs(20), gate.entered()).await?;
        let mut waits = blobs(&ids[1..]);
        waits["timeout_seconds"] = json!(1);
        let answer = refusal(send(&host.base_url, "r", &waits).await?).await?;
        assert_eq!(answer.0, 503, "{path}: {}", answer.2);
        gate.release();
        assert_eq!(hangs.await??.status(), 200, "{path}");
        let found = read(&host.base_url, &blobs(&ids[1..])).await?;
        check(&found, &[ok(&ids[1], &second)]);
    }
    Ok(())
}

async fn pack_keys(server: &Server) -> anyhow::Result<Vec<String>> {
    let keys = stored(server).await?.into_keys();
    Ok(keys.filter(|key| key.contains(".pack")).collect())
}

/// The server reads only the start of a delta for its size, so damage after the start changes
/// no `too_large`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_delta_in_the_store_is_an_error() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let mut content = noise(9, 64 * 1024);
    content.extend(noise(2, 30_000));
    let (_dir, pack, id) = pack_delta(&source, 300_000, &content)?;
    let handle = open(&server.state).await?;
    add_pack(&handle, &pack).await?;
    let mut keys = server.store.list("", None);
    let mut stored = Vec::new();
    while let Some(entry) = keys.next().await {
        stored.push(entry?.key);
    }
    let key = stored.iter().find(|key| key.contains(".pack")).unwrap();
    let list = git_in(&source, &["verify-pack", "-v", pack.to_str().unwrap()])?;
    let line = list.lines().find(|line| line.starts_with(&id)).unwrap();
    let fields: Vec<&str> = line.split_whitespace().collect();
    let (size, offset): (usize, usize) = (fields[3].parse()?, fields[4].parse()?);
    let (_, bytes) = server.store.get_bytes(key).await?.unwrap();
    let mut bytes = bytes.to_vec();
    for byte in &mut bytes[offset + size / 2..offset + size] {
        *byte ^= 0xff;
    }
    server.store.delete(key, None).await?;
    server
        .store
        .put_bytes(key, bytes, walgit_store::PutMode::Overwrite)
        .await?;

    let host = server.start_sibling_with(remote).await?;
    let mut body = blobs(&[&id]);
    let answer = refusal(send(&host.base_url, "r", &body).await?).await?;
    assert_eq!(answer.0, 500, "{}", answer.2);
    body["max_blob_bytes"] = json!(1);
    let line = json!({"id": id, "status": "too_large", "size": content.len()});
    check(&read(&host.base_url, &body).await?, &[(line, Vec::new())]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sha256_repository_has_the_same_results() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    let url = format!("{}/o/r?object_format=sha256", server.base_url);
    let created = reqwest::Client::new().put(url).send().await?;
    assert!(created.status().is_success(), "{}", created.status());
    let source = tempfile::tempdir()?;
    git_in(source.path(), &["init", "-q", "--object-format=sha256"])?;
    let large = noise(1, 200_000);
    let ids = commit_files(source.path(), &[("a", &large), ("b", b"1")])?;
    push(&server, "r", source.path(), MAIN)?;
    let unknown = "ab".repeat(32);
    let other = server.start_sibling_with(remote).await?;
    let tree = rev(source.path(), "HEAD^{tree}")?;
    // The last ID has the other object format.
    let body = blobs(&[&ids[0], &unknown, &ids[1], &tree, UNKNOWN]);
    let expected = [
        ok(&ids[0], &large),
        absent(&unknown),
        ok(&ids[1], b"1"),
        (json!({"id": tree, "status": "not_a_blob"}), Vec::new()),
        absent(UNKNOWN),
    ];
    for host in [&server, &other] {
        check(&read(&host.base_url, &body).await?, &expected);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_is_complete_with_http2() -> TestResult {
    use http_body_util::BodyExt as _;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let (ids, expected) = commit_many(&source)?;
    push(&server, "r", &source, MAIN)?;
    // The listener of production, because only it divides the parts of an HTTP/2 answer.
    // The socket keeps the port, and it does not listen.
    let port = tokio::net::TcpSocket::new_v4()?;
    port.set_reuseaddr(true)?;
    port.bind("127.0.0.1:0".parse()?)?;
    let address = port.local_addr()?;
    let cache = tempfile::tempdir()?;
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    cfg.server.listen = address;
    let state = walgit_server::AppState::new(std::sync::Arc::new(cfg), server.store.clone());
    tokio::spawn(walgit_server::serve(state.await?, std::future::pending()));
    let connect = async {
        loop {
            if let Ok(stream) = tokio::net::TcpStream::connect(address).await {
                return stream;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let stream = tokio::time::timeout(Duration::from_secs(20), connect).await?;
    let handshake =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream));
    let (mut client, connection) = handshake.await?;
    let connection = tokio::spawn(connection);
    let request = hyper::Request::post(format!("http://{address}/o/r/api/blobs"))
        .body(blobs(&ids).to_string())?;
    let response = client.send_request(request).await?;
    assert_eq!(response.version(), hyper::Version::HTTP_2);
    assert_eq!(response.status(), 200);
    let body = response.into_body().collect().await?.to_bytes();
    let (results, complete) = parse(&body);
    assert!(complete);
    check(&results, &expected);
    drop(client);
    connection.await??;
    Ok(())
}

/// Changes the entry of an object in the local pack that has it.
fn damage(repo: &Path, id: &str, change: impl Fn(&mut [u8])) -> TestResult {
    for entry in std::fs::read_dir(repo.join("objects/pack"))? {
        let index = entry?.path();
        if index.extension().is_none_or(|e| e != "idx") {
            continue;
        }
        let list = git_in(repo, &["verify-pack", "-v", index.to_str().unwrap()])?;
        let Some(line) = list.lines().find(|line| line.starts_with(id)) else {
            continue;
        };
        let fields: Vec<&str> = line.split_whitespace().collect();
        let (size, offset): (usize, usize) = (fields[3].parse()?, fields[4].parse()?);
        let pack = index.with_extension("pack");
        let mut bytes = std::fs::read(&pack)?;
        change(&mut bytes[offset..offset + size]);
        std::fs::remove_file(&pack)?;
        std::fs::write(&pack, bytes)?;
        return Ok(());
    }
    anyhow::bail!("no local pack has {id}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_content_breaks_the_answer() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    // The server sends a part of the first content before it finds the damage.
    let (good, bad) = (noise(1, 4 * MIB), noise(2, 10_000));
    let ids = commit_files(&source, &[("a", &good), ("b", &bad), ("c", b"last")])?;
    push(&server, "r", &source, MAIN)?;
    let host = server.start_sibling_with(|_| {}).await?;
    let end_of_entry = |entry: &mut [u8]| {
        let half = entry.len() / 2;
        entry[half..].iter_mut().for_each(|byte| *byte ^= 0xff);
    };
    damage(
        open(&host.state).await?.local().path(),
        &ids[1],
        end_of_entry,
    )?;

    let response = send(&host.base_url, "r", &blobs(&ids)).await?;
    let broken = Reading::start(response).await?.rest().await.unwrap_err();
    // The break can also remove the last bytes that the server wrote.
    check(&broken, &[ok(&ids[0], &good)][..broken.len()]);
    let answer = refusal(send(&host.base_url, "r", &blobs(&ids[1..])).await?).await?;
    assert_eq!(answer.0, 500, "{}", answer.2);

    // Not even the kind and the size are readable. No object has the type 0.
    let host = server.start_sibling_with(|_| {}).await?;
    let path = open(&host.state).await?.local().path().to_owned();
    damage(&path, &ids[1], |entry| entry[0] &= 0x8f)?;
    let answer = refusal(send(&host.base_url, "r", &blobs(&ids[1..])).await?).await?;
    assert_eq!(answer.0, 500, "{}", answer.2);
    Ok(())
}

/// An index that gives the entry of another content for an ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_with_a_wrong_hash_is_an_error() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let ids = commit_files(&source, &[("a", b"another content")])?;
    let (_dir, pack) = pack(&source, &[&ids[0]])?;
    let index = pack.with_extension("idx");
    // Version 2: 8 bytes, 256 counts, the only ID, its CRC and offset, and two checksums.
    let mut bytes = std::fs::read(&index)?;
    assert_eq!(bytes.len(), 8 + 1024 + 20 + 4 + 4 + 40);
    let wrong = ObjectId::from_hex(UNKNOWN.as_bytes())?;
    for first in 0..256 {
        let count = u32::from(first >= usize::from(wrong.as_slice()[0]));
        bytes[8 + 4 * first..][..4].copy_from_slice(&count.to_be_bytes());
    }
    bytes[1032..1052].copy_from_slice(wrong.as_slice());
    let end = bytes.len() - 20;
    let mut hasher = gix_hash::hasher(gix_hash::Kind::Sha1);
    hasher.update(&bytes[..end]);
    bytes[end..].copy_from_slice(hasher.try_finalize()?.as_slice());
    std::fs::remove_file(&index)?;
    std::fs::write(&index, bytes)?;
    let handle = open(&servers[0].state).await?;
    add_pack(&handle, &pack).await?;
    for server in &servers {
        let response = send(&server.base_url, "r", &blobs(&[UNKNOWN])).await?;
        let answer = refusal(response).await?;
        assert_eq!(answer.0, 500, "{}", answer.2);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_error_is_never_absent() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let (ids, expected) = commit_many(&source)?;
    push(&server, "r", &source, MAIN)?;
    let host = behind_link(&server, remote).await?;
    let refused = || FaultPlan {
        p_err_before: 1.0,
        ..FaultPlan::default()
    };

    host.link.set(refused().with_only(&[".idx"]));
    let answer = refusal(send(&host.base_url, "r", &blobs(&ids)).await?).await?;
    assert_eq!(answer.0, 503, "{}", answer.2);
    host.link.heal();
    read(&host.base_url, &blobs(&[UNKNOWN])).await?;
    for key in [".pack", "manifest.pb"] {
        host.link.set(refused().with_only(&[key]));
        let answer = refusal(send(&host.base_url, "r", &blobs(&ids)).await?).await?;
        assert_eq!(answer.0, 503, "{key}: {}", answer.2);
        assert_eq!(answer.1.as_deref(), Some("15"), "{key}");
    }
    host.link.heal();

    let response = send(&host.base_url, "r", &blobs(&ids)).await?;
    let reading = Reading::start(response).await?;
    host.link.set(refused().with_only(&[".pack"]));
    let broken = reading.rest().await.unwrap_err();
    assert!(!broken.is_empty() && broken.len() < MANY);
    check(&broken, &expected[..broken.len()]);
    host.link.heal();
    check(&read(&host.base_url, &blobs(&ids)).await?, &expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_input_has_its_status() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let many: Vec<String> = (0..1001).map(|n| format!("{n:040x}")).collect();
    let most = read(&server.base_url, &blobs(&many[..1000])).await?;
    assert_eq!(most.len(), 1000);
    let with = |key: &str, value: u64| json!({"blobs": [UNKNOWN], key: value});
    for (body, status) in [
        (blobs(&many), 413),
        (json!({"blobs": ["1".repeat(MIB)]}), 413),
        (blobs(&["1111111"]), 400),
        (blobs(&["A".repeat(40)]), 400),
        (blobs(&["main"]), 400),
        (with("other", 1), 400),
        (json!({}), 400),
        (json!({"blobs": []}), 400),
        (with("max_blob_bytes", 0), 400),
        (with("max_blob_bytes", 16_777_217), 400),
        (with("timeout_seconds", 0), 400),
        (with("timeout_seconds", 61), 400),
    ] {
        let response = send(&server.base_url, "r", &body).await?;
        let kind = response.headers()["content-type"].to_str()?.to_owned();
        assert!(kind.starts_with("text/plain"), "{kind}");
        let answer = refusal(response).await?;
        assert_eq!(answer.0, status, "{}", answer.2);
    }
    for (key, value) in [("max_blob_bytes", 16_777_216), ("timeout_seconds", 60)] {
        let found = read(&server.base_url, &with(key, value)).await?;
        check(&found, &[absent(UNKNOWN)]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_answer_needs_the_permission() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let ids = commit_files(&source, &[("a", b"text")])?;
    push(&server, "r", &source, MAIN)?;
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
    for (repo, token, status) in [
        ("r", None, 401),
        ("r", Some("wrong"), 401),
        ("none", None, 401),
        ("none", Some("secret"), 404),
        ("r", Some("secret"), 200),
    ] {
        let url = format!("{}/o/{repo}/api/blobs", closed.base_url);
        let mut request = reqwest::Client::new().post(url);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.body(blobs(&ids).to_string()).send().await?;
        assert_eq!(response.status(), status, "{repo} {token:?}");
    }
    let elsewhere = |cfg: &mut Config| cfg.placement.serve_exclude = vec!["o/r".into()];
    let elsewhere = server.start_sibling_with(elsewhere).await?;
    let answer = refusal(send(&elsewhere.base_url, "r", &blobs(&ids)).await?).await?;
    assert_eq!((answer.0, answer.1.as_deref()), (503, Some("15")));
    assert!(answer.2.contains("not served"), "{}", answer.2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_repository_with_a_name_has_its_own_contents() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let ids = commit_files(&source, &[("a", b"text")])?;
    push(&servers[0], "r", &source, MAIN)?;
    for server in &servers {
        let found = read(&server.base_url, &blobs(&ids)).await?;
        check(&found, &[ok(&ids[0], b"text")]);
    }
    let url = format!("{}/o/r", servers[0].base_url);
    let deleted = reqwest::Client::new().delete(url).send().await?;
    assert!(deleted.status().is_success(), "{}", deleted.status());
    for server in &servers {
        let answer = refusal(send(&server.base_url, "r", &blobs(&ids)).await?).await?;
        assert_eq!(answer.0, 404, "{}", answer.2);
    }
    servers[0].put_repo("o", "r").await?;
    for server in &servers {
        let found = read(&server.base_url, &blobs(&ids)).await?;
        check(&found, &[absent(&ids[0])]);
    }
    Ok(())
}

/// A layer that compresses would hold back the results, and it accepts this content type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_has_no_compression_and_no_cache() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let text = "the same line\n".repeat(10_000);
    let ids = commit_files(&source, &[("a", text.as_bytes())])?;
    push(&server, "r", &source, MAIN)?;
    for base in ["api", "api-browser"] {
        let url = format!("{}/o/r/{base}/blobs", server.base_url);
        let request = reqwest::Client::new().post(url);
        let request = request.header("accept-encoding", "gzip, br, zstd");
        let response = request.body(blobs(&ids).to_string()).send().await?;
        let headers = response.headers();
        assert_eq!(headers.get("content-encoding"), None);
        assert_eq!(headers["content-type"], "application/octet-stream");
        assert_eq!(headers["cache-control"], "no-store");
        let found = Reading::start(response).await?.rest().await.unwrap();
        check(&found, &[ok(&ids[0], text.as_bytes())]);
    }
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
async fn a_read_changes_nothing() -> TestResult {
    let _places = PLACES.lock().await;
    let servers = both_sources().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let mut ids = commit_files(&source, &[("a", b"1"), ("b", b"2")])?;
    ids.extend([UNKNOWN.to_owned(), rev(&source, "HEAD")?]);
    push(&servers[0], "r", &source, MAIN)?;
    let handle = open(&servers[0].state).await?;
    let refs = || git_in(handle.local().path(), &["for-each-ref"]);
    let before = (stored(&servers[0]).await?, refs()?);
    assert!(before.1.contains(&ids[3]), "{}", before.1);
    for server in &servers {
        assert_eq!(read(&server.base_url, &blobs(&ids)).await?.len(), 4);
    }
    assert_eq!((stored(&servers[0]).await?, refs()?), before);
    Ok(())
}

/// The end line comes after the return of the place, so a caller can repeat at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_callers_that_repeat_always_have_a_place() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let source = TestRepo::synthetic(1, 1)?;
    let ids = commit_files(&source, &[("a", b"1"), ("b", b"2")])?;
    push(&server, "r", &source, MAIN)?;
    let callers = (0..4).map(|_| async {
        for _ in 0..50 {
            read(&server.base_url, &blobs(&ids)).await?;
        }
        anyhow::Ok(())
    });
    futures::future::try_join_all(callers).await?;
    Ok(())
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

const REPOS: [&str; 4] = ["r0", "r1", "r2", "r3"];

/// Waits until all 4 places are free: 4 answers have a place at the same time. Each one is
/// larger than the buffers of its connection. The complete read then gives the places back.
async fn until_free(base_url: &str, body: &Value) -> TestResult {
    let free = async {
        let mut readings = Vec::new();
        while readings.len() < REPOS.len() {
            let response = send(base_url, REPOS[readings.len()], body).await?;
            if response.status() == 200 {
                readings.push(Reading::start(response).await?);
                continue;
            }
            let answer = refusal(response).await?;
            anyhow::ensure!(answer.2.contains("all places"), "{}", answer.2);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for reading in readings {
            assert_eq!(reading.rest().await.unwrap().len(), MANY);
        }
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), free).await?
}

/// All places are in use.
async fn expect_full(base_url: &str) -> TestResult {
    let started = Instant::now();
    let answer = refusal(send(base_url, "r0", &blobs(&[UNKNOWN])).await?).await?;
    assert_eq!((answer.0, answer.1.as_deref()), (503, Some("15")));
    assert!(answer.2.contains("all places"), "{}", answer.2);
    assert!(started.elapsed() < Duration::from_secs(5));
    Ok(())
}

#[test]
fn a_hung_or_closed_read_gives_its_place_back() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(async { tokio::spawn(hung_reads()).await });
    // The usual end of a runtime waits for its blocking threads. If a read does not end, the
    // test must fail and not hang.
    runtime.shutdown_background();
    result?
}

async fn hung_reads() -> TestResult {
    let _places = PLACES.lock().await;
    let server = Server::start().await?;
    let source = TestRepo::synthetic(1, 1)?;
    let (ids, expected) = commit_many(&source)?;
    let host = behind_link(&server, remote).await?;
    let unknown = blobs(&[UNKNOWN]);
    for repo in REPOS {
        server.put_repo("o", repo).await?;
        push(&server, repo, &source, MAIN)?;
        // This opens the repository, but reads no pack.
        assert_eq!(send(&host.base_url, repo, &unknown).await?.status(), 200);
    }
    until_free(&server.base_url, &blobs(&ids)).await?;

    // The clients read only the first bytes, and then close their connections.
    let mut readings = Vec::new();
    for repo in REPOS {
        let response = send(&server.base_url, repo, &blobs(&ids)).await?;
        readings.push(Reading::start(response).await?);
    }
    expect_full(&server.base_url).await?;
    drop(readings);
    until_free(&server.base_url, &blobs(&ids)).await?;

    let hang = || {
        let plan = FaultPlan {
            p_hang: 1.0,
            ..FaultPlan::default()
        };
        host.link.set(plan.with_only(&[".pack"]));
    };
    let hangs = || host.link.stats().hang.load(Ordering::Relaxed);
    let start = |seconds: u64| {
        REPOS.map(|repo| {
            let url = host.base_url.clone();
            let body = json!({"blobs": ids, "timeout_seconds": seconds});
            tokio::spawn(async move { send(&url, repo, &body).await })
        })
    };
    hang();
    let calls = start(60);
    until(|| hangs() >= 4).await?;
    expect_full(&server.base_url).await?;
    for call in calls {
        // This closes the connection.
        call.abort();
    }
    until_free(&server.base_url, &blobs(&ids)).await?;

    // The time limit ends before the first result.
    let before = hangs();
    let calls = start(2);
    until(|| hangs() >= before + 4).await?;
    for call in calls {
        let late = tokio::time::timeout(Duration::from_secs(20), call).await???;
        let late = refusal(late).await?;
        assert_eq!((late.0, late.1.as_deref()), (503, Some("15")));
        assert!(late.2.contains("time limit"), "{}", late.2);
    }
    until_free(&server.base_url, &blobs(&ids)).await?;

    // The time limit ends after the first result.
    host.link.heal();
    let body = json!({"blobs": ids, "timeout_seconds": 5});
    let reading = Reading::start(send(&host.base_url, "r0", &body).await?).await?;
    hang();
    let found = tokio::time::timeout(Duration::from_secs(20), reading.rest()).await?;
    let found = found.unwrap();
    let sent = found.iter().filter(|f| f.0["status"] == "ok").count();
    assert!(sent > 0 && sent < MANY, "{sent}");
    let left = ids[sent..].iter().map(|id| not_sent(id, "time"));
    let all: Vec<Found> = expected[..sent].iter().cloned().chain(left).collect();
    check(&found, &all);
    until_free(&server.base_url, &blobs(&ids)).await
}
