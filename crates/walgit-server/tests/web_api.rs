// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::string_slice, clippy::unwrap_used)]

//! web/API.md §6 conformance for the read-only JSON API.

mod harness;

use harness::{Server, git_in};
use serde_json::Value;

type TestResult = anyhow::Result<()>;

async fn get(
    server: &Server,
    path: &str,
) -> anyhow::Result<(reqwest::StatusCode, String, Option<String>)> {
    let resp = reqwest::Client::new()
        .get(format!("{}{path}", server.base_url))
        .header("Accept", "application/json")
        .send()
        .await?;
    let status = resp.status();
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(std::string::ToString::to_string);
    let text = resp.text().await?;
    Ok((status, text, ct))
}

async fn get_h(
    server: &Server,
    path: &str,
    extra: &[(&str, &str)],
) -> anyhow::Result<(reqwest::StatusCode, String, reqwest::header::HeaderMap)> {
    let mut req = reqwest::Client::new()
        .get(format!("{}{path}", server.base_url))
        .header("Accept", "application/json");
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    let resp = req.send().await?;
    let status = resp.status();
    let headers = resp.headers().clone();
    let text = resp.text().await?;
    Ok((status, text, headers))
}
fn hdr(h: &reqwest::header::HeaderMap, k: &str) -> String {
    h.get(k)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

async fn json(server: &Server, path: &str) -> anyhow::Result<Value> {
    let (status, text, ct) = get(server, path).await?;
    anyhow::ensure!(status.is_success(), "GET {path} -> {status}: {text}");
    anyhow::ensure!(
        ct.as_deref().unwrap_or("").starts_with("application/json"),
        "content-type {ct:?}"
    );
    Ok(serde_json::from_str(&text)?)
}

/// Build a source repo with the shapes the UI cares about and push it.
fn fixture(server: &Server) -> anyhow::Result<std::path::PathBuf> {
    let dir = tempfile::tempdir()?.keep(); // TODO(hermetic): keep TempDir in fixture
    git_in(&dir, &["init", "-q", "-b", "main"])?;
    git_in(&dir, &["config", "user.email", "t@t"])?;
    git_in(&dir, &["config", "user.name", "Tester"])?;
    std::fs::write(dir.join("README.md"), "# Title\n\nhello\n")?;
    std::fs::create_dir_all(dir.join("src/inner"))?;
    std::fs::write(dir.join("src/main.rs"), "fn main() {}\n")?;
    std::fs::write(dir.join("src/inner/x.txt"), "x\n")?;
    std::fs::write(dir.join("bin.dat"), [0u8, 159, 146, 150, 0, 1, 2])?;
    std::fs::write(dir.join("big.txt"), vec![b'a'; 2 * 1024 * 1024 + 1])?;
    git_in(&dir, &["add", "."])?;
    git_in(&dir, &["commit", "-q", "-m", "initial\n\nbody line"])?;
    // feature/x branch with a nested dir named after a path segment, plus rename.
    git_in(&dir, &["checkout", "-q", "-b", "feature/x"])?;
    std::fs::create_dir_all(dir.join("dir"))?;
    std::fs::write(dir.join("dir/f.txt"), "f\n")?;
    git_in(&dir, &["mv", "src/main.rs", "src/app.rs"])?;
    git_in(&dir, &["add", "."])?;
    git_in(&dir, &["commit", "-q", "-m", "feature work"])?;
    git_in(&dir, &["checkout", "-q", "main"])?;
    std::fs::write(dir.join("src/inner/x.txt"), "xx\n")?;
    git_in(&dir, &["commit", "-qam", "second on main"])?;
    git_in(
        &dir,
        &["merge", "-q", "--no-ff", "-m", "merge feature", "feature/x"],
    )?;
    git_in(&dir, &["tag", "-a", "v1.0", "-m", "release"])?;
    git_in(
        &dir,
        &[
            "-c",
            "tag.forceSignAnnotated=false",
            "-c",
            "tag.gpgsign=false",
            "tag",
            "light",
        ],
    )?;
    for _ in 0..40 {
        git_in(&dir, &["commit", "-q", "--allow-empty", "-m", "filler"])?;
    }
    git_in(
        &dir,
        &["push", "-q", "--mirror", &server.repo_url("o", "r")],
    )?;
    Ok(dir)
}

/// web/API.md §6 against one server (called for the local-packs instance and
/// for a sibling that serves the same repo remotely).
#[allow(clippy::many_single_char_names)]
async fn conformance(
    server: &Server,
    src: &std::path::Path,
    head: &str,
    feature: &str,
    v1_peeled: &str,
) -> TestResult {
    // owners
    assert_eq!(
        json(server, "/services/api/owners").await?,
        serde_json::json!(["o"])
    );
    assert_eq!(
        json(server, "/services/api/owners/o").await?,
        serde_json::json!(["r"])
    );

    // refs: O(1) head only, ETag + 304
    let (st, text, h) = get_h(server, "/o/r/api/refs", &[]).await?;
    assert_eq!(st, 200);
    let refs: Value = serde_json::from_str(&text)?;
    assert_eq!(refs["head"]["name"], "main");
    assert_eq!(refs["head"]["sha"], head);
    let etag = hdr(&h, "etag");
    assert_eq!(etag, format!("\"{head}\""));
    assert!(hdr(&h, "cache-control").contains("stale-while-revalidate"));
    let (st, _, _) = get_h(server, "/o/r/api/refs", &[("If-None-Match", &etag)]).await?;
    assert_eq!(st, 304);
    // ref lists: paged, sorted, filtered
    let p = json(server, "/o/r/api/refs/branches?n=1").await?;
    assert_eq!(p["refs"][0]["name"], "feature/x");
    assert_eq!(p["more"], true);
    let p = json(server, "/o/r/api/refs/branches?after=feature/x&n=5").await?;
    assert_eq!(p["refs"][0]["name"], "main");
    assert_eq!(p["refs"][0]["sha"], head);
    assert_eq!(p["more"], false);
    let p = json(server, "/o/r/api/refs/branches?q=AIN").await?;
    assert_eq!(p["refs"].as_array().unwrap().len(), 1);
    let p = json(server, "/o/r/api/refs/branches?prefix=feature").await?;
    assert_eq!(p["refs"][0]["name"], "feature/x");
    let p = json(server, "/o/r/api/refs/tags").await?;
    let tags = p["refs"].as_array().unwrap();
    assert_eq!(tags.len(), 2);
    let v1 = tags.iter().find(|t| t["name"] == "v1.0").unwrap();
    assert_eq!(v1["sha"], v1_peeled, "annotated tag sha must be peeled");
    assert_eq!(get(server, "/o/r/api/refs/nope").await?.0, 404);
    // SSE form
    let (st, body, h) = get_h(
        server,
        "/o/r/api/refs/tags",
        &[("Accept", "text/event-stream")],
    )
    .await?;
    assert_eq!(st, 200);
    assert!(hdr(&h, "content-type").starts_with("text/event-stream"));
    assert!(body.contains("event: ref\n") && body.contains("event: done\ndata: {\"more\":false}"));

    // resolve
    let (st, text, h) = get_h(server, "/o/r/api/resolve/feature/x/dir", &[]).await?;
    assert_eq!(st, 200);
    let r: Value = serde_json::from_str(&text)?;
    assert_eq!(r["ref"], "feature/x");
    assert_eq!(r["sha"], feature);
    assert_eq!(r["path"], "dir");
    assert_eq!(r["kind"], "branch");
    assert_eq!(hdr(&h, "etag"), format!("\"{feature}\""));
    let r = json(server, "/o/r/api/resolve/v1.0").await?;
    assert_eq!(r["kind"], "tag");
    assert_eq!(r["sha"], v1_peeled);
    let r = json(server, &format!("/o/r/api/resolve/{}/src", &head[..8])).await?;
    assert_eq!(r["kind"], "commit");
    assert_eq!(r["sha"], head);
    assert_eq!(r["path"], "src");
    let r = json(server, "/o/r/api/resolve/").await?;
    assert_eq!(r["ref"], "main");
    let (st, _, ct) = get(server, "/o/r/api/resolve/nope/x").await?;
    assert_eq!(st, 404);
    assert!(!ct.unwrap_or_default().contains("json"));

    // tree root
    let (st, text, h) = get_h(server, "/o/r/api/tree/main", &[]).await?;
    assert_eq!(st, 200);
    let tree: Value = serde_json::from_str(&text)?;
    assert_eq!(tree["ref"], "main");
    assert_eq!(tree["sha"], head);
    assert_eq!(tree["path"], "");
    assert!(hdr(&h, "cache-control").contains("stale-while-revalidate"));
    assert_eq!(hdr(&h, "etag"), format!("\"{head}\""));
    let names: Vec<&str> = tree["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["dir", "src", "README.md", "big.txt", "bin.dat"],
        "dirs first, then byte order"
    );
    let src_entry = &tree["entries"][1];
    assert_eq!(src_entry["type"], "tree");
    assert_eq!(src_entry["mode"], "040000");
    assert_eq!(src_entry["size"], -1);
    let readme_entry = &tree["entries"][2];
    assert_eq!(readme_entry["type"], "blob");
    assert_eq!(readme_entry["mode"], "100644");
    assert_eq!(readme_entry["size"], "# Title\n\nhello\n".len());
    assert_eq!(tree["readme"]["name"], "README.md");
    assert!(
        tree["readme"]["contents"]
            .as_str()
            .unwrap()
            .starts_with("# Title")
    );
    assert_eq!(tree["commit"]["sha"].as_str().unwrap().len(), 40);

    // longest-ref rule: feature/x + path dir
    let t = json(server, "/o/r/api/tree/feature/x/dir").await?;
    assert_eq!(t["ref"], "feature/x");
    assert_eq!(t["path"], "dir");
    assert_eq!(t["entries"][0]["name"], "f.txt");
    // subtree commit = newest commit touching the path
    let t = json(server, "/o/r/api/tree/main/src/inner").await?;
    assert_eq!(t["entries"][0]["name"], "x.txt");
    assert_eq!(t["commit"]["subject"], "second on main");
    // blob path as tree -> 404 plain text
    let (st, body, ct) = get(server, "/o/r/api/tree/main/README.md").await?;
    assert_eq!(st, 404);
    assert!(
        !ct.unwrap_or_default().contains("json"),
        "404 must be plain text: {body}"
    );
    // sha as ref -> immutable
    let (st, text, h) = get_h(server, &format!("/o/r/api/tree/{feature}"), &[]).await?;
    assert_eq!(st, 200);
    let t: Value = serde_json::from_str(&text)?;
    assert_eq!(t["ref"], feature);
    assert_eq!(t["sha"], feature);
    assert!(hdr(&h, "cache-control").contains("immutable"));
    // second hit served from the immutable LRU
    let (st, text2, _) = get_h(server, &format!("/o/r/api/tree/{feature}"), &[]).await?;
    assert_eq!(st, 200);
    assert_eq!(text, text2);

    // blob
    let b = json(server, "/o/r/api/blob/main/README.md").await?;
    assert_eq!(b["name"], "README.md");
    assert_eq!(b["path"], "README.md");
    assert_eq!(b["contents"], "# Title\n\nhello\n");
    let (st, raw, ct) = get(server, "/o/r/api/blob/main/README.md?raw").await?;
    assert_eq!(st, 200);
    assert!(ct.unwrap_or_default().starts_with("text/plain"));
    assert_eq!(raw, "# Title\n\nhello\n");
    let b = json(server, "/o/r/api/blob/main/bin.dat").await?;
    assert_eq!(b["binary"], true);
    assert!(b.get("contents").is_none());
    let b = json(server, "/o/r/api/blob/main/big.txt").await?;
    assert_eq!(b["too_large"], true);
    assert_eq!(b["size"], 2 * 1024 * 1024 + 1);
    assert_eq!(get(server, "/o/r/api/blob/main/nope.txt").await?.0, 404);

    // commits + pagination
    let c = json(server, "/o/r/api/commits?ref=main&path=&skip=0").await?;
    assert_eq!(c["ref"], "main");
    assert_eq!(c["sha"], head);
    let (_, _, h) = get_h(
        server,
        &format!("/o/r/api/commits?ref={head}&path=&skip=0"),
        &[],
    )
    .await?;
    assert!(hdr(&h, "cache-control").contains("immutable"));
    let commits = c["commits"].as_array().unwrap();
    assert_eq!(commits.len(), 35);
    assert_eq!(c["more"], true);
    assert_eq!(commits[0]["sha"], head);
    assert!(commits[0]["parents"].is_array());
    let c2 = json(server, "/o/r/api/commits?ref=main&skip=35&n=50").await?;
    assert_eq!(c2["more"], false);
    let total = 35 + c2["commits"].as_array().unwrap().len();
    let expected: usize = git_in(src, &["rev-list", "--count", "main"])?
        .trim()
        .parse()?;
    assert_eq!(total, expected);
    let c = json(server, "/o/r/api/commits?ref=main&path=src/inner/x.txt").await?;
    let subjects: Vec<&str> = c["commits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["subject"].as_str().unwrap())
        .collect();
    assert_eq!(subjects, vec!["second on main", "initial"]);
    let first = &c["commits"][1];
    assert_eq!(first["body"], "body line");
    assert_eq!(first["parents"], serde_json::json!([]));
    assert!(first["author_date"].as_str().unwrap().contains('T'));
    assert_eq!(get(server, "/o/r/api/commits?ref=nope").await?.0, 404);

    // commit detail: rename + merge (first-parent)
    let d = json(server, &format!("/o/r/api/commit/{feature}")).await?;
    assert_eq!(d["commit"]["sha"], feature);
    let paths: Vec<&str> = d["stats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["path"].as_str().unwrap())
        .collect();
    assert!(
        paths.contains(&"src/app.rs"),
        "renamed file appears once with new path: {paths:?}"
    );
    assert!(!paths.contains(&"src/main.rs"));
    assert!(d["patch"].as_str().unwrap().contains("diff --git a/"));
    let m = json(server, &format!("/o/r/api/commit/{head}")).await?;
    // HEAD is a filler empty commit; find the merge commit instead.
    assert_eq!(m["stats"], serde_json::json!([]));
    let merge = git_in(src, &["rev-parse", "main~40"])?.trim().to_string();
    let m = json(server, &format!("/o/r/api/commit/{merge}")).await?;
    assert_eq!(m["commit"]["parents"].as_array().unwrap().len(), 2);
    assert!(
        !m["stats"].as_array().unwrap().is_empty(),
        "merge diffed against first parent must have stats"
    );
    assert!(m["patch"].as_str().unwrap().contains("diff --git"));
    assert!(!m["patch"].as_str().unwrap().contains("diff --cc"));
    // short sha and 404
    let d = json(server, &format!("/o/r/api/commit/{}", &feature[..10])).await?;
    assert_eq!(d["commit"]["sha"], feature);
    let (_, _, h) = get_h(server, &format!("/o/r/api/commit/{}", &feature[..10]), &[]).await?;
    assert_eq!(hdr(&h, "etag"), format!("\"{feature}\""));
    let (_, _, h) = get_h(server, &format!("/o/r/api/commit/{feature}"), &[]).await?;
    assert!(hdr(&h, "cache-control").contains("immutable"));
    let (st, _, ct) = get(server, "/o/r/api/commit/deadbeef").await?;
    assert_eq!(st, 404);
    assert!(!ct.unwrap_or_default().contains("json"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn api_md_conformance() -> TestResult {
    let server = Server::start().await?;
    // Empty instance.
    assert_eq!(
        json(&server, "/services/api/owners").await?,
        serde_json::json!([])
    );
    assert_eq!(
        json(&server, "/services/api/owners/nobody").await?,
        serde_json::json!([])
    );

    server.put_repo("o", "r").await?;
    let src = fixture(&server)?;
    let head = git_in(&src, &["rev-parse", "HEAD"])?.trim().to_string();
    let feature = git_in(&src, &["rev-parse", "feature/x"])?
        .trim()
        .to_string();
    let v1_peeled = git_in(&src, &["rev-parse", "v1.0^{commit}"])?
        .trim()
        .to_string();
    conformance(&server, &src, &head, &feature, &v1_peeled).await?;

    // unknown repo
    assert_eq!(get(&server, "/o/nope/api/refs").await?.0, 404);
    // page route -> index.html
    let (st, html, ct) = get(&server, "/o/r/tree/main/anything").await?;
    assert_eq!(st, 200);
    assert!(ct.unwrap_or_default().starts_with("text/html"));
    assert!(html.contains("<html"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_repo_refs() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "empty").await?;
    let refs = json(&server, "/o/empty/api/refs").await?;
    assert!(refs["head"].is_null());
    let p = json(&server, "/o/empty/api/refs/branches").await?;
    assert_eq!(p["refs"], serde_json::json!([]));
    assert_eq!(p["more"], false);
    assert_eq!(get(&server, "/o/empty/api/resolve/").await?.0, 404);
    Ok(())
}

/// The same contract on an instance whose `cache.max_bytes` is too small for
/// the repo's packs: objects are read from the store by range (indexes local),
/// nothing is materialized, and long answers stream the SSE envelope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_objects_conformance() -> TestResult {
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let src = fixture(&big)?;
    let head = git_in(&src, &["rev-parse", "HEAD"])?.trim().to_string();
    let feature = git_in(&src, &["rev-parse", "feature/x"])?
        .trim()
        .to_string();
    let v1_peeled = git_in(&src, &["rev-parse", "v1.0^{commit}"])?
        .trim()
        .to_string();

    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;

    // First object request with SSE accept: envelope with task/notice packets and a result.
    let resp = reqwest::Client::new()
        .get(format!("{}/o/r/api/tree/{head}", small.base_url))
        .header("Accept", "application/json, text/event-stream")
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    assert!(
        hdr(resp.headers(), "content-type").starts_with("text/event-stream"),
        "first remote render streams"
    );
    let text = resp.text().await?;
    assert!(
        text.contains("event: notice\n"),
        "narrates what it does: {text}"
    );
    assert!(
        text.contains("event: task\n"),
        "remote-index task announced: {text}"
    );
    let result_line = text
        .split("\n\n")
        .find(|p| p.starts_with("event: result"))
        .expect("result packet");
    let body: Value =
        serde_json::from_str(result_line.trim_start_matches("event: result\ndata: "))?;
    assert_eq!(body["sha"], head);
    assert!(body["entries"].as_array().unwrap().len() >= 5);

    // Second time: served from the immutable cache as plain JSON even with SSE accept.
    let resp = reqwest::Client::new()
        .get(format!("{}/o/r/api/tree/{head}", small.base_url))
        .header("Accept", "application/json, text/event-stream")
        .send()
        .await?;
    assert!(hdr(resp.headers(), "content-type").starts_with("application/json"));
    assert!(hdr(resp.headers(), "cache-control").contains("immutable"));

    // Full contract, plain JSON.
    conformance(&small, &src, &head, &feature, &v1_peeled).await?;
    assert!(
        !small.registry_has_packs("o", "r").await,
        "small front must not materialize packs"
    );

    // Tasks are discoverable: the remote-index task ran here and finished ok.
    let t = json(&small, "/o/r/api/tasks").await?;
    let recent = t["recent"].as_array().unwrap();
    let ri = recent
        .iter()
        .find(|r| r["kind"] == "remote-index")
        .expect("remote-index task");
    assert_eq!(ri["ok"], true);
    assert!(t["running"].as_array().unwrap().is_empty());
    // Attach to the finished task: replay + result.
    let (st, text, h) = get_h(
        &small,
        &format!("/o/r/api/tasks/{}", ri["id"].as_str().unwrap()),
        &[("Accept", "text/event-stream")],
    )
    .await?;
    assert_eq!(st, 200);
    assert!(hdr(&h, "content-type").starts_with("text/event-stream"));
    assert!(text.contains("event: result\n"), "{text}");

    // Overview (WAL tab) renders without packs and says so.
    let o = json(&small, "/o/r/api/overview").await?;
    assert_eq!(o["local"]["objects"], "remote");
    assert!(
        o["health"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i.as_str().unwrap().contains("exceeds"))
    );
    Ok(())
}

/// `main` and `other` share no object. Some names on `main` have the form of
/// `git describe` output (`<text>-g<object id>`) for an object of `other`.
struct PathFixture {
    _dir: tempfile::TempDir,
    main: String,
    other_commit: String,
    other_blob: String,
    dir_blob: String,
}

fn path_fixture(server: &Server) -> anyhow::Result<PathFixture> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let id = |rev: &str| anyhow::Ok(git_in(dir, &["rev-parse", rev])?.trim().to_string());
    git_in(dir, &["init", "-q", "-b", "other"])?;
    std::fs::write(dir.join("other.txt"), "other branch\n")?;
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "other"])?;
    let other_commit = id("HEAD")?;
    let other_blob = id("HEAD:other.txt")?;

    git_in(dir, &["checkout", "-q", "--orphan", "main"])?;
    git_in(dir, &["rm", "-q", "-r", "-f", "."])?;
    let described = format!("d-g{other_commit}");
    std::fs::create_dir_all(dir.join("d"))?;
    std::fs::create_dir_all(dir.join(&described))?;
    std::fs::write(dir.join("a.txt"), "a\n")?;
    std::fs::write(dir.join("d/b.txt"), "b\n")?;
    std::fs::write(dir.join(&described).join("in.txt"), "in\n")?;
    std::fs::write(dir.join(format!("real-g{other_blob}")), "real\n")?;
    std::fs::write(dir.join("s*"), "star\n")?;
    std::fs::write(dir.join("s1"), "one\n")?;
    std::fs::write(dir.join("x"), "x\n")?;
    std::fs::write(dir.join(":y"), "colon\n")?;
    std::os::unix::fs::symlink("a.txt", dir.join("link"))?;
    git_in(dir, &["add", "."])?;
    // A submodule whose commit is in this repository.
    let gitlink = format!("160000,{other_commit},sub");
    git_in(dir, &["update-index", "--add", "--cacheinfo", &gitlink])?;
    git_in(dir, &["commit", "-q", "-m", "main"])?;
    let main = id("HEAD")?;
    let dir_blob = id("HEAD:d/b.txt")?;
    git_in(dir, &["push", "-q", "--mirror", &server.repo_url("o", "r")])?;
    Ok(PathFixture {
        _dir: tmp,
        main,
        other_commit,
        other_blob,
        dir_blob,
    })
}

/// Encode each byte that is not alphanumeric. This includes `/`, so the client
/// does not resolve `.` and `..` before it sends the request.
fn encoded(path: &str) -> String {
    use std::fmt::Write as _;
    path.bytes().fold(String::new(), |mut out, b| {
        if b.is_ascii_alphanumeric() {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
        out
    })
}

/// The text of a blob or the entry names of a tree. `None` is a 404.
async fn read_path(
    server: &Server,
    route: &str,
    at: &str,
    path: &str,
) -> anyhow::Result<Option<Value>> {
    let url = format!("/o/r/api/{route}/{at}/{}", encoded(path));
    let (status, text, _) = get(server, &url).await?;
    let found = match status.as_u16() {
        404 => None,
        200 if route == "blob" => Some(serde_json::from_str::<Value>(&text)?["contents"].clone()),
        200 => {
            let body: Value = serde_json::from_str(&text)?;
            let entries = body["entries"].as_array().unwrap();
            Some(entries.iter().map(|e| e["name"].clone()).collect())
        }
        _ => anyhow::bail!("GET {url} -> {status}: {text}"),
    };
    if route == "blob" {
        let (status, raw, _) = get(server, &format!("{url}?raw")).await?;
        let raw = (status == 200).then_some(Value::String(raw));
        anyhow::ensure!(raw == found, "{url}: ?raw {raw:?}, JSON {found:?}");
    }
    Ok(found)
}

/// A path names an entry in the tree of the commit and nothing else. Reports
/// all wrong answers together.
async fn assert_paths_stay_in_the_commit(server: &Server, fx: &PathFixture) -> TestResult {
    use serde_json::json;
    let (main, blob, commit) = (&fx.main, &fx.other_blob, &fx.other_commit);
    let absent = None::<Value>;
    let cases = [
        // No such entry. The suffix names an object of the other branch.
        (
            "blob",
            main.as_str(),
            format!("nofile-g{blob}"),
            absent.clone(),
        ),
        ("blob", "main", format!("nofile-g{blob}"), absent.clone()),
        (
            "blob",
            main,
            format!("nofile-g{}", &blob[..7]),
            absent.clone(),
        ),
        (
            "blob",
            main,
            format!("nofile-g{}", &blob[..4]),
            absent.clone(),
        ),
        (
            "blob",
            main,
            format!("nofile-g{}", blob.to_uppercase()),
            absent.clone(),
        ),
        ("blob", main, format!("nofile-g{blob}^{{}}"), absent.clone()),
        ("blob", main, format!("d/nofile-g{blob}"), absent.clone()),
        ("tree", main, format!("nodir-g{commit}"), absent.clone()),
        ("tree", "main", format!("nodir-g{commit}"), absent.clone()),
        (
            "tree",
            main,
            format!("nodir-g{commit}^{{tree}}"),
            absent.clone(),
        ),
        // The entry exists, and its name has the same form.
        ("blob", main, format!("real-g{blob}"), Some(json!("real\n"))),
        (
            "tree",
            main,
            format!("d-g{commit}"),
            Some(json!(["in.txt"])),
        ),
        (
            "blob",
            main,
            format!("d-g{commit}/in.txt"),
            Some(json!("in\n")),
        ),
        // A path is not a pattern.
        ("blob", main, ":x".into(), absent.clone()),
        ("blob", main, ":y".into(), Some(json!("colon\n"))),
        ("blob", main, "s*".into(), Some(json!("star\n"))),
        // A path is not normalized.
        ("blob", main, "./a.txt".into(), absent.clone()),
        ("blob", main, "d/../a.txt".into(), absent.clone()),
        ("blob", main, "../a.txt".into(), absent.clone()),
        // The type of the entry must fit the route.
        ("tree", main, "sub".into(), absent.clone()),
        ("blob", main, "sub".into(), absent.clone()),
        ("blob", main, "d".into(), absent.clone()),
        ("tree", main, "a.txt".into(), absent.clone()),
        ("tree", main, "link".into(), absent.clone()),
        ("blob", main, "link".into(), Some(json!("a.txt"))),
        // Normal reads.
        ("blob", main, "d/b.txt".into(), Some(json!("b\n"))),
        ("tree", main, "d".into(), Some(json!(["b.txt"]))),
    ];
    let mut wrong = Vec::new();
    for (route, at, path, want) in &cases {
        let got = read_path(server, route, at, path).await?;
        if got != *want {
            let at = if at == main { "<commit>" } else { at };
            wrong.push(format!("{route} {at} {path}: got {got:?}, want {want:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} paths have a wrong answer:\n{}",
        wrong.len(),
        cases.len(),
        wrong.join("\n")
    );

    let t = json(server, &format!("/o/r/api/tree/{main}/d")).await?;
    assert_eq!(t["path"], "d");
    assert_eq!(t["commit"]["sha"], *main);
    assert_eq!(
        t["entries"],
        json!([{ "name": "b.txt", "type": "blob", "mode": "100644", "size": 2, "sha": fx.dir_blob }])
    );
    let t = json(server, &format!("/o/r/api/tree/{main}")).await?;
    let names: Value = t["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].clone())
        .collect();
    let (dir, file) = (format!("d-g{commit}"), format!("real-g{blob}"));
    assert_eq!(
        names,
        json!([
            "d", dir, ":y", "a.txt", "link", file, "s*", "s1", "sub", "x"
        ])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_paths_stay_in_the_commit() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let fx = path_fixture(&server)?;
    assert_paths_stay_in_the_commit(&server, &fx).await?;
    assert!(
        server.registry_has_packs("o", "r").await,
        "this server must read the packs on its disk"
    );

    // The remote reader ignores the empty segment and finds the file.
    assert_eq!(
        read_path(&server, "blob", &fx.main, "d//b.txt").await?,
        None
    );

    // A 404 does not repeat an error of git that names a local directory.
    let url = format!("/o/r/api/blob/{}/{}", fx.main, encoded("../a.txt"));
    let (status, text, _) = get(&server, &url).await?;
    assert_eq!(status, 404);
    assert!(!text.contains("repository at"), "{text}");

    // A commit that the repository does not have.
    let url = format!("/o/r/api/blob/{}/a.txt", "1".repeat(40));
    assert_eq!(get(&server, &url).await?.0, 404);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_paths_stay_in_the_commit() -> TestResult {
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let fx = path_fixture(&big)?;
    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;
    assert_paths_stay_in_the_commit(&small, &fx).await?;
    assert!(
        !small.registry_has_packs("o", "r").await,
        "this server must read the packs from the store"
    );
    Ok(())
}

/// Damage the stored content of `blobs` in the local packs of the server. The
/// object headers stay correct, so only a read of the content fails.
async fn damage_content(server: &Server, blobs: &[String]) -> TestResult {
    use std::io::{Seek as _, Write as _};
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let local = handle.local();
    let mut damaged = 0;
    for pack in local.packs()? {
        let stem = local
            .path()
            .join(format!("objects/pack/pack-{}", pack.checksum));
        let (idx, pack) = (stem.with_extension("idx"), stem.with_extension("pack"));
        // Another file, because the server can have a map of the old one.
        let copy = stem.with_extension("damaged");
        std::fs::write(&copy, std::fs::read(&pack)?)?;
        let mut file = std::fs::OpenOptions::new().write(true).open(&copy)?;
        // `<id> <type> <size> <size in the pack> <offset in the pack>`
        let list = git_in(local.path(), &["verify-pack", "-v", idx.to_str().unwrap()])?;
        for line in list.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if !blobs.iter().any(|b| fields.first() == Some(&b.as_str())) {
                continue;
            }
            anyhow::ensure!(fields.len() == 5, "the blob must not be a delta: {line}");
            let (stored, offset): (u64, u64) = (fields[3].parse()?, fields[4].parse()?);
            file.seek(std::io::SeekFrom::Start(offset + stored / 2))?;
            file.write_all(&[0xff; 16])?;
            damaged += 1;
        }
        std::fs::rename(&copy, &pack)?;
    }
    anyhow::ensure!(damaged == blobs.len(), "damaged {damaged} of {blobs:?}");
    Ok(())
}

/// The size of a blob decides before the server reads its content. A read of
/// the content of `big.*` fails here, and the answer does not change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_blob_above_the_limit_is_not_read() -> TestResult {
    const LIMIT: usize = 2 * 1024 * 1024;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    git_in(dir, &["init", "-q", "-b", "main"])?;
    std::fs::write(dir.join("limit.txt"), vec![b'a'; LIMIT])?;
    std::fs::write(dir.join("big.txt"), vec![b'b'; LIMIT + 1])?;
    std::fs::write(dir.join("big.dat"), vec![0; LIMIT + 1])?;
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "sizes"])?;
    let url = server.repo_url("o", "r");
    // No delta, so each blob has its own content in the pack.
    git_in(dir, &["-c", "pack.window=0", "push", "-q", &url, "main"])?;

    let at_limit = json(&server, "/o/r/api/blob/main/limit.txt").await?;
    assert_eq!(at_limit["size"], LIMIT);
    assert_eq!(at_limit["contents"].as_str().map(str::len), Some(LIMIT));
    assert!(at_limit.get("too_large").is_none());
    assert!(
        server.registry_has_packs("o", "r").await,
        "this server must read the packs on its disk"
    );

    let paths = ["big.txt", "big.txt?raw", "big.dat", "big.dat?raw"];
    let mut before = Vec::new();
    for path in paths {
        let blob = json(&server, &format!("/o/r/api/blob/main/{path}")).await?;
        assert_eq!(blob["too_large"], true, "{path}");
        assert_eq!(blob["size"], LIMIT + 1, "{path}");
        assert!(blob.get("contents").is_none(), "{path}");
        assert!(blob.get("binary").is_none(), "{path}");
        before.push(blob);
    }

    let names = [
        "rev-parse",
        "main:limit.txt",
        "main:big.txt",
        "main:big.dat",
    ];
    let blobs: Vec<String> = git_in(dir, &names)?.lines().map(String::from).collect();
    damage_content(&server, &blobs).await?;
    // The control: a read of damaged content fails.
    let (status, _, _) = get(&server, "/o/r/api/blob/main/limit.txt").await?;
    assert_eq!(status, 404, "the damage must stop a read of the content");
    for (path, before) in paths.iter().zip(before) {
        let (status, text, _) = get(&server, &format!("/o/r/api/blob/main/{path}")).await?;
        assert_eq!(status, 200, "{path}: the server read the content: {text}");
        assert_eq!(serde_json::from_str::<Value>(&text)?, before, "{path}");
    }
    Ok(())
}

const README_LIMIT: usize = 2 * 1024 * 1024;

/// Pushes one directory for each size of a README. Returns the commit and the
/// blob of `above/README.md`.
fn readme_fixture(server: &Server) -> anyhow::Result<(String, String)> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    git_in(dir, &["init", "-q", "-b", "main"])?;
    git_in(dir, &["config", "user.email", "t@t"])?;
    git_in(dir, &["config", "user.name", "Tester"])?;
    let files = [
        ("at/README.md", vec![b'a'; README_LIMIT]),
        ("above/README.md", vec![b'b'; README_LIMIT + 1]),
        ("two/README", vec![b'c'; README_LIMIT + 1]),
        ("two/README.md", b"small".to_vec()),
        ("empty/README.md", Vec::new()),
    ];
    for (name, content) in files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap())?;
        std::fs::write(path, content)?;
    }
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "readmes"])?;
    let url = server.repo_url("o", "r");
    // No delta, so each blob has its own content in the pack.
    git_in(dir, &["-c", "pack.window=0", "push", "-q", &url, "main"])?;
    let commit = git_in(dir, &["rev-parse", "main"])?;
    let above = git_in(dir, &["rev-parse", "main:above/README.md"])?;
    Ok((commit.trim().into(), above.trim().into()))
}

async fn assert_readme_limit(server: &Server) -> TestResult {
    let at = json(server, "/o/r/api/tree/main/at").await?;
    let contents = at["readme"]["contents"].as_str();
    assert_eq!(contents.map(str::len), Some(README_LIMIT));
    let empty = json(server, "/o/r/api/tree/main/empty").await?;
    assert_eq!(empty["readme"]["contents"], "");
    for (dir, name) in [("above", "README.md"), ("two", "README")] {
        let tree = json(server, &format!("/o/r/api/tree/main/{dir}")).await?;
        assert!(tree.get("readme").is_none(), "{dir}");
        // The entry tells a client that the README exists.
        assert_eq!(tree["entries"][0]["name"], name, "{dir}");
        assert_eq!(tree["entries"][0]["size"], README_LIMIT + 1, "{dir}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_tree_omits_a_large_readme() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    readme_fixture(&server)?;
    assert_readme_limit(&server).await?;
    assert!(
        server.registry_has_packs("o", "r").await,
        "this server must read the packs on its disk"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_tree_omits_a_large_readme() -> TestResult {
    use std::sync::atomic::Ordering;
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let (_, above) = readme_fixture(&big)?;
    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;
    assert_readme_limit(&small).await?;
    assert!(
        !small.registry_has_packs("o", "r").await,
        "this server must read the packs from the store"
    );

    // The reader keeps each decoded object, so only a first read counts.
    let id = walgit_git::RepoId::new("o", "r")?;
    let remote = small.state.registry.open(&id).await?.remote().unwrap();
    let above = gix_hash::ObjectId::from_hex(above.as_bytes()).unwrap();
    let before = remote.objects_decoded.load(Ordering::Relaxed);
    let blob = remote.find(&above).await?.unwrap();
    assert_eq!(blob.data.len(), README_LIMIT + 1);
    let decoded = remote.objects_decoded.load(Ordering::Relaxed) - before;
    assert_eq!(decoded, 1, "the tree request read the large README");
    Ok(())
}

/// The size read of a delta follows its chain as far as the content read does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_tree_gives_a_readme_with_a_long_delta_chain() -> TestResult {
    use std::fmt::Write;
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    git_in(dir, &["init", "-q", "-b", "main"])?;
    // Each version is a delta of the one before, so the last version is at the end
    // of the chain.
    let lines: Vec<String> = (0..400).map(|n| format!("line {n}\n")).collect();
    let mut stream = String::new();
    let mut text = String::new();
    for kept in 100..400 {
        text = lines[..kept].concat();
        stream += "commit refs/heads/main\ncommitter T <t@t> 1700000000 +0000\ndata 0\n";
        let size = text.len();
        writeln!(stream, "M 100644 inline README.md\ndata {size}\n{text}")?;
    }
    let input = dir.join("stream");
    std::fs::write(&input, stream)?;
    let status = std::process::Command::new("git")
        .args(["fast-import", "--quiet", "--depth=500"])
        .current_dir(dir)
        .stdin(std::fs::File::open(&input)?)
        .status()?;
    anyhow::ensure!(status.success(), "git fast-import: {status}");
    let url = big.repo_url("o", "r");
    // The push uses the deltas again, and the default depth would make them shorter.
    git_in(dir, &["-c", "pack.depth=500", "push", "-q", &url, "main"])?;

    // `<id> <type> <size> <size in the pack> <offset in the pack> <depth> <base>`
    let readme = git_in(dir, &["rev-parse", "main:README.md"])?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = big.state.registry.open(&id).await?;
    let mut depth = 0;
    for pack in handle.local().packs()? {
        let name = format!("objects/pack/pack-{}.idx", pack.checksum);
        let list = git_in(handle.local().path(), &["verify-pack", "-v", &name])?;
        let entry = list.lines().find(|line| line.starts_with(readme.trim()));
        let field = entry.and_then(|line| line.split_whitespace().nth(5));
        depth = depth.max(field.map_or(Ok(0), str::parse::<usize>)?);
    }
    assert!(depth > 256, "the chain has only {depth} deltas");

    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;
    let tree = json(&small, "/o/r/api/tree/main").await?;
    assert_eq!(tree["entries"][0]["size"], text.len());
    assert_eq!(tree["readme"]["contents"], text);
    Ok(())
}

/// An answer from before the limit can contain a large README.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_tree_answer_in_the_store_is_not_used() -> TestResult {
    use sha1::Digest as _;
    use walgit_store::ObjectStoreExt as _;
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let (commit, _) = readme_fixture(&big)?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = big.state.registry.open(&id).await?;
    let hash = sha1::Sha1::digest(format!("o/r\0tree\0{commit}\0").as_bytes());
    let key = format!("cache/api/v1/{}.json", hex::encode(hash));
    let mode = walgit_store::PutMode::Overwrite;
    handle.store().put_bytes(&key, r#"{"old":1}"#, mode).await?;

    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;
    let tree = json(&small, &format!("/o/r/api/tree/{commit}")).await?;
    assert!(tree.get("old").is_none(), "the server used the old answer");
    assert_eq!(tree["entries"].as_array().map(Vec::len), Some(4));
    Ok(())
}

/// A server that has each object in its own file, so that a test can damage one.
struct LooseFixture {
    server: Server,
    src: tempfile::TempDir,
    objects: std::path::PathBuf,
}

async fn loose_fixture() -> anyhow::Result<LooseFixture> {
    // A commit-graph would give the parent commit without its object.
    let server = Server::start_with_tweak(|cfg| cfg.git.commit_graph = false).await?;
    server.put_repo("o", "r").await?;
    let src = tempfile::tempdir()?;
    let dir = src.path();
    git_in(dir, &["init", "-q", "-b", "main"])?;
    git_in(dir, &["config", "user.email", "t@t"])?;
    git_in(dir, &["config", "user.name", "Tester"])?;
    let lines: Vec<String> = (0..4000).map(|n| format!("line {n}\n")).collect();
    std::fs::write(dir.join("README.md"), lines.concat())?;
    std::fs::create_dir(dir.join("dir"))?;
    std::fs::write(dir.join("dir/a.txt"), "a\n")?;
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "first"])?;
    std::fs::write(dir.join("b.txt"), "b\n")?;
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "second"])?;
    git_in(dir, &["push", "-q", &server.repo_url("o", "r"), "main"])?;

    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    drop(handle.sync().await?);
    let repo = handle.local().path();
    let objects = repo.join("objects");
    // Git does not unpack an object that a pack of the repository has.
    let (packs, old) = (objects.join("pack"), objects.join("old"));
    std::fs::rename(&packs, &old)?;
    std::fs::create_dir(&packs)?;
    for entry in std::fs::read_dir(&old)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "pack") {
            let status = std::process::Command::new("git")
                .args(["unpack-objects", "-q"])
                .current_dir(repo)
                .stdin(std::fs::File::open(path)?)
                .status()?;
            anyhow::ensure!(status.success(), "git unpack-objects: {status}");
        }
    }
    std::fs::remove_dir_all(&old)?;
    Ok(LooseFixture {
        server,
        src,
        objects,
    })
}

/// Reads the tree `path` by commit and by branch, first without the object `spec`
/// and then with it. `lacks` tells whether a listing lacks what the object gives.
async fn assert_incomplete_tree_is_not_kept(
    path: &str,
    spec: &str,
    cut: bool,
    lacks: fn(&Value) -> bool,
) -> TestResult {
    let fx = loose_fixture().await?;
    let id = git_in(fx.src.path(), &["rev-parse", spec])?;
    let file = fx.objects.join(&id[..2]).join(id[2..].trim());
    let content = std::fs::read(&file)?;
    std::fs::remove_file(&file)?;
    if cut {
        // Git reads the size at the start, but it cannot read the content.
        std::fs::write(&file, &content[..content.len() / 2])?;
    }
    let commit = git_in(fx.src.path(), &["rev-parse", "main"])?;
    let addresses = [commit.trim(), "main"].map(|rev| format!("/o/r/api/tree/{rev}{path}"));
    for address in &addresses {
        let (status, text, headers) = get_h(&fx.server, address, &[]).await?;
        assert_eq!(status, 200, "{address}: {text}");
        assert!(lacks(&serde_json::from_str(&text)?), "{address}: {text}");
        assert_eq!(hdr(&headers, "cache-control"), "no-store", "{address}");
        assert_eq!(hdr(&headers, "etag"), "", "{address}");
    }
    std::fs::write(&file, content)?;
    for (address, cache) in addresses
        .iter()
        .zip(["immutable", "stale-while-revalidate"])
    {
        let (status, text, headers) = get_h(&fx.server, address, &[]).await?;
        assert_eq!(status, 200, "{address}: {text}");
        assert!(!lacks(&serde_json::from_str(&text)?), "{address}: {text}");
        let control = hdr(&headers, "cache-control");
        assert!(control.contains(cache), "{address}: {control}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_without_its_readable_readme_is_not_kept() -> TestResult {
    let lacks = |tree: &Value| tree.get("readme").is_none();
    assert_incomplete_tree_is_not_kept("", "main:README.md", true, lacks).await
}

/// The newest commit did not change `dir`, so git needs its parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_without_its_newest_commit_is_not_kept() -> TestResult {
    let lacks = |tree: &Value| tree.get("commit").is_none();
    assert_incomplete_tree_is_not_kept("/dir", "main~1", false, lacks).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_without_a_blob_size_is_not_kept() -> TestResult {
    let lacks = |tree: &Value| tree["entries"][0]["size"] == -1;
    assert_incomplete_tree_is_not_kept("/dir", "main:dir/a.txt", false, lacks).await
}

/// `object-info` takes the size from the object header. The answer stays the same
/// when the content of the large blob is damaged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_info_does_not_read_the_content() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    git_in(dir, &["init", "-q", "-b", "main"])?;
    git_in(dir, &["config", "user.email", "t@t"])?;
    git_in(dir, &["config", "user.name", "Tester"])?;
    let lines: Vec<String> = (0..4000).map(|n| format!("line {n}\n")).collect();
    let text = lines.concat();
    std::fs::write(dir.join("empty.txt"), "")?;
    std::fs::write(dir.join("small.txt"), "small\n")?;
    std::fs::write(dir.join("big.txt"), vec![b'b'; 2 * 1024 * 1024 + 1])?;
    std::fs::write(dir.join("one.txt"), &text)?;
    std::fs::write(dir.join("two.txt"), text + "one more line\n")?;
    git_in(dir, &["add", "."])?;
    git_in(dir, &["commit", "-q", "-m", "objects"])?;
    git_in(dir, &["tag", "-a", "v1", "-m", "release"])?;
    let url = server.repo_url("o", "r");
    // No delta for the large file, so its content is at one place in the pack.
    let config = "core.bigFileThreshold=1m";
    git_in(dir, &["-c", config, "push", "-q", &url, "main", "v1"])?;

    let names = [
        "rev-parse",
        "main:big.txt",
        "main:one.txt",
        "main:two.txt",
        "main:empty.txt",
        "main:small.txt",
        "main^{tree}",
        "main",
        "v1",
    ];
    let found = git_in(dir, &names)?;
    let mut ids: Vec<&str> = found.lines().collect();
    let mut sizes = Vec::new();
    for id in &ids {
        let size = git_in(dir, &["cat-file", "-s", id])?;
        sizes.push(size.trim().parse::<i64>()?);
    }
    // An absent object and an invalid ID.
    let absent = "1".repeat(40);
    ids.extend([absent.as_str(), "zz"]);
    sizes.extend([-1, -1]);
    // A repeated ID gets its own line.
    ids.push(ids[0]);
    sizes.push(sizes[0]);
    let expected = harness::object_info_answer(&sizes);

    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let format = "--batch-check=%(objectname) %(deltabase)";
    let list = ["cat-file", "--batch-all-objects", format];
    let bases = git_in(handle.local().path(), &list)?;
    let none = "0".repeat(40);
    let is_delta = |id: &str| {
        let line = bases.lines().find(|line| line.starts_with(id));
        !line.unwrap().ends_with(&none)
    };
    assert!(!is_delta(ids[0]), "the large blob must not be a delta");
    assert!(is_delta(ids[1]) || is_delta(ids[2]), "one must be a delta");
    assert_eq!(server.object_info("o", "r", &ids).await?, expected);

    damage_content(&server, &[ids[0].to_string()]).await?;
    // The server can have a map of the pack from before the damage.
    handle.local().refresh()?;
    let big = gix_hash::ObjectId::from_hex(ids[0].as_bytes()).unwrap();
    let repo = handle.local().gix();
    // The control: a read of damaged content fails.
    assert!(repo.find_object(big).is_err(), "the content is readable");
    assert_eq!(server.object_info("o", "r", &ids).await?, expected);
    Ok(())
}

/// A damaged pack index makes the task panic. The text of the panic goes only to
/// the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_info_hides_the_text_of_a_panic() -> TestResult {
    use std::io::{Seek as _, Write as _};
    // An index of version 2: header, fanout table, IDs, checksums, offsets.
    const TABLES: usize = 8 + 256 * 4;
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let src = harness::TestRepo::synthetic(1, 1)?;
    git_in(&src, &["push", "-q", &server.repo_url("o", "r"), "main"])?;
    let commit = git_in(&src, &["rev-parse", "main"])?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let local = handle.local();
    let mut indexes = Vec::new();
    for pack in local.packs()? {
        let name = format!("objects/pack/pack-{}.idx", pack.checksum);
        let idx = local.path().join(name);
        // Git writes a read-only file, and this test needs to change it.
        let copy = idx.with_extension("copy");
        std::fs::write(&copy, std::fs::read(&idx)?)?;
        std::fs::rename(&copy, &idx)?;
        indexes.push(idx);
    }
    assert!(!indexes.is_empty(), "the host must have a local pack");
    // This loads and examines each index. The server sees a later change in its map.
    local.refresh()?;
    for idx in indexes {
        let bytes = std::fs::read(&idx)?;
        let count = u32::from_be_bytes(bytes[TABLES - 4..TABLES].try_into()?) as usize;
        // Each offset names an entry of a table that this index does not have.
        let offsets = TABLES + count * (20 + 4);
        let mut file = std::fs::OpenOptions::new().write(true).open(&idx)?;
        file.seek(std::io::SeekFrom::Start(offsets as u64))?;
        file.write_all(&vec![0xff; count * 4])?;
    }
    let answer = server.object_info("o", "r", &[commit.trim()]).await;
    assert_eq!(
        answer.unwrap_err().to_string(),
        "object-info -> 500 Internal Server Error: internal error: object-info task failed"
    );
    Ok(())
}

/// A stopped request drops its read guard, but its blocking task can still read.
/// The task has its own pin, so the cache does not remove the packs until the task
/// ends. The task ends before the next object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_object_info_request_keeps_the_packs() -> TestResult {
    use std::time::Duration;
    let server = Server::start_with_tweak(|cfg| {
        cfg.cache.max_bytes = bytesize::ByteSize::b(0);
        cfg.cache.evict_idle_after = Duration::ZERO;
    })
    .await?;
    server.put_repo("o", "r").await?;
    let src = harness::TestRepo::synthetic(1, 1)?;
    git_in(&src, &["push", "-q", &server.repo_url("o", "r"), "main"])?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let registry = &server.state.registry;
    let handle = registry.open(&id).await?;
    drop(handle.sync().await?);

    // The lookup of an absent object reads this file, and a FIFO stops the task there.
    let info = handle.local().path().join("objects/info");
    std::fs::create_dir_all(&info)?;
    let (fifo, next) = (info.join("alternates"), info.join("next"));
    for path in [&fifo, &next] {
        let made = std::process::Command::new("mkfifo").arg(path).status()?;
        assert!(made.success(), "mkfifo {}", path.display());
    }
    let route = walgit_server::repo::RepoRoute {
        id,
        subpath: "git-upload-pack".into(),
        had_git_suffix: true,
    };
    let mut headers = axum::http::HeaderMap::new();
    let version = axum::http::HeaderValue::from_static("version=2");
    headers.insert("git-protocol", version);
    let absent = ["1".repeat(40), "2".repeat(40)];
    let body = harness::object_info_request(&[&absent[0], &absent[1]]).into();
    let state = server.state.clone();
    let request = tokio::spawn(async move {
        walgit_server::smart::upload_pack(&state, &route, &headers, body).await
    });
    let writer = loop {
        assert!(!request.is_finished(), "the request must wait for its task");
        if let Some(writer) = harness::fifo_writer(&fifo)? {
            break writer;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    // The task reads the first object now. Only a read of the second one opens `next`.
    std::fs::rename(&next, &fifo)?;
    request.abort();
    // The guard of the request ends here, so only the pin can keep the packs.
    let Ok(end) = tokio::time::timeout(Duration::from_secs(10), request).await else {
        // Without the file, the read can end, and then this test can end.
        std::fs::remove_file(&fifo)?;
        anyhow::bail!("the read blocks the thread of the request");
    };
    assert!(end.is_err_and(|e| e.is_cancelled()));
    let report = registry.evict_idle().await?;
    assert_eq!(report.evicted, 0, "the cache removed packs under a read");

    drop(writer);
    let pack_dir = handle.local().path().join("objects/pack");
    let end = async {
        loop {
            let registry = registry.clone();
            let pass = tokio::spawn(async move { registry.evict_idle().await });
            while !pass.is_finished() {
                if let Some(writer) = harness::fifo_writer(&fifo)? {
                    // A pass also reads this file, but only after it removed the packs.
                    let removed = !has_pack_file(&pack_dir)?;
                    if !removed {
                        // Without the file, the read can end, and then this test can end.
                        std::fs::remove_file(&fifo)?;
                    }
                    drop(writer);
                    assert!(
                        removed,
                        "the task of a stopped request read the next object"
                    );
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            if pass.await??.evicted > 0 {
                return anyhow::Ok(());
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), end).await??;
    Ok(())
}

fn has_pack_file(pack_dir: &std::path::Path) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(pack_dir)? {
        if entry?.path().extension().is_some_and(|e| e == "pack") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A web read has no pin. Only the idle time keeps the packs between its sync and
/// the first object that git reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_keeps_the_packs_under_a_web_read() -> TestResult {
    use std::time::Duration;
    let server = Server::start_with_tweak(|cfg| {
        cfg.cache.max_bytes = bytesize::ByteSize::b(0);
        cfg.cache.evict_idle_after = Duration::from_mins(1);
        // The commit-graph task of the push has a pin, which also keeps the packs.
        cfg.git.commit_graph = false;
    })
    .await?;
    server.put_repo("o", "r").await?;
    let src = harness::TestRepo::synthetic(1, 1)?;
    git_in(&src, &["push", "-q", &server.repo_url("o", "r"), "main"])?;
    let registry = &server.state.registry;
    let handle = registry.open(&walgit_git::RepoId::new("o", "r")?).await?;
    drop(handle.sync().await?);
    // The first request reads the refs under its guard, and that read opens the
    // file below. The later ones use the kept ref index.
    json(&server, "/o/r/api/refs").await?;

    // Git reads this file before it opens a pack, and a FIFO stops it there.
    let info = handle.local().path().join("objects/info");
    std::fs::create_dir_all(&info)?;
    let fifo = info.join("alternates");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status()?;
    assert!(made.success(), "mkfifo {}", fifo.display());
    let pass = async {
        let writer = loop {
            if let Some(writer) = harness::fifo_writer(&fifo)? {
                break writer;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        // Only the first git process waits. The pass and the later ones do not.
        std::fs::remove_file(&fifo)?;
        let report = registry.evict_idle().await?;
        drop(writer);
        anyhow::Ok(report)
    };
    let path = "/o/r/api/tree/main";
    let (answer, report) = tokio::join!(
        get(&server, path),
        tokio::time::timeout(Duration::from_secs(30), pass)
    );
    let report = report??;
    assert_eq!(report.evicted, 0, "the cache removed packs under a read");
    assert!(has_pack_file(&handle.local().path().join("objects/pack"))?);
    let (status, text, _) = answer?;
    assert_eq!(status, 200, "{text}");
    let after = json(&server, path).await?;
    assert_eq!(serde_json::from_str::<Value>(&text)?, after);
    Ok(())
}

/// The cleanup must also see a read that uses no local pack.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_web_read_is_an_object_access() -> TestResult {
    let big = Server::start().await?;
    big.put_repo("o", "r").await?;
    let src = harness::TestRepo::synthetic(1, 1)?;
    git_in(&src, &["push", "-q", &big.repo_url("o", "r"), "main"])?;
    let small = big
        .start_sibling_with(|cfg| {
            cfg.cache.max_bytes = bytesize::ByteSize::b(1);
        })
        .await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = small.state.registry.open(&id).await?;
    let mut last = handle.last_object_access();
    // The first read opens the remote reader, and the second one uses it again.
    for read in ["first", "second"] {
        json(&small, "/o/r/api/tree/main").await?;
        let access = handle.last_object_access();
        assert!(access > last, "the {read} read");
        last = access;
    }
    assert!(
        !small.registry_has_packs("o", "r").await,
        "this server must read the packs from the store"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_deletes_the_evicted_directories_of_a_stopped_process() -> TestResult {
    let server = Server::start_with_tweak(|cfg| {
        let evicted = walgit_wal::evicted_dir(&cfg.cache.dir);
        let packs = evicted.join("evicted-old/objects/pack");
        std::fs::create_dir_all(&packs).unwrap();
        std::fs::write(packs.join("pack-1.pack"), "x").unwrap();
        std::fs::write(evicted.join("other"), "x").unwrap();
    })
    .await?;
    let evicted = walgit_wal::evicted_dir(&server.state.cfg.cache.dir);
    assert!(!evicted.join("evicted-old").exists());
    assert!(evicted.join("other").exists());
    Ok(())
}

/// D15/D27: the repo-scoped API is `/{owner}/{repo}/api/…` (and `…/api-browser/…`);
/// the pre-D15 `/services/api/{owner}/{repo}/…` shape is gone (no aliases —
/// AGENTS banner).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_api_prefix_is_gone() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let src = fixture(&server)?;
    let _ = git_in(&src, &["rev-parse", "HEAD"])?;
    for path in ["refs", "resolve/main", "tree/main", "tasks", "overview"] {
        let (sa, a, _) = get_h(&server, &format!("/o/r/api/{path}"), &[]).await?;
        assert_eq!(sa, 200, "{path}: {a}");
        let (sb, _, _) = get_h(&server, &format!("/o/r/api-browser/{path}"), &[]).await?;
        assert_eq!(sb, 200, "{path} on the browser lane");
        let (sc, _, _) = get_h(&server, &format!("/services/api/o/r/{path}"), &[]).await?;
        assert_eq!(sc, 404, "{path}: /services/api/o/r must be gone");
    }
    Ok(())
}

/// Pushes are `/<area>/<repository>.git` only — no `.git` is a pkt-line ERR.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_requires_area_repository_git() -> TestResult {
    let server = Server::start().await?;
    server.put_repo("area", "repository").await?;
    let (st, body, _) = get_h(
        &server,
        "/area/repository/info/refs?service=git-receive-pack",
        &[],
    )
    .await?;
    assert_eq!(st, 200, "{body}");
    assert!(
        body.contains("<area>/<repository>.git"),
        "refusal must name the required URL shape: {body:?}"
    );
    let (ok, ad, _) = get_h(
        &server,
        "/area/repository.git/info/refs?service=git-receive-pack",
        &[],
    )
    .await?;
    assert_eq!(ok, 200, "{ad}");
    assert!(!ad.contains("push URL must be"), "{ad:?}");
    Ok(())
}

/// A browser on localhost is sent to walgit.localhost (same port). Git is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_localhost_redirects_to_walgit_localhost() -> TestResult {
    let server = Server::start().await?;
    let url = format!("{}/", server.base_url);
    let resp = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(&url)
        .header("Accept", "text/html")
        .send()
        .await?;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::FOUND,
        "{}",
        resp.status()
    );
    let loc = resp
        .headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        loc.contains("walgit.localhost"),
        "browser should be sent to walgit.localhost, got {loc}"
    );
    let git = reqwest::Client::new()
        .get(format!(
            "{}/area/repository.git/info/refs?service=git-upload-pack",
            server.base_url
        ))
        .header("User-Agent", "git/2.46.0")
        .send()
        .await?;
    assert_ne!(git.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
    Ok(())
}
