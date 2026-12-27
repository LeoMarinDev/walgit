mod harness;

use anyhow::Result;
use harness::{Server, TestRepo, git_in};
use prost::Message;
use std::collections::HashMap;
use walgit_proto::{keys, v1::FsckReport};
use walgit_store::{ObjectStoreExt, PutMode};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_routes_serve_index_without_cache() -> Result<()> {
    let server = Server::start().await?;
    let client = reqwest::Client::new();
    let expected = client
        .get(format!("{}/", server.base_url))
        .send()
        .await?
        .text()
        .await?;
    for path in [
        "/",
        "/owner",
        "/owner/repo",
        "/owner/repo/tree/main/src/lib.rs",
        "/owner/repo/blob/main/src/lib.rs",
        "/owner/repo/commits",
        "/owner/repo/commits/main",
        "/owner/repo/commit/abc",
        "/owner/repo/wal",
        "/owner/repo/settings",
        "/api",
    ] {
        let response = client
            .get(format!("{}{}", server.base_url, path))
            .send()
            .await?;
        assert_eq!(response.status(), 200, "{path}");
        assert_eq!(response.headers()["cache-control"], "no-cache");
        assert!(
            response.headers()["content-type"]
                .to_str()?
                .starts_with("text/html")
        );
        assert_eq!(response.text().await?, expected, "{path}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assets_have_content_type_and_immutable_cache() -> Result<()> {
    let server = Server::start().await?;
    let client = reqwest::Client::new();
    let index = client
        .get(format!("{}/", server.base_url))
        .send()
        .await?
        .text()
        .await?;
    let marker = "/_ui/assets/";
    let asset = index
        .split('"')
        .find(|part| {
            part.starts_with(marker)
                && std::path::Path::new(part)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("js"))
        })
        .expect("built index references a JavaScript asset");
    let response = client
        .get(format!("{}{}", server.base_url, asset))
        .send()
        .await?;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["cache-control"],
        "public, max-age=31536000, immutable"
    );
    assert!(
        response.headers()["content-type"]
            .to_str()?
            .starts_with("text/javascript")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overview_reports_push_and_unknown_repo_is_text_404() -> Result<()> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let src = TestRepo::synthetic(1, 1)?;
    git_in(&src, &["commit", "--allow-empty", "-m", "web overview"])?;
    git_in(
        &src,
        &["push", &server.repo_url("o", "r"), "HEAD:refs/heads/main"],
    )?;

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/o/r/api/overview", server.base_url))
        .send()
        .await?;
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await?;
    assert_eq!(body["repo"], "o/r");
    assert!(body["manifest"]["next_seq"].as_u64().unwrap() >= 2);
    assert!(body["packs"]["pushes"].as_u64().unwrap() >= 1);
    assert!(body["compactions"].is_array());

    let missing = client
        .get(format!("{}/no/such/api/overview", server.base_url))
        .send()
        .await?;
    assert_eq!(missing.status(), 404);
    assert!(
        missing.headers()["content-type"]
            .to_str()?
            .starts_with("text/plain")
    );
    Ok(())
}

/// Each row is one stored audit: missing objects, problems, repair, and the suggested operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_overview_suggests_repair_only_for_a_missing_object() -> Result<()> {
    let server = Server::start_with_tweak(|c| {
        c.upstream.git = Some("http://127.0.0.1:1/o/up".into());
    })
    .await?;
    server.put_repo("o", "r").await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    for (missing_total, problems, repaired_seq, op) in [
        (0, 0, 0, None),
        (0, 0, 7, None),
        (0, 1, 0, Some("fsck")),
        (0, 1, 7, None),
        (1, 0, 0, Some("repair")),
        (1, 0, 7, None),
        (1, 2, 0, Some("repair")),
        (1, 2, 7, None),
    ] {
        let report = FsckReport {
            missing_total,
            problems,
            repaired_seq,
            ..Default::default()
        };
        let body = report.encode_to_vec();
        let store = handle.store();
        store
            .put_bytes(keys::FSCK, body, PutMode::Overwrite)
            .await?;

        let answer = server.get_text("/o/r/api/overview", &[]).await?;
        let page: serde_json::Value = serde_json::from_str(&answer)?;
        let health = &page["health"];
        let case = format!("{missing_total} {problems} {repaired_seq}: {health}");
        let mut found = health["suggestions"].as_array().unwrap().clone();
        found.retain(|s| s["op"] == "fsck" || s["op"] == "repair");
        let ops: Vec<_> = found.iter().map(|s| s["op"].as_str().unwrap()).collect();
        assert_eq!(ops, op.as_slice(), "{case}");
        assert_eq!(health["status"] == "error", op.is_some(), "{case}");
        for suggestion in &found {
            assert!(suggestion["params"].is_null(), "{case}");
            // The maintenance starts a repair, but never a full audit.
            let auto = suggestion["auto"].is_string();
            assert_eq!(auto, op == Some("repair"), "{case}");
        }
    }
    Ok(())
}

/// The registry keeps 30 records with 60 log lines each, so a limit on the number of texts does not
/// limit the answer. The server log is the place for the complete error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_task_records_of_an_overview_have_a_limit() -> Result<()> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;

    let error = format!("the start {}the cause", "e".repeat(300_000));
    let logs = tempfile::NamedTempFile::new()?;
    // `Server::start` installs a global log layer. A task writes its lines on this thread.
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(logs.reopen()?))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        for number in 0..=30 {
            let walgit_wal::Begin::Started(task) = handle.begin_task("compact", HashMap::new())
            else {
                panic!("a task of an earlier start runs");
            };
            for _ in 0..=60 {
                task.notice("n".repeat(4096));
            }
            let text = if number == 30 {
                error.clone()
            } else {
                "s".repeat(4096)
            };
            task.finish_err(500, text);
        }
    });

    let answer = server.get_text("/o/r/api/overview", &[]).await?;
    assert!(answer.len() < 2_000_000, "{} bytes", answer.len());
    let body: serde_json::Value = serde_json::from_str(&answer)?;
    let records = body["ops"]["recent"].as_array().unwrap();
    assert_eq!(records.len(), 30);
    for record in records {
        let summary = record["summary"].as_str().unwrap();
        assert!(summary.len() <= 2048, "{} bytes", summary.len());
        let lines = record["log_tail"].as_array().unwrap();
        assert!(lines.len() <= 60, "{} lines", lines.len());
        for line in lines {
            let line = line.as_str().unwrap();
            assert!(line.len() <= 1024, "{} bytes", line.len());
        }
    }

    let log = std::fs::read_to_string(logs.path())?;
    assert_eq!(log.matches(error.as_str()).count(), 1);
    Ok(())
}

/// Every response carries `Server: walgit/<ver> (<kind>; <who>)` — errors too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_header_names_the_instance() -> anyhow::Result<()> {
    let server = harness::Server::start().await?;
    let c = reqwest::Client::new();
    for path in ["/readyz", "/services/api/owners", "/nope/nope/api/refs"] {
        let r = c.get(format!("{}{path}", server.base_url)).send().await?;
        let v = r
            .headers()
            .get("server")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(v.starts_with("walgit/"), "{path}: Server header = {v:?}");
        assert!(
            v.contains("(dev;") || v.contains("(serverless;") || v.contains("(ssd;"),
            "{path}: {v}"
        );
        // Same value under a name Google's frontend does not rewrite (the edge re-emits it as Server).
        let x = r
            .headers()
            .get("x-walgit-server")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert_eq!(x, v, "{path}: X-Walgit-Server must equal Server");
    }
    Ok(())
}
