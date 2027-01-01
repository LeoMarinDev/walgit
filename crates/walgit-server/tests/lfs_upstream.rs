// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]

//! `upstream.lfs` read-through (per-repo D24 setting): a mock upstream LFS
//! server holds one object; walgit's store has none.
//! - batch `upload`: the object is reported present with **no actions** (git-lfs
//!   then skips the upload and the push proceeds); unknown objects still get an
//!   upload action.
//! - batch `download`: our own href; `GET objects/<oid>` streams the bytes from
//!   the upstream and persists them into the store (second GET served locally).
//! - upstream lacks it: 404 on download, upload action on upload.
//! - upstream fails: no answer and no log line has a signed link or a password.

mod harness;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use futures::{StreamExt, stream};
use harness::Server;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use walgit_proto::keys;
use walgit_proto::prost::Message;
use walgit_store::{ObjectStoreExt, PutMode};

const SIGNATURE: &str = "signature-of-the-link";

struct Mock {
    oid: String,
    body: Vec<u8>,
    batches: AtomicUsize,
    downloads: AtomicUsize,
    base: std::sync::Mutex<String>,
    /// A test that has the write lock holds back the last byte of each download.
    hold: tokio::sync::RwLock<()>,
}

async fn mock_batch(State(m): State<Arc<Mock>>, Json(req): Json<Value>) -> Json<Value> {
    m.batches.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        req["operation"], "download",
        "walgit always asks the upstream for downloads"
    );
    let base = m.base.lock().unwrap().clone();
    let objects: Vec<Value> = req["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| {
            let oid = o["oid"].as_str().unwrap();
            // GitHub rejects a wrong size ("Object … is not 0 bytes"): so does the mock.
            if oid == m.oid && o["size"].as_u64() != Some(m.body.len() as u64) {
                return json!({"oid": oid, "size": o["size"], "error": {"code": 422, "message": format!("Object {oid} is not {} bytes", o["size"])}});
            }
            if oid == m.oid {
                json!({"oid": oid, "size": m.body.len(), "actions": {"download": {"href": format!("{base}/media/{oid}"), "header": {"X-Mock-Token": "t"}}}})
            } else {
                json!({"oid": oid, "size": o["size"], "error": {"code": 404, "message": "not found"}})
            }
        })
        .collect();
    Json(json!({"transfer": "basic", "objects": objects}))
}

async fn mock_media(
    State(m): State<Arc<Mock>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    m.downloads.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        headers.get("x-mock-token").map(|v| v.to_str().unwrap()),
        Some("t"),
        "batch headers are forwarded"
    );
    let len = m.body.len();
    let (first, last) = m.body.split_at(len - 1);
    let (first, last) = (first.to_vec(), last.to_vec());
    let end = async move {
        let _open = m.hold.read().await;
        std::io::Result::Ok(last)
    };
    let parts = stream::iter([Ok(first)]).chain(stream::once(end));
    axum::response::Response::builder()
        .header(axum::http::header::CONTENT_LENGTH, len)
        .body(axum::body::Body::from_stream(parts))
        .unwrap()
}

/// The answer to the batch request is always a redirect to a signed link of the same route.
async fn mock_moved() -> axum::response::Redirect {
    axum::response::Redirect::temporary(&format!("batch?X-Amz-Signature={SIGNATURE}"))
}

async fn start_mock(body: Vec<u8>) -> Result<(Arc<Mock>, String)> {
    let oid = hex::encode(Sha256::digest(&body));
    let mock = Arc::new(Mock {
        oid,
        body,
        batches: AtomicUsize::new(0),
        downloads: AtomicUsize::new(0),
        base: Mutex::default(),
        hold: tokio::sync::RwLock::default(),
    });
    let app = Router::new()
        .route("/lfs/objects/batch", post(mock_batch))
        .route("/moved/objects/batch", post(mock_moved))
        .route("/media/{oid}", get(mock_media))
        .with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    (*mock.base.lock().unwrap()).clone_from(&base);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Ok((mock, base))
}

fn batch_req(op: &str, objects: &[(&str, usize)]) -> Value {
    json!({"operation": op, "transfers": ["basic"], "objects": objects.iter().map(|(o, s)| json!({"oid": o, "size": s})).collect::<Vec<_>>()})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upstream_objects_are_present_for_upload_and_streamed_then_persisted_for_download()
-> Result<()> {
    let body: Vec<u8> = (0..50_000u32).map(|i| (i % 241) as u8).collect();
    let (mock, mock_base) = start_mock(body.clone()).await?;
    let upstream = format!("{mock_base}/lfs");
    let server = Server::start_with_tweak(move |c| c.upstream.lfs = Some(upstream)).await?;
    server.put_repo("o", "r").await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let client = reqwest::Client::new();
    let batch_url = format!("{}/o/r.git/info/lfs/objects/batch", server.base_url);
    let unknown = "0".repeat(64);

    // upload: the upstream's object has no actions; the unknown one gets an upload action.
    let r: Value = client
        .post(&batch_url)
        .json(&batch_req(
            "upload",
            &[(&mock.oid, body.len()), (&unknown, 7)],
        ))
        .send()
        .await?
        .json()
        .await?;
    let objs = r["objects"].as_array().unwrap();
    assert_eq!(objs[0]["oid"], mock.oid);
    assert!(
        objs[0].get("actions").is_none(),
        "upstream-held object must carry no actions: {objs:?}"
    );
    assert!(objs[0].get("error").is_none());
    assert!(
        objs[1]["actions"]["upload"]["href"]
            .as_str()
            .unwrap()
            .ends_with(&unknown)
    );
    assert_eq!(
        mock.batches.load(Ordering::SeqCst),
        1,
        "one upstream batch per request"
    );

    // download: our href; unknown → per-object 404.
    let r: Value = client
        .post(&batch_url)
        .json(&batch_req(
            "download",
            &[(&mock.oid, body.len()), (&unknown, 7)],
        ))
        .send()
        .await?
        .json()
        .await?;
    let objs = r["objects"].as_array().unwrap();
    let href = objs[0]["actions"]["download"]["href"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        href.starts_with(&server.base_url),
        "served through us: {href}"
    );
    assert!(
        href.ends_with(&format!("?size={}", body.len())),
        "href carries the size for the upstream batch: {href}"
    );
    assert_eq!(objs[1]["error"]["code"], 404);

    // GET streams the bytes through (Content-Length exact) …
    let r = client.get(&href).send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["content-length"],
        body.len().to_string().as_str()
    );
    assert_eq!(r.bytes().await?.as_ref(), &body[..]);
    assert_eq!(mock.downloads.load(Ordering::SeqCst), 1);

    // … and persists into the store (bounded wait: the put runs after the stream ends).
    let key = format!("{}{}", handle.store().prefix(), keys::lfs_key(&mock.oid));
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !server.store.exists(&key).await.unwrap_or(false) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("object persisted into the store");
    let (_, stored) = server.store.get_bytes(&key).await?.expect("stored");
    assert_eq!(stored.as_ref(), &body[..]);

    // Second GET is local: full static contract (ETag), no upstream traffic.
    let r = client.get(&href).send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(r.headers().contains_key("etag"));
    assert_eq!(r.bytes().await?.as_ref(), &body[..]);
    assert_eq!(
        mock.downloads.load(Ordering::SeqCst),
        1,
        "served from the store now"
    );
    // upload batch for it now needs no upstream either.
    let before = mock.batches.load(Ordering::SeqCst);
    let r: Value = client
        .post(&batch_url)
        .json(&batch_req("upload", &[(&mock.oid, body.len())]))
        .send()
        .await?
        .json()
        .await?;
    // The exact shape git-lfs's transfer queue accepts for "server has it": NO
    // `actions` key (a verify-only object means "upload, then verify" to it and
    // fails a push of a pointer with no local bytes — a large push, 2026-08-21).
    assert!(
        r["objects"][0].get("actions").is_none(),
        "present object must carry no actions at all: {r}"
    );
    assert_eq!(r["objects"][0]["oid"], mock.oid);
    assert_eq!(r["objects"][0]["authenticated"], true);
    assert_eq!(
        mock.batches.load(Ordering::SeqCst),
        before,
        "no upstream call for a local object"
    );

    // Unknown object on GET: 404 (upstream says no).
    let missing = format!("{}/o/r.git/info/lfs/objects/{unknown}", server.base_url);
    assert_eq!(
        client.get(&missing).send().await?.status(),
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upstream_is_a_per_repo_setting() -> Result<()> {
    let body = b"lfs via settings".to_vec();
    let (mock, mock_base) = start_mock(body.clone()).await?;
    // `Server::start` sets the subscriber of the program, which another test here needs.
    let server = Server::start_with_tweak(|_| {}).await?;
    server.put_repo("o", "r").await?;
    let client = reqwest::Client::new();
    let batch_url = format!("{}/o/r.git/info/lfs/objects/batch", server.base_url);
    // Host config has no upstream: the object is unknown.
    let r: Value = client
        .post(&batch_url)
        .json(&batch_req("upload", &[(&mock.oid, body.len())]))
        .send()
        .await?
        .json()
        .await?;
    assert!(r["objects"][0]["actions"]["upload"].is_object());
    // D24 setting turns it on for this repo only.
    let settings_url = format!("{}/o/r/api/settings", server.base_url);
    let r = client
        .put(&settings_url)
        .header("Content-Type", "application/toml")
        .body(format!("[upstream]\nlfs = \"{mock_base}/lfs\"\n"))
        .send()
        .await?;
    assert!(
        r.status().is_success(),
        "settings put: {} {}",
        r.status(),
        r.text().await?
    );
    let r: Value = client
        .post(&batch_url)
        .json(&batch_req("upload", &[(&mock.oid, body.len())]))
        .send()
        .await?
        .json()
        .await?;
    assert!(r["objects"][0].get("actions").is_none(), "{r}");
    assert_eq!(mock.batches.load(Ordering::SeqCst), 1);
    Ok(())
}

/// An upstream can sign the link of an object, and the configured address can have a password.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_upstream_shows_no_signed_link_and_no_password() -> Result<()> {
    const PASSWORD: &str = "password-of-the-upstream";
    // The server logs on other threads, so the subscriber is for the full program.
    let logs = tempfile::NamedTempFile::new()?;
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(Mutex::new(logs.reopen()?))
        .init();
    // This socket holds its port and does not listen, so each connection to it is refused.
    let holder = tokio::net::TcpSocket::new_v4()?;
    holder.bind("127.0.0.1:0".parse()?)?;
    let refused = holder.local_addr()?;

    let (mock, mock_base) = start_mock(b"signed".to_vec()).await?;
    // The mock appends the path of the object to this text.
    *mock.base.lock().unwrap() = format!("http://{refused}/?X-Amz-Signature={SIGNATURE}&object=");
    let mut shown = Vec::new();
    for (upstream, status) in [
        (format!("{mock_base}/lfs"), StatusCode::SERVICE_UNAVAILABLE),
        (format!("{mock_base}/moved"), StatusCode::NOT_FOUND),
        (
            format!("https://robot:{PASSWORD}@{refused}/lfs"),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let server = Server::start_with_tweak(move |c| c.upstream.lfs = Some(upstream)).await?;
        server.put_repo("o", "r").await?;
        let object = format!(
            "{}/o/r.git/info/lfs/objects/{}?size={}",
            server.base_url,
            mock.oid,
            mock.body.len()
        );
        let answer = reqwest::get(&object).await?;
        assert_eq!(answer.status(), status);
        shown.push(answer.text().await?);
    }
    assert_eq!(mock.batches.load(Ordering::SeqCst), 1);

    let log = std::fs::read_to_string(logs.path())?;
    assert!(log.contains("lfs upstream batch failed"), "{log}");
    shown.extend(log.lines().map(ToOwned::to_owned));
    shown.retain(|text| text.contains(SIGNATURE) || text.contains(PASSWORD));
    assert!(shown.is_empty(), "{shown:#?}");
    Ok(())
}

/// The other server deleted the repository. An object can still be in its folder, because
/// the removal is not at its end or an upload came late.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_handle_gives_no_lfs_data_of_a_deleted_repository() -> Result<()> {
    let (first, second) = Server::start_pair().await?;
    let store: walgit_store::DynStore = first.store.clone();
    let client = reqwest::Client::new();
    let body = b"lfs of a deleted repository".to_vec();
    let oid = hex::encode(Sha256::digest(&body));
    let mut wrong = Vec::new();
    // The first refused request ends the handle, so each handler has its own repository.
    for handler in ["batch", "get", "put", "verify"] {
        let lfs = format!("{}/info/lfs", second.repo_url("o", handler));
        let object = format!("{lfs}/objects/{oid}");
        let put = || client.put(&object).body(body.clone()).send();
        let send = async || match handler {
            "batch" => {
                let batch = batch_req("download", &[(&oid, body.len())]);
                let url = format!("{lfs}/objects/batch");
                client.post(url).json(&batch).send().await
            }
            "get" => client.get(&object).send().await,
            "put" => put().await,
            _ => {
                let object = json!({"oid": oid, "size": body.len()});
                let url = format!("{lfs}/verify");
                client.post(url).json(&object).send().await
            }
        };
        first.put_repo("o", handler).await?;
        assert_eq!(put().await?.status(), StatusCode::OK, "{handler}");
        assert_eq!(send().await?.status(), StatusCode::OK, "{handler}");
        let id = walgit_git::RepoId::new("o", handler)?;
        let old = second.state.registry.open(&id).await?;

        let deleted = client.delete(first.repo_url("o", handler)).send().await?;
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        if handler != "put" {
            let mode = walgit_store::PutMode::Create;
            let key = keys::lfs_key(&oid);
            old.store().put_bytes(&key, body.clone(), mode).await?;
        }
        let name = format!("repos/o/{handler}/");
        let before = walgit_store::fault::snapshot_keys(&store, &name).await?;
        let answer = send().await?;
        let (status, text) = (answer.status(), answer.text().await?);
        let after = walgit_store::fault::snapshot_keys(&store, &name).await?;
        if status != StatusCode::NOT_FOUND || before != after {
            wrong.push(format!("{handler}: {status} {text:?}, keys {after:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contents_rule_permits_only_the_download_of_stored_objects() -> Result<()> {
    let body = b"upstream object".to_vec();
    let (mock, mock_base) = start_mock(body.clone()).await?;
    let upstream = format!("{mock_base}/lfs");
    let server = Server::start_with_tweak(move |c| {
        c.upstream.lfs = Some(upstream);
        c.contents.text_only = true;
    })
    .await?;
    server.put_repo("o", "r").await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let stored = b"stored object".to_vec();
    let stored_oid = hex::encode(Sha256::digest(&stored));
    let mode = walgit_store::PutMode::Create;
    let key = keys::lfs_key(&stored_oid);
    handle.store().put_bytes(&key, stored.clone(), mode).await?;

    let client = reqwest::Client::new();
    let objects = format!("{}/o/r.git/info/lfs/objects", server.base_url);
    let text = "the contents rule of this repository permits no LFS objects";
    let upload = client
        .post(format!("{objects}/batch"))
        .json(&batch_req("upload", &[(&mock.oid, body.len())]));
    let put = client
        .put(format!("{objects}/{}", mock.oid))
        .body(body.clone());
    for request in [upload, put] {
        let answer = request.send().await?;
        assert_eq!(answer.status(), StatusCode::FORBIDDEN);
        let answer = answer.text().await?;
        assert!(answer.contains(text), "{answer}");
    }

    let wanted = [(mock.oid.as_str(), body.len()), (&stored_oid, stored.len())];
    let answer = client
        .post(format!("{objects}/batch"))
        .json(&batch_req("download", &wanted));
    let answer: Value = answer.send().await?.json().await?;
    assert_eq!(answer["objects"][0]["error"]["code"], 404, "{answer}");
    let href = &answer["objects"][1]["actions"]["download"]["href"];
    let answer = client.get(href.as_str().unwrap()).send().await?;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(answer.bytes().await?.as_ref(), &stored[..]);
    let absent = format!("{objects}/{}?size={}", mock.oid, body.len());
    let answer = client.get(absent).send().await?;
    assert_eq!(answer.status(), StatusCode::NOT_FOUND);

    assert_eq!(mock.batches.load(Ordering::SeqCst), 0);
    assert_eq!(mock.downloads.load(Ordering::SeqCst), 0);
    assert!(!handle.store().exists(&keys::lfs_key(&mock.oid)).await?);
    Ok(())
}

const WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// `o/r` with saved settings and without a rule.
async fn without_rule(server: &Server) -> Result<Arc<walgit_wal::RepoHandle>> {
    server.put_repo("o", "r").await?;
    let id = walgit_git::RepoId::new("o", "r")?;
    let handle = server.state.registry.open(&id).await?;
    let settings = "[packs]\nenabled = true\n";
    handle
        .publish_settings(settings, "operator", "seed")
        .await?;
    Ok(handle)
}

/// Another host turns the rule on. The handle does not know it before its next sync.
async fn turn_rule_on(handle: &walgit_wal::RepoHandle) -> Result<()> {
    let mut manifest = (*handle.manifest()).clone();
    manifest.settings.as_mut().unwrap().toml = "[contents]\ntext_only = true\n".into();
    let bytes = manifest.encode_to_vec();
    let store = handle.store();
    store
        .put_bytes(keys::MANIFEST, bytes, PutMode::Overwrite)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contents_rule_refuses_an_upload_before_its_end() -> Result<()> {
    let server = Server::start_with_tweak(|c| c.contents.text_only = true).await?;
    server.put_repo("o", "r").await?;
    let oid = "0".repeat(64);
    let url = format!("{}/o/r.git/info/lfs/objects/{oid}", server.base_url);
    // The body has no end.
    let parts = stream::iter([std::io::Result::Ok("part")]).chain(stream::pending());
    let request = reqwest::Client::new().put(url);
    let request = request.body(reqwest::Body::wrap_stream(parts));
    let answer = tokio::time::timeout(WAIT, request.send()).await??;
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_does_not_store_an_object_after_a_new_contents_rule() -> Result<()> {
    const PART: usize = 1 << 20;
    const PARTS: usize = 64;
    let server = Server::start_with_tweak(|_| {}).await?;
    let handle = without_rule(&server).await?;
    for ruled in [false, true] {
        let part = vec![u8::from(ruled); PART];
        let oid = hex::encode(Sha256::digest(part.repeat(PARTS)));
        let url = format!("{}/o/r.git/info/lfs/objects/{oid}", server.base_url);
        let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(1);
        let body = tokio_stream::wrappers::ReceiverStream::new(rx);
        let request = reqwest::Client::new().put(url);
        let request = request.body(reqwest::Body::wrap_stream(body));
        let answer = tokio::spawn(request.send());
        // The buffers of the connection are smaller, so the server reads the body now.
        for _ in 1..PARTS {
            tokio::time::timeout(WAIT, tx.send(Ok(part.clone()))).await??;
        }
        if ruled {
            turn_rule_on(&handle).await?;
        }
        tx.send(Ok(part)).await?;
        drop(tx);
        let answer = tokio::time::timeout(WAIT, answer).await???;
        assert_eq!(answer.status().is_success(), !ruled);
        let stored = handle.store().exists(&keys::lfs_key(&oid)).await?;
        assert_eq!(stored, !ruled);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_download_does_not_store_an_object_after_a_new_contents_rule() -> Result<()> {
    for ruled in [false, true] {
        let (mock, mock_base) = start_mock(b"upstream object".to_vec()).await?;
        let upstream = format!("{mock_base}/lfs");
        let server = Server::start_with_tweak(move |c| c.upstream.lfs = Some(upstream)).await?;
        let handle = without_rule(&server).await?;
        let (oid, len) = (&mock.oid, mock.body.len());
        let held = mock.hold.write().await;
        let url = format!(
            "{}/o/r.git/info/lfs/objects/{oid}?size={len}",
            server.base_url
        );
        let answer = tokio::time::timeout(WAIT, reqwest::get(url)).await??;
        assert_eq!(answer.status(), StatusCode::OK);
        if ruled {
            turn_rule_on(&handle).await?;
        }
        drop(held);
        let got = tokio::time::timeout(WAIT, answer.bytes()).await??;
        assert_eq!(got.as_ref(), &mock.body[..]);
        // The server removes its private copy after the decision.
        let spool = server.state.cfg.cache.dir.join("lfs-spool");
        tokio::time::timeout(WAIT, async {
            while std::fs::read_dir(&spool).unwrap().next().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await?;
        let stored = handle.store().exists(&keys::lfs_key(oid)).await?;
        assert_eq!(stored, !ruled);
    }
    Ok(())
}
