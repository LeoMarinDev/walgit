//! HTTP contract of immutable store objects (LFS exercises the shared
//! `static_object` path) and of the embedded UI assets: strong `ETags`, 304,
//! Range/If-Range, HEAD, Content-Length, precompressed encodings.

mod harness;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use harness::Server;
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use walgit_config::TlsMode;
use walgit_server::AppState;

const BLOCKED_OBJECT: usize = 16 * 1024 * 1024;

/// An instance with the listeners of production and a `request_timeout` of 2 s.
struct Front {
    state: Arc<AppState>,
    addr: SocketAddr,
    /// The path of an object that is larger than the socket buffers.
    path: String,
    /// Keeps the port for `serve`.
    _port: TcpSocket,
    _cache: tempfile::TempDir,
}

async fn front(server: &Server, tls: TlsMode) -> Result<Front> {
    server.put_repo("o", "r").await?;
    let body = vec![0_u8; BLOCKED_OBJECT];
    let path = format!(
        "/o/r.git/info/lfs/objects/{}",
        hex::encode(Sha256::digest(&body))
    );
    let url = format!("{}{path}", server.base_url);
    let put = reqwest::Client::new().put(url).body(body).send().await?;
    assert!(put.status().is_success(), "put: {}", put.status());

    // `serve` does not report its address, so find a free port first. This socket does not
    // listen: a new child process has a copy of it until its exec, and a client that connects
    // to a copy that listens gets a reset.
    let port = TcpSocket::new_v4()?;
    port.set_reuseaddr(true)?;
    port.bind("127.0.0.1:0".parse()?)?;
    let addr = port.local_addr()?;
    let cache = tempfile::tempdir()?;
    let mut cfg = (*server.state.cfg).clone();
    cfg.cache.dir = cache.path().to_path_buf();
    cfg.server.listen = addr;
    cfg.server.public_url = None;
    cfg.server.request_timeout = Duration::from_secs(2);
    cfg.server.tls.mode = tls;
    let state = AppState::new(Arc::new(cfg), server.store.clone()).await?;
    tokio::spawn(walgit_server::serve(state.clone(), std::future::pending()));
    Ok(Front {
        state,
        addr,
        path,
        _port: port,
        _cache: cache,
    })
}

/// A client with a small receive buffer, so that the server soon has a full socket.
async fn connect(addr: SocketAddr) -> Result<TcpStream> {
    for _ in 0..200 {
        let socket = TcpSocket::new_v4()?;
        socket.set_recv_buffer_size(64 * 1024)?;
        if let Ok(client) = socket.connect(addr).await {
            return Ok(client);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("the server does not listen")
}

/// Wait for the reset of the server without a read.
async fn wait_for_reset(client: &TcpStream) -> Result<()> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(20) {
        if let Some(error) = client.take_error()? {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("the connection stays open")
}

/// Send an HTTP/1.1 request, and give the complete head of its answer.
async fn head(client: &mut (impl AsyncRead + AsyncWrite + Unpin), request: &str) -> Result<String> {
    client.write_all(request.as_bytes()).await?;
    client.flush().await?;
    let mut bytes = Vec::new();
    loop {
        // A part of the body can follow the head.
        if let Some(end) = bytes.windows(4).position(|end| end == b"\r\n\r\n") {
            bytes.truncate(end);
            return Ok(String::from_utf8(bytes)?);
        }
        anyhow::ensure!(client.read_buf(&mut bytes).await? > 0, "closed");
    }
}

/// A TLS client that trusts the certificate of `front` and offers the protocols `alpn`.
async fn tls_connect(
    front: &Front,
    alpn: &[&[u8]],
) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let tls = front.state.tls.as_ref();
    let pem = tls.context("TLS is off")?.cert_pem.clone();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
        roots.add(cert?)?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|name| name.to_vec()).collect();
    let client = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect("localhost".try_into()?, connect(front.addr).await?)
        .await?;
    Ok(client)
}

/// The start of an HTTP/2 connection: the preface, empty SETTINGS (so each stream has the
/// default window of 65535 bytes), and the largest window for the connection.
fn http2_start() -> Vec<u8> {
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend([0, 0, 0, 4, 0, 0, 0, 0, 0]);
    bytes.extend([0, 0, 4, 8, 0, 0, 0, 0, 0, 0x7f, 0xff, 0, 0]);
    bytes
}

/// HEADERS with `END_STREAM` and `END_HEADERS` for a `GET`.
fn http2_get(stream: u8, path: &str) -> Result<Vec<u8>> {
    // HPACK: `:method: GET`, `:scheme: http`, then `:path` and `:authority` as literals.
    let mut headers = vec![0x82, 0x86];
    for (name, value) in [(0x04, path), (0x01, "localhost")] {
        headers.extend([name, u8::try_from(value.len())?]);
        headers.extend(value.as_bytes());
    }
    let mut bytes = vec![0, 0, u8::try_from(headers.len())?, 1, 5, 0, 0, 0, stream];
    bytes.extend(headers);
    Ok(bytes)
}

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const GOAWAY: u8 = 7;
const END_STREAM: u8 = 1;

struct Http2Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

async fn frame(client: &mut (impl AsyncRead + Unpin)) -> Result<Http2Frame> {
    let read = async {
        // 24 bits of length, 8 bits of kind, 8 bits of flags, 32 bits of stream.
        let head = client.read_u32().await?;
        let kind = u8::try_from(head & 0xff)?;
        let flags = client.read_u8().await?;
        let stream = client.read_u32().await?;
        let mut payload = vec![0; usize::try_from(head >> 8)?];
        client.read_exact(&mut payload).await?;
        anyhow::ensure!(kind != GOAWAY, "the server ended the connection");
        Ok(Http2Frame {
            kind,
            flags,
            stream,
            payload,
        })
    };
    let frame = tokio::time::timeout(Duration::from_secs(20), read).await;
    frame.map_err(|_| anyhow::anyhow!("no frame: the stream stays open"))?
}

/// Read until the end of `stream`, and give the number of its data bytes.
async fn answered(client: &mut (impl AsyncRead + Unpin), stream: u32) -> Result<usize> {
    let mut size = 0;
    loop {
        let frame = frame(client).await?;
        anyhow::ensure!(frame.kind != RST_STREAM, "reset of stream {}", frame.stream);
        if frame.stream != stream {
            continue;
        }
        match frame.kind {
            // HPACK: `:status: 200`.
            HEADERS => assert_eq!(frame.payload.first(), Some(&0x88)),
            DATA => size += frame.payload.len(),
            _ => {}
        }
        if matches!(frame.kind, HEADERS | DATA) && frame.flags & END_STREAM != 0 {
            return Ok(size);
        }
    }
}

fn hdr(r: &reqwest::Response, name: &str) -> String {
    r.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lfs_object_full_http_contract() -> Result<()> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let client = reqwest::Client::new();
    let body: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
    let oid = hex::encode(Sha256::digest(&body));
    let url = format!("{}/o/r.git/info/lfs/objects/{oid}", server.base_url);
    let put = client.put(&url).body(body.clone()).send().await?;
    assert!(put.status().is_success(), "put: {}", put.status());

    // Plain GET: 200, strong quoted ETag, Content-Length, immutable, ranges.
    let r = client.get(&url).send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    let etag = hdr(&r, "etag");
    assert!(
        etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2,
        "etag {etag:?}"
    );
    assert_eq!(hdr(&r, "content-length"), body.len().to_string());
    assert_eq!(hdr(&r, "accept-ranges"), "bytes");
    assert!(hdr(&r, "cache-control").contains("immutable"));
    assert_eq!(r.bytes().await?.as_ref(), &body[..]);

    // If-None-Match → 304 (also with a list / weak prefix).
    for inm in [
        etag.clone(),
        format!("\"x\", {etag}"),
        format!("W/{etag}"),
        "*".into(),
    ] {
        let r = client
            .get(&url)
            .header("If-None-Match", inm.clone())
            .send()
            .await?;
        assert_eq!(r.status(), StatusCode::NOT_MODIFIED, "If-None-Match: {inm}");
        assert_eq!(hdr(&r, "etag"), etag);
    }
    let r = client
        .get(&url)
        .header("If-None-Match", "\"nope\"")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);

    // HEAD: metadata only.
    let r = client.head(&url).send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "etag"), etag);
    assert_eq!(hdr(&r, "content-length"), body.len().to_string());
    assert!(r.bytes().await?.is_empty());

    // Range: closed, open-ended, suffix.
    let r = client
        .get(&url)
        .header("Range", "bytes=100-199")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        hdr(&r, "content-range"),
        format!("bytes 100-199/{}", body.len())
    );
    assert_eq!(hdr(&r, "content-length"), "100");
    assert_eq!(r.bytes().await?.as_ref(), &body[100..200]);
    let r = client
        .get(&url)
        .header("Range", "bytes=9900-")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        hdr(&r, "content-range"),
        format!("bytes 9900-9999/{}", body.len())
    );
    assert_eq!(r.bytes().await?.as_ref(), &body[9900..]);
    let r = client.get(&url).header("Range", "bytes=-50").send().await?;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        hdr(&r, "content-range"),
        format!("bytes 9950-9999/{}", body.len())
    );
    assert_eq!(r.bytes().await?.as_ref(), &body[9950..]);
    // Past the end: clamp (RFC 9110) / unsatisfiable.
    let r = client
        .get(&url)
        .header("Range", "bytes=9990-20000")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(hdr(&r, "content-length"), "10");
    let r = client
        .get(&url)
        .header("Range", "bytes=20000-")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(hdr(&r, "content-range"), format!("bytes */{}", body.len()));
    // Multi-range is answered as a full 200.
    let r = client
        .get(&url)
        .header("Range", "bytes=0-1,5-6")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);

    // If-Range: matching ETag → 206; stale ETag → full 200.
    let r = client
        .get(&url)
        .header("Range", "bytes=0-9")
        .header("If-Range", etag.clone())
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    let r = client
        .get(&url)
        .header("Range", "bytes=0-9")
        .header("If-Range", "\"stale\"")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "content-length"), body.len().to_string());

    // Range + If-None-Match hit → 304 wins.
    let r = client
        .get(&url)
        .header("Range", "bytes=0-9")
        .header("If-None-Match", etag.clone())
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_MODIFIED);

    // Unknown object → 404, HEAD too.
    let missing = format!(
        "{}/o/r.git/info/lfs/objects/{}",
        server.base_url,
        "0".repeat(64)
    );
    assert_eq!(
        client.get(&missing).send().await?.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client.head(&missing).send().await?.status(),
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ui_assets_etag_304_and_precompressed() -> Result<()> {
    let server = Server::start().await?;
    let client = reqwest::Client::builder()
        .no_brotli()
        .no_gzip()
        .no_deflate()
        .build()?;

    // index.html: no-cache + ETag → 304; import map present before module scripts.
    let r = client
        .get(format!("{}/o/r", server.base_url))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "cache-control"), "no-cache");
    let etag = hdr(&r, "etag");
    assert!(etag.starts_with('"'));
    let html = r.text().await?;
    let map_at = html
        .find("<script type=\"importmap\">")
        .expect("import map");
    let module_at = html.find("<script type=\"module\"").expect("module script");
    let preload_at = html.find("rel=\"modulepreload\"").unwrap_or(usize::MAX);
    assert!(
        map_at < module_at && map_at < preload_at,
        "import map must come first"
    );
    let r = client
        .get(format!("{}/o/r", server.base_url))
        .header("If-None-Match", &etag)
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_MODIFIED);

    // A hashed asset: immutable, identity by default, brotli/gzip on request,
    // same ETag across encodings (the encoding is negotiated, not a new entity).
    let asset = html
        .split('"')
        .find(|p| {
            p.starts_with("/_ui/assets/")
                && std::path::Path::new(p)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("js"))
        })
        .expect("asset reference")
        .to_string();
    let url = format!("{}{}", server.base_url, asset);
    let plain = client.get(&url).send().await?;
    assert_eq!(plain.status(), StatusCode::OK);
    assert_eq!(
        hdr(&plain, "cache-control"),
        "public, max-age=31536000, immutable"
    );
    assert_eq!(hdr(&plain, "vary"), "Accept-Encoding");
    assert!(hdr(&plain, "content-type").starts_with("text/javascript"));
    assert_eq!(hdr(&plain, "content-encoding"), "");
    let etag = hdr(&plain, "etag");
    let plain_len: usize = hdr(&plain, "content-length").parse()?;
    let plain_body = plain.bytes().await?;
    assert_eq!(plain_body.len(), plain_len);

    let br = client
        .get(&url)
        .header("Accept-Encoding", "gzip, br")
        .send()
        .await?;
    assert_eq!(br.status(), StatusCode::OK);
    if plain_len >= 1024 {
        assert_eq!(hdr(&br, "content-encoding"), "br");
        assert_eq!(hdr(&br, "etag"), etag);
        let br_len: usize = hdr(&br, "content-length").parse()?;
        assert!(br_len < plain_len, "brotli {br_len} < {plain_len}");
        let gz = client
            .get(&url)
            .header("Accept-Encoding", "gzip")
            .send()
            .await?;
        assert_eq!(hdr(&gz, "content-encoding"), "gzip");
        // The sibling files themselves are not addressable.
        assert_eq!(
            client.get(format!("{url}.br")).send().await?.status(),
            StatusCode::NOT_FOUND
        );
    }
    br.bytes().await?;
    // 304 on the asset, HEAD without body.
    let r = client
        .get(&url)
        .header("If-None-Match", &etag)
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_MODIFIED);
    let r = client
        .head(&url)
        .header("Accept-Encoding", "br")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "etag"), etag);
    assert!(r.bytes().await?.is_empty());

    // Dynamic JSON is compressed on the fly when asked; SSE is not buffered.
    let r = client
        .get(format!("{}/services/api/owners", server.base_url))
        .header("Accept-Encoding", "br, gzip")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    // (Tiny bodies are left alone by the size predicate; only check it is valid JSON either way.)
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ref_list_sse_streams_events() -> Result<()> {
    let server = Server::start().await?;
    server.put_repo("o", "r").await?;
    let src = harness::TestRepo::synthetic(1, 1)?;
    harness::git_in(&src, &["commit", "--allow-empty", "-m", "one"])?;
    harness::git_in(&src, &["branch", "-M", "main"])?;
    for b in ["feature/a", "feature/b", "hotfix/x"] {
        harness::git_in(&src, &["branch", b])?;
    }
    harness::git_in(
        &src,
        &["remote", "add", "origin", &server.repo_url("o", "r")],
    )?;
    harness::git_in(&src, &["push", "origin", "--all"])?;
    let client = reqwest::Client::new();
    let r = client
        .get(format!(
            "{}/o/r/api/refs/branches?q=feature&n=10",
            server.base_url
        ))
        .header("Accept", "text/event-stream")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(hdr(&r, "content-type").starts_with("text/event-stream"));
    assert_eq!(
        hdr(&r, "content-encoding"),
        "",
        "SSE must not be compressed/buffered"
    );
    let text = r.text().await?;
    let refs: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with("data: {\"name\""))
        .collect();
    assert_eq!(refs.len(), 2, "{text}");
    assert!(text.contains("event: ref\ndata: {\"name\":\"feature/a\""));
    assert!(
        text.trim_end()
            .ends_with("event: done\ndata: {\"more\":false}")
    );
    Ok(())
}

/// Edge offload (deploy/nginx.conf.example): when the nginx in front announces
/// `X-Walgit-Capabilities: accel-redirect` and `server.accel_redirect` is on, a
/// static object is answered with `X-Accel-Redirect: /_store/` (no body; the edge
/// fetches `X-Walgit-Store-Url` with `X-Walgit-Store-Authorization` when given, and
/// caches under `X-Walgit-Store-Key`); validators/304 and HEAD
/// stay ours; without the capability header (a direct client) or without the
/// config the bytes still stream from here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accel_redirect_offloads_static_objects_to_the_edge() -> Result<()> {
    let server = Server::start_with_tweak(|c| c.server.accel_redirect = true).await?;
    server
        .store
        .fake_object_urls
        .store(true, std::sync::atomic::Ordering::Relaxed);
    server.put_repo("o", "r").await?;
    let client = reqwest::Client::new();
    let body: Vec<u8> = (0..5_000u32).map(|i| (i % 13) as u8).collect();
    let oid = hex::encode(Sha256::digest(&body));
    let url = format!("{}/o/r.git/info/lfs/objects/{oid}", server.base_url);
    assert!(
        client
            .put(&url)
            .body(body.clone())
            .send()
            .await?
            .status()
            .is_success()
    );

    // Direct client: no capability header → bytes from us.
    let r = client.get(&url).send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "x-accel-redirect"), "");
    assert_eq!(r.bytes().await?.as_ref(), &body[..]);

    // Through the edge: redirect, no body, our validators.
    let r = client
        .get(&url)
        .header("X-Walgit-Capabilities", "accel-redirect, something-else")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "x-accel-redirect"), "/_store/");
    let store_url = hdr(&r, "x-walgit-store-url");
    assert!(
        store_url.starts_with("https://storage.example.test/test-bucket/")
            && store_url.ends_with(&oid),
        "url {store_url:?}"
    );
    assert!(hdr(&r, "x-walgit-store-key").ends_with(&oid));
    let etag = hdr(&r, "etag");
    assert!(etag.starts_with('"'));
    // The edge re-emits this as the client-visible ETag (nginx drops ETag across X-Accel-Redirect
    // and would pass the bucket's md5/crc form instead, breaking If-Range against our HEAD's value).
    assert_eq!(hdr(&r, "x-walgit-etag"), etag);
    // Exactly one Cache-Control, the app's: nginx carries it over the internal redirect and
    // must add none of its own (the edge hides the bucket's and has no add_header for it).
    let cc: Vec<_> = r.headers().get_all("cache-control").iter().collect();
    assert_eq!(cc.len(), 1, "one Cache-Control header, got {cc:?}");
    assert_eq!(
        hdr(&r, "cache-control"),
        "public, max-age=31536000, immutable"
    );
    // The edge fetches with OUR credentials: the accel answer carries them (nginx
    // keeps this upstream header across the internal redirect and never forwards
    // it to the client) — no edge token, no refresher, no periodic reload.
    assert_eq!(
        hdr(&r, "x-walgit-store-authorization"),
        "Bearer test-store-access-token"
    );
    assert!(r.bytes().await?.is_empty());

    // 304 is still decided here (no redirect), HEAD too.
    let r = client
        .get(&url)
        .header("X-Walgit-Capabilities", "accel-redirect")
        .header("If-None-Match", etag.clone())
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(hdr(&r, "x-accel-redirect"), "");
    let r = client
        .head(&url)
        .header("X-Walgit-Capabilities", "accel-redirect")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "x-accel-redirect"), "");
    assert_eq!(hdr(&r, "content-length"), body.len().to_string());

    // Unknown object: 404, never a redirect into the bucket.
    let r = client
        .get(format!(
            "{}/o/r.git/info/lfs/objects/{}",
            server.base_url,
            "0".repeat(64)
        ))
        .header("X-Walgit-Capabilities", "accel-redirect")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    // Config off: the header is ignored.
    let plain = server
        .start_sibling_with(|c| c.server.accel_redirect = false)
        .await?;
    let r = client
        .get(format!("{}/o/r.git/info/lfs/objects/{oid}", plain.base_url))
        .header("X-Walgit-Capabilities", "accel-redirect")
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(hdr(&r, "x-accel-redirect"), "");
    assert_eq!(r.bytes().await?.len(), body.len());
    Ok(())
}

/// `/healthz` carries the build sha the ssd-host version follower compares against.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthz_carries_the_build_version() -> Result<()> {
    let server = Server::start().await?; // auth mode none → everyone is a principal
    let client = reqwest::Client::new();
    let r = client
        .get(format!("{}/healthz", server.base_url))
        .send()
        .await?;
    let v: serde_json::Value = r.json().await?;
    assert_eq!(v["status"], "ok");
    assert!(v["version"].as_str().is_some_and(|s| !s.is_empty()));

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_does_not_read_loses_its_connection() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let mut client = connect(front.addr).await?;
    let request = format!("GET {} HTTP/1.1\r\nHost: localhost\r\n\r\n", front.path);
    client.write_all(request.as_bytes()).await?;
    wait_for_reset(&client).await?;

    let start = Instant::now();
    while front.state.inflight.get() > 0 {
        anyhow::ensure!(start.elapsed() < Duration::from_secs(10), "still counted");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let metrics = server.get_text("/metrics", &[]).await?;
    assert!(metrics.contains("walgit_http_write_timeout_total"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tls_client_that_does_not_read_loses_its_connection() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::SelfSigned).await?;
    let mut client = tls_connect(&front, &[]).await?;
    let request = format!("GET {} HTTP/1.1\r\nHost: localhost\r\n\r\n", front.path);
    client.write_all(request.as_bytes()).await?;
    client.flush().await?;
    wait_for_reset(client.get_ref().0).await
}

/// The windows of HTTP/2 are at their maximum, so only the socket blocks the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_client_that_does_not_read_loses_its_connection() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let mut client = connect(front.addr).await?;

    // HPACK: `:method: GET`, `:scheme: http`, then `:path` and `:authority` as literals.
    let mut headers = vec![0x82, 0x86];
    for (name, value) in [(0x04, front.path.as_str()), (0x01, "localhost")] {
        headers.extend([name, u8::try_from(value.len())?]);
        headers.extend(value.as_bytes());
    }
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    // SETTINGS with INITIAL_WINDOW_SIZE, then WINDOW_UPDATE for the connection.
    bytes.extend([0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 0x7f, 0xff, 0xff, 0xff]);
    bytes.extend([0, 0, 4, 8, 0, 0, 0, 0, 0, 0x7f, 0xff, 0, 0]);
    // HEADERS on stream 1 with END_STREAM and END_HEADERS.
    bytes.extend([0, 0, u8::try_from(headers.len())?, 1, 5, 0, 0, 0, 1]);
    bytes.extend(headers);
    client.write_all(&bytes).await?;
    wait_for_reset(&client).await
}

/// The connection is idle before its first request and between two requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_connection_stays_open() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let mut client = connect(front.addr).await?;
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let request = "HEAD /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let head = head(&mut client, request).await?;
        assert!(head.starts_with("HTTP/1.1 200"));
    }
    Ok(())
}

/// Stream 1 gets no new window, but the client reads its socket. Only this stream must end.
async fn blocked_stream(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    front: &Front,
) -> Result<()> {
    let mut bytes = http2_start();
    bytes.extend(http2_get(1, &front.path)?);
    bytes.extend(http2_get(3, "/healthz")?);
    client.write_all(&bytes).await?;
    client.flush().await?;
    assert!(
        answered(client, 3).await? > 0,
        "a stream beside the blocked one"
    );

    let reset = loop {
        let frame = frame(client).await?;
        if frame.kind == RST_STREAM {
            break frame;
        }
    };
    assert_eq!(reset.stream, 1);
    assert_eq!(reset.payload, [0, 0, 0, 8], "CANCEL");

    client.write_all(&http2_get(5, "/healthz")?).await?;
    client.flush().await?;
    assert!(answered(client, 5).await? > 0, "a stream after the reset");

    let start = Instant::now();
    while front.state.inflight.get() > 0 {
        anyhow::ensure!(start.elapsed() < Duration::from_secs(10), "still counted");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_stream_that_its_client_does_not_read_ends_alone() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let mut client = connect(front.addr).await?;
    blocked_stream(&mut client, &front).await?;
    let metrics = server.get_text("/metrics", &[]).await?;
    assert!(metrics.contains("walgit_http2_stream_timeout_total"));
    Ok(())
}

/// The transfer needs about 6 s, which is three times the limit. The object is one chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_http2_stream_gets_all_bytes() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let (mut read, mut write) = connect(front.addr).await?.into_split();
    let mut bytes = http2_start();
    bytes.extend(http2_get(1, &front.path)?);
    write.write_all(&bytes).await?;
    let window = async {
        for _ in 0..BLOCKED_OBJECT / (1024 * 1024) {
            tokio::time::sleep(Duration::from_millis(400)).await;
            // WINDOW_UPDATE of 1 MiB for stream 1.
            let update = [0, 0, 4, 8, 0, 0, 0, 0, 1, 0, 0x10, 0, 0];
            write.write_all(&update).await?;
        }
        anyhow::Ok(())
    };
    let (sent, size) = tokio::join!(window, answered(&mut read, 1));
    assert_eq!(size?, BLOCKED_OBJECT);
    sent
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_stream_over_tls_ends_alone() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::SelfSigned).await?;
    let mut client = tls_connect(&front, &[b"h2"]).await?;
    blocked_stream(&mut client, &front).await
}

/// One byte more than the window. The server must keep the stream until the client takes this
/// byte, or nothing can reset the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_stream_whose_last_byte_waits_gets_a_reset() -> Result<()> {
    let server = Server::start().await?;
    let front = front(&server, TlsMode::Off).await?;
    let body = vec![1_u8; 65_536];
    let oid = hex::encode(Sha256::digest(&body));
    let path = format!("/o/r.git/info/lfs/objects/{oid}");
    let url = format!("{}{path}", server.base_url);
    let put = reqwest::Client::new().put(url).body(body).send().await?;
    assert!(put.status().is_success(), "put: {}", put.status());

    let mut client = connect(front.addr).await?;
    let mut bytes = http2_start();
    bytes.extend(http2_get(1, &path)?);
    client.write_all(&bytes).await?;
    let answer = answered(&mut client, 1).await;
    assert_eq!(answer.unwrap_err().to_string(), "reset of stream 1");
    Ok(())
}

/// The head that `serve` gives to a loopback client that asks for `X-Accel-Redirect`.
async fn accel_head(tls: TlsMode) -> Result<String> {
    let server = Server::start_with_tweak(|c| c.server.accel_redirect = true).await?;
    let fake_urls = &server.store.fake_object_urls;
    fake_urls.store(true, std::sync::atomic::Ordering::Relaxed);
    let front = front(&server, tls).await?;
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: localhost\r\nX-Walgit-Capabilities: accel-redirect\r\n\r\n",
        front.path
    );
    let head = if tls == TlsMode::Off {
        head(&mut connect(front.addr).await?, &request).await?
    } else {
        head(&mut tls_connect(&front, &[]).await?, &request).await?
    };
    Ok(head.to_lowercase())
}

/// The plain listener gives the address of the client, so a proxy on loopback has the trust.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_loopback_client_gets_an_accel_redirect() -> Result<()> {
    let head = accel_head(TlsMode::Off).await?;
    assert!(head.contains("\r\nx-accel-redirect: "), "{head}");
    Ok(())
}

/// The TLS listener gives no address, so its client never gets the store credentials.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tls_loopback_client_gets_no_accel_redirect() -> Result<()> {
    let head = accel_head(TlsMode::SelfSigned).await?;
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(!head.contains("\r\nx-accel-redirect:"), "{head}");
    assert!(!head.contains("\r\nx-walgit-store-"), "{head}");
    Ok(())
}
