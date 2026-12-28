//! HTTP middleware: request id + tracing span, the place of a request
//! (`server.max_concurrent_requests`) and its limit for silence (`server.request_timeout`).
//! Per-repo concurrency limiting lives in the handlers (they hold a repo-keyed semaphore
//! for the duration of the git operation).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use axum::http::{HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tracing::Instrument;
use uuid::Uuid;

use crate::error::ApiError;

const REQUEST_ID_HEADER: &str = "x-request-id";

/// HTTP requests in flight on one server — counted from the moment the request enters the
/// middleware until its **response body is dropped** (a streamed fetch, an SSE envelope or a
/// sideband narration is in flight until the last byte, not until the handler returns), or
/// until the server drops the request because its client went away before the response. The
/// runtime watchdog prints it: a late tick with `inflight = 0` is the process being paused
/// (serverless CPU throttling between requests, memory reclaim), with `inflight > 0` a real stall.
/// Lives on `AppState` (not a static) so several servers in one test process count separately.
#[derive(Default)]
pub struct Inflight(AtomicU64);

impl Inflight {
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
    fn enter(&self) {
        let n = self.0.fetch_add(1, Ordering::Relaxed) + 1;
        ::metrics::gauge!("walgit_http_inflight").set(n as f64);
    }
    fn leave(&self) {
        let n = self.0.fetch_sub(1, Ordering::Relaxed) - 1;
        ::metrics::gauge!("walgit_http_inflight").set(n as f64);
    }
}

/// One request in the count. The drop ends it, also when the client disconnects before the
/// response exists or when a panic goes through the middleware.
struct InflightGuard(Arc<Inflight>);

impl InflightGuard {
    fn new(inflight: Arc<Inflight>) -> Self {
        inflight.enter();
        Self(inflight)
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.leave();
    }
}

/// Response body wrapper that holds a value until the body is finished or abandoned
/// (dropped on client disconnect too): the count of the request, or its place.
struct CountedBody<T> {
    inner: axum::body::Body,
    _held: T,
}

impl<T: Unpin> http_body::Body for CountedBody<T> {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        // axum::body::Body is Unpin.
        std::pin::Pin::new(&mut self.get_mut().inner).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Generate a request id, attach it to the `http.request` span + response
/// header. The span captures method, path, and trace context from
/// `X-Cloud-Trace-Context` / `traceparent` headers for Cloud Logging
/// correlation. Duration and status are recorded when the response arrives.
pub async fn request_id(
    axum::extract::State(inflight): axum::extract::State<Arc<Inflight>>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    // Honor a caller-supplied id (front → broker; tests) so events correlate
    // with the user-visible request, not an internal hop (docs/EVENTS.md).
    let id = req
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map_or_else(
            || Uuid::new_v4().to_string(),
            std::string::ToString::to_string,
        );
    if let Ok(hv) = HeaderValue::from_str(&id) {
        req.headers_mut().insert(REQUEST_ID_HEADER, hv);
    }
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    // Before the handler: the server drops this future when the client disconnects.
    let guard = InflightGuard::new(inflight);

    // Extract trace context for Cloud Logging correlation (a serverless host's LB
    // always sets X-Cloud-Trace-Context; the layer mints one otherwise).
    let trace_id = crate::telemetry::extract_trace_id(req.headers());
    let user_agent = req
        .headers()
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.chars().take(200).collect::<String>())
        .unwrap_or_default();

    let span = tracing::info_span!(
        "http.request",
        request_id = %id,
        method = %method,
        path = %path,
        user_agent = %user_agent,
        status = 0u16,
        bytes_in = 0u64,
        bytes_out = 0u64,
        // Recorded later by the authenticator / repo resolution.
        principal = tracing::field::Empty,
        repo = tracing::field::Empty,
        trace_id = tracing::field::Empty,
    );

    if let Some(tid) = &trace_id {
        span.record("trace_id", tid.as_str());
    }

    let resp = next.run(req).instrument(span.clone()).await;
    let mut resp = resp;

    // Record status code on the span.
    span.record("status", resp.status().as_u16());

    if let Ok(hv) = HeaderValue::from_str(&id) {
        resp.headers_mut().insert(REQUEST_ID_HEADER, hv);
    }
    // Stay counted until the body is done (streamed fetches, SSE, sideband narration).
    resp.map(|body| {
        axum::body::Body::new(CountedBody {
            inner: body,
            _held: guard,
        })
    })
}

/// How long a request waits for a free place before the server refuses it.
const PLACE_WAIT: Duration = Duration::from_secs(5);

/// Paths that need no place: a full server must still answer its probes and its operator.
const WITHOUT_PLACE: [&str; 3] = ["/healthz", "/readyz", "/metrics"];

/// Places for the requests of one server (`server.max_concurrent_requests`); `None` = no limit.
#[derive(Clone)]
pub struct RequestLimit(Option<Arc<Semaphore>>);

impl RequestLimit {
    pub fn new(max: usize) -> Self {
        // `Semaphore::new` panics above `MAX_PERMITS`.
        let places = max.min(Semaphore::MAX_PERMITS);
        Self((max > 0).then(|| Arc::new(Semaphore::new(places))))
    }
}

/// Give each request a place until its response body is dropped. A request that gets no
/// place in `PLACE_WAIT` is refused with 503 + `Retry-After`. The wait has an end, so two
/// requests cannot wait for each other forever.
pub async fn limit_requests(
    axum::extract::State(limit): axum::extract::State<RequestLimit>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let needs_place = !WITHOUT_PLACE.contains(&req.uri().path());
    let Some(places) = limit.0.filter(|_| needs_place) else {
        return next.run(req).await;
    };
    let Ok(place) = tokio::time::timeout(PLACE_WAIT, places.acquire_owned()).await else {
        ::metrics::counter!("walgit_http_refused_total").increment(1);
        let reason = "the server has too many requests, try again later";
        return ApiError::ServiceUnavailable(reason.into()).into_response();
    };
    let place = place.expect("semaphore never closed");
    next.run(req).await.map(|body| {
        axum::body::Body::new(CountedBody {
            inner: body,
            _held: place,
        })
    })
}

/// The answer when the limit ends a request before its response. A push can still commit
/// after it (the publisher task has it), so the text never says that a change failed.
const SILENCE_ANSWER: &str = "no progress for the time limit of the server; the result of a \
     change is unknown, inspect the present state before you try again";

/// When a request last moved a frame of its request body or of its response body.
pub(crate) struct Progress(Mutex<Instant>);

impl Progress {
    pub(crate) fn touch(&self) {
        *self.0.lock() = Instant::now();
    }

    /// Returns after `limit` without a frame.
    async fn silence(&self, limit: Duration) {
        loop {
            let idle = self.0.lock().elapsed();
            let Some(rest) = limit.checked_sub(idle).filter(|rest| !rest.is_zero()) else {
                return;
            };
            tokio::time::sleep(rest).await;
        }
    }
}

/// The content of a [`WatchedBody`]. No body = the limit ended the request.
#[derive(Default)]
struct Slot {
    body: Option<axum::body::Body>,
    reader: Option<Waker>,
}

/// A body that reports its frames to [`Progress`] and that [`cut`] can take away.
struct WatchedBody {
    slot: Arc<Mutex<Slot>>,
    progress: Arc<Progress>,
}

impl WatchedBody {
    /// The body for its reader, and the reference for [`cut`]. The reference is weak, so the
    /// end of the reader still drops the content immediately.
    fn wrap(
        body: axum::body::Body,
        progress: &Arc<Progress>,
    ) -> (axum::body::Body, Weak<Mutex<Slot>>) {
        let slot = Arc::new(Mutex::new(Slot {
            body: Some(body),
            reader: None,
        }));
        let reference = Arc::downgrade(&slot);
        let progress = progress.clone();
        (axum::body::Body::new(Self { slot, progress }), reference)
    }
}

/// Drop the content of a body and wake its reader, which then gets an error. This needs no
/// poll of the body: hyper does not poll the response of a client that does not read.
fn cut(slot: &Weak<Mutex<Slot>>) {
    let Some(slot) = slot.upgrade() else {
        return;
    };
    // The lock ends with this statement, before the drop of the content.
    let Slot { body, reader } = std::mem::take(&mut *slot.lock());
    drop(body);
    if let Some(reader) = reader {
        reader.wake();
    }
}

/// Cuts a request body at its drop. The response body holds it: the task of a push can keep
/// the request body after the end of the response, and this handle keeps an HTTP/2 stream
/// open. The watch of `limit_silence` ends with the response, so it cannot do this.
struct CutOnDrop(Weak<Mutex<Slot>>);

impl Drop for CutOnDrop {
    fn drop(&mut self) {
        cut(&self.0);
    }
}

impl http_body::Body for WatchedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let mut slot = self.slot.lock();
        let Some(body) = slot.body.as_mut() else {
            let error = axum::Error::new("no progress for server.request_timeout");
            return Poll::Ready(Some(Err(error)));
        };
        let frame = std::pin::Pin::new(body).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Ok(_))) => self.progress.touch(),
            Poll::Ready(_) => {}
            Poll::Pending => slot.reader = Some(cx.waker().clone()),
        }
        frame
    }
    fn is_end_stream(&self) -> bool {
        let slot = self.slot.lock();
        slot.body
            .as_ref()
            .is_some_and(http_body::Body::is_end_stream)
    }
    fn size_hint(&self) -> http_body::SizeHint {
        let slot = self.slot.lock();
        slot.body
            .as_ref()
            .map_or_else(http_body::SizeHint::default, http_body::Body::size_hint)
    }
}

/// End a request that moves no frame for `limit` (`server.request_timeout`; 0 = no limit).
/// The two bodies have one clock: the response of a push is silent during its upload, and
/// the upload of a fetch is complete during its response. A long clone thus never ends here.
pub async fn limit_silence(
    axum::extract::State(limit): axum::extract::State<Duration>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if limit.is_zero() {
        return next.run(req).await;
    }
    let request_id = req.headers().get(REQUEST_ID_HEADER).cloned();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    // Its own fields and not the span: a clone in the watch would delay the line of the span.
    let report = move |phase: &'static str| {
        ::metrics::counter!("walgit_http_timeout_total", "phase" => phase).increment(1);
        tracing::warn!(?request_id, %method, %path, phase, "request without progress ended");
    };

    let progress = Arc::new(Progress(Mutex::new(Instant::now())));
    let (parts, body) = req.into_parts();
    let (body, upload) = WatchedBody::wrap(body, &progress);
    let req = Request::from_parts(parts, body);
    let response = tokio::select! {
        biased;
        response = next.run(req) => response,
        () = progress.silence(limit) => {
            // The handler is gone. A task that it started can still have the request body.
            cut(&upload);
            report("before_response");
            return (StatusCode::GATEWAY_TIMEOUT, SILENCE_ANSWER).into_response();
        }
    };

    let (mut parts, body) = response.into_parts();
    // On HTTP/2, the parts of one large frame are progress also (`http2_stream`).
    parts.extensions.insert(progress.clone());
    let (body, download) = WatchedBody::wrap(body, &progress);
    let upload_end = CutOnDrop(upload.clone());
    // The drop of the set stops the watch.
    let mut watch = tokio::task::JoinSet::new();
    watch.spawn(async move {
        progress.silence(limit).await;
        // The response first: a push answers the error of its upload with a refusal, and the
        // client must not get one for a push that can still commit.
        cut(&download);
        cut(&upload);
        report("response");
    });
    let body = axum::body::Body::new(CountedBody {
        inner: body,
        _held: (watch, upload_end),
    });
    Response::from_parts(parts, body)
}

/// Per-repo concurrency limiter: `max_concurrent_per_repo` slots per repo id.
#[derive(Clone)]
pub struct RepoSemaphores {
    map: Arc<DashMap<String, Arc<Semaphore>>>,
    max: usize,
}

impl RepoSemaphores {
    pub fn new(max: usize) -> Self {
        Self {
            map: Arc::new(DashMap::new()),
            max,
        }
    }

    /// Acquire a permit for `repo_key`. The permit guards the git operation; drop
    /// it to release the slot.
    pub async fn acquire(&self, repo_key: &str) -> tokio::sync::OwnedSemaphorePermit {
        let sem = self
            .map
            .entry(repo_key.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.max)))
            .clone();
        sem.acquire_owned().await.expect("semaphore never closed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::{MethodRouter, get, post};
    use futures::FutureExt;

    async fn fails() -> &'static str {
        panic!("test")
    }

    /// Sends one request through `request_id`, without a connection.
    async fn send(inflight: Arc<Inflight>, path: &str) -> Response {
        let mut app = axum::Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route("/wait", get(std::future::pending::<&'static str>))
            .route("/panic", get(fails))
            .layer(axum::middleware::from_fn_with_state(inflight, request_id));
        let request = Request::get(path).body(Body::empty()).unwrap();
        tower::Service::call(&mut app, request).await.unwrap()
    }

    #[test]
    fn a_request_without_its_client_leaves_the_count() {
        let inflight = Arc::new(Inflight::default());
        let mut request = Box::pin(send(inflight.clone(), "/wait"));
        assert!(request.as_mut().now_or_never().is_none());
        assert_eq!(inflight.get(), 1, "the handler waits");
        // The server does the same when the client disconnects.
        drop(request);
        assert_eq!(inflight.get(), 0, "the request is gone");
    }

    #[test]
    fn a_panic_through_the_middleware_leaves_the_count() {
        let inflight = Arc::new(Inflight::default());
        let request = std::panic::AssertUnwindSafe(send(inflight.clone(), "/panic"));
        let result = request.catch_unwind().now_or_never().unwrap();
        assert!(result.is_err());
        assert_eq!(inflight.get(), 0);
    }

    #[test]
    fn a_response_stays_in_the_count_until_its_body_ends() {
        let inflight = Arc::new(Inflight::default());
        let response = send(inflight.clone(), "/ok").now_or_never().unwrap();
        assert_eq!(inflight.get(), 1, "the body is open");
        drop(response);
        assert_eq!(inflight.get(), 0, "the body is gone");
    }

    /// Sends one request through `limit_requests`, without a connection.
    async fn ask(limit: RequestLimit, path: &str) -> Response {
        let mut app = axum::Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route("/healthz", get(|| async { "ok" }))
            .route("/wait", get(std::future::pending::<&'static str>))
            .layer(axum::middleware::from_fn_with_state(limit, limit_requests));
        let request = Request::get(path).body(Body::empty()).unwrap();
        tower::Service::call(&mut app, request).await.unwrap()
    }

    fn free_places(limit: &RequestLimit) -> usize {
        limit.0.as_ref().unwrap().available_permits()
    }

    #[tokio::test]
    async fn a_response_keeps_its_place_until_its_body_ends() {
        let limit = RequestLimit::new(1);
        let response = ask(limit.clone(), "/ok").await;
        assert_eq!(free_places(&limit), 0, "the body is open");
        drop(response);
        assert_eq!(free_places(&limit), 1, "the body is gone");
    }

    #[tokio::test]
    async fn a_request_without_its_client_gives_its_place_back() {
        let limit = RequestLimit::new(1);
        let mut request = Box::pin(ask(limit.clone(), "/wait"));
        assert!(request.as_mut().now_or_never().is_none());
        assert_eq!(free_places(&limit), 0, "the handler waits");
        drop(request);
        assert_eq!(free_places(&limit), 1, "the request is gone");
    }

    #[tokio::test]
    async fn a_waiting_request_gets_the_next_place() {
        let limit = RequestLimit::new(1);
        let first = ask(limit.clone(), "/ok").await;
        let mut second = Box::pin(ask(limit.clone(), "/ok"));
        assert!(second.as_mut().now_or_never().is_none(), "it waits");
        // Longer than one tick of the timer, so a wait without a duration ends here.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(second.as_mut().now_or_never().is_none(), "it still waits");
        drop(first);
        assert_eq!(second.await.status(), 200);
    }

    #[tokio::test]
    async fn the_limit_has_an_off_value_and_exempt_paths() {
        assert!(RequestLimit::new(0).0.is_none());
        assert_eq!(ask(RequestLimit::new(0), "/ok").await.status(), 200);
        assert_eq!(
            free_places(&RequestLimit::new(usize::MAX)),
            Semaphore::MAX_PERMITS
        );
        let full = RequestLimit::new(1);
        let _first = ask(full.clone(), "/ok").await;
        let probe = ask(full, "/healthz").now_or_never();
        assert_eq!(probe.expect("a probe does not wait").status(), 200);
    }

    const LIMIT: Duration = Duration::from_secs(2);
    const SHORT: Duration = Duration::from_millis(200);

    /// Ten frames in two times `LIMIT`.
    fn slow_body() -> Body {
        Body::from_stream(futures::stream::unfold(0, |n| async move {
            if n == 10 {
                return None;
            }
            tokio::time::sleep(LIMIT / 5).await;
            Some((Ok::<_, std::io::Error>("x"), n + 1))
        }))
    }

    fn silent_body() -> Body {
        Body::from_stream(futures::stream::pending::<
            Result<&'static str, std::io::Error>,
        >())
    }

    /// Sends one request through `limit_silence`, without a connection.
    async fn watched(handler: MethodRouter, limit: Duration, body: Body) -> Response {
        let mut app = axum::Router::new()
            .route("/", handler)
            .layer(axum::middleware::from_fn_with_state(limit, limit_silence));
        let request = Request::post("/").body(body).unwrap();
        tower::Service::call(&mut app, request).await.unwrap()
    }

    async fn read(response: Response) -> Result<bytes::Bytes, axum::Error> {
        axum::body::to_bytes(response.into_body(), usize::MAX).await
    }

    #[tokio::test]
    async fn a_long_response_with_progress_continues() {
        let started = Instant::now();
        let handler = post(|| async { slow_body() });
        let response = watched(handler, LIMIT, Body::empty()).await;
        assert_eq!(read(response).await.unwrap(), "xxxxxxxxxx");
        assert!(started.elapsed() > LIMIT);
    }

    /// As a push with side-band: the head is early, and the report comes after the upload.
    #[tokio::test]
    async fn an_upload_is_progress_for_a_silent_response() {
        let handler = post(|body: Body| async {
            Body::from_stream(futures::stream::once(axum::body::to_bytes(
                body,
                usize::MAX,
            )))
        });
        let response = watched(handler, LIMIT, slow_body()).await;
        assert_eq!(read(response).await.unwrap(), "xxxxxxxxxx");
    }

    /// As a client that does not read: nothing polls the body, and the work still ends.
    #[tokio::test]
    async fn a_silent_response_ends_without_a_poll() {
        let places = RequestLimit::new(1);
        let mut app = axum::Router::new()
            .route("/", get(|| async { silent_body() }))
            .layer(axum::middleware::from_fn_with_state(
                places.clone(),
                limit_requests,
            ))
            .layer(axum::middleware::from_fn_with_state(SHORT, limit_silence));
        let request = Request::get("/").body(Body::empty()).unwrap();
        let response = tower::Service::call(&mut app, request).await.unwrap();
        assert_eq!(free_places(&places), 0, "the body is open");
        for _ in 0..500 {
            if free_places(&places) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(free_places(&places), 1, "the body is gone");
        assert!(read(response).await.is_err(), "the reader gets an error");
    }

    /// As the task of a push, which reads the request body after the head of the response.
    #[tokio::test]
    async fn the_limit_also_ends_the_reader_of_the_upload() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handler = post(move |body: Body| async move {
            tokio::spawn(async move {
                let upload = axum::body::to_bytes(body, usize::MAX).await;
                let _ = tx.send(upload.is_err());
            });
            silent_body()
        });
        let _response = watched(handler, SHORT, silent_body()).await;
        let ended = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        assert_eq!(ended, Ok(Some(true)));
    }

    /// As an HTTP/2 stream that ends while the task of a push still reads the upload.
    #[tokio::test]
    async fn the_end_of_the_response_ends_the_reader_of_the_upload() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handler = post(move |body: Body| async move {
            tokio::spawn(async move {
                let upload = axum::body::to_bytes(body, usize::MAX).await;
                let _ = tx.send(upload.is_err());
            });
            silent_body()
        });
        drop(watched(handler, LIMIT, silent_body()).await);
        let ended = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        assert_eq!(ended, Ok(Some(true)));
    }

    /// The handler never answers, but its task still has the request body after the 504.
    #[tokio::test]
    async fn the_limit_before_the_response_ends_the_reader_of_the_upload() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handler = post(move |body: Body| async move {
            tokio::spawn(async move {
                let upload = axum::body::to_bytes(body, usize::MAX).await;
                let _ = tx.send(upload.is_err());
            });
            std::future::pending::<&'static str>().await
        });
        let response = watched(handler, SHORT, silent_body()).await;
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let ended = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        assert_eq!(ended, Ok(Some(true)));
    }

    /// The watch is the only task in the runtime of this test.
    #[tokio::test]
    async fn a_complete_response_ends_its_watch() {
        let tasks = tokio::runtime::Handle::current().metrics();
        let response = watched(post(|| async { "ok" }), LIMIT, Body::empty()).await;
        assert_eq!(tasks.num_alive_tasks(), 1, "the watch runs");
        assert_eq!(read(response).await.unwrap(), "ok");
        // The runtime removes a stopped task at its next turn.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tasks.num_alive_tasks(), 0, "the watch is gone");
    }

    #[tokio::test]
    async fn the_time_limit_has_an_off_value_and_no_largest_value() {
        let wait = post(std::future::pending::<&'static str>);
        let request = watched(wait, Duration::ZERO, Body::empty());
        assert!(request.now_or_never().is_none(), "0 is no limit");
        // The pause makes `limit_silence` start its timer in this task, so a panic is visible.
        let pause = post(|| async {
            tokio::task::yield_now().await;
            "ok"
        });
        let response = watched(pause, Duration::MAX, Body::empty()).await;
        assert_eq!(read(response).await.unwrap(), "ok");
    }
}
