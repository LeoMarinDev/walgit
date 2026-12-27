//! HTTP middleware: request id + tracing span. Request timeout, body limit and
//! tracing layers are applied in [`crate::router`] via `tower-http`. Per-repo
//! concurrency limiting lives in the handlers (they hold a repo-keyed semaphore
//! for the duration of the git operation).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::http::{HeaderValue, Request};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use dashmap::DashMap;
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
    use axum::routing::get;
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
}
