//! The connection loop, and a limit for an HTTP/2 stream whose client does not read it
//! (`server.request_timeout`). hyper does not poll the body of a stream while its window is
//! full, so no body can end such a stream. Only the drop of its task resets it, and only the
//! executor of the connection has this task. `axum::serve` sets its own executor.

use std::cell::Cell;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, Response};
use axum::serve::Listener;
use bytes::Bytes;
use futures::FutureExt;
use http_body::Frame;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto::Builder;
use tokio::sync::watch;
use tokio::time::Sleep;

use crate::middleware::Progress;

/// Largest part of a response that waits for the window. The default frame size of HTTP/2.
const PART: usize = 16 * 1024;

tokio::task_local! {
    /// The number of the part that waits for the window of this HTTP/2 stream.
    /// Absent on HTTP/1.1 and without a limit.
    static WAITING: Cell<Option<u64>>;
}

/// Serve until `signal`, then wait for the open connections, as `axum::serve` does.
/// `connect_info` gives the address of the client to the handlers.
pub(crate) async fn serve_connections<L>(
    mut listener: L,
    app: Router,
    connect_info: bool,
    limit: Duration,
    signal: impl Future<Output = ()> + Send + 'static,
) where
    L: Listener<Addr = SocketAddr>,
{
    // Builds the routes one time, and not for each request.
    let app: Router = app.with_state(());
    let (signal_tx, signal_rx) = watch::channel(());
    tokio::spawn(async move {
        signal.await;
        drop(signal_rx);
    });
    let (close_tx, close_rx) = watch::channel(());

    loop {
        let (io, client) = tokio::select! {
            accepted = listener.accept() => accepted,
            () = signal_tx.closed() => break,
        };
        let app = app.clone();
        let signal_tx = signal_tx.clone();
        let open = close_rx.clone();
        tokio::spawn(async move {
            let address = connect_info.then_some(client);
            let service = service_fn(move |request| answer(app.clone(), address, request));
            let mut builder = Builder::new(StreamExecutor { limit, client });
            builder.http2().enable_connect_protocol();
            let connection = builder.serve_connection_with_upgrades(TokioIo::new(io), service);
            let mut connection = pin!(connection);
            let mut stop = pin!(signal_tx.closed().fuse());
            loop {
                tokio::select! {
                    result = connection.as_mut() => {
                        if let Err(error) = result {
                            tracing::trace!(%error, "connection ended with an error");
                        }
                        break;
                    }
                    () = &mut stop => connection.as_mut().graceful_shutdown(),
                }
            }
            drop(open);
        });
    }

    drop(close_rx);
    drop(listener);
    close_tx.closed().await;
}

async fn answer(
    mut app: Router,
    address: Option<SocketAddr>,
    request: Request<Incoming>,
) -> Result<Response<Body>, Infallible> {
    let mut request = request.map(Body::new);
    if let Some(address) = address {
        request.extensions_mut().insert(ConnectInfo(address));
    }
    let mut response = tower::Service::call(&mut app, request).await?;
    let progress = response.extensions_mut().remove::<Arc<Progress>>();
    Ok(response.map(|body| Parts::wrap(body, progress)))
}

/// Runs the task of each HTTP/2 stream with the limit.
#[derive(Clone)]
struct StreamExecutor {
    /// 0 = no limit.
    limit: Duration,
    client: SocketAddr,
}

impl<F> hyper::rt::Executor<F> for StreamExecutor
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, stream: F) {
        tokio::spawn(limited(stream, self.limit, self.client));
    }
}

/// Run a stream until its end, or until one part waits for `limit`. The drop of `stream`
/// drops its last handles, so h2 frees its data and sends `RST_STREAM`.
async fn limited<F: Future<Output = ()>>(stream: F, limit: Duration, client: SocketAddr) {
    if limit.is_zero() {
        return stream.await;
    }
    let watched = async move {
        let mut stream = pin!(stream);
        let mut timer: Option<(u64, Pin<Box<Sleep>>)> = None;
        std::future::poll_fn(|cx| {
            // The stream first, so an old timer never ends a stream that can continue.
            if stream.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            let Some(part) = WAITING.with(Cell::get) else {
                timer = None;
                return Poll::Pending;
            };
            if timer.as_ref().is_none_or(|(number, _)| *number != part) {
                timer = Some((part, Box::pin(tokio::time::sleep(limit))));
            }
            if let Some((_, sleep)) = &mut timer {
                ready!(sleep.as_mut().poll(cx));
            }
            ::metrics::counter!("walgit_http2_stream_timeout_total").increment(1);
            tracing::warn!(%client, ?limit, "HTTP/2 stream of a client that does not read it ended");
            Poll::Ready(())
        })
        .await;
    };
    WAITING.scope(Cell::new(None), watched).await;
}

/// The body of each response. On HTTP/2, it gives small parts and records which one waits.
struct Parts {
    inner: Body,
    /// The rest of the present chunk.
    rest: Bytes,
    /// The present chunk is the last one.
    last: bool,
    /// Number of parts until now.
    sent: u64,
    /// The clock of `limit_silence`, if the response has one.
    progress: Option<Arc<Progress>>,
}

impl Parts {
    fn wrap(inner: Body, progress: Option<Arc<Progress>>) -> Body {
        Body::new(Self {
            inner,
            rest: Bytes::new(),
            last: false,
            sent: 0,
            progress,
        })
    }
}

impl http_body::Body for Parts {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        let Ok(waiting) = WAITING.try_with(|part| part.replace(None)) else {
            return Pin::new(&mut this.inner).poll_frame(cx);
        };
        // hyper asks again only after the window accepted the part before.
        if let (Some(_), Some(progress)) = (waiting, &this.progress) {
            progress.touch();
        }
        if this.rest.is_empty() {
            let frame = match ready!(Pin::new(&mut this.inner).poll_frame(cx)) {
                Some(Ok(frame)) => frame,
                end => return Poll::Ready(end),
            };
            match frame.into_data() {
                Ok(data) if data.is_empty() => return Poll::Ready(Some(Ok(Frame::data(data)))),
                Ok(data) => this.rest = data,
                Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
            }
            this.last = this.inner.is_end_stream();
        }
        // The last byte alone: hyper keeps it until the window covers all bytes before it.
        // The task thus lives while h2 has blocked data, and its drop can reset the stream.
        let size = PART.min(this.rest.len() - 1).max(1);
        let part = this.rest.split_to(size);
        this.sent += 1;
        WAITING.with(|waiting| waiting.set(Some(this.sent)));
        Poll::Ready(Some(Ok(Frame::data(part))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && (self.last || self.inner.is_end_stream())
    }

    fn size_hint(&self) -> http_body::SizeHint {
        let rest = self.rest.len() as u64;
        let mut hint = self.inner.size_hint();
        if let Some(upper) = hint.upper() {
            hint.set_upper(upper + rest);
        }
        hint.set_lower(hint.lower() + rest);
        hint
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    use http_body::Body as _;
    use http_body_util::{BodyExt, StreamBody};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{sleep, timeout};

    const BOUND: Duration = Duration::from_secs(20);

    fn client() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 1))
    }

    /// The size of each data frame, and `None` for trailers.
    async fn sizes(body: Body) -> Vec<Option<usize>> {
        let mut body = Parts::wrap(body, None);
        let mut sizes = Vec::new();
        while let Some(frame) = body.frame().await {
            sizes.push(frame.unwrap().into_data().ok().map(|data| data.len()));
        }
        sizes
    }

    /// A chunk of 40000 bytes, a chunk of 1 byte, and trailers.
    fn chunks() -> Body {
        let frames = [
            Frame::data(Bytes::from(vec![0; 40_000])),
            Frame::data(Bytes::from_static(b"x")),
            Frame::trailers(axum::http::HeaderMap::new()),
        ];
        Body::new(StreamBody::new(stream::iter(
            frames.map(Ok::<_, Infallible>),
        )))
    }

    #[tokio::test]
    async fn the_last_byte_of_a_chunk_is_a_part_of_its_own() {
        let http2 = WAITING.scope(Cell::new(None), sizes(chunks())).await;
        let parts = [PART, PART, 40_000 - 2 * PART - 1, 1, 1].map(Some);
        assert_eq!(http2, [&parts[..], &[None]].concat());
        let http1 = sizes(chunks()).await;
        assert_eq!(http1, [Some(40_000), Some(1), None], "HTTP/1.1: no change");

        let exact = async {
            let mut body = Parts::wrap(Body::from(vec![0; PART + 2]), None);
            for rest in [2, 1, 0] {
                body.frame().await.unwrap().unwrap();
                assert_eq!(body.size_hint().exact(), Some(rest));
                assert_eq!(body.is_end_stream(), rest == 0);
            }
        };
        WAITING.scope(Cell::new(None), exact).await;
    }

    /// As hyper: takes a part, waits for the window, then asks for the next part.
    async fn pipe(body: Body, window: Duration, done: tokio::sync::oneshot::Sender<usize>) {
        let mut body = Parts::wrap(body, None);
        let mut parts = 0;
        while let Some(part) = body.frame().await {
            part.unwrap();
            parts += 1;
            sleep(window).await;
        }
        let _ = done.send(parts);
    }

    #[tokio::test]
    async fn a_part_without_window_ends_the_stream() {
        let (done, parts) = tokio::sync::oneshot::channel();
        let stream = pipe(Body::from("xx"), Duration::MAX, done);
        let limited = limited(stream, Duration::from_millis(300), client());
        timeout(BOUND, limited).await.expect("the limit");
        assert!(parts.await.is_err(), "the stream is gone");
    }

    /// Each stream needs more time than the limit, but no part waits for that long.
    #[tokio::test]
    async fn a_slow_or_silent_stream_continues() {
        let limit = Duration::from_secs(1);
        let slow = Body::from_stream(stream::iter([Ok::<_, Infallible>("x"); 10]));
        let silent = Body::from_stream(stream::unfold(0, |n| async move {
            if n == 2 {
                return None;
            }
            sleep(Duration::from_secs(2) * n).await;
            Some((Ok::<_, Infallible>("x"), n + 1))
        }));
        for (body, window, expected) in [(slow, 200, 10), (silent, 0, 2)] {
            let (done, parts) = tokio::sync::oneshot::channel();
            let stream = pipe(body, Duration::from_millis(window), done);
            limited(stream, limit, client()).await;
            assert_eq!(parts.await, Ok(expected), "window after {window} ms");
        }
    }

    #[tokio::test]
    async fn zero_and_the_maximum_are_no_limit() {
        for limit in [Duration::ZERO, Duration::MAX] {
            let (done, _parts) = tokio::sync::oneshot::channel();
            let stream = pipe(Body::from("xx"), Duration::MAX, done);
            let ended = timeout(Duration::from_secs(1), limited(stream, limit, client())).await;
            assert!(ended.is_err(), "{limit:?}: the stream waits");
        }
    }

    #[tokio::test]
    async fn the_loop_waits_for_a_request_and_gives_the_address() {
        for connect_info in [true, false] {
            let (entered, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let handler = move |request: Request<Body>| async move {
                entered.send(()).unwrap();
                sleep(Duration::from_secs(1)).await;
                let address = request.extensions().get::<ConnectInfo<SocketAddr>>();
                address.is_some().to_string()
            };
            let app = Router::new().route("/", axum::routing::get(handler));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let signal = async move {
                let _ = stopped.await;
            };
            let limit = Duration::ZERO;
            let server = tokio::spawn(serve_connections(
                listener,
                app,
                connect_info,
                limit,
                signal,
            ));

            let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
            let request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
            client.write_all(request).await.unwrap();
            requests.recv().await.unwrap();
            stop.send(()).unwrap();
            sleep(Duration::from_millis(300)).await;
            assert!(!server.is_finished(), "a request is open");

            let mut answer = String::new();
            let read = timeout(BOUND, client.read_to_string(&mut answer)).await;
            read.expect("the end of the connection").unwrap();
            assert!(answer.ends_with(&connect_info.to_string()), "{answer}");
            timeout(BOUND, server).await.expect("the end").unwrap();
        }
    }
}
