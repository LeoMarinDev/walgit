//! Limits for an S3 service that accepts a request and then does nothing.
//!
//! The SDK has no limit for the wait for an answer, and its limits for an
//! attempt would also end a slow upload that makes progress. This client
//! limits the time without progress: no piece of the request body taken, no
//! head of the response and no piece of the response body.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use aws_smithy_http_client::{Builder, Connector, ConnectorBuilder, proxy::ProxyConfig, tls};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::connector_metadata::ConnectorMetadata;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use parking_lot::Mutex;
use tokio::time::{Instant, Sleep};

/// A larger request body gets `Limits::long_silence`.
const SMALL_BODY: u64 = 1024 * 1024;
/// The HTTP client takes one frame at a time, and a part is one frame of up to
/// `store.multipart_part_size`. Smaller pieces make its progress visible.
const PIECE: usize = 64 * 1024;

/// The longest time without progress of one attempt.
#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    pub(super) silence: Duration,
    /// The service works before it answers, or the kernel still sends the body.
    pub(super) long_silence: Duration,
}

/// Three attempts of 30 s let the heartbeat after a failed one end before
/// `packs.lease_ttl`. A copy of 1 GiB needs 3.6 MB/s to answer in 5 min.
pub(super) const LIMITS: Limits = Limits {
    silence: Duration::from_secs(30),
    long_silence: Duration::from_mins(5),
};

impl Limits {
    fn of(self, request: &HttpRequest) -> Duration {
        // A body with a checksum at its end can have no known length, but it has the header.
        let len = request.body().content_length().or_else(|| {
            let header = request.headers().get("content-length")?;
            header.parse().ok()
        });
        let large = len.is_none_or(|len| len > SMALL_BODY);
        let copy = request.headers().get("x-amz-copy-source").is_some();
        let complete = request.method() == "POST" && request.uri().contains("uploadId=");
        if large || copy || complete {
            self.long_silence
        } else {
            self.silence
        }
    }
}

/// The default connector of the SDK: rustls and the proxy of the environment.
fn connector(
    settings: Option<&HttpConnectorSettings>,
    components: Option<&RuntimeComponents>,
) -> Connector {
    let mut builder = ConnectorBuilder::default().tls_provider(tls::Provider::Rustls(
        tls::rustls_provider::CryptoMode::AwsLc,
    ));
    builder.set_connector_settings(settings.cloned());
    if let Some(components) = components {
        builder.set_sleep_impl(components.sleep_impl());
    }
    builder.set_proxy_config(Some(ProxyConfig::from_env()));
    builder.build()
}

pub(super) fn client(limits: Limits) -> SilenceClient {
    // Loads the certificates of the system now and not in the first request.
    drop(connector(None, None));
    SilenceClient {
        inner: Builder::new().build_with_connector_fn(connector),
        limits,
    }
}

#[derive(Debug)]
pub(super) struct SilenceClient {
    inner: SharedHttpClient,
    limits: Limits,
}

impl HttpClient for SilenceClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(SilenceConnector {
            inner: self.inner.http_connector(settings, components),
            limits: self.limits,
        })
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        self.inner.connector_metadata()
    }
}

#[derive(Debug)]
struct SilenceConnector {
    inner: SharedHttpConnector,
    limits: Limits,
}

impl HttpConnector for SilenceConnector {
    fn call(&self, mut request: HttpRequest) -> HttpConnectorFuture {
        let limit = self.limits.of(&request);
        let progress = Arc::new(Mutex::new(Instant::now()));
        if request.body().content_length() != Some(0) {
            let pieces = Pieces {
                inner: request.take_body(),
                rest: Bytes::new(),
                progress: progress.clone(),
            };
            *request.body_mut() = SdkBody::from_body_1_x(pieces);
        }
        let answer = self.inner.call(request);
        HttpConnectorFuture::new(async move {
            tokio::pin!(answer);
            loop {
                let end = *progress.lock() + limit;
                if let Ok(result) = tokio::time::timeout_at(end, &mut answer).await {
                    return result.map(|mut response| {
                        let inner = response.take_body();
                        *response.body_mut() = SdkBody::from_body_1_x(Answer {
                            inner,
                            limit,
                            timer: Box::pin(tokio::time::sleep(limit)),
                        });
                        response
                    });
                }
                if *progress.lock() + limit <= Instant::now() {
                    return Err(ConnectorError::timeout(silent(limit)));
                }
            }
        })
    }
}

fn silent(limit: Duration) -> BoxError {
    format!("no progress for {limit:?}").into()
}

/// A request body in pieces of at most [`PIECE`] that records when a piece goes out.
struct Pieces {
    inner: SdkBody,
    rest: Bytes,
    progress: Arc<Mutex<Instant>>,
}

impl Body for Pieces {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        if self.rest.is_empty() {
            match ready!(Pin::new(&mut self.inner).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => self.rest = data,
                    Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
                },
                end => return Poll::Ready(end),
            }
        }
        *self.progress.lock() = Instant::now();
        let len = self.rest.len().min(PIECE);
        let piece = self.rest.split_to(len);
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let rest = self.rest.len() as u64;
        let inner = self.inner.size_hint();
        let mut hint = SizeHint::new();
        hint.set_lower(inner.lower() + rest);
        if let Some(upper) = inner.upper() {
            hint.set_upper(upper + rest);
        }
        hint
    }
}

/// A response body that ends with an error after `limit` without a frame.
struct Answer {
    inner: SdkBody,
    limit: Duration,
    timer: Pin<Box<Sleep>>,
}

impl Body for Answer {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        // The data comes first: a late poll must not refuse a frame that is there.
        if let Poll::Ready(frame) = Pin::new(&mut self.inner).poll_frame(cx) {
            let end = Instant::now() + self.limit;
            self.timer.as_mut().reset(end);
            return Poll::Ready(frame);
        }
        ready!(self.timer.as_mut().poll(cx));
        Poll::Ready(Some(Err(silent(self.limit))))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_runtime_api::client::orchestrator::HttpResponse;

    const SHORT: Limits = Limits {
        silence: Duration::from_millis(300),
        long_silence: Duration::from_millis(300),
    };

    /// Takes the body with `pause` after each frame, then answers or stays silent.
    #[derive(Debug)]
    struct Reader {
        pause: Duration,
        answers: bool,
    }

    impl HttpConnector for Reader {
        fn call(&self, mut request: HttpRequest) -> HttpConnectorFuture {
            let (pause, answers) = (self.pause, self.answers);
            HttpConnectorFuture::new(async move {
                let mut body = request.take_body();
                while let Some(frame) =
                    std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
                {
                    assert!(frame.unwrap().into_data().unwrap().len() <= PIECE);
                    tokio::time::sleep(pause).await;
                }
                if !answers {
                    std::future::pending::<()>().await;
                }
                Ok(HttpResponse::new(200.try_into().unwrap(), SdkBody::empty()))
            })
        }
    }

    async fn send(reader: Reader) -> Result<HttpResponse, ConnectorError> {
        let connector = SilenceConnector {
            inner: SharedHttpConnector::new(reader),
            limits: SHORT,
        };
        let request = HttpRequest::new(SdkBody::from(vec![0u8; 16 * PIECE]));
        tokio::time::timeout(Duration::from_secs(20), connector.call(request))
            .await
            .expect("the request has no limit")
    }

    #[tokio::test]
    async fn a_slow_upload_continues() {
        let pause = Duration::from_millis(50);
        assert!(
            send(Reader {
                pause,
                answers: true
            })
            .await
            .is_ok()
        );
    }

    #[tokio::test]
    async fn silence_after_the_last_byte_ends_the_request() {
        let pause = Duration::ZERO;
        let error = send(Reader {
            pause,
            answers: false,
        })
        .await
        .unwrap_err();
        assert!(error.is_timeout(), "{error:?}");
    }

    #[test]
    fn long_work_gets_the_long_limit() {
        let limit = |method: &str, uri: &str, header: Option<&'static str>, len: usize| {
            let mut request = HttpRequest::new(SdkBody::from(vec![0u8; len]));
            request.set_method(method).unwrap();
            request.set_uri(uri).unwrap();
            if let Some(name) = header {
                request.headers_mut().insert(name, "b/k");
            }
            LIMITS.of(&request)
        };
        let small = usize::try_from(SMALL_BODY).unwrap();
        let (short, long) = (LIMITS.silence, LIMITS.long_silence);
        assert_eq!(limit("PUT", "http://s/b/k", None, small), short);
        assert_eq!(limit("PUT", "http://s/b/k", None, small + 1), long);
        assert_eq!(limit("DELETE", "http://s/b/k?uploadId=1", None, 0), short);
        assert_eq!(limit("POST", "http://s/b/k?uploads", None, 0), short);
        assert_eq!(limit("POST", "http://s/b/k?uploadId=1", None, 9), long);
        let copy = Some("x-amz-copy-source");
        assert_eq!(limit("PUT", "http://s/b/k?uploadId=1", copy, 0), long);
    }

    /// Gives one byte each 100 ms.
    struct SlowBody {
        left: u32,
        timer: Pin<Box<Sleep>>,
    }

    impl Body for SlowBody {
        type Data = Bytes;
        type Error = BoxError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
            ready!(self.timer.as_mut().poll(cx));
            if self.left == 0 {
                return Poll::Ready(None);
            }
            self.left -= 1;
            let next = Instant::now() + Duration::from_millis(100);
            self.timer.as_mut().reset(next);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"x")))))
        }
    }

    #[tokio::test]
    async fn a_slow_answer_continues() {
        let limit = Duration::from_secs(1);
        let slow = SlowBody {
            left: 15,
            timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
        };
        let mut answer = Answer {
            inner: SdkBody::from_body_1_x(slow),
            limit,
            timer: Box::pin(tokio::time::sleep(limit)),
        };
        let mut frames = 0;
        while let Some(frame) =
            std::future::poll_fn(|cx| Pin::new(&mut answer).poll_frame(cx)).await
        {
            frame.unwrap();
            frames += 1;
        }
        assert_eq!(frames, 15);
    }
}
