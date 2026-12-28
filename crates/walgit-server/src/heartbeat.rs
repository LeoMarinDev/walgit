//! The heartbeat of a push. After the upload, the server indexes, checks and publishes the
//! pack without output. An empty packet on band 1 keeps the connection in use for this time;
//! `git receive-pack` does the same (`receive.keepAlive`), and the client shows nothing.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::oneshot;

const HEARTBEAT: &[u8] = b"0005\x01";

#[derive(Clone, Copy)]
pub(crate) struct Pace {
    every: Duration,
    /// Then the heartbeat ends, so that `server.request_timeout` can end a check that hangs.
    limit: Duration,
}

pub(crate) const PACE: Pace = Pace {
    every: Duration::from_secs(5),
    limit: Duration::from_hours(24),
};

/// A reader that drops its sender at the end of its input, at an error or at its own drop.
pub(crate) struct UploadEnd<R> {
    inner: R,
    open: Option<oneshot::Sender<()>>,
}

impl<R> UploadEnd<R> {
    pub(crate) fn new(inner: R) -> (Self, oneshot::Receiver<()>) {
        let (open, ended) = oneshot::channel();
        let open = Some(open);
        (Self { inner, open }, ended)
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for UploadEnd<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let (before, space) = (buf.filled().len(), buf.remaining());
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        let ended = match &result {
            Poll::Pending => false,
            Poll::Ready(Ok(())) => space > 0 && buf.filled().len() == before,
            Poll::Ready(Err(_)) => true,
        };
        if ended {
            self.open = None;
        }
        result
    }
}

/// Run `work`, and send heartbeats to `writer` from the end of the upload to the end of `work`.
pub(crate) async fn with_heartbeat<W: AsyncWrite + Unpin, T>(
    writer: &mut W,
    upload: oneshot::Receiver<()>,
    pace: Pace,
    work: impl Future<Output = T>,
) -> T {
    let (running, done) = oneshot::channel();
    let work = async move {
        let result = work.await;
        drop(running);
        result
    };
    tokio::join!(work, beats(writer, upload, done, pace)).0
}

/// The end of the work counts only between two packets: a part of a packet would make the
/// report unreadable.
async fn beats<W: AsyncWrite + Unpin>(
    writer: &mut W,
    upload: oneshot::Receiver<()>,
    mut done: oneshot::Receiver<()>,
    pace: Pace,
) {
    // The drop of a sender is the signal, so each result is an error.
    tokio::select! {
        _ = upload => {}
        _ = &mut done => return,
    }
    let start = Instant::now();
    while start.elapsed() < pace.limit {
        if tokio::time::timeout(pace.every, &mut done).await.is_ok() {
            return;
        }
        if writer.write_all(HEARTBEAT).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::sync::oneshot::error::TryRecvError;
    use tokio::time::{sleep, timeout};

    const BOUND: Duration = Duration::from_secs(10);
    const SHORT: Pace = Pace {
        every: Duration::from_millis(50),
        limit: Duration::from_millis(200),
    };

    fn has_ended(upload: &mut oneshot::Receiver<()>) -> bool {
        upload.try_recv() != Err(TryRecvError::Empty)
    }

    #[tokio::test]
    async fn the_upload_ends_at_its_end_at_an_error_or_at_its_drop() {
        let mut part = [0; 2];
        let (mut reader, mut upload) = UploadEnd::new(&b"ab"[..]);
        reader.read_exact(&mut part).await.unwrap();
        assert_eq!(reader.read(&mut []).await.unwrap(), 0);
        assert!(
            !has_ended(&mut upload),
            "a read without space is not the end"
        );
        assert_eq!(reader.read(&mut part).await.unwrap(), 0);
        assert!(has_ended(&mut upload), "end");

        let broken = futures::stream::iter([Err::<bytes::Bytes, _>(io::Error::other("broken"))]);
        let (mut reader, mut upload) = UploadEnd::new(tokio_util::io::StreamReader::new(broken));
        assert!(reader.read(&mut part).await.is_err());
        assert!(has_ended(&mut upload), "error");

        let (reader, mut upload) = UploadEnd::new(&b"ab"[..]);
        drop(reader);
        assert!(has_ended(&mut upload), "drop");
    }

    #[tokio::test]
    async fn the_heartbeat_starts_after_the_upload_and_ends_with_the_work() {
        let mut out = Vec::new();
        let (open, upload) = oneshot::channel();
        let run = with_heartbeat(&mut out, upload, SHORT, sleep(SHORT.limit));
        timeout(BOUND, run).await.expect("the end of the work");
        assert!(out.is_empty(), "the upload is open");
        drop(open);

        let (_, upload) = oneshot::channel();
        with_heartbeat(&mut out, upload, SHORT, sleep(SHORT.limit)).await;
        assert!(out.starts_with(HEARTBEAT));

        let (_, upload) = oneshot::channel();
        let run = with_heartbeat(&mut out, upload, PACE, async { 7 });
        assert_eq!(
            timeout(BOUND, run).await,
            Ok(7),
            "no wait for the next packet"
        );
    }

    #[tokio::test]
    async fn the_heartbeat_has_a_limit() {
        let mut out = Vec::new();
        let (_, upload) = oneshot::channel();
        with_heartbeat(&mut out, upload, SHORT, sleep(SHORT.limit * 5)).await;
        let count = out.len() / HEARTBEAT.len();
        assert!((1..=4).contains(&count), "{count}");
    }

    /// The pipe holds 3 bytes, so the work ends in the middle of a packet.
    #[tokio::test]
    async fn a_heartbeat_is_never_cut() {
        let (mut writer, mut client) = tokio::io::duplex(3);
        let (_, upload) = oneshot::channel();
        let server = async move {
            with_heartbeat(&mut writer, upload, SHORT, sleep(SHORT.every * 2)).await;
        };
        let read = async {
            sleep(SHORT.every * 6).await;
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            bytes
        };
        let ((), bytes) = timeout(BOUND, async { tokio::join!(server, read) })
            .await
            .expect("the end of the response");
        assert_eq!(bytes, HEARTBEAT);
    }

    /// The client is gone, so the first packet fails during the work.
    #[tokio::test]
    async fn a_write_error_does_not_stop_the_work() {
        let (mut writer, client) = tokio::io::duplex(64);
        drop(client);
        let (_, upload) = oneshot::channel();
        let work = async {
            sleep(SHORT.every * 3).await;
            7
        };
        let run = with_heartbeat(&mut writer, upload, SHORT, work);
        assert_eq!(timeout(BOUND, run).await, Ok(7));
    }
}
