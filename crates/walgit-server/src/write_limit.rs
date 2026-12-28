//! A limit for a blocked write (`server.request_timeout`). A client that does not read fills
//! the buffers of its socket, and hyper then waits without an end. This type is below TLS,
//! so it covers HTTP/1.1, HTTP/2 and TLS. An idle connection has no blocked write.

use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Sleep;

pub struct WriteLimit {
    stream: TcpStream,
    /// 0 = no limit.
    limit: Duration,
    /// Runs while the socket accepts no byte.
    blocked: Option<Pin<Box<Sleep>>>,
    ended: bool,
}

fn ended() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "the client read nothing for server.request_timeout",
    )
}

impl WriteLimit {
    pub(crate) fn new(stream: TcpStream, limit: Duration) -> Self {
        Self {
            stream,
            limit,
            blocked: None,
            ended: false,
        }
    }

    pub(crate) fn tcp(&self) -> &TcpStream {
        &self.stream
    }

    /// The result of a write after the limit. The socket had its try first, so an old timer
    /// never ends a write that succeeds.
    fn limited(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.blocked = None;
            return written;
        }
        if self.limit.is_zero() {
            return Poll::Pending;
        }
        let limit = self.limit;
        let timer = self
            .blocked
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        ready!(timer.as_mut().poll(cx));
        self.ended = true;
        // A reset: after a normal close, the kernel keeps the unsent bytes for this client.
        if let Err(error) = self.stream.set_zero_linger() {
            tracing::debug!(%error, "failed to set the reset");
        }
        ::metrics::counter!("walgit_http_write_timeout_total").increment(1);
        let client = self.stream.peer_addr().ok();
        tracing::warn!(
            ?client,
            ?limit,
            "connection of a client that does not read ended"
        );
        Poll::Ready(Err(ended()))
    }
}

impl AsyncRead for WriteLimit {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for WriteLimit {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.ended {
            return Poll::Ready(Err(ended()));
        }
        let written = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.limited(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.ended {
            return Poll::Ready(Err(ended()));
        }
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.limited(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    /// Always ready for a socket, so it says nothing about a blocked write.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.ended {
            return Poll::Ready(Err(ended()));
        }
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpSocket;
    use tokio::time::{sleep, timeout};

    const BOUND: Duration = Duration::from_secs(20);
    const PART: usize = 64 * 1024;
    /// More than the two socket buffers of [`pair`].
    const SIZE: usize = 32 * PART;

    async fn pair(limit: Duration) -> (WriteLimit, TcpStream) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(64 * 1024).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let client = TcpSocket::new_v4().unwrap();
        client.set_recv_buffer_size(64 * 1024).unwrap();
        let client = client.connect(listener.local_addr().unwrap());
        let (client, server) = tokio::join!(client, listener.accept());
        (WriteLimit::new(server.unwrap().0, limit), client.unwrap())
    }

    #[tokio::test]
    async fn a_blocked_write_ends_the_connection() {
        let (mut server, client) = pair(Duration::from_millis(300)).await;
        let data = vec![0; SIZE];
        let written = timeout(BOUND, server.write_all(&data)).await;
        let error = written.expect("the limit").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(server.write(b"x").await.is_err(), "write after the limit");
        assert!(server.flush().await.is_err(), "flush after the limit");

        drop(server);
        let reset = async {
            loop {
                if let Some(error) = client.take_error().unwrap() {
                    return error.kind();
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        let kind = timeout(BOUND, reset).await.expect("a reset");
        assert_eq!(kind, io::ErrorKind::ConnectionReset);
    }

    /// The transfer needs about 3 s, which is longer than the limit.
    #[tokio::test]
    async fn a_slow_reader_gets_all_bytes() {
        let (mut server, mut client) = pair(Duration::from_secs(1)).await;
        let write = async move { server.write_all(&vec![0; SIZE]).await };
        let read = async {
            let mut part = vec![0; PART];
            for _ in 0..SIZE / PART {
                sleep(Duration::from_millis(100)).await;
                client.read_exact(&mut part).await.unwrap();
            }
        };
        let (written, ()) = tokio::join!(write, read);
        written.unwrap();
    }

    /// The client reads all bytes after a blocked write, and the next write comes after the
    /// end of the timer.
    #[tokio::test]
    async fn an_old_timer_does_not_end_a_good_write() {
        let (mut server, mut client) = pair(Duration::from_secs(1)).await;
        let data = vec![0; PART];
        let mut sent = 0;
        while let Ok(written) = timeout(Duration::from_millis(100), server.write(&data)).await {
            sent += written.unwrap();
        }
        client.read_exact(&mut vec![0; sent]).await.unwrap();
        server.blocked.as_mut().expect("a blocked write").await;
        assert_eq!(server.write(b"x").await.unwrap(), 1);
        assert!(server.blocked.is_none(), "the timer is removed");
    }

    #[tokio::test]
    async fn zero_and_the_maximum_are_no_limit() {
        for limit in [Duration::ZERO, Duration::MAX] {
            let (mut server, _client) = pair(limit).await;
            let data = vec![0; SIZE];
            let written = timeout(Duration::from_secs(1), server.write_all(&data)).await;
            assert!(written.is_err(), "{limit:?}: the write waits");
        }
    }
}
