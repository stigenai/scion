//! A hard limit on the age of a connection.
//!
//! At the lifetime the server sends GOAWAY (tonic `max_connection_age`) and calls in flight
//! finish. A client that keeps its HTTP/2 window at zero holds a stream for ever, because hyper
//! does not poll the body while a chunk waits for send capacity. [`Aged`] is the backstop: it
//! closes only a connection that is still open at the hard limit. Every read, write, flush and
//! shutdown then fails, so the connection drops with its streams.
//!
//! A shutdown before the hard limit closes the write side. It then discards the client bytes
//! until the client closes, a read fails or [`LINGER`] ends. A close with unread bytes resets the
//! connection, and the client loses the end of the response.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use crate::reason;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Sleep, sleep};
use tonic::transport::server::Connected;

/// An IO stream that fails after a fixed age. The failure counts once in
/// `scion_rejected_requests_total{reason="connection_age"}`.
pub struct Aged<T> {
    io: T,
    timer: Option<Pin<Box<Sleep>>>,
    counted: bool,
    linger: Option<Pin<Box<Sleep>>>,
}

/// The longest wait for the client after the server closes its write side.
const LINGER: Duration = Duration::from_secs(1);

impl<T> Aged<T> {
    /// `None` sets no limit.
    pub fn new(io: T, age: Option<Duration>) -> Self {
        Self {
            io,
            timer: age.map(|a| Box::pin(sleep(a))),
            counted: false,
            linger: None,
        }
    }

    fn check(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(timer) = self.timer.as_mut() else {
            return Poll::Pending;
        };
        ready!(timer.as_mut().poll(cx));
        if !std::mem::replace(&mut self.counted, true) {
            crate::metrics().reject(reason::CONNECTION_AGE);
        }
        Poll::Ready(())
    }
}

/// The age at which a connection closes: the stream lifetime plus a grace.
/// The grace is the longer of two values: the request timeout, and 30s (but not more than the
/// lifetime). If a request timeout is set, a unary call that starts before the lifetime ends
/// finishes in the grace. With no request timeout (`None`), the grace is 30s and a longer
/// call is cut off.
pub fn hard_age(lifetime: Duration, request_timeout: Option<Duration>) -> Duration {
    lifetime
        + lifetime
            .min(Duration::from_secs(30))
            .max(request_timeout.unwrap_or_default())
}

fn expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "connection reached its maximum age")
}

impl<T: AsyncRead + Unpin> AsyncRead for Aged<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if self.check(cx).is_ready() {
            return Poll::Ready(Err(expired()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Aged<T> {
    // Writes check the age too. hyper and h2 can stop reading (a full write buffer, a pending
    // PONG, a closing state), so a check on reads alone would not end such a connection.
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if self.check(cx).is_ready() {
            return Poll::Ready(Err(expired()));
        }
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.check(cx).is_ready() {
            return Poll::Ready(Err(expired()));
        }
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        // The age check stops when the linger starts, so a clean close never counts as expired.
        if this.linger.is_none() {
            if this.check(cx).is_ready() {
                return Poll::Ready(Err(expired()));
            }
            ready!(Pin::new(&mut this.io).poll_shutdown(cx))?;
        }
        let linger = this.linger.get_or_insert_with(|| Box::pin(sleep(LINGER)));
        let mut scratch = [0u8; 1024];
        loop {
            if linger.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Ok(()));
            }
            let mut buf = ReadBuf::new(&mut scratch);
            match ready!(Pin::new(&mut this.io).poll_read(cx, &mut buf)) {
                Ok(()) if !buf.filled().is_empty() => {}
                _ => return Poll::Ready(Ok(())),
            }
        }
    }
}

impl<T: Connected> Connected for Aged<T> {
    type ConnectInfo = T::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}

#[cfg(test)]
#[allow(clippy::await_holding_lock)] // each test runs on its own current-thread runtime
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// The tests that expire a connection share one global counter, so they run one at a time.
    static EXPIRES: Mutex<()> = Mutex::new(());
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test(start_paused = true)]
    async fn io_works_until_the_age_and_fails_after_it() {
        let _one = EXPIRES.lock().unwrap_or_else(|e| e.into_inner());
        let (a, mut b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, Some(Duration::from_secs(10)));
        b.write_all(b"hi").await.expect("write");
        let mut buf = [0u8; 2];
        aged.read_exact(&mut buf).await.expect("read before the age");
        tokio::time::sleep(Duration::from_secs(11)).await;
        let read = aged.read(&mut buf).await.expect_err("read after the age");
        assert_eq!(read.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn the_grace_is_the_longer_of_30s_and_the_request_timeout() {
        let s = Duration::from_secs;
        assert_eq!(hard_age(s(3600), Some(s(60))), s(3660));
        assert_eq!(hard_age(s(3600), Some(s(10))), s(3630));
        assert_eq!(hard_age(s(3600), None), s(3630));
        assert_eq!(hard_age(s(5), Some(s(1))), s(10));
    }

    #[tokio::test(start_paused = true)]
    async fn pending_write_and_flush_fail_after_the_age() {
        let _one = EXPIRES.lock().unwrap_or_else(|e| e.into_inner());
        let (a, _b) = tokio::io::duplex(1);
        let mut aged = Aged::new(a, Some(Duration::from_secs(10)));
        aged.write_all(b"x").await.expect("fills the pipe");
        let write = aged.write_all(b"y").await.expect_err("write after the age");
        assert_eq!(write.kind(), io::ErrorKind::TimedOut);
        let flush = aged.flush().await.expect_err("flush after the age");
        assert_eq!(flush.kind(), io::ErrorKind::TimedOut);
        let shutdown = aged.shutdown().await.expect_err("shutdown after the age");
        assert_eq!(shutdown.kind(), io::ErrorKind::TimedOut);
    }

    fn count() -> u64 {
        crate::metrics()
            .rejected
            .get_or_create(&crate::metrics::ReasonLabels {
                reason: reason::CONNECTION_AGE.to_owned(),
            })
            .get()
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_returns_at_once_when_the_peer_has_closed() {
        let (a, b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, None);
        drop(b);
        let start = tokio::time::Instant::now();
        aged.shutdown().await.expect("shutdown");
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_waits_no_longer_than_the_linger_for_a_peer_that_stays() {
        let (a, mut b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, None);
        let start = tokio::time::Instant::now();
        let mut buf = [0u8; 1];
        let (shutdown, (read, end_seen)) =
            tokio::join!(aged.shutdown(), async { (b.read(&mut buf).await, start.elapsed()) });
        shutdown.expect("shutdown");
        assert_eq!(read.expect("peer read"), 0);
        assert_eq!(end_seen, Duration::ZERO, "the write side closes before the wait");
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    /// The peer never stops, so this test needs the real clock.
    #[tokio::test]
    async fn shutdown_ends_for_a_peer_that_keeps_sending() {
        let (a, mut b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, None);
        let peer = tokio::spawn(async move { while b.write_all(&[0u8; 64]).await.is_ok() {} });
        tokio::time::timeout(Duration::from_secs(30), aged.shutdown())
            .await
            .expect("the linger ends")
            .expect("shutdown");
        drop(aged);
        peer.await.expect("peer");
    }

    #[tokio::test(start_paused = true)]
    async fn a_linger_that_crosses_the_age_is_not_an_expiry() {
        let _one = EXPIRES.lock().unwrap_or_else(|e| e.into_inner());
        let before = count();
        let (a, _b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, Some(Duration::from_secs(10)));
        tokio::time::sleep(Duration::from_millis(9500)).await;
        aged.shutdown().await.expect("a close that starts before the age");
        assert_eq!(count(), before);
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_counts_the_connection_once() {
        let _one = EXPIRES.lock().unwrap_or_else(|e| e.into_inner());
        let before = count();
        let (a, _b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, Some(Duration::from_secs(1)));
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut buf = [0u8; 1];
        aged.read(&mut buf).await.expect_err("read");
        aged.write_all(b"x").await.expect_err("write");
        aged.flush().await.expect_err("flush");
        assert_eq!(count(), before + 1);
    }

    /// The client has sent bytes that the server did not read. A close at once resets the
    /// connection and drops the unsent end of the response.
    #[tokio::test]
    async fn shutdown_delivers_the_last_bytes_when_input_is_unread() {
        const LEN: usize = 512 << 10;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(4096).expect("receive buffer");
        let mut client = socket
            .connect(listener.local_addr().expect("addr"))
            .await
            .expect("connect");
        let (io, _) = listener.accept().await.expect("accept");
        // More than one read of the discard buffer.
        client.write_all(&[0u8; 8192]).await.expect("client write");
        let server = tokio::spawn(async move {
            let mut aged = Aged::new(io, None);
            aged.write_all(&vec![7u8; LEN]).await.expect("response");
            aged.shutdown().await.expect("shutdown");
        });
        let mut got = Vec::new();
        client.read_to_end(&mut got).await.expect("a clean end, not a reset");
        assert_eq!(got.len(), LEN);
        drop(client);
        server.await.expect("server");
    }

    #[tokio::test(start_paused = true)]
    async fn no_age_never_expires() {
        let (a, mut b) = tokio::io::duplex(64);
        let mut aged = Aged::new(a, None);
        tokio::time::sleep(Duration::from_secs(100_000)).await;
        aged.write_all(b"hi").await.expect("write");
        let mut buf = [0u8; 2];
        b.read_exact(&mut buf).await.expect("peer reads");
    }
}
