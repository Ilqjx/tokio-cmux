use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A matched connection: replays the sniffed bytes first, then reads
/// straight from the underlying IO. Writes pass through untouched.
///
/// The Go pain point ("a failed TLS type assertion drops
/// `http.Request.TLS`") is solved here by [`MuxConn::into_parts`], which
/// hands back the underlying IO with its concrete type intact.
#[derive(Debug)]
pub struct MuxConn<IO> {
    replay: Bytes,
    io: IO,
}

impl<IO> MuxConn<IO> {
    // No callers yet outside `#[cfg(test)]`: the real construction site is
    // the per-connection match loop wired up in Task 16 (CMux::serve),
    // which builds a `MuxConn` from the sniff buffer and the winning
    // matcher's IO. Without `allow(dead_code)` here,
    // `cargo clippy --all-targets -- -D warnings` fails on this module in
    // isolation (same situation as error.rs's helpers). Remove this
    // attribute once that task lands.
    #[allow(dead_code)]
    pub(crate) fn new(replay: Bytes, io: IO) -> Self {
        MuxConn { replay, io }
    }

    /// Borrow the underlying IO.
    pub fn get_ref(&self) -> &IO {
        &self.io
    }

    /// Mutably borrow the underlying IO.
    pub fn get_mut(&mut self) -> &mut IO {
        &mut self.io
    }

    /// Unwrap into the not-yet-replayed sniff bytes and the underlying IO.
    pub fn into_parts(self) -> (Bytes, IO) {
        (self.replay, self.io)
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for MuxConn<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.replay.is_empty() {
            let n = self.replay.len().min(buf.remaining());
            buf.put_slice(&self.replay[..n]);
            self.replay.advance(n);
            // Intentional partial fill: return the replay bytes and let the
            // caller poll again. Do NOT chain into `self.io.poll_read` to top
            // up `buf` in the same call -- mixing the two sources is exactly
            // what surfaces a spurious EOF at the replay boundary.
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for MuxConn<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

/// Required by tonic's `serve_with_incoming` bound; forwards connect_info
/// when `IO: Connected` (design doc §6).
#[cfg(feature = "tonic")]
impl<IO: tonic::transport::server::Connected> tonic::transport::server::Connected for MuxConn<IO> {
    type ConnectInfo = IO::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Drain replay first, then pass through to the underlying IO; the
    /// replay boundary must not surface a spurious EOF (the single-test
    /// version of the bug Go's TestRead fixed).
    #[tokio::test]
    async fn read_replay_then_io_no_false_eof() {
        let (mut far, near) = tokio::io::duplex(64);
        far.write_all(b" world").await.unwrap();
        drop(far); // underlying IO then EOFs

        let mut conn = MuxConn::new(Bytes::from_static(b"hello"), near);
        // Small target buffer: replay drained in two reads.
        let mut buf = [0u8; 3];
        assert_eq!(conn.read(&mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"hel");
        assert_eq!(conn.read(&mut buf).await.unwrap(), 2);
        assert_eq!(&buf[..2], b"lo");
        // Replay drained, switch to underlying IO -- must NOT report EOF here.
        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b" world");
    }

    #[tokio::test]
    async fn write_passthrough() {
        let (mut far, near) = tokio::io::duplex(64);
        let mut conn = MuxConn::new(Bytes::new(), near);
        conn.write_all(b"ping").await.unwrap();
        conn.flush().await.unwrap();
        let mut buf = [0u8; 4];
        far.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
    }

    #[tokio::test]
    async fn into_parts_returns_unread_replay() {
        let (_far, near) = tokio::io::duplex(64);
        let mut conn = MuxConn::new(Bytes::from_static(b"abcdef"), near);
        let mut buf = [0u8; 2];
        conn.read_exact(&mut buf).await.unwrap();
        let (replay, _io) = conn.into_parts();
        assert_eq!(&replay[..], b"cdef");
        // get_ref/get_mut availability smoke test.
        let (_far2, near2) = tokio::io::duplex(8);
        let mut conn = MuxConn::new(Bytes::new(), near2);
        let _: &tokio::io::DuplexStream = conn.get_ref();
        let _: &mut tokio::io::DuplexStream = conn.get_mut();
    }
}
