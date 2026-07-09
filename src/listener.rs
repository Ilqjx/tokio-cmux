use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::stream::{FusedStream, Stream};
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::conn::MuxConn;
use crate::error::server_closed_err;

/// Virtual listener for one route. Obtain from
/// [`CMux::route`](crate::CMux::route).
///
/// Implements `Stream<Item = io::Result<MuxConn<IO>>>`, so it can be fed
/// straight to tonic's `serve_with_incoming` / hyper / axum; it also
/// offers an [`accept`]-style API. After the mux closes: `accept()`
/// returns an `io::Error` carrying [`ServerClosed`](crate::ServerClosed);
/// as a Stream it terminates.
///
/// Draining is lazy: after close, queued connections are closed on the
/// **next** `accept()`/poll; if you neither poll nor drop the listener
/// after close, the queued sockets stay open.
///
/// [`accept`]: MuxListener::accept
pub struct MuxListener<IO> {
    rx: mpsc::Receiver<MuxConn<IO>>,
    // Single cancellation path shared by `accept` and `poll_next`. The token is
    // level-triggered, so this owned future is safe to poll repeatedly after it
    // has already resolved (see `WaitForCancellationFutureOwned::poll`).
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    // Latched once `poll_next` has returned `None`, backing `FusedStream`.
    terminated: bool,
}

impl<IO> MuxListener<IO> {
    // The real construction site is `CMux::route`.
    pub(crate) fn new(rx: mpsc::Receiver<MuxConn<IO>>, cancel: CancellationToken) -> Self {
        let cancelled = Box::pin(cancel.cancelled_owned());
        MuxListener {
            rx,
            cancelled,
            terminated: false,
        }
    }

    /// Accept the next matched connection.
    pub async fn accept(&mut self) -> io::Result<MuxConn<IO>> {
        tokio::select! {
            biased;
            _ = self.cancelled.as_mut() => {
                self.drain();
                Err(server_closed_err())
            }
            conn = self.rx.recv() => conn.ok_or_else(server_closed_err),
        }
    }

    /// Drain the queue after close: dropping the queued connections closes
    /// their underlying sockets (mirrors Go Serve's deferred drain).
    fn drain(&mut self) {
        while self.rx.try_recv().is_ok() {}
    }
}

impl<IO> Stream for MuxListener<IO> {
    type Item = io::Result<MuxConn<IO>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.terminated {
            return Poll::Ready(None);
        }
        if self.cancelled.as_mut().poll(cx).is_ready() {
            self.drain();
            self.terminated = true;
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(conn)) => Poll::Ready(Some(Ok(conn))),
            Poll::Ready(None) => {
                self.terminated = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<IO> FusedStream for MuxListener<IO> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<IO> std::fmt::Debug for MuxListener<IO> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MuxListener").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ServerClosed;
    use bytes::Bytes;
    use tokio::io::DuplexStream;
    use tokio_util::sync::CancellationToken;

    fn pair(
        cap: usize,
    ) -> (
        tokio::sync::mpsc::Sender<crate::MuxConn<DuplexStream>>,
        MuxListener<DuplexStream>,
    ) {
        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(cap);
        (tx, MuxListener::new(rx, cancel))
    }

    fn dummy_conn() -> crate::MuxConn<DuplexStream> {
        let (_far, near) = tokio::io::duplex(8);
        crate::MuxConn::new(Bytes::new(), near)
    }

    #[tokio::test]
    async fn accept_delivers_queued_conn() {
        let (tx, mut l) = pair(4);
        tx.send(dummy_conn()).await.unwrap();
        assert!(l.accept().await.is_ok());
    }

    /// All senders dropped (serve exited) -> accept reports ServerClosed.
    #[tokio::test]
    async fn accept_errors_when_senders_dropped() {
        let (tx, mut l) = pair(4);
        drop(tx);
        let err = l.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    /// Cancellation token fires -> accept reports ServerClosed and the
    /// queued connections are drained closed.
    #[tokio::test]
    async fn cancel_drains_queue_and_errors() {
        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());

        let (mut far, near) = tokio::io::duplex(8);
        tx.send(crate::MuxConn::new(Bytes::new(), near))
            .await
            .unwrap();
        cancel.cancel();

        let err = l.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
        // The queued connection was dropped -> the peer reads EOF.
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 1];
        assert_eq!(far.read(&mut buf).await.unwrap(), 0);
    }

    /// Stream semantics: yields Ok items normally, terminates (None) after close.
    #[tokio::test]
    async fn stream_yields_then_terminates() {
        use futures_core::Stream;
        use std::pin::Pin;

        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());
        tx.send(dummy_conn()).await.unwrap();

        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(matches!(item, Some(Ok(_))));

        cancel.cancel();
        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(item.is_none());

        // Senders dropped also terminates.
        let (tx2, rx2) = tokio::sync::mpsc::channel::<crate::MuxConn<DuplexStream>>(1);
        let mut l2 = MuxListener::new(rx2, CancellationToken::new());
        drop(tx2);
        let item = std::future::poll_fn(|cx| Pin::new(&mut l2).poll_next(cx)).await;
        assert!(item.is_none());
    }

    /// Stream side of the close race: a connection already queued when the
    /// token is already cancelled is drained, not yielded, on the very first
    /// poll_next (mirrors accept()'s cancel_drains_queue_and_errors).
    #[tokio::test]
    async fn stream_cancel_drains_queue_before_first_poll() {
        use futures_core::Stream;
        use std::pin::Pin;

        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());

        let (mut far, near) = tokio::io::duplex(8);
        tx.send(crate::MuxConn::new(Bytes::new(), near))
            .await
            .unwrap();
        cancel.cancel();

        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(item.is_none());
        // The queued connection was dropped by drain() -> the peer reads EOF.
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 1];
        assert_eq!(far.read(&mut buf).await.unwrap(), 0);
    }

    /// FusedStream contract: `is_terminated()` is false until the stream
    /// yields None, then latches true and stays safe to re-poll.
    #[tokio::test]
    async fn fused_stream_terminates_after_none() {
        use futures_core::stream::FusedStream;
        use futures_core::Stream;
        use std::pin::Pin;

        let cancel = CancellationToken::new();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut l = MuxListener::new(rx, cancel.clone());
        assert!(!l.is_terminated());

        tx.send(dummy_conn()).await.unwrap();
        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(matches!(item, Some(Ok(_))));
        assert!(!l.is_terminated());

        cancel.cancel();
        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(item.is_none());
        assert!(l.is_terminated());

        // Re-poll after termination stays None and does not panic.
        let again = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(again.is_none());
        assert!(l.is_terminated());
    }

    /// Senders dropped also latches termination for FusedStream.
    #[tokio::test]
    async fn fused_stream_terminates_on_senders_dropped() {
        use futures_core::stream::FusedStream;
        use futures_core::Stream;
        use std::pin::Pin;

        let (tx, rx) = tokio::sync::mpsc::channel::<crate::MuxConn<DuplexStream>>(1);
        let mut l = MuxListener::new(rx, CancellationToken::new());
        drop(tx);

        let item = std::future::poll_fn(|cx| Pin::new(&mut l).poll_next(cx)).await;
        assert!(item.is_none());
        assert!(l.is_terminated());
    }

    /// A pending accept is woken by cancel (not left hanging forever). The
    /// timeout turns a regressed lost-wakeup from an indefinite hang into a
    /// fast, clear failure.
    #[tokio::test]
    async fn pending_accept_woken_by_cancel() {
        use std::time::Duration;

        let cancel = CancellationToken::new();
        let (_tx, rx) = tokio::sync::mpsc::channel::<crate::MuxConn<DuplexStream>>(1);
        let mut l = MuxListener::new(rx, cancel.clone());
        let h = tokio::spawn(async move { l.accept().await });
        tokio::task::yield_now().await;
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("accept must be woken by cancel, not hang");
        assert!(result.unwrap().is_err());
    }
}
