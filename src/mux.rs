use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use futures_core::Stream;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::conn::MuxConn;
use crate::error::{is_transient_accept, CmuxError};
use crate::listener::MuxListener;
use crate::matcher::{MatchResult, Matcher};

/// Starting chunk size for a single socket read (design doc §4).
const READ_CHUNK: usize = 1024;
/// Default per-route delivery channel capacity (matches Go bufLen).
const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// Matcher prototype: what is registered is a cloneable prototype, and each
/// new connection clones a private instance.
trait MatcherProto: Send {
    fn instantiate(&self) -> Box<dyn Matcher>;
}

impl<M: Matcher + Clone> MatcherProto for M {
    fn instantiate(&self) -> Box<dyn Matcher> {
        Box::new(self.clone())
    }
}

struct Route<IO> {
    proto: Box<dyn MatcherProto>,
    tx: mpsc::Sender<MuxConn<IO>>,
}

/// A live matcher instance paired with the delivery channel for its route:
/// the per-connection unit the sniff task iterates over.
type MatcherInstance<IO> = (Box<dyn Matcher>, mpsc::Sender<MuxConn<IO>>);

type Incoming<IO> =
    Pin<Box<dyn Stream<Item = io::Result<(IO, Option<SocketAddr>)>> + Send + 'static>>;

/// Connection multiplexer. See the crate docs for the full usage story.
pub struct CMux<IO> {
    incoming: Incoming<IO>,
    routes: Vec<Route<IO>>,
    cancel: CancellationToken,
    on_error: Box<dyn FnMut(&CmuxError) -> bool + Send>,
    sniff_timeout: Option<Duration>,
    channel_capacity: usize,
}

/// Cloneable handle for closing the mux from outside `serve()`
/// (the counterpart of Go `m.Close()`).
#[derive(Debug, Clone)]
pub struct CmuxHandle {
    cancel: CancellationToken,
}

impl CmuxHandle {
    /// Stop the mux: the accept loop stops and releases the root listener,
    /// in-flight matching is aborted immediately, each MuxListener transitions
    /// to the closed state, and queued connections are closed. Idempotent.
    pub fn close(&self) {
        self.cancel.cancel();
    }
}

impl CMux<TcpStream> {
    /// The most common entry point: multiplex a single TCP listener.
    pub fn new(listener: TcpListener) -> Self {
        struct TcpIncoming(TcpListener);
        impl Stream for TcpIncoming {
            type Item = io::Result<(TcpStream, Option<SocketAddr>)>;
            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                match self.0.poll_accept(cx) {
                    Poll::Ready(Ok((stream, addr))) => Poll::Ready(Some(Ok((stream, Some(addr))))),
                    Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
                    Poll::Pending => Poll::Pending,
                }
            }
        }
        Self::from_boxed(Box::pin(TcpIncoming(listener)))
    }
}

impl<IO> CMux<IO>
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    /// Generic entry point: any stream of connections (`MuxListener` itself is
    /// a valid input → recursive mux).
    pub fn from_incoming<S>(incoming: S) -> Self
    where
        S: Stream<Item = io::Result<IO>> + Send + 'static,
    {
        struct WithoutAddr<S>(Pin<Box<S>>);
        impl<S, IO> Stream for WithoutAddr<S>
        where
            S: Stream<Item = io::Result<IO>>,
        {
            type Item = io::Result<(IO, Option<SocketAddr>)>;
            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.0
                    .as_mut()
                    .poll_next(cx)
                    .map(|opt| opt.map(|res| res.map(|io| (io, None))))
            }
        }
        Self::from_boxed(Box::pin(WithoutAddr(Box::pin(incoming))))
    }

    fn from_boxed(incoming: Incoming<IO>) -> Self {
        CMux {
            incoming,
            routes: Vec::new(),
            cancel: CancellationToken::new(),
            on_error: Box::new(|_| true),
            sniff_timeout: None,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
        }
    }

    /// Register a route and return its virtual listener. **Registration order
    /// is priority**. Multi-matcher OR semantics compose via
    /// [`MatcherExt::or`](crate::MatcherExt::or).
    pub fn route<M: Matcher + Clone>(&mut self, matcher: M) -> MuxListener<IO> {
        let (tx, rx) = mpsc::channel(self.channel_capacity);
        self.routes.push(Route {
            proto: Box::new(matcher),
            tx,
        });
        MuxListener::new(rx, self.cancel.clone())
    }

    /// The absolute deadline for the whole matching phase. **No timeout by
    /// default** (matches Go noTimeout).
    ///
    /// Setting it explicitly is recommended in production: under the default,
    /// (a) a client that connects but sends no byte occupies the matching task
    /// and an fd indefinitely; (b) the HTTP/2 header matcher has no byte cap,
    /// so a malicious CONTINUATION stream can grow the sniff buffer without
    /// bound. Both match Go behavior (inherited risk, not new to this design).
    pub fn sniff_timeout(&mut self, d: Duration) -> &mut Self {
        self.sniff_timeout = Some(d);
        self
    }

    /// Register an error handler: returning `false` makes `serve()` exit and
    /// return that error. Returning `true`: `NotMatched`/`Sniff` keep serving;
    /// `Accept` keeps serving only for transient errors (including
    /// EMFILE/ENFILE). Defaults to always returning `true`.
    pub fn on_error<F>(&mut self, handler: F) -> &mut Self
    where
        F: FnMut(&CmuxError) -> bool + Send + 'static,
    {
        self.on_error = Box::new(handler);
        self
    }

    /// Per-route delivery channel capacity (default 1024, matches Go bufLen).
    /// **Must be called before `route()`**; only affects routes registered
    /// afterwards.
    pub fn channel_capacity(&mut self, capacity: usize) -> &mut Self {
        assert!(capacity > 0, "channel_capacity must be > 0");
        self.channel_capacity = capacity;
        self
    }

    /// Get the close handle (call before `serve()` takes ownership).
    pub fn handle(&self) -> CmuxHandle {
        CmuxHandle {
            cancel: self.cancel.clone(),
        }
    }

    /// Start multiplexing. Blocks until closed (`Ok(())`) or an unrecoverable
    /// error (`Err`).
    pub async fn serve(mut self) -> Result<(), CmuxError> {
        let cancel = self.cancel.clone();
        // When serve returns (or the CMux is dropped without being served --
        // see drop_guard semantics), auto-cancel: listeners transition to the
        // closed state, in-flight matching aborts, the root listener is
        // released.
        let _guard = cancel.clone().drop_guard();
        let (err_tx, mut err_rx) = mpsc::unbounded_channel::<CmuxError>();

        loop {
            // Priority: shutdown first, then drain already-reported errors,
            // then admit new work. Since err_rx is fed only by in-flight
            // sniff tasks spawned from the incoming branch, its rate is
            // self-limited by past accepts -- cancel and incoming cannot be
            // starved by an error flood.
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                Some(err) = err_rx.recv() => {
                    // NotMatched / Sniff: handler returning true keeps serving.
                    if !(self.on_error)(&err) {
                        return Err(err);
                    }
                }
                item = next_incoming(&mut self.incoming) => match item {
                    Some(Ok((io, peer))) => {
                        let matchers: Vec<MatcherInstance<IO>> = self
                            .routes
                            .iter()
                            .map(|r| (r.proto.instantiate(), r.tx.clone()))
                            .collect();
                        tokio::spawn(sniff_conn(
                            io,
                            peer,
                            matchers,
                            self.sniff_timeout,
                            err_tx.clone(),
                            cancel.clone(),
                        ));
                    }
                    Some(Err(e)) => {
                        let err = CmuxError::Accept(e);
                        let keep = (self.on_error)(&err);
                        // Two-stage decision (matches Go handleErr): the
                        // handler saying "keep going" still has to pass the
                        // transient check.
                        let transient = matches!(&err, CmuxError::Accept(e) if is_transient_accept(e));
                        if !keep || !transient {
                            return Err(err);
                        }
                    }
                    // Source exhausted (root listener closed): equivalent to close.
                    None => return Ok(()),
                },
            }
        }
    }
}

async fn next_incoming<IO>(
    incoming: &mut Incoming<IO>,
) -> Option<io::Result<(IO, Option<SocketAddr>)>> {
    std::future::poll_fn(|cx| incoming.as_mut().poll_next(cx)).await
}

/// Per-connection matching task: the outer layer is wrapped in a
/// CancellationToken and aborts immediately on close (drop io = close the
/// connection; intentional difference: Go runs to completion then discards).
async fn sniff_conn<IO>(
    io: IO,
    peer: Option<SocketAddr>,
    matchers: Vec<MatcherInstance<IO>>,
    timeout: Option<Duration>,
    err_tx: mpsc::UnboundedSender<CmuxError>,
    cancel: CancellationToken,
) where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {}
        _ = do_sniff(io, peer, matchers, timeout, err_tx) => {}
    }
}

async fn do_sniff<IO>(
    mut io: IO,
    peer: Option<SocketAddr>,
    matchers: Vec<MatcherInstance<IO>>,
    timeout: Option<Duration>,
    err_tx: mpsc::UnboundedSender<CmuxError>,
) where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Absolute deadline: set once before matching begins (matches Go's
    // one-time SetReadDeadline behavior).
    let deadline = timeout.map(|d| tokio::time::Instant::now() + d);
    let mut buf = BytesMut::with_capacity(READ_CHUNK);
    let mut eof = false;

    for (mut matcher, tx) in matchers {
        loop {
            match matcher.advance(&buf, eof) {
                MatchResult::Matched => {
                    // Deadline lifted: the connection handed to the protocol
                    // server is not affected by the sniff deadline (under
                    // tokio the deadline only applies to this function's reads,
                    // so this holds naturally).
                    let conn = MuxConn::new(buf.freeze(), io);
                    // Receiver already dropped by the user → conn drops with it
                    // (closes the connection).
                    let _ = tx.send(conn).await;
                    return;
                }
                MatchResult::Unmatched => break,
                MatchResult::NeedMore { emit } => {
                    if eof {
                        // Order-sensitive: after eof, drop emit and treat as
                        // Unmatched (writing back is both meaningless and
                        // pollutes the connection, design doc §4/§5).
                        break;
                    }
                    if let Some(bytes) = emit {
                        if let Err(e) = write_emit(&mut io, &bytes).await {
                            let _ = err_tx.send(CmuxError::Sniff(e));
                            return;
                        }
                    }
                    buf.reserve(READ_CHUNK);
                    let read = match deadline {
                        Some(dl) => {
                            match tokio::time::timeout_at(dl, io.read_buf(&mut buf)).await {
                                Err(_elapsed) => {
                                    // Deadline hit → stop reading the socket; from
                                    // here every matcher decides with eof=true.
                                    eof = true;
                                    continue;
                                }
                                Ok(r) => r,
                            }
                        }
                        None => io.read_buf(&mut buf).await,
                    };
                    match read {
                        Ok(0) => eof = true,
                        Ok(_) => {}
                        Err(e) => {
                            let _ = err_tx.send(CmuxError::Sniff(e));
                            return;
                        }
                    }
                }
            }
        }
    }

    // No route matched: close the connection (drop io), report NotMatched.
    drop(io);
    let _ = err_tx.send(CmuxError::NotMatched { peer_addr: peer });
}

async fn write_emit<IO: AsyncWrite + Unpin>(io: &mut IO, bytes: &[u8]) -> io::Result<()> {
    io.write_all(bytes).await?;
    io.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CmuxError;
    use crate::error::ServerClosed;
    use crate::matcher::MatchResult;
    use crate::matchers::{Any, Http1Fast};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A finite source, once exhausted, makes serve return Ok immediately and
    /// cancel any in-flight sniffing -- this is correct close semantics, but
    /// it means a test source of "iter one connection" fires cancellation
    /// before the sniffing task is even polled (guaranteed under the
    /// current-thread runtime, not a race). So the test source must trail a
    /// pending to keep it alive.
    fn incoming_from(
        conns: Vec<io::Result<tokio::io::DuplexStream>>,
    ) -> impl Stream<Item = io::Result<tokio::io::DuplexStream>> {
        use tokio_stream::StreamExt as _;
        tokio_stream::iter(conns).chain(tokio_stream::pending())
    }

    /// Single Any route: the connection is delivered as-is, sniffed bytes can
    /// be replayed.
    #[tokio::test]
    async fn serve_routes_any() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        client.write_all(b"hello").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        // Any consumes no bytes and never returns NeedMore: the buffer may be
        // empty, so reading straight from the underlying IO must also work.
        let mut buf = [0u8; 5];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    /// Registration order is priority: when both would match, the earlier one
    /// wins.
    #[tokio::test]
    async fn priority_follows_registration_order() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut first = mux.route(Http1Fast::new());
        let mut second = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let mut conn = first.accept().await.unwrap();
        // Sniffed bytes replayed in full.
        let mut buf = [0u8; 4];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"GET ");
        // After close, the second route reports ServerClosed.
        handle.close();
        assert!(second.accept().await.is_err());
    }

    /// A NeedMore matcher that reads several chunks of bytes then Unmatched;
    /// the next route decides from scratch on the same accumulated buffer.
    #[tokio::test]
    async fn fallthrough_replays_full_buffer() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        // A matcher that refuses to give up until it has at least 10 bytes.
        let _greedy = mux.route(|data: &[u8], _eof: bool| {
            if data.len() < 10 {
                MatchResult::NeedMore { emit: None }
            } else {
                MatchResult::Unmatched
            }
        });
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        client.write_all(b"0123").await.unwrap();
        client.write_all(b"456789AB").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        let mut buf = [0u8; 12];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"0123456789AB");
    }

    /// Emit bytes are written back to the client by the mux.
    #[tokio::test]
    async fn emit_written_back_to_client() {
        let (mut client, server) = tokio::io::duplex(256);
        let mut mux = CMux::from_incoming(incoming_from(vec![Ok(server)]));
        let mut emitted = false;
        let mut anyl = mux.route(move |data: &[u8], _eof: bool| {
            if !emitted && !data.is_empty() {
                emitted = true;
                return MatchResult::NeedMore {
                    emit: Some(bytes::Bytes::from_static(b"SRV")),
                };
            }
            if data.len() >= 2 {
                MatchResult::Matched
            } else {
                MatchResult::NeedMore { emit: None }
            }
        });
        tokio::spawn(mux.serve());

        client.write_all(b"x").await.unwrap();
        let mut buf = [0u8; 3];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"SRV");
        client.write_all(b"y").await.unwrap();
        assert!(anyl.accept().await.is_ok());
    }

    /// TcpListener entry point smoke test + peer_addr passed to NotMatched is
    /// covered by Task 17.
    #[tokio::test]
    async fn tcp_entry_point() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(b"hi").await.unwrap();
        let mut conn = anyl.accept().await.unwrap();
        let mut buf = [0u8; 2];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");
        handle.close();
    }

    /// All routes fail to match: the connection is closed, the handler
    /// receives NotMatched (with peer_addr), and returning true lets serve
    /// keep servicing subsequent connections.
    #[tokio::test]
    async fn not_matched_reports_and_continues() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
        mux.on_error(move |e| {
            if let CmuxError::NotMatched { peer_addr } = e {
                seen_tx.send(peer_addr.is_some()).unwrap();
            }
            true
        });
        let mut h1 = mux.route(Http1Fast::new());
        tokio::spawn(mux.serve());

        // First connection: garbage bytes -> NotMatched -> closed (EOF).
        let mut c1 = tokio::net::TcpStream::connect(addr).await.unwrap();
        c1.write_all(&[0x01, 0x02, 0x03]).await.unwrap();
        // Shutdown after the garbage: Http1Fast already Unmatched on the
        // first mismatched byte (0x01); the shutdown just makes the
        // trailing c1.read() == 0 assertion deterministic.
        c1.shutdown().await.unwrap();
        assert!(seen_rx.recv().await.unwrap(), "peer_addr should be Some");
        let mut buf = [0u8; 1];
        assert_eq!(c1.read(&mut buf).await.unwrap(), 0, "conn must be closed");

        // Second connection is served normally.
        let mut c2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        c2.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(h1.accept().await.is_ok());
    }

    /// handler returning false -> serve() returns the error that triggered
    /// the exit (intentional difference from Go, which returns the failure
    /// of the next Accept instead).
    #[tokio::test]
    async fn handler_false_exits_serve_with_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        mux.on_error(|_| false);
        let _r = mux.route(Http1Fast::new());
        let serve = tokio::spawn(mux.serve());

        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"nope").await.unwrap();
        c.shutdown().await.unwrap();

        let result = serve.await.unwrap();
        assert!(matches!(result, Err(CmuxError::NotMatched { .. })));
    }

    /// Transient Accept error (ConnectionReset): handler true -> keep
    /// serving. Non-transient: even with handler true, serve exits.
    #[tokio::test]
    async fn accept_error_transient_gate() {
        // Transient -> skip the error item and consume the next connection.
        let (client, server) = tokio::io::duplex(64);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let mut mux = CMux::from_incoming(incoming_from(vec![
            Err(io::Error::from(io::ErrorKind::ConnectionReset)),
            Ok(server),
        ]));
        mux.on_error(move |e| {
            assert!(matches!(e, CmuxError::Accept(_)));
            calls2.fetch_add(1, Ordering::SeqCst);
            true
        });
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());
        // Any matches unconditionally without reading; no writes needed.
        drop(client);
        assert!(anyl.accept().await.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Non-transient -> serve returns Err(Accept). The pending tail on
        // incoming_from does not affect this: the error comes first.
        let mut mux = CMux::from_incoming(incoming_from(vec![Err(io::Error::from(
            io::ErrorKind::PermissionDenied,
        ))]));
        mux.on_error(|_| true);
        let _l = mux.route(Any);
        let result = mux.serve().await;
        assert!(matches!(result, Err(CmuxError::Accept(_))));
    }

    /// Timeout semantics (per-test port of Go's TestTimeout): when the
    /// deadline fires, undecided matchers get one final call with eof=true,
    /// Http1Fast yields, and Any picks up the connection.
    #[tokio::test]
    async fn sniff_timeout_forces_eof_fallthrough() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        mux.sniff_timeout(Duration::from_millis(200));
        let mut h1 = mux.route(Http1Fast::new());
        let mut anyl = mux.route(Any);
        tokio::spawn(mux.serve());

        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        // Send nothing. Before the deadline nobody should get the conn.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), anyl.accept())
                .await
                .is_err(),
            "accepted too fast"
        );
        // After the deadline Any catches it.
        let conn = tokio::time::timeout(Duration::from_secs(2), anyl.accept())
            .await
            .expect("deadline")
            .expect("accept");
        drop(conn);
        // Http1 route sees nothing.
        assert!(tokio::time::timeout(Duration::from_millis(50), h1.accept())
            .await
            .is_err());
    }

    /// close(): serve returns Ok(()), listener reports ServerClosed,
    /// idempotent.
    #[tokio::test]
    async fn close_is_clean_and_idempotent() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        let serve = tokio::spawn(mux.serve());

        handle.close();
        handle.close(); // idempotent
        assert_eq!(serve.await.unwrap().ok(), Some(()));
        let err = anyl.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    /// close drains queued connections (Go's drain logic): connections
    /// already delivered to a route but not yet accepted are closed.
    #[tokio::test]
    async fn close_drains_queued_connections() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(b"x").await.unwrap();
        // Wait for the conn to land in the route queue (Any matches
        // immediately, no extra bytes needed).
        tokio::time::sleep(Duration::from_millis(100)).await;
        handle.close();

        // accept errors out and drains the queue -> client sees the conn
        // closed. Accept either EOF (n=0 from a clean FIN) or a
        // ConnectionReset -- the standard POSIX behavior when a socket
        // with unread receive data is closed (the client wrote "x" that
        // the drained server never read). Both mean the queued
        // connection was drained.
        assert!(anyl.accept().await.is_err());
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
            .await
            .expect("closed in time");
        match read {
            Ok(0) => {}
            Ok(n) => panic!("unexpected read of {n} bytes; queue was not drained"),
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
            Err(e) => panic!("unexpected read error: {e}"),
        }
    }

    /// Intentional difference from Go (which finishes matching then discards):
    /// on close, connections still in the sniffing phase are aborted
    /// immediately and never delivered.
    #[tokio::test]
    async fn close_aborts_inflight_sniffing() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut mux = CMux::new(listener);
        let mut h1 = mux.route(Http1Fast::new()); // no input -> stays NeedMore forever
        let handle = mux.handle();
        tokio::spawn(mux.serve());

        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await; // enter sniffing
        handle.close();
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
            .await
            .expect("aborted in time")
            .unwrap();
        assert_eq!(n, 0);
        assert!(h1.accept().await.is_err());
    }

    /// Dropping CMux without calling serve() is equivalent to close().
    /// Mechanism: dropping CMux drops each Route.tx, so MuxListener::accept
    /// resolves via its senders-dropped branch (rx.recv() -> None) rather
    /// than through cancellation -- the serve()-local DropGuard never runs
    /// because serve() itself never ran. The design doc explicitly relies
    /// on this: no persistent DropGuard field is needed on CMux.
    #[tokio::test]
    async fn drop_without_serve_closes_listeners() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut mux = CMux::new(listener);
        let mut anyl = mux.route(Any);
        drop(mux);
        let err = anyl.accept().await.unwrap_err();
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }
}
