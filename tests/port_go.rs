mod support;

use std::io;
use std::time::Duration;

use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{
    Any, CMux, Http1Fast, Http2, Http2HeaderField, Http2HeaderFieldPrefix,
    Http2HeaderFieldSendSettings, MatchResult, Matcher, MatcherExt,
};

/// TestRead: a bogus matcher forces the sniff buffer to be at least payload
/// length before yielding; the exact split between replay and passthrough
/// is transparent to the reader either way. MuxConn must replay the
/// buffered bytes and then pass through the underlying stream without
/// reporting a bogus EOF at the replay-to-passthrough boundary.
#[tokio::test]
async fn test_read() {
    const PAYLOAD: &[u8] = b"hello world\r\n";
    const MULT: usize = 2;

    let (mut client, server) = tokio::io::duplex(256);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.len() < PAYLOAD.len() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    tokio::spawn(async move {
        client.write_all(&PAYLOAD.repeat(MULT)).await.unwrap();
        // Dropping `client` at task end signals EOF to the peer.
    });

    let mut conn = anyl.accept().await.unwrap();
    for _ in 0..MULT {
        let mut buf = [0u8; PAYLOAD.len()];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, PAYLOAD);
    }
    let mut buf = [0u8; 1];
    assert_eq!(conn.read(&mut buf).await.unwrap(), 0, "expected EOF");
}

/// TestAny.
#[tokio::test]
async fn test_any() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);

    http1_get_ok(addr).await;
}

/// TestMultipleMatchers: OR-group semantics (unmatch, match, unmatch).
#[tokio::test]
async fn test_multiple_matchers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let unmatch = |_: &[u8], _: bool| MatchResult::Unmatched;
    let matcher = |_: &[u8], _: bool| MatchResult::Matched;
    let unmatch2 = |_: &[u8], _: bool| MatchResult::Unmatched;

    let mut mux = CMux::new(listener);
    let lis = mux.route(unmatch.or(matcher).or(unmatch2));
    tokio::spawn(mux.serve());
    spawn_http1_server(lis);

    http1_get_ok(addr).await;
}

/// TestHTTP2: a bogus single-byte matcher consumes sniff bytes first, yet
/// Http2 still replays the full preface intact.
#[tokio::test]
async fn test_http2() {
    let (mut client, server) = tokio::io::duplex(256);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.is_empty() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let mut h2l = mux.route(Http2::new());
    tokio::spawn(mux.serve());

    tokio::spawn(async move {
        client.write_all(H2_PREFACE).await.unwrap();
    });

    let mut conn = h2l.accept().await.unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
    let mut buf = [0u8; 1];
    assert_eq!(conn.read(&mut buf).await.unwrap(), 0, "expected EOF");
}

/// Parameterized port of testHTTP2MatchHeaderField: the "value does not
/// match" variant is registered before the matching variant (exercising the
/// value-mismatch path), plus a bogus single-byte matcher up front.
/// `mk` uses `&'static str` rather than `&str`: `Http2HeaderField::new` is a
/// generic fn whose monomorphized instance cannot satisfy the HRTB
/// `for<'a> Fn(&'a str, ...)`. Making the parameters 'static lets the fn
/// item be passed directly (all call sites are string literals).
async fn run_h2_field_case<M: Matcher + Clone>(
    mk: impl Fn(&'static str, &'static str) -> M,
    header_value: &'static str,
    match_value: &'static str,
    not_match_value: &'static str,
) {
    let (mut client, server) = tokio::io::duplex(1024);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let _bogus = mux.route(|data: &[u8], _eof: bool| {
        if data.is_empty() {
            MatchResult::NeedMore { emit: None }
        } else {
            MatchResult::Unmatched
        }
    });
    let _no_match = mux.route(mk("name", not_match_value));
    let mut h2l = mux.route(mk("name", match_value));
    tokio::spawn(mux.serve());

    let bytes = h2_client_bytes(&[("name", header_value)], END_HEADERS | END_STREAM);
    tokio::spawn(async move {
        client.write_all(&bytes).await.unwrap();
        // Hold the connection open until the test finishes.
        std::future::pending::<()>().await;
    });

    let mut conn = tokio::time::timeout(Duration::from_secs(5), h2l.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}

/// TestHTTP2MatchHeaderField.
#[tokio::test]
async fn test_http2_header_field() {
    run_h2_field_case(Http2HeaderField::new, "value", "value", "anothervalue").await;
}

/// TestHTTP2MatchHeaderFieldPrefix.
#[tokio::test]
async fn test_http2_header_field_prefix() {
    run_h2_field_case(
        Http2HeaderFieldPrefix::new,
        "application/grpc+proto",
        "application/grpc",
        "application/json",
    )
    .await;
}

/// SendSettings (called out by spec §8; the Go suite has no direct case):
/// the client waits for the server's SETTINGS before sending HEADERS (Java
/// gRPC behavior).
#[tokio::test]
async fn test_http2_send_settings() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let mut grpcl = mux.route(Http2HeaderFieldSendSettings::new(
        "content-type",
        "application/grpc",
    ));
    tokio::spawn(mux.serve());

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(H2_PREFACE).await.unwrap();
    client.write_all(&h2_settings(false)).await.unwrap();
    // The server's SETTINGS must arrive before we continue -- that is the
    // whole point of the SendSettings variant.
    let mut got = [0u8; 9];
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut got))
        .await
        .expect("server settings must arrive")
        .unwrap();
    assert_eq!(got, SERVER_SETTINGS_WIRE);
    client
        .write_all(&h2_headers(
            &[("content-type", "application/grpc")],
            END_HEADERS,
        ))
        .await
        .unwrap();

    let mut conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}

/// Intentional, benign divergence from Go: preface+SETTINGS+HEADERS all
/// arrive in one shot -> decided inside the same `advance`, skipping the
/// SETTINGS write-back (the client must not see any server bytes).
/// Uses a duplex rather than TCP: a single `write_all` is atomically
/// visible, which is what makes the "all at once" premise deterministic
/// (TCP could split packets and take the legal write-back path, creating
/// flakiness).
#[tokio::test]
async fn test_http2_send_settings_one_shot() {
    let (mut client, server) = tokio::io::duplex(1024);
    let mut mux = CMux::from_incoming(single_duplex_incoming(server));
    let mut grpcl = mux.route(Http2HeaderFieldSendSettings::new(
        "content-type",
        "application/grpc",
    ));
    tokio::spawn(mux.serve());

    let mut oneshot = H2_PREFACE.to_vec();
    oneshot.extend_from_slice(&h2_settings(false));
    oneshot.extend_from_slice(&h2_headers(
        &[("content-type", "application/grpc")],
        END_HEADERS,
    ));
    client.write_all(&oneshot).await.unwrap();

    let _conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("matched route must accept in time")
        .unwrap(); // Held to prevent the peer from closing.
                   // The client must not receive any server SETTINGS.
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_millis(300), client.read(&mut buf)).await;
    assert!(
        read.is_err(),
        "client must not receive server bytes, got {buf:?}"
    );
}

/// New in spec §8 (not in the Go suite): the first header block does not
/// contain the target name -> emit Unmatched exactly at END_HEADERS and
/// fall through to the next route. There is no default sniff timeout, so
/// if the END_HEADERS decision is missing this test times out rather than
/// silently passing.
#[tokio::test]
async fn test_http2_fallthrough_absent_header() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let _grpcl = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(&h2_client_bytes(&[("x-other", "1")], END_HEADERS))
        .await
        .unwrap();

    let mut conn = tokio::time::timeout(Duration::from_secs(5), anyl.accept())
        .await
        .expect("must fall through to Any at END_HEADERS")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;
}

/// TestHTTPGoRPC: or(HTTP2, HTTP1Fast) + Any fallback. Three clients:
/// a plain GET (the second matcher inside the or() decides), a staged
/// "P"+"OST..." (the first matcher yields NeedMore then Unmatched, so the
/// or() combinator's NeedMore-propagation path is exercised -- called out
/// by spec §8), and a raw RPC that no HTTP matcher accepts, falling
/// through to Any.
#[tokio::test]
async fn test_http_go_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Http2::new().or(Http1Fast::new()));
    let rpcl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);
    spawn_echo4_server(rpcl);

    http1_get_ok(addr).await;
    http1_post_ok_staged(addr).await; // critical: NeedMore inside or() -> second matcher decides
    echo4_roundtrip(addr).await;
}

/// TestErrorHandler: an unmatched connection is closed by the mux and the
/// handler receives NotMatched; subsequent connections keep being served.
#[tokio::test]
async fn test_error_handler() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let (err_tx, mut err_rx) = tokio::sync::mpsc::unbounded_channel();
    mux.on_error(move |e| {
        err_tx
            .send(matches!(e, tokio_cmux::CmuxError::NotMatched { .. }))
            .unwrap();
        true
    });
    let httpl = mux.route(Http2::new().or(Http1Fast::new()));
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);

    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(&[0x01, 0x02, 0x03, 0x04]).await.unwrap();
    assert!(err_rx.recv().await.unwrap(), "expected NotMatched");
    // The connection is closed by the mux.
    let mut buf = [0u8; 1];
    let n = tokio::time::timeout(Duration::from_secs(2), c.read(&mut buf))
        .await
        .expect("closed in time")
        .unwrap();
    assert_eq!(n, 0);

    // Subsequent connections are served normally.
    http1_get_ok(addr).await;
}

/// TestTimeout: the client sends no byte; before the deadline no route
/// picks the conn up, after the deadline Any catches it and replies
/// "any"; the Http1 route sees nothing.
#[tokio::test]
async fn test_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    mux.sniff_timeout(Duration::from_millis(500));
    let mut http1 = mux.route(Http1Fast::new());
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    let any_task = tokio::spawn(async move {
        let mut conn = anyl.accept().await.unwrap();
        conn.write_all(b"any").await.unwrap();
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    // No response before the deadline.
    let mut buf = [0u8; 3];
    let early = tokio::time::timeout(Duration::from_millis(250), client.read_exact(&mut buf)).await;
    assert!(early.is_err(), "accepted too fast");
    // After the deadline the any route's response arrives.
    tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut buf))
        .await
        .expect("timeout fallthrough must happen")
        .unwrap();
    assert_eq!(&buf, b"any");
    any_task.await.unwrap();
    // The http1 route got nothing.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), http1.accept())
            .await
            .is_err()
    );
}

/// TestClose.
#[tokio::test]
async fn test_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut mux = CMux::new(listener);
    let mut anyl = mux.route(Any);
    let handle = mux.handle();
    let serve = tokio::spawn(mux.serve());

    handle.close();
    assert!(serve.await.unwrap().is_ok());
    let err = anyl.accept().await.unwrap_err();
    assert!(err.get_ref().unwrap().is::<tokio_cmux::ServerClosed>());
}

/// TestListenerClose: once the root source is exhausted, any already
/// posted connection must either be taken by the route or closed. Both
/// outcomes are accepted: the delivery raced ahead of close (Ok), or
/// delivery lost the race -> ServerClosed + the peer sees EOF.
#[tokio::test]
async fn test_listener_close() {
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<tokio::io::DuplexStream>>(2);
    let mut mux = CMux::from_incoming(tokio_stream::wrappers::ReceiverStream::new(rx));
    let mut anyl = mux.route(Any);
    tokio::spawn(mux.serve());

    // First connection goes through normally.
    let (c1, s1) = tokio::io::duplex(64);
    tx.send(Ok(s1)).await.unwrap();
    assert!(anyl.accept().await.is_ok());
    drop(c1);

    // Second connection is enqueued, then the root source is closed.
    let (mut c2, s2) = tokio::io::duplex(64);
    tx.send(Ok(s2)).await.unwrap();
    drop(tx); // source exhausted -> serve returns Ok -> equivalent to close

    // Both outcomes are accepted so the test does not lock in a specific
    // race outcome of the underlying serve() shutdown ordering. Under the
    // current implementation the Err branch is what actually fires (source
    // exhaustion cancels the token before the sniff task delivers), but
    // either branch must leave the peer connection observably closed --
    // that is the real invariant.
    match anyl.accept().await {
        Ok(conn) => {
            // Delivered just in time before close; drop the conn and
            // confirm the peer observes EOF.
            drop(conn);
            let mut buf = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(2), c2.read(&mut buf))
                .await
                .expect("must be closed")
                .unwrap();
            assert_eq!(n, 0);
        }
        Err(err) => {
            assert!(err.get_ref().unwrap().is::<tokio_cmux::ServerClosed>());
            // A conn that was not delivered must be closed -- no leaks.
            let mut buf = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(2), c2.read(&mut buf))
                .await
                .expect("must be closed")
                .unwrap();
            assert_eq!(n, 0);
        }
    }
}

/// Derived from bench_test.go: concurrent mixed clients, each of the two
/// routes drains its own traffic correctly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_mixed_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    let httpl = mux.route(Http1Fast::new());
    let rpcl = mux.route(Any);
    tokio::spawn(mux.serve());
    spawn_http1_server(httpl);
    spawn_echo4_server(rpcl);

    let mut tasks = Vec::new();
    for _ in 0..16 {
        tasks.push(tokio::spawn(http1_get_ok(addr)));
        tasks.push(tokio::spawn(echo4_roundtrip(addr)));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

/// Derived from example_recursive: a MuxListener is fed directly into
/// from_incoming, and the inner mux re-sniffs the replayed preface --
/// end-to-end without boxing.
#[tokio::test]
async fn test_recursive_mux() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut outer = CMux::new(listener);
    let h2l = outer.route(Http2::new());
    let outer_any = outer.route(Any);
    tokio::spawn(outer.serve());
    spawn_echo4_server(outer_any);

    let mut inner = CMux::from_incoming(h2l);
    let mut grpcl = inner.route(Http2HeaderFieldPrefix::new(
        "content-type",
        "application/grpc",
    ));
    let mut other_h2 = inner.route(Any);
    tokio::spawn(inner.serve());

    // (a) grpc-shaped h2 -> inner grpc route.
    let mut ca = TcpStream::connect(addr).await.unwrap();
    ca.write_all(&h2_client_bytes(
        &[("content-type", "application/grpc+proto")],
        END_HEADERS,
    ))
    .await
    .unwrap();
    let mut conn = tokio::time::timeout(Duration::from_secs(5), grpcl.accept())
        .await
        .expect("inner grpc route")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;

    // (b) other h2 -> inner Any.
    let mut cb = TcpStream::connect(addr).await.unwrap();
    cb.write_all(&h2_client_bytes(
        &[("content-type", "text/html")],
        END_HEADERS,
    ))
    .await
    .unwrap();
    let mut conn = tokio::time::timeout(Duration::from_secs(5), other_h2.accept())
        .await
        .expect("inner any route")
        .unwrap();
    assert_reads_prefix(&mut conn, H2_PREFACE).await;

    // (c) non-h2 -> outer Any.
    echo4_roundtrip(addr).await;
}
