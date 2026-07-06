mod support;

use std::time::Duration;

use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{
    Any, CMux, Http2, Http2HeaderField, Http2HeaderFieldPrefix, Http2HeaderFieldSendSettings,
    MatchResult, Matcher, MatcherExt,
};
// Note: `Http1Fast` and `std::io` are only needed by Task 21. Adding them
// here would trip the `clippy -D warnings` gate via `unused_imports`.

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
