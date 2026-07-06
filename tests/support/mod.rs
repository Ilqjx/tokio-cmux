//! Shared helpers for integration tests: h2 frame construction, a minimal
//! HPACK encoder, tiny HTTP/1 and echo servers/clients. Only the minimum
//! required by the tests is implemented.
#![allow(dead_code)] // Each test file consumes only what it needs.

use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_cmux::MuxListener;

pub const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub const END_HEADERS: u8 = 0x4;
pub const END_STREAM: u8 = 0x1;
/// Wire bytes of an empty server SETTINGS frame.
pub const SERVER_SETTINGS_WIRE: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];

pub fn h2_frame(typ: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut f = vec![
        (len >> 16) as u8,
        (len >> 8) as u8,
        len as u8,
        typ,
        flags,
        (stream_id >> 24) as u8 & 0x7f,
        (stream_id >> 16) as u8,
        (stream_id >> 8) as u8,
        stream_id as u8,
    ];
    f.extend_from_slice(payload);
    f
}

/// HPACK literal without indexing (RFC 7541 section 6.2.2, leading byte
/// 0x00), new name, no Huffman: enough for tests.
pub fn hpack_literal(name: &str, value: &str) -> Vec<u8> {
    assert!(name.len() < 127 && value.len() < 127);
    let mut b = vec![0x00, name.len() as u8];
    b.extend_from_slice(name.as_bytes());
    b.push(value.len() as u8);
    b.extend_from_slice(value.as_bytes());
    b
}

pub fn h2_headers(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
    let frag: Vec<u8> = fields
        .iter()
        .flat_map(|(n, v)| hpack_literal(n, v))
        .collect();
    h2_frame(0x1, flags, 1, &frag)
}

pub fn h2_settings(ack: bool) -> Vec<u8> {
    h2_frame(0x4, if ack { 0x1 } else { 0 }, 0, &[])
}

/// Full client opening: preface + a single HEADERS frame.
pub fn h2_client_bytes(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
    let mut w = H2_PREFACE.to_vec();
    w.extend_from_slice(&h2_headers(fields, flags));
    w
}

/// Minimal HTTP/1 responder: read until blank line, reply 200 + "http1",
/// close the connection.
pub async fn serve_http1_conn<IO: AsyncRead + AsyncWrite + Unpin>(mut conn: IO) {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match conn.read(&mut byte).await {
            Ok(0) | Err(_) => return,
            Ok(_) => buf.push(byte[0]),
        }
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let _ = conn
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhttp1")
        .await;
}

/// HTTP/1 server that drains a routed listener.
pub fn spawn_http1_server<IO>(mut l: MuxListener<IO>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(conn) = l.accept().await {
            tokio::spawn(serve_http1_conn(conn));
        }
    });
}

/// Minimal HTTP/1 GET; asserts 200 with body "http1".
pub async fn http1_get_ok(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    assert_http1_ok(&mut c).await;
}

/// Staged-send variant: send "P", then the rest. Exercises the critical
/// path inside an or() combinator where the first matcher yields
/// NeedMore -> Unmatched and the second matcher then matches.
pub async fn http1_post_ok_staged(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"P").await.unwrap();
    c.flush().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    c.write_all(b"OST / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    assert_http1_ok(&mut c).await;
}

async fn assert_http1_ok(c: &mut TcpStream) {
    let mut resp = Vec::new();
    c.read_to_end(&mut resp).await.unwrap();
    let s = String::from_utf8_lossy(&resp);
    assert!(s.starts_with("HTTP/1.1 200"), "unexpected response: {s}");
    assert!(s.ends_with("http1"), "unexpected body: {s}");
}

/// Minimal "RPC" (playing the role of Go's net/rpc): echo a 4-byte request
/// back verbatim.
pub fn spawn_echo4_server<IO>(mut l: MuxListener<IO>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(mut conn) = l.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4];
                if conn.read_exact(&mut buf).await.is_ok() {
                    let _ = conn.write_all(&buf).await;
                }
            });
        }
    });
}

pub async fn echo4_roundtrip(addr: SocketAddr) {
    let mut c = TcpStream::connect(addr).await.unwrap();
    let req = [0xde, 0xad, 0xbe, 0xef];
    c.write_all(&req).await.unwrap();
    let mut resp = [0u8; 4];
    c.read_exact(&mut resp).await.unwrap();
    assert_eq!(req, resp);
}

/// Assert that the connection's next bytes start with `expected`.
pub async fn assert_reads_prefix<IO: AsyncRead + Unpin>(conn: &mut IO, expected: &[u8]) {
    let mut buf = vec![0u8; expected.len()];
    conn.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, expected);
}

/// Single-duplex incoming source, kept alive by a trailing pending stream.
/// A finite source draining out = root listener closing = serve returns
/// immediately and cancels in-flight sniffing (correct semantics, but it
/// would cancel "iter of one connection" style tests before sniffing).
pub fn single_duplex_incoming(
    server: tokio::io::DuplexStream,
) -> impl futures_core::Stream<Item = std::io::Result<tokio::io::DuplexStream>> {
    use tokio_stream::StreamExt as _;
    tokio_stream::iter([Ok(server)]).chain(tokio_stream::pending())
}
