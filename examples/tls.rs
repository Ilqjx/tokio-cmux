//! TLS and plaintext HTTP sharing a single port (mirrors Go example_tls).
//!
//! Run: cargo run --example tls
//! Verify:
//!   curl -k https://127.0.0.1:23457/
//!   curl http://127.0.0.1:23457/

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_cmux::{Any, CMux, Tls};
use tokio_rustls::rustls;

async fn respond_http1<IO: tokio::io::AsyncRead + AsyncWrite + Unpin>(mut conn: IO, body: &str) {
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
    let resp = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = conn.write_all(resp.as_bytes()).await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Self-signed certificate (use a real certificate in production).
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
    let cert_der = ck.cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::try_from(ck.signing_key.serialize_der())?;
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));

    let listener = TcpListener::bind("127.0.0.1:23457").await?;
    let addr = listener.local_addr()?;
    let mut mux = CMux::new(listener);
    let mut tls_l = mux.route(Tls::new());
    let mut plain_l = mux.route(Any);
    tokio::spawn(mux.serve());

    println!("serving TLS + plaintext on {addr}");

    let tls_srv = tokio::spawn(async move {
        while let Ok(conn) = tls_l.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(tls_conn) = acceptor.accept(conn).await {
                    respond_http1(tls_conn, "hello over TLS\n").await;
                }
            });
        }
    });
    let plain_srv = tokio::spawn(async move {
        while let Ok(conn) = plain_l.accept().await {
            tokio::spawn(respond_http1(conn, "hello plaintext\n"));
        }
    });

    let _ = tokio::try_join!(tls_srv, plain_srv)?;
    Ok(())
}
