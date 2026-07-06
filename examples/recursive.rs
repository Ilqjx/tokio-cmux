//! Recursive mux (mirrors Go example_recursive): outer mux splits by
//! protocol, and the matched HTTP/2 listener is wrapped by another mux
//! that splits by header — a MuxListener is itself a connection stream,
//! so it can be fed straight into CMux::from_incoming.
//!
//! Run: cargo run --example recursive
//! Verify (response is a raw text label, curl must allow HTTP/0.9):
//!   curl --http0.9 -s http://127.0.0.1:23458/   # -> route: not-h2
//! (For h2-preface clients, the two other routes are exercised in
//! tests/port_go.rs::test_recursive_mux.)

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio_cmux::{Any, CMux, Http2, Http2HeaderFieldPrefix, MuxListener};

fn spawn_label_server<IO>(mut l: MuxListener<IO>, label: &'static str)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Ok(mut conn) = l.accept().await {
            tokio::spawn(async move {
                let _ = conn.write_all(label.as_bytes()).await;
            });
        }
    });
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:23458").await?;
    let addr = listener.local_addr()?;

    let mut outer = CMux::new(listener);
    let h2_l = outer.route(Http2::new());
    let other_l = outer.route(Any);
    tokio::spawn(outer.serve());

    // Inner mux: split again on the HTTP/2 connections matched by the outer mux.
    let mut inner = CMux::from_incoming(h2_l);
    let grpc_l = inner.route(Http2HeaderFieldPrefix::new(
        "content-type",
        "application/grpc",
    ));
    let h2_other_l = inner.route(Any);
    tokio::spawn(inner.serve());

    spawn_label_server(grpc_l, "route: grpc-over-h2\n");
    spawn_label_server(h2_other_l, "route: other-h2\n");
    spawn_label_server(other_l, "route: not-h2\n");

    println!("recursive mux on {addr}");
    std::future::pending::<()>().await;
    Ok(())
}
