//! tonic (gRPC health) and axum (HTTP) sharing a single port.
//!
//! Run: cargo run --example grpc_http --features tonic
//! Verify:
//!   grpcurl -plaintext 127.0.0.1:23456 grpc.health.v1.Health/Check
//!   curl http://127.0.0.1:23456/

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField, MuxConn, MuxListener};

struct AxumMuxListener {
    inner: MuxListener<TcpStream>,
    local: SocketAddr,
}

impl axum::serve::Listener for AxumMuxListener {
    type Io = MuxConn<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok(conn) => {
                    let peer = conn.get_ref().peer_addr().unwrap_or(self.local);
                    return (conn, peer);
                }
                Err(_) => std::future::pending::<()>().await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:23456").await?;
    let addr = listener.local_addr()?;
    let mut mux = CMux::new(listener);

    // Registration order is priority.
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    tokio::spawn(mux.serve());

    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let grpc = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health_service)
            .serve_with_incoming(grpc_l),
    );

    let router =
        axum::Router::new().route("/", axum::routing::get(|| async { "hello from axum\n" }));
    let http = tokio::spawn(async move {
        axum::serve(
            AxumMuxListener {
                inner: http_l,
                local: addr,
            },
            router,
        )
        .await
    });

    println!("serving gRPC health + HTTP on {addr}");
    let _ = tokio::try_join!(grpc, http)?;
    Ok(())
}
