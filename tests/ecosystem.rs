#![cfg(feature = "tonic")]

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField, MuxConn, MuxListener};

/// Adapts a MuxListener into an axum 0.8 serve::Listener.
/// (The accept contract disallows failure: when the mux is closed we park
/// the future forever and let the test process teardown clean it up.)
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

#[tokio::test]
async fn tonic_and_axum_share_one_port() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut mux = CMux::new(listener);
    // Registration order is priority order: gRPC first. The tonic/h2 client
    // does not wait for the server SETTINGS frame before sending HEADERS, so a
    // plain Http2HeaderField suffices -- no SendSettings variant is needed.
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    let handle = mux.handle();
    tokio::spawn(mux.serve());

    // tonic-health gRPC server (fed by MuxListener's Stream + Connected impl).
    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health_service)
            .serve_with_incoming(grpc_l),
    );

    // axum HTTP server.
    let router = axum::Router::new().route("/", axum::routing::get(|| async { "hello" }));
    let axum_listener = AxumMuxListener {
        inner: http_l,
        local: addr,
    };
    tokio::spawn(async move {
        axum::serve(axum_listener, router).await.unwrap();
    });

    // Give both servers a moment to start (their accept loops must be ready;
    // we do not depend on precise timing beyond that).
    tokio::time::sleep(Duration::from_millis(100)).await;

    // gRPC client.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("grpc connect through mux");
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let resp = client
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check through mux");
    assert_eq!(
        resp.into_inner().status,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );

    // HTTP/1 client (raw TCP so we don't drag in another HTTP client dep).
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    c.read_to_end(&mut resp).await.unwrap();
    let s = String::from_utf8_lossy(&resp);
    assert!(s.starts_with("HTTP/1.1 200"), "{s}");
    assert!(s.ends_with("hello"), "{s}");

    handle.close();
}
