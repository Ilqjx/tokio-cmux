# tokio-cmux

Connection multiplexer for Tokio: sniff the first bytes of each accepted
connection (without consuming them) and route it to one of several virtual
listeners — so gRPC, HTTP/1, HTTP/2 and TLS servers can share one port.

A Rust port of [soheilhy/cmux](https://github.com/soheilhy/cmux) (Go).

## Usage: tonic (gRPC) + axum (HTTP) on one port

```rust
use tokio::net::TcpListener;
use tokio_cmux::{CMux, Http1Fast, Http2HeaderField};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("0.0.0.0:23456").await?;
    let mut mux = CMux::new(listener);

    // Registration order is priority order.
    let grpc_l = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
    let http_l = mux.route(Http1Fast::new());
    tokio::spawn(async move { mux.serve().await });

    // MuxListener implements Stream<Item = io::Result<MuxConn>>, and with
    // the `tonic` feature MuxConn implements Connected — it plugs straight
    // into tonic's serve_with_incoming:
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(my_grpc_service)
            .serve_with_incoming(grpc_l),
    );

    // Serve http_l with axum through a ~20-line serve::Listener adapter,
    // or consume it manually via http_l.accept().
    serve_http_with_axum(http_l).await
}
```

Sketch only — `my_grpc_service` / `serve_http_with_axum` are placeholders.
Complete runnable programs live in `examples/`:

- `examples/grpc_http.rs` — tonic health service + axum on one port
- `examples/tls.rs` — TLS and plaintext on one port
- `examples/recursive.rs` — a mux inside a mux

## Built-in matchers

| Matcher | Matches |
|---|---|
| `Any` | any connection (register last, as the fallback) |
| `Prefix` | arbitrary byte prefixes (patricia tree) |
| `Http1Fast` | HTTP method-name prefix (fast, optimistic) |
| `Http1` | a full HTTP/1 request line |
| `Http1HeaderField(Prefix)` | exact/prefix match on an HTTP/1 header |
| `Tls` | TLS handshake records (record-layer version) |
| `Http2` | the HTTP/2 client preface |
| `Http2HeaderField(Prefix)` | exact/prefix match on the first HTTP/2 header block |
| `...SendSettings` variants | same, but write the server SETTINGS back first (needed by Java gRPC clients — mind the connection-pollution warning in the rustdoc) |

## Limitations

- The protocol of a connection is decided once; protocol switching on an
  established connection is not supported.
- No sniff timeout by default (matching Go). Set `sniff_timeout` in
  production.

## Features

- `tonic`: implements `tonic::transport::server::Connected` for `MuxConn`.

## License

Apache-2.0. Ported from [soheilhy/cmux](https://github.com/soheilhy/cmux),
Copyright 2016 The CMux Authors.
