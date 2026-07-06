//! Connection multiplexing for Tokio: sniff the first bytes of each
//! accepted connection (without consuming them) and route it to one of
//! several virtual listeners, so gRPC, HTTP/1, HTTP/2 and TLS servers can
//! share a single port.
//!
//! Port of the Go library [soheilhy/cmux](https://github.com/soheilhy/cmux)
//! (Apache-2.0, same as this crate).
//!
//! # Example
//!
//! ```no_run
//! use tokio::net::TcpListener;
//! use tokio_cmux::{Any, CMux, Http1Fast, Http2HeaderField};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let listener = TcpListener::bind("0.0.0.0:23456").await?;
//! let mut mux = CMux::new(listener);
//!
//! // Registration order is priority order.
//! let grpc = mux.route(Http2HeaderField::new("content-type", "application/grpc"));
//! let http = mux.route(Http1Fast::new());
//! let any = mux.route(Any);
//!
//! let handle = mux.handle();
//! tokio::spawn(async move { mux.serve().await });
//!
//! // MuxListener implements Stream<Item = io::Result<MuxConn>>: it can be
//! // fed directly to tonic's serve_with_incoming / hyper; axum via a small
//! // serve::Listener adapter (see examples/grpc_http.rs); or consumed by
//! // hand through accept().
//! # let _ = (grpc, http, any, handle);
//! # Ok(())
//! # }
//! ```
//!
//! # Limitations (same as the Go original)
//!
//! - A connection's protocol is decided once; protocol switching on an
//!   established connection is not supported.
//! - Matchers run in registration order; [`Any`] should be registered last.
//! - No sniff timeout by default: silent clients tie up a matcher task and
//!   an fd, and a hostile HTTP/2 CONTINUATION stream can grow the sniff
//!   buffer without bound — production deployments should set
//!   [`CMux::sniff_timeout`].

#![warn(missing_docs)]

mod conn;
mod error;
mod http2;
mod listener;
mod matcher;
pub mod matchers;
mod mux;

pub use conn::MuxConn;
pub use error::{CmuxError, ServerClosed};
pub use listener::MuxListener;
pub use matcher::{MatchResult, Matcher, MatcherExt, Or};
pub use matchers::{
    Any, Http1, Http1Fast, Http1HeaderField, Http1HeaderFieldPrefix, Http2, Http2HeaderField,
    Http2HeaderFieldPrefix, Http2HeaderFieldPrefixSendSettings, Http2HeaderFieldSendSettings,
    Prefix, Tls, TlsVersion,
};
pub use mux::{CMux, CmuxHandle};
