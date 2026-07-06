//! tokio-cmux: connection multiplexing for Tokio.
//!
//! Sniffs the first bytes of each accepted connection (without consuming
//! them) and routes it to one of several virtual listeners, so gRPC,
//! HTTP/1, HTTP/2 and TLS servers can share a single port.
//!
//! Port of the Go library [soheilhy/cmux](https://github.com/soheilhy/cmux).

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
