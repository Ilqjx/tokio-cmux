//! Built-in [`Matcher`](crate::Matcher) implementations: [`Any`],
//! [`Prefix`], the HTTP/1 family ([`Http1Fast`], [`Http1`],
//! [`Http1HeaderField`], [`Http1HeaderFieldPrefix`]), [`Tls`], and the
//! HTTP/2 family ([`Http2`], [`Http2HeaderField`],
//! [`Http2HeaderFieldPrefix`] and their `SendSettings` variants).

mod any;
mod http1;
mod http2;
mod prefix;
mod tls;

pub use any::Any;
pub use http1::{Http1, Http1Fast, Http1HeaderField, Http1HeaderFieldPrefix};
pub use http2::{
    Http2, Http2HeaderField, Http2HeaderFieldPrefix, Http2HeaderFieldPrefixSendSettings,
    Http2HeaderFieldSendSettings,
};
pub use prefix::Prefix;
pub use tls::{Tls, TlsVersion};
