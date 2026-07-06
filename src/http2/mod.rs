// The internal http2 module has no consumer in the lib target until Task 13
// (the HTTP/2 matcher) wires it in; rustc's dead_code lint would block the
// commit under `-D warnings`. Allow it here temporarily and remove this
// attribute once Task 13 lands.
#[allow(dead_code)]
pub(crate) mod frame;
#[allow(dead_code)]
pub(crate) mod hpack;
