use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

const DEFAULT_HTTP_METHODS: [&str; 8] = [
    "OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT",
];

/// Optimistic HTTP/1 matcher: only checks that the connection starts with
/// a known HTTP method name (Go `HTTP1Fast`). A match does NOT guarantee a
/// valid HTTP request — use [`Http1`] for a slower, stricter check.
#[derive(Debug, Clone)]
pub struct Http1Fast {
    inner: Prefix,
}

impl Http1Fast {
    /// Match the eight standard HTTP method names.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Http1Fast {
            inner: Prefix::new(DEFAULT_HTTP_METHODS),
        }
    }

    /// Standard methods plus custom ones (e.g. `"PATCH"`).
    pub fn with_extra_methods<I, S>(extra: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let methods: Vec<Vec<u8>> = DEFAULT_HTTP_METHODS
            .iter()
            .map(|m| m.as_bytes().to_vec())
            .chain(extra.into_iter().map(|m| m.as_ref().as_bytes().to_vec()))
            .collect();
        Http1Fast {
            inner: Prefix::new(methods),
        }
    }
}

impl Matcher for Http1Fast {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}

/// Go's `maxHTTPRead` — applies only to [`Http1`]; do not reuse this for
/// other matchers.
const MAX_HTTP1_LINE: usize = 4096;
/// Safety cap for the header matchers (intentional difference: Go's
/// `http.ReadRequest` has no limit). Note the sans-io contract re-parses the
/// whole buffer on every advance, so a connection dripping one byte at a
/// time costs O(n^2) work (bounded, but steep) before the cap rejects it;
/// the connection-level backstop is `CMux::sniff_timeout`.
const MAX_HTTP1_HEADER_READ: usize = 1 << 20;
/// Header slots for a single `httparse` parse call. Exceeding this is
/// Unmatched (intentional difference; Go has no such cap).
const MAX_HEADERS: usize = 128;

/// Strict HTTP/1 matcher: parses the request line (via `httparse`) within
/// the first 4096 bytes. Reaching the cap without a line end means
/// `Unmatched`; at EOF the buffered bytes are retried as a full line even
/// without a CRLF (Go parity: `bufio.ReadLine` returns a truncated final
/// line with no error at real EOF).
///
/// Slightly stricter than Go's hand-rolled parser: only `HTTP/1.0`/`HTTP/1.1`
/// version literals are accepted and method tokens are validated per
/// RFC 7230 (`httparse` grammar), so malformed lines Go would tolerate are
/// `Unmatched` here.
#[derive(Debug, Clone, Copy, Default)]
pub struct Http1;

impl Http1 {
    /// New strict HTTP/1 matcher.
    pub fn new() -> Self {
        Http1
    }
}

impl Matcher for Http1 {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        let window = &data[..data.len().min(MAX_HTTP1_LINE)];
        // Aligns with Go's HTTP1(): only look at the first line (ReadLine
        // + parseRequestLine). We must not declare Matched from httparse's
        // parsed version before the line actually ends — httparse already
        // fills in `version` on seeing "GET / HTTP/1.1" (no CRLF yet), but
        // if the next byte turns out to be 'X' the whole line is invalid,
        // so the verdict would swing depending on where the packet
        // boundary happens to fall.
        match window.iter().position(|&b| b == b'\n') {
            None => {
                // Line not finished yet: pre-check the prefix we already
                // have — httparse's Err is monotonic (an invalid prefix
                // stays invalid no matter what gets appended), so we can
                // return Unmatched early without violating the
                // maximal-progress contract. No headers appear within a
                // single line, so one slot is enough.
                let mut headers = [httparse::EMPTY_HEADER; 1];
                let mut req = httparse::Request::new(&mut headers);
                if req.parse(window).is_err() {
                    return MatchResult::Unmatched;
                }
                // Cap first (before the eof retry): in Go, 4096 bytes without
                // a line end is bufio's ErrBufferFull -> isPrefix=true ->
                // false, regardless of EOF.
                if data.len() >= MAX_HTTP1_LINE {
                    return MatchResult::Unmatched;
                }
                if eof {
                    // Go bufio.ReadLine at real EOF returns the truncated line
                    // with err == nil / isPrefix == false, so a complete
                    // request line missing its CRLF still matches; synthesizing
                    // the terminator reproduces that. (An empty window
                    // synthesizes to "\r\n\r\n", which httparse's
                    // skip_empty_lines leaves Partial -> Unmatched, matching
                    // Go's io.EOF -> false on an empty buffer, so no special
                    // case is needed.)
                    let mut line = window.to_vec();
                    line.extend_from_slice(b"\r\n\r\n");
                    let mut headers = [httparse::EMPTY_HEADER; 1];
                    let mut req = httparse::Request::new(&mut headers);
                    return match req.parse(&line) {
                        Ok(httparse::Status::Complete(_)) => MatchResult::Matched,
                        _ => MatchResult::Unmatched,
                    };
                }
                MatchResult::NeedMore { emit: None }
            }
            Some(nl) => {
                // Parse only the request line: the line plus a synthesized
                // empty header block (any partial header bytes already
                // buffered after the line don't participate in the
                // decision — Go likewise only looks at the first line).
                let mut line = window[..=nl].to_vec();
                line.extend_from_slice(b"\r\n");
                let mut headers = [httparse::EMPTY_HEADER; 1];
                let mut req = httparse::Request::new(&mut headers);
                match req.parse(&line) {
                    Ok(httparse::Status::Complete(_)) => MatchResult::Matched,
                    _ => MatchResult::Unmatched,
                }
            }
        }
    }
}

/// Shared implementation: parse the complete request header block, then
/// compare the first value per Go's `Header.Get` semantics.
#[derive(Debug, Clone)]
struct H1Field {
    name: String,
    value: Vec<u8>,
    prefix_cmp: bool,
}

impl H1Field {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        let window = &data[..data.len().min(MAX_HTTP1_HEADER_READ)];
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut req = httparse::Request::new(&mut headers);
        match req.parse(window) {
            Err(_) => MatchResult::Unmatched,
            Ok(httparse::Status::Partial) => {
                if data.len() >= MAX_HTTP1_HEADER_READ || eof {
                    MatchResult::Unmatched
                } else {
                    MatchResult::NeedMore { emit: None }
                }
            }
            Ok(httparse::Status::Complete(_)) => {
                // Header.Get: only the first same-named header counts;
                // name lookup is ASCII case-insensitive.
                let got = req
                    .headers
                    .iter()
                    .find(|h| h.name.eq_ignore_ascii_case(&self.name))
                    .map(|h| trim_ows(h.value));
                match got {
                    None => MatchResult::Unmatched,
                    Some(v) => {
                        let hit = if self.prefix_cmp {
                            v.starts_with(&self.value[..])
                        } else {
                            v == &self.value[..]
                        };
                        if hit {
                            MatchResult::Matched
                        } else {
                            MatchResult::Unmatched
                        }
                    }
                }
            }
        }
    }
}

/// Trim leading/trailing OWS (space, tab) per RFC 7230 / Go `Header.Get`.
///
/// `httparse` already trims both sides of `Header::value` internally, so
/// in practice this is a no-op on data that came from it. It's kept as an
/// explicit, self-documenting step so the Go-`Header.Get` semantics don't
/// silently depend on an unstated implementation detail of `httparse`.
fn trim_ows(mut v: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = v {
        v = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = v {
        v = rest;
    }
    v
}

/// Matches the first HTTP/1 request whose header `name` has exactly
/// `value` (first occurrence only, OWS-trimmed, name case-insensitive —
/// Go `Header.Get` semantics).
///
/// Unlike Go cmux, `Host` is matchable like any other header (the Go
/// behavior — `HTTP1HeaderField("Host", …)` never matching — was an
/// accident of `http.ReadRequest`, not a design intent). Also unlike Go
/// (where `Header.Get` returns `""` for an absent header, so matching an
/// empty value hits requests *without* the header), an absent header
/// here is always `Unmatched`.
#[derive(Debug, Clone)]
pub struct Http1HeaderField(H1Field);

impl Http1HeaderField {
    /// Exact-value matcher for header `name`.
    pub fn new(name: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        Http1HeaderField(H1Field {
            name: name.into(),
            value: value.as_ref().to_vec(),
            prefix_cmp: false,
        })
    }
}

impl Matcher for Http1HeaderField {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.0.advance(data, eof)
    }
}

/// Like [`Http1HeaderField`] but matches when the value *starts with* the
/// given prefix.
#[derive(Debug, Clone)]
pub struct Http1HeaderFieldPrefix(H1Field);

impl Http1HeaderFieldPrefix {
    /// Value-prefix matcher for header `name`.
    pub fn new(name: impl Into<String>, value_prefix: impl AsRef<[u8]>) -> Self {
        Http1HeaderFieldPrefix(H1Field {
            name: name.into(),
            value: value_prefix.as_ref().to_vec(),
            prefix_cmp: true,
        })
    }
}

impl Matcher for Http1HeaderFieldPrefix {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.0.advance(data, eof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn http1fast_matches_all_default_methods() {
        for method in [
            "OPTIONS", "GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT",
        ] {
            let mut m = Http1Fast::new();
            let req = format!("{method} / HTTP/1.1\r\n\r\n");
            assert_eq!(
                m.advance(req.as_bytes(), false),
                MatchResult::Matched,
                "{method}"
            );
        }
    }

    #[test]
    fn http1fast_rejects_non_http() {
        let mut m = Http1Fast::new();
        assert_eq!(
            m.advance(&[0x16, 0x03, 0x01], false),
            MatchResult::Unmatched
        );
    }

    #[test]
    fn http1fast_extra_methods() {
        let mut m = Http1Fast::with_extra_methods(["PATCH"]);
        assert_eq!(
            m.advance(b"PATCH / HTTP/1.1\r\n", false),
            MatchResult::Matched
        );
        // Default methods still work.
        let mut m = Http1Fast::with_extra_methods(["PATCH"]);
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\n", false),
            MatchResult::Matched
        );
    }

    #[test]
    fn http1fast_incremental() {
        let mut m = Http1Fast::new();
        assert_eq!(
            m.advance(b"PO", false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(m.advance(b"POST", false), MatchResult::Matched);
    }

    // ---- Http1 ----

    #[test]
    fn http1_matches_after_request_line() {
        let mut m = Http1::new();
        // A complete request line (including CRLF) is enough to decide;
        // no need to wait for the headers to end.
        assert_eq!(
            m.advance(b"GET /index HTTP/1.1\r\n", false),
            MatchResult::Matched
        );
    }

    #[test]
    fn http1_rejects_garbage() {
        let mut m = Http1::new();
        assert_eq!(
            m.advance(&[0x16, 0x03, 0x01, 0x00], false),
            MatchResult::Unmatched
        );
    }

    #[test]
    fn http1_incremental_then_match() {
        let mut m = Http1::new();
        assert_eq!(
            m.advance(b"GET / HT", false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\n", false),
            MatchResult::Matched
        );
    }

    /// Cap rule: if the request line hasn't ended within 4096 bytes ->
    /// Unmatched (aligns with Go's `LimitedReader` truncation).
    #[test]
    fn http1_line_cap_4096() {
        let mut m = Http1::new();
        let long = [b"GET /".as_slice(), &vec![b'a'; 5000]].concat();
        assert_eq!(m.advance(&long, false), MatchResult::Unmatched);
    }

    #[test]
    fn http1_eof_before_line_end() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"GET / HTTP/1.", true), MatchResult::Unmatched);
    }

    /// Go alignment: bufio.ReadLine at real EOF yields the truncated line with
    /// err == nil, so a complete request line lacking its CRLF still matches.
    #[test]
    fn http1_eof_complete_line_without_crlf_matches() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"GET / HTTP/1.1", true), MatchResult::Matched);
    }

    /// A trailing bare CR (no LF) at EOF corrupts the version token in Go
    /// (ParseHTTPVersion("HTTP/1.1\r") fails) and is an httparse error here.
    #[test]
    fn http1_eof_trailing_bare_cr_unmatches() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"GET / HTTP/1.1\r", true), MatchResult::Unmatched);
    }

    /// Empty buffer at EOF: Go's ReadLine returns io.EOF -> false.
    #[test]
    fn http1_eof_empty_unmatches() {
        let mut m = Http1::new();
        assert_eq!(m.advance(b"", true), MatchResult::Unmatched);
    }

    // ---- Http1HeaderField / Prefix ----

    const REQ: &[u8] =
        b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Tenant:  staging \r\nX-Tenant: prod\r\n\r\n";

    #[test]
    fn header_field_exact_match_with_ows_trim() {
        // The value carries leading/trailing whitespace; it must be
        // trimmed before comparing (OWS trim).
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    /// Go `Header.Get` semantics: a repeated header only exposes its
    /// first value.
    #[test]
    fn header_field_uses_first_value_only() {
        let mut m = Http1HeaderField::new("X-Tenant", "prod");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    /// Header names are ASCII case-insensitive.
    #[test]
    fn header_field_name_case_insensitive() {
        let mut m = Http1HeaderField::new("x-tenant", "staging");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    /// Intentional difference: Go's `ReadRequest` deletes Host from
    /// `Header`, so it can never match there; this implementation
    /// treats Host as an ordinary header.
    #[test]
    fn header_field_host_is_visible() {
        let mut m = Http1HeaderField::new("Host", "example.com");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
    }

    #[test]
    fn header_field_absent_name_unmatched() {
        let mut m = Http1HeaderField::new("X-Missing", "1");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    #[test]
    fn header_field_prefix_variant() {
        let mut m = Http1HeaderFieldPrefix::new("X-Tenant", "stag");
        assert_eq!(m.advance(REQ, false), MatchResult::Matched);
        let mut m = Http1HeaderFieldPrefix::new("X-Tenant", "prod");
        assert_eq!(m.advance(REQ, false), MatchResult::Unmatched);
    }

    /// Headers not fully read yet -> NeedMore; still incomplete at the
    /// 1 MiB cap -> Unmatched. Few headers (< 128) times one huge value:
    /// makes sure this exercises the byte-cap branch, not TooManyHeaders
    /// (that's the next test).
    #[test]
    fn header_field_incremental_and_cap() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\nX-Ten", false),
            MatchResult::NeedMore { emit: None }
        );

        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        let mut huge = b"GET / HTTP/1.1\r\n".to_vec();
        let big_line = [b"X-Filler: ".as_slice(), &vec![b'a'; 20_000], b"\r\n"].concat();
        for _ in 0..60 {
            huge.extend_from_slice(&big_line); // 60 x ~20KB =~ 1.2 MiB, no terminating blank line
        }
        assert!(huge.len() > MAX_HTTP1_HEADER_READ);
        assert_eq!(m.advance(&huge, false), MatchResult::Unmatched);
    }

    /// More than 128 headers -> TooManyHeaders -> Unmatched (intentional
    /// difference: Go has no cap on header count).
    #[test]
    fn header_field_too_many_headers_unmatched() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        let mut req = b"GET / HTTP/1.1\r\n".to_vec();
        for i in 0..200 {
            req.extend_from_slice(format!("X-H{i}: v\r\n").as_bytes());
        }
        req.extend_from_slice(b"\r\n");
        assert_eq!(m.advance(&req, false), MatchResult::Unmatched);
    }

    #[test]
    fn header_field_eof_before_headers_end() {
        let mut m = Http1HeaderField::new("X-Tenant", "staging");
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\nX-Tenant: staging\r\n", true),
            MatchResult::Unmatched
        );
    }

    /// trim_ows itself must trim, independent of httparse's own value trimming.
    #[test]
    fn trim_ows_direct() {
        assert_eq!(trim_ows(b" \t staging \t "), b"staging");
        assert_eq!(trim_ows(b"staging"), b"staging");
        assert_eq!(trim_ows(b""), b"");
        assert_eq!(trim_ows(b" \t "), b"");
    }
}
