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
}
