use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

/// TLS record-layer legacy versions usable in [`Tls::versions`].
///
/// **There is deliberately no `Tls13` variant.** The version here is the
/// record layer's *legacy* version, not the negotiated one: a TLS 1.3
/// ClientHello always carries 0x0301 or 0x0303 (RFC 8446), so the default
/// set already covers TLS 1.3, and a hypothetical 0x0304 prefix would
/// never match any real handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVersion {
    /// SSL 3.0 (0x0300)
    Ssl30,
    /// TLS 1.0 (0x0301)
    Tls10,
    /// TLS 1.1 (0x0302)
    Tls11,
    /// TLS 1.2 (0x0303)
    Tls12,
}

impl TlsVersion {
    fn record_prefix(self) -> [u8; 3] {
        let minor = match self {
            TlsVersion::Ssl30 => 0x00,
            TlsVersion::Tls10 => 0x01,
            TlsVersion::Tls11 => 0x02,
            TlsVersion::Tls12 => 0x03,
        };
        // 0x16 = handshake record
        [0x16, 0x03, minor]
    }
}

/// Matches TLS handshakes by their 3-byte record prefix
/// `0x16, major, minor`.
///
/// **Warning:** narrowing with [`Tls::versions`] (e.g. `[Tls12]`) does
/// NOT keep TLS 1.3 clients out — their ClientHello records claim
/// 0x0301/0x0303 at this layer. Version negotiation belongs to your TLS
/// library, not to this matcher.
#[derive(Debug, Clone)]
pub struct Tls {
    inner: Prefix,
}

impl Tls {
    /// Match the default version set SSL3.0–TLS1.2 (which, at the record
    /// layer, also covers TLS 1.3 ClientHellos).
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Tls::versions([
            TlsVersion::Ssl30,
            TlsVersion::Tls10,
            TlsVersion::Tls11,
            TlsVersion::Tls12,
        ])
    }

    /// Match only the given record-layer versions. Read the type-level
    /// warning before narrowing.
    pub fn versions<I: IntoIterator<Item = TlsVersion>>(versions: I) -> Self {
        let prefixes: Vec<[u8; 3]> = versions
            .into_iter()
            .map(TlsVersion::record_prefix)
            .collect();
        assert!(!prefixes.is_empty(), "Tls::versions: empty version set");
        Tls {
            inner: Prefix::new(prefixes),
        }
    }
}

impl Matcher for Tls {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn matches_default_versions() {
        // Record-layer legacy versions: SSL3.0=0x0300 ... TLS1.2=0x0303.
        for minor in 0u8..=3 {
            let mut m = Tls::new();
            assert_eq!(
                m.advance(&[0x16, 0x03, minor], false),
                MatchResult::Matched,
                "0x03{minor:02x}"
            );
        }
    }

    /// A TLS 1.3 ClientHello's record version is always 0x0301 or 0x0303
    /// (RFC 8446), so the default set already covers it -- this asserts
    /// exactly that these two byte sequences hit.
    #[test]
    fn tls13_client_hello_record_versions_hit_default_set() {
        for minor in [0x01u8, 0x03] {
            let mut m = Tls::new();
            assert_eq!(m.advance(&[0x16, 0x03, minor], false), MatchResult::Matched);
        }
    }

    #[test]
    fn version_whitelist_narrows() {
        let mut m = Tls::versions([TlsVersion::Tls12]);
        assert_eq!(m.advance(&[0x16, 0x03, 0x03], false), MatchResult::Matched);
        let mut m = Tls::versions([TlsVersion::Tls11]);
        assert_eq!(
            m.advance(&[0x16, 0x03, 0x03], false),
            MatchResult::Unmatched
        );
    }

    #[test]
    fn non_tls_unmatched_immediately() {
        let mut m = Tls::new();
        assert_eq!(m.advance(b"GET", false), MatchResult::Unmatched);
    }

    #[test]
    fn incremental_needmore() {
        let mut m = Tls::new();
        assert_eq!(
            m.advance(&[0x16], false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(
            m.advance(&[0x16, 0x03], false),
            MatchResult::NeedMore { emit: None }
        );
    }
}
