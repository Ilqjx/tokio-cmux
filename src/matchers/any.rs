use crate::matcher::{MatchResult, Matcher};

/// Matches any connection unconditionally. Register it **last** — routes
/// are tried in registration order and `Any` swallows everything.
#[derive(Debug, Clone, Copy, Default)]
pub struct Any;

impl Matcher for Any {
    fn advance(&mut self, _data: &[u8], _eof: bool) -> MatchResult {
        MatchResult::Matched
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    #[test]
    fn any_always_matches() {
        let mut m = Any;
        assert_eq!(m.advance(b"", false), MatchResult::Matched);
        assert_eq!(m.advance(b"whatever", true), MatchResult::Matched);
    }
}
