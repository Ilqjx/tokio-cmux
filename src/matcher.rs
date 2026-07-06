use bytes::Bytes;

/// Outcome of feeding sniffed bytes to a [`Matcher`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MatchResult {
    /// The connection belongs to this route.
    Matched,
    /// The connection does not belong to this route; try the next one.
    Unmatched,
    /// Cannot decide with the bytes seen so far.
    NeedMore {
        /// Bytes the mux must write back to the client before waiting for
        /// more data (HTTP/2 server SETTINGS handshake). `None` for the
        /// common case.
        emit: Option<Bytes>,
    },
}

/// A sans-io protocol matcher: a synchronous state machine that never
/// touches the socket.
///
/// # Contract (normative — read before implementing a new matcher)
///
/// - `data` is the **entire** accumulated sniff buffer so far (not a
///   delta), and it is append-only across calls for one connection.
/// - `advance` MUST make maximal progress: return
///   [`MatchResult::NeedMore`] **only if** the decision truly cannot be
///   made from `data`. The mux blocks waiting for new socket bytes after
///   `NeedMore`; with no sniff timeout configured (the default) a lazy
///   matcher hangs the connection forever.
/// - A matcher with an inherent byte cap MUST return `Unmatched` (never
///   `NeedMore`) once the cap is reached without a decision.
/// - `eof == true` means no more data will arrive (peer closed or sniff
///   timeout fired): decide from what you have; if undecidable, return
///   `Unmatched`.
/// - Once `advance` returns `Matched` or `Unmatched` the mux stops calling
///   it for that connection; behavior of further calls is unspecified, so
///   implementations need not be idempotent past a terminal verdict.
pub trait Matcher: Send + 'static {
    /// Feed the accumulated buffer, get a three-state verdict.
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult;
}

impl<F> Matcher for F
where
    F: FnMut(&[u8], bool) -> MatchResult + Send + 'static,
{
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self(data, eof)
    }
}

/// Combinator extension: OR-composition mirroring Go's variadic
/// `Match(m1, m2, ...)`.
pub trait MatcherExt: Matcher + Sized {
    /// Try `self` first; only if it reaches `Unmatched` is `other`
    /// consulted (on the same accumulated buffer, in the same call —
    /// maximal progress). `NeedMore`/`emit` from the active matcher pass
    /// through untouched.
    fn or<B: Matcher>(self, other: B) -> Or<Self, B> {
        Or::new(self, other)
    }
}

impl<M: Matcher + Sized> MatcherExt for M {}

/// See [`MatcherExt::or`].
#[derive(Debug, Clone)]
pub struct Or<A, B> {
    a: A,
    b: B,
    on_b: bool,
}

impl<A: Matcher, B: Matcher> Or<A, B> {
    /// Compose two matchers; `a` has priority.
    pub fn new(a: A, b: B) -> Self {
        Or { a, b, on_b: false }
    }
}

impl<A: Matcher, B: Matcher> Matcher for Or<A, B> {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        if !self.on_b {
            match self.a.advance(data, eof) {
                MatchResult::Unmatched => self.on_b = true,
                other => return other,
            }
        }
        self.b.advance(data, eof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// A closure can be used directly as a Matcher.
    #[test]
    fn closure_is_matcher() {
        let mut m = |data: &[u8], _eof: bool| {
            if data.len() >= 3 {
                MatchResult::Matched
            } else {
                MatchResult::NeedMore { emit: None }
            }
        };
        assert_eq!(
            m.advance(b"ab", false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(m.advance(b"abc", false), MatchResult::Matched);
    }

    /// dyn Matcher is object-safe (the mux holds matchers internally as Box<dyn Matcher>).
    #[test]
    fn object_safe() {
        let mut boxed: Box<dyn Matcher> = Box::new(|_: &[u8], _: bool| MatchResult::Matched);
        assert_eq!(boxed.advance(b"", false), MatchResult::Matched);
    }

    /// or(): before m1 reaches a terminal state, m2 is never consulted; m1's NeedMore/emit passes through untouched.
    #[test]
    fn or_drives_first_to_terminal_state_first() {
        let first = |data: &[u8], _eof: bool| {
            if data.len() < 2 {
                MatchResult::NeedMore {
                    emit: Some(Bytes::from_static(b"S")),
                }
            } else {
                MatchResult::Unmatched
            }
        };
        // If m2 were consulted before m1 reaches a terminal state, it would match first and the test would fail.
        let second = |_: &[u8], _: bool| MatchResult::Matched;
        let mut or = first.or(second);

        assert_eq!(
            or.advance(b"a", false),
            MatchResult::NeedMore {
                emit: Some(Bytes::from_static(b"S"))
            }
        );
        // m1 returns Unmatched within this call -> m2 is consulted immediately in the same call -> Matched.
        assert_eq!(or.advance(b"ab", false), MatchResult::Matched);
    }

    /// or(): once m1 is Unmatched, subsequent calls go only to m2 (m1 is never replayed).
    #[test]
    fn or_sticks_to_second_after_first_unmatches() {
        let mut first_calls = 0usize;
        let mut or = Or::new(
            move |_: &[u8], _: bool| {
                first_calls += 1;
                assert_eq!(first_calls, 1, "m1 must not be consulted again");
                MatchResult::Unmatched
            },
            |data: &[u8], _: bool| {
                if data.len() < 2 {
                    MatchResult::NeedMore { emit: None }
                } else {
                    MatchResult::Matched
                }
            },
        );
        assert_eq!(
            or.advance(b"a", false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(or.advance(b"ab", false), MatchResult::Matched);
    }

    /// or() chain: mirrors Go's TestMultipleMatchers semantics (unmatch, match, unmatch).
    #[test]
    fn or_chain_three() {
        let unmatch = |_: &[u8], _: bool| MatchResult::Unmatched;
        let matched = |_: &[u8], _: bool| MatchResult::Matched;
        let unmatch2 = |_: &[u8], _: bool| MatchResult::Unmatched;
        let mut m = unmatch.or(matched).or(unmatch2);
        assert_eq!(m.advance(b"x", false), MatchResult::Matched);
    }

    /// or(): both sides unmatched -> the combinator itself reports Unmatched.
    #[test]
    fn or_unmatches_when_both_unmatch() {
        let unmatch = |_: &[u8], _: bool| MatchResult::Unmatched;
        let unmatch2 = |_: &[u8], _: bool| MatchResult::Unmatched;
        let mut m = unmatch.or(unmatch2);
        assert_eq!(m.advance(b"x", false), MatchResult::Unmatched);
    }

    /// or(): eof flag propagates to the second matcher in the same call.
    #[test]
    fn or_propagates_eof_to_second() {
        let first = |_: &[u8], _: bool| MatchResult::Unmatched;
        let second = |_: &[u8], eof: bool| {
            if eof {
                MatchResult::Matched
            } else {
                MatchResult::Unmatched
            }
        };
        let mut m = first.or(second);
        assert_eq!(m.advance(b"x", true), MatchResult::Matched);
    }
}
