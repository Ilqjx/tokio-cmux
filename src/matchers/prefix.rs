use std::collections::HashMap;
use std::sync::Arc;

use crate::matcher::{MatchResult, Matcher};

/// Matches connections whose first bytes start with any of the given
/// patterns. Backed by a patricia tree ported from Go cmux.
#[derive(Debug, Clone)]
pub struct Prefix {
    tree: Arc<PtNode>,
    max_len: usize,
}

impl Prefix {
    /// Build from a non-empty pattern set.
    ///
    /// Note: an empty *pattern string* (e.g. `Prefix::new([""])`) has
    /// `max_len == 0` and matches every connection, behaving like
    /// [`Any`](crate::Any) — same as Go cmux. This is distinct from an empty
    /// *pattern set*, which panics (see below).
    ///
    /// # Panics
    /// Panics if `patterns` is empty.
    pub fn new<I, P>(patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: AsRef<[u8]>,
    {
        let pats: Vec<Vec<u8>> = patterns.into_iter().map(|p| p.as_ref().to_vec()).collect();
        assert!(!pats.is_empty(), "Prefix::new: empty pattern set");
        let max_len = pats.iter().map(|p| p.len()).max().unwrap_or(0);
        Prefix {
            tree: Arc::new(PtNode::build(pats)),
            max_len,
        }
    }
}

impl Matcher for Prefix {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        match self.tree.lookup(data, true) {
            PtOutcome::Match => MatchResult::Matched,
            PtOutcome::NoMatch => MatchResult::Unmatched,
            PtOutcome::NeedMore => {
                // Bound rule: it cannot happen that data is already no
                // shorter than the longest pattern yet still undecided
                // (`lookup` looks at no more than `max_len` bytes); this is
                // a double-insurance guard against hanging.
                if eof || data.len() >= self.max_len {
                    MatchResult::Unmatched
                } else {
                    MatchResult::NeedMore { emit: None }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PtOutcome {
    Match,
    NoMatch,
    /// Bytes so far are consistent with some pattern, but more are needed.
    NeedMore,
}

/// Direct translation of Go cmux's `ptNode` (the `newNode`/`splitPrefix`
/// structure is unchanged).
#[derive(Debug)]
pub(crate) struct PtNode {
    prefix: Vec<u8>,
    next: HashMap<u8, PtNode>,
    terminal: bool,
}

impl PtNode {
    pub(crate) fn build(strs: Vec<Vec<u8>>) -> PtNode {
        if strs.is_empty() {
            return PtNode {
                prefix: Vec::new(),
                next: HashMap::new(),
                terminal: true,
            };
        }
        if strs.len() == 1 {
            return PtNode {
                prefix: strs.into_iter().next().expect("len == 1 checked above"),
                next: HashMap::new(),
                terminal: true,
            };
        }

        let (prefix, rests) = split_prefix(strs);
        let mut terminal = false;
        let mut groups: HashMap<u8, Vec<Vec<u8>>> = HashMap::new();
        for rest in rests {
            if rest.is_empty() {
                terminal = true;
                continue;
            }
            groups.entry(rest[0]).or_default().push(rest[1..].to_vec());
        }

        let next = groups
            .into_iter()
            .map(|(first, rest_group)| (first, PtNode::build(rest_group)))
            .collect();

        PtNode {
            prefix,
            next,
            terminal,
        }
    }

    /// Three-state lookup. `prefix_mode=true` is Go's `matchPrefix`.
    pub(crate) fn lookup(&self, b: &[u8], prefix_mode: bool) -> PtOutcome {
        let l = self.prefix.len();
        if b.len() < l {
            // Not enough bytes to finish comparing this node's prefix:
            // consistent so far -> NeedMore, otherwise NoMatch.
            return if self.prefix[..b.len()] == *b {
                PtOutcome::NeedMore
            } else {
                PtOutcome::NoMatch
            };
        }
        if b[..l] != self.prefix[..] {
            return PtOutcome::NoMatch;
        }
        if self.terminal && (prefix_mode || b.len() == l) {
            return PtOutcome::Match;
        }
        if b.len() == l {
            // This node's bytes are exhausted without being terminal: only
            // a child subtree could still resolve it with more bytes.
            return if self.next.is_empty() {
                PtOutcome::NoMatch
            } else {
                PtOutcome::NeedMore
            };
        }
        match self.next.get(&b[l]) {
            None => PtOutcome::NoMatch,
            Some(child) => child.lookup(&b[l + 1..], prefix_mode),
        }
    }
}

/// Direct translation of Go's `splitPrefix`: finds the longest common
/// prefix of all strings and strips it off.
fn split_prefix(bss: Vec<Vec<u8>>) -> (Vec<u8>, Vec<Vec<u8>>) {
    if bss.is_empty() || bss[0].is_empty() {
        return (Vec::new(), bss);
    }
    if bss.len() == 1 {
        return (
            bss.into_iter().next().expect("len == 1 checked above"),
            vec![Vec::new()],
        );
    }

    let mut prefix = Vec::new();
    'outer: for i in 0.. {
        let Some(&cur) = bss[0].get(i) else {
            break;
        };
        for b in &bss[1..] {
            if b.get(i) != Some(&cur) {
                break 'outer;
            }
        }
        prefix.push(cur);
    }

    let rest = bss
        .into_iter()
        .map(|b| b[prefix.len()..].to_vec())
        .collect();
    (prefix, rest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    /// Port of Go's `testPTree`: for every registered string `s`, assert that
    /// `match(s)` hits, `matchPrefix(s+s)` hits, and `match(s+s)` misses,
    /// plus out-of-bounds/off-by-one probes on `s[:len-1]` and `s+"$"`.
    /// Go's two-state `false` splits into `NoMatch` or `NeedMore` in the
    /// three-state model, mapped as follows:
    ///   - `match(s+s)==false`          -> deterministic `NoMatch` (the extra
    ///     trailing bytes rule out an exact match)
    ///   - `match`/`matchPrefix(s[:len-1])` -> anything other than `Match` is
    ///     fine (Go only guards against panics here)
    fn assert_ptree(patterns: &[&str]) {
        let tree = PtNode::build(patterns.iter().map(|s| s.as_bytes().to_vec()).collect());
        for s in patterns {
            let b = s.as_bytes();
            let doubled = [b, b].concat();
            assert_eq!(tree.lookup(b, false), PtOutcome::Match, "match({s})");
            assert_eq!(
                tree.lookup(&doubled, true),
                PtOutcome::Match,
                "matchPrefix({s}{s})"
            );
            assert_ne!(
                tree.lookup(&doubled, false),
                PtOutcome::Match,
                "match({s}{s})"
            );
            let trunc = &b[..b.len() - 1];
            // Out-of-bounds/off-by-one probe (matching Go: only requires no
            // panic, does not assert the outcome -- in the overlapping
            // pattern set, `trunc` may itself be a registered pattern, in
            // which case Match is actually correct).
            let _ = tree.lookup(trunc, true);
            let _ = tree.lookup(trunc, false);
            let with_tail = [b, b"$".as_slice()].concat();
            assert_eq!(
                tree.lookup(&with_tail, true),
                PtOutcome::Match,
                "matchPrefix({s}$)"
            );
            assert_ne!(
                tree.lookup(&with_tail, false),
                PtOutcome::Match,
                "match({s}$)"
            );
        }
    }

    #[test]
    fn patricia_one_prefix() {
        assert_ptree(&["prefix"]);
    }

    #[test]
    fn patricia_non_overlapping() {
        assert_ptree(&["foo", "bar", "dummy"]);
    }

    #[test]
    fn patricia_overlapping() {
        assert_ptree(&["foo", "far", "farther", "boo", "ba", "bar"]);
    }

    /// Bytes arrive one at a time: partial-but-consistent -> `NeedMore`;
    /// full match -> `Matched`.
    #[test]
    fn prefix_incremental() {
        let mut m = Prefix::new(["GET", "POST"]);
        assert_eq!(m.advance(b"", false), MatchResult::NeedMore { emit: None });
        assert_eq!(m.advance(b"P", false), MatchResult::NeedMore { emit: None });
        assert_eq!(
            m.advance(b"PO", false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(m.advance(b"POST", false), MatchResult::Matched);
    }

    #[test]
    fn prefix_mismatch_is_immediate() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"X", false), MatchResult::Unmatched);
    }

    /// At eof there's no more waiting: even a partial-but-consistent match
    /// is decided `Unmatched` (design doc §4, Timeout and EOF).
    #[test]
    fn prefix_eof_cuts_needmore() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"GE", true), MatchResult::Unmatched);
    }

    /// A complete match at eof is still `Matched` ("decide whenever a
    /// decision is possible").
    #[test]
    fn prefix_eof_still_matches_complete() {
        let mut m = Prefix::new(["GET"]);
        assert_eq!(m.advance(b"GET", true), MatchResult::Matched);
    }

    /// Bound rule: once data length >= the longest pattern and still
    /// undecided -> must be `Unmatched` (`NeedMore` is forbidden). `lookup`
    /// naturally yields a definitive result well before this point; this
    /// test is a guard rail.
    #[test]
    fn prefix_never_needs_more_beyond_longest_pattern() {
        let mut m = Prefix::new(["abc", "abd"]);
        for data in [&b"abe"[..], b"abcz", b"zzzz"] {
            let r = m.advance(data, false);
            assert!(
                !matches!(r, MatchResult::NeedMore { .. }),
                "data={data:?} must be decided, got NeedMore"
            );
        }
    }
}
