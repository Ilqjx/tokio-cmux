use bytes::Bytes;

use crate::http2::frame::{FrameEvent, FrameOutcome, FrameReader};
use crate::http2::hpack::HpackDecoder;
use crate::matcher::{MatchResult, Matcher};
use crate::matchers::Prefix;

/// The 24-byte HTTP/2 client preface.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// The empty server SETTINGS frame (the on-wire bytes of Go's
/// `framer.WriteSettings()` with no arguments).
const SERVER_SETTINGS: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];
/// Aligns with Go's `hpack.NewDecoder(4<<10, ...)`.
const HPACK_TABLE_SIZE: usize = 4 << 10;

/// Matches HTTP/2 connections by the 24-byte client preface.
#[derive(Debug, Clone)]
pub struct Http2 {
    inner: Prefix,
}

impl Http2 {
    /// New preface matcher.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Http2 {
            inner: Prefix::new([H2_PREFACE]),
        }
    }
}

impl Matcher for Http2 {
    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        self.inner.advance(data, eof)
    }
}

/// Shared state machine backing all four public header-field matcher
/// variants.
#[derive(Debug, Clone)]
struct H2Field {
    name: Vec<u8>,
    value: Vec<u8>,
    prefix_cmp: bool,
    send_settings: bool,
    // ---- parse progress carried across advance() calls ----
    consumed: usize,
    preface_done: bool,
    reader: FrameReader,
    hpack: HpackDecoder,
    name_seen: bool,
    value_matched: bool,
    settings_sent: bool,
    pending_settings: bool,
}

impl H2Field {
    fn new(
        name: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        prefix_cmp: bool,
        send_settings: bool,
    ) -> Self {
        H2Field {
            name: name.into(),
            value: value.into(),
            prefix_cmp,
            send_settings,
            consumed: 0,
            preface_done: false,
            reader: FrameReader::default(),
            hpack: HpackDecoder::new(HPACK_TABLE_SIZE),
            name_seen: false,
            value_matched: false,
            settings_sent: false,
            pending_settings: false,
        }
    }

    /// Build the `NeedMore` result, folding in the (at most once ever)
    /// server-SETTINGS write-back for the `SendSettings` variants.
    ///
    /// Intentional benign difference from Go: Go's `matchHTTP2Field` calls
    /// `framer.WriteSettings()` eagerly for *every* non-ACK client SETTINGS
    /// frame it reads, with no deduplication, because it runs to
    /// completion against a blocking `io.Reader` and can write to the
    /// connection at any point mid-loop. Here, `advance()` may be called
    /// again with the exact same bytes (no new data), and `Matched` /
    /// `Unmatched` cannot carry an `emit` payload -- so instead of writing
    /// back the instant a client SETTINGS frame is seen, we defer the
    /// write-back to the point where we would otherwise return `NeedMore`,
    /// and send it at most once via `settings_sent`. If a decision
    /// (Matched/Unmatched) is reachable later within the very same
    /// `advance()` call that observed the client SETTINGS frame, the
    /// write-back is skipped entirely -- there is no wire benefit to a
    /// SETTINGS frame the caller is about to stop reading from anyway.
    fn need_more(&mut self, eof: bool) -> MatchResult {
        if eof {
            // Writing back after EOF is both pointless and would pollute
            // the connection (design doc §4).
            return MatchResult::Unmatched;
        }
        let emit = if self.send_settings && self.pending_settings && !self.settings_sent {
            self.settings_sent = true;
            self.pending_settings = false;
            Some(Bytes::from_static(&SERVER_SETTINGS))
        } else {
            None
        };
        MatchResult::NeedMore { emit }
    }

    fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
        if !self.preface_done {
            if data.len() < H2_PREFACE.len() {
                return if H2_PREFACE[..data.len()] == *data {
                    self.need_more(eof)
                } else {
                    MatchResult::Unmatched
                };
            }
            if &data[..H2_PREFACE.len()] != H2_PREFACE {
                return MatchResult::Unmatched;
            }
            self.preface_done = true;
            self.consumed = H2_PREFACE.len();
        }

        // The sniff buffer is append-only across calls (Matcher contract), so
        // the persistent cursor can never point past the accumulated data.
        debug_assert!(
            data.len() >= self.consumed,
            "sniff buffer must be append-only"
        );

        loop {
            match self.reader.next_frame(&data[self.consumed..]) {
                FrameOutcome::NeedMore => return self.need_more(eof),
                FrameOutcome::Invalid => return MatchResult::Unmatched,
                FrameOutcome::Frame { event, consumed } => {
                    self.consumed += consumed;
                    match event {
                        FrameEvent::Skipped => {}
                        FrameEvent::Settings { ack } => {
                            if !ack && !self.settings_sent {
                                self.pending_settings = true;
                            }
                        }
                        FrameEvent::HeaderBlock {
                            fragment,
                            end_headers,
                        } => {
                            // Split borrow: the callback only touches the
                            // decision flags, never the parse state, so it
                            // can be pre-extracted disjointly from
                            // `self.hpack`.
                            let (name, value, prefix_cmp) =
                                (&self.name, &self.value, self.prefix_cmp);
                            let (name_seen, value_matched) =
                                (&mut self.name_seen, &mut self.value_matched);
                            let ok = self.hpack.decode_fragment(fragment, &mut |n, v| {
                                if n == &name[..] {
                                    *name_seen = true;
                                    let hit = if prefix_cmp {
                                        v.starts_with(&value[..])
                                    } else {
                                        v == &value[..]
                                    };
                                    if hit {
                                        *value_matched = true;
                                    }
                                }
                            });
                            if ok.is_err() {
                                return MatchResult::Unmatched;
                            }
                            if end_headers && self.hpack.finish().is_err() {
                                return MatchResult::Unmatched;
                            }
                            // Decision granularity = frame fragment: check
                            // after processing this frame. Terminal once
                            // the target name has appeared, or the first
                            // header block has ended.
                            if self.name_seen || end_headers {
                                return if self.name_seen && self.value_matched {
                                    MatchResult::Matched
                                } else {
                                    MatchResult::Unmatched
                                };
                            }
                        }
                    }
                }
            }
        }
    }
}

macro_rules! h2_field_matcher {
    ($(#[$doc:meta])* $name:ident, prefix_cmp: $p:expr, send_settings: $s:expr) => {
        $(#[$doc])*
        #[derive(Debug, Clone)]
        pub struct $name(H2Field);

        impl $name {
            /// Builds the matcher. `name` must already be in on-wire form
            /// (HTTP/2 header names are always lowercase); the comparison
            /// is an exact byte comparison with no case folding (aligns
            /// with Go).
            pub fn new(name: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Self {
                $name(H2Field::new(
                    name.as_ref().to_vec(),
                    value.as_ref().to_vec(),
                    $p,
                    $s,
                ))
            }
        }

        impl Matcher for $name {
            fn advance(&mut self, data: &[u8], eof: bool) -> MatchResult {
                self.0.advance(data, eof)
            }
        }
    };
}

h2_field_matcher!(
    /// Matches the first HTTP/2 header block whose header `name` equals
    /// `value` (any occurrence -- sticky OR across repeats). Unmatches at
    /// `END_HEADERS` if the name never appeared.
    Http2HeaderField, prefix_cmp: false, send_settings: false
);
h2_field_matcher!(
    /// Like [`Http2HeaderField`] but matches when the value *starts with*
    /// the given prefix.
    Http2HeaderFieldPrefix, prefix_cmp: true, send_settings: false
);
h2_field_matcher!(
    /// [`Http2HeaderField`] variant that writes the server SETTINGS frame
    /// back while still waiting for data -- required by clients (Java
    /// gRPC) that won't send HEADERS before seeing server SETTINGS.
    ///
    /// # Connection-pollution warning
    ///
    /// This matcher may write the server SETTINGS and *then* return
    /// `Unmatched` (value mismatch). The connection falls through to the
    /// next route with bytes on the wire its handler never sent -- and the
    /// client will ACK them, which h2-based servers (tonic/hyper) treat as
    /// a protocol error. Prefer [`Http2HeaderField`]; if you need this
    /// variant, make it your only (or last) HTTP/2-class route.
    Http2HeaderFieldSendSettings, prefix_cmp: false, send_settings: true
);
h2_field_matcher!(
    /// Prefix-compare variant of [`Http2HeaderFieldSendSettings`]. Same
    /// connection-pollution warning applies.
    Http2HeaderFieldPrefixSendSettings, prefix_cmp: true, send_settings: true
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{MatchResult, Matcher};

    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    fn frame(typ: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut f = vec![
            (len >> 16) as u8,
            (len >> 8) as u8,
            len as u8,
            typ,
            flags,
            (stream_id >> 24) as u8 & 0x7f,
            (stream_id >> 16) as u8,
            (stream_id >> 8) as u8,
            stream_id as u8,
        ];
        f.extend_from_slice(payload);
        f
    }

    /// Literal (not indexed, new name) HPACK encoding: enough for testing.
    fn hpack_literal(name: &str, value: &str) -> Vec<u8> {
        let mut b = vec![0x00, name.len() as u8];
        b.extend_from_slice(name.as_bytes());
        b.push(value.len() as u8);
        b.extend_from_slice(value.as_bytes());
        b
    }

    fn headers_frame(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
        let frag: Vec<u8> = fields
            .iter()
            .flat_map(|(n, v)| hpack_literal(n, v))
            .collect();
        frame(0x1, flags, 1, &frag)
    }

    const END_HEADERS: u8 = 0x4;
    const END_STREAM: u8 = 0x1;

    // ---- Http2 (preface prefix) ----

    #[test]
    fn http2_preface() {
        let mut m = Http2::new();
        assert_eq!(
            m.advance(&PREFACE[..5], false),
            MatchResult::NeedMore { emit: None }
        );
        assert_eq!(m.advance(PREFACE, false), MatchResult::Matched);
        let mut m = Http2::new();
        assert_eq!(m.advance(b"GET / HTTP/1.1", false), MatchResult::Unmatched);
    }

    // ---- Http2HeaderField ----

    fn wire(fields: &[(&str, &str)], flags: u8) -> Vec<u8> {
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&headers_frame(fields, flags));
        w
    }

    #[test]
    fn header_field_match() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(
            &[("content-type", "application/grpc")],
            END_HEADERS | END_STREAM,
        );
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    #[test]
    fn header_field_value_mismatch() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "text/html")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// Design doc §5, decision condition 1: target name still absent at
    /// END_HEADERS -> Unmatched. (Go's own test suite does not cover this
    /// case, so this port must add it.)
    #[test]
    fn header_field_absent_at_end_headers_unmatches() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("x-other", "1")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// Sticky-OR: when the target name repeats within one fragment, any
    /// matching occurrence wins -- "unmatch on the first non-matching
    /// occurrence" would invert Go's actual routing result, and is
    /// forbidden.
    #[test]
    fn header_field_repeated_name_sticky_or() {
        let mut m = Http2HeaderField::new("x-tenant", "prod");
        let w = wire(
            &[("x-tenant", "staging"), ("x-tenant", "prod")],
            END_HEADERS,
        );
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// Decision granularity is the frame fragment: when the target name
    /// appears in a HEADERS frame without END_HEADERS, the decision fires
    /// as soon as that frame is processed (no need to wait for
    /// CONTINUATION).
    #[test]
    fn decision_at_fragment_containing_name() {
        let mut m = Http2HeaderField::new("x-t", "1");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&headers_frame(&[("x-t", "1")], 0)); // no END_HEADERS
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// Byte-by-byte arrival goes through NeedMore.
    #[test]
    fn incremental_needmore_then_match() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc")], END_HEADERS);
        for cut in [3usize, 24, 30] {
            assert_eq!(
                m.advance(&w[..cut], false),
                MatchResult::NeedMore { emit: None },
                "cut={cut}"
            );
        }
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// A mismatched preface is Unmatched immediately.
    #[test]
    fn wrong_preface_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        assert_eq!(
            m.advance(b"GET / HTTP/1.1\r\n", false),
            MatchResult::Unmatched
        );
    }

    /// Illegal frame order (a CONTINUATION with no preceding HEADERS) ->
    /// Unmatched.
    #[test]
    fn bad_frame_order_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x9, END_HEADERS, 1, &hpack_literal("a", "b")));
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    /// A header block split across HEADERS + CONTINUATION is reassembled
    /// correctly before deciding.
    #[test]
    fn continuation_completes_block() {
        let mut m = Http2HeaderField::new("x-late", "yes");
        let frag = hpack_literal("x-late", "yes");
        let (a, b) = frag.split_at(3); // split across two frames (exercises save_buf)
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x1, 0, 1, a));
        w.extend_from_slice(&frame(0x9, END_HEADERS, 1, b));
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// EOF with no decision yet -> Unmatched.
    #[test]
    fn eof_unmatches() {
        let mut m = Http2HeaderField::new("a", "b");
        assert_eq!(m.advance(PREFACE, true), MatchResult::Unmatched);
    }

    // ---- Prefix variant ----

    #[test]
    fn header_field_prefix() {
        let mut m = Http2HeaderFieldPrefix::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc+proto")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
        let mut m = Http2HeaderFieldPrefix::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/json")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Unmatched);
    }

    // ---- SendSettings variants ----

    const SERVER_SETTINGS_WIRE: [u8; 9] = [0, 0, 0, 0x04, 0, 0, 0, 0, 0];

    /// A non-ACK client SETTINGS frame arrives and no decision is possible
    /// yet -> NeedMore carries the server SETTINGS.
    #[test]
    fn send_settings_emits_once_on_needmore() {
        let mut m = Http2HeaderFieldSendSettings::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[])); // client empty SETTINGS
        assert_eq!(
            m.advance(&w, false),
            MatchResult::NeedMore {
                emit: Some(bytes::Bytes::from_static(&SERVER_SETTINGS_WIRE))
            }
        );
        // A repeat call must not write back again.
        assert_eq!(m.advance(&w, false), MatchResult::NeedMore { emit: None });
    }

    /// Intentional benign difference: if the same advance() call can
    /// already decide, the write-back is skipped.
    #[test]
    fn send_settings_skipped_when_decidable_in_same_call() {
        let mut m = Http2HeaderFieldSendSettings::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[]));
        w.extend_from_slice(&headers_frame(
            &[("content-type", "application/grpc")],
            END_HEADERS,
        ));
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// No write-back for ACK (aligns with Go).
    #[test]
    fn send_settings_ignores_ack() {
        let mut m = Http2HeaderFieldSendSettings::new("a", "b");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0x1, 0, &[])); // ACK
        assert_eq!(m.advance(&w, false), MatchResult::NeedMore { emit: None });
    }

    #[test]
    fn send_settings_prefix_variant() {
        let mut m = Http2HeaderFieldPrefixSendSettings::new("content-type", "application/grpc");
        let w = wire(&[("content-type", "application/grpc+proto")], END_HEADERS);
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// A new frame appended in a later advance() call resumes parsing past the
    /// already-consumed frame -- the persistent cursor must not reprocess it.
    #[test]
    fn frame_boundary_persists_across_separate_advance_calls() {
        let mut m = Http2HeaderField::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[])); // empty SETTINGS, call 1
        assert_eq!(m.advance(&w, false), MatchResult::NeedMore { emit: None });
        w.extend_from_slice(&headers_frame(
            &[("content-type", "application/grpc")],
            END_HEADERS,
        )); // new frame appended, call 2
        assert_eq!(m.advance(&w, false), MatchResult::Matched);
    }

    /// A pending server-SETTINGS write-back is suppressed at eof (design doc
    /// section 4: writing after eof is pointless and pollutes the connection).
    #[test]
    fn send_settings_no_emit_at_eof() {
        let mut m = Http2HeaderFieldSendSettings::new("content-type", "application/grpc");
        let mut w = PREFACE.to_vec();
        w.extend_from_slice(&frame(0x4, 0, 0, &[]));
        assert_eq!(m.advance(&w, true), MatchResult::Unmatched);
    }
}
