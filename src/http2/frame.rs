//! Minimal HTTP/2 frame reader: sniffing use only. Recognizes SETTINGS /
//! HEADERS / CONTINUATION; every other frame type is allowed and skipped,
//! but only outside a header block. Frame-order validation is aligned with
//! Go's `Framer.checkFrameOrder` (normative requirement — without it, byte
//! streams Go treats as illegal would be misjudged as Matched here).

/// Per-frame length cap. NOT a literal port of Go's `Framer.maxReadSize`
/// default: cmux constructs its `Framer` with `http2.NewFramer`, which sets
/// that field to `(1<<24)-1` (~16 MiB, see x/net/http2/frame.go
/// `maxFrameSize`) and never lowers it, so Go's bare Framer will in fact
/// parse a single frame up to that size. 16384 is instead RFC 7540 section
/// 6.5.2's default `SETTINGS_MAX_FRAME_SIZE` (Go's own `minMaxFrameSize`
/// constant, used only by the higher-level `Server`/`Transport` config path
/// cmux does not go through). Every compliant client is bound by that
/// default for the frames sent before any peer SETTINGS exchange raises it
/// — and cmux's `matchHTTP2Field` never sends a raising SETTINGS value
/// during the sniff — so no compliant client is rejected by capping here.
/// The practical effect is that this reader is intentionally stricter than
/// Go's Framer for a non-compliant client sending an oversized frame
/// (16384..16MiB): Go would still parse it, this reader treats it as
/// `Invalid`/Unmatched. That divergence only narrows what gets matched, so
/// it cannot be used to jump matcher priority the way an over-permissive
/// reader could; it also bounds the buffer a single frame can force the
/// sniffer to hold.
pub(crate) const MAX_FRAME_SIZE: usize = 16_384;
const FRAME_HEADER_LEN: usize = 9;

const TYPE_HEADERS: u8 = 0x1;
const TYPE_SETTINGS: u8 = 0x4;
const TYPE_CONTINUATION: u8 = 0x9;

pub(crate) const FLAG_END_HEADERS: u8 = 0x4;
const FLAG_SETTINGS_ACK: u8 = 0x1;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

/// A single decoded event from the frame stream.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FrameEvent<'a> {
    /// A client SETTINGS frame (the `SendSettings` matcher variant decides
    /// whether to write a reply from this).
    Settings { ack: bool },
    /// The HeaderBlockFragment of a HEADERS or CONTINUATION frame (padding
    /// and priority already stripped).
    HeaderBlock {
        fragment: &'a [u8],
        end_headers: bool,
    },
    /// Some other frame type, skipped outside a header block.
    Skipped,
}

/// Result of trying to decode one frame from the front of the buffer.
#[derive(Debug)]
pub(crate) enum FrameOutcome<'a> {
    /// Fewer bytes than a full frame are available yet.
    NeedMore,
    /// A frame was decoded; `consumed` is its total size in bytes (9-byte
    /// header included).
    Frame {
        event: FrameEvent<'a>,
        consumed: usize,
    },
    /// The frame, or the frame order, is illegal — the caller should treat
    /// this as Unmatched.
    Invalid,
}

/// Cross-frame state: whether we're inside an unclosed header block, and if
/// so, which stream's CONTINUATION is expected next.
#[derive(Debug, Clone, Default)]
pub(crate) struct FrameReader {
    expect_continuation: Option<u32>,
}

impl FrameReader {
    /// Try to decode one frame from the front of `data`. `data` is the
    /// entire accumulated sniff buffer (matching the `Matcher` contract),
    /// not a delta — the caller re-invokes this from byte 0 as more data
    /// arrives (see the `Http2` matcher in Task 13), so this method itself
    /// is stateless with respect to buffer position; only the frame-order
    /// state in `self` persists across calls.
    pub(crate) fn next_frame<'a>(&mut self, data: &'a [u8]) -> FrameOutcome<'a> {
        if data.len() < FRAME_HEADER_LEN {
            return FrameOutcome::NeedMore;
        }
        let len = ((data[0] as usize) << 16) | ((data[1] as usize) << 8) | data[2] as usize;
        if len > MAX_FRAME_SIZE {
            return FrameOutcome::Invalid;
        }
        let typ = data[3];
        let flags = data[4];
        // Top bit of the stream identifier is reserved; mask it off like Go's
        // readFrameHeader (`binary.BigEndian.Uint32(buf[5:]) & (1<<31 - 1)`).
        let stream_id = u32::from_be_bytes([data[5] & 0x7f, data[6], data[7], data[8]]);
        if data.len() < FRAME_HEADER_LEN + len {
            return FrameOutcome::NeedMore;
        }
        let payload = &data[FRAME_HEADER_LEN..FRAME_HEADER_LEN + len];
        let consumed = FRAME_HEADER_LEN + len;

        // Frame-order validation (Go checkFrameOrder): while a header block
        // is open, only a CONTINUATION for the same stream may follow; a
        // CONTINUATION is illegal unless a header block is open.
        if let Some(expected) = self.expect_continuation {
            if typ != TYPE_CONTINUATION || stream_id != expected {
                return FrameOutcome::Invalid;
            }
        } else if typ == TYPE_CONTINUATION {
            return FrameOutcome::Invalid;
        }

        match typ {
            TYPE_SETTINGS => {
                let ack = flags & FLAG_SETTINGS_ACK != 0;
                // `.is_multiple_of` rather than `% 6 != 0`: clippy::manual_is_multiple_of.
                if stream_id != 0 || (ack && len != 0) || (!ack && !len.is_multiple_of(6)) {
                    return FrameOutcome::Invalid;
                }
                FrameOutcome::Frame {
                    event: FrameEvent::Settings { ack },
                    consumed,
                }
            }
            TYPE_HEADERS => {
                if stream_id == 0 {
                    return FrameOutcome::Invalid;
                }
                let mut frag = payload;
                let mut pad = 0usize;
                if flags & FLAG_PADDED != 0 {
                    let Some((&p, rest)) = frag.split_first() else {
                        return FrameOutcome::Invalid;
                    };
                    pad = p as usize;
                    frag = rest;
                }
                if flags & FLAG_PRIORITY != 0 {
                    if frag.len() < 5 {
                        return FrameOutcome::Invalid;
                    }
                    frag = &frag[5..];
                }
                if pad > frag.len() {
                    return FrameOutcome::Invalid;
                }
                frag = &frag[..frag.len() - pad];
                let end_headers = flags & FLAG_END_HEADERS != 0;
                self.expect_continuation = if end_headers { None } else { Some(stream_id) };
                FrameOutcome::Frame {
                    event: FrameEvent::HeaderBlock {
                        fragment: frag,
                        end_headers,
                    },
                    consumed,
                }
            }
            TYPE_CONTINUATION => {
                // Reaching this arm means the frame-order check above already
                // passed (we are in this stream's header block); Go's
                // parseContinuationFrame additionally rejects stream ID 0,
                // but that is unreachable here: `expect_continuation` is only
                // ever set from the HEADERS arm, which already rejects
                // stream ID 0 before setting it, so `expected` (and hence
                // `stream_id` here) is never 0.
                let end_headers = flags & FLAG_END_HEADERS != 0;
                if end_headers {
                    self.expect_continuation = None;
                }
                FrameOutcome::Frame {
                    event: FrameEvent::HeaderBlock {
                        fragment: payload,
                        end_headers,
                    },
                    consumed,
                }
            }
            _ => FrameOutcome::Frame {
                event: FrameEvent::Skipped,
                consumed,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hand-build a frame: 9-byte header + payload.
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

    #[test]
    fn needs_more_on_partial_header_and_payload() {
        let mut r = FrameReader::default();
        assert!(matches!(r.next_frame(&[0, 0]), FrameOutcome::NeedMore));
        let f = frame(0x4, 0, 0, &[0; 6]);
        assert!(matches!(r.next_frame(&f[..10]), FrameOutcome::NeedMore));
    }

    #[test]
    fn settings_frame_parsed() {
        let mut r = FrameReader::default();
        let f = frame(0x4, 0, 0, &[0, 3, 0, 0, 0, 100]); // one setting
        match r.next_frame(&f) {
            FrameOutcome::Frame {
                event: FrameEvent::Settings { ack: false },
                consumed,
            } => {
                assert_eq!(consumed, f.len());
            }
            other => panic!("{other:?}"),
        }
        let ack = frame(0x4, 0x1, 0, &[]);
        match r.next_frame(&ack) {
            FrameOutcome::Frame {
                event: FrameEvent::Settings { ack: true },
                consumed,
            } => {
                assert_eq!(consumed, ack.len());
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn settings_validation() {
        // Length not a multiple of 6 / stream != 0 / ACK carrying a payload -> Invalid.
        let mut r = FrameReader::default();
        assert!(matches!(
            r.next_frame(&frame(0x4, 0, 0, &[0; 5])),
            FrameOutcome::Invalid
        ));
        let mut r = FrameReader::default();
        assert!(matches!(
            r.next_frame(&frame(0x4, 0, 1, &[0; 6])),
            FrameOutcome::Invalid
        ));
        let mut r = FrameReader::default();
        assert!(matches!(
            r.next_frame(&frame(0x4, 0x1, 0, &[0; 6])),
            FrameOutcome::Invalid
        ));
    }

    #[test]
    fn headers_padding_and_priority_stripped() {
        let mut r = FrameReader::default();
        // flags: END_HEADERS|PADDED|PRIORITY = 0x4|0x8|0x20 = 0x2c
        // payload = pad_len(1) + priority(5) + fragment + padding
        let mut payload = vec![2u8]; // pad_len = 2
        payload.extend_from_slice(&[0, 0, 0, 0, 0]); // priority
        payload.extend_from_slice(b"FRAG");
        payload.extend_from_slice(&[0, 0]); // padding
        let f = frame(0x1, 0x2c, 1, &payload);
        match r.next_frame(&f) {
            FrameOutcome::Frame {
                event:
                    FrameEvent::HeaderBlock {
                        fragment,
                        end_headers: true,
                    },
                consumed,
            } => {
                assert_eq!(fragment, b"FRAG");
                assert_eq!(consumed, f.len());
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn padding_longer_than_payload_invalid() {
        let mut r = FrameReader::default();
        let f = frame(0x1, 0x4 | 0x8, 1, &[200, b'x']); // pad_len=200 > remaining
        assert!(matches!(r.next_frame(&f), FrameOutcome::Invalid));
    }

    #[test]
    fn headers_padded_flag_empty_payload_invalid() {
        let mut r = FrameReader::default();
        let f = frame(0x1, 0x8, 1, &[]); // PADDED, but no pad-length byte present
        assert!(matches!(r.next_frame(&f), FrameOutcome::Invalid));
    }

    #[test]
    fn headers_priority_flag_too_short_invalid() {
        let mut r = FrameReader::default();
        let f = frame(0x1, 0x20, 1, &[0, 0, 0]); // PRIORITY, only 3 of 5 bytes
        assert!(matches!(r.next_frame(&f), FrameOutcome::Invalid));
    }

    /// Frame order: after HEADERS without END_HEADERS, only a CONTINUATION on
    /// the same stream is accepted.
    #[test]
    fn frame_order_continuation_rules() {
        // Legal sequence: HEADERS(sid=1, no END) -> CONTINUATION(sid=1, END).
        let mut r = FrameReader::default();
        let h = frame(0x1, 0, 1, b"AB");
        assert!(matches!(
            r.next_frame(&h),
            FrameOutcome::Frame {
                event: FrameEvent::HeaderBlock {
                    end_headers: false,
                    ..
                },
                ..
            }
        ));
        let c = frame(0x9, 0x4, 1, b"CD");
        assert!(matches!(
            r.next_frame(&c),
            FrameOutcome::Frame {
                event: FrameEvent::HeaderBlock {
                    end_headers: true,
                    ..
                },
                ..
            }
        ));

        // Another frame type interleaved inside the block -> Invalid.
        let mut r = FrameReader::default();
        r.next_frame(&h);
        assert!(matches!(
            r.next_frame(&frame(0x4, 0, 0, &[])),
            FrameOutcome::Invalid
        ));

        // CONTINUATION for a different stream inside the block -> Invalid.
        let mut r = FrameReader::default();
        r.next_frame(&h);
        assert!(matches!(
            r.next_frame(&frame(0x9, 0x4, 3, b"CD")),
            FrameOutcome::Invalid
        ));

        // CONTINUATION without a preceding HEADERS -> Invalid.
        let mut r = FrameReader::default();
        assert!(matches!(
            r.next_frame(&frame(0x9, 0x4, 1, b"CD")),
            FrameOutcome::Invalid
        ));
    }

    /// Frame types outside a header block are skipped.
    #[test]
    fn unknown_frames_skipped_outside_header_block() {
        let mut r = FrameReader::default();
        let f = frame(0x6, 0, 0, &[0; 8]); // PING
        assert!(matches!(
            r.next_frame(&f),
            FrameOutcome::Frame {
                event: FrameEvent::Skipped,
                ..
            }
        ));
    }

    #[test]
    fn oversized_frame_invalid() {
        let mut r = FrameReader::default();
        let mut hdr = frame(0x0, 0, 1, &[]);
        hdr[0] = 0x01; // declares length 65536+ > 16384
        assert!(matches!(r.next_frame(&hdr), FrameOutcome::Invalid));
    }

    #[test]
    fn max_frame_size_boundary() {
        // Declared length 16384 (== cap): not Invalid, waits for payload.
        let mut r = FrameReader::default();
        let mut hdr = frame(0x0, 0, 1, &[]);
        hdr[1] = 0x40; // length = 0x004000 = 16384
        assert!(matches!(r.next_frame(&hdr), FrameOutcome::NeedMore));
        // 16385 (> cap): Invalid immediately.
        let mut r = FrameReader::default();
        let mut hdr = frame(0x0, 0, 1, &[]);
        hdr[1] = 0x40;
        hdr[2] = 0x01;
        assert!(matches!(r.next_frame(&hdr), FrameOutcome::Invalid));
    }

    #[test]
    fn headers_stream_zero_invalid() {
        let mut r = FrameReader::default();
        assert!(matches!(
            r.next_frame(&frame(0x1, 0x4, 0, b"X")),
            FrameOutcome::Invalid
        ));
    }
}
