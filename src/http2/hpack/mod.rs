mod huffman;
mod tables;

use std::collections::VecDeque;

pub(crate) use tables::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS, STATIC_TABLE};

/// HPACK decoding error (for the matcher it always means `Unmatched`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HpackError;

impl From<huffman::HuffmanError> for HpackError {
    fn from(_: huffman::HuffmanError) -> Self {
        HpackError
    }
}

/// RFC 7541 §5.1 variable-length integer, prefixed by `prefix_bits` bits of
/// the current byte. `Ok(None)` means the buffer doesn't hold a complete
/// integer yet (caller should wait for more bytes); `Ok(Some((value,
/// consumed)))` gives the decoded value and the number of bytes it spans.
pub(crate) fn read_int(buf: &[u8], prefix_bits: u8) -> Result<Option<(u64, usize)>, HpackError> {
    debug_assert!((1..=8).contains(&prefix_bits));
    let Some(&first) = buf.first() else {
        return Ok(None);
    };
    let mask = (1u64 << prefix_bits) - 1;
    let mut v = first as u64 & mask;
    if v < mask {
        return Ok(Some((v, 1)));
    }
    let mut shift = 0u32;
    for (i, &b) in buf[1..].iter().enumerate() {
        v = v
            .checked_add(((b & 0x7f) as u64) << shift)
            .ok_or(HpackError)?;
        if b & 0x80 == 0 {
            return Ok(Some((v, i + 2)));
        }
        shift += 7;
        if shift > 28 {
            // Overflow guard. Intentionally stricter than Go's readVarInt
            // (which only bails out once shift/m >= 63): reject long
            // continuation chains well before a u64 could actually
            // overflow. For a matcher that only ever needs to answer
            // Matched/Unmatched, erring toward Unmatched sooner rather than
            // walking further into attacker-controlled input is the safer
            // choice, and it does not change behavior on any well-formed
            // HPACK integer (which never needs more than 5 continuation
            // bytes for realistic header sizes).
            return Err(HpackError);
        }
    }
    Ok(None)
}

/// Locate — without decoding — an RFC 7541 §5.2 string literal starting at
/// `pos` within `buf`: a length-prefixed (7-bit prefix, H-bit flags
/// Huffman) byte string. Returns the Huffman flag and the absolute range
/// of the raw string bytes; the literal as a whole spans `pos..range.end`,
/// so `range.end` is the caller's next parse position. `Ok(None)` means
/// not enough bytes yet.
///
/// Location is split from decoding (`decode_string`) to mirror Go's
/// readString/decodeString pair, whose doc comment states the point: "to
/// permit deferring decode costs until after the caller verifies all data
/// is present". Decoding eagerly would let a peer that drip-feeds the
/// value of a representation (e.g. via CONTINUATION fragments) force a
/// full Huffman re-decode of the already-complete name on every arriving
/// fragment.
fn locate_string(
    buf: &[u8],
    pos: usize,
) -> Result<Option<(bool, std::ops::Range<usize>)>, HpackError> {
    let rest = &buf[pos..];
    let Some((len, consumed)) = read_int(rest, 7)? else {
        return Ok(None);
    };
    let len = usize::try_from(len).map_err(|_| HpackError)?;
    let huff = rest[0] & 0x80 != 0;
    // checked_add: a declared length near usize::MAX (only reachable on
    // 32-bit targets, where u64 -> usize above doesn't already reject it)
    // could wrap the end offset. Such a string can never be satisfied by
    // any buffer, so a hard error (-> Unmatched) is the right terminal
    // state rather than asking for more bytes forever.
    let end = consumed.checked_add(len).ok_or(HpackError)?;
    if rest.len() < end {
        return Ok(None);
    }
    // In bounds (end <= rest.len() <= buf.len() - pos), so the absolute
    // offsets below cannot overflow.
    Ok(Some((huff, pos + consumed..pos + end)))
}

/// Decode the raw bytes of a string previously found by `locate_string`.
fn decode_string(huff: bool, raw: &[u8]) -> Result<Vec<u8>, HpackError> {
    if huff {
        Ok(huffman::decode(raw)?)
    } else {
        Ok(raw.to_vec())
    }
}

/// The dynamic table (RFC 7541 §2.3.2 / §4). `entries` holds (name, value)
/// pairs with the newest insertion at the front, so HPACK index `62 + i`
/// (0-based `i`) maps directly to `entries[i]` — the mirror image of Go's
/// `headerFieldTable`, which appends new entries at the end and reverses
/// the index at lookup time (`ents[len()-i]`); the two are equivalent.
#[derive(Debug, Clone, Default)]
struct DynTable {
    entries: VecDeque<(Vec<u8>, Vec<u8>)>, // front = newest
    size: usize,
    max_size: usize,
}

impl DynTable {
    fn insert(&mut self, name: Vec<u8>, value: Vec<u8>) {
        // RFC 7541 §4.1: the size of an entry is the sum of its name's
        // length, its value's length, and 32 bytes of overhead.
        let entry_size = 32 + name.len() + value.len();
        self.size += entry_size;
        self.entries.push_front((name, value));
        self.evict();
    }

    fn set_max_size(&mut self, max: usize) {
        self.max_size = max;
        self.evict();
    }

    fn evict(&mut self) {
        while self.size > self.max_size {
            let Some((n, v)) = self.entries.pop_back() else {
                break;
            };
            self.size -= 32 + n.len() + v.len();
        }
    }

    fn get(&self, i: usize) -> Option<&(Vec<u8>, Vec<u8>)> {
        self.entries.get(i)
    }
}

/// Decode-only HPACK decoder (RFC 7541 §5/§6). `allowed_max` is the hard
/// cap on dynamic table size, fixed at construction time — mirrors Go's
/// `NewDecoder(maxDynamicTableSize, ...)`, whose `allowedMaxDynamicTableSize`
/// bounds any later SETTINGS-driven or in-band size update.
#[derive(Debug, Clone)]
pub(crate) struct HpackDecoder {
    table: DynTable,
    allowed_max: usize,
    // Bytes of an incomplete trailing field representation, carried over to
    // the next `decode_fragment` call. Mirrors Go's `Decoder.saveBuf`.
    save_buf: Vec<u8>,
    // Whether the next representation to be parsed would be the first one
    // in the current header block. RFC 7541 §4.2 requires a dynamic table
    // size update to appear at the start of a header block; mirrors Go's
    // `Decoder.firstField` (see `parseHeaderFieldRepr` /
    // `parseDynamicTableSizeUpdate`).
    first_field: bool,
}

impl HpackDecoder {
    pub(crate) fn new(max_dynamic_table_size: usize) -> Self {
        let mut table = DynTable::default();
        table.set_max_size(max_dynamic_table_size);
        HpackDecoder {
            table,
            allowed_max: max_dynamic_table_size,
            save_buf: Vec::new(),
            first_field: true,
        }
    }

    /// Decode one HeaderBlockFragment. Complete field representations are
    /// reported through `emit(name, value)`; an incomplete trailing
    /// representation is kept in `save_buf` and completed by a later call.
    pub(crate) fn decode_fragment(
        &mut self,
        frag: &[u8],
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<(), HpackError> {
        if frag.is_empty() {
            // Mirrors Go's Decoder.Write: an empty write is a deliberate
            // no-op, so a peer cannot force us to redo the work of
            // re-parsing an already-saved incomplete representation for
            // free ("prevent state machine CPU attacks").
            return Ok(());
        }
        if self.save_buf.is_empty() {
            let consumed = self.run(frag, emit)?;
            self.save_buf.extend_from_slice(&frag[consumed..]);
        } else {
            let mut work = std::mem::take(&mut self.save_buf);
            work.extend_from_slice(frag);
            let consumed = self.run(&work, emit)?;
            work.drain(..consumed);
            self.save_buf = work;
        }
        Ok(())
    }

    /// Call once at END_HEADERS. Any leftover `save_buf` means the header
    /// block ended mid-representation, which is malformed.
    pub(crate) fn finish(&mut self) -> Result<(), HpackError> {
        if self.save_buf.is_empty() {
            // Mirrors Go's Decoder.Close(): a cleanly finished block means
            // the next byte we see starts a brand new header block, so the
            // §4.2 "size update must be first" check re-arms.
            self.first_field = true;
            Ok(())
        } else {
            self.save_buf.clear();
            Err(HpackError)
        }
    }

    /// Decode as many complete representations as possible from the start
    /// of `buf`. Returns the number of bytes consumed; any remainder is a
    /// not-yet-complete trailing representation.
    fn run(&mut self, buf: &[u8], emit: &mut dyn FnMut(&[u8], &[u8])) -> Result<usize, HpackError> {
        let mut pos = 0usize;
        while pos < buf.len() {
            match self.parse_one(&buf[pos..], emit) {
                Ok(Some(consumed)) => {
                    pos += consumed;
                    // Mirrors Go clearing firstField right after the first
                    // representation of a block is fully parsed.
                    self.first_field = false;
                }
                // Trailing incomplete representation (Go's errNeedMore),
                // the only outcome that leaves firstField untouched.
                Ok(None) => break,
                Err(e) => {
                    // Go clears firstField on any non-needMore outcome,
                    // fatal errors included, before surfacing the error.
                    self.first_field = false;
                    return Err(e);
                }
            }
        }
        Ok(pos)
    }

    /// Parse a single field representation per RFC 7541 §6. `Ok(None)`
    /// means `buf` doesn't hold a complete representation yet.
    fn parse_one(
        &mut self,
        buf: &[u8],
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<Option<usize>, HpackError> {
        let b0 = buf[0];
        if b0 & 0x80 != 0 {
            // §6.1 Indexed Header Field: 1xxxxxxx. Fully allocation-free:
            // `lookup` returns borrows and `emit` takes slices.
            let Some((index, consumed)) = read_int(buf, 7)? else {
                return Ok(None);
            };
            let (name, value) = self.lookup(index)?;
            emit(name, value);
            return Ok(Some(consumed));
        }
        if b0 & 0xc0 == 0x40 {
            // §6.2.1 Literal Header Field with Incremental Indexing: 01xxxxxx.
            return self.parse_literal(buf, 6, true, emit);
        }
        if b0 & 0xe0 == 0x20 {
            // §6.3 Dynamic Table Size Update: 001xxxxx. §4.2 requires this
            // representation to occur at the beginning of a header block.
            // Go's Decoder relaxes the check when the table is already
            // empty (an update can't lose anything that isn't there), and
            // so do we, matching Go byte-for-byte.
            if !self.first_field && self.table.size > 0 {
                return Err(HpackError);
            }
            let Some((size, consumed)) = read_int(buf, 5)? else {
                return Ok(None);
            };
            let size = usize::try_from(size).map_err(|_| HpackError)?;
            if size > self.allowed_max {
                return Err(HpackError);
            }
            self.table.set_max_size(size);
            return Ok(Some(consumed));
        }
        // §6.2.2 Literal Header Field without Indexing (0000xxxx) and §6.2.3
        // Literal Header Field Never Indexed (0001xxxx) decode identically;
        // they differ only in Go's `Sensitive` bit (a re-encoding hint),
        // which this decode-only port has no reason to surface.
        self.parse_literal(buf, 4, false, emit)
    }

    /// Both branches locate every string of the representation first and
    /// decode only once all of it is known to be present (Go parity:
    /// parseFieldLiteral resolves the name index / readString-locates both
    /// strings, and decodeString runs afterwards). Any `Ok(None)` return
    /// therefore costs zero decode work.
    fn parse_literal(
        &mut self,
        buf: &[u8],
        prefix_bits: u8,
        add_to_table: bool,
        emit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Result<Option<usize>, HpackError> {
        let Some((name_index, mut pos)) = read_int(buf, prefix_bits)? else {
            return Ok(None);
        };
        if name_index != 0 {
            // Indexed name: resolved (and a bad index rejected) before the
            // value is examined, matching Go's parseFieldLiteral order.
            let (name, _) = self.lookup(name_index)?;
            let Some((value_huff, value_raw)) = locate_string(buf, pos)? else {
                return Ok(None);
            };
            pos = value_raw.end;
            let value = decode_string(value_huff, &buf[value_raw])?;
            emit(name, &value);
            if add_to_table {
                // The one unavoidable copy on this path: the dynamic table
                // needs owned bytes, while `name` borrows the static table
                // or `self.table` itself (which `insert` mutates).
                let name = name.to_vec();
                self.table.insert(name, value);
            }
            Ok(Some(pos))
        } else {
            let Some((name_huff, name_raw)) = locate_string(buf, pos)? else {
                return Ok(None);
            };
            pos = name_raw.end;
            let Some((value_huff, value_raw)) = locate_string(buf, pos)? else {
                return Ok(None);
            };
            pos = value_raw.end;
            // Whole representation present: only now pay decode costs.
            let name = decode_string(name_huff, &buf[name_raw])?;
            let value = decode_string(value_huff, &buf[value_raw])?;
            emit(&name, &value);
            if add_to_table {
                self.table.insert(name, value);
            }
            Ok(Some(pos))
        }
    }

    /// Resolve an HPACK index: 1..=61 is the static table, 62.. is the
    /// dynamic table (62 = most recently inserted entry). Returns borrows
    /// (static table entries are 'static; dynamic entries borrow
    /// `self.table`) so the emit-only paths never allocate.
    fn lookup(&self, index: u64) -> Result<(&[u8], &[u8]), HpackError> {
        if index == 0 {
            return Err(HpackError);
        }
        let index = usize::try_from(index).map_err(|_| HpackError)?;
        if index <= STATIC_TABLE.len() {
            let (n, v) = STATIC_TABLE[index - 1];
            return Ok((n.as_bytes(), v.as_bytes()));
        }
        self.table
            .get(index - STATIC_TABLE.len() - 1)
            .map(|(n, v)| (n.as_slice(), v.as_slice()))
            .ok_or(HpackError)
    }
}

#[cfg(test)]
mod table_tests {
    use super::*;

    /// Spot-check known RFC 7541 values to guard against extraction misalignment.
    #[test]
    fn spot_check_tables() {
        assert_eq!(STATIC_TABLE[0], (":authority", ""));
        assert_eq!(STATIC_TABLE[1], (":method", "GET"));
        assert_eq!(STATIC_TABLE[30], ("content-type", ""));
        assert_eq!(STATIC_TABLE[60], ("www-authenticate", ""));
        // RFC Appendix B: '0'(0x30) code 0x0 len 5; 'a'(0x61) code 0x3 len 5;
        // '!'(0x21) code 0x3f8 len 10.
        assert_eq!((HUFFMAN_CODES[0x30], HUFFMAN_CODE_LENGTHS[0x30]), (0x0, 5));
        assert_eq!((HUFFMAN_CODES[0x61], HUFFMAN_CODE_LENGTHS[0x61]), (0x3, 5));
        assert_eq!(
            (HUFFMAN_CODES[0x21], HUFFMAN_CODE_LENGTHS[0x21]),
            (0x3f8, 10)
        );
    }
}

#[cfg(test)]
mod decoder_tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..clean.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&clean[i..i + 2], 16).unwrap())
            .collect()
    }

    /// A list of decoded (name, value) header pairs, as owned bytes.
    type HeaderPairs = Vec<(Vec<u8>, Vec<u8>)>;

    /// Decode a full header block (fragment + END_HEADERS) and return the
    /// emitted (name, value) pairs in order.
    fn decode_block(d: &mut HpackDecoder, block: &[u8]) -> HeaderPairs {
        let mut out = Vec::new();
        d.decode_fragment(block, &mut |n, v| out.push((n.to_vec(), v.to_vec())))
            .expect("decode");
        d.finish().expect("complete block");
        out
    }

    fn pairs(fields: &[(&str, &str)]) -> HeaderPairs {
        fields
            .iter()
            .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    /// Snapshot the dynamic table as (newest-first entries, total byte
    /// size). This is a child module of `hpack`, so it can read the
    /// private `table`/`entries`/`size` fields directly — no production
    /// API is added just for testing. Mirrors what Go's own hpack_test.go
    /// checks via `wantDynTab`/`wantDynSize` after each decoded block.
    fn dyn_table_state(d: &HpackDecoder) -> (HeaderPairs, usize) {
        (d.table.entries.iter().cloned().collect(), d.table.size)
    }

    /// RFC 7541 Appendix C.3: three request header blocks, no Huffman
    /// coding, dynamic table grows across blocks.
    #[test]
    fn rfc_c3_requests_no_huffman() {
        let mut d = HpackDecoder::new(4096);

        let got = decode_block(
            &mut d,
            &hex("8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d"),
        );
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (pairs(&[(":authority", "www.example.com")]), 57)
        );

        let got = decode_block(&mut d, &hex("8286 84be 5808 6e6f 2d63 6163 6865"));
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com"),
                ("cache-control", "no-cache"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("cache-control", "no-cache"),
                    (":authority", "www.example.com"),
                ]),
                110
            )
        );

        let got = decode_block(
            &mut d,
            &hex("8287 85bf 400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65"),
        );
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/index.html"),
                (":authority", "www.example.com"),
                ("custom-key", "custom-value"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("custom-key", "custom-value"),
                    ("cache-control", "no-cache"),
                    (":authority", "www.example.com"),
                ]),
                164
            )
        );
    }

    /// RFC 7541 Appendix C.4: same three requests as C.3, but literal
    /// strings are Huffman-coded.
    #[test]
    fn rfc_c4_requests_huffman() {
        let mut d = HpackDecoder::new(4096);

        let got = decode_block(&mut d, &hex("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff"));
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (pairs(&[(":authority", "www.example.com")]), 57)
        );

        let got = decode_block(&mut d, &hex("8286 84be 5886 a8eb 1064 9cbf"));
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com"),
                ("cache-control", "no-cache"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("cache-control", "no-cache"),
                    (":authority", "www.example.com"),
                ]),
                110
            )
        );

        let got = decode_block(
            &mut d,
            &hex("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf"),
        );
        assert_eq!(
            got,
            pairs(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/index.html"),
                (":authority", "www.example.com"),
                ("custom-key", "custom-value"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("custom-key", "custom-value"),
                    ("cache-control", "no-cache"),
                    (":authority", "www.example.com"),
                ]),
                164
            )
        );
    }

    /// RFC 7541 Appendix C.5: three response header blocks, no Huffman
    /// coding, dynamic table capped at 256 bytes so the third block must
    /// evict older entries.
    #[test]
    fn rfc_c5_responses_no_huffman() {
        let mut d = HpackDecoder::new(256);

        let got = decode_block(
            &mut d,
            &hex(
                "4803 3330 3258 0770 7269 7661 7465 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 \
                 2032 303a 3133 3a32 3120 474d 546e 1768 7474 7073 3a2f 2f77 7777 2e65 7861 6d70 \
                 6c65 2e63 6f6d",
            ),
        );
        assert_eq!(
            got,
            pairs(&[
                (":status", "302"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                ("location", "https://www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("location", "https://www.example.com"),
                    ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                    ("cache-control", "private"),
                    (":status", "302"),
                ]),
                222
            )
        );

        let got = decode_block(&mut d, &hex("4803 3330 37c1 c0bf"));
        assert_eq!(
            got,
            pairs(&[
                (":status", "307"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                ("location", "https://www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    (":status", "307"),
                    ("location", "https://www.example.com"),
                    ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                    ("cache-control", "private"),
                ]),
                222
            )
        );

        let got = decode_block(
            &mut d,
            &hex(
                "88c1 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 2032 303a 3133 3a32 3220 474d \
                 54c0 5a04 677a 6970 7738 666f 6f3d 4153 444a 4b48 514b 425a 584f 5157 454f 5049 \
                 5541 5851 5745 4f49 553b 206d 6178 2d61 6765 3d33 3630 303b 2076 6572 7369 6f6e \
                 3d31",
            ),
        );
        assert_eq!(
            got,
            pairs(&[
                (":status", "200"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
                ("location", "https://www.example.com"),
                ("content-encoding", "gzip"),
                (
                    "set-cookie",
                    "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"
                ),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    (
                        "set-cookie",
                        "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"
                    ),
                    ("content-encoding", "gzip"),
                    ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
                ]),
                215
            )
        );
    }

    /// RFC 7541 Appendix C.6: same three responses as C.5, but literal
    /// strings are Huffman-coded.
    #[test]
    fn rfc_c6_responses_huffman() {
        let mut d = HpackDecoder::new(256);

        let got = decode_block(
            &mut d,
            &hex(
                "4882 6402 5885 aec3 771a 4b61 96d0 7abe 9410 54d4 44a8 2005 9504 0b81 66e0 82a6 \
                 2d1b ff6e 919d 29ad 1718 63c7 8f0b 97c8 e9ae 82ae 43d3",
            ),
        );
        assert_eq!(
            got,
            pairs(&[
                (":status", "302"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                ("location", "https://www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    ("location", "https://www.example.com"),
                    ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                    ("cache-control", "private"),
                    (":status", "302"),
                ]),
                222
            )
        );

        let got = decode_block(&mut d, &hex("4883 640e ffc1 c0bf"));
        assert_eq!(
            got,
            pairs(&[
                (":status", "307"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                ("location", "https://www.example.com"),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    (":status", "307"),
                    ("location", "https://www.example.com"),
                    ("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
                    ("cache-control", "private"),
                ]),
                222
            )
        );

        let got = decode_block(
            &mut d,
            &hex(
                "88c1 6196 d07a be94 1054 d444 a820 0595 040b 8166 e084 a62d 1bff c05a 839b d9ab \
                 77ad 94e7 821d d7f2 e6c7 b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f \
                 9587 3160 65c0 03ed 4ee5 b106 3d50 07",
            ),
        );
        assert_eq!(
            got,
            pairs(&[
                (":status", "200"),
                ("cache-control", "private"),
                ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
                ("location", "https://www.example.com"),
                ("content-encoding", "gzip"),
                (
                    "set-cookie",
                    "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"
                ),
            ])
        );
        assert_eq!(
            dyn_table_state(&d),
            (
                pairs(&[
                    (
                        "set-cookie",
                        "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"
                    ),
                    ("content-encoding", "gzip"),
                    ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
                ]),
                215
            )
        );
    }

    /// RFC 7541 Appendix C.2.2 / C.2.3: literal header field without
    /// indexing and literal header field never indexed. Neither of the
    /// C.3-C.6 series above ever emits a representation whose leading byte
    /// falls in the 0000xxxx / 0001xxxx ranges, so without this test the
    /// corresponding `parse_one` branch (delegating to `parse_literal` with
    /// `add_to_table: false`) would be completely unexercised. Both
    /// representations decode identically and leave the dynamic table
    /// untouched (Go: TestDecoderDecode "C.2.2"/"C.2.3").
    #[test]
    fn rfc_c2_2_and_c2_3_not_indexed() {
        let mut d = HpackDecoder::new(4096);

        let got = decode_block(&mut d, &hex("040c 2f73 616d 706c 652f 7061 7468"));
        assert_eq!(got, pairs(&[(":path", "/sample/path")]));
        assert_eq!(dyn_table_state(&d), (Vec::new(), 0));

        let got = decode_block(&mut d, &hex("1008 7061 7373 776f 7264 0673 6563 7265 74"));
        assert_eq!(got, pairs(&[("password", "secret")]));
        assert_eq!(dyn_table_state(&d), (Vec::new(), 0));
    }

    /// Variable-length integer boundaries (selected from Go's TestReadVarInt).
    #[test]
    fn varint_decoding() {
        assert_eq!(read_int(&[0x0a], 5).unwrap(), Some((10, 1)));
        assert_eq!(read_int(&[0x1f, 0x9a, 0x0a], 5).unwrap(), Some((1337, 3)));
        assert_eq!(read_int(&[0x2a], 8).unwrap(), Some((42, 1)));
        // Not enough bytes yet -> None, not an error.
        assert_eq!(read_int(&[0x1f], 5).unwrap(), None);
        assert_eq!(read_int(&[0x1f, 0x80], 5).unwrap(), None);
        // Continuation chain long enough to trip our overflow guard.
        assert!(read_int(&[0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f], 5).is_err());
    }

    /// A single field representation split across two fragments at every
    /// possible boundary must decode identically to one whole fragment
    /// (Go: TestSlowIncrementalDecode exercises the same idea one byte at a
    /// time via saveBuf).
    #[test]
    fn cross_fragment_save_buf() {
        let block = hex("400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65");
        for split in 1..block.len() - 1 {
            let mut d = HpackDecoder::new(4096);
            let mut out = Vec::new();
            d.decode_fragment(&block[..split], &mut |n, v| {
                out.push((n.to_vec(), v.to_vec()))
            })
            .unwrap();
            d.decode_fragment(&block[split..], &mut |n, v| {
                out.push((n.to_vec(), v.to_vec()))
            })
            .unwrap();
            d.finish().unwrap();
            assert_eq!(
                out,
                pairs(&[("custom-key", "custom-value")]),
                "split={split}"
            );
        }
    }

    /// Leftover bytes at END_HEADERS (an incomplete trailing representation)
    /// must fail `finish()`.
    #[test]
    fn truncated_block_fails_finish() {
        let mut d = HpackDecoder::new(4096);
        d.decode_fragment(&hex("40"), &mut |_, _| {}).unwrap();
        assert!(d.finish().is_err());
    }

    /// A dynamic table size update above the decoder's fixed cap must fail.
    #[test]
    fn dyn_size_update_over_limit_fails() {
        let mut d = HpackDecoder::new(4096);
        // 001xxxxx with a 5-bit prefix integer encoding 4097 (> the 4096 cap).
        let res = d.decode_fragment(&hex("3fe2 1f"), &mut |_, _| {});
        assert!(res.is_err());
    }

    /// RFC 7541 §4.2: a dynamic table size update is only legal at the
    /// beginning of a header block. Ported from Go's TestDynamicSizeUpdate,
    /// which performs this exact sequence of Write calls (with the middle
    /// one deliberately not followed by Close) and asserts the third fails.
    #[test]
    fn dyn_size_update_must_be_first_in_block() {
        // Dynamic table size update to 255, followed by a literal
        // "foo"="bar" with incremental indexing (literal name).
        let mut frag = vec![0x3f, 0xe0, 0x01];
        frag.extend_from_slice(&[0x40, 0x03, b'f', b'o', b'o', 0x03, b'b', b'a', b'r']);

        let mut d = HpackDecoder::new(4096);
        d.decode_fragment(&frag, &mut |_, _| {}).unwrap();
        d.finish().unwrap();

        // New header block: the leading size update is first again -> ok.
        d.decode_fragment(&frag, &mut |_, _| {}).unwrap();
        // Deliberately no finish() here (mirrors Go's test, which omits
        // Close() before the next Write): the block is still open.

        // Same still-open block: the leading size update is no longer
        // first, and the table is non-empty from the previous insert, so
        // this must fail.
        assert!(d.decode_fragment(&frag, &mut |_, _| {}).is_err());
    }

    /// After a fatal parse error the block is no longer at its beginning: a
    /// size update on the (misused, but not prevented) reused decoder must be
    /// rejected — mirrors Go clearing firstField on any non-needMore outcome.
    #[test]
    fn size_update_rejected_after_parse_error() {
        let mut d = HpackDecoder::new(4096);
        // Grow the table so the size == 0 leniency branch does not apply.
        d.decode_fragment(
            &hex("400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65"),
            &mut |_, _| {},
        )
        .unwrap();
        d.finish().unwrap();
        // New block: first representation is index 0 -> fatal error.
        assert!(d.decode_fragment(&[0x80], &mut |_, _| {}).is_err());
        // A size update afterwards is not at block start -> rejected.
        assert!(d.decode_fragment(&[0x20], &mut |_, _| {}).is_err());
    }

    /// RFC 7541 §4.4: adding an entry larger than the whole table empties
    /// the table; the oversized entry itself is not inserted (though it is
    /// still emitted to the caller).
    #[test]
    fn oversized_entry_empties_table() {
        let mut d = HpackDecoder::new(64);
        // A small entry first: "aaa" = "bbb" is 32 + 3 + 3 = 38 <= 64.
        d.decode_fragment(&hex("4003 6161 6103 6262 62"), &mut |_, _| {})
            .unwrap();
        d.finish().unwrap();
        assert_eq!(dyn_table_state(&d), (pairs(&[("aaa", "bbb")]), 38));
        // A 16-byte name + 17-byte value entry is 32 + 16 + 17 = 65 > 64:
        // inserting it evicts the older entry (38 + 65 = 103 > 64) and then
        // the entry itself (65 > 64), leaving an empty table.
        let mut out = Vec::new();
        d.decode_fragment(
            &hex(
                "4010 6161 6161 6161 6161 6161 6161 6161 6161 1162 6262 6262 6262 6262 6262 6262 \
                 6262 6262",
            ),
            &mut |n, v| out.push((n.to_vec(), v.to_vec())),
        )
        .unwrap();
        d.finish().unwrap();
        assert_eq!(out, pairs(&[("aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbb")]));
        assert_eq!(dyn_table_state(&d), (Vec::new(), 0));
    }

    /// Index 0 is always invalid; an index past the end of static+dynamic
    /// tables is out of range.
    #[test]
    fn bad_index_fails() {
        let mut d = HpackDecoder::new(4096);
        assert!(d.decode_fragment(&[0x80], &mut |_, _| {}).is_err()); // index 0

        let mut d = HpackDecoder::new(4096);
        // 0xbf = indexed field, index 63: past STATIC_TABLE (61 entries)
        // into an empty dynamic table -> out of range.
        assert!(d.decode_fragment(&[0xbf], &mut |_, _| {}).is_err());
    }
}
