mod huffman;
mod tables;

// After Task 12 wires up the decoder, STATIC_TABLE etc. are all used;
// remove this allow then.
#[allow(unused_imports)]
pub(crate) use tables::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS, STATIC_TABLE};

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
