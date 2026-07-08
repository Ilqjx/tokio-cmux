use std::sync::OnceLock;

use super::{HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HuffmanError;

#[derive(Default)]
struct Node {
    children: [Option<Box<Node>>; 2],
    sym: Option<u8>,
}

fn tree() -> &'static Node {
    static TREE: OnceLock<Node> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut root = Node::default();
        for sym in 0..256usize {
            let code = HUFFMAN_CODES[sym];
            let len = HUFFMAN_CODE_LENGTHS[sym];
            let mut node = &mut root;
            for j in (0..len).rev() {
                let bit = ((code >> j) & 1) as usize;
                node = node.children[bit].get_or_insert_with(Default::default);
            }
            node.sym = Some(sym as u8);
        }
        root
    })
}

/// Huffman-decode an HPACK string literal. Errors on: a path leaving the
/// code tree (includes any complete EOS), padding of 8+ bits, or padding
/// bits that are not all ones (must be an EOS prefix, RFC 7541 §5.2).
pub(crate) fn decode(input: &[u8]) -> Result<Vec<u8>, HuffmanError> {
    let root = tree();
    // saturating_mul: the live path is frame-bounded, but `decode` is
    // pub(crate) and hit directly by tests; a plain `* 8` would panic on
    // multiply overflow in debug builds for a >512 MB input on a 32-bit target.
    let mut out = Vec::with_capacity(input.len().saturating_mul(8) / 5);
    let mut node = root;
    let mut depth = 0u32; // bits walked since the last emitted symbol
    let mut path_all_ones = true;

    for &byte in input {
        for i in (0..8).rev() {
            let bit = ((byte >> i) & 1) as usize;
            node = match &node.children[bit] {
                Some(n) => n,
                None => return Err(HuffmanError),
            };
            depth += 1;
            if bit == 0 {
                path_all_ones = false;
            }
            if let Some(sym) = node.sym {
                out.push(sym);
                node = root;
                depth = 0;
                path_all_ones = true;
            }
        }
    }

    // Trailing remainder must be an EOS prefix: < 8 bits and all ones.
    if depth >= 8 || !path_all_ones {
        return Err(HuffmanError);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..clean.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&clean[i..i + 2], 16).unwrap())
            .collect()
    }

    /// The three request vectors from RFC 7541 Appendix C.4 (same source as
    /// Go's TestHuffmanDecode).
    #[test]
    fn rfc_c4_vectors() {
        for (input, want) in [
            ("f1e3 c2e5 f23a 6ba0 ab90 f4ff", "www.example.com"),
            ("a8eb 1064 9cbf", "no-cache"),
            ("25a8 49e9 5ba9 7d7f", "custom-key"),
        ] {
            assert_eq!(decode(&hex(input)).unwrap(), want.as_bytes());
        }
    }

    /// RFC C.6 response vectors (strings that flow through Huffman decoding
    /// regardless of the dynamic-table bookkeeping around them).
    #[test]
    fn rfc_c6_strings() {
        assert_eq!(decode(&hex("6402")).unwrap(), b"302");
        assert_eq!(decode(&hex("aec3 771a 4b")).unwrap(), b"private");
        assert_eq!(
            decode(&hex(
                "d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff"
            ))
            .unwrap(),
            b"Mon, 21 Oct 2013 20:13:21 GMT"
        );
    }

    /// Go TestHuffmanDecodeExcessPadding: a full byte of padding is illegal.
    #[test]
    fn excess_padding_rejected() {
        assert!(decode(&[0xff]).is_err()); // 8 bits of padding (>= 8) is an error.
    }

    /// Go TestHuffmanDecodeEOS: a complete EOS code appearing in the input is illegal.
    #[test]
    fn eos_rejected() {
        assert!(decode(&[0xff, 0xff, 0xff, 0xff]).is_err());
    }

    /// Go TestHuffmanDecodeCorruptPadding: padding bits that are not all-ones are illegal.
    #[test]
    fn corrupt_padding_rejected() {
        // 0x00 decodes as: 5-bit code 00000 -> '0', leaving 3 padding bits
        // "000", which are not all ones, so this must be rejected.
        assert!(decode(&[0x00]).is_err());
    }

    #[test]
    fn empty_input_ok() {
        assert_eq!(decode(&[]).unwrap(), Vec::<u8>::new());
    }
}
