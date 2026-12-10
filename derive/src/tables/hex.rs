//! `0x` hex text, the form an EVM lake stores every byte value in.
//!
//! `fireparq build` writes hashes, addresses, topics and log data as text:
//! `0x`, then two lowercase digits per byte (`firehose_parquet::encode`). An
//! EVM lake has no other encoding, and derive reads no other (design D13).
//!
//! The rules ask three things of such a value: how many bytes it holds,
//! whether it starts with zero bytes, and what its bytes are. [`Hex::parse`]
//! checks the text once, and after that none of the three can fail. The
//! difference matters to the rules: a value of the wrong length is a row
//! that is not a transfer (it is rejected and counted), while text that is
//! not hex at all means the source is not what derive takes it for, and
//! fails the date ([`HexError`]). A value is parsed by the rule that reads
//! it, when the rules reach it: text that is not hex in a candidate an
//! earlier rule rejected is never parsed, and fails nothing.
//!
//! Digits of either case are read. What derive writes from them is lowercase.

use std::fmt;

/// Why a text is not `0x` hex.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HexError {
    /// It does not start with `0x`.
    Prefix,
    /// It has an odd number of digits: half a byte.
    OddDigits,
    /// It holds a character that is not a hex digit, at this byte offset of
    /// the text.
    Digit(usize),
}

impl fmt::Display for HexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HexError::Prefix => f.write_str("it does not start with `0x`"),
            HexError::OddDigits => f.write_str("it has an odd number of hex digits"),
            HexError::Digit(at) => write!(f, "the character at offset {at} is not a hex digit"),
        }
    }
}

impl std::error::Error for HexError {}

/// A byte value read from its `0x` hex text: the digits, checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hex<'a> {
    /// An even number of ASCII hex digits.
    digits: &'a [u8],
}

impl<'a> Hex<'a> {
    /// Reads `text`: `0x`, then an even number of hex digits of either case.
    /// `0x` alone is the empty value.
    pub fn parse(text: &'a str) -> Result<Self, HexError> {
        let digits = text
            .as_bytes()
            .strip_prefix(b"0x")
            .ok_or(HexError::Prefix)?;
        if let Some(at) = digits.iter().position(|digit| !digit.is_ascii_hexdigit()) {
            return Err(HexError::Digit(at + 2));
        }
        if digits.len() % 2 != 0 {
            return Err(HexError::OddDigits);
        }
        Ok(Self { digits })
    }

    /// The number of bytes the value holds.
    pub fn len(&self) -> usize {
        self.digits.len() / 2
    }

    /// Whether the value holds no byte (`0x`).
    pub fn is_empty(&self) -> bool {
        self.digits.is_empty()
    }

    /// The value's hex digits, two per byte, in the case the text has them.
    pub fn digits(&self) -> &'a [u8] {
        self.digits
    }

    /// Whether the value has at least `count` bytes and its first `count`
    /// are zero.
    pub fn starts_with_zeros(&self, count: usize) -> bool {
        self.digits
            .get(..count * 2)
            .is_some_and(|head| head.iter().all(|&digit| digit == b'0'))
    }

    /// The `len` bytes of the value from byte `start` on, when it holds
    /// them: one word of a log's data.
    pub fn slice(&self, start: usize, len: usize) -> Option<Hex<'a>> {
        let end = start.checked_add(len)?.checked_mul(2)?;
        self.digits.get(start * 2..end).map(|digits| Hex { digits })
    }

    /// The value's bytes, when it holds exactly `N`.
    pub fn bytes<const N: usize>(&self) -> Option<[u8; N]> {
        if self.len() != N {
            return None;
        }
        let mut bytes = [0u8; N];
        let (pairs, _) = self.digits.as_chunks::<2>();
        for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
            *byte = (nibble(*high) << 4) | nibble(*low);
        }
        Some(bytes)
    }
}

/// The value of a hex digit. [`Hex::parse`] let only hex digits through.
fn nibble(digit: u8) -> u8 {
    match digit {
        b'0'..=b'9' => digit - b'0',
        b'a'..=b'f' => digit - b'a' + 10,
        _ => digit - b'A' + 10,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_0x_and_two_digits_per_byte() {
        let empty = Hex::parse("0x").unwrap();
        assert_eq!((empty.len(), empty.is_empty()), (0, true));
        let address = format!("0x{}", "ab".repeat(20));
        let address = Hex::parse(&address).unwrap();
        assert_eq!((address.len(), address.is_empty()), (20, false));
        assert_eq!(address.digits(), "ab".repeat(20).as_bytes());
        assert_eq!(Hex::parse("0x00ff10").unwrap().len(), 3);
    }

    #[test]
    fn digits_of_either_case_give_the_same_bytes() {
        let expected = [0xde, 0xad, 0xbe, 0xef, 0x01, 0x9a];
        for text in ["0xdeadbeef019a", "0xDEADBEEF019A", "0xDeAdbEEf019A"] {
            assert_eq!(Hex::parse(text).unwrap().bytes::<6>(), Some(expected));
        }
    }

    #[test]
    fn every_byte_value_is_decoded() {
        let text: String = std::iter::once("0x".to_owned())
            .chain((0..=u8::MAX).map(|byte| format!("{byte:02x}")))
            .collect();
        let bytes = Hex::parse(&text).unwrap().bytes::<256>().unwrap();
        for (index, byte) in bytes.iter().enumerate() {
            assert_eq!(usize::from(*byte), index);
        }
        let upper = text.replace("0x", "").to_uppercase();
        let upper = format!("0x{upper}");
        assert_eq!(Hex::parse(&upper).unwrap().bytes::<256>(), Some(bytes));
    }

    #[test]
    fn bytes_are_given_only_for_the_exact_length() {
        let word = Hex::parse("0x0102").unwrap();
        assert_eq!(word.bytes::<2>(), Some([1, 2]));
        assert_eq!(word.bytes::<1>(), None);
        assert_eq!(word.bytes::<3>(), None);
        assert_eq!(Hex::parse("0x").unwrap().bytes::<0>(), Some([]));
    }

    #[test]
    fn a_slice_is_whole_bytes_of_the_value_or_nothing() {
        let data = Hex::parse("0x0102030405").unwrap();
        assert_eq!(data.slice(0, 5), Some(data));
        assert_eq!(data.slice(1, 2).unwrap().bytes::<2>(), Some([2, 3]));
        assert_eq!(data.slice(4, 1).unwrap().bytes::<1>(), Some([5]));
        assert_eq!(data.slice(5, 0).map(|empty| empty.len()), Some(0));
        // Past the end, by a byte or by an overflow.
        assert_eq!(data.slice(4, 2), None);
        assert_eq!(data.slice(6, 0), None);
        assert_eq!(data.slice(usize::MAX, 1), None);
        assert_eq!(data.slice(1, usize::MAX), None);
        // A word of a log's data.
        let text = format!("0x{}{}", "11".repeat(32), "22".repeat(32));
        let words = Hex::parse(&text).unwrap();
        assert_eq!(words.slice(32, 32).unwrap().bytes::<32>(), Some([0x22; 32]));
    }

    #[test]
    fn leading_zero_bytes_are_counted_in_bytes_not_digits() {
        let topic = format!("0x{}{}", "00".repeat(12), "11".repeat(20));
        let topic = Hex::parse(&topic).unwrap();
        assert!(topic.starts_with_zeros(0));
        assert!(topic.starts_with_zeros(12));
        assert!(!topic.starts_with_zeros(13));
        // Half a zero byte is not a zero byte.
        assert!(!Hex::parse("0x0f").unwrap().starts_with_zeros(1));
        // A value shorter than the prefix asked for does not start with it.
        assert!(!Hex::parse("0x0000").unwrap().starts_with_zeros(3));
        assert!(!Hex::parse("0x").unwrap().starts_with_zeros(1));
    }

    #[test]
    fn text_that_is_not_hex_says_what_is_wrong_with_it() {
        for (text, error) in [
            ("", HexError::Prefix),
            ("0", HexError::Prefix),
            ("ab", HexError::Prefix),
            ("0Xab", HexError::Prefix),
            ("x0ab", HexError::Prefix),
            // What `hex_no_prefix` and `base58` lakes hold.
            ("abcdef", HexError::Prefix),
            ("3J98t1WpEZ73CNmQviecrnyiWrnqRhWNLy", HexError::Prefix),
            ("0xa", HexError::OddDigits),
            ("0xabc", HexError::OddDigits),
            ("0xzz", HexError::Digit(2)),
            ("0xabcg", HexError::Digit(5)),
            ("0xab cd", HexError::Digit(4)),
            ("0x0x", HexError::Digit(3)),
            ("0xé", HexError::Digit(2)),
            // A bad digit is reported before the odd count it may cause.
            ("0xabg", HexError::Digit(4)),
        ] {
            assert_eq!(Hex::parse(text), Err(error), "{text:?}");
        }
        assert_eq!(HexError::Prefix.to_string(), "it does not start with `0x`");
        assert_eq!(
            HexError::OddDigits.to_string(),
            "it has an odd number of hex digits"
        );
        assert_eq!(
            HexError::Digit(5).to_string(),
            "the character at offset 5 is not a hex digit"
        );
    }
}
