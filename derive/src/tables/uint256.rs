//! A 32-byte word as an exact decimal string.
//!
//! An ERC-20 `Transfer` carries its amount as one ABI word, a big-endian
//! unsigned 256-bit integer, which the raw lake stores as `0x` and 64 hex
//! digits in `logs.data`. No Delta type holds 256 bits, so the derived
//! `amount` is the number as decimal text: no leading zeros, `0` for zero,
//! the form `calls.value` and `transactions.value` already have in the raw
//! lake.
//!
//! This is the conversion `fireparq build` uses for those columns
//! (`blocks/src/evm/decimal.rs`), copied without its Arrow builder because
//! this crate cannot depend on `blocks`, which links it:
//!
//! - a value of up to 16 significant bytes is read into a `u128` and split
//!   into base-10^19 chunks (at most two 128-bit divisions);
//! - a longer one is read into 64-bit limbs and repeatedly divided by 10^19,
//!   limb by limb. Every step divides a 128-bit value whose high half is
//!   below 10^19, so the quotient fits a `u64`;
//! - digits are written right to left into a buffer on the stack, so nothing
//!   is allocated.
//!
//! The tests hold it to two independent conversions: the schoolbook one the
//! writer's module replaced, and `num_bigint`.

use std::fmt;

use super::hex::{Hex, HexError};

/// Bytes of a word.
pub const WORD_BYTES: usize = 32;

/// Digits of 2^256 - 1, the longest decimal a word has.
pub const DIGITS: usize = 78;

/// 10^19, the largest power of ten below 2^64.
const CHUNK: u64 = 10_000_000_000_000_000_000;
const CHUNK_DIGITS: usize = 19;

/// Why a text is not a 32-byte word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WordError {
    /// It is not `0x` hex at all.
    Hex(HexError),
    /// It is hex of this many bytes, not 32.
    Length(usize),
}

impl fmt::Display for WordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WordError::Hex(error) => error.fmt(f),
            WordError::Length(bytes) => write!(f, "it holds {bytes} bytes, not {WORD_BYTES}"),
        }
    }
}

impl std::error::Error for WordError {}

/// The decimal string of the big-endian unsigned integer `word`, written into
/// `buf`: no leading zeros, `0` for zero.
pub fn decimal<'a>(word: &[u8; WORD_BYTES], buf: &'a mut [u8; DIGITS]) -> &'a str {
    format(word, buf)
}

/// The decimal string of a word given as `0x` and 64 hex digits of either
/// case, written into `buf`.
pub fn from_hex<'a>(text: &str, buf: &'a mut [u8; DIGITS]) -> Result<&'a str, WordError> {
    let hex = Hex::parse(text).map_err(WordError::Hex)?;
    let word = hex
        .bytes::<WORD_BYTES>()
        .ok_or(WordError::Length(hex.len()))?;
    Ok(decimal(&word, buf))
}

/// Formats at most 32 big-endian bytes into `buf`.
fn format<'a>(bytes: &[u8], buf: &'a mut [u8; DIGITS]) -> &'a str {
    let bytes = trim_leading_zeros(bytes);
    let start = if bytes.len() <= 16 {
        let mut value = 0u128;
        for &b in bytes {
            value = (value << 8) | u128::from(b);
        }
        write_u128(value, buf)
    } else {
        let mut limbs = [0u64; WORD_BYTES / 8];
        let count = fill_limbs(bytes, &mut limbs);
        write_limbs(&mut limbs[..count], buf)
    };
    as_str(&buf[start..])
}

fn trim_leading_zeros(bytes: &[u8]) -> &[u8] {
    let first = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
    &bytes[first..]
}

fn as_str(digits: &[u8]) -> &str {
    std::str::from_utf8(digits).expect("only ASCII digits are written")
}

/// Packs big-endian `bytes` (at least one) into 64-bit limbs, most
/// significant first. Returns the number of limbs used.
fn fill_limbs(bytes: &[u8], limbs: &mut [u64]) -> usize {
    let count = bytes.len().div_ceil(8);
    let head = bytes.len() - (count - 1) * 8;
    limbs[0] = bytes[..head]
        .iter()
        .fold(0u64, |acc, &b| (acc << 8) | u64::from(b));
    let (chunks, _) = bytes[head..].as_chunks::<8>();
    for (limb, chunk) in limbs[1..count].iter_mut().zip(chunks) {
        *limb = u64::from_be_bytes(*chunk);
    }
    count
}

/// Writes `value` at the end of `buf`; returns the index of the first digit.
fn write_u128(value: u128, buf: &mut [u8]) -> usize {
    let chunk = u128::from(CHUNK);
    if value < chunk {
        return write_u64(value as u64, buf, buf.len());
    }
    let mut end = buf.len();
    let mut rest = value;
    while rest >= chunk {
        let quotient = rest / chunk;
        // One 128-bit division; the remainder comes from a multiplication.
        write_chunk(
            (rest - quotient * chunk) as u64,
            &mut buf[end - CHUNK_DIGITS..end],
        );
        end -= CHUNK_DIGITS;
        rest = quotient;
    }
    write_u64(rest as u64, buf, end)
}

/// Writes the number held in `limbs` (most significant first) at the end of
/// `buf`, dividing the limbs in place; returns the index of the first digit.
fn write_limbs(limbs: &mut [u64], buf: &mut [u8]) -> usize {
    let mut end = buf.len();
    let mut first = 0;
    loop {
        // Divide by 10^19; the remainder is the next 19 digits.
        let mut rem = 0u64;
        for limb in &mut limbs[first..] {
            let cur = (u128::from(rem) << 64) | u128::from(*limb);
            // `rem < 10^19`, so the quotient fits a u64.
            let quotient = (cur / u128::from(CHUNK)) as u64;
            rem = (cur - u128::from(quotient) * u128::from(CHUNK)) as u64;
            *limb = quotient;
        }
        while first < limbs.len() && limbs[first] == 0 {
            first += 1;
        }
        if first == limbs.len() {
            // Most significant chunk: no zero padding.
            return write_u64(rem, buf, end);
        }
        write_chunk(rem, &mut buf[end - CHUNK_DIGITS..end]);
        end -= CHUNK_DIGITS;
    }
}

/// "00", "01", ..., "99": two digits per division when writing.
const DIGIT_PAIRS: &[u8; 200] = b"\
0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

/// Writes `value` so that it ends at `end`; returns the index of its first
/// digit.
fn write_u64(mut value: u64, buf: &mut [u8], end: usize) -> usize {
    let mut i = end;
    while value >= 100 {
        let pair = (value % 100) as usize * 2;
        value /= 100;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGIT_PAIRS[pair..pair + 2]);
    }
    if value >= 10 {
        let pair = value as usize * 2;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGIT_PAIRS[pair..pair + 2]);
    } else {
        i -= 1;
        buf[i] = b'0' + value as u8;
    }
    i
}

/// Writes a value below 10^19 as exactly 19 digits, zero padded.
fn write_chunk(mut value: u64, out: &mut [u8]) {
    let mut i = out.len();
    while i > 1 {
        let pair = (value % 100) as usize * 2;
        value /= 100;
        i -= 2;
        out[i..i + 2].copy_from_slice(&DIGIT_PAIRS[pair..pair + 2]);
    }
    out[0] = b'0' + value as u8;
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";

    /// `bytes` (at most 32) as a word: left-padded with zero bytes.
    fn word(bytes: &[u8]) -> [u8; WORD_BYTES] {
        let mut word = [0u8; WORD_BYTES];
        word[WORD_BYTES - bytes.len()..].copy_from_slice(bytes);
        word
    }

    /// The decimal string of at most 32 big-endian bytes, through the word.
    fn to_decimal(bytes: &[u8]) -> String {
        let mut buf = [0u8; DIGITS];
        decimal(&word(bytes), &mut buf).to_owned()
    }

    /// The word of `bytes` as the raw lake writes it: `0x` and 64 lowercase
    /// digits.
    fn hex_word(bytes: &[u8]) -> String {
        let digits: String = word(bytes).iter().map(|b| format!("{b:02x}")).collect();
        format!("0x{digits}")
    }

    /// The schoolbook conversion `blocks/src/evm/decimal.rs` replaced (#513),
    /// kept there and here as the reference.
    fn legacy_to_string(bytes: &[u8]) -> String {
        if bytes.is_empty() {
            return "0".to_string();
        }
        let mut result = vec![0u8];
        for &byte in bytes {
            let mut carry = 0u16;
            for digit in result.iter_mut().rev() {
                let val = (*digit as u16) * 256 + carry;
                *digit = (val % 10) as u8;
                carry = val / 10;
            }
            while carry > 0 {
                result.insert(0, (carry % 10) as u8);
                carry /= 10;
            }
            let mut carry = byte as u16;
            for digit in result.iter_mut().rev() {
                let val = (*digit as u16) + carry;
                *digit = (val % 10) as u8;
                carry = val / 10;
            }
            while carry > 0 {
                result.insert(0, (carry % 10) as u8);
                carry /= 10;
            }
        }
        while result.len() > 1 && result[0] == 0 {
            result.remove(0);
        }
        result.into_iter().map(|d| (b'0' + d) as char).collect()
    }

    /// Deterministic xorshift64* generator, so failures are reproducible.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn bytes(&mut self, len: usize) -> Vec<u8> {
            (0..len).map(|_| self.next() as u8).collect()
        }
    }

    /// Every way in gives the legacy conversion's digits: the bytes as they
    /// are, the same bytes as a word, and the word's hex text.
    fn assert_matches_legacy(bytes: &[u8]) {
        let expected = legacy_to_string(bytes);
        let mut buf = [0u8; DIGITS];
        assert_eq!(format(bytes, &mut buf), expected, "format({bytes:02x?})");
        assert_eq!(to_decimal(bytes), expected, "decimal({bytes:02x?})");
        let mut buf = [0u8; DIGITS];
        assert_eq!(
            from_hex(&hex_word(bytes), &mut buf),
            Ok(expected.as_str()),
            "from_hex({bytes:02x?})"
        );
    }

    #[test]
    fn matches_legacy_for_every_one_and_two_byte_value() {
        assert_matches_legacy(&[]);
        for value in 0..=u8::MAX {
            assert_matches_legacy(&[value]);
        }
        for value in 0..=u16::MAX {
            assert_matches_legacy(&value.to_be_bytes());
        }
    }

    #[test]
    fn matches_legacy_for_random_values_of_every_length() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for len in 0..=WORD_BYTES {
            for _ in 0..2_000 {
                assert_matches_legacy(&rng.bytes(len));
            }
        }
    }

    #[test]
    fn matches_legacy_with_leading_zero_bytes() {
        let mut rng = Rng(42);
        for zeros in 0..=WORD_BYTES {
            for len in 0..=WORD_BYTES - zeros {
                let mut bytes = vec![0u8; zeros];
                bytes.extend(rng.bytes(len));
                assert_matches_legacy(&bytes);
            }
        }
    }

    #[test]
    fn matches_legacy_at_boundaries() {
        for len in 0..=WORD_BYTES {
            assert_matches_legacy(&vec![0xff; len]);
            assert_matches_legacy(&vec![0x00; len]);
        }
        // 2^0, 2^8, ..., 2^248: a one in each byte of the word.
        for len in 1..=WORD_BYTES {
            let mut power_of_two = vec![0u8; len];
            power_of_two[0] = 1;
            assert_matches_legacy(&power_of_two);
        }
        // Powers of ten and their neighbours cross every chunk boundary;
        // 10^77 is the largest a word holds.
        let mut power = vec![1u8];
        for exponent in 0..=77 {
            assert!(power.len() <= WORD_BYTES, "10^{exponent} fits a word");
            for delta in [-1i32, 0, 1] {
                assert_matches_legacy(&add_small(&power, delta));
            }
            power = mul_small(&power, 10);
        }
    }

    #[test]
    fn known_values() {
        assert_eq!(to_decimal(&[]), "0");
        assert_eq!(to_decimal(&[0, 0, 0]), "0");
        assert_eq!(to_decimal(&[1]), "1");
        assert_eq!(to_decimal(&[0x3b, 0x9a, 0xca, 0x00]), "1000000000");
        assert_eq!(to_decimal(&u64::MAX.to_be_bytes()), u64::MAX.to_string());
        // 2^64 and 2^128: one past what a u64 and a u128 hold.
        assert_eq!(
            to_decimal(&[1, 0, 0, 0, 0, 0, 0, 0, 0]),
            "18446744073709551616"
        );
        assert_eq!(to_decimal(&u128::MAX.to_be_bytes()), u128::MAX.to_string());
        let mut two_pow_128 = [0u8; 17];
        two_pow_128[0] = 1;
        assert_eq!(
            to_decimal(&two_pow_128),
            "340282366920938463463374607431768211456"
        );
        assert_eq!(to_decimal(&[0xff; WORD_BYTES]), MAX);
        assert_eq!(MAX.len(), DIGITS);
    }

    #[test]
    fn independent_biguint_oracle_agrees_on_every_length() {
        let mut rng = Rng(0xa0b1_c2d3_e4f5_6789);
        for length in 0..=WORD_BYTES {
            for _ in 0..64 {
                let bytes = rng.bytes(length);
                let expected = ::num_bigint::BigUint::from_bytes_be(&bytes).to_str_radix(10);
                assert_eq!(to_decimal(&bytes), expected, "{bytes:02x?}");
                let mut buf = [0u8; DIGITS];
                assert_eq!(
                    from_hex(&hex_word(&bytes), &mut buf),
                    Ok(expected.as_str()),
                    "{bytes:02x?}"
                );
            }
        }
        // The boundaries named by the design: 0, 1, 2^64, 2^128, 2^256 - 1.
        let one = ::num_bigint::BigUint::from(1u8);
        for value in [
            ::num_bigint::BigUint::from(0u8),
            one.clone(),
            &one << 64,
            (&one << 64) - &one,
            &one << 128,
            (&one << 128) - &one,
            &one << 255,
            (&one << 256) - &one,
        ] {
            assert_eq!(to_decimal(&value.to_bytes_be()), value.to_str_radix(10));
        }
    }

    #[test]
    fn a_word_is_read_from_hex_of_either_case() {
        let mut buf = [0u8; DIGITS];
        let zero = format!("0x{}", "0".repeat(64));
        assert_eq!(from_hex(&zero, &mut buf), Ok("0"));
        let one = format!("0x{}1", "0".repeat(63));
        assert_eq!(from_hex(&one, &mut buf), Ok("1"));
        for max in [
            format!("0x{}", "f".repeat(64)),
            format!("0x{}", "F".repeat(64)),
            format!("0x{}", "fF".repeat(32)),
        ] {
            assert_eq!(from_hex(&max, &mut buf), Ok(MAX));
        }
        // Leading zero digits are not leading zeros of the number.
        let padded = format!("0x{}0de0b6b3a7640000", "0".repeat(48));
        assert_eq!(from_hex(&padded, &mut buf), Ok("1000000000000000000"));
        let mixed = format!("0x{}0DE0b6B3a7640000", "0".repeat(48));
        assert_eq!(from_hex(&mixed, &mut buf), Ok("1000000000000000000"));
    }

    #[test]
    fn text_that_is_not_a_word_is_refused_with_its_length_or_its_defect() {
        let mut buf = [0u8; DIGITS];
        for (bytes, text) in [
            (0, "0x".to_owned()),
            (1, "0x01".to_owned()),
            (31, format!("0x{}", "ff".repeat(31))),
            (33, format!("0x{}", "ff".repeat(33))),
            (64, format!("0x{}", "00".repeat(64))),
        ] {
            assert_eq!(
                from_hex(&text, &mut buf),
                Err(WordError::Length(bytes)),
                "{text}"
            );
        }
        for (text, error) in [
            ("ff".repeat(32), HexError::Prefix),
            (format!("0x{}", "f".repeat(63)), HexError::OddDigits),
            (format!("0x{}g", "f".repeat(63)), HexError::Digit(65)),
            (String::new(), HexError::Prefix),
        ] {
            assert_eq!(
                from_hex(&text, &mut buf),
                Err(WordError::Hex(error)),
                "{text}"
            );
        }
        assert_eq!(
            WordError::Length(31).to_string(),
            "it holds 31 bytes, not 32"
        );
        assert_eq!(
            WordError::Hex(HexError::OddDigits).to_string(),
            HexError::OddDigits.to_string()
        );
    }

    /// One buffer serves any number of conversions: each returns its own
    /// digits, whatever the buffer held before.
    #[test]
    fn a_reused_buffer_keeps_nothing_of_the_value_before() {
        let mut buf = [0u8; DIGITS];
        assert_eq!(decimal(&[0xff; WORD_BYTES], &mut buf), MAX);
        assert_eq!(decimal(&word(&[42]), &mut buf), "42");
        assert_eq!(decimal(&word(&[]), &mut buf), "0");
        assert_eq!(decimal(&word(&u64::MAX.to_be_bytes()), &mut buf).len(), 20);
    }

    /// `bytes * factor`, big-endian.
    fn mul_small(bytes: &[u8], factor: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(bytes.len() + 1);
        let mut carry = 0u32;
        for &b in bytes.iter().rev() {
            let v = u32::from(b) * factor + carry;
            out.push(v as u8);
            carry = v >> 8;
        }
        while carry > 0 {
            out.push(carry as u8);
            carry >>= 8;
        }
        out.reverse();
        out
    }

    /// `bytes + delta` for `delta` in -1..=1, big-endian; `bytes` must be > 0
    /// when `delta` is -1.
    fn add_small(bytes: &[u8], delta: i32) -> Vec<u8> {
        let mut out = bytes.to_vec();
        match delta {
            1 => {
                for b in out.iter_mut().rev() {
                    let (v, overflow) = b.overflowing_add(1);
                    *b = v;
                    if !overflow {
                        return out;
                    }
                }
                out.insert(0, 1);
            }
            -1 => {
                for b in out.iter_mut().rev() {
                    let (v, borrow) = b.overflowing_sub(1);
                    *b = v;
                    if !borrow {
                        break;
                    }
                }
            }
            _ => {}
        }
        out
    }
}
