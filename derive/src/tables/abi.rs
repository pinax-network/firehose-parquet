//! The ABI types the protocol events use. Scalar types occupy one word in
//! the event data or an indexed topic. The event decoder handles the layout
//! of arrays, tuples, dynamic bytes and strings.
//!
//! | Solidity type | Column | Value |
//! |---|---|---|
//! | `address` | `string` | the last 20 bytes, as `0x` and lowercase hex |
//! | `bytes32` | `string` | the word, as `0x` and lowercase hex |
//! | `bytes4`, `bytes` | `string` | the bytes without padding, as `0x` and lowercase hex |
//! | `string` | `string` | UTF-8 text without padding |
//! | `bool` | `boolean` | false for 0 and true for 1 |
//! | arrays, tuples | `array`, `struct` | typed elements and named fields in ABI order |
//! | `uint8` to `uint56` | `long` | the number |
//! | `uint64` to `uint256` | `string` | the number in decimal, no leading zeros |
//! | `int8` to `int64` | `long` | the number |
//! | `int72` to `int256` | `string` | the number in decimal, `-` before a negative one |
//!
//! An integer is a `long` when every value of its type is one, so a `uint64`
//! is text. No Delta type holds 256 bits; the text is the form the raw lake
//! already has for `calls.value` and `erc20_transfers.amount`.
//!
//! A word must be the encoding of its type, as Solidity and Vyper emit it:
//! the bytes above an `address` or a `uint<N>` are zero, and an `int<N>` is
//! sign-extended from its N bits. A word that is not belongs to a log some
//! contract assembled by hand under the same signature, and
//! [`AbiType::decode`] returns nothing for it rather than cut it to size: a
//! column documented as a `uint160` holds only `uint160` values.

use super::uint256::{self, DIGITS, WORD_BYTES};
use super::ColumnType;

/// Bytes of an address.
const ADDRESS_BYTES: usize = 20;

/// The widest unsigned integer every value of which is a `long`: 56 bits,
/// the last multiple of 8 below 63.
const LONG_UINT_BITS: u16 = 56;

/// The widest signed integer every value of which is a `long`.
const LONG_INT_BITS: u16 = 64;

/// The characters of the longest text a word becomes: `-` and the 78 digits
/// of 2^255, which is longer than `0x` and the 64 digits of a `bytes32`.
pub const TEXT_CHARS: usize = 1 + DIGITS;

/// Tuple fields in ABI order, with their Delta column names.
pub type Fields = &'static [(&'static str, AbiType)];

/// A Solidity type used by the event registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbiType {
    /// `address`.
    Address,
    /// `bytes32`.
    Bytes32,
    /// Four bytes, padded on the right.
    Bytes4,
    Bool,
    /// A length followed by right-padded bytes in the tail.
    Bytes,
    /// A length in bytes followed by right-padded UTF-8 text.
    Utf8,
    /// Arrays and tuples have static members. Only top-level event
    /// parameters may need an offset in the events we support.
    Array(&'static AbiType),
    FixedArray(&'static AbiType, usize),
    Tuple(Fields),
    /// `uint<bits>`: `bits` is a multiple of 8 from 8 to 256.
    Uint(u16),
    /// `int<bits>`, in two's complement: `bits` is a multiple of 8 from 8 to
    /// 256.
    Int(u16),
}

/// What a word holds, as its column's type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    Boolean(bool),
    /// A `long` column's value.
    Long(i64),
    /// A `string` column's value.
    Text(&'a str),
}

impl AbiType {
    /// The type as Solidity and an event's signature spell it: `address`,
    /// `bytes32`, `uint160`, `int24`.
    pub fn name(self) -> String {
        match self {
            AbiType::Address => "address".to_owned(),
            AbiType::Bytes32 => "bytes32".to_owned(),
            AbiType::Bytes4 => "bytes4".to_owned(),
            AbiType::Bool => "bool".to_owned(),
            AbiType::Bytes => "bytes".to_owned(),
            AbiType::Utf8 => "string".to_owned(),
            AbiType::Array(item) => format!("{}[]", item.name()),
            AbiType::FixedArray(item, n) => format!("{}[{n}]", item.name()),
            AbiType::Tuple(fields) => format!(
                "({})",
                fields
                    .iter()
                    .map(|(_, ty)| ty.name())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            AbiType::Uint(bits) => format!("uint{bits}"),
            AbiType::Int(bits) => format!("int{bits}"),
        }
    }

    /// Whether Solidity has the type: an integer's width is a multiple of 8
    /// from 8 to 256.
    pub fn exists(self) -> bool {
        match self {
            AbiType::Address
            | AbiType::Bytes32
            | AbiType::Bytes4
            | AbiType::Bool
            | AbiType::Bytes
            | AbiType::Utf8 => true,
            AbiType::Array(item) => item.exists() && !item.dynamic(),
            AbiType::FixedArray(item, n) => n > 0 && item.exists() && !item.dynamic(),
            AbiType::Tuple(fields) => {
                !fields.is_empty() && fields.iter().all(|(_, ty)| ty.exists() && !ty.dynamic())
            }
            AbiType::Uint(bits) | AbiType::Int(bits) => {
                (8..=256).contains(&bits) && bits.is_multiple_of(8)
            }
        }
    }

    /// Whether the head holds an offset to a length and payload.
    pub fn dynamic(self) -> bool {
        matches!(self, Self::Bytes | Self::Utf8 | Self::Array(_))
    }

    /// Solidity hashes indexed arrays, tuples and dynamic bytes. Only a
    /// scalar can be decoded from a topic.
    pub fn scalar(self) -> bool {
        !matches!(
            self,
            Self::Bytes | Self::Utf8 | Self::Array(_) | Self::FixedArray(..) | Self::Tuple(_)
        )
    }

    /// The number of bytes occupied inline, including the offset word of
    /// a dynamic parameter. Dimensions here are registry constants.
    pub fn head_bytes(self) -> usize {
        match self {
            Self::FixedArray(item, n) => n * item.head_bytes(),
            Self::Tuple(fields) => fields.iter().map(|(_, ty)| ty.head_bytes()).sum(),
            _ => WORD_BYTES,
        }
    }

    /// The type of the column a parameter of this type becomes.
    pub const fn column(self) -> ColumnType {
        match self {
            AbiType::Bool => ColumnType::Boolean,
            AbiType::Array(item) | AbiType::FixedArray(item, _) => ColumnType::Array(item),
            AbiType::Tuple(fields) => ColumnType::Struct(fields),
            AbiType::Uint(bits) if bits <= LONG_UINT_BITS => ColumnType::Long,
            AbiType::Int(bits) if bits <= LONG_INT_BITS => ColumnType::Long,
            _ => ColumnType::String,
        }
    }

    /// How the column's value is written, for the schema reference: `hex`
    /// for bytes, the Solidity type for a number.
    pub fn form(self) -> String {
        match self {
            AbiType::Address | AbiType::Bytes32 | AbiType::Bytes4 | AbiType::Bytes => {
                "hex".to_owned()
            }
            AbiType::Bool | AbiType::Utf8 | AbiType::Tuple(_) => String::new(),
            AbiType::Array(item) | AbiType::FixedArray(item, _) => item.form(),
            AbiType::Uint(_) | AbiType::Int(_) => self.name(),
        }
    }

    /// The bytes of a word above the type's own, which its encoding fixes;
    /// none for a type that fills the word.
    fn padding(self) -> usize {
        match self {
            AbiType::Address => WORD_BYTES - ADDRESS_BYTES,
            AbiType::Bytes32 | AbiType::Bytes4 => 0,
            AbiType::Bool => WORD_BYTES - 1,
            AbiType::Bytes
            | AbiType::Utf8
            | AbiType::Array(_)
            | AbiType::FixedArray(..)
            | AbiType::Tuple(_) => {
                unreachable!("only a scalar has word padding")
            }
            AbiType::Uint(bits) | AbiType::Int(bits) => WORD_BYTES - (bits / 8) as usize,
        }
    }

    /// Whether `word` is the encoding of a value of the type.
    pub fn encodes(self, word: &[u8; WORD_BYTES]) -> bool {
        if !self.scalar() {
            return false;
        }
        if self == Self::Bytes4 {
            return word[4..].iter().all(|&byte| byte == 0);
        }
        if self == Self::Bool && word[WORD_BYTES - 1] > 1 {
            return false;
        }
        let (padding, value) = word.split_at(self.padding());
        let fill = match self {
            // Sign-extended: the padding repeats the value's sign bit.
            AbiType::Int(_) if value.first().is_some_and(|byte| byte & 0x80 != 0) => 0xff,
            _ => 0x00,
        };
        padding.iter().all(|byte| *byte == fill)
    }

    /// The value `word` holds; none when the word is not the encoding of a
    /// value of the type ([`AbiType::encodes`]). Text is written into `buf`.
    pub fn decode<'a>(
        self,
        word: &[u8; WORD_BYTES],
        buf: &'a mut [u8; TEXT_CHARS],
    ) -> Option<Value<'a>> {
        if !self.encodes(word) {
            return None;
        }
        let (_, low) = word.split_at(WORD_BYTES - 8);
        let low: [u8; 8] = low.try_into().expect("the last 8 bytes of a word");
        Some(match (self, self.column()) {
            (Self::Bytes4, _) => Value::Text(hex(&word[..4], buf)),
            (Self::Bool, _) => Value::Boolean(word[WORD_BYTES - 1] == 1),
            (
                Self::Bytes | Self::Utf8 | Self::Array(_) | Self::FixedArray(..) | Self::Tuple(_),
                _,
            ) => return None,
            // The bytes above the last eight are zeros or the sign.
            (AbiType::Uint(_), ColumnType::Long) => {
                Value::Long(i64::try_from(u64::from_be_bytes(low)).ok()?)
            }
            (AbiType::Int(_), ColumnType::Long) => Value::Long(i64::from_be_bytes(low)),
            (AbiType::Address | AbiType::Bytes32, _) => {
                Value::Text(hex(&word[self.padding()..], buf))
            }
            (AbiType::Uint(_), _) => Value::Text(unsigned(word, buf)),
            (AbiType::Int(_), _) => Value::Text(signed(word, buf)),
        })
    }
}

/// `bytes` as `0x` and two lowercase digits per byte, written into `buf`. At
/// most 32 bytes.
fn hex<'a>(bytes: &[u8], buf: &'a mut [u8; TEXT_CHARS]) -> &'a str {
    const DIGIT: &[u8; 16] = b"0123456789abcdef";
    let text = &mut buf[..2 + 2 * bytes.len()];
    text[..2].copy_from_slice(b"0x");
    let (pairs, _) = text[2..].as_chunks_mut::<2>();
    for (pair, byte) in pairs.iter_mut().zip(bytes) {
        *pair = [
            DIGIT[usize::from(byte >> 4)],
            DIGIT[usize::from(byte & 0x0f)],
        ];
    }
    std::str::from_utf8(text).expect("0x and hex digits are ASCII")
}

/// The unsigned integer `word` in decimal, written into `buf`.
fn unsigned<'a>(word: &[u8; WORD_BYTES], buf: &'a mut [u8; TEXT_CHARS]) -> &'a str {
    let mut digits = [0u8; DIGITS];
    let number = uint256::decimal(word, &mut digits).as_bytes();
    let text = &mut buf[..number.len()];
    text.copy_from_slice(number);
    std::str::from_utf8(text).expect("decimal digits are ASCII")
}

/// The two's complement integer `word` in decimal, written into `buf`: `-`
/// before a negative number, never before zero.
fn signed<'a>(word: &[u8; WORD_BYTES], buf: &'a mut [u8; TEXT_CHARS]) -> &'a str {
    if word[0] & 0x80 == 0 {
        return unsigned(word, buf);
    }
    // The magnitude of a negative number: every bit inverted, plus one.
    // That of -2^255 is 2^255, which a word holds.
    let mut magnitude = [0u8; WORD_BYTES];
    let mut carry = true;
    for (out, byte) in magnitude.iter_mut().zip(word).rev() {
        let (sum, overflow) = (!byte).overflowing_add(u8::from(carry));
        *out = sum;
        carry = overflow;
    }
    let mut digits = [0u8; DIGITS];
    let number = uint256::decimal(&magnitude, &mut digits).as_bytes();
    let text = &mut buf[..1 + number.len()];
    text[0] = b'-';
    text[1..].copy_from_slice(number);
    std::str::from_utf8(text).expect("a sign and decimal digits are ASCII")
}

#[cfg(test)]
mod tests;
