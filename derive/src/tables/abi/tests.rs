//! Each type's column and each word's value, held to `num_bigint`.

use num_bigint::{BigInt, BigUint};

use super::*;
use crate::tables::testing::U256_MAX;

/// -2^255.
const I256_MIN: &str =
    "-57896044618658097711785492504343953926634992332820282019728792003956564819968";

/// 2^255 - 1.
const I256_MAX: &str =
    "57896044618658097711785492504343953926634992332820282019728792003956564819967";

/// Every width Solidity has.
fn widths() -> impl Iterator<Item = u16> {
    (8..=256).step_by(8)
}

/// The word whose last bytes are `tail`, under `fill`.
fn word(fill: u8, tail: &[u8]) -> [u8; WORD_BYTES] {
    let mut word = [fill; WORD_BYTES];
    word[WORD_BYTES - tail.len()..].copy_from_slice(tail);
    word
}

/// What `ty` makes of `word`, text copied out of the buffer.
fn decoded(ty: AbiType, word: &[u8; WORD_BYTES]) -> Option<(Option<i64>, Option<String>)> {
    let mut buf = [0u8; TEXT_CHARS];
    ty.decode(word, &mut buf).map(|value| match value {
        Value::Boolean(value) => (Some(i64::from(value)), None),
        Value::Long(value) => (Some(value), None),
        Value::Text(value) => (None, Some(value.to_owned())),
    })
}

fn long(ty: AbiType, word: &[u8; WORD_BYTES]) -> Option<i64> {
    decoded(ty, word).map(|(value, _)| value.expect("a long"))
}

fn text(ty: AbiType, word: &[u8; WORD_BYTES]) -> Option<String> {
    decoded(ty, word).map(|(_, value)| value.expect("text"))
}

#[test]
fn a_type_is_named_as_a_signature_spells_it() {
    assert_eq!(AbiType::Address.name(), "address");
    assert_eq!(AbiType::Bytes32.name(), "bytes32");
    assert_eq!(AbiType::Uint(256).name(), "uint256");
    assert_eq!(AbiType::Uint(8).name(), "uint8");
    assert_eq!(AbiType::Int(24).name(), "int24");
    // Bytes are `hex` in the schema reference, a number its own type.
    assert_eq!(AbiType::Address.form(), "hex");
    assert_eq!(AbiType::Bytes32.form(), "hex");
    assert_eq!(AbiType::Uint(160).form(), "uint160");
    assert_eq!(AbiType::Int(24).form(), "int24");
}

#[test]
fn an_integer_has_a_width_of_whole_bytes_up_to_a_word() {
    assert!(AbiType::Address.exists());
    assert!(AbiType::Bytes32.exists());
    for bits in widths() {
        assert!(AbiType::Uint(bits).exists(), "uint{bits}");
        assert!(AbiType::Int(bits).exists(), "int{bits}");
    }
    for bits in [0, 1, 7, 9, 12, 100, 255, 257, 264, 512] {
        assert!(!AbiType::Uint(bits).exists(), "uint{bits}");
        assert!(!AbiType::Int(bits).exists(), "int{bits}");
    }
}

/// A `long` holds every value of the type, or the column is text.
#[test]
fn an_integer_is_a_long_only_when_every_value_of_its_type_is_one() {
    assert_eq!(AbiType::Address.column(), ColumnType::String);
    assert_eq!(AbiType::Bytes32.column(), ColumnType::String);
    for bits in widths() {
        let unsigned = BigUint::from(2u8).pow(u32::from(bits)) - 1u8;
        let fits = unsigned <= BigUint::from(i64::MAX as u64);
        let column = if fits {
            ColumnType::Long
        } else {
            ColumnType::String
        };
        assert_eq!(AbiType::Uint(bits).column(), column, "uint{bits}");
        let column = if bits <= 64 {
            ColumnType::Long
        } else {
            ColumnType::String
        };
        assert_eq!(AbiType::Int(bits).column(), column, "int{bits}");
    }
    // The boundaries by name: a uint64 is not a long, an int64 is.
    assert_eq!(AbiType::Uint(56).column(), ColumnType::Long);
    assert_eq!(AbiType::Uint(64).column(), ColumnType::String);
    assert_eq!(AbiType::Int(64).column(), ColumnType::Long);
    assert_eq!(AbiType::Int(72).column(), ColumnType::String);
}

#[test]
fn an_address_is_the_last_20_bytes_in_lowercase_hex() {
    let address = word(0x00, &[0xAB; 20]);
    assert_eq!(
        text(AbiType::Address, &address).as_deref(),
        Some(format!("0x{}", "ab".repeat(20)).as_str())
    );
    assert_eq!(
        text(AbiType::Address, &[0; WORD_BYTES]).as_deref(),
        Some(format!("0x{}", "00".repeat(20)).as_str())
    );
    // Every digit.
    let digits: Vec<u8> = (0..20).map(|at| at * 13 + 1).collect();
    let expected: String = digits.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(
        text(AbiType::Address, &word(0x00, &digits)),
        Some(format!("0x{expected}"))
    );
    // Any of the 12 bytes above it set, and it is no address.
    for at in 0..12 {
        let mut dirty = address;
        dirty[at] = 0x01;
        assert_eq!(text(AbiType::Address, &dirty), None, "byte {at}");
        assert!(!AbiType::Address.encodes(&dirty));
    }
    assert!(AbiType::Address.encodes(&address));
}

#[test]
fn a_bytes32_is_the_whole_word_in_lowercase_hex() {
    let bytes: Vec<u8> = (0..32).map(|at| 0xff - at * 7).collect();
    let expected: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(
        text(AbiType::Bytes32, &word(0x00, &bytes)),
        Some(format!("0x{expected}"))
    );
    assert!(AbiType::Bytes32.encodes(&[0xff; WORD_BYTES]));
    assert_eq!(
        text(AbiType::Bytes32, &[0xff; WORD_BYTES]).map(|text| text.len()),
        Some(66)
    );
}

/// Zero, one, the largest value and a byte above it, for every width.
#[test]
fn an_unsigned_integer_is_its_number_and_nothing_above_its_width() {
    for bits in widths() {
        let ty = AbiType::Uint(bits);
        let bytes = usize::from(bits / 8);
        let max = word(0x00, &vec![0xff; bytes]);
        let one = word(0x00, &[1]);
        let expected_max = (BigUint::from(2u8).pow(u32::from(bits)) - 1u8).to_string();
        if ty.column() == ColumnType::Long {
            assert_eq!(long(ty, &[0; WORD_BYTES]), Some(0), "uint{bits}");
            assert_eq!(long(ty, &one), Some(1), "uint{bits}");
            assert_eq!(
                long(ty, &max).map(|max| max.to_string()),
                Some(expected_max),
                "uint{bits}"
            );
        } else {
            assert_eq!(text(ty, &[0; WORD_BYTES]).as_deref(), Some("0"));
            assert_eq!(text(ty, &one).as_deref(), Some("1"), "uint{bits}");
            assert_eq!(text(ty, &max), Some(expected_max), "uint{bits}");
        }
        // One bit above the width, in the lowest byte of the padding and in
        // the highest.
        if bytes == WORD_BYTES {
            continue;
        }
        for at in [WORD_BYTES - bytes - 1, 0] {
            let mut over = max;
            over[at] = 0x01;
            assert_eq!(decoded(ty, &over), None, "uint{bits}, byte {at}");
            assert!(!ty.encodes(&over));
        }
    }
    assert_eq!(
        text(AbiType::Uint(256), &[0xff; WORD_BYTES]).as_deref(),
        Some(U256_MAX)
    );
    assert_eq!(
        text(AbiType::Uint(64), &word(0x00, &[0xff; 8])).as_deref(),
        Some("18446744073709551615")
    );
    assert_eq!(
        long(AbiType::Uint(56), &word(0x00, &[0xff; 7])),
        Some(72_057_594_037_927_935)
    );
    assert_eq!(
        long(AbiType::Uint(24), &word(0x00, &[0x0b, 0xb8])),
        Some(3000)
    );
}

/// Zero, -1, the smallest and the largest value, and a padding that is not
/// the sign, for every width.
#[test]
fn a_signed_integer_is_sign_extended_from_its_width() {
    for bits in widths() {
        let ty = AbiType::Int(bits);
        let bytes = usize::from(bits / 8);
        let mut min = vec![0x00; bytes];
        min[0] = 0x80;
        let mut max = vec![0xff; bytes];
        max[0] = 0x7f;
        let power = BigInt::from(2).pow(u32::from(bits) - 1);
        let cases = [
            ([0x00; WORD_BYTES], BigInt::from(0)),
            ([0xff; WORD_BYTES], BigInt::from(-1)),
            (word(0xff, &min), -power.clone()),
            (word(0x00, &max), power - 1),
        ];
        for (word, expected) in &cases {
            let expected = expected.to_string();
            let found = match decoded(ty, word) {
                Some((Some(value), None)) => value.to_string(),
                Some((None, Some(value))) => value,
                other => panic!("int{bits}: {other:?}"),
            };
            assert_eq!(found, expected, "int{bits}");
        }
        if bytes == WORD_BYTES {
            continue;
        }
        // The smallest value under zeros and the largest under ones: the
        // padding is not the sign. Then one byte of the padding wrong, the
        // lowest and the highest.
        assert_eq!(decoded(ty, &word(0x00, &min)), None, "int{bits}");
        assert_eq!(decoded(ty, &word(0xff, &max)), None, "int{bits}");
        for at in [WORD_BYTES - bytes - 1, 0] {
            let mut negative = word(0xff, &min);
            negative[at] = 0xfe;
            assert_eq!(decoded(ty, &negative), None, "int{bits}, byte {at}");
            let mut positive = word(0x00, &max);
            positive[at] = 0x01;
            assert_eq!(decoded(ty, &positive), None, "int{bits}, byte {at}");
        }
    }
    assert_eq!(
        text(AbiType::Int(256), &word(0x00, &[0x80])).as_deref(),
        Some("128")
    );
    let mut min = [0u8; WORD_BYTES];
    min[0] = 0x80;
    assert_eq!(text(AbiType::Int(256), &min).as_deref(), Some(I256_MIN));
    let mut max = [0xff; WORD_BYTES];
    max[0] = 0x7f;
    assert_eq!(text(AbiType::Int(256), &max).as_deref(), Some(I256_MAX));
    // A tick, as a Uniswap V3 pool emits it.
    assert_eq!(
        long(AbiType::Int(24), &word(0xff, &[0xf2, 0x76, 0x18])),
        Some(-887_272)
    );
    assert_eq!(
        long(AbiType::Int(24), &word(0x00, &[0x0d, 0x89, 0xe8])),
        Some(887_272)
    );
    assert_eq!(
        long(AbiType::Int(64), &word(0xff, &[0x80, 0, 0, 0, 0, 0, 0, 0])),
        Some(i64::MIN)
    );
    // Never `-0`.
    assert_eq!(
        text(AbiType::Int(128), &[0; WORD_BYTES]).as_deref(),
        Some("0")
    );
}

/// Words of every pattern, each read as every type that takes it, against
/// `num_bigint`.
#[test]
fn every_number_is_the_one_num_bigint_reads() {
    let mut words = Vec::new();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for _ in 0..200 {
        let mut word = [0u8; WORD_BYTES];
        for byte in &mut word {
            // xorshift: fixed, so a failure repeats.
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = (state >> 32) as u8;
        }
        words.push(word);
    }
    let mut checked = 0;
    for value in &words {
        for bits in widths() {
            let bytes = usize::from(bits / 8);
            let tail = &value[WORD_BYTES - bytes..];
            let unsigned = word(0x00, tail);
            let expected = BigUint::from_bytes_be(tail).to_string();
            let found = match decoded(AbiType::Uint(bits), &unsigned) {
                Some((Some(value), None)) => value.to_string(),
                Some((None, Some(value))) => value,
                other => panic!("uint{bits}: {other:?}"),
            };
            assert_eq!(found, expected, "uint{bits}");

            let fill = if tail[0] & 0x80 == 0 { 0x00 } else { 0xff };
            let signed = word(fill, tail);
            let expected = BigInt::from_signed_bytes_be(tail).to_string();
            let found = match decoded(AbiType::Int(bits), &signed) {
                Some((Some(value), None)) => value.to_string(),
                Some((None, Some(value))) => value,
                other => panic!("int{bits}: {other:?}"),
            };
            assert_eq!(found, expected, "int{bits}");
            checked += 2;
        }
    }
    assert_eq!(checked, 200 * 32 * 2);
}
