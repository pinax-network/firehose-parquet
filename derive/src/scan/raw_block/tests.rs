use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Int64Array, StringArray,
};

use super::*;

fn col(values: impl Array + 'static) -> ArrayRef {
    Arc::new(values)
}

#[test]
fn native_only_projects_ordinals_without_the_token_payloads() {
    let native = tables(true, false);
    assert!(!native.iter().any(|t| t.name.contains("preimage")));
    for (table, omitted) in [("storage_changes", "key"), ("call_logs", "topics")] {
        let input = native.iter().find(|t| t.name == table).unwrap();
        assert!(input.column("ordinal").is_some());
        assert!(input.column(omitted).is_none());
    }
    let combined = tables(true, true);
    assert_eq!(combined, tables(false, true));
    for (index, table) in combined.iter().enumerate() {
        assert!(!combined[..index]
            .iter()
            .any(|other| other.name == table.name));
    }
}

#[test]
fn a_preimage_belongs_to_its_frame_and_must_match_the_hash() {
    const EMPTY: &str = "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470";
    let batch = RecordBatch::try_from_iter([
        (
            "hash",
            col(StringArray::from(vec![format!("0x{EMPTY}"); 2])),
        ),
        ("preimage", col(StringArray::from(vec!["0x", "0xab"]))),
    ])
    .unwrap();
    let mut call = eth::Call::default();
    preimage(&Row(&batch, 0), &mut call).unwrap();
    assert!(call.keccak_preimages[EMPTY].is_empty());
    assert!(preimage(&Row(&batch, 0), &mut call)
        .unwrap_err()
        .contains("duplicate"));
    let mut other = eth::Call::default();
    assert!(preimage(&Row(&batch, 1), &mut other)
        .unwrap_err()
        .contains("mismatch"));
    preimage(&Row(&batch, 0), &mut other).unwrap();
}

#[test]
fn a_missing_amount_is_distinct_from_zero_and_must_have_zero_magnitude() {
    let batch = RecordBatch::try_from_iter([
        (
            "amount",
            col(StringArray::from(vec!["0", "0", "1", "02", "123"])),
        ),
        (
            "present",
            col(BooleanArray::from(vec![false, true, false, true, true])),
        ),
    ])
    .unwrap();
    let read = |i| Row(&batch, i).amount("amount", "present");
    assert_eq!(read(0).unwrap(), None);
    assert_eq!(read(1).unwrap(), Some(eth::BigInt::default()));
    assert!(read(2).is_err());
    assert!(read(3).is_err());
    assert_eq!(&read(4).unwrap().unwrap().bytes[..], &[123]);
}

#[test]
fn authorization_keeps_the_unsigned_nonce_and_optional_authority() {
    let max = i128::from(u64::MAX);
    let batch = RecordBatch::try_from_iter([
        (
            "nonce",
            col(Decimal128Array::from(vec![max, max, max + 1])
                .with_precision_and_scale(20, 0)
                .unwrap()),
        ),
        ("address", col(StringArray::from(vec![None::<&str>; 3]))),
        ("discarded", col(BooleanArray::from(vec![false; 3]))),
        ("authority", col(StringArray::from(vec![None::<&str>; 3]))),
        (
            "authority_present",
            col(BooleanArray::from(vec![true, false, false])),
        ),
    ])
    .unwrap();
    let auth = authorization(&Row(&batch, 0)).unwrap();
    assert_eq!(auth.nonce, u64::MAX);
    assert!(auth.authority.unwrap().is_empty());
    assert!(authorization(&Row(&batch, 1)).unwrap().authority.is_none());
    assert!(authorization(&Row(&batch, 2)).is_err());
}

#[test]
fn an_ordinal_is_not_a_list_position() {
    let batch = RecordBatch::try_from_iter([
        ("change_position", col(Int64Array::from(vec![0, 1, 3]))),
        ("ordinal", col(Int64Array::from(vec![0, 0, 8]))),
    ])
    .unwrap();
    let mut call = eth::Call::default();
    let mut append = |row| effect("gas_changes", &Row(&batch, row), &mut call, false);
    append(0).unwrap();
    assert!(append(0).is_err());
    append(1).unwrap();
    assert!(append(2).is_err());
    assert_eq!(call.gas_changes.len(), 2);
}
