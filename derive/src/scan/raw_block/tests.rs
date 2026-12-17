use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, Int64Builder,
    ListBuilder, StringArray, StringBuilder, TimestampMicrosecondArray,
};

use super::*;
use crate::tables::ColumnType;

fn col(values: impl Array + 'static) -> ArrayRef {
    Arc::new(values)
}

fn ordinals(values: &[i64]) -> ArrayRef {
    let mut builder = ListBuilder::new(Int64Builder::new());
    builder.values().append_slice(values);
    builder.append(true);
    col(builder.finish())
}

#[test]
fn all_balance_projections_use_only_call_local_gas_evidence() {
    for sources in [tables(true, false), tables(false, true), tables_qualified()] {
        assert!(!sources.iter().any(|s| s.name.ends_with("gas_changes")));
        let calls = sources.iter().find(|s| s.name == "calls").unwrap();
        let field = calls.column("set_code_gas_ordinals").unwrap();
        assert_eq!(field.ty, ColumnType::Longs);
        assert!(!field.nullable);
    }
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
fn the_extra_evidence_is_read_only_for_qualified_maps() {
    let qualified = tables_qualified();
    for (i, source) in qualified.iter().enumerate() {
        assert!(!qualified[..i].iter().any(|s| source.name == s.name));
        for (j, field) in source.columns.iter().enumerate() {
            assert!(!source.columns[..j].iter().any(|f| f.name == field.name));
        }
    }
    for core in [tables(true, false), tables(false, true), tables(true, true)] {
        for table in ["logs", "system_call_logs", "system_keccak_preimages"] {
            assert!(!core.iter().any(|t| t.name == table));
        }
        for (table, field) in [
            ("transactions", "cumulative_gas_used"),
            ("calls", "address_delegates_to_present"),
            ("call_logs", "block_index"),
            ("system_calls", "caller"),
        ] {
            let source = core.iter().find(|t| t.name == table).unwrap();
            assert!(source.column(field).is_none());
        }
    }
    assert!(BLOCKS.column("header_hash").is_none());
    assert!(QUALIFIED_BLOCKS.column("header_hash").is_some());
}

// Feed only the columns requested by the projection, with nonzero log
// indexes independent of the positions in the two source arrays.
fn sample(table: &str, edits: &[(&str, ArrayRef)]) -> RecordBatch {
    let source = std::iter::once(QUALIFIED_BLOCKS)
        .chain(tables_qualified())
        .find(|s| s.name == table)
        .unwrap();
    let fields = source.columns.iter().map(|f| {
        let value = if let Some((_, arr)) = edits.iter().find(|(name, _)| *name == f.name) {
            arr.clone()
        } else {
            match f.ty {
                ColumnType::Long => col(Int64Array::from(vec![match f.name {
                    "num_transactions" | "payload_length" | "num_calls" | "num_logs" => 1,
                    "log_index" => 2,
                    "block_index" => 83,
                    "begin_ordinal" => 6,
                    "ordinal" => 7,
                    "gas_used" | "cumulative_gas_used" => 21000,
                    _ => 0,
                }])),
                ColumnType::Integer => col(Int32Array::from(vec![0])),
                ColumnType::Longs => ordinals(&[]),
                ColumnType::Timestamp => {
                    col(TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC"))
                }
                ColumnType::Boolean => col(BooleanArray::from(vec![matches!(
                    f.name,
                    "header_present" | "receipt_present" | "address_delegates_to_present"
                )])),
                ColumnType::Strings => {
                    let mut topics = ListBuilder::new(StringBuilder::new());
                    topics.values().append_value("0xbeef");
                    topics.append(true);
                    col(topics.finish())
                }
                ColumnType::String => col(StringArray::from(vec![match f.name {
                    "value" => Some("0"),
                    "detail_level" => Some(EXTENDED),
                    "address" => Some("0xab"),
                    "caller" => Some("0xcd"),
                    "address_delegates_to" | "base_fee_per_gas" | "gas_price" => None,
                    "data" if table == "logs" => None,
                    "hash" if table == "system_keccak_preimages" => {
                        Some("0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470")
                    }
                    "hash" | "block_id" | "header_hash" | "tx_hash" => {
                        Some("0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
                    }
                    _ => Some("0x"),
                }])),
                ty => panic!("unexpected {table} source type {ty:?}"),
            }
        };
        (f.name, value)
    });
    RecordBatch::try_from_iter(fields).unwrap()
}

fn qualified() -> RawBlock {
    let mut raw = RawBlock::new_qualified(&sample("blocks", &[]), 0).unwrap();
    for name in ["transactions", "calls", "system_calls"] {
        raw.push(name, &sample(name, &[]), 0).unwrap();
    }
    raw
}

#[test]
fn qualified_reconstructs_independent_receipt_frame_and_system_evidence() {
    let mut raw = qualified();
    for table in [
        "call_logs",
        "logs",
        "system_call_logs",
        "system_keccak_preimages",
    ] {
        raw.push(table, &sample(table, &[]), 0).unwrap();
    }
    let (block, _) = raw.finish().unwrap();
    let tx = &block.transaction_traces[0];
    let receipt = tx.receipt.as_ref().unwrap();
    assert_eq!(receipt.cumulative_gas_used, 21000);
    assert_eq!(receipt.logs, tx.calls[0].logs);
    let log = &receipt.logs[0];
    assert_eq!((log.index, log.block_index, log.ordinal), (2, 83, 7));
    assert_eq!(&log.topics[0][..], &[0xbe, 0xef]);
    assert!(log.data.is_empty());
    // A present but empty delegation still vetoes governance decoding.
    assert_eq!(tx.calls[0].address_delegates_to, Some(Default::default()));
    let system = &block.system_calls[0];
    assert_eq!(&system.caller[..], &[0xcd]);
    assert_eq!(&system.address[..], &[0xab]);
    assert_eq!(system.logs, receipt.logs);
    assert_eq!(system.keccak_preimages.len(), 1);
    assert!(tx.calls[0].keccak_preimages.is_empty());
}

#[test]
fn qualified_requires_the_full_transaction_and_gas_sequence() {
    let complete = || {
        let mut raw = qualified();
        raw.push("logs", &sample("logs", &[]), 0).unwrap();
        raw
    };
    let mut raw = complete();
    raw.block.transaction_traces[0].index = 1;
    assert!(raw.finish().unwrap_err().contains("position"));
    let mut raw = complete();
    raw.block.transaction_traces[0]
        .receipt
        .as_mut()
        .unwrap()
        .cumulative_gas_used -= 1;
    assert!(raw.finish().unwrap_err().contains("cumulative gas"));
    let mut raw = complete();
    raw.block.header.as_mut().unwrap().gas_used += 1;
    assert!(raw.finish().unwrap_err().contains("gas total"));
}

#[test]
fn qualified_rejects_a_missing_receipt_or_dropped_duplicate_and_orphan_rows() {
    let bad_header = sample(
        "blocks",
        &[("header_hash", col(StringArray::from(vec!["0xab"])))],
    );
    assert!(RawBlock::new_qualified(&bad_header, 0).is_err());
    let mut raw = RawBlock::new_qualified(&sample("blocks", &[]), 0).unwrap();
    let tx = sample(
        "transactions",
        &[("receipt_present", col(BooleanArray::from(vec![false])))],
    );
    assert!(raw.push("transactions", &tx, 0).is_err());
    let mut raw = qualified();
    raw.push("call_logs", &sample("call_logs", &[]), 0).unwrap();
    assert!(raw.finish().unwrap_err().contains("receipt log count"));
    let mut raw = qualified();
    let logs = sample("logs", &[]);
    raw.push("logs", &logs, 0).unwrap();
    assert!(raw.push("logs", &logs, 0).is_err());
    let key = "system_keccak_preimages";
    let wrong = sample(key, &[("begin_ordinal", col(Int64Array::from(vec![7])))]);
    assert!(raw.push(key, &wrong, 0).is_err());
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
    let mut append = |row| {
        effect(
            "storage_changes",
            &Row(&batch, row),
            &mut call,
            Projection::Native,
        )
    };
    append(0).unwrap();
    assert!(append(0).is_err());
    append(1).unwrap();
    assert!(append(2).is_err());
    assert_eq!(call.storage_changes.len(), 2);
}

#[test]
fn missing_null_or_negative_set_code_ordinals_fail_closed() {
    let missing =
        RecordBatch::try_from_iter([("ordinal", col(Int64Array::from(vec![0])))]).unwrap();
    assert!(Row(&missing, 0).set_code_gas_changes().is_err());
    let mut builder = ListBuilder::new(Int64Builder::new());
    builder.append(false);
    builder.values().append_null();
    builder.append(true);
    builder.values().append_value(-1);
    builder.append(true);
    builder.values().append_slice(&[8, 0, 8, 5]);
    builder.append(true);
    let batch =
        RecordBatch::try_from_iter([("set_code_gas_ordinals", col(builder.finish()))]).unwrap();
    for row in 0..3 {
        assert!(Row(&batch, row).set_code_gas_changes().is_err());
    }
    let restored = Row(&batch, 3).set_code_gas_changes().unwrap();
    assert_eq!(
        restored.iter().map(|c| c.ordinal).collect::<Vec<_>>(),
        [8, 0, 8, 5]
    );
}

#[test]
fn gas_evidence_requires_an_unrecorded_root_on_failed_set_code() {
    let call = |begin| {
        sample(
            "calls",
            &[
                ("begin_ordinal", col(Int64Array::from(vec![begin]))),
                ("set_code_gas_ordinals", ordinals(&[8])),
            ],
        )
    };
    let succeeded = eth::TransactionTraceStatus::Succeeded as i32;
    let reverted = eth::TransactionTraceStatus::Reverted as i32;
    let set_code = eth::transaction_trace::Type::TrxTypeSetCode as i32;
    let mut raw = RawBlock::new_qualified(&sample("blocks", &[]), 0).unwrap();
    raw.push("transactions", &sample("transactions", &[]), 0)
        .unwrap();
    raw.block.transaction_traces[0].status = reverted;
    assert!(raw.push("calls", &call(0), 0).is_err());
    raw.block.transaction_traces[0].r#type = set_code;
    assert!(raw.push("calls", &call(1), 0).is_err());
    raw.block.transaction_traces[0].status = succeeded;
    assert!(raw.push("calls", &call(0), 0).is_err());
    raw.block.transaction_traces[0].status = reverted;
    raw.push("calls", &call(0), 0).unwrap();
    assert_eq!(
        raw.block.transaction_traces[0].calls[0].gas_changes[0].ordinal,
        8
    );
}
