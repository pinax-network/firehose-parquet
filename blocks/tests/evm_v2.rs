//! Raw v2 at the mapper and Delta flush boundary. No endpoint required.
use arrow::{
    array::{Array, ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, ListArray},
    record_batch::RecordBatch,
    row::{RowConverter, SortField},
};
use blocks::{
    chain::ChainKind,
    evm::{mapper::EvmBlockMapper, schema::OptInTables},
};
use firehose_parquet::{
    config::BlockMetadata,
    encode::EncodeBytes,
    traits::{BlockIdentity, BlockMapper, StreamEvent},
};
use firehose_protos::eth;
use fireparq_maintenance::row_order::{row_order_for_schema, KeyPart, EVM_TABLES};
use prost::Message;
use std::{collections::HashMap, sync::Arc};

fn mapper(enc: EncodeBytes, fork: bool) -> EvmBlockMapper {
    EvmBlockMapper::new(true, fork, enc, true).with_opt_in_tables(OptInTables::V2)
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

fn longs(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
    column::<Int64Array>(batch, name).iter().collect()
}

fn verdicts(batch: &RecordBatch) -> Vec<Option<bool>> {
    column::<BooleanArray>(batch, "persisted").iter().collect()
}

/// The same key the maintenance repair uses must recover the exact source order.
fn assert_strict_order(name: &str, batch: &RecordBatch) {
    let key = row_order_for_schema(name, |col| batch.column_by_name(col).is_some()).unwrap();
    let mut columns = vec![batch.column_by_name("block_num").unwrap().clone()];
    for part in key {
        let col = match part {
            KeyPart::Column(name) => batch.column_by_name(name).unwrap().clone(),
            KeyPart::IsSet(name) => {
                let values = batch.column_by_name(name).unwrap();
                Arc::new(BooleanArray::from_iter(
                    (0..batch.num_rows()).map(|i| Some(values.is_valid(i))),
                )) as ArrayRef
            }
        };
        columns.push(col);
    }
    let order = RowConverter::new(
        columns
            .iter()
            .map(|a| SortField::new(a.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let rows = order.convert_columns(&columns).unwrap();
    for i in 1..batch.num_rows() {
        assert!(rows.row(i - 1) < rows.row(i), "{name} row {i}");
    }
}

fn project(bytes: &[u8], enc: EncodeBytes, fork: bool) -> HashMap<String, RecordBatch> {
    let mut m = mapper(enc, fork);
    let payload = eth::Block::decode(bytes).unwrap();
    let id = BlockIdentity {
        block_num: payload.number,
        block_id: hex::encode(&payload.hash),
        timestamp: 1_700_000_000,
        ..Default::default()
    };
    let event = StreamEvent::new(fork.then_some("NEW"), 77);
    assert_eq!(
        m.map_block(bytes, &id, event).unwrap(),
        payload.transaction_traces.len() as u64
    );
    let total = m.total_rows();
    let max = m.max_table_rows();
    assert_eq!(m.table_names(), EVM_TABLES);
    for (name, size) in m.table_estimates() {
        assert!(EVM_TABLES.contains(&name));
        if !payload.system_calls.is_empty() && !payload.uncles.is_empty() {
            assert!(size > 0, "{name}");
        }
    }
    let batches = m.flush().unwrap();
    assert_eq!(batches.len(), 25);
    assert_eq!(batches.values().map(|b| b.num_rows()).sum::<usize>(), total);
    assert_eq!(batches.values().map(|b| b.num_rows()).max().unwrap(), max);
    assert_eq!(m.total_rows(), 0);
    assert!(m.flush().unwrap().values().all(|b| b.num_rows() == 0));
    m.map_block_bytes(bytes.to_vec().into(), &id, event)
        .unwrap();
    assert_eq!(m.flush().unwrap(), batches);

    let mapped = ChainKind::Evm
        .profile()
        .delta_types()
        .data_batches(
            batches,
            &BlockMetadata {
                min_block_number: id.block_num,
                max_block_number: id.block_num,
                min_timestamp: Some(id.timestamp),
                max_timestamp: Some(id.timestamp),
            },
        )
        .unwrap();
    for name in EVM_TABLES {
        let batch = &mapped[name];
        assert_eq!(batch.column_by_name("fork_step").is_some(), fork);
        if fork {
            assert!(longs(batch, "stream_ordinal")
                .iter()
                .all(|n| *n == Some(77)));
        }
        assert_strict_order(name, batch);
    }
    mapped
}

#[allow(deprecated)]
fn fixture() -> eth::Block {
    let log = eth::Log {
        index: 9,
        ordinal: 42,
        topics: vec![vec![1].into(), vec![2].into(), vec![1].into()],
        ..Default::default()
    };
    let frame = eth::Call {
        index: 2,
        call_type: 880,
        input_truncated: true,
        return_data_truncated: true,
        logs: vec![log.clone()],
        storage_changes: vec![Default::default(), Default::default()],
        balance_changes: vec![eth::BalanceChange {
            reason: 902,
            new_value: Some(Default::default()),
            ..Default::default()
        }],
        code_changes: vec![Default::default()],
        gas_changes: vec![Default::default()],
        account_creations: vec![Default::default()],
        nonce_changes: vec![Default::default()],
        keccak_preimages: HashMap::from([(
            "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470".into(),
            String::new(),
        )]),
        ..Default::default()
    };
    let mut reverted = frame.clone();
    reverted.state_reverted = true;
    reverted.logs[0].ordinal = 0;
    let tx = eth::TransactionTrace {
        r#type: 121,
        status: eth::TransactionTraceStatus::Failed as i32,
        index: 19,
        access_list: vec![Default::default()],
        set_code_authorizations: vec![Default::default()],
        receipt: Some(eth::TransactionReceipt {
            logs: vec![log],
            ..Default::default()
        }),
        calls: vec![frame.clone(), reverted.clone()],
        ..Default::default()
    };
    eth::Block {
        number: 10,
        hash: vec![1; 32].into(),
        ver: 5,
        size: 135,
        header: Some(eth::BlockHeader {
            parent_beacon_root: Some(Default::default()),
            ..Default::default()
        }),
        uncles: vec![
            eth::BlockHeader {
                nonce: u64::MAX,
                number: 8,
                ..Default::default()
            },
            Default::default(),
        ],
        withdrawals: vec![Default::default(), Default::default()],
        transaction_traces: vec![
            tx,
            eth::TransactionTrace {
                index: 1,
                r#type: 125,
                ..Default::default()
            },
        ],
        balance_changes: vec![Default::default()],
        code_changes: vec![Default::default()],
        system_calls: vec![frame, reverted],
        ..Default::default()
    }
}

#[test]
fn every_table_survives_delta_conversion_and_repeated_source_indexes() {
    let mut bytes = fixture().encode_to_vec();
    // Unknown producer field 25000, varint 1. Prost drops it on decode.
    bytes.extend([0xc0, 0x9a, 0x0c, 1]);
    for (enc, fork) in [(EncodeBytes::Hex, true), (EncodeBytes::Binary, false)] {
        let b = project(&bytes, enc, fork);
        for name in EVM_TABLES {
            assert!(b[name].num_rows() > 0, "{name}");
        }
        assert_eq!(
            longs(&b["blocks"], "payload_length"),
            [Some(bytes.len() as i64)]
        );
        assert!(!b["blocks"]
            .column_by_name("parent_beacon_root")
            .unwrap()
            .is_null(0));
        assert_eq!(longs(&b["blocks"], "num_uncles"), [Some(2)]);
        assert_eq!(
            column::<Decimal128Array>(&b["uncles"], "nonce").value(0),
            u64::MAX as i128
        );
        assert_eq!(longs(&b["transactions"], "num_calls"), [Some(2), Some(0)]);
        assert_eq!(longs(&b["transactions"], "num_logs"), [Some(1), None]);
        assert_eq!(longs(&b["logs"], "call_position"), [Some(0)]);
        assert_eq!(longs(&b["logs"], "receipt_log_position"), [Some(0)]);
        assert_eq!(longs(&b["call_logs"], "call_position"), [Some(0), Some(1)]);
        assert_eq!(
            column::<ListArray>(&b["call_logs"], "topics").value_length(1),
            3
        );
        assert_eq!(
            longs(&b["system_call_logs"], "system_call_index"),
            [Some(0), Some(1)]
        );
        assert_eq!(
            longs(&b["system_balance_changes"], "system_call_index"),
            [None, Some(0), Some(1)]
        );
        assert_eq!(
            longs(&b["storage_changes"], "change_position"),
            [Some(0), Some(1), Some(0), Some(1)]
        );
        assert_eq!(
            verdicts(&b["storage_changes"]),
            [Some(true), Some(true), Some(false), Some(false)]
        );
        assert_eq!(
            verdicts(&b["system_code_changes"]),
            [Some(true), Some(true), Some(false)]
        );
        assert_eq!(verdicts(&b["gas_changes"]), [None, None]);
        assert_eq!(
            column::<Int32Array>(&b["calls"], "call_type_code").value(0),
            880
        );
        assert_eq!(
            column::<Int32Array>(&b["balance_changes"], "reason_code").value(0),
            902
        );
        assert_eq!(
            longs(&b["keccak_preimages"], "call_position"),
            [Some(0), Some(1)]
        );
    }
}

#[test]
fn rejects_base_and_bad_preimages_without_partial_rows() {
    let mut mapper = mapper(EncodeBytes::Binary, false);
    let id = BlockIdentity::default();
    let mut block = fixture();
    let event = StreamEvent::default();
    let valid = block.encode_to_vec();
    mapper.map_block(&valid, &id, event).unwrap();
    let rows = mapper.total_rows();
    block.detail_level = eth::block::DetailLevel::DetaillevelBase as i32;
    assert!(mapper
        .map_block(&block.encode_to_vec(), &id, event)
        .is_err());
    block.detail_level = 0;
    block.system_calls[1]
        .keccak_preimages
        .insert("00".repeat(32), "abcd".into());
    let err = mapper
        .map_block(&block.encode_to_vec(), &id, event)
        .unwrap_err();
    assert!(format!("{err:#}").contains("digest does not match"));
    assert_eq!(mapper.total_rows(), rows);
    assert_eq!(mapper.flush().unwrap()["blocks"].num_rows(), 1);
}

#[test]
fn mainnet_preserves_every_call_log_change_and_preimage() {
    let raw = include_bytes!("fixtures/evm-mainnet/block.pb");
    let block = eth::Block::decode(raw.as_slice()).unwrap();
    let b = project(raw, EncodeBytes::Hex, false);
    let calls = || block.transaction_traces.iter().flat_map(|tx| &tx.calls);
    for (table, count) in [
        ("calls", calls().count()),
        ("call_logs", calls().map(|c| c.logs.len()).sum()),
        (
            "balance_changes",
            calls().map(|c| c.balance_changes.len()).sum(),
        ),
        (
            "nonce_changes",
            calls().map(|c| c.nonce_changes.len()).sum(),
        ),
        (
            "storage_changes",
            calls().map(|c| c.storage_changes.len()).sum(),
        ),
        ("code_changes", calls().map(|c| c.code_changes.len()).sum()),
        (
            "keccak_preimages",
            calls().map(|c| c.keccak_preimages.len()).sum(),
        ),
        (
            "logs",
            block
                .transaction_traces
                .iter()
                .filter_map(|t| t.receipt.as_ref())
                .map(|r| r.logs.len())
                .sum(),
        ),
    ] {
        assert_eq!(b[table].num_rows(), count, "{table}");
    }
}
