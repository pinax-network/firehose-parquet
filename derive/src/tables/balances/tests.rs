use firehose_protos::sf::ethereum::r#type::v2 as eth;
use prost::Message;

use super::*;
use crate::tables::{text_column, typed_column};

const MAINNET_NUMBER: i64 = 26_049_575;
const MAINNET_ID: &str = "0x75711ef3918c8a730afb8bdeea4e29643637709de2fdaa7d38b5ed5b20d78749";
const MAINNET_MICROS: i64 = 1_790_280_203_000_000;

fn mainnet() -> Vec<u8> {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../blocks/tests/fixtures/evm-mainnet/block.pb");
    std::fs::read(file).expect("retained mainnet Extended fixture")
}

pub(super) fn mainnet_batch(spec: &TableSpec) -> RecordBatch {
    let batch = project(
        &mainnet(),
        "mainnet",
        MAINNET_NUMBER,
        MAINNET_ID,
        MAINNET_MICROS,
        &[*spec],
    )
    .unwrap()
    .pop()
    .unwrap()
    .unwrap();
    assert!(batch.num_rows() > 0, "{} has no fixture rows", spec.name);
    batch
}

fn text<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> &'a str {
    text_column(batch, name).unwrap().value(row)
}

#[test]
fn mainnet_preserves_both_upstream_projections_in_caller_order() {
    let bytes = mainnet();
    let batches = project(
        &bytes,
        "mainnet",
        MAINNET_NUMBER,
        MAINNET_ID,
        MAINNET_MICROS,
        &[NATIVE, ERC20],
    )
    .unwrap();
    let [Ok(native), Ok(erc20)] = batches.as_slice() else {
        panic!("expected two successful projections");
    };
    for (spec, batch) in [(NATIVE, native), (ERC20, erc20)] {
        assert_eq!(batch.schema(), spec.file_schema());
        assert!(batch.num_rows() > 0);
        assert!(batch
            .columns()
            .iter()
            .all(|column| column.null_count() == 0));
        let numbers = typed_column::<Int64Array>(batch, "block_num", ColumnType::Long).unwrap();
        let times =
            typed_column::<TimestampMicrosecondArray>(batch, "timestamp", ColumnType::Timestamp)
                .unwrap();
        for i in 0..batch.num_rows() {
            assert_eq!(numbers.value(i), MAINNET_NUMBER);
            assert_eq!(text(batch, "block_id", i), MAINNET_ID);
            assert_eq!(times.value(i), MAINNET_MICROS);
        }
    }

    let block = native_balances::decode_block(&bytes).unwrap();
    let expected = native_balances::project(&block).unwrap();
    assert_eq!(native.num_rows(), expected.balances.len());
    for (i, row) in expected.balances.iter().enumerate() {
        assert_eq!(
            text(native, "address", i),
            format!("0x{}", ::hex::encode(&row.address))
        );
        assert_eq!(text(native, "amount", i), row.amount);
    }
    let expected = erc20_balances::run_sized(&block, bytes.len()).unwrap();
    assert_eq!(erc20.num_rows(), expected.balances.len());
    for (i, row) in expected.balances.iter().enumerate() {
        assert_eq!(
            text(erc20, "contract_address", i),
            format!("0x{}", ::hex::encode(row.contract.as_ref().unwrap()))
        );
        assert_eq!(
            text(erc20, "address", i),
            format!("0x{}", ::hex::encode(&row.address))
        );
        assert_eq!(text(erc20, "amount", i), row.amount);
    }
}

const EXPECTED_ID: &str = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd";
const MICROS: i64 = 1_700_000_000_123_000;

/// A small Extended message written with the lake's independent protobuf implementation.
fn block() -> eth::Block {
    eth::Block {
        ver: 5,
        number: 42,
        hash: ::hex::decode(&EXPECTED_ID[2..]).unwrap().into(),
        header: Some(eth::BlockHeader {
            number: 42,
            parent_hash: vec![1; 32].into(),
            state_root: vec![2; 32].into(),
            timestamp: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 123_999_999,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn change(address: u8, ordinal: u64, old: u8, new: u8) -> eth::BalanceChange {
    let value = |n| {
        (n != 0).then(|| eth::BigInt {
            bytes: vec![n].into(),
        })
    };
    eth::BalanceChange {
        address: vec![address; 20].into(),
        ordinal,
        reason: eth::balance_change::Reason::Transfer as i32,
        old_value: value(old),
        new_value: value(new),
    }
}

fn both(block: &eth::Block) -> Vec<Result<RecordBatch, String>> {
    project(
        &block.encode_to_vec(),
        "mainnet",
        42,
        EXPECTED_ID,
        MICROS,
        &[ERC20, NATIVE],
    )
    .unwrap()
}

#[test]
fn keep_observed_zero_and_full_uint256_in_key_order_but_skip_a_noop() {
    let mut block = block();
    let mut max = change(0xff, 1, 0, 1);
    max.new_value.as_mut().unwrap().bytes = vec![0xff; 32].into();
    block.balance_changes = vec![
        max,
        change(0, 2, 0, 7),
        change(0, 3, 7, 0),
        change(1, 4, 7, 7),
    ];
    let batches = both(&block);
    let native = batches[1].as_ref().unwrap();
    assert_eq!(native.num_rows(), 2);
    assert_eq!(
        text(native, "address", 0),
        "0x0000000000000000000000000000000000000000"
    );
    assert_eq!(text(native, "amount", 0), "0");
    assert_eq!(
        text(native, "address", 1),
        "0xffffffffffffffffffffffffffffffffffffffff"
    );
    assert_eq!(
        text(native, "amount", 1),
        "115792089237316195423570985008687907853269984665640564039457584007913129639935"
    );
}

#[test]
fn no_observations_still_yield_each_requested_schema() {
    let batches = both(&block());
    assert_eq!(batches.len(), 2);
    for (batch, spec) in batches.iter().zip([ERC20, NATIVE]) {
        let batch = batch.as_ref().unwrap();
        assert_eq!(batch.schema(), spec.file_schema());
        assert_eq!(batch.num_rows(), 0);
    }
}

#[test]
fn a_projection_refusal_does_not_fail_the_other_table() {
    let mut unsupported = block();
    unsupported.ver = 6;
    unsupported.balance_changes = vec![change(1, 1, 0, 1)];
    let batches = both(&unsupported);
    assert_eq!(
        batches[0].as_ref().unwrap_err(),
        "erc20_balances projection refused block 42"
    );
    assert_eq!(batches[1].as_ref().unwrap().num_rows(), 1);

    let mut discontinuous = block();
    discontinuous.balance_changes = vec![change(1, 1, 0, 5), change(1, 2, 7, 0)];
    let batches = both(&discontinuous);
    assert_eq!(batches[0].as_ref().unwrap().num_rows(), 0);
    assert_eq!(
        batches[1].as_ref().unwrap_err(),
        "native_balances projection refused block 42"
    );
}

#[test]
fn genesis_requires_the_exact_hash_and_clock_even_when_the_header_has_no_time() {
    const ID: &str = "0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3";
    const CLOCK: i64 = 1_438_269_988_000_000;
    let mut b = block();
    b.number = 0;
    b.header.as_mut().unwrap().number = 0;
    b.hash = ::hex::decode(&ID[2..]).unwrap().into();
    let run = |b: &eth::Block, id, micros| {
        project(
            &b.encode_to_vec(),
            "mainnet",
            0,
            id,
            micros,
            &[NATIVE, ERC20],
        )
    };
    for timestamp in [None, Some(prost_types::Timestamp::default())] {
        b.header.as_mut().unwrap().timestamp = timestamp;
        assert!(run(&b, ID, CLOCK).unwrap().iter().all(Result::is_ok));
        assert!(run(&b, ID, CLOCK - 1_000_000)
            .unwrap_err()
            .contains("timestamp"));
        assert!(run(&b, EXPECTED_ID, CLOCK)
            .unwrap_err()
            .contains("identity"));
    }
    b.header.as_mut().unwrap().timestamp = Some(prost_types::Timestamp {
        seconds: 42,
        nanos: 0,
    });
    assert!(run(&b, ID, CLOCK).unwrap_err().contains("timestamp"));
    assert!(run(&b, ID, 42_000_000).unwrap().iter().all(Result::is_ok));
    b.hash = ::hex::decode(&EXPECTED_ID[2..]).unwrap().into();
    b.header.as_mut().unwrap().timestamp = None;
    assert!(run(&b, EXPECTED_ID, CLOCK)
        .unwrap_err()
        .contains("timestamp"));
}

#[test]
fn malformed_or_mismatched_input_fails_before_either_projection() {
    let invalid = |bytes: &[u8], number, id: &str, micros| {
        project(bytes, "mainnet", number, id, micros, &[NATIVE, ERC20]).unwrap_err()
    };
    let bytes = block().encode_to_vec();
    assert!(invalid(&[0xff], 42, EXPECTED_ID, MICROS).contains("decode"));
    assert!(invalid(&bytes, 41, EXPECTED_ID, MICROS).contains("identity"));
    assert!(invalid(&bytes, 42, &EXPECTED_ID[2..], MICROS).contains("identity"));
    assert_eq!(
        invalid(&bytes, 42, "private data", MICROS),
        "Extended block identity mismatch at block 42"
    );
    assert!(invalid(&bytes, 42, EXPECTED_ID, MICROS + 1).contains("timestamp"));

    let check = |b: eth::Block| invalid(&b.encode_to_vec(), 42, EXPECTED_ID, MICROS);
    let mut base = block();
    base.detail_level = eth::block::DetailLevel::DetaillevelBase as i32;
    assert!(check(base).contains("not Extended"));
    let mut different = block();
    different.header.as_mut().unwrap().number = 43;
    assert!(check(different).contains("identity"));
    let mut no_time = block();
    no_time.header.as_mut().unwrap().timestamp = None;
    assert!(check(no_time).contains("timestamp"));
    let mut bad_time = block();
    bad_time
        .header
        .as_mut()
        .unwrap()
        .timestamp
        .as_mut()
        .unwrap()
        .nanos = -1;
    assert!(check(bad_time).contains("timestamp"));
}

#[test]
fn bsc_uses_the_pinned_time_for_both_historical_and_millisecond_streams() {
    // Older BSC metadata and lake rows carry whole seconds despite the 400
    // in the mix hash. Newer ones include its exact millisecond remainder.
    for (seconds, encoded, millis) in [
        (1_780_272_000_i64, 400_u16, 0_i64),
        (1_797_033_600, 250, 250),
        (1_797_033_600, 700, 700),
        (1_797_033_601, 150, 150),
    ] {
        let mut b = block();
        let header = b.header.as_mut().unwrap();
        header.timestamp = Some(prost_types::Timestamp { seconds, nanos: 0 });
        let mut digest = [0; 32];
        digest[30..].copy_from_slice(&encoded.to_be_bytes());
        header.mix_hash = digest.to_vec().into();
        b.balance_changes = vec![change(1, 1, 0, 7)];
        let micros = seconds * 1_000_000 + millis * 1_000;
        let rows = project(
            &b.encode_to_vec(),
            "bsc",
            42,
            EXPECTED_ID,
            micros,
            &[ERC20, NATIVE],
        )
        .unwrap();
        assert!(rows[0].is_ok());
        let native = rows[1].as_ref().unwrap();
        let times =
            typed_column::<TimestampMicrosecondArray>(native, "timestamp", ColumnType::Timestamp)
                .unwrap();
        assert_eq!(times.value(0), micros);
    }
}

#[test]
fn mix_hash_cannot_hide_a_timestamp_mismatch() {
    let seconds = 1_797_033_600;
    let micros = seconds * 1_000_000 + 700_000;
    let mut digest = [0; 32];
    digest[30..].copy_from_slice(&700u16.to_be_bytes());
    for chain in ["mainnet", "base", "unichain", ""] {
        assert!(!matches_time(chain, seconds, 0, &digest, micros));
    }
    assert!(!matches_time("bsc", seconds, 0, &digest, micros + 1_000));
    assert!(!matches_time("bsc", seconds, 0, &digest, micros + 1));
    assert!(!matches_time("bsc", seconds, 1, &digest, micros));
    assert!(!matches_time("bsc", seconds, -1, &digest, micros));
    assert!(!matches_time("bsc", seconds, 0, &digest[1..], micros));
    digest[0] = 1;
    assert!(!matches_time("bsc", seconds, 0, &digest, micros));
    digest[0] = 0;
    digest[30..].copy_from_slice(&1_000u16.to_be_bytes());
    assert!(!matches_time(
        "bsc",
        seconds,
        0,
        &digest,
        (seconds + 1) * 1_000_000
    ));
}

const BASE_SECOND: i64 = 1_797_033_599;

fn base_block(millis: u16) -> eth::Block {
    let mut b = block();
    b.header.as_mut().unwrap().timestamp = Some(prost_types::Timestamp {
        seconds: BASE_SECOND,
        nanos: 0,
    });
    let mut input = vec![0x86, 0xbd, 0xf3, 0x94];
    input.extend_from_slice(&[0; 30]);
    input.extend_from_slice(&millis.to_be_bytes());
    let update = eth::TransactionTrace {
        index: 1,
        r#type: eth::transaction_trace::Type::TrxTypeOptimismDeposit as i32,
        status: eth::TransactionTraceStatus::Succeeded as i32,
        from: ::hex::decode("deaddeaddeaddeaddeaddeaddeaddeaddead0001")
            .unwrap()
            .into(),
        to: ::hex::decode("4200000000000000000000000000000000000030")
            .unwrap()
            .into(),
        input: input.into(),
        ..Default::default()
    };
    b.transaction_traces = vec![Default::default(), update];
    b
}

#[test]
fn base_accepts_only_the_exact_deposit_slot_for_a_fractional_time() {
    let check = |b: &eth::Block, chain, micros| {
        project(&b.encode_to_vec(), chain, 42, EXPECTED_ID, micros, &[]).is_ok()
    };
    let start = BASE_SECOND * 1_000_000;
    for millis in [0, 200, 400, 600, 800] {
        let b = base_block(millis);
        assert!(check(&b, "base", start + i64::from(millis) * 1_000));
    }
    for millis in [1, 250, 999, 1_000] {
        assert!(!check(
            &base_block(millis),
            "base",
            start + i64::from(millis) * 1_000
        ));
    }
    let mut b = base_block(800);
    for chain in ["bsc", "mainnet", "unichain", ""] {
        assert!(!check(&b, chain, start + 800_000));
    }
    for offset in [600_000, 800_001, 801_000, 1_800_000] {
        assert!(!check(&b, "base", start + offset));
    }
    b.header.as_mut().unwrap().timestamp.as_mut().unwrap().nanos = 1;
    assert!(!check(&b, "base", start + 800_000));
    b.transaction_traces.clear();
    b.header.as_mut().unwrap().timestamp.as_mut().unwrap().nanos = 0;
    assert!(check(&b, "base", start)); // Pre-Denim.
    assert!(!check(&b, "base", start + 800_000));
}

#[test]
fn base_rejects_spoofed_or_malformed_time_deposits() {
    let reject = |b: eth::Block| {
        let err = project(
            &b.encode_to_vec(),
            "base",
            42,
            EXPECTED_ID,
            BASE_SECOND * 1_000_000 + 800_000,
            &[],
        )
        .unwrap_err();
        assert!(err.contains("timestamp"));
    };
    let mut misplaced = base_block(800);
    misplaced.transaction_traces.swap(0, 1);
    reject(misplaced);
    let mutate = |edit: fn(&mut eth::TransactionTrace)| {
        let mut b = base_block(800);
        edit(&mut b.transaction_traces[1]);
        reject(b);
    };
    mutate(|tx| tx.index = 2);
    mutate(|tx| tx.status = eth::TransactionTraceStatus::Failed as i32);
    mutate(|tx| tx.r#type = 0);
    mutate(|tx| tx.from = vec![0; 20].into());
    mutate(|tx| tx.to = vec![0; 20].into());
    for index in [0, 4, 33] {
        let mut b = base_block(800);
        let tx = &mut b.transaction_traces[1];
        let mut input = tx.input.to_vec();
        input[index] ^= 1;
        tx.input = input.into();
        reject(b);
    }
    mutate(|tx| tx.input.truncate(35));
    mutate(|tx| tx.input = [tx.input.as_ref(), &[0]].concat().into());
}
