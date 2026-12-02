//! The rules of `erc20_transfers` on rows: every case #720's decoder was
//! tested on (`blocks/src/evm/transfers.rs` and `blocks/tests/evm_transfers.rs`
//! of that branch), re-expressed on rows of `logs`, and the cases only rows
//! have (a NULL topic, NULL data, a transaction joined from another table,
//! text that is not hex).

use deltalake_core::arrow::array::RecordBatch;
use deltalake_core::arrow::datatypes::{DataType as ArrowType, TimeUnit};

use super::super::hex::HexError;
use super::super::testing::{
    address, block_id, bytes, canonical, cell, cells, derive, derive_batches, logs, mixed_logs,
    mixed_transactions, pushed_down, reordered, retyped, split, topic, tx_hash, with_null, without,
    word, Log, Txs, BLOCK_TIME, U256_MAX,
};
use super::super::{Counters, DecodeError, Decoder, RowRef};
use super::*;

/// The rows and counts derived from `rows` with transaction 0 of block 100.
fn transfers(rows: &[Log]) -> (RecordBatch, Counters) {
    derive(&SPEC, &logs(rows), &Txs::one()).expect("rows the rules can read")
}

/// The one reason `log` is rejected for, as a candidate of a succeeded
/// transaction.
fn rejection(log: Log) -> &'static str {
    let (rows, counters) = transfers(std::slice::from_ref(&log));
    assert_eq!(rows.num_rows(), 0, "{log:?}");
    assert_eq!((counters.candidates, counters.rows), (1, 0), "{log:?}");
    let reasons: Vec<&str> = counters
        .rejected
        .iter()
        .filter(|(_, count)| *count > 0)
        .map(|(reason, _)| *reason)
        .collect();
    assert_eq!(reasons.len(), 1, "{log:?}: {counters:?}");
    assert_eq!(counters.rejected_total(), 1, "{log:?}");
    reasons[0]
}

/// A well-formed transfer of 1 from `0x11..11` to `0x22..22`.
fn valid() -> Log {
    Log::transfer(0, 0x11, 0x22, word(1))
}

/// The error of deriving `batch` with transaction 0 of block 100.
fn error(batch: &RecordBatch) -> DecodeError {
    derive(&SPEC, batch, &Txs::one()).expect_err("an error")
}

fn row_ref(block_num: i64, block_index: i64) -> RowRef {
    RowRef {
        table: "logs",
        block_num: Some(block_num),
        key: vec![("block_index", Some(block_index))],
    }
}

#[test]
fn the_transfer_topic_is_the_keccak_of_the_event_signature() {
    // keccak256("Transfer(address,address,uint256)"), the bytes #720's tests
    // pinned.
    const BYTES: [u8; 32] = [
        0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d,
        0xaa, 0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16, 0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23,
        0xb3, 0xef,
    ];
    let hex: String = BYTES.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(TRANSFER_TOPIC, format!("0x{hex}"));
    assert_eq!(
        SPEC.pushdown,
        [Predicate::Equals {
            column: "topic0",
            value: TRANSFER_TOPIC
        }]
    );
    assert!(SPEC.rules[0].contains(TRANSFER_TOPIC));
}

/// #720: `shared_decoder_preserves_full_uint256_and_source_identity`, plus
/// the columns #720 did not have (`block_id`, `tx_from`, `tx_to`,
/// `timestamp`).
#[test]
fn a_transfer_keeps_the_full_uint256_and_its_source_identity() {
    let mut log = Log::transfer(3, 0x01, 0x02, bytes(0xff, 32)).address(address(0xab));
    log.block_index = 17;
    log.ordinal = 81;
    let (rows, counters) = transfers(&[log]);
    assert_eq!(rows.schema(), SPEC.file_schema());
    assert_eq!(rows.num_rows(), 1);
    let expected = [
        ("block_num", "100".to_owned()),
        ("block_id", block_id(100)),
        ("timestamp", BLOCK_TIME.to_string()),
        ("tx_hash", tx_hash(100, 0)),
        ("tx_index", "0".to_owned()),
        ("log_index", "3".to_owned()),
        ("block_index", "17".to_owned()),
        ("ordinal", "81".to_owned()),
        ("contract_address", address(0xab)),
        ("from", address(0x01)),
        ("to", address(0x02)),
        ("amount", U256_MAX.to_owned()),
        ("tx_from", address(0xa0)),
        ("tx_to", address(0xb0)),
    ];
    assert_eq!(expected.len(), SPEC.columns.len());
    for (column, value) in expected {
        assert_eq!(cell(&rows, column, 0), value, "{column}");
    }
    assert_eq!((counters.candidates, counters.rows), (1, 1));
    assert_eq!(counters.rejected_total(), 0);
}

/// A row's `block_id` is its own source row's, copied as the lake holds it:
/// never another row's, even when a rejected candidate lies between them.
#[test]
fn each_row_carries_the_block_id_of_its_own_log() {
    // A lake has one id per block; the rules copy whatever the row holds, so
    // here every log has its own. The second is an ERC-721 transfer.
    let mut input = vec![
        Log::transfer(0, 0x11, 0x22, word(1)),
        Log::transfer(1, 0x11, 0x22, word(2)).topic(3, Some(topic(0x33))),
        Log::transfer(2, 0x11, 0x22, word(3)),
        Log::transfer(3, 0x11, 0x22, word(4)),
    ];
    for (at, log) in input.iter_mut().enumerate() {
        log.block_id = bytes(0xd0 + at as u8, 32);
    }
    // Digits in uppercase, which no lake holds, stay as they are.
    input[3].block_id = format!("0x{}", "AB".repeat(32));
    let (rows, counters) = transfers(&input);
    assert_eq!((counters.rows, counters.rejected("topics")), (3, 1));
    assert_eq!(cells(&rows, "block_index"), ["50", "52", "53"]);
    assert_eq!(
        cells(&rows, "block_id"),
        [&input[0], &input[2], &input[3]].map(|log| log.block_id.clone())
    );
}

/// #720: `erc20_retains_mint_burn_and_zero_value_events`, and the transfer
/// to self of its synthetic block.
#[test]
fn mints_burns_zero_values_and_transfers_to_self_are_rows() {
    let (rows, counters) = transfers(&[
        Log::transfer(0, 0x00, 0x02, word(0)),
        Log::transfer(1, 0x01, 0x00, word(0)),
        Log::transfer(2, 0x01, 0x02, word(0)),
        Log::transfer(3, 0x01, 0x01, word(2)),
        Log::transfer(4, 0x00, 0x00, word(0)),
    ]);
    assert_eq!(
        cells(&rows, "from"),
        [0x00, 0x01, 0x01, 0x01, 0x00].map(address)
    );
    assert_eq!(
        cells(&rows, "to"),
        [0x02, 0x00, 0x02, 0x01, 0x00].map(address)
    );
    assert_eq!(cells(&rows, "amount"), ["0", "0", "0", "2", "0"]);
    assert_eq!((counters.candidates, counters.rows), (5, 5));
}

#[test]
fn the_amount_is_the_exact_decimal_of_the_data_word() {
    let two_pow_128 = format!("0x{}1{}", "0".repeat(31), "0".repeat(32));
    let (rows, _) = transfers(&[
        Log::transfer(0, 1, 2, word(0)),
        Log::transfer(1, 1, 2, word(1)),
        Log::transfer(2, 1, 2, word(u128::from(u64::MAX) + 1)),
        Log::transfer(3, 1, 2, word(u128::MAX)),
        Log::transfer(4, 1, 2, two_pow_128),
        Log::transfer(5, 1, 2, bytes(0xff, 32)),
        Log::transfer(6, 1, 2, word(1_000_000_000_000_000_000)),
    ]);
    assert_eq!(
        cells(&rows, "amount"),
        [
            "0",
            "1",
            "18446744073709551616",
            "340282366920938463463374607431768211455",
            "340282366920938463463374607431768211456",
            U256_MAX,
            "1000000000000000000",
        ]
    );
}

/// #720: `erc20_rejects_nft_events_and_malformed_abi_words`, each case under
/// the rule that rejects it.
#[test]
fn an_nft_transfer_and_malformed_abi_words_are_rejected_each_by_its_rule() {
    // An ERC-721 transfer: the token id is a fourth topic, and there is no
    // data.
    assert_eq!(
        rejection(valid().topic(3, Some(topic(0x33))).data(None)),
        "topics"
    );
    // Four topics with a data word are no ERC-20 transfer either.
    assert_eq!(rejection(valid().topic(3, Some(word(7)))), "topics");
    // Fewer than three topics.
    assert_eq!(rejection(valid().topic(2, None)), "topics");
    assert_eq!(rejection(valid().topic(1, None)), "topics");
    assert_eq!(rejection(valid().topic(1, None).topic(2, None)), "topics");

    for len in [0, 19, 21, 32] {
        assert_eq!(
            rejection(valid().address(bytes(0xcc, len))),
            "address_length",
            "an address of {len} bytes"
        );
    }

    for index in [1, 2] {
        for len in [0, 20, 31, 33] {
            assert_eq!(
                rejection(valid().topic(index, Some(bytes(0x00, len)))),
                "topic_length",
                "topic{index} of {len} bytes"
            );
        }
        // A non-zero byte anywhere in the 12 bytes before the address.
        for byte in 0..12 {
            let mut word = vec!["00".to_owned(); 32];
            word[byte] = "01".to_owned();
            assert_eq!(
                rejection(valid().topic(index, Some(format!("0x{}", word.concat())))),
                "padding",
                "topic{index} with byte {byte} set"
            );
        }
    }

    for data in [
        None,
        Some(bytes(0xff, 0)),
        Some(bytes(0xff, 1)),
        Some(bytes(0xff, 31)),
        Some(bytes(0xff, 33)),
        Some(bytes(0x00, 64)),
    ] {
        assert_eq!(
            rejection(valid().data(data.clone())),
            "data_length",
            "{data:?}"
        );
    }
}

/// The first byte of the address itself, the 13th of the topic, is no
/// padding.
#[test]
fn an_address_may_start_with_any_byte() {
    let sender = format!("0x{}ff{}", "00".repeat(12), "00".repeat(19));
    let (rows, _) = transfers(&[valid().topic(1, Some(sender))]);
    assert_eq!(cell(&rows, "from", 0), format!("0xff{}", "00".repeat(19)));
}

/// A row whose `topic0` is anything but the signature is not a candidate: it
/// is what the pushdown leaves unread, so it is not counted at all.
#[test]
fn a_log_with_another_or_no_first_topic_is_no_candidate() {
    let others = [
        // #720's wrong signature, and its topic 0 of 0, 31 and 33 bytes.
        valid().topic(0, Some(bytes(0xee, 32))),
        valid().topic(0, Some(bytes(0x00, 32))),
        valid().topic(0, Some(bytes(0x00, 0))),
        valid().topic(0, Some(bytes(0x00, 31))),
        valid().topic(0, Some(bytes(0x00, 33))),
        // A log without topics, and one whose first topic alone is missing.
        valid().topic(0, None).topic(1, None).topic(2, None),
        valid().topic(0, None),
        // The signature in another case or without its prefix is not the
        // text a lake holds.
        valid().topic(0, Some(TRANSFER_TOPIC.to_uppercase().replace("0X", "0x"))),
        valid().topic(0, Some(TRANSFER_TOPIC[2..].to_owned())),
        // The Approval event.
        valid().topic(
            0,
            Some("0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925".to_owned()),
        ),
    ];
    let (rows, counters) = transfers(&others);
    assert_eq!(rows.num_rows(), 0);
    assert_eq!(counters, Counters::new(&SPEC));
    assert_eq!(pushed_down(&SPEC, &logs(&others)).num_rows(), 0);
}

/// #720: `only_succeeded_receipt_logs_are_decoded_once`. (That a log is read
/// from the receipt only, never from a call, is a property of the raw `logs`
/// table.)
#[test]
fn only_logs_of_succeeded_transactions_are_transfers() {
    for status in ["FAILED", "REVERTED", "UNKNOWN", "", "succeeded", "SUCCESS"] {
        let transactions = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), status, 7);
        let (rows, counters) = derive(&SPEC, &logs(&[valid()]), &transactions).unwrap();
        assert_eq!(rows.num_rows(), 0, "{status:?}");
        assert_eq!(counters.candidates, 1, "{status:?}");
        assert_eq!(counters.rejected("tx_status"), 1, "{status:?}");
        assert_eq!(counters.rejected_total(), 1, "{status:?}");
    }
    let (rows, counters) = transfers(&[valid()]);
    assert_eq!((rows.num_rows(), counters.rejected("tx_status")), (1, 0));
}

/// A candidate is counted once, under the first rule that rejects it, in the
/// order the table documents.
#[test]
fn a_candidate_is_rejected_by_the_first_rule_it_fails() {
    assert_eq!(
        SPEC.rejects,
        [
            "tx_status",
            "topics",
            "address_length",
            "topic_length",
            "padding",
            "data_length"
        ]
    );
    let failed = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), "FAILED", 7);
    // Everything wrong at once, in a failed transaction.
    let hopeless = valid()
        .topic(3, Some(topic(3)))
        .address(bytes(0xcc, 19))
        .topic(1, Some(bytes(0x01, 31)))
        .data(None);
    let (_, counters) = derive(&SPEC, &logs(std::slice::from_ref(&hopeless)), &failed).unwrap();
    assert_eq!(counters.rejected("tx_status"), 1);
    assert_eq!(counters.rejected_total(), 1);
    assert_eq!(rejection(hopeless.clone()), "topics");
    let three_topics = hopeless.topic(3, None);
    assert_eq!(rejection(three_topics.clone()), "address_length");
    let addressed = three_topics.address(address(0xcc));
    assert_eq!(rejection(addressed.clone()), "topic_length");
    let unpadded = addressed.topic(1, Some(bytes(0x01, 32)));
    assert_eq!(rejection(unpadded.clone()), "padding");
    assert_eq!(rejection(unpadded.topic(1, Some(topic(1)))), "data_length");
}

#[test]
fn a_candidate_without_its_transaction_fails_and_names_the_row() {
    let orphan = Log::transfer(4, 1, 2, word(1)).of(100, 9, 54);
    let batch = logs(&[valid(), orphan]);
    let error = error(&batch);
    assert_eq!(
        error,
        DecodeError::MissingTransaction {
            row: row_ref(100, 54),
            tx_index: 9
        }
    );
    assert_eq!(
        error.to_string(),
        "the `logs` row at block 100, block_index 54: the source's `transactions` has no row \
         for that block with index 9. Every row of `logs` belongs to a transaction, so the \
         source's tables disagree for this block: compare them before deriving this date again"
    );
    // The same index in another block is another transaction.
    let elsewhere = logs(&[valid().of(101, 0, 0)]);
    assert!(matches!(
        self::error(&elsewhere),
        DecodeError::MissingTransaction { tx_index: 0, .. }
    ));
    // A candidate another rule would reject needs its transaction all the
    // same: the transaction's status is the first rule.
    let rejected_anyway = logs(&[valid().topic(3, Some(topic(3))).of(100, 9, 54)]);
    assert!(matches!(
        self::error(&rejected_anyway),
        DecodeError::MissingTransaction { .. }
    ));
    // A row that is no candidate is never looked up.
    let other_event = logs(&[valid().topic(0, Some(bytes(0xee, 32))).of(100, 9, 54)]);
    assert!(derive(&SPEC, &other_event, &Txs::one()).is_ok());
}

#[test]
fn text_that_is_not_hex_fails_the_batch_and_names_row_column_and_defect() {
    let digits = |count: usize| "ab".repeat(count);
    for (log, column, problem, value) in [
        // No `0x`: what a `hex_no_prefix` lake holds.
        (
            valid().address(digits(20)),
            "address",
            HexError::Prefix,
            digits(20),
        ),
        // Half a byte.
        (
            valid().address(format!("0x{}a", digits(19))),
            "address",
            HexError::OddDigits,
            format!("0x{}a", digits(19)),
        ),
        // Not a hex digit.
        (
            valid().topic(1, Some(format!("0x{}zz", "00".repeat(31)))),
            "topic1",
            HexError::Digit(64),
            format!("0x{}zz", "00".repeat(31)),
        ),
        (
            valid().topic(2, Some("0x0".to_owned())),
            "topic2",
            HexError::OddDigits,
            "0x0".to_owned(),
        ),
        (
            valid().data(Some(format!("0x{}", "f".repeat(63)))),
            "data",
            HexError::OddDigits,
            format!("0x{}", "f".repeat(63)),
        ),
        (
            valid().data(Some("12345".to_owned())),
            "data",
            HexError::Prefix,
            "12345".to_owned(),
        ),
    ] {
        let found = error(&logs(&[log]));
        assert_eq!(
            found,
            DecodeError::Hex {
                row: row_ref(100, 50),
                column,
                problem,
                value: value.clone()
            },
            "{column} {value}"
        );
    }
    let message = error(&logs(&[valid().data(Some("12345".to_owned()))])).to_string();
    assert_eq!(
        message,
        "the `logs` row at block 100, block_index 50: `logs.data` is not `0x` hex (it does not \
         start with `0x`): \"12345\". An EVM lake holds byte values as `0x` and lowercase hex, \
         and derive reads no other encoding"
    );
    // A long value is shown by its first characters only.
    let long = format!("0x{}g", "00".repeat(4_000));
    let DecodeError::Hex { value, .. } = error(&logs(&[valid().data(Some(long))])) else {
        panic!("a hex error");
    };
    assert_eq!(value, format!("0x{}...", "0".repeat(78)));
}

/// `log` with `column`, one of the byte values the rules read, holding text
/// that is not hex.
fn not_hex(log: Log, column: &str) -> Log {
    let text = "not hex".to_owned();
    match column {
        "address" => log.address(text),
        "topic1" => log.topic(1, Some(text)),
        "topic2" => log.topic(2, Some(text)),
        "data" => log.data(Some(text)),
        other => panic!("{other} is no byte value of the rules"),
    }
}

/// The last of the rules: a value fails the date once the rules reach it.
/// The transaction of every candidate is looked up; the other values are
/// read by the rule that needs them, and what a row only copies once every
/// rule has passed. A candidate an earlier rule rejected is counted under
/// that rule, whatever the values it was not read for hold; in a candidate
/// no rule rejects, the same values fail the date.
#[test]
fn non_hex_or_null_in_a_candidate_an_earlier_rule_rejects_is_counted() {
    let one = Txs::one();
    let failed = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), "FAILED", 7);
    const BYTES: [&str; 4] = ["address", "topic1", "topic2", "data"];
    // Read for every candidate: the key of its transaction.
    const KEY: [&str; 2] = ["block_num", "tx_index"];
    // Read once every rule has passed: what the row only copies.
    const COPIED: [&str; 6] = [
        "block_id",
        "timestamp",
        "tx_hash",
        "log_index",
        "block_index",
        "ordinal",
    ];
    // A candidate each rule rejects, and the byte values no rule read for it.
    let rejected: [(&str, Log, &Txs, &[&str]); 6] = [
        ("tx_status", valid(), &failed, &BYTES),
        ("topics", valid().topic(3, Some(topic(3))), &one, &BYTES),
        (
            "address_length",
            valid().address(bytes(0xcc, 19)),
            &one,
            &["topic1", "topic2", "data"],
        ),
        (
            "topic_length",
            valid().topic(1, Some(bytes(0x00, 31))),
            &one,
            &["data"],
        ),
        (
            "padding",
            valid().topic(2, Some(bytes(0x01, 32))),
            &one,
            &["data"],
        ),
        (
            "data_length",
            valid().data(Some(bytes(0xff, 31))),
            &one,
            &[],
        ),
    ];
    let counted = |batch: &RecordBatch, transactions: &Txs, reason: &str, case: &str| {
        let (rows, counters) =
            derive(&SPEC, batch, transactions).unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(rows.num_rows(), 0, "{case}");
        assert_eq!(
            (
                counters.candidates,
                counters.rejected(reason),
                counters.rejected_total()
            ),
            (1, 1, 1),
            "{case}: {counters:?}"
        );
    };
    for (reason, log, transactions, unread) in &rejected {
        let batch = logs(std::slice::from_ref(log));
        counted(&batch, transactions, reason, reason);
        for column in *unread {
            let spoiled = logs(&[not_hex(log.clone(), column)]);
            counted(
                &spoiled,
                transactions,
                reason,
                &format!("{reason}, {column} not hex"),
            );
        }
        // The address is read by its own rule, after the topics'.
        let address_unread = matches!(*reason, "tx_status" | "topics");
        let nulls = COPIED.iter().chain(address_unread.then_some(&"address"));
        for column in nulls {
            let nulled = with_null(&batch, column, 0);
            counted(
                &nulled,
                transactions,
                reason,
                &format!("{reason}, {column} NULL"),
            );
        }
        for column in KEY {
            let nulled = with_null(&batch, column, 0);
            let found = derive(&SPEC, &nulled, *transactions);
            assert!(
                matches!(&found, Err(DecodeError::Null { column: named, .. }) if *named == column),
                "{reason}, {column} NULL: {found:?}"
            );
        }
    }
    // The same values in a candidate no rule rejects.
    for column in BYTES {
        let found = error(&logs(&[not_hex(valid(), column)]));
        assert!(
            matches!(
                &found,
                DecodeError::Hex { column: named, problem: HexError::Prefix, .. }
                    if *named == column
            ),
            "{column}: {found:?}"
        );
    }
    for column in KEY.iter().chain(&COPIED).chain(&["address"]) {
        let found = error(&with_null(&logs(&[valid()]), column, 0));
        assert!(
            matches!(&found, DecodeError::Null { column: named, .. } if named == column),
            "{column}: {found:?}"
        );
    }
}

/// Hex of either case is hex. The addresses derive writes are lowercase.
#[test]
fn uppercase_hex_is_read_and_addresses_are_written_in_lowercase() {
    let log = valid()
        .topic(1, Some(format!("0x{}{}", "00".repeat(12), "AB".repeat(20))))
        .topic(2, Some(format!("0x{}{}", "00".repeat(12), "Cd".repeat(20))))
        .data(Some(format!("0x{}DE0B6B3A7640000", "0".repeat(49))));
    let (rows, counters) = transfers(&[log]);
    assert_eq!(counters.rows, 1);
    assert_eq!(cell(&rows, "from", 0), address(0xab));
    assert_eq!(cell(&rows, "to", 0), address(0xcd));
    assert_eq!(cell(&rows, "amount", 0), "1000000000000000000");
}

#[test]
fn a_null_in_a_not_null_column_fails_the_batch_and_names_the_row() {
    let batch = logs(&[valid(), Log::transfer(1, 1, 2, word(5))]);
    for column in [
        "block_num",
        "block_id",
        "timestamp",
        "tx_hash",
        "tx_index",
        "log_index",
        "block_index",
        "address",
        "ordinal",
    ] {
        let found = error(&with_null(&batch, column, 1));
        let DecodeError::Null { row, column: named } = &found else {
            panic!("{column}: {found:?}");
        };
        assert_eq!(*named, column);
        let block_num = (column != "block_num").then_some(100);
        let block_index = (column != "block_index").then_some(51);
        assert_eq!(
            *row,
            RowRef {
                table: "logs",
                block_num,
                key: vec![("block_index", block_index)]
            },
            "{column}"
        );
    }
    assert_eq!(
        error(&with_null(&batch, "address", 1)).to_string(),
        "the `logs` row at block 100, block_index 51: `logs.address` is NULL, in a column the \
         raw lake declares NOT NULL; the source is not a lake `fireparq build` wrote, or the \
         file is damaged"
    );
    assert!(error(&with_null(&batch, "block_num", 1))
        .to_string()
        .starts_with("the `logs` row at block NULL, block_index 51: `logs.block_num` is NULL"));
    assert_eq!(
        error(&with_null(&batch, "block_id", 1)).to_string(),
        "the `logs` row at block 100, block_index 51: `logs.block_id` is NULL, in a column the \
         raw lake declares NOT NULL; the source is not a lake `fireparq build` wrote, or the \
         file is damaged"
    );
    // Only candidate rows are read.
    let other = logs(&[valid(), valid().topic(0, Some(bytes(0xee, 32)))]);
    let (rows, _) = derive(&SPEC, &with_null(&other, "address", 1), &Txs::one()).unwrap();
    assert_eq!(rows.num_rows(), 1);
}

#[test]
fn columns_are_taken_by_name_whatever_their_order() {
    let batch = logs(&mixed_logs());
    let transactions = mixed_transactions();
    let (expected, counters) = derive(&SPEC, &batch, &transactions).unwrap();
    let (rows, reordered_counters) = derive(&SPEC, &reordered(&batch), &transactions).unwrap();
    assert_eq!(canonical(&rows), canonical(&expected));
    assert_eq!(reordered_counters, counters);
}

#[test]
fn a_missing_or_retyped_column_fails_the_batch_and_names_it() {
    let batch = logs(&[valid()]);
    for column in LOGS.columns {
        let found = error(&without(&batch, column.name));
        assert_eq!(
            found,
            DecodeError::Column {
                table: "logs",
                column: column.name,
                expected: column.ty.arrow().to_string(),
                found: None
            }
        );
    }
    assert_eq!(
        error(&without(&batch, "topic3")).to_string(),
        "the rows read from `logs` have no column `topic3` (Utf8): the read must project every \
         column the table's rules read"
    );
    for (column, ty) in [
        ("topic0", ArrowType::LargeUtf8),
        ("address", ArrowType::Utf8View),
        ("data", ArrowType::Binary),
        ("block_num", ArrowType::UInt64),
        ("tx_index", ArrowType::Int32),
        (
            "timestamp",
            ArrowType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        ),
        (
            "timestamp",
            ArrowType::Timestamp(TimeUnit::Microsecond, None),
        ),
    ] {
        let found = error(&retyped(&batch, column, &ty));
        let DecodeError::Column {
            column: named,
            found: Some(found),
            ..
        } = &found
        else {
            panic!("{column}: {found:?}");
        };
        assert_eq!((*named, found.as_str()), (column, ty.to_string().as_str()));
    }
    assert_eq!(
        error(&retyped(&batch, "data", &ArrowType::Binary)).to_string(),
        "`logs.data` is read as Binary, not Utf8: derive reads the types `fireparq build` \
         writes for an EVM lake, with byte values as `0x` hex text"
    );
}

/// #720's synthetic block as rows (`blocks/tests/evm_transfers.rs`), with
/// what it lacked: the values of every column, not the count.
#[test]
fn the_fixed_input_derives_its_seven_transfers_and_counts_every_reject() {
    let (rows, counters) = derive(&SPEC, &logs(&mixed_logs()), &mixed_transactions()).unwrap();
    assert_eq!(rows.schema(), SPEC.file_schema());
    assert_eq!(
        cells(&rows, "amount"),
        [
            U256_MAX,
            "0",
            "1",
            "2",
            "1000000000000000000",
            "340282366920938463463374607431768211456",
            "5000000000000000000"
        ]
    );
    assert_eq!(
        cells(&rows, "block_num"),
        ["100", "100", "100", "100", "101", "101", "101"]
    );
    assert_eq!(
        cells(&rows, "block_id"),
        [100, 100, 100, 100, 101, 101, 101].map(block_id)
    );
    assert_eq!(
        cells(&rows, "tx_index"),
        ["0", "0", "0", "0", "0", "1", "1"]
    );
    assert_eq!(
        cells(&rows, "log_index"),
        ["0", "1", "2", "3", "0", "4", "5"]
    );
    assert_eq!(
        cells(&rows, "block_index"),
        ["50", "51", "52", "53", "0", "1", "2"]
    );
    assert_eq!(
        cells(&rows, "ordinal"),
        ["100", "101", "102", "103", "100", "104", "105"]
    );
    assert_eq!(
        cells(&rows, "timestamp"),
        [
            BLOCK_TIME,
            BLOCK_TIME,
            BLOCK_TIME,
            BLOCK_TIME,
            BLOCK_TIME + 12_000_000,
            BLOCK_TIME + 12_000_000,
            BLOCK_TIME + 12_000_000
        ]
        .map(|micros| micros.to_string())
    );
    assert_eq!(
        cells(&rows, "tx_hash"),
        [
            tx_hash(100, 0),
            tx_hash(100, 0),
            tx_hash(100, 0),
            tx_hash(100, 0),
            tx_hash(101, 0),
            tx_hash(101, 1),
            tx_hash(101, 1)
        ]
    );
    assert_eq!(cells(&rows, "contract_address"), [0xcc; 7].map(address));
    assert_eq!(
        cells(&rows, "from"),
        [0x11, 0x00, 0x11, 0x11, 0x33, 0x55, 0xab].map(address)
    );
    assert_eq!(
        cells(&rows, "to"),
        [0x22, 0x22, 0x00, 0x11, 0x44, 0x66, 0xcd].map(address)
    );
    // Each row carries its own transaction's sender and recipient, which are
    // neither the transfer's nor another transaction's; the recipient of the
    // creation transaction is the contract it created.
    assert_eq!(
        cells(&rows, "tx_from"),
        [0xa0, 0xa0, 0xa0, 0xa0, 0xa4, 0xa5, 0xa5].map(address)
    );
    assert_eq!(
        cells(&rows, "tx_to"),
        [0xb0, 0xb0, 0xb0, 0xb0, 0xc4, 0xb5, 0xb5].map(address)
    );
    assert_eq!(
        counters,
        Counters {
            candidates: 28,
            rows: 7,
            rejected: vec![
                ("tx_status", 3),
                ("topics", 4),
                ("address_length", 2),
                ("topic_length", 5),
                ("padding", 4),
                ("data_length", 3),
            ],
        }
    );
    assert_eq!(
        counters.candidates,
        counters.rows + counters.rejected_total()
    );
}

/// Design §4.4: the rows derived after the pushdown are the rows derived
/// from every row of `logs`, and so are the counts.
#[test]
fn rows_derived_after_the_pushdown_equal_rows_derived_without_it() {
    let transactions = mixed_transactions();
    let mut input = mixed_logs();
    let fixed = input.len();
    // Every first topic a log can have, on an otherwise valid transfer,
    // after the last log of the fixed input (block 101, block_index 11).
    for (index, first) in [
        Some(TRANSFER_TOPIC.to_owned()),
        Some(TRANSFER_TOPIC.to_uppercase().replace("0X", "0x")),
        Some(bytes(0xdd, 32)),
        Some(bytes(0x00, 0)),
        Some(String::new()),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        input.push(
            Log::transfer(15 + index as i64, 0x77, 0x88, word(index as u128))
                .topic(0, first)
                .of(101, 1, 12 + index as i64),
        );
    }
    let all = logs(&input);
    let kept = pushed_down(&SPEC, &all);
    let (without, without_counters) = derive(&SPEC, &all, &transactions).unwrap();
    let (with, with_counters) = derive(&SPEC, &kept, &transactions).unwrap();
    assert_eq!(canonical(&with), canonical(&without));
    assert_eq!(with_counters, without_counters);
    // The input is mixed: the pushdown drops rows, keeps exactly the
    // candidates, and rows are both derived and rejected.
    assert_eq!((fixed, all.num_rows()), (30, 36));
    assert_eq!(kept.num_rows() as u64, with_counters.candidates);
    assert_eq!((with_counters.candidates, with_counters.rows), (29, 8));
    assert_eq!(with_counters.rejected_total(), 21);
}

/// Rows leave in the order they came in, and nothing depends on where a
/// batch ends.
#[test]
fn batches_of_any_size_derive_the_same_rows_in_the_sources_order() {
    let all = logs(&mixed_logs());
    let transactions = mixed_transactions();
    let (expected, expected_counters) = derive(&SPEC, &all, &transactions).unwrap();
    for size in [1, 2, 3, 7, 19] {
        let (rows, counters) = derive_batches(&SPEC, &split(&all, size), &transactions).unwrap();
        assert_eq!(canonical(&rows), canonical(&expected), "batches of {size}");
        assert_eq!(counters, expected_counters, "batches of {size}");
    }
    // Rows can be taken out between batches; the counts go on.
    let mut decoder = Decoder::new(&SPEC);
    let mut taken = Vec::new();
    for batch in split(&all, 4) {
        decoder.decode(&batch, &transactions).unwrap();
        let buffered = decoder.buffered();
        let rows = decoder.finish().unwrap();
        assert_eq!(rows.num_rows(), buffered);
        assert_eq!(decoder.buffered(), 0);
        taken.extend(cells(&rows, "block_index"));
    }
    assert_eq!(taken, cells(&expected, "block_index"));
    assert_eq!(*decoder.counters(), expected_counters);
}

#[test]
fn nothing_derived_is_an_empty_batch_of_the_tables_schema() {
    let mut decoder = Decoder::new(&SPEC);
    assert_eq!(decoder.spec(), &SPEC);
    assert_eq!(decoder.buffered(), 0);
    let empty = decoder.finish().unwrap();
    assert_eq!((empty.num_rows(), empty.schema()), (0, SPEC.file_schema()));
    decoder.decode(&logs(&[]), &Txs::default()).unwrap();
    assert_eq!(decoder.finish().unwrap().num_rows(), 0);
    assert_eq!(*decoder.counters(), Counters::new(&SPEC));
}

/// A value the rules only copy is copied as the lake holds it, as text: a
/// `block_id`, a `tx_hash` or a transaction's `from` that is not hex fails
/// nothing. Only a value a rule reads is read as hex
/// (docs/derived-tables.md, "Tables").
#[test]
fn a_value_the_rules_only_copy_is_copied_as_text_not_read_as_hex() {
    let mut log = Log::transfer(0, 0x11, 0x22, word(1));
    log.block_id = "not a hash".to_owned();
    log.tx_hash = "not hex".to_owned();
    let (rows, counters) = transfers(&[log]);
    assert_eq!((counters.candidates, counters.rows), (1, 1));
    assert_eq!(cell(&rows, "block_id", 0), "not a hash");
    assert_eq!(cell(&rows, "tx_hash", 0), "not hex");

    let txs = Txs::default().with(100, 0, "not hex", &address(0xb0), "SUCCEEDED", 7);
    let log = Log::transfer(0, 0x11, 0x22, word(1));
    let (rows, _) = derive(&SPEC, &logs(&[log]), &txs).expect("rows the rules can read");
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(cell(&rows, "tx_from", 0), "not hex");
    assert_eq!(cell(&rows, "tx_to", 0), address(0xb0));
}
