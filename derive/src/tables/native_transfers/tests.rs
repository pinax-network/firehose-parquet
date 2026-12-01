//! The rules of `native_transfers` on rows: every case #720's decoder was
//! tested on (`blocks/src/evm/transfers.rs` and `blocks/tests/evm_transfers.rs`
//! of that branch), re-expressed on rows of `calls`, and the cases only rows
//! have (a transaction joined from another table, a root call recorded at
//! ordinal 0, text that is not hex).

use deltalake_core::arrow::array::RecordBatch;
use deltalake_core::arrow::datatypes::DataType as ArrowType;

use super::super::hex::HexError;
use super::super::testing::{
    address, block_id, bytes, calls, canonical, cell, cells, derive, derive_batches, mixed_calls,
    mixed_transactions, pushed_down, reordered, retyped, split, tx_hash, with_null, without, Call,
    Txs, BLOCK_TIME, U256_MAX,
};
use super::super::{Counters, DecodeError, Decoder, RowRef};
use super::*;

/// The rows and counts derived from `rows` with transaction 0 of block 100.
fn transfers(rows: &[Call]) -> (RecordBatch, Counters) {
    derive(&SPEC, &calls(rows), &Txs::one()).expect("rows the rules can read")
}

/// The error of deriving `batch` with transaction 0 of block 100.
fn error(batch: &RecordBatch) -> DecodeError {
    derive(&SPEC, batch, &Txs::one()).expect_err("an error")
}

fn row_ref(block_num: i64, tx_index: i64, call_index: i64) -> RowRef {
    RowRef {
        table: "calls",
        block_num: Some(block_num),
        key: vec![
            ("tx_index", Some(tx_index)),
            ("call_index", Some(call_index)),
        ],
    }
}

/// #720: `native_root_internal_call_and_create_values_are_emitted_once`,
/// plus the columns #720 did not have (`block_id`, `depth`, `tx_from`,
/// `tx_to`, `timestamp`). The transaction's own value is no column the rules
/// read, so it cannot be emitted a second time.
#[test]
fn root_and_internal_call_and_create_values_are_rows_once_each() {
    let (rows, counters) = transfers(&[
        Call::new(1, "CALL", U256_MAX),
        Call::new(2, "CALL", U256_MAX),
        Call::new(3, "CREATE", U256_MAX),
    ]);
    assert_eq!(rows.schema(), SPEC.file_schema());
    assert_eq!(rows.num_rows(), 3);
    for row in 0..3 {
        let index = row as i64 + 1;
        let expected = [
            ("block_num", "100".to_owned()),
            ("block_id", block_id(100)),
            ("timestamp", BLOCK_TIME.to_string()),
            ("tx_hash", tx_hash(100, 0)),
            ("tx_index", "0".to_owned()),
            ("call_index", index.to_string()),
            ("depth", i64::from(row != 0).to_string()),
            ("ordinal", (1_000 + index).to_string()),
            ("call_type", ["CALL", "CALL", "CREATE"][row].to_owned()),
            ("from", address(0x11)),
            ("to", address(0x22)),
            ("amount", U256_MAX.to_owned()),
            ("tx_from", address(0xa0)),
            ("tx_to", address(0xb0)),
        ];
        assert_eq!(expected.len(), SPEC.columns.len());
        for (column, value) in expected {
            assert_eq!(cell(&rows, column, row), value, "{column} of row {row}");
        }
    }
    assert_eq!((counters.candidates, counters.rows), (3, 3));
    assert_eq!(counters.rejected_total(), 0);
}

/// A row's `block_id` is its own source row's, copied as the lake holds it:
/// never another row's, even when a rejected candidate or a call that is no
/// candidate lies between them.
#[test]
fn each_row_carries_the_block_id_of_its_own_call() {
    // A lake has one id per block; the rules copy whatever the row holds, so
    // here every call has its own. The second is rejected (a caller of 19
    // bytes), the third is no candidate (a DELEGATE).
    let mut input = vec![
        Call::new(1, "CALL", "1"),
        Call::new(2, "CALL", "2").between(bytes(0x11, 19), address(0x22)),
        Call::new(3, "DELEGATE", "3"),
        Call::new(4, "CREATE", "4"),
        Call::new(5, "CALL", "5"),
    ];
    for (at, call) in input.iter_mut().enumerate() {
        call.block_id = bytes(0xd0 + at as u8, 32);
    }
    // Digits in uppercase, which no lake holds, stay as they are.
    input[4].block_id = format!("0x{}", "AB".repeat(32));
    let (rows, counters) = transfers(&input);
    assert_eq!((counters.rows, counters.rejected("address_length")), (3, 1));
    assert_eq!(cells(&rows, "call_index"), ["1", "4", "5"]);
    assert_eq!(
        cells(&rows, "block_id"),
        [&input[0], &input[3], &input[4]].map(|call| call.block_id.clone())
    );
}

/// #720: `native_filters_reverted_failed_nontransferring_and_zero_calls`, the
/// calls that are no candidates: what the pushdown leaves unread, so they
/// are not counted at all.
#[test]
fn calls_that_move_nothing_or_whose_effects_were_undone_are_no_candidates() {
    let others = [
        // Every type but CALL and CREATE, with a value. DELEGATE and
        // CALLCODE rows do carry one.
        Call::new(2, "UNSPECIFIED", "1"),
        Call::new(3, "CALLCODE", "1"),
        Call::new(4, "DELEGATE", "1"),
        Call::new(5, "STATIC", "1"),
        // The label of a call type the protobuf enum lacks.
        Call::new(6, "UNKNOWN", "1"),
        Call::new(7, "call", "1"),
        Call::new(8, "CREATE2", "1"),
        Call::new(9, "", "1"),
        // Each revert flag alone, and all three. A successful child of a
        // reverted parent has `state_reverted` only.
        Call::new(10, "CALL", "1").reverts(true, false, false),
        Call::new(11, "CALL", "1").reverts(false, true, false),
        Call::new(12, "CALL", "1").reverts(false, false, true),
        Call::new(13, "CREATE", "1").reverts(true, true, true),
        // No value: the raw lake writes an absent, an empty and an all-zero
        // value as `0`.
        Call::new(14, "CALL", "0"),
        Call::new(15, "CREATE", "0"),
        Call::new(1, "CALL", "0"),
    ];
    let (rows, counters) = transfers(&others);
    assert_eq!(rows.num_rows(), 0);
    assert_eq!(counters, Counters::new(&SPEC));
    assert_eq!(pushed_down(&SPEC, &calls(&others)).num_rows(), 0);
}

/// The value is compared as text and copied as it is: nothing parses it, so
/// nothing can overflow or round it.
#[test]
fn the_amount_is_the_value_as_the_source_has_it() {
    let values = [
        "1",
        "10",
        "267080795608303",
        "18446744073709551616",
        "340282366920938463463374607431768211456",
        U256_MAX,
        // Not what a lake holds, and not `0` either.
        "00",
    ];
    let input: Vec<Call> = values
        .iter()
        .enumerate()
        .map(|(index, value)| Call::new(index as i64 + 1, "CALL", value))
        .collect();
    let (rows, _) = transfers(&input);
    assert_eq!(cells(&rows, "amount"), values);
}

#[test]
fn an_account_that_is_not_20_bytes_is_rejected() {
    for (caller, callee) in [
        (bytes(0x11, 19), address(0x22)),
        (address(0x11), bytes(0x22, 21)),
        (bytes(0x11, 0), address(0x22)),
        (address(0x11), bytes(0x22, 0)),
        (bytes(0x11, 32), address(0x22)),
        (bytes(0x11, 21), bytes(0x22, 19)),
    ] {
        let call = Call::new(1, "CALL", "1").between(caller.clone(), callee.clone());
        let (rows, counters) = transfers(&[call]);
        assert_eq!(rows.num_rows(), 0, "{caller} {callee}");
        assert_eq!(counters.candidates, 1);
        assert_eq!(counters.rejected("address_length"), 1, "{caller} {callee}");
        assert_eq!(counters.rejected_total(), 1);
    }
}

/// #720: a call of a transaction that did not succeed is no transfer,
/// whatever its own flags say.
#[test]
fn only_calls_of_succeeded_transactions_are_transfers() {
    for status in ["FAILED", "REVERTED", "UNKNOWN", "", "succeeded", "SUCCESS"] {
        let transactions = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), status, 7);
        let input = calls(&[Call::new(1, "CALL", "1")]);
        let (rows, counters) = derive(&SPEC, &input, &transactions).unwrap();
        assert_eq!(rows.num_rows(), 0, "{status:?}");
        assert_eq!(counters.candidates, 1, "{status:?}");
        assert_eq!(counters.rejected("tx_status"), 1, "{status:?}");
        assert_eq!(counters.rejected_total(), 1, "{status:?}");
    }
    assert_eq!(SPEC.rejects, ["tx_status", "address_length"]);
    // The transaction's status is the first rule.
    let failed = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), "FAILED", 7);
    let short = calls(&[Call::new(1, "CALL", "1").between(bytes(1, 19), address(2))]);
    let (_, counters) = derive(&SPEC, &short, &failed).unwrap();
    assert_eq!(counters.rejected, [("tx_status", 1), ("address_length", 0)]);
}

/// Design §4.3: Firehose block version 3 records `begin_ordinal = 0` for
/// every root call. Such a root begins where its transaction does.
#[test]
fn a_root_call_recorded_at_ordinal_0_takes_its_transactions_ordinal() {
    let transactions = Txs::default()
        .with(100, 0, &address(0xa0), &address(0xb0), "SUCCEEDED", 7)
        .with(100, 1, &address(0xa1), &address(0xb1), "SUCCEEDED", 31);
    let input = calls(&[
        // Version 3: two transactions whose roots are both at 0, each with
        // an inner call at its real ordinal.
        Call::new(1, "CALL", "5").began(0, 0),
        Call::new(2, "CALL", "6").began(1, 12),
        Call::new(1, "CALL", "7").of(100, 1).began(0, 0),
        Call::new(2, "CREATE", "8").of(100, 1).began(1, 36),
    ]);
    let (rows, _) = derive(&SPEC, &input, &transactions).unwrap();
    assert_eq!(cells(&rows, "ordinal"), ["7", "12", "31", "36"]);
    assert_eq!(cells(&rows, "depth"), ["0", "1", "0", "1"]);
    // With the correction, the ordinals of a block's rows are distinct and
    // rise in the source's order.
    let ordinals: Vec<i64> = cells(&rows, "ordinal")
        .iter()
        .map(|ordinal| ordinal.parse().unwrap())
        .collect();
    assert!(ordinals.windows(2).all(|pair| pair[0] < pair[1]));

    // Version 4 and later: the root has its own ordinal, above its
    // transaction's, and keeps it.
    let (rows, _) = transfers(&[Call::new(1, "CALL", "5").began(0, 9)]);
    assert_eq!(cell(&rows, "ordinal", 0), "9");
    // The rule is about the root alone: an inner call keeps what the source
    // recorded, even 0.
    let (rows, _) = transfers(&[Call::new(2, "CALL", "5").began(1, 0)]);
    assert_eq!(cell(&rows, "ordinal", 0), "0");
    // The root is the call at depth 0, whatever its index.
    let (rows, _) = transfers(&[Call::new(0, "CALL", "5").began(0, 0)]);
    assert_eq!(cell(&rows, "ordinal", 0), "7");
}

/// A `CREATE` with a value endows the contract it creates: `to` is the new
/// contract. In a creation transaction that contract is also what the raw
/// lake has as the transaction's recipient.
#[test]
fn a_create_names_the_new_contract_as_recipient() {
    let transactions = Txs::default().with(100, 0, &address(0xa0), &address(0xc0), "SUCCEEDED", 7);
    let input = calls(&[
        Call::new(1, "CREATE", "1000").between(address(0xa0), address(0xc0)),
        Call::new(2, "CREATE", "30").between(address(0xc0), address(0xc1)),
    ]);
    let (rows, counters) = derive(&SPEC, &input, &transactions).unwrap();
    assert_eq!(counters.rows, 2);
    assert_eq!(cells(&rows, "call_type"), ["CREATE", "CREATE"]);
    assert_eq!(cells(&rows, "from"), [0xa0, 0xc0].map(address));
    assert_eq!(cells(&rows, "to"), [0xc0, 0xc1].map(address));
    assert_eq!(cells(&rows, "tx_from"), [0xa0, 0xa0].map(address));
    assert_eq!(cells(&rows, "tx_to"), [0xc0, 0xc0].map(address));
    assert_eq!(cells(&rows, "amount"), ["1000", "30"]);
}

#[test]
fn a_candidate_without_its_transaction_fails_and_names_the_row() {
    let batch = calls(&[
        Call::new(1, "CALL", "1"),
        Call::new(4, "CALL", "1").of(100, 9),
    ]);
    let found = error(&batch);
    assert_eq!(
        found,
        DecodeError::MissingTransaction {
            row: row_ref(100, 9, 4),
            tx_index: 9
        }
    );
    assert_eq!(
        found.to_string(),
        "the `calls` row at block 100, tx_index 9, call_index 4: the source's `transactions` \
         has no row for that block with index 9. Every row of `calls` belongs to a transaction, \
         so the source's tables disagree for this block: compare them before deriving this date \
         again"
    );
    // The same index in another block is another transaction.
    assert!(matches!(
        error(&calls(&[Call::new(1, "CALL", "1").of(101, 0)])),
        DecodeError::MissingTransaction { tx_index: 0, .. }
    ));
    // A call that is no candidate is never looked up.
    let unread = calls(&[
        Call::new(1, "CALL", "0").of(100, 9),
        Call::new(2, "DELEGATE", "1").of(100, 9),
        Call::new(3, "CALL", "1")
            .of(100, 9)
            .reverts(false, false, true),
    ]);
    assert!(derive(&SPEC, &unread, &Txs::one()).is_ok());
}

#[test]
fn text_that_is_not_hex_fails_the_batch_and_names_row_column_and_defect() {
    for (caller, callee, column, problem) in [
        ("11".repeat(20), address(0x22), "caller", HexError::Prefix),
        (
            format!("0x{}1", "11".repeat(19)),
            address(0x22),
            "caller",
            HexError::OddDigits,
        ),
        (
            address(0x11),
            format!("0x{}xy", "22".repeat(19)),
            "address",
            HexError::Digit(40),
        ),
        (address(0x11), String::new(), "address", HexError::Prefix),
    ] {
        let call = Call::new(3, "CALL", "1").between(caller.clone(), callee.clone());
        let value = if column == "caller" { caller } else { callee };
        assert_eq!(
            error(&calls(&[call])),
            DecodeError::Hex {
                row: row_ref(100, 0, 3),
                column,
                problem,
                value
            }
        );
    }
    let call = Call::new(3, "CALL", "1").between(address(0x11), "0xzz".to_owned());
    assert_eq!(
        error(&calls(&[call])).to_string(),
        "the `calls` row at block 100, tx_index 0, call_index 3: `calls.address` is not `0x` \
         hex (the character at offset 2 is not a hex digit): \"0xzz\". An EVM lake holds byte \
         values as `0x` and lowercase hex, and derive reads no other encoding"
    );
}

/// The last of the rules: a value fails the date once the rules reach it.
/// The transaction of every candidate is looked up; the accounts are read
/// by their rule, the callee as hex only after a caller of 20 bytes, and
/// what a row only copies once every rule has passed. A candidate an earlier
/// rule rejected is counted under that rule, whatever the values it was not
/// read for hold; in a candidate no rule rejects, the same values fail the
/// date.
#[test]
fn non_hex_or_null_in_a_candidate_an_earlier_rule_rejects_is_counted() {
    let one = Txs::one();
    let failed = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), "FAILED", 7);
    let call = || Call::new(1, "CALL", "1");
    let not_hex = || "not hex".to_owned();
    // Read for every candidate: the key of its transaction.
    const KEY: [&str; 2] = ["block_num", "tx_index"];
    // Read once every rule has passed: what the row only copies.
    const COPIED: [&str; 6] = [
        "block_id",
        "timestamp",
        "tx_hash",
        "call_index",
        "depth",
        "begin_ordinal",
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

    // A candidate of a failed transaction: neither account is read.
    for (caller, callee, case) in [
        (not_hex(), address(0x22), "caller not hex"),
        (address(0x11), not_hex(), "address not hex"),
    ] {
        let batch = calls(&[call().between(caller, callee)]);
        counted(&batch, &failed, "tx_status", case);
    }
    let batch = calls(&[call()]);
    for column in COPIED.iter().chain(&["caller", "address"]) {
        let nulled = with_null(&batch, column, 0);
        counted(&nulled, &failed, "tx_status", &format!("{column} NULL"));
    }
    // A caller that is not 20 bytes: the callee is not read as hex, and
    // nothing the row copies is read.
    let short = calls(&[call().between(bytes(0x11, 19), address(0x22))]);
    let unread = calls(&[call().between(bytes(0x11, 19), not_hex())]);
    counted(&unread, &one, "address_length", "address not hex");
    for column in COPIED {
        let nulled = with_null(&short, column, 0);
        counted(&nulled, &one, "address_length", &format!("{column} NULL"));
    }
    // Both accounts are taken before either is read as hex: a NULL callee
    // fails even after a caller that is not 20 bytes.
    let found = derive(&SPEC, &with_null(&short, "address", 0), &one);
    assert!(
        matches!(
            &found,
            Err(DecodeError::Null {
                column: "address",
                ..
            })
        ),
        "{found:?}"
    );
    // The transaction's key is read for every candidate.
    for (batch, transactions) in [(&batch, &failed), (&short, &one)] {
        for column in KEY {
            let found = derive(&SPEC, &with_null(batch, column, 0), transactions);
            assert!(
                matches!(&found, Err(DecodeError::Null { column: named, .. }) if *named == column),
                "{column} NULL: {found:?}"
            );
        }
    }

    // The same values in a candidate no rule rejects.
    for (caller, callee, column) in [
        (not_hex(), address(0x22), "caller"),
        (address(0x11), not_hex(), "address"),
    ] {
        let found = error(&calls(&[call().between(caller, callee)]));
        assert!(
            matches!(
                &found,
                DecodeError::Hex { column: named, problem: HexError::Prefix, .. }
                    if *named == column
            ),
            "{column}: {found:?}"
        );
    }
    for column in KEY.iter().chain(&COPIED).chain(&["caller", "address"]) {
        let found = error(&with_null(&batch, column, 0));
        assert!(
            matches!(&found, DecodeError::Null { column: named, .. } if named == column),
            "{column}: {found:?}"
        );
    }
}

#[test]
fn a_null_in_a_not_null_column_fails_the_batch_and_names_the_row() {
    let batch = calls(&[Call::new(1, "CALL", "1"), Call::new(2, "CALL", "2")]);
    for column in [
        "block_num",
        "block_id",
        "timestamp",
        "tx_hash",
        "tx_index",
        "call_index",
        "depth",
        "caller",
        "address",
        "begin_ordinal",
    ] {
        let found = error(&with_null(&batch, column, 1));
        let DecodeError::Null { row, column: named } = &found else {
            panic!("{column}: {found:?}");
        };
        assert_eq!(*named, column);
        assert_eq!(
            *row,
            RowRef {
                table: "calls",
                block_num: (column != "block_num").then_some(100),
                key: vec![
                    ("tx_index", (column != "tx_index").then_some(0)),
                    ("call_index", (column != "call_index").then_some(2)),
                ]
            },
            "{column}"
        );
    }
    assert_eq!(
        error(&with_null(&batch, "caller", 1)).to_string(),
        "the `calls` row at block 100, tx_index 0, call_index 2: `calls.caller` is NULL, in a \
         column the raw lake declares NOT NULL; the source is not a lake `fireparq build` \
         wrote, or the file is damaged"
    );
    assert_eq!(
        error(&with_null(&batch, "block_id", 1)).to_string(),
        "the `calls` row at block 100, tx_index 0, call_index 2: `calls.block_id` is NULL, in \
         a column the raw lake declares NOT NULL; the source is not a lake `fireparq build` \
         wrote, or the file is damaged"
    );
}

/// A NULL in a column the pushdown compares satisfies no condition, in the
/// read and here alike: the row is no candidate.
#[test]
fn a_null_in_a_pushed_down_column_makes_no_candidate() {
    let batch = calls(&[Call::new(1, "CALL", "1"), Call::new(2, "CALL", "2")]);
    for column in [
        "call_type",
        "value",
        "status_failed",
        "status_reverted",
        "state_reverted",
    ] {
        let nulled = with_null(&batch, column, 1);
        let (rows, counters) = derive(&SPEC, &nulled, &Txs::one()).unwrap();
        assert_eq!(cells(&rows, "call_index"), ["1"], "{column}");
        assert_eq!(counters.candidates, 1, "{column}");
        assert_eq!(pushed_down(&SPEC, &nulled).num_rows(), 1, "{column}");
    }
}

#[test]
fn columns_are_taken_by_name_whatever_their_order() {
    let batch = calls(&mixed_calls());
    let transactions = mixed_transactions();
    let (expected, counters) = derive(&SPEC, &batch, &transactions).unwrap();
    let (rows, reordered_counters) = derive(&SPEC, &reordered(&batch), &transactions).unwrap();
    assert_eq!(canonical(&rows), canonical(&expected));
    assert_eq!(reordered_counters, counters);
}

#[test]
fn a_missing_or_retyped_column_fails_the_batch_and_names_it() {
    let batch = calls(&[Call::new(1, "CALL", "1")]);
    for column in CALLS.columns {
        assert_eq!(
            error(&without(&batch, column.name)),
            DecodeError::Column {
                table: "calls",
                column: column.name,
                expected: column.ty.arrow().to_string(),
                found: None
            }
        );
    }
    for (column, ty) in [
        ("call_type", ArrowType::LargeUtf8),
        ("value", ArrowType::Utf8View),
        ("caller", ArrowType::Binary),
        ("depth", ArrowType::Int32),
        ("begin_ordinal", ArrowType::UInt64),
        ("state_reverted", ArrowType::Utf8),
        ("status_failed", ArrowType::Int64),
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
        error(&retyped(&batch, "state_reverted", &ArrowType::Utf8)).to_string(),
        "`calls.state_reverted` is read as Utf8, not Boolean: derive reads the types `fireparq \
         build` writes for an EVM lake, with byte values as `0x` hex text"
    );
}

/// #720's synthetic block as rows (`blocks/tests/evm_transfers.rs`), with
/// what it lacked: the values of every column, not the count.
#[test]
fn the_fixed_input_derives_its_seven_transfers_and_counts_every_reject() {
    let (rows, counters) = derive(&SPEC, &calls(&mixed_calls()), &mixed_transactions()).unwrap();
    assert_eq!(rows.schema(), SPEC.file_schema());
    assert_eq!(
        cells(&rows, "block_num"),
        ["100", "100", "100", "101", "101", "101", "101"]
    );
    assert_eq!(
        cells(&rows, "block_id"),
        [100, 100, 100, 101, 101, 101, 101].map(block_id)
    );
    assert_eq!(
        cells(&rows, "tx_index"),
        ["0", "0", "0", "0", "0", "0", "1"]
    );
    assert_eq!(
        cells(&rows, "call_index"),
        ["1", "2", "13", "1", "2", "3", "1"]
    );
    assert_eq!(cells(&rows, "depth"), ["0", "1", "1", "0", "1", "1", "0"]);
    assert_eq!(
        cells(&rows, "call_type"),
        ["CALL", "CREATE", "CALL", "CREATE", "CALL", "CALL", "CALL"]
    );
    assert_eq!(
        cells(&rows, "amount"),
        [U256_MAX, "1", "1", "1000", "400", "3", "77"]
    );
    // Block 100's root has its own ordinal; block 101's roots, recorded at
    // 0, take their transactions' (5 and 40).
    assert_eq!(
        cells(&rows, "ordinal"),
        ["1001", "1002", "1013", "5", "9", "0", "40"]
    );
    assert_eq!(
        cells(&rows, "timestamp"),
        [0, 0, 0, 1, 1, 1, 1].map(|block: i64| (BLOCK_TIME + block * 12_000_000).to_string())
    );
    assert_eq!(
        cells(&rows, "tx_hash"),
        [
            tx_hash(100, 0),
            tx_hash(100, 0),
            tx_hash(100, 0),
            tx_hash(101, 0),
            tx_hash(101, 0),
            tx_hash(101, 0),
            tx_hash(101, 1)
        ]
    );
    assert_eq!(
        cells(&rows, "from"),
        [0x11, 0x11, 0x11, 0xa4, 0x11, 0x11, 0xa5].map(address)
    );
    assert_eq!(
        cells(&rows, "to"),
        [0x22, 0x22, 0x22, 0xc4, 0x22, 0x22, 0xb5].map(address)
    );
    // Each row carries its own transaction's sender and recipient; the
    // recipient of the creation transaction is the contract it created.
    assert_eq!(
        cells(&rows, "tx_from"),
        [0xa0, 0xa0, 0xa0, 0xa4, 0xa4, 0xa4, 0xa5].map(address)
    );
    assert_eq!(
        cells(&rows, "tx_to"),
        [0xb0, 0xb0, 0xb0, 0xc4, 0xc4, 0xc4, 0xb5].map(address)
    );
    assert_eq!(
        counters,
        Counters {
            candidates: 14,
            rows: 7,
            rejected: vec![("tx_status", 3), ("address_length", 4)],
        }
    );
    assert_eq!(
        counters.candidates,
        counters.rows + counters.rejected_total()
    );
}

/// Design §4.4: the rows derived after the pushdown are the rows derived
/// from every row of `calls`, and so are the counts.
#[test]
fn rows_derived_after_the_pushdown_equal_rows_derived_without_it() {
    let transactions = mixed_transactions();
    let mut input = mixed_calls();
    let fixed = input.len();
    // Every combination of what the pushdown compares, in a transaction that
    // succeeded.
    let mut index = 10;
    for call_type in [
        "CALL", "CREATE", "DELEGATE", "CALLCODE", "STATIC", "UNKNOWN",
    ] {
        for value in ["0", "1", "00", ""] {
            for flags in 0..8 {
                index += 1;
                input.push(Call::new(index, call_type, value).of(101, 1).reverts(
                    flags & 1 != 0,
                    flags & 2 != 0,
                    flags & 4 != 0,
                ));
            }
        }
    }
    // Of those 192 calls, six pass every condition: CALL and CREATE, with a
    // value of `1`, `00` or nothing at all, and no flag set. A NULL in each
    // compared column takes five of them away again.
    let passing = [8, 16, 24, 40, 48, 56].map(|at| fixed + at);
    let mut all = calls(&input);
    for (row, column) in passing.into_iter().zip([
        "call_type",
        "value",
        "status_failed",
        "status_reverted",
        "state_reverted",
    ]) {
        assert_eq!(cell(&all, "status_failed", row), "false");
        assert_ne!(cell(&all, "value", row), "0");
        all = with_null(&all, column, row);
    }
    let kept = pushed_down(&SPEC, &all);
    let (without, without_counters) = derive(&SPEC, &all, &transactions).unwrap();
    let (with, with_counters) = derive(&SPEC, &kept, &transactions).unwrap();
    assert_eq!(canonical(&with), canonical(&without));
    assert_eq!(with_counters, without_counters);
    // The input is mixed: the pushdown drops rows, keeps exactly the
    // candidates, and rows are both derived and rejected.
    assert_eq!((fixed, all.num_rows()), (29, 29 + 6 * 4 * 8));
    assert_eq!(kept.num_rows() as u64, with_counters.candidates);
    assert_eq!((with_counters.candidates, with_counters.rows), (15, 8));
    assert_eq!(with_counters.rejected_total(), 7);
    assert_eq!(cell(&with, "call_index", 7), (56 + 11).to_string());
}

/// Rows leave in the order they came in, and nothing depends on where a
/// batch ends.
#[test]
fn batches_of_any_size_derive_the_same_rows_in_the_sources_order() {
    let all = calls(&mixed_calls());
    let transactions = mixed_transactions();
    let (expected, expected_counters) = derive(&SPEC, &all, &transactions).unwrap();
    for size in [1, 2, 5, 16, 28] {
        let (rows, counters) = derive_batches(&SPEC, &split(&all, size), &transactions).unwrap();
        assert_eq!(canonical(&rows), canonical(&expected), "batches of {size}");
        assert_eq!(counters, expected_counters, "batches of {size}");
    }
    let mut decoder = Decoder::new(&SPEC);
    let mut taken = Vec::new();
    for batch in split(&all, 4) {
        decoder.decode(&batch, &transactions).unwrap();
        let buffered = decoder.buffered();
        let rows = decoder.finish().unwrap();
        assert_eq!(rows.num_rows(), buffered);
        taken.extend(cells(&rows, "amount"));
    }
    assert_eq!(taken, cells(&expected, "amount"));
    assert_eq!(*decoder.counters(), expected_counters);
}

#[test]
fn nothing_derived_is_an_empty_batch_of_the_tables_schema() {
    let mut decoder = Decoder::new(&SPEC);
    assert_eq!(decoder.spec(), &SPEC);
    let empty = decoder.finish().unwrap();
    assert_eq!((empty.num_rows(), empty.schema()), (0, SPEC.file_schema()));
    decoder.decode(&calls(&[]), &Txs::default()).unwrap();
    assert_eq!(decoder.finish().unwrap().num_rows(), 0);
    assert_eq!(*decoder.counters(), Counters::new(&SPEC));
}

/// A value the rules only copy is copied as the lake holds it, as text: a
/// `block_id`, a `tx_hash` or a transaction's `from` that is not hex fails
/// nothing. Only a value a rule reads is read as hex
/// (docs/derived-tables.md, "Tables").
#[test]
fn a_value_the_rules_only_copy_is_copied_as_text_not_read_as_hex() {
    let mut call = Call::new(1, "CALL", "1");
    call.block_id = "not a hash".to_owned();
    call.tx_hash = "not hex".to_owned();
    let (rows, counters) = transfers(&[call]);
    assert_eq!((counters.candidates, counters.rows), (1, 1));
    assert_eq!(cell(&rows, "block_id", 0), "not a hash");
    assert_eq!(cell(&rows, "tx_hash", 0), "not hex");

    let txs = Txs::default().with(100, 0, "not hex", &address(0xb0), "SUCCEEDED", 7);
    let call = Call::new(1, "CALL", "1");
    let (rows, _) = derive(&SPEC, &calls(&[call]), &txs).expect("rows the rules can read");
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(cell(&rows, "tx_from", 0), "not hex");
    assert_eq!(cell(&rows, "tx_to", 0), address(0xb0));
}
