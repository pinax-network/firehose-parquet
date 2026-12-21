//! The rules of an event's table: the values of a row, each rule's rejects,
//! what fails a date, and the specification made from an event.

use deltalake_core::arrow::array::RecordBatch;

use super::*;
use crate::tables::hex::HexError;
use crate::tables::protocols::{
    erc4626_hook, eulerswap, uniswap_v1, uniswap_v2, uniswap_v3, uniswap_v4, velodrome_slipstream,
};
use crate::tables::testing::{
    abi_word, address, block_id, bytes, cell, cells, derive, derive_batches, event_log,
    event_log_of, event_words, logs, pushed_down, split, topic, tx_hash, with_null, word, Log, Txs,
    BLOCK_TIME, U256_MAX,
};
use crate::tables::{find, protocols, ColumnShape};

/// The registered specification of `event`'s table.
fn table(event: &Event) -> &'static TableSpec {
    find(event.table).expect("a registered event")
}

/// The rows and the counts of `event`'s table from `rows`, with the one
/// transaction of [`Txs::one`].
fn derived(event: &Event, rows: &[Log]) -> (RecordBatch, Counters) {
    derive(table(event), &logs(rows), &Txs::one()).expect("the rows are derived")
}

/// The reason the one log `log` is rejected for; none when it is a row.
fn rejected(event: &Event, log: Log) -> Option<&'static str> {
    let (rows, counters) = derived(event, &[log]);
    assert_eq!(counters.candidates, 1, "the log is a candidate");
    assert_eq!(counters.rows + counters.rejected_total(), 1);
    assert_eq!(rows.num_rows() as u64, counters.rows);
    counters
        .rejected
        .iter()
        .find(|(_, count)| *count == 1)
        .map(|(reason, _)| *reason)
}

/// The two's complement word of `value`.
fn signed(value: i128) -> String {
    let fill = if value < 0 { "ff" } else { "00" };
    format!("0x{}{:032x}", fill.repeat(16), value as u128)
}

#[test]
fn slipstream_pool_creation_indexes_signed_spacing_and_has_no_fee() {
    let event = &velodrome_slipstream::POOL_CREATED;
    let log = event_log_of(event, 0, &[topic(1), topic(2), signed(100), topic(3)]);
    assert_eq!(log.topics[3], Some(signed(100)));
    assert_eq!(log.data, Some(topic(3)));
    // Same event name, different signature. Neither table claims both.
    let v3 = event_log(&uniswap_v3::POOL_CREATED, 1, 1, 0);
    let input = [log, v3];
    let (rows, counts) = derived(event, &input);
    assert_eq!((counts.candidates, counts.rows), (1, 1));
    assert_eq!(cell(&rows, "token0", 0), address(1));
    assert_eq!(cell(&rows, "token1", 0), address(2));
    assert_eq!(cell(&rows, "tick_spacing", 0), "100");
    assert_eq!(cell(&rows, "pool", 0), address(3));
    assert!(rows.column_by_name("fee").is_none());
    assert_eq!(derived(&uniswap_v3::POOL_CREATED, &input).1.rows, 1);
}

/// Receipt topics and data from Unichain in synthetic transaction envelopes.
/// The hook logs and their PoolManager Swap anchors are distinct raw events.
#[test]
fn hook_events_preserve_their_own_amounts_and_indexed_fields() {
    // 0x38db625dc26f2add38182faf7c9f7fdac3bc1232c5127df9461dbaca2ae9d424, log 49.
    let sender = "0x000000000000000000000000fd8a0154dbb4169c3b77707854223ccfc2733bd7";
    let euler = event_log(&eulerswap::SWAP, 0, 1, 0)
        .address("0xb5c643879006742699d1cc2581c28f177963a8a8".into())
        .topic(1, Some(sender.into()))
        .topic(
            2,
            Some("0x0000000000000000000000001f98400000000000000000000000000000000004".into()),
        )
        .data(Some(
            concat!(
                "0x0000000000000000000000000000000000000000000000000000000000000000",
                "00000000000000000000000000000000000000000000000000000000016965e1",
                "0000000000000000000000000000000000000000000000000000000001691a07",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "0000000000000000000000000000000000000000000000000000000018444aed",
                "000000000000000000000000000000000000000000000000000000005eed1c94",
            )
            .into(),
        ));
    // 0x7880405e5269e45030b6242e5ab3e4adfbf037f08fea8c1f5ccbe571014bb85c, log 72.
    let id = "0xbed85e8e08c0494d070850b24a2bd7de870fd9e7df3227fd7ddf9c713b3e1edb";
    let erc = event_log(&erc4626_hook::HOOK_SWAP, 1, 1, 0)
        .address("0xc92338e0713a1f38d06b77976e6bdd1928734888".into())
        .topic(1, Some(id.into()))
        .topic(2, Some(sender.into()))
        .data(Some(
            concat!(
                "0x00000000000000000000000000000000000000000000000000000000006a0bb0",
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffff95ddc0",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .into(),
        ));
    let input = [euler, erc, event_log(&uniswap_v4::SWAP, 2, 0, 0)];
    let (rows, counts) = derived(&eulerswap::SWAP, &input);
    assert_eq!((counts.candidates, counts.rows), (1, 1));
    let row = |name| cell(&rows, name, 0);
    assert_eq!(row("sender"), "0xfd8a0154dbb4169c3b77707854223ccfc2733bd7");
    assert_eq!(row("to"), "0x1f98400000000000000000000000000000000004");
    assert_eq!(row("amount0_in"), "0");
    assert_eq!(row("amount1_in"), "23684577");
    assert_eq!(row("amount0_out"), "23665159");
    assert_eq!(row("amount1_out"), "0");
    assert_eq!(row("reserve0"), "407128813");
    assert_eq!(row("reserve1"), "1592597652");

    let (rows, counts) = derived(&erc4626_hook::HOOK_SWAP, &input);
    assert_eq!((counts.candidates, counts.rows), (1, 1));
    let row = |name| cell(&rows, name, 0);
    assert_eq!(row("pool_id"), id);
    assert_eq!(row("sender"), "0xfd8a0154dbb4169c3b77707854223ccfc2733bd7");
    assert_eq!(row("amount0"), "6949808");
    assert_eq!(row("amount1"), "-6955584");
    assert_eq!(row("hook_lp_fee_amount0"), "0");
    assert_eq!(row("hook_lp_fee_amount1"), "0");
    assert_eq!(derived(&uniswap_v4::SWAP, &input).1.rows, 1);
}

#[test]
fn a_swap_of_a_v3_pool_is_a_row_with_its_parameters_as_columns() {
    let event = &uniswap_v3::SWAP;
    let log = event_log_of(
        event,
        3,
        &[
            topic(0x11),
            topic(0x22),
            signed(-1_000_000_000_000_000_000),
            signed(2_500_000_000),
            // 2^160 - 1 and 2^128 - 1: the largest price and liquidity.
            format!("0x{}{}", "00".repeat(12), "ff".repeat(20)),
            format!("0x{}{}", "00".repeat(16), "ff".repeat(16)),
            // -887272, the lowest tick.
            format!("0x{}f27618", "ff".repeat(29)),
        ],
    );
    let (rows, counters) = derived(event, &[log]);
    assert_eq!(
        (
            counters.candidates,
            counters.rows,
            counters.rejected_total()
        ),
        (1, 1, 0)
    );
    let row = |column: &str| cell(&rows, column, 0);
    // Where it happened: the log's own columns.
    assert_eq!(row("block_num"), "100");
    assert_eq!(row("block_id"), block_id(100));
    assert_eq!(row("timestamp"), BLOCK_TIME.to_string());
    assert_eq!(row("tx_hash"), tx_hash(100, 0));
    assert_eq!(row("tx_index"), "0");
    assert_eq!(row("log_index"), "3");
    assert_eq!(row("block_index"), "53");
    assert_eq!(row("ordinal"), "103");
    assert_eq!(row("contract_address"), address(0xcc));
    // The parameters, in the event's order and types.
    assert_eq!(row("sender"), address(0x11));
    assert_eq!(row("recipient"), address(0x22));
    assert_eq!(row("amount0"), "-1000000000000000000");
    assert_eq!(row("amount1"), "2500000000");
    assert_eq!(
        row("sqrt_price_x96"),
        "1461501637330902918203684832716283019655932542975"
    );
    assert_eq!(row("liquidity"), "340282366920938463463374607431768211455");
    assert_eq!(row("tick"), "-887272");
    // The transaction's own sender and recipient.
    assert_eq!(row("tx_from"), address(0xa0));
    assert_eq!(row("tx_to"), address(0xb0));

    let names: Vec<String> = rows
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(
        names,
        [
            "block_num",
            "block_id",
            "timestamp",
            "tx_hash",
            "tx_index",
            "log_index",
            "block_index",
            "ordinal",
            "contract_address",
            "sender",
            "recipient",
            "amount0",
            "amount1",
            "sqrt_price_x96",
            "liquidity",
            "tick",
            "tx_from",
            "tx_to"
        ]
    );
    assert_eq!(rows.schema(), table(event).file_schema());
}

/// Indexed and not, each parameter is read from its own place, whatever the
/// order the event declares them in.
#[test]
fn a_parameter_is_its_topic_or_its_word_of_the_data_in_the_event_s_order() {
    // `Mint(address sender, address indexed owner, int24 indexed tickLower,
    // int24 indexed tickUpper, uint128 amount, uint256 amount0, uint256
    // amount1)`: the first parameter is the first word of the data, after
    // which come three topics.
    let event = &uniswap_v3::MINT;
    let log = event_log_of(
        event,
        0,
        &[
            topic(0x01),
            topic(0x02),
            signed(-60),
            signed(120),
            word(7),
            word(8),
            word(9),
        ],
    );
    assert_eq!(
        log.topics,
        [
            Some(event.topic0.to_owned()),
            Some(topic(0x02)),
            Some(signed(-60)),
            Some(signed(120))
        ]
    );
    assert_eq!(
        log.data,
        Some(format!(
            "0x{}{}{}{}",
            &topic(0x01)[2..],
            &word(7)[2..],
            &word(8)[2..],
            &word(9)[2..]
        ))
    );
    let (rows, _) = derived(event, &[log]);
    let row = |column: &str| cell(&rows, column, 0);
    assert_eq!(row("sender"), address(0x01));
    assert_eq!(row("owner"), address(0x02));
    assert_eq!(row("tick_lower"), "-60");
    assert_eq!(row("tick_upper"), "120");
    assert_eq!(row("amount"), "7");
    assert_eq!(row("amount0"), "8");
    assert_eq!(row("amount1"), "9");

    // `Swap` of a V2 pair: an indexed parameter after the data's.
    let event = &uniswap_v2::SWAP;
    let log = event_log_of(
        event,
        0,
        &[
            topic(0x0a),
            word(1),
            word(2),
            word(3),
            bytes(0xff, 32),
            topic(0x0b),
        ],
    );
    let (rows, _) = derived(event, &[log]);
    let row = |column: &str| cell(&rows, column, 0);
    assert_eq!(row("sender"), address(0x0a));
    assert_eq!(row("amount0_in"), "1");
    assert_eq!(row("amount1_in"), "2");
    assert_eq!(row("amount0_out"), "3");
    assert_eq!(row("amount1_out"), U256_MAX);
    assert_eq!(row("to"), address(0x0b));
}

#[test]
fn a_pool_id_a_salt_and_a_signed_delta_are_read_whole() {
    let event = &uniswap_v4::MODIFY_LIQUIDITY;
    let id = format!("0x{}", "c0ffee".repeat(10) + "abcd");
    let salt = format!("0x{}", "00".repeat(31) + "2a");
    let min = format!("0x80{}", "00".repeat(31));
    let log = event_log_of(
        event,
        0,
        &[
            id.clone(),
            topic(0x44),
            signed(-887_220),
            signed(887_220),
            min,
            salt.clone(),
        ],
    );
    let (rows, _) = derived(event, &[log]);
    let row = |column: &str| cell(&rows, column, 0);
    assert_eq!(row("id"), id);
    assert_eq!(row("sender"), address(0x44));
    assert_eq!(row("tick_lower"), "-887220");
    assert_eq!(row("tick_upper"), "887220");
    assert_eq!(
        row("liquidity_delta"),
        "-57896044618658097711785492504343953926634992332820282019728792003956564819968"
    );
    assert_eq!(row("salt"), salt);

    // A V4 swap: `int128` amounts, and a fee that is a number.
    let event = &uniswap_v4::SWAP;
    let log = event_log_of(
        event,
        0,
        &[
            id.clone(),
            topic(0x44),
            signed(i128::MIN),
            signed(i128::MAX),
            word(79_228_162_514_264_337_593_543_950_336),
            word(1),
            signed(-1),
            word(3000),
        ],
    );
    let (rows, _) = derived(event, &[log]);
    let row = |column: &str| cell(&rows, column, 0);
    assert_eq!(row("amount0"), i128::MIN.to_string());
    assert_eq!(row("amount1"), i128::MAX.to_string());
    assert_eq!(row("sqrt_price_x96"), "79228162514264337593543950336");
    assert_eq!(row("tick"), "-1");
    assert_eq!(row("fee"), "3000");
}

/// A V1 event has every parameter indexed: its data is empty, which the raw
/// lake holds as NULL.
#[test]
fn an_event_without_data_is_a_row_when_its_data_is_empty() {
    let event = &uniswap_v1::TOKEN_PURCHASE;
    let log = event_log_of(event, 0, &[topic(0x01), word(5), bytes(0xff, 32)]);
    assert_eq!(log.data, None);
    for data in [None, Some("0x".to_owned())] {
        let (rows, counters) = derived(event, &[log.clone().data(data)]);
        assert_eq!(counters.rows, 1);
        assert_eq!(cell(&rows, "buyer", 0), address(0x01));
        assert_eq!(cell(&rows, "eth_sold", 0), "5");
        assert_eq!(cell(&rows, "tokens_bought", 0), U256_MAX);
    }
    assert_eq!(
        rejected(event, log.clone().data(Some(word(0)))),
        Some("data_length")
    );
    assert_eq!(
        rejected(event, log.data(Some("0x00".to_owned()))),
        Some("data_length")
    );
}

#[test]
fn only_the_logs_of_a_succeeded_transaction_are_rows() {
    let event = &uniswap_v2::SYNC;
    let transactions = Txs::default()
        .with(100, 0, &address(0xa0), &address(0xb0), "SUCCEEDED", 1)
        .with(100, 1, &address(0xa1), &address(0xb1), "FAILED", 2)
        .with(100, 2, &address(0xa2), &address(0xb2), "REVERTED", 3)
        .with(100, 3, &address(0xa3), &address(0xb3), "UNKNOWN", 4)
        .with(100, 4, &address(0xa4), &address(0xb4), "succeeded", 5);
    let rows: Vec<Log> = (0..5)
        .map(|tx| event_log(event, 0, 0x11, 1).of(100, tx, tx))
        .collect();
    let (derived, counters) = derive(table(event), &logs(&rows), &transactions).unwrap();
    assert_eq!((counters.candidates, counters.rows), (5, 1));
    assert_eq!(counters.rejected("tx_status"), 4);
    assert_eq!(cells(&derived, "tx_index"), ["0"]);
    assert_eq!(cells(&derived, "tx_from"), [address(0xa0)]);
}

#[test]
fn a_log_with_another_number_of_topics_is_another_event() {
    // Two indexed parameters: three topics.
    let event = &uniswap_v3::SWAP;
    let base = || event_log(event, 0, 0x11, 0x11);
    assert_eq!(rejected(event, base()), None);
    assert_eq!(
        rejected(event, base().topic(3, Some(topic(0x33)))),
        Some("topics")
    );
    assert_eq!(rejected(event, base().topic(2, None)), Some("topics"));
    assert_eq!(
        rejected(event, base().topic(1, None).topic(2, None)),
        Some("topics")
    );
    // A hole is not a topic count either.
    assert_eq!(
        rejected(event, base().topic(1, None).topic(3, Some(topic(0x33)))),
        Some("topics")
    );

    // None indexed: the signature alone.
    let event = &uniswap_v2::SYNC;
    let base = || event_log(event, 0, 0x11, 0x11);
    assert_eq!(rejected(event, base()), None);
    for at in 1..=3 {
        assert_eq!(
            rejected(event, base().topic(at, Some(topic(0x33)))),
            Some("topics"),
            "topic{at}"
        );
    }

    // Three indexed: all four.
    let event = &uniswap_v1::ADD_LIQUIDITY;
    let base = || event_log(event, 0, 0x11, 0x11);
    assert_eq!(rejected(event, base()), None);
    for at in 1..=3 {
        assert_eq!(
            rejected(event, base().topic(at, None)),
            Some("topics"),
            "topic{at}"
        );
    }
}

#[test]
fn an_emitter_a_topic_or_data_of_another_length_is_no_row() {
    let event = &uniswap_v3::POOL_CREATED;
    let base = || event_log(event, 0, 0x11, 0x11);
    assert_eq!(rejected(event, base()), None);
    for len in [0, 19, 21, 32] {
        assert_eq!(
            rejected(event, base().address(bytes(0xcc, len))),
            Some("address_length"),
            "{len} bytes"
        );
    }
    for at in 1..=3 {
        for len in [0, 20, 31, 33] {
            assert_eq!(
                rejected(event, base().topic(at, Some(bytes(0x00, len)))),
                Some("topic_length"),
                "topic{at} of {len} bytes"
            );
        }
    }
    // Two words of data: `int24 tickSpacing` and `address pool`.
    assert_eq!(event.head_bytes(), 64);
    for len in [0, 32, 63, 65, 96] {
        assert_eq!(
            rejected(event, base().data(Some(bytes(0x00, len)))),
            Some("data_length"),
            "{len} bytes"
        );
    }
    assert_eq!(rejected(event, base().data(None)), Some("data_length"));
}

/// The rules reject in their order: a log wrong in every way is counted
/// under the first.
#[test]
fn a_candidate_is_counted_under_the_first_rule_that_rejects_it() {
    let event = &uniswap_v3::POOL_CREATED;
    let failed = Txs::default().with(100, 0, &address(0xa0), &address(0xb0), "FAILED", 1);
    // Wrong in every way, later rules first: the encoding, the data, a
    // topic's length, the emitter, the topics.
    let mut words = event_words(event, 0x11, 0x11);
    words[0] = bytes(0x11, 32);
    let encoding = event_log_of(event, 0, &words);
    let data = encoding.clone().data(Some(bytes(0x00, 63)));
    let topic_length = data.clone().topic(2, Some(bytes(0x00, 31)));
    let emitter = topic_length.clone().address(bytes(0xcc, 19));
    let topics = emitter.clone().topic(3, None);
    for (log, reason) in [
        (encoding, "encoding"),
        (data, "data_length"),
        (topic_length, "topic_length"),
        (emitter, "address_length"),
        (topics.clone(), "topics"),
    ] {
        assert_eq!(rejected(event, log), Some(reason));
    }
    let (_, counters) = derive(table(event), &logs(&[topics]), &failed).unwrap();
    assert_eq!(counters.rejected("tx_status"), 1);
    assert_eq!(counters.rejected_total(), 1);
}

#[test]
fn a_word_that_is_not_the_encoding_of_its_type_is_no_row() {
    // An address under a byte that is not zero, indexed and not.
    let event = &uniswap_v3::MINT;
    for at in [0, 1] {
        let mut words = event_words(event, 0x11, 0x11);
        words[at] = format!("0x01{}", &words[at][4..]);
        assert_eq!(
            rejected(event, event_log_of(event, 0, &words)),
            Some("encoding"),
            "parameter {at}"
        );
    }
    // A tick that is not sign-extended: -60 under zeros, 60 under ones.
    for tick in [
        format!("0x{}ffffc4", "00".repeat(29)),
        format!("0x{}00003c", "ff".repeat(29)),
    ] {
        let mut words = event_words(event, 0x11, 0x11);
        words[2] = tick;
        assert_eq!(
            rejected(event, event_log_of(event, 0, &words)),
            Some("encoding")
        );
    }
    // A `uint128` of 2^128, and a `uint112` of 2^112.
    let mut words = event_words(event, 0x11, 0x11);
    words[4] = format!("0x{}01{}", "00".repeat(15), "00".repeat(16));
    assert_eq!(
        rejected(event, event_log_of(event, 0, &words)),
        Some("encoding")
    );
    let event = &uniswap_v2::SYNC;
    let over = format!("0x{}01{}", "00".repeat(17), "00".repeat(14));
    let max = format!("0x{}{}", "00".repeat(18), "ff".repeat(14));
    assert_eq!(
        rejected(event, event_log_of(event, 0, &[max.clone(), over])),
        Some("encoding")
    );
    let (rows, _) = derived(event, &[event_log_of(event, 0, &[max.clone(), max])]);
    assert_eq!(
        cell(&rows, "reserve0", 0),
        "5192296858534827628530496329220095"
    );
    // A `uint256` and a `bytes32` take any word.
    let event = &uniswap_v4::DONATE;
    let words = [
        bytes(0xff, 32),
        topic(0x01),
        bytes(0xff, 32),
        bytes(0x80, 32),
    ];
    assert_eq!(rejected(event, event_log_of(event, 0, &words)), None);
    // A row is all of its values or none: a candidate rejected at its fifth
    // parameter leaves nothing in the columns of the four before it.
    let event = &uniswap_v3::MINT;
    let mut bad = event_words(event, 0x11, 0x11);
    bad[4] = format!("0x01{}", &abi_word(AbiType::Uint(128), 0x11)[4..]);
    let good = event_log(event, 1, 0x22, 0x01);
    let (rows, counters) = derived(event, &[event_log_of(event, 0, &bad), good]);
    assert_eq!((counters.rows, rows.num_rows()), (1, 1));
    assert_eq!(counters.rejected("encoding"), 1);
    assert_eq!(cells(&rows, "sender"), [address(0x22)]);
    assert_eq!(cells(&rows, "owner"), [address(0x23)]);
    assert_eq!(cells(&rows, "log_index"), ["1"]);
}

/// Uppercase digits, which no lake holds, are read; what is written is
/// lowercase, and what is copied is copied.
#[test]
fn digits_of_either_case_are_read_and_bytes_are_written_in_lowercase() {
    let event = &uniswap_v3::POOL_CREATED;
    let mut log = event_log(event, 0, 0xab, 0x01);
    for value in log.topics[1..].iter_mut().chain([&mut log.data]) {
        *value = value
            .take()
            .map(|text| format!("0x{}", text[2..].to_uppercase()));
    }
    log.address = format!("0x{}", "CC".repeat(20));
    let (rows, counters) = derived(event, &[log]);
    assert_eq!(counters.rows, 1);
    assert_eq!(cell(&rows, "token0", 0), address(0xab));
    assert_eq!(cell(&rows, "token1", 0), address(0xac));
    assert_eq!(cell(&rows, "pool", 0), address(0xaf));
    // Copied as the lake holds it.
    assert_eq!(
        cell(&rows, "contract_address", 0),
        format!("0x{}", "CC".repeat(20))
    );
    // `topic0` is compared as text: in uppercase it is another event.
    let mut shouting = event_log(event, 0, 0x11, 0x11);
    shouting.topics[0] = Some(format!("0x{}", event.topic0[2..].to_uppercase()));
    let (_, counters) = derived(event, &[shouting]);
    assert_eq!(counters.candidates, 0);
}

#[test]
fn a_candidate_without_its_transaction_fails_the_date() {
    let event = &uniswap_v2::SWAP;
    let log = event_log(event, 0, 0x11, 0x11).of(100, 7, 3);
    let error = derive(table(event), &logs(&[log]), &Txs::one()).unwrap_err();
    assert_eq!(
        error,
        DecodeError::MissingTransaction {
            row: RowRef {
                table: "logs",
                block_num: Some(100),
                key: vec![("block_index", Some(3))],
            },
            tx_index: 7,
        }
    );
    // A log of another event needs no transaction.
    let other = event_log(event, 0, 0x11, 0x11)
        .of(100, 7, 3)
        .topic(0, Some(bytes(0xee, 32)));
    let (rows, counters) = derived(event, &[other]);
    assert_eq!((rows.num_rows(), counters.candidates), (0, 0));
}

/// Text that is not hex means the source is not an EVM lake: the date fails
/// once a rule reads the value, and not for a candidate an earlier rule
/// rejected.
#[test]
fn a_value_that_is_not_hex_fails_the_date_once_a_rule_reads_it() {
    let event = &uniswap_v3::POOL_CREATED;
    let base = || event_log(event, 0, 0x11, 0x11);
    let bad = "0xzz".to_owned();
    for (log, column) in [
        (base().address(bad.clone()), "address"),
        (base().topic(1, Some(bad.clone())), "topic1"),
        (base().topic(2, Some(bad.clone())), "topic2"),
        (base().topic(3, Some(bad.clone())), "topic3"),
        (base().data(Some(bad.clone())), "data"),
    ] {
        let error = derive(table(event), &logs(&[log]), &Txs::one()).unwrap_err();
        match error {
            DecodeError::Hex {
                column: found,
                problem,
                value,
                ..
            } => {
                assert_eq!(found, column);
                assert_eq!(problem, HexError::Digit(2));
                assert_eq!(value, "0xzz");
            }
            other => panic!("{column}: {other}"),
        }
    }
    // Rejected for its topics before its data was read.
    let early = base().topic(3, None).data(Some(bad.clone()));
    assert_eq!(rejected(event, early), Some("topics"));
    // And for its emitter's length before a topic was.
    let early = base().address(bytes(0xcc, 19)).topic(1, Some(bad));
    assert_eq!(rejected(event, early), Some("address_length"));
}

#[test]
fn a_null_in_a_column_the_lake_declares_not_null_fails_the_date() {
    let event = &uniswap_v2::SYNC;
    let batch = logs(&[event_log(event, 0, 0x11, 0x11)]);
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
        let error = derive(table(event), &with_null(&batch, column, 0), &Txs::one()).unwrap_err();
        assert!(
            matches!(&error, DecodeError::Null { column: found, .. } if *found == column),
            "{column}: {error}"
        );
    }
    // `data` and the topics are nullable: a NULL is a length, not an error.
    let (_, counters) = derive(table(event), &with_null(&batch, "data", 0), &Txs::one()).unwrap();
    assert_eq!(counters.rejected("data_length"), 1);
}

/// The rules apply the pushed-down condition themselves, and keep nothing
/// between batches.
#[test]
fn the_rows_are_the_same_with_and_without_the_pushdown_and_however_cut() {
    for spec in protocols() {
        let Derivation::Event(event) = spec.derivation else {
            panic!("{}: not an event's table", spec.name);
        };
        let mut rows = Vec::new();
        for (index, other) in protocols::events().iter().enumerate() {
            rows.push(event_log(other, index as i64, 0x11, 0x03));
        }
        rows.push(event_log(event, 60, 0x21, 0x05));
        let batch = logs(&rows);
        let whole = derive(spec, &batch, &Txs::one()).unwrap();
        assert_eq!(whole.1.rows, 2, "{}", spec.name);
        assert_eq!(whole.1.candidates, 2, "{}", spec.name);
        let filtered = pushed_down(spec, &batch);
        assert_eq!(filtered.num_rows(), 2, "{}", spec.name);
        assert_eq!(derive(spec, &filtered, &Txs::one()).unwrap(), whole);
        for size in [1, 2, 7] {
            let cut = derive_batches(spec, &split(&batch, size), &Txs::one()).unwrap();
            assert_eq!(cut, whole, "{}: batches of {size}", spec.name);
        }
    }
}

#[test]
fn a_signature_is_the_name_and_the_types_and_a_declaration_adds_the_rest() {
    let event = &uniswap_v3::SWAP;
    assert_eq!(
        event.signature(),
        "Swap(address,address,int256,int256,uint160,uint128,int24)"
    );
    assert_eq!(
        event.declaration(),
        "Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, \
         uint160 sqrtPriceX96, uint128 liquidity, int24 tick)"
    );
    assert_eq!((event.indexed(), event.head_bytes()), (2, 160));
    // An unnamed parameter has a type and no name.
    assert_eq!(
        uniswap_v2::PAIR_CREATED.declaration(),
        "PairCreated(address indexed token0, address indexed token1, address pair, uint256)"
    );
    let all = &uniswap_v1::NEW_EXCHANGE;
    assert_eq!((all.indexed(), all.head_bytes()), (2, 0));
}

/// What [`spec`] makes of an event: the table of the protocols tier, with
/// the log's columns, the parameters and the transaction's two.
#[test]
fn the_specification_of_an_event_is_its_table() {
    let event = &uniswap_v3::POOL_CREATED;
    let spec = spec(event);
    assert_eq!(spec.name, "uniswap_v3_factory_evt_pool_created");
    assert_eq!((spec.tier, spec.family), (Tier::Protocols, Family::Evm));
    assert_eq!(spec.decoder_version, event.decoder_version);
    assert_eq!(spec.key, ["block_num", "block_index"]);
    assert_eq!((spec.driver, spec.lookup), (LOGS, TRANSACTIONS));
    assert_eq!(
        spec.pushdown,
        [Predicate::Equals {
            column: "topic0",
            value: event.topic0
        }]
    );
    assert_eq!(spec.derivation, Derivation::Event(event));
    assert_eq!(spec.rejects, REJECTS);
    let shape: Vec<String> = spec.shape().iter().map(ColumnShape::to_string).collect();
    assert_eq!(
        shape,
        [
            "block_num long NOT NULL",
            "block_id string NOT NULL",
            "timestamp timestamp NOT NULL",
            "tx_hash string NOT NULL",
            "tx_index long NOT NULL",
            "log_index long NOT NULL",
            "block_index long NOT NULL",
            "ordinal long NOT NULL",
            "contract_address string NOT NULL",
            "token0 string NOT NULL",
            "token1 string NOT NULL",
            "fee long NOT NULL",
            "tick_spacing long NOT NULL",
            "pool string NOT NULL",
            "tx_from string NOT NULL",
            "tx_to string NOT NULL",
        ]
    );
    // Where each parameter's word is, and how its column is written.
    let column = |name: &str| spec.column(name).unwrap();
    assert_eq!(
        (column("token0").source, column("token0").form),
        ("logs.topic1", "hex")
    );
    assert_eq!(
        (column("token1").source, column("token1").form),
        ("logs.topic2", "hex")
    );
    assert_eq!(
        (column("fee").source, column("fee").form),
        ("logs.topic3", "uint24")
    );
    assert_eq!(
        (column("tick_spacing").source, column("tick_spacing").form),
        ("logs.data", "int24")
    );
    assert_eq!(
        (column("pool").source, column("pool").form),
        ("logs.data", "hex")
    );
    assert!(column("tick_spacing")
        .description
        .ends_with("The event's `int24 tickSpacing`: bytes 0 to 31 of `data`, the number."));
    assert!(column("pool").description.ends_with(
        "The event's `address pool`: bytes 32 to 63 of `data`, its last 20 bytes, as `0x` and \
         lowercase hex."
    ));
    assert!(column("fee")
        .description
        .ends_with("The event's `uint24 indexed fee`: `topic3`, the number."));
    assert_eq!(column("block_id").form, "hex");
    assert_eq!(column("block_num").form, "");
    assert!(spec.description.starts_with(
        "Uniswap V3 Factory `PoolCreated(address indexed token0, address indexed token1, uint24 \
         indexed fee, int24 tickSpacing, address pool)` events of successful transactions"
    ));
    // The unnamed parameter is described as one.
    let pair = super::spec(&uniswap_v2::PAIR_CREATED);
    assert!(pair
        .column("pair_count")
        .unwrap()
        .description
        .contains("The event's unnamed `uint256` parameter: bytes 32 to 63 of `data`"));
}

/// The documented rules name the event's own topics and data.
#[test]
fn the_documented_rules_say_how_many_topics_and_how_much_data() {
    let rule = |event: &'static Event, reason: &str| -> &'static str {
        let prefix = format!("`{reason}`: ");
        spec(event)
            .rules
            .iter()
            .find(|rule| rule.starts_with(&prefix))
            .copied()
            .unwrap_or_else(|| panic!("{}: no rule {reason}", event.table))
    };
    assert!(rule(&uniswap_v2::SYNC, "topics").contains("are NULL: the log has one topic"));
    assert!(rule(&uniswap_v2::MINT, "topics")
        .contains("`topic1` is set and `topic2` and `topic3` are NULL"));
    assert!(rule(&uniswap_v3::SWAP, "topics")
        .contains("`topic1` and `topic2` are set and `topic3` is NULL"));
    assert!(rule(&uniswap_v3::MINT, "topics").contains("`topic1`, `topic2` and `topic3` are set"));
    assert!(rule(&uniswap_v2::SYNC, "topic_length").contains("this event has none"));
    assert_eq!(
        rule(&uniswap_v2::MINT, "topic_length"),
        "`topic_length`: `topic1` is 32 bytes."
    );
    assert_eq!(
        rule(&uniswap_v3::SWAP, "topic_length"),
        "`topic_length`: `topic1` and `topic2` are 32 bytes each."
    );
    assert_eq!(
        rule(&uniswap_v3::MINT, "topic_length"),
        "`topic_length`: `topic1`, `topic2` and `topic3` are 32 bytes each."
    );
    assert!(rule(&uniswap_v1::NEW_EXCHANGE, "data_length").contains("`data` is empty"));
    assert!(rule(&uniswap_v3::SWAP, "data_length").contains("exactly 160 bytes"));
    assert!(rule(&uniswap_v3::SWAP, "data_length").contains("5 parameters that are not indexed"));
    let first = spec(&uniswap_v3::SWAP).rules[0];
    assert!(first.contains(uniswap_v3::SWAP.topic0));
    assert!(first.contains("`Swap(address,address,int256,int256,uint160,uint128,int24)`"));
}

#[test]
#[should_panic(expected = "4 indexed parameters")]
fn an_event_cannot_index_more_than_three_parameters() {
    static FOUR: Event = Event {
        table: "four_topics_evt_none",
        protocol: "None",
        contract: "None",
        name: "None",
        topic0: "0x00",
        decoder_version: 1,
        description: "No such event.",
        params: &[
            indexed("a", "a", AbiType::Address, "A."),
            indexed("b", "b", AbiType::Address, "B."),
            indexed("c", "c", AbiType::Address, "C."),
            indexed("d", "d", AbiType::Address, "D."),
        ],
    };
    spec(&FOUR);
}

/// A table is derived by its registered specification only.
#[test]
#[should_panic(expected = "is not registered")]
fn a_decoder_of_an_unregistered_event_is_a_defect() {
    static OTHER: Event = Event {
        table: "unregistered_evt_none",
        protocol: "None",
        contract: "None",
        name: "None",
        topic0: "0x00",
        decoder_version: 1,
        description: "No such event.",
        params: &[],
    };
    let _ = crate::tables::Decoder::new(&spec(&OTHER));
}

/// An ABI payload written independently of the registry and test encoder.
fn payload(event: &Event, words: &[u128]) -> Log {
    let data: String = words.iter().map(|word| format!("{word:064x}")).collect();
    event_log(event, 0, 1, 0).data(Some(format!("0x{data}")))
}

#[test]
fn indexed_flags_and_left_aligned_selectors_are_canonical() {
    let pool = &protocols::aerodrome::POOL_CREATED;
    let flag = |n| payload(pool, &[9, 30]).topic(3, Some(word(n)));
    let (rows, counters) = derived(pool, &[flag(0), flag(2), flag(1)]);
    assert_eq!(counters.rejected("encoding"), 1);
    assert_eq!(cells(&rows, "stable"), ["false", "true"]);
    assert_eq!(cells(&rows, "pool_count"), ["30", "30"]);

    let interaction = &protocols::cow::INTERACTION;
    let selector = format!("0xDEADBEEF{}", "00".repeat(28));
    let good = event_log_of(interaction, 0, &[topic(1), word(3), selector]);
    let wrong_end = payload(interaction, &[3, 0xdeadbeef]);
    let (rows, counters) = derived(interaction, &[wrong_end, good]);
    assert_eq!(counters.rejected("encoding"), 1);
    assert_eq!(cells(&rows, "selector"), ["0xdeadbeef"]);
}

#[test]
fn dynamic_bytes_preserve_length_and_leading_zeros_and_check_padding() {
    let event = &protocols::cow::PRE_SIGNATURE;
    let uid = format!("00{}", "AB".repeat(55));
    let data = format!("0x{:064x}{:064x}{:064x}{uid}{}", 64, 1, 56, "00".repeat(8));
    let good = event_log(event, 0, 1, 0).data(Some(data.clone()));
    let dirty = good
        .clone()
        .data(Some(format!("{}1", &data[..data.len() - 1])));
    let empty = payload(event, &[64, 0, 0]);
    let (rows, counters) = derived(event, &[dirty, good, empty]);
    assert_eq!(counters.rejected("encoding"), 1);
    assert_eq!(
        cells(&rows, "order_uid"),
        [format!("0x{}", uid.to_lowercase()), "0x".to_owned()]
    );
    assert_eq!(cells(&rows, "signed"), ["true", "false"]);
    for words in [
        &[64, 1, 33, 0][..],
        &[64, 1, u128::MAX],
        &[64, 1, 0, 0],
        &[64, 2, 0],
    ] {
        assert_eq!(rejected(event, payload(event, words)), Some("encoding"));
    }
}

#[test]
fn arrays_validate_each_tail_before_appending_any_element() {
    let event = &protocols::traderjoe::DEPOSITED_TO_BINS;
    let good = payload(event, &[64, 160, 2, 5, 42, 2, 12, 13]);
    let empty = payload(event, &[64, 96, 0, 0]);
    for invalid in [
        [0, 96, 0, 0],                   // pointer into head
        [65, 96, 0, 0],                  // unaligned
        [64, 64, 0, 0],                  // alias
        [64, 128, 0, 0],                 // gap
        [64, 96, 0, u128::MAX],          // length wider than usize
        [64, 96, 0, usize::MAX as u128], // multiplication would overflow
        [64, 96, 0, 1],                  // truncated tail
    ] {
        assert_eq!(rejected(event, payload(event, &invalid)), Some("encoding"));
    }
    assert_eq!(
        rejected(event, payload(event, &[64, 96, 0])),
        Some("data_length")
    );
    let overlap = payload(event, &[64, 128, 2, 3, 1, 4]);
    let (rows, counters) = derived(event, &[empty.clone(), overlap, good, empty]);
    assert_eq!(counters.rejected("encoding"), 1);
    assert_eq!(cells(&rows, "ids"), ["[]", "[5, 42]", "[]"]);
    assert_eq!(
        cell(&rows, "amounts", 1),
        format!("[{}, {}]", word(12), word(13))
    );

    let curve = &protocols::curve::POOL_ADD_LIQUIDITY;
    let (rows, _) = derived(curve, &[payload(curve, &[1, 2, 3, 4, 5, 6, 7, 8])]);
    assert_eq!(cell(&rows, "token_amounts", 0), "[1, 2, 3]");
    assert_eq!(cell(&rows, "fees", 0), "[4, 5, 6]");
    assert_eq!(cell(&rows, "invariant", 0), "7");
    assert_eq!(cell(&rows, "token_supply", 0), "8");
}

#[test]
fn a_bad_nested_field_never_leaks_into_the_next_pool_registration() {
    let event = &protocols::balancer::POOL_REGISTERED;
    // One offset, two scalars, three role addresses, eleven hook fields,
    // four liquidity flags, then a length and two four-word token records.
    let mut words = [0u128; 30];
    words[0] = 21 * 32;
    words[1..6].copy_from_slice(&[100, 101, 102, 103, 104]);
    words[16] = 105;
    words[20] = 1;
    words[21..].copy_from_slice(&[2, 11, 0, 12, 0, 13, 1, 14, 1]);
    let good = payload(event, &words);
    let mut logs = vec![good.clone()];
    for (at, invalid) in [(0, 32), (6, 2), (20, 2), (21, 3), (27, 256), (29, 2)] {
        let mut bad = words;
        bad[at] = invalid;
        logs.push(payload(event, &bad));
    }
    logs.push(good.clone());
    let (rows, counters) = derived(event, &logs);
    assert_eq!(counters.rejected("encoding"), 6);
    assert_eq!(rows, derived(event, &[good.clone(), good]).0);
    assert_eq!(cell(&rows, "pause_window_end_time", 0), "101");
    let tokens = cell(&rows, "token_config", 0);
    assert!(
        tokens.contains("token_type: 0") && tokens.contains("token_type: 1"),
        "{tokens}"
    );
}

mod ethereum;
