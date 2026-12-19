//! Direct adapters read trusted emitters without a pool creation history.

use super::*;
use fireparq_derive::tables::protocols::{balancer, bancor, cow, dodo, woofi};
use fireparq_derive::tables::testing::event_words;

#[tokio::test(flavor = "multi_thread")]
async fn direct_swaps_require_an_active_emitter_and_keep_the_reported_amounts() {
    // The CoW order UID is a dynamic bytes field. The helper supplies the
    // length and padding for a 56-byte UID. Keep fees distinct from amounts.
    let uid = event_words(&cow::TRADE, 56, 0).pop().unwrap();
    let events: [(u8, Event, &[String]); 5] = [
        (
            0xf1,
            cow::TRADE,
            &[
                topic(1),
                topic(0x11),
                topic(0x22),
                bytes(0xff, 32),
                word(101),
                word(3),
                uid,
            ],
        ),
        (
            0xf2,
            dodo::ORDER_HISTORY,
            &[topic(0x33), topic(0x22), topic(2), word(202), word(102)],
        ),
        (
            0xf3,
            woofi::WOO_SWAP,
            &[
                topic(0x33),
                topic(0x44),
                word(203),
                word(103),
                topic(3),
                topic(0x71),
                topic(0x72),
                word(900),
                word(4),
            ],
        ),
        (
            0xf4,
            balancer::SWAP,
            &[
                topic(0xa4),
                topic(0x55),
                topic(0x44),
                word(204),
                word(104),
                word(10_000_000_000_000_000),
                word(2),
            ],
        ),
        (
            0xf5,
            bancor::CONVERSION,
            // A signed conversion fee of -1 must not change either amount.
            &[
                topic(0x55),
                topic(0x66),
                topic(5),
                word(205),
                word(105),
                bytes(0xff, 32),
            ],
        ),
    ];
    let mut blocks = ProtoChain::new(TRADED, 100, 4)
        .empty(104..=104)
        .blocks(100..=104);
    emit(&mut blocks[0], &events); // Before activation.
    emit(&mut blocks[1], &events); // At activation, inclusive.
    let forged = events.map(|(_, event, words)| (0xff, event, words));
    emit(&mut blocks[2], &forged);
    emit(
        &mut blocks[3],
        &[(
            0xf2,
            dodo::ORDER_HISTORY,
            &[topic(0x33), topic(0x22), topic(2), word(202), word(0)],
        )],
    );

    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, events.map(|(_, event, _)| event)).await;
    let factories = json!({
        "chain": "mainnet",
        "factories": [
            {"protocol": "cow", "address": address(0xf1), "from_block": 101},
            {"protocol": "dodo", "address": address(0xf2), "from_block": 101},
            {"protocol": "woofi", "address": address(0xf3), "from_block": 101},
            {"protocol": "balancer", "address": address(0xf4), "from_block": 101},
            {"protocol": "bancor", "address": address(0xf5), "from_block": 101}
        ]
    });
    std::fs::write(dir.path().join("factories.json"), factories.to_string()).unwrap();
    let run = derive(&dir, TRADED).await;
    run.assert_ok();
    let swaps = DerivedTable::open(&protocols, "evm_swaps").await;
    let rows = swaps.rows().await;
    assert_eq!(rows.len(), 5);
    let expected = [
        ("cow", "order", address(1), 0x11, U256_MAX, 0x22, "101"),
        ("dodo", "route", address(2), 0x33, "202", 0x22, "102"),
        ("woofi", "pool", address(3), 0x33, "203", 0x44, "103"),
        (
            "balancer",
            "pool",
            chain::sender(101, 0),
            0x55,
            "204",
            0x44,
            "104",
        ),
        ("bancor", "pool", address(5), 0x55, "205", 0x66, "105"),
    ];
    for (index, (protocol, execution, user, sold, input, bought, output)) in
        expected.into_iter().enumerate()
    {
        let (emitter, event, _) = events[index];
        // The source decoded the forged and preactivation events as well.
        let source = DerivedTable::open(&protocols, event.table).await;
        assert_eq!(
            source.rows().await.len(),
            if protocol == "dodo" { 4 } else { 3 }
        );
        assert!(!DerivedTable::exists(&protocols, &format!("{protocol}_pools")).await);
        let row = rows.one(&[("protocol", json!(protocol))]);
        assert_eq!(row["block_num"], 101);
        assert_eq!(row["block_index"], index);
        assert_eq!(row["tx_hash"], chain::tx_hash(101, 0));
        assert_eq!(row["project"], protocol);
        assert_eq!(
            row["version"],
            ["gpv2", "2", "2", "3", "standard_pool_converter"][index]
        );
        assert_eq!(row["execution_type"], execution);
        assert_eq!(row["contract_address"], address(emitter));
        assert_eq!(row["factory"], address(emitter));
        assert_eq!(row["factory_role"], "emitter");
        let pool = if protocol == "balancer" {
            0xa4
        } else {
            emitter
        };
        assert_eq!(row["pool"], address(pool));
        assert_eq!(row["user"], user);
        assert_eq!(row["input_token"], address(sold));
        assert_eq!(row["input_amount"], input);
        assert_eq!(row["output_token"], address(bought));
        assert_eq!(row["output_amount"], output);
    }
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("evm_swaps")["state"], "unchanged");
    let reloaded = DerivedTable::open(&protocols, "evm_swaps").await;
    assert_eq!(reloaded.version, swaps.version);
}

#[tokio::test(flavor = "multi_thread")]
async fn distinguish_a_route_from_the_pool_execution_it_reports() {
    let route = [topic(0x11), topic(0x22), topic(7), word(19), word(8)];
    let mut blocks = ProtoChain::new(TRADED, 100, 1)
        .empty(101..=101)
        .blocks(100..=101);
    emit(
        &mut blocks[0],
        &[
            (
                0xf2,
                v2::PAIR_CREATED,
                &[topic(0x11), topic(0x22), topic(0xa2), word(1)],
            ),
            (
                0xa2,
                v2::SWAP,
                &[topic(0xd0), word(19), word(0), word(0), word(8), topic(7)],
            ),
            (0xd0, dodo::ORDER_HISTORY, &route),
            // An approved V2 factory has no authority to report DODO routes.
            (0xf2, dodo::ORDER_HISTORY, &route),
        ],
    );
    let dir = Scratch::new();
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, [v2::PAIR_CREATED, v2::SWAP, dodo::ORDER_HISTORY]).await;
    let factories = json!({
        "chain": "mainnet",
        "factories": [
            {"protocol": "uniswap_v2", "address": address(0xf2), "from_block": 100},
            {"protocol": "dodo", "address": address(0xd0), "from_block": 100}
        ]
    });
    std::fs::write(dir.path().join("factories.json"), factories.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    let protocols = dir.root("protocols");
    let rows = DerivedTable::open(&protocols, "evm_swaps")
        .await
        .rows()
        .await;
    assert_eq!(rows.len(), 2);
    let pool = rows.one(&[("execution_type", json!("pool"))]);
    let route = rows.one(&[("execution_type", json!("route"))]);
    assert_eq!(pool["protocol"], "uniswap_v2");
    assert_eq!(pool["block_index"], 1);
    assert_eq!(pool["user"], chain::sender(100, 0));
    assert_eq!(route["protocol"], "dodo");
    assert_eq!(route["block_index"], 2);
    assert_eq!(route["user"], address(7));
    for row in [pool, route] {
        assert_eq!(row["tx_hash"], chain::tx_hash(100, 0));
        assert_eq!(row["input_token"], address(0x11));
        assert_eq!(row["input_amount"], "19");
        assert_eq!(row["output_token"], address(0x22));
        assert_eq!(row["output_amount"], "8");
    }
}
