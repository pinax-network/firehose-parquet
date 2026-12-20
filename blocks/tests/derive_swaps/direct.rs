//! Direct adapters read trusted emitters without a pool creation history.

use super::*;
use fireparq_derive::tables::protocols::{balancer, bancor, cow, dodo, woofi};
use fireparq_derive::tables::testing::event_words;
use serde_json::Value;

/// An observed pool carries the log that established its existence. The
/// transaction's sender and time cannot establish who created it or when.
pub(super) fn assert_first_swap(pool: &Value, trade: &Value, source: &str, assets: &Value) {
    assert_eq!(trade["execution_type"], "pool");
    assert_eq!(pool["evidence"], "first_swap");
    for key in [
        "chain",
        "protocol",
        "version",
        "factory",
        "pool",
        "date",
        "block_num",
        "block_index",
        "timestamp",
        "tx_hash",
        "tx_from",
    ] {
        assert_eq!(pool.get(key), Some(&trade[key]), "{key}");
    }
    for key in ["created_at", "creation_tx_hash", "initiator"] {
        assert_eq!(pool.get(key), Some(&Value::Null), "{key}");
    }
    assert_eq!(pool["asset_source"], source);
    assert_eq!(&pool["assets"], assets);
}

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
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let rows = swaps.rows().await;
    assert_eq!(rows.len(), 5);
    let combined = DerivedTable::open(&protocols, "pools").await;
    let all_pools = combined.rows().await;
    assert_eq!(all_pools.len(), 3);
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

        let name = format!("{protocol}_pools");
        if execution == "pool" {
            let table = DerivedTable::open(&protocols, &name).await;
            assert_eq!(combined.schema, table.schema);
            let pools = table.rows().await;
            assert_eq!(pools.len(), 1);
            assert_eq!(all_pools.filter(|r| r["protocol"] == protocol), pools);
            assert_first_swap(&pools.object(0), &row, "unknown", &json!([]));
        } else {
            assert!(!DerivedTable::exists(&protocols, &name).await, "{name}");
        }
    }
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("swaps")["state"], "unchanged");
    let reloaded = DerivedTable::open(&protocols, "swaps").await;
    assert_eq!(reloaded.version, swaps.version);
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.version,
        combined.version
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reviewed_assets_filter_both_sides_and_first_swap_survives_new_pairs() {
    let woo = |sold, bought| {
        [
            topic(sold),
            topic(bought),
            word(12),
            word(8),
            topic(1),
            topic(2),
            topic(3),
            word(90),
            word(1),
        ]
    };
    let vault = |pool, sold, bought| {
        [
            topic(pool),
            topic(sold),
            topic(bought),
            word(14),
            word(9),
            word(1),
            word(1),
        ]
    };
    let mut blocks = ProtoChain::new(TRADED, 100, 1)
        .empty(102..=102)
        .blocks(100..=102);
    emit(
        &mut blocks[0],
        &[
            // An unknown input must not establish the pool's first sighting.
            (0xf3, woofi::WOO_SWAP, &woo(0xff, 0x22)),
            (0xf3, woofi::WOO_SWAP, &woo(0x11, 0x22)),
            (0xf3, woofi::WOO_SWAP, &woo(0x22, 0x11)),
            (0xf4, balancer::SWAP, &vault(0xa1, 0x11, 0x22)),
        ],
    );
    emit(
        &mut blocks[1],
        &[
            (0xf3, woofi::WOO_SWAP, &woo(0x33, 0x11)),
            (0xf3, woofi::WOO_SWAP, &woo(0x33, 0xff)),
            (0xf4, balancer::SWAP, &vault(0xa1, 0x33, 0x11)),
            // Same vault, distinct pool.
            (0xf4, balancer::SWAP, &vault(0xa2, 0x22, 0x33)),
        ],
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
    decode(&dir, [woofi::WOO_SWAP, balancer::SWAP]).await;
    let policy = json!({
        "chain": "mainnet",
        "factories": [
            {"protocol": "woofi", "address": address(0xf3), "from_block": 100,
             "assets": [address(0x33), address(0x11), address(0x22)]},
            {"protocol": "balancer", "address": address(0xf4), "from_block": 100}
        ]
    });
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    let original = DerivedTable::open(&protocols, "woofi_pools")
        .await
        .rows()
        .await;
    assert_eq!(original.len(), 1);
    let before = DerivedTable::open(&protocols, "pools").await.rows().await;
    assert_eq!(before.len(), 2);
    derive(&dir, NEXT).await.assert_ok();

    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let first = swaps.rows_of(TRADED).await;
    let next = swaps.rows_of(NEXT).await;
    assert_eq!(first.len(), 3);
    assert_eq!(next.len(), 3);
    let third_asset = next.one(&[("protocol", json!("woofi"))]);
    assert_eq!(third_asset["input_token"], address(0x33));
    assert_eq!(third_asset["output_token"], address(0x11));
    let woo_pools = DerivedTable::open(&protocols, "woofi_pools").await;
    assert_eq!(woo_pools.rows().await, original);
    assert_first_swap(
        &original.object(0),
        &first.one(&[("block_index", json!(1))]),
        "manifest",
        &policy["factories"][0]["assets"],
    );

    let pools = DerivedTable::open(&protocols, "balancer_pools")
        .await
        .rows()
        .await;
    assert_eq!(pools.len(), 2);
    let combined = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(combined.rows_of(TRADED).await, before);
    let all = combined.rows().await;
    assert_eq!(all.len(), 3);
    assert_eq!(all.filter(|r| r["protocol"] == "woofi"), original);
    assert_eq!(all.filter(|r| r["protocol"] == "balancer"), pools);
    for (pool, trades) in [(0xa1, &first), (0xa2, &next)] {
        let key = [("pool", json!(address(pool)))];
        assert_first_swap(&pools.one(&key), &trades.one(&key), "unknown", &json!([]));
    }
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
    let rows = DerivedTable::open(&protocols, "swaps").await.rows().await;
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
