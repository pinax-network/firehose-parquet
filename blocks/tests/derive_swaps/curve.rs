use fireparq_derive::tables::protocols::curve::{
    CRYPTOSWAP_TOKEN_EXCHANGE as CRYPTO, POOL_TOKEN_EXCHANGE as STABLE,
};

use super::direct::assert_first_swap;
use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn curvefi_preserves_coin_order_per_pool_for_both_exchange_signatures() {
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    let mut blocks = ProtoChain::new(TRADED, 100, 1)
        .empty(102..=102)
        .blocks(100..=102);
    let stable = [topic(7), word(2), word(60), word(0), word(57)];
    let crypto = [topic(8), word(0), bytes(0xff, 32), word(2), word(19)];
    emit(
        &mut blocks[0],
        &[
            (0xa1, STABLE, &stable),
            (0xa2, CRYPTO, &crypto),
            // Negative, too large for usize, past the last coin and same coin.
            (
                0xa1,
                STABLE,
                &[topic(7), bytes(0xff, 32), word(60), word(0), word(57)],
            ),
            (
                0xa2,
                CRYPTO,
                &[topic(8), word(0), word(10), bytes(0xff, 32), word(9)],
            ),
            (
                0xa1,
                STABLE,
                &[topic(7), word(3), word(60), word(0), word(57)],
            ),
            (
                0xa2,
                CRYPTO,
                &[topic(8), word(1), word(10), word(1), word(9)],
            ),
            // This emitter has no reviewed coin list.
            (0xff, STABLE, &stable),
            // The stable table is read first. The earlier CryptoSwap log
            // for this pool must still supply the first observation.
            (0xa2, STABLE, &stable),
        ],
    );
    // Both pools trade a third asset the next day.
    emit(
        &mut blocks[1],
        &[
            (
                0xa1,
                STABLE,
                &[topic(9), word(1), word(31), word(2), word(27)],
            ),
            (
                0xa2,
                CRYPTO,
                &[topic(10), word(2), word(20), word(1), word(19)],
            ),
        ],
    );
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, [STABLE, CRYPTO]).await;
    for (event, count) in [(STABLE, 5), (CRYPTO, 3)] {
        let decoded = DerivedTable::open(&protocols, event.table).await;
        assert_eq!(decoded.records_of(TRADED), count);
    }

    let policy = dir.path().join("factories.json");
    let mut manifest = json!({
        "chain": "mainnet",
        "factories": [
            {"protocol": "curvefi", "address": address(0xa1), "from_block": 100,
             "coins": [address(0x33), address(0x11), address(0)]},
            {"protocol": "curvefi", "address": address(0xa2), "from_block": 100,
             "coins": [address(0x55), address(0x66), address(0x44)]}
        ]
    });
    let mut incomplete = manifest.clone();
    incomplete["factories"][0]
        .as_object_mut()
        .unwrap()
        .remove("coins")
        .unwrap();
    std::fs::write(&policy, incomplete.to_string()).unwrap();
    assert_refused(&dir, TRADED).await;
    assert!(!DerivedTable::exists(&protocols, "swaps").await);
    assert!(!DerivedTable::exists(&protocols, "pools").await);
    assert!(!DerivedTable::exists(&protocols, "curvefi_pools").await);

    std::fs::write(&policy, manifest.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    let pools = DerivedTable::open(&protocols, "curvefi_pools")
        .await
        .rows()
        .await;
    assert_eq!(pools.len(), 2);
    derive(&dir, NEXT).await.assert_ok();
    let registry = DerivedTable::open(&protocols, "curvefi_pools").await;
    assert_eq!(registry.rows().await, pools);
    let combined = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(combined.schema, registry.schema);
    assert_eq!(combined.rows().await, pools);
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let rows = swaps.rows_of(TRADED).await;
    assert_eq!(rows.len(), 3);
    for (index, pool, buyer, input, sold, output, bought) in [
        (0, 0xa1, 7, 0, "60", 0x33, "57"),
        (1, 0xa2, 8, 0x55, U256_MAX, 0x44, "19"),
    ] {
        let row = rows.one(&[("block_index", json!(index))]);
        assert_eq!(row["protocol"], "curvefi");
        assert_eq!(
            row["version"],
            if index == 0 { "pool" } else { "cryptoswap" }
        );
        assert_eq!(row["execution_type"], "pool");
        assert_eq!(row["factory"], address(pool));
        assert_eq!(row["pool"], address(pool));
        assert_eq!(row["user"], address(buyer));
        assert_eq!(row["input_token"], address(input));
        assert_eq!(row["input_amount"], sold);
        assert_eq!(row["output_token"], address(output));
        assert_eq!(row["output_amount"], bought);
        let entry = pools.one(&[("pool", json!(address(pool)))]);
        assert_first_swap(
            &entry,
            &row,
            "manifest",
            &manifest["factories"][index]["coins"],
        );
    }
    let next = swaps.rows_of(NEXT).await;
    assert_eq!(next.len(), 2);
    let stable = next.one(&[("pool", json!(address(0xa1)))]);
    assert_eq!(stable["input_token"], address(0x11));
    assert_eq!(stable["output_token"], address(0));
    let crypto = next.one(&[("pool", json!(address(0xa2)))]);
    assert_eq!(crypto["input_token"], address(0x44));
    assert_eq!(crypto["output_token"], address(0x66));

    // Join the next day's swaps to the original evidence using only the
    // two combined tables. DuckDB indexes list elements starting at one.
    if let Some(db) = common::DuckDb::open(dir.path()) {
        let data = db.query(
            "SELECT 'curve' AS q, typeof(p.assets) AS asset_type, p.assets,
                    p.assets[3] AS third_token, p.created_at, p.creation_tx_hash,
                    p.initiator, p.evidence, p.block_num AS observed, s.output_token
             FROM delta_scan('./protocols/swaps') AS s
             JOIN delta_scan('./protocols/pools') AS p USING (chain, protocol, factory, pool)
             WHERE s.protocol = 'curvefi' AND s.execution_type = 'pool'
               AND s.date = DATE '2026-09-22'
             ORDER BY s.pool",
        );
        let queried = &data["curve"];
        assert_eq!(queried.len(), 2);
        for (i, (row, trade)) in queried.iter().zip([stable, crypto]).enumerate() {
            let coins = &manifest["factories"][i]["coins"];
            assert_eq!(row["observed"], 100);
            assert_eq!(row["evidence"], "first_swap");
            assert_eq!(row["output_token"], trade["output_token"]);
            assert_eq!(row["asset_type"], "VARCHAR[]");
            assert_eq!(&row["assets"], coins);
            assert_eq!(row["third_token"], coins[2]);
            for alias in ["created_at", "creation_tx_hash", "initiator"] {
                assert_eq!(row.get(alias), Some(&serde_json::Value::Null));
            }
        }
    }

    // A reordered list changes the interpretation of already published rows.
    manifest["factories"][0]["coins"]
        .as_array_mut()
        .unwrap()
        .swap(0, 2);
    std::fs::write(&policy, manifest.to_string()).unwrap();
    assert_refused(&dir, NEXT).await;
    let after = DerivedTable::open(&protocols, "swaps").await;
    assert_eq!(after.version, swaps.version);
    let after = DerivedTable::open(&protocols, "curvefi_pools").await;
    assert_eq!(after.version, registry.version);
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.version,
        combined.version
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unichain_twocrypto_captures_both_missed_legs_and_preserves_first_creation() {
    use fireparq_derive::tables::protocols::curve::{
        CRYPTOSWAP_NG_TOKEN_EXCHANGE, TWOCRYPTO_POOL_DEPLOYED,
    };
    let proof: serde_json::Value =
        serde_json::from_str(include_str!("unichain_twocrypto.json")).unwrap();
    let logs = &proof["logs"];
    let origin = &proof["origins"];
    let birth = &logs["twocrypto_created"];
    // The original tx hashes, origins and logs are replayed in a short
    // synthetic chain. A conflicting later claim must not reorder the pair.
    let mut blocks = ProtoChain::new(CREATED, 100, 2)
        .empty(104..=104)
        .blocks(100..=104);
    super::ethereum::inject(&mut blocks[0], std::slice::from_ref(birth), origin);
    let mut conflict = birth.clone();
    let data = birth["data"].as_str().unwrap();
    let a = &proof["assets"][0].as_str().unwrap()[2..];
    let b = &proof["assets"][1].as_str().unwrap()[2..];
    assert!(data.contains(a) && data.contains(b));
    conflict["data"] = json!(data.replace(a, "TEMP").replace(b, a).replace("TEMP", b));
    venues::inject(&mut blocks[1], &[conflict]);
    let trades = proof["executions"].as_array().unwrap();
    assert_eq!(trades.len(), 2);
    for (i, execution) in trades.iter().enumerate() {
        let event = &logs[execution["log"].as_str().unwrap()];
        super::ethereum::inject(&mut blocks[2 + i], std::slice::from_ref(event), origin);
    }
    let dir = Scratch::new();
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("unichain"),
    )
    .await;
    decode(
        &dir,
        [TWOCRYPTO_POOL_DEPLOYED, CRYPTOSWAP_NG_TOKEN_EXCHANGE],
    )
    .await;
    let policy = json!({"chain":"unichain","factories":[{"protocol":proof["protocol"],"role":proof["role"],"address":proof["factory"],"from_block":100}]});
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
    let run = derive(&dir, TRADED).await;
    run.assert_ok();
    let root = dir.root("protocols");
    let pools = DerivedTable::open(&root, "pools")
        .await
        .rows_of(CREATED)
        .await;
    assert_eq!(pools.len(), 1);
    let pool = pools.one(&[("pool", proof["pool"].clone())]);
    assert_eq!(pool["assets"], proof["assets"]);
    assert_eq!(pool["creation_tx_hash"], birth["transactionHash"]);
    let rows = DerivedTable::open(&root, "swaps")
        .await
        .rows_of(TRADED)
        .await;
    assert_eq!(rows.len(), 2);
    for expected in trades {
        let event = &logs[expected["log"].as_str().unwrap()];
        let swap = rows.one(&[("tx_hash", event["transactionHash"].clone())]);
        for field in ["protocol", "pool", "factory"] {
            assert_eq!(swap[field], pool[field]);
        }
        for field in [
            "input_token",
            "output_token",
            "input_amount",
            "output_amount",
        ] {
            assert_eq!(swap[field], expected[field]);
        }
    }
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("swaps")["state"], "unchanged");
}
