use fireparq_derive::tables::protocols::curve::{
    CRYPTOSWAP_TOKEN_EXCHANGE as CRYPTO, POOL_TOKEN_EXCHANGE as STABLE,
};

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn curvefi_preserves_coin_order_per_pool_for_both_exchange_signatures() {
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    let mut blocks = ProtoChain::new(TRADED, 100, 1)
        .empty(101..=101)
        .blocks(100..=101);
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
    for (event, count) in [(STABLE, 4), (CRYPTO, 3)] {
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
    assert!(!DerivedTable::exists(&protocols, "evm_swaps").await);

    std::fs::write(&policy, manifest.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    let swaps = DerivedTable::open(&protocols, "evm_swaps").await;
    let rows = swaps.rows().await;
    assert_eq!(rows.len(), 2);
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
    }

    // A reordered list changes the interpretation of already published rows.
    manifest["factories"][0]["coins"]
        .as_array_mut()
        .unwrap()
        .swap(0, 2);
    std::fs::write(&policy, manifest.to_string()).unwrap();
    assert_refused(&dir, TRADED).await;
    let after = DerivedTable::open(&protocols, "evm_swaps").await;
    assert_eq!(after.version, swaps.version);
}
