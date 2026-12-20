//! Exercise registration and creation evidence through the decoded event
//! tables, then resolve another day of swaps from the persisted registries.

use super::*;
use fireparq_derive::tables::protocols::{balancer, bancor};

fn write_roles(dir: &Scratch, factories: serde_json::Value) {
    let policy = json!({"chain": "mainnet", "factories": factories});
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
}

fn tuple(words: impl IntoIterator<Item = String>) -> String {
    let mut data = String::from("0x");
    for value in words {
        data.push_str(&value[2..]);
    }
    data
}

fn registration(factory: u8, third_token: u8) -> [String; 8] {
    // Three TokenConfig records in vault order. Only the middle token
    // has a rate provider. None of the auxiliary addresses are assets.
    let config = tuple([
        word(3),
        tuple([topic(0x55), word(0), word(0), word(0)]),
        tuple([topic(0x11), word(1), topic(0x88), word(1)]),
        tuple([topic(third_token), word(0), word(0), word(0)]),
    ]);
    [
        topic(0xa1),
        topic(factory),
        config,
        word(10_000_000_000_000_000),
        word(1_900_000_000),
        tuple([topic(0x71), topic(0x72), topic(0x73)]),
        bytes(0, 11 * 32), // Ten hook flags and the hooks address.
        bytes(0, 4 * 32),  // LiquidityManagement.
    ]
}

fn vault_swap(input: u8, output: u8) -> [String; 7] {
    [
        topic(0xa1),
        topic(input),
        topic(output),
        word(200),
        word(125),
        word(10_000_000_000_000_000),
        word(2),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn balancer_requires_registration_in_the_reporting_vault_and_both_assets() {
    let source = ProtoChain::new(CREATED, 100, 1).empty(102..=102);
    let mut blocks = source.blocks(100..=102);
    let valid = vault_swap(0x33, 0x55);
    emit(
        &mut blocks[0],
        &[
            (0xff, balancer::POOL_REGISTERED, &registration(0xfe, 0x33)),
            (0xe1, balancer::SWAP, &valid), // Before the approved registration.
            (0xe1, balancer::POOL_REGISTERED, &registration(0xf1, 0x33)),
            (0xe2, balancer::SWAP, &valid), // Approved vault, but no such pool.
            (0xe1, balancer::SWAP, &vault_swap(0x88, 0x55)),
            (0xe1, balancer::SWAP, &vault_swap(0x33, 0x73)),
            (0xe1, balancer::SWAP, &valid),
        ],
    );
    emit(
        &mut blocks[1],
        &[
            (0xe1, balancer::SWAP, &vault_swap(0x11, 0x33)),
            (0xe1, balancer::SWAP, &vault_swap(0x11, 0x99)),
            (0xe2, balancer::SWAP, &valid),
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
    write_roles(
        &dir,
        json!([
            {"protocol": "balancer", "address": address(0xe1), "from_block": 100, "role": "vault"},
            {"protocol": "balancer", "address": address(0xe2), "from_block": 100, "role": "vault"}
        ]),
    );
    decode(&dir, [balancer::SWAP]).await;
    assert_refused(&dir, CREATED).await;
    assert!(!DerivedTable::exists(&protocols, "swaps").await);
    decode(&dir, [balancer::POOL_REGISTERED]).await;
    let events = DerivedTable::open(&protocols, balancer::POOL_REGISTERED.table).await;
    assert_eq!(events.records_of(CREATED), 2);

    for (date, block, index, input, output) in
        [(CREATED, 100, 6, 0x33, 0x55), (TRADED, 101, 0, 0x11, 0x33)]
    {
        derive(&dir, date).await.assert_ok();
        let rows = DerivedTable::open(&protocols, "swaps")
            .await
            .rows_of(date)
            .await;
        assert_eq!(rows.len(), 1);
        let swap = rows.object(0);
        assert_eq!(swap["block_index"], index);
        assert_eq!(swap["protocol"], "balancer");
        assert_eq!(swap["contract_address"], address(0xe1));
        assert_eq!(swap["pool"], address(0xa1));
        assert_eq!(swap["factory"], address(0xf1));
        assert_eq!(swap["factory_role"], "factory");
        assert_eq!(swap["user"], chain::sender(block, 0));
        assert_eq!(swap["input_token"], address(input));
        assert_eq!(swap["output_token"], address(output));
        assert_eq!(swap["input_amount"], "200");
        assert_eq!(swap["output_amount"], "125");
    }
    let pools = DerivedTable::open(&protocols, "balancer_pools")
        .await
        .rows()
        .await;
    assert_eq!(pools.len(), 1);
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.rows().await,
        pools
    );
    let pool = pools.object(0);
    assert_eq!(pool["block_index"], 2);
    assert_eq!(pool["timestamp"], source.seconds_of(100) * 1_000_000);
    assert_eq!(pool["tx_hash"], chain::tx_hash(100, 0));
    assert_eq!(pool["tx_from"], chain::sender(100, 0));
    assert_eq!(pool["contract_address"], address(0xe1));
    assert_eq!(pool["factory"], address(0xf1));
    assert_eq!(pool["pool"], address(0xa1));
    assert_eq!(pool["pool_creator"], address(0x73));
    assert_eq!(pool["fee"], "10000000000000000");
    assert_eq!(pool["evidence"], "registration");
    assert_eq!(pool["asset_source"], "registration");
    assert_eq!(
        pool["assets"],
        json!([address(0x55), address(0x11), address(0x33)])
    );
    for field in ["created_at", "creation_tx_hash", "initiator"] {
        assert_eq!(pool.get(field), Some(&serde_json::Value::Null), "{field}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn balancer_keeps_the_first_valid_registration_for_a_vault_and_pool() {
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(102..=102)
        .blocks(100..=102);
    let mut empty = registration(0xf1, 0x33);
    empty[2] = word(0); // A well-formed ABI array with zero token records.
    let repeated = registration(0xf1, 0x55);
    let valid = registration(0xf1, 0x33);
    let conflict = registration(0xf1, 0x99);
    emit(
        &mut blocks[0],
        &[
            (0xe1, balancer::POOL_REGISTERED, &empty),
            (0xe1, balancer::POOL_REGISTERED, &repeated),
            (0xe1, balancer::SWAP, &vault_swap(0x55, 0x11)),
            (0xe1, balancer::POOL_REGISTERED, &valid),
            (0xe1, balancer::POOL_REGISTERED, &conflict),
            (0xe1, balancer::SWAP, &vault_swap(0x55, 0x33)),
            (0xe1, balancer::SWAP, &vault_swap(0x55, 0x99)),
        ],
    );
    // A later claim must also leave the persisted list intact after reload.
    emit(
        &mut blocks[1],
        &[
            (0xe1, balancer::POOL_REGISTERED, &conflict),
            (0xe1, balancer::SWAP, &vault_swap(0x55, 0x33)),
            (0xe1, balancer::SWAP, &vault_swap(0x55, 0x99)),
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
    write_roles(
        &dir,
        json!([{"protocol": "balancer", "address": address(0xe1), "from_block": 100, "role": "vault"}]),
    );
    decode(&dir, [balancer::POOL_REGISTERED, balancer::SWAP]).await;
    let events = DerivedTable::open(&protocols, balancer::POOL_REGISTERED.table).await;
    assert_eq!(events.records_of(CREATED), 4);
    assert_eq!(events.records_of(TRADED), 1);
    for (date, index) in [(CREATED, 5), (TRADED, 1)] {
        let run = derive(&dir, date).await;
        run.assert_ok();
        let counts = &run.of("family")[0]["counts"];
        assert_eq!(counts["conflict"], 1);
        assert_eq!(
            counts["invalid_creation"],
            if date == CREATED { 2 } else { 0 }
        );
        let pools = DerivedTable::open(&protocols, "balancer_pools")
            .await
            .rows()
            .await;
        assert_eq!(pools.len(), 1);
        let combined = DerivedTable::open(&protocols, "pools").await;
        assert_eq!(combined.rows().await, pools);
        assert_eq!(combined.dates(), [CREATED]);
        let pool = pools.object(0);
        assert_eq!(pool["block_num"], 100);
        assert_eq!(pool["block_index"], 3);
        assert_eq!(
            pool["assets"],
            json!([address(0x55), address(0x11), address(0x33)])
        );
        let swaps = DerivedTable::open(&protocols, "swaps")
            .await
            .rows_of(date)
            .await;
        assert_eq!(swaps.len(), 1);
        let swap = swaps.object(0);
        assert_eq!(swap["block_index"], index);
        assert_eq!(swap["output_token"], address(0x33));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bancor_binds_each_converter_signature_to_its_approved_factory() {
    let source = ProtoChain::new(CREATED, 100, 1).empty(102..=102);
    let mut blocks = source.blocks(100..=102);
    let conversion = [
        topic(0x55),
        topic(0x66),
        topic(5),
        word(205),
        word(105),
        bytes(0xff, 32),
    ];
    emit(
        &mut blocks[0],
        &[
            (
                0xff,
                bancor::NEW_CONVERTER,
                &[word(3), topic(0xa1), topic(0xff)],
            ),
            // Each listed factory also emits the signature of the other generation.
            (
                0xf2,
                bancor::NEW_CONVERTER,
                &[word(3), topic(0xa3), topic(0x43)],
            ),
            (
                0xf1,
                bancor::LEGACY_NEW_CONVERTER,
                &[topic(0xa4), topic(0x44)],
            ),
            (0xa1, bancor::CONVERSION, &conversion),
            (0xa2, bancor::CONVERSION, &conversion),
            (
                0xf2,
                bancor::LEGACY_NEW_CONVERTER,
                &[topic(0xa2), topic(0x42)],
            ),
            (
                0xf1,
                bancor::NEW_CONVERTER,
                &[word(3), topic(0xa1), topic(0x41)],
            ),
            (0xa2, bancor::CONVERSION, &conversion),
            (0xa1, bancor::CONVERSION, &conversion),
            (0xa3, bancor::CONVERSION, &conversion),
            (0xa4, bancor::CONVERSION, &conversion),
            // Both factories now claim the other's converter. The legacy
            // table sorts first, but the modern log at 6 wins for 0xa1.
            (
                0xf2,
                bancor::LEGACY_NEW_CONVERTER,
                &[topic(0xa1), topic(0x91)],
            ),
            (
                0xf1,
                bancor::NEW_CONVERTER,
                &[word(3), topic(0xa2), topic(0x92)],
            ),
            // This repeats the losing claim and conflicts with the winner.
            (
                0xf2,
                bancor::LEGACY_NEW_CONVERTER,
                &[topic(0xa1), topic(0x91)],
            ),
            (
                0xf1,
                bancor::NEW_CONVERTER,
                &[word(3), topic(0xa1), topic(0x41)],
            ),
        ],
    );
    emit(
        &mut blocks[1],
        &[
            (0xa1, bancor::CONVERSION, &conversion),
            (0xa2, bancor::CONVERSION, &conversion),
            (0xf1, bancor::CONVERSION, &conversion), // Forged by the factory itself.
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
    write_roles(
        &dir,
        json!([
            {"protocol": "bancor", "address": address(0xf1), "from_block": 100, "role": "factory"},
            {"protocol": "bancor", "address": address(0xf2), "from_block": 100, "role": "legacy_factory"}
        ]),
    );
    decode(
        &dir,
        [
            bancor::NEW_CONVERTER,
            bancor::LEGACY_NEW_CONVERTER,
            bancor::CONVERSION,
        ],
    )
    .await;
    for (event, count) in [
        (bancor::NEW_CONVERTER, 5),
        (bancor::LEGACY_NEW_CONVERTER, 4),
        (bancor::CONVERSION, 6),
    ] {
        let decoded = DerivedTable::open(&protocols, event.table).await;
        assert_eq!(decoded.records_of(CREATED), count);
    }
    let created = derive(&dir, CREATED).await;
    created.assert_ok();
    let counts = &created.of("family")[0]["counts"];
    assert_eq!(counts["conflict"], 3);
    assert_eq!(counts["duplicate_creation"], 1);
    let original = DerivedTable::open(&protocols, "pools").await.rows().await;
    derive(&dir, TRADED).await.assert_ok();

    let pools = DerivedTable::open(&protocols, "bancor_pools")
        .await
        .rows()
        .await;
    let swaps = DerivedTable::open(&protocols, "swaps").await.rows().await;
    assert_eq!(pools.len(), 2);
    assert_eq!(original, pools);
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.rows().await,
        original
    );
    assert_eq!(swaps.len(), 4);
    for (converter, factory, owner, creation, first, second) in
        [(0xa1, 0xf1, 0x41, 6, 8, 0), (0xa2, 0xf2, 0x42, 5, 7, 1)]
    {
        let pool = pools.one(&[("pool", json!(address(converter)))]);
        assert_eq!(pool["block_index"], creation);
        assert_eq!(pool["contract_address"], address(factory));
        assert_eq!(pool["factory"], address(factory));
        assert_eq!(pool["owner"], address(owner));
        assert_eq!(pool["evidence"], "creation");
        assert_eq!(pool["assets"], json!([]));
        assert_eq!(pool["asset_source"], "unknown");
        assert_eq!(pool["created_at"], source.seconds_of(100) * 1_000_000);
        assert_eq!(pool["creation_tx_hash"], chain::tx_hash(100, 0));
        assert_eq!(pool["initiator"], chain::sender(100, 0));
        for (block, index) in [(100, first), (101, second)] {
            let swap = swaps.one(&[("block_num", json!(block)), ("block_index", json!(index))]);
            assert_eq!(swap["protocol"], "bancor");
            assert_eq!(swap["contract_address"], address(converter));
            assert_eq!(swap["pool"], address(converter));
            assert_eq!(swap["factory"], address(factory));
            assert_eq!(swap["factory_role"], "factory");
            assert_eq!(swap["user"], address(5));
            assert_eq!(swap["input_token"], address(0x55));
            assert_eq!(swap["output_token"], address(0x66));
            assert_eq!(swap["input_amount"], "205");
            assert_eq!(swap["output_amount"], "105");
        }
    }
}
