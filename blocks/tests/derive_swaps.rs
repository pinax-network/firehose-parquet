//! Build a local lake from a loopback Firehose, decode the receipt events,
//! then read the pool registries and individual swap legs through Delta.

#[path = "derive_swaps/combined.rs"]
mod combined;
mod common;
#[path = "derive_swaps/curve.rs"]
mod curve;
#[path = "derive_swaps/direct.rs"]
mod direct;
#[path = "derive_swaps/ethereum.rs"]
mod ethereum;
#[path = "derive_swaps/euler.rs"]
mod euler;
#[path = "derive_swaps/extra.rs"]
mod extra;
#[path = "derive_swaps/registrations.rs"]
mod registrations;
#[path = "derive_swaps/venues.rs"]
mod venues;

use common::derive::{
    build, chain, derive_job, Build, DerivedTable, ProtoChain, Run, Scratch, U256_MAX,
};
use firehose_protos::eth;
use fireparq_derive::tables::{
    event::Event,
    protocols::{
        aerodrome as aero, traderjoe as lb, uniswap_v1 as v1, uniswap_v2 as v2, uniswap_v3 as v3,
        uniswap_v4 as v4,
    },
    testing::{address, bytes, event_log_of, topic, word},
};
use serde_json::json;

const CREATED: &str = "2026-09-20";
const TRADED: &str = "2026-09-21";
const NEXT: &str = "2026-09-22";
const V2_V3: [Event; 4] = [v2::PAIR_CREATED, v2::SWAP, v3::POOL_CREATED, v3::SWAP];

/// Keep the first transaction's identity, receipt indices and ordinals. Its
/// call records the same logs, which must not yield a second copy of a swap.
fn emit(block: &mut eth::Block, events: &[(u8, Event, &[String])]) {
    block.transaction_traces.truncate(1);
    let tx = &mut block.transaction_traces[0];
    let logs = &mut tx.receipt.as_mut().unwrap().logs;
    logs.truncate(events.len());
    assert_eq!(logs.len(), events.len());
    for (log, (emitter, event, words)) in logs.iter_mut().zip(events) {
        let encoded = event_log_of(event, i64::from(log.index), words);
        let decode = |value: String| hex::decode(&value[2..]).unwrap().into();
        log.address = vec![*emitter; 20].into();
        log.topics = encoded.topics.into_iter().flatten().map(decode).collect();
        // V1 puts every argument in the topics.
        log.data = encoded.data.map(decode).unwrap_or_default();
    }
    tx.calls[0].logs.clone_from(logs);
}

fn fixture() -> Vec<eth::Block> {
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(103..=103)
        .blocks(100..=103);
    // An unlisted factory tries to claim the same pair with different tokens first.
    emit(
        &mut blocks[0],
        &[
            (
                0xff,
                v2::PAIR_CREATED,
                &[topic(0x44), topic(0x55), topic(0xa2), word(1)],
            ),
            (
                0xf2,
                v2::PAIR_CREATED,
                &[topic(0x11), topic(0x22), topic(0xa2), word(1)],
            ),
        ],
    );
    // V2 buys 23 units of token 0x22… with a full-width uint256.
    // V3 sells those 23 units for one unit of 0x08… (amount0 = -1).
    emit(
        &mut blocks[1],
        &[
            (
                0xf3,
                v3::POOL_CREATED,
                &[topic(0x08), topic(0x22), word(3000), word(60), topic(0xa3)],
            ),
            (
                0xa2,
                v2::SWAP,
                &[
                    topic(3),
                    bytes(0xff, 32),
                    word(0),
                    word(0),
                    word(23),
                    topic(4),
                ],
            ),
            (
                0xa3,
                v3::SWAP,
                &[
                    topic(3),
                    topic(4),
                    bytes(0xff, 32),
                    word(23),
                    word(1),
                    word(2),
                    word(0),
                ],
            ),
        ],
    );
    // A later date extends the V2 registry and trades on the newly added pool.
    emit(
        &mut blocks[2],
        &[
            (
                0xf2,
                v2::PAIR_CREATED,
                &[topic(0x11), topic(0x33), topic(0xa4), word(2)],
            ),
            (
                0xa4,
                v2::SWAP,
                &[topic(3), word(0), word(9), word(5), word(0), topic(4)],
            ),
        ],
    );
    blocks
}

async fn decode<const N: usize>(dir: &Scratch, events: [Event; N]) {
    let tables = events.map(|event| event.table).join(",");
    derive_job(
        "protocols",
        dir.path(),
        &dir.lake(),
        &dir.root("protocols"),
        &["--tables", &tables],
        &[],
    )
    .await
    .assert_ok();
}

fn factories(dir: &Scratch, chain: &str, deployments: &[(&str, u8)]) {
    let factories: Vec<_> = deployments
        .iter()
        .map(|&(protocol, emitter)| {
            json!({"protocol": protocol, "address": address(emitter), "from_block": 100})
        })
        .collect();
    let policy = json!({"chain": chain, "factories": factories});
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
}

/// All creation fixtures emit in the first transaction of the day's only
/// block. A later trade must never supply any of the creation aliases.
#[track_caller]
fn assert_creation(
    row: &serde_json::Value,
    date: &str,
    block: u64,
    index: u64,
    evidence: &str,
    assets: [String; 2],
) {
    let timestamp = ProtoChain::new(date, block, 1).seconds_of(block) * 1_000_000;
    assert_eq!(row["date"], date);
    assert_eq!(row["block_num"], block);
    assert_eq!(row["block_index"], index);
    assert_eq!(row["timestamp"], timestamp);
    assert_eq!(row["tx_hash"], chain::tx_hash(block, 0));
    assert_eq!(row["tx_from"], chain::sender(block, 0));
    assert_eq!(row["evidence"], evidence);
    assert_eq!(row["created_at"], row["timestamp"]);
    assert_eq!(row["creation_tx_hash"], row["tx_hash"]);
    assert_eq!(row["initiator"], row["tx_from"]);
    assert_eq!(row["asset_source"], evidence);
    assert_eq!(row["assets"], json!(assets));
    assert!(row.get("token0").is_none() && row.get("token1").is_none());
}

fn lb_trade(x_in: u128, y_in: u128, x_out: u128, y_out: u128) -> [String; 8] {
    // Liquidity Book places X in the low half of the ABI word, Y in the high half.
    [
        topic(3),
        topic(4),
        word(8_388_608),
        format!("0x{y_in:032x}{x_in:032x}"),
        format!("0x{y_out:032x}{x_out:032x}"),
        word(0),
        word(0),
        word(0),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn v1_purchases_and_lb_bins_keep_native_and_unsorted_token_order() {
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(103..=103)
        .blocks(100..=103);
    emit(
        &mut blocks[0],
        &[
            (0xf1, v1::NEW_EXCHANGE, &[topic(0x11), topic(0xa1)]),
            (
                0xf6,
                lb::LB_PAIR_CREATED,
                &[topic(0x99), topic(0x22), word(25), topic(0xa6), word(1)],
            ),
        ],
    );
    // Repeat on a second closed day to exercise the persisted registries.
    for block in &mut blocks[1..=2] {
        emit(
            block,
            &[
                (0xa1, v1::TOKEN_PURCHASE, &[topic(1), word(7), word(19)]),
                (0xa1, v1::ETH_PURCHASE, &[topic(2), word(11), word(3)]),
                (0xa6, lb::SWAP, &lb_trade(u128::MAX, 0, 0, 90)),
                (0xa6, lb::SWAP, &lb_trade(0, 80, 75, 0)),
                (0xa6, lb::SWAP, &lb_trade(1, 1, 75, 0)),
            ],
        );
    }
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(
        &dir,
        [
            v1::NEW_EXCHANGE,
            v1::TOKEN_PURCHASE,
            v1::ETH_PURCHASE,
            lb::LB_PAIR_CREATED,
            lb::SWAP,
        ],
    )
    .await;
    factories(
        &dir,
        "mainnet",
        &[("uniswap_v1", 0xf1), ("traderjoe", 0xf6)],
    );
    for (date, block) in [(TRADED, 101), (NEXT, 102)] {
        derive(&dir, date).await.assert_ok();
        let swaps = DerivedTable::open(&protocols, "swaps").await;
        let rows = swaps.rows_of(date).await;
        assert_eq!(rows.len(), 4, "skip ambiguous two-sided bin input");
        for (index, buyer, from, sold, to, bought) in
            [(0, 1, 0, "7", 0x11, "19"), (1, 2, 0x11, "11", 0, "3")]
        {
            let row = rows.one(&[("block_index", json!(index))]);
            assert_eq!(row["protocol"], "uniswap_v1");
            assert_eq!(row["version"], "1");
            assert_eq!(row["execution_type"], "pool");
            assert_eq!(row["factory"], address(0xf1));
            assert_eq!(row["pool"], address(0xa1));
            assert_eq!(row["sender"], address(buyer));
            assert_eq!(row["user"], chain::sender(block, 0));
            assert_eq!(row["input_token"], address(from));
            assert_eq!(row["input_amount"], sold);
            assert_eq!(row["output_token"], address(to));
            assert_eq!(row["output_amount"], bought);
        }
        for (index, from, sold, to, bought) in
            [(2, 0x99, u128::MAX, 0x22, "90"), (3, 0x22, 80, 0x99, "75")]
        {
            let row = rows.one(&[("block_index", json!(index))]);
            assert_eq!(row["protocol"], "traderjoe");
            assert_eq!(row["version"], "lb");
            assert_eq!(row["execution_type"], "pool");
            assert_eq!(row["factory"], address(0xf6));
            assert_eq!(row["pool"], address(0xa6));
            assert_eq!(row["user"], address(3));
            assert_eq!(row["input_token"], address(from));
            assert_eq!(row["input_amount"], sold.to_string());
            assert_eq!(row["output_token"], address(to));
            assert_eq!(row["output_amount"], bought);
        }
    }
    for (name, index, assets) in [
        ("uniswap_v1_pools", 0, [address(0), address(0x11)]),
        ("traderjoe_pools", 1, [address(0x99), address(0x22)]),
    ] {
        let pools = DerivedTable::open(&protocols, name).await.rows().await;
        assert_eq!(pools.len(), 1);
        assert_creation(&pools.object(0), CREATED, 100, index, "creation", assets);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_v3_and_kyber_events_are_attributed_once_by_approved_factory() {
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(103..=103)
        .blocks(100..=103);
    // The token pair, fee tier, creation ABI and swap ABI all match. Only
    // the emitting factory can distinguish the two deployments.
    let pool = |addr| [topic(0x11), topic(0x22), word(500), word(10), topic(addr)];
    emit(
        &mut blocks[0],
        &[
            (0xf3, v3::POOL_CREATED, &pool(0xa3)),
            (0xf7, v3::POOL_CREATED, &pool(0xa7)),
            (0xff, v3::POOL_CREATED, &pool(0xaf)),
        ],
    );
    for (block, amount0, amount1) in [
        (1, word(23), bytes(0xff, 32)),
        (2, bytes(0xff, 32), word(23)),
    ] {
        let trade = [
            topic(3),
            topic(4),
            amount0,
            amount1,
            word(1 << 96),
            word(2),
            word(0),
        ];
        emit(
            &mut blocks[block],
            &[
                (0xa3, v3::SWAP, &trade),
                (0xa7, v3::SWAP, &trade),
                (0xaf, v3::SWAP, &trade),
            ],
        );
    }
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, [v3::POOL_CREATED, v3::SWAP]).await;
    factories(
        &dir,
        "mainnet",
        &[("uniswap_v3", 0xf3), ("kyber_elastic", 0xf7)],
    );
    for (date, block, input, output) in [(TRADED, 101, 0x11, 0x22), (NEXT, 102, 0x22, 0x11)] {
        let run = derive(&dir, date).await;
        run.assert_ok();
        let coverage = run.of("coverage");
        assert_eq!(coverage.len(), 1);
        assert_eq!(coverage[0]["table"], v3::SWAP.table);
        assert_eq!(coverage[0]["candidates"], 3);
        assert_eq!(coverage[0]["accepted"], 2);
        assert_eq!(coverage[0]["excluded"], 1);
        let swaps = DerivedTable::open(&protocols, "swaps").await;
        let rows = swaps.rows_of(date).await;
        assert_eq!(rows.len(), 2, "each approved pool contributes one swap");
        for (index, protocol, version, factory, pool, user) in [
            (0, "uniswap_v3", "3", 0xf3, 0xa3, chain::sender(block, 0)),
            (1, "kyber_elastic", "elastic", 0xf7, 0xa7, address(3)),
        ] {
            let row = rows.one(&[("block_index", json!(index))]);
            assert_eq!(row["protocol"], protocol);
            assert_eq!(row["version"], version);
            assert_eq!(row["execution_type"], "pool");
            assert_eq!(row["factory"], address(factory));
            assert_eq!(row["factory_role"], "factory");
            assert_eq!(row["pool"], address(pool));
            assert_eq!(row["sender"], address(3));
            assert_eq!(row["user"], user);
            // Both Pool contracts collect the positive delta from the caller.
            assert_eq!(row["input_token"], address(input));
            assert_eq!(row["input_amount"], "23");
            assert_eq!(row["output_token"], address(output));
            assert_eq!(row["output_amount"], "1");
        }
    }
    for (name, pool, index) in [
        ("uniswap_v3_pools", 0xa3, 0),
        ("kyber_elastic_pools", 0xa7, 1),
    ] {
        let rows = DerivedTable::open(&protocols, name).await.rows().await;
        assert_eq!(rows.len(), 1);
        let row = rows.object(0);
        assert_eq!(row["pool"], address(pool));
        assert_creation(
            &row,
            CREATED,
            100,
            index,
            "creation",
            [address(0x11), address(0x22)],
        );
    }
}

fn manifest(dir: &Scratch, chain: &str, factory: u8) {
    factories(dir, chain, &[("uniswap_v2", factory), ("uniswap_v3", 0xf3)]);
}

async fn derive(dir: &Scratch, date: &str) -> Run {
    derive_job(
        "swaps",
        dir.path(),
        &dir.lake(),
        &dir.root("protocols"),
        &["--factories", "factories.json", "--date", date],
        &[],
    )
    .await
}

async fn assert_refused(dir: &Scratch, date: &str) {
    let refused = derive(dir, date).await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn swaps_resolve_prior_and_same_day_pools_and_replay_without_a_commit() {
    let dir = Scratch::new();
    let lake = dir.lake();
    let protocols = dir.root("protocols");
    let blocks = fixture();
    let how = Build::of_chain("mainnet");
    build(&lake, dir.path(), &blocks[..3], &how).await;
    decode(&dir, V2_V3).await;
    let pairs = DerivedTable::open(&protocols, v2::PAIR_CREATED.table).await;
    assert_eq!(
        pairs.rows_of(CREATED).await.len(),
        2,
        "both factory events decoded"
    );

    manifest(&dir, "base", 0xf2);
    assert_refused(&dir, TRADED).await;
    for name in ["swaps", "pools", "uniswap_v2_pools", "uniswap_v3_pools"] {
        assert!(!DerivedTable::exists(&protocols, name).await, "{name}");
    }
    manifest(&dir, "mainnet", 0xf2);
    derive(&dir, TRADED).await.assert_ok();

    let pools = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    let registry = pools.rows().await;
    assert_eq!(registry.len(), 1);
    let pair = registry.object(0);
    assert_eq!(pair["factory"], address(0xf2));
    assert_eq!(pair["pool"], address(0xa2));
    assert_creation(
        &pair,
        CREATED,
        100,
        1,
        "creation",
        [address(0x11), address(0x22)],
    );

    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let rows = swaps.rows().await;
    assert_eq!(rows.len(), 2);
    for row in rows.objects() {
        assert_eq!(row["date"], TRADED);
        assert_eq!(row["block_num"], 101);
        assert_eq!(row["block_id"], chain::block_hash(101));
        assert_eq!(row["tx_hash"], chain::tx_hash(101, 0));
        assert_eq!(row["user"], chain::sender(101, 0));
    }
    let first = rows.one(&[("block_index", json!(1))]);
    assert_eq!(first["protocol"], "uniswap_v2");
    assert_eq!(first["pool"], address(0xa2));
    assert_eq!(first["factory"], address(0xf2));
    assert_eq!(first["input_token"], address(0x11));
    assert_eq!(first["input_amount"], U256_MAX);
    assert_eq!(first["output_token"], address(0x22));
    assert_eq!(first["output_amount"], "23");
    let second = rows.one(&[("block_index", json!(2))]);
    assert_eq!(second["protocol"], "uniswap_v3");
    assert_eq!(second["pool"], address(0xa3));
    assert_eq!(second["factory"], address(0xf3));
    assert_eq!(second["input_token"], first["output_token"]);
    assert_eq!(second["input_amount"], first["output_amount"]);
    assert_eq!(second["output_token"], address(0x08));
    assert_eq!(second["output_amount"], "1");

    let v3_pools = DerivedTable::open(&protocols, "uniswap_v3_pools").await;
    let v3_registry = v3_pools.rows().await;
    assert_eq!(v3_registry.len(), 1);
    assert_creation(
        &v3_registry.object(0),
        TRADED,
        101,
        0,
        "creation",
        [address(0x08), address(0x22)],
    );
    let combined = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(combined.progress.expect_first(), 100);
    assert_eq!(combined.progress.low_date().as_deref(), Some(CREATED));
    assert_eq!(swaps.progress.expect_first(), 101);
    assert_eq!(combined.rows_of(CREATED).await, registry);
    assert_eq!(combined.rows_of(TRADED).await, v3_registry);
    derive(&dir, TRADED).await.assert_ok();
    // A new allowlist would accept the spoofed pair instead.
    manifest(&dir, "mainnet", 0xff);
    assert_refused(&dir, TRADED).await;
    manifest(&dir, "mainnet", 0xf2);
    assert_refused(&dir, NEXT).await; // Raw has not crossed midnight.
    build(&lake, dir.path(), &blocks, &how).await;
    assert_refused(&dir, NEXT).await; // Protocols has not caught up yet.
    for before in [&pairs, &pools, &v3_pools, &combined, &swaps] {
        let after = DerivedTable::open(&protocols, &before.name).await;
        assert_eq!(after.version, before.version, "{}", before.name);
        assert_eq!(after.rows().await, before.rows().await, "{}", before.name);
    }

    decode(&dir, V2_V3).await;
    // Adding Kyber uses the same decoded tables as V3. The policy change
    // must fail before opening a new registry or changing a published day.
    factories(
        &dir,
        "mainnet",
        &[
            ("uniswap_v2", 0xf2),
            ("uniswap_v3", 0xf3),
            ("kyber_elastic", 0xe1),
        ],
    );
    for day in [TRADED, NEXT] {
        let attempt = derive(&dir, day).await;
        assert_eq!(attempt.status, Some(1), "{attempt:?}");
        assert!(attempt.table("swaps")["message"]
            .as_str()
            .unwrap()
            .contains("deployment policy changed"));
        assert!(!DerivedTable::exists(&protocols, "kyber_elastic_pools").await);
        for before in [&pools, &v3_pools, &combined, &swaps] {
            let after = DerivedTable::open(&protocols, &before.name).await;
            assert_eq!(after.version, before.version);
            assert_eq!(after.rows().await, before.rows().await);
        }
    }
    manifest(&dir, "mainnet", 0xf2);
    derive(&dir, NEXT).await.assert_ok();
    let extended = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    assert_eq!(extended.dates(), [CREATED, NEXT]);
    assert_eq!(extended.rows_of(CREATED).await, registry);
    let new_pair = extended.rows_of(NEXT).await;
    assert_eq!(new_pair.len(), 1);
    assert_eq!(new_pair.object(0)["pool"], address(0xa4));
    assert_creation(
        &new_pair.object(0),
        NEXT,
        102,
        0,
        "creation",
        [address(0x11), address(0x33)],
    );
    let all = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(all.progress.head, Some(102));
    assert_eq!(all.dates(), [CREATED, TRADED, NEXT]);
    assert_eq!(all.rows_of(CREATED).await, registry);
    assert_eq!(all.rows_of(TRADED).await, v3_registry);
    assert_eq!(all.rows_of(NEXT).await, new_pair);
    let appended = DerivedTable::open(&protocols, "swaps").await;
    assert_eq!(appended.dates(), [TRADED, NEXT]);
    assert_eq!(appended.rows_of(TRADED).await, rows);
    let added = appended.rows_of(NEXT).await;
    assert_eq!(added.len(), 1);
    let row = added.object(0);
    assert_eq!(row["pool"], address(0xa4));
    assert_eq!(row["input_token"], address(0x33));
    assert_eq!(row["input_amount"], "9");
    assert_eq!(row["output_token"], address(0x11));
    assert_eq!(row["output_amount"], "5");
}

const V4_ID: &str = "0xe71a3f5701d03d4fc9ecda73bab887123ccadec2794938f3fc3e6a1fb1797039";
const USDC: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";

fn v4_init() -> [String; 8] {
    // V4 PoolKey for native currency / USDC, dynamic fee, tick spacing 30,
    // hook address 0x80. The trade's effective fee differs from the key.
    [
        V4_ID.to_owned(),
        word(0),
        format!("0x{}{}", "00".repeat(12), &USDC[2..]),
        word(0x800000),
        word(30),
        word(0x80),
        word(1 << 96),
        word(0),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn v4_and_aerodrome_require_prior_creation_and_keep_the_first_token_pair() {
    let v4_trade = [
        V4_ID.to_owned(),
        topic(4),
        bytes(0xff, 32),
        word(23),
        word(1 << 96),
        word(2),
        word(0),
        word(3000),
    ];
    let aero_trade = [topic(3), topic(4), word(0), word(9), word(5), word(0)];
    let mut blocks = ProtoChain::new(TRADED, 100, 1)
        .empty(102..=102)
        .blocks(100..=102);
    // Both early swaps precede their creation even though they share a block
    // and a transaction with it. A different manager also emits the same ID.
    emit(
        &mut blocks[0],
        &[
            (0xf4, v4::SWAP, &v4_trade),
            (0xa5, aero::SWAP, &aero_trade),
            (0xf4, v4::INITIALIZE, &v4_init()),
            (
                0xf5,
                aero::POOL_CREATED,
                &[topic(0x11), topic(0x33), word(1), topic(0xa5), word(1)],
            ),
            (0xff, v4::SWAP, &v4_trade),
            (0xf4, v4::SWAP, &v4_trade),
            (0xa5, aero::SWAP, &aero_trade),
        ],
    );
    // After reloading the registry, a conflicting approved event must not
    // reassign the pool to token 0x44 or change future swaps.
    emit(
        &mut blocks[1],
        &[
            (
                0xf5,
                aero::POOL_CREATED,
                &[topic(0x11), topic(0x44), word(1), topic(0xa5), word(2)],
            ),
            (0xa5, aero::SWAP, &aero_trade),
            (0xf4, v4::SWAP, &v4_trade),
        ],
    );
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    build(&dir.lake(), dir.path(), &blocks, &Build::of_chain("base")).await;
    decode(
        &dir,
        [v4::INITIALIZE, v4::SWAP, aero::POOL_CREATED, aero::SWAP],
    )
    .await;
    factories(&dir, "base", &[("uniswap_v4", 0xf4), ("aerodrome", 0xf5)]);
    derive(&dir, TRADED).await.assert_ok();
    derive(&dir, NEXT).await.assert_ok();

    let pools = DerivedTable::open(&protocols, "aerodrome_pools")
        .await
        .rows()
        .await;
    assert_eq!(pools.len(), 1);
    assert_creation(
        &pools.object(0),
        TRADED,
        100,
        3,
        "creation",
        [address(0x11), address(0x33)],
    );
    let initialized = DerivedTable::open(&protocols, "uniswap_v4_pools")
        .await
        .rows()
        .await;
    assert_eq!(initialized.len(), 1);
    let pool = initialized.object(0);
    assert_eq!(pool["pool"], V4_ID);
    assert_creation(
        &pool,
        TRADED,
        100,
        2,
        "initialization",
        [address(0), USDC.to_owned()],
    );
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    for (day, block, manager_index, pool_index) in [(TRADED, 100, 5, 6), (NEXT, 101, 2, 1)] {
        let rows = swaps.rows_of(day).await;
        assert_eq!(rows.len(), 2, "{day}");
        let uni = rows.one(&[("block_index", json!(manager_index))]);
        assert_eq!(uni["protocol"], "uniswap_v4");
        assert_eq!(uni["project"], "uniswap");
        assert_eq!(uni["version"], "4");
        assert_eq!(uni["pool"], V4_ID);
        assert_eq!(uni["factory"], address(0xf4));
        assert_eq!(uni["factory_role"], "manager");
        assert_eq!(uni["user"], chain::sender(block, 0));
        assert_eq!(uni["input_token"], address(0));
        assert_eq!(uni["input_amount"], "1");
        assert_eq!(uni["output_token"], USDC);
        assert_eq!(uni["output_amount"], "23");

        let classic = rows.one(&[("block_index", json!(pool_index))]);
        assert_eq!(classic["protocol"], "aerodrome");
        assert_eq!(classic["project"], "aerodrome");
        assert_eq!(classic["version"], "classic");
        assert_eq!(classic["pool"], address(0xa5));
        assert_eq!(classic["factory"], address(0xf5));
        assert_eq!(classic["user"], address(3));
        assert_eq!(classic["input_token"], address(0x33));
        assert_eq!(classic["input_amount"], "9");
        assert_eq!(classic["output_token"], address(0x11));
        assert_eq!(classic["output_amount"], "5");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_day_counts_exclusions_and_cannot_be_skipped() {
    let dir = Scratch::new();
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(103..=103)
        .blocks(100..=103);
    let tokens = [topic(0x11), topic(0x22)];
    let pool = |address, fee| {
        [
            tokens[0].clone(),
            tokens[1].clone(),
            word(fee),
            word(60),
            topic(address),
        ]
    };
    let swap = [
        topic(3),
        topic(4),
        word(23),
        bytes(0xff, 32),
        word(1),
        word(2),
        word(0),
    ];
    // Two distinct fee tiers for the same pair. An unrelated pool emits
    // exactly the V3 Swap signature and a known pair emits ambiguous amounts.
    emit(
        &mut blocks[0],
        &[
            (0xf3, v3::POOL_CREATED, &pool(0xa3, 3000)),
            (0xf3, v3::POOL_CREATED, &pool(0xa4, 500)),
            (
                0xf2,
                v2::PAIR_CREATED,
                &[topic(0x11), topic(0x22), topic(0xa2), word(1)],
            ),
            (0xa3, v3::SWAP, &swap),
            (0xa4, v3::SWAP, &swap),
        ],
    );
    emit(
        &mut blocks[1],
        &[
            (0xee, v3::SWAP, &swap),
            (
                0xa2,
                v2::SWAP,
                &[topic(3), word(3), word(1), word(0), word(5), topic(4)],
            ),
        ],
    );
    emit(&mut blocks[2], &[(0xa3, v3::SWAP, &swap)]);
    let protocols = dir.root("protocols");
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    manifest(&dir, "mainnet", 0xf2);
    assert_refused(&dir, CREATED).await;
    assert!(!DerivedTable::exists(&protocols, "swaps").await);
    assert!(!DerivedTable::exists(&protocols, "pools").await);
    decode(&dir, V2_V3).await;
    derive(&dir, CREATED).await.assert_ok();
    assert_refused(&dir, NEXT).await;
    let quiet = derive(&dir, TRADED).await;
    quiet.assert_ok();
    assert_eq!(quiet.table("swaps")["rows"], 0);
    let families = quiet.of("family");
    assert_eq!(families.len(), 2);
    assert_eq!(families[0]["counts"]["ambiguous"], 1);
    assert_eq!(families[1]["counts"]["unmatched"], 1);
    let before = DerivedTable::open(&protocols, "swaps").await;
    assert_eq!(before.progress.head, Some(101));
    assert_eq!(before.dates(), [CREATED]);
    let pools = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(pools.progress.head, Some(101));
    assert_eq!(pools.dates(), [CREATED]);
    assert_eq!(pools.records_of(CREATED), 3);
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("swaps")["state"], "unchanged");
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.version,
        pools.version
    );
    let offline = dir.path().join("offline");
    for name in ["uniswap_v3_pools", "pools", "swaps"] {
        let missing = protocols.dir().join(name);
        std::fs::rename(&missing, &offline).unwrap();
        assert_refused(&dir, TRADED).await;
        assert_refused(&dir, NEXT).await;
        assert!(!missing.exists(), "unexpected recreation of {name}");
        std::fs::rename(&offline, &missing).unwrap();
    }
    assert_refused(&dir, CREATED).await;
    derive(&dir, NEXT).await.assert_ok();
    let after = DerivedTable::open(&protocols, "swaps").await;
    assert_eq!(after.version, before.version + 1);
    let advanced = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(advanced.version, pools.version + 1);
    assert_eq!(advanced.progress.head, Some(102));
    assert_eq!(advanced.files, pools.files);
    assert_eq!(after.dates(), [CREATED, NEXT]);
    let trades = after.rows_of(CREATED).await;
    assert_eq!(trades.len(), 2);
    let pinned = quiet.of("inputs");
    assert_eq!(pinned.len(), 2);
    assert_eq!(pinned[1]["protocol"], "uniswap_v3");
    assert_eq!(pinned[1]["swap_first"], 100);
    assert_eq!(pinned[1]["through"], 101);
    assert!(pinned[1]["creation_version"].is_u64() && pinned[1]["swap_version"].is_u64());
    for key in [0xa3, 0xa4] {
        assert_eq!(
            trades.one(&[("pool", json!(address(key)))])["input_token"],
            address(0x11)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn all_evm_adapters_share_a_single_day_and_resume_together() {
    use fireparq_derive::tables::protocols::{
        balancer, bancor, cow, curve as curve_events, dodo, woofi,
    };
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    build(
        &dir.lake(),
        dir.path(),
        &combined::all_families(),
        &Build::of_chain("mainnet"),
    )
    .await;
    let events = [
        v1::NEW_EXCHANGE,
        v1::ETH_PURCHASE,
        v1::TOKEN_PURCHASE,
        v2::PAIR_CREATED,
        v2::SWAP,
        v3::POOL_CREATED,
        v3::SWAP,
        v4::INITIALIZE,
        v4::SWAP,
        aero::POOL_CREATED,
        aero::SWAP,
        lb::LB_PAIR_CREATED,
        lb::SWAP,
        balancer::SWAP,
        bancor::CONVERSION,
        cow::TRADE,
        curve_events::POOL_TOKEN_EXCHANGE,
        curve_events::CRYPTOSWAP_TOKEN_EXCHANGE,
        dodo::ORDER_HISTORY,
        woofi::WOO_SWAP,
    ];
    let inputs = events.each_ref().map(|event| event.table);
    decode(&dir, events).await;
    let mut decoded = Vec::new();
    for table in inputs {
        decoded.push(DerivedTable::open(&protocols, table).await);
    }
    let names = [
        "uniswap_v1",
        "uniswap_v2",
        "uniswap_v3",
        "uniswap_v4",
        "aerodrome",
        "traderjoe",
        "kyber_elastic",
        "balancer",
        "bancor",
        "cow",
        "curvefi",
        "dodo",
        "woofi",
    ];
    let entries: Vec<_> = names
        .iter()
        .enumerate()
        .map(|(i, &name)| {
            let mut entry =
                json!({"protocol":name,"address":address(0xf1+i as u8),"from_block":100});
            if name == "uniswap_v3" {
                entry["from_block"] = json!(101);
            }
            if name == "curvefi" {
                entry["coins"] = json!([address(0xaa), address(0xbb)]);
            }
            entry
        })
        .collect();
    let mut manifest = json!({"chain":"mainnet","release":"2.1","factories":entries});
    let path = dir.path().join("factories.json");
    std::fs::write(&path, manifest.to_string()).unwrap();

    for (date, expected, pool_count) in [(TRADED, 2, 7), (NEXT, 4, 11)] {
        let run = derive(&dir, date).await;
        run.assert_ok();
        assert_eq!(run.of("family").len(), 13);
        // All registries share the combined schema, even before the
        // first observation in a directly approved pool.
        let combined = DerivedTable::open(&protocols, "pools").await;
        assert_eq!(combined.properties["fireparq.swaps.release"], "2.1");
        assert_eq!(run.table("pools")["rows"], if date == NEXT { 4 } else { 7 });
        for input in run.of("inputs") {
            assert_eq!(input["release"], "2.1");
            let deployment = &input["deployments"][0];
            assert_eq!(deployment["first_swap_block"], 101);
            assert_eq!(deployment["first_swap_date"], TRADED);
        }
        let reference = &combined.schema;
        let union = combined.rows().await;
        assert_eq!(union.len(), pool_count);
        assert!(union.find(&[("pool", json!(address(0xaf)))]).is_empty());
        assert!(reference
            .iter()
            .any(|(name, _, nullable)| name == "assets" && !nullable));
        assert!(!reference
            .iter()
            .any(|(name, _, _)| matches!(name.as_str(), "token0" | "token1")));
        for column in ["created_at", "creation_tx_hash", "initiator"] {
            assert!(reference
                .iter()
                .any(|(name, _, nullable)| name == column && *nullable));
        }
        let mut registries = Vec::new();
        for name in names {
            let table = format!("{name}_pools");
            assert_eq!(
                DerivedTable::exists(&protocols, &table).await,
                !matches!(name, "cow" | "dodo"),
                "{table} on {date}"
            );
            if !matches!(name, "cow" | "dodo") {
                let family = DerivedTable::open(&protocols, &table).await;
                assert_eq!(&family.schema, reference, "{table}");
                assert_eq!(family.properties["fireparq.swaps.release"], "2.1");
                assert_eq!(family.partition_columns, combined.partition_columns);
                let rows = family.rows().await;
                assert_eq!(union.filter(|row| row["protocol"] == name), rows, "{table}");
                if date == NEXT {
                    assert_eq!(rows.len(), 1, "{table}");
                }
                registries.push((table, family.table_id, family.version));
            }
        }
        let sources = run.of("coverage");
        assert_eq!(sources.len(), 14);
        assert_eq!(
            sources
                .iter()
                .map(|s| s["accepted"].as_u64().unwrap())
                .sum::<u64>(),
            expected
        );
        assert_eq!(run.table("swaps")["rows"], expected);
        let output = DerivedTable::open(&protocols, "swaps").await;
        assert_eq!(output.properties["fireparq.swaps.release"], "2.1");
        assert_eq!(output.rows_of(date).await.len(), expected as usize);
        // Exercise the documented reader query for ordinary pools and
        // vault-scoped pools, including evidence from an earlier partition.
        if let Some(db) = common::DuckDb::open(dir.path()) {
            let sql = include_str!("../../docs/swaps.md")
                .split_once("### Joining trades to pools")
                .unwrap()
                .1
                .split_once("```sql\n")
                .unwrap()
                .1
                .split_once("\n```")
                .unwrap()
                .0
                .replace(TRADED, date);
            let result = db.query(&format!("SELECT 'joined' AS q, * FROM ({sql})"));
            let joined = &result["joined"];
            assert_eq!(joined.len(), expected as usize);
            assert!(joined.iter().all(|row| row["evidence"].is_string()));
        }
        let replay = derive(&dir, date).await;
        replay.assert_ok();
        assert_eq!(replay.table("swaps")["state"], "unchanged");
        assert_eq!(replay.table("pools")["state"], "unchanged");
        assert_eq!(
            DerivedTable::open(&protocols, "pools").await.version,
            combined.version
        );
        assert_eq!(registries.len(), 11);
        for (table, id, version) in registries {
            let replayed = DerivedTable::open(&protocols, &table).await;
            assert_eq!(replayed.table_id, id, "{table}");
            assert_eq!(replayed.version, version, "{table}");
        }
    }
    // Swaps and registries are additional outputs. Each original event
    // table must remain independently readable after both days and retries.
    for prior in decoded {
        let current = DerivedTable::open(&protocols, &prior.name).await;
        assert_eq!(current.table_id, prior.table_id, "{}", prior.name);
        assert_eq!(current.version, prior.version, "{}", prior.name);
        assert_eq!(current.files, prior.files, "{}", prior.name);
        assert_eq!(current.rows().await, prior.rows().await, "{}", prior.name);
    }
    let before = DerivedTable::open(&protocols, "swaps").await;
    manifest["release"] = json!("2.2");
    std::fs::write(&path, manifest.to_string()).unwrap();
    assert_refused(&dir, NEXT).await;
    assert_eq!(
        DerivedTable::open(&protocols, "swaps").await.version,
        before.version
    );
}
