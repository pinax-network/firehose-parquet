//! Build a local lake from a loopback Firehose, decode the receipt events,
//! then read the pool registries and individual swap legs through Delta.

mod common;

use common::derive::{
    build, chain, derive_job, Build, DerivedTable, ProtoChain, Run, Scratch, U256_MAX,
};
use firehose_protos::eth;
use fireparq_derive::tables::{
    event::Event,
    protocols::{aerodrome as aero, uniswap_v2 as v2, uniswap_v3 as v3, uniswap_v4 as v4},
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
        log.data = decode(encoded.data.unwrap());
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

async fn decode(dir: &Scratch, events: [Event; 4]) {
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

fn manifest(dir: &Scratch, chain: &str, factory: u8) {
    let factories = json!({
        "chain": chain,
        "factories": [
            {"protocol": "uniswap_v2", "address": address(factory), "from_block": 100},
            {"protocol": "uniswap_v3", "address": address(0xf3), "from_block": 100}
        ]
    });
    std::fs::write(dir.path().join("factories.json"), factories.to_string()).unwrap();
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
    for name in ["evm_swaps", "uniswap_v2_pools", "uniswap_v3_pools"] {
        assert!(!DerivedTable::exists(&protocols, name).await, "{name}");
    }
    manifest(&dir, "mainnet", 0xf2);
    derive(&dir, TRADED).await.assert_ok();

    let pools = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    let registry = pools.rows().await;
    assert_eq!(registry.len(), 1);
    let pair = registry.object(0);
    assert_eq!(pair["date"], CREATED);
    assert_eq!(pair["factory"], address(0xf2));
    assert_eq!(pair["pool"], address(0xa2));
    assert_eq!(pair["token0"], address(0x11));
    assert_eq!(pair["token1"], address(0x22));

    let swaps = DerivedTable::open(&protocols, "evm_swaps").await;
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
    derive(&dir, TRADED).await.assert_ok();
    // A new allowlist would accept the spoofed pair instead.
    manifest(&dir, "mainnet", 0xff);
    assert_refused(&dir, TRADED).await;
    manifest(&dir, "mainnet", 0xf2);
    assert_refused(&dir, NEXT).await; // Raw has not crossed midnight.
    build(&lake, dir.path(), &blocks, &how).await;
    assert_refused(&dir, NEXT).await; // Protocols has not caught up yet.
    for before in [&pairs, &pools, &v3_pools, &swaps] {
        let after = DerivedTable::open(&protocols, &before.name).await;
        assert_eq!(after.version, before.version, "{}", before.name);
        assert_eq!(after.rows().await, before.rows().await, "{}", before.name);
    }

    decode(&dir, V2_V3).await;
    derive(&dir, NEXT).await.assert_ok();
    let extended = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    assert_eq!(extended.dates(), [CREATED, NEXT]);
    assert_eq!(extended.rows_of(CREATED).await, registry);
    let new_pair = extended.rows_of(NEXT).await;
    assert_eq!(new_pair.len(), 1);
    assert_eq!(new_pair.object(0)["pool"], address(0xa4));
    let appended = DerivedTable::open(&protocols, "evm_swaps").await;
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

#[tokio::test(flavor = "multi_thread")]
async fn v4_and_aerodrome_require_prior_creation_and_keep_the_first_token_pair() {
    // V4 PoolKey for native currency / USDC, dynamic fee, tick spacing 30,
    // hook address 0x80. The trade's effective fee differs from the key.
    const ID: &str = "0xe71a3f5701d03d4fc9ecda73bab887123ccadec2794938f3fc3e6a1fb1797039";
    const USDC: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
    let v4_trade = [
        ID.to_owned(),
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
            (
                0xf4,
                v4::INITIALIZE,
                &[
                    ID.to_owned(),
                    word(0),
                    format!("0x{}{}", "00".repeat(12), &USDC[2..]),
                    word(0x800000),
                    word(30),
                    word(0x80),
                    word(1 << 96),
                    word(0),
                ],
            ),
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
    let factories = json!({
        "chain": "base",
        "factories": [
            {"protocol": "uniswap_v4", "address": address(0xf4), "from_block": 100},
            {"protocol": "aerodrome", "address": address(0xf5), "from_block": 100}
        ]
    });
    std::fs::write(dir.path().join("factories.json"), factories.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    derive(&dir, NEXT).await.assert_ok();

    let pools = DerivedTable::open(&protocols, "aerodrome_pools")
        .await
        .rows()
        .await;
    assert_eq!(pools.len(), 1);
    assert_eq!(pools.object(0)["token1"], address(0x33));
    let swaps = DerivedTable::open(&protocols, "evm_swaps").await;
    for (day, block, manager_index, pool_index) in [(TRADED, 100, 5, 6), (NEXT, 101, 2, 1)] {
        let rows = swaps.rows_of(day).await;
        assert_eq!(rows.len(), 2, "{day}");
        let uni = rows.one(&[("block_index", json!(manager_index))]);
        assert_eq!(uni["protocol"], "uniswap_v4");
        assert_eq!(uni["project"], "uniswap");
        assert_eq!(uni["version"], "4");
        assert_eq!(uni["pool"], ID);
        assert_eq!(uni["factory"], address(0xf4));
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
    assert!(!DerivedTable::exists(&protocols, "evm_swaps").await);
    decode(&dir, V2_V3).await;
    derive(&dir, CREATED).await.assert_ok();
    assert_refused(&dir, NEXT).await;
    let quiet = derive(&dir, TRADED).await;
    quiet.assert_ok();
    assert_eq!(quiet.table("evm_swaps")["rows"], 0);
    let families = quiet.of("family");
    assert_eq!(families.len(), 2);
    assert_eq!(families[0]["counts"]["ambiguous"], 1);
    assert_eq!(families[1]["counts"]["unmatched"], 1);
    let before = DerivedTable::open(&protocols, "evm_swaps").await;
    assert_eq!(before.progress.head, Some(101));
    assert_eq!(before.dates(), [CREATED]);
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("evm_swaps")["state"], "unchanged");
    let registry = protocols.dir().join("uniswap_v3_pools");
    let offline = dir.path().join("offline");
    std::fs::rename(&registry, &offline).unwrap();
    assert_refused(&dir, TRADED).await;
    assert_refused(&dir, NEXT).await;
    assert!(!registry.exists());
    std::fs::rename(&offline, &registry).unwrap();
    let trades = protocols.dir().join("evm_swaps");
    std::fs::rename(&trades, &offline).unwrap();
    assert_refused(&dir, NEXT).await;
    assert!(!trades.exists());
    std::fs::rename(&offline, &trades).unwrap();
    assert_refused(&dir, CREATED).await;
    derive(&dir, NEXT).await.assert_ok();
    let after = DerivedTable::open(&protocols, "evm_swaps").await;
    assert_eq!(after.version, before.version + 1);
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
