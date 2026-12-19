//! The combined registry retains each family's evidence and coverage.

use super::*;
use fireparq_derive::tables::{
    protocols::{balancer, bancor, cow, curve as curve_events, dodo, woofi},
    testing::event_words,
};

/// Keep the V2/V3 trades in block 101. Six registries start on the prior
/// day and four more get their first observation on the following day.
pub(super) fn all_families() -> Vec<eth::Block> {
    let mut blocks = fixture();
    let source = ProtoChain::new(CREATED, 100, 1);
    blocks[0] = source.block(100);
    let concentrated = |pool| [topic(0x11), topic(0x22), word(500), word(10), topic(pool)];
    emit(
        &mut blocks[0],
        &[
            (0xf1, v1::NEW_EXCHANGE, &[topic(0x11), topic(0xa1)]),
            (
                0xf2,
                v2::PAIR_CREATED,
                &[topic(0x11), topic(0x22), topic(0xa2), word(1)],
            ),
            // The V3 deployment starts at 101. Kyber shares this same
            // decoded table and is already active at 100.
            (0xf3, v3::POOL_CREATED, &concentrated(0xaf)),
            (0xf7, v3::POOL_CREATED, &concentrated(0xa7)),
            (0xf4, v4::INITIALIZE, &v4_init()),
            (
                0xf5,
                aero::POOL_CREATED,
                &[topic(0x11), topic(0x33), word(1), topic(0xa5), word(1)],
            ),
            (
                0xf6,
                lb::LB_PAIR_CREATED,
                &[topic(0x99), topic(0x22), word(25), topic(0xa6), word(1)],
            ),
        ],
    );
    blocks[2] = source.block(102);
    emit(
        &mut blocks[2],
        &[
            (0xf8, balancer::SWAP, &event_words(&balancer::SWAP, 1, 1)),
            (
                0xf9,
                bancor::CONVERSION,
                &event_words(&bancor::CONVERSION, 1, 1),
            ),
            (
                0xfb,
                curve_events::POOL_TOKEN_EXCHANGE,
                &[topic(5), word(0), word(9), word(1), word(8)],
            ),
            (0xfd, woofi::WOO_SWAP, &event_words(&woofi::WOO_SWAP, 1, 1)),
        ],
    );
    blocks
}

#[tokio::test(flavor = "multi_thread")]
async fn orders_and_routes_advance_empty_pools_from_the_requested_swap_window() {
    let dir = Scratch::new();
    let protocols = dir.root("protocols");
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(100..=100)
        .empty(102..=102)
        .blocks(100..=102);
    emit(
        &mut blocks[1],
        &[
            // The seventh field is the 56-byte order UID.
            (0xfa, cow::TRADE, &event_words(&cow::TRADE, 50, 1)),
            (
                0xfc,
                dodo::ORDER_HISTORY,
                &event_words(&dodo::ORDER_HISTORY, 1, 1),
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
    decode(&dir, [cow::TRADE, dodo::ORDER_HISTORY]).await;
    factories(&dir, "mainnet", &[("cow", 0xfa), ("dodo", 0xfc)]);
    derive(&dir, TRADED).await.assert_ok();
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let rows = swaps.rows().await;
    assert_eq!(rows.len(), 2);
    for execution in ["order", "route"] {
        assert_eq!(rows.find(&[("execution_type", json!(execution))]).len(), 1);
    }
    let pools = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(pools.progress.expect_first(), 101);
    assert_eq!(pools.progress.head, swaps.progress.head);
    assert_eq!(pools.progress.low_date().as_deref(), Some(TRADED));
    assert!(pools.files.is_empty());
    for name in ["cow_pools", "dodo_pools"] {
        assert!(!DerivedTable::exists(&protocols, name).await);
    }
    // With no family registry, pools alone still signals a missing swaps table.
    let trades = protocols.dir().join("swaps");
    std::fs::rename(&trades, dir.path().join("offline")).unwrap();
    assert_refused(&dir, TRADED).await;
    assert!(!trades.exists());
}

async fn recovery_fixture() -> Scratch {
    let dir = Scratch::new();
    build(
        &dir.lake(),
        dir.path(),
        &fixture(),
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, V2_V3).await;
    manifest(&dir, "mainnet", 0xf2);
    dir
}

// Simulate a stop before this table committed. Only move the last log entry
// in the temporary fixture, leaving its data files present but unreferenced.
fn hide_commit(dir: &Scratch, table: &DerivedTable) {
    let name = &table.name;
    let file = format!("{:020}.json", table.version);
    let protocols = dir.root("protocols");
    let commit = protocols.dir().join(name).join("_delta_log").join(&file);
    std::fs::rename(commit, dir.path().join(format!("hidden-{name}-{file}"))).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_after_committed_pools_only_publishes_the_missing_swaps() {
    let dir = recovery_fixture().await;
    let protocols = dir.root("protocols");
    for day in [TRADED, NEXT] {
        derive(&dir, day).await.assert_ok();
        let swaps = DerivedTable::open(&protocols, "swaps").await;
        let expected = swaps.rows().await;
        let pools = DerivedTable::open(&protocols, "pools").await;
        assert_eq!(pools.progress.head, swaps.progress.head);
        let registry = pools.rows().await;

        hide_commit(&dir, &swaps);
        let interrupted = DerivedTable::open(&protocols, "swaps").await;
        assert!(interrupted.rows_of(day).await.is_empty());
        if day == TRADED {
            assert!(interrupted.progress.is_empty());
            assert_refused(&dir, NEXT).await;
        } else {
            assert_eq!(interrupted.progress.head, Some(101));
        }

        derive(&dir, day).await.assert_ok();
        let recovered = DerivedTable::open(&protocols, "swaps").await;
        assert_eq!(recovered.rows().await, expected);
        assert_eq!(recovered.progress, swaps.progress);
        let restored = DerivedTable::open(&protocols, "pools").await;
        assert_eq!(restored.version, pools.version);
        assert_eq!(restored.rows().await, registry);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_includes_a_pair_already_committed_by_one_family_exactly_once() {
    let dir = recovery_fixture().await;
    let protocols = dir.root("protocols");
    derive(&dir, TRADED).await.assert_ok();
    derive(&dir, NEXT).await.assert_ok();
    let v2 = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    let v3 = DerivedTable::open(&protocols, "uniswap_v3_pools").await;
    let pools = DerivedTable::open(&protocols, "pools").await;
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let pair = v2.rows_of(NEXT).await;
    assert_eq!(pair.len(), 1);
    assert_eq!(pair.object(0)["pool"], address(0xa4));
    let expected = pools.rows().await;
    let trades = swaps.rows().await;

    // Published trades cannot be ahead of the combined registry.
    hide_commit(&dir, &pools);
    assert_refused(&dir, NEXT).await;
    hide_commit(&dir, &swaps);
    hide_commit(&dir, &v3);

    // Only V2 advanced. Replaying the prior day must leave that work in place.
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    for name in ["pools", "swaps"] {
        assert_eq!(replay.table(name)["state"], "unchanged");
    }
    for table in [&v3, &pools, &swaps] {
        let prior = DerivedTable::open(&protocols, &table.name).await;
        assert_eq!(prior.version + 1, table.version);
        assert_eq!(prior.progress.head, Some(101));
    }

    let resumed = derive(&dir, NEXT).await;
    resumed.assert_ok();
    assert_eq!(resumed.table("pools")["rows"], 1);
    let current = DerivedTable::open(&protocols, &v2.name).await;
    assert_eq!(current.version, v2.version);
    assert_eq!(current.files, v2.files);
    let combined = DerivedTable::open(&protocols, "pools").await;
    assert_eq!(combined.rows_of(NEXT).await, pair);
    assert_eq!(combined.rows().await, expected);
    assert_eq!(
        DerivedTable::open(&protocols, &v3.name).await.progress,
        v3.progress
    );
    assert_eq!(
        DerivedTable::open(&protocols, "swaps").await.rows().await,
        trades
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn another_builds_registry_with_identical_rows_cannot_replace_the_original() {
    let dir = recovery_fixture().await;
    let protocols = dir.root("protocols");
    derive(&dir, TRADED).await.assert_ok();
    let original = DerivedTable::open(&protocols, "uniswap_v2_pools")
        .await
        .rows()
        .await;
    // Build an independent set of outputs against the same decoded inputs.
    for name in ["swaps", "pools", "uniswap_v2_pools", "uniswap_v3_pools"] {
        std::fs::rename(protocols.dir().join(name), dir.path().join(name)).unwrap();
    }
    derive(&dir, TRADED).await.assert_ok();
    let table = DerivedTable::open(&protocols, "uniswap_v2_pools").await;
    assert_eq!(table.rows().await, original);
    let path = protocols.dir().join(&table.name);
    std::fs::rename(&path, dir.path().join("second")).unwrap();
    std::fs::rename(dir.path().join(&table.name), &path).unwrap();
    for date in [TRADED, NEXT] {
        let attempt = derive(&dir, date).await;
        assert!(attempt.table("swaps")["message"]
            .as_str()
            .unwrap()
            .contains("changed registry history"));
    }
}
