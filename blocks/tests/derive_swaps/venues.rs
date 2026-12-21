//! Actual EVM log payloads with synthetic block and transaction envelopes.
//! venues.json retains original receipt hashes and block log indices for replay.
use super::*;
use fireparq_derive::tables::protocols::{erc4626_hook, eulerswap, velodrome_slipstream};
use serde_json::Value;

pub(super) fn inject(block: &mut eth::Block, events: &[Value]) {
    block.transaction_traces.truncate(1);
    let tx = &mut block.transaction_traces[0];
    let logs = &mut tx.receipt.as_mut().unwrap().logs;
    logs.truncate(events.len());
    assert_eq!(logs.len(), events.len());
    let decode = |s: &Value| hex::decode(&s.as_str().unwrap()[2..]).unwrap().into();
    for (log, raw) in logs.iter_mut().zip(events) {
        log.address = decode(&raw["address"]);
        log.topics = raw["topics"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        log.data = decode(&raw["data"]);
    }
    tx.calls[0].logs.clone_from(logs);
}

async fn prepare(dir: &Scratch, blocks: &[eth::Block], policy: &Value) {
    build(
        &dir.lake(),
        dir.path(),
        blocks,
        &Build::of_chain("unichain"),
    )
    .await;
    decode(
        dir,
        [
            v2::PAIR_CREATED,
            v2::SWAP,
            v3::POOL_CREATED,
            v3::SWAP,
            v4::INITIALIZE,
            v4::SWAP,
            velodrome_slipstream::POOL_CREATED,
            eulerswap::SWAP,
            erc4626_hook::HOOK_SWAP,
        ],
    )
    .await;
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn reviewed_venues_keep_one_execution_per_log_and_one_registry_per_pool() {
    let raw: Value = serde_json::from_str(include_str!("venues.json")).unwrap();
    let mut blocks = ProtoChain::new(CREATED, 100, 1)
        .empty(103..=103)
        .blocks(100..=103);
    let trades = raw["trades"].as_array().unwrap();
    inject(&mut blocks[0], raw["create"].as_array().unwrap());
    inject(&mut blocks[1], trades);

    // Wrong emitter, wrong sender, unattached hook, then a valid adjacent
    // execution on the next day. A zero manager log alone is never a trade.
    let mut next: Vec<_> = [3, 4, 5, 6, 3, 6, 4, 3, 4]
        .map(|i| trades[i].clone())
        .into();
    next[0]["address"] = json!(address(0xee));
    next[2]["topics"][2] = json!(format!("0x{:064x}", 1));
    inject(&mut blocks[2], &next);
    let dir = Scratch::new();
    prepare(&dir, &blocks, &raw["policy"]).await;
    let run = derive(&dir, TRADED).await;
    run.assert_ok();
    let coverage = run.of("coverage");
    assert_eq!(coverage.len(), 3);
    for c in coverage {
        assert_eq!(
            c["candidates"],
            if c["table"] == v3::SWAP.table { 1 } else { 2 }
        );
        assert_eq!(c["excluded"], 0);
    }
    let protocols = dir.root("protocols");
    let pools = DerivedTable::open(&protocols, "pools").await;
    let created = pools.rows_of(CREATED).await;
    assert_eq!(created.len(), 5);
    let swaps = DerivedTable::open(&protocols, "swaps").await;
    let rows = swaps.rows_of(TRADED).await;
    assert_eq!(rows.len(), 5);
    for (index, protocol, sold, input, output) in [
        (0, "velodrome_slipstream", 0, "68907", "45277796229014"),
        (
            1,
            "dyorswap_v2",
            1,
            "104915788793600537379",
            "1750723823683",
        ),
        (2, "dyorswap_v2", 0, "2499", "104915788793600537379"),
        (4, "eulerswap", 1, "20642081", "20627900"),
        (6, "erc4626_hook", 0, "6949808", "6955584"),
    ] {
        let row = rows.one(&[("block_index", json!(index))]);
        assert_eq!(row["protocol"], protocol);
        assert_eq!(row["input_amount"], input);
        assert_eq!(row["output_amount"], output);
        assert_eq!(row["user"], chain::sender(101, 0));
        let pool = created.one(&[("pool", row["pool"].clone())]);
        assert_eq!(pool["protocol"], protocol);
        assert_eq!(row["factory"], pool["factory"]);
        assert_eq!(row["input_token"], pool["assets"][sold]);
        assert_eq!(row["output_token"], pool["assets"][1 - sold]);
        assert_eq!(pool["creation_tx_hash"], chain::tx_hash(100, 0));
        assert_eq!(pool["initiator"], chain::sender(100, 0));
        let registry = DerivedTable::open(&protocols, &format!("{protocol}_pools")).await;
        assert_eq!(
            registry
                .rows_of(CREATED)
                .await
                .one(&[("pool", row["pool"].clone())]),
            pool
        );
    }
    derive(&dir, TRADED).await.assert_ok();
    assert_eq!(
        DerivedTable::open(&protocols, "swaps").await.version,
        swaps.version
    );
    assert_eq!(
        DerivedTable::open(&protocols, "pools").await.version,
        pools.version
    );
    derive(&dir, NEXT).await.assert_ok();
    let after = DerivedTable::open(&protocols, "swaps").await;
    let rows = after.rows_of(NEXT).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows.one(&[("block_index", json!(8))])["protocol"],
        "eulerswap"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slipstream_factory_selects_the_project_even_with_shared_creation_and_trade_tables() {
    for fixture in [
        include_str!("base_slipstream.json"),
        include_str!("eth_slipstream.json"),
    ] {
        let raw: Value = serde_json::from_str(fixture).unwrap();
        let sample = raw["rows"].as_array().unwrap();
        let chain = raw["chain"].as_str().unwrap();
        let mut blocks = ProtoChain::new(CREATED, 100, 1)
            .empty(102..=102)
            .blocks(100..=102);
        let mut factories = vec![];
        let mut creations = vec![];
        let mut trades = vec![];
        for row in sample {
            factories.push(json!({"protocol":row["protocol"],"address":row["create"]["address"],"from_block":100}));
            creations.push(row["create"].clone());
            trades.push(row["swap"].clone());
        }
        // V3-shaped swaps from a pool with no trusted creation stay out.
        let mut unknown = trades[0].clone();
        unknown["address"] = json!(address(0xff));
        trades.push(unknown);
        inject(&mut blocks[0], &creations);
        inject(&mut blocks[1], &trades);
        let dir = Scratch::new();
        build(&dir.lake(), dir.path(), &blocks, &Build::of_chain(chain)).await;
        decode(&dir, [velodrome_slipstream::POOL_CREATED, v3::SWAP]).await;
        std::fs::write(
            dir.path().join("factories.json"),
            json!({"chain":chain,"factories":factories}).to_string(),
        )
        .unwrap();
        let run = derive(&dir, TRADED).await;
        run.assert_ok();
        let coverage = run.of("coverage");
        assert_eq!(coverage.len(), 1);
        assert_eq!(coverage[0]["excluded"], 1);
        let protocols = dir.root("protocols");
        let swaps = DerivedTable::open(&protocols, "swaps").await;
        let pools = DerivedTable::open(&protocols, "pools").await;
        let rows = swaps.rows_of(TRADED).await;
        let registered = pools.rows_of(CREATED).await;
        assert_eq!(rows.len(), sample.len());
        assert_eq!(registered.len(), sample.len());
        for row in sample {
            let key = [("pool", row["swap"]["address"].clone())];
            let swap = rows.one(&key);
            let pool = registered.one(&key);
            for item in [&swap, &pool] {
                assert_eq!(item["protocol"], row["protocol"]);
                assert_eq!(
                    item["project"],
                    row["protocol"]
                        .as_str()
                        .unwrap()
                        .strip_suffix("_slipstream")
                        .unwrap()
                );
                assert_eq!(item["version"], "slipstream");
                assert_eq!(item["factory"], row["create"]["address"]);
            }
            assert_eq!(pool["fee"], "");
            assert!(!pool["tick_spacing"].as_str().unwrap().is_empty());
            for (name, expected) in row["expected"].as_object().unwrap() {
                assert_eq!(&swap[name], expected);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pancake_v3_shares_pool_creation_and_keeps_fee_words_out_of_the_trade() {
    use fireparq_derive::tables::protocols::pancakeswap_v3 as pancake;
    let samples: Vec<Value> = serde_json::from_str(include_str!("pancakeswap.json")).unwrap();
    for sample in samples {
        let chain = sample["chain"].as_str().unwrap();
        let mut blocks = ProtoChain::new(CREATED, 100, 1)
            .empty(102..=102)
            .blocks(100..=102);
        inject(&mut blocks[0], std::slice::from_ref(&sample["create"]));
        let swap = &sample["swap"];
        let data = swap["data"].as_str().unwrap();
        let mut malformed = swap.clone();
        // One high bit beyond the last uint128, then a short V3-shaped tail.
        let mut oversized = data.to_string();
        oversized.replace_range(386..387, "1");
        malformed["data"] = json!(oversized);
        let mut short = swap.clone();
        short["data"] = json!(&data[..322]);
        inject(&mut blocks[1], &[swap.clone(), malformed, short]);
        let dir = Scratch::new();
        build(&dir.lake(), dir.path(), &blocks, &Build::of_chain(chain)).await;
        decode(&dir, [v3::POOL_CREATED, v3::SWAP, pancake::SWAP]).await;
        let policy = json!({"chain":chain,"factories":[
            {"protocol":"uniswap_v3","address":address(0xff),"from_block":100},
            {"protocol":"pancakeswap_v3","address":sample["create"]["address"],"from_block":100}
        ]});
        std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
        let run = derive(&dir, TRADED).await;
        run.assert_ok();
        let protocols = dir.root("protocols");
        let decoded = DerivedTable::open(&protocols, pancake::SWAP.table)
            .await
            .rows_of(TRADED)
            .await;
        assert_eq!(decoded.len(), 1);
        let event = decoded.one(&[("block_index", json!(0))]);
        assert_eq!(event["protocol_fees_token0"], sample["fees"][0]);
        assert_eq!(event["protocol_fees_token1"], sample["fees"][1]);
        let rows = DerivedTable::open(&protocols, "swaps")
            .await
            .rows_of(TRADED)
            .await;
        assert_eq!(rows.len(), 1);
        let trade = rows.one(&[("pool", swap["address"].clone())]);
        assert_eq!(trade["protocol"], "pancakeswap_v3");
        assert_eq!(trade["project"], "pancakeswap");
        assert_eq!(trade["version"], "3");
        assert_eq!(trade["factory"], sample["create"]["address"]);
        for (name, expected) in sample["expected"].as_object().unwrap() {
            assert_eq!(&trade[name], expected);
        }
    }
}
