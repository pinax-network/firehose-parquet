//! Real receipt payloads with dates and block heights compressed for local replay.
use super::*;
use fireparq_derive::tables::protocols::{curve as ng, propamm};
use serde_json::Value;

#[tokio::test(flavor = "multi_thread")]
async fn classic_ring_launch_pools_and_tricrypto_keep_the_registered_assets() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("unichain_extra.json")).unwrap();
    let mut manifest: Value = serde_json::from_str(include_str!(
        "../../../docs/examples/swaps/unichain-2.2.json"
    ))
    .unwrap();
    let factories = manifest["factories"].as_array_mut().unwrap();
    factories.retain(|f| cases.iter().any(|c| c["factory"] == f["address"]));
    assert_eq!(factories.len(), 4);
    for f in factories {
        let c = cases.iter().find(|c| c["factory"] == f["address"]).unwrap();
        assert_eq!(f["protocol"], c["protocol"]);
        assert_eq!(f["from_block"], c["from_block"]);
        f["from_block"] = json!(100);
    }
    let n: usize = cases
        .iter()
        .map(|c| c["executions"].as_array().unwrap().len())
        .sum();
    let chain = ProtoChain::new(CREATED, 100, n as u64);
    let last = chain.first_of(3);
    let mut blocks = chain.empty(last..=last).blocks(100..=last);
    for b in &mut blocks[cases.len()..n] {
        venues::inject(b, &[]);
    }
    let mut i = n;
    for (j, c) in cases.iter().enumerate() {
        let logs = &c["logs"];
        // DyorPump creates a separate DYORSwap pair in the same receipt.
        // Only the launch registration qualifies under this manifest.
        let mut births: Vec<Value> = logs
            .as_object()
            .unwrap()
            .iter()
            .filter(|(name, _)| name.ends_with("_created"))
            .map(|(_, v)| v.clone())
            .collect();
        births.sort_by_key(|v| {
            u64::from_str_radix(&v["logIndex"].as_str().unwrap()[2..], 16).unwrap()
        });
        ethereum::inject(&mut blocks[j], &births, &c["origins"]);
        for expected in c["executions"].as_array().unwrap() {
            let trade = &logs[expected["log"].as_str().unwrap()];
            ethereum::inject(&mut blocks[i], std::slice::from_ref(trade), &c["origins"]);
            i += 1;
        }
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
        [
            v2::PAIR_CREATED,
            v2::SWAP,
            aero::POOL_CREATED,
            aero::SWAP,
            ng::TRICRYPTO_POOL_DEPLOYED,
            ng::TWOCRYPTO_POOL_DEPLOYED,
            ng::CRYPTOSWAP_NG_TOKEN_EXCHANGE,
        ],
    )
    .await;
    std::fs::write(dir.path().join("factories.json"), manifest.to_string()).unwrap();
    derive(&dir, TRADED).await.assert_ok();
    let root = dir.root("protocols");
    let pools = DerivedTable::open(&root, "pools")
        .await
        .rows_of(CREATED)
        .await;
    let swaps = DerivedTable::open(&root, "swaps")
        .await
        .rows_of(TRADED)
        .await;
    assert_eq!(pools.len(), cases.len());
    assert_eq!(swaps.len(), n);
    for c in &cases {
        let pool = pools.one(&[("pool", c["pool"].clone())]);
        for key in ["factory", "protocol", "assets"] {
            assert_eq!(pool[key], c[key]);
        }
        for e in c["executions"].as_array().unwrap() {
            let raw = &c["logs"][e["log"].as_str().unwrap()];
            let row = swaps.one(&[
                ("tx_hash", raw["transactionHash"].clone()),
                ("pool", c["pool"].clone()),
            ]);
            assert_eq!(row["execution_type"], "pool");
            assert_eq!(row["protocol"], c["protocol"]);
            for key in [
                "input_token",
                "output_token",
                "input_amount",
                "output_amount",
            ] {
                assert_eq!(row[key], e[key]);
            }
            if c["protocol"] == "velodrome" {
                assert_eq!(
                    row["user"],
                    format!("0x{}", &raw["topics"][1].as_str().unwrap()[26..])
                );
            } else {
                assert_eq!(
                    row["user"],
                    c["origins"][raw["transactionHash"].as_str().unwrap()]
                );
            }
        }
    }
    let mut snapshots = Vec::new();
    for name in [
        "swaps",
        "pools",
        "velodrome_pools",
        "ring_v2_pools",
        "dyorpump_pools",
        "curve_crypto_ng_pools",
    ] {
        snapshots.push(DerivedTable::open(&root, name).await);
    }
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    for before in snapshots {
        let after = DerivedTable::open(&root, &before.name).await;
        assert_eq!(after.version, before.version, "{}", before.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn goliath_requires_a_reviewed_emitter_and_does_not_invent_a_vault() {
    let fixture: Value = serde_json::from_str(include_str!("goliath.json")).unwrap();
    let mut blocks = ProtoChain::new(CREATED, 100, 2)
        .empty(102..=102)
        .blocks(100..=102);
    let logs = fixture["logs"].as_array().unwrap();
    // Both venues emit the identical ABI. Only one of them is enabled.
    ethereum::inject(&mut blocks[0], logs, &fixture["origins"]);
    ethereum::inject(&mut blocks[1], logs, &fixture["origins"]);
    let dir = Scratch::new();
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("mainnet"),
    )
    .await;
    decode(&dir, [propamm::SWAPPED]).await;
    let mut manifest: Value = serde_json::from_str(include_str!(
        "../../../docs/examples/swaps/ethereum-goliath.json"
    ))
    .unwrap();
    let emitter = &mut manifest["factories"][0];
    assert_eq!(emitter["address"], logs[2]["address"]);
    assert_eq!(emitter["from_block"], 26_122_996);
    emitter["from_block"] = json!(101);
    std::fs::write(dir.path().join("factories.json"), manifest.to_string()).unwrap();
    derive(&dir, CREATED).await.assert_ok();
    let root = dir.root("protocols");
    let swaps = DerivedTable::open(&root, "swaps").await.rows().await;
    assert_eq!(swaps.len(), 1);
    let row = swaps.one(&[("protocol", json!("goliath"))]);
    assert_eq!(row["execution_type"], "route");
    assert_eq!(row["user"], "0xa245f2b9165a2f90cfba0ee52f80eb0a3f2a4328");
    assert_eq!(row["input_token"], logs[0]["address"]);
    assert_eq!(row["output_token"], logs[1]["address"]);
    for (key, idx) in [("input_amount", 0), ("output_amount", 1)] {
        assert_eq!(
            row[key],
            u128::from_str_radix(&logs[idx]["data"].as_str().unwrap()[2..], 16)
                .unwrap()
                .to_string()
        );
    }
    assert_eq!(
        DerivedTable::open(&root, "pools").await.rows().await.len(),
        0
    );
    assert!(!DerivedTable::exists(&root, "goliath_pools").await);
}
