//! Real Unichain event payloads in short, reconstructed block envelopes.
//! Keep multiple direct executions sharing a transaction distinct.
use super::*;
use fireparq_derive::tables::protocols::eulerswap;
use serde_json::Value;
use std::collections::BTreeMap;

#[tokio::test(flavor = "multi_thread")]
async fn direct_euler_requires_initialization_and_never_reuses_a_manager_leg() {
    let fixture: Value = serde_json::from_str(include_str!("unichain_euler.json")).unwrap();
    let mut manifest: Value = serde_json::from_str(include_str!(
        "../../../docs/examples/swaps/unichain-2.2.json"
    ))
    .unwrap();
    let factories = manifest["factories"].as_array_mut().unwrap();
    factories.retain(|f| f["protocol"] == "uniswap_v4");
    let manager = &mut factories[0];
    assert_eq!(manager["address"], fixture["manager"]);
    manager["from_block"] = json!(100);
    let hooks = manager["hooks"].as_array_mut().unwrap();
    assert_eq!(
        hooks
            .iter()
            .filter(|h| h["protocol"] == "eulerswap")
            .count(),
        17
    );
    hooks.retain(|h| {
        fixture["pools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["pool_id"] == h["pool_id"])
    });
    assert_eq!(hooks.len(), 7);
    let chain = ProtoChain::new(CREATED, 100, 14);
    let mut blocks = chain.empty(128..=128).blocks(100..=128);
    let logs = &fixture["logs"];
    for (i, proof) in fixture["pools"].as_array().unwrap().iter().enumerate() {
        let hook = hooks
            .iter_mut()
            .find(|h| h["pool_id"] == proof["pool_id"])
            .unwrap();
        assert_eq!(hook["address"], proof["address"]);
        assert_eq!(hook["from_block"], proof["from_block"]);
        hook["from_block"] = json!(100 + i);
        let init = &logs[proof["initialize"].as_str().unwrap()];
        let deployed = &logs[proof["deployed"].as_str().unwrap()];
        assert_eq!(deployed["address"], fixture["factory"]);
        ethereum::inject(
            &mut blocks[i],
            &[init.clone(), deployed.clone()],
            &fixture["origins"],
        );
    }
    for block in &mut blocks[7..14] {
        venues::inject(block, &[]);
    }
    let mut txs = BTreeMap::<&str, Vec<Value>>::new();
    let expected = fixture["executions"].as_array().unwrap();
    for leg in expected {
        txs.entry(leg["tx"].as_str().unwrap())
            .or_default()
            .push(logs[leg["log"].as_str().unwrap()].clone());
    }
    assert_eq!(txs.len(), 13);
    for (i, events) in txs.values().enumerate() {
        ethereum::inject(&mut blocks[14 + i], events, &fixture["origins"]);
    }

    // The same pool's adjacent zero-delta V4 anchor makes a direct
    // claim ambiguous. An unapproved emitter, a zero recipient and a
    // manager recipient without an anchor must also fail closed.
    let anchored: Value = serde_json::from_str(include_str!("venues.json")).unwrap();
    let manager_leg = &anchored["trades"][3];
    let anchor = &anchored["trades"][4];
    let mut ambiguous = manager_leg.clone();
    ambiguous["topics"][2] = json!(format!("0x{:064x}", 3));
    let mut unknown = ambiguous.clone();
    unknown["address"] = json!(address(9));
    let mut zero = ambiguous.clone();
    zero["topics"][2] = json!(format!("0x{:064x}", 0));
    venues::inject(
        &mut blocks[27],
        &[
            ambiguous,
            anchor.clone(),
            unknown,
            zero,
            manager_leg.clone(),
            manager_leg.clone(),
            anchor.clone(),
        ],
    );

    let dir = Scratch::new();
    build(
        &dir.lake(),
        dir.path(),
        &blocks,
        &Build::of_chain("unichain"),
    )
    .await;
    decode(&dir, [v4::INITIALIZE, v4::SWAP, eulerswap::SWAP]).await;
    let path = dir.path().join("factories.json");
    std::fs::write(&path, manifest.to_string()).unwrap();
    let run = derive(&dir, TRADED).await;
    run.assert_ok();
    let root = dir.root("protocols");
    let pools = DerivedTable::open(&root, "pools")
        .await
        .rows_of(CREATED)
        .await;
    assert_eq!(pools.len(), 7);
    let rows = DerivedTable::open(&root, "swaps")
        .await
        .rows_of(TRADED)
        .await;
    assert_eq!(expected.len(), 15);
    assert_eq!(rows.len(), 16);
    let via_manager = rows.one(&[("contract_address", fixture["manager"].clone())]);
    assert_eq!(via_manager["block_index"], 6);
    for leg in expected {
        let swap = rows.one(&[
            ("tx_hash", leg["tx"].clone()),
            ("pool", leg["pool_id"].clone()),
        ]);
        let pool = pools.one(&[("pool", leg["pool_id"].clone())]);
        assert_eq!(pool["protocol"], "eulerswap");
        assert_eq!(pool["hooks"], leg["pool"]);
        assert_eq!(swap["contract_address"], leg["pool"]);
        assert_eq!(swap["factory"], fixture["manager"]);
        assert_eq!(swap["factory"], pool["factory"]);
        assert_eq!(
            swap["user"],
            fixture["origins"][leg["tx"].as_str().unwrap()]
        );
        assert_eq!(swap["input_amount"], leg["net"]);
        assert_eq!(swap["output_amount"], leg["amount_out"]);
        assert_eq!(swap["input_token"], leg["asset_in"]);
        assert_eq!(swap["output_token"], leg["asset_out"]);
    }
    let replay = derive(&dir, TRADED).await;
    replay.assert_ok();
    assert_eq!(replay.table("swaps")["state"], "unchanged");
    // Changing direct coverage must not append to the same policy.
    manifest["factories"][0]["hooks"][0]["direct"] = json!(false);
    std::fs::write(path, manifest.to_string()).unwrap();
    assert_refused(&dir, TRADED).await;
}
