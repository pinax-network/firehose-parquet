//! Receipt payloads, transaction hashes and origins from Ethereum mainnet.
//! Rebuild the block envelopes and compress the dates for a local Delta replay.
use super::*;
use fireparq_derive::tables::protocols::{
    algebra, balancer, curve as ng, dodo, fluid, maverick_v2, metric,
};
use serde_json::Value;

const RECEIPTS: &str = include_str!("../../../derive/tests/fixtures/ethereum.json");
const ORIGINS: &str = include_str!("../../../derive/tests/fixtures/ethereum_from.json");

pub(super) fn inject(block: &mut eth::Block, payloads: &[Value], origins: &Value) {
    venues::inject(block, payloads);
    let tx = &mut block.transaction_traces[0];
    let hash = payloads[0]["transactionHash"].as_str().unwrap();
    assert!(payloads.iter().all(|row| row["transactionHash"] == hash));
    tx.hash = hex::decode(&hash[2..]).unwrap().into();
    tx.from = hex::decode(&origins[hash].as_str().unwrap()[2..])
        .unwrap()
        .into();
}

#[tokio::test(flavor = "multi_thread")]
async fn ethereum_receipts_decode_register_join_and_replay_once() {
    let logs: Value = serde_json::from_str(RECEIPTS).unwrap();
    let origins: Value = serde_json::from_str(ORIGINS).unwrap();
    let expected: Vec<Value> = serde_json::from_str(include_str!("ethereum.json")).unwrap();
    let count = expected.len();
    let chain = ProtoChain::new(CREATED, 100, count as u64);
    let last = chain.first_of(4);
    let mut blocks = chain.empty(last..=last).blocks(100..=last);
    let mut policy: Value = serde_json::from_str(include_str!(
        "../../../docs/examples/swaps/ethereum-expansion.json"
    ))
    .unwrap();
    let deployments = policy["factories"].as_array_mut().unwrap();
    assert_eq!(deployments.len(), count);
    for (i, case) in expected.iter().enumerate() {
        let creation = &logs[case["creation"].as_str().unwrap()];
        let trade = &logs[case["swap"].as_str().unwrap()];
        let deployment = deployments
            .iter_mut()
            .find(|d| d["address"] == creation["address"])
            .unwrap();
        assert_eq!(deployment["protocol"], case["protocol"]);
        assert_eq!(deployment["role"], case["role"]);
        let registered =
            u64::from_str_radix(&creation["blockNumber"].as_str().unwrap()[2..], 16).unwrap();
        assert!(deployment["from_block"].as_u64().unwrap() <= registered);
        // Only the activation changes in the compressed test chain.
        deployment["from_block"] = json!(100);
        let mut events = vec![creation.clone()];
        if case["protocol"] == "balancer_v2" {
            events.push(logs["balancer_v2_tokens"].clone());
        }
        inject(&mut blocks[i], &events, &origins);
        let mut trades = Vec::new();
        if case["protocol"] == "metric" {
            trades.push(logs["metric_bin"].clone());
        }
        trades.push(trade.clone());
        inject(&mut blocks[count + i], &trades, &origins);

        // Reload every family on the next closed date. A new execution of
        // the same shape has a different block key and a fresh tx envelope.
        venues::inject(&mut blocks[2 * count + i], std::slice::from_ref(trade));
    }
    let dir = Scratch::new();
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
            algebra::CUSTOM_POOL,
            algebra::POOL,
            algebra::SWAP,
            v3::SWAP,
            metric::POOL_CREATED,
            metric::SWAP,
            ng::TRICRYPTO_POOL_DEPLOYED,
            ng::TWOCRYPTO_POOL_DEPLOYED,
            ng::CRYPTOSWAP_NG_TOKEN_EXCHANGE,
            balancer::V1_LOG_NEW_POOL,
            balancer::V1_LOG_SWAP,
            balancer::V2_POOL_REGISTERED,
            balancer::V2_TOKENS_REGISTERED,
            balancer::V2_SWAP,
            fluid::DEX_T1_DEPLOYED,
            fluid::SWAP,
            maverick_v2::POOL_CREATED,
            maverick_v2::POOL_SWAP,
            dodo::NEW_DVM,
            dodo::NEW_DPP,
            dodo::NEW_DSP,
            dodo::DODO_SWAP,
        ],
    )
    .await;
    std::fs::write(dir.path().join("factories.json"), policy.to_string()).unwrap();
    let protocols = dir.root("protocols");
    for day in [TRADED, NEXT] {
        let run = derive(&dir, day).await;
        run.assert_ok();
        for c in run.of("coverage") {
            assert_eq!(c["excluded"], 0, "{c}");
        }
        let swaps = DerivedTable::open(&protocols, "swaps")
            .await
            .rows_of(day)
            .await;
        let pools = DerivedTable::open(&protocols, "pools")
            .await
            .rows_of(CREATED)
            .await;
        assert_eq!(swaps.len(), count);
        assert_eq!(pools.len(), count);
        for case in &expected {
            let key = [("pool", case["pool"].clone())];
            let swap = swaps.one(&key);
            let pool = pools.one(&key);
            let creation = &logs[case["creation"].as_str().unwrap()];
            let trade = &logs[case["swap"].as_str().unwrap()];
            assert_eq!(swap["execution_type"], "pool");
            assert_eq!(pool["assets"], case["assets"]);
            assert_eq!(pool["protocol"], case["protocol"]);
            assert_eq!(pool["tx_hash"], creation["transactionHash"]);
            assert_eq!(pool["factory"], creation["address"]);
            assert_eq!(swap["factory"], pool["factory"]);
            for field in [
                "protocol",
                "input_token",
                "input_amount",
                "output_token",
                "output_amount",
            ] {
                assert_eq!(swap[field], case[field], "{field}: {case}");
            }
            if day == TRADED {
                assert_eq!(swap["tx_hash"], trade["transactionHash"]);
                assert_eq!(
                    swap["user"],
                    origins[trade["transactionHash"].as_str().unwrap()]
                );
            }
            if case["protocol"] == "balancer_v2" || case["protocol"] == "dodo_v2" {
                assert!(pool["created_at"].is_null());
                assert!(pool["initiator"].is_null());
                assert_eq!(pool["evidence"], "registration");
                assert!(pool["creation_tx_hash"].is_null());
            } else {
                assert_eq!(pool["creation_tx_hash"], creation["transactionHash"]);
                assert_eq!(
                    pool["initiator"],
                    origins[creation["transactionHash"].as_str().unwrap()]
                );
            }
        }
        let replay = derive(&dir, day).await;
        replay.assert_ok();
        for name in ["swaps", "pools"] {
            assert_eq!(replay.table(name)["state"], "unchanged");
        }
    }
}
