//! Ethereum receipt logs with their original topics, data and emitters.
//! A synthetic transaction envelope isolates the event decoder.

use super::*;
use crate::tables::protocols::{algebra, balancer, curve, dodo, fluid, maverick_v2, metric};
use std::collections::BTreeMap;

fn receipts() -> BTreeMap<String, Log> {
    #[derive(serde::Deserialize)]
    struct Receipt {
        address: String,
        topics: Vec<String>,
        data: String,
    }
    let logs: BTreeMap<String, Receipt> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/ethereum.json"
    )))
    .unwrap();
    logs.into_iter()
        .enumerate()
        .map(|(i, (key, receipt))| {
            let mut log = Log::transfer(i as i64, 1, 2, receipt.data);
            log.address = receipt.address;
            assert!(receipt.topics.len() <= log.topics.len());
            log.topics = std::array::from_fn(|i| receipt.topics.get(i).cloned());
            if log.data.as_deref() == Some("0x") {
                log.data = None;
            }
            (key, log)
        })
        .collect()
}

#[test]
fn ethereum_receipts_reach_their_exact_table_and_reject_trailing_words() {
    let fixtures = receipts();
    // Each raw layout has a real example. A bin notification is an
    // intermediate result, and the older Algebra swap stays in V3.
    for (key, event) in [
        ("algebra_pool", &algebra::POOL),
        ("algebra_custom_pool", &algebra::CUSTOM_POOL),
        ("algebra_swap", &algebra::SWAP),
        ("algebra_v3_swap", &uniswap_v3::SWAP),
        ("balancer_v1_created", &balancer::V1_LOG_NEW_POOL),
        ("balancer_v1", &balancer::V1_LOG_SWAP),
        ("balancer_v2_created", &balancer::V2_POOL_REGISTERED),
        ("balancer_v2_tokens", &balancer::V2_TOKENS_REGISTERED),
        ("balancer_v2", &balancer::V2_SWAP),
        ("curve_created", &curve::TRICRYPTO_POOL_DEPLOYED),
        ("twocrypto_created", &curve::TWOCRYPTO_POOL_DEPLOYED),
        ("curve_extended", &curve::CRYPTOSWAP_NG_TOKEN_EXCHANGE),
        ("twocrypto_swap", &curve::CRYPTOSWAP_NG_TOKEN_EXCHANGE),
        ("dodo_dpp", &dodo::NEW_DPP),
        ("dodo_dvm", &dodo::NEW_DVM),
        ("dodo_dsp", &dodo::NEW_DSP),
        ("dodo_pool", &dodo::DODO_SWAP),
        ("dpp_swap", &dodo::DODO_SWAP),
        ("dvm_swap", &dodo::DODO_SWAP),
        ("fluid_created", &fluid::DEX_T1_DEPLOYED),
        ("fluid", &fluid::SWAP),
        ("maverick_created", &maverick_v2::POOL_CREATED),
        ("maverick_pool", &maverick_v2::POOL_SWAP),
        ("metric_created", &metric::POOL_CREATED),
        ("metric_swap", &metric::SWAP),
    ] {
        let log = &fixtures[key];
        assert_eq!(log.topics[0].as_deref(), Some(event.topic0), "{key}");
        assert_eq!(rejected(event, log.clone()), None, "{key}");
        let extra = format!("{}{}", log.data.as_deref().unwrap_or("0x"), "00".repeat(32));
        assert!(
            rejected(event, log.clone().data(Some(extra))).is_some(),
            "{key}"
        );
    }
    assert!(protocols::events()
        .iter()
        .all(|event| fixtures["metric_bin"].topics[0].as_deref() != Some(event.topic0)));
}

#[test]
fn ethereum_preserves_indexed_keys_signed_deltas_and_nested_parameters() {
    let fixtures = receipts();
    let value = |key: &str, event: &Event, column| {
        let (rows, counts) = derived(event, std::slice::from_ref(&fixtures[key]));
        assert_eq!(counts.rows, 1, "{key}");
        cell(&rows, column, 0)
    };
    assert_eq!(
        value("algebra_custom_pool", &algebra::CUSTOM_POOL, "deployer"),
        "0x1c798614ef4c6a8f8a1aab25785714933e59e963"
    );
    assert_eq!(
        value("algebra_swap", &algebra::SWAP, "amount0"),
        "-3635988037760084"
    );
    assert_eq!(value("algebra_swap", &algebra::SWAP, "override_fee"), "139");
    assert_eq!(
        value("balancer_v1", &balancer::V1_LOG_SWAP, "token_amount_out"),
        "2339698969189818550"
    );
    let id = value("balancer_v2", &balancer::V2_SWAP, "pool_id");
    assert_eq!(
        id,
        value(
            "balancer_v2_created",
            &balancer::V2_POOL_REGISTERED,
            "pool_id"
        )
    );
    assert_eq!(
        id,
        value(
            "balancer_v2_tokens",
            &balancer::V2_TOKENS_REGISTERED,
            "pool_id"
        )
    );
    assert_eq!(
        value("dodo_pool", &dodo::DODO_SWAP, "from_amount"),
        "47298134000000000000"
    );
    assert_eq!(value("fluid", &fluid::SWAP, "swap0to1"), "false");
    assert_eq!(
        value("fluid_created", &fluid::DEX_T1_DEPLOYED, "dex_id"),
        "12"
    );
    assert_eq!(
        value("fluid_created", &fluid::DEX_T1_DEPLOYED, "dex"),
        fixtures["fluid"].address
    );
    assert_eq!(
        value("maverick_pool", &maverick_v2::POOL_SWAP, "params"),
        "{amount: 152594150, token_a_in: true, exact_output: false, tick_limit: 2147483647}"
    );
    assert_eq!(
        value("metric_created", &metric::POOL_CREATED, "pool_address"),
        fixtures["metric_swap"].address
    );
    assert_eq!(
        value("metric_swap", &metric::SWAP, "amount_deltas"),
        "115792089237316195423570984969209984360113427451195546838017255420757253328903"
    );
    assert_eq!(
        value(
            "curve_extended",
            &curve::CRYPTOSWAP_NG_TOKEN_EXCHANGE,
            "tokens_bought"
        ),
        "132607862925838531286"
    );
    assert_eq!(
        value("twocrypto_created", &curve::TWOCRYPTO_POOL_DEPLOYED, "name"),
        "fynd-pilot wethusdc"
    );
}

#[test]
fn curve_strings_require_canonical_tails_and_valid_utf8() {
    let event = &curve::TRICRYPTO_POOL_DEPLOYED;
    let good = receipts().remove("curve_created").unwrap();
    let data = good.data.as_ref().unwrap();
    // Replace the six bytes of TriCRV with three two-byte characters.
    let unicode = good
        .clone()
        .data(Some(data.replace("547269435256", "c3a9c3a9c3a9")));
    let bad_text = good
        .clone()
        .data(Some(data.replace("547269435256", "ff7269435256")));
    let bad_padding = good
        .clone()
        .data(Some(data.replace("54726943525600", "54726943525601")));
    // Two strings pointing to the same tail, followed by unused bytes.
    let mut alias = data.clone();
    alias.replace_range(2 + 2 * 64..2 + 3 * 64, &data[2 + 64..2 + 2 * 64]);
    let overlap = good.clone().data(Some(alias));
    let (rows, counts) = derived(event, &[bad_text, unicode, bad_padding, overlap, good]);
    assert_eq!(counts.rejected("encoding"), 3);
    assert_eq!(cells(&rows, "name"), ["ééé", "TriCRV"]);
    assert_eq!(cells(&rows, "symbol"), ["crvUSDETHCRV", "crvUSDETHCRV"]);
}

#[test]
fn maverick_rejects_noncanonical_nested_booleans_and_tick_extension() {
    let event = &maverick_v2::POOL_SWAP;
    let good = receipts().remove("maverick_pool").unwrap();
    let bad = |i: usize, n: u128| {
        let mut data = good.data.clone().unwrap();
        let start = 2 + 64 * i;
        data.replace_range(start..start + 64, &format!("{n:064x}"));
        good.clone().data(Some(data))
    };
    // A negative int32 must be sign-extended to the entire word.
    let (rows, counts) = derived(event, &[bad(3, 2), bad(4, 2), bad(5, 0x80000000), good]);
    assert_eq!(counts.rejected("encoding"), 3);
    assert_eq!(cells(&rows, "amount_out"), ["152595650788327734469"]);
}

#[test]
fn enso_route_with_the_same_topic_is_not_a_balancer_vault_swap() {
    // Ethereum 26,660,692, block log 1559. Only the route ID is indexed.
    let mut route = Log::transfer(0,1,2,"0x0000000000000000000000001abaea1f7c830bd89acc67ec4af516284b1bc33c000000000000000000000000a0b86991c6218b36c1d19d4a2e9eb0ce3606eb480000000000000000000000000000000000000000000000000000000002cd8c3b0000000000000000000000000000000000000000000000000000000002fe04ac".to_owned());
    route.address = "0xf76354d525cb238382168d64f6ee73c2b3afd6b5".into();
    route.topics = [
        Some(balancer::V2_SWAP.topic0.into()),
        Some("0x656e736f2d666173742d76310000000000000000000000000000000000000000".into()),
        None,
        None,
    ];
    let (batch, _) = derived(&balancer::V2_SWAP, &[route]);
    assert_eq!(batch.num_rows(), 0);
}
