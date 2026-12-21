use std::sync::Arc;

use deltalake_core::kernel::Action;

use super::*;
use crate::table::Progress;
use crate::testing::derived::{create, day, foreign_commit, pinned, rows, temp_root, write};
use crate::Settings;

async fn fixture() -> (tempfile::TempDir, Config, Table) {
    let (tmp, root) = temp_root();
    let out = root.join("protocols");
    let config = Settings {
        source: Some(root.join("raw").display().to_string()),
        output: Some(out.display().to_string()),
        tier: tables::Tier::Protocols,
        ..Settings::new()
    }
    .check(&|_| None)
    .unwrap();
    let table = create(&out, tables::find(uniswap_v2::PAIR_CREATED.table).unwrap()).await;
    (tmp, config, table)
}

fn progress(head: i64) -> Progress {
    Progress {
        low: day(20),
        first: 100,
        head,
        version: uniswap_v2::PAIR_CREATED.decoder_version,
    }
}

async fn creations(config: &Config, pin: &Pinned, through: u32) -> Result<Input> {
    open(
        config,
        pin,
        uniswap_v2::PAIR_CREATED.table,
        150,
        day(through),
    )
    .await
}

async fn file(table: &Table, kind: FileKind, date: u32, block: i64) -> Action {
    let batch = rows(table.spec(), block..=block, 1, "creation");
    let mut cols = batch.columns().to_vec();
    let time = day(date)
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_micros();
    cols[2] = Arc::new(TimestampMicrosecondArray::from(vec![time]).with_timezone("UTC"));
    let batch = RecordBatch::try_new(batch.schema(), cols).unwrap();
    let mut written = write(table, day(date), kind, &batch).await;
    Action::Add(written.files.pop().unwrap())
}

async fn blocks(input: &Input, pin: &Pinned, since: u32) -> Vec<i64> {
    let mut found = Vec::new();
    for day in input.days(day(since)) {
        input
            .scan_day(pin, day, async |batch| {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                found.extend_from_slice(values.values());
                Ok(())
            })
            .await
            .unwrap();
    }
    found
}

#[tokio::test]
async fn require_full_coverage_and_matching_source_even_without_events() {
    let (_tmp, config, mut table) = fixture().await;
    let pin = pinned(350);
    assert!(creations(&config, &pin, 21).await.is_err());
    for incomplete in [
        progress(299),
        Progress {
            first: 151,
            ..progress(300)
        },
        Progress {
            low: day(21),
            first: 200,
            ..progress(300)
        },
        Progress {
            version: uniswap_v2::PAIR_CREATED.decoder_version + 1,
            ..progress(300)
        },
    ] {
        foreign_commit(&mut table, vec![], incomplete.transactions()).await;
        assert!(creations(&config, &pin, 21).await.is_err());
    }
    foreign_commit(&mut table, vec![], progress(300).transactions()).await;
    let input = creations(&config, &pin, 21).await.unwrap();
    assert!(blocks(&input, &pin, 20).await.is_empty());
    assert!(creations(&config, &pin, 22).await.is_err());
    let other = Pinned {
        table_id: "rebuilt".into(),
        ..pin
    };
    assert!(creations(&config, &other, 21).await.is_err());
}

#[tokio::test]
async fn an_unsealed_registry_day_blocks_later_swaps() {
    let (_tmp, config, mut table) = fixture().await;
    let append = file(&table, FileKind::Append, 20, 155).await;
    foreign_commit(&mut table, vec![append], progress(300).transactions()).await;
    let error = creations(&config, &pinned(350), 21).await.err().unwrap();
    assert!(error.to_string().contains("unsealed"));
}

#[tokio::test]
async fn reject_a_timestamp_outside_the_committed_partition_before_delivery() {
    let (_tmp, config, mut table) = fixture().await;
    let pin = pinned(350);
    // The fixture's default timestamps are on the 21st. The block number
    // and Delta partition both agree with the 20th.
    let wrong_day = rows(table.spec(), 155..=155, 1, "bad timestamp");
    let written = write(&table, day(20), FileKind::Whole, &wrong_day).await;
    let actions = written.files.into_iter().map(Action::Add).collect();
    foreign_commit(&mut table, actions, progress(300).transactions()).await;
    let input = creations(&config, &pin, 21).await.unwrap();
    let error = input
        .scan_day(&pin, day(20), async |_| panic!("delivered invalid row"))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("outside its pinned date"));
}

#[tokio::test]
async fn follow_active_files_in_block_order_and_detect_replacements_only_in_covered_dates() {
    let (_tmp, config, mut table) = fixture().await;
    let pin = pinned(450);
    let files = vec![
        file(&table, FileKind::Whole, 21, 222).await,
        file(&table, FileKind::Whole, 20, 159).await,
        file(&table, FileKind::Whole, 20, 152).await,
    ];
    let _uncommitted = file(&table, FileKind::Whole, 20, 180).await;
    foreign_commit(&mut table, files, progress(300).transactions()).await;
    let before = creations(&config, &pin, 21).await.unwrap();
    assert_eq!(blocks(&before, &pin, 20).await, [152, 159, 222]);
    let later = file(&table, FileKind::Whole, 22, 315).await;
    foreign_commit(&mut table, vec![later], progress(400).transactions()).await;
    let after = creations(&config, &pin, 22).await.unwrap();
    assert_eq!(before.digest(day(21)), after.digest(day(21)));
    assert_eq!(blocks(&after, &pin, 21).await, [222, 315]);

    let mut replace: Vec<_> = table
        .date_removes(day(21))
        .unwrap()
        .into_iter()
        .map(|(_, remove)| Action::Remove(remove))
        .collect();
    replace.push(file(&table, FileKind::Whole, 21, 277).await);
    foreign_commit(&mut table, replace, progress(400).transactions()).await;
    let rebuilt = creations(&config, &pin, 22).await.unwrap();
    assert_eq!(before.digest(day(20)), rebuilt.digest(day(20)));
    assert_ne!(before.digest(day(21)), rebuilt.digest(day(21)));
    assert_eq!(blocks(&before, &pin, 21).await, [222]);
    assert_eq!(blocks(&rebuilt, &pin, 21).await, [277, 315]);
}

#[test]
fn all_decoded_trade_events_have_an_adapter_and_all_manifest_names_round_trip() {
    use std::collections::BTreeSet;
    use Family::*;
    let families = [
        V1,
        V2,
        DyorV2,
        RingV2,
        Dyorpump,
        Goliath,
        Velodrome,
        V3,
        KyberElastic,
        VelodromeSlipstream,
        AeroSlipstream,
        AerodromeSlipstream,
        PancakeswapV3,
        V4,
        Eulerswap,
        Erc4626Hook,
        Aerodrome,
        Traderjoe,
        Balancer,
        Bancor,
        Cow,
        Curvefi,
        Dodo,
        Woofi,
        SupernovaAlgebra,
        Algebra,
        Metric,
        Fluid,
        DodoV2,
        BalancerV1,
        BalancerV2,
        CurveCryptoNg,
        MaverickV2,
    ];
    // Keep the shared tables and every per-family registry disjoint from
    // each other and from the decoded catalog as new adapters arrive.
    let mut outputs = BTreeSet::from([
        crate::swaps::SWAPS.to_owned(),
        crate::swaps::POOLS.to_owned(),
    ]);
    let mut mapped = BTreeSet::new();
    for family in families {
        if family.execution_type() == "pool" {
            assert!(outputs.insert(format!("{}_pools", family.protocol())));
        }
        let id = serde_json::to_value(family).unwrap();
        assert_eq!(id, family.protocol());
        assert_eq!(serde_json::from_value::<Family>(id).unwrap(), family);
        if let Some(creation) = family.creation() {
            assert!(tables::find(creation).is_some());
        }
        assert!(!family.trades().is_empty());
        for name in family.trades().iter().copied().chain(family.hook_event()) {
            if !mapped.insert(name) {
                assert_eq!(
                    name,
                    match family {
                        DyorV2 | RingV2 | Dyorpump => uniswap_v2::SWAP.table,
                        Aerodrome => aerodrome::SWAP.table,
                        KyberElastic | VelodromeSlipstream | AeroSlipstream
                        | AerodromeSlipstream | SupernovaAlgebra => uniswap_v3::SWAP.table,
                        Eulerswap | Erc4626Hook => uniswap_v4::SWAP.table,
                        _ => panic!("unexpected shared input"),
                    }
                );
            }
        }
    }
    for output in outputs {
        assert!(
            tables::find(&output).is_none(),
            "reserved swap output {output}"
        );
    }
    let events: BTreeSet<_> = tables::protocols::events()
        .iter()
        .filter(|e| {
            matches!(
                e.name,
                "Swap"
                    | "TokenPurchase"
                    | "EthPurchase"
                    | "Conversion"
                    | "Trade"
                    | "TokenExchange"
                    | "OrderHistory"
                    | "HookSwap"
                    | "WooSwap"
                    | "DODOSwap"
                    | "LOG_SWAP"
                    | "Swapped"
                    | "PoolSwap"
            )
        })
        .map(|e| e.table)
        .collect();
    assert_eq!(events.len(), 26);
    assert_eq!(mapped, events);
}

#[test]
fn manifest_binds_registry_roles_and_reviewed_assets_to_the_right_deployments() {
    use crate::swaps::Manifest;
    use crate::tables::testing::address;
    use serde_json::json;

    let pin = pinned(350);
    let valid = |factories: serde_json::Value| {
        let manifest: Manifest =
            serde_json::from_value(json!({"chain": pin.chain, "factories": factories})).unwrap();
        manifest.approved(&pin, 299).is_ok()
    };
    for (release, ok) in [
        ("2.1", true),
        ("10.12", true),
        ("v2_1", false),
        ("2.01", false),
        ("2.1.0", false),
    ] {
        let manifest: Manifest = serde_json::from_value(json!({
            "chain": pin.chain, "release": release,
            "factories": [{"protocol": "uniswap_v2", "address": address(1), "from_block": 100}]
        }))
        .unwrap();
        assert_eq!(manifest.approved(&pin, 299).is_ok(), ok, "{release}");
    }
    let assets = [address(3), address(2), address(1)];
    for protocol in ["woofi", "bancor", "curvefi"] {
        let direct = json!({"protocol": protocol, "address":address(4), "from_block":0});
        let mut reviewed = direct.clone();
        reviewed["assets"] = json!(assets);
        assert!(valid(json!([reviewed])));
        assert_eq!(valid(json!([direct])), protocol != "curvefi");
        for list in [
            json!([]),
            json!([address(3)]),
            json!([address(3), address(3)]),
        ] {
            reviewed["assets"] = list;
            assert!(!valid(json!([reviewed])));
        }
    }
    for (protocol, role) in [
        ("balancer", "vault"),
        ("bancor", "factory"),
        ("bancor", "legacy_factory"),
    ] {
        let mut entry =
            json!({"protocol": protocol, "address":address(4), "from_block":100, "role":role});
        assert!(valid(json!([entry])));
        assert!(!valid(
            json!([entry, {"protocol":protocol, "address":address(5),"from_block":100}])
        ));
        entry["from_block"] = json!(0);
        assert!(!valid(json!([entry])));
        entry["from_block"] = json!(100);
        entry["assets"] = json!(assets);
        assert!(!valid(json!([entry])));
    }
    for (protocol, role) in [
        ("balancer", "factory"),
        ("bancor", "vault"),
        ("woofi", "legacy_factory"),
    ] {
        assert!(!valid(
            json!([{"protocol":protocol,"address":address(4),"from_block":100,"role":role}])
        ));
    }
}

#[test]
fn hook_pools_are_unique_and_belong_to_a_reviewed_manager() {
    use crate::swaps::Manifest;
    use crate::tables::testing::address;
    use serde_json::json;
    let pin = pinned(350);
    let approved = |protocol: &str, hooks: serde_json::Value| {
        let manifest: Manifest = serde_json::from_value(json!({
            "chain":pin.chain, "factories":[{"protocol":protocol, "address":address(1),"from_block":100,"hooks":hooks}]
        })).unwrap();
        manifest
            .approved(&pin, 299)
            .map(|v| serde_json::to_string(&v).unwrap())
    };
    let euler = json!({"protocol":"eulerswap","address":address(2),"pool_id":format!("0x{:064x}",5),"from_block":101});
    let erc = json!({"protocol":"erc4626_hook","address":address(3),"pool_id":format!("0x{:064x}",6),"from_block":102});
    assert_eq!(
        approved("uniswap_v4", json!([euler, erc])).unwrap(),
        approved("uniswap_v4", json!([erc, euler])).unwrap()
    );
    let mut direct = euler.clone();
    direct["direct"] = json!(true);
    assert!(!approved("uniswap_v4", json!([euler]))
        .unwrap()
        .contains("direct"));
    assert!(approved("uniswap_v4", json!([direct]))
        .unwrap()
        .contains("direct"));
    let mut collision = euler.clone();
    collision["pool_id"] = erc["pool_id"].clone();
    assert!(approved("uniswap_v4", json!([direct, collision])).is_err());
    direct["protocol"] = json!("erc4626_hook");
    assert!(approved("uniswap_v4", json!([direct])).is_err());
    assert!(approved("uniswap_v4", json!([euler, euler])).is_err());
    assert!(approved("dyorswap_v2", json!([euler])).is_err());
    assert!(approved("eulerswap", json!([])).is_err());
    assert!(!approved("uniswap_v4", json!([])).unwrap().contains("hooks"));
    for (key, value) in [
        ("protocol", json!("uniswap_v4")),
        ("address", json!(address(0))),
        ("pool_id", json!(address(1))),
        ("pool_id", json!(format!("0x{:064x}", 0))),
        ("from_block", json!(99)),
        ("from_block", json!(300)),
    ] {
        let mut invalid = euler.clone();
        invalid[key] = value;
        assert!(approved("uniswap_v4", json!([invalid])).is_err(), "{key}");
    }
}

#[test]
fn approved_factory_roles_and_custom_deployers_are_required() {
    use crate::swaps::Manifest;
    use crate::tables::testing::address;
    use serde_json::json;
    let pin = pinned(350);
    let valid = |protocol, role: Option<&str>, deployers: Vec<String>| {
        let manifest: Manifest = serde_json::from_value(json!({
            "chain":pin.chain,
            "factories":[{"protocol":protocol,"address":address(1),"from_block":100,
                          "role":role,"custom_deployers":deployers}]
        }))
        .unwrap();
        manifest.approved(&pin, 350).is_ok()
    };
    for (protocol, role) in [
        ("curve_crypto_ng", "tricrypto"),
        ("curve_crypto_ng", "twocrypto"),
        ("dodo_v2", "dpp"),
        ("dodo_v2", "dvm"),
        ("dodo_v2", "dsp"),
    ] {
        assert!(valid(protocol, Some(role), vec![]));
        assert!(!valid(protocol, None, vec![]));
        assert!(!valid("balancer_v2", Some(role), vec![]));
    }
    assert!(valid(
        "supernova_algebra",
        None,
        vec![address(3), address(2)]
    ));
    assert!(!valid("supernova_algebra", None, vec![]));
    assert!(!valid("supernova_algebra", None, vec![address(0)]));
    assert!(!valid(
        "supernova_algebra",
        None,
        vec![address(3), address(3)]
    ));
    assert!(!valid("algebra", None, vec![address(3)]));
}
