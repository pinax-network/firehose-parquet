use super::*;
use proto::pb::evm::{
    balance_state::v1::{BlockClock, ModelEpoch},
    balances::v1::Balance,
};

const AAVE: &str = include_str!("../../../docs/examples/lending/aave-governance.json");
const CETH: &str = include_str!("../../../docs/examples/lending/ceth.json");

#[test]
fn qualification_requires_an_exact_nonempty_chain_and_an_applicable_model() {
    let mut m: Manifest = serde_json::from_str(AAVE).unwrap();
    assert!(matches!(m.validate(), Ok(Model::Governance(_))));
    m.check_identity(m.first_block, &m.block_hashes[0], &m.parent_hash)
        .unwrap();
    m.check_identity(m.first_block + 1, &m.block_hashes[1], &m.block_hashes[0])
        .unwrap();
    assert!(m
        .check_identity(m.first_block + 1, &m.block_hashes[1], &m.parent_hash)
        .is_err());
    assert!(m
        .check_identity(m.first_block, &m.block_hashes[1], &m.parent_hash)
        .is_err());
    assert!(m
        .check_identity(m.last() + 1, &m.block_hashes[1], &m.parent_hash)
        .is_err());
    m.protocol = "compound_v2".into();
    assert!(m.validate().is_err());
    m.protocol = "aave_governance".into();
    m.block_hashes[0] = m.parent_hash.clone();
    assert!(m.validate().is_err());
    m.block_hashes.clear();
    assert!(m.validate().is_err());
    m.block_hashes.push(format!("0x{}", "00".repeat(32)));
    assert!(m.validate().is_err());
    m.first_block = i64::MAX;
    assert!(m.validate().is_err());
}

#[test]
fn market_parameters_preserve_exact_bytes_and_reject_another_chain() {
    let mut m: Manifest = serde_json::from_str(CETH).unwrap();
    assert!(matches!(m.validate(), Ok(Model::CompoundV2(_))));
    let params = format!("{}\n", m.parameters.take().unwrap().get());
    m.parameters = Some(serde_json::value::to_raw_value(&params).unwrap());
    let Model::CompoundV2(cfg) = m.validate().unwrap() else {
        panic!()
    };
    assert_eq!(cfg.parameters_sha256, hex::encode(Sha256::digest(params)));
    let mut v: serde_json::Value = serde_json::from_str(CETH).unwrap();
    v["parameters"]["chain_id"] = json!(56);
    assert!(serde_json::from_value::<Manifest>(v.clone())
        .unwrap()
        .validate()
        .is_err());
    v["parameters"]["chain_id"] = json!(1);
    v["parameters"]["markets"] = json!([]);
    assert!(serde_json::from_value::<Manifest>(v)
        .unwrap()
        .validate()
        .is_err());
}

#[test]
fn no_silent_double_count_or_conflict_for_packed_closes() {
    let close = |owner, amount: &str| Balance {
        contract: Some(vec![1; 20]),
        address: vec![owner; 20],
        amount: amount.into(),
        ..Default::default()
    };
    let output = reconcile(vec![close(1, "10")], vec![close(1, "10"), close(2, "0")]).unwrap();
    assert!(output[0].3);
    assert!(!output[1].3);
    assert_eq!(output[1].2, "0");
    assert!(reconcile(vec![close(1, "10")], vec![close(1, "11")]).is_err());
    assert!(reconcile(vec![], vec![close(1, "10"), close(1, "10")]).is_err());
}

#[test]
fn a_heartbeat_cannot_resume_an_invalidated_or_suspended_market() {
    let mut events = Events::default();
    assert!(check_events(&events).is_err());
    events.clocks.push(BlockClock {
        epoch_count: 1,
        ..Default::default()
    });
    assert!(check_events(&events).is_err());
    for kind in [
        EpochEventKind::Invalidated,
        EpochEventKind::Suspended,
        EpochEventKind::Unspecified,
        EpochEventKind::Bound,
        EpochEventKind::Reaffirmed,
    ] {
        events.epochs = vec![ModelEpoch {
            kind: kind.into(),
            ..Default::default()
        }];
        assert_eq!(
            check_events(&events).is_ok(),
            matches!(kind, EpochEventKind::Bound | EpochEventKind::Reaffirmed)
        );
    }
}

#[test]
fn preview_settings_never_select_a_live_stream_or_an_existing_tier() {
    let settings = crate::Settings {
        source: Some("/tmp/test-lake".into()),
        output: Some("/tmp/test-lending".into()),
        qualification: Some("checked.json".into()),
        ..crate::Settings::default()
    };
    let env = |_: &str| None;
    assert!(settings.check(&env).is_ok());
    for bad in [
        crate::Settings {
            output: Some("s3://example/lending".into()),
            ..settings.clone()
        },
        crate::Settings {
            output: settings.source.clone(),
            ..settings.clone()
        },
        crate::Settings {
            balances_endpoint: Some("https://example.org".into()),
            ..settings.clone()
        },
        crate::Settings {
            tables: Some(vec!["erc20_balances".into()]),
            ..settings.clone()
        },
        crate::Settings {
            adopt_source: true,
            ..settings.clone()
        },
        crate::Settings {
            daily: true,
            ..settings.clone()
        },
    ] {
        assert!(bad.check(&env).is_err());
    }
}
