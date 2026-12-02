//! Block timestamp checks, the genesis timestamp bootstrap, and partition routing.

use super::*;

#[test]
fn test_validate_block_timestamp_missing_errors() {
    let err = validate_block_timestamp(42, 0).expect_err("missing timestamp should error");
    assert!(err.to_string().contains("missing timestamp metadata"));
    assert!(err
        .to_string()
        .contains("date partitioning requires timestamps"));
    validate_block_timestamp(42, 1_700_000_000).unwrap();
}

#[test]
fn test_validate_block_timestamp_missing_in_first_streamable_block_is_generic() {
    let err = validate_block_timestamp(0, 0)
        .expect_err("missing timestamp should still report a missing timestamp");
    let message = err.to_string();

    assert!(message.contains("missing timestamp metadata"));
    assert!(!message.contains("--bootstrap-missing-genesis-timestamp"));
}

#[test]
fn test_genesis_timestamp_bootstrap_buffers_until_first_timestamped_block() {
    let mut bootstrap = GenesisTimestampBootstrap::new(Some(0));

    assert_eq!(
        bootstrap.observe_block(0, 0, 0),
        GenesisTimestampBootstrapAction::Buffer
    );
    assert_eq!(
        bootstrap.observe_block(0, 1, 0),
        GenesisTimestampBootstrapAction::Buffer
    );
    assert_eq!(
        bootstrap.observe_block(0, 2, 1_700_000_000),
        GenesisTimestampBootstrapAction::Anchored {
            anchor_block: 2,
            buffered_blocks: 2,
            first_buffered_block: 0,
        }
    );
}

#[test]
fn test_genesis_timestamp_bootstrap_is_inactive_after_a_nonmatching_first_block() {
    let mut bootstrap = GenesisTimestampBootstrap::new(Some(0));

    assert_eq!(
        bootstrap.observe_block(0, 1, 0),
        GenesisTimestampBootstrapAction::None
    );
    assert_eq!(
        bootstrap.observe_block(0, 0, 0),
        GenesisTimestampBootstrapAction::None
    );
}

#[test]
fn test_missing_genesis_timestamp_bootstrap_error_mentions_missing_anchor() {
    let err = missing_genesis_timestamp_bootstrap_error(0, 3);
    let message = err.to_string();

    assert!(message.contains("no later block with timestamp metadata was found"));
    assert!(message.contains("block 0"));
}

#[test]
fn test_take_anchored_bootstrap_blocks_preserves_block_numbers() {
    let mut buffered_blocks = vec![
        BufferedBootstrapBlock {
            received_ordinal: 0,
            block_bytes: vec![0x01].into(),
            cursor: "cursor-0".to_string(),
            fork_step: None,
            identity: BlockIdentity {
                block_num: 0,
                block_id: "block-0".to_string(),
                timestamp: 0,
                ..BlockIdentity::default()
            },
        },
        BufferedBootstrapBlock {
            received_ordinal: 0,
            block_bytes: vec![0x02].into(),
            cursor: "cursor-1".to_string(),
            fork_step: Some("STEP_NEW".to_string()),
            identity: BlockIdentity {
                block_num: 1,
                block_id: "block-1".to_string(),
                timestamp: 0,
                ..BlockIdentity::default()
            },
        },
    ];

    let anchored = take_anchored_bootstrap_blocks(&mut buffered_blocks, 1_700_000_000);

    assert!(buffered_blocks.is_empty());
    assert_eq!(anchored.len(), 2);
    assert_eq!(anchored[0].identity.block_num, 0);
    assert_eq!(anchored[1].identity.block_num, 1);
    assert_eq!(anchored[0].identity.timestamp, 1_700_000_000);
    assert_eq!(anchored[1].identity.timestamp, 1_700_000_000);
    assert_eq!(anchored[0].cursor, "cursor-0");
    assert_eq!(anchored[1].fork_step.as_deref(), Some("STEP_NEW"));
}

#[test]
fn test_last_known_timestamp_partition_routing_is_automatic_for_solana() {
    assert!(use_last_known_timestamp_partition_routing(
        ChainKind::Solana
    ));
    assert!(!use_last_known_timestamp_partition_routing(ChainKind::Evm));
}

#[test]
fn test_timestamp_routing_uses_last_known_anchor_without_interpolation() {
    let mut backfill = TimestampRouting::new(true);
    let first = backfill
        .route_block(
            vec![0x01],
            "cursor-10".to_string(),
            None,
            BlockIdentity {
                block_num: 10,
                timestamp: 1_000,
                ..BlockIdentity::default()
            },
        )
        .expect("first anchor should process immediately");
    assert_eq!(first.identity.timestamp, 1_000);

    let ready = backfill
        .route_block(
            vec![0x02],
            "cursor-15".to_string(),
            None,
            BlockIdentity {
                block_num: 15,
                timestamp: 0,
                ..BlockIdentity::default()
            },
        )
        .expect("missing block should reuse the prior anchor immediately");
    assert_eq!(ready.identity.block_num, 15);
    assert_eq!(ready.identity.timestamp, 1_000);

    let next = backfill
        .route_block(
            vec![0x03],
            "cursor-20".to_string(),
            None,
            BlockIdentity {
                block_num: 20,
                timestamp: 1_100,
                ..BlockIdentity::default()
            },
        )
        .expect("later anchor should update the last-known routing timestamp");
    assert_eq!(next.identity.block_num, 20);
    assert_eq!(next.identity.timestamp, 1_100);
}

#[test]
fn test_timestamp_routing_seeds_genesis_anchor_for_first_missing_block() {
    let mut backfill = TimestampRouting::new(true);
    let ready = backfill
        .route_block(
            vec![0x01],
            "cursor-0".to_string(),
            None,
            BlockIdentity {
                block_num: 0,
                timestamp: 0,
                ..BlockIdentity::default()
            },
        )
        .expect("genesis anchor should route the first missing-timestamp block");
    assert_eq!(ready.identity.block_num, 0);
    assert_eq!(ready.identity.timestamp, SOLANA_GENESIS_ROUTING_SECONDS);
}

#[test]
fn test_timestamp_routing_routes_time_partitions_from_last_known_timestamp() {
    let mut backfill = TimestampRouting::new(true);
    backfill
        .route_block(
            vec![0x01],
            "cursor-100".to_string(),
            None,
            BlockIdentity {
                block_num: 100,
                timestamp: 1_700_000_000,
                ..BlockIdentity::default()
            },
        )
        .expect("known timestamp should update the last-known anchor");
    let routed = backfill
        .route_block(
            vec![0x02],
            "cursor-101".to_string(),
            None,
            BlockIdentity {
                block_num: 101,
                timestamp: 0,
                ..BlockIdentity::default()
            },
        )
        .expect("missing block should reuse the last-known timestamp");
    let routing_timestamp = routed.identity.timestamp;
    assert_eq!(
        DatePartition::from_timestamp(routing_timestamp).unwrap(),
        DatePartition::from_timestamp(1_700_000_000).unwrap()
    );
}

#[test]
fn test_timestamp_routing_routes_first_missing_block_from_genesis_anchor() {
    let mut backfill = TimestampRouting::new(true);
    let routed = backfill
        .route_block(
            vec![0x01],
            "cursor-0".to_string(),
            None,
            BlockIdentity {
                block_num: 0,
                timestamp: 0,
                ..BlockIdentity::default()
            },
        )
        .expect("genesis anchor should route the first missing-timestamp block");
    assert_eq!(routed.identity.timestamp, SOLANA_GENESIS_ROUTING_SECONDS);
}

#[test]
fn test_timestamp_routing_routes_from_restored_cursor_anchor() {
    let mut backfill = TimestampRouting::new(true);
    let cursor_state = CursorState {
        last_block_num: 99,
        last_timestamp: Some(1_700_000_000),
        ..CursorState::default()
    };

    restore_sparse_routing_cursor_anchor(
        &mut backfill,
        Some(&cursor_state),
        false,
        ChainKind::Solana,
    );

    let routed = backfill
        .route_block(
            vec![0x01],
            "cursor-100".to_string(),
            None,
            BlockIdentity {
                block_num: 100,
                timestamp: 0,
                ..BlockIdentity::default()
            },
        )
        .expect("restored cursor anchor should route the first sparse block after resume");

    assert_eq!(routed.identity.timestamp, 1_700_000_000);
}
