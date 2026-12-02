//! Start and stop blocks, live mode, and the resume cursor of the stream.

use super::*;

#[test]
fn test_infer_ingestion_live_mode_is_false_when_stop_block_is_present() {
    assert!(!infer_ingestion_live_mode(Some(200)));
}

#[test]
fn test_infer_ingestion_live_mode_is_true_when_stop_block_is_omitted() {
    assert!(infer_ingestion_live_mode(None));
}

#[test]
fn test_infer_ingestion_live_mode_ignores_cursor_stop_block() {
    let cursor_state = CursorState {
        stop_block: Some(200),
        ..CursorState::default()
    };

    assert!(infer_ingestion_live_mode(None));
    assert_eq!(cursor_state.stop_block, Some(200));
}

#[test]
fn test_resolve_ingestion_start_block_prefers_cursor_start_block() {
    let cursor_state = CursorState {
        start_block: Some(21),
        ..CursorState::default()
    };
    let endpoint_info = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 42,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });

    let start_block =
        resolve_ingestion_start_block(None, Some(&cursor_state), &endpoint_info, false, None)
            .expect("ingestion should prefer an existing cursor");

    assert_eq!(start_block, Some(21));
}

#[test]
fn test_resolve_ingestion_start_block_uses_explicit_start_without_cursor() {
    let start_block = resolve_ingestion_start_block(Some(21), None, &None, false, None)
        .expect("ingestion should use an explicit start block when no cursor exists");

    assert_eq!(start_block, Some(21));
}

#[test]
fn test_resolve_ingestion_start_block_ignores_cursor_start_when_override_is_enabled() {
    let cursor_state = CursorState {
        start_block: Some(21),
        ..CursorState::default()
    };
    let endpoint_info = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 42,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });

    let start_block =
        resolve_ingestion_start_block(Some(7), Some(&cursor_state), &endpoint_info, true, None)
            .expect("cursor override should use the requested start block");

    assert_eq!(start_block, Some(7));
}

#[test]
fn test_resolve_ingestion_start_block_uses_endpoint_first_streamable_block() {
    let endpoint_info = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 42,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });

    let start_block = resolve_ingestion_start_block(None, None, &endpoint_info, false, None)
        .expect("ingestion should use endpoint first streamable block");

    assert_eq!(start_block, Some(42));
}

#[test]
fn test_resolve_ingestion_start_block_uses_endpoint_first_streamable_block_when_override_is_enabled(
) {
    let cursor_state = CursorState {
        start_block: Some(21),
        ..CursorState::default()
    };
    let endpoint_info = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 42,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });

    let start_block =
        resolve_ingestion_start_block(None, Some(&cursor_state), &endpoint_info, true, None)
            .expect("cursor override should fall back to endpoint metadata");

    assert_eq!(start_block, Some(42));
}

#[test]
fn test_resolve_ingestion_start_block_rejects_missing_first_streamable_metadata() {
    let err = resolve_ingestion_start_block(None, None, &None, false, None)
        .expect_err("ingestion should require an explicit start, cursor, or endpoint metadata");

    assert_eq!(
            err.to_string(),
            "--start-block is required when neither an existing cursor nor the endpoint exposes first_streamable_block_num"
        );
}

fn endpoint_info_at(chain_name: &str, first_streamable_block_num: u64) -> Option<EndpointInfo> {
    Some(EndpointInfo {
        chain_name: chain_name.to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    })
}

/// The HyperCore endpoint advertises 846000000; its data origin is 846903317.
const HYPERCORE_FIRST_STREAMABLE: u64 = 846_000_000;

const HYPERCORE_ORIGIN: u64 = 846_903_317;

fn hypercore_origin() -> Option<&'static NetworkDataOrigin> {
    let origin = network_data_origin("hypercore");
    assert_eq!(
        origin.map(|origin| origin.first_block),
        Some(HYPERCORE_ORIGIN)
    );
    origin
}

#[test]
fn test_resolve_network_data_origin_keys_by_endpoint_chain_name_then_alias() {
    let hypercore = hypercore_origin();
    for chain_name in ["hypercore", "HyperCore", " HYPERCORE "] {
        let info = endpoint_info_at(chain_name, HYPERCORE_FIRST_STREAMABLE);
        assert_eq!(
            resolve_network_data_origin(&info, None),
            hypercore,
            "{chain_name:?}"
        );
    }
    // The EndpointInfo chain name decides when there is one: an override
    // of `--network hypercore` to another chain's endpoint has no origin.
    assert_eq!(
        resolve_network_data_origin(&endpoint_info_at("mainnet", 0), Some("hypercore")),
        None
    );
    // Without a chain name, the resolved `--network` alias decides.
    assert_eq!(
        resolve_network_data_origin(&endpoint_info_at("  ", 0), Some("hypercore")),
        hypercore
    );
    assert_eq!(
        resolve_network_data_origin(&None, Some("hypercore")),
        hypercore
    );
    // Other networks have none.
    assert_eq!(
        resolve_network_data_origin(&endpoint_info_at("", 0), None),
        None
    );
    assert_eq!(
        resolve_network_data_origin(&endpoint_info_at("mainnet", 0), Some("mainnet")),
        None
    );
    assert_eq!(
        resolve_network_data_origin(&endpoint_info_at("hyper-evm", 0), Some("hyper-evm")),
        None
    );
}

#[test]
fn test_resolve_ingestion_start_block_defaults_to_the_data_origin() {
    let origin = hypercore_origin();
    let info = endpoint_info_at("hypercore", HYPERCORE_FIRST_STREAMABLE);
    // No stored cursor and no --start-block: the origin, not 846000000.
    assert_eq!(
        resolve_ingestion_start_block(None, None, &info, false, origin).unwrap(),
        Some(HYPERCORE_ORIGIN)
    );
    // --cursor-override ignores the stored cursor's start the same way.
    let cursor_state = CursorState {
        start_block: Some(HYPERCORE_FIRST_STREAMABLE),
        ..CursorState::default()
    };
    assert_eq!(
        resolve_ingestion_start_block(None, Some(&cursor_state), &info, true, origin).unwrap(),
        Some(HYPERCORE_ORIGIN)
    );
    // The later of the endpoint's first streamable block and the origin.
    for first_streamable in [HYPERCORE_ORIGIN, HYPERCORE_ORIGIN + 1, 900_000_000] {
        let info = endpoint_info_at("hypercore", first_streamable);
        assert_eq!(
            resolve_ingestion_start_block(None, None, &info, false, origin).unwrap(),
            Some(first_streamable)
        );
    }
    // Without EndpointInfo, the origin is still a known start.
    assert_eq!(
        resolve_ingestion_start_block(None, None, &None, false, origin).unwrap(),
        Some(HYPERCORE_ORIGIN)
    );
}

#[test]
fn test_resolve_ingestion_start_block_refuses_an_explicit_start_before_the_data_origin() {
    let origin = hypercore_origin();
    let info = endpoint_info_at("hypercore", HYPERCORE_FIRST_STREAMABLE);
    let cursor_state = CursorState {
        start_block: Some(HYPERCORE_ORIGIN),
        ..CursorState::default()
    };
    for (start_block, cursor_state, cursor_override) in [
        (HYPERCORE_FIRST_STREAMABLE, None, false),
        (846_903_300, None, false),
        (846_903_313, None, false),
        (HYPERCORE_ORIGIN - 1, None, false),
        (0, None, false),
        (846_903_300, Some(&cursor_state), true),
    ] {
        let err = resolve_ingestion_start_block(
            Some(start_block),
            cursor_state,
            &info,
            cursor_override,
            origin,
        )
        .expect_err("a start before the data origin is refused");
        assert_eq!(
                err.to_string(),
                format!(
                    "--start-block {start_block} is before the data origin of network `hypercore`, block 846903317: HyperCore data is known from 2026-01-01 (block 846903317, 2026-01-01T00:00:00.063Z); the endpoint advertises earlier blocks but lacks 846903300-846903312, and a stream cannot cross them. Use --start-block 846903317 or later, or omit --start-block to start at block 846903317"
                )
            );
    }
    for start_block in [HYPERCORE_ORIGIN, HYPERCORE_ORIGIN + 1, 1_174_085_339] {
        assert_eq!(
            resolve_ingestion_start_block(Some(start_block), None, &info, false, origin).unwrap(),
            Some(start_block)
        );
    }
    // When the endpoint's first streamable block is after the origin, the
    // refusal names that block as the default start.
    let later = endpoint_info_at("hypercore", 900_000_000);
    let err = resolve_ingestion_start_block(Some(846_903_300), None, &later, false, origin)
        .expect_err("a start before the data origin is refused");
    assert!(
            err.to_string().ends_with(
                "Use --start-block 846903317 or later, or omit --start-block to start at block 900000000"
            ),
            "{err}"
        );
}

#[test]
fn test_resolve_ingestion_start_block_resume_ignores_the_data_origin() {
    let origin = hypercore_origin();
    let info = endpoint_info_at("hypercore", HYPERCORE_FIRST_STREAMABLE);
    // A stored stream that started before the origin resumes unchanged,
    // with or without its original --start-block.
    let cursor_state = CursorState {
        start_block: Some(HYPERCORE_FIRST_STREAMABLE),
        ..CursorState::default()
    };
    for start_block in [None, Some(HYPERCORE_FIRST_STREAMABLE)] {
        assert_eq!(
            resolve_ingestion_start_block(start_block, Some(&cursor_state), &info, false, origin)
                .unwrap(),
            Some(HYPERCORE_FIRST_STREAMABLE)
        );
    }
    // A legacy cursor without a start (dry runs) resumes from the cursor;
    // its start bounds are left as before.
    let legacy = CursorState::default();
    assert_eq!(
        resolve_ingestion_start_block(Some(100), Some(&legacy), &info, false, origin).unwrap(),
        Some(100)
    );
    assert_eq!(
        resolve_ingestion_start_block(None, Some(&legacy), &info, false, origin).unwrap(),
        Some(HYPERCORE_FIRST_STREAMABLE)
    );
}

#[test]
fn test_resolve_ingestion_start_block_other_networks_are_unaffected() {
    let info = endpoint_info_at("mainnet", 42);
    let origin = resolve_network_data_origin(&info, Some("mainnet"));
    assert_eq!(origin, None);
    assert_eq!(
        resolve_ingestion_start_block(None, None, &info, false, origin).unwrap(),
        Some(42)
    );
    assert_eq!(
        resolve_ingestion_start_block(Some(7), None, &info, false, origin).unwrap(),
        Some(7)
    );
}

#[test]
fn test_stop_block_is_validated_against_the_data_origin_start() {
    let origin = hypercore_origin();
    let info = endpoint_info_at("hypercore", HYPERCORE_FIRST_STREAMABLE);
    let start = resolve_ingestion_start_block(None, None, &info, false, origin).unwrap();
    // A stop below the origin is valid for 846000000 but not for the
    // adjusted start.
    let err = firehose_parquet::cli::validate_stop_block_after_start(start, Some(846_903_000))
        .expect_err("the stop must follow the adjusted start");
    assert_eq!(
            err.to_string(),
            "--stop-block (846903000) must be greater than the start block (846903317); --stop-block is exclusive"
        );
    firehose_parquet::cli::validate_stop_block_after_start(start, Some(HYPERCORE_ORIGIN + 1))
        .unwrap();
}

#[test]
fn test_stop_block_error_names_the_data_origin_when_it_set_the_start() {
    let origin = hypercore_origin();
    let info = endpoint_info_at("hypercore", HYPERCORE_FIRST_STREAMABLE);
    let start = resolve_ingestion_start_block(None, None, &info, false, origin).unwrap();
    let err = validate_stop_block_after_resolved_start(None, start, Some(846_903_300), origin)
        .expect_err("the stop must follow the data origin");
    assert_eq!(
            err.to_string(),
            "--stop-block (846903300) must be greater than the start block (846903317); --stop-block is exclusive (the start block is the data origin of network `hypercore`; --stop-block must be after 846903317)"
        );
    validate_stop_block_after_resolved_start(None, start, Some(HYPERCORE_ORIGIN + 1), origin)
        .unwrap();
    // An explicit --start-block, or another network: the plain error.
    let plain = "--stop-block (846903400) must be greater than the start block (846903500); --stop-block is exclusive";
    for (requested, origin) in [(Some(846_903_500), origin), (None, None)] {
        let err = validate_stop_block_after_resolved_start(
            requested,
            Some(846_903_500),
            Some(846_903_400),
            origin,
        )
        .expect_err("stop before start");
        assert_eq!(err.to_string(), plain);
    }
    // A start that is not the origin (a later first streamable block).
    let err = validate_stop_block_after_resolved_start(
        None,
        Some(900_000_000),
        Some(846_903_400),
        hypercore_origin(),
    )
    .expect_err("stop before start");
    assert!(!err.to_string().contains("data origin"), "{err}");
}

#[test]
fn test_stream_resume_cursor_ignores_stored_cursor_when_override_is_enabled() {
    let cursor_state = CursorState {
        cursor: "cursor-123".to_string(),
        ..CursorState::default()
    };

    assert_eq!(stream_resume_cursor(Some(&cursor_state), true), None);
}

#[test]
fn test_stream_resume_cursor_uses_stored_cursor_without_override() {
    let cursor_state = CursorState {
        cursor: "cursor-123".to_string(),
        ..CursorState::default()
    };

    assert_eq!(
        stream_resume_cursor(Some(&cursor_state), false),
        Some("cursor-123".to_string())
    );
}

#[test]
fn test_start_block_filter_skips_blocks_below_start_before_mapping() {
    // Start 26049673 above LIB 26049592: the server streams from LIB+1.
    let mut filter = StartBlockFilter::new(Some(26_049_673));
    let mapped: Vec<u64> = (26_049_593..=26_049_675)
        .filter(|&block_num| filter.admit(block_num))
        .collect();

    assert_eq!(mapped, vec![26_049_673, 26_049_674, 26_049_675]);
    assert_eq!(filter.skipped, 80);
}

#[test]
fn test_start_block_filter_without_start_block_admits_everything() {
    let mut filter = StartBlockFilter::new(None);
    assert!(filter.admit(0));
    assert!(filter.admit(42));
    assert_eq!(filter.skipped, 0);
}

#[test]
fn test_bounded_stream_ending_early_is_an_error() {
    let error = ensure_bounded_stream_reached_stop(200, Some(150)).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("block 150"), "{message}");
    assert!(message.contains("last requested block 199"), "{message}");

    let error = ensure_bounded_stream_reached_stop(200, None).unwrap_err();
    assert!(error.to_string().contains("no block"), "{error}");
}

#[test]
fn test_bounded_stream_reaching_last_requested_block_is_complete() {
    assert!(ensure_bounded_stream_reached_stop(200, Some(199)).is_ok());
    assert!(ensure_bounded_stream_reached_stop(200, Some(250)).is_ok());
}

/// Dry runs used to accept a sparse tail on Solana, NEAR and Beacon while
/// the real protected build refused it. Both now apply one rule.
#[test]
fn test_bounded_dry_run_on_sparse_chain_matches_protected_completion() {
    // Skipped heights remain a chain fact, but they no longer relax the
    // completion proof for any family.
    assert!(ChainKind::Solana.profile().block_number_gaps);
    assert!(ChainKind::Near.profile().block_number_gaps);
    assert!(ChainKind::Beacon.profile().block_number_gaps);
    assert!(!ChainKind::Evm.profile().block_number_gaps);
    assert!(!ChainKind::Bitcoin.profile().block_number_gaps);
    // HyperCore's missing blocks are a hole in the source data, not a
    // chain property.
    assert!(!ChainKind::Hypercore.profile().block_number_gaps);
    let error = ensure_bounded_stream_reached_stop(200, Some(197)).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("block 197"), "{message}");
    assert!(message.contains("on every chain"), "{message}");
}
