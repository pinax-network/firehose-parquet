//! Chain feature flags (extended blocks, votes, failed transactions) against the endpoint and the resume cursor.

use super::*;

#[test]
fn test_resolve_include_failed_transactions_evm_defaults_to_include() {
    assert_eq!(
        resolve_include_failed_transactions(Some(ChainKind::Evm), false, false, None, false),
        (true, vec![])
    );
    let (include, warnings) =
        resolve_include_failed_transactions(Some(ChainKind::Evm), false, true, None, false);
    assert!(!include);
    assert!(warnings.is_empty());
}

#[test]
fn test_resolve_include_failed_transactions_evm_include_flag_is_deprecated_no_op() {
    let (include, warnings) =
        resolve_include_failed_transactions(Some(ChainKind::Evm), true, false, None, false);
    assert!(include);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("deprecated"));
}

#[test]
fn test_resolve_include_failed_transactions_exclude_wins_over_include() {
    for block_type in [Some(ChainKind::Evm), Some(ChainKind::Solana), None] {
        let (include, warnings) =
            resolve_include_failed_transactions(block_type, true, true, None, false);
        assert!(!include);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("ignored"));
    }
}

#[test]
fn test_resolve_include_failed_transactions_non_evm_unchanged() {
    for block_type in [
        Some(ChainKind::Solana),
        Some(ChainKind::Near),
        Some(ChainKind::Antelope),
        Some(ChainKind::Cosmos),
        None,
    ] {
        assert_eq!(
            resolve_include_failed_transactions(block_type, false, false, None, false),
            (false, vec![])
        );
        assert_eq!(
            resolve_include_failed_transactions(block_type, true, false, None, false),
            (true, vec![])
        );
    }
}

#[test]
fn test_resolve_include_failed_transactions_evm_resume_keeps_legacy_exclusion() {
    let legacy_cursor = CursorState {
        include_failed_transactions: false,
        ..CursorState::default()
    };
    let (include, warnings) = resolve_include_failed_transactions(
        Some(ChainKind::Evm),
        false,
        false,
        Some(&legacy_cursor),
        false,
    );
    assert!(!include, "resume keeps the stored exclusion");
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("still excluding"));
    let mut current = CursorState {
        include_failed_transactions: include,
        ..CursorState::default()
    };
    current.file_metadata.add(
        "firehose-parquet.include_failed_transactions",
        include.to_string(),
    );
    assert!(legacy_cursor.validate_params(&current).is_empty());

    // An explicit --exclude-failed-transactions matches silently.
    assert_eq!(
        resolve_include_failed_transactions(
            Some(ChainKind::Evm),
            false,
            true,
            Some(&legacy_cursor),
            false
        ),
        (false, vec![])
    );
    // A read-only dry run's --cursor-override previews the new default.
    assert_eq!(
        resolve_include_failed_transactions(
            Some(ChainKind::Evm),
            false,
            false,
            Some(&legacy_cursor),
            true
        ),
        (true, vec![])
    );
    // A cursor written with failed transactions included keeps including them.
    let included_cursor = CursorState {
        include_failed_transactions: true,
        ..CursorState::default()
    };
    assert_eq!(
        resolve_include_failed_transactions(
            Some(ChainKind::Evm),
            false,
            false,
            Some(&included_cursor),
            false
        ),
        (true, vec![])
    );
}

#[test]
fn test_supports_extended_true() {
    let ei = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 1,
        block_features: vec!["extended".to_string()],
    });
    assert!(supports_extended(&ei));
}

#[test]
fn test_supports_extended_false() {
    let ei = Some(EndpointInfo {
        chain_name: "solana-mainnet-beta".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 3,
        block_features: vec![],
    });
    assert!(!supports_extended(&ei));
}

#[test]
fn test_supports_extended_none() {
    assert!(!supports_extended(&None));
}

#[test]
fn test_chain_name_is_solana_matches_expected_aliases() {
    assert!(ChainKind::Solana.matches_chain_name("solana"));
    assert!(ChainKind::Solana.matches_chain_name("solana-mainnet-beta"));
    assert!(!ChainKind::Solana.matches_chain_name("mainnet"));
}

#[test]
fn test_chain_name_is_antelope_matches_expected_aliases() {
    assert!(ChainKind::Antelope.matches_chain_name("antelope"));
    assert!(ChainKind::Antelope.matches_chain_name("antelope-mainnet"));
    assert!(ChainKind::Antelope.matches_chain_name("eos"));
    assert!(!ChainKind::Antelope.matches_chain_name("mainnet"));
}

#[test]
fn test_endpoint_chain_is_solana_matches_expected_aliases() {
    let ei = Some(EndpointInfo {
        chain_name: "solana-mainnet-beta".to_string(),
        chain_name_aliases: vec!["solana".to_string()],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 3,
        block_features: vec![],
    });

    assert!(endpoint_chain_has(&ei, has_vote_transactions));
}

#[test]
fn test_endpoint_chain_is_antelope_matches_expected_aliases() {
    let ei = Some(EndpointInfo {
        chain_name: "eos".to_string(),
        chain_name_aliases: vec!["antelope-mainnet".to_string()],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 3,
        block_features: vec![],
    });

    assert!(endpoint_chain_has(&ei, has_unsupported_extended_output));
    assert!(!endpoint_chain_has(&ei, has_vote_transactions));
}

#[test]
fn test_extended_warning_message_stays_generic() {
    let ei = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec!["eth".to_string()],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 1,
        block_features: vec![],
    });

    assert!(!endpoint_chain_has(&ei, has_vote_transactions));
    assert_eq!(
        without_extended_warning_message(),
        "--without-extended had no effect because extended output is not supported for this chain"
    );
}

#[test]
fn test_resolve_extended_mode_does_not_auto_enable_from_endpoint_info() {
    let ei = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 1,
        block_features: vec!["extended".to_string()],
    });

    assert!(!resolve_extended_mode(false, true, &ei));
}

#[test]
fn test_resolve_extended_mode_honors_cli_flag_when_endpoint_supports_extended() {
    let ei = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 1,
        block_features: vec!["base".to_string(), "extended".to_string()],
    });

    assert!(resolve_extended_mode(true, false, &ei));
}

#[test]
fn test_unsupported_chain_feature_flag_warnings_warn_for_without_extended_on_solana() {
    assert_eq!(
        unsupported_chain_feature_flag_warnings(Some(ChainKind::Solana), &None, None, true, false),
        vec![WITHOUT_EXTENDED_WARNING]
    );
}

#[test]
fn test_unsupported_chain_feature_flag_warnings_warn_for_without_votes_on_non_solana() {
    assert_eq!(
        unsupported_chain_feature_flag_warnings(Some(ChainKind::Evm), &None, None, false, true),
        vec![WITHOUT_VOTES_NON_SOLANA_WARNING]
    );
}

#[test]
fn test_unsupported_chain_feature_flag_warnings_warn_for_without_extended_on_antelope() {
    assert_eq!(
        unsupported_chain_feature_flag_warnings(
            Some(ChainKind::Antelope),
            &None,
            None,
            true,
            false
        ),
        vec![WITHOUT_EXTENDED_WARNING]
    );
}

#[test]
fn test_unsupported_chain_feature_flag_warnings_are_empty_when_flags_are_applicable() {
    let endpoint_info = Some(EndpointInfo {
        chain_name: "mainnet".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 1,
        block_features: vec!["base".to_string(), "extended".to_string()],
    });

    assert!(unsupported_chain_feature_flag_warnings(
        Some(ChainKind::Evm),
        &endpoint_info,
        None,
        true,
        false
    )
    .is_empty());
    assert!(unsupported_chain_feature_flag_warnings(
        Some(ChainKind::Solana),
        &None,
        None,
        false,
        true
    )
    .is_empty());
}

#[test]
fn test_antelope_cursor_feature_validation_ignores_extended_mismatch() {
    let mut mismatches = vec![
        "extended: cursor=true vs current=false".to_string(),
        "include_failed_transactions: cursor=false vs current=true".to_string(),
    ];

    apply_antelope_cursor_feature_validation(&mut mismatches);

    assert_eq!(
        mismatches,
        vec!["include_failed_transactions: cursor=false vs current=true".to_string()]
    );
}

#[test]
fn test_solana_cursor_feature_validation_preserves_legacy_extended_mismatch() {
    let mut mismatches = vec!["extended: cursor=true vs current=false".to_string()];
    let cursor_state = CursorState {
        extended: true,
        ..CursorState::default()
    };

    apply_solana_cursor_feature_validation(&mut mismatches, &cursor_state, true);

    assert_eq!(mismatches, vec!["extended: cursor=true vs current=false"]);
}

#[test]
fn test_solana_cursor_feature_validation_reports_with_votes_mismatch_from_metadata() {
    let mut mismatches = Vec::new();
    let mut file_metadata = ParquetFileMetadata::new();
    file_metadata.add("firehose-parquet.with_votes", "true");
    let cursor_state = CursorState {
        file_metadata,
        ..CursorState::default()
    };

    apply_solana_cursor_feature_validation(&mut mismatches, &cursor_state, false);

    assert_eq!(mismatches, vec!["with_votes: cursor=true vs current=false"]);
}

#[test]
fn test_solana_cursor_feature_validation_reports_unknown_with_votes_for_legacy_cursor() {
    let mut mismatches = Vec::new();
    let cursor_state = CursorState::default();

    apply_solana_cursor_feature_validation(&mut mismatches, &cursor_state, true);

    assert_eq!(
        mismatches,
        vec!["with_votes: cursor=unknown vs current=true"]
    );
}
