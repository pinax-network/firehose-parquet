//! The Parquet footer metadata of the files `build` writes.

use super::*;

#[test]
fn test_build_file_metadata_includes_block_type() {
    let metadata = build_file_metadata(
        ChainKind::Solana,
        &EncodeBytes::Base58,
        "https://example.com:443",
        Compression::Zstd,
        &None,
    );

    assert!(metadata
        .entries
        .iter()
        .any(|(key, value)| { key == "firehose-parquet.block_type" && value == "solana" }));
    // strict_timestamps is no longer recorded in metadata
    assert!(!metadata
        .entries
        .iter()
        .any(|(key, _)| { key == "firehose-parquet.strict_timestamps" }));
}

#[test]
fn test_synthetic_timestamp_metadata_added_for_solana_backfill() {
    let mut metadata = build_file_metadata(
        ChainKind::Solana,
        &EncodeBytes::Base58,
        "https://example.com:443",
        Compression::Zstd,
        &None,
    );
    maybe_add_synthetic_timestamp_metadata(&mut metadata, ChainKind::Solana, true);

    assert_eq!(
        find_meta(&metadata, "firehose-parquet.synthetic_timestamps"),
        Some("true")
    );
    assert_eq!(
        find_meta(&metadata, "firehose-parquet.synthetic_timestamp_policy"),
        Some("last_known_partition_routing")
    );
}

#[test]
fn test_synthetic_timestamp_metadata_not_added_when_backfill_disabled() {
    let mut metadata = build_file_metadata(
        ChainKind::Solana,
        &EncodeBytes::Base58,
        "https://example.com:443",
        Compression::Zstd,
        &None,
    );
    maybe_add_synthetic_timestamp_metadata(&mut metadata, ChainKind::Solana, false);

    assert_eq!(
        find_meta(&metadata, "firehose-parquet.synthetic_timestamps"),
        None
    );
    assert_eq!(
        find_meta(&metadata, "firehose-parquet.synthetic_timestamp_policy"),
        None
    );
}

#[test]
fn test_maybe_add_solana_with_votes_metadata_only_for_solana() {
    let mut solana_meta = ParquetFileMetadata::new();
    maybe_add_with_votes_metadata(&mut solana_meta, ChainKind::Solana, true);
    assert_eq!(
        find_meta(&solana_meta, "firehose-parquet.with_votes"),
        Some("true")
    );

    let mut evm_meta = ParquetFileMetadata::new();
    maybe_add_with_votes_metadata(&mut evm_meta, ChainKind::Evm, true);
    assert_eq!(find_meta(&evm_meta, "firehose-parquet.with_votes"), None);
}

// -- build_file_metadata tests --

fn find_meta<'a>(meta: &'a ParquetFileMetadata, key: &str) -> Option<&'a str> {
    meta.entries
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

#[test]
fn test_build_file_metadata_full_endpoint_info() {
    let ei = Some(EndpointInfo {
        chain_name: "matic".to_string(),
        chain_name_aliases: vec!["polygon".to_string(), "matic".to_string()],
        first_streamable_block_num: 100,
        first_streamable_block_id: "0xabc".to_string(),
        block_id_encoding: 2,
        block_features: vec!["base".to_string(), "extended".to_string()],
    });
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.chain_name"),
        Some("matic")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.chain_name_aliases"),
        Some("polygon,matic")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        Some("0xabc")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        Some("100")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.block_id_encoding"),
        Some("hex_0x")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.block_features"),
        Some("base,extended")
    );
}

#[test]
fn test_build_file_metadata_near_base58_overrides_endpoint_block_id_encoding() {
    let ei = Some(EndpointInfo {
        chain_name: "near-mainnet".to_string(),
        chain_name_aliases: vec!["near".to_string()],
        first_streamable_block_num: 100,
        first_streamable_block_id: "0xabc".to_string(),
        block_id_encoding: 2,
        block_features: vec!["base".to_string()],
    });
    let meta = build_file_metadata(
        ChainKind::Near,
        &EncodeBytes::Base58,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.bytes_encoding"),
        Some("base58")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.block_id_encoding"),
        Some("base58")
    );
}

#[test]
fn test_build_file_metadata_genesis_block_zero() {
    // When first_streamable_block_id is present, first_streamable_block_num
    // should be written even when it is 0.
    let ei = Some(EndpointInfo {
        chain_name: "eth".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: "0xd4e56740".to_string(),
        block_id_encoding: 1,
        block_features: vec![],
    });
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        Some("0xd4e56740")
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        Some("0")
    );
}

#[test]
fn test_build_file_metadata_no_block_id_skips_zero_block_num() {
    // When first_streamable_block_id is empty and block_num is 0, neither
    // should be written (proto default ambiguity).
    let ei = Some(EndpointInfo {
        chain_name: "eth".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        None
    );
}

#[test]
fn test_build_file_metadata_block_num_without_block_id() {
    // When block_num > 0 but block_id is empty, still write block_num.
    let ei = Some(EndpointInfo {
        chain_name: "eth".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 42,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        Some("42")
    );
}

#[test]
fn test_build_file_metadata_no_endpoint_info() {
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &None,
    );

    assert_eq!(find_meta(&meta, "firehose-parquet.chain_name"), None);
    assert_eq!(
        find_meta(&meta, "firehose-parquet.chain_name_aliases"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.block_id_encoding"),
        Some("hex_0x")
    );
    assert_eq!(find_meta(&meta, "firehose-parquet.block_features"), None);
    assert_eq!(
        find_meta(&meta, "firehose-parquet.compression"),
        Some("zstd")
    );
}

#[test]
fn test_build_file_metadata_empty_optional_fields() {
    // Empty aliases, empty block_id, unset encoding, empty features → none written.
    let ei = Some(EndpointInfo {
        chain_name: "eth".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    });
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Zstd,
        &ei,
    );

    assert_eq!(find_meta(&meta, "firehose-parquet.chain_name"), Some("eth"));
    assert_eq!(
        find_meta(&meta, "firehose-parquet.chain_name_aliases"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_id"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.first_streamable_block_num"),
        None
    );
    assert_eq!(
        find_meta(&meta, "firehose-parquet.block_id_encoding"),
        Some("hex_0x")
    );
    assert_eq!(find_meta(&meta, "firehose-parquet.block_features"), None);
}

#[test]
fn test_build_file_metadata_honors_requested_compression() {
    let meta = build_file_metadata(
        ChainKind::Evm,
        &EncodeBytes::Hex,
        "https://example.com",
        Compression::Snappy,
        &None,
    );

    assert_eq!(
        find_meta(&meta, "firehose-parquet.compression"),
        Some("snappy")
    );
}

#[test]
fn test_format_optional_block_timestamp_handles_missing_timestamp() {
    assert_eq!(
        format_optional_block_timestamp(-1).as_deref(),
        Some("1969-12-31 23:59:59")
    );
    for timestamp in [i64::MIN, i64::MAX, 1_700_000_000_000] {
        assert_eq!(
            format_optional_block_timestamp(timestamp),
            Some(format!("invalid unix timestamp {timestamp}"))
        );
    }
    assert_eq!(format_optional_block_timestamp(0), None);
    assert_eq!(
        format_optional_block_timestamp(1_690_815_590).as_deref(),
        Some("2023-07-31 14:59:50")
    );
}
