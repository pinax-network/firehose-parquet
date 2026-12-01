//! Block type detection, the mappers of each block type, and byte encodings.

use super::*;

#[test]
fn protected_inventory_declares_every_effective_mapper_schema_before_receipt() {
    for family in ChainKind::ALL {
        for encoding in [
            EncodeBytes::Binary,
            EncodeBytes::Hex,
            EncodeBytes::HexNoPrefix,
            EncodeBytes::Base58,
        ] {
            for fork_steps in [false, true] {
                for feature in [false, true] {
                    let mut mapper = family.create_mapper(MapperOptions {
                        extended: feature,
                        opt_in_tables: if feature {
                            OptInTables::ALL
                        } else {
                            OptInTables::default()
                        },
                        with_votes: feature,
                        include_fork_step: fork_steps,
                        encode_bytes: encoding.clone(),
                        synthetic_partition_routing: family == ChainKind::Solana && feature,
                        include_failed_transactions: feature,
                    });
                    let types = family.profile().delta_types();
                    let first = mapper.flush().unwrap();
                    let inventory = declare_inventory(&first, &mapper.table_names(), &types)
                        .unwrap_or_else(|error| panic!("{family} empty inventory: {error}"));
                    assert!(!inventory.is_empty());
                    let second = mapper.flush().unwrap();
                    assert_eq!(
                        inventory,
                        declare_inventory(&second, &mapper.table_names(), &types).unwrap(),
                        "{family} empty schema changes between flushes"
                    );
                }
            }
        }
    }
}

#[test]
fn test_detect_block_type_evm() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.ethereum.type.v2.Block").unwrap(),
        ChainKind::Evm
    );
}

#[test]
fn test_detect_block_type_bitcoin() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.bitcoin.type.v1.Block").unwrap(),
        ChainKind::Bitcoin
    );
}

#[test]
fn test_detect_block_type_solana() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.solana.type.v1.Block").unwrap(),
        ChainKind::Solana
    );
}

#[test]
fn test_detect_block_type_near() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.near.type.v1.Block").unwrap(),
        ChainKind::Near
    );
}

#[test]
fn test_detect_block_type_antelope() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.antelope.type.v1.Block").unwrap(),
        ChainKind::Antelope
    );
}

#[test]
fn test_detect_block_type_cosmos() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.cosmos.type.v2.Block").unwrap(),
        ChainKind::Cosmos
    );
}

#[test]
fn test_detect_block_type_tron_is_unsupported() {
    // Tron support was removed (#747).
    assert!(detect_block_type("type.googleapis.com/sf.tron.type.v1.Block").is_err());
}

#[test]
fn test_detect_block_type_beacon() {
    assert_eq!(
        detect_block_type("type.googleapis.com/sf.beacon.type.v1.Block").unwrap(),
        ChainKind::Beacon
    );
}

#[test]
fn test_detect_block_type_sec() {
    assert_eq!(
        detect_block_type("type.googleapis.com/pinax.sec.v1.Block").unwrap(),
        ChainKind::Sec
    );
}

#[test]
fn test_detect_block_type_hypercore() {
    assert_eq!(
        detect_block_type("type.googleapis.com/pinax.hypercore.v1.Block").unwrap(),
        ChainKind::Hypercore
    );
}

#[test]
fn test_detect_block_type_unknown() {
    assert!(detect_block_type("type.googleapis.com/sf.unknown.type.v1.Block").is_err());
}

#[test]
fn test_output_encoding_policy_defaults() {
    assert_eq!(
        Some(ChainKind::Evm.default_bytes_encoding()),
        Some(EncodeBytes::Hex)
    );
    assert_eq!(
        Some(ChainKind::Bitcoin.default_bytes_encoding()),
        Some(EncodeBytes::Hex)
    );
    assert_eq!(
        Some(ChainKind::Solana.default_bytes_encoding()),
        Some(EncodeBytes::Base58)
    );
    assert_eq!(
        Some(ChainKind::Near.default_bytes_encoding()),
        Some(EncodeBytes::Base58)
    );
    assert_eq!(
        Some(ChainKind::Antelope.default_bytes_encoding()),
        Some(EncodeBytes::HexNoPrefix)
    );
    assert_eq!(
        Some(ChainKind::Cosmos.default_bytes_encoding()),
        Some(EncodeBytes::Hex)
    );
    assert_eq!(
        Some(ChainKind::Beacon.default_bytes_encoding()),
        Some(EncodeBytes::Hex)
    );
}

#[test]
fn test_default_block_id_encoding_contract() {
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Evm.default_bytes_encoding()),
        Some("hex_0x")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Bitcoin.default_bytes_encoding()),
        Some("hex_0x")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Solana.default_bytes_encoding()),
        Some("base58")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Near.default_bytes_encoding()),
        Some("base58")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Antelope.default_bytes_encoding()),
        Some("hex_no_prefix")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Cosmos.default_bytes_encoding()),
        Some("hex_0x")
    );
    assert_eq!(
        output_block_id_encoding_label(&ChainKind::Beacon.default_bytes_encoding()),
        Some("hex_0x")
    );
    // HyperCore block numbers and SEC window numbers are decimal text ids
    // under every encoding; only these two families have text ids.
    for kind in ChainKind::ALL {
        assert_eq!(
            kind.profile().block_id_text,
            matches!(kind, ChainKind::Sec | ChainKind::Hypercore),
            "{kind}"
        );
    }
    for kind in [ChainKind::Sec, ChainKind::Hypercore] {
        assert_eq!(kind.default_bytes_encoding(), EncodeBytes::Hex);
        for encoding in [
            EncodeBytes::Binary,
            EncodeBytes::Hex,
            EncodeBytes::HexNoPrefix,
            EncodeBytes::Base58,
        ] {
            let meta = build_file_metadata(
                kind,
                &encoding,
                "https://example.firehose.pinax.network:443",
                Compression::Zstd,
                &None,
            );
            let labels: Vec<_> = meta
                .entries
                .iter()
                .filter(|(key, _)| key == "firehose-parquet.block_id_encoding")
                .map(|(_, value)| value.as_str())
                .collect();
            assert_eq!(
                labels,
                [DECIMAL_BLOCK_ID_ENCODING],
                "{kind} {encoding:?}: {:?}",
                meta.entries
            );
        }
    }
}

#[test]
fn test_create_mapper_all_types() {
    for kind in ChainKind::ALL {
        let mut mapper = kind.create_mapper(MapperOptions {
            extended: false,
            opt_in_tables: OptInTables::default(),
            with_votes: false,
            include_fork_step: false,
            encode_bytes: kind.default_bytes_encoding(),
            synthetic_partition_routing: false,
            include_failed_transactions: false,
        });
        assert!(!mapper.table_names().is_empty(), "{kind}");
        assert!(mapper.flush().is_ok(), "{kind}");
    }
}

#[test]
fn test_parse_requested_block_type_rejects_unknown_types() {
    assert_eq!(parse_requested_block_type("auto").unwrap(), None);
    assert_eq!(parse_requested_block_type("AUTO").unwrap(), None);
    assert_eq!(
        parse_requested_block_type("Solana").unwrap(),
        Some(ChainKind::Solana)
    );
    let error = parse_requested_block_type("Unknown")
        .unwrap_err()
        .to_string();
    assert_eq!(
            error,
            "unsupported block type: unknown. Supported: auto, evm, bitcoin, solana, near, antelope, cosmos, beacon, sec, hypercore"
        );
}

#[test]
fn test_block_types_constant() {
    assert!(BLOCK_TYPES.contains(&"auto"));
    assert!(BLOCK_TYPES.contains(&"evm"));
    assert!(BLOCK_TYPES.contains(&"bitcoin"));
    assert!(BLOCK_TYPES.contains(&"solana"));
    assert!(BLOCK_TYPES.contains(&"near"));
    assert!(BLOCK_TYPES.contains(&"antelope"));
    assert!(BLOCK_TYPES.contains(&"cosmos"));
    assert!(BLOCK_TYPES.contains(&"beacon"));
    assert!(BLOCK_TYPES.contains(&"sec"));
    assert!(BLOCK_TYPES.contains(&"hypercore"));
    assert_eq!(BLOCK_TYPES.len(), 10); // auto + 9 chains
    assert!(!BLOCK_TYPES.contains(&"tron"));

    // `--block-type` help and errors list every profile, in profile order.
    assert_eq!(BLOCK_TYPES[0], "auto");
    assert!(BLOCK_TYPES[1..]
        .iter()
        .copied()
        .eq(ChainKind::ALL.map(ChainKind::label)));
}

#[test]
fn test_encode_bytes_from_block_id_encoding_hex() {
    assert_eq!(
        encode_bytes_from_block_id_encoding(1),
        Some(EncodeBytes::Hex)
    );
}

#[test]
fn test_encode_bytes_from_block_id_encoding_0x_hex() {
    assert_eq!(
        encode_bytes_from_block_id_encoding(2),
        Some(EncodeBytes::Hex)
    );
}

#[test]
fn test_encode_bytes_from_block_id_encoding_base58() {
    assert_eq!(
        encode_bytes_from_block_id_encoding(3),
        Some(EncodeBytes::Base58)
    );
}

#[test]
fn test_encode_bytes_from_block_id_encoding_unset() {
    assert_eq!(encode_bytes_from_block_id_encoding(0), None);
}

#[test]
fn test_encode_bytes_from_block_id_encoding_unknown() {
    assert_eq!(encode_bytes_from_block_id_encoding(99), None);
}

#[test]
fn test_resolve_auto_encode_bytes_near_prefers_output_contract_over_endpoint_hint() {
    let endpoint_info = Some(EndpointInfo {
        chain_name: "near-mainnet".to_string(),
        chain_name_aliases: vec!["near".to_string()],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 2,
        block_features: vec![],
    });

    let resolved = resolve_auto_encode_bytes(Some(ChainKind::Near), &endpoint_info);

    assert_eq!(resolved, EncodeBytes::Base58);
}

#[test]
fn test_resolve_auto_encode_bytes_supported_contracts_override_endpoint_hints() {
    let cases = [
        (ChainKind::Evm, 3, EncodeBytes::Hex),
        (ChainKind::Bitcoin, 3, EncodeBytes::Hex),
        (ChainKind::Solana, 2, EncodeBytes::Base58),
        (ChainKind::Near, 2, EncodeBytes::Base58),
        (ChainKind::Antelope, 3, EncodeBytes::HexNoPrefix),
        (ChainKind::Cosmos, 3, EncodeBytes::Hex),
        (ChainKind::Beacon, 3, EncodeBytes::Hex),
        (ChainKind::Sec, 1, EncodeBytes::Hex),
        (ChainKind::Hypercore, 3, EncodeBytes::Hex),
    ];

    for (block_type, endpoint_block_id_encoding, expected) in cases {
        let endpoint_info = Some(EndpointInfo {
            chain_name: format!("{block_type}-mainnet"),
            chain_name_aliases: vec![],
            first_streamable_block_num: 0,
            first_streamable_block_id: String::new(),
            block_id_encoding: endpoint_block_id_encoding,
            block_features: vec![],
        });

        let resolved = resolve_auto_encode_bytes(Some(block_type), &endpoint_info);

        assert_eq!(
            resolved, expected,
            "expected explicit output contract for block_type={block_type}"
        );
    }
}

#[test]
fn test_resolve_auto_encode_bytes_tron_evm_endpoint_is_plain_evm() {
    // Tron support was removed (#747): a `tron-evm` endpoint gets EVM's hex
    // contract, not Tron's Base58Check addresses, and the chain name alone
    // still infers EVM.
    let endpoint_info = Some(EndpointInfo {
        chain_name: "tron-evm".to_string(),
        chain_name_aliases: vec!["tron".to_string()],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 2,
        block_features: vec![],
    });

    let resolved = resolve_auto_encode_bytes(Some(ChainKind::Evm), &endpoint_info);

    assert_eq!(resolved, EncodeBytes::Hex);
    assert_eq!(
        ChainKind::infer_from_chain_name("tron-evm"),
        Some(ChainKind::Evm)
    );
    assert_eq!(ChainKind::infer_from_chain_name("tron"), None);
}

#[test]
fn test_resolve_auto_encode_bytes_unknown_block_type_uses_endpoint_hint_then_generic_default() {
    let base58_endpoint = Some(EndpointInfo {
        chain_name: "mystery-chain".to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 3,
        block_features: vec![],
    });

    assert_eq!(
        resolve_auto_encode_bytes(None, &base58_endpoint),
        EncodeBytes::Base58
    );
    assert_eq!(resolve_auto_encode_bytes(None, &None), EncodeBytes::Hex);
}

// -- block_id_encoding_label tests --

#[test]
fn test_block_id_encoding_label() {
    assert_eq!(block_id_encoding_label(0), "0");
    assert_eq!(block_id_encoding_label(1), "hex");
    assert_eq!(block_id_encoding_label(2), "hex_0x");
    assert_eq!(block_id_encoding_label(3), "base58");
    assert_eq!(block_id_encoding_label(4), "base64");
    assert_eq!(block_id_encoding_label(5), "base64url");
    assert_eq!(block_id_encoding_label(99), "0");
}
