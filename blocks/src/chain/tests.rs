//! Equivalence of the chain profiles with the string-based helpers they
//! replaced (#526). The `legacy` module holds verbatim copies of the
//! pre-#526 `blocks/src/bin/main.rs` functions; they exist only as oracles.
//! Later families are appended and marked "post-#526"; Tron, removed with
//! Tron support (#747), is taken out of them the same way.

use super::*;
use arrow::datatypes::Schema;
use firehose_parquet::ingest::MapperSemantics;
use firehose_parquet::networks::KNOWN_NETWORK_NAMES;
use sha2::{Digest as _, Sha256};

#[allow(clippy::all)]
mod legacy {
    use super::*;
    use anyhow::{anyhow, Result};
    use firehose_parquet::grpc::EndpointInfo;

    // Post-#526 families are appended explicitly: sec, hypercore. Tron was
    // removed (#747).
    pub const BLOCK_TYPES: &[&str] = &[
        "auto",
        "evm",
        "bitcoin",
        "solana",
        "near",
        "antelope",
        "cosmos",
        "beacon",
        "sec",
        "hypercore",
    ];

    // Tron removed (#747): its `tron_style_evm_profile` and `tron` arms.
    pub fn output_encoding_policy_bytes(block_type: &str) -> Option<EncodeBytes> {
        match block_type {
            // post-#526 families: sec, hypercore
            "evm" | "bitcoin" | "cosmos" | "beacon" | "sec" | "hypercore" => Some(EncodeBytes::Hex),
            "antelope" => Some(EncodeBytes::HexNoPrefix),
            "solana" | "near" => Some(EncodeBytes::Base58),
            _ => None,
        }
    }

    pub fn infer_partitions_block_type(
        chain: &str,
        endpoint_info: &Option<EndpointInfo>,
    ) -> Option<&'static str> {
        let mut candidates = vec![chain.to_ascii_lowercase()];
        if let Some(info) = endpoint_info {
            if !info.chain_name.is_empty() {
                candidates.push(info.chain_name.to_ascii_lowercase());
            }
            candidates.extend(
                info.chain_name_aliases
                    .iter()
                    .map(|alias| alias.to_ascii_lowercase()),
            );
        }

        // Tron removed (#747): the exact `tron-evm` and the `tron` checks.
        for candidate in candidates {
            // post-#526 family: sec (exact name only)
            if candidate == "sec" {
                return Some("sec");
            }
            if candidate.contains("beacon") {
                return Some("beacon");
            }
            if candidate.contains("solana") {
                return Some("solana");
            }
            if candidate.contains("bitcoin") {
                return Some("bitcoin");
            }
            if candidate.contains("near") {
                return Some("near");
            }
            if candidate.contains("antelope") || candidate.contains("eos") {
                return Some("antelope");
            }
            if candidate.contains("cosmos") {
                return Some("cosmos");
            }
            if candidate.contains("hypercore") {
                return Some("hypercore");
            }
            if candidate.contains("ethereum") || candidate.contains("evm") || candidate == "mainnet"
            {
                return Some("evm");
            }
        }

        None
    }

    pub fn protected_block_family(label: &str) -> Result<BlockFamily> {
        Ok(match label {
            "evm" => BlockFamily::Evm,
            "bitcoin" => BlockFamily::Bitcoin,
            "solana" => BlockFamily::Solana,
            "near" => BlockFamily::Near,
            "antelope" => BlockFamily::Antelope,
            "cosmos" => BlockFamily::Cosmos,
            // Tron removed (#747).
            "beacon" => BlockFamily::Beacon,
            // post-#526 families: sec, hypercore
            "sec" => BlockFamily::Sec,
            "hypercore" => BlockFamily::Hypercore,
            _ => return Err(anyhow!("unsupported resolved mapper family")),
        })
    }

    pub fn detect_block_type(type_url: &str) -> Result<String> {
        if type_url.contains("ethereum") {
            Ok("evm".to_string())
        } else if type_url.contains("bitcoin") {
            Ok("bitcoin".to_string())
        } else if type_url.contains("solana") {
            Ok("solana".to_string())
        } else if type_url.contains("near") {
            Ok("near".to_string())
        } else if type_url.contains("antelope") {
            Ok("antelope".to_string())
        } else if type_url.contains("cosmos") {
            Ok("cosmos".to_string())
        // Tron removed (#747).
        } else if type_url.contains("beacon") {
            Ok("beacon".to_string())
        } else if type_url.contains("pinax.sec.") {
            // post-#526 family: sec
            Ok("sec".to_string())
        } else if type_url.contains("hypercore") {
            // post-#526 family: hypercore
            Ok("hypercore".to_string())
        } else {
            Err(anyhow!(
                "unable to auto-detect block type from type_url: {type_url}"
            ))
        }
    }

    pub fn block_type_allows_block_number_gaps(block_type: &str) -> bool {
        matches!(block_type, "solana" | "near" | "beacon")
    }

    pub fn block_type_has_nullable_timestamps(block_type: &str) -> bool {
        block_type == "solana"
    }

    pub fn chain_name_is_solana(name: &str) -> bool {
        let normalized = name.to_ascii_lowercase();
        normalized == "solana" || normalized.starts_with("solana-")
    }

    pub fn chain_name_is_antelope(name: &str) -> bool {
        let normalized = name.to_ascii_lowercase();
        normalized == "antelope" || normalized.starts_with("antelope-") || normalized == "eos"
    }

    /// `block_type == "solana"` / `"antelope"` / `!= "evm"` decisions made
    /// inline in setup, auto-detection and `resolve_include_failed_transactions`.
    pub fn forces_extended_off_before_streaming(block_type: &str) -> bool {
        block_type == "solana" || block_type == "antelope"
    }
    pub fn keeps_extended_output(block_type: &str) -> bool {
        block_type == "evm"
    }
    pub fn has_vote_transactions(block_type: &str) -> bool {
        block_type == "solana"
    }
    pub fn failed_transactions_by_default(block_type: &str) -> bool {
        block_type == "evm"
    }

    pub fn create_mapper(
        block_type: &str,
        with_votes: bool,
        include_fork_step: bool,
        encode_bytes: EncodeBytes,
        synthetic_partition_routing: bool,
        include_failed_transactions: bool,
    ) -> Result<Box<dyn BlockMapper>> {
        match block_type {
            "evm" => Ok(Box::new(EvmBlockMapper::new(
                include_fork_step,
                encode_bytes,
            ))),
            "bitcoin" => Ok(Box::new(BitcoinBlockMapper::new(
                include_fork_step,
                encode_bytes.clone(),
            ))),
            "solana" => Ok(Box::new(SolanaBlockMapper::new(
                with_votes,
                include_fork_step,
                encode_bytes,
                synthetic_partition_routing,
                include_failed_transactions,
            ))),
            "near" => Ok(Box::new(NearBlockMapper::new(
                include_fork_step,
                encode_bytes,
                include_failed_transactions,
            ))),
            "antelope" => Ok(Box::new(AntelopeBlockMapper::new(
                include_fork_step,
                encode_bytes,
                include_failed_transactions,
            ))),
            "cosmos" => Ok(Box::new(CosmosBlockMapper::new(
                include_fork_step,
                encode_bytes,
                include_failed_transactions,
            ))),
            // Tron removed (#747).
            "beacon" => Ok(Box::new(BeaconBlockMapper::new(
                include_fork_step,
                encode_bytes,
            ))),
            // post-#526 family: sec
            "sec" => Ok(Box::new(SecBlockMapper::new(
                include_fork_step,
                encode_bytes,
            ))),
            // post-#526 family: hypercore
            "hypercore" => Ok(Box::new(HypercoreBlockMapper::new(
                include_fork_step,
                encode_bytes,
            ))),
            other => Err(anyhow!(
                "unsupported block type: {other}. Supported: {}",
                BLOCK_TYPES.join(", ")
            )),
        }
    }
}

const TYPE_URLS: &[&str] = &[
    "type.googleapis.com/sf.ethereum.type.v2.Block",
    "type.googleapis.com/sf.bitcoin.type.v1.Block",
    "type.googleapis.com/sf.solana.type.v1.Block",
    "type.googleapis.com/sf.near.type.v1.Block",
    "type.googleapis.com/sf.antelope.type.v1.Block",
    "type.googleapis.com/sf.cosmos.type.v2.Block",
    "type.googleapis.com/sf.tron.type.v1.Block",
    "type.googleapis.com/sf.beacon.type.v1.Block",
    "type.googleapis.com/pinax.sec.v1.Block",
    "type.googleapis.com/pinax.hypercore.v1.Block",
    "type.googleapis.com/sf.unknown.type.v1.Block",
    "type.googleapis.com/sf.firehose.v2.Response",
    "",
];

/// Every inference keyword, alone and in every ordered pair, so rule
/// precedence is exercised as well as each rule.
const KEYWORDS: &[&str] = &[
    "beacon",
    "solana",
    "bitcoin",
    "near",
    "antelope",
    "eos",
    "cosmos",
    "tron",
    "ethereum",
    "evm",
    "mainnet",
    "tron-evm",
    "btc",
    "cl",
    "eth",
    "sec",
    "hypercore",
    "hyper-evm",
];

/// Names that exercise strict matching, case folding and substring traps.
const EXTRA_NAMES: &[&str] = &[
    "",
    "unknown",
    "Solana",
    "SOLANA-MAINNET-BETA",
    "solana-devnet",
    "solanaish",
    "solana_mainnet",
    "antelope-jungle4",
    "Antelope",
    "EOS",
    "eos-mainnet",
    "eosio",
    "wax",
    "TRON-EVM",
    "Tron",
    "tron-mainnet",
    "Mainnet",
    "mainnet-cl",
    "eth-mainnet",
    "ethereum-beacon",
    "near-mainnet",
    "linear",
    "geoscience",
    "cosmoshub-4",
    "gnosis-cl",
    "SEC",
    "sec-edgar",
    "secret-4",
    "pinax.sec.",
    "hypercore",
    "hypercore-testnet",
    "HyperCore",
    "hyper-evm",
    "hyperliquid",
];

fn name_corpus() -> Vec<String> {
    let mut names: Vec<String> = KNOWN_NETWORK_NAMES
        .iter()
        .chain(EXTRA_NAMES)
        .chain(KEYWORDS)
        .map(|name| name.to_string())
        .collect();
    for first in KEYWORDS {
        for second in KEYWORDS {
            names.push(format!("{first}-{second}"));
            names.push(format!("{}{}", first.to_ascii_uppercase(), second));
        }
    }
    names.extend(
        ChainKind::ALL
            .iter()
            .flat_map(|kind| [kind.label().to_string(), kind.label().to_ascii_uppercase()]),
    );
    names
}

#[test]
fn labels_and_all_match_the_legacy_block_type_list() {
    let labels: Vec<&str> = ChainKind::ALL.iter().map(|kind| kind.label()).collect();
    assert_eq!(labels, legacy::BLOCK_TYPES[1..]);
    for label in legacy::BLOCK_TYPES {
        assert_eq!(
            ChainKind::from_label(label).map(ChainKind::label),
            (*label != "auto").then_some(*label)
        );
    }
    // Labels are exact, as before: callers lowercase `--block-type` first and
    // cursor metadata comparisons were exact string comparisons.
    for name in name_corpus() {
        assert_eq!(
            ChainKind::from_label(&name).map(ChainKind::label),
            legacy::BLOCK_TYPES[1..]
                .contains(&name.as_str())
                .then_some(name.as_str()),
            "{name}"
        );
    }
    for kind in ChainKind::ALL {
        assert_eq!(kind.to_string(), kind.label());
    }
}

#[test]
fn type_url_detection_matches_legacy_substring_order() {
    let mut inputs: Vec<String> = TYPE_URLS.iter().map(|url| url.to_string()).collect();
    inputs.extend(name_corpus());
    for input in inputs {
        assert_eq!(
            ChainKind::from_type_url(&input).map(ChainKind::label),
            legacy::detect_block_type(&input).ok().as_deref(),
            "{input}"
        );
    }
}

#[test]
fn chain_name_inference_matches_legacy_for_registry_and_synthetic_names() {
    let names = name_corpus();
    assert!(names.len() > 250, "corpus should cover the registry");
    for name in &names {
        assert_eq!(
            ChainKind::infer_from_chain_name(name).map(ChainKind::label),
            legacy::infer_partitions_block_type(name, &None),
            "{name}"
        );
    }
    // Multi-name inference keeps first-match order across names.
    for first in &names {
        for second in ["", "solana-mainnet-beta", "eos", "mainnet"] {
            assert_eq!(
                ChainKind::infer_from_chain_names([first.as_str(), second]).map(ChainKind::label),
                legacy::infer_partitions_block_type(
                    first,
                    &Some(firehose_parquet::grpc::EndpointInfo {
                        chain_name: second.to_string(),
                        chain_name_aliases: vec![],
                        first_streamable_block_num: 0,
                        first_streamable_block_id: String::new(),
                        block_id_encoding: 0,
                        block_features: vec![],
                    })
                ),
                "{first} then {second}"
            );
        }
    }
}

#[test]
fn strict_chain_name_matching_matches_legacy_solana_and_antelope_helpers() {
    for name in name_corpus() {
        assert_eq!(
            ChainKind::Solana.matches_chain_name(&name),
            legacy::chain_name_is_solana(&name),
            "{name}"
        );
        assert_eq!(
            ChainKind::Antelope.matches_chain_name(&name),
            legacy::chain_name_is_antelope(&name),
            "{name}"
        );
        for kind in ChainKind::ALL {
            if !matches!(kind, ChainKind::Solana | ChainKind::Antelope) {
                assert!(!kind.matches_chain_name(&name), "{kind} {name}");
            }
        }
    }
}

#[test]
fn strict_names_exist_for_every_family_resolved_before_streaming() {
    for kind in ChainKind::ALL {
        let profile = kind.profile();
        let resolved_before_streaming = profile.vote_transactions
            || profile.nullable_timestamps
            || profile.extended == ExtendedOutput::Unsupported;
        assert_eq!(
            resolved_before_streaming,
            !profile.strict_chain_names.is_empty(),
            "{kind}"
        );
        for name in profile
            .strict_chain_names
            .iter()
            .chain(profile.strict_chain_name_prefixes)
        {
            assert_eq!(*name, name.to_ascii_lowercase(), "{kind} {name}");
        }
    }
}

#[test]
fn profile_facts_match_the_legacy_string_checks() {
    for kind in ChainKind::ALL {
        let label = kind.label();
        let profile = kind.profile();
        assert_eq!(
            profile.family,
            legacy::protected_block_family(label).unwrap(),
            "{label}"
        );
        // The protected mirror and journal spell families with serde's
        // snake_case names; they must equal the metadata labels.
        assert_eq!(
            serde_json::to_string(&profile.family).unwrap(),
            format!("\"{label}\"")
        );
        assert_eq!(
            profile.block_number_gaps,
            legacy::block_type_allows_block_number_gaps(label),
            "{label}"
        );
        assert_eq!(
            profile.nullable_timestamps,
            legacy::block_type_has_nullable_timestamps(label),
            "{label}"
        );
        assert_eq!(
            profile.extended == ExtendedOutput::Unsupported,
            legacy::forces_extended_off_before_streaming(label),
            "{label}"
        );
        assert_eq!(
            profile.extended == ExtendedOutput::Supported,
            legacy::keeps_extended_output(label),
            "{label}"
        );
        assert_eq!(
            profile.vote_transactions,
            legacy::has_vote_transactions(label),
            "{label}"
        );
        assert_eq!(
            profile.failed_transactions_by_default,
            legacy::failed_transactions_by_default(label),
            "{label}"
        );
        assert_eq!(profile.type_url_marker, profile.type_url_marker.trim());
        assert_eq!(
            Some(kind.default_bytes_encoding()),
            legacy::output_encoding_policy_bytes(label),
            "{label}"
        );
    }
    assert!(legacy::protected_block_family("auto").is_err());
}

fn all_encodings() -> [EncodeBytes; 4] {
    [
        EncodeBytes::Binary,
        EncodeBytes::Hex,
        EncodeBytes::HexNoPrefix,
        EncodeBytes::Base58,
    ]
}

/// Every effective mapper option combination. Keep the historical extended
/// bit only in the digest labels to preserve the independent non-EVM pins.
fn option_matrix() -> Vec<MapperOptions> {
    let mut options = Vec::new();
    for encode_bytes in all_encodings() {
        for bits in 0..16_u8 {
            options.push(MapperOptions {
                with_votes: bits & 1 != 0,
                include_fork_step: bits & 2 != 0,
                encode_bytes: encode_bytes.clone(),
                synthetic_partition_routing: bits & 4 != 0,
                include_failed_transactions: bits & 8 != 0,
            });
        }
    }
    options
}

/// The table inventory and complete Arrow schemas of one empty mapper, in
/// declared and sorted-table order.
fn inventory_lines(
    kind: ChainKind,
    options: &MapperOptions,
    mapper: &mut dyn BlockMapper,
) -> Vec<String> {
    inventory_lines_with(kind, options, true, mapper, |_, schema| {
        Some(schema.clone())
    })
}

/// Columns appended since the pre-#550 baseline: the #550 parent-outcome
/// columns on Antelope and NEAR tables (and on Tron's, until #747), and
/// #507's NEAR `receipts.success_receipt_id`, and Solana replay fields.
/// Solana's `transaction_success` predates #550 (#607) and is not listed.
fn appended_columns(kind: ChainKind, table: &str) -> &'static [&'static str] {
    match (kind, table) {
        (ChainKind::Solana, "transactions" | "vote_transactions") => &["extra_signatures"],
        (ChainKind::Solana, "messages") => &["version", "transaction_config"],
        (ChainKind::Solana, "blocks") => &["block_producer_time_nanos"],
        (ChainKind::Solana, "rewards") => &["reward_type_code"],
        (ChainKind::Near, "receipts") => &["success_receipt_id"],
        (ChainKind::Antelope, "transactions") => &["transaction_success"],
        (ChainKind::Antelope, "actions" | "db_ops") => {
            &["transaction_status", "transaction_success"]
        }
        (ChainKind::Near, "receipt_actions" | "execution_logs") => &["receipt_status"],
        _ => &[],
    }
}

/// Tables restructured (not only appended to) since the pre-#550 baseline:
/// #507 rebuilt NEAR `state_changes`, which every known producer leaves empty.
/// Their exact layout is pinned by their own tests.
fn restructured_table(kind: ChainKind, table: &str) -> bool {
    matches!((kind, table), (ChainKind::Near, "state_changes"))
}

/// The pre-#550 view of a schema: the non-final `stream_ordinal` (added after
/// `fork_step` by the #474 follow-up) and the appended columns, which must be
/// its last fields, removed; restructured tables left out.
fn without_appended_columns(kind: ChainKind, table: &str, schema: &Schema) -> Option<Schema> {
    if restructured_table(kind, table) {
        return None;
    }
    let added = appended_columns(kind, table);
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .filter(|field| field.name() != firehose_parquet::traits::STREAM_ORDINAL_COLUMN)
        .cloned()
        .collect();
    let kept = fields.len() - added.len();
    let trailing: Vec<&str> = fields[kept..]
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        trailing, added,
        "{kind} {table}: audit columns are appended last"
    );
    Some(Schema::new_with_metadata(
        fields[..kept].to_vec(),
        schema.metadata().clone(),
    ))
}

fn inventory_lines_with(
    kind: ChainKind,
    options: &MapperOptions,
    extended_label: bool,
    mapper: &mut dyn BlockMapper,
    project: impl Fn(&str, &Schema) -> Option<Schema>,
) -> Vec<String> {
    let context = format!(
        "{}|{:?}|ext={}|votes={}|fork={}|synth={}|failed={}",
        kind.label(),
        options.encode_bytes,
        extended_label,
        options.with_votes,
        options.include_fork_step,
        options.synthetic_partition_routing,
        options.include_failed_transactions
    );
    let mut lines = vec![format!("{context}|names={:?}", mapper.table_names())];
    let batches = mapper.flush().unwrap();
    let mut tables: Vec<_> = batches.iter().collect();
    tables.sort_by(|left, right| left.0.cmp(right.0));
    for (table, batch) in tables {
        if let Some(schema) = project(table, &batch.schema()) {
            lines.push(format!("{context}|{table}|{schema:?}"));
        }
    }
    lines
}

fn schema_digest(project: impl Fn(ChainKind, &str, &Schema) -> Option<Schema>) -> String {
    schema_digest_where(|_| true, |_| true, project)
}

/// The families that existed when the historical digests were pinned, less
/// Tron (removed in #747). Families added later (sec, hypercore) are left
/// out, so those pins stay byte-identical.
fn pre_sec_family(kind: ChainKind) -> bool {
    !matches!(kind, ChainKind::Sec | ChainKind::Hypercore)
}

fn schema_digest_where(
    include_family: impl Fn(ChainKind) -> bool,
    include: impl Fn(&MapperOptions) -> bool,
    project: impl Fn(ChainKind, &str, &Schema) -> Option<Schema>,
) -> String {
    let mut hasher = Sha256::new();
    for kind in ChainKind::ALL
        .into_iter()
        .filter(|kind| include_family(*kind))
    {
        for options in option_matrix()
            .into_iter()
            .filter(|options| include(options))
        {
            let mut mapper = kind.create_mapper(options.clone());
            for extended in [false, true] {
                if kind == ChainKind::Evm && !extended {
                    continue;
                }
                let lines = inventory_lines_with(
                    kind,
                    &options,
                    extended,
                    mapper.as_mut(),
                    |table, schema| project(kind, table, schema),
                );
                for line in lines {
                    hasher.update(line.as_bytes());
                    hasher.update(b"\n");
                }
            }
        }
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[test]
fn create_mapper_matches_the_legacy_constructor_dispatch_for_every_option() {
    for kind in ChainKind::ALL {
        for options in option_matrix() {
            let mut current = kind.create_mapper(options.clone());
            let mut previous = legacy::create_mapper(
                kind.label(),
                options.with_votes,
                options.include_fork_step,
                options.encode_bytes.clone(),
                options.synthetic_partition_routing,
                options.include_failed_transactions,
            )
            .unwrap();
            assert_eq!(
                inventory_lines(kind, &options, current.as_mut()),
                inventory_lines(kind, &options, previous.as_mut())
            );
        }
    }
    assert!(
        legacy::create_mapper("unknown", false, false, EncodeBytes::Hex, false, false).is_err()
    );
}

/// SHA-256 over every family's table inventory and complete Arrow schemas for
/// all 64 option/encoding combinations of each of the nine families. Update
/// the pinned value only for an intentional schema change, and record that
/// change.
#[test]
fn every_mapper_schema_matches_the_pinned_digest() {
    assert_eq!(
        schema_digest(|_, _, schema| Some(schema.clone())),
        CURRENT_SCHEMA_DIGEST
    );
}

/// The final-only half of the matrix has no fork columns. This pin covers
/// the seven original families still supported, including raw EVM v2.
#[test]
fn final_only_schemas_match_the_pinned_digest() {
    assert_eq!(
        schema_digest_where(
            pre_sec_family,
            |options| !options.include_fork_step,
            |_, _, schema| Some(schema.clone())
        ),
        FINAL_ONLY_SCHEMA_DIGEST
    );
}

/// Pin the projection without stream_ordinal, the #550 and #507 audit columns
/// or the Solana replay fields. Leave out the restructured NEAR state_changes.
#[test]
fn removing_appended_audit_columns_preserves_the_pinned_projection() {
    assert_eq!(
        schema_digest_where(pre_sec_family, |_| true, without_appended_columns),
        PRE_550_SCHEMA_DIGEST_WITHOUT_RESTRUCTURED
    );
}

/// SHA-256 over the twelve HyperCore schemas, their schema metadata (the
/// derivation version) included, with the default `hex` encoding, final and
/// non-final, for every other option. These schemas are bound into every
/// HyperCore root's protected identity, and upstream additions must be placed
/// without changing them (`docs/chains/hypercore.md`, "`extra_json` and schema changes").
#[test]
fn hypercore_schemas_match_the_pinned_digest() {
    assert_eq!(
        schema_digest_where(
            |kind| kind == ChainKind::Hypercore,
            |options| options.encode_bytes == EncodeBytes::Hex,
            |_, _, schema| Some(schema.clone())
        ),
        HYPERCORE_SCHEMA_DIGEST,
        "the HyperCore schema changed: this requires a new output root; re-pin only \
         together with a documented, rebuild-required change"
    );
}

/// `docs/chains/hypercore.md`, "Derivation version": the HyperCore
/// derivation version is schema metadata, so a change of a derivation rule
/// alone, with the same columns, changes every table's declared digest, and a
/// root started under one version refuses to resume under another. The same
/// version resumes.
#[tokio::test]
async fn a_hypercore_derivation_version_change_alone_is_refused_on_resume() {
    use crate::hypercore::schema::{DERIVATION_KEY, DERIVATION_VERSION};
    use arrow::record_batch::RecordBatch;
    use firehose_parquet::ingest::{declare_data_schemas, declare_inventory, BlockFamily};
    use std::collections::HashMap;
    use std::sync::Arc;

    let kind = ChainKind::Hypercore;
    let delta_types = kind.profile().delta_types();
    let mut mapper = kind.create_mapper(MapperOptions {
        with_votes: false,
        include_fork_step: false,
        encode_bytes: EncodeBytes::Hex,
        synthetic_partition_routing: false,
        include_failed_transactions: false,
    });
    let names: Vec<String> = mapper
        .table_names()
        .into_iter()
        .map(str::to_string)
        .collect();
    let declared: Vec<&str> = names.iter().map(String::as_str).collect();
    let current = mapper.flush().unwrap();
    // The same tables and columns under the next derivation version.
    let next: HashMap<String, RecordBatch> = current
        .iter()
        .map(|(name, batch)| {
            let mut metadata = batch.schema().metadata().clone();
            assert_eq!(
                metadata.insert(DERIVATION_KEY.to_string(), "2".to_string()),
                Some(DERIVATION_VERSION.to_string()),
                "{name}"
            );
            let schema = batch.schema().as_ref().clone().with_metadata(metadata);
            (name.clone(), RecordBatch::new_empty(Arc::new(schema)))
        })
        .collect();
    let semantics = |batches: &HashMap<String, RecordBatch>| MapperSemantics {
        chain: "hypercore".into(),
        family: BlockFamily::Hypercore,
        bytes_encoding: "hex".into(),
        extended: false,
        with_votes: false,
        include_failed_transactions: false,
        tables: declare_inventory(batches, &declared, &delta_types).unwrap(),
        data_schemas: declare_data_schemas(batches, &declared, &delta_types).unwrap(),
        delta_types,
    };
    let (first, second) = (semantics(&current), semantics(&next));
    assert_eq!(first.tables.len(), 12);
    for name in &names {
        assert_ne!(first.tables[name], second.tables[name], "{name}");
        assert_eq!(
            first.data_schemas[name].fields(),
            second.data_schemas[name].fields(),
            "{name}: only the metadata differs"
        );
    }
    assert_schema_change_refused(first, second, semantics(&current)).await;
}

/// Refuse the original layout and the intermediate layout with ordered
/// signatures and explicit versions, with or without vote sidecars.
#[tokio::test]
async fn solana_resume_refuses_roots_without_replay_fields() {
    use arrow::record_batch::RecordBatch;
    use firehose_parquet::ingest::{declare_data_schemas, declare_inventory, BlockFamily};
    use std::collections::HashMap;

    let kind = ChainKind::Solana;
    let (nanos, previous_decimals) = SOLANA_DECIMALS.split_first().unwrap();
    assert_eq!(
        (nanos.table, nanos.column),
        ("blocks", "block_producer_time_nanos")
    );
    let previous_types = DeltaTypes::new(previous_decimals);
    for with_votes in [false, true] {
        let mut mapper = kind.create_mapper(MapperOptions {
            with_votes,
            include_fork_step: false,
            encode_bytes: EncodeBytes::Base58,
            synthetic_partition_routing: false,
            include_failed_transactions: true,
        });
        let current = mapper.flush().unwrap();
        for before_signatures in [false, true] {
            let previous = current
                .iter()
                .map(|(table, batch)| {
                    let kept =
                        if before_signatures || matches!(table.as_str(), "blocks" | "rewards") {
                            batch.num_columns() - appended_columns(kind, table).len()
                        } else {
                            batch.num_columns()
                        };
                    (
                        table.clone(),
                        batch.project(&(0..kept).collect::<Vec<_>>()).unwrap(),
                    )
                })
                .collect();
            let declared = mapper.table_names();
            let semantics =
                |batches: &HashMap<String, RecordBatch>, delta_types: DeltaTypes| MapperSemantics {
                    chain: "solana".into(),
                    family: BlockFamily::Solana,
                    bytes_encoding: "base58".into(),
                    extended: false,
                    with_votes,
                    include_failed_transactions: true,
                    tables: declare_inventory(batches, &declared, &delta_types).unwrap(),
                    data_schemas: declare_data_schemas(batches, &declared, &delta_types).unwrap(),
                    delta_types,
                };
            assert_schema_change_refused(
                semantics(&previous, previous_types),
                semantics(&current, kind.profile().delta_types()),
                semantics(&previous, previous_types),
            )
            .await;
        }
    }
}

async fn assert_schema_change_refused(
    first: MapperSemantics,
    second: MapperSemantics,
    original: MapperSemantics,
) {
    use firehose_parquet::config::Config;
    use firehose_parquet::dataset_lock::{DatasetOwnership, MutationScope};
    use firehose_parquet::ingest::IngestionSession;

    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        output: dir.path().join(&first.chain),
        start_block: Some(846_903_317),
        final_blocks_only: true,
        ..Default::default()
    };
    let owner = DatasetOwnership::acquire(
        "test",
        vec![MutationScope::directory(config.output.to_string_lossy())],
        None,
    )
    .await
    .unwrap();
    drop(
        IngestionSession::open(&config, first, &owner, None, None)
            .await
            .unwrap(),
    );
    let refused = IngestionSession::open(&config, second, &owner, None, None)
        .await
        .err()
        .expect("a root with the original schema refuses the changed schema");
    assert!(
        format!("{refused:#}").contains("existing authoritative stream differs from this request"),
        "{refused:#}"
    );
    drop(
        IngestionSession::open(&config, original, &owner, None, None)
            .await
            .unwrap(),
    );
}

/// Every `decimal(20,0)` column of every profile names, once, a `UInt64`
/// column (or a list of them) of one of its family's tables, with a reason.
#[test]
fn decimal_columns_name_unsigned_columns_of_their_family() {
    use arrow::datatypes::DataType;
    for kind in ChainKind::ALL {
        let mut mapper = kind.create_mapper(MapperOptions {
            with_votes: true,
            include_fork_step: true,
            encode_bytes: EncodeBytes::Hex,
            synthetic_partition_routing: false,
            include_failed_transactions: true,
        });
        let batches = mapper.flush().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for decimal in kind.profile().decimal_columns {
            let context = format!("{kind} {}.{}", decimal.table, decimal.column);
            assert!(
                seen.insert((decimal.table, decimal.column)),
                "{context}: listed twice"
            );
            assert!(!decimal.reason.is_empty(), "{context}: no reason");
            let schema = batches
                .get(decimal.table)
                .unwrap_or_else(|| panic!("{context}: no such table"))
                .schema();
            let data_type = schema
                .field_with_name(decimal.column)
                .unwrap_or_else(|_| panic!("{context}: no such column"))
                .data_type()
                .clone();
            let unsigned = match &data_type {
                DataType::UInt64 => true,
                DataType::List(item) => item.data_type() == &DataType::UInt64,
                _ => false,
            };
            assert!(unsigned, "{context}: {data_type} is not UInt64");
        }
        for (table, batch) in &batches {
            kind.profile()
                .delta_types()
                .data_schema(table, batch.schema().as_ref())
                .unwrap_or_else(|error| panic!("{kind} {table}: {error:#}"));
        }
    }
    // Consensus caps Bitcoin satoshis at 2.1·10^15, so they stay `long`.
    assert!(ChainKind::Bitcoin.profile().decimal_columns.is_empty());
}

/// Pin the 23-table EVM mapper and Delta layout with SetCode gas ordinals on calls.
#[test]
fn raw_evm_v2_schema_contracts() {
    let evm = |kind| kind == ChainKind::Evm;
    let enabled = |opts: &MapperOptions| opts.include_failed_transactions;
    let mapper = schema_digest_where(evm, enabled, |_, _, schema| Some(schema.clone()));
    let delta = schema_digest_where(evm, enabled, |kind, table, schema| {
        Some(
            kind.profile()
                .delta_types()
                .data_schema(table, schema)
                .unwrap(),
        )
    });
    assert_eq!(
        (mapper.as_str(), delta.as_str()),
        (
            "f27050733946fb56600b3512016611c88611cbe981fc144b2f820dec9c43673e",
            "9862ff1f06bd2e1ff238cd700a4af139482f3e4e5d0c6bb1c6818a611f90cf50"
        ),
    );
}

/// SHA-256 over every family's Delta data file schemas (#643) for all 64
/// option/encoding combinations of each family: the mapper schemas above, mapped by each
/// profile's `delta_types()`. Update the pinned value only for an intentional
/// change of a Delta column type, and record that change.
#[test]
fn every_delta_data_schema_matches_the_pinned_digest() {
    assert_eq!(
        schema_digest(|kind, table, schema| Some(
            kind.profile()
                .delta_types()
                .data_schema(table, schema)
                .unwrap()
        )),
        DELTA_DATA_SCHEMA_DIGEST
    );
}

/// Preserve independent digests of the original families so a later
/// addition to the all-family inventory cannot mask changes to them.
#[test]
fn pre_sec_families_reproduce_their_pinned_digests() {
    assert_eq!(
        schema_digest_where(
            pre_sec_family,
            |_| true,
            |_, _, schema| Some(schema.clone())
        ),
        PRE_SEC_SCHEMA_DIGEST,
        "an earlier family's mapper schema changed"
    );
    assert_eq!(
        schema_digest_where(
            pre_sec_family,
            |_| true,
            |kind, table, schema| Some(
                kind.profile()
                    .delta_types()
                    .data_schema(table, schema)
                    .unwrap()
            )
        ),
        PRE_SEC_DELTA_DATA_SCHEMA_DIGEST,
        "an earlier family's Delta data schema changed"
    );
}

/// SEC and HyperCore, the families added after `daf64a9`, each pin their own
/// mapper and Delta data schema digests over all 64 option/encoding
/// combinations, so a re-pin of the all-family digests for another family
/// cannot hide a change to either (#711); `HYPERCORE_SCHEMA_DIGEST` covers
/// only `hex`. Pinned when #710 was merged into #709: there, the eight older
/// families with SEC still gave origin/main `ac21a82`'s
/// `CURRENT_SCHEMA_DIGEST` and `DELTA_DATA_SCHEMA_DIGEST`, and with HyperCore
/// those of `f8ba317`, so neither family's schemas changed in the merge.
#[test]
fn each_later_family_reproduces_its_own_pinned_digests() {
    for (family, mapper_digest, delta_digest) in [
        (
            ChainKind::Sec,
            SEC_SCHEMA_DIGEST,
            SEC_DELTA_DATA_SCHEMA_DIGEST,
        ),
        (
            ChainKind::Hypercore,
            HYPERCORE_ALL_OPTIONS_SCHEMA_DIGEST,
            HYPERCORE_DELTA_DATA_SCHEMA_DIGEST,
        ),
    ] {
        assert_eq!(
            schema_digest_where(
                |kind| kind == family,
                |_| true,
                |_, _, schema| Some(schema.clone())
            ),
            mapper_digest,
            "the {family} mapper schema changed"
        );
        assert_eq!(
            schema_digest_where(
                |kind| kind == family,
                |_| true,
                |kind, table, schema| Some(
                    kind.profile()
                        .delta_types()
                        .data_schema(table, schema)
                        .unwrap()
                )
            ),
            delta_digest,
            "the {family} Delta data schema changed"
        );
    }
}

// Solana appends extra signatures, message version and configuration,
// optional producer time and the signed reward code.
// Only the aggregates that include Solana change. The pre-#550 projection
// and standalone EVM, SEC and HyperCore pins are unaffected.
const DELTA_DATA_SCHEMA_DIGEST: &str =
    "1a29019a59b2dd4f74b4410deaa41509456ffef1d0ca314ecd3bcea090bd759d";

const CURRENT_SCHEMA_DIGEST: &str =
    "987b92d755d9ad34b6c2642ba1089c96e058b005b8fb62f1280f1a5dbea03474";

const FINAL_ONLY_SCHEMA_DIGEST: &str =
    "77cc3b7dfb331722003b71656eb1373a7ff32f35be324505996b97296ed0c9af";

const PRE_550_SCHEMA_DIGEST_WITHOUT_RESTRUCTURED: &str =
    "f296ef1d43af904976c642bd39aa77ac9a44e309f3252f75057b0823706944d8";

const PRE_SEC_SCHEMA_DIGEST: &str =
    "0673f257abd2dfadf7a53a7f8ea6be4a53ee48825dbaa37d3b45fbede0daf1a7";

const PRE_SEC_DELTA_DATA_SCHEMA_DIGEST: &str =
    "78fc2c27f33fb5a09f39c3b023b79473fbc0c6fa1d72ff3a3a3300f9f165083a";

/// The HyperCore schemas (`docs/chains/hypercore.md`), derivation version 1.
const HYPERCORE_SCHEMA_DIGEST: &str =
    "d648e61190297aa2e10fdcf325c8a4db179d06de433caa1024aef9a3703ab9e2";

/// The SEC mapper schemas (`docs/chains/sec.md`), every option and encoding.
const SEC_SCHEMA_DIGEST: &str = "9734f075a67b15a2e3ab8dfc6ec6651c24dc962d7d8fd3b89c7aa7a15781849c";

/// The SEC Delta data schemas, every option and encoding.
const SEC_DELTA_DATA_SCHEMA_DIGEST: &str =
    "4662a271524f8e5c07534116b7f890385db20a7a9da36c55c3f3ffa5b49c8332";

/// The HyperCore mapper schemas, derivation version 1, every option and
/// encoding (`HYPERCORE_SCHEMA_DIGEST` covers only `hex`).
const HYPERCORE_ALL_OPTIONS_SCHEMA_DIGEST: &str =
    "1363b56f6d361253ea55ffe71a472181cbaff81857d9f1b7f2dcd9e4268a584d";

/// The HyperCore Delta data schemas, every option and encoding.
const HYPERCORE_DELTA_DATA_SCHEMA_DIGEST: &str =
    "97bce327b93eb4766318054edb636c3df10fbe7d751b13a2c254fcb7dc3f0b93";
