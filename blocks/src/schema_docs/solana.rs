//! Source checks and schema references for Solana v1 snapshots.

use std::fmt::Write as _;

use anyhow::{ensure, Context, Result};
use arrow::datatypes::Schema;
use fireparq_derive::{
    solana::{tables, Table},
    tables::{Tier, PARTITION},
};

use super::{
    delta_type_name, escape_cell, generated_notice, source_schemas_with_toggles, typed, ChainKind,
    EncodeBytes, SchemaDoc, Toggles,
};

// The generic schema reference still lists every optional mapper table.
const V1: Toggles = Toggles {
    with_votes: false,
    include_failed_transactions: true,
    synthetic_partition_routing: false,
};

fn raw_schemas() -> Result<Vec<(String, Schema)>> {
    source_schemas_with_toggles(ChainKind::Solana, V1)
}

pub(super) fn raw_description(table: &str, column: &str) -> Option<&'static str> {
    Some(match (table, column) {
        ("blocks", "block_producer_time_nanos") => "Leader time in Unix nanoseconds from the block footer. Null when absent. Separate from block_time and partition routing.",
        ("rewards", "reward_type_code") => "Original signed protobuf enum number, including unknown values.",
        ("rewards", "reward_type") => "Protobuf label, or UNKNOWN when the number is unrecognized. See reward_type_code.",
        ("blocks", "num_transactions") => "Full source count before filtering. Retained transaction indices can have gaps.",
        (_, "slot") => "Solana slot. Skipped slots have no block.",
        ("rewards", "transaction_index") => "Original transaction position for a transaction reward. Null for a block reward.",
        (_, "transaction_index") => "Zero-based position in the original block, before vote or failure filtering.",
        (_, "signature") => "First signature. Read the remaining signatures from `extra_signatures`.",
        (_, "transaction_success" | "success") => "Outcome of the parent transaction. An inner call can still fail.",
        (_, "fee") => "Fee in lamports.",
        (_, "pre_balances" | "post_balances") => "Lamports in resolved account order. Simple votes have no corresponding message row.",
        ("messages", "account_keys") => "Static keys in message order. Append loaded writable and then loaded read-only addresses to resolve indices.",
        ("instructions", "instruction_index") => "Unique row number within the transaction. All outer instructions come first, then the inner groups.",
        ("instructions", "parent_instruction_index" | "inner_index") => "Outer instruction containing this inner call. Null for outer instructions.",
        ("instructions", "inner_instruction_index") => "Zero-based position in the outer instruction's inner group, including nested calls.",
        ("instructions", "stack_height") => "Reported inner call depth, when available.",
        ("instructions", "accounts") => "Account indices in program order, including repeated references.",
        ("instructions", "data") => "Raw instruction bytes.",
        ("token_balances", "account_index") => "Index in the resolved account list.",
        ("token_balances", "balance_index") => "Position within the pre or post list. Each list starts at zero.",
        ("token_balances", "amount") => "Exact base units as text. Empty when the token amount is absent.",
        _ => return None,
    })
}

const TIERS: [Tier; 2] = [Tier::Core, Tier::Protocols];

pub(super) fn index(out: &mut String) {
    out.push_str(
        "\n## Solana v1 snapshots\n\n\
        The [v1 profile](../chains/solana.md#dataset-tiers) uses finalized Raw with \
        `--without-votes --include-failed-transactions`. Core and Protocols each read Raw. \
        Use `fireparq derive solana core` or `fireparq derive solana protocols` with a new local output.\n\n\
        | Namespace | Tables | Reference |\n|---|---:|---|\n",
    );
    let _ = writeln!(
        out,
        "| `solana` | {} | [solana.md](solana.md) excluding `vote_transactions` |",
        crate::solana::schema::BASE_TABLE_NAMES.len()
    );
    for tier in TIERS {
        let n = tables().filter(|table| table.tier == tier).count();
        let label = tier.label();
        let _ = writeln!(
            out,
            "| `solana_{label}` | {n} | [solana-{label}.md](solana-{label}.md) |"
        );
    }
}

// Check both the direct copies and the input fields that distinguish replayable
// Raw from older layouts. The mapper and derive crates use different Arrow
// versions. Compare the Delta names and nullability at their shared boundary.
fn check_sources(schemas: &[(String, Schema)], specs: &[Table]) -> Result<()> {
    ensure!(
        ChainKind::Solana.default_bytes_encoding() == EncodeBytes::Base58,
        "Solana projections require base58 identifiers"
    );
    let check = |source: &str, expected: &str, nullable: bool| -> Result<()> {
        let (name, column) = source
            .split_once('.')
            .context("expected a Solana source column")?;
        let (_, schema) = schemas
            .iter()
            .find(|(n, _)| n == name)
            .with_context(|| format!("missing Raw table {name}"))?;
        let field = schema
            .field_with_name(column)
            .with_context(|| format!("missing Raw column {source}"))?;
        let actual = delta_type_name(field.data_type());
        ensure!(
            actual == expected && field.is_nullable() == nullable,
            "Solana Raw {source} must be {}, found {}",
            typed(expected, nullable),
            typed(&actual, field.is_nullable())
        );
        Ok(())
    };
    for (source, ty, nullable) in [
        ("blocks.block_producer_time_nanos", "decimal(20,0)", true),
        ("rewards.reward_type", "string", false),
        ("rewards.reward_type_code", "integer", false),
        ("transactions.num_signatures", "long", false),
        ("transactions.err", "binary", true),
        (
            "transactions.extra_signatures",
            "array<non-null binary>",
            false,
        ),
        ("transactions.log_messages", "array<string>", true),
        ("transactions.pre_balances", "array<decimal(20,0)>", true),
        ("transactions.post_balances", "array<decimal(20,0)>", true),
        ("messages.num_required_signatures", "long", false),
        ("messages.num_readonly_signed_accounts", "long", false),
        ("messages.num_readonly_unsigned_accounts", "long", false),
        ("messages.version", "long", true),
        ("messages.versioned", "boolean", false),
        ("messages.transaction_config", "binary", true),
        ("messages.account_keys", "array<string>", false),
        ("messages.loaded_writable_addresses", "array<string>", true),
        ("messages.loaded_readonly_addresses", "array<string>", true),
        ("account_lookups.lookup_index", "long", false),
        ("account_lookups.account_key", "string", false),
        (
            "account_lookups.writable_indexes",
            "array<non-null short>",
            false,
        ),
        (
            "account_lookups.readonly_indexes",
            "array<non-null short>",
            false,
        ),
        ("instructions.accounts", "array<non-null short>", false),
        ("instructions.program_id_index", "long", false),
        ("instructions.parent_instruction_index", "long", true),
        ("instructions.data", "binary", false),
        ("token_balances.amount", "string", false),
        ("token_balances.balance_type", "string", false),
        ("token_balances.decimals", "long", false),
        ("token_balances.owner", "string", false),
        ("token_balances.program_id", "string", false),
    ] {
        check(source, ty, nullable)?;
    }
    for column in specs.iter().flat_map(|table| &table.columns) {
        if !column.source.starts_with("Derived.") && !column.source.starts_with("SVM.") {
            check(column.source, &column.ty.delta_name(), column.nullable)?;
        }
    }
    Ok(())
}

pub(super) fn references() -> Result<Vec<SchemaDoc>> {
    let specs: Vec<_> = tables().collect();
    check_sources(&raw_schemas()?, &specs)?;
    let mut docs = Vec::new();
    for tier in TIERS {
        let label = tier.label();
        let title = match tier {
            Tier::Core => "Core",
            Tier::Protocols => "Protocols",
        };
        let mut out = format!(
            "{}\n# Solana {title} v1\n\n\
            Write a local snapshot with `fireparq derive solana {label}`. See the \
            [tier design](../chains/solana.md#dataset-tiers) and [Raw schema](solana.md).\n\n\
            Use `solana_{label}` as the namespace. Addresses, hashes and signatures use base58. \
            Keep raw amounts in base units. `SVM` identifies native Substreams projections, \
            `Derived` identifies computed fields and other sources refer to Raw columns. \
            The date partition follows Raw even if the timestamp is unknown.\n\n\
            | Table | Row |\n|---|---|\n",
            generated_notice()
        );
        let selected = || specs.iter().filter(|table| table.tier == tier);
        for table in selected() {
            let _ = writeln!(out, "| [`{0}`](#{0}) | {1} |", table.name, table.grain);
        }
        for table in selected() {
            let _ = writeln!(
                out,
                "\n## `{}`\n\nThe row key is `({})`.\n",
                table.name,
                table.key.join(", ")
            );
            for rule in table.rules {
                let _ = writeln!(out, "- {rule}");
            }
            out.push_str(
                "\n| Column | Delta type | Nullable | Source | Meaning |\n|---|---|---|---|---|\n",
            );
            for column in &table.columns {
                let _ = writeln!(
                    out,
                    "| `{}` | `{}` | {} | `{}` | {} |",
                    column.name,
                    column.ty.delta_name(),
                    if column.nullable { "yes" } else { "no" },
                    column.source,
                    escape_cell(column.description)
                );
            }
            let _ = writeln!(
                out,
                "| `{}` | `{}` (partition) | no | Raw partition | Routing date in the Delta log. |",
                PARTITION.name,
                PARTITION.ty.delta_name()
            );
        }
        docs.push(SchemaDoc {
            file_name: format!("solana-{label}.md"),
            contents: out,
        });
    }
    Ok(docs)
}

/// Finalized Solana layouts in Delta schema JSON, including the partition
/// field. These schemas describe data, not live catalog registrations.
pub fn solana_v1_json() -> Result<serde_json::Value> {
    use firehose_parquet::delta::delta_columns;
    use serde_json::json;

    let raw = raw_schemas()?;
    let specs: Vec<_> = tables().collect();
    check_sources(&raw, &specs)?;
    let mut catalog = serde_json::Map::new();
    for (name, schema) in raw {
        let key: &[&str] = match name.as_str() {
            "blocks" => &["block_id"],
            "transactions" | "messages" => &["block_id", "transaction_index"],
            "instructions" => &["block_id", "transaction_index", "instruction_index"],
            "token_balances" => &[
                "block_id",
                "transaction_index",
                "balance_type",
                "balance_index",
            ],
            "account_lookups" => &["block_id", "transaction_index", "lookup_index"],
            "rewards" => &["block_id", "reward_index"],
            _ => anyhow::bail!("No Solana Raw key for {name}"),
        };
        catalog.insert(
            format!("solana.{name}"),
            json!({
                "tier": "raw",
                "status": "mapper",
                "optional": false,
                "key": key,
                "schema": {"type":"struct", "fields":delta_columns(&schema)?}
            }),
        );
    }
    for spec in specs {
        let tier = spec.tier.label();
        let name = format!("solana_{tier}.{}", spec.name);
        let previous = catalog.insert(
            name.clone(),
            json!({
                "tier": tier, "status": "snapshot", "key": spec.key, "grain": spec.grain,
                "schema": {"type":"struct", "fields":spec.delta_fields()}
            }),
        );
        ensure!(previous.is_none(), "duplicate Solana table {name}");
    }
    Ok(json!({
        "dataset_version": "v1", "final_blocks_only": true, "encoding": "base58",
        "with_votes": V1.with_votes, "include_failed_transactions": V1.include_failed_transactions,
        "partition_columns": ["date"], "tables": catalog
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn export_has_only_finalized_fields_and_valid_delta_keys() {
        use deltalake_core::kernel::StructType;
        let export = solana_v1_json().unwrap();
        let catalog = export["tables"].as_object().unwrap();
        assert_eq!(export["final_blocks_only"], true);
        assert_eq!(export["with_votes"], false);
        assert_eq!(export["include_failed_transactions"], true);
        assert_eq!(catalog.len(), 16);
        assert!(!catalog.contains_key("solana.vote_transactions"));
        for name in crate::solana::schema::BASE_TABLE_NAMES {
            assert_eq!(catalog[&format!("solana.{name}")]["tier"], "raw");
        }
        assert_eq!(catalog["solana_core.native_balances"]["status"], "snapshot");
        assert_eq!(catalog["solana_protocols.pools"]["status"], "snapshot");
        for (name, table) in catalog {
            let schema: StructType = serde_json::from_value(table["schema"].clone()).unwrap();
            let field = |key: &str| schema.fields().find(|f| f.name() == key);
            for key in table["key"].as_array().unwrap() {
                assert!(
                    !field(key.as_str().unwrap()).unwrap().is_nullable(),
                    "{name}.{key}"
                );
            }
            assert!(field("stream_ordinal").is_none() && field("fork_step").is_none());
            assert_eq!(schema.fields().last().unwrap().name(), "date");
        }
    }

    #[test]
    fn reject_older_raw_and_incompatible_copied_fields() {
        let mut specs: Vec<_> = tables().collect();
        let schemas = raw_schemas().unwrap();
        check_sources(&schemas, &specs).unwrap();
        for (table, name) in [
            ("transactions", "num_signatures"),
            ("messages", "num_required_signatures"),
            ("messages", "transaction_config"),
            ("account_lookups", "writable_indexes"),
        ] {
            let mut old = schemas.clone();
            let (_, source) = old.iter_mut().find(|(n, _)| n == table).unwrap();
            *source = Schema::new(
                source
                    .fields()
                    .iter()
                    .filter(|f| f.name() != name)
                    .cloned()
                    .collect::<Vec<_>>(),
            );
            assert!(check_sources(&old, &specs)
                .unwrap_err()
                .to_string()
                .contains(&format!("{table}.{name}")));
        }
        let field = specs[0]
            .columns
            .iter_mut()
            .find(|c| c.source == "transactions.timestamp")
            .unwrap();
        field.nullable = false;
        assert!(check_sources(&schemas, &specs)
            .unwrap_err()
            .to_string()
            .contains("transactions.timestamp"));
    }
}
