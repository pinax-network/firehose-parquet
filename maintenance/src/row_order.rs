//! The writer's row order within a block, per EVM table.
//!
//! `fireparq build` writes each block's rows in the order the Firehose block
//! holds them (`blocks/src/evm/mapper.rs`), and a block's rows in block order.
//! A compaction keeps that order by concatenating parts; only the repair of a
//! file compacted out of order (delta-rs's OPTIMIZE, the maintenance job up
//! to 1.0.5) sorts, by `block_num` and then the table's key below. Each key is
//! strictly increasing in the writer's order, so sorting by it gives that
//! order back exactly: `blocks/tests/evm_golden.rs` checks every table of the
//! reviewed mainnet blocks, and the repair refuses a file in which two rows of
//! a block tie on it.
//!
//! This module has no dependencies, so the writer's tests include it by path.

/// One part of a table's in-block key, compared in ascending order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyPart {
    /// A column's value.
    Column(&'static str),
    /// Whether a column is set: rows without it come first. The `system_*`
    /// change tables write a block's own changes (no `system_call_index`) before
    /// those of its system calls.
    IsSet(&'static str),
}

use KeyPart::{Column, IsSet};

const CHANGE_ORDER: &[KeyPart] = &[
    Column("tx_position"),
    Column("call_position"),
    Column("change_position"),
];
const SYSTEM_CHANGE_ORDER: &[KeyPart] = &[
    IsSet("system_call_index"),
    Column("system_call_index"),
    Column("change_position"),
];

/// The EVM writer's key within a block. The positions identify source entries
/// even when the producer repeats an index or records a zero ordinal.
pub fn row_order_key(table: &str) -> Option<&'static [KeyPart]> {
    Some(match table {
        "blocks" => &[],
        "uncles" => &[Column("uncle_position")],
        "transactions" => &[Column("tx_position")],
        "withdrawals" => &[Column("withdrawal_position")],
        "logs" => &[Column("tx_position"), Column("receipt_log_position")],
        "calls" => &[Column("tx_position"), Column("call_position")],
        "access_lists" => &[Column("tx_position"), Column("access_index")],
        "set_code_authorizations" => &[Column("tx_position"), Column("authorization_index")],
        "call_logs" => &[
            Column("tx_position"),
            Column("call_position"),
            Column("call_log_position"),
        ],
        "system_calls" => &[Column("system_call_index")],
        "system_call_logs" => &[Column("system_call_index"), Column("call_log_position")],
        "keccak_preimages" => &[
            Column("tx_position"),
            Column("call_position"),
            Column("hash"),
        ],
        "system_keccak_preimages" => &[Column("system_call_index"), Column("hash")],
        "balance_changes" | "code_changes" | "storage_changes" | "nonce_changes"
        | "gas_changes" | "account_creations" => CHANGE_ORDER,
        "system_balance_changes"
        | "system_code_changes"
        | "system_storage_changes"
        | "system_nonce_changes"
        | "system_gas_changes"
        | "system_account_creations" => SYSTEM_CHANGE_ORDER,
        _ => return None,
    })
}

/// Only repair a table with its complete key. An unlabelled table must carry
/// the same positions as EVM. Never infer a transaction order from `index`
/// unless the table explicitly belongs to a family that writes it that way.
pub fn row_order_for_schema(
    table: &str,
    family: Option<&str>,
    has: impl Fn(&str) -> bool,
) -> Option<&'static [KeyPart]> {
    let key: &[KeyPart] = match (family, table) {
        (Some("antelope" | "cosmos"), "transactions") => &[Column("index")],
        (_, "blocks") | (Some("evm") | None, _) => row_order_key(table)?,
        _ => return None,
    };
    (has("block_num")
        && key.iter().all(|part| match part {
            Column(name) | IsSet(name) => has(name),
        }))
    .then_some(key)
}

/// The tables [`row_order_key`] knows, the EVM tables of `fireparq build`.
pub const EVM_TABLES: [&str; 25] = [
    "blocks",
    "transactions",
    "logs",
    "withdrawals",
    "access_lists",
    "set_code_authorizations",
    "calls",
    "balance_changes",
    "code_changes",
    "storage_changes",
    "nonce_changes",
    "gas_changes",
    "account_creations",
    "keccak_preimages",
    "system_calls",
    "system_balance_changes",
    "system_code_changes",
    "system_storage_changes",
    "system_nonce_changes",
    "system_gas_changes",
    "system_account_creations",
    "system_keccak_preimages",
    "uncles",
    "call_logs",
    "system_call_logs",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repair_needs_every_source_position() {
        let old = [
            "block_num",
            "index",
            "block_index",
            "tx_index",
            "call_index",
            "ordinal",
            "begin_ordinal",
        ];
        for family in [Some("evm"), None] {
            for table in [
                "transactions",
                "logs",
                "withdrawals",
                "calls",
                "balance_changes",
                "system_calls",
                "system_storage_changes",
            ] {
                assert_eq!(
                    row_order_for_schema(table, family, |col| old.contains(&col)),
                    None,
                    "{table}"
                );
            }
            assert!(row_order_for_schema("logs", family, |col| col != "tx_position").is_none());
            assert!(
                row_order_for_schema("logs", family, |col| col != "receipt_log_position").is_none()
            );
        }
    }

    #[test]
    fn transaction_index_order_requires_an_explicit_non_evm_family() {
        for family in ["antelope", "cosmos"] {
            assert_eq!(
                row_order_for_schema("transactions", Some(family), |col| matches!(
                    col,
                    "block_num" | "index"
                )),
                Some(&[Column("index")][..])
            );
        }
        assert!(row_order_for_schema("transactions", Some("bitcoin"), |_| true).is_none());
    }
}
