//! The projection is a contract with the pinned upstream modules. The
//! persistence checks for failed EIP-7702 transactions inspect *ordinals*
//! in all change lists, even during native-only replay. The large storage
//! words, preimages, return data and log payloads are only needed by ERC-20.

use crate::tables::{ColumnType::*, SourceColumn, SourceTable};

const fn req(name: &'static str, ty: crate::tables::ColumnType) -> SourceColumn {
    SourceColumn::required(name, ty)
}

const fn opt(name: &'static str, ty: crate::tables::ColumnType) -> SourceColumn {
    SourceColumn::nullable(name, ty)
}

const NUMBER: SourceColumn = req("block_num", Long);
const ID: SourceColumn = req("block_id", String);
const TIME: SourceColumn = req("timestamp", Timestamp);

pub(in crate::scan) const BLOCKS: SourceTable = SourceTable {
    name: "blocks",
    columns: &[
        NUMBER,
        ID,
        TIME,
        req("number", Long),
        req("hash", String),
        req("num_transactions", Long),
        req("detail_level", String),
        req("detail_level_code", Integer),
        req("ver", Integer),
        req("payload_length", Long),
        req("header_present", Boolean),
        opt("header_number", Long),
        opt("header_timestamp_seconds", Long),
        opt("header_timestamp_nanos", Integer),
        req("parent_hash", String),
        req("state_root", String),
        req("mix_hash", String),
        req("coinbase", String),
        req("gas_used", Long),
        opt("base_fee_per_gas", String),
    ],
    key: &[],
};

// Child ordering resets at each parent. The assembler checks the source
// list positions rather than treating a tracer index as a unique key.
macro_rules! child {
    ($name:literal, $($column:expr),+ $(,)?) => {
        SourceTable {
            name: $name,
            columns: const { &[NUMBER, ID, TIME, req("block_number", Long), $($column),+] },
            key: &[],
        }
    };
}

macro_rules! transaction {
    ($name:literal, $($column:expr),+ $(,)?) => {
        child!($name, req("tx_position", Long), req("tx_index", Long), req("tx_hash", String), $($column),+)
    };
}

macro_rules! frame {
    ($name:literal, $($column:expr),+ $(,)?) => {
        transaction!($name, req("call_position", Long), req("call_index", Long), $($column),+)
    };
}

macro_rules! calls {
    ($($column:expr),* $(,)?) => {
        frame!("calls", req("parent_index", Long), req("depth", Long), req("call_type_code", Integer),
            req("caller", String), req("address", String), req("value", String),
            req("value_present", Boolean), req("gas_limit", Long), req("input", String),
            req("state_reverted", Boolean), req("suicide", Boolean),
            req("begin_ordinal", Long), req("end_ordinal", Long) $(, $column)*)
    };
}

const CHANGE: SourceColumn = req("change_position", Long);
const ORDINAL: SourceColumn = req("ordinal", Long);
const ADDRESS: SourceColumn = req("address", String);
const OLD: SourceColumn = req("old_value", String);
const NEW: SourceColumn = req("new_value", String);
const REVERTED: SourceColumn = req("state_reverted", Boolean);
const OLD_PRESENT: SourceColumn = req("old_value_present", Boolean);
const NEW_PRESENT: SourceColumn = req("new_value_present", Boolean);
const REASON: SourceColumn = req("reason_code", Integer);
const LOG: SourceColumn = req("call_log_position", Long);

/// Topological order: a transaction precedes its frames, a frame precedes
/// its effects. Both projections share each read when requested together.
pub(in crate::scan) fn tables(native: bool, erc20: bool) -> Vec<SourceTable> {
    debug_assert!(native || erc20);
    let mut tables = vec![
        child!(
            "transactions",
            req("tx_position", Long),
            req("index", Long),
            req("hash", String),
            req("from", String),
            req("to", String),
            req("value", String),
            req("value_present", Boolean),
            req("input", String),
            req("nonce", Long),
            req("type_code", Integer),
            req("status_code", Integer),
            req("begin_ordinal", Long),
            req("end_ordinal", Long),
            req("gas_limit", Long),
            req("gas_used", Long),
            opt("gas_price", String),
            req("num_calls", Long)
        ),
        transaction!(
            "set_code_authorizations",
            req("authorization_index", Long),
            opt("address", String),
            req("nonce", Decimal20),
            opt("authority", String),
            req("authority_present", Boolean),
            req("discarded", Boolean)
        ),
        if erc20 {
            calls!(
                req("output", String),
                req("status_failed", Boolean),
                req("status_reverted", Boolean),
                req("executed_code", Boolean)
            )
        } else {
            calls!()
        },
        frame!(
            "balance_changes",
            CHANGE,
            ORDINAL,
            REVERTED,
            ADDRESS,
            OLD,
            NEW,
            OLD_PRESENT,
            NEW_PRESENT,
            REASON
        ),
        frame!(
            "nonce_changes",
            CHANGE,
            ORDINAL,
            REVERTED,
            ADDRESS,
            req("old_value", Long),
            req("new_value", Long)
        ),
        frame!(
            "account_creations",
            CHANGE,
            ORDINAL,
            REVERTED,
            req("account", String)
        ),
        frame!("gas_changes", CHANGE, ORDINAL, REVERTED),
        frame!(
            "code_changes",
            CHANGE,
            ORDINAL,
            REVERTED,
            ADDRESS,
            req("old_hash", String),
            req("new_hash", String),
            req("new_code", String)
        ),
        child!(
            "system_calls",
            req("system_call_index", Long),
            req("call_index", Long),
            REVERTED
        ),
        child!(
            "system_balance_changes",
            req("scope", String),
            opt("system_call_index", Long),
            opt("call_index", Long),
            opt("state_reverted", Boolean),
            CHANGE,
            ORDINAL,
            ADDRESS,
            OLD,
            NEW,
            OLD_PRESENT,
            NEW_PRESENT,
            REASON
        ),
    ];
    if erc20 {
        tables.extend([
            frame!(
                "call_logs",
                LOG,
                ORDINAL,
                REVERTED,
                ADDRESS,
                req("topics", Strings),
                req("data", String)
            ),
            frame!(
                "storage_changes",
                CHANGE,
                ORDINAL,
                REVERTED,
                ADDRESS,
                req("key", String),
                OLD,
                NEW
            ),
            frame!(
                "keccak_preimages",
                req("hash", String),
                req("preimage", String)
            ),
            child!(
                "system_code_changes",
                req("scope", String),
                opt("system_call_index", Long),
                opt("call_index", Long),
                opt("state_reverted", Boolean),
                CHANGE,
                ORDINAL,
                ADDRESS,
                req("old_hash", String),
                req("new_hash", String),
                req("new_code", String)
            ),
            child!(
                "system_storage_changes",
                req("scope", String),
                opt("system_call_index", Long),
                opt("call_index", Long),
                opt("state_reverted", Boolean),
                CHANGE,
                ORDINAL,
                ADDRESS,
                req("key", String),
                OLD,
                NEW
            ),
        ]);
    } else {
        tables.extend([
            frame!("call_logs", LOG, ORDINAL, REVERTED),
            frame!("storage_changes", CHANGE, ORDINAL, REVERTED),
        ]);
    }
    tables
}
