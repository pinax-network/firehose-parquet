//! The projection is a contract with the pinned upstream modules. The
//! persistence checks for failed EIP-7702 transactions inspect *ordinals*
//! in all change lists, even during native-only replay. The large storage
//! words, preimages, return data and log payloads are only needed by tokens.
//! Only qualified maps need complete receipts, frame-log identities and
//! system preimages. Do not widen the Core scan for those fields.

use super::Projection;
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

macro_rules! blocks {
    ($($column:expr),*) => {
        SourceTable {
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
                $($column,)*
            ],
            key: &[],
        }
    };
}

pub(in crate::scan) const BLOCKS: SourceTable = blocks!();
pub(in crate::scan) const QUALIFIED_BLOCKS: SourceTable = blocks!(opt("header_hash", String));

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
    (@token $(, $column:expr)*) => {
        calls!(req("output", String), req("status_failed", Boolean),
            req("status_reverted", Boolean), req("executed_code", Boolean) $(, $column)*)
    };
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

macro_rules! transactions {
    ($($column:expr),* $(,)?) => {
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
            req("num_calls", Long),
            $($column,)*
        )
    };
}

pub(in crate::scan) fn tables(native: bool, erc20: bool) -> Vec<SourceTable> {
    debug_assert!(native || erc20);
    children(Projection::core(erc20))
}

pub(in crate::scan) fn tables_qualified() -> Vec<SourceTable> {
    children(Projection::Qualified)
}

/// Topological order: a transaction precedes its frames, a frame precedes
/// its effects. The projections share each read when requested together.
fn children(projection: Projection) -> Vec<SourceTable> {
    let qualified = projection == Projection::Qualified;
    let mut tables = vec![
        if qualified {
            transactions!(
                req("receipt_present", Boolean),
                opt("cumulative_gas_used", Long),
                opt("num_logs", Long)
            )
        } else {
            transactions!()
        },
        transaction!(
            "set_code_authorizations",
            req("authorization_index", Long),
            opt("address", String),
            req("nonce", Decimal20),
            opt("authority", String),
            req("authority_present", Boolean),
            req("discarded", Boolean)
        ),
        match projection {
            Projection::Native => calls!(),
            Projection::Erc20 => calls!(@token),
            Projection::Qualified => calls!(@token,
                req("address_delegates_to_present", Boolean),
                opt("address_delegates_to", String)
            ),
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
        if qualified {
            child!(
                "system_calls",
                req("system_call_index", Long),
                req("call_index", Long),
                REVERTED,
                req("caller", String),
                ADDRESS,
                req("begin_ordinal", Long)
            )
        } else {
            child!(
                "system_calls",
                req("system_call_index", Long),
                req("call_index", Long),
                REVERTED
            )
        },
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
    if projection != Projection::Native {
        tables.extend([
            if qualified {
                frame!(
                    "call_logs",
                    LOG,
                    ORDINAL,
                    REVERTED,
                    ADDRESS,
                    req("topics", Strings),
                    req("data", String),
                    req("log_index", Long),
                    req("block_index", Long)
                )
            } else {
                frame!(
                    "call_logs",
                    LOG,
                    ORDINAL,
                    REVERTED,
                    ADDRESS,
                    req("topics", Strings),
                    req("data", String)
                )
            },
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
    if qualified {
        tables.extend([
            transaction!(
                "logs",
                req("receipt_log_position", Long),
                req("log_index", Long),
                req("block_index", Long),
                ORDINAL,
                ADDRESS,
                req("topics", Strings),
                opt("data", String)
            ),
            child!(
                "system_call_logs",
                req("system_call_index", Long),
                req("call_index", Long),
                LOG,
                ORDINAL,
                REVERTED,
                ADDRESS,
                req("topics", Strings),
                req("data", String),
                req("log_index", Long),
                req("block_index", Long)
            ),
            child!(
                "system_keccak_preimages",
                req("system_call_index", Long),
                req("call_index", Long),
                req("begin_ordinal", Long),
                req("hash", String),
                req("preimage", String)
            ),
        ]);
    }
    tables
}
