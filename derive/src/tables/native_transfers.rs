//! `native_transfers`: the calls of successful transactions that moved the
//! chain's native currency.
//!
//! On an EVM chain the native currency moves with a call: a transaction that
//! sends ether is a root `CALL` with a value, a contract paying out is an
//! inner `CALL`, and a `CREATE` can endow the contract it creates. The raw
//! lake's `calls` table has every call of every transaction as one row, with
//! its value already an exact decimal string, so a transfer is a filter over
//! that table and nothing is decoded.
//!
//! A call with a value is a transfer only if:
//!
//! - it is a `CALL` or a `CREATE`. `DELEGATE` and `CALLCODE` rows repeat
//!   their caller's value without moving anything, and a `STATIC` call
//!   cannot carry one;
//! - its effects were kept: neither the call failed or reverted, nor a
//!   parent undid it (`state_reverted`), and its transaction succeeded.
//!
//! The root call is a row like any other, and the transaction's own `value`
//! is never read: it is the root call's, and would count the transfer twice.
//!
//! This is not a ledger of every balance change. Fees, block rewards,
//! withdrawals, the payout of a `SELFDESTRUCT` and a chain's system
//! transfers are not calls, and stay in their source tables.
//!
//! One column is corrected on the way: Firehose block version 3 (Ethereum up
//! to block 22,431,083, BSC up to 47,618,306) records `begin_ordinal = 0` for
//! every root call, which would make `ordinal` 0 for most rows of those
//! blocks. Such a root takes its transaction's `begin_ordinal`, the fix
//! Firehose itself made in version 4 (`proto/ethereum.proto`,
//! `Call.begin_ordinal`).

use std::sync::Arc;

use deltalake_core::arrow::array::{
    ArrayBuilder, ArrayRef, Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::arrow::error::ArrowError;

use super::decode::{batch, flag, long, micros, text, Source};
use super::hex::Hex;
use super::{
    Column, ColumnType, Counters, DecodeError, Derivation, Family, Predicate, RowRef, SourceColumn,
    SourceTable, TableSpec, Tier, Transactions, SUCCEEDED, TRANSACTIONS,
};

/// The call types that move their value (`CREATE2` is `CREATE` in Firehose).
pub const CALL_TYPES: [&str; 2] = ["CALL", "CREATE"];

/// `calls.value` of a call without value. The raw lake writes an absent, an
/// empty and an all-zero value as this one text, so the test is a
/// comparison of text and the value is never parsed.
pub const ZERO: &str = "0";

/// Bytes of an address.
const ADDRESS_BYTES: usize = 20;

/// The raw lake's calls, as the rules read them.
pub const CALLS: SourceTable = SourceTable {
    name: "calls",
    columns: &[
        SourceColumn::required("block_num", ColumnType::Long),
        SourceColumn::required("block_id", ColumnType::String),
        SourceColumn::required("timestamp", ColumnType::Timestamp),
        SourceColumn::required("tx_hash", ColumnType::String),
        SourceColumn::required("tx_index", ColumnType::Long),
        SourceColumn::required("call_index", ColumnType::Long),
        SourceColumn::required("depth", ColumnType::Long),
        SourceColumn::required("call_type", ColumnType::String),
        SourceColumn::required("caller", ColumnType::String),
        SourceColumn::required("address", ColumnType::String),
        SourceColumn::required("value", ColumnType::String),
        SourceColumn::required("status_failed", ColumnType::Boolean),
        SourceColumn::required("status_reverted", ColumnType::Boolean),
        SourceColumn::required("state_reverted", ColumnType::Boolean),
        SourceColumn::required("begin_ordinal", ColumnType::Long),
    ],
    key: &["tx_index", "call_index"],
};

/// A NOT NULL column of the table.
const fn column(
    name: &'static str,
    ty: ColumnType,
    source: &'static str,
    description: &'static str,
) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        form: "",
        source,
        description,
    }
}

/// The reasons a candidate is rejected for, in the order of the rules.
const REJECTS: [&str; 2] = ["tx_status", "address_length"];

/// A rule that rejected a candidate: its position in [`REJECTS`].
#[derive(Clone, Copy)]
enum Reject {
    TxStatus,
    AddressLength,
}

/// The table.
pub const SPEC: TableSpec = TableSpec {
    name: "native_transfers",
    tier: Tier::Core,
    family: Family::Evm,
    decoder_version: 1,
    description: "Transfers of the chain's native currency by the calls of successful \
                  transactions: one row per `CALL` or `CREATE` that carried a value and whose \
                  effects were kept, root calls included, in the order of the source's `calls`. \
                  Not a ledger of every balance change: fees, rewards, withdrawals and \
                  `SELFDESTRUCT` payouts are not calls.",
    key: &["block_num", "tx_index", "call_index"],
    columns: &[
        column(
            "block_num",
            ColumnType::Long,
            "calls.block_num",
            "Block number.",
        ),
        column(
            "block_id",
            ColumnType::String,
            "calls.block_id",
            "Hash of the block, copied from the source: `0x` and lowercase hex.",
        ),
        column(
            "timestamp",
            ColumnType::Timestamp,
            "calls.timestamp",
            "Block time, UTC, copied from the source (whole milliseconds, stored in \
             microseconds). Rows are in block order, never ordered by this.",
        ),
        column(
            "tx_hash",
            ColumnType::String,
            "calls.tx_hash",
            "Hash of the transaction the call belongs to.",
        ),
        column(
            "tx_index",
            ColumnType::Long,
            "calls.tx_index",
            "Position of the transaction in its block.",
        ),
        column(
            "call_index",
            ColumnType::Long,
            "calls.call_index",
            "Index of the call within its transaction (Firehose `Call.index`). The root call is \
             the transaction's first.",
        ),
        column(
            "depth",
            ColumnType::Long,
            "calls.depth",
            "Depth of the call: 0 for the transaction's root call.",
        ),
        column(
            "ordinal",
            ColumnType::Long,
            "calls.begin_ordinal",
            "Firehose execution ordinal at which the call began: `calls.begin_ordinal`, except \
             that a root call (`depth = 0`) recorded with `begin_ordinal = 0` takes \
             `transactions.begin_ordinal`, because Firehose block version 3 records 0 for every \
             root call. With `block_num` and `tx_index` it orders the row against the \
             `erc20_transfers` rows of its transaction.",
        ),
        column(
            "call_type",
            ColumnType::String,
            "calls.call_type",
            "`CALL` or `CREATE` (a `CREATE2` is a `CREATE`).",
        ),
        column(
            "from",
            ColumnType::String,
            "calls.caller",
            "The caller: the account the value left.",
        ),
        column(
            "to",
            ColumnType::String,
            "calls.address",
            "The account that received the value: the callee, or for a `CREATE` the new \
             contract.",
        ),
        column(
            "amount",
            ColumnType::String,
            "calls.value",
            "Amount in wei (the smallest unit of the native currency): `calls.value`, an exact \
             decimal string, never `0`.",
        ),
        column(
            "tx_from",
            ColumnType::String,
            "transactions.from",
            "Sender of the transaction.",
        ),
        column(
            "tx_to",
            ColumnType::String,
            "transactions.to",
            "Recipient of the transaction; for a contract-creation transaction, the contract it \
             created.",
        ),
    ],
    driver: CALLS,
    // Most selective first: most calls carry no value.
    pushdown: &[
        Predicate::Differs {
            column: "value",
            value: ZERO,
        },
        Predicate::OneOf {
            column: "call_type",
            values: &CALL_TYPES,
        },
        Predicate::IsFalse {
            column: "status_failed",
        },
        Predicate::IsFalse {
            column: "status_reverted",
        },
        Predicate::IsFalse {
            column: "state_reverted",
        },
    ],
    lookup: TRANSACTIONS,
    rules: &[
        "A candidate is a `calls` row whose `call_type` is `CALL` or `CREATE`, whose `value` is \
         not `0` (compared as text, never parsed) and whose `status_failed`, `status_reverted` \
         and `state_reverted` are all false. These conditions are pushed into the read of \
         `calls`. `DELEGATE`, `CALLCODE` and `STATIC` calls move nothing, whatever `value` they \
         carry, and `state_reverted` is also true for a call that succeeded and was undone by a \
         parent.",
        "`tx_status`: the row's transaction, the `transactions` row with the same `block_num` \
         and `index = tx_index`, has `status = 'SUCCEEDED'`.",
        "`address_length`: `caller` and `address` are 20 bytes each.",
        "The root call of a transaction is a row like any other. The transaction's own `value` \
         is the root call's and is never a second row.",
        "A row's `ordinal` is `calls.begin_ordinal`, except that a root call (`depth = 0`) \
         recorded with `begin_ordinal = 0` takes `transactions.begin_ordinal`: Firehose block \
         version 3 records 0 for every root call.",
        "A candidate whose transaction is not in `transactions` fails the date. So does a \
         `caller` or `address` that is not `0x` hex, or a NULL in a column the raw lake declares \
         NOT NULL, once the rules reach it, that is, in a candidate no earlier rule rejected (a \
         NULL in a column the candidates are chosen by makes no candidate, as in the read). A \
         candidate an earlier rule rejected is counted under that rule, whatever the values it \
         was not read for hold, and `address` is read as hex only when `caller` is 20 bytes. No \
         row is derived with a NULL in place of a value the rules could not read.",
    ],
    rejects: &REJECTS,
    derivation: Derivation::NativeTransfers,
};

/// The rules, with the rows derived since the last [`Rules::finish`].
pub(super) struct Rules {
    schema: SchemaRef,
    counters: Counters,
    block_num: Int64Builder,
    block_id: StringBuilder,
    timestamp: TimestampMicrosecondBuilder,
    tx_hash: StringBuilder,
    tx_index: Int64Builder,
    call_index: Int64Builder,
    depth: Int64Builder,
    ordinal: Int64Builder,
    call_type: StringBuilder,
    from: StringBuilder,
    to: StringBuilder,
    amount: StringBuilder,
    tx_from: StringBuilder,
    tx_to: StringBuilder,
}

impl Rules {
    pub(super) fn new() -> Self {
        Self {
            schema: SPEC.file_schema(),
            counters: Counters::new(&SPEC),
            block_num: Int64Builder::new(),
            block_id: StringBuilder::new(),
            timestamp: TimestampMicrosecondBuilder::new(),
            tx_hash: StringBuilder::new(),
            tx_index: Int64Builder::new(),
            call_index: Int64Builder::new(),
            depth: Int64Builder::new(),
            ordinal: Int64Builder::new(),
            call_type: StringBuilder::new(),
            from: StringBuilder::new(),
            to: StringBuilder::new(),
            amount: StringBuilder::new(),
            tx_from: StringBuilder::new(),
            tx_to: StringBuilder::new(),
        }
    }

    pub(super) fn counters(&self) -> &Counters {
        &self.counters
    }

    pub(super) fn buffered(&self) -> usize {
        self.block_num.len()
    }

    /// Derives the transfers among `calls`, rows of the source's `calls`.
    pub(super) fn decode(
        &mut self,
        calls: &RecordBatch,
        transactions: &dyn Transactions,
    ) -> Result<(), DecodeError> {
        let source = Source::new(&CALLS, calls);
        let block_num = source.long("block_num")?;
        let block_id = source.text("block_id")?;
        let timestamp = source.micros("timestamp")?;
        let tx_hash = source.text("tx_hash")?;
        let tx_index = source.long("tx_index")?;
        let call_index = source.long("call_index")?;
        let depth = source.long("depth")?;
        let call_type = source.text("call_type")?;
        let caller = source.text("caller")?;
        let address = source.text("address")?;
        let value = source.text("value")?;
        let reverts = [
            source.flag("status_failed")?,
            source.flag("status_reverted")?,
            source.flag("state_reverted")?,
        ];
        let begin_ordinal = source.long("begin_ordinal")?;

        for row in 0..calls.num_rows() {
            // The pushed-down conditions, applied here too: a batch nothing
            // was filtered from derives the same rows. As in the read, a NULL
            // satisfies none of them.
            let (Some(kind), Some(amount)) = (text(call_type, row), text(value, row)) else {
                continue;
            };
            if !CALL_TYPES.contains(&kind) || amount == ZERO {
                continue;
            }
            if reverts.iter().any(|flags| flag(flags, row) != Some(false)) {
                continue;
            }
            self.counters.candidates += 1;

            let at = || RowRef {
                table: CALLS.name,
                block_num: long(block_num, row),
                key: vec![
                    ("tx_index", long(tx_index, row)),
                    ("call_index", long(call_index, row)),
                ],
            };
            let null = |column: &'static str| DecodeError::Null { row: at(), column };
            let hex = |column: &'static str, value| {
                Hex::parse(value).map_err(|problem| DecodeError::hex(at(), column, problem, value))
            };

            let block = long(block_num, row).ok_or_else(|| null("block_num"))?;
            let tx = long(tx_index, row).ok_or_else(|| null("tx_index"))?;
            let transaction =
                transactions
                    .get(block, tx)
                    .ok_or_else(|| DecodeError::MissingTransaction {
                        row: at(),
                        tx_index: tx,
                    })?;
            if transaction.status != SUCCEEDED {
                self.reject(Reject::TxStatus);
                continue;
            }

            let from = text(caller, row).ok_or_else(|| null("caller"))?;
            let to = text(address, row).ok_or_else(|| null("address"))?;
            if hex("caller", from)?.len() != ADDRESS_BYTES
                || hex("address", to)?.len() != ADDRESS_BYTES
            {
                self.reject(Reject::AddressLength);
                continue;
            }

            // Every value of the row before any is appended.
            let block_hash = text(block_id, row).ok_or_else(|| null("block_id"))?;
            let time = micros(timestamp, row).ok_or_else(|| null("timestamp"))?;
            let hash = text(tx_hash, row).ok_or_else(|| null("tx_hash"))?;
            let index = long(call_index, row).ok_or_else(|| null("call_index"))?;
            let level = long(depth, row).ok_or_else(|| null("depth"))?;
            let began = long(begin_ordinal, row).ok_or_else(|| null("begin_ordinal"))?;
            // Block version 3 records 0 for every root call; the root began
            // where its transaction did.
            let ordinal = if level == 0 && began == 0 {
                transaction.begin_ordinal
            } else {
                began
            };

            self.block_num.append_value(block);
            self.block_id.append_value(block_hash);
            self.timestamp.append_value(time);
            self.tx_hash.append_value(hash);
            self.tx_index.append_value(tx);
            self.call_index.append_value(index);
            self.depth.append_value(level);
            self.ordinal.append_value(ordinal);
            self.call_type.append_value(kind);
            self.from.append_value(from);
            self.to.append_value(to);
            self.amount.append_value(amount);
            self.tx_from.append_value(transaction.from);
            self.tx_to.append_value(transaction.to);
            self.counters.rows += 1;
        }
        Ok(())
    }

    fn reject(&mut self, reason: Reject) {
        self.counters.reject(reason as usize);
    }

    /// The buffered rows as a batch of the table's data files.
    pub(super) fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        let columns: Vec<(&'static str, ArrayRef)> = vec![
            ("block_num", Arc::new(self.block_num.finish())),
            ("block_id", Arc::new(self.block_id.finish())),
            (
                "timestamp",
                Arc::new(self.timestamp.finish().with_timezone("UTC")),
            ),
            ("tx_hash", Arc::new(self.tx_hash.finish())),
            ("tx_index", Arc::new(self.tx_index.finish())),
            ("call_index", Arc::new(self.call_index.finish())),
            ("depth", Arc::new(self.depth.finish())),
            ("ordinal", Arc::new(self.ordinal.finish())),
            ("call_type", Arc::new(self.call_type.finish())),
            ("from", Arc::new(self.from.finish())),
            ("to", Arc::new(self.to.finish())),
            ("amount", Arc::new(self.amount.finish())),
            ("tx_from", Arc::new(self.tx_from.finish())),
            ("tx_to", Arc::new(self.tx_to.finish())),
        ];
        batch(&SPEC, &self.schema, columns)
    }
}

#[cfg(test)]
mod tests;
