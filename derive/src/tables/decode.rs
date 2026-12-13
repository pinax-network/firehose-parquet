//! What the tables' rules share: the driver rows they are given, the
//! transactions they join, the batches they build, what they count and how
//! they fail.
//!
//! A [`Decoder`] is fed batches of a table's driver rows, in the source's
//! order, with the transactions of those rows' blocks. For each row it
//! decides, in this order: whether the row is a candidate (the pushed-down
//! conditions, applied again here so that the result does not depend on the
//! read having applied them); whether a rule rejects it, which is counted
//! under the first rule that does; and otherwise it appends one derived row.
//! Rows leave in the order they came in.
//!
//! Three things are never turned into a NULL or a silently missing row,
//! because each means the source is not the lake derive takes it for: a
//! candidate whose transaction is not among the transactions, a byte value
//! a rule reads that is not `0x` hex, and a NULL in a column the raw lake
//! declares NOT NULL. Each is a [`DecodeError`] that names the row, and
//! fails the date, once the rules reach the value. The transaction of every
//! candidate is looked up, by its `block_num` and `tx_index`; every other
//! value is read by the rule that needs it, and a column the derived row
//! only copies is read once every rule has passed, as text: it is checked
//! for a NULL, not as hex (`block_id`, `tx_hash`, and the transaction's
//! `from` and `to`, are copied as the lake holds them). So a candidate an earlier rule
//! rejected is counted under that rule, whatever its other values hold: text
//! that is not hex, or a NULL, in a value no rule read for it fails nothing.

use std::fmt;
use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::arrow::error::ArrowError;

use super::hex::HexError;
use super::{
    erc20_transfers, event, native_transfers, ColumnType, Derivation, SourceTable, TableSpec,
};

/// A transaction, as the rules read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tx<'a> {
    /// `transactions.from`: the sender.
    pub from: &'a str,
    /// `transactions.to`: the recipient, or the contract a creation
    /// transaction created.
    pub to: &'a str,
    /// `transactions.status`: `SUCCEEDED`, `FAILED`, `REVERTED` or `UNKNOWN`.
    pub status: &'a str,
    /// `transactions.begin_ordinal`.
    pub begin_ordinal: i64,
}

/// The transactions of the blocks a driver batch covers.
pub trait Transactions {
    /// The transaction at position `index` of block `block_num`, if the
    /// source has it.
    fn get(&self, block_num: i64, index: i64) -> Option<Tx<'_>>;
}

/// What the rules made of the driver rows they were given.
/// `candidates == rows + ` the sum of `rejected`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Counters {
    /// Driver rows that pass the pushed-down conditions.
    pub candidates: u64,
    /// Rows derived.
    pub rows: u64,
    /// Candidates no row was derived from, by the first rule that rejected
    /// them: every reason of the table in the order of its rules, with zero
    /// for a rule that rejected nothing.
    pub rejected: Vec<(&'static str, u64)>,
}

impl Counters {
    /// Nothing counted yet, for the rules of `spec`.
    pub fn new(spec: &TableSpec) -> Self {
        Self {
            candidates: 0,
            rows: 0,
            rejected: spec.rejects.iter().map(|reason| (*reason, 0)).collect(),
        }
    }

    /// The candidates rejected for `reason`; 0 for a reason the table lacks.
    pub fn rejected(&self, reason: &str) -> u64 {
        self.rejected
            .iter()
            .find(|(name, _)| *name == reason)
            .map_or(0, |(_, count)| *count)
    }

    /// The candidates rejected, whatever the reason.
    pub fn rejected_total(&self) -> u64 {
        self.rejected.iter().map(|(_, count)| count).sum()
    }

    /// Counts one candidate rejected by the rule at `position` of the
    /// table's reasons.
    pub(super) fn reject(&mut self, position: usize) {
        self.rejected[position].1 += 1;
    }
}

/// The driver row an error is about: its table, its block and its place in
/// the block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowRef {
    /// The source table.
    pub table: &'static str,
    /// The row's `block_num`; none when that is what is NULL.
    pub block_num: Option<i64>,
    /// The row's in-block key, as the source table orders its rows:
    /// `block_index` for `logs`, `tx_index` and `call_index` for `calls`.
    pub key: Vec<(&'static str, Option<i64>)>,
}

impl fmt::Display for RowRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value =
            |value: &Option<i64>| value.map_or("NULL".to_owned(), |value| value.to_string());
        write!(
            f,
            "the `{}` row at block {}",
            self.table,
            value(&self.block_num)
        )?;
        for (column, index) in &self.key {
            write!(f, ", {column} {}", value(index))?;
        }
        Ok(())
    }
}

/// Why a batch of driver rows could not be derived. The date it belongs to
/// fails: nothing of it is committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The batch lacks a column the rules read, or holds it in another type
    /// than the raw lake's.
    Column {
        table: &'static str,
        column: &'static str,
        /// The Arrow type the rules read the column as.
        expected: String,
        /// The Arrow type the batch has; none when it lacks the column.
        found: Option<String>,
    },
    /// A column the raw lake declares NOT NULL is NULL in a candidate row.
    Null { row: RowRef, column: &'static str },
    /// A candidate row whose transaction the source does not have.
    MissingTransaction { row: RowRef, tx_index: i64 },
    /// A byte value the rules read that is not `0x` hex.
    Hex {
        row: RowRef,
        column: &'static str,
        problem: HexError,
        /// The value, cut to its first characters.
        value: String,
    },
}

/// The characters of a malformed value an error shows.
const SHOWN_CHARS: usize = 80;

impl DecodeError {
    /// A value of `column` that is not hex.
    pub(super) fn hex(row: RowRef, column: &'static str, problem: HexError, value: &str) -> Self {
        let mut shown: String = value.chars().take(SHOWN_CHARS).collect();
        if shown.len() < value.len() {
            shown.push_str("...");
        }
        DecodeError::Hex {
            row,
            column,
            problem,
            value: shown,
        }
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Column {
                table,
                column,
                expected,
                found: None,
            } => write!(
                f,
                "the rows read from `{table}` have no column `{column}` ({expected}): the read \
                 must project every column the table's rules read"
            ),
            DecodeError::Column {
                table,
                column,
                expected,
                found: Some(found),
            } => write!(
                f,
                "`{table}.{column}` is read as {found}, not {expected}: derive reads the types \
                 `fireparq build` writes for an EVM lake, with byte values as `0x` hex text"
            ),
            DecodeError::Null { row, column } => write!(
                f,
                "{row}: `{}.{column}` is NULL, in a column the raw lake declares NOT NULL; the \
                 source is not a lake `fireparq build` wrote, or the file is damaged",
                row.table
            ),
            DecodeError::MissingTransaction { row, tx_index } => write!(
                f,
                "{row}: the source's `transactions` has no row for that block with index \
                 {tx_index}. Every row of `{}` belongs to a transaction, so the source's tables \
                 disagree for this block: compare them before deriving this date again",
                row.table
            ),
            DecodeError::Hex {
                row,
                column,
                problem,
                value,
            } => write!(
                f,
                "{row}: `{}.{column}` is not `0x` hex ({problem}): {value:?}. An EVM lake holds \
                 byte values as `0x` and lowercase hex, and derive reads no other encoding",
                row.table
            ),
        }
    }
}

impl std::error::Error for DecodeError {}

/// A batch of driver rows, its columns taken by name and in the type the raw
/// lake has them in, whatever their order in the batch and whatever else the
/// batch holds.
pub(super) struct Source<'a> {
    table: &'static SourceTable,
    batch: &'a RecordBatch,
}

impl<'a> Source<'a> {
    pub(super) fn new(table: &'static SourceTable, batch: &'a RecordBatch) -> Self {
        Self { table, batch }
    }

    /// The column `name`, which the table's projection declares as `ty`.
    fn column<T: Array + 'static>(
        &self,
        name: &'static str,
        ty: ColumnType,
    ) -> Result<&'a T, DecodeError> {
        debug_assert!(
            self.table
                .column(name)
                .is_some_and(|column| column.ty == ty),
            "{}.{name} is not projected as {ty:?}",
            self.table.name
        );
        let error = |found: Option<String>| DecodeError::Column {
            table: self.table.name,
            column: name,
            expected: ty.arrow().to_string(),
            found,
        };
        let array = self.batch.column_by_name(name).ok_or_else(|| error(None))?;
        array
            .as_any()
            .downcast_ref::<T>()
            .filter(|_| array.data_type() == &ty.arrow())
            .ok_or_else(|| error(Some(array.data_type().to_string())))
    }

    pub(super) fn text(&self, name: &'static str) -> Result<&'a StringArray, DecodeError> {
        self.column(name, ColumnType::String)
    }

    pub(super) fn long(&self, name: &'static str) -> Result<&'a Int64Array, DecodeError> {
        self.column(name, ColumnType::Long)
    }

    pub(super) fn flag(&self, name: &'static str) -> Result<&'a BooleanArray, DecodeError> {
        self.column(name, ColumnType::Boolean)
    }

    pub(super) fn micros(
        &self,
        name: &'static str,
    ) -> Result<&'a TimestampMicrosecondArray, DecodeError> {
        self.column(name, ColumnType::Timestamp)
    }
}

/// The text at `row`; none for a NULL.
pub(super) fn text(array: &StringArray, row: usize) -> Option<&str> {
    array.is_valid(row).then(|| array.value(row))
}

/// The integer at `row`; none for a NULL.
pub(super) fn long(array: &Int64Array, row: usize) -> Option<i64> {
    array.is_valid(row).then(|| array.value(row))
}

/// The flag at `row`; none for a NULL.
pub(super) fn flag(array: &BooleanArray, row: usize) -> Option<bool> {
    array.is_valid(row).then(|| array.value(row))
}

/// The microseconds at `row`; none for a NULL.
pub(super) fn micros(array: &TimestampMicrosecondArray, row: usize) -> Option<i64> {
    array.is_valid(row).then(|| array.value(row))
}

/// A batch of `spec`'s data files from its columns, each given with its
/// name: placed in the table's order, every column once and none besides.
/// Two columns of one type cannot change places unnoticed.
pub(super) fn batch(
    spec: &TableSpec,
    schema: &SchemaRef,
    mut columns: Vec<(&'static str, ArrayRef)>,
) -> Result<RecordBatch, ArrowError> {
    let mut arrays = Vec::with_capacity(spec.columns.len());
    for column in spec.columns {
        let at = columns
            .iter()
            .position(|(name, _)| *name == column.name)
            .ok_or_else(|| {
                ArrowError::SchemaError(format!(
                    "the rules of {} build no column `{}`",
                    spec.name, column.name
                ))
            })?;
        arrays.push(columns.swap_remove(at).1);
    }
    if let Some((name, _)) = columns.first() {
        return Err(ArrowError::SchemaError(format!(
            "the rules of {} build a column `{name}` the table lacks, or build it twice",
            spec.name
        )));
    }
    RecordBatch::try_new(Arc::clone(schema), arrays)
}

/// The rules of one table, run over its driver rows.
///
/// One decoder serves one date step: feed it the driver's batches in order
/// ([`Decoder::decode`]), take the rows out whenever enough are buffered
/// ([`Decoder::finish`]), and read the counts at the end
/// ([`Decoder::counters`]).
pub struct Decoder {
    rules: Rules,
}

enum Rules {
    Erc20Transfers(erc20_transfers::Rules),
    NativeTransfers(native_transfers::Rules),
    Event(event::Rules),
}

impl Decoder {
    /// A decoder of `spec`'s rules, with nothing buffered or counted.
    ///
    /// # Panics
    ///
    /// When `spec` is an event's table that the registry does not hold: a
    /// table is derived only by its registered specification
    /// ([`super::find`]), whatever decoder version `spec` itself names.
    pub fn new(spec: &TableSpec) -> Self {
        let rules = match spec.derivation {
            Derivation::Erc20Transfers => Rules::Erc20Transfers(erc20_transfers::Rules::new()),
            Derivation::NativeTransfers => Rules::NativeTransfers(native_transfers::Rules::new()),
            Derivation::Erc20Balances | Derivation::NativeBalances | Derivation::BalanceInputs => {
                panic!("balance projections need the original Extended block")
            }
            Derivation::Event(event) => {
                let registered = super::find(event.table)
                    .filter(|table| table.derivation == spec.derivation)
                    .unwrap_or_else(|| panic!("the event table `{}` is not registered", spec.name));
                Rules::Event(event::Rules::new(registered, event))
            }
        };
        Self { rules }
    }

    /// The table whose rows this derives.
    pub fn spec(&self) -> &'static TableSpec {
        match &self.rules {
            Rules::Erc20Transfers(_) => &erc20_transfers::SPEC,
            Rules::NativeTransfers(_) => &native_transfers::SPEC,
            Rules::Event(rules) => rules.spec(),
        }
    }

    /// Derives the rows of `driver`, a batch of the table's driver rows with
    /// at least the columns of its projection (taken by name), and buffers
    /// them. `transactions` must hold the transactions of every block in the
    /// batch.
    ///
    /// The batch may be what a read left after the pushdown or every row of
    /// the driver table: the derived rows and the counts are the same.
    ///
    /// After an error the decoder holds part of the batch: drop it.
    pub fn decode(
        &mut self,
        driver: &RecordBatch,
        transactions: &dyn Transactions,
    ) -> Result<(), DecodeError> {
        match &mut self.rules {
            Rules::Erc20Transfers(rules) => rules.decode(driver, transactions),
            Rules::NativeTransfers(rules) => rules.decode(driver, transactions),
            Rules::Event(rules) => rules.decode(driver, transactions, 0..driver.num_rows()),
        }
    }

    /// Rows selected by topic in a shared scan, in source order.
    pub(crate) fn decode_event_rows(
        &mut self,
        driver: &RecordBatch,
        transactions: &dyn Transactions,
        rows: &[usize],
    ) -> Result<(), DecodeError> {
        let Rules::Event(rules) = &mut self.rules else {
            unreachable!("only events select by topic")
        };
        rules.decode(driver, transactions, rows.iter().copied())
    }

    /// The derived rows buffered since the last [`Decoder::finish`].
    pub fn buffered(&self) -> usize {
        match &self.rules {
            Rules::Erc20Transfers(rules) => rules.buffered(),
            Rules::NativeTransfers(rules) => rules.buffered(),
            Rules::Event(rules) => rules.buffered(),
        }
    }

    /// The buffered rows as one batch of the table's file schema
    /// ([`TableSpec::file_schema`]), possibly empty; the buffer is empty
    /// after.
    pub fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        match &mut self.rules {
            Rules::Erc20Transfers(rules) => rules.finish(),
            Rules::NativeTransfers(rules) => rules.finish(),
            Rules::Event(rules) => rules.finish(),
        }
    }

    /// What was counted over every batch so far.
    pub fn counters(&self) -> &Counters {
        match &self.rules {
            Rules::Erc20Transfers(rules) => rules.counters(),
            Rules::NativeTransfers(rules) => rules.counters(),
            Rules::Event(rules) => rules.counters(),
        }
    }
}
