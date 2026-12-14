//! The source contract (design §3): what a run may assume of the raw lake it
//! derives from, read from the lake's own Delta logs and data files.
//!
//! The lake belongs to another program, `fireparq build`, and to its
//! maintenance job, and derive only ever reads it. So everything a derived
//! row depends on is checked here instead of assumed: the block family and
//! chain, that the lake is final-only, that the `blocks` table tiles the
//! block range without a hole or a duplicate, which dates are closed, which
//! files hold a date and that they are in the writer's row order.
//!
//! A [`Source`] holds one handle per source table for the whole run: loading
//! a table reads its whole checkpoint (tens of megabytes on a large lake),
//! while a refresh reads what was committed since. A round starts with
//! [`Source::refresh`], which refreshes `blocks` first and the other tables
//! after it. The order is the lake's frontier rule: `fireparq build` commits
//! `blocks` last, so every block the pinned `blocks` snapshot holds is
//! complete in a table loaded after it. [`Pinned`] is what the round then
//! knows, all of it from the `add.stats` of that one snapshot and without
//! reading a data file: the chain, the first block, the frontier `F`, and
//! each date's block range. The newest date is open, every other is closed.
//!
//! The rules, with their numbers in design §3:
//!
//! - **1, 2**: `blocks` carries `fireparq.blockType` (the family the selected
//!   tables are derived from) and `fireparq.chain`, and has no `fork_step` or
//!   `stream_ordinal` column: a lake of non-final events is refused.
//! - **3**: the files of `blocks` tile `[first, F]`. Sorted by block, each
//!   holds exactly as many rows as its range has blocks, each starts one
//!   block after the one before, and dates never go back. A lake with a hole
//!   has no frontier a head could follow, and a duplicated day would be
//!   derived twice.
//! - **4**: a table is missing only when its log does not exist
//!   ([`SourceError::Missing`]). A log that cannot be read is a failure
//!   ([`SourceError::Failed`]): a run that took "access denied" for "not
//!   there" would skip a table it was asked for and exit 0.
//! - **7**: a date's files, sorted by `(first block, last block, path)`, are
//!   each in the writer's order (a `part-v1-*` part of `fireparq build`, or
//!   tagged `fireparq.rowOrder = writer` by the maintenance job) and do not
//!   overlap. Two consecutive tagged files may share their boundary block,
//!   which a compaction can split across two files; a part holds whole
//!   blocks, so a block shared with a part is there twice
//!   ([`Source::date_files`]).
//! - **10**: every block of a range a table is derived from was served at
//!   the `EXTENDED` detail level ([`Source::require_extended`]).
//! - **11**: a data file that is gone ([`SourceError::Gone`]: a compaction
//!   replaced it and a VACUUM deleted it) is answered by
//!   [`Source::refresh_table`] for the tables the step reads and one more
//!   attempt, in [`crate::scan`]. Gone on that attempt too, with the table's
//!   log gone as well, it is a source deleted or moved
//!   ([`SourceError::Deleted`]), not a VACUUM.
//!
//! Rules 5 and 8 (the columns of a file, the order of its rows) are checked
//! while a file is read, in [`crate::scan`], which also bounds every read by
//! the frontier (rule 6); they are reported with the same [`Unsupported`].
//! For rule 9 the pin carries what a derived table records as its source:
//! the chain, the family and the Delta table id of `blocks`. Comparing them
//! is the derived table's side.
//!
//! None of the refusals clears by itself, so each names the files it is
//! about and its likely cause ([`Unsupported::cause`]), and has a stable
//! name ([`Unsupported::rule`]) an alert can tell from a failed request.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use chrono::{Datelike as _, NaiveDate};
use deltalake_core::arrow::array::{
    Array as _, Int64Array, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::{DeltaTable, DeltaTableError};
use firehose_parquet::delta::store::DeltaStore;
use firehose_parquet::delta::{open_table, BLOCK_TYPE_PROPERTY, CHAIN_PROPERTY, PARTITION_COLUMN};
use firehose_parquet::traits::{FORK_STEP_COLUMN, STREAM_ORDINAL_COLUMN};
use fireparq_maintenance::compact::{ROW_ORDER_TAG, WRITER_ORDER};
use fireparq_maintenance::is_missing_table;
use object_store::path::Path as ObjectPath;
use serde_json::Value;

use crate::scan::{keccak, Pushdown, Rows, BATCH_ROWS};
use crate::table::{Output, Table, TableFile};
use crate::tables::{inputs, ColumnType, Family, SourceColumn, SourceTable, TableSpec};

/// The name of the column every raw table orders its rows by first.
pub const BLOCK_NUM: &str = "block_num";

/// The `blocks` table as the contract reads its data files: one row per
/// block, so `block_num` alone is its key.
pub const BLOCKS: SourceTable = SourceTable {
    name: "blocks",
    columns: &[
        SourceColumn::required(BLOCK_NUM, ColumnType::Long),
        SourceColumn::required(DETAIL_LEVEL, ColumnType::String),
    ],
    key: &[],
};

/// The column of `blocks` that says how much of a block Firehose served.
const DETAIL_LEVEL: &str = "detail_level";

/// The block time, a column of every raw table.
const TIMESTAMP: &str = "timestamp";

/// The `blocks` table as it is read for the time of a block
/// ([`Source::block_time`]).
pub const BLOCK_TIMES: SourceTable = SourceTable {
    name: BLOCKS.name,
    columns: &[
        SourceColumn::required(BLOCK_NUM, ColumnType::Long),
        SourceColumn::required(TIMESTAMP, ColumnType::Timestamp),
    ],
    key: &[],
};

/// The detail level of a block with its traces: calls, the logs' indexes and
/// ordinals, and the transactions' statuses (`Block.DetailLevel`).
pub const EXTENDED: &str = "EXTENDED";

/// How the name of a part `fireparq build` wrote starts. Such a file holds
/// whole blocks, in the order of the stream.
pub const WRITER_PART_PREFIX: &str = "part-v1-";

/// Days from 0001-01-01 (day 1) to 1970-01-01.
const EPOCH_DAYS_FROM_CE: i32 = 719_163;

/// `date` as a Delta `date` value: days since 1970-01-01. A table's low
/// cursor is stored as this.
pub fn date32(date: NaiveDate) -> i32 {
    date.num_days_from_ce() - EPOCH_DAYS_FROM_CE
}

/// The date of a Delta `date` value; none when it is outside the calendar.
pub fn from_date32(days: i32) -> Option<NaiveDate> {
    NaiveDate::from_num_days_from_ce_opt(days.checked_add(EPOCH_DAYS_FROM_CE)?)
}

/// A `date` partition value, `YYYY-MM-DD`.
pub fn parse_date(text: &str) -> Option<NaiveDate> {
    // Ten characters: chrono alone would also read `2026-9-5`.
    (text.len() == 10)
        .then(|| NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
        .flatten()
}

/// What tells that a file's rows are in the order `fireparq build` wrote
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileOrder {
    /// A `part-v1-*` part of `fireparq build`: whole blocks, in stream order.
    Part,
    /// Tagged `fireparq.rowOrder = writer`: a compaction of the maintenance
    /// job since 1.0.6, which may hold only a part of its first or last
    /// block.
    Tagged,
    /// Neither: a compaction by delta-rs's own OPTIMIZE, or a file of another
    /// writer. Nothing says its rows are in order.
    Unknown,
}

/// An active data file of a source table, as the table's log describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceFile {
    /// The path the log gives it, relative to the table:
    /// `date=<day>/<name>`.
    pub path: String,
    /// Its `date` partition value.
    pub date: NaiveDate,
    /// The lowest `block_num` of its rows (`add.stats`).
    pub first_block: i64,
    /// The highest `block_num` of its rows.
    pub last_block: i64,
    /// Its rows (`numRecords`), when the log says.
    pub rows: Option<u64>,
    /// Its bytes: a read needs no HEAD.
    pub size: u64,
    /// Whether its rows are known to be in the writer's order.
    pub order: FileOrder,
    location: ObjectPath,
}

impl SourceFile {
    pub(crate) fn input(file: TableFile) -> Result<Self, SourceError> {
        let invalid = || {
            SourceError::failed(
                inputs::SPEC.name,
                "opening input file",
                "invalid input file metadata",
            )
        };
        let (first_block, last_block) = file.blocks().ok_or_else(invalid)?;
        if file.decoder_version != Some(inputs::SPEC.decoder_version)
            || file.kind.is_none()
            || first_block < 0
            || first_block > last_block
            || file.records != Some((last_block - first_block) as u64 + 1)
        {
            return Err(invalid());
        }
        Ok(Self {
            location: ObjectPath::parse(&file.path).map_err(|_| invalid())?,
            path: file.path,
            date: file.date,
            first_block,
            last_block,
            rows: file.records,
            size: file.size,
            order: FileOrder::Part,
        })
    }

    /// Where the file is in the table's object store.
    pub fn location(&self) -> &ObjectPath {
        &self.location
    }

    /// Whether the file can hold a block of `(after, through]`: both of its
    /// own bounds are inclusive.
    pub fn overlaps(&self, after: i64, through: i64) -> bool {
        self.last_block > after && self.first_block <= through
    }

    /// A file as a log would describe it, for the tests of what reads one.
    #[cfg(test)]
    pub(crate) fn described(
        path: &str,
        date: NaiveDate,
        (first_block, last_block): (i64, i64),
        rows: u64,
        order: FileOrder,
    ) -> Self {
        Self {
            path: path.to_owned(),
            date,
            first_block,
            last_block,
            rows: Some(rows),
            size: 1_000,
            order,
            location: ObjectPath::from(path),
        }
    }
}

impl fmt::Display for SourceFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "`{}` (blocks {} to {}",
            self.path, self.first_block, self.last_block
        )?;
        match self.rows {
            Some(rows) => write!(f, ", {rows} rows)"),
            None => write!(f, ")"),
        }
    }
}

/// A date of the source and the blocks it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DateRange {
    /// The `date` partition.
    pub date: NaiveDate,
    /// The date's first block.
    pub first: i64,
    /// The date's last block; for the open date, the frontier.
    pub last: i64,
    /// The active files of `blocks` that hold it.
    pub files: usize,
}

impl DateRange {
    /// The date as a Delta `date` value.
    pub fn date32(&self) -> i32 {
        date32(self.date)
    }

    /// The blocks of the date.
    pub fn blocks(&self) -> u64 {
        u64::try_from(self.last - self.first + 1).unwrap_or(0)
    }
}

/// The dates of the source in order, with their block ranges: at least one
/// date, ascending, and each starting one block after the one before. So the
/// map covers every block from [`DateMap::first`] to [`DateMap::frontier`]
/// exactly once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DateMap(Vec<DateRange>);

impl DateMap {
    /// The map of `dates`; none unless there is at least one, each holds a
    /// block, the dates ascend and the blocks continue from one date to the
    /// next.
    pub fn new(dates: Vec<DateRange>) -> Option<Self> {
        let continues = |pair: &[DateRange]| {
            pair[0].date < pair[1].date && pair[0].last.checked_add(1) == Some(pair[1].first)
        };
        (!dates.is_empty()
            && dates.iter().all(|date| date.first <= date.last)
            && dates.windows(2).all(continues))
        .then_some(Self(dates))
    }

    /// The first block the source holds.
    pub fn first(&self) -> i64 {
        self.first_date().first
    }

    /// The source frontier `F`: the last block `blocks` holds, and so the
    /// last block every other table is complete up to.
    pub fn frontier(&self) -> i64 {
        self.open().last
    }

    /// The source's oldest date.
    pub fn first_date(&self) -> &DateRange {
        &self.0[0]
    }

    /// The open date `d_F`: the newest one, which still grows.
    pub fn open(&self) -> &DateRange {
        &self.0[self.0.len() - 1]
    }

    /// Every date, oldest first.
    pub fn iter(&self) -> std::slice::Iter<'_, DateRange> {
        self.0.iter()
    }

    /// The dates of the source.
    #[allow(clippy::len_without_is_empty)] // Never empty.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The range of `date`, if the source has blocks of it.
    pub fn get(&self, date: NaiveDate) -> Option<&DateRange> {
        self.0
            .binary_search_by_key(&date, |range| range.date)
            .ok()
            .map(|at| &self.0[at])
    }

    /// The date that holds `block`; none outside `[first, F]`.
    pub fn of_block(&self, block: i64) -> Option<&DateRange> {
        let at = self.0.partition_point(|range| range.last < block);
        self.0.get(at).filter(|range| range.first <= block)
    }

    /// Whether `date` is a date of the source that no longer grows: any but
    /// the newest. A closed date is complete because block times never go
    /// back across midnight, which the tiling check asserts.
    pub fn is_closed(&self, date: NaiveDate) -> bool {
        date < self.open().date && self.get(date).is_some()
    }
}

impl<'a> IntoIterator for &'a DateMap {
    type Item = &'a DateRange;
    type IntoIter = std::slice::Iter<'a, DateRange>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// What a round knows of the source, all of it from one snapshot of
/// `blocks`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pinned {
    /// `fireparq.chain`: the chain's name, as the lake records it.
    pub chain: String,
    /// `fireparq.blockType`: the lake's block family.
    pub block_type: String,
    /// The Delta table id (`metaData.id`) of `blocks`. It survives a rebind
    /// or a rename of the lake and changes when the lake is rebuilt, which
    /// is what a derived table records as its source.
    pub table_id: String,
    /// The Delta version of the `blocks` snapshot.
    pub version: u64,
    /// The dates and their blocks.
    pub dates: DateMap,
}

impl Pinned {
    /// The first block the source holds.
    pub fn first(&self) -> i64 {
        self.dates.first()
    }

    /// The source frontier `F`.
    pub fn frontier(&self) -> i64 {
        self.dates.frontier()
    }
}

/// Why the source cannot be derived from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceError {
    /// The table has no Delta log: the lake was built without it.
    Missing { table: String },
    /// `blocks` exists and holds no block yet: there is nothing to derive.
    Empty,
    /// The source breaks a rule of the contract.
    Unsupported(Box<Unsupported>),
    /// A data file an active log entry names is not there: a compaction
    /// replaced it and a VACUUM deleted it since the table was refreshed.
    Gone { table: String, file: String },
    /// A data file is gone, and the table's Delta log with it: the source
    /// was deleted or moved after the run read it.
    Deleted { table: String, file: String },
    /// Anything else: access denied, a request that failed, a damaged log or
    /// file. Never "missing".
    Failed {
        table: String,
        /// What was being done, as in "reading `<file>`".
        action: String,
        /// The error's own text.
        message: String,
    },
}

impl SourceError {
    pub(crate) fn unsupported(table: &str, date: Option<NaiveDate>, problem: Problem) -> Self {
        SourceError::Unsupported(Box::new(Unsupported {
            table: table.to_owned(),
            date,
            problem,
        }))
    }

    /// The rule of the contract the source breaks, when that is the error:
    /// what a `source_unsupported` line reports.
    pub fn refusal(&self) -> Option<&Unsupported> {
        match self {
            SourceError::Unsupported(refusal) => Some(refusal),
            _ => None,
        }
    }

    pub(crate) fn failed(table: &str, action: impl Into<String>, error: impl fmt::Display) -> Self {
        SourceError::Failed {
            table: table.to_owned(),
            action: action.into(),
            message: format!("{error:#}"),
        }
    }
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceError::Missing { table } => write!(
                f,
                "the source has no `{table}` table: there is no Delta log at `<source>/{table}`"
            ),
            SourceError::Empty => write!(
                f,
                "the source's `blocks` table holds no block yet: there is nothing to derive \
                 until `fireparq build` has written its first blocks"
            ),
            SourceError::Unsupported(unsupported) => unsupported.fmt(f),
            SourceError::Gone { table, file } => write!(
                f,
                "the source's `{table}` file `{file}` is gone: a compaction replaced it and a \
                 VACUUM deleted it after this run read the table's log. The next run reads the \
                 files that replaced it; a run must end within the source's VACUUM retention"
            ),
            SourceError::Deleted { table, file } => write!(
                f,
                "the source's `{table}` file `{file}` is gone, and so is the table's Delta \
                 log: the source was deleted or moved after this run read it. Nothing of the \
                 date was committed; the next run reads the source as it is then"
            ),
            SourceError::Failed {
                table,
                action,
                message,
            } => write!(
                f,
                "the source's `{table}` table: {action} failed: {message}"
            ),
        }
    }
}

impl std::error::Error for SourceError {}

/// A rule of the source contract the source breaks: the table, the date when
/// the rule is about one date, and what was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unsupported {
    /// The source table.
    pub table: String,
    /// The date whose files or rows break the rule; none for a rule about
    /// the whole table.
    pub date: Option<NaiveDate>,
    pub problem: Problem,
}

/// A row's place in a table's order: its block and its in-block key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    pub block: i64,
    /// The key's columns and values, in the key's order.
    pub key: Vec<(&'static str, i64)>,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "block {}", self.block)?;
        for (column, value) in &self.key {
            write!(f, ", {column} {value}")?;
        }
        Ok(())
    }
}

/// What breaks the contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Problem {
    /// Rule 1: `blocks` lacks a property every table of `fireparq build`
    /// has.
    NotALake { property: &'static str },
    /// Rule 1: the lake is of another block family.
    Family {
        found: String,
        expected: &'static str,
    },
    /// Rule 2: `blocks` has a column only a non-final lake has.
    NotFinal { column: &'static str },
    /// Rules 3 and 7: a file's log entry lacks what the rules are checked
    /// with.
    Stats { file: String, lacks: &'static str },
    /// Rule 3: a file of `blocks` does not hold one row per block of its
    /// range.
    Records { file: SourceFile },
    /// Rule 3: no file of `blocks` holds the blocks between two files.
    Gap {
        before: SourceFile,
        after: SourceFile,
    },
    /// Rule 3: two files of `blocks` hold the same blocks.
    Duplicate {
        first: SourceFile,
        second: SourceFile,
    },
    /// Rule 3: a later block is in an earlier date.
    Dates {
        first: SourceFile,
        second: SourceFile,
    },
    /// Rule 7: nothing says the file's rows are in the writer's order.
    RowOrder { file: SourceFile },
    /// Rule 7: two files of a date hold a common range of blocks.
    Overlap {
        first: SourceFile,
        second: SourceFile,
    },
    /// Rule 7: two files share their boundary block and one of them is a
    /// part of `fireparq build`, which holds whole blocks.
    SharedBlock {
        first: SourceFile,
        second: SourceFile,
    },
    /// Rule 5: a file lacks a column a read projects or filters by (`found`
    /// is none), or holds it in another Arrow type.
    Column {
        file: String,
        column: String,
        expected: String,
        found: Option<String>,
    },
    /// Rule 8: a NULL in `block_num` or in a column of the in-block key.
    NullKey { file: String, column: String },
    /// Rule 8: a row is not strictly after the row before it, by block and
    /// then by the table's in-block key. `previous_file` is the file of the
    /// row before, when it is another one.
    Order {
        file: String,
        previous_file: Option<String>,
        previous: Position,
        row: Position,
    },
    /// Rule 10: a block was not served at the `EXTENDED` detail level.
    Detail {
        file: String,
        block: i64,
        /// The level found; none for a NULL.
        level: Option<String>,
    },
    /// Rule 10: the rows of `blocks` in a range are not its blocks, each
    /// once and in order. `found` is none when the rows end early.
    Blocks {
        file: Option<String>,
        expected: i64,
        found: Option<i64>,
    },
}

/// What `fireparq maintenance` does about a date that is out of order, for
/// the messages.
const REPAIR: &str = "`fireparq maintenance` on the source sorts such a date back into the \
                      writer's order (a repair, `OPTIMIZE_REPAIR_DATES` dates per table per \
                      run); derive it after that";

/// The duplication fixed in v1.8.0 (#717) and v1.9.0 (#756), for the
/// messages.
const OVERLAPPING_COMPACTIONS: &str = "two overlapping `fireparq maintenance` runs up to v1.8.0 \
                                       could both compact a date and leave its rows twice \
                                       (#717)";

impl Unsupported {
    /// The rule's stable name, for an output line and an alert.
    pub fn rule(&self) -> &'static str {
        match &self.problem {
            Problem::NotALake { .. } => "not_a_lake",
            Problem::Family { .. } => "block_type",
            Problem::NotFinal { .. } => "not_final",
            Problem::Stats { .. } => "file_stats",
            Problem::Records { .. } => "blocks_records",
            Problem::Gap { .. } => "blocks_gap",
            Problem::Duplicate { .. } => "blocks_duplicate",
            Problem::Dates { .. } => "blocks_dates",
            Problem::RowOrder { .. } => "row_order",
            Problem::Overlap { .. } => "files_overlap",
            Problem::SharedBlock { .. } => "shared_block",
            Problem::Column { .. } => "column",
            Problem::NullKey { .. } => "null_key",
            Problem::Order { .. } => "rows_order",
            Problem::Detail { .. } => "detail_level",
            Problem::Blocks { .. } => "blocks_rows",
        }
    }

    /// The files the rule is broken by, as the table's log names them: none
    /// for a rule about the table itself, else one or two.
    pub fn files(&self) -> Vec<&str> {
        match &self.problem {
            Problem::NotALake { .. } | Problem::Family { .. } | Problem::NotFinal { .. } => vec![],
            Problem::Stats { file, .. }
            | Problem::Column { file, .. }
            | Problem::NullKey { file, .. }
            | Problem::Detail { file, .. } => vec![file],
            Problem::Records { file } | Problem::RowOrder { file } => vec![&file.path],
            Problem::Gap {
                before: first,
                after: second,
            }
            | Problem::Duplicate { first, second }
            | Problem::Dates { first, second }
            | Problem::Overlap { first, second }
            | Problem::SharedBlock { first, second } => vec![&first.path, &second.path],
            Problem::Order {
                file,
                previous_file,
                ..
            } => previous_file
                .iter()
                .chain([file])
                .map(String::as_str)
                .collect(),
            Problem::Blocks { file, .. } => file.iter().map(String::as_str).collect(),
        }
    }

    /// The likely cause, and what clears it.
    pub fn cause(&self) -> String {
        match &self.problem {
            Problem::NotALake { .. } => "the source root is not the root of a lake `fireparq \
                                         build` wrote: give `--source` the directory or prefix \
                                         that holds `blocks/`, `transactions/` and the other raw \
                                         tables"
                .to_owned(),
            Problem::Family { expected, .. } => format!(
                "the tables selected are derived from `{expected}` lakes only (`fireparq build \
                 --block-type {expected}`)"
            ),
            Problem::NotFinal { .. } => "the lake was built with `--final-blocks-only=false`: its \
                                         rows are events a later event can undo. Derive from a \
                                         lake built with the default, final blocks only"
                .to_owned(),
            Problem::Stats { .. } => "every file `fireparq build` and `fireparq maintenance` \
                                      write has them; the file was added by another writer"
                .to_owned(),
            Problem::Records { .. } => format!(
                "a block is missing from the file or is in it twice; {OVERLAPPING_COMPACTIONS}. \
                 The date has to be rebuilt in the source"
            ),
            Problem::Gap { .. } => "a hole in the lake, or a parallel backfill that is not sealed \
                                    yet: derive needs every block up to the frontier. Run it \
                                    again once `fireparq backfill seal` has succeeded"
                .to_owned(),
            Problem::Duplicate { .. } => format!(
                "a day in the lake twice: {OVERLAPPING_COMPACTIONS}. The date has to be rebuilt \
                 in the source"
            ),
            Problem::Dates { .. } => "a block time that goes back across midnight UTC: a date \
                                      that looked complete got another block, so no date of this \
                                      lake can be derived as a whole"
                .to_owned(),
            Problem::RowOrder { .. } => format!(
                "a compaction by delta-rs's own OPTIMIZE (`fireparq maintenance` up to 1.0.5), \
                 which does not keep the order of rows. {REPAIR}"
            ),
            Problem::Overlap { .. } => format!(
                "a date compacted out of block order, or one whose rows are there twice. \
                 {REPAIR}; a repair that reports rows it cannot order found the date twice \
                 ({OVERLAPPING_COMPACTIONS}), and the date has to be rebuilt in the source"
            ),
            Problem::SharedBlock { .. } => format!(
                "a part of `fireparq build` holds whole blocks, so the block is in the date \
                 twice: {OVERLAPPING_COMPACTIONS}. The date has to be rebuilt in the source"
            ),
            Problem::Column { .. } => "derive reads the columns and types `fireparq build` \
                                       writes for an EVM lake, with byte values as `0x` hex \
                                       text: the lake was written by another mapper version or \
                                       with another encoding"
                .to_owned(),
            Problem::NullKey { .. } => "the raw lake declares the column NOT NULL: the file is \
                                        damaged or was not written by `fireparq build`"
                .to_owned(),
            Problem::Order { .. } => format!(
                "a block that is in the date twice ({OVERLAPPING_COMPACTIONS}), or rows out of \
                 the writer's order. {REPAIR}; a block that is there twice needs the date \
                 rebuilt in the source"
            ),
            Problem::Detail { .. } => "the Firehose endpoint served the block without its \
                                       traces: the lake has no calls for it, and its log \
                                       indexes, ordinals and transaction statuses mean something \
                                       else. The derived tables need a lake of `EXTENDED` blocks"
                .to_owned(),
            Problem::Blocks { .. } => format!(
                "a block missing from a file of `blocks` or in it twice; \
                 {OVERLAPPING_COMPACTIONS}. The date has to be rebuilt in the source"
            ),
        }
    }
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table = &self.table;
        write!(f, "the source's `{table}` table")?;
        if let Some(date) = self.date {
            write!(f, ", date {date}")?;
        }
        write!(f, ": ")?;
        match &self.problem {
            Problem::NotALake { property } => write!(f, "it has no `{property}` property")?,
            Problem::Family { found, .. } => write!(
                f,
                "it is a table of a `{found}` lake (`{BLOCK_TYPE_PROPERTY}`)"
            )?,
            Problem::NotFinal { column } => write!(f, "it has a `{column}` column")?,
            Problem::Stats { file, lacks } => {
                write!(f, "the log entry of `{file}` has no {lacks}")?
            }
            Problem::Records { file } => write!(
                f,
                "{file} does not hold one row per block: its range has {} blocks",
                file.last_block - file.first_block + 1
            )?,
            Problem::Gap { before, after } => write!(
                f,
                "blocks {} to {} are missing, between {before} and {after}",
                before.last_block + 1,
                after.first_block - 1
            )?,
            Problem::Duplicate { first, second } => write!(
                f,
                "block {} is in two files, {first} and {second}",
                second.first_block
            )?,
            Problem::Dates { first, second } => write!(
                f,
                "block {} is in date {}, after block {} in date {}: {second} follows {first}",
                second.first_block, second.date, first.last_block, first.date
            )?,
            Problem::RowOrder { file } => write!(
                f,
                "{file} is neither a `{WRITER_PART_PREFIX}*` part of `fireparq build` nor tagged \
                 `{ROW_ORDER_TAG} = {WRITER_ORDER}`, so nothing says its rows are in the \
                 writer's order"
            )?,
            Problem::Overlap { first, second } => write!(
                f,
                "two files hold blocks {} to {}: {first} and {second}",
                second.first_block,
                first.last_block.min(second.last_block)
            )?,
            Problem::SharedBlock { first, second } => write!(
                f,
                "block {} is in two files and one of them is a part of `fireparq build`: \
                 {first} and {second}",
                second.first_block
            )?,
            Problem::Column {
                file,
                column,
                expected,
                found: None,
            } => write!(f, "`{file}` has no column `{column}` ({expected})")?,
            Problem::Column {
                file,
                column,
                expected,
                found: Some(found),
            } => write!(
                f,
                "`{file}` holds column `{column}` as {found}, not {expected}"
            )?,
            Problem::NullKey { file, column } => write!(f, "`{file}` has a NULL in `{column}`")?,
            Problem::Order {
                file,
                previous_file,
                previous,
                row,
            } => {
                write!(
                    f,
                    "in `{file}` the row at {row} follows the row at {previous}"
                )?;
                if let Some(other) = previous_file {
                    write!(f, " of `{other}`")?;
                }
                write!(f, ": rows must be in block order, and strictly ascending")?;
                if !row.key.is_empty() {
                    let key: Vec<&str> = row.key.iter().map(|(column, _)| *column).collect();
                    write!(f, " by ({}) within a block", key.join(", "))?;
                }
            }
            Problem::Detail { file, block, level } => {
                let level = level.as_deref().unwrap_or("NULL");
                write!(
                    f,
                    "block {block} (`{file}`) has detail level `{level}`, not `{EXTENDED}`"
                )?
            }
            Problem::Blocks {
                file,
                expected,
                found,
            } => {
                match found {
                    Some(found) => write!(f, "block {found} is where block {expected} belongs")?,
                    None => write!(f, "the rows end before block {expected}")?,
                }
                if let Some(file) = file {
                    write!(f, " (`{file}`)")?;
                }
            }
        }
        write!(f, ". Likely cause: {}", self.cause())
    }
}

/// A table's state after the last refresh that touched it.
type Slot = Result<Arc<DeltaTable>, SourceError>;

/// The raw lake a run derives from: one handle per source table, and the
/// rules of the contract over them.
///
/// A clone shares the handles, so the tasks of a round read the same
/// snapshots and a refresh by one of them serves all.
#[derive(Clone)]
pub struct Source {
    inner: Arc<Inner>,
    pub(crate) stream: Option<Arc<firehose_parquet::config::Config>>,
}

struct InputSnapshot {
    table: Arc<Table>,
    // Keep the real frontier for lag reporting even when the input job
    // has only captured an earlier prefix of the newest day.
    lake: Arc<Pinned>,
}

struct Inner {
    store: DeltaStore,
    // One immutable snapshot shared by the entire round, including workers.
    inputs_store: Option<DeltaStore>,
    inputs: RwLock<Option<InputSnapshot>>,
    /// The families of the selected tables, each once.
    families: Vec<Family>,
    /// The source tables the selected tables read, each once; never
    /// `blocks`.
    needed: Vec<&'static str>,
    /// The handles, each replaced whole by a refresh: a reader keeps the
    /// snapshot it started with.
    tables: RwLock<BTreeMap<String, Slot>>,
    /// One refresh at a time: two tasks that lose the same file refresh the
    /// table once each, the second reading nothing new.
    refreshing: tokio::sync::Mutex<()>,
}

impl Source {
    /// The lake in `store`, as the source of `tables`. Nothing is requested.
    pub fn new(store: DeltaStore, tables: &[&TableSpec]) -> Self {
        Self::with_inputs(store, tables, None)
    }

    pub(crate) fn with_inputs(
        store: DeltaStore,
        tables: &[&TableSpec],
        inputs_store: Option<DeltaStore>,
    ) -> Self {
        let mut families = Vec::new();
        let mut needed = Vec::new();
        for spec in tables {
            if !families.contains(&spec.family) {
                families.push(spec.family);
            }
            for table in spec.sources() {
                if table.name != BLOCKS.name && !needed.contains(&table.name) {
                    needed.push(table.name);
                }
            }
        }
        if tables
            .iter()
            .any(|spec| spec.reads_native_changes(inputs_store.is_some()))
        {
            needed.extend(crate::scan::native::TABLES.map(|table| table.name));
        }
        if tables
            .iter()
            .any(|s| keccak::needed(s, inputs_store.is_some()))
        {
            needed.push(keccak::TABLE.name);
        }
        Self {
            stream: None,
            inner: Arc::new(Inner {
                store,
                inputs_store,
                inputs: RwLock::new(None),
                families,
                needed,
                tables: RwLock::new(BTreeMap::new()),
                refreshing: tokio::sync::Mutex::new(()),
            }),
        }
    }

    /// Starts a round: refreshes `blocks`, checks rules 1 to 3 on it and
    /// pins what it says, then refreshes every other table the selected
    /// tables read. Always in that order, so that those tables are complete
    /// up to the pinned frontier.
    ///
    /// An error is about `blocks`, and so about the whole source: it has no
    /// log ([`SourceError::Missing`], which is a failure of the run and
    /// never a table to skip), holds no block, breaks the contract or cannot
    /// be read. What is wrong with another table is kept for
    /// [`Source::require`], because it fails only the tables derived from
    /// it.
    pub async fn refresh(&self) -> Result<Pinned, SourceError> {
        let _one = self.inner.refreshing.lock().await;
        let blocks = self.reload(BLOCKS.name).await;
        self.set(BLOCKS.name, blocks.clone());
        let mut pinned = pin(blocks?.as_ref(), &self.inner.families)?;
        if let Some(store) = &self.inner.inputs_store {
            let inputs = Self::pin_inputs(store.clone(), &mut pinned)
                .await
                .map_err(|error| {
                    SourceError::failed(inputs::SPEC.name, "pinning private inputs", error)
                })?;
            *self
                .inner
                .inputs
                .write()
                .unwrap_or_else(PoisonError::into_inner) = Some(inputs);
        }
        for table in &self.inner.needed {
            let slot = self.reload(table).await;
            self.set(table, slot);
        }
        Ok(pinned)
    }

    pub(crate) fn inputs(&self) -> Option<Arc<Table>> {
        self.inner
            .inputs
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|snapshot| Arc::clone(&snapshot.table))
    }

    pub(crate) fn input_lake(&self) -> Option<Arc<Pinned>> {
        self.inner
            .inputs
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|snapshot| Arc::clone(&snapshot.lake))
    }

    // A capture can lag the lake at either end. Plan only dates covered
    // by both snapshots. Never declare a partially captured low day sealed.
    async fn pin_inputs(store: DeltaStore, pinned: &mut Pinned) -> anyhow::Result<InputSnapshot> {
        let table = Output::new(store, None)
            .open(&inputs::SPEC)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing balance_inputs table"))?;
        anyhow::ensure!(
            table.source_mismatch(pinned)?.is_none(),
            "balance_inputs belongs to another source"
        );
        let progress = table
            .progress()
            .await?
            .ok_or_else(|| anyhow::anyhow!("balance_inputs has no committed blocks"))?;
        anyhow::ensure!(
            progress.version == inputs::SPEC.decoder_version,
            "incompatible balance_inputs version"
        );
        anyhow::ensure!(
            pinned
                .dates
                .get(progress.low)
                .is_some_and(|date| date.first == progress.first),
            "balance_inputs low date does not match the lake"
        );
        let dates = pinned
            .dates
            .iter()
            .filter(|range| range.date >= progress.low && range.first <= progress.head)
            .cloned()
            .map(|mut range| {
                range.last = range.last.min(progress.head);
                range
            })
            .collect();
        let lake = Arc::new(pinned.clone());
        pinned.dates =
            DateMap::new(dates).ok_or_else(|| anyhow::anyhow!("no shared balance input range"))?;
        Ok(InputSnapshot {
            table: Arc::new(table),
            lake,
        })
    }

    /// Rule 4: whether the source can feed `spec`. The first of its source
    /// tables that is missing ([`SourceError::Missing`]: the table is
    /// skipped under the default selection and fails when it was named), or
    /// that could not be read ([`SourceError::Failed`]: a failure either
    /// way).
    pub fn require(&self, spec: &TableSpec) -> Result<(), SourceError> {
        for table in spec.sources() {
            self.table(table.name)?;
        }
        if spec.reads_native_changes(self.inner.inputs_store.is_some()) {
            for table in crate::scan::native::TABLES {
                self.table(table.name)?;
            }
        }
        if keccak::needed(spec, self.inner.inputs_store.is_some()) {
            self.has_keccak()?;
        }
        Ok(())
    }

    pub(crate) fn has_keccak(&self) -> Result<bool, SourceError> {
        use firehose_parquet::delta::DESCRIPTOR_PROPERTY;
        let name = keccak::TABLE.name;
        let table = match self.table(name) {
            Err(SourceError::Missing { .. }) => return Ok(false),
            other => other?,
        };
        let blocks = self.table(BLOCKS.name)?;
        let reference = blocks
            .snapshot()
            .map_err(|e| snapshot_error(BLOCKS.name, e))?;
        let snapshot = table.snapshot().map_err(|e| snapshot_error(name, e))?;
        for property in [CHAIN_PROPERTY, BLOCK_TYPE_PROPERTY, DESCRIPTOR_PROPERTY] {
            let expected = reference.metadata().configuration().get(property);
            if expected.is_none() || expected != snapshot.metadata().configuration().get(property) {
                return Err(SourceError::failed(
                    name,
                    "checking stream identity",
                    property,
                ));
            }
        }
        Ok(true)
    }

    /// Rule 11: reads what was committed to `table` since its handle was
    /// loaded, after a read found a file of the step gone. The pin of the
    /// round stands, also when the table is `blocks`: rows at or below the
    /// frontier never change, only the files that hold them, and a table
    /// read later than the pin is as complete for it as one read just after
    /// it.
    pub async fn refresh_table(&self, table: &str) -> Result<(), SourceError> {
        let _one = self.inner.refreshing.lock().await;
        let slot = self.reload(table).await;
        let result = slot.as_ref().map(|_| ()).map_err(Clone::clone);
        self.set(table, slot);
        result
    }

    /// Whether `table` still has a Delta log: asked when a file of it was
    /// gone twice, to tell a VACUUM from a source that was deleted or moved.
    pub async fn has_log(&self, table: &str) -> Result<bool, SourceError> {
        let log_store = self
            .inner
            .store
            .log_store(table)
            .map_err(|error| SourceError::failed(table, "opening its log", error))?;
        log_store
            .is_delta_table_location()
            .await
            .map_err(|error| SourceError::failed(table, "listing its log", error))
    }

    /// Rule 7: the active files of `date` in `table`, in block order (by
    /// first block, last block, then path), each in the writer's order and
    /// none overlapping another, except two tagged files that share their
    /// boundary block. Empty when the table has no row of the date.
    ///
    /// The files are those of the table's handle: after
    /// [`Source::refresh_table`] they are what replaced the files before.
    pub fn date_files(&self, table: &str, date: NaiveDate) -> Result<Vec<SourceFile>, SourceError> {
        let handle = self.table(table)?;
        in_writer_order(table, date, files_of(&handle, table, Some(date))?)
    }

    /// Rule 10: every block of `(after, through]`, a range inside `date`,
    /// was served at the `EXTENDED` detail level. One projected read of the
    /// date's `blocks` files, which also proves the rows of the range to be
    /// its blocks, each once and in order.
    pub async fn require_extended(
        &self,
        date: NaiveDate,
        after: i64,
        through: i64,
    ) -> Result<(), SourceError> {
        self.require_extended_in(date, after, through, BATCH_ROWS)
            .await
    }

    /// [`Source::require_extended`], reading `batch_rows` rows at a time.
    pub(crate) async fn require_extended_in(
        &self,
        date: NaiveDate,
        after: i64,
        through: i64,
        batch_rows: usize,
    ) -> Result<(), SourceError> {
        let files = self.date_files(BLOCKS.name, date)?;
        let store = self.object_store(BLOCKS.name)?;
        let mut rows = Rows::new(
            store,
            BLOCKS,
            Pushdown::none(),
            files,
            (after, through),
            batch_rows,
        );
        let refused = |problem: Problem| SourceError::unsupported(BLOCKS.name, Some(date), problem);
        let mut expected = after + 1;
        while let Some(batch) = rows.next().await? {
            let column = |name: &str| batch.column_by_name(name).expect("a checked column");
            let blocks = column(BLOCK_NUM)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a checked column");
            let levels = column(DETAIL_LEVEL)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("a checked column");
            for row in 0..batch.num_rows() {
                let block = blocks.value(row);
                if block != expected {
                    return Err(refused(Problem::Blocks {
                        file: Some(rows.file().to_owned()),
                        expected,
                        found: Some(block),
                    }));
                }
                let level = levels.is_valid(row).then(|| levels.value(row));
                if level != Some(EXTENDED) {
                    return Err(refused(Problem::Detail {
                        file: rows.file().to_owned(),
                        block,
                        level: level.map(str::to_owned),
                    }));
                }
                expected += 1;
            }
        }
        if expected <= through {
            return Err(refused(Problem::Blocks {
                file: None,
                expected,
                found: None,
            }));
        }
        Ok(())
    }

    /// The block time of `block`, a block of `date`, in microseconds since
    /// the epoch: what tells how far behind the chain a table's head is. One
    /// projected read of the `blocks` file that holds the block.
    ///
    /// A file found gone is the caller's to answer, with
    /// [`Source::refresh_table`] and another call.
    pub async fn block_time(&self, date: NaiveDate, block: i64) -> Result<i64, SourceError> {
        let files = self.date_files(BLOCKS.name, date)?;
        let store = self.object_store(BLOCKS.name)?;
        let mut rows = Rows::new(
            store,
            BLOCK_TIMES,
            Pushdown::none(),
            files,
            (block - 1, block),
            1,
        );
        let refused = |problem: Problem| SourceError::unsupported(BLOCKS.name, Some(date), problem);
        let Some(batch) = rows.next().await? else {
            return Err(refused(Problem::Blocks {
                file: None,
                expected: block,
                found: None,
            }));
        };
        let times = batch
            .column_by_name(TIMESTAMP)
            .and_then(|column| column.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .expect("a checked column");
        if times.is_null(0) {
            return Err(refused(Problem::NullKey {
                file: rows.file().to_owned(),
                column: TIMESTAMP.to_owned(),
            }));
        }
        Ok(times.value(0))
    }

    /// The store the data files of `table` are read from, relative to the
    /// table.
    pub(crate) fn object_store(&self, table: &str) -> Result<ObjectStoreRef, SourceError> {
        Ok(self.table(table)?.object_store())
    }

    /// The handle of `table` as the last refresh left it.
    fn table(&self, table: &str) -> Result<Arc<DeltaTable>, SourceError> {
        let tables = self
            .inner
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        match tables.get(table) {
            Some(slot) => slot.clone(),
            None => Err(SourceError::failed(
                table,
                "reading its files",
                "the table was not refreshed in this run: it is not a source of the selected \
                 tables, or a round did not start with a refresh",
            )),
        }
    }

    fn set(&self, table: &str, slot: Slot) {
        let mut tables = self
            .inner
            .tables
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        tables.insert(table.to_owned(), slot);
    }

    /// The table at its latest version: an open handle is brought up to
    /// date, a table not opened yet (or missing so far) is probed and
    /// loaded.
    async fn reload(&self, table: &str) -> Slot {
        let open = self.table(table).ok();
        if let Some(handle) = open {
            let mut next = DeltaTable::clone(&handle);
            next.update_state()
                .await
                .map_err(|error| SourceError::failed(table, "refreshing its log", error))?;
            return Ok(Arc::new(next));
        }
        let missing = || SourceError::Missing {
            table: table.to_owned(),
        };
        let log_store = self
            .inner
            .store
            .log_store(table)
            .map_err(|error| SourceError::failed(table, "opening its log", error))?;
        // Probed first: loading a table that is not there makes the kernel
        // log an error of its own. A listing that fails is not an absence.
        let exists = log_store
            .is_delta_table_location()
            .await
            .map_err(|error| SourceError::failed(table, "listing its log", error))?;
        if !exists {
            // The raw group is optional only on lakes without either log.
            if table == keccak::TABLE.name && self.has_log("system_keccak_preimages").await? {
                return Err(SourceError::failed(
                    table,
                    "opening its log",
                    "incomplete Keccak inventory",
                ));
            }
            return Err(missing());
        }
        match open_table(log_store).await {
            Ok(handle) => Ok(Arc::new(handle)),
            Err(error) if table != keccak::TABLE.name && is_missing_table(&error) => Err(missing()),
            Err(error) => Err(SourceError::failed(table, "loading its log", error)),
        }
    }
}

fn snapshot_error(table: &str, error: DeltaTableError) -> SourceError {
    SourceError::failed(table, "reading its snapshot", error)
}

/// Rules 1 to 3 on a snapshot of `blocks`, and what it pins.
fn pin(blocks: &DeltaTable, families: &[Family]) -> Result<Pinned, SourceError> {
    let table = BLOCKS.name;
    let refused = |problem: Problem| SourceError::unsupported(table, None, problem);
    let snapshot = blocks
        .snapshot()
        .map_err(|error| snapshot_error(table, error))?;
    let metadata = snapshot.metadata();
    let property = |name: &'static str| {
        metadata
            .configuration()
            .get(name)
            .cloned()
            .ok_or_else(|| refused(Problem::NotALake { property: name }))
    };
    let block_type = property(BLOCK_TYPE_PROPERTY)?;
    if let Some(family) = families.iter().find(|family| family.label() != block_type) {
        return Err(refused(Problem::Family {
            found: block_type,
            expected: family.label(),
        }));
    }
    let chain = property(CHAIN_PROPERTY)?;
    let schema = snapshot.schema();
    for column in [FORK_STEP_COLUMN, STREAM_ORDINAL_COLUMN] {
        if schema.field(column).is_some() {
            return Err(refused(Problem::NotFinal { column }));
        }
    }
    let files = files_of(blocks, table, None)?;
    if files.is_empty() {
        return Err(SourceError::Empty);
    }
    Ok(Pinned {
        chain,
        block_type,
        table_id: metadata.id().to_owned(),
        version: snapshot.version(),
        dates: tile(files)?,
    })
}

/// The active files of `table`, of `date` alone when one is given, as the
/// handle's snapshot lists them. Never a directory listing: a date's
/// directory also holds the files a compaction replaced.
fn files_of(
    table: &DeltaTable,
    name: &str,
    date: Option<NaiveDate>,
) -> Result<Vec<SourceFile>, SourceError> {
    let snapshot = table
        .snapshot()
        .map_err(|error| snapshot_error(name, error))?;
    let mut files = Vec::new();
    for file in snapshot.log_data().iter() {
        let path = file.path().to_string();
        let lacks = |lacks: &'static str| {
            SourceError::unsupported(
                name,
                date,
                Problem::Stats {
                    file: path.clone(),
                    lacks,
                },
            )
        };
        let partition = file
            .partition_values_map()
            .get(PARTITION_COLUMN)
            .cloned()
            .flatten();
        let Some(file_date) = partition.as_deref().and_then(parse_date) else {
            return Err(lacks("`date` partition value (`YYYY-MM-DD`)"));
        };
        if date.is_some_and(|date| date != file_date) {
            continue;
        }
        let stats: Value = file
            .stats()
            .and_then(|stats| serde_json::from_str(&stats).ok())
            .unwrap_or(Value::Null);
        let bound = |kind: &str| stats.get(kind)?.get(BLOCK_NUM)?.as_i64();
        let (Some(first_block), Some(last_block)) = (bound("minValues"), bound("maxValues")) else {
            return Err(lacks("`block_num` bounds (`add.stats`)"));
        };
        if first_block > last_block {
            return Err(lacks("`block_num` range: its minimum is above its maximum"));
        }
        let name_of = path.rsplit('/').next().unwrap_or(&path);
        let order = if name_of.starts_with(WRITER_PART_PREFIX) {
            FileOrder::Part
        } else {
            // The deprecated conversion is the only one that carries the tags.
            #[allow(deprecated)]
            let tags = file.add_action().tags;
            let tagged = tags
                .as_ref()
                .and_then(|tags| tags.get(ROW_ORDER_TAG).cloned().flatten())
                .is_some_and(|value| value == WRITER_ORDER);
            if tagged {
                FileOrder::Tagged
            } else {
                FileOrder::Unknown
            }
        };
        files.push(SourceFile {
            date: file_date,
            first_block,
            last_block,
            rows: stats.get("numRecords").and_then(Value::as_u64),
            size: u64::try_from(file.size()).unwrap_or(0),
            order,
            location: file.object_store_path(),
            path,
        });
    }
    Ok(files)
}

/// The order every rule reads a table's files in.
fn in_block_order(files: &mut [SourceFile]) {
    files.sort_by(|a, b| {
        (a.first_block, a.last_block, &a.path).cmp(&(b.first_block, b.last_block, &b.path))
    });
}

/// Rule 3: the date map of the files of `blocks`, which must tile the block
/// range from the first block to the last.
fn tile(mut files: Vec<SourceFile>) -> Result<DateMap, SourceError> {
    let refused = |problem: Problem| SourceError::unsupported(BLOCKS.name, None, problem);
    in_block_order(&mut files);
    let mut dates: Vec<DateRange> = Vec::new();
    let mut previous: Option<&SourceFile> = None;
    for file in &files {
        let blocks = u64::try_from(file.last_block - file.first_block + 1).ok();
        match file.rows {
            None => {
                return Err(refused(Problem::Stats {
                    file: file.path.clone(),
                    lacks: "`numRecords` (`add.stats`)",
                }))
            }
            Some(rows) if Some(rows) != blocks => {
                return Err(refused(Problem::Records { file: file.clone() }))
            }
            Some(_) => {}
        }
        if let Some(before) = previous {
            let pair = || (before.clone(), file.clone());
            if file.first_block <= before.last_block {
                let (first, second) = pair();
                return Err(refused(Problem::Duplicate { first, second }));
            }
            if file.first_block > before.last_block + 1 {
                let (before, after) = pair();
                return Err(refused(Problem::Gap { before, after }));
            }
            if file.date < before.date {
                let (first, second) = pair();
                return Err(refused(Problem::Dates { first, second }));
            }
        }
        match dates.last_mut() {
            Some(range) if range.date == file.date => {
                range.last = file.last_block;
                range.files += 1;
            }
            _ => dates.push(DateRange {
                date: file.date,
                first: file.first_block,
                last: file.last_block,
                files: 1,
            }),
        }
        previous = Some(file);
    }
    Ok(DateMap::new(dates).expect("files that tile give a date map"))
}

/// Rule 7 on the files of `date` in `table`: sorted in block order, each in
/// the writer's order, none overlapping the one before.
fn in_writer_order(
    table: &str,
    date: NaiveDate,
    mut files: Vec<SourceFile>,
) -> Result<Vec<SourceFile>, SourceError> {
    let refused = |problem: Problem| SourceError::unsupported(table, Some(date), problem);
    in_block_order(&mut files);
    for (at, file) in files.iter().enumerate() {
        if file.order == FileOrder::Unknown {
            return Err(refused(Problem::RowOrder { file: file.clone() }));
        }
        // The file before is the one that reaches furthest: none before it
        // overlapped.
        let Some(before) = at.checked_sub(1).map(|at| &files[at]) else {
            continue;
        };
        let (first, second) = (before.clone(), file.clone());
        if file.first_block < before.last_block {
            return Err(refused(Problem::Overlap { first, second }));
        }
        let part = FileOrder::Part;
        if file.first_block == before.last_block && (before.order == part || file.order == part) {
            return Err(refused(Problem::SharedBlock { first, second }));
        }
    }
    Ok(files)
}

#[cfg(test)]
mod tests;
