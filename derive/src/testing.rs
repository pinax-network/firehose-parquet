//! Small lakes on disk in the shape `fireparq build` and `fireparq
//! maintenance` leave them, for this crate's tests and, with the
//! `test-support` feature, for those of `blocks`.
//!
//! A derived row depends on how the source's rows lie in files as much as on
//! the rows: which date a file is in, where a file or a row group ends, what
//! a file's log entry claims, how the file is named or tagged. A [`Lake`]
//! therefore writes exactly the files a test describes ([`FileSpec`]) and
//! commits exactly the log entries it asks for, a lie included. The tables
//! hold the columns derive reads and what the source contract checks, not
//! every column of a real lake, and carry a real lake's properties.
//!
//! [`Chain`] is a synthetic chain to fill a lake with: every block's rows
//! follow from its number, each transaction has its own sender, recipient
//! and amounts, and the blocks cover the cases a read has to get right (a
//! block without transactions, a failed transaction, a root call recorded as
//! Firehose block version 3 records it). [`Lake::flush`] writes a range of
//! it as `fireparq build` would, [`Lake::compact`] rewrites a date as the
//! maintenance job would, and [`Lake::delete`] is its VACUUM.

use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::NaiveDate;
use deltalake_core::arrow::array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::arrow::datatypes::{DataType as ArrowType, Field, Schema};
use deltalake_core::kernel::transaction::{CommitBuilder, CommitProperties};
use deltalake_core::kernel::{Action, Add, DataType, StructField};
use deltalake_core::operations::create::CreateBuilder;
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::arrow::ArrowWriter;
use deltalake_core::parquet::file::properties::{EnabledStatistics, WriterProperties};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::DeltaTable;
use firehose_parquet::delta::store::DeltaStore;
use firehose_parquet::delta::{
    open_table, table_properties, BLOCK_TYPE_PROPERTY, CHAIN_PROPERTY, DESCRIPTOR_PROPERTY,
    PARTITION_COLUMN,
};
use fireparq_maintenance::compact::{ROW_ORDER_TAG, WRITER_ORDER};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt as _;
use serde_json::json;
use uuid::Uuid;

use crate::scan::{Sink, SinkError};
use crate::source::{date32, parse_date, BLOCKS, BLOCK_NUM, EXTENDED, WRITER_PART_PREFIX};
use crate::tables::event::Event;
use crate::tables::testing::{
    address, bytes, calls, event_log, logs, topic, tx_hash, word, Call, Log, Txs,
};
use crate::tables::{ColumnType, TableSpec, TRANSACTIONS};

#[cfg(test)]
pub(crate) mod bucket;
#[cfg(test)]
pub(crate) mod derived;

/// The chain a [`Lake`] says it holds, unless told otherwise.
pub const CHAIN: &str = "eth-mainnet";

/// Microseconds of a day.
const DAY_MICROS: i64 = 86_400_000_000;

/// The date `text`, `YYYY-MM-DD`.
pub fn date(text: &str) -> NaiveDate {
    parse_date(text).unwrap_or_else(|| panic!("not a date: {text}"))
}

/// A row of the source's `blocks`.
#[derive(Clone, Debug)]
pub struct Block {
    pub number: i64,
    /// The block time, in microseconds.
    pub timestamp: i64,
    /// `EXTENDED`, `BASE`, or none for a NULL.
    pub detail_level: Option<String>,
}

impl Block {
    /// Block `number`, served with its traces at `timestamp`.
    pub fn extended(number: i64, timestamp: i64) -> Self {
        Self {
            number,
            timestamp,
            detail_level: Some(EXTENDED.to_owned()),
        }
    }
}

/// A row of the source's `transactions`, with the columns derive joins.
#[derive(Clone, Debug)]
pub struct Transaction {
    pub block_num: i64,
    pub index: i64,
    pub from: String,
    pub to: String,
    pub status: String,
    pub begin_ordinal: i64,
}

fn longs<T>(rows: &[T], value: impl Fn(&T) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(rows.iter().map(value)))
}

fn texts<'a, T: 'a>(rows: &'a [T], value: impl Fn(&'a T) -> Option<&'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter(rows.iter().map(value)))
}

/// `rows` as a batch of the source's `blocks`: the columns the contract
/// reads, and the block time.
pub fn blocks(rows: &[Block]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new(BLOCK_NUM, ArrowType::Int64, false),
        Field::new("timestamp", ColumnType::Timestamp.arrow(), false),
        Field::new("detail_level", ArrowType::Utf8, true),
    ]);
    let times =
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|block| block.timestamp))
            .with_timezone("UTC");
    let columns: Vec<ArrayRef> = vec![
        longs(rows, |block| block.number),
        Arc::new(times),
        texts(rows, |block| block.detail_level.as_deref()),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).expect("a batch of blocks")
}

/// The blocks of `numbers`, each served with its traces, twelve seconds
/// apart from 2023-11-14T22:13:20Z.
pub fn extended_blocks(numbers: RangeInclusive<i64>) -> RecordBatch {
    let rows: Vec<Block> = numbers
        .map(|number| Block::extended(number, 1_700_000_000_000_000 + number * 12_000_000))
        .collect();
    blocks(&rows)
}

/// `rows` as a batch of the source's `transactions`, in the projection of
/// the lookup.
pub fn transactions(rows: &[Transaction]) -> RecordBatch {
    let fields: Vec<Field> = TRANSACTIONS
        .columns
        .iter()
        .map(|column| Field::new(column.name, column.ty.arrow(), column.nullable))
        .collect();
    let columns: Vec<ArrayRef> = vec![
        longs(rows, |tx| tx.block_num),
        longs(rows, |tx| tx.index),
        texts(rows, |tx| Some(&tx.from)),
        texts(rows, |tx| Some(&tx.to)),
        texts(rows, |tx| Some(&tx.status)),
        longs(rows, |tx| tx.begin_ordinal),
    ];
    let names: Vec<&str> = fields.iter().map(|field| field.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "block_num",
            "index",
            "from",
            "to",
            "status",
            "begin_ordinal"
        ],
        "the lookup's projection"
    );
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a batch of transactions")
}

/// `rows` as the transactions the rules join in memory.
pub fn lookup(rows: &[Transaction]) -> Txs {
    rows.iter().fold(Txs::default(), |txs, tx| {
        txs.with(
            tx.block_num,
            tx.index,
            &tx.from,
            &tx.to,
            &tx.status,
            tx.begin_ordinal,
        )
    })
}

/// `batch` cut into consecutive batches that end before the rows `ends`
/// (ascending), the last one holding the rest.
pub fn cut(batch: &RecordBatch, ends: &[usize]) -> Vec<RecordBatch> {
    let mut pieces = Vec::new();
    let mut start = 0;
    for end in ends.iter().copied().chain([batch.num_rows()]) {
        pieces.push(batch.slice(start, end - start));
        start = end;
    }
    pieces
}

/// How a file says its rows are in the writer's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    /// Named `part-v1-*`, as `fireparq build` names its parts.
    Part,
    /// Named as delta-rs names a file and tagged `fireparq.rowOrder =
    /// writer`, as `fireparq maintenance` leaves a compacted file.
    Tagged,
    /// Named as delta-rs names a file, without a tag: a compaction by
    /// delta-rs's own OPTIMIZE.
    Untagged,
    /// Named as delta-rs names a file and tagged `fireparq.rowOrder` with
    /// this value: with any other than `writer`, a file whose rows another
    /// job put in an order of its own.
    TaggedAs(&'static str),
}

/// What a file's log entry says of its rows (`add.stats`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Claim {
    /// The truth.
    Rows,
    /// These block bounds and this number of records, whatever the file
    /// holds.
    Given {
        first: i64,
        last: i64,
        records: Option<u64>,
    },
    /// Nothing: no statistics.
    Nothing,
}

/// One data file to write and commit.
#[derive(Clone, Debug)]
pub struct FileSpec {
    /// The `date` partition it goes in.
    pub date: NaiveDate,
    /// Its rows, in order.
    pub rows: RecordBatch,
    pub kind: FileKind,
    /// The most rows a row group holds; 65,536 unless set, as in a part of
    /// `fireparq build`.
    pub row_group_rows: usize,
    /// Whether its row groups carry column statistics.
    pub statistics: bool,
    claim: Claim,
    name: Option<String>,
}

impl FileSpec {
    fn new(date: NaiveDate, rows: RecordBatch, kind: FileKind) -> Self {
        Self {
            date,
            rows,
            kind,
            row_group_rows: 65_536,
            statistics: true,
            claim: Claim::Rows,
            name: None,
        }
    }

    /// A part of `fireparq build`.
    pub fn part(date: NaiveDate, rows: RecordBatch) -> Self {
        Self::new(date, rows, FileKind::Part)
    }

    /// A file `fireparq maintenance` compacted.
    pub fn tagged(date: NaiveDate, rows: RecordBatch) -> Self {
        Self::new(date, rows, FileKind::Tagged)
    }

    /// A file delta-rs's OPTIMIZE compacted.
    pub fn untagged(date: NaiveDate, rows: RecordBatch) -> Self {
        Self::new(date, rows, FileKind::Untagged)
    }

    /// A compacted file tagged `fireparq.rowOrder = order`.
    pub fn tagged_as(date: NaiveDate, rows: RecordBatch, order: &'static str) -> Self {
        Self::new(date, rows, FileKind::TaggedAs(order))
    }

    /// The same file in row groups of at most `rows` rows.
    pub fn row_groups(mut self, rows: usize) -> Self {
        self.row_group_rows = rows;
        self
    }

    /// The same file without statistics in its row groups.
    pub fn without_statistics(mut self) -> Self {
        self.statistics = false;
        self
    }

    /// The same file, whose log entry claims blocks `first` to `last` in
    /// `records` rows.
    pub fn claiming(mut self, first: i64, last: i64, records: u64) -> Self {
        self.claim = Claim::Given {
            first,
            last,
            records: Some(records),
        };
        self
    }

    /// The same file, whose log entry has its block bounds and no
    /// `numRecords`.
    pub fn without_records(mut self) -> Self {
        let (first, last) = block_bounds(&self.rows);
        self.claim = Claim::Given {
            first,
            last,
            records: None,
        };
        self
    }

    /// The same file, whose log entry has no statistics.
    pub fn without_stats(mut self) -> Self {
        self.claim = Claim::Nothing;
        self
    }

    /// The same file under the name `name`.
    pub fn named(mut self, name: &str) -> Self {
        self.name = Some(name.to_owned());
        self
    }

    fn file_name(&self) -> String {
        if let Some(name) = &self.name {
            return name.clone();
        }
        let id = Uuid::new_v4();
        match self.kind {
            FileKind::Part => {
                let (first, last) = block_bounds(&self.rows);
                format!(
                    "{WRITER_PART_PREFIX}{first:010}-{last:010}-{}.parquet",
                    id.simple()
                )
            }
            FileKind::Tagged | FileKind::Untagged | FileKind::TaggedAs(_) => {
                format!("part-00000-{id}-c000.zstd.parquet")
            }
        }
    }

    fn stats(&self) -> Option<String> {
        let (first, last, records) = match self.claim {
            Claim::Nothing => return None,
            Claim::Rows => {
                let (first, last) = block_bounds(&self.rows);
                (first, last, Some(self.rows.num_rows() as u64))
            }
            Claim::Given {
                first,
                last,
                records,
            } => (first, last, records),
        };
        let mut stats = json!({
            "minValues": {BLOCK_NUM: first},
            "maxValues": {BLOCK_NUM: last},
            "nullCount": {BLOCK_NUM: 0},
        });
        if let Some(records) = records {
            stats["numRecords"] = json!(records);
        }
        Some(stats.to_string())
    }
}

/// The lowest and the highest `block_num` of `rows`.
fn block_bounds(rows: &RecordBatch) -> (i64, i64) {
    let blocks = rows
        .column_by_name(BLOCK_NUM)
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .expect("a file's rows have block_num");
    let bounds = blocks.iter().flatten().fold(None, |bounds, block| {
        let (first, last) = bounds.unwrap_or((block, block));
        Some((first.min(block), last.max(block)))
    });
    bounds.expect("a file has a row with a block_num")
}

/// The Delta type of a column of a test table.
fn delta_type(ty: &ArrowType) -> DataType {
    match ty {
        ArrowType::Int64 => DataType::LONG,
        ArrowType::Utf8 => DataType::STRING,
        ArrowType::Boolean => DataType::BOOLEAN,
        ArrowType::Timestamp(_, _) => DataType::TIMESTAMP,
        other => panic!("no test table column of {other}"),
    }
}

/// One attempt, no post-commit hook.
fn one_attempt() -> CommitProperties {
    CommitProperties::default()
        .with_max_retries(0)
        .with_create_checkpoint(false)
        .with_cleanup_expired_logs(Some(false))
}

/// A raw lake in a local directory.
pub struct Lake {
    root: PathBuf,
    /// `fireparq.blockType` and `fireparq.chain` of its tables; none for
    /// tables without the properties of `fireparq build`.
    identity: Option<(String, String)>,
}

impl Lake {
    /// An EVM lake of [`CHAIN`] below `root`, an absolute directory. Its
    /// tables are created when they are first written.
    pub fn new(root: &Path) -> Self {
        assert!(root.is_absolute(), "a lake's root is absolute");
        Self {
            root: root.to_path_buf(),
            identity: Some(("evm".to_owned(), CHAIN.to_owned())),
        }
    }

    /// The same lake, whose tables say they hold `chain` of the block family
    /// `block_type`.
    pub fn of(mut self, block_type: &str, chain: &str) -> Self {
        self.identity = Some((block_type.to_owned(), chain.to_owned()));
        self
    }

    /// The same lake, whose tables lack the `fireparq.*` properties.
    pub fn without_identity(mut self) -> Self {
        self.identity = None;
        self
    }

    /// The lake's root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The lake's Delta tables, as a run's source store.
    pub fn store(&self) -> DeltaStore {
        DeltaStore::local(&self.root).expect("an absolute root")
    }

    /// Where `path`, a file of `table` as its log names it, is on disk.
    pub fn file(&self, table: &str, path: &str) -> PathBuf {
        self.root.join(table).join(path)
    }

    /// `table` at its latest version.
    pub async fn open(&self, table: &str) -> DeltaTable {
        let log_store = self.store().log_store(table).expect("a log store");
        open_table(log_store)
            .await
            .unwrap_or_else(|error| panic!("opening {table}: {error}"))
    }

    /// Creates `table` with the columns of `rows` and the `date` partition,
    /// and the properties of a table `fireparq build` created.
    pub async fn create(&self, table: &str, rows: &RecordBatch) -> DeltaTable {
        let mut columns: Vec<StructField> = rows
            .schema()
            .fields()
            .iter()
            .map(|field| {
                StructField::new(
                    field.name(),
                    delta_type(field.data_type()),
                    field.is_nullable(),
                )
            })
            .collect();
        columns.push(StructField::new(PARTITION_COLUMN, DataType::DATE, false));
        let identity = self.identity.iter().flat_map(|(block_type, chain)| {
            [
                (DESCRIPTOR_PROPERTY, "d".repeat(64)),
                (BLOCK_TYPE_PROPERTY, block_type.clone()),
                (CHAIN_PROPERTY, chain.clone()),
            ]
        });
        let mut builder = CreateBuilder::new()
            .with_log_store(self.store().log_store(table).expect("a log store"))
            .with_table_name(table)
            .with_columns(columns)
            .with_partition_columns([PARTITION_COLUMN])
            .with_save_mode(SaveMode::ErrorIfExists)
            .with_commit_properties(one_attempt())
            // The `fireparq.*` keys are not Delta properties.
            .with_raise_if_key_not_exists(false)
            .with_configuration(identity.map(|(key, value)| (key, Some(value))));
        for (key, value) in table_properties() {
            builder = builder.with_configuration_property(key, Some(value));
        }
        builder
            .await
            .unwrap_or_else(|error| panic!("creating {table}: {error}"))
    }

    /// `table`, created with the columns of `rows` if it is not there.
    async fn ensure(&self, table: &str, rows: &RecordBatch) -> DeltaTable {
        if self.root.join(table).join("_delta_log").is_dir() {
            self.open(table).await
        } else {
            self.create(table, rows).await
        }
    }

    /// Commits `files` to `table` in one commit, as a flush of `fireparq
    /// build` appends its parts; the table is created with the columns of
    /// the first file if it is not there. Returns the files' paths, as the
    /// log names them.
    pub async fn append(&self, table: &str, files: Vec<FileSpec>) -> Vec<String> {
        let first = files.first().expect("a file to append");
        let mut handle = self.ensure(table, &first.rows).await;
        let mut adds = Vec::new();
        for file in &files {
            adds.push(write(&handle, file, true).await);
        }
        let paths = adds.iter().map(|add| add.path.clone()).collect();
        let operation = DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
        };
        let actions = adds.into_iter().map(Action::Add).collect();
        commit(&mut handle, actions, operation).await;
        paths
    }

    /// Replaces every active file of `date` in `table` by `files`, in one
    /// commit without a data change, as a compaction does. The files it
    /// replaced stay on disk until [`Lake::delete`]. Returns their paths.
    pub async fn replace(&self, table: &str, date: NaiveDate, files: Vec<FileSpec>) -> Vec<String> {
        let mut handle = self.open(table).await;
        let day = date.to_string();
        let mut actions = Vec::new();
        let mut removed = Vec::new();
        for file in handle.snapshot().expect("a snapshot").log_data().iter() {
            let partition = file.partition_values_map().get(PARTITION_COLUMN).cloned();
            if partition.flatten().as_deref() == Some(day.as_str()) {
                removed.push(file.path().to_string());
                actions.push(Action::Remove(file.remove_action(false)));
            }
        }
        for file in &files {
            assert_eq!(file.date, date, "a replacement stays in its date");
            actions.push(Action::Add(write(&handle, file, false).await));
        }
        let operation = DeltaOperation::Optimize {
            predicate: Some(format!("[\"date = '{day}'\"]")),
            target_size: 268_435_456,
        };
        commit(&mut handle, actions, operation).await;
        removed
    }

    /// Compacts `date` in `table` as `fireparq maintenance` does: its files
    /// are read in block order and their rows written, as they are, to one
    /// tagged file that replaces them. Returns the paths of the files
    /// replaced.
    pub async fn compact(&self, table: &str, date: NaiveDate) -> Vec<String> {
        let rows = self.rows(table, date).await;
        self.replace(table, date, vec![FileSpec::tagged(date, rows)])
            .await
    }

    /// The rows of `date` in `table`, its active files read one after the
    /// other in block order.
    pub async fn rows(&self, table: &str, date: NaiveDate) -> RecordBatch {
        let handle = self.open(table).await;
        let day = date.to_string();
        let mut files: Vec<(i64, String)> = Vec::new();
        for file in handle.snapshot().expect("a snapshot").log_data().iter() {
            let partition = file.partition_values_map().get(PARTITION_COLUMN).cloned();
            if partition.flatten().as_deref() != Some(day.as_str()) {
                continue;
            }
            let stats: serde_json::Value = file
                .stats()
                .and_then(|stats| serde_json::from_str(&stats).ok())
                .expect("a file with statistics");
            let first = stats["minValues"][BLOCK_NUM].as_i64().expect("a bound");
            files.push((first, file.path().to_string()));
        }
        files.sort();
        let mut batches = Vec::new();
        for (_, path) in &files {
            let file = std::fs::File::open(self.file(table, path)).expect("an active file");
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .expect("a Parquet file")
                .build()
                .expect("a reader");
            for batch in reader {
                batches.push(batch.expect("a batch"));
            }
        }
        let schema = batches.first().expect("a date with rows").schema();
        concat_batches(&schema, &batches).expect("the date's rows")
    }

    /// The active files of `table`, as its log names them, sorted.
    pub async fn active(&self, table: &str) -> Vec<String> {
        let handle = self.open(table).await;
        let snapshot = handle.snapshot().expect("a snapshot");
        let mut paths: Vec<String> = snapshot
            .log_data()
            .iter()
            .map(|file| file.path().to_string())
            .collect();
        paths.sort();
        paths
    }

    /// Deletes the data file `path` of `table` from disk, as a VACUUM does,
    /// whatever the log says of it.
    pub fn delete(&self, table: &str, path: &str) {
        std::fs::remove_file(self.file(table, path)).expect("a data file to delete");
    }

    /// Writes the blocks `numbers` of `chain` as flushes of `fireparq build`
    /// do, one per date: a part per table that has rows of the date, the
    /// other tables first and `blocks` last. Every table exists afterwards,
    /// also one without a row.
    pub async fn flush(&self, chain: &Chain, numbers: RangeInclusive<i64>) {
        self.flush_with(chain, numbers, |_| {}).await;
    }

    /// [`Lake::flush`], with the rows of each flush passed through `edit`
    /// before they are written: a chain that differs from [`Chain`] in the
    /// rows `edit` changes or drops. For a lake a test can compare with the
    /// same rows, `edit` decides row by row, whatever range it is given.
    pub async fn flush_with(
        &self,
        chain: &Chain,
        numbers: RangeInclusive<i64>,
        edit: impl Fn(&mut ChainRows),
    ) {
        let mut next = *numbers.start();
        while next <= *numbers.end() {
            let day = chain.date_of(next);
            let last = chain.last_of(day).min(*numbers.end());
            let mut rows = chain.rows(next..=last);
            edit(&mut rows);
            let tables = [
                (TRANSACTIONS.name, transactions(&rows.transactions)),
                ("logs", logs(&rows.logs)),
                ("calls", calls(&rows.calls)),
                (BLOCKS.name, blocks(&rows.blocks)),
            ];
            for (table, batch) in tables {
                if batch.num_rows() == 0 {
                    self.ensure(table, &batch).await;
                } else {
                    self.append(table, vec![FileSpec::part(day, batch)]).await;
                }
            }
            next = last + 1;
        }
    }
}

/// Writes `file` into `table` and returns its log entry, not committed.
async fn write(table: &DeltaTable, file: &FileSpec, data_change: bool) -> Add {
    let path = format!("{PARTITION_COLUMN}={}/{}", file.date, file.file_name());
    let statistics = if file.statistics {
        EnabledStatistics::Chunk
    } else {
        EnabledStatistics::None
    };
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(file.row_group_rows))
        .set_statistics_enabled(statistics)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, file.rows.schema(), Some(properties))
        .expect("a Parquet writer");
    writer.write(&file.rows).expect("a file's rows");
    writer.close().expect("a Parquet file");
    let size = i64::try_from(bytes.len()).expect("a small file");
    table
        .object_store()
        .put(&ObjectPath::parse(&path).expect("a path"), bytes.into())
        .await
        .expect("a data file written");
    let order = match file.kind {
        FileKind::Tagged => Some(WRITER_ORDER),
        FileKind::TaggedAs(order) => Some(order),
        FileKind::Part | FileKind::Untagged => None,
    };
    let tags =
        order.map(|order| HashMap::from([(ROW_ORDER_TAG.to_owned(), Some(order.to_owned()))]));
    let modified = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64);
    Add {
        path,
        partition_values: HashMap::from([(
            PARTITION_COLUMN.to_owned(),
            Some(file.date.to_string()),
        )]),
        size,
        modification_time: modified,
        data_change,
        stats: file.stats(),
        tags,
        ..Default::default()
    }
}

/// One commit on top of the handle's version.
async fn commit(table: &mut DeltaTable, actions: Vec<Action>, operation: DeltaOperation) {
    let finalized = CommitBuilder::from(one_attempt())
        .with_actions(actions)
        .build(
            Some(table.snapshot().expect("a snapshot")),
            table.log_store(),
            operation,
        )
        .await
        .expect("a commit");
    table.state = Some(finalized.snapshot);
}

/// The rows of a range of a [`Chain`], each table's in its own order.
#[derive(Clone, Debug, Default)]
pub struct ChainRows {
    pub blocks: Vec<Block>,
    pub transactions: Vec<Transaction>,
    pub logs: Vec<Log>,
    pub calls: Vec<Call>,
}

impl ChainRows {
    /// Makes the chain emit `events`: each transaction's log that is no
    /// transfer (the chain's "another event", whose `topic0` is `0xee..ee`)
    /// becomes a well-formed log of one of them, where it was. Transaction
    /// `i` of block `b` emits event `(b + 2 i) % events.len()`, with
    /// parameters that follow the block.
    ///
    /// A failed transaction emits its event like any other, and the
    /// transfers stay. The choice is not the chain's of the transactions
    /// that fail (`b + i`), so with three events or more each is emitted by
    /// transactions of both kinds. It is decided log by log, so the rows of
    /// any range of the chain are edited alike.
    pub fn emit(&mut self, events: &[&Event]) {
        let other = bytes(0xee, 32);
        let count = i64::try_from(events.len()).expect("a few events");
        for log in &mut self.logs {
            if log.topics[0].as_deref() != Some(other.as_str()) {
                continue;
            }
            let pick = (log.block_num + 2 * log.tx_index).rem_euclid(count);
            let event = events[usize::try_from(pick).expect("an index")];
            let seed = u8::try_from(log.block_num.rem_euclid(200) + 1).expect("a byte");
            let emitted = event_log(event, 0, seed, 3);
            log.topics = emitted.topics;
            log.data = emitted.data;
        }
    }
}

/// A synthetic chain: `blocks_per_day` blocks a day from `start`, the first
/// of them `first_block`, evenly spaced.
///
/// Block `b` has `b % 4` transactions, so every fourth block has none.
/// Transaction `i` of block `b`:
///
/// - is sent by [`Chain::sender`]`(b, i)` to [`Chain::recipient`]`(b, i)`,
///   which no other transaction has;
/// - failed when `(b + i) % 5 == 0`, else succeeded;
/// - emits an ERC-20 transfer of `1000 b + i`, then another event, and as
///   transaction 2 also an ERC-721 transfer;
/// - makes a root call, which carries `1000 b + 100 + i` when `b + i` is odd
///   and nothing otherwise and begins at ordinal 0 when `b % 3 == 0` (as
///   Firehose block version 3 records a root call), a `DELEGATE` that
///   repeats the root's value, and an inner `CALL` of `1000 b + 500 + i`. In
///   a failed transaction the two inner calls are reverted, the root is not
///   flagged.
#[derive(Clone, Copy, Debug)]
pub struct Chain {
    pub start: NaiveDate,
    pub first_block: i64,
    pub blocks_per_day: i64,
}

impl Chain {
    /// A chain of `blocks_per_day` blocks a day whose block `first_block` is
    /// the first of `start`.
    pub fn new(start: NaiveDate, first_block: i64, blocks_per_day: i64) -> Self {
        assert!(blocks_per_day > 0, "a day has blocks");
        Self {
            start,
            first_block,
            blocks_per_day,
        }
    }

    /// The date `block` is in.
    pub fn date_of(&self, block: i64) -> NaiveDate {
        let days = (block - self.first_block).div_euclid(self.blocks_per_day);
        self.start + chrono::Days::new(u64::try_from(days).expect("a block of the chain"))
    }

    /// The first block of `date`.
    pub fn first_of(&self, date: NaiveDate) -> i64 {
        let days = i64::from(date32(date) - date32(self.start));
        self.first_block + days * self.blocks_per_day
    }

    /// The last block of `date`.
    pub fn last_of(&self, date: NaiveDate) -> i64 {
        self.first_of(date) + self.blocks_per_day - 1
    }

    /// The time of `block`, in microseconds.
    pub fn time_of(&self, block: i64) -> i64 {
        let date = self.date_of(block);
        let slot = (block - self.first_block).rem_euclid(self.blocks_per_day);
        i64::from(date32(date)) * DAY_MICROS + slot * (DAY_MICROS / self.blocks_per_day)
    }

    /// The sender of transaction `index` of `block`.
    pub fn sender(block: i64, index: i64) -> String {
        format!("0xa0{block:030x}{index:08x}")
    }

    /// The recipient of transaction `index` of `block`.
    pub fn recipient(block: i64, index: i64) -> String {
        format!("0xb0{block:030x}{index:08x}")
    }

    /// The rows of the blocks `numbers`.
    pub fn rows(&self, numbers: RangeInclusive<i64>) -> ChainRows {
        let mut rows = ChainRows::default();
        for block in numbers {
            self.block(block, &mut rows);
        }
        rows
    }

    fn block(&self, block: i64, rows: &mut ChainRows) {
        let time = self.time_of(block);
        rows.blocks.push(Block::extended(block, time));
        let mut block_index = 0;
        for index in 0..block.rem_euclid(4) {
            let failed = (block + index) % 5 == 0;
            let begin_ordinal = 100 * (index + 1);
            let (sender, recipient) = (Self::sender(block, index), Self::recipient(block, index));
            rows.transactions.push(Transaction {
                block_num: block,
                index,
                from: sender.clone(),
                to: recipient.clone(),
                status: if failed { "FAILED" } else { "SUCCEEDED" }.to_owned(),
                begin_ordinal,
            });

            let holder = u8::try_from(block.rem_euclid(200) + 1).expect("a byte");
            let other = u8::try_from(index + 1).expect("a byte");
            let amount = word(u128::try_from(1_000 * block + index).expect("an amount"));
            let transfer = Log::transfer(0, holder, other, amount);
            let mut emitted = vec![
                transfer.clone(),
                transfer.clone().topic(0, Some(bytes(0xee, 32))),
            ];
            if index == 2 {
                emitted.push(transfer.topic(3, Some(topic(0x33))).data(None));
            }
            for (log_index, log) in emitted.into_iter().enumerate() {
                let log_index = log_index as i64;
                let mut log = log.of(block, index, block_index);
                log.timestamp = time;
                log.log_index = log_index;
                log.ordinal = begin_ordinal + 10 + log_index;
                rows.logs.push(log);
                block_index += 1;
            }

            let carried = if (block + index) % 2 == 0 {
                "0".to_owned()
            } else {
                (1_000 * block + 100 + index).to_string()
            };
            let root_ordinal = if block % 3 == 0 { 0 } else { begin_ordinal + 1 };
            let inner = (1_000 * block + 500 + index).to_string();
            let made = [
                Call::new(1, "CALL", &carried)
                    .began(0, root_ordinal)
                    .between(sender.clone(), recipient.clone()),
                Call::new(2, "DELEGATE", &carried)
                    .began(1, begin_ordinal + 2)
                    .reverts(false, false, failed),
                Call::new(3, "CALL", &inner)
                    .began(1, begin_ordinal + 3)
                    .between(recipient.clone(), address(0x77))
                    .reverts(false, false, failed),
            ];
            for call in made {
                let mut call = call.of(block, index);
                call.timestamp = time;
                call.tx_hash = tx_hash(block, index);
                rows.calls.push(call);
            }
        }
    }
}

/// A sink that keeps what it is given, in memory.
#[derive(Debug, Default)]
pub struct Collected {
    /// The batches written since the last restart, in order.
    pub batches: Vec<RecordBatch>,
    /// How often the step was started over.
    pub restarts: usize,
}

impl Collected {
    /// The rows written, as one batch of `spec`'s file schema.
    pub fn rows(&self, spec: &TableSpec) -> RecordBatch {
        concat_batches(&spec.file_schema(), &self.batches).expect("batches of the table's schema")
    }
}

impl Sink for Collected {
    async fn write(&mut self, rows: RecordBatch) -> Result<(), SinkError> {
        self.batches.push(rows);
        Ok(())
    }

    async fn restart(&mut self) -> Result<(), SinkError> {
        self.batches.clear();
        self.restarts += 1;
        Ok(())
    }
}
