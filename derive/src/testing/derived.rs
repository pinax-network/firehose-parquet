//! Derived tables on disk, for the tests of the table, of its file writer
//! and of the commit function.
//!
//! What those tests assert is mostly in the table's log and in its files:
//! which actions a commit carries, which files are active, which rows a date
//! holds and how often. So the helpers here read both the way another
//! program would (the commit's JSON, the Parquet files of the active `add`s)
//! and never through the code under test.
//!
//! A commit by "another writer" is made in one of two ways: through a second
//! handle of the table (another run of derive, or any delta-rs writer), or
//! by writing a log entry by hand ([`foreign_entry`]), which a test can do
//! from inside an attempt, at the very point where a real writer would win
//! the version.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::NaiveDate;
use deltalake_core::arrow::array::{
    Array as _, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, Transaction};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use firehose_parquet::delta::store::DeltaStore;
use serde_json::Value;

use crate::commit::Context;
use crate::scan::Sink as _;
use crate::source::{DateMap, DateRange, Pinned, BLOCK_NUM};
use crate::table::{one_attempt, FileKind, Output, Progress, SourceIdentity, Table};
use crate::table::{FIRST_APP, HEAD_APP, LOW_APP, VERSION_APP};
use crate::tables::{erc20_transfers, ColumnType, TableSpec};
use crate::writer::{FileWriter, Written};

/// The table most tests are about.
pub(crate) const SPEC: TableSpec = erc20_transfers::SPEC;

/// The decoder version of [`SPEC`] in this release.
pub(crate) const N: i64 = SPEC.decoder_version;

/// The Delta table id the test source's `blocks` table has.
pub(crate) const SOURCE_ID: &str = "0b5c1f0e-0000-4000-8000-00000000b10c";

/// The first block of the test source, in [`day`]`(20)`.
pub(crate) const FIRST: i64 = 100;

/// September `day`, 2026.
pub(crate) fn day(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 9, day).expect("a day of September")
}

/// A source of [`crate::testing::CHAIN`] whose blocks go from [`FIRST`] in
/// September 20 to `frontier`, a hundred blocks a day.
pub(crate) fn pinned(frontier: i64) -> Pinned {
    let mut dates = Vec::new();
    let mut first = FIRST;
    let mut date = day(20);
    while first <= frontier {
        let last = (first + 99).min(frontier);
        dates.push(DateRange {
            date,
            first,
            last,
            files: 1,
        });
        first = last + 1;
        date = date.succ_opt().expect("a next day");
    }
    Pinned {
        chain: crate::testing::CHAIN.to_owned(),
        block_type: "evm".to_owned(),
        table_id: SOURCE_ID.to_owned(),
        version: 7,
        dates: DateMap::new(dates).expect("a source with a block"),
    }
}

/// The context of a run `run-1` that pinned the source at `frontier`.
pub(crate) fn context(frontier: i64) -> Context {
    Context::new("run-1", &pinned(frontier))
}

/// The output root in the directory `root`.
pub(crate) fn output(root: &Path) -> Output {
    Output::new(DeltaStore::local(root).expect("an absolute root"), None)
}

/// A temporary directory and its canonical path.
pub(crate) fn temp_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let root = dir.path().canonicalize().expect("a canonical path");
    (dir, root)
}

/// Creates the table of `spec` below `root`, derived from [`pinned`].
pub(crate) async fn create(root: &Path, spec: &TableSpec) -> Table {
    output(root)
        .create(spec, &SourceIdentity::of(&pinned(FIRST)))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

/// A second handle of the table of `spec` below `root`, at its latest
/// version: another run's.
pub(crate) async fn open(root: &Path, spec: &TableSpec) -> Table {
    output(root)
        .open(spec)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .expect("a table that exists")
}

/// Derived rows of `spec` for the blocks `blocks`, `per_block` rows each, in
/// block order. Every `long` column but `block_num` is the row's place in
/// its block; every `string` column is `<salt>:<column>:<block>:<place>`, so
/// rows made with another `salt` are other rows of the same keys; the time is
/// twelve seconds a block.
pub(crate) fn rows(
    spec: &TableSpec,
    blocks: RangeInclusive<i64>,
    per_block: usize,
    salt: &str,
) -> RecordBatch {
    let places: Vec<(i64, i64)> = blocks
        .flat_map(|block| (0..per_block as i64).map(move |place| (block, place)))
        .collect();
    let columns: Vec<ArrayRef> = spec
        .columns
        .iter()
        .map(|column| -> ArrayRef {
            match column.ty {
                ColumnType::Long if column.name == BLOCK_NUM => Arc::new(
                    Int64Array::from_iter_values(places.iter().map(|(block, _)| *block)),
                ),
                ColumnType::Long => Arc::new(Int64Array::from_iter_values(
                    places.iter().map(|(_, place)| *place),
                )),
                ColumnType::Timestamp => Arc::new(
                    TimestampMicrosecondArray::from_iter_values(
                        places.iter().map(|(block, _)| time_of(*block)),
                    )
                    .with_timezone("UTC"),
                ),
                ColumnType::String => {
                    Arc::new(StringArray::from_iter_values(places.iter().map(
                        |(block, place)| format!("{salt}:{}:{block}:{place}", column.name),
                    )))
                }
                other => panic!("no derived column of {other:?}"),
            }
        })
        .collect();
    RecordBatch::try_new(spec.file_schema(), columns).expect("a batch of the file schema")
}

/// The block time of `block` in [`rows`], in microseconds: whole seconds.
pub(crate) fn time_of(block: i64) -> i64 {
    1_790_000_000_000_000 + block * 12_000_000
}

/// What identifies a row of [`rows`] and tells it from one of another salt:
/// its block, its place in the block and its last `string` column.
pub(crate) type Row = (i64, i64, String);

/// The rows of `batch`, in its order.
pub(crate) fn values(spec: &TableSpec, batch: &RecordBatch) -> Vec<Row> {
    let long = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .unwrap_or_else(|| panic!("a long column `{name}`"))
    };
    let place = spec
        .columns
        .iter()
        .find(|column| column.ty == ColumnType::Long && column.name != BLOCK_NUM)
        .expect("a second long column");
    let text = spec
        .columns
        .iter()
        .rev()
        .find(|column| column.ty == ColumnType::String)
        .expect("a string column");
    let texts = batch
        .column_by_name(text.name)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .expect("a string column");
    let (blocks, places) = (long(BLOCK_NUM), long(place.name));
    (0..batch.num_rows())
        .map(|row| {
            (
                blocks.value(row),
                places.value(row),
                texts.value(row).to_owned(),
            )
        })
        .collect()
}

/// Writes `batches` into `date` of `table` as files of `kind`, each ended at
/// the first block boundary after `file_rows` rows. Nothing is committed.
pub(crate) async fn write_files(
    table: &Table,
    date: NaiveDate,
    kind: FileKind,
    file_rows: u64,
    batches: &[RecordBatch],
) -> Written {
    let mut writer = FileWriter::new(table, date, kind, file_rows).expect("a writer");
    for batch in batches {
        writer
            .write(batch.clone())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    writer
        .finish()
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

/// Writes `rows` into `date` of `table` as one file of `kind`.
pub(crate) async fn write(
    table: &Table,
    date: NaiveDate,
    kind: FileKind,
    rows: &RecordBatch,
) -> Written {
    write_files(table, date, kind, u64::MAX, std::slice::from_ref(rows)).await
}

/// The rows of a data file on disk, in its order.
pub(crate) fn file_batch(path: &Path) -> RecordBatch {
    let file = std::fs::File::open(path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("a Parquet file")
        .build()
        .expect("a reader");
    let batches: Vec<RecordBatch> = reader.map(|batch| batch.expect("a batch")).collect();
    let schema = batches.first().expect("a file with rows").schema();
    concat_batches(&schema, &batches).expect("the file's rows")
}

/// The rows the table's handle sees, read from its active files on disk: by
/// date, each date's files in block order and each file's rows in its order.
pub(crate) fn table_rows(root: &Path, table: &Table) -> BTreeMap<NaiveDate, Vec<Row>> {
    let files = table.files().unwrap_or_else(|error| panic!("{error}"));
    let mut dates = BTreeMap::new();
    for date in files.dates() {
        let rows: &mut Vec<Row> = dates.entry(date).or_default();
        for file in files.of(date) {
            let batch = file_batch(&root.join(table.name()).join(&file.path));
            rows.extend(values(table.spec(), &batch));
        }
    }
    dates
}

/// The paths of the table's active files, as its log names them.
pub(crate) fn active(table: &Table) -> BTreeSet<String> {
    let files = table.files().unwrap_or_else(|error| panic!("{error}"));
    files
        .dates()
        .flat_map(|date| files.of(date).to_vec())
        .map(|file| file.path)
        .collect()
}

/// The paths of what a step wrote.
pub(crate) fn paths(written: &Written) -> BTreeSet<String> {
    written.files.iter().map(|file| file.path.clone()).collect()
}

/// The Parquet files below the table on disk, active or not, relative to
/// it.
pub(crate) fn files_on_disk(root: &Path, table: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let Ok(directories) = std::fs::read_dir(root.join(table)) else {
        return found;
    };
    for directory in directories {
        let directory = directory.expect("an entry").path();
        let name = directory
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a name")
            .to_owned();
        if !directory.is_dir() || name.starts_with('_') {
            continue;
        }
        for file in std::fs::read_dir(&directory).expect("a date's directory") {
            let file = file.expect("an entry").file_name();
            let file = file.to_str().expect("a name");
            if file.ends_with(".parquet") {
                found.insert(format!("{name}/{file}"));
            }
        }
    }
    found
}

fn log_dir(root: &Path, table: &str) -> PathBuf {
    root.join(table).join("_delta_log")
}

/// The file names in the table's `_delta_log/`.
pub(crate) fn log_listing(root: &Path, table: &str) -> BTreeSet<String> {
    std::fs::read_dir(log_dir(root, table))
        .expect("a log")
        .map(|entry| {
            let name = entry.expect("an entry").file_name();
            name.to_str().expect("a name").to_owned()
        })
        .collect()
}

/// The path of the log entry of `version`.
pub(crate) fn commit_path(root: &Path, table: &str, version: u64) -> PathBuf {
    log_dir(root, table).join(format!("{version:020}.json"))
}

/// The actions of the commit `version`, in the order it wrote them.
pub(crate) fn commit_json(root: &Path, table: &str, version: u64) -> Vec<Value> {
    std::fs::read_to_string(commit_path(root, table, version))
        .unwrap_or_else(|error| panic!("commit {version}: {error}"))
        .lines()
        .map(|line| serde_json::from_str(line).expect("an action"))
        .collect()
}

/// Every action of `kind` in a commit.
pub(crate) fn actions_of<'a>(actions: &'a [Value], kind: &str) -> Vec<&'a Value> {
    actions
        .iter()
        .filter_map(|action| action.get(kind))
        .collect()
}

/// The kinds of a commit's actions, in order.
pub(crate) fn kinds(actions: &[Value]) -> Vec<String> {
    actions
        .iter()
        .map(|action| {
            let action = action.as_object().expect("an action");
            action.keys().next().expect("a kind").clone()
        })
        .collect()
}

/// The first block of [`pinned`]'s `date`: a hundred blocks a day from
/// [`FIRST`] on September 20.
pub(crate) fn first_of(date: NaiveDate) -> i64 {
    FIRST + (date - day(20)).num_days() * 100
}

/// The four progress records of the commit `version`, which must carry
/// exactly these four and each once: `(version, head, low as days, first)`.
pub(crate) fn records(root: &Path, table: &str, version: u64) -> (i64, i64, i64, i64) {
    let actions = commit_json(root, table, version);
    let transactions = actions_of(&actions, "txn");
    assert_eq!(
        transactions.len(),
        4,
        "commit {version} carries all four progress records: {transactions:?}"
    );
    let record = |app: &str| {
        let found: Vec<i64> = transactions
            .iter()
            .filter(|transaction| transaction["appId"] == app)
            .map(|transaction| transaction["version"].as_i64().expect("a version"))
            .collect();
        assert_eq!(found.len(), 1, "commit {version} carries `{app}` once");
        found[0]
    };
    (
        record(VERSION_APP),
        record(HEAD_APP),
        record(LOW_APP),
        record(FIRST_APP),
    )
}

/// The progress a fresh handle of the table reads, which must be there.
pub(crate) async fn progress(root: &Path, spec: &TableSpec) -> Progress {
    open(root, spec)
        .await
        .progress()
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .expect("a table with its four progress records")
}

/// Writes the log entry of `version` by hand, as another writer that wins
/// the version would: a commit without a file or a progress record, like the
/// `VACUUM START` of the maintenance job. Panics when the version is taken.
pub(crate) fn foreign_entry(root: &Path, table: &str, version: u64) {
    let entry = serde_json::json!({"commitInfo": {
        "timestamp": 1_790_000_000_000_i64,
        "operation": "VACUUM START",
        "operationParameters": {},
        "clientVersion": "another-writer",
    }});
    let path = commit_path(root, table, version);
    assert!(!path.exists(), "version {version} is taken");
    std::fs::write(path, format!("{entry}\n")).expect("a log entry written");
}

/// One commit of another delta-rs writer on top of the handle's version,
/// with `actions` and the `txn` records `records`, as an append.
pub(crate) async fn foreign_commit(
    table: &mut Table,
    actions: Vec<Action>,
    records: Vec<Transaction>,
) {
    let operation = DeltaOperation::Write {
        mode: SaveMode::Append,
        partition_by: None,
        predicate: None,
    };
    let properties = one_attempt().with_application_transactions(records);
    let delta = table.delta_mut();
    let finalized = CommitBuilder::from(properties)
        .with_actions(actions)
        .build(
            Some(delta.snapshot().expect("a snapshot")),
            delta.log_store(),
            operation,
        )
        .await
        .expect("a commit of another writer");
    delta.state = Some(finalized.snapshot);
}
