//! A derived table read the way a reader reads it: a delta-rs snapshot of
//! its log (at the latest version or at any earlier one), then the Parquet
//! files that snapshot names, through delta-rs's own Arrow and Parquet 59
//! (`deltalake_core::arrow`, `deltalake_core::parquet`). Nothing here calls
//! `fireparq_derive`: what a test reads is what DuckDB or Polars would find.
//!
//! - [`DerivedTable::open`] / [`DerivedTable::at`]: one snapshot, with its
//!   four progress records ([`Progress`]: version, head, low date and the
//!   first block the low date was derived from), its active files with their
//!   tags, `numRecords` and block range ([`DerivedFile`]), its properties and
//!   schema; [`progress_at`] for the records alone at any version;
//! - [`commit_progress`] / [`progress_of_commit`]: the records each JSON
//!   commit carries, asserted to be all four or none;
//! - [`source_first_of`]: the first block of a date in a lake's `blocks`
//!   (what the `first` record of a table whose low date it is must equal);
//! - [`DerivedTable::rows`] / [`DerivedTable::rows_of`]: every row of the
//!   table or of one date in the documented order (dates ascending; in a
//!   date, the files by first block, last block, path; in a file, its own
//!   order), as [`Rows`] with `date` last;
//! - [`versions`], [`each_version`]: a property asserted at EVERY version of
//!   the log;
//! - [`log_actions`]: the raw actions of every JSON commit, by version (a
//!   local root goes through `common::delta_log`).
//!
//! Every function takes a [`Root`], local or in the loopback bucket. A raw
//! table of `fireparq build` reads the same way (`DerivedTable::open(&lake,
//! "logs")`: no progress records, its own columns, booleans and lists
//! included), which is how a test shows what the source holds.

use std::collections::BTreeMap;

use deltalake_core::arrow::array::{
    Array, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array, LargeStringArray,
    ListArray, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::arrow::datatypes::{DataType, TimeUnit};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::DeltaTable;
use object_store_delta::path::Path as ObjectPath;
use object_store_delta::{ObjectStore, ObjectStoreExt as _};
use serde_json::Value;

use super::roots::Root;
use super::rows::Rows;

/// The appId of the decoder version a table holds (`txn`).
pub const VERSION_APP: &str = "fireparq-derive:version";
/// The appId of the last block derived (`txn`).
pub const HEAD_APP: &str = "fireparq-derive:head";
/// The appId of the lowest date derived at the current version (`txn`; days
/// since 1970-01-01).
pub const LOW_APP: &str = "fireparq-derive:low";
/// The appId of the first source block the low date was derived from
/// (`txn`): the table covers the source's blocks from it to the head.
pub const FIRST_APP: &str = "fireparq-derive:first";
/// The four appIds every derive commit carries, in this order.
pub const PROGRESS_APPS: [&str; 4] = [VERSION_APP, HEAD_APP, LOW_APP, FIRST_APP];
/// The tag on every add naming how the file was derived: `whole` or `append`.
pub const KIND_TAG: &str = "fireparq.derive.kind";
/// The tag on every add naming the decoder version of its rows.
pub const DECODER_VERSION_TAG: &str = "fireparq.derive.decoderVersion";
/// The tag a derived file must never carry.
pub const ROW_ORDER_TAG: &str = "fireparq.rowOrder";

/// The four progress records of a derived table, as its log's `txn` actions
/// hold them; each is none when absent (a table never committed to). A
/// derive commit carries all four or none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    pub version: Option<i64>,
    pub head: Option<i64>,
    /// Days since 1970-01-01.
    pub low: Option<i64>,
    /// The first source block the low date was derived from.
    pub first: Option<i64>,
}

impl Progress {
    /// `low` as `YYYY-MM-DD`.
    pub fn low_date(&self) -> Option<String> {
        self.low.map(date_of_days)
    }

    /// `(version, head, low as YYYY-MM-DD)`, panicking unless all four
    /// records are there: what a test compares with a literal. The `first`
    /// record is [`Progress::expect_all`]'s or [`Progress::expect_first`]'s.
    #[track_caller]
    pub fn expect(&self) -> (i64, i64, String) {
        let (version, head, low, _) = self.expect_all();
        (version, head, low)
    }

    /// `(version, head, low as YYYY-MM-DD, first)`, panicking when a record
    /// is missing.
    #[track_caller]
    pub fn expect_all(&self) -> (i64, i64, String, i64) {
        match (self.version, self.head, self.low_date(), self.first) {
            (Some(version), Some(head), Some(low), Some(first)) => (version, head, low, first),
            _ => panic!("a progress record is missing: {self:?}"),
        }
    }

    /// The `first` record, panicking unless all four records are there.
    #[track_caller]
    pub fn expect_first(&self) -> i64 {
        self.expect_all().3
    }

    /// Whether no record is there (a table no commit derived anything into).
    pub fn is_empty(&self) -> bool {
        *self == Progress::default()
    }
}

/// `days` since 1970-01-01 as `YYYY-MM-DD`.
pub fn date_of_days(days: i64) -> String {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let date = if days >= 0 {
        epoch + chrono::Days::new(days as u64)
    } else {
        epoch - chrono::Days::new(days.unsigned_abs())
    };
    date.to_string()
}

/// `YYYY-MM-DD` as days since 1970-01-01: the value of the `low` record.
pub fn days_of_date(date: &str) -> i64 {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let date = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")
        .unwrap_or_else(|error| panic!("{date}: {error}"));
    (date - epoch).num_days()
}

/// One active file of a derived table at one version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedFile {
    /// As the log names it, relative to the table: `date=<day>/<name>`.
    pub path: String,
    /// Its `date` partition value, `YYYY-MM-DD`.
    pub date: String,
    /// `numRecords` of its `add.stats`.
    pub records: Option<u64>,
    /// `minValues.block_num` and `maxValues.block_num` of its `add.stats`.
    pub first_block: Option<i64>,
    pub last_block: Option<i64>,
    /// Its tag `fireparq.derive.kind` (`whole` or `append`).
    pub kind: Option<String>,
    /// Its tag `fireparq.derive.decoderVersion`, parsed.
    pub decoder_version: Option<i64>,
    /// Every tag of its add, `fireparq.derive.*` and anything else.
    pub tags: BTreeMap<String, Option<String>>,
    /// Its size in bytes.
    pub size: u64,
}

impl DerivedFile {
    /// The file's name, without the `date=<day>/` directory.
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }

    /// `(first_block, last_block)`; panics when the stats lack one.
    #[track_caller]
    pub fn blocks(&self) -> (i64, i64) {
        match (self.first_block, self.last_block) {
            (Some(first), Some(last)) => (first, last),
            _ => panic!("{} has no block_num bounds", self.path),
        }
    }
}

/// A derived table at one version of its log, the way a reader finds it.
pub struct DerivedTable {
    /// The table's name (its directory below the root).
    pub name: String,
    /// The Delta version of the snapshot.
    pub version: u64,
    /// The four `txn` records of the snapshot.
    pub progress: Progress,
    /// Every active file, by `(date, first block, last block, path)`.
    pub files: Vec<DerivedFile>,
    /// `metaData.configuration`.
    pub properties: BTreeMap<String, String>,
    /// `metaData.partitionColumns`.
    pub partition_columns: Vec<String>,
    /// `metaData.id`.
    pub table_id: String,
    /// Every column of the schema, the partition column included, as
    /// `(name, Delta type, nullable)`: `("block_num", "long", false)`.
    pub schema: Vec<(String, String, bool)>,
    delta: DeltaTable,
}

impl std::fmt::Debug for DerivedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DerivedTable")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("progress", &self.progress)
            .field("files", &self.files)
            .finish_non_exhaustive()
    }
}

impl DerivedTable {
    /// `table` of the derived root `root` at its latest version; panics
    /// when it has no Delta log.
    pub async fn open(root: &Root, table: &str) -> Self {
        let delta = super::super::open_table(&root.store(), table).await;
        Self::of(table, delta).await
    }

    /// `table` of `root` at log version `version`.
    pub async fn at(root: &Root, table: &str, version: u64) -> Self {
        let mut delta = super::super::open_table(&root.store(), table).await;
        delta
            .load_version(version as _)
            .await
            .unwrap_or_else(|error| panic!("{table} at version {version}: {error}"));
        Self::of(table, delta).await
    }

    /// Whether `root` holds a Delta table `table`.
    pub async fn exists(root: &Root, table: &str) -> bool {
        let log_store = root.store().log_store(table).unwrap();
        log_store.is_delta_table_location().await.unwrap_or(false)
    }

    async fn of(table: &str, delta: DeltaTable) -> Self {
        let snapshot = delta.snapshot().unwrap();
        let log_store = delta.log_store();
        let mut records = [None; 4];
        for (at, app) in PROGRESS_APPS.into_iter().enumerate() {
            records[at] = snapshot
                .transaction_version(log_store.as_ref(), app)
                .await
                .unwrap_or_else(|error| panic!("{table}: reading {app}: {error}"));
        }
        let [version, head, low, first] = records;
        // As the log holds them: a test that writes a table with some of the
        // records reads them as they are ([`Progress::expect_all`] is the
        // check that all four are there).
        let progress = Progress {
            version,
            head,
            low,
            first,
        };
        let mut files: Vec<DerivedFile> = snapshot
            .log_data()
            .iter()
            .map(|view| {
                let stats: Value = view
                    .stats()
                    .and_then(|stats| serde_json::from_str(&stats).ok())
                    .unwrap_or(Value::Null);
                let bound = |kind: &str| stats.get(kind)?.get("block_num")?.as_i64();
                // The deprecated conversion is the only one that carries the
                // tags.
                #[allow(deprecated)]
                let tags: BTreeMap<String, Option<String>> = view
                    .add_action()
                    .tags
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                let tag = |name: &str| tags.get(name).cloned().flatten();
                DerivedFile {
                    path: view.path().to_string(),
                    date: view.partition_values_map()["date"]
                        .clone()
                        .unwrap_or_else(|| panic!("a file of {table} has no date")),
                    records: stats.get("numRecords").and_then(Value::as_u64),
                    first_block: bound("minValues"),
                    last_block: bound("maxValues"),
                    kind: tag(KIND_TAG),
                    decoder_version: tag(DECODER_VERSION_TAG).and_then(|v| v.parse().ok()),
                    size: u64::try_from(view.size()).unwrap_or(0),
                    tags,
                }
            })
            .collect();
        files.sort_by(|a, b| {
            (&a.date, a.first_block, a.last_block, &a.path).cmp(&(
                &b.date,
                b.first_block,
                b.last_block,
                &b.path,
            ))
        });
        let metadata = snapshot.metadata();
        let properties = metadata
            .configuration()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let schema = snapshot
            .schema()
            .fields()
            .map(|field| {
                (
                    field.name().clone(),
                    field.data_type().to_string(),
                    field.is_nullable(),
                )
            })
            .collect();
        Self {
            name: table.to_owned(),
            version: delta.version().unwrap(),
            progress,
            files,
            properties,
            partition_columns: metadata.partition_columns().to_vec(),
            table_id: metadata.id().to_owned(),
            schema,
            delta,
        }
    }

    /// The dates that have an active file, ascending.
    pub fn dates(&self) -> Vec<String> {
        let mut dates: Vec<String> = self.files.iter().map(|file| file.date.clone()).collect();
        dates.dedup();
        dates
    }

    /// The active files of `date`, in block order.
    pub fn files_of(&self, date: &str) -> Vec<&DerivedFile> {
        self.files.iter().filter(|file| file.date == date).collect()
    }

    /// The sum of `numRecords` of the active files of `date`.
    pub fn records_of(&self, date: &str) -> u64 {
        self.files_of(date)
            .iter()
            .map(|file| file.records.expect("numRecords"))
            .sum()
    }

    /// The table property `key`.
    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key).map(String::as_str)
    }

    /// The rows of one active file, `date` last, and the file's footer
    /// key-value metadata.
    pub async fn read_file(&self, file: &DerivedFile) -> (Rows, BTreeMap<String, String>) {
        let store = self.delta.object_store();
        let location =
            ObjectPath::parse(&file.path).unwrap_or_else(|_| ObjectPath::from(file.path.as_str()));
        let bytes = store
            .get(&location)
            .await
            .unwrap_or_else(|error| panic!("{}/{}: {error}", self.name, file.path))
            .bytes()
            .await
            .unwrap_or_else(|error| panic!("{}/{}: {error}", self.name, file.path));
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap_or_else(|error| panic!("{}/{}: {error}", self.name, file.path));
        let footer = builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .map(|pairs| {
                pairs
                    .iter()
                    .map(|pair| (pair.key.clone(), pair.value.clone().unwrap_or_default()))
                    .collect()
            })
            .unwrap_or_default();
        let schema = builder.schema().clone();
        let mut columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let is_registry = self.name == "pools" || self.name.ends_with("_pools");
        let assets = columns
            .iter()
            .position(|name| is_registry && name == "assets");
        columns.push("date".to_owned());
        let names: Vec<&str> = columns.iter().map(String::as_str).collect();
        let mut rows = Rows::new(&names);
        for batch in builder.build().unwrap() {
            let batch =
                batch.unwrap_or_else(|error| panic!("{}/{}: {error}", self.name, file.path));
            push_batch(&mut rows, &batch, &file.date, assets);
        }
        (rows, footer)
    }

    /// The rows of `date`: its active files in block order, each in its own
    /// order, `date` last. No file: no row, with the columns of the table's
    /// schema.
    pub async fn rows_of(&self, date: &str) -> Rows {
        let mut all: Option<Rows> = None;
        for file in self.files_of(date) {
            let (rows, _) = self.read_file(file).await;
            match &mut all {
                Some(all) => all.extend(&rows),
                None => all = Some(rows),
            }
        }
        all.unwrap_or_else(|| self.no_rows())
    }

    /// Every row of the table in the documented order: dates ascending,
    /// then as [`DerivedTable::rows_of`].
    pub async fn rows(&self) -> Rows {
        let mut all = self.no_rows();
        for date in self.dates() {
            all.extend(&self.rows_of(&date).await);
        }
        all
    }

    /// No row, of the schema's columns with the partition column last.
    pub fn no_rows(&self) -> Rows {
        let mut names: Vec<&str> = self
            .schema
            .iter()
            .map(|(name, _, _)| name.as_str())
            .filter(|name| !self.partition_columns.iter().any(|p| p == name))
            .collect();
        names.extend(self.partition_columns.iter().map(String::as_str));
        Rows::new(&names)
    }

    /// The delta-rs handle of the snapshot, for anything else a test wants
    /// to ask of it.
    pub fn delta(&self) -> &DeltaTable {
        &self.delta
    }
}

/// Pool registries expose ordered asset addresses. Keep other lists in the
/// Arrow display format used by the raw and protocol fixtures.
fn pool_assets(array: &dyn Array, row: usize) -> Value {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("assets list");
    assert!(!list.is_null(row), "assets must be present, even if empty");
    let values = list.value(row);
    let addresses = values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("Utf8 assets");
    Value::Array(
        addresses
            .iter()
            .map(|address| Value::from(address.expect("non-null asset")))
            .collect(),
    )
}

/// Appends the rows of `batch` to `rows`, `date` as the last cell.
fn push_batch(rows: &mut Rows, batch: &RecordBatch, date: &str, assets: Option<usize>) {
    for row in 0..batch.num_rows() {
        let mut cells: Vec<Value> = batch
            .columns()
            .iter()
            .enumerate()
            .map(|(i, array)| {
                if Some(i) == assets {
                    pool_assets(array.as_ref(), row)
                } else {
                    cell(array.as_ref(), row)
                }
            })
            .collect();
        cells.push(Value::from(date));
        rows.push(cells);
    }
}

/// One cell as a JSON value: a number, a string, timestamp microseconds,
/// `YYYY-MM-DD`, or null.
pub fn cell(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    let any = array.as_any();
    match array.data_type() {
        DataType::Int64 => Value::from(any.downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::Utf8 => Value::from(any.downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => {
            Value::from(any.downcast_ref::<LargeStringArray>().unwrap().value(row))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => Value::from(
            any.downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(row),
        ),
        DataType::Date32 => {
            let days = any.downcast_ref::<Date32Array>().unwrap().value(row);
            Value::from(date_of_days(i64::from(days)))
        }
        // A raw table of `fireparq build` has these too.
        DataType::Boolean => Value::from(any.downcast_ref::<BooleanArray>().unwrap().value(row)),
        DataType::Int32 => Value::from(any.downcast_ref::<Int32Array>().unwrap().value(row)),
        DataType::Decimal128(_, _) => Value::from(
            any.downcast_ref::<Decimal128Array>()
                .unwrap()
                .value_as_string(row),
        ),
        // Lists and anything else: Arrow's own text of the value.
        _ => {
            let options = deltalake_core::arrow::util::display::FormatOptions::default();
            let formatter =
                deltalake_core::arrow::util::display::ArrayFormatter::try_new(array, &options)
                    .unwrap();
            Value::from(formatter.value(row).to_string())
        }
    }
}

/// The versions of `table`'s log, from 0 to the latest.
pub async fn versions(root: &Root, table: &str) -> Vec<u64> {
    let latest = DerivedTable::open(root, table).await.version;
    (0..=latest).collect()
}

/// `table` at every version of its log, oldest first: what a rebuild test
/// walks to assert a property at each one.
pub async fn each_version(root: &Root, table: &str) -> Vec<DerivedTable> {
    let mut all = Vec::new();
    for version in versions(root, table).await {
        all.push(DerivedTable::at(root, table, version).await);
    }
    all
}

/// The actions of every JSON commit of `table`, by version, each action an
/// object such as `{"add": {..}}`: `common::delta_log` for a local root,
/// the same through the bucket for an S3 one.
pub async fn log_actions(root: &Root, table: &str) -> BTreeMap<u64, Vec<Value>> {
    if let Root::Local(_) = root {
        return super::super::delta_log(&root.table_dir(table));
    }
    let delta = super::super::open_table(&root.store(), table).await;
    let store = delta.object_store();
    let mut commits = BTreeMap::new();
    let prefix = ObjectPath::from("_delta_log");
    let listed: Vec<_> = futures::TryStreamExt::try_collect(store.list(Some(&prefix)))
        .await
        .unwrap_or_else(|error| panic!("listing the log of {table}: {error}"));
    for meta in listed {
        let name = meta.location.filename().unwrap_or_default().to_owned();
        let Some(version) = name.strip_suffix(".json") else {
            continue;
        };
        let Ok(version) = version.parse::<u64>() else {
            continue;
        };
        let bytes = store
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let actions = String::from_utf8(bytes.to_vec())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        commits.insert(version, actions);
    }
    commits
}

/// The actions of `kind` (`add`, `remove`, `txn`, `commitInfo`, `metaData`)
/// in one commit.
pub fn actions_of<'a>(actions: &'a [Value], kind: &str) -> Vec<&'a Value> {
    actions
        .iter()
        .filter_map(|action| action.get(kind))
        .collect()
}

/// The progress records `actions` (one commit) carry: none for a commit of
/// another writer (no `txn` at all, as `VACUUM START`), else exactly the four
/// appIds of [`PROGRESS_APPS`], each once, which this asserts. `context`
/// names the commit in the message.
#[track_caller]
pub fn progress_of_commit(actions: &[Value], context: &str) -> Option<Progress> {
    let txns = actions_of(actions, "txn");
    if txns.is_empty() {
        return None;
    }
    let apps: Vec<&str> = txns
        .iter()
        .map(|txn| txn["appId"].as_str().unwrap_or_default())
        .collect();
    let mut sorted = apps.clone();
    sorted.sort_unstable();
    let mut expected = PROGRESS_APPS.to_vec();
    expected.sort_unstable();
    assert_eq!(
        sorted, expected,
        "{context}: the four progress records, each once: {txns:?}"
    );
    let record = |app: &str| {
        txns.iter()
            .find(|txn| txn["appId"] == app)
            .and_then(|txn| txn["version"].as_i64())
    };
    Some(Progress {
        version: record(VERSION_APP),
        head: record(HEAD_APP),
        low: record(LOW_APP),
        first: record(FIRST_APP),
    })
}

/// The progress records of every JSON commit of `table` that carries any, by
/// version, each asserted to be all four ([`progress_of_commit`]). A commit
/// the log cleanup deleted is not in it.
pub async fn commit_progress(root: &Root, table: &str) -> BTreeMap<u64, Progress> {
    let mut progress = BTreeMap::new();
    for (version, actions) in log_actions(root, table).await {
        if let Some(records) = progress_of_commit(&actions, &format!("{table} v{version}")) {
            progress.insert(version, records);
        }
    }
    progress
}

/// The progress records of `table` as a reader finds them at log version
/// `version` (its snapshot, checkpoints included): the `first` record at any
/// version, as `progress_at(&core, ERC20, 7).await.first`.
pub async fn progress_at(root: &Root, table: &str, version: u64) -> Progress {
    DerivedTable::at(root, table, version).await.progress
}

/// The first block of `date` in the `blocks` table of the lake `lake`, as its
/// active files' statistics give it: the block a derived table's `first`
/// record must equal while `date` is its low date and nothing below the
/// table's first block is left to derive again. None when the lake has no
/// block of `date`.
pub async fn source_first_of(lake: &Root, date: &str) -> Option<i64> {
    DerivedTable::open(lake, "blocks")
        .await
        .files_of(date)
        .iter()
        .filter_map(|file| file.first_block)
        .min()
}
