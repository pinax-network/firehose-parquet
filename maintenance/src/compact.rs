//! Compaction that keeps the writer's row order.
//!
//! delta-rs's OPTIMIZE (the maintenance job up to 1.0.5) bins a date's files
//! newest first and reads each bin through a parallel DataFusion scan, writing
//! batches in the order they arrive: its files hold a date's blocks out of
//! order, some blocks in pieces, and now and then a block's rows out of their
//! Firehose order. This compaction writes the rows as `fireparq build` did:
//!
//! - A date's active files are planned by block range (their `block_num`
//!   stats): files whose ranges overlap form one unit, and units are packed, in
//!   block order, into bins of at most the target size. Two files in writer
//!   order that only share a boundary block (a block split across them) don't
//!   overlap: in block order, the first holds the block's earlier rows. A unit
//!   larger than the target is a bin of its own, and a bin of one file in
//!   writer order is left as it is.
//! - A bin of files in writer order (fireparq's `part-v1-*` parts, and files
//!   this job wrote, tagged [`ROW_ORDER_TAG`]) is concatenated: each file is
//!   read start to finish, one after the other, and its rows are written as
//!   they are. A block lower than the one before it stops the bin.
//! - A bin with a file out of that order (a delta-rs compaction) is repaired:
//!   its rows are sorted by `block_num` and the table's in-block key
//!   ([`row_order_for_schema`]), a window of blocks at a time. Two rows of a block that
//!   tie on the key stop the bin, since their order can't be recovered.
//!
//! Each bin is written as one file, as delta-rs writes a bin: rolling to a new
//! file at the target size would split a block across two files.
//!
//! Every file written is tagged [`ROW_ORDER_TAG`] in the log and carries
//! [`ROW_ORDER_KEY`] in its footer. A bin's row count must equal its files'
//! `numRecords`. A date's bins commit together as one OPTIMIZE, with
//! `dataChange: false`, as delta-rs's does.
//!
//! The commit is never rebased over another compaction of the date (#717).
//! delta-rs's conflict checker ignores `remove` actions with
//! `dataChange: false`, so two compactions of one date from the same snapshot
//! would both commit and duplicate its rows. Each attempt is therefore made
//! with no delta-rs retry, and a lost race is resolved here
//! ([`Compaction::run`]), from the commits that won it:
//!
//! - One that removes a file this compaction removes (another compaction of
//!   the date), or that changes the table's metadata or protocol, is a
//!   conflict. The compaction is dropped and its files deleted.
//! - One that adds a file this compaction wrote is its own commit, whose
//!   response was lost and whose request the S3 client sent again: committed.
//! - Otherwise (a writer's append, another date's compaction) the commit is
//!   tried again on top of them, at most [`COMMIT_ATTEMPTS`] times in all.
//!
//! Those are the commits after the table the compaction starts from. Its plan
//! can be older than that table: the job plans every date of a table from the
//! table it opened, and starts a later date from the table as reloaded after
//! its own commits. A commit in between that removed a file of the plan
//! (another run's compaction of the date, or a job that rewrote the date) is
//! in that table already, and delta-rs accepts a `remove` of a file that is
//! not active: the plan's rows would be committed beside the ones that
//! replaced them. So a compaction first checks that its table holds every file
//! of its plan, and a missing one is the same conflict, with nothing written.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use deltalake_core::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use deltalake_core::arrow::compute::{
    concat, interleave_record_batch, is_not_null, lexsort_to_indices, take, SortColumn, SortOptions,
};
use deltalake_core::arrow::datatypes::{Int64Type, Schema, SchemaRef};
use deltalake_core::arrow::error::ArrowError;
use deltalake_core::arrow::row::{OwnedRow, RowConverter, SortField};
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::engine::arrow_conversion::TryIntoArrow as _;
use deltalake_core::kernel::schema::cast::cast_record_batch;
use deltalake_core::kernel::transaction::{
    CommitBuilder, CommitConflictError, CommitProperties, TransactionError,
};
use deltalake_core::kernel::{Action, Add, Remove};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderOptions, RowFilter,
};
use deltalake_core::parquet::arrow::async_reader::{
    AsyncFileReader, ParquetRecordBatchStreamBuilder,
};
use deltalake_core::parquet::arrow::ProjectionMask;
use deltalake_core::parquet::errors::ParquetError;
use deltalake_core::parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use deltalake_core::parquet::file::properties::WriterProperties;
use deltalake_core::parquet::file::statistics::Statistics;
use deltalake_core::protocol::DeltaOperation;
use deltalake_core::table::config::TablePropertiesExt as _;
use deltalake_core::{DeltaResult, DeltaTable, DeltaTableError};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt as _;
use serde_json::{json, Value};

use crate::row_order::{row_order_for_schema, KeyPart};

/// The tag on a file's `add` whose rows are in the writer's order: this
/// job's compactions since 1.0.6. Tags survive checkpoints and log replay, so
/// planning needs no footer read.
pub const ROW_ORDER_TAG: &str = "fireparq.rowOrder";

/// The footer key of a compacted file whose rows are in the writer's order.
pub const ROW_ORDER_KEY: &str = "fireparq.row_order";

/// The value of [`ROW_ORDER_TAG`] and [`ROW_ORDER_KEY`].
pub const WRITER_ORDER: &str = "writer";

/// A part `fireparq build` wrote, in its rows' stream order.
const WRITER_PART_PREFIX: &str = "part-v1-";

/// Rows per batch read and written.
const BATCH_ROWS: usize = 8192;

/// Attempts of a date's commit, each on top of the commits that won the one
/// before: as many as delta-rs's default (15 retries).
pub const COMMIT_ATTEMPTS: usize = 16;

/// Log entries read at once after a lost race.
const COMMIT_READS: usize = 16;

const BLOCK_NUM: &str = "block_num";

/// An active file of a date, from the log.
#[derive(Clone, Debug)]
pub struct DateFile {
    /// Relative to the table: `date=<day>/<name>`.
    pub path: String,
    pub size: u64,
    pub rows: Option<u64>,
    pub first_block: i64,
    pub last_block: i64,
    /// A writer part, or a file this job compacted: rows in the writer's order.
    pub ordered: bool,
    store_path: ObjectPath,
    remove: Remove,
}

/// Files rewritten together into one or more files.
#[derive(Clone, Debug)]
pub struct Bin {
    /// In block order.
    pub files: Vec<DateFile>,
    /// A file is out of the writer's order: the bin is sorted, not concatenated.
    pub repair: bool,
}

impl Bin {
    fn size(&self) -> u64 {
        self.files.iter().map(|file| file.size).sum()
    }
}

fn generic(message: String) -> DeltaTableError {
    DeltaTableError::Generic(message)
}

/// A failed commit of a date's compaction.
enum Failed {
    /// The log shows it never landed: its files can be deleted.
    NotLanded(DeltaTableError),
    /// It may have landed: its files stay.
    Unknown(DeltaTableError),
}

/// An attempt with no delta-rs retry lost the version race: the table moved
/// on before it, or its version was written first (`MaxCommitAttempts` with
/// `max_retries(0)`, either way).
fn lost_race(error: &DeltaTableError) -> bool {
    matches!(
        error,
        DeltaTableError::VersionAlreadyExists(_)
            | DeltaTableError::Transaction {
                source: TransactionError::MaxCommitAttempts(_)
                    | TransactionError::VersionAlreadyExists(_),
            }
    )
}

/// A path as the snapshot gives it: delta-rs writes a `remove` with the
/// decoded path, and an `add` with the path it wrote.
fn decoded_path(path: &str) -> String {
    percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .into_owned()
}

/// What the commits that won a compaction's race did to it.
#[derive(Debug)]
enum Since {
    /// Nothing it depends on: it can commit on top of them.
    Clear,
    /// One of them is its own commit.
    Ours,
    /// One removed a file it removes, or changed the table's metadata or
    /// protocol.
    Conflict(CommitConflictError),
}

/// Reads `won`, the log entries of the commits that won a compaction's race,
/// against the decoded paths the compaction `removes` and `adds`.
fn since(won: &[Bytes], removes: &HashSet<String>, adds: &HashSet<String>) -> DeltaResult<Since> {
    let mut found = Since::Clear;
    for entry in won {
        for line in entry.split(|byte| *byte == b'\n') {
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let action: Value = serde_json::from_slice(line)
                .map_err(|error| generic(format!("reading a commit that won the race: {error}")))?;
            let path = |kind: &str| {
                action
                    .get(kind)
                    .and_then(|action| action.get("path"))
                    .and_then(Value::as_str)
                    .map(decoded_path)
            };
            if path("add").is_some_and(|path| adds.contains(&path)) {
                return Ok(Since::Ours);
            }
            if !matches!(found, Since::Clear) {
                continue;
            }
            if path("remove").is_some_and(|path| removes.contains(&path)) {
                found = Since::Conflict(CommitConflictError::ConcurrentDeleteDelete);
            } else if action.get("metaData").is_some() {
                found = Since::Conflict(CommitConflictError::MetadataChanged);
            } else if action.get("protocol").is_some() {
                found = Since::Conflict(CommitConflictError::ProtocolChanged(
                    "a commit that won the race changed the protocol".to_string(),
                ));
            }
        }
    }
    Ok(found)
}

fn stats_block(stats: &Value, kind: &str) -> Option<i64> {
    stats.get(kind)?.get(BLOCK_NUM)?.as_i64()
}

/// The active files of `date`, with their block ranges from the log's stats
/// (`delta.dataSkippingStatsColumns` includes `block_num`).
pub fn date_files(table: &DeltaTable, date: &str) -> DeltaResult<Vec<DateFile>> {
    let snapshot = table.snapshot()?;
    let mut files = Vec::new();
    for file in snapshot.log_data().iter() {
        let partition = file.partition_values_map().get("date").cloned().flatten();
        if partition.as_deref() != Some(date) {
            continue;
        }
        let path = file.path().to_string();
        let stats: Value = file
            .stats()
            .and_then(|stats| serde_json::from_str(&stats).ok())
            .unwrap_or(Value::Null);
        let (Some(first_block), Some(last_block)) = (
            stats_block(&stats, "minValues"),
            stats_block(&stats, "maxValues"),
        ) else {
            return Err(generic(format!("{path}: no block_num stats in the log")));
        };
        // The deprecated conversion is the only one that carries the tags.
        #[allow(deprecated)]
        let add = file.add_action();
        let name = path.rsplit('/').next().unwrap_or(&path);
        let tagged = add
            .tags
            .as_ref()
            .and_then(|tags| tags.get(ROW_ORDER_TAG).cloned().flatten())
            .is_some_and(|value| value == WRITER_ORDER);
        files.push(DateFile {
            ordered: name.starts_with(WRITER_PART_PREFIX) || tagged,
            size: u64::try_from(file.size()).unwrap_or(0),
            rows: stats.get("numRecords").and_then(Value::as_u64),
            first_block,
            last_block,
            store_path: file.object_store_path(),
            remove: file.remove_action(false),
            path,
        });
    }
    Ok(files)
}

/// The bins of a date's files (see the module documentation), in block order.
pub fn plan(mut files: Vec<DateFile>, target: u64) -> Vec<Bin> {
    files.sort_by(|a, b| {
        (a.first_block, a.last_block, &a.path).cmp(&(b.first_block, b.last_block, &b.path))
    });
    // Units: runs of files whose block ranges overlap. Files in writer order
    // that only touch (the last block of one is the first of the next) stay
    // apart: concatenated in this order, the split block's rows stay in order.
    let mut units: Vec<Vec<DateFile>> = Vec::new();
    let mut unit_last = i64::MIN;
    for file in files {
        match units.last_mut() {
            Some(unit)
                if file.first_block < unit_last
                    || (file.first_block == unit_last
                        && !(file.ordered && unit.iter().all(|file| file.ordered))) =>
            {
                unit_last = unit_last.max(file.last_block);
                unit.push(file);
            }
            _ => {
                unit_last = file.last_block;
                units.push(vec![file]);
            }
        }
    }
    let mut bins: Vec<Bin> = Vec::new();
    let mut current = Bin {
        files: Vec::new(),
        repair: false,
    };
    for unit in units {
        let size: u64 = unit.iter().map(|file| file.size).sum();
        let repair = unit.len() > 1 || unit.iter().any(|file| !file.ordered);
        if !current.files.is_empty() && current.size() + size > target {
            bins.push(std::mem::replace(
                &mut current,
                Bin {
                    files: Vec::new(),
                    repair: false,
                },
            ));
        }
        current.files.extend(unit);
        current.repair |= repair;
    }
    if !current.files.is_empty() {
        bins.push(current);
    }
    // A file alone in writer order is already compact.
    bins.retain(|bin| bin.repair || bin.files.len() > 1);
    bins
}

/// One data file of the store as a Parquet reader; the log gives its size, so
/// no HEAD is sent. `fireparq hypercore-reference` reads its tables with it.
pub struct StoreReader {
    store: ObjectStoreRef,
    path: ObjectPath,
    size: u64,
}

impl StoreReader {
    /// The file at `path` (relative to `store`), of `size` bytes.
    pub fn new(store: ObjectStoreRef, path: ObjectPath, size: u64) -> Self {
        Self { store, path, size }
    }
}

fn store_error(error: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

impl AsyncFileReader for StoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        async move {
            let mut ranges = self
                .store
                .get_ranges(&self.path, &[range])
                .await
                .map_err(store_error)?;
            ranges
                .pop()
                .ok_or_else(|| ParquetError::General(format!("{}: empty read", self.path)))
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>, ParquetError>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(store_error)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        let size = self.size;
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// What a compaction of one date did.
#[derive(Debug, Default)]
pub struct DateCompaction {
    pub files_removed: usize,
    pub files_added: usize,
    pub rows: u64,
    /// Bins sorted back into the writer's order.
    pub repaired_bins: usize,
}

/// A date's compaction: its table, writer settings and the target file size.
pub struct Compaction<'a> {
    pub table: &'a DeltaTable,
    /// The table's name, for its row-order key.
    pub name: &'a str,
    pub date: &'a str,
    pub target: NonZeroU64,
    /// With the footer metadata to carry ([`crate::carried_metadata`] and
    /// [`ROW_ORDER_KEY`]).
    pub properties: WriterProperties,
    /// Uncompressed bytes a repair sorts at once.
    pub window_bytes: u64,
    pub commit: CommitProperties,
}

impl Compaction<'_> {
    /// Rewrites `bins` (of [`plan`]) and commits them as one OPTIMIZE: all of
    /// them or none. When a bin fails, the files written for the bins before
    /// it are deleted again, as nothing names them. So are the files of a
    /// commit that the log shows never landed: one that lost to another
    /// compaction of the date, or still lost after [`COMMIT_ATTEMPTS`] (see
    /// the module documentation). Any other failed commit leaves its files:
    /// its outcome is unknown, so it may have landed, and an orphan is only
    /// space, which the weekly full VACUUM reclaims.
    ///
    /// `bins` may be older than the table: a plan with a file the table no
    /// longer holds is a conflict, before anything is written (see the module
    /// documentation).
    pub async fn run(&self, bins: &[Bin]) -> DeltaResult<DateCompaction> {
        if !self.holds(bins)? {
            return Err(DeltaTableError::Transaction {
                source: TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentDeleteDelete,
                ),
            });
        }
        let mut outcome = DateCompaction::default();
        let mut actions = Vec::new();
        for bin in bins {
            let (adds, rows) = match self.rewrite(bin).await {
                Ok(written) => written,
                Err(error) => {
                    self.delete_written(&actions).await;
                    return Err(error);
                }
            };
            outcome.files_removed += bin.files.len();
            outcome.files_added += adds.len();
            outcome.rows += rows;
            outcome.repaired_bins += usize::from(bin.repair);
            actions.extend(
                bin.files
                    .iter()
                    .map(|file| Action::Remove(file.remove.clone())),
            );
            actions.extend(adds.into_iter().map(Action::Add));
        }
        let operation = DeltaOperation::Optimize {
            predicate: serde_json::to_string(&[format!("date = '{}'", self.date)]).ok(),
            target_size: i64::try_from(self.target.get()).unwrap_or(i64::MAX),
        };
        match self.commit(&actions, operation).await {
            Ok(()) => Ok(outcome),
            Err(Failed::NotLanded(error)) => {
                self.delete_written(&actions).await;
                Err(error)
            }
            Err(Failed::Unknown(error)) => Err(error),
        }
    }

    /// Whether every file `bins` removes is an active file of the table: the
    /// commits up to the table's version, which [`Self::commit`] never reads,
    /// removed none of them.
    fn holds(&self, bins: &[Bin]) -> DeltaResult<bool> {
        let mut missing: HashSet<&str> = bins
            .iter()
            .flat_map(|bin| &bin.files)
            .map(|file| file.remove.path.as_str())
            .collect();
        for file in self.table.snapshot()?.log_data().iter() {
            if missing.is_empty() {
                break;
            }
            missing.remove(file.path().as_ref());
        }
        Ok(missing.is_empty())
    }

    /// Commits `actions`, each attempt with no delta-rs retry, on top of the
    /// commits that won the attempt before as long as none of them conflicts
    /// (see the module documentation).
    async fn commit(&self, actions: &[Action], operation: DeltaOperation) -> Result<(), Failed> {
        let paths = |removes: bool| -> HashSet<String> {
            actions
                .iter()
                .filter_map(|action| match action {
                    Action::Remove(remove) if removes => Some(decoded_path(&remove.path)),
                    Action::Add(add) if !removes => Some(decoded_path(&add.path)),
                    _ => None,
                })
                .collect()
        };
        let (removes, adds) = (paths(true), paths(false));
        let log_store = self.table.log_store();
        // The table the next attempt commits on: the date's, then a clone
        // brought up to the commits that won.
        let mut rebased: Option<DeltaTable> = None;
        for attempt in 1..=COMMIT_ATTEMPTS {
            let table = rebased.as_ref().unwrap_or(self.table);
            let base = table.version().ok_or_else(|| {
                Failed::NotLanded(generic(format!(
                    "{} {}: no table version",
                    self.name, self.date
                )))
            })?;
            let snapshot = table.snapshot().map_err(Failed::NotLanded)?;
            let result = CommitBuilder::from(self.commit.clone())
                .with_max_retries(0)
                .with_actions(actions.to_vec())
                .with_app_metadata(HashMap::from([(
                    ROW_ORDER_KEY.to_string(),
                    json!(WRITER_ORDER),
                )]))
                .build(Some(snapshot), log_store.clone(), operation.clone())
                .await;
            match result {
                Ok(_) => return Ok(()),
                Err(error) if lost_race(&error) => {}
                // Not a race: its outcome is unknown.
                Err(error) => return Err(Failed::Unknown(error)),
            }
            // From here until the log says otherwise, this attempt may have
            // landed (a PUT sent again after a lost response is refused as a
            // version that exists).
            let mut next = rebased.take().unwrap_or_else(|| self.table.clone());
            next.update_incremental(None)
                .await
                .map_err(Failed::Unknown)?;
            let latest = next.version().unwrap_or(base);
            // A long repair can lose its first race to hundreds of commits.
            let mut reads = futures::stream::iter(base + 1..=latest)
                .map(|version| {
                    let log_store = log_store.clone();
                    async move { (version, log_store.read_commit_entry(version).await) }
                })
                .buffered(COMMIT_READS);
            let mut won = Vec::new();
            while let Some((version, entry)) = reads.next().await {
                match entry.map_err(Failed::Unknown)? {
                    Some(entry) => won.push(entry),
                    None => {
                        return Err(Failed::Unknown(generic(format!(
                            "{} {}: commit {version} is not in the log",
                            self.name, self.date
                        ))))
                    }
                }
            }
            match since(&won, &removes, &adds).map_err(Failed::Unknown)? {
                Since::Ours => return Ok(()),
                Since::Conflict(conflict) => {
                    return Err(Failed::NotLanded(DeltaTableError::Transaction {
                        source: TransactionError::CommitConflict(conflict),
                    }))
                }
                Since::Clear if attempt == COMMIT_ATTEMPTS => break,
                Since::Clear => rebased = Some(next),
            }
        }
        Err(Failed::NotLanded(DeltaTableError::Transaction {
            source: TransactionError::MaxCommitAttempts(
                i32::try_from(COMMIT_ATTEMPTS - 1).unwrap_or(i32::MAX),
            ),
        }))
    }

    /// Deletes the files of `actions`' adds, which no commit names: one never
    /// tried, or one the log shows never landed.
    async fn delete_written(&self, actions: &[Action]) {
        let store = self.table.object_store();
        for action in actions {
            if let Action::Add(add) = action {
                if let Ok(path) = ObjectPath::parse(&add.path) {
                    let _ = store.delete(&path).await;
                }
            }
        }
    }

    fn file_schema(&self) -> DeltaResult<SchemaRef> {
        let snapshot = self.table.snapshot()?;
        let partitions = snapshot.metadata().partition_columns();
        let schema: Schema = snapshot.schema().as_ref().try_into_arrow()?;
        let fields: Vec<_> = schema
            .fields()
            .iter()
            .filter(|field| !partitions.contains(field.name()))
            .cloned()
            .collect();
        Ok(Arc::new(Schema::new(fields)))
    }

    /// One bin into new files: their `add`s, and the rows written.
    async fn rewrite(&self, bin: &Bin) -> DeltaResult<(Vec<Add>, u64)> {
        let snapshot = self.table.snapshot()?;
        let properties = snapshot.table_config();
        let stats_columns = properties
            .data_skipping_stats_columns
            .as_ref()
            .map(|columns| columns.iter().map(ToString::to_string).collect::<Vec<_>>());
        let file_schema = self.file_schema()?;
        let config = PartitionWriterConfig::try_new(
            file_schema.clone(),
            Default::default(),
            Some(self.properties.clone()),
            // One file per bin (see the module documentation).
            None,
            None,
            None,
            Some(ObjectPath::parse(format!("date={}", self.date))?),
        )?;
        let mut writer = PartitionWriter::try_with_config(
            self.table.object_store(),
            config,
            properties.num_indexed_cols(),
            stats_columns,
        )?;
        let written = if bin.repair {
            self.repair(bin, &file_schema, &mut writer).await
        } else {
            self.concatenate(bin, &file_schema, &mut writer).await
        };
        let rows = match written {
            Ok(rows) => rows,
            Err(error) => {
                let _ = writer.abort().await;
                return Err(error);
            }
        };
        let expected: Option<u64> = bin.files.iter().map(|file| file.rows).sum();
        if expected.is_some_and(|expected| expected != rows) {
            let _ = writer.abort().await;
            return Err(generic(format!(
                "{} {}: wrote {rows} rows of {expected:?}",
                self.name, self.date
            )));
        }
        let mut adds = writer.close().await?;
        for add in &mut adds {
            add.data_change = false;
            add.partition_values =
                HashMap::from([("date".to_string(), Some(self.date.to_string()))]);
            add.tags
                .get_or_insert_with(HashMap::new)
                .insert(ROW_ORDER_TAG.to_string(), Some(WRITER_ORDER.to_string()));
        }
        Ok((adds, rows))
    }

    fn reader(&self, file: &DateFile) -> StoreReader {
        StoreReader::new(
            self.table.object_store(),
            file.store_path.clone(),
            file.size,
        )
    }

    /// Files in writer order, one after the other, their rows as they are.
    async fn concatenate(
        &self,
        bin: &Bin,
        file_schema: &SchemaRef,
        writer: &mut PartitionWriter,
    ) -> DeltaResult<u64> {
        let mut last_block = i64::MIN;
        let mut rows = 0;
        for file in &bin.files {
            let mut stream = ParquetRecordBatchStreamBuilder::new(self.reader(file))
                .await?
                .with_batch_size(BATCH_ROWS)
                .build()?;
            while let Some(batch) = stream.next().await {
                let batch = cast_record_batch(&batch?, file_schema.clone(), false, true)?;
                for block in block_nums(&batch)?.values().iter().copied() {
                    if block < last_block {
                        return Err(generic(format!(
                            "{}: block {block} after block {last_block}, not in block order",
                            file.path
                        )));
                    }
                    last_block = block;
                }
                rows += batch.num_rows() as u64;
                writer.write(&batch).await?;
            }
        }
        Ok(rows)
    }

    /// Files out of writer order, sorted back into it a window of blocks at a
    /// time.
    async fn repair(
        &self,
        bin: &Bin,
        file_schema: &SchemaRef,
        writer: &mut PartitionWriter,
    ) -> DeltaResult<u64> {
        let family = self
            .table
            .snapshot()?
            .metadata()
            .configuration()
            .get(crate::BLOCK_TYPE_PROPERTY)
            .map(String::as_str);
        let Some(key) = row_order_for_schema(self.name, family, |column| {
            file_schema.index_of(column).is_ok()
        }) else {
            return Err(generic(format!(
                "{}: no row order is known for this table, so it is not repaired",
                self.name
            )));
        };
        let first = bin
            .files
            .iter()
            .map(|file| file.first_block)
            .min()
            .unwrap_or(0);
        let last = bin
            .files
            .iter()
            .map(|file| file.last_block)
            .max()
            .unwrap_or(-1);
        // Each file's row groups, with their block ranges and uncompressed bytes.
        let mut groups: Vec<Vec<RowGroup>> = Vec::new();
        let mut uncompressed = 0u64;
        for file in &bin.files {
            let mut reader = self.reader(file);
            let metadata = reader.get_metadata(None).await?;
            let file_groups = row_groups(&metadata);
            uncompressed += file_groups.iter().map(|group| group.bytes).sum::<u64>();
            groups.push(file_groups);
        }
        // Windows of about `window_bytes` decoded. Parquet's uncompressed size
        // undercounts decoded rows (a dictionary-encoded string is an index
        // there, its whole text in Arrow), so the first window takes a quarter
        // of what it suggests, and each next one is sized by the decoded bytes
        // per block of the one before.
        let span = u64::try_from(last - first + 1).unwrap_or(1).max(1);
        let window_bytes = u128::from(self.window_bytes.max(1));
        let blocks_for = |bytes_per_block: u128| -> i64 {
            let blocks = (window_bytes / bytes_per_block.max(1)).clamp(1, u128::from(span));
            i64::try_from(blocks).unwrap_or(i64::MAX)
        };
        let mut step = blocks_for(u128::from(uncompressed) * 4 / u128::from(span));
        let mut previous: Option<OwnedRow> = None;
        let mut rows = 0;
        let mut low = first;
        while low <= last {
            let high = low.saturating_add(step - 1).min(last);
            let mut batches = Vec::new();
            for (file, file_groups) in bin.files.iter().zip(&groups) {
                if file.last_block < low || file.first_block > high {
                    continue;
                }
                let selected: Vec<usize> = file_groups
                    .iter()
                    .enumerate()
                    .filter(|(_, group)| group.overlaps(low, high))
                    .map(|(index, _)| index)
                    .collect();
                if selected.is_empty() {
                    continue;
                }
                let builder = ParquetRecordBatchStreamBuilder::new(self.reader(file)).await?;
                // Check the physical file before schema alignment can supply
                // null columns for a missing position.
                if row_order_for_schema(self.name, family, |column| {
                    builder.schema().index_of(column).is_ok()
                })
                .is_none()
                {
                    return Err(generic(format!(
                        "{}: missing a column of the row-order key for {}",
                        file.path, self.name
                    )));
                }
                let schema = builder.parquet_schema();
                let mask = ProjectionMask::columns(schema, [BLOCK_NUM]);
                let filter = ArrowPredicateFn::new(mask, move |batch: RecordBatch| {
                    in_blocks(batch.column(0), low, high)
                });
                let mut stream = builder
                    .with_batch_size(BATCH_ROWS)
                    .with_row_groups(selected)
                    .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
                    .build()?;
                while let Some(batch) = stream.next().await {
                    batches.push(cast_record_batch(
                        &batch?,
                        file_schema.clone(),
                        false,
                        true,
                    )?);
                }
            }
            let window_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if window_rows > 0 {
                let decoded: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
                let blocks = u128::try_from(high - low + 1).unwrap_or(1);
                step = blocks_for(decoded as u128 / blocks);
            }
            low = high.saturating_add(1);
            if window_rows == 0 {
                continue;
            }
            // Sort the key columns alone, then gather each output batch from
            // the decoded ones: the window is held once, never copied whole.
            let mut keys: Vec<Vec<ArrayRef>> = Vec::new();
            let mut sources: Vec<(usize, usize)> = Vec::with_capacity(window_rows);
            for (index, batch) in batches.iter().enumerate() {
                keys.push(order_columns(batch, key)?);
                sources.extend((0..batch.num_rows()).map(|row| (index, row)));
            }
            let columns: Vec<ArrayRef> = (0..=key.len())
                .map(|column| {
                    let parts: Vec<&dyn Array> =
                        keys.iter().map(|batch| batch[column].as_ref()).collect();
                    concat(&parts)
                })
                .collect::<Result<_, _>>()?;
            drop(keys);
            let sort: Vec<SortColumn> = columns
                .iter()
                .map(|values| SortColumn {
                    values: values.clone(),
                    options: Some(SortOptions::default()),
                })
                .collect();
            let order = lexsort_to_indices(&sort, None)?;
            let sorted_keys: Vec<ArrayRef> = columns
                .iter()
                .map(|values| take(values.as_ref(), &order, None))
                .collect::<Result<_, _>>()?;
            check_strictly_increasing(&sorted_keys, &mut previous, self.name)?;
            drop(sorted_keys);
            let refs: Vec<&RecordBatch> = batches.iter().collect();
            for chunk in order.values().chunks(BATCH_ROWS) {
                let picks: Vec<(usize, usize)> =
                    chunk.iter().map(|&row| sources[row as usize]).collect();
                writer
                    .write(&interleave_record_batch(&refs, &picks)?)
                    .await?;
            }
            rows += window_rows as u64;
        }
        Ok(rows)
    }
}

/// A row group's `block_num` range (`None` without statistics) and size.
struct RowGroup {
    blocks: Option<(i64, i64)>,
    bytes: u64,
}

impl RowGroup {
    fn overlaps(&self, low: i64, high: i64) -> bool {
        self.blocks
            .is_none_or(|(first, last)| last >= low && first <= high)
    }
}

fn row_groups(metadata: &ParquetMetaData) -> Vec<RowGroup> {
    let schema = metadata.file_metadata().schema_descr();
    let column = (0..schema.num_columns()).find(|&index| schema.column(index).name() == BLOCK_NUM);
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            let blocks = column
                .and_then(|index| group.column(index).statistics())
                .and_then(|statistics| match statistics {
                    Statistics::Int64(values) => Some((*values.min_opt()?, *values.max_opt()?)),
                    _ => None,
                });
            RowGroup {
                blocks,
                bytes: u64::try_from(group.total_byte_size()).unwrap_or(0),
            }
        })
        .collect()
}

fn block_nums(batch: &RecordBatch) -> DeltaResult<&deltalake_core::arrow::array::Int64Array> {
    batch
        .column_by_name(BLOCK_NUM)
        .and_then(|column| column.as_primitive_opt::<Int64Type>())
        .ok_or_else(|| generic("no int64 block_num column".into()))
}

fn in_blocks(column: &ArrayRef, low: i64, high: i64) -> Result<BooleanArray, ArrowError> {
    let blocks = column
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| ArrowError::SchemaError("block_num is not int64".into()))?;
    Ok(blocks
        .iter()
        .map(|block| Some(block.is_some_and(|block| block >= low && block <= high)))
        .collect())
}

/// `block_num` and the key's columns, the columns the writer's order sorts by.
fn order_columns(batch: &RecordBatch, key: &[KeyPart]) -> DeltaResult<Vec<ArrayRef>> {
    let column = |name: &str| {
        batch
            .column_by_name(name)
            .cloned()
            .ok_or_else(|| generic(format!("no {name} column for the row order")))
    };
    let mut columns = vec![column(BLOCK_NUM)?];
    for part in key {
        columns.push(match part {
            KeyPart::Column(name) => column(name)?,
            KeyPart::IsSet(name) => Arc::new(is_not_null(column(name)?.as_ref())?) as ArrayRef,
        });
    }
    Ok(columns)
}

/// Each row strictly after the one before, and after `previous` (the last row
/// of the window before); a tie means the writer's order can't be recovered.
fn check_strictly_increasing(
    columns: &[ArrayRef],
    previous: &mut Option<OwnedRow>,
    table: &str,
) -> DeltaResult<()> {
    let fields = columns
        .iter()
        .map(|column| SortField::new(column.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields)?;
    let rows = converter.convert_columns(columns)?;
    for index in 0..rows.num_rows() {
        let row = rows.row(index);
        if previous.as_ref().is_some_and(|before| before.row() >= row) {
            return Err(generic(format!(
                "{table}: two rows of a block tie on the row-order key, so their order \
                 can't be recovered"
            )));
        }
        *previous = Some(row.owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(name: &str, blocks: (i64, i64), size: u64, ordered: bool) -> DateFile {
        DateFile {
            path: format!("date=2026-09-20/{name}"),
            size,
            rows: Some(1),
            first_block: blocks.0,
            last_block: blocks.1,
            ordered,
            store_path: ObjectPath::from(name),
            remove: Remove {
                path: name.to_string(),
                data_change: false,
                deletion_timestamp: None,
                extended_file_metadata: None,
                partition_values: None,
                size: None,
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
            },
        }
    }

    fn names(bins: &[Bin]) -> Vec<(Vec<&str>, bool)> {
        bins.iter()
            .map(|bin| {
                let names = bin
                    .files
                    .iter()
                    .map(|file| file.path.rsplit('/').next().unwrap())
                    .collect();
                (names, bin.repair)
            })
            .collect()
    }

    #[test]
    fn writer_parts_pack_oldest_first_and_compacted_files_stay() {
        let parts = vec![
            file("part-v1-c", (21, 30), 40, true),
            file("part-v1-a", (1, 10), 40, true),
            file("part-v1-b", (11, 20), 40, true),
            file("part-v1-d", (31, 40), 40, true),
        ];
        assert_eq!(
            names(&plan(parts, 100)),
            vec![
                (vec!["part-v1-a", "part-v1-b"], false),
                (vec!["part-v1-c", "part-v1-d"], false),
            ]
        );
        let compacted = vec![
            file("part-v1-first", (1, 5), 30, true),
            file("compacted-1", (6, 50), 90, true),
            file("compacted-2", (51, 90), 90, true),
        ];
        assert!(plan(compacted, 100).is_empty(), "nothing left to compact");
    }

    #[test]
    fn files_out_of_order_are_repaired_alone_or_with_their_overlap() {
        let files = vec![
            file("part-v1-first", (1, 5), 30, true),
            file("legacy-1", (6, 50), 90, false),
            file("legacy-2", (51, 90), 60, false),
            file("legacy-3", (70, 99), 60, false),
            file("part-v1-last", (100, 101), 10, true),
        ];
        // The writer parts on either side fit no bin with their neighbours,
        // so they are left as they are.
        assert_eq!(
            names(&plan(files, 100)),
            vec![
                (vec!["legacy-1"], true),
                (vec!["legacy-2", "legacy-3"], true),
            ]
        );
        // A date of one file out of order is repaired too.
        let single = vec![file("legacy", (1, 9), 20, false)];
        assert_eq!(names(&plan(single, 100)), vec![(vec!["legacy"], true)]);
        // A small writer part beside it is sorted with it: the key keeps its order.
        let small = vec![
            file("part-v1-a", (1, 4), 10, true),
            file("legacy", (5, 9), 20, false),
        ];
        assert_eq!(
            names(&plan(small, 100)),
            vec![(vec!["part-v1-a", "legacy"], true)]
        );
    }

    #[test]
    fn files_in_writer_order_that_share_a_boundary_block_stay_as_they_are() {
        // A bin 1.0.6 wrote, rolled at the target size inside block 20.
        let full = vec![
            file("compacted-a", (1, 20), 95, true),
            file("compacted-b", (20, 40), 10, true),
            file("compacted-c", (41, 60), 95, true),
        ];
        assert!(plan(full, 100).is_empty(), "never repaired again");
        // Small enough to pack: concatenated in block order, not sorted.
        let small = vec![
            file("compacted-b", (20, 40), 10, true),
            file("compacted-a", (1, 20), 40, true),
            file("compacted-c", (41, 60), 40, true),
        ];
        assert_eq!(
            names(&plan(small, 100)),
            vec![(vec!["compacted-a", "compacted-b", "compacted-c"], false)]
        );
        // A shared block with a file out of order is an overlap to repair.
        let mixed = vec![
            file("compacted-a", (1, 20), 40, true),
            file("legacy", (20, 40), 40, false),
        ];
        assert_eq!(
            names(&plan(mixed, 100)),
            vec![(vec!["compacted-a", "legacy"], true)]
        );
    }

    #[test]
    fn a_tie_on_the_key_stops_a_repair() {
        use deltalake_core::arrow::array::Int64Array;
        let column = |values: &[i64]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
        let mut previous = None;
        let ordered = [column(&[1, 1, 2]), column(&[0, 1, 0])];
        check_strictly_increasing(&ordered, &mut previous, "logs").unwrap();
        // The next window starts after the last row of this one.
        let next = [column(&[2, 3]), column(&[1, 0])];
        check_strictly_increasing(&next, &mut previous, "logs").unwrap();
        let tie = [column(&[4, 4]), column(&[7, 7])];
        let error = check_strictly_increasing(&tie, &mut previous, "logs").unwrap_err();
        assert!(error.to_string().contains("tie"), "{error}");
        let mut previous = None;
        let behind = [column(&[1, 1]), column(&[2, 1])];
        assert!(check_strictly_increasing(&behind, &mut previous, "logs").is_err());
    }

    /// The log entry of one commit, one action per line.
    fn entry(actions: &[Value]) -> Bytes {
        let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
        Bytes::from(lines.join("\n") + "\n")
    }

    fn set(paths: &[&str]) -> HashSet<String> {
        paths.iter().map(|path| path.to_string()).collect()
    }

    #[test]
    fn a_lost_race_is_read_from_the_commits_that_won_it() {
        let removes = set(&[
            "date=2026-09-20/part-v1-a.parquet",
            "date=2026-09-20/part-v1-b.parquet",
        ]);
        let adds = set(&["date=2026-09-20/part-00000-ours.zstd.parquet"]);
        let info = json!({"commitInfo": {"operation": "WRITE"}});
        let append = entry(&[
            info.clone(),
            json!({"add": {"path": "date=2026-09-21/part-v1-c.parquet", "dataChange": true}}),
        ]);
        let other_date = entry(&[
            json!({"remove": {"path": "date=2026-09-19/part-v1-d.parquet", "dataChange": false}}),
            json!({"add": {"path": "date=2026-09-19/part-00000-theirs.zstd.parquet", "dataChange": false}}),
        ]);
        // A writer's append and another date's compaction: commit on top.
        let clear = since(&[append.clone(), other_date.clone()], &removes, &adds).unwrap();
        assert!(matches!(clear, Since::Clear), "{clear:?}");

        // Another compaction of the date, with `dataChange: false`, which
        // delta-rs's checker ignores (#717); its paths percent-encoded.
        let same_date = entry(&[
            json!({"remove": {"path": "date%3D2026-09-20/part-v1-b.parquet", "dataChange": false}}),
            json!({"add": {"path": "date=2026-09-20/part-00000-theirs.zstd.parquet", "dataChange": false}}),
        ]);
        let conflict = since(&[append.clone(), same_date.clone()], &removes, &adds).unwrap();
        assert!(
            matches!(
                conflict,
                Since::Conflict(CommitConflictError::ConcurrentDeleteDelete)
            ),
            "{conflict:?}"
        );

        // Its own commit, whose response was lost: committed, even when a
        // compaction that removes the same files lands after it.
        let ours = entry(&[
            json!({"remove": {"path": "date=2026-09-20/part-v1-a.parquet", "dataChange": false}}),
            json!({"add": {"path": "date=2026-09-20/part-00000-ours.zstd.parquet", "dataChange": false}}),
        ]);
        let landed = since(&[append.clone(), ours, same_date], &removes, &adds).unwrap();
        assert!(matches!(landed, Since::Ours), "{landed:?}");

        // A metadata or protocol change.
        let metadata = entry(&[json!({"metaData": {"id": "x"}})]);
        let changed = since(&[metadata], &removes, &adds).unwrap();
        assert!(
            matches!(
                changed,
                Since::Conflict(CommitConflictError::MetadataChanged)
            ),
            "{changed:?}"
        );
        let protocol = entry(&[json!({"protocol": {"minReaderVersion": 3}})]);
        let changed = since(&[protocol], &removes, &adds).unwrap();
        assert!(
            matches!(
                changed,
                Since::Conflict(CommitConflictError::ProtocolChanged(_))
            ),
            "{changed:?}"
        );

        // A log entry that isn't JSON is an error, not a verdict.
        assert!(since(&[Bytes::from_static(b"{not json\n")], &removes, &adds).is_err());
    }
}
