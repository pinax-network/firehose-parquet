//! Writing a derived table's data files (design §4.5): one file at a time,
//! ended only at a block boundary, with the writer properties, footer keys
//! and `add` actions of a derived table.
//!
//! A [`FileWriter`] is the [`Sink`] of one step: it takes the step's derived
//! rows in the source's order and leaves them in files under the date's
//! `date=YYYY-MM-DD/` directory, none of them committed. A date of transfers
//! does not fit in memory, so nothing here holds one: a row goes to the open
//! file's Parquet writer, which uploads row group by row group.
//!
//! A file ends only where a block ends, and only once it holds the rows
//! asked for (`--file-rows`). A block is therefore never split across two
//! files, which keeps every file a whole number of blocks: a later run can
//! tell from a file's block range alone which blocks it holds, and the seal
//! of a date can compare each incremental piece with the rows derived again
//! for its range ([`BlockRows`]).
//!
//! The files are written by delta-rs's `PartitionWriter`, one writer per
//! file, as the maintenance and reference jobs write theirs. It names a file
//! `part-00000-<uuid>-c000.zstd.parquet` (unique, and never a `part-v1-*`
//! name, which the source contract reads as a part of `fireparq build`),
//! and computes the file's `add.stats` from its footer: `numRecords` and the
//! bounds and null counts of `block_num` and `timestamp`. The writer counts
//! the rows it handed over itself and refuses a file whose statistics
//! disagree, because the row counts are what a seal is proven with.
//!
//! Derive is the only program that adds or removes data files of the tables
//! it owns, so a file's tags are a contract with the next run's planner, not
//! only with readers: every `add` is tagged with the decoder version and
//! with its [`FileKind`]. It is never tagged `fireparq.rowOrder`: that tag
//! would make `fireparq maintenance` compact the file, and a compaction
//! drops the other tags.

use std::collections::HashMap;
use std::fmt;

use chrono::NaiveDate;
use deltalake_core::arrow::array::{Array as _, Int64Array, RecordBatch};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::Add;
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::ArrowSchemaConverter;
use deltalake_core::parquet::basic::{Compression, ZstdLevel};
use deltalake_core::parquet::file::metadata::{KeyValue, SortingColumn};
use deltalake_core::parquet::file::properties::{BloomFilterPosition, WriterProperties};
use deltalake_core::parquet::schema::types::ColumnPath;
use deltalake_core::table::config::TablePropertiesExt as _;
use deltalake_core::DeltaResult;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt as _;
use serde_json::Value;

use crate::scan::{Sink, SinkError};
use crate::source::BLOCK_NUM;
use crate::table::{FileKind, Table, DECODER_VERSION_TAG, KIND_TAG, STATS_COLUMNS};
use crate::tables::{TableSpec, PARTITION_COLUMN};

/// The rows of one row group, at most: memory while writing is about one,
/// and what a Bloom filter is sized for.
pub const ROW_GROUP_ROWS: usize = 65_536;

/// The columns with a Bloom filter in every derived table that has them; an
/// event's table adds its `address` and `bytes32` parameters
/// ([`TableSpec::bloom_columns`]).
pub use crate::tables::BLOOM_COLUMNS;

/// The false-positive rate a Bloom filter is sized for, as in the raw
/// tables. With at most [`ROW_GROUP_ROWS`] distinct values a filter reserves
/// 128 KiB while its row group is written and is folded down to what the
/// group's values need when it is stored.
pub const BLOOM_FPP: f64 = 0.01;

/// Footer key: the derived table the file belongs to.
pub const TABLE_KEY: &str = "firehose-parquet.derive.table";

/// Footer key: the decoder version that derived the file's rows.
pub const DECODER_VERSION_KEY: &str = "firehose-parquet.derive.decoder_version";

/// Why a file could not be written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteError {
    /// The rows are not a batch of the table's file schema, or the schema
    /// has no place for what a file declares. A defect of this program.
    Schema(String),
    /// A row's block is below the block of the row before it: the rows did
    /// not come in the source's order. A defect of this program.
    Order { previous: i64, block: i64 },
    /// The statistics delta-rs computed for a file do not say what was
    /// written to it.
    Statistics {
        file: String,
        written: u64,
        found: Option<u64>,
    },
    /// The store refused a write.
    Store(String),
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteError::Schema(message) => {
                write!(f, "{message} (a defect of fireparq derive)")
            }
            WriteError::Order { previous, block } => write!(
                f,
                "a row of block {block} follows a row of block {previous}: derived rows must \
                 come in block order (a defect of fireparq derive)"
            ),
            WriteError::Statistics {
                file,
                written,
                found,
            } => write!(
                f,
                "`{file}` was written with {written} rows and its statistics say {found:?}: the \
                 file is not committed"
            ),
            WriteError::Store(message) => write!(f, "writing a data file failed: {message}"),
        }
    }
}

impl std::error::Error for WriteError {}

fn store_error(error: impl fmt::Display) -> WriteError {
    WriteError::Store(format!("{error:#}"))
}

/// The writer properties of a data file of `spec` (design §4.5): ZSTD 3, row
/// groups of at most [`ROW_GROUP_ROWS`] rows, column statistics, `block_num`
/// declared as the sort column, a bounded Bloom filter on each of the
/// table's [`TableSpec::bloom_columns`], and the two footer keys.
///
/// The sort declaration is true of every file: [`FileWriter`] refuses a row
/// whose block is below the one before it.
pub fn properties(spec: &TableSpec) -> Result<WriterProperties, WriteError> {
    let schema = spec.file_schema();
    // A sorting column is an index of Parquet leaves, not of Arrow fields.
    let leaves = ArrowSchemaConverter::new()
        .convert(schema.as_ref())
        .map_err(|error| {
            WriteError::Schema(format!(
                "the file schema of `{}` is not a Parquet schema: {error}",
                spec.name
            ))
        })?;
    let block_num = leaves
        .columns()
        .iter()
        .position(|column| column.path().parts() == [BLOCK_NUM])
        .and_then(|index| i32::try_from(index).ok())
        .ok_or_else(|| {
            WriteError::Schema(format!(
                "the table `{}` has no `{BLOCK_NUM}` column to order its files by",
                spec.name
            ))
        })?;
    let level = ZstdLevel::try_new(3).expect("3 is a ZSTD level");
    let mut properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: block_num,
            descending: false,
            nulls_first: false,
        }]))
        .set_key_value_metadata(Some(vec![
            KeyValue::new(TABLE_KEY.to_owned(), spec.name.to_owned()),
            KeyValue::new(
                DECODER_VERSION_KEY.to_owned(),
                spec.decoder_version.to_string(),
            ),
        ]));
    if spec.tier == crate::tables::Tier::Inputs {
        // A row can carry thousands of storage writes. Bound the buffered
        // group and never copy private payloads into page or footer stats.
        use deltalake_core::parquet::file::properties::EnabledStatistics;
        properties = properties.set_max_row_group_row_count(Some(16));
        for column in spec
            .columns
            .iter()
            .filter(|c| c.ty == crate::tables::ColumnType::Binary)
        {
            let path = ColumnPath::new(vec![column.name.to_owned()]);
            properties = properties
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_statistics_enabled(path, EnabledStatistics::None);
        }
    }
    for column in spec.bloom_columns() {
        let path = ColumnPath::new(vec![column.to_owned()]);
        properties = properties
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path.clone(), BLOOM_FPP)
            .set_column_bloom_filter_max_ndv(path, ROW_GROUP_ROWS as u64);
    }
    Ok(properties.build())
}

/// The derived rows of each block of one step, as running totals: how many
/// rows the step derived up to and including each block that has a row.
///
/// It is what a seal compares a removed piece with: the rows derived again
/// for the piece's block range must be as many as the piece held. One entry
/// of two integers per block with a row, for the blocks of one date.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockRows {
    /// `(block, rows up to and including it)`, ascending in both.
    totals: Vec<(i64, u64)>,
}

impl BlockRows {
    /// Counts the rows of `blocks`, the next rows of the step: ascending
    /// from the last block counted.
    fn count(&mut self, blocks: &[i64]) {
        for &block in blocks {
            match self.totals.last_mut() {
                Some((last, rows)) if *last == block => *rows += 1,
                Some(&mut (_, rows)) => self.totals.push((block, rows + 1)),
                None => self.totals.push((block, 1)),
            }
        }
    }

    /// The rows derived up to and including `block`.
    fn through(&self, block: i64) -> u64 {
        let after = self.totals.partition_point(|(at, _)| *at <= block);
        after.checked_sub(1).map_or(0, |last| self.totals[last].1)
    }

    /// The rows derived from the blocks `first` to `last`, both included.
    pub fn rows_in(&self, first: i64, last: i64) -> u64 {
        if first > last {
            return 0;
        }
        let before = first.checked_sub(1).map_or(0, |block| self.through(block));
        self.through(last) - before
    }

    /// Every row counted.
    pub fn rows(&self) -> u64 {
        self.totals.last().map_or(0, |(_, rows)| *rows)
    }

    /// The counts of `rows`, one block per row and in block order: for
    /// tests of what compares them.
    #[cfg(test)]
    pub(crate) fn of(blocks: &[i64]) -> Self {
        let mut rows = Self::default();
        rows.count(blocks);
        rows
    }
}

/// What a step wrote, none of it committed: the input of its commit.
#[derive(Clone, Debug, PartialEq)]
pub struct Written {
    /// The date the files are in.
    pub date: NaiveDate,
    /// What the files are tagged as.
    pub kind: FileKind,
    /// The files in the order they were written, which is block order: each
    /// an `add` with its partition value, statistics and tags, and
    /// `dataChange: true` (the commit sets what its step says).
    pub files: Vec<Add>,
    /// The rows in them.
    pub rows: u64,
    /// The rows by block.
    pub blocks: BlockRows,
}

impl Written {
    /// Nothing written for `date`: what a step that derived no row commits,
    /// and what a commit without files (an `adopt`) is given.
    pub fn nothing(date: NaiveDate, kind: FileKind) -> Self {
        Self {
            date,
            kind,
            files: Vec::new(),
            rows: 0,
            blocks: BlockRows::default(),
        }
    }
}

/// The writer of the files of one step: a [`Sink`] for the step's rows.
///
/// It is independent of the table's handle once made, so the dates of a
/// batch can be written at once while their commits wait for their turn.
pub struct FileWriter {
    store: ObjectStoreRef,
    schema: SchemaRef,
    /// Makes the writer of the next file.
    next_file: Box<dyn Fn() -> DeltaResult<PartitionWriter> + Send + Sync>,
    decoder_version: i64,
    date: NaiveDate,
    kind: FileKind,
    /// The rows after which a file ends at the next block boundary.
    file_rows: u64,
    /// The file being written, and the rows handed to it.
    open: Option<PartitionWriter>,
    open_rows: u64,
    /// The block of the row written last.
    last_block: Option<i64>,
    closed: Vec<Add>,
    blocks: BlockRows,
}

impl FileWriter {
    /// A writer of files of `kind` into `date` of `table`, each ended at the
    /// first block boundary after `file_rows` rows. Nothing is written until
    /// the first row comes.
    pub fn new(
        table: &Table,
        date: NaiveDate,
        kind: FileKind,
        file_rows: u64,
    ) -> Result<Self, WriteError> {
        let spec = table.spec();
        let schema = spec.file_schema();
        let store = table.data_store();
        let snapshot = table.delta().snapshot().map_err(store_error)?;
        let table_properties = snapshot.table_config();
        // The table's own setting; a table without it gets the columns every
        // derived table is created with.
        let stats_columns: Vec<String> = table_properties
            .data_skipping_stats_columns
            .as_ref()
            .map(|columns| columns.iter().map(ToString::to_string).collect())
            .unwrap_or_else(|| STATS_COLUMNS.map(str::to_owned).to_vec());
        let indexed = table_properties.num_indexed_cols();
        let directory = ObjectPath::parse(format!("{PARTITION_COLUMN}={date}"))
            .map_err(|error| WriteError::Schema(format!("the directory of {date}: {error}")))?;
        let config = PartitionWriterConfig::try_new(
            schema.clone(),
            Default::default(),
            Some(properties(spec)?),
            // No size target: one writer writes one file.
            None,
            None,
            None,
            Some(directory),
        )
        .map_err(store_error)?;
        let files = store.clone();
        let next_file = move || {
            PartitionWriter::try_with_config(
                files.clone(),
                config.clone(),
                indexed,
                Some(stats_columns.clone()),
            )
        };
        Ok(Self {
            store,
            schema,
            next_file: Box::new(next_file),
            decoder_version: spec.decoder_version,
            date,
            kind,
            file_rows: file_rows.max(1),
            open: None,
            open_rows: 0,
            last_block: None,
            closed: Vec::new(),
            blocks: BlockRows::default(),
        })
    }

    /// The rows taken so far.
    pub fn rows(&self) -> u64 {
        self.blocks.rows()
    }

    /// Takes the next rows of the step.
    async fn take(&mut self, batch: &RecordBatch) -> Result<(), WriteError> {
        if batch.schema() != self.schema {
            return Err(WriteError::Schema(format!(
                "the rows have the columns {:?}, not the table's {:?}",
                batch.schema().fields(),
                self.schema.fields()
            )));
        }
        let blocks = batch
            .column_by_name(BLOCK_NUM)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .filter(|column| column.null_count() == 0)
            .ok_or_else(|| {
                WriteError::Schema(format!("the rows have no `{BLOCK_NUM}` without a NULL"))
            })?
            .values();
        let mut previous = self.last_block;
        for &block in blocks.iter() {
            if let Some(previous) = previous.filter(|previous| block < *previous) {
                return Err(WriteError::Order { previous, block });
            }
            previous = Some(block);
        }
        let mut start = 0;
        while start < blocks.len() {
            let end = self.file_end(blocks, start);
            if end > start {
                self.append(&batch.slice(start, end - start)).await?;
                self.last_block = Some(blocks[end - 1]);
            }
            if end < blocks.len() {
                self.close_file().await?;
            }
            start = end;
        }
        self.blocks.count(blocks);
        Ok(())
    }

    /// Where the open file ends in `blocks`, the batch's blocks, of which
    /// the rows from `start` on are not written yet: the first row from
    /// which the file holds [`FileWriter::file_rows`] rows and that starts
    /// another block than the row before it. The batch's length when the
    /// file goes on past it.
    fn file_end(&self, blocks: &[i64], start: usize) -> usize {
        let missing = usize::try_from(self.file_rows.saturating_sub(self.open_rows));
        let Some(full_from) = missing.ok().and_then(|missing| start.checked_add(missing)) else {
            return blocks.len();
        };
        (full_from..blocks.len())
            .find(|&row| {
                // The row before the batch's first is the last one written.
                let before = match row.checked_sub(1) {
                    Some(before) => Some(blocks[before]),
                    None => self.last_block,
                };
                before.is_some_and(|before| before != blocks[row])
            })
            .unwrap_or(blocks.len())
    }

    /// Writes `rows` to the open file, opening one if none is.
    async fn append(&mut self, rows: &RecordBatch) -> Result<(), WriteError> {
        let writer = match &mut self.open {
            Some(writer) => writer,
            None => self.open.insert((self.next_file)().map_err(store_error)?),
        };
        writer.write(rows).await.map_err(store_error)?;
        self.open_rows += rows.num_rows() as u64;
        Ok(())
    }

    /// Ends the open file, if there is one, and keeps its `add`.
    async fn close_file(&mut self) -> Result<(), WriteError> {
        let Some(writer) = self.open.take() else {
            return Ok(());
        };
        let written = std::mem::take(&mut self.open_rows);
        let mut adds = writer.close().await.map_err(store_error)?;
        let files = adds.len();
        let (Some(mut add), 1) = (adds.pop(), files) else {
            return Err(WriteError::Store(format!(
                "one writer made {files} files of {written} rows, not one"
            )));
        };
        // Whatever is wrong from here on, the file exists: it is kept among
        // the closed ones so that discarding the step deletes it.
        let found = add
            .stats
            .as_deref()
            .and_then(|stats| serde_json::from_str::<Value>(stats).ok())
            .and_then(|stats| stats.get("numRecords")?.as_u64());
        let file = add.path.clone();
        add.partition_values =
            HashMap::from([(PARTITION_COLUMN.to_owned(), Some(self.date.to_string()))]);
        add.tags = Some(HashMap::from([
            (
                DECODER_VERSION_TAG.to_owned(),
                Some(self.decoder_version.to_string()),
            ),
            (KIND_TAG.to_owned(), Some(self.kind.label().to_owned())),
        ]));
        self.closed.push(add);
        if found != Some(written) {
            return Err(WriteError::Statistics {
                file,
                written,
                found,
            });
        }
        Ok(())
    }

    /// Ends the last file and returns what the step wrote. Nothing of it is
    /// committed: the files are the caller's to commit or to delete
    /// ([`delete_files`]).
    pub async fn finish(mut self) -> Result<Written, WriteError> {
        if let Err(error) = self.close_file().await {
            self.discard().await;
            return Err(error);
        }
        Ok(Written {
            date: self.date,
            kind: self.kind,
            rows: self.blocks.rows(),
            files: std::mem::take(&mut self.closed),
            blocks: std::mem::take(&mut self.blocks),
        })
    }

    /// Gives up the step: ends the upload of the open file and deletes the
    /// files already written, as far as the store lets it. For a step that
    /// failed before its commit.
    pub async fn abort(mut self) {
        self.discard().await;
    }

    /// Forgets every row taken and deletes what was written of them, best
    /// effort: what stays is an unreferenced file for the full VACUUM.
    async fn discard(&mut self) {
        if let Some(writer) = self.open.take() {
            // The upload of a file that was never finished.
            let _ = writer.abort().await;
        }
        delete_files(&self.store, &self.closed).await;
        self.closed.clear();
        self.open_rows = 0;
        self.last_block = None;
        self.blocks = BlockRows::default();
    }
}

impl Sink for FileWriter {
    async fn write(&mut self, rows: RecordBatch) -> Result<(), SinkError> {
        Ok(self.take(&rows).await?)
    }

    async fn restart(&mut self) -> Result<(), SinkError> {
        self.discard().await;
        Ok(())
    }
}

/// Deletes the data files of `files` from `store`, where their paths are
/// relative to the table, and returns how many it deleted. Best effort: a
/// delete the store refuses is not an error, and the file stays for the
/// full VACUUM.
///
/// Only ever for files no commit names: the files of a step that was given
/// up before its commit, or whose every attempt is known not to have landed.
pub async fn delete_files(store: &ObjectStoreRef, files: &[Add]) -> usize {
    let mut deleted = 0;
    for file in files {
        let Ok(path) = ObjectPath::parse(&file.path) else {
            continue;
        };
        if store.delete(&path).await.is_ok() {
            deleted += 1;
        }
    }
    deleted
}

#[cfg(test)]
mod tests;
