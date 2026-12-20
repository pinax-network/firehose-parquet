//! A derived table (design §4.2, §5): the root it lives in, creating it,
//! opening and validating it, its identity, its progress and its files by
//! date.
//!
//! A derived table is a Delta table of its own kind. It is partitioned by
//! `date` like a table of `fireparq build`, but it is not append-only (a
//! decoder fix replaces its dates in place), it carries no
//! `fireparq.descriptor` (so `build` and `recovery` refuse it, as this crate
//! refuses a table that has one), and it says what it is and where it comes
//! from in its own properties: the table and tier, and the chain, block
//! family and Delta table id of the lake it was derived from.
//!
//! Everything a run decides from is in the table's log and is read from the
//! one snapshot its handle holds:
//!
//! - **[`Progress`]**: four `txn` records, the decoder version `V` of the
//!   current region, the head block `H`, the low date `L` and the first
//!   source block of the range `L` was derived from. Every commit writes all
//!   four, so each is found in the newest commit of the log.
//! - **the files of a date** ([`Table::files`], [`Table::date_files`]): their
//!   rows and block range from `add.stats`, and the two tags derive puts on
//!   every file, its [`FileKind`] and its decoder version. The tags survive
//!   checkpoints and are read through delta-rs's deprecated `add_action()`,
//!   the only accessor of them.
//!
//! That is why a run needs no owner record: what a commit is built on and
//! what it claims are the same snapshot ([`crate::commit`]).
//!
//! The log goes through the store's own client (on S3 one that sends every
//! write once, because a commit must never be resent) and the data files
//! through a client that retries (their names are unique), as in the
//! reference job.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use chrono::NaiveDate;
use deltalake_core::kernel::transaction::CommitProperties;
use deltalake_core::kernel::{LogicalFileView, Metadata, MetadataExt as _, Remove, Transaction};
use deltalake_core::logstore::{LogStoreRef, ObjectStoreRef};
use deltalake_core::operations::create::CreateBuilder;
use deltalake_core::protocol::SaveMode;
use deltalake_core::{DeltaTable, DeltaTableError, TableProperty};
use firehose_parquet::delta::store::DeltaStore;
use firehose_parquet::delta::{DESCRIPTOR_PROPERTY, MIN_READER_VERSION, MIN_WRITER_VERSION};
use object_store::path::Path as ObjectPath;
use object_store::prefix::PrefixStore;
use object_store::ObjectStoreExt as _;
use serde_json::Value;

use crate::source::{date32, from_date32, parse_date, Pinned, BLOCK_NUM};
use crate::tables::{partition_shape, shape_of, ColumnShape, TableSpec, PARTITION_COLUMN};

/// Table property: the derived table's name. A table without it was not
/// created by `fireparq derive`.
pub const TABLE_PROPERTY: &str = "fireparq.derive.table";

/// Table property: the tier the table belongs to (`core`).
pub const TIER_PROPERTY: &str = "fireparq.derive.tier";

/// Table property: the chain of the lake the table is derived from (the
/// lake's `fireparq.chain`).
pub const SOURCE_CHAIN_PROPERTY: &str = "fireparq.derive.sourceChain";

/// Table property: the block family of that lake (its `fireparq.blockType`).
pub const SOURCE_BLOCK_TYPE_PROPERTY: &str = "fireparq.derive.sourceBlockType";

/// Table property: the Delta table id (`metaData.id`) of that lake's
/// `blocks` table. It survives a rebind or a rename of the lake and changes
/// when the lake is rebuilt.
pub const SOURCE_TABLE_ID_PROPERTY: &str = "fireparq.derive.sourceTableId";

/// Table property that tells `fireparq maintenance` never to compact the
/// table (design §9): derive is the only program that adds or removes its
/// data files. A compaction would drop the files' tags, footer keys and
/// Bloom filters. The maintenance job defines the property; this is its
/// name there.
pub const MAINTENANCE_OPTIMIZE_PROPERTY: &str = fireparq_maintenance::OPTIMIZE_PROPERTY;

/// The value of [`MAINTENANCE_OPTIMIZE_PROPERTY`] on every derived table.
pub const MAINTENANCE_OPTIMIZE_OFF: &str = fireparq_maintenance::OPTIMIZE_OFF;

/// The columns with file statistics: the table's
/// `delta.dataSkippingStatsColumns`.
pub const STATS_COLUMNS: [&str; 2] = [BLOCK_NUM, "timestamp"];

/// The Delta properties of a derived table. Not `delta.appendOnly` (delta-rs
/// refuses a data-changing `remove` on an append-only table), not
/// `delta.setTransactionRetentionDuration` (the progress records must never
/// expire), not `delta.targetFileSize` (derive sizes its own files).
pub(crate) const DELTA_PROPERTIES: [(TableProperty, &str); 4] = [
    (TableProperty::CheckpointInterval, "100"),
    (TableProperty::LogRetentionDuration, "interval 7 days"),
    (
        TableProperty::DeletedFileRetentionDuration,
        "interval 7 days",
    ),
    (
        TableProperty::DataSkippingStatsColumns,
        "block_num,timestamp",
    ),
];

/// The `txn` application id of a table's decoder version `V`.
pub const VERSION_APP: &str = "fireparq-derive:version";

/// The `txn` application id of a table's head block `H`.
pub const HEAD_APP: &str = "fireparq-derive:head";

/// The `txn` application id of a table's low date `L`, as a Delta `date`
/// value (days since 1970-01-01).
pub const LOW_APP: &str = "fireparq-derive:low";

/// The `txn` application id of the first source block of the range the low
/// date was derived from: the table covers the source's blocks from it to
/// the head. A source whose low date starts below it gained blocks at its
/// front, which a `refill` derives.
pub const FIRST_APP: &str = "fireparq-derive:first";

/// Tag of every `add`: the decoder version that derived the file's rows.
pub const DECODER_VERSION_TAG: &str = "fireparq.derive.decoderVersion";

/// Tag of every `add`: the file's [`FileKind`].
pub const KIND_TAG: &str = "fireparq.derive.kind";

/// How a file came to be, which is what tells a sealed date from one that
/// still holds incremental pieces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    /// The file is part of a derivation of its whole date in one commit.
    Whole,
    /// An incremental piece: the rows of a block range appended to a date
    /// that was still growing, or a date derived only up to the frontier.
    Append,
}

impl FileKind {
    /// The value of [`KIND_TAG`].
    pub const fn label(self) -> &'static str {
        match self {
            FileKind::Whole => "whole",
            FileKind::Append => "append",
        }
    }

    /// The kind a tag value names.
    pub fn parse(label: &str) -> Option<Self> {
        [FileKind::Whole, FileKind::Append]
            .into_iter()
            .find(|kind| kind.label() == label)
    }
}

impl fmt::Display for FileKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// A table's progress, read from one snapshot of its own log.
///
/// The invariant every commit keeps (design §5): for every source date `d`
/// with `low <= d <= date(head)`, the table holds exactly the rows the
/// version-`version` decoder derives from the source blocks of `d` from
/// `first` up to `head`, each once. Outside that region a date holds an
/// older version or nothing.
///
/// `first` is the first block of the low date's range, which every date
/// above it starts at its own first block: a source whose blocks of the low
/// date now start below `first` gained blocks at its front (the lanes of a
/// parallel backfill committed out of order, a lake rebuilt from an earlier
/// block), and the low date is derived again from them (a `refill`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// `V`: the decoder version of the region.
    pub version: i64,
    /// `H`: the last source block the table is derived up to.
    pub head: i64,
    /// `L`: the oldest date of the region.
    pub low: NaiveDate,
    /// The first source block of the range the low date was derived from:
    /// the table covers the source's blocks `[first, head]`.
    pub first: i64,
}

impl Progress {
    /// The four `txn` records, as every commit carries them.
    pub fn transactions(&self) -> Vec<Transaction> {
        vec![
            Transaction::new(VERSION_APP, self.version),
            Transaction::new(HEAD_APP, self.head),
            Transaction::new(LOW_APP, i64::from(date32(self.low))),
            Transaction::new(FIRST_APP, self.first),
        ]
    }
}

impl fmt::Display for Progress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "version {}, head {}, low {}, first {}",
            self.version, self.head, self.low, self.first
        )
    }
}

/// An active data file of a derived table, as the table's log describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableFile {
    /// The path the log gives it, relative to the table: `date=<day>/<name>`.
    pub path: String,
    /// Its `date` partition value.
    pub date: NaiveDate,
    /// Its bytes.
    pub size: u64,
    /// Its rows (`numRecords`); none when the log does not say, which no
    /// file of derive lacks.
    pub records: Option<u64>,
    /// The lowest `block_num` of its rows (`add.stats`).
    pub first_block: Option<i64>,
    /// The highest `block_num` of its rows.
    pub last_block: Option<i64>,
    /// Its [`KIND_TAG`]; none for a file without the tag or with a value
    /// this release does not know.
    pub kind: Option<FileKind>,
    /// Its [`DECODER_VERSION_TAG`].
    pub decoder_version: Option<i64>,
}

impl TableFile {
    /// The file's block range, when the log has both bounds.
    pub fn blocks(&self) -> Option<(i64, i64)> {
        self.first_block.zip(self.last_block)
    }
}

/// The active files of a snapshot by date, each date's in block order (by
/// first block, last block, then path).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileIndex(BTreeMap<NaiveDate, Vec<TableFile>>);

impl FileIndex {
    /// The index of `files`, the active files of one snapshot.
    pub fn new(files: impl IntoIterator<Item = TableFile>) -> Self {
        let mut dates: BTreeMap<NaiveDate, Vec<TableFile>> = BTreeMap::new();
        for file in files {
            dates.entry(file.date).or_default().push(file);
        }
        for files in dates.values_mut() {
            in_block_order(files);
        }
        Self(dates)
    }

    /// The dates that hold a file, oldest first.
    pub fn dates(&self) -> impl DoubleEndedIterator<Item = NaiveDate> + '_ {
        self.0.keys().copied()
    }

    /// The files of `date`, in block order; empty when it holds none.
    pub fn of(&self, date: NaiveDate) -> &[TableFile] {
        self.0.get(&date).map_or(&[], Vec::as_slice)
    }

    /// Whether `date` holds an incremental piece: a closed date of the
    /// region that does is not sealed yet.
    pub fn has_append(&self, date: NaiveDate) -> bool {
        has_append(self.of(date))
    }

    /// The rows of `date`; none when the log lacks a file's row count.
    pub fn rows(&self, date: NaiveDate) -> Option<u64> {
        rows_of(self.of(date))
    }

    /// The active files of the table.
    pub fn len(&self) -> usize {
        self.0.values().map(Vec::len).sum()
    }

    /// Whether the table holds no file.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Whether one of `files` is an incremental piece.
pub fn has_append(files: &[TableFile]) -> bool {
    files.iter().any(|file| file.kind == Some(FileKind::Append))
}

/// The rows of `files`; none when the log lacks one's row count.
pub fn rows_of(files: &[TableFile]) -> Option<u64> {
    files.iter().map(|file| file.records).sum()
}

/// The order a date's files are listed and compared in.
fn in_block_order(files: &mut [TableFile]) {
    files.sort_by(|a, b| {
        (a.first_block, a.last_block, &a.path).cmp(&(b.first_block, b.last_block, &b.path))
    });
}

/// What a derived table records as its source (design §3.9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceIdentity {
    /// The lake's `fireparq.chain`.
    pub chain: String,
    /// The lake's `fireparq.blockType`.
    pub block_type: String,
    /// The Delta table id of the lake's `blocks` table.
    pub table_id: String,
}

impl SourceIdentity {
    /// The identity of the source a round pinned.
    pub fn of(pinned: &Pinned) -> Self {
        Self {
            chain: pinned.chain.clone(),
            block_type: pinned.block_type.clone(),
            table_id: pinned.table_id.clone(),
        }
    }
}

/// How the source of a run differs from the one a table was derived from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceMismatch {
    /// Another chain: the table is refused.
    Chain { recorded: String, found: String },
    /// Another block family: the table is refused.
    BlockType { recorded: String, found: String },
    /// The same chain and family, but the lake's `blocks` table is another
    /// Delta table: the lake was rebuilt. Refused (`source_changed`) unless
    /// the run was told to adopt the new source.
    TableId { recorded: String, found: String },
}

impl SourceMismatch {
    /// Whether `--adopt-source` accepts the difference: only a recreated
    /// `blocks` table of the same chain and family.
    pub fn adoptable(&self) -> bool {
        matches!(self, SourceMismatch::TableId { .. })
    }
}

impl fmt::Display for SourceMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceMismatch::Chain { recorded, found } => write!(
                f,
                "the table was derived from a lake of chain `{recorded}` \
                 (`{SOURCE_CHAIN_PROPERTY}`) and the source is a lake of `{found}`: give \
                 `--source` the lake the table was derived from, or `--output` a root of its own"
            ),
            SourceMismatch::BlockType { recorded, found } => write!(
                f,
                "the table was derived from a `{recorded}` lake \
                 (`{SOURCE_BLOCK_TYPE_PROPERTY}`) and the source is a `{found}` lake: give \
                 `--source` the lake the table was derived from, or `--output` a root of its own"
            ),
            SourceMismatch::TableId { recorded, found } => write!(
                f,
                "the source's `blocks` table is another Delta table (id {found}) than the one \
                 the table was derived from (id {recorded}, `{SOURCE_TABLE_ID_PROPERTY}`): the \
                 lake was rebuilt, or `--source` names another lake of the same chain. \
                 `--adopt-source` accepts it for a table whose head block the new lake holds; \
                 a table that holds nothing yet adopts it without being told to"
            ),
        }
    }
}

/// Why a table at the output root is not one this run may write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// It has `fireparq.descriptor`: a table of `fireparq build`.
    Descriptor,
    /// It has no [`TABLE_PROPERTY`]: derive did not create it.
    NotDerived,
    /// It says it is another derived table.
    OtherTable { found: String },
    /// Its Delta protocol is not reader 1 / writer 2 without table features.
    Protocol {
        reader: i32,
        writer: i32,
        features: bool,
    },
    /// It is not partitioned by `date` alone.
    Partition { found: Vec<String> },
    /// Its last column is not the partition column `date date NOT NULL`.
    PartitionColumn { found: Option<ColumnShape> },
    /// Its data columns are not this release's: name, Delta type and
    /// nullability, in order.
    Shape {
        expected: Vec<ColumnShape>,
        found: Vec<ColumnShape>,
    },
    /// It lacks a property every derived table is created with.
    Property { missing: &'static str },
    /// Its progress records are not the four every derive commit writes, or
    /// hold a value that is none.
    Progress {
        version: Option<i64>,
        head: Option<i64>,
        low: Option<i64>,
        first: Option<i64>,
    },
    /// The `date` partition value of a file is not a `YYYY-MM-DD` date.
    File { path: String },
}

impl Refusal {
    /// The refusal's stable name, for an output line and an alert.
    pub fn rule(&self) -> &'static str {
        match self {
            Refusal::Descriptor => "descriptor",
            Refusal::NotDerived => "not_derived",
            Refusal::OtherTable { .. } => "other_table",
            Refusal::Protocol { .. } => "protocol",
            Refusal::Partition { .. } | Refusal::PartitionColumn { .. } => "partition",
            Refusal::Shape { .. } => "shape",
            Refusal::Property { .. } => "property",
            Refusal::Progress { .. } => "progress",
            Refusal::File { .. } => "file",
        }
    }
}

/// `a long NOT NULL, b string`.
fn shapes(columns: &[ColumnShape]) -> String {
    let columns: Vec<String> = columns.iter().map(ToString::to_string).collect();
    columns.join(", ")
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::Descriptor => write!(
                f,
                "it has the `{DESCRIPTOR_PROPERTY}` property: it is a table `fireparq build` \
                 writes, not a derived table. Give `--output` a root of derived tables only, \
                 apart from the raw lake"
            ),
            Refusal::NotDerived => write!(
                f,
                "it has no `{TABLE_PROPERTY}` property: `fireparq derive` did not create it. \
                 Give `--output` a root of its own, or move the table away"
            ),
            Refusal::OtherTable { found } => write!(
                f,
                "it says it is the derived table `{found}` (`{TABLE_PROPERTY}`): its directory \
                 was copied or renamed. A derived table is derived again under its new name, \
                 not moved"
            ),
            Refusal::Protocol {
                reader,
                writer,
                features,
            } => write!(
                f,
                "its Delta protocol is reader {reader} / writer {writer}{}; derive writes \
                 reader {MIN_READER_VERSION} / writer {MIN_WRITER_VERSION} without table \
                 features: another writer changed the table",
                if *features {
                    " with table features"
                } else {
                    ""
                }
            ),
            Refusal::Partition { found } => write!(
                f,
                "it is partitioned by {found:?}, not by [\"{PARTITION_COLUMN}\"]: `fireparq \
                 derive` did not create it this way"
            ),
            Refusal::PartitionColumn { found } => {
                write!(
                    f,
                    "its last column must be the partition column `{}`; ",
                    partition_shape()
                )?;
                match found {
                    Some(found) => write!(f, "it is `{found}`"),
                    None => write!(f, "it has no column"),
                }
            }
            Refusal::Shape { expected, found } => write!(
                f,
                "its columns are not the columns this release derives (name, type and \
                 nullability, in order). The table has: {}. This release derives: {}. A release \
                 that changes a derived table's columns cannot write the older table: derive \
                 into a new output root, or run the release that wrote it",
                shapes(found),
                shapes(expected)
            ),
            Refusal::Property { missing } => write!(
                f,
                "it has no `{missing}` property, which every derived table is created with"
            ),
            Refusal::Progress {
                version,
                head,
                low,
                first,
            } => write!(
                f,
                "its progress is not one `fireparq derive` writes: `{VERSION_APP}` is \
                 {version:?}, `{HEAD_APP}` is {head:?}, `{LOW_APP}` is {low:?} and \
                 `{FIRST_APP}` is {first:?}, and every commit records all four, the low one \
                 as days since 1970-01-01. Another writer committed to the table"
            ),
            Refusal::File { path } => write!(
                f,
                "the log entry of `{path}` has no `{PARTITION_COLUMN}` partition value \
                 (`YYYY-MM-DD`): `fireparq derive` did not write the file"
            ),
        }
    }
}

/// Why a table could not be opened, created or read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableError {
    /// The table is not one this run may write. It does not clear by running
    /// again.
    Refused { table: String, refusal: Refusal },
    /// A request failed, or delta-rs could not read the log.
    Failed {
        table: String,
        /// What was being done, as in "loading its log".
        action: String,
        /// The error's own text.
        message: String,
    },
}

impl TableError {
    fn refused(table: &str, refusal: Refusal) -> Self {
        TableError::Refused {
            table: table.to_owned(),
            refusal,
        }
    }

    pub(crate) fn failed(table: &str, action: impl Into<String>, error: impl fmt::Display) -> Self {
        TableError::Failed {
            table: table.to_owned(),
            action: action.into(),
            message: format!("{error:#}"),
        }
    }

    /// Why the table is refused, when that is the error: what a `refused`
    /// line reports.
    pub fn refusal(&self) -> Option<&Refusal> {
        match self {
            TableError::Refused { refusal, .. } => Some(refusal),
            TableError::Failed { .. } => None,
        }
    }
}

impl fmt::Display for TableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableError::Refused { table, refusal } => {
                write!(f, "the output's `{table}` table is refused: {refusal}")
            }
            TableError::Failed {
                table,
                action,
                message,
            } => write!(
                f,
                "the output's `{table}` table: {action} failed: {message}"
            ),
        }
    }
}

impl std::error::Error for TableError {}

/// The output root: where the derived tables' logs and data files are.
#[derive(Clone)]
pub struct Output {
    /// The tables' Delta logs. On S3 through the log client, which sends
    /// every write once.
    logs: DeltaStore,
    /// On S3: the client the data files go through, which retries, and the
    /// root's prefix in the bucket. None on disk, where a table's files go
    /// through the table's own store.
    data: Option<(ObjectStoreRef, String)>,
}

impl Output {
    /// The root whose logs are in `logs`. `data` is, for a root in a bucket,
    /// a client of the bucket for data files (`s3_data_client`) and the
    /// root's prefix in it. Nothing is requested.
    pub fn new(logs: DeltaStore, data: Option<(ObjectStoreRef, String)>) -> Self {
        Self { logs, data }
    }

    /// Where `table`'s data files are written and deleted: on S3 the retried
    /// data client under `<prefix>/<table>`, on disk `own`, the table's own
    /// store (`DeltaTable::object_store`). Paths in it are relative to the
    /// table, as the log names a file.
    pub fn data_store(&self, table: &str, own: ObjectStoreRef) -> ObjectStoreRef {
        match &self.data {
            Some((data, prefix)) => {
                let path: ObjectPath = prefix
                    .split('/')
                    .chain(table.split('/'))
                    .filter(|part| !part.is_empty())
                    .collect();
                Arc::new(PrefixStore::new(Arc::clone(data), path))
            }
            None => own,
        }
    }

    fn log_store(&self, table: &str) -> Result<LogStoreRef, TableError> {
        self.logs
            .log_store(table)
            .map_err(|error| TableError::failed(table, "opening its log", error))
    }

    fn table(&self, spec: &TableSpec, delta: DeltaTable) -> Result<Table, TableError> {
        validate(spec, &delta)?;
        let data = self.data_store(spec.name, delta.object_store());
        Ok(Table {
            spec: *spec,
            delta,
            data,
        })
    }

    /// Loads the table at `log_store`, which exists, and validates it.
    async fn load(&self, spec: &TableSpec, log_store: LogStoreRef) -> Result<Table, TableError> {
        let mut delta = DeltaTable::new(log_store);
        delta
            .load()
            .await
            .map_err(|error| TableError::failed(spec.name, "loading its log", error))?;
        self.table(spec, delta)
    }

    /// The table of `spec` at its latest version, validated; none when it
    /// has no Delta log yet.
    ///
    /// A table that is there and is not this release's `spec` is refused
    /// ([`TableError::Refused`]): one of `fireparq build`, one derive did not
    /// create, another derived table, another protocol or partitioning, or
    /// other columns.
    pub async fn open(&self, spec: &TableSpec) -> Result<Option<Table>, TableError> {
        let log_store = self.log_store(spec.name)?;
        // Probed first: loading a table that is not there makes the kernel
        // log an error of its own. A listing that fails is not an absence.
        let exists = log_store
            .is_delta_table_location()
            .await
            .map_err(|error| TableError::failed(spec.name, "listing its log", error))?;
        if !exists {
            return Ok(None);
        }
        self.load(spec, log_store).await.map(Some)
    }

    /// Creates the table of `spec`, empty, as derived from `source`, and
    /// returns it; or, when another run created it first, that table.
    ///
    /// A creation that fails for any reason is answered by looking whether a
    /// table is there now: a lost race has two error shapes in delta-rs (the
    /// existence check before the commit, or the commit of version 0), and
    /// neither says "someone else created it". The table found is validated
    /// like any other; its source is the caller's to compare
    /// ([`Table::source_mismatch`]).
    pub async fn create(
        &self,
        spec: &TableSpec,
        source: &SourceIdentity,
    ) -> Result<Table, TableError> {
        let log_store = self.log_store(spec.name)?;
        let identity = [
            (TABLE_PROPERTY, spec.name),
            (TIER_PROPERTY, spec.tier.label()),
            (SOURCE_CHAIN_PROPERTY, source.chain.as_str()),
            (SOURCE_BLOCK_TYPE_PROPERTY, source.block_type.as_str()),
            (SOURCE_TABLE_ID_PROPERTY, source.table_id.as_str()),
            (MAINTENANCE_OPTIMIZE_PROPERTY, MAINTENANCE_OPTIMIZE_OFF),
        ];
        let mut builder = CreateBuilder::new()
            .with_log_store(log_store.clone())
            .with_table_name(spec.name)
            .with_columns(spec.delta_fields())
            .with_partition_columns([PARTITION_COLUMN])
            .with_save_mode(SaveMode::ErrorIfExists)
            .with_commit_properties(one_attempt())
            // The `fireparq.*` keys are not Delta properties.
            .with_raise_if_key_not_exists(false)
            .with_configuration(
                identity
                    .into_iter()
                    .map(|(key, value)| (key, Some(value.to_owned()))),
            );
        for (property, value) in DELTA_PROPERTIES {
            builder = builder.with_configuration_property(property, Some(value));
        }
        let created = match builder.await {
            Ok(delta) => return self.table(spec, delta),
            Err(error) => error,
        };
        let exists = log_store.is_delta_table_location().await;
        match exists {
            Ok(true) => self.load(spec, log_store).await,
            Ok(false) => Err(TableError::failed(spec.name, "creating it", created)),
            Err(probe) => Err(TableError::failed(
                spec.name,
                "creating it",
                format!("{created}; and looking for a table another run created failed: {probe}"),
            )),
        }
    }
}

/// One attempt, no post-commit hook: the properties of every commit to a
/// derived table.
pub(crate) fn one_attempt() -> CommitProperties {
    CommitProperties::default()
        .with_max_retries(0)
        .with_create_checkpoint(false)
        .with_cleanup_expired_logs(Some(false))
}

/// Open-time validation (design §4.2): identity, protocol, partitioning and
/// the shape of the columns. The identity comes first, because what the
/// table is decides how the rest is to be read.
fn validate(spec: &TableSpec, delta: &DeltaTable) -> Result<(), TableError> {
    let refused = |refusal: Refusal| Err(TableError::refused(spec.name, refusal));
    let snapshot = delta
        .snapshot()
        .map_err(|error| TableError::failed(spec.name, "reading its snapshot", error))?;
    let metadata = snapshot.metadata();
    let configuration = metadata.configuration();
    if configuration.contains_key(DESCRIPTOR_PROPERTY) {
        return refused(Refusal::Descriptor);
    }
    match configuration.get(TABLE_PROPERTY) {
        None => return refused(Refusal::NotDerived),
        Some(found) if found != spec.name => {
            return refused(Refusal::OtherTable {
                found: found.clone(),
            })
        }
        Some(_) => {}
    }
    let protocol = snapshot.protocol();
    let (reader, writer) = (protocol.min_reader_version(), protocol.min_writer_version());
    let features = protocol.reader_features().is_some() || protocol.writer_features().is_some();
    if (reader, writer) != (MIN_READER_VERSION, MIN_WRITER_VERSION) || features {
        return refused(Refusal::Protocol {
            reader,
            writer,
            features,
        });
    }
    let partitions = metadata.partition_columns();
    if partitions.len() != 1 || partitions[0] != PARTITION_COLUMN {
        return refused(Refusal::Partition {
            found: partitions.to_vec(),
        });
    }
    let schema = snapshot.schema();
    let mut columns = shape_of(schema.fields());
    let last = columns.pop();
    if last.as_ref() != Some(&partition_shape()) {
        return refused(Refusal::PartitionColumn { found: last });
    }
    let expected = spec.shape();
    if columns != expected {
        return refused(Refusal::Shape {
            expected,
            found: columns,
        });
    }
    Ok(())
}

/// A derived table at the version its handle holds: the version the run
/// read, or the one its own last commit made.
pub struct Table {
    spec: TableSpec,
    delta: DeltaTable,
    data: ObjectStoreRef,
}

impl Table {
    /// The table's specification in this release.
    pub fn spec(&self) -> &TableSpec {
        &self.spec
    }

    /// The table's name.
    pub fn name(&self) -> &'static str {
        self.spec.name
    }

    /// The Delta version of the handle's snapshot (a loaded table always has
    /// one).
    pub fn version(&self) -> u64 {
        self.delta.version().unwrap_or_default()
    }

    /// The delta-rs handle, for reads.
    pub fn delta(&self) -> &DeltaTable {
        &self.delta
    }

    /// The delta-rs handle, for the commit function to move.
    pub(crate) fn delta_mut(&mut self) -> &mut DeltaTable {
        &mut self.delta
    }

    /// Where the table's data files are written and deleted, relative to the
    /// table: never through the log's client on S3.
    pub fn data_store(&self) -> ObjectStoreRef {
        Arc::clone(&self.data)
    }

    fn failed(&self, action: &str, error: DeltaTableError) -> TableError {
        TableError::failed(self.spec.name, action, error)
    }

    fn refused(&self, refusal: Refusal) -> TableError {
        TableError::refused(self.spec.name, refusal)
    }

    /// Brings the handle to the table's latest version: what another run, or
    /// the maintenance job, committed since it was loaded.
    pub async fn refresh(&mut self) -> Result<(), TableError> {
        self.delta
            .update_state()
            .await
            .map_err(|error| TableError::failed(self.spec.name, "refreshing its log", error))
    }

    /// The commits a reader replays on top of the table's last checkpoint,
    /// up to the handle's version: that version less the one
    /// `_delta_log/_last_checkpoint` names, or every commit when the table
    /// has no checkpoint yet. None when the hint cannot be read: this is a
    /// number for a run's report, never a reason to fail.
    pub async fn log_tail_commits(&self) -> Option<u64> {
        let hint = ObjectPath::from("_delta_log/_last_checkpoint");
        let store = self.delta.log_store().object_store(None);
        let checkpoint = match store.get(&hint).await {
            Ok(found) => {
                let bytes = found.bytes().await.ok()?;
                let hint: Value = serde_json::from_slice(&bytes).ok()?;
                Some(hint.get("version")?.as_u64()?)
            }
            Err(object_store::Error::NotFound { .. }) => None,
            Err(_) => return None,
        };
        Some(match checkpoint {
            Some(checkpoint) => self.version().saturating_sub(checkpoint),
            None => self.version() + 1,
        })
    }

    /// The table's progress in the handle's snapshot; none for a table that
    /// was created and never committed to.
    ///
    /// The four records come from the one snapshot. A table with only some
    /// of them, or with a low value that is no date, is refused: no commit
    /// of derive leaves it so.
    pub async fn progress(&self) -> Result<Option<Progress>, TableError> {
        let snapshot = self
            .delta
            .snapshot()
            .map_err(|error| self.failed("reading its snapshot", error))?;
        let log_store = self.delta.log_store();
        let mut found = [None; 4];
        for (at, app) in [VERSION_APP, HEAD_APP, LOW_APP, FIRST_APP]
            .into_iter()
            .enumerate()
        {
            found[at] = snapshot
                .transaction_version(log_store.as_ref(), app)
                .await
                .map_err(|error| self.failed("reading its progress", error))?;
        }
        let [version, head, low, first] = found;
        let partial = || {
            self.refused(Refusal::Progress {
                version,
                head,
                low,
                first,
            })
        };
        match (version, head, low, first) {
            (None, None, None, None) => Ok(None),
            (Some(version), Some(head), Some(days), Some(first)) => {
                let low = i32::try_from(days)
                    .ok()
                    .and_then(from_date32)
                    .ok_or_else(partial)?;
                Ok(Some(Progress {
                    version,
                    head,
                    low,
                    first,
                }))
            }
            _ => Err(partial()),
        }
    }

    /// The source the table records it was derived from.
    pub fn source(&self) -> Result<SourceIdentity, TableError> {
        let metadata = self.metadata()?;
        let property = |name: &'static str| {
            metadata
                .configuration()
                .get(name)
                .cloned()
                .ok_or_else(|| self.refused(Refusal::Property { missing: name }))
        };
        Ok(SourceIdentity {
            chain: property(SOURCE_CHAIN_PROPERTY)?,
            block_type: property(SOURCE_BLOCK_TYPE_PROPERTY)?,
            table_id: property(SOURCE_TABLE_ID_PROPERTY)?,
        })
    }

    /// How the source a round pinned differs from the one the table was
    /// derived from (design §3.9); none when it is the same lake. The chain
    /// is compared first, then the family, then the id of `blocks`.
    pub fn source_mismatch(&self, pinned: &Pinned) -> Result<Option<SourceMismatch>, TableError> {
        let recorded = self.source()?;
        let differs = |recorded: String, found: &str| (recorded != found).then_some(recorded);
        let found = |found: &str| found.to_owned();
        Ok(
            if let Some(recorded) = differs(recorded.chain, &pinned.chain) {
                Some(SourceMismatch::Chain {
                    recorded,
                    found: found(&pinned.chain),
                })
            } else if let Some(recorded) = differs(recorded.block_type, &pinned.block_type) {
                Some(SourceMismatch::BlockType {
                    recorded,
                    found: found(&pinned.block_type),
                })
            } else {
                differs(recorded.table_id, &pinned.table_id).map(|recorded| {
                    SourceMismatch::TableId {
                        recorded,
                        found: found(&pinned.table_id),
                    }
                })
            },
        )
    }

    /// The table's metadata with the property `key` set to `value` and
    /// nothing else changed: what an `adopt` commit writes.
    pub(crate) fn metadata_with(&self, key: &str, value: &str) -> Result<Metadata, TableError> {
        self.metadata()?
            .clone()
            .add_config_key(key.to_owned(), value.to_owned())
            .map_err(|error| TableError::failed(self.spec.name, "rewriting its metadata", error))
    }

    fn metadata(&self) -> Result<&Metadata, TableError> {
        Ok(self
            .delta
            .snapshot()
            .map_err(|error| self.failed("reading its snapshot", error))?
            .metadata())
    }

    /// The table's active files by date, as the handle's snapshot lists
    /// them. Never a directory listing: a date's directory also holds the
    /// files a replace removed.
    pub fn files(&self) -> Result<FileIndex, TableError> {
        let mut files = Vec::new();
        self.each_file(None, |file, _| files.push(file))?;
        Ok(FileIndex::new(files))
    }

    /// The active files of `date`, in block order.
    pub fn date_files(&self, date: NaiveDate) -> Result<Vec<TableFile>, TableError> {
        Ok(self
            .date_removes(date)?
            .into_iter()
            .map(|(file, _)| file)
            .collect())
    }

    /// The active files of `date` in block order, each with the `remove`
    /// that takes it out of the table: a data-changing one, with the time of
    /// this call as its deletion time (which is what a VACUUM's retention is
    /// counted from).
    ///
    /// The list is of the handle's snapshot and of no other: delta-rs
    /// accepts a `remove` of a file that is no longer active without a word,
    /// and the date would then hold its rows twice.
    pub(crate) fn date_removes(
        &self,
        date: NaiveDate,
    ) -> Result<Vec<(TableFile, Remove)>, TableError> {
        let mut files = Vec::new();
        self.each_file(Some(date), |file, view| {
            files.push((file, view.remove_action(true)));
        })?;
        files.sort_by(|(a, _), (b, _)| {
            (a.first_block, a.last_block, &a.path).cmp(&(b.first_block, b.last_block, &b.path))
        });
        Ok(files)
    }

    /// The paths of every active file, as the snapshot gives them.
    pub(crate) fn active_paths(&self) -> Result<HashSet<String>, TableError> {
        let snapshot = self
            .delta
            .snapshot()
            .map_err(|error| self.failed("reading its snapshot", error))?;
        Ok(snapshot
            .log_data()
            .iter()
            .map(|file| file.path().to_string())
            .collect())
    }

    /// Calls `f` with every active file, of `date` alone when one is given.
    fn each_file(
        &self,
        date: Option<NaiveDate>,
        mut f: impl FnMut(TableFile, &LogicalFileView),
    ) -> Result<(), TableError> {
        let snapshot = self
            .delta
            .snapshot()
            .map_err(|error| self.failed("reading its snapshot", error))?;
        for view in snapshot.log_data().iter() {
            let path = view.path().to_string();
            let partition = view
                .partition_values_map()
                .get(PARTITION_COLUMN)
                .cloned()
                .flatten();
            let Some(file_date) = partition.as_deref().and_then(parse_date) else {
                return Err(self.refused(Refusal::File { path }));
            };
            if date.is_some_and(|date| date != file_date) {
                continue;
            }
            let stats: Value = view
                .stats()
                .and_then(|stats| serde_json::from_str(&stats).ok())
                .unwrap_or(Value::Null);
            let bound = |kind: &str| stats.get(kind)?.get(BLOCK_NUM)?.as_i64();
            // The deprecated conversion is the only one that carries the tags.
            #[allow(deprecated)]
            let tags = view.add_action().tags.unwrap_or_default();
            let tag = |name: &str| tags.get(name).cloned().flatten();
            let file = TableFile {
                date: file_date,
                size: u64::try_from(view.size()).unwrap_or(0),
                records: stats.get("numRecords").and_then(Value::as_u64),
                first_block: bound("minValues"),
                last_block: bound("maxValues"),
                kind: tag(KIND_TAG).as_deref().and_then(FileKind::parse),
                decoder_version: tag(DECODER_VERSION_TAG).and_then(|version| version.parse().ok()),
                path,
            };
            f(file, &view);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
