//! Pin the seven Delta logs and merge their ordered streams one block at a time.
//! Solo votes and skipped slots make both transaction and slot numbers sparse.
use super::{replay, Job, RawBlock};
use crate::{
    source::{self, SourceFile},
    Config, Settings,
};
use anyhow::{bail, ensure, Context, Result};
use deltalake_core::arrow::{array::*, datatypes::DataType};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::async_reader::{
    ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder,
};
use firehose_parquet::{
    delta::{self, open_table, store::DeltaStore, DeltaIdentity},
    ingest::verify_solana_v1,
};
use fireparq_maintenance::compact::StoreReader;
use futures::TryStreamExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;

struct Table {
    store: ObjectStoreRef,
    files: Vec<SourceFile>,
}
pub(super) struct Pin {
    source: DeltaStore,
    tables: BTreeMap<String, Table>,
    pub first: i64,
    pub last: i64,
    pub provenance: Value,
}

fn pin_files(files: &mut Vec<SourceFile>, name: &str, first: i64, last: i64) -> Result<()> {
    // A child compaction can straddle the pinned blocks frontier. Check the
    // entire retained set before a row past the frontier can hide an overlap.
    files.retain(|file| file.first_block <= last);
    source::check_writer_order(name, None, files)?;
    for file in files {
        ensure!(
            file.rows.is_some() && file.first_block >= first,
            "unverified range or row count in {name}"
        );
    }
    Ok(())
}

// Finalized history must be immutable. A new Delta version can be a pure
// compaction or a writer append. The same block ID cannot by itself rule
// out a repair to an older instruction or token balance.
fn check_changes(entry: &[u8], through: i64) -> Result<()> {
    for line in entry
        .split(|b| *b == b'\n')
        .filter(|s| !s.iter().all(u8::is_ascii_whitespace))
    {
        let action: Value = serde_json::from_slice(line)?;
        if let Some(remove) = action.get("remove") {
            ensure!(
                remove["dataChange"] == false,
                "Raw data removed, rebuild affected outputs from Raw"
            );
        }
        if let Some(add) = action.get("add") {
            if add["dataChange"] != false {
                let stats: Value = serde_json::from_str(
                    add["stats"].as_str().context("missing append statistics")?,
                )?;
                ensure!(
                    stats["minValues"]["block_num"]
                        .as_i64()
                        .is_some_and(|n| n > through),
                    "Raw history changed at or before slot {through}, rebuild affected outputs from Raw"
                );
            }
        }
    }
    Ok(())
}

impl Pin {
    pub async fn check_versions(&self, prior: &Value, through: i64) -> Result<()> {
        for (name, table) in self.provenance["tables"]
            .as_object()
            .context("missing table pins")?
        {
            let old = &prior["tables"][name];
            let start = old["version"]
                .as_u64()
                .context("missing pinned Raw version")?;
            let end = table["version"].as_u64().context("missing Raw version")?;
            ensure!(
                old["id"] == table["id"] && start <= end,
                "Raw {name} replaced or rewound at {}",
                self.first
            );
            if start < end {
                let log = self.source.log_store(name)?;
                for version in start + 1..=end {
                    let commit = log.read_commit_entry(version).await?.with_context(|| {
                        format!("missing Raw {name} commit {version}, rebuild affected outputs from Raw")
                    })?;
                    check_changes(&commit, through)
                        .with_context(|| format!("checking Raw {name} commit {version}"))?;
                }
            }
        }
        Ok(())
    }

    pub async fn open(config: &Config, settings: &Settings, job: &Job) -> Result<Self> {
        let mut tables = BTreeMap::new();
        let mut versions = BTreeMap::new();
        let mut binding = None;
        let mut first = 0;
        let mut last = 0;
        ensure!(job.inventory.len() == 7, "missing Solana Raw v1 inventory");
        // blocks is committed last. Never mix a child beyond the pinned frontier
        // into a snapshot, even when the source advances between opens.
        for name in std::iter::once("blocks").chain(
            job.inventory
                .keys()
                .map(String::as_str)
                .filter(|n| *n != "blocks"),
        ) {
            let table = open_table(config.source_store.log_store(name)?)
                .await
                .with_context(|| format!("opening Solana Raw {name}"))?;
            let snapshot = table.snapshot()?;
            let expected = job.columns.get(name).context("missing Raw v1 schema")?;
            ensure!(
                snapshot
                    .log_data()
                    .iter()
                    .all(|f| f.deletion_vector_descriptor().is_none()),
                "unsupported deletion vectors in {name}"
            );
            let metadata = snapshot.metadata();
            let props = metadata.configuration();
            let descriptor = props
                .get(delta::DESCRIPTOR_PROPERTY)
                .context("missing Raw descriptor")?;
            let identity = DeltaIdentity {
                descriptor: descriptor.clone(),
                chain: "solana-mainnet-beta".into(),
                block_type: "solana".into(),
                lane: None,
            };
            delta::commit::validate(&table, name, Some(expected), &identity.configuration())?;
            let mut files = source::files_of(&table, name, None)?;
            source::in_block_order(&mut files);
            if name == "blocks" {
                first = files.first().context("empty Raw blocks table")?.first_block;
                last = files.last().unwrap().last_block;
                verify_solana_v1(
                    descriptor,
                    &config.source.to_string(),
                    &settings.aws,
                    first.try_into()?,
                    &job.inventory,
                )?;
                binding = Some(descriptor.clone());
            }
            ensure!(
                binding.as_ref() == Some(descriptor),
                "mixed Raw input descriptors in {name}"
            );
            versions.insert(
                name.to_owned(),
                json!({"id":metadata.id(),"version":snapshot.version()}),
            );
            pin_files(&mut files, name, first, last)?;
            tables.insert(
                name.to_owned(),
                Table {
                    store: table.object_store(),
                    files,
                },
            );
        }
        Ok(Self {
            source: config.source_store.clone(),
            first,
            last,
            tables,
            provenance: json!({"descriptor":binding,"first":first,"last":last,"tables":versions}),
        })
    }

    // Re-read the checkpoint block on an advancing pin. Keep crossing files
    // whole for row-count checks, including compactions spanning the boundary.
    pub async fn reader_from(&self, first: i64) -> Result<Reader<'_>> {
        ensure!(
            (self.first..=self.last).contains(&first),
            "checkpoint outside Raw range"
        );
        let mut reader = self.reader();
        if first != self.first {
            reader.first = first;
            for stream in reader.streams.values_mut() {
                stream.file = stream
                    .table
                    .files
                    .partition_point(|file| file.last_block < first);
                while stream.peek().await?.is_some_and(|n| n < first) {
                    stream.pos += 1;
                }
            }
        }
        Ok(reader)
    }

    pub fn reader(&self) -> Reader<'_> {
        Reader {
            streams: self
                .tables
                .iter()
                .map(|(n, t)| (n.as_str(), Stream::new(t)))
                .collect(),
            previous: None,
            first: self.first,
            last: self.last,
        }
    }
}

struct Stream<'a> {
    table: &'a Table,
    file: usize,
    current: Option<ParquetRecordBatchStream<StoreReader>>,
    batch: Option<RecordBatch>,
    pos: usize,
    count: u64,
}

impl<'a> Stream<'a> {
    fn new(table: &'a Table) -> Self {
        Self {
            table,
            file: 0,
            current: None,
            batch: None,
            pos: 0,
            count: 0,
        }
    }
    async fn peek(&mut self) -> Result<Option<i64>> {
        loop {
            let Some(file) = self.table.files.get(self.file) else {
                return Ok(None);
            };
            if let Some(batch) = &self.batch {
                if self.pos < batch.num_rows() {
                    let nums = batch
                        .column_by_name("block_num")
                        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                        .context("missing block_num")?;
                    let n = nums.value(self.pos);
                    ensure!(
                        !nums.is_null(self.pos)
                            && (file.first_block..=file.last_block).contains(&n),
                        "invalid block_num bounds"
                    );
                    return Ok(Some(n));
                }
            }
            if self.current.is_none() {
                let object =
                    StoreReader::new(self.table.store.clone(), file.location().clone(), file.size);
                let builder = ParquetRecordBatchStreamBuilder::new(object).await?;
                self.current = Some(builder.with_batch_size(2048).build()?);
            }
            self.batch = self.current.as_mut().unwrap().try_next().await?;
            self.pos = 0;
            if let Some(b) = &self.batch {
                self.count += b.num_rows() as u64;
            } else {
                ensure!(Some(self.count) == file.rows, "incomplete Raw file");
                self.count = 0;
                self.current = None;
                self.file += 1;
            }
        }
    }
    fn date(&self) -> chrono::NaiveDate {
        self.table.files[self.file].date
    }
    fn take(&mut self) -> Result<Value> {
        let batch = self.batch.as_ref().context("no Raw row")?;
        let mut row = serde_json::Map::new();
        for (col, array) in batch.schema().fields().iter().zip(batch.columns()) {
            row.insert(col.name().clone(), value(array, self.pos)?);
        }
        self.pos += 1;
        Ok(Value::Object(row))
    }
}

// In-memory typed scalars only. Do not route u64 amounts through f64 or text.
fn value(array: &ArrayRef, i: usize) -> Result<Value> {
    if array.is_null(i) {
        return Ok(Value::Null);
    }
    macro_rules! get {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .context("bad Raw array")?
                .value(i)
        };
    }
    Ok(match array.data_type() {
        DataType::Int64 => get!(Int64Array).into(),
        DataType::Int32 => get!(Int32Array).into(),
        DataType::Int16 => get!(Int16Array).into(),
        DataType::Boolean => get!(BooleanArray).into(),
        DataType::Timestamp(deltalake_core::arrow::datatypes::TimeUnit::Microsecond, _) => {
            get!(TimestampMicrosecondArray).into()
        }
        DataType::Decimal128(20, 0) => u64::try_from(get!(Decimal128Array))?.into(),
        DataType::Float64 => Value::Number(
            serde_json::Number::from_f64(get!(Float64Array)).context("invalid float")?,
        ),
        DataType::Utf8 => get!(StringArray).into(),
        DataType::Binary => {
            Value::Array(get!(BinaryArray).iter().copied().map(Value::from).collect())
        }
        DataType::List(_) => {
            let items = get!(ListArray);
            Value::Array(
                (0..items.len())
                    .map(|j| value(&items, j))
                    .collect::<Result<_>>()?,
            )
        }
        other => bail!("unsupported Solana Raw scalar {other}"),
    })
}

pub(super) struct Reader<'a> {
    streams: BTreeMap<&'a str, Stream<'a>>,
    previous: Option<(i64, String)>,
    first: i64,
    last: i64,
}
impl Reader<'_> {
    pub async fn next(&mut self) -> Result<Option<RawBlock>> {
        let blocks = self.streams.get_mut("blocks").context("missing blocks")?;
        let Some(n) = blocks.peek().await? else {
            ensure!(
                self.previous.as_ref().map(|p| p.0) == Some(self.last),
                "incomplete block stream"
            );
            for (name, s) in &mut self.streams {
                // Finish a crossing file to verify its recorded count and
                // refuse any rows that return to the pinned slot range.
                while let Some(i) = s.peek().await? {
                    ensure!(i > self.last, "orphan Raw row in {name}");
                    s.pos += 1;
                }
            }
            return Ok(None);
        };
        let date = blocks.date();
        let mut rows = BTreeMap::new();
        for (name, s) in &mut self.streams {
            let mut group = Vec::new();
            while let Some(i) = s.peek().await? {
                ensure!(i >= n, "orphan or unordered row in {name} before block {n}");
                if i > n {
                    break;
                }
                ensure!(
                    s.date() == date,
                    "inconsistent date for {name} at block {n}"
                );
                group.push(s.take()?);
            }
            rows.insert((*name).to_owned(), group);
        }
        let b = replay::reconstruct(&rows, &date.to_string())
            .with_context(|| format!("replaying Raw block {n}"))?;
        ensure!(
            b.block.slot == u64::try_from(n)?,
            "slot differs from block number"
        );
        if let Some((prev, hash)) = &self.previous {
            ensure!(
                *prev < n
                    && b.block.parent_slot == *prev as u64
                    && b.block.previous_blockhash == *hash,
                "broken Solana ancestry at {n}"
            );
        } else {
            ensure!(n == self.first, "missing first Raw block")
        }
        self.previous = Some((n, b.block.blockhash.clone()));
        Ok(Some(b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::FileOrder::{Part, Tagged};

    #[test]
    fn only_compaction_and_new_blocks_can_follow_a_checkpoint() {
        let append = |n| {
            serde_json::to_vec(&json!({"add":{"dataChange":true,
            "stats":json!({"minValues":{"block_num":n}}).to_string()}}))
            .unwrap()
        };
        let optimize = br#"{"remove":{"dataChange":false}}
{"add":{"dataChange":false}}"#;
        assert!(check_changes(optimize, 42).is_ok());
        assert!(check_changes(&append(43), 42).is_ok());
        assert!(check_changes(&append(42), 42).is_err());
        assert!(check_changes(br#"{"add":{"dataChange":true}}"#, 42).is_err());
        assert!(check_changes(br#"{"remove":{"dataChange":true}}"#, 42).is_err());
    }

    #[test]
    fn signed_reward_codes_and_optional_producer_nanos_are_lossless() {
        let codes: ArrayRef = std::sync::Arc::new(Int32Array::from(vec![i32::MIN, 0, i32::MAX]));
        for (i, code) in [i32::MIN, 0, i32::MAX].into_iter().enumerate() {
            assert_eq!(value(&codes, i).unwrap(), json!(code));
        }
        let nanos: ArrayRef = std::sync::Arc::new(
            Decimal128Array::from(vec![None, Some(0), Some(i128::from(u64::MAX)), Some(-1)])
                .with_precision_and_scale(20, 0)
                .unwrap(),
        );
        assert_eq!(value(&nanos, 0).unwrap(), Value::Null);
        assert_eq!(value(&nanos, 1).unwrap(), json!(0));
        assert_eq!(value(&nanos, 2).unwrap(), json!(u64::MAX));
        assert!(value(&nanos, 3).is_err());
    }

    #[test]
    fn compaction_crossing_the_frontier_must_not_hide_other_in_range_rows() {
        let date = chrono::NaiveDate::from_ymd_opt(2026, 12, 19).unwrap();
        let file = |path, bounds, order| SourceFile::described(path, date, bounds, 20, order);
        let check = |mut files: Vec<_>| -> Result<_> {
            pin_files(&mut files, "instructions", 90, 110)?;
            Ok(files)
        };
        let crossing = file("crossing", (100, 120), Tagged);
        let hidden = file("hidden", (105, 110), Tagged);
        assert!(check(vec![crossing.clone(), hidden]).is_err());
        let whole = file("whole", (90, 100), Part);
        assert!(check(vec![whole, crossing.clone()]).is_err());
        let split = file("split", (90, 100), Tagged);
        let future = file("future", (121, 125), Part);
        assert_eq!(
            check(vec![split.clone(), crossing.clone(), future]).unwrap(),
            [split, crossing]
        );
    }
}
