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
    // One writer-ordered file list per nonempty date. A UTC reversal can
    // interleave two dates after either is compacted.
    partitions: Vec<Vec<SourceFile>>,
}
pub(super) struct Pin {
    source: DeltaStore,
    tables: BTreeMap<String, Table>,
    pub first: i64,
    pub last: i64,
    pub provenance: Value,
}

fn pin_files(
    files: Vec<SourceFile>,
    name: &str,
    first: i64,
    last: i64,
) -> Result<Vec<Vec<SourceFile>>> {
    // A child compaction can straddle the pinned blocks frontier. Check the
    // entire retained set before a row past the frontier can hide an overlap.
    let mut partitions: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for file in files.into_iter().filter(|f| f.first_block <= last) {
        ensure!(
            file.rows.is_some_and(|n| n > 0) && file.first_block >= first,
            "unverified range or row count in {name}"
        );
        partitions.entry(file.date).or_default().push(file);
    }
    for (&date, files) in &partitions {
        // Only tagged compactions may share a boundary slot within a date.
        // Preserve their relative order for split child blocks.
        source::check_writer_order(name, Some(date), files)?;
    }
    Ok(partitions.into_values().collect())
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
                // The last file to start need not contain the highest slot.
                last = files.iter().map(|file| file.last_block).max().unwrap();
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
            let partitions = pin_files(files, name, first, last)?;
            tables.insert(
                name.to_owned(),
                Table {
                    store: table.object_store(),
                    partitions,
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
        let mut reader = self.start_at(first);
        if first != self.first {
            for stream in reader.streams.values_mut() {
                while stream.peek().await?.is_some_and(|n| n < first) {
                    stream.skip();
                }
            }
        }
        Ok(reader)
    }

    pub fn reader(&self) -> Reader<'_> {
        self.start_at(self.first)
    }

    fn start_at(&self, first: i64) -> Reader<'_> {
        Reader {
            streams: self
                .tables
                .iter()
                .map(|(n, t)| (n.as_str(), Stream::new(t, first)))
                .collect(),
            previous: None,
            first,
            last: self.last,
        }
    }
}

// Bound the number of Parquet readers held per table, independent of the
// number of dates in history. A midnight reversal usually needs two.
const MAX_ACTIVE_DATES: usize = 4;

struct Stream<'a> {
    store: &'a ObjectStoreRef,
    pending: std::iter::Peekable<std::vec::IntoIter<&'a [SourceFile]>>,
    active: Vec<Partition<'a>>,
    selected: usize,
}

impl<'a> Stream<'a> {
    fn new(table: &'a Table, first: i64) -> Self {
        // File maxima are monotone within each date only. On resume a
        // surrounding compaction can start before an already finished date.
        let mut pending: Vec<_> = table
            .partitions
            .iter()
            .map(|files| &files[files.partition_point(|f| f.last_block < first)..])
            .filter(|files| !files.is_empty())
            .collect();
        pending.sort_unstable_by_key(|files| files[0].first_block);
        Self {
            store: &table.store,
            pending: pending.into_iter().peekable(),
            active: Vec::new(),
            selected: 0,
        }
    }

    async fn peek(&mut self) -> Result<Option<i64>> {
        let mut best = None;
        let mut i = 0;
        while i < self.active.len() {
            let Some(slot) = self.active[i].peek().await? else {
                self.active.swap_remove(i);
                continue;
            };
            ensure!(best != Some(slot), "Raw slot {slot} in multiple dates");
            if best.is_none_or(|n| slot < n) {
                best = Some(slot);
                self.selected = i;
            }
            i += 1;
        }
        // Open a date only when its first possible row can win the merge.
        // A tie is ambiguous even when both files are tagged compactions.
        while let Some(files) = self
            .pending
            .next_if(|files| best.is_none_or(|n| files[0].first_block <= n))
        {
            ensure!(
                self.active.len() < MAX_ACTIVE_DATES,
                "too many interleaved Raw dates"
            );
            let mut partition = Partition::new(self.store, files);
            let slot = partition.peek().await?.context("empty Raw partition")?;
            ensure!(best != Some(slot), "Raw slot {slot} in multiple dates");
            self.selected = self.active.len();
            self.active.push(partition);
            best = Some(slot);
        }
        Ok(best)
    }

    fn date(&self) -> chrono::NaiveDate {
        self.active[self.selected].files[0].date
    }

    fn skip(&mut self) {
        self.active[self.selected].pos += 1;
    }

    fn take(&mut self) -> Result<Value> {
        self.active[self.selected].take()
    }
}

struct Partition<'a> {
    store: &'a ObjectStoreRef,
    files: &'a [SourceFile],
    current: Option<ParquetRecordBatchStream<StoreReader>>,
    batch: Option<RecordBatch>,
    pos: usize,
    count: u64,
    last: Option<i64>,
}

impl<'a> Partition<'a> {
    fn new(store: &'a ObjectStoreRef, files: &'a [SourceFile]) -> Self {
        Self {
            store,
            files,
            current: None,
            batch: None,
            pos: 0,
            count: 0,
            last: None,
        }
    }
    async fn peek(&mut self) -> Result<Option<i64>> {
        loop {
            let Some(file) = self.files.first() else {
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
                            && self.last.map_or(n == file.first_block, |prev| n >= prev)
                            && n <= file.last_block,
                        "invalid block_num bounds or order in {file}"
                    );
                    self.last = Some(n);
                    return Ok(Some(n));
                }
            }
            if self.current.is_none() {
                let object =
                    StoreReader::new(self.store.clone(), file.location().clone(), file.size);
                let builder = ParquetRecordBatchStreamBuilder::new(object).await?;
                // Even a bounded invocation that stops inside this file
                // can check its Delta row count against the Parquet footer.
                ensure!(
                    u64::try_from(builder.metadata().file_metadata().num_rows())?
                        == file.rows.context("missing Raw row count")?,
                    "inconsistent Raw row count in {file}"
                );
                self.current = Some(builder.with_batch_size(2048).build()?);
            }
            self.batch = self.current.as_mut().unwrap().try_next().await?;
            self.pos = 0;
            if let Some(b) = &self.batch {
                self.count += b.num_rows() as u64;
            } else {
                ensure!(
                    Some(self.count) == file.rows && self.last == Some(file.last_block),
                    "incomplete Raw file {file}"
                );
                self.count = 0;
                self.last = None;
                self.current = None;
                self.files = &self.files[1..];
            }
        }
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
                    s.skip();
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
    use chrono::NaiveDate;
    use deltalake_core::parquet::arrow::ArrowWriter;
    use object_store::{memory::InMemory, ObjectStoreExt};
    use std::sync::Arc;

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
        let check = |files| pin_files(files, "instructions", 90, 110);
        let crossing = file("crossing", (100, 120), Tagged);
        let hidden = file("hidden", (105, 110), Tagged);
        assert!(check(vec![crossing.clone(), hidden]).is_err());
        let whole = file("whole", (90, 100), Part);
        assert!(check(vec![whole, crossing.clone()]).is_err());
        let split = file("split", (90, 100), Tagged);
        let future = file("future", (121, 125), Part);
        assert_eq!(
            check(vec![split.clone(), crossing.clone(), future]).unwrap(),
            [vec![split, crossing]]
        );
    }

    // Real Parquet batches, with an ordinal to distinguish both halves of
    // a tagged, split child block. Each slice is one file in writer order.
    async fn fixture(files: &[(u32, &[i64])]) -> Result<Table> {
        let store: ObjectStoreRef = Arc::new(InMemory::new());
        let mut metadata = Vec::new();
        for (id, &(day, slots)) in files.iter().enumerate() {
            let date = NaiveDate::from_ymd_opt(2026, 12, day).unwrap();
            let count = slots.len() as u64;
            let bounds = (*slots.iter().min().unwrap(), *slots.iter().max().unwrap());
            let mut file =
                SourceFile::described(&format!("file-{id}"), date, bounds, count, Tagged);
            let batch = RecordBatch::try_from_iter([
                (
                    "block_num",
                    Arc::new(Int64Array::from(slots.to_vec())) as ArrayRef,
                ),
                (
                    "file",
                    Arc::new(Int64Array::from(vec![id as i64; slots.len()])) as ArrayRef,
                ),
            ])?;
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
            file.size = bytes.len() as u64;
            store.put(file.location(), bytes.into()).await?;
            metadata.push(file);
        }
        source::in_block_order(&mut metadata);
        Ok(Table {
            store,
            partitions: pin_files(metadata, "instructions", 0, i64::MAX)?,
        })
    }

    async fn collect(table: &Table, first: i64) -> Result<Vec<(i64, i64)>> {
        let mut stream = Stream::new(table, first);
        let mut rows = Vec::new();
        while let Some(n) = stream.peek().await? {
            if n < first {
                stream.skip();
                continue;
            }
            let row = stream.take()?;
            ensure!(row["block_num"] == n, "read wrong row");
            rows.push((n, row["file"].as_i64().unwrap()));
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn midnight_reversal_merges_by_slot_and_seeks_across_nested_date() -> Result<()> {
        let table = fixture(&[
            (20, &[42, 43, 53]),
            (19, &[50, 50]),
            (20, &[53, 54, 60]),
            (21, &[57]),
        ])
        .await?;
        let expected = [
            (42, 0),
            (43, 0),
            (50, 1),
            (50, 1),
            (53, 0),
            (53, 2),
            (54, 2),
            (57, 3),
            (60, 2),
        ];
        for first in [42, 50, 53, 54, 60] {
            let at = expected.partition_point(|&(n, _)| n < first);
            assert_eq!(collect(&table, first).await?, expected[at..]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_slots_across_dates_are_never_mergeable() -> Result<()> {
        for second in [&[43, 45][..], &[44, 46][..]] {
            let table = fixture(&[(19, &[42, 43, 46]), (20, second)]).await?;
            assert!(collect(&table, 42)
                .await
                .unwrap_err()
                .to_string()
                .contains("multiple dates"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn refuses_unordered_rows_and_wrong_file_bounds_or_counts() -> Result<()> {
        let unordered = fixture(&[(19, &[42, 45, 43, 47])]).await?;
        assert!(collect(&unordered, 42).await.is_err());
        let mut table = fixture(&[(19, &[42, 43, 47])]).await?;
        for (low, high, rows) in [(41, 47, 3), (42, 48, 3), (42, 47, 2), (42, 47, 4)] {
            let file = &mut table.partitions[0][0];
            file.first_block = low;
            file.last_block = high;
            file.rows = Some(rows);
            assert!(collect(&table, 42).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn active_readers_are_bounded_independently_of_history() -> Result<()> {
        let history = fixture(&[(1, &[1]), (2, &[2]), (3, &[3]), (4, &[4]), (5, &[5])]).await?;
        assert_eq!(collect(&history, 0).await?.len(), 5);
        let excessive = fixture(&[
            (1, &[1, 11]),
            (2, &[2, 12]),
            (3, &[3, 13]),
            (4, &[4, 14]),
            (5, &[5, 15]),
        ])
        .await?;
        assert!(collect(&excessive, 0)
            .await
            .unwrap_err()
            .to_string()
            .contains("too many interleaved"));
        Ok(())
    }
}
