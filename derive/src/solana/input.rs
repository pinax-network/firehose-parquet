//! Pin the seven Delta logs and merge their ordered streams one block at a time.
//! Solo votes and skipped slots make both transaction and slot numbers sparse.
use super::{replay, Job, RawBlock};
use crate::{
    source::{self, FileOrder, SourceFile},
    Config, Settings,
};
use anyhow::{bail, ensure, Context, Result};
use deltalake_core::arrow::{array::*, datatypes::DataType};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::async_reader::{
    ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder,
};
use firehose_parquet::{delta::open_table, ingest::verify_solana_v1};
use fireparq_maintenance::compact::StoreReader;
use futures::TryStreamExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;

struct Table {
    store: ObjectStoreRef,
    files: Vec<SourceFile>,
}
pub(super) struct Pin {
    tables: BTreeMap<String, Table>,
    pub first: i64,
    pub last: i64,
    pub provenance: Value,
}

impl Pin {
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
                *snapshot.schema()
                    == deltalake_core::kernel::StructType::try_new(expected.clone())?,
                "Solana Raw v1 schema mismatch in {name}"
            );
            let protocol = snapshot.protocol();
            ensure!(
                protocol.min_reader_version() == firehose_parquet::delta::MIN_READER_VERSION
                    && protocol.min_writer_version() == firehose_parquet::delta::MIN_WRITER_VERSION
                    && protocol.reader_features().is_none()
                    && protocol.writer_features().is_none()
                    && snapshot
                        .log_data()
                        .iter()
                        .all(|f| f.deletion_vector_descriptor().is_none()),
                "unsupported Delta features in {name}"
            );
            let metadata = snapshot.metadata();
            let props = metadata.configuration();
            let descriptor = props
                .get("fireparq.descriptor")
                .context("missing Raw descriptor")?;
            ensure!(
                props.get("fireparq.chain").map(String::as_str) == Some("solana-mainnet-beta")
                    && props.get("fireparq.blockType").map(String::as_str) == Some("solana")
                    && metadata.partition_columns() == ["date"]
                    && snapshot.schema().field("fork_step").is_none()
                    && snapshot.schema().field("stream_ordinal").is_none(),
                "unexpected source profile for {name}"
            );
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
            files.retain(|file| file.first_block <= last);
            for file in &files {
                ensure!(
                    file.order != FileOrder::Unknown
                        && file.rows.is_some()
                        && file.first_block >= first,
                    "unverified order, range or row count in {name}"
                );
            }
            tables.insert(
                name.to_owned(),
                Table {
                    store: table.object_store(),
                    files,
                },
            );
        }
        Ok(Self {
            first,
            last,
            tables,
            provenance: json!({"descriptor":binding,"first":first,"last":last,"tables":versions}),
        })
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
            for s in self.streams.values_mut() {
                ensure!(
                    s.peek().await?.is_none_or(|i| i > self.last),
                    "orphan Raw row"
                );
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
