//! Append-only Delta outputs. Each commit advances the covered range and
//! fingerprints the sealed inputs, even for a day with no accepted events.
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use deltalake_core::arrow::{
    array::{Array, Int64Array, RecordBatch, TimestampMicrosecondArray},
    datatypes::{Field, Schema, SchemaRef},
};
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::{transaction::CommitBuilder, Action, Add, StructField, Transaction};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::operations::create::CreateBuilder;
use deltalake_core::parquet::{
    arrow::async_reader::ParquetRecordBatchStreamBuilder,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::table::config::TablePropertiesExt;
use deltalake_core::DeltaTable;
use firehose_parquet::delta::{DESCRIPTOR_PROPERTY, MIN_READER_VERSION, MIN_WRITER_VERSION};
use fireparq_maintenance::compact::StoreReader;
use futures::TryStreamExt;
use object_store::path::Path;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::source::{date32, from_date32, parse_date, DateMap, Pinned};
use crate::table::{self, Progress};
use crate::tables::{ColumnType, PARTITION_COLUMN};
use crate::Config;

const RELEASE: &str = "fireparq.swaps.release";
const POLICY: &str = "fireparq.swaps.policySha256";
const DIGEST: &str = "fireparq-swaps:inputs";
const FILES: &str = "fireparq-swaps:files";
const START: &str = "fireparq.swaps.firstBlock";
const VERSION: i64 = 1;

/// Probe the log only. An access failure must never be treated as absence.
pub(super) async fn exists(config: &Config, name: &str) -> Result<bool> {
    Ok(config
        .output_store
        .log_store(name)?
        .is_delta_table_location()
        .await?)
}

struct File {
    date: NaiveDate,
    size: u64,
    rows: u64,
    first: i64,
    last: i64,
}

type Files = BTreeMap<String, File>;

impl File {
    fn checked(add: &Add, dates: &DateMap, first: i64, head: i64) -> Result<Self> {
        let tags = add.tags.as_ref().context("missing swap output tags")?;
        ensure!(
            tags.get(table::KIND_TAG).and_then(Option::as_deref)
                == Some(table::FileKind::Whole.label())
                && tags
                    .get(table::DECODER_VERSION_TAG)
                    .and_then(Option::as_deref)
                    .and_then(|s| s.parse::<i64>().ok())
                    == Some(VERSION),
            "unexpected swap output kind or decoder version"
        );
        let date = add
            .partition_values
            .get(PARTITION_COLUMN)
            .and_then(Option::as_deref)
            .and_then(parse_date)
            .context("invalid swap output partition")?;
        let range = dates.get(date).context("swap output outside the lake")?;
        let stats: Value = serde_json::from_str(
            add.stats
                .as_deref()
                .context("missing swap output statistics")?,
        )?;
        let file = Self {
            date,
            size: add.size.try_into()?,
            rows: stats["numRecords"].as_u64().context("missing row count")?,
            first: stats["minValues"]["block_num"]
                .as_i64()
                .context("missing first block")?,
            last: stats["maxValues"]["block_num"]
                .as_i64()
                .context("missing last block")?,
        };
        ensure!(
            file.size > 0
                && file.rows > 0
                && file.first <= file.last
                && first.max(range.first) <= file.first
                && file.last <= head.min(range.last)
                && add.path.starts_with(&format!("date={date}/")),
            "swap output file outside its declared coverage: {}",
            add.path
        );
        Ok(file)
    }
}

// A foreign append or removal must not silently change a registry or the
// previously published swaps. Hash in path order, independent of replay
// through a checkpoint. The writer gives every new file a fresh name.
fn manifest(files: &Files, through: i64) -> i64 {
    let mut h = Sha256::new();
    for (path, file) in files {
        if file.last > through {
            continue;
        }
        h.update((path.len() as u64).to_le_bytes());
        h.update(path.as_bytes());
        h.update(date32(file.date).to_le_bytes());
        h.update(file.size.to_le_bytes());
        h.update(file.rows.to_le_bytes());
        h.update(file.first.to_le_bytes());
        h.update(file.last.to_le_bytes());
    }
    i64::from_le_bytes(h.finalize()[..8].try_into().expect("SHA256 prefix")) & i64::MAX
}

fn check_rows(
    batch: &RecordBatch,
    schema: &SchemaRef,
    date: NaiveDate,
    first: i64,
    last: i64,
) -> Result<()> {
    ensure!(
        batch.schema().fields() == schema.fields()
            && batch
                .columns()
                .iter()
                .zip(schema.fields())
                .all(|(c, f)| f.is_nullable() || c.null_count() == 0),
        "invalid swap output schema"
    );
    let blocks = batch
        .column_by_name("block_num")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .context("missing block number")?;
    let times = batch
        .column_by_name("timestamp")
        .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
        .context("missing timestamp")?;
    let day = i64::from(date32(date));
    ensure!(
        (0..batch.num_rows()).all(|i| (first..=last).contains(&blocks.value(i))
            && times.value(i).div_euclid(86_400_000_000) == day),
        "row outside its swap output partition"
    );
    Ok(())
}

pub(super) struct Output {
    pub schema: SchemaRef,
    pub progress: Option<Progress>,
    pub digest: Option<i64>,
    start: i64,
    delta: DeltaTable,
    store: ObjectStoreRef,
    writer: Option<(NaiveDate, PartitionWriter)>,
    actions: Vec<Action>,
    dates: DateMap,
    files: Files,
    written: u64,
}

impl Output {
    pub async fn open(
        config: &Config,
        pin: &Pinned,
        name: &str,
        policy: &str,
        release: Option<&str>,
        columns: &[(&str, ColumnType)],
        first_if_empty: i64,
    ) -> Result<Self> {
        let identity = [
            (table::TABLE_PROPERTY, name),
            (table::TIER_PROPERTY, "protocols"),
            (table::SOURCE_CHAIN_PROPERTY, pin.chain.as_str()),
            (table::SOURCE_BLOCK_TYPE_PROPERTY, pin.block_type.as_str()),
            (table::SOURCE_TABLE_ID_PROPERTY, pin.table_id.as_str()),
            (
                table::MAINTENANCE_OPTIMIZE_PROPERTY,
                table::MAINTENANCE_OPTIMIZE_OFF,
            ),
            (POLICY, policy),
        ];
        let nullable = |name: &str| matches!(name, "created_at" | "creation_tx_hash" | "initiator");
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, t)| Field::new(*n, t.arrow(), nullable(n)))
                .collect::<Vec<_>>(),
        ));
        let fields: Vec<_> = columns
            .iter()
            .chain([&(PARTITION_COLUMN, ColumnType::Date)])
            .map(|(n, t)| StructField::new(*n, t.delta(), nullable(n)))
            .collect();
        let log = config.output_store.log_store(name)?;
        let delta = if log.is_delta_table_location().await? {
            let mut delta = DeltaTable::new(log);
            delta.load().await?;
            delta
        } else {
            let mut builder = CreateBuilder::new()
                .with_log_store(log)
                .with_table_name(name)
                .with_columns(fields.clone())
                .with_partition_columns([PARTITION_COLUMN])
                .with_save_mode(SaveMode::ErrorIfExists)
                .with_commit_properties(table::one_attempt())
                .with_raise_if_key_not_exists(false)
                .with_configuration(
                    identity
                        .into_iter()
                        .map(|(key, value)| (key, Some(value.to_owned())))
                        .chain([(START, Some(first_if_empty.to_string()))])
                        .chain(release.map(|label| (RELEASE, Some(label.to_owned())))),
                );
            for (key, value) in table::DELTA_PROPERTIES {
                builder = builder.with_configuration_property(key, Some(value));
            }
            builder.await?
        };
        let snap = delta.snapshot()?;
        let meta = snap.metadata();
        let props = meta.configuration();
        let protocol = snap.protocol();
        ensure!(
            protocol.min_reader_version() == MIN_READER_VERSION
                && protocol.min_writer_version() == MIN_WRITER_VERSION
                && protocol.reader_features().is_none()
                && protocol.writer_features().is_none()
                && !props.contains_key(DESCRIPTOR_PROPERTY)
                && meta.partition_columns() == [PARTITION_COLUMN]
                && snap.schema().fields().eq(fields.iter()),
            "{name}: incompatible Delta layout"
        );
        for (key, value) in identity {
            if key == POLICY {
                ensure!(
                    props.get(POLICY).map(String::as_str) == Some(policy),
                    "{name}: deployment policy changed, rebuild swaps and registries in a fresh Protocols root"
                );
                continue;
            }
            ensure!(
                props.get(key).map(String::as_str) == Some(value),
                "{name}: identity mismatch for {key}"
            );
        }
        ensure!(
            props.get(RELEASE).map(String::as_str) == release,
            "{name}: coverage release changed, use the original manifest or an isolated replacement"
        );
        let mut tx = [None; 6];
        for (i, key) in [
            table::VERSION_APP,
            table::HEAD_APP,
            table::LOW_APP,
            table::FIRST_APP,
            DIGEST,
            FILES,
        ]
        .into_iter()
        .enumerate()
        {
            tx[i] = snap
                .transaction_version(delta.log_store().as_ref(), key)
                .await?;
        }
        let mut files = Files::new();
        let progress = match tx {
            [None, None, None, None, None, None] if snap.log_data().num_files() == 0 => None,
            [Some(VERSION), Some(head), Some(days), Some(first), Some(_), Some(hash)] => {
                let low = from_date32(days.try_into()?).context("invalid first date")?;
                ensure!(
                    pin.dates.of_block(first).is_some_and(|r| r.date == low)
                        && first <= head
                        && pin
                            .dates
                            .of_block(head)
                            .is_some_and(|r| r.last == head && pin.dates.is_closed(r.date)),
                    "{name}: invalid coverage"
                );
                for view in snap.log_data().iter() {
                    // The Add accessor carries the file's derive tags.
                    #[allow(deprecated)]
                    let add = view.add_action();
                    let file = File::checked(&add, &pin.dates, first, head)?;
                    ensure!(
                        files.insert(add.path, file).is_none(),
                        "{name}: repeated active path"
                    );
                }
                ensure!(
                    manifest(&files, head) == hash,
                    "{name}: active output files changed, rebuild required"
                );
                Some(Progress {
                    version: VERSION,
                    head,
                    low,
                    first,
                })
            }
            _ => anyhow::bail!("{name}: incomplete or incompatible progress"),
        };
        // Bind the first block in the creation transaction itself. If the
        // writer dies before publishing any data, another day cannot win
        // the empty log and silently move the coverage boundary.
        let start: i64 = props.get(START).context("missing first block")?.parse()?;
        ensure!(
            start == progress.map_or(first_if_empty, |p| p.first),
            "{name}: expected original start at block {start}"
        );
        let store = config.data_store(name, delta.object_store());
        Ok(Self {
            schema,
            progress,
            start,
            digest: tx[4],
            delta,
            store,
            writer: None,
            actions: vec![],
            dates: pin.dates.clone(),
            files,
            written: 0,
        })
    }

    // A registry can be a day ahead after an interrupted publication.
    // Bind the covered prefix and table identity, including empty registries.
    pub(super) fn registry_identity(&self, through: i64) -> Result<String> {
        ensure!(
            self.progress.is_some_and(|p| p.head >= through),
            "registry behind published swaps"
        );
        let meta = self.delta.snapshot()?.metadata();
        Ok(serde_json::to_string(&(
            meta.configuration()
                .get(table::TABLE_PROPERTY)
                .context("missing registry name")?,
            meta.id(),
            self.start,
            manifest(&self.files, through),
        ))?)
    }

    pub async fn load_pools(
        &self,
        pin: &Pinned,
        mut visit: impl FnMut(&RecordBatch) -> Result<()>,
    ) -> Result<()> {
        ensure!(self.dates == pin.dates, "registry lake coverage changed");
        for (path, file) in &self.files {
            let reader = StoreReader::new(self.store.clone(), Path::parse(path)?, file.size);
            let mut stream = ParquetRecordBatchStreamBuilder::new(reader)
                .await?
                .with_batch_size(8192)
                .build()?;
            let mut count = 0u64;
            while let Some(batch) = stream.try_next().await? {
                check_rows(&batch, &self.schema, file.date, file.first, file.last)?;
                count += batch.num_rows() as u64;
                visit(&batch)?;
            }
            ensure!(
                count == file.rows,
                "persisted pool count mismatch in {path}"
            );
        }
        Ok(())
    }

    pub async fn write(&mut self, date: NaiveDate, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let range = self
            .dates
            .get(date)
            .context("output date outside the lake")?;
        ensure!(
            self.dates.is_closed(date) && self.progress.is_none_or(|p| p.head < range.first),
            "cannot append to an open or previously covered date"
        );
        check_rows(&batch, &self.schema, date, range.first, range.last)?;
        if self.writer.as_ref().is_some_and(|(d, _)| *d != date) {
            self.flush().await?;
        }
        if self.writer.is_none() {
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_max_row_group_row_count(Some(crate::writer::ROW_GROUP_ROWS))
                .build();
            let config = PartitionWriterConfig::try_new(
                self.schema.clone(),
                Default::default(),
                Some(props),
                NonZeroU64::new(64 << 20),
                None,
                None,
                Some(Path::parse(format!("date={date}"))?),
            )?;
            let writer = PartitionWriter::try_with_config(
                self.store.clone(),
                config,
                self.delta.snapshot()?.table_config().num_indexed_cols(),
                Some(
                    table::STATS_COLUMNS
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                ),
            )?;
            self.writer = Some((date, writer));
        }
        self.writer
            .as_mut()
            .expect("open writer")
            .1
            .write(&batch)
            .await?;
        self.written += batch.num_rows() as u64;
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        if let Some((date, writer)) = self.writer.take() {
            for mut add in writer.close().await? {
                add.partition_values =
                    HashMap::from([(PARTITION_COLUMN.to_owned(), Some(date.to_string()))]);
                add.tags = Some(HashMap::from([
                    (
                        table::KIND_TAG.to_owned(),
                        Some(table::FileKind::Whole.label().to_owned()),
                    ),
                    (
                        table::DECODER_VERSION_TAG.to_owned(),
                        Some(VERSION.to_string()),
                    ),
                ]));
                self.actions.push(Action::Add(add));
            }
        }
        Ok(())
    }

    pub async fn publish(
        &mut self,
        first: i64,
        low: NaiveDate,
        head: i64,
        digest: i64,
        run_id: &str,
    ) -> Result<()> {
        ensure!(
            first == self.start
                && first <= head
                && self.dates.of_block(first).is_some_and(|r| r.date == low)
                && self
                    .dates
                    .of_block(head)
                    .is_some_and(|r| r.last == head && self.dates.is_closed(r.date)),
            "invalid swap output coverage"
        );
        let start = if let Some(old) = self.progress {
            ensure!(
                old.first == first && old.low == low && old.head < head,
                "cannot overwrite or regress swap output coverage"
            );
            old.head + 1
        } else {
            first
        };
        self.flush().await?;
        let mut recorded = 0u64;
        for action in &self.actions {
            let Action::Add(add) = action else {
                anyhow::bail!("expected append only")
            };
            let file = File::checked(add, &self.dates, start, head)?;
            recorded += file.rows;
            ensure!(
                self.files.insert(add.path.clone(), file).is_none(),
                "duplicate swap output path"
            );
        }
        ensure!(recorded == self.written, "swap output count mismatch");
        let progress = Progress {
            first,
            low,
            head,
            version: VERSION,
        };
        let mut tx = progress.transactions();
        tx.push(Transaction::new(DIGEST, digest));
        tx.push(Transaction::new(FILES, manifest(&self.files, head)));
        let props = table::one_attempt()
            .with_application_transactions(tx)
            .with_metadata([(crate::commit::RUN_ID_KEY.to_owned(), json!(run_id))]);
        let op = DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: Some(vec![PARTITION_COLUMN.to_owned()]),
            predicate: None,
        };
        // Never retry an ambiguous PUT or delete its files. A fresh invocation
        // starts from the winning snapshot, including on an empty date.
        let result = CommitBuilder::from(props)
            .with_actions(std::mem::take(&mut self.actions))
            .build(Some(self.delta.snapshot()?), self.delta.log_store(), op)
            .await?;
        let version = result.version();
        self.delta.state = Some(result.snapshot);
        self.progress = Some(progress);
        self.digest = Some(digest);
        self.written = 0;
        if (version + 1).is_multiple_of(100) {
            deltalake_core::checkpoints::create_checkpoint(&self.delta, None).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::Tier;
    use crate::testing::derived::{day, pinned, rows, temp_root, SPEC};
    use crate::Settings;

    #[tokio::test]
    async fn reject_repeated_coverage_and_out_of_band_removal() -> Result<()> {
        let (_tmp, root) = temp_root();
        let config = Settings {
            source: Some(root.join("raw").display().to_string()),
            output: Some(root.join("protocols").display().to_string()),
            tier: Tier::Protocols,
            ..Settings::new()
        }
        .check(&|_| None)
        .unwrap();
        let pin = pinned(350);
        let columns: Vec<_> = SPEC.columns.iter().map(|c| (c.name, c.ty)).collect();
        let name = crate::swaps::SWAPS;
        let open = || Output::open(&config, &pin, name, "policy", None, &columns, 200);
        assert!(!exists(&config, name).await?);
        let mut out = open().await?;
        assert!(exists(&config, name).await?);
        // Simulate interruption between creating the log and publishing.
        assert!(
            Output::open(&config, &pin, name, "policy", None, &columns, 100)
                .await
                .is_err()
        );
        let batch = rows(&SPEC, 201..=202, 1, "trade");
        out.write(day(21), batch.clone()).await?;
        out.publish(200, day(21), 299, 33, "first").await?;
        let mut out = open().await?;
        assert_eq!(out.digest, Some(33));
        assert!(out.write(day(21), batch).await.is_err());
        assert!(out.publish(200, day(21), 299, 34, "again").await.is_err());

        // A foreign writer removes a file while leaving the progress intact.
        let delta = open().await?.delta;
        let snapshot = delta.snapshot()?;
        let remove = snapshot
            .log_data()
            .iter()
            .next()
            .unwrap()
            .remove_action(true);
        let operation = DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: Some(vec![PARTITION_COLUMN.into()]),
            predicate: None,
        };
        CommitBuilder::from(table::one_attempt())
            .with_actions(vec![Action::Remove(remove)])
            .build(Some(snapshot), delta.log_store(), operation)
            .await?;
        let error = open().await.err().context("accepted a stale file set")?;
        assert!(error.to_string().contains("active output files changed"));
        Ok(())
    }
}
