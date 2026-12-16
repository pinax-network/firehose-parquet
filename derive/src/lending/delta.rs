//! Stream one bounded observation window into private, unpartitioned Delta
//! tables. Empty tables get the same schema and identity as populated ones.
use deltalake_core::table::config::TablePropertiesExt;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::Path;

use crate::{source::Pinned, table};
use anyhow::{bail, ensure, Result};
use deltalake_core::arrow::{array::RecordBatch, datatypes::DataType as Arrow};
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, DataType, StructField};
use deltalake_core::operations::create::CreateBuilder;
use deltalake_core::parquet::{
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::DeltaTable;
use firehose_parquet::delta::store::DeltaStore;

struct Sink {
    writer: PartitionWriter,
    table: DeltaTable,
    count: u64,
}

pub(super) struct Output<'a> {
    store: DeltaStore,
    pin: &'a Pinned,
    digest: &'a str,
    sinks: BTreeMap<&'static str, Sink>,
}

impl<'a> Output<'a> {
    pub(super) fn new(path: &Path, pin: &'a Pinned, digest: &'a str) -> Result<Self> {
        Ok(Self {
            store: DeltaStore::local(path)?,
            pin,
            digest,
            sinks: BTreeMap::new(),
        })
    }

    async fn open(&self, name: &'static str, batch: &RecordBatch) -> Result<Sink> {
        let mut columns = vec![];
        for field in batch.schema().fields() {
            let ty = match field.data_type() {
                Arrow::Int64 => DataType::LONG,
                Arrow::Utf8 => DataType::STRING,
                Arrow::Timestamp(_, _) => DataType::TIMESTAMP,
                Arrow::Boolean => DataType::BOOLEAN,
                other => bail!("unsupported lending column {other}"),
            };
            columns.push(StructField::new(field.name().as_str(), ty, false));
        }
        let identity = [
            (table::TABLE_PROPERTY, name),
            (table::TIER_PROPERTY, "lending"),
            (table::SOURCE_CHAIN_PROPERTY, self.pin.chain.as_str()),
            (
                table::SOURCE_BLOCK_TYPE_PROPERTY,
                self.pin.block_type.as_str(),
            ),
            (table::SOURCE_TABLE_ID_PROPERTY, self.pin.table_id.as_str()),
            (
                table::MAINTENANCE_OPTIMIZE_PROPERTY,
                table::MAINTENANCE_OPTIMIZE_OFF,
            ),
            ("fireparq.lending.version", "1"),
            ("fireparq.lending.qualificationSha256", self.digest),
        ];
        let table = CreateBuilder::new()
            .with_log_store(self.store.log_store(name)?)
            .with_table_name(name)
            .with_columns(columns)
            .with_save_mode(SaveMode::ErrorIfExists)
            .with_commit_properties(table::one_attempt())
            .with_raise_if_key_not_exists(false)
            .with_configuration(identity.into_iter().map(|(k, v)| (k, Some(v.to_owned()))))
            .await?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let config = PartitionWriterConfig::try_new(
            batch.schema(),
            Default::default(),
            Some(props),
            NonZeroU64::new(64 << 20),
            None,
            None,
            None,
        )?;
        let writer = PartitionWriter::try_with_config(
            table.object_store(),
            config,
            table.snapshot()?.table_config().num_indexed_cols(),
            None,
        )?;
        Ok(Sink {
            writer,
            table,
            count: 0,
        })
    }

    pub(super) async fn write(&mut self, batches: Vec<(&'static str, RecordBatch)>) -> Result<()> {
        for (name, batch) in batches {
            if !self.sinks.contains_key(name) {
                self.sinks.insert(name, self.open(name, &batch).await?);
            }
            let sink = self.sinks.get_mut(name).expect("opened table");
            if batch.num_rows() > 0 {
                sink.writer.write(&batch).await?;
                sink.count += batch.num_rows() as u64;
            }
        }
        Ok(())
    }

    pub(super) async fn finish(self) -> Result<BTreeMap<&'static str, u64>> {
        let mut counts = BTreeMap::new();
        for (name, sink) in self.sinks {
            counts.insert(name, sink.count);
            let files = sink.writer.close().await?;
            ensure!(
                files.is_empty() == (sink.count == 0),
                "missing lending data file"
            );
            if !files.is_empty() {
                let actions: Vec<_> = files.into_iter().map(Action::Add).collect();
                let op = DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                };
                CommitBuilder::from(table::one_attempt())
                    .with_actions(actions)
                    .build(Some(sink.table.snapshot()?), sink.table.log_store(), op)
                    .await?;
            }
        }
        Ok(counts)
    }
}
