//! Typed, date-partitioned Delta writes shared by complete snapshots and
//! incremental publication.
pub(super) mod incremental;
use super::{Rows, Table, Tier};
use crate::{table, tables::ColumnType};
use anyhow::{bail, ensure, Context, Result};
use deltalake_core::{
    arrow::array::*,
    datafile::writer::{PartitionWriter, PartitionWriterConfig},
    kernel::{transaction::CommitBuilder, Action},
    operations::create::CreateBuilder,
    parquet::{
        basic::{Compression, ZstdLevel},
        file::properties::WriterProperties,
    },
    protocol::{DeltaOperation, SaveMode},
    table::config::TablePropertiesExt,
    DeltaTable,
};
use firehose_parquet::delta::store::DeltaStore;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU64,
    path::Path,
    sync::Arc,
};

fn batch(spec: &Table, rows: &[Value]) -> Result<RecordBatch> {
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(spec.columns.len());
    for row in rows {
        ensure!(
            row.as_object()
                .is_some_and(|m| m.len() == spec.columns.len()),
            "wrong column count for {}",
            spec.name
        );
    }
    for col in &spec.columns {
        let cells = rows.iter().map(|r| {
            let v = r
                .get(col.name)
                .with_context(|| format!("missing {}.{}", spec.name, col.name))?;
            ensure!(
                col.nullable || !v.is_null(),
                "null {}.{}",
                spec.name,
                col.name
            );
            Ok((!v.is_null()).then_some(v))
        });
        macro_rules! column {
            ($method:ident) => {
                cells
                    .map(|cell| {
                        cell?
                            .map(|v| {
                                v.$method()
                                    .with_context(|| format!("invalid {}.{}", spec.name, col.name))
                            })
                            .transpose()
                    })
                    .collect::<Result<Vec<_>>>()?
            };
        }
        arrays.push(match col.ty {
            ColumnType::Long => Arc::new(Int64Array::from(column!(as_i64))),
            ColumnType::Boolean => Arc::new(BooleanArray::from(column!(as_bool))),
            ColumnType::Timestamp => {
                Arc::new(TimestampMicrosecondArray::from(column!(as_i64)).with_timezone("UTC"))
            }
            ColumnType::Decimal20 => Arc::new(
                Decimal128Array::from_iter(column!(as_u64).into_iter().map(|v| v.map(i128::from)))
                    .with_precision_and_scale(20, 0)?,
            ),
            ColumnType::String => Arc::new(StringArray::from(column!(as_str))),
            ColumnType::NonNullStrings => {
                let deltalake_core::arrow::datatypes::DataType::List(field) = col.ty.arrow() else {
                    unreachable!()
                };
                let mut array = ListBuilder::new(StringBuilder::new()).with_field(field);
                for values in column!(as_array) {
                    if let Some(items) = values {
                        for item in items {
                            array
                                .values()
                                .append_value(item.as_str().context("invalid pool asset")?);
                        }
                    }
                    array.append(values.is_some());
                }
                Arc::new(array.finish())
            }
            other => bail!("unsupported Solana column {other:?}"),
        })
    }
    Ok(RecordBatch::try_new(spec.file_schema(), arrays)?)
}

struct Sink {
    spec: Table,
    table: DeltaTable,
    data: deltalake_core::logstore::ObjectStoreRef,
    committed: bool,
    open: Option<(String, PartitionWriter)>,
    files: Vec<Action>,
    count: u64,
}

impl Sink {
    fn check_count(&self) -> Result<()> {
        let name = self.spec.name;
        let recorded = self
            .files
            .iter()
            .try_fold(0u64, |count, action| -> Result<u64> {
                let Action::Add(add) = action else {
                    bail!("unexpected action for {name}")
                };
                let stats: Value =
                    serde_json::from_str(add.stats.as_deref().context("missing file stats")?)?;
                count
                    .checked_add(stats["numRecords"].as_u64().context("missing file count")?)
                    .context("row count overflow")
            })?;
        ensure!(recorded == self.count, "inconsistent {name} row count");
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if let Some((date, writer)) = self.open.take() {
            let files = writer.close().await?;
            ensure!(!files.is_empty(), "missing file for {}", self.spec.name);
            for mut add in files {
                add.partition_values = HashMap::from([("date".to_owned(), Some(date.clone()))]);
                self.files.push(Action::Add(add));
            }
        }
        Ok(())
    }
    async fn write(&mut self, date: &str, rows: &[Value]) -> Result<()> {
        if self.committed {
            // Reconstruct counts but don't upload duplicates during recovery.
            self.count += rows.len() as u64;
            return Ok(());
        }
        if rows.is_empty() {
            return Ok(());
        }
        if self.open.as_ref().is_none_or(|(d, _)| d != date) {
            self.close().await?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_max_row_group_row_count(Some(65536))
                .build();
            let config = PartitionWriterConfig::try_new(
                self.spec.file_schema(),
                Default::default(),
                Some(props),
                NonZeroU64::new(64 << 20),
                None,
                None,
                Some(object_store::path::Path::parse(format!("date={date}"))?),
            )?;
            let writer = PartitionWriter::try_with_config(
                self.data.clone(),
                config,
                self.table.snapshot()?.table_config().num_indexed_cols(),
                Some(vec!["block_num".into(), "timestamp".into()]),
            )?;
            self.open = Some((date.to_owned(), writer));
        }
        let writer = &mut self.open.as_mut().unwrap().1;
        for chunk in rows.chunks(8192) {
            writer.write(&batch(&self.spec, chunk)?).await?;
            self.count += chunk.len() as u64;
        }
        Ok(())
    }
}

fn identity<'a>(
    spec: &Table,
    digest: &'a str,
    incremental: bool,
) -> impl Iterator<Item = (&'static str, &'a str)> {
    [
        (table::TABLE_PROPERTY, spec.name),
        (table::TIER_PROPERTY, spec.tier.label()),
        (table::SOURCE_CHAIN_PROPERTY, "solana-mainnet-beta"),
        (table::SOURCE_BLOCK_TYPE_PROPERTY, "solana"),
        (
            table::MAINTENANCE_OPTIMIZE_PROPERTY,
            table::MAINTENANCE_OPTIMIZE_OFF,
        ),
        ("fireparq.solana.version", "1"),
        ("fireparq.solana.sourcesSha256", digest),
        ("fireparq.solana.svm", super::snapshot::SVM),
    ]
    .into_iter()
    .chain(incremental.then_some(("fireparq.solana.incremental", "1")))
}

async fn create(
    store: &DeltaStore,
    spec: &Table,
    digest: &str,
    incremental: bool,
) -> Result<DeltaTable> {
    let name = spec.name;
    let properties = identity(spec, digest, incremental);
    Ok(CreateBuilder::new()
        .with_log_store(store.log_store(name)?)
        .with_table_name(name)
        .with_columns(spec.delta_fields())
        .with_partition_columns(["date"])
        .with_save_mode(SaveMode::ErrorIfExists)
        .with_commit_properties(table::one_attempt())
        .with_raise_if_key_not_exists(false)
        .with_configuration(properties.map(|(k, v)| (k, Some(v.to_owned()))))
        .await?)
}

pub(super) struct Output(BTreeMap<&'static str, Sink>);

impl Output {
    pub async fn new(root: &Path, tier: Tier, digest: &str) -> Result<Self> {
        let store = DeltaStore::local(root)?;
        let mut result = BTreeMap::new();
        for spec in super::tables().filter(|s| s.tier == tier) {
            let name = spec.name;
            let table = create(&store, &spec, digest, false).await?;
            result.insert(
                name,
                Sink {
                    spec,
                    data: table.object_store(),
                    committed: false,
                    table,
                    open: None,
                    files: Vec::new(),
                    count: 0,
                },
            );
        }
        Ok(Self(result))
    }
    pub async fn write(&mut self, date: &str, rows: Rows) -> Result<()> {
        for (name, values) in rows {
            self.0
                .get_mut(name)
                .context("unexpected projection table")?
                .write(date, &values)
                .await?;
        }
        Ok(())
    }
    pub async fn finish(self) -> Result<BTreeMap<&'static str, u64>> {
        let mut counts = BTreeMap::new();
        for (name, mut sink) in self.0 {
            sink.close().await?;
            counts.insert(name, sink.count);
            if sink.files.is_empty() {
                ensure!(sink.count == 0, "missing {name} output");
                continue;
            }
            sink.check_count()?;
            let op = DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: Some(vec!["date".into()]),
                predicate: None,
            };
            CommitBuilder::from(table::one_attempt())
                .with_actions(sink.files)
                .build(Some(sink.table.snapshot()?), sink.table.log_store(), op)
                .await?;
        }
        Ok(counts)
    }
}
