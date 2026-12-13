//! One conditional Delta commit publishes a date and its coverage together.
//! A competing writer or an uncertain PUT stops this run. A fresh snapshot
//! decides the next step, so staged files are never deleted on an unknown PUT.

use anyhow::{ensure, Context, Result};
use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, StructField, Transaction};
use deltalake_core::operations::create::CreateBuilder;
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::{DeltaTable, TableProperty};
use firehose_parquet::delta::{DESCRIPTOR_PROPERTY, MIN_READER_VERSION, MIN_WRITER_VERSION};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{fields, name, Coverage, ERC20, VERSION};
use crate::source::{date32, from_date32, Pinned};
use crate::table::{self, one_attempt, FileIndex, Table};
use crate::Config;

const FROM: &str = "fireparq-daily:from";
const THROUGH: &str = "fireparq-daily:through";
const MANIFEST: &str = "fireparq-daily:manifest";

pub(super) fn stats(erc20: bool) -> &'static str {
    if erc20 {
        "address,contract_address,valid_from,valid_to"
    } else {
        "address,valid_from,valid_to"
    }
}

pub(super) async fn open(config: &Config, pin: &Pinned, input: &Table) -> Result<DeltaTable> {
    let table = name(input.spec());
    let erc20 = table == ERC20;
    let version = VERSION.to_string();
    let decoder = input.spec().decoder_version.to_string();
    let identity = [
        (table::TABLE_PROPERTY, table),
        (table::TIER_PROPERTY, "core"),
        (table::SOURCE_CHAIN_PROPERTY, pin.chain.as_str()),
        (table::SOURCE_BLOCK_TYPE_PROPERTY, pin.block_type.as_str()),
        (table::SOURCE_TABLE_ID_PROPERTY, pin.table_id.as_str()),
        (
            table::MAINTENANCE_OPTIMIZE_PROPERTY,
            table::MAINTENANCE_OPTIMIZE_OFF,
        ),
        (
            "fireparq.daily.inputId",
            input.delta().snapshot()?.metadata().id(),
        ),
        ("fireparq.daily.inputVersion", decoder.as_str()),
        ("fireparq.daily.version", version.as_str()),
    ];
    let columns: Vec<_> = fields(erc20)
        .into_iter()
        .map(|(name, ty)| StructField::new(name, ty.delta(), false))
        .collect();
    let store = config.output_store.log_store(table)?;
    let delta = if store.is_delta_table_location().await? {
        let mut delta = DeltaTable::new(store);
        delta.load().await?;
        delta
    } else {
        CreateBuilder::new()
            .with_log_store(store)
            .with_table_name(table)
            .with_columns(columns.clone())
            .with_save_mode(SaveMode::ErrorIfExists)
            .with_commit_properties(one_attempt())
            .with_raise_if_key_not_exists(false)
            .with_configuration(
                identity
                    .into_iter()
                    .map(|(key, value)| (key, Some(value.to_owned()))),
            )
            .with_configuration_property(TableProperty::CheckpointInterval, Some("100"))
            .with_configuration_property(
                TableProperty::LogRetentionDuration,
                Some("interval 7 days"),
            )
            .with_configuration_property(
                TableProperty::DeletedFileRetentionDuration,
                Some("interval 7 days"),
            )
            .with_configuration_property(
                TableProperty::DataSkippingStatsColumns,
                Some(stats(erc20)),
            )
            .await?
    };
    let snapshot = delta.snapshot()?;
    let meta = snapshot.metadata();
    let props = meta.configuration();
    let protocol = snapshot.protocol();
    ensure!(
        protocol.min_reader_version() == MIN_READER_VERSION
            && protocol.min_writer_version() == MIN_WRITER_VERSION
            && protocol.reader_features().is_none()
            && protocol.writer_features().is_none(),
        "unsupported daily protocol"
    );
    ensure!(
        !props.contains_key(DESCRIPTOR_PROPERTY)
            && meta.partition_columns().is_empty()
            && snapshot.schema().fields().eq(columns.iter()),
        "unexpected daily table layout"
    );
    for (key, expected) in identity {
        ensure!(
            props.get(key).map(String::as_str) == Some(expected),
            "daily table identity mismatch: {key}"
        );
    }
    Ok(delta)
}

// Whole input dates are immutable except on a refill or decoder rebuild.
// Guard against silently carrying balances forward over a replaced date.
// Use the pinned active files only, in date/block order, including their
// unique paths. The compact fingerprint fits a Delta txn version.
fn manifest(files: &FileIndex, coverage: Coverage) -> i64 {
    let mut h = Sha256::new();
    for day in files
        .dates()
        .filter(|d| (coverage.from..=coverage.through).contains(d))
    {
        for f in files.of(day) {
            h.update(date32(day).to_le_bytes());
            h.update(f.size.to_le_bytes());
            h.update(f.path.as_bytes());
            h.update([0]);
        }
    }
    let bytes = h.finalize();
    i64::from_le_bytes(bytes[..8].try_into().expect("SHA256 prefix")) & i64::MAX
}

pub(super) async fn progress(delta: &DeltaTable, files: &FileIndex) -> Result<Option<Coverage>> {
    let snap = delta.snapshot()?;
    let log = delta.log_store();
    let mut versions = [None; 3];
    for (i, key) in [FROM, THROUGH, MANIFEST].iter().enumerate() {
        versions[i] = snap.transaction_version(log.as_ref(), key).await?;
    }
    let parse = |n: i64| from_date32(i32::try_from(n)?).context("invalid coverage date");
    match versions {
        [None, None, None] if snap.log_data().num_files() == 0 => Ok(None),
        [Some(start), Some(end), Some(hash)] => {
            let coverage = Coverage {
                from: parse(start)?,
                through: parse(end)?,
            };
            ensure!(coverage.from <= coverage.through, "inverted coverage");
            ensure!(
                manifest(files, coverage) == hash,
                "covered Core files changed, daily history needs rebuilding"
            );
            Ok(Some(coverage))
        }
        _ => anyhow::bail!("incomplete daily progress"),
    }
}

pub(super) async fn publish(
    delta: &mut DeltaTable,
    actions: Vec<Action>,
    next: Coverage,
    files: &FileIndex,
    run_id: &str,
    input_version: u64,
) -> Result<()> {
    let properties = one_attempt()
        .with_application_transactions(vec![
            Transaction::new(FROM, i64::from(date32(next.from))),
            Transaction::new(THROUGH, i64::from(date32(next.through))),
            Transaction::new(MANIFEST, manifest(files, next)),
        ])
        .with_metadata([
            (crate::commit::RUN_ID_KEY.to_owned(), json!(run_id)),
            (
                "fireparq.daily.inputSnapshot".to_owned(),
                json!(input_version),
            ),
        ]);
    let operation = DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: None,
        predicate: None,
    };
    let landed = CommitBuilder::from(properties)
        .with_actions(actions)
        .build(Some(delta.snapshot()?), delta.log_store(), operation)
        .await?;
    let version = landed.version();
    delta.state = Some(landed.snapshot);
    if (version + 1).is_multiple_of(100) {
        deltalake_core::checkpoints::create_checkpoint(delta, None).await?;
    }
    Ok(())
}
