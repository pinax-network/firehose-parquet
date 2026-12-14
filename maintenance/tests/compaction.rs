//! The compaction keeps the writer's row order (`fireparq_maintenance::compact`):
//! a file an older compaction left out of order is sorted back into it, a
//! file whose order can't be recovered is left alone, and repairs are spread
//! over runs. Several dates at once (`OPTIMIZE_CONCURRENT_DATES`) compact each
//! date once, as one at a time does. Two compactions of one date commit once
//! (#717), and one commits on top of the writer's appends. The concatenation of
//! real writer parts is checked beside a real `fireparq build` in
//! `blocks/tests/delta_maintenance.rs`.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

use deltalake_core::arrow::array::{AsArray, Date32Array, Int64Array, RecordBatch, StringArray};
use deltalake_core::arrow::datatypes::{DataType as ArrowType, Field, Int64Type, Schema};
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::transaction::{
    CommitBuilder, CommitConflictError, CommitProperties, TransactionError,
};
use deltalake_core::kernel::{Action, DataType, PrimitiveType, StructField};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::file::properties::WriterProperties;
use deltalake_core::parquet::file::reader::{FileReader, SerializedFileReader};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::table::config::TablePropertiesExt as _;
use deltalake_core::{DeltaTable, DeltaTableError, Path as ObjectPath, TableProperty};
use fireparq_maintenance::compact::{
    date_files, plan, Compaction, ROW_ORDER_KEY, ROW_ORDER_TAG, WRITER_ORDER,
};
use fireparq_maintenance::{is_conflict, Lake};
use serde_json::Value;

/// 2026-09-20 to 2026-09-25, as days since the epoch.
const DAYS: [(&str, i32); 6] = [
    ("2026-09-20", 20_716),
    ("2026-09-21", 20_717),
    ("2026-09-22", 20_718),
    ("2026-09-23", 20_719),
    ("2026-09-24", 20_720),
    ("2026-09-25", 20_721),
];

/// A log's block and in-block position. Two entries per transaction make
/// both transaction and receipt positions necessary to restore the order.
type Row = (i64, i64);

async fn create_logs(root: &Path) -> DeltaTable {
    create_table(root, "logs").await
}

/// A table with the columns of `logs`, under any name.
async fn create_table(root: &Path, name: &str) -> DeltaTable {
    create_table_with(root, name, Vec::new()).await
}

/// The same, with more table properties.
async fn create_table_with(
    root: &Path,
    name: &str,
    properties: Vec<(TableProperty, &str)>,
) -> DeltaTable {
    create_table_of(root, name, properties, &[]).await
}

/// The same, with entries of the table's `metaData.configuration` that are
/// not Delta's own properties.
async fn create_table_of(
    root: &Path,
    name: &str,
    properties: Vec<(TableProperty, &str)>,
    configuration: &[(&str, &str)],
) -> DeltaTable {
    let lake = Lake::local(root).unwrap();
    let table = DeltaTable::new(lake.log_store(name).unwrap());
    let mut create = table
        .create()
        .with_raise_if_key_not_exists(false)
        .with_configuration(
            configuration
                .iter()
                .map(|(key, value)| (key.to_string(), Some(value.to_string()))),
        );
    for (property, value) in properties {
        create = create.with_configuration_property(property, Some(value));
    }
    create
        .with_columns([
            StructField::new("block_num", DataType::Primitive(PrimitiveType::Long), false),
            StructField::new(
                "tx_position",
                DataType::Primitive(PrimitiveType::Long),
                false,
            ),
            StructField::new(
                "receipt_log_position",
                DataType::Primitive(PrimitiveType::Long),
                false,
            ),
            StructField::new("data", DataType::Primitive(PrimitiveType::String), true),
            StructField::new("date", DataType::Primitive(PrimitiveType::Date), false),
        ])
        .with_partition_columns(["date"])
        .with_configuration_property(TableProperty::DataSkippingStatsColumns, Some("block_num"))
        .await
        .unwrap()
}

fn batch(rows: &[Row], day: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("block_num", ArrowType::Int64, false),
        Field::new("tx_position", ArrowType::Int64, false),
        Field::new("receipt_log_position", ArrowType::Int64, false),
        Field::new("data", ArrowType::Utf8, true),
        Field::new("date", ArrowType::Date32, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.1 / 2),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.1 % 2),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter()
                    .map(|(block, index)| format!("log {index} of block {block}")),
            )),
            Arc::new(Date32Array::from(vec![day; rows.len()])),
        ],
    )
    .unwrap()
}

/// `blocks` blocks of `per_block` logs each, from `first`, in the writer's order.
fn writer_order(first: i64, blocks: i64, per_block: i64) -> Vec<Row> {
    (first..first + blocks)
        .flat_map(|block| (0..per_block).map(move |index| (block, index)))
        .collect()
}

/// As delta-rs's OPTIMIZE left a date: runs of blocks newest first, and one
/// block whose second half comes before its first.
fn scrambled(rows: &[Row], per_block: i64) -> Vec<Row> {
    let run = (per_block * 25) as usize;
    let mut out: Vec<Row> = rows.chunks(run).rev().flatten().copied().collect();
    let block = rows[rows.len() / 2].0;
    let start = out.iter().position(|row| row.0 == block).unwrap();
    let half = (per_block / 2) as usize;
    out[start..start + per_block as usize].rotate_left(half);
    out
}

/// Appends one data file of `rows`, in this order, to the day's partition, as
/// the compaction writes and commits files (delta-rs's write operation would
/// need DataFusion, which this crate doesn't link).
async fn write(table: DeltaTable, rows: &[Row], day: i32) -> DeltaTable {
    write_file(table, rows, day, false).await
}

/// The same; `ordered` tags the file as in writer order, as a writer part is.
async fn write_file(mut table: DeltaTable, rows: &[Row], day: i32, ordered: bool) -> DeltaTable {
    let actions = data_file(&table, rows, day, ordered).await;
    let snapshot = table.snapshot().unwrap();
    let operation = DeltaOperation::Write {
        mode: SaveMode::Append,
        partition_by: None,
        predicate: None,
    };
    CommitBuilder::default()
        .with_actions(actions)
        .build(Some(snapshot), table.log_store(), operation)
        .await
        .unwrap();
    table.load().await.unwrap();
    table
}

/// Replaces the day's files by one file of `rows`, as a job that rewrites a
/// date does: every active file of the date is removed, with
/// `dataChange: true`, in the commit that adds the new one.
async fn replace_date(mut table: DeltaTable, rows: &[Row], day: i32) -> DeltaTable {
    let date = DAYS.iter().find(|(_, days)| *days == day).unwrap().0;
    let snapshot = table.snapshot().unwrap();
    let mut actions: Vec<Action> = snapshot
        .log_data()
        .iter()
        .filter(|file| {
            let partition = file.partition_values_map().get("date").cloned().flatten();
            partition.as_deref() == Some(date)
        })
        .map(|file| Action::Remove(file.remove_action(true)))
        .collect();
    assert!(!actions.is_empty(), "the date has files to replace");
    actions.extend(data_file(&table, rows, day, true).await);
    let operation = DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: None,
        predicate: Some(format!("date = '{date}'")),
    };
    CommitBuilder::default()
        .with_actions(actions)
        .build(Some(snapshot), table.log_store(), operation)
        .await
        .unwrap();
    table.load().await.unwrap();
    table
}

/// Writes one data file of `rows`, in this order, into the day's partition:
/// its `add`, not committed yet.
async fn data_file(table: &DeltaTable, rows: &[Row], day: i32, ordered: bool) -> Vec<Action> {
    let date = DAYS.iter().find(|(_, days)| *days == day).unwrap().0;
    // The data file holds no partition column.
    let data = batch(rows, day).project(&[0, 1, 2, 3]).unwrap();
    let snapshot = table.snapshot().unwrap();
    let config = snapshot.table_config();
    let stats_columns = config
        .data_skipping_stats_columns
        .as_ref()
        .map(|columns| columns.iter().map(ToString::to_string).collect());
    let writer_config = PartitionWriterConfig::try_new(
        data.schema(),
        Default::default(),
        None,
        None,
        None,
        None,
        Some(ObjectPath::parse(format!("date={date}")).unwrap()),
    )
    .unwrap();
    let mut writer = PartitionWriter::try_with_config(
        table.object_store(),
        writer_config,
        config.num_indexed_cols(),
        stats_columns,
    )
    .unwrap();
    writer.write(&data).await.unwrap();
    writer
        .close()
        .await
        .unwrap()
        .into_iter()
        .map(|mut add| {
            add.partition_values = HashMap::from([("date".to_string(), Some(date.to_string()))]);
            if ordered {
                add.tags = Some(HashMap::from([(
                    ROW_ORDER_TAG.to_string(),
                    Some(WRITER_ORDER.to_string()),
                )]));
            }
            Action::Add(add)
        })
        .collect()
}

/// A local file's rows, in their order in the file.
fn file_rows(path: &Path) -> Vec<(Row, String)> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let block = batch
            .column_by_name("block_num")
            .unwrap()
            .as_primitive::<Int64Type>()
            .clone();
        let tx = batch
            .column_by_name("tx_position")
            .unwrap()
            .as_primitive::<Int64Type>()
            .clone();
        let log = batch
            .column_by_name("receipt_log_position")
            .unwrap()
            .as_primitive::<Int64Type>()
            .clone();
        let data = batch
            .column_by_name("data")
            .unwrap()
            .as_string::<i32>()
            .clone();
        for i in 0..batch.num_rows() {
            rows.push((
                (block.value(i), tx.value(i) * 2 + log.value(i)),
                data.value(i).to_string(),
            ));
        }
    }
    rows
}

/// The date's rows, file by file in block order, each file in its own order.
async fn date_rows(root: &Path, date: &str) -> (Vec<(Row, String)>, usize, bool) {
    table_rows(root, "logs", date).await
}

async fn table_rows(root: &Path, name: &str, date: &str) -> (Vec<(Row, String)>, usize, bool) {
    let mut table = DeltaTable::new(Lake::local(root).unwrap().log_store(name).unwrap());
    table.load().await.unwrap();
    let mut files = date_files(&table, date).unwrap();
    files.sort_by_key(|file| file.first_block);
    let ordered = files.iter().all(|file| file.ordered);
    let mut rows = Vec::new();
    for file in &files {
        rows.extend(file_rows(&root.join(name).join(&file.path)));
    }
    (rows, files.len(), ordered)
}

fn footer(path: &Path) -> BTreeMap<String, String> {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .filter_map(|pair| Some((pair.key.clone(), pair.value.clone()?)))
        .collect()
}

async fn job(root: &Path, settings: &[(&str, &str)]) -> (i32, Vec<Value>) {
    job_on(root, "logs", settings).await
}

async fn job_on(root: &Path, tables: &str, settings: &[(&str, &str)]) -> (i32, Vec<Value>) {
    let mut out = Vec::new();
    let status = job_to(root, tables, settings, &mut out).await;
    (status, json_lines(out))
}

/// The job, writing its lines to `out`.
async fn job_to(root: &Path, tables: &str, settings: &[(&str, &str)], out: &mut dyn Write) -> i32 {
    let mut env: BTreeMap<&str, String> = BTreeMap::from([
        ("LAKE_ROOT", root.display().to_string()),
        ("LAKE_TABLES", tables.to_string()),
        ("OPTIMIZE_DATES", "all".to_string()),
        ("VACUUM_RETENTION_HOURS", "0".to_string()),
    ]);
    for (name, value) in settings {
        env.insert(name, value.to_string());
    }
    let lookup = |name: &str| env.get(name).cloned();
    fireparq_maintenance::run(&lookup, out).await
}

fn json_lines(out: Vec<u8>) -> Vec<Value> {
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn table_line(lines: &[Value]) -> &Value {
    lines.iter().find(|line| line["event"] == "table").unwrap()
}

fn expected(rows: &[Row]) -> Vec<(Row, String)> {
    rows.iter()
        .map(|&(block, index)| ((block, index), format!("log {index} of block {block}")))
        .collect()
}

#[tokio::test]
async fn a_file_out_of_order_is_sorted_back_into_the_writer_order() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // 2000 blocks of 100 logs: several MiB, so a 1 MiB window sorts in pieces.
    let rows = writer_order(26_000_000, 2_000, 100);
    let table = create_logs(root).await;
    write(table, &scrambled(&rows, 100), DAYS[0].1).await;
    let (before, _, ordered) = date_rows(root, DAYS[0].0).await;
    assert!(!ordered, "a delta-rs compaction is not in writer order");
    assert_ne!(before, expected(&rows), "the file is out of order");

    // A target below the file's size: the bin is still one file, never split
    // inside a block (1.0.6 rolled it, and then repaired the pair every run).
    let small_target = [
        ("OPTIMIZE_REPAIR_WINDOW_BYTES", "1048576"),
        ("OPTIMIZE_TARGET_SIZE", "1048576"),
    ];
    let (status, lines) = job(root, &small_target).await;
    assert_eq!(status, 0, "{lines:?}");
    let line = table_line(&lines);
    assert_eq!(line["errors"], serde_json::json!([]), "{line}");
    assert_eq!(line["compacted"][0]["repaired_bins"], 1, "{line}");
    assert_eq!(line["compacted"][0]["files_added"], 1, "{line}");
    assert_eq!(line["compacted"][0]["rows"], rows.len(), "{line}");

    let (after, files, ordered) = date_rows(root, DAYS[0].0).await;
    assert!(ordered, "the repaired files are tagged in writer order");
    assert_eq!(
        after,
        expected(&rows),
        "every row back in the writer's order"
    );
    let lake = root.join("logs");
    let mut table = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    table.load().await.unwrap();
    for file in date_files(&table, DAYS[0].0).unwrap() {
        let keys = footer(&lake.join(&file.path));
        assert_eq!(
            keys.get(ROW_ORDER_KEY).map(String::as_str),
            Some(WRITER_ORDER),
            "{keys:?}"
        );
    }

    // A second run finds nothing to do.
    let (status, lines) = job(root, &small_target).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(
        table_line(&lines)["dates_to_compact"],
        serde_json::json!([])
    );
    assert_eq!(date_rows(root, DAYS[0].0).await.1, files);
}

#[tokio::test]
async fn rows_that_tie_on_the_key_are_left_as_they_are() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // The older date repairs; the newer one has two logs of block 160 with
    // identical transaction and receipt positions, so no order to restore.
    let older = writer_order(100, 40, 4);
    let mut newer = scrambled(&writer_order(140, 40, 4), 4);
    let duplicate = newer.iter().position(|row| row.0 == 160).unwrap();
    newer.insert(duplicate, newer[duplicate]);
    let table = create_logs(root).await;
    let table = write(table, &scrambled(&older, 4), DAYS[0].1).await;
    write(table, &newer, DAYS[1].1).await;

    // One repair a run: the failing date holds back no other.
    let (status, lines) = job(root, &[("OPTIMIZE_REPAIR_DATES", "1")]).await;
    assert_eq!(status, 1, "a refused repair fails the table: {lines:?}");
    let line = table_line(&lines);
    let errors = line["errors"].to_string();
    assert!(errors.contains("tie on the row-order key"), "{line}");
    assert_eq!(line["compacted"][0]["date"], DAYS[0].0, "{line}");
    assert_eq!(line["compacted"].as_array().unwrap().len(), 1, "{line}");
    assert_eq!(date_rows(root, DAYS[0].0).await.0, expected(&older));
    let (after, files, ordered) = date_rows(root, DAYS[1].0).await;
    assert!(!ordered, "the date with the tie is left as it is");
    assert_eq!((after.len(), files), (newer.len(), 1));
}

#[tokio::test]
async fn a_table_without_a_known_order_is_left_as_it_is() {
    // The fixture has tx_position but no call_position. Even a recognized
    // EVM table name needs the full key before a repair can run.
    for name in ["accounts", "calls"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let rows = scrambled(&writer_order(100, 40, 4), 4);
        let table = create_table(root, name).await;
        write(table, &rows, DAYS[0].1).await;

        let (status, lines) = job_on(root, name, &[]).await;
        assert_eq!(status, 0, "nothing to fail for: {lines:?}");
        let line = table_line(&lines);
        assert_eq!(line["repairs_unsupported"], 1, "{line}");
        assert_eq!(line["compacted"], serde_json::json!([]), "{line}");
        let (after, _, ordered) = table_rows(root, name, DAYS[0].0).await;
        assert!(!ordered);
        assert_eq!(after, expected(&rows));
    }
}

#[tokio::test]
async fn repairs_are_spread_over_runs_newest_date_first() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let first = writer_order(100, 40, 4);
    let second = writer_order(140, 40, 4);
    let table = create_logs(root).await;
    let table = write(table, &scrambled(&first, 4), DAYS[0].1).await;
    write(table, &scrambled(&second, 4), DAYS[1].1).await;

    let (status, lines) = job(root, &[("OPTIMIZE_REPAIR_DATES", "1")]).await;
    assert_eq!(status, 0, "{lines:?}");
    let line = table_line(&lines);
    assert_eq!(
        line["dates_to_compact"],
        serde_json::json!([DAYS[1].0]),
        "{line}"
    );
    assert_eq!(line["repairs_deferred"], 1, "{line}");
    assert_eq!(date_rows(root, DAYS[1].0).await.0, expected(&second));
    assert!(!date_rows(root, DAYS[0].0).await.2, "not repaired yet");

    let (status, lines) = job(root, &[("OPTIMIZE_REPAIR_DATES", "1")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(
        table_line(&lines)["dates_to_compact"],
        serde_json::json!([DAYS[0].0])
    );
    assert_eq!(date_rows(root, DAYS[0].0).await.0, expected(&first));

    // OPTIMIZE_REPAIR_DATES=0 repairs nothing.
    let dir = tempfile::tempdir().unwrap();
    let table = create_logs(dir.path()).await;
    write(table, &scrambled(&first, 4), DAYS[0].1).await;
    let (status, lines) = job(dir.path(), &[("OPTIMIZE_REPAIR_DATES", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(table_line(&lines)["repairs_deferred"], 1);
    assert!(!date_rows(dir.path(), DAYS[0].0).await.2);
}

#[tokio::test]
async fn optimize_off_checkpoints_and_compacts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rows = writer_order(100, 80, 4);
    let table = create_logs(root).await;
    let table = write(table, &rows[..160], DAYS[0].1).await;
    let table = write(table, &rows[160..], DAYS[0].1).await;
    let version = table.version();

    // OPTIMIZE=0 with VACUUM=0: a checkpoint at the current version, and no commit.
    let (status, lines) = job(root, &[("OPTIMIZE", "0"), ("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(lines[0]["optimize"], false, "{}", lines[0]);
    let line = table_line(&lines);
    assert_eq!(line["dates_to_compact"], serde_json::json!([]), "{line}");
    assert_eq!(line["compacted"], serde_json::json!([]), "{line}");
    assert_eq!(line["version_before"], line["version_after"], "{line}");
    assert_eq!(
        line["checkpoint_version"],
        serde_json::json!(version),
        "{line}"
    );
    assert_eq!(line["open_date"], Value::Null, "{line}");
    assert!(root.join("logs/_delta_log/_last_checkpoint").exists());
    let (after, files, _) = date_rows(root, DAYS[0].0).await;
    assert_eq!(
        (after, files),
        (expected(&rows), 2),
        "both parts are still there"
    );

    // A second run at the same version (two runs at once) checkpoints it again.
    let (status, lines) = job(root, &[("OPTIMIZE", "0"), ("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(
        table_line(&lines)["checkpoint_version"],
        serde_json::json!(version)
    );

    // A slower concurrent run may leave `_last_checkpoint` at an older
    // checkpoint: readers still load the newest version.
    let hint = root.join("logs/_delta_log/_last_checkpoint");
    let older = std::fs::read(&hint).unwrap();
    let table = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    let mut table = table;
    table.load().await.unwrap();
    let more = writer_order(180, 20, 4);
    let table = write(table, &more, DAYS[1].1).await;
    let (status, lines) = job(root, &[("OPTIMIZE", "0"), ("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(
        table_line(&lines)["checkpoint_version"],
        serde_json::json!(table.version())
    );
    assert_ne!(std::fs::read(&hint).unwrap(), older);
    std::fs::write(&hint, &older).unwrap();
    let mut reader = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    reader.load().await.unwrap();
    assert_eq!(reader.version(), table.version());
    assert_eq!(date_rows(root, DAYS[1].0).await.0, expected(&more));

    // The same run without OPTIMIZE=0 compacts the two parts.
    let (status, lines) = job(root, &[("VACUUM", "0"), ("OPTIMIZE_REPAIR_DATES", "2")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(
        table_line(&lines)["dates_to_compact"],
        serde_json::json!([DAYS[0].0, DAYS[1].0])
    );
    let (after, files, _) = date_rows(root, DAYS[0].0).await;
    assert_eq!((after, files), (expected(&rows), 1));
}

/// The actions of `kind` in every commit of the table's log.
fn logged(root: &Path, name: &str, kind: &str) -> Vec<Value> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(root.join(name).join("_delta_log")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            let action: Value = serde_json::from_str(line).unwrap();
            found.extend(action.get(kind).cloned());
        }
    }
    found
}

/// A table that turns OPTIMIZE off with its own property, as `fireparq
/// derive` creates its tables (#745): only its writer adds or removes its
/// data files. It is never compacted, whatever the settings say, and it is
/// still vacuumed and checkpointed.
#[tokio::test]
async fn a_table_that_turns_optimize_off_is_never_compacted_and_still_vacuumed() {
    let rows = writer_order(100, 80, 4);
    // Two parts of one date in the writer's order: what `OPTIMIZE_DATES=all`
    // concatenates into one file.
    let two_parts = |root: &Path, configuration: &'static [(&'static str, &'static str)]| {
        let (root, rows) = (root.to_path_buf(), rows.clone());
        async move {
            let table = create_table_of(&root, "logs", Vec::new(), configuration).await;
            let table = write_file(table, &rows[..160], DAYS[0].1, true).await;
            write_file(table, &rows[160..], DAYS[0].1, true).await
        }
    };
    let everything_on = [("OPTIMIZE", "1"), ("OPTIMIZE_DATES", "all")];

    // Without the property the date is compacted: the settings above are a
    // run that compacts.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    two_parts(root, &[]).await;
    let (status, lines) = job(root, &everything_on).await;
    assert_eq!(status, 0, "{lines:?}");
    let line = table_line(&lines);
    assert_eq!(line["compacted"][0]["files_added"], 1, "{line}");
    assert_eq!(line.get("optimize_skipped"), None, "{line}");
    assert_eq!(optimized_dates(root, "logs"), [DAYS[0].0]);
    assert_eq!(date_rows(root, DAYS[0].0).await.1, 1, "one file");

    // With it, the same table and the same run: nothing is planned.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let table = two_parts(root, &[("fireparq.maintenance.optimize", "false")]).await;
    let version = table.version();
    let (status, lines) = job(root, &everything_on).await;
    assert_eq!(status, 0, "{lines:?}");
    assert_eq!(lines[0]["optimize"], true, "the run itself compacts");
    let line = table_line(&lines);
    assert_eq!(
        line["optimize_skipped"],
        "the table property fireparq.maintenance.optimize is false: only the table's own writer \
         adds or removes its data files",
        "{line}"
    );
    assert_eq!(line["dates_to_compact"], serde_json::json!([]), "{line}");
    assert_eq!(line["compacted"], serde_json::json!([]), "{line}");
    assert_eq!(line["errors"], serde_json::json!([]), "{line}");
    assert_eq!(line["conflicts"], serde_json::json!([]), "{line}");
    // No add and no remove but the writer's own two files.
    assert!(optimized_dates(root, "logs").is_empty());
    assert_eq!(logged(root, "logs", "add").len(), 2);
    assert!(logged(root, "logs", "remove").is_empty());
    assert_eq!(line["version_before"], line["version_after"], "{line}");
    let (after, files, ordered) = date_rows(root, DAYS[0].0).await;
    assert_eq!((after, files, ordered), (expected(&rows), 2, true));
    // VACUUM and the checkpoint ran.
    assert_eq!(line["vacuum"]["mode"], "lite", "{line}");
    assert_eq!(line["vacuum"]["files_deleted"], 0, "{line}");
    assert_eq!(
        line["checkpoint_version"],
        serde_json::json!(version),
        "{line}"
    );
    assert!(root.join("logs/_delta_log/_last_checkpoint").exists());

    // The writer replaces a file, as a derive run replaces a date: the next
    // run deletes the replaced file and still compacts nothing.
    let mut table = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    table.load().await.unwrap();
    let snapshot = table.snapshot().unwrap();
    let replaced = snapshot.log_data().iter().next().unwrap();
    let gone = root.join("logs").join(replaced.path().as_ref());
    let operation = DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: None,
        predicate: None,
    };
    CommitBuilder::default()
        .with_actions(vec![Action::Remove(replaced.remove_action(true))])
        .build(Some(snapshot), table.log_store(), operation)
        .await
        .unwrap();
    assert!(gone.exists());
    // A tombstone expires when it is older than the retention (0 h here).
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (status, lines) = job(root, &everything_on).await;
    assert_eq!(status, 0, "{lines:?}");
    let line = table_line(&lines);
    assert_eq!(line["vacuum"]["files_deleted"], 1, "{line}");
    assert!(!gone.exists(), "the replaced file is deleted");
    assert_eq!(line["compacted"], serde_json::json!([]), "{line}");
    assert!(line["optimize_skipped"].is_string(), "{line}");
    assert!(optimized_dates(root, "logs").is_empty());

    // A value that is neither true nor false is no reason to compact, and is
    // reported: the table fails until someone says what was meant.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    two_parts(root, &[("fireparq.maintenance.optimize", "sometimes")]).await;
    let (status, lines) = job(root, &everything_on).await;
    assert_eq!(status, 1, "{lines:?}");
    let line = table_line(&lines);
    assert_eq!(
        line["errors"],
        serde_json::json!([
            "optimize: the table property fireparq.maintenance.optimize is `sometimes`, neither \
             true nor false: the table is not compacted. Set it to false (never compact) or to \
             true"
        ]),
        "{line}"
    );
    assert_eq!(line["compacted"], serde_json::json!([]), "{line}");
    assert_eq!(
        date_rows(root, DAYS[0].0).await.1,
        2,
        "both parts are there"
    );
}

#[tokio::test]
async fn checkpoint_only_runs_keep_the_table_readable_after_log_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rows = writer_order(100, 120, 4);
    // Every commit behind a checkpoint has expired at once.
    let expired = vec![(TableProperty::LogRetentionDuration, "interval 0 seconds")];
    let table = create_table_with(root, "logs", expired).await;
    let table = write(table, &rows[..160], DAYS[0].1).await;
    let table = write(table, &rows[160..320], DAYS[0].1).await;
    let version = table.version().unwrap();
    let commit = |version: u64| root.join(format!("logs/_delta_log/{version:020}.json"));
    assert!(commit(0).exists() && commit(version).exists());

    let (status, lines) = job(root, &[("OPTIMIZE", "0"), ("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    assert!(
        (0..version).all(|version| !commit(version).exists()),
        "the log cleanup deletes the commits behind the checkpoint"
    );
    assert!(commit(version).exists(), "the checkpointed commit stays");
    let (after, files, _) = date_rows(root, DAYS[0].0).await;
    assert_eq!((after, files), (expected(&rows[..320]), 2));

    // A writer appends on top of the checkpoint, and both kinds of run follow.
    let mut table = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    table.load().await.unwrap();
    assert_eq!(table.version(), Some(version));
    write(table, &rows[320..], DAYS[0].1).await;
    let (status, lines) = job(root, &[("OPTIMIZE", "0"), ("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    let (after, files, _) = date_rows(root, DAYS[0].0).await;
    assert_eq!((after, files), (expected(&rows), 3));
    let (status, lines) = job(root, &[("VACUUM", "0")]).await;
    assert_eq!(status, 0, "{lines:?}");
    let (after, files, _) = date_rows(root, DAYS[0].0).await;
    assert_eq!((after, files), (expected(&rows), 1));
}

/// The keys of the `table` line, as they were before dates ran at once.
const TABLE_KEYS: [&str; 14] = [
    "checkpoint_version",
    "compacted",
    "conflicts",
    "dates_to_compact",
    "errors",
    "event",
    "open_date",
    "repairs_deferred",
    "repairs_unsupported",
    "seconds",
    "table",
    "vacuum",
    "version_after",
    "version_before",
];

fn events<'a>(lines: &'a [Value], event: &str) -> Vec<&'a Value> {
    lines.iter().filter(|line| line["event"] == event).collect()
}

/// The table line's `compacted` entries, by date.
fn compacted_by_date(line: &Value) -> BTreeMap<String, Value> {
    line["compacted"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (entry["date"].as_str().unwrap().to_string(), entry.clone()))
        .collect()
}

/// The dates of the table's OPTIMIZE commits, one per commit, from its log.
fn optimized_dates(root: &Path, name: &str) -> Vec<String> {
    let mut dates = Vec::new();
    for entry in std::fs::read_dir(root.join(name).join("_delta_log")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            let action: Value = serde_json::from_str(line).unwrap();
            let info = &action["commitInfo"];
            if info["operation"] != "OPTIMIZE" {
                continue;
            }
            let predicate = info["operationParameters"]["predicate"].as_str().unwrap();
            let predicate: Vec<String> = serde_json::from_str(predicate).unwrap();
            let date = predicate[0]
                .strip_prefix("date = '")
                .and_then(|date| date.strip_suffix('\''))
                .unwrap();
            dates.push(date.to_string());
        }
    }
    dates.sort();
    dates
}

/// Six days of `logs`, each in its writer order: three tagged writer parts a
/// day, but two days (the second and fifth) left out of order by an older
/// compaction. Returns each day's rows.
async fn six_days(root: &Path) -> Vec<Vec<Row>> {
    let mut table = create_logs(root).await;
    let mut days = Vec::new();
    for (index, (_, day)) in DAYS.iter().enumerate() {
        let rows = writer_order(100 + 40 * index as i64, 40, 4);
        if index == 1 || index == 4 {
            table = write(table, &scrambled(&rows, 4), *day).await;
        } else {
            for part in rows.chunks(rows.len() / 3 + 1) {
                table = write_file(table, part, *day, true).await;
            }
        }
        days.push(rows);
    }
    days
}

/// With four at once, the first four dates start from the same version, so
/// three of their commits are rebased over the others'.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dates_compacted_at_once_are_each_compacted_once_as_one_at_a_time() {
    let mut runs = Vec::new();
    for concurrent in ["1", "4"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let days = six_days(root).await;
        let settings = [
            ("OPTIMIZE_CONCURRENT_DATES", concurrent),
            ("OPTIMIZE_REPAIR_DATES", "6"),
        ];
        let (status, lines) = job(root, &settings).await;
        assert_eq!(status, 0, "{lines:?}");
        assert_eq!(
            lines[0]["optimize_concurrent_dates"],
            concurrent.parse::<u64>().unwrap()
        );
        let line = table_line(&lines).clone();
        assert_eq!(line["errors"], serde_json::json!([]), "{line}");
        assert_eq!(line["conflicts"], serde_json::json!([]), "{line}");
        let keys: Vec<&str> = line
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, TABLE_KEYS, "the table line is unchanged");

        // Each date once, in one commit, with its rows in the writer's order.
        let all: Vec<&str> = DAYS.iter().map(|(date, _)| *date).collect();
        assert_eq!(line["dates_to_compact"], serde_json::json!(all), "{line}");
        assert_eq!(optimized_dates(root, "logs"), all);
        for ((date, _), rows) in DAYS.iter().zip(&days) {
            let (after, files, ordered) = date_rows(root, date).await;
            assert_eq!(after, expected(rows), "{date}");
            assert_eq!(files, 1, "{date}");
            assert!(ordered, "{date}");
        }

        // A `date` line per date, before the `table` line: its `compacted`
        // entry, with the table and the seconds it took.
        let compacted = compacted_by_date(&line);
        assert_eq!(compacted.len(), DAYS.len(), "{line}");
        let table_at = lines.iter().position(|line| line["event"] == "table");
        let date_lines = events(&lines, "date");
        assert_eq!(date_lines.len(), DAYS.len(), "{lines:?}");
        for date_line in date_lines {
            let at = lines.iter().position(|line| line == date_line);
            assert!(at < table_at, "{lines:?}");
            let mut fields = date_line.as_object().unwrap().clone();
            assert_eq!(fields.remove("event").unwrap(), "date");
            assert_eq!(fields.remove("table").unwrap(), "logs");
            assert!(fields.remove("seconds").unwrap().as_f64().is_some());
            let date = fields["date"].as_str().unwrap();
            assert_eq!(Value::Object(fields.clone()), compacted[date]);
        }
        assert!(events(&lines, "date_error").is_empty(), "{lines:?}");

        // A second run finds nothing to do and reports no date.
        let (status, lines) = job(root, &settings).await;
        assert_eq!(status, 0, "{lines:?}");
        assert_eq!(
            table_line(&lines)["dates_to_compact"],
            serde_json::json!([])
        );
        assert!(events(&lines, "date").is_empty(), "{lines:?}");
        runs.push(compacted);
    }
    assert_eq!(runs[0], runs[1], "the same compaction one date at a time");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_date_stops_no_other_and_repairs_keep_their_budget() {
    let mut runs = Vec::new();
    for concurrent in ["1", "4"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        // Four days out of order; the newest has two logs that tie on the key.
        let days: Vec<Vec<Row>> = (0..4)
            .map(|index| writer_order(100 + 40 * index, 40, 4))
            .collect();
        let mut table = create_logs(root).await;
        for (index, rows) in days.iter().enumerate() {
            let mut rows = scrambled(rows, 4);
            if index == 3 {
                let tie = rows.iter().position(|row| row.0 == 230).unwrap();
                rows.insert(tie, rows[tie]);
            }
            table = write(table, &rows, DAYS[index].1).await;
        }
        let settings = [
            ("OPTIMIZE_CONCURRENT_DATES", concurrent),
            ("OPTIMIZE_REPAIR_DATES", "2"),
        ];

        // A dry run plans two repairs, the newest days, and compacts nothing.
        let mut dry_run = settings.to_vec();
        dry_run.push(("DRY_RUN", "1"));
        let (status, lines) = job(root, &dry_run).await;
        assert_eq!(status, 0, "{lines:?}");
        let line = table_line(&lines);
        assert_eq!(
            line["dates_to_compact"],
            serde_json::json!([DAYS[2].0, DAYS[3].0]),
            "{line}"
        );
        assert_eq!(line["repairs_deferred"], 2, "{line}");
        assert!(events(&lines, "date").is_empty(), "{lines:?}");

        // The newest day fails and gives its repair turn back: the next two
        // days are repaired, the oldest is left for a later run.
        let (status, lines) = job(root, &settings).await;
        assert_eq!(status, 1, "the tie fails the table: {lines:?}");
        let line = table_line(&lines).clone();
        let errors = line["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 1, "{line}");
        assert!(errors[0]
            .as_str()
            .unwrap()
            .contains("tie on the row-order key"));
        assert_eq!(line["conflicts"], serde_json::json!([]), "{line}");
        assert_eq!(line["repairs_deferred"], 1, "{line}");
        assert_eq!(
            line["dates_to_compact"],
            serde_json::json!([DAYS[1].0, DAYS[2].0, DAYS[3].0]),
            "{line}"
        );
        let failed = events(&lines, "date_error");
        assert_eq!(failed.len(), 1, "{lines:?}");
        assert_eq!(failed[0]["date"], DAYS[3].0);
        assert_eq!(failed[0]["conflict"], false);
        assert_eq!(failed[0]["error"], errors[0]);
        let committed: Vec<&str> = events(&lines, "date")
            .iter()
            .map(|line| line["date"].as_str().unwrap())
            .collect();
        assert_eq!(committed.len(), 2, "{lines:?}");
        assert_eq!(optimized_dates(root, "logs"), [DAYS[1].0, DAYS[2].0]);
        for index in [1, 2] {
            let (after, files, ordered) = date_rows(root, DAYS[index].0).await;
            assert_eq!((after, files), (expected(&days[index]), 1));
            assert!(ordered);
        }
        for index in [0, 3] {
            assert!(!date_rows(root, DAYS[index].0).await.2, "left as it is");
        }
        let mut line = line;
        for key in ["seconds", "version_after", "checkpoint_version"] {
            line.as_object_mut().unwrap().remove(key);
        }
        let compacted = compacted_by_date(&line);
        line.as_object_mut().unwrap().remove("compacted");
        runs.push((line, compacted));
    }
    assert_eq!(runs[0], runs[1], "the same outcome one date at a time");
}

/// The Parquet files in a date's directory of `logs`, named in the log or not.
fn files_on_disk(root: &Path, date: &str) -> usize {
    std::fs::read_dir(root.join("logs").join(format!("date={date}")))
        .unwrap()
        .filter(|entry| {
            let path = entry.as_ref().unwrap().path();
            path.extension()
                .is_some_and(|extension| extension == "parquet")
        })
        .count()
}

async fn version(root: &Path) -> i64 {
    let mut table = DeltaTable::new(Lake::local(root).unwrap().log_store("logs").unwrap());
    table.load().await.unwrap();
    i64::try_from(table.version().unwrap()).unwrap()
}

/// A compaction of `date` of `logs`, from `table` as it is, as the job runs it.
fn compaction<'a>(table: &'a DeltaTable, date: &'a str) -> Compaction<'a> {
    Compaction {
        table,
        name: "logs",
        date,
        target: NonZeroU64::new(1 << 30).unwrap(),
        properties: WriterProperties::default(),
        window_bytes: 256 << 20,
        commit: CommitProperties::default(),
    }
}

/// Two jobs that compact the same date from the same snapshot (#717): delta-rs
/// would rebase the second over the first, whose `remove` actions it ignores
/// (`dataChange: false`), and commit the date's rows twice.
#[tokio::test]
async fn two_compactions_of_a_date_from_one_snapshot_commit_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (date, day) = DAYS[0];
    let rows = writer_order(26_000_000, 90, 10);
    let mut table = create_logs(root).await;
    for part in rows.chunks(300) {
        table = write_file(table, part, day, true).await;
    }
    let before = version(root).await;
    let (first, second) = (table.clone(), table.clone());
    let bins = plan(date_files(&first, date).unwrap(), 1 << 30);
    assert_eq!(bins.len(), 1);
    assert_eq!(bins[0].files.len(), 3);

    let done = compaction(&first, date).run(&bins).await.unwrap();
    assert_eq!(
        (done.files_removed, done.files_added, done.rows),
        (3, 1, 900)
    );
    let lost = compaction(&second, date).run(&bins).await.unwrap_err();
    assert!(is_conflict(&lost), "reported as a conflict: {lost}");
    assert!(
        matches!(
            lost,
            DeltaTableError::Transaction {
                source: TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentDeleteDelete
                )
            }
        ),
        "{lost:?}"
    );

    let (after, files, ordered) = date_rows(root, date).await;
    assert_eq!(
        after,
        expected(&rows),
        "each row once, in the writer's order"
    );
    assert_eq!((files, ordered), (1, true));
    assert_eq!(version(root).await, before + 1, "one commit");
    // The three parts and the first compaction's file: the second deleted its
    // own, which nothing names.
    assert_eq!(files_on_disk(root, date), 4);
}

/// The writer appends to the date, and to the next one, after the date was
/// planned: the compaction commits on top of both and keeps the late part.
#[tokio::test]
async fn a_compaction_commits_on_top_of_appends_to_its_date() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (date, day) = DAYS[0];
    let rows = writer_order(26_000_000, 60, 10);
    let late = writer_order(26_000_060, 30, 10);
    let mut table = create_logs(root).await;
    for part in rows.chunks(300) {
        table = write_file(table, part, day, true).await;
    }
    let planned = table.clone();
    let bins = plan(date_files(&planned, date).unwrap(), 1 << 30);
    let table = write_file(table, &late, day, true).await;
    write_file(table, &writer_order(26_000_090, 10, 10), DAYS[1].1, true).await;
    let before = version(root).await;

    let done = compaction(&planned, date).run(&bins).await.unwrap();
    assert_eq!((done.files_removed, done.files_added), (2, 1));
    let (after, files, ordered) = date_rows(root, date).await;
    let all: Vec<Row> = rows.iter().chain(&late).copied().collect();
    assert_eq!(after, expected(&all));
    assert_eq!(
        (files, ordered),
        (2, true),
        "the compacted file and the late part"
    );
    assert_eq!(version(root).await, before + 1);
}

/// What another job commits to a date between this job's plan of it and the
/// reload this job starts the date from.
enum Meanwhile<'a> {
    /// Another run of the job compacts the date, from the same plan.
    Compacted,
    /// A job that rewrites dates replaces the date's files by these rows.
    Rewritten(&'a [Row]),
}

/// What a compaction of a date from a stale plan did, and the date after it.
struct Stale {
    /// Files removed and added and rows written, or its error.
    result: Result<(usize, usize, u64), DeltaTableError>,
    rows: Vec<(Row, String)>,
    /// The date's active files.
    files: usize,
    on_disk: usize,
    /// Commits to the table by the stale compaction.
    commits: i64,
}

/// Three writer parts of a date, planned as the job plans them: from the table
/// it opened. `meanwhile` then commits, and the job reloads its table, as it
/// does after each commit of its own and before it starts the next date
/// (`dates.rs`). With `raced`, the writer appends to another date after that
/// reload, so the compaction's first attempt loses its race. Then the planned
/// bins are compacted from the reloaded table.
async fn stale_plan(root: &Path, rows: &[Row], meanwhile: Meanwhile<'_>, raced: bool) -> Stale {
    let (date, day) = DAYS[0];
    let mut table = create_logs(root).await;
    for part in rows.chunks(300) {
        table = write_file(table, part, day, true).await;
    }
    let planned = table.clone();
    let bins = plan(date_files(&planned, date).unwrap(), 1 << 30);
    assert_eq!(bins.len(), 1);
    assert_eq!(bins[0].files.len(), 3);

    match meanwhile {
        Meanwhile::Compacted => {
            compaction(&table, date).run(&bins).await.unwrap();
            table.load().await.unwrap();
        }
        Meanwhile::Rewritten(rewritten) => table = replace_date(table, rewritten, day).await,
    }
    let mut reloaded = planned.clone();
    reloaded.update_state().await.unwrap();
    assert_eq!(reloaded.version(), table.version(), "reloaded past it");
    if raced {
        write_file(table, &writer_order(26_000_090, 10, 10), DAYS[1].1, true).await;
    }
    let before = version(root).await;

    let result = compaction(&reloaded, date)
        .run(&bins)
        .await
        .map(|done| (done.files_removed, done.files_added, done.rows));
    let (rows, files, _) = date_rows(root, date).await;
    Stale {
        result,
        rows,
        files,
        on_disk: files_on_disk(root, date),
        commits: version(root).await - before,
    }
}

/// The stale compaction committed nothing and left no file: the date holds
/// `date_holds` in one file, and `on_disk` files.
fn assert_dropped(stale: &Stale, date_holds: &[Row], on_disk: usize) {
    assert_eq!(
        (stale.rows.len(), stale.files, stale.commits),
        (date_holds.len(), 1, 0),
        "rows and active files of the date, and commits of the stale plan, which did {:?}",
        stale.result
    );
    let lost = stale.result.as_ref().unwrap_err();
    assert!(is_conflict(lost), "reported as a conflict: {lost}");
    assert_eq!(stale.rows, expected(date_holds), "the date is unchanged");
    assert_eq!(stale.on_disk, on_disk, "no file of the stale compaction");
}

/// The job plans every date of a table from the table it opened, and starts a
/// later date from the table as reloaded after its own commits. A compaction of
/// that date by another run, committed in between, is in the reloaded table: no
/// commit after it names the date's files, and delta-rs accepts a `remove` of a
/// file that is not active. Committing the plan would put the date's rows back
/// beside the other run's file (#717 again, between two runs with a backlog).
#[tokio::test]
async fn a_plan_of_a_date_another_run_compacted_since_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let rows = writer_order(26_000_000, 90, 10);
    let stale = stale_plan(dir.path(), &rows, Meanwhile::Compacted, false).await;
    // The three parts and the other run's file.
    assert_dropped(&stale, &rows, 4);
}

/// The same when the stale compaction's first attempt loses its race to an
/// append to another date: the commits that won it don't name the date's files
/// either.
#[tokio::test]
async fn a_stale_plan_is_a_conflict_after_a_lost_race_too() {
    let dir = tempfile::tempdir().unwrap();
    let rows = writer_order(26_000_000, 90, 10);
    let stale = stale_plan(dir.path(), &rows, Meanwhile::Compacted, true).await;
    assert_dropped(&stale, &rows, 4);
}

/// The same when another job rewrote the date (a `remove` of each of its files
/// with `dataChange: true`, and new rows): the plan's rows are not put back
/// beside the new ones.
#[tokio::test]
async fn a_plan_of_a_date_rewritten_since_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let rows = writer_order(26_000_000, 90, 10);
    let rewritten = writer_order(26_000_000, 90, 5);
    let stale = stale_plan(dir.path(), &rows, Meanwhile::Rewritten(&rewritten), false).await;
    // The three parts and the file that replaced them.
    assert_dropped(&stale, &rewritten, 4);
}

/// The stdout of a run that, at its first `date` line (its first date is
/// committed, and its table not reloaded yet), waits for another whole run of
/// the job on the same lake: `other` is that run's status and lines.
struct WithAnotherRun<'a> {
    root: &'a Path,
    settings: &'a [(&'a str, &'a str)],
    out: Vec<u8>,
    other: Option<(i32, Vec<Value>)>,
}

impl Write for WithAnotherRun<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.out.extend_from_slice(buf);
        let committed = self
            .out
            .strip_suffix(b"\n")
            .and_then(|lines| lines.rsplit(|byte| *byte == b'\n').next())
            .and_then(|line| serde_json::from_slice::<Value>(line).ok())
            .is_some_and(|line| line["event"] == "date");
        if committed && self.other.is_none() {
            let (root, settings) = (self.root, self.settings);
            // On a thread and a runtime of its own: this thread is inside the
            // first run, which goes on when the other is done.
            let other = || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(job(root, settings))
            };
            self.other = Some(std::thread::scope(|scope| {
                scope.spawn(other).join().unwrap()
            }));
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two runs of the job over a table with three dates to compact. The first
/// plans the three and commits the newest; before it reloads its table, the
/// second compacts the two dates left. The first then starts them from the
/// reloaded table, with its plan of before: each is a conflict, and every date
/// keeps its rows once.
#[tokio::test]
async fn two_runs_of_a_backlog_compact_each_date_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut table = create_logs(root).await;
    let mut days = Vec::new();
    for (index, (_, day)) in DAYS[..3].iter().enumerate() {
        let rows = writer_order(26_000_000 + 90 * index as i64, 90, 10);
        for part in rows.chunks(300) {
            table = write_file(table, part, *day, true).await;
        }
        days.push(rows);
    }
    let dates: Vec<&str> = DAYS[..3].iter().map(|(date, _)| *date).collect();
    // No VACUUM: the parts a compaction removed stay on disk, as they do for
    // the table's retention.
    let settings = [("VACUUM", "0")];
    let mut out = WithAnotherRun {
        root,
        settings: &settings,
        out: Vec::new(),
        other: None,
    };
    let status = job_to(root, "logs", &settings, &mut out).await;
    let lines = json_lines(out.out);
    let (other_status, other_lines) = out.other.expect("the first run committed a date");
    assert_eq!(other_status, 0, "{other_lines:?}");
    assert_eq!(
        table_line(&other_lines)["dates_to_compact"],
        serde_json::json!(dates[..2]),
        "the second run compacted the dates the first had not started"
    );

    let mut found = Vec::new();
    for date in &dates {
        let (rows, files, _) = date_rows(root, date).await;
        found.push((*date, rows.len(), files));
    }
    let once: Vec<(&str, usize, usize)> = dates.iter().map(|date| (*date, 900, 1)).collect();
    assert_eq!(
        found, once,
        "rows and active files of each date; the first run: {lines:?}"
    );
    for (date, rows) in dates.iter().zip(&days) {
        let (after, _, ordered) = date_rows(root, date).await;
        assert_eq!(after, expected(rows), "{date}");
        assert!(ordered, "{date}");
        // The three parts and one compacted file.
        assert_eq!(files_on_disk(root, date), 4, "{date}");
    }
    assert_eq!(optimized_dates(root, "logs"), dates, "one commit a date");

    assert_eq!(status, 0, "a conflict fails no run: {lines:?}");
    let line = table_line(&lines);
    assert_eq!(line["errors"], serde_json::json!([]), "{line}");
    assert_eq!(line["conflicts"].as_array().unwrap().len(), 2, "{line}");
    assert_eq!(line["dates_to_compact"], serde_json::json!(dates), "{line}");
    let committed: Vec<&str> = events(&lines, "date")
        .iter()
        .map(|line| line["date"].as_str().unwrap())
        .collect();
    assert_eq!(committed, dates[2..], "{lines:?}");
    let lost = events(&lines, "date_error");
    let lost_dates: Vec<&str> = lost
        .iter()
        .map(|line| line["date"].as_str().unwrap())
        .collect();
    assert_eq!(lost_dates, [dates[1], dates[0]], "{lines:?}");
    assert!(lost.iter().all(|line| line["conflict"] == true), "{lost:?}");
}
