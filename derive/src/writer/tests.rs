//! Tests of the file writer on tables on disk: where a file ends, what its
//! log entry says, and what its footer holds. A file's rows and statistics
//! are compared with what a read of the file from disk finds.

use std::collections::BTreeSet;
use std::path::Path;

use chrono::DateTime;
use deltalake_core::arrow::array::TimestampMicrosecondArray;
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::basic::Compression;
use deltalake_core::parquet::file::metadata::ParquetMetaData;
use fireparq_maintenance::compact::ROW_ORDER_TAG;
use serde_json::json;

use super::*;
use crate::tables::{erc20_transfers, native_transfers};
use crate::testing::cut;
use crate::testing::derived::{
    create, day, file_batch, files_on_disk, rows, temp_root, time_of, values, write, write_files,
    N, SPEC,
};

/// The statistics of a file's log entry.
fn stats(file: &Add) -> Value {
    serde_json::from_str(file.stats.as_deref().expect("statistics")).expect("JSON")
}

/// The first and last block a file's log entry says it holds.
fn blocks_of(file: &Add) -> (i64, i64) {
    let stats = stats(file);
    let bound = |kind: &str| stats[kind][BLOCK_NUM].as_i64().expect("a bound");
    (bound("minValues"), bound("maxValues"))
}

fn footer(path: &Path) -> std::sync::Arc<ParquetMetaData> {
    let file = std::fs::File::open(path).unwrap();
    ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .metadata()
        .clone()
}

/// `batch` in consecutive pieces of `size` rows.
fn pieces(batch: &RecordBatch, size: usize) -> Vec<RecordBatch> {
    let ends: Vec<usize> = (size..batch.num_rows()).step_by(size).collect();
    cut(batch, &ends)
}

#[test]
fn the_rows_of_a_block_range_are_counted_from_running_totals() {
    // Blocks 10 (2 rows), 11 (none), 12 (3 rows), 15 (1 row).
    let rows = BlockRows::of(&[10, 10, 12, 12, 12, 15]);
    assert_eq!(rows.rows(), 6);
    assert_eq!(rows.rows_in(10, 15), 6);
    assert_eq!(rows.rows_in(10, 10), 2);
    assert_eq!(rows.rows_in(11, 11), 0);
    assert_eq!(rows.rows_in(11, 12), 3);
    assert_eq!(rows.rows_in(12, 14), 3);
    assert_eq!(rows.rows_in(13, 15), 1);
    assert_eq!(rows.rows_in(0, 9), 0);
    assert_eq!(rows.rows_in(16, i64::MAX), 0);
    assert_eq!(rows.rows_in(i64::MIN, i64::MAX), 6);
    // An empty range, and no rows at all.
    assert_eq!(rows.rows_in(12, 11), 0);
    assert_eq!(BlockRows::default().rows_in(0, 100), 0);
    // Counted in pieces, a block going on from one piece to the next.
    let mut pieces = BlockRows::default();
    pieces.count(&[10, 10, 12]);
    pieces.count(&[12, 12, 15]);
    assert_eq!(pieces, rows);
}

#[tokio::test]
async fn a_file_ends_only_where_a_block_ends_once_it_holds_the_rows_asked_for() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    // Six blocks of three rows, handed over four rows at a time, so that
    // batches end inside blocks; a file is full at five rows.
    let all = rows(&SPEC, 100..=105, 3, "a");
    let written = write_files(&table, day(20), FileKind::Append, 5, &pieces(&all, 4)).await;

    // Five rows are reached inside block 101: the file goes on to its end.
    let ranges: Vec<(i64, i64)> = written.files.iter().map(blocks_of).collect();
    assert_eq!(ranges, [(100, 101), (102, 103), (104, 105)]);
    assert_eq!(written.rows, 18);
    assert_eq!(written.blocks.rows_in(100, 105), 18);
    assert_eq!(written.blocks.rows_in(102, 103), 6);

    // The files hold the rows as they came, in the order of the files.
    let mut read = Vec::new();
    for file in &written.files {
        let batch = file_batch(&root.join(SPEC.name).join(&file.path));
        assert_eq!(batch.schema(), SPEC.file_schema());
        assert_eq!(stats(file)["numRecords"], json!(batch.num_rows()));
        read.extend(values(&SPEC, &batch));
    }
    assert_eq!(read, values(&SPEC, &all));
}

#[tokio::test]
async fn a_block_is_never_split_whatever_its_size_and_however_the_batches_fall() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    // A block of seven rows where a file is full at two, then small blocks.
    let big = rows(&SPEC, 100..=100, 7, "a");
    let small = rows(&SPEC, 101..=104, 1, "a");
    let all = concat_batches(&SPEC.file_schema(), [&big, &small]).unwrap();
    for size in [1, 2, 3, 5, 11] {
        let written = write_files(&table, day(20), FileKind::Whole, 2, &pieces(&all, size)).await;
        let ranges: Vec<(i64, i64)> = written.files.iter().map(blocks_of).collect();
        assert_eq!(
            ranges,
            [(100, 100), (101, 102), (103, 104)],
            "batches of {size} rows"
        );
        let records: Vec<Value> = written
            .files
            .iter()
            .map(|file| stats(file)["numRecords"].clone())
            .collect();
        assert_eq!(records, [json!(7), json!(2), json!(2)]);
    }
}

#[tokio::test]
async fn a_full_file_ends_when_the_next_batch_starts_another_block() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    // The first batch fills the file exactly at the end of block 101.
    let first = rows(&SPEC, 100..=101, 2, "a");
    let second = rows(&SPEC, 102..=102, 2, "a");
    let written = write_files(&table, day(20), FileKind::Append, 4, &[first, second]).await;
    let ranges: Vec<(i64, i64)> = written.files.iter().map(blocks_of).collect();
    assert_eq!(ranges, [(100, 101), (102, 102)]);

    // And goes on when the next batch goes on in the same block.
    let first = rows(&SPEC, 100..=101, 2, "a");
    let more = rows(&SPEC, 101..=101, 1, "b");
    let written = write_files(&table, day(20), FileKind::Append, 4, &[first, more]).await;
    let ranges: Vec<(i64, i64)> = written.files.iter().map(blocks_of).collect();
    assert_eq!(ranges, [(100, 101)]);
    assert_eq!(written.rows, 5);
}

#[tokio::test]
async fn a_step_without_a_row_writes_no_file() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let writer = FileWriter::new(&table, day(20), FileKind::Append, 10).unwrap();
    assert_eq!(writer.rows(), 0);
    let written = writer.finish().await.unwrap();
    assert_eq!(written, Written::nothing(day(20), FileKind::Append));
    assert!(files_on_disk(&root, SPEC.name).is_empty());
}

#[tokio::test]
async fn a_file_is_in_its_date_under_a_name_of_its_own_and_tagged_with_its_kind_and_version() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let mut names = BTreeSet::new();
    for (date, kind) in [(day(20), FileKind::Append), (day(21), FileKind::Whole)] {
        let written = write_files(&table, date, kind, 4, &[rows(&SPEC, 100..=103, 2, "a")]).await;
        assert_eq!((written.date, written.kind), (date, kind));
        assert_eq!(written.files.len(), 2);
        for file in &written.files {
            let (directory, name) = file.path.split_once('/').expect("a directory and a name");
            assert_eq!(directory, format!("date={date}"));
            assert!(name.ends_with(".zstd.parquet"), "{name}");
            // Never the name of a part of `fireparq build`.
            assert!(!name.starts_with("part-v1-"), "{name}");
            assert!(names.insert(name.to_owned()), "{name} is used twice");
            assert_eq!(
                file.partition_values,
                HashMap::from([("date".to_owned(), Some(date.to_string()))])
            );
            let tags = file.tags.clone().expect("tags");
            assert_eq!(
                tags,
                HashMap::from([
                    (DECODER_VERSION_TAG.to_owned(), Some(N.to_string())),
                    (KIND_TAG.to_owned(), Some(kind.label().to_owned())),
                ])
            );
            assert!(!tags.contains_key(ROW_ORDER_TAG));
            // What the commit decides: the writer always says a data change.
            assert!(file.data_change);
            assert!(root.join(SPEC.name).join(&file.path).is_file());
            let on_disk = std::fs::metadata(root.join(SPEC.name).join(&file.path)).unwrap();
            assert_eq!(file.size, i64::try_from(on_disk.len()).unwrap());
        }
    }
    assert_eq!(files_on_disk(&root, SPEC.name).len(), 4);
}

/// A timestamp statistic (`2026-09-21T16:26:40.000Z`), in microseconds.
fn micros(text: &Value) -> i64 {
    DateTime::parse_from_rfc3339(text.as_str().expect("a timestamp"))
        .expect("an RFC 3339 time")
        .timestamp_micros()
}

#[tokio::test]
async fn the_statistics_of_a_file_are_what_a_read_of_the_file_finds() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let written = write_files(
        &table,
        day(20),
        FileKind::Whole,
        7,
        &pieces(&rows(&SPEC, 100..=109, 3, "a"), 5),
    )
    .await;
    assert_eq!(written.files.len(), 4);
    for file in &written.files {
        let batch = file_batch(&root.join(SPEC.name).join(&file.path));
        let blocks: Vec<i64> = values(&SPEC, &batch).iter().map(|row| row.0).collect();
        let times = batch
            .column_by_name("timestamp")
            .and_then(|column| column.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .expect("the block time");
        let (first, last) = (blocks[0], blocks[blocks.len() - 1]);
        let stats = stats(file);
        assert_eq!(stats["numRecords"], json!(batch.num_rows()));
        assert_eq!(stats["minValues"][BLOCK_NUM], json!(first));
        assert_eq!(stats["maxValues"][BLOCK_NUM], json!(last));
        assert_eq!(
            micros(&stats["minValues"]["timestamp"]),
            times.values().iter().copied().min().unwrap()
        );
        assert_eq!(
            micros(&stats["maxValues"]["timestamp"]),
            times.values().iter().copied().max().unwrap()
        );
        assert_eq!(micros(&stats["minValues"]["timestamp"]), time_of(first));
        assert_eq!(micros(&stats["maxValues"]["timestamp"]), time_of(last));
        assert_eq!(
            stats["nullCount"],
            json!({BLOCK_NUM: 0, "timestamp": 0}),
            "null counts of the two statistics columns and of no other"
        );
        // Bounds of the statistics columns only.
        for kind in ["minValues", "maxValues"] {
            let columns: Vec<&String> = stats[kind].as_object().unwrap().keys().collect();
            assert_eq!(columns, [BLOCK_NUM, "timestamp"]);
        }
    }
    // The files' counts are the step's.
    let records: u64 = written
        .files
        .iter()
        .map(|file| stats(file)["numRecords"].as_u64().unwrap())
        .sum();
    assert_eq!((records, written.rows, written.blocks.rows()), (30, 30, 30));
}

#[test]
fn the_properties_are_those_of_the_design() {
    let event = |name: &str| *crate::tables::find(name).expect("a registered table");
    for (spec, bloom) in [
        (
            erc20_transfers::SPEC,
            vec!["tx_hash", "contract_address", "from", "to"],
        ),
        (native_transfers::SPEC, vec!["tx_hash", "from", "to"]),
        // An event's table: the log's two, and its `address` and `bytes32`
        // parameters, whatever they are called. Not `block_id`, `tx_from` or
        // `tx_to`, and no number.
        (
            event("uniswap_v2_pair_evt_sync"),
            vec!["tx_hash", "contract_address"],
        ),
        (
            event("uniswap_v2_pair_evt_swap"),
            vec!["tx_hash", "contract_address", "sender", "to"],
        ),
        (
            event("uniswap_v4_pool_manager_evt_initialize"),
            vec![
                "tx_hash",
                "contract_address",
                "id",
                "currency0",
                "currency1",
                "hooks",
            ],
        ),
        (
            event("uniswap_v4_pool_manager_evt_modify_liquidity"),
            vec!["tx_hash", "contract_address", "id", "sender", "salt"],
        ),
    ] {
        assert_eq!(spec.bloom_columns(), bloom, "{}", spec.name);
        let properties = properties(&spec).unwrap();
        assert_eq!(
            properties.max_row_group_row_count(),
            Some(65_536),
            "{}",
            spec.name
        );
        let column = |name: &str| ColumnPath::new(vec![name.to_owned()]);
        assert_eq!(
            properties.compression(&column("amount")),
            Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
        );
        // `block_num` is the first column of both tables.
        assert_eq!(spec.columns[0].name, BLOCK_NUM);
        assert_eq!(
            properties.sorting_columns(),
            Some(&vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false
            }])
        );
        for field in spec.columns {
            let filter = properties.bloom_filter_properties(&column(field.name));
            if bloom.contains(&field.name) {
                let filter = filter.unwrap_or_else(|| panic!("a filter on {}", field.name));
                assert_eq!((filter.fpp(), filter.ndv()), (0.01, 65_536));
            } else {
                assert!(filter.is_none(), "no filter on {}", field.name);
            }
        }
        let keys: Vec<(String, Option<String>)> = properties
            .key_value_metadata()
            .unwrap()
            .iter()
            .map(|pair| (pair.key.clone(), pair.value.clone()))
            .collect();
        assert_eq!(
            keys,
            [
                (
                    "firehose-parquet.derive.table".to_owned(),
                    Some(spec.name.to_owned())
                ),
                (
                    "firehose-parquet.derive.decoder_version".to_owned(),
                    Some(spec.decoder_version.to_string())
                ),
            ]
        );
    }
}

#[tokio::test]
async fn the_footer_has_the_row_groups_filters_order_and_keys() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    // More rows than one row group holds.
    let written = write(
        &table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 1..=7_000, 10, "a"),
    )
    .await;
    assert_eq!(written.files.len(), 1);
    let metadata = footer(&root.join(SPEC.name).join(&written.files[0].path));
    let groups: Vec<i64> = metadata
        .row_groups()
        .iter()
        .map(|group| group.num_rows())
        .collect();
    assert_eq!(groups, [65_536, 70_000 - 65_536]);
    let schema = metadata.file_metadata().schema_descr();
    for group in metadata.row_groups() {
        assert_eq!(
            group.sorting_columns(),
            Some(&vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false
            }])
        );
        for (at, column) in group.columns().iter().enumerate() {
            let name = schema.column(at).name().to_owned();
            assert!(
                matches!(column.compression(), Compression::ZSTD(_)),
                "{name}"
            );
            assert!(column.statistics().is_some(), "statistics of {name}");
            let filter = column.bloom_filter_offset().is_some();
            assert_eq!(filter, BLOOM_COLUMNS.contains(&name.as_str()), "{name}");
            // Bounded: at most what 65,536 distinct values need at 1%.
            if let Some(length) = column.bloom_filter_length() {
                assert!(length <= 128 * 1024 + 64, "{name}: {length} bytes");
            }
        }
    }
    let keys = metadata.file_metadata().key_value_metadata().unwrap();
    let value = |key: &str| {
        keys.iter()
            .find(|pair| pair.key == key)
            .and_then(|pair| pair.value.clone())
    };
    assert_eq!(value(TABLE_KEY), Some(SPEC.name.to_owned()));
    assert_eq!(value(DECODER_VERSION_KEY), Some(N.to_string()));
    // The statistics of the log entry are the footer's, over both groups.
    assert_eq!(stats(&written.files[0])["numRecords"], json!(70_000));
    assert_eq!(blocks_of(&written.files[0]), (1, 7_000));
}

#[tokio::test]
async fn a_small_file_stores_filters_of_the_size_its_values_need() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let written = write(
        &table,
        day(20),
        FileKind::Append,
        &rows(&SPEC, 1..=4, 2, "a"),
    )
    .await;
    let metadata = footer(&root.join(SPEC.name).join(&written.files[0].path));
    let group = metadata.row_group(0);
    let filtered: Vec<i32> = group
        .columns()
        .iter()
        .filter(|column| column.bloom_filter_offset().is_some())
        .map(|column| column.bloom_filter_length().expect("a length"))
        .collect();
    assert_eq!(filtered.len(), BLOOM_COLUMNS.len());
    // Eight values: far below the 128 KiB a full row group reserves.
    assert!(filtered.iter().all(|length| *length < 1024), "{filtered:?}");
    assert!(written.files[0].size < 64 * 1024);
}

#[tokio::test]
async fn rows_that_go_back_a_block_or_have_other_columns_are_refused() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let mut writer = FileWriter::new(&table, day(20), FileKind::Append, 10).unwrap();
    writer.take(&rows(&SPEC, 105..=106, 1, "a")).await.unwrap();
    // Across batches.
    assert_eq!(
        writer.take(&rows(&SPEC, 105..=105, 1, "a")).await,
        Err(WriteError::Order {
            previous: 106,
            block: 105
        })
    );
    // Within a batch.
    let forward = rows(&SPEC, 107..=108, 1, "a");
    let backward = concat_batches(
        &SPEC.file_schema(),
        [&forward.slice(1, 1), &forward.slice(0, 1)],
    )
    .unwrap();
    assert_eq!(
        writer.take(&backward).await,
        Err(WriteError::Order {
            previous: 108,
            block: 107
        })
    );
    // A batch of another table.
    let other = rows(&native_transfers::SPEC, 110..=110, 1, "a");
    let refused = writer.take(&other).await.unwrap_err();
    assert!(matches!(refused, WriteError::Schema(_)), "{refused}");
    // Through the sink, the error is the writer's own.
    let refused = writer.write(other).await.unwrap_err();
    assert!(refused.to_string().contains("a defect of fireparq derive"));
    writer.abort().await;
    assert!(files_on_disk(&root, SPEC.name).is_empty());
}

#[tokio::test]
async fn a_restart_forgets_the_rows_and_deletes_what_was_written_of_them() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let mut writer = FileWriter::new(&table, day(20), FileKind::Whole, 2).unwrap();
    // Two closed files and an open one.
    writer
        .write(rows(&SPEC, 100..=104, 1, "first"))
        .await
        .unwrap();
    assert_eq!(writer.rows(), 5);
    assert_eq!(files_on_disk(&root, SPEC.name).len(), 2);

    writer.restart().await.unwrap();
    assert_eq!(writer.rows(), 0);
    assert!(files_on_disk(&root, SPEC.name).is_empty());

    // The step is read again from its first block: a lower block is no
    // longer "going back".
    let again = rows(&SPEC, 100..=102, 1, "second");
    writer.write(again.clone()).await.unwrap();
    let written = writer.finish().await.unwrap();
    assert_eq!(written.rows, 3);
    assert_eq!(written.blocks, BlockRows::of(&[100, 101, 102]));
    let on_disk = files_on_disk(&root, SPEC.name);
    assert_eq!(on_disk.len(), 2);
    let mut read = Vec::new();
    for file in &written.files {
        assert!(on_disk.contains(&file.path));
        read.extend(values(
            &SPEC,
            &file_batch(&root.join(SPEC.name).join(&file.path)),
        ));
    }
    assert_eq!(read, values(&SPEC, &again));
}

#[tokio::test]
async fn deleting_files_is_best_effort_and_counts_what_went() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let written = write_files(
        &table,
        day(20),
        FileKind::Append,
        1,
        &[rows(&SPEC, 100..=102, 1, "a")],
    )
    .await;
    assert_eq!(written.files.len(), 3);
    // One of them is gone already: a delete the store refuses.
    std::fs::remove_file(root.join(SPEC.name).join(&written.files[1].path)).unwrap();
    let deleted = delete_files(&table.data_store(), &written.files).await;
    assert_eq!(deleted, 2);
    assert!(files_on_disk(&root, SPEC.name).is_empty());
    assert_eq!(delete_files(&table.data_store(), &written.files).await, 0);
}

#[tokio::test]
async fn a_writer_is_made_once_and_writes_apart_from_the_table() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    // Two dates written at once by tasks that do not hold the table.
    let mut tasks = Vec::new();
    for (date, blocks) in [(day(20), 100..=150), (day(21), 200..=250)] {
        let mut writer = FileWriter::new(&table, date, FileKind::Whole, 40).unwrap();
        tasks.push(tokio::spawn(async move {
            for piece in pieces(&rows(&SPEC, blocks, 2, "a"), 7) {
                writer.write(piece).await.unwrap();
            }
            writer.finish().await.unwrap()
        }));
    }
    drop(table);
    for task in tasks {
        let written = task.await.unwrap();
        assert_eq!(written.rows, 102);
        assert_eq!(written.files.len(), 3);
        assert!(written
            .files
            .iter()
            .all(|file| file.path.starts_with(&format!("date={}/", written.date))));
    }
}
