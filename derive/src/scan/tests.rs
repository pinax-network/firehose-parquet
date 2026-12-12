//! Tests of the reads: the pieces on hand-made batches, then whole steps on
//! small lakes on disk, compared with the rules run in memory over the same
//! rows.

use std::sync::Arc;

use deltalake_core::arrow::array::ArrayRef;
use deltalake_core::arrow::datatypes::{DataType as ArrowType, Field};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::arrow::ArrowWriter;
use deltalake_core::parquet::file::properties::{EnabledStatistics, WriterProperties};

use super::*;
use crate::source::FileOrder;
use crate::tables::event::Event;
use crate::tables::protocols::{uniswap_v2, uniswap_v3, uniswap_v4};
use crate::tables::testing::{
    self as rows, address, calls, canonical, cells, logs, mixed_calls, mixed_logs,
    mixed_transactions, reordered, retyped, split, with_null, without, Call, Log,
};
use crate::tables::{self, erc20_transfers, native_transfers, TRANSACTIONS};
use crate::testing::bucket::Bucket;
use crate::testing::{
    blocks, extended_blocks, lookup, transactions, Block, Chain, ChainRows, Collected, FileSpec,
    Lake, Transaction,
};

/// September `day`, 2026.
fn day(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 9, day).unwrap()
}

// ---------------------------------------------------------------------------
// The pieces
// ---------------------------------------------------------------------------

/// A batch of `block_num` and the given key columns, each row a block and
/// its key values.
fn keyed(key: &[&str], rows: &[(i64, &[i64])]) -> RecordBatch {
    let mut fields = vec![Field::new(BLOCK_NUM, ArrowType::Int64, false)];
    let block_nums: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)));
    let mut columns = vec![block_nums];
    for (at, name) in key.iter().enumerate() {
        fields.push(Field::new(*name, ArrowType::Int64, true));
        columns.push(Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|row| row.1[at]),
        )));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn described(name: &str) -> SourceFile {
    SourceFile::described(name, day(20), (0, 1_000), 10, FileOrder::Tagged)
}

const CALL_KEY: &[&str] = &["tx_index", "call_index"];

/// The rule a refusal is about.
fn broken(error: SourceError) -> Problem {
    match error {
        SourceError::Unsupported(refusal) => refusal.problem,
        other => panic!("not a refusal of the contract: {other}"),
    }
}

#[test]
fn rows_in_block_order_and_ascending_by_the_key_pass() {
    let file = described("a.parquet");
    let mut order = Order::new("calls", CALL_KEY);
    let first = keyed(
        CALL_KEY,
        &[(5, &[0, 1]), (5, &[0, 2]), (5, &[1, 1]), (7, &[0, 1])],
    );
    assert_eq!(order.check(&file, &first), Ok(()));
    // The next batch goes on in block 7, then a higher block whose key
    // starts over.
    let second = keyed(CALL_KEY, &[(7, &[0, 2]), (7, &[3, 1]), (9, &[0, 1])]);
    assert_eq!(order.check(&file, &second), Ok(()));
    // And the next file after it.
    let other = described("b.parquet");
    assert_eq!(
        order.check(&other, &keyed(CALL_KEY, &[(9, &[0, 2])])),
        Ok(())
    );
}

fn position(block: i64, key: &[(&'static str, i64)]) -> Position {
    Position {
        block,
        key: key.to_vec(),
    }
}

#[test]
fn a_block_that_goes_back_fails_and_names_the_file() {
    let file = described("date=2026-09-20/a.parquet");
    let mut order = Order::new("logs", &["block_index"]);
    let batch = keyed(&["block_index"], &[(5, &[0]), (6, &[0]), (5, &[1])]);
    let error = order.check(&file, &batch).unwrap_err();
    let text = error.to_string();
    assert_eq!(
        broken(error),
        Problem::Order {
            file: "date=2026-09-20/a.parquet".to_owned(),
            previous_file: None,
            previous: position(6, &[("block_index", 0)]),
            row: position(5, &[("block_index", 1)]),
        }
    );
    assert!(
        text.starts_with(
            "the source's `logs` table, date 2026-09-20: in `date=2026-09-20/a.parquet` the row \
             at block 5, block_index 1 follows the row at block 6, block_index 0: rows must be \
             in block order, and strictly ascending by (block_index) within a block. Likely \
             cause: a block that is in the date twice"
        ),
        "{text}"
    );
}

#[test]
fn a_key_that_does_not_ascend_within_a_block_fails() {
    let file = described("a.parquet");
    for (rows, why) in [
        (
            vec![(5_i64, [1_i64, 2_i64]), (5, [1, 2])],
            "the same row twice",
        ),
        (
            vec![(5, [1, 2]), (5, [1, 1])],
            "the second column goes back",
        ),
        (vec![(5, [1, 2]), (5, [0, 9])], "the first column goes back"),
    ] {
        let rows: Vec<(i64, &[i64])> = rows.iter().map(|(block, key)| (*block, &key[..])).collect();
        let mut order = Order::new("calls", CALL_KEY);
        let problem = broken(order.check(&file, &keyed(CALL_KEY, &rows)).unwrap_err());
        assert!(
            matches!(problem, Problem::Order { .. }),
            "{why}: {problem:?}"
        );
    }
    // A table with one row per block: the block alone must ascend.
    let mut order = Order::new("blocks", &[]);
    assert_eq!(
        order.check(&file, &keyed(&[], &[(5, &[]), (6, &[])])),
        Ok(())
    );
    let problem = broken(order.check(&file, &keyed(&[], &[(6, &[])])).unwrap_err());
    assert_eq!(
        problem,
        Problem::Order {
            file: "a.parquet".to_owned(),
            previous_file: None,
            previous: position(6, &[]),
            row: position(6, &[]),
        }
    );
}

#[test]
fn the_order_holds_across_batches_and_files_and_the_error_names_both_files() {
    let (first, second) = (described("a.parquet"), described("b.parquet"));
    let mut order = Order::new("transactions", &["index"]);
    assert_eq!(
        order.check(&first, &keyed(&["index"], &[(5, &[0]), (5, &[1])])),
        Ok(())
    );
    // The same block again in the next file: a block that is there twice.
    let error = order
        .check(&second, &keyed(&["index"], &[(5, &[0]), (5, &[1])]))
        .unwrap_err();
    assert_eq!(
        broken(error.clone()),
        Problem::Order {
            file: "b.parquet".to_owned(),
            previous_file: Some("a.parquet".to_owned()),
            previous: position(5, &[("index", 1)]),
            row: position(5, &[("index", 0)]),
        }
    );
    let SourceError::Unsupported(refusal) = error else {
        unreachable!()
    };
    assert_eq!(
        (refusal.table.as_str(), refusal.date),
        ("transactions", Some(day(20)))
    );
    assert_eq!(refusal.files(), ["a.parquet", "b.parquet"]);
    assert!(
        refusal.to_string().contains(
            "in `b.parquet` the row at block 5, index 0 follows the row at block 5, index 1 of \
             `a.parquet`"
        ),
        "{refusal}"
    );

    // Across two batches of one file, only that file is named.
    let mut order = Order::new("transactions", &["index"]);
    assert_eq!(
        order.check(&first, &keyed(&["index"], &[(5, &[3])])),
        Ok(())
    );
    let problem = broken(
        order
            .check(&first, &keyed(&["index"], &[(5, &[3])]))
            .unwrap_err(),
    );
    assert!(
        matches!(
            &problem,
            Problem::Order {
                previous_file: None,
                ..
            }
        ),
        "{problem:?}"
    );
}

#[test]
fn a_null_in_the_block_or_the_key_fails() {
    let file = described("a.parquet");
    let batch = with_null(&keyed(&["index"], &[(5, &[0]), (5, &[1])]), "index", 1);
    let problem = broken(
        Order::new("transactions", &["index"])
            .check(&file, &batch)
            .unwrap_err(),
    );
    assert_eq!(
        problem,
        Problem::NullKey {
            file: "a.parquet".to_owned(),
            column: "index".to_owned()
        }
    );
    let batch = with_null(&keyed(&["index"], &[(5, &[0])]), BLOCK_NUM, 0);
    let problem = broken(
        Order::new("transactions", &["index"])
            .check(&file, &batch)
            .unwrap_err(),
    );
    assert!(matches!(&problem, Problem::NullKey { column, .. } if column == BLOCK_NUM));
}

#[test]
fn the_range_filter_is_true_or_false_for_every_row_and_false_for_a_null() {
    let rows: Vec<(i64, &[i64])> = [9, 10, 11, 12, 13, 11]
        .into_iter()
        .map(|block| (block, &[0][..]))
        .collect();
    let batch = with_null(&keyed(&["index"], &rows), BLOCK_NUM, 5);
    let mask = in_range(&batch, 10, 12).unwrap();
    assert_eq!(mask.null_count(), 0);
    assert_eq!(
        mask.iter().collect::<Vec<_>>(),
        [false, false, true, true, false, false].map(Some)
    );
    assert!(in_range(&without(&batch, BLOCK_NUM), 10, 12).is_err());
}

#[test]
fn a_column_is_looked_up_by_name_and_arrow_type() {
    let batch = logs(&mixed_logs());
    let schema = batch.schema();
    assert_eq!(check_column(&schema, "topic0", ColumnType::String), Ok(()));
    assert_eq!(check_column(&schema, "block_num", ColumnType::Long), Ok(()));
    assert_eq!(
        check_column(&schema, "timestamp", ColumnType::Timestamp),
        Ok(())
    );
    assert_eq!(
        check_column(&schema, "topic4", ColumnType::String),
        Err(None)
    );
    assert_eq!(
        check_column(&schema, "block_num", ColumnType::String),
        Err(Some("Int64".to_owned()))
    );
    // Byte values must be text: no other string or binary type passes.
    for other in [ArrowType::LargeUtf8, ArrowType::Binary, ArrowType::Utf8View] {
        let changed = retyped(&batch, "data", &other);
        assert_eq!(
            check_column(&changed.schema(), "data", ColumnType::String),
            Err(Some(other.to_string()))
        );
    }
    // A timestamp in another unit or zone is another type.
    let millis = ArrowType::Timestamp(
        deltalake_core::arrow::datatypes::TimeUnit::Millisecond,
        Some("UTC".into()),
    );
    let changed = retyped(&batch, "timestamp", &millis);
    assert!(check_column(&changed.schema(), "timestamp", ColumnType::Timestamp).is_err());
}

/// The footer of a file of blocks 0 to 99, ten rows a block, in row groups
/// of 100 rows (ten blocks each).
fn footer(statistics: EnabledStatistics) -> Arc<ParquetMetaData> {
    let rows: Vec<(i64, &[i64])> = (0..1_000).map(|row| (row / 10, &[][..])).collect();
    let batch = keyed(&[], &rows);
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .set_statistics_enabled(statistics)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut file = tempfile::tempfile().unwrap();
    std::io::Write::write_all(&mut file, &bytes).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    Arc::clone(reader.metadata())
}

#[test]
fn row_groups_are_kept_by_their_block_statistics_with_inclusive_bounds() {
    let footer = footer(EnabledStatistics::Chunk);
    assert_eq!(footer.num_row_groups(), 10);
    // Group `n` holds blocks `10 n` to `10 n + 9`.
    for (after, through, kept) in [
        (-1, 99, (0..10).collect::<Vec<usize>>()),
        (19, 29, vec![2]),
        (19, 30, vec![2, 3]),
        (18, 29, vec![1, 2]),
        (29, 30, vec![3]),
        (28, 29, vec![2]),
        (24, 25, vec![2]),
        (98, 500, vec![9]),
        (99, 500, vec![]),
        (-9, -1, vec![]),
    ] {
        assert_eq!(
            row_groups(&footer, after, through),
            kept,
            "({after}, {through}]"
        );
    }
}

#[test]
fn a_row_group_without_statistics_is_read() {
    let footer = footer(EnabledStatistics::None);
    assert_eq!(footer.num_row_groups(), 10);
    assert_eq!(row_groups(&footer, 24, 25), (0..10).collect::<Vec<usize>>());
}

fn held(block: i64) -> Held {
    Held {
        from: address(0xa0),
        to: address(0xb0),
        status: "SUCCEEDED".to_owned(),
        begin_ordinal: block,
    }
}

#[test]
fn a_transaction_held_twice_is_refused() {
    let mut window = Window::default();
    assert_eq!(window.insert(5, 0, held(5)), Ok(()));
    assert_eq!(window.insert(5, 1, held(5)), Ok(()));
    assert_eq!(window.insert(6, 0, held(6)), Ok(()));
    assert_eq!(window.insert(5, 1, held(5)), Err((5, 1)));
}

#[test]
fn the_window_drops_only_the_blocks_the_driver_has_passed() {
    let mut window = Window::default();
    for (block, index) in [(5, 0), (5, 1), (6, 0), (8, 0)] {
        window.insert(block, index, held(block)).unwrap();
    }
    // The driver is at block 6: block 5 goes, block 6 stays.
    window.evict_below(6);
    assert_eq!(
        window.held.keys().copied().collect::<Vec<_>>(),
        [(6, 0), (8, 0)]
    );
    assert_eq!(window.get(5, 0), None);
    assert_eq!(
        window.get(6, 0),
        Some(Tx {
            from: &address(0xa0),
            to: &address(0xb0),
            status: "SUCCEEDED",
            begin_ordinal: 6
        })
    );
    window.evict_below(6);
    assert_eq!(window.held.len(), 2);
    window.evict_below(i64::MAX);
    assert!(window.held.is_empty());
}

#[test]
fn the_blocks_of_a_batch_are_taken_once_each() {
    let mut blocks = vec![99];
    distinct_blocks(
        &keyed(
            &[],
            &[(5, &[]), (5, &[]), (7, &[]), (7, &[]), (7, &[]), (9, &[])],
        ),
        &mut blocks,
    );
    assert_eq!(blocks, [5, 7, 9]);
}

// ---------------------------------------------------------------------------
// Lakes on disk
// ---------------------------------------------------------------------------

/// A lake in a temporary directory.
struct Fixture {
    _dir: tempfile::TempDir,
    lake: Lake,
}

impl std::ops::Deref for Fixture {
    type Target = Lake;

    fn deref(&self) -> &Lake {
        &self.lake
    }
}

fn empty_lake() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(&dir.path().canonicalize().unwrap().join("lake"));
    Fixture { _dir: dir, lake }
}

/// Twenty blocks a day from block 1000, the first of 2026-09-20.
fn chain() -> Chain {
    Chain::new(day(20), 1_000, 20)
}

/// The first and the last block of the two days of [`two_days`].
const FIRST: i64 = 1_000;
const LAST: i64 = 1_039;

/// Blocks 1000 to 1039 of [`chain`], two whole days, each day flushed in
/// four flushes of five blocks.
async fn two_days() -> Fixture {
    let fixture = empty_lake();
    let mut first = FIRST;
    while first <= LAST {
        fixture.flush(&chain(), first..=first + 4).await;
        first += 5;
    }
    fixture
}

fn both() -> [&'static TableSpec; 2] {
    [&erc20_transfers::SPEC, &native_transfers::SPEC]
}

fn source(lake: &Lake) -> Source {
    Source::new(lake.store(), &both())
}

/// The driver rows of `spec` among `all`, of the blocks `(after, through]`.
fn driver_rows(spec: &TableSpec, all: &ChainRows, after: i64, through: i64) -> RecordBatch {
    let within = |block: i64| block > after && block <= through;
    if spec.driver.name == "logs" {
        let rows: Vec<Log> = all
            .logs
            .iter()
            .filter(|log| within(log.block_num))
            .cloned()
            .collect();
        logs(&rows)
    } else {
        let rows: Vec<Call> = all
            .calls
            .iter()
            .filter(|call| within(call.block_num))
            .cloned()
            .collect();
        calls(&rows)
    }
}

/// What the rules of `spec` derive in memory from the rows `all` of the
/// blocks `(after, through]`: the rows as text, and the counts.
fn oracle(spec: &TableSpec, all: &ChainRows, after: i64, through: i64) -> (String, Counters) {
    let driver = driver_rows(spec, all, after, through);
    let (derived, counters) =
        rows::derive(spec, &driver, &lookup(&all.transactions)).expect("rows the rules derive");
    (canonical(&derived), counters)
}

/// The whole of `date` as one step.
fn whole(pinned: &Pinned, date: NaiveDate) -> Step {
    let range = pinned.dates.get(date).expect("a date of the source");
    Step {
        date,
        after: range.first - 1,
        through: range.last,
    }
}

/// One step into a sink that keeps the rows: the rows as text, what the
/// step counted, and the sink.
async fn run(
    source: &Source,
    pinned: &Pinned,
    spec: &TableSpec,
    step: Step,
    batch_rows: usize,
) -> Result<(String, Derived, Collected), ScanError> {
    let mut sink = Collected::default();
    let derived = derive(source, pinned, spec, step, batch_rows, &mut sink).await?;
    Ok((canonical(&sink.rows(spec)), derived, sink))
}

fn refused(error: ScanError) -> Unsupported {
    match error {
        ScanError::Source(SourceError::Unsupported(refusal)) => *refusal,
        other => panic!("not a refusal of the contract: {other:?}"),
    }
}

/// The transactions of [`mixed_transactions`], as rows of a file.
fn mixed_transaction_rows() -> Vec<Transaction> {
    let row = |block_num, index, from: u8, to: u8, status: &str, begin_ordinal| Transaction {
        block_num,
        index,
        from: address(from),
        to: address(to),
        status: status.to_owned(),
        begin_ordinal,
    };
    let rows = vec![
        row(100, 0, 0xa0, 0xb0, "SUCCEEDED", 7),
        row(100, 1, 0xa1, 0xb1, "FAILED", 2_000),
        row(100, 2, 0xa2, 0xb2, "REVERTED", 3_000),
        row(100, 3, 0xa3, 0xb3, "UNKNOWN", 4_000),
        row(101, 0, 0xa4, 0xc4, "SUCCEEDED", 5),
        row(101, 1, 0xa5, 0xb5, "SUCCEEDED", 40),
    ];
    // The same six as the rules' fixed input.
    let fixed = mixed_transactions();
    let ours = lookup(&rows);
    for tx in &rows {
        let found = fixed.get(tx.block_num, tx.index);
        assert!(found.is_some());
        assert_eq!(found, ours.get(tx.block_num, tx.index));
    }
    assert_eq!(fixed.get(100, 4).or(fixed.get(101, 2)), None);
    rows
}

/// The fixed input the decoder versions are pinned to, as a lake of one
/// date.
async fn mixed_lake() -> Fixture {
    let lake = empty_lake();
    let on = day(20);
    lake.append(
        "transactions",
        vec![FileSpec::part(on, transactions(&mixed_transaction_rows()))],
    )
    .await;
    lake.append("logs", vec![FileSpec::part(on, logs(&mixed_logs()))])
        .await;
    lake.append("calls", vec![FileSpec::part(on, calls(&mixed_calls()))])
        .await;
    lake.append(
        "blocks",
        vec![FileSpec::part(on, extended_blocks(100..=101))],
    )
    .await;
    lake
}

#[tokio::test]
async fn a_small_lake_derives_the_expected_rows_of_both_tables_in_order() {
    let lake = mixed_lake().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let step = whole(&pinned, day(20));
    assert_eq!((step.after, step.through), (99, 101));
    let transactions = mixed_transactions();

    let spec = &erc20_transfers::SPEC;
    let (expected, counters) = rows::derive(spec, &logs(&mixed_logs()), &transactions).unwrap();
    let (derived, counted, sink) = run(&source, &pinned, spec, step, BATCH_ROWS).await.unwrap();
    assert_eq!(derived, canonical(&expected));
    assert_eq!(counted.counters, counters);
    assert_eq!((counters.candidates, counters.rows), (28, 7));
    let derived = sink.rows(spec);
    assert_eq!(derived.schema(), spec.file_schema());
    assert_eq!(
        cells(&derived, "block_num"),
        ["100", "100", "100", "100", "101", "101", "101"]
    );
    assert_eq!(
        cells(&derived, "block_index"),
        ["50", "51", "52", "53", "0", "1", "2"]
    );
    assert_eq!(
        cells(&derived, "amount")[..4],
        [rows::U256_MAX, "0", "1", "2"]
    );
    // The transaction joined to each row.
    assert_eq!(cells(&derived, "tx_from")[0], address(0xa0));
    assert_eq!(cells(&derived, "tx_to")[4], address(0xc4));
    assert_eq!(cells(&derived, "tx_from")[6], address(0xa5));

    let spec = &native_transfers::SPEC;
    let (expected, counters) = rows::derive(spec, &calls(&mixed_calls()), &transactions).unwrap();
    let (derived, counted, sink) = run(&source, &pinned, spec, step, BATCH_ROWS).await.unwrap();
    assert_eq!(derived, canonical(&expected));
    assert_eq!(counted.counters, counters);
    assert_eq!((counters.candidates, counters.rows), (14, 7));
    let derived = sink.rows(spec);
    assert_eq!(
        cells(&derived, "block_num"),
        ["100", "100", "100", "101", "101", "101", "101"]
    );
    assert_eq!(
        cells(&derived, "call_index"),
        ["1", "2", "13", "1", "2", "3", "1"]
    );
    // A root call of a version-3 block takes its transaction's ordinal.
    assert_eq!(cells(&derived, "ordinal")[3], "5");
    assert_eq!(cells(&derived, "ordinal")[6], "40");
    assert_eq!(cells(&derived, "tx_to")[3], address(0xc4));
}

#[tokio::test]
async fn a_date_derives_the_same_rows_whatever_the_batch_size() {
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    assert_eq!((pinned.first(), pinned.frontier()), (FIRST, LAST));
    let all = chain().rows(FIRST..=LAST);

    for spec in both() {
        for date in [day(20), day(21)] {
            let step = whole(&pinned, date);
            let (expected, counters) = oracle(spec, &all, step.after, step.through);
            assert!(
                counters.rows > 20 && counters.rejected_total() > 0,
                "{counters:?}"
            );
            for batch_rows in [1, 2, 3, 7, 64, BATCH_ROWS] {
                let (derived, counted, sink) =
                    run(&source, &pinned, spec, step, batch_rows).await.unwrap();
                assert_eq!(
                    derived, expected,
                    "{} {date} in batches of {batch_rows}",
                    spec.name
                );
                assert_eq!(counted.counters, counters);
                assert_eq!((counted.attempts, sink.restarts), (1, 0));
                // The sink gets full batches, but for the last, and no
                // empty one.
                let sizes: Vec<usize> = sink.batches.iter().map(RecordBatch::num_rows).collect();
                let (last, full) = sizes.split_last().unwrap();
                assert!(full.iter().all(|rows| *rows >= batch_rows), "{sizes:?}");
                assert!(*last > 0);
                assert_eq!(sizes.iter().sum::<usize>() as u64, counters.rows);
            }
        }
    }
    // What the chain holds on its first day, counted by hand, so that the
    // comparison above is of something. Thirty transactions, six of them
    // failed. Each emits a transfer, and the third of a block also an
    // ERC-721 transfer: 35 candidates, the 7 of failed transactions rejected
    // for that and the other 4 ERC-721 transfers for their topics.
    let (_, erc20) = oracle(&erc20_transfers::SPEC, &all, 999, 1_019);
    assert_eq!((erc20.candidates, erc20.rows), (35, 24));
    assert_eq!(
        (erc20.rejected("tx_status"), erc20.rejected("topics")),
        (7, 4)
    );
    // Twenty root calls carry a value, four of them in failed transactions;
    // the inner call of each of the 24 others moves its value.
    let (_, native) = oracle(&native_transfers::SPEC, &all, 999, 1_019);
    assert_eq!((native.candidates, native.rows), (44, 40));
    assert_eq!(native.rejected("tx_status"), 4);
}

/// Rewrites `date` of `table` as tagged files of `every` rows each, in row
/// groups of `group` rows: files and row groups end wherever they do, mostly
/// inside a block.
async fn relaid(lake: &Lake, table: &str, date: NaiveDate, every: usize, group: usize) -> usize {
    let rows = lake.rows(table, date).await;
    let files: Vec<FileSpec> = split(&rows, every)
        .into_iter()
        .enumerate()
        .map(|(piece, rows)| {
            // Two pieces of one block sort by path: name them in order.
            FileSpec::tagged(date, rows)
                .row_groups(group)
                .named(&format!("piece-{piece:04}.parquet"))
        })
        .collect();
    let pieces = files.len();
    lake.replace(table, date, files).await;
    pieces
}

#[tokio::test]
async fn a_block_split_across_files_row_groups_and_batches_derives_the_same_rows() {
    let lake = two_days().await;
    let all = chain().rows(FIRST..=LAST);
    let on = day(20);
    // Blocks of up to seven logs, nine calls and three transactions, cut
    // every four, five and two rows.
    assert!(relaid(&lake, "logs", on, 4, 3).await > 10);
    assert!(relaid(&lake, "calls", on, 5, 2).await > 10);
    assert!(relaid(&lake, "transactions", on, 2, 1).await > 10);
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();

    // The layout is what the test says: files that share their boundary
    // blocks, and files inside one block.
    let files = source.date_files("logs", on).unwrap();
    assert!(files
        .windows(2)
        .any(|pair| pair[0].last_block == pair[1].first_block));
    assert!(files.iter().any(|file| file.first_block == file.last_block));

    for spec in both() {
        let step = whole(&pinned, on);
        let (expected, counters) = oracle(spec, &all, step.after, step.through);
        for batch_rows in [1, 2, 5, BATCH_ROWS] {
            let (derived, counted, _) =
                run(&source, &pinned, spec, step, batch_rows).await.unwrap();
            assert_eq!(
                derived, expected,
                "{} in batches of {batch_rows}",
                spec.name
            );
            assert_eq!(counted.counters, counters);
        }
    }
}

#[tokio::test]
async fn row_groups_without_statistics_and_columns_in_another_order_derive_the_same_rows() {
    let lake = two_days().await;
    let all = chain().rows(FIRST..=LAST);
    let on = day(21);
    for table in ["logs", "calls", "transactions"] {
        // One more column first, the others in the opposite order.
        let rows = reordered(&lake.rows(table, on).await);
        assert_eq!(rows.schema().field(0).name(), "gas_limit");
        let file = FileSpec::tagged(on, rows)
            .row_groups(7)
            .without_statistics();
        lake.replace(table, on, vec![file]).await;
    }
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for spec in both() {
        // A step inside the date: the rows of the others are filtered out
        // row by row, with no statistics to skip a group by.
        for (after, through) in [(1_019, 1_039), (1_024, 1_031), (1_038, 1_039)] {
            let step = Step {
                date: on,
                after,
                through,
            };
            let (expected, counters) = oracle(spec, &all, after, through);
            let (derived, counted, _) = run(&source, &pinned, spec, step, 4).await.unwrap();
            assert_eq!(derived, expected, "{} ({after}, {through}]", spec.name);
            assert_eq!(counted.counters, counters);
        }
    }
}

#[tokio::test]
async fn steps_of_a_date_derive_its_rows_piece_by_piece() {
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let all = chain().rows(FIRST..=LAST);
    for spec in both() {
        let (whole_date, _) = oracle(spec, &all, 999, 1_019);
        let mut pieces = String::new();
        let mut rows = 0;
        // A step inside a file, one block alone, one that ends at a file's
        // last block, one that starts there, and the rest.
        for (after, through) in [
            (999, 1_002),
            (1_002, 1_003),
            (1_003, 1_004),
            (1_004, 1_011),
            (1_011, 1_019),
        ] {
            let step = Step {
                date: day(20),
                after,
                through,
            };
            let (expected, counters) = oracle(spec, &all, after, through);
            let (derived, counted, _) = run(&source, &pinned, spec, step, 3).await.unwrap();
            assert_eq!(derived, expected, "{} ({after}, {through}]", spec.name);
            assert_eq!(counted.counters, counters);
            let (header, body) = derived.split_once('\n').unwrap();
            if pieces.is_empty() {
                pieces = format!("{header}\n");
            }
            pieces.push_str(body);
            rows += counters.rows;
        }
        assert_eq!(pieces, whole_date, "{}", spec.name);
        assert!(rows > 20);
    }
}

#[tokio::test]
async fn a_read_is_bounded_by_the_frontier_when_the_source_holds_rows_above_it() {
    // A flush in flight: the other tables hold blocks 1020 to 1039, in one
    // file each, and `blocks` holds them up to 1029.
    let lake = empty_lake();
    let chain = chain();
    lake.flush(&chain, 1_000..=1_019).await;
    let ahead = chain.rows(1_020..=1_039);
    let on = day(21);
    lake.append(
        "transactions",
        vec![FileSpec::part(on, transactions(&ahead.transactions))],
    )
    .await;
    lake.append("logs", vec![FileSpec::part(on, logs(&ahead.logs))])
        .await;
    lake.append("calls", vec![FileSpec::part(on, calls(&ahead.calls))])
        .await;
    lake.append(
        "blocks",
        vec![FileSpec::part(on, blocks(&ahead.blocks[..10]))],
    )
    .await;
    // And a later flush of them, wholly above the frontier.
    let later = chain.rows(1_040..=1_044);
    lake.append("logs", vec![FileSpec::part(day(22), logs(&later.logs))])
        .await;

    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    assert_eq!(pinned.frontier(), 1_029);
    assert_eq!(
        pinned.dates.open(),
        &crate::source::DateRange {
            date: on,
            first: 1_020,
            last: 1_029,
            files: 1
        }
    );

    let all = chain.rows(1_000..=1_039);
    for spec in both() {
        let step = whole(&pinned, on);
        assert_eq!((step.after, step.through), (1_019, 1_029));
        let (expected, counters) = oracle(spec, &all, 1_019, 1_029);
        let (unbounded, _) = oracle(spec, &all, 1_019, 1_039);
        assert_ne!(
            expected, unbounded,
            "the source holds rows above the frontier"
        );
        for batch_rows in [2, BATCH_ROWS] {
            let (derived, counted, sink) =
                run(&source, &pinned, spec, step, batch_rows).await.unwrap();
            assert_eq!(derived, expected, "{}", spec.name);
            assert_eq!(counted.counters, counters);
            let highest = cells(&sink.rows(spec), "block_num")
                .iter()
                .map(|block| block.parse::<i64>().unwrap())
                .max();
            assert!(highest.is_some_and(|block| block <= 1_029), "{highest:?}");
        }
        // A step past the frontier is not read at all.
        let beyond = Step {
            date: on,
            after: 1_019,
            through: 1_030,
        };
        let error = run(&source, &pinned, spec, beyond, 2).await.unwrap_err();
        assert!(matches!(error, ScanError::Internal(_)), "{error:?}");
    }
}

#[tokio::test]
async fn a_step_must_hold_a_block_and_lie_in_its_date() {
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let spec = &erc20_transfers::SPEC;
    for (date, after, through, why) in [
        (day(20), 1_005, 1_005, "it holds no block"),
        (day(20), 1_006, 1_005, "it holds no block"),
        (day(20), 998, 1_005, "the date holds blocks 1000 to 1019"),
        (day(20), 1_005, 1_020, "the date holds blocks 1000 to 1019"),
        (day(21), 1_005, 1_025, "the date holds blocks 1020 to 1039"),
        (day(22), 1_039, 1_040, "the pinned source has no such date"),
    ] {
        let step = Step {
            date,
            after,
            through,
        };
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, spec, step, 8, &mut sink)
            .await
            .unwrap_err();
        let ScanError::Internal(message) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(
            *message,
            format!("the step ({after}, {through}] of {date} cannot be read: {why}")
        );
        assert!(error.to_string().ends_with("(a defect of fireparq derive)"));
        assert!(sink.batches.is_empty());
    }
    // The edges of a date are steps.
    for (after, through) in [(999, 1_000), (1_018, 1_019), (999, 1_019)] {
        let step = Step {
            date: day(20),
            after,
            through,
        };
        run(&source, &pinned, spec, step, 8).await.unwrap();
    }
}

#[tokio::test]
async fn a_read_asks_only_for_the_files_that_can_hold_a_block_of_the_step() {
    let lake = two_days().await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &both());
    let pinned = source.refresh().await.unwrap();
    let all = chain().rows(FIRST..=LAST);
    let on = day(20);

    for spec in both() {
        let tables = ["blocks", spec.driver.name, spec.lookup.name];
        // Each table's four files of the date hold five blocks each.
        let file = |table: &str, at: usize| {
            let files = source.date_files(table, on).unwrap();
            assert_eq!(files.len(), 4, "{table}");
            format!("GET lake/{table}/{}", files[at].path)
        };
        // Exactly the blocks of the second flush, then with the last block
        // of a transaction before it and the first block after it.
        for (after, through, flushes) in [(1_004, 1_009, 1..=1), (1_002, 1_010, 0..=2)] {
            let step = Step {
                date: on,
                after,
                through,
            };
            let (expected, _) = oracle(spec, &all, after, through);
            bucket.take_requests();
            let (derived, _, _) = run(&source, &pinned, spec, step, 4).await.unwrap();
            assert_eq!(derived, expected);

            let mut asked = bucket.take_requests();
            asked.sort();
            asked.dedup();
            let mut wanted: Vec<String> = tables
                .iter()
                .flat_map(|table| flushes.clone().map(|at| file(table, at)))
                .collect();
            wanted.sort();
            assert_eq!(asked, wanted, "{} ({after}, {through}]", spec.name);
        }
    }
}

#[tokio::test]
async fn a_lake_in_a_bucket_derives_the_same_rows() {
    let lake = two_days().await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &both());
    let pinned = source.refresh().await.unwrap();
    let all = chain().rows(FIRST..=LAST);
    for spec in both() {
        let step = whole(&pinned, day(21));
        let (expected, counters) = oracle(spec, &all, step.after, step.through);
        let (derived, counted, _) = run(&source, &pinned, spec, step, 16).await.unwrap();
        assert_eq!(derived, expected);
        assert_eq!(counted.counters, counters);
    }
}

#[tokio::test]
async fn the_rows_read_with_the_pushdown_are_the_rows_read_without_it() {
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for spec in both() {
        assert!(!spec.pushdown.is_empty());
        let unfiltered = TableSpec {
            pushdown: &[],
            ..*spec
        };
        let step = whole(&pinned, day(20));
        let (with, counted, _) = run(&source, &pinned, spec, step, 5).await.unwrap();
        let (without, uncounted, _) = run(&source, &pinned, &unfiltered, step, 5).await.unwrap();
        assert_eq!(with, without, "{}", spec.name);
        assert_eq!(counted.counters, uncounted.counters);
        assert!(counted.counters.rows > 20);
    }
}

#[tokio::test]
async fn a_block_that_is_in_two_files_of_the_driver_fails_and_names_the_file() {
    let lake = two_days().await;
    let chain = chain();
    let on = day(20);
    for (table, key) in [("logs", "block_index"), ("calls", "tx_index")] {
        // Block 1010 whole in two compacted files, which the files' block
        // ranges cannot tell from a block split across them.
        let piece = |numbers| {
            let rows = chain.rows(numbers);
            let batch = if table == "logs" {
                logs(&rows.logs)
            } else {
                calls(&rows.calls)
            };
            FileSpec::tagged(on, batch)
        };
        let twice = vec![
            piece(1_000..=1_010).named("first.parquet"),
            piece(1_010..=1_019).named("second.parquet"),
        ];
        lake.replace(table, on, twice).await;
        let source = source(&lake);
        let pinned = source.refresh().await.unwrap();
        assert_eq!(source.date_files(table, on).unwrap().len(), 2);

        let spec = both()
            .into_iter()
            .find(|spec| spec.driver.name == table)
            .unwrap();
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, spec, whole(&pinned, on), 4, &mut sink)
            .await
            .unwrap_err();
        let refusal = refused(error);
        assert_eq!(refusal.rule(), "rows_order");
        assert_eq!((refusal.table.as_str(), refusal.date), (table, Some(on)));
        assert_eq!(
            refusal.files(),
            [
                "date=2026-09-20/first.parquet",
                "date=2026-09-20/second.parquet"
            ]
        );
        let Problem::Order { previous, row, .. } = &refusal.problem else {
            unreachable!()
        };
        assert_eq!((previous.block, row.block), (1_010, 1_010));
        assert_eq!(row.key[0].0, key);
        let text = refusal.to_string();
        assert!(
            text.contains("in `date=2026-09-20/second.parquet` the row at block 1010"),
            "{text}"
        );
        assert!(text.contains("a block that is in the date twice"), "{text}");
    }
}

#[tokio::test]
async fn a_block_that_is_in_two_files_of_transactions_fails_and_names_the_file() {
    let lake = two_days().await;
    let chain = chain();
    let on = day(20);
    let piece = |numbers| FileSpec::tagged(on, transactions(&chain.rows(numbers).transactions));
    let twice = vec![
        piece(1_000..=1_010).named("first.parquet"),
        piece(1_010..=1_019).named("second.parquet"),
    ];
    lake.replace("transactions", on, twice).await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();

    for spec in both() {
        let error = run(&source, &pinned, spec, whole(&pinned, on), 4)
            .await
            .unwrap_err();
        let refusal = refused(error);
        assert_eq!(refusal.rule(), "rows_order");
        assert_eq!(
            (refusal.table.as_str(), refusal.date),
            ("transactions", Some(on))
        );
        assert_eq!(
            refusal.problem,
            Problem::Order {
                file: "date=2026-09-20/second.parquet".to_owned(),
                previous_file: Some("date=2026-09-20/first.parquet".to_owned()),
                previous: position(1_010, &[("index", 1)]),
                row: position(1_010, &[("index", 0)]),
            }
        );
        // A step that ends before the block is derived.
        let before = Step {
            date: on,
            after: 999,
            through: 1_009,
        };
        run(&source, &pinned, spec, before, 4).await.unwrap();
    }
}

#[tokio::test]
async fn a_file_that_lacks_a_column_or_holds_it_in_another_type_is_refused() {
    let lake = two_days().await;
    let on = day(20);
    let erc20 = &erc20_transfers::SPEC;
    let native = &native_transfers::SPEC;
    let original = lake.rows("logs", on).await;
    let utf8 = "Utf8".to_owned();
    let cases = [
        // A projected column, one that is only filtered by... and projected
        // too, and the column the order is asserted on.
        (without(&original, "topic3"), "topic3", &utf8, None),
        (without(&original, "topic0"), "topic0", &utf8, None),
        (
            without(&original, "block_index"),
            "block_index",
            &"Int64".to_owned(),
            None,
        ),
        // Byte values in another type than text.
        (
            retyped(&original, "data", &ArrowType::Binary),
            "data",
            &utf8,
            Some("Binary".to_owned()),
        ),
        (
            retyped(&original, "address", &ArrowType::LargeUtf8),
            "address",
            &utf8,
            Some("LargeUtf8".to_owned()),
        ),
        (
            retyped(&original, "tx_index", &ArrowType::Int32),
            "tx_index",
            &"Int64".to_owned(),
            Some("Int32".to_owned()),
        ),
    ];
    for (case, (rows, column, expected, found)) in cases.into_iter().enumerate() {
        // A new name each time: a commit cannot remove and add one path.
        let name = format!("odd-{case}.parquet");
        lake.replace("logs", on, vec![FileSpec::tagged(on, rows).named(&name)])
            .await;
        let source = source(&lake);
        let pinned = source.refresh().await.unwrap();
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, erc20, whole(&pinned, on), 8, &mut sink)
            .await
            .unwrap_err();
        let refusal = refused(error);
        assert_eq!(refusal.rule(), "column");
        assert_eq!((refusal.table.as_str(), refusal.date), ("logs", Some(on)));
        assert_eq!(
            refusal.problem,
            Problem::Column {
                file: format!("date=2026-09-20/{name}"),
                column: column.to_owned(),
                expected: expected.clone(),
                found,
            }
        );
        assert!(sink.batches.is_empty(), "nothing is derived of the date");
        // The table that does not read `logs`, and the other date.
        run(&source, &pinned, native, whole(&pinned, on), 8)
            .await
            .unwrap();
        run(&source, &pinned, erc20, whole(&pinned, day(21)), 8)
            .await
            .unwrap();
    }

    // The same for the transactions a table joins.
    let lake = two_days().await;
    let rows = without(&lake.rows("transactions", on).await, "begin_ordinal");
    lake.replace(
        "transactions",
        on,
        vec![FileSpec::tagged(on, rows).named("odd.parquet")],
    )
    .await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for spec in both() {
        let refusal = refused(
            run(&source, &pinned, spec, whole(&pinned, on), 8)
                .await
                .unwrap_err(),
        );
        assert_eq!(
            (refusal.rule(), refusal.table.as_str()),
            ("column", "transactions")
        );
        assert_eq!(
            refusal.to_string().split(". Likely cause").next().unwrap(),
            "the source's `transactions` table, date 2026-09-20: `date=2026-09-20/odd.parquet` \
             has no column `begin_ordinal` (Int64)"
        );
    }
}

#[tokio::test]
async fn a_block_that_is_not_extended_fails_the_step_before_a_row_is_read() {
    let lake = two_days().await;
    let on = day(20);
    let mut rows: Vec<Block> = chain().rows(1_000..=1_019).blocks;
    rows[7].detail_level = Some("BASE".to_owned());
    lake.replace(
        "blocks",
        on,
        vec![FileSpec::tagged(on, blocks(&rows)).named("base.parquet")],
    )
    .await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &both());
    let pinned = source.refresh().await.unwrap();

    for spec in both() {
        bucket.take_requests();
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, spec, whole(&pinned, on), 8, &mut sink)
            .await
            .unwrap_err();
        assert_eq!(error.refusal().map(Unsupported::rule), Some("detail_level"));
        let refusal = refused(error);
        assert_eq!(refusal.rule(), "detail_level");
        assert_eq!((refusal.table.as_str(), refusal.date), ("blocks", Some(on)));
        assert_eq!(
            refusal.problem,
            Problem::Detail {
                file: "date=2026-09-20/base.parquet".to_owned(),
                block: 1_007,
                level: Some("BASE".to_owned()),
            }
        );
        assert!(sink.batches.is_empty());
        let requests = bucket.take_requests();
        assert!(
            requests
                .iter()
                .all(|request| request.starts_with("GET lake/blocks/")),
            "{requests:?}"
        );
        // Steps that do not hold the block are derived.
        for (after, through) in [(999, 1_006), (1_007, 1_019)] {
            let step = Step {
                date: on,
                after,
                through,
            };
            run(&source, &pinned, spec, step, 8).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_date_with_a_file_out_of_the_writers_order_is_refused_before_a_row_is_read() {
    let lake = two_days().await;
    let on = day(20);
    let rows = lake.rows("transactions", on).await;
    lake.replace("transactions", on, vec![FileSpec::untagged(on, rows)])
        .await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &both());
    let pinned = source.refresh().await.unwrap();
    for spec in both() {
        bucket.take_requests();
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, spec, whole(&pinned, on), 8, &mut sink)
            .await
            .unwrap_err();
        let refusal = refused(error);
        assert_eq!(
            (refusal.rule(), refusal.table.as_str()),
            ("row_order", "transactions")
        );
        assert!(sink.batches.is_empty());
        // The log says it: nothing was requested.
        assert_eq!(bucket.take_requests(), Vec::<String>::new());
        run(&source, &pinned, spec, whole(&pinned, day(21)), 8)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_file_compacted_and_vacuumed_under_a_run_is_read_again_from_what_replaced_it() {
    let all = chain().rows(FIRST..=LAST);
    let on = day(20);
    for spec in both() {
        // Each table the step reads, in turn.
        for table in ["blocks", spec.driver.name, spec.lookup.name] {
            let lake = two_days().await;
            let source = source(&lake);
            let pinned = source.refresh().await.unwrap();
            // After the round's refresh, the maintenance job compacts the
            // date and vacuums what it replaced.
            let replaced = lake.compact(table, on).await;
            assert_eq!(replaced.len(), 4);
            for path in &replaced {
                lake.delete(table, path);
            }

            let step = whole(&pinned, on);
            let (expected, counters) = oracle(spec, &all, step.after, step.through);
            let (derived, counted, sink) = run(&source, &pinned, spec, step, 4).await.unwrap();
            assert_eq!(
                derived, expected,
                "{} after {table} was compacted",
                spec.name
            );
            assert_eq!(counted.counters, counters);
            assert_eq!((counted.attempts, sink.restarts), (2, 1));
            // The table was refreshed: the next step reads the new file at
            // once.
            assert_eq!(source.date_files(table, on).unwrap().len(), 1);
            let (again, counted, sink) = run(&source, &pinned, spec, step, 4).await.unwrap();
            assert_eq!(again, expected);
            assert_eq!((counted.attempts, sink.restarts), (1, 0));
        }
    }
}

#[tokio::test]
async fn a_date_compacted_and_vacuumed_in_every_table_is_read_again_once() {
    // What a maintenance run and the VACUUM after it do to a date: every
    // table's files of it are replaced, and the old ones deleted.
    let all = chain().rows(FIRST..=LAST);
    let on = day(20);
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for table in ["blocks", "transactions", "logs", "calls"] {
        for path in lake.compact(table, on).await {
            lake.delete(table, &path);
        }
    }
    for spec in both() {
        let step = whole(&pinned, on);
        let (expected, counters) = oracle(spec, &all, step.after, step.through);
        let (derived, counted, _) = run(&source, &pinned, spec, step, 4).await.unwrap();
        assert_eq!(derived, expected, "{}", spec.name);
        assert_eq!(counted.counters, counters);
    }
    // The pin of the round stands, whatever was refreshed.
    assert_eq!(pinned.frontier(), LAST);
}

#[tokio::test]
async fn rows_handed_over_before_a_file_was_found_gone_are_not_handed_over_twice() {
    let lake = two_days().await;
    let all = chain().rows(FIRST..=LAST);
    let on = day(20);
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let before = source.date_files("logs", on).unwrap();
    lake.compact("logs", on).await;
    // Only the date's last file is gone: the first three are read, and
    // their rows handed to the sink, before the read fails.
    lake.delete("logs", &before[3].path);

    let spec = &erc20_transfers::SPEC;
    let step = whole(&pinned, on);
    let (expected, counters) = oracle(spec, &all, step.after, step.through);
    let (derived, counted, sink) = run(&source, &pinned, spec, step, 1).await.unwrap();
    assert_eq!((counted.attempts, sink.restarts), (2, 1));
    assert_eq!(derived, expected);
    assert_eq!(
        counted.counters, counters,
        "the counts are those of the second read"
    );
}

#[tokio::test]
async fn a_file_that_is_gone_for_good_fails_the_step_after_one_more_read() {
    let lake = two_days().await;
    let on = day(20);
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let files = source.date_files("calls", on).unwrap();
    lake.delete("calls", &files[2].path);

    let mut sink = Collected::default();
    let spec = &native_transfers::SPEC;
    let error = derive(&source, &pinned, spec, whole(&pinned, on), 2, &mut sink)
        .await
        .unwrap_err();
    let ScanError::Source(gone) = &error else {
        panic!("{error:?}");
    };
    assert!(error.refusal().is_none(), "a failure, not a refusal");
    assert_eq!(
        *gone,
        SourceError::Gone {
            table: "calls".to_owned(),
            file: files[2].path.clone()
        }
    );
    assert_eq!(
        sink.restarts, 1,
        "read once more, after a refresh of the table"
    );
    assert!(
        error.to_string().starts_with(&format!(
            "the source's `calls` file `{}` is gone: a compaction replaced it and a VACUUM \
             deleted it after this run read the table's log.",
            files[2].path
        )),
        "{error}"
    );
    // The table that does not read `calls` is derived.
    run(
        &source,
        &pinned,
        &erc20_transfers::SPEC,
        whole(&pinned, on),
        2,
    )
    .await
    .unwrap();
}

/// A source deleted or moved away after the round pinned it: its files are
/// gone, and so is its log. The step fails after one more read, and says so,
/// rather than blaming a compaction and a VACUUM that never ran.
#[tokio::test]
async fn a_source_deleted_after_its_pin_fails_the_step_and_says_the_log_is_gone_too() {
    let lake = two_days().await;
    let on = day(20);
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let moved = lake.root().with_file_name("moved");
    std::fs::rename(lake.root(), &moved).unwrap();

    for spec in both() {
        let mut sink = Collected::default();
        let error = derive(&source, &pinned, spec, whole(&pinned, on), 2, &mut sink)
            .await
            .unwrap_err();
        assert!(error.refusal().is_none(), "a failure, not a refusal");
        assert_eq!(sink.restarts, 1, "read once more, after a refresh");
        let text = error.to_string();
        assert!(
            text.starts_with("the source's `")
                && text.contains(&format!(" file `date={on}/"))
                && text.contains(
                    ".parquet` is gone, and so is the table's Delta log: the source was \
                     deleted or moved after this run read it."
                ),
            "{text}"
        );
    }
    // Back where it was, the lake is read as ever.
    std::fs::rename(&moved, lake.root()).unwrap();
    run(
        &source,
        &pinned,
        &erc20_transfers::SPEC,
        whole(&pinned, on),
        2,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_row_whose_transaction_the_source_lacks_fails_the_step() {
    let lake = two_days().await;
    let chain = chain();
    let on = day(20);
    // Without the last transaction of block 1011.
    let mut rows = chain.rows(1_000..=1_019).transactions;
    rows.retain(|tx| (tx.block_num, tx.index) != (1_011, 2));
    lake.replace(
        "transactions",
        on,
        vec![FileSpec::tagged(on, transactions(&rows))],
    )
    .await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for (spec, table) in [
        (&erc20_transfers::SPEC, "logs"),
        (&native_transfers::SPEC, "calls"),
    ] {
        let error = run(&source, &pinned, spec, whole(&pinned, on), 3)
            .await
            .unwrap_err();
        let ScanError::Decode(DecodeError::MissingTransaction { row, tx_index }) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(
            (row.table, row.block_num, *tx_index),
            (table, Some(1_011), 2)
        );
        // The blocks before it derive.
        let before = Step {
            date: on,
            after: 999,
            through: 1_010,
        };
        run(&source, &pinned, spec, before, 3).await.unwrap();
    }

    // A date with rows and no transactions at all.
    let lake = empty_lake();
    let rows = chain.rows(1_000..=1_019);
    lake.create("transactions", &transactions(&[])).await;
    lake.create("calls", &calls(&[])).await;
    lake.append("logs", vec![FileSpec::part(on, logs(&rows.logs))])
        .await;
    lake.append("blocks", vec![FileSpec::part(on, blocks(&rows.blocks))])
        .await;
    let source = self::source(&lake);
    let pinned = source.refresh().await.unwrap();
    let error = run(
        &source,
        &pinned,
        &erc20_transfers::SPEC,
        whole(&pinned, on),
        3,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            ScanError::Decode(DecodeError::MissingTransaction { .. })
        ),
        "{error:?}"
    );
    // And a date without a row of the driver: nothing to hand over.
    let (derived, counted, sink) = run(
        &source,
        &pinned,
        &native_transfers::SPEC,
        whole(&pinned, on),
        3,
    )
    .await
    .unwrap();
    assert_eq!(counted.counters, Counters::new(&native_transfers::SPEC));
    assert!(sink.batches.is_empty());
    assert_eq!(derived.lines().count(), 1, "the header alone");
}

#[tokio::test]
async fn a_null_in_a_transaction_a_row_joins_fails_the_step() {
    let lake = two_days().await;
    let on = day(20);
    let rows = lake.rows("transactions", on).await;
    // The first transaction of block 1002 (the second row) has no sender.
    assert_eq!(cells(&rows, "block_num")[1], "1002");
    let damaged = with_null(&rows, "from", 1);
    lake.replace("transactions", on, vec![FileSpec::tagged(on, damaged)])
        .await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    for spec in both() {
        let error = run(&source, &pinned, spec, whole(&pinned, on), 3)
            .await
            .unwrap_err();
        let ScanError::Decode(DecodeError::Null { row, column }) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(*column, "from");
        assert_eq!(
            row.to_string(),
            "the `transactions` row at block 1002, index 0"
        );
    }
}

/// A sink whose writes or restarts fail.
#[derive(Default)]
struct Refusing {
    writes: bool,
    restarts: bool,
    written: usize,
}

impl Sink for Refusing {
    async fn write(&mut self, rows: RecordBatch) -> Result<(), SinkError> {
        if self.writes {
            return Err("the disk is full".into());
        }
        self.written += rows.num_rows();
        Ok(())
    }

    async fn restart(&mut self) -> Result<(), SinkError> {
        if self.restarts {
            return Err("the files cannot be deleted".into());
        }
        self.written = 0;
        Ok(())
    }
}

#[tokio::test]
async fn a_sink_that_fails_fails_the_step() {
    let lake = two_days().await;
    let on = day(20);
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let spec = &erc20_transfers::SPEC;
    let step = whole(&pinned, on);

    let mut sink = Refusing {
        writes: true,
        ..Refusing::default()
    };
    let error = derive(&source, &pinned, spec, step, 4, &mut sink)
        .await
        .unwrap_err();
    assert!(matches!(error, ScanError::Sink(_)), "{error:?}");
    assert_eq!(
        error.to_string(),
        "writing the derived rows failed: the disk is full"
    );

    // A sink that cannot start over, when a file is gone.
    let files = source.date_files("logs", on).unwrap();
    lake.compact("logs", on).await;
    lake.delete("logs", &files[3].path);
    let mut sink = Refusing {
        restarts: true,
        ..Refusing::default()
    };
    let error = derive(&source, &pinned, spec, step, 4, &mut sink)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "writing the derived rows failed: the files cannot be deleted"
    );
    assert!(sink.written > 0, "rows of the first read were handed over");
}

/// A lookup over the transactions of `date` in batches of `batch_rows`.
fn lookup_of(source: &Source, date: NaiveDate, range: (i64, i64), batch_rows: usize) -> Lookup {
    let files = source.date_files(TRANSACTIONS.name, date).unwrap();
    let store = source.object_store(TRANSACTIONS.name).unwrap();
    let rows = Rows::new(
        store,
        TRANSACTIONS,
        Pushdown::none(),
        files,
        range,
        batch_rows,
    );
    Lookup::new(rows, TRANSACTIONS, date).unwrap()
}

fn keys(lookup: &Lookup) -> Vec<(i64, i64)> {
    lookup.window.held.keys().copied().collect()
}

/// The block of the row a lookup carries over.
fn carried(lookup: &Lookup) -> Option<(i64, usize)> {
    let (batch, row) = lookup.carried.as_ref()?;
    let block = cells(batch, "block_num")[*row].parse().unwrap();
    Some((block, *row))
}

#[tokio::test]
async fn the_lookup_follows_the_driver_block_by_block() {
    // Block `b` has `b % 4` transactions: 1001 one, 1002 two, 1003 three,
    // 1004 none, 1005 one, and so on. One file, read four rows at a time:
    // (1001,0) (1002,0) (1002,1) (1003,0) | (1003,1) (1003,2) (1005,0)
    // (1006,0) | (1006,1) (1007,0) (1007,1) (1007,2) | ...
    let lake = empty_lake();
    lake.flush(&chain(), 1_000..=1_019).await;
    let source = source(&lake);
    source.refresh().await.unwrap();
    let mut lookup = lookup_of(&source, day(20), (999, 1_019), 4);
    assert_eq!(keys(&lookup), []);

    // A driver batch with rows of blocks 1001 and 1003: the transactions of
    // 1002, which it has no row of, are passed over.
    lookup.advance(&[1_001, 1_003]).await.unwrap();
    assert_eq!(
        keys(&lookup),
        [(1_001, 0), (1_003, 0), (1_003, 1), (1_003, 2)]
    );
    // The read stopped at the first row beyond block 1003, in the middle of
    // the second batch: it and the row after it wait.
    assert_eq!(carried(&lookup), Some((1_005, 2)));
    assert_eq!(
        lookup.window.get(1_003, 2),
        Some(Tx {
            from: &Chain::sender(1_003, 2),
            to: &Chain::recipient(1_003, 2),
            status: "FAILED",
            begin_ordinal: 300
        })
    );
    assert_eq!(lookup.window.get(1_002, 0), None);

    // The driver goes on in block 1003, then block 1004, which has no
    // transaction: 1003 stays, 1001 goes, nothing is read.
    lookup.advance(&[1_003, 1_004]).await.unwrap();
    assert_eq!(keys(&lookup), [(1_003, 0), (1_003, 1), (1_003, 2)]);
    assert_eq!(carried(&lookup), Some((1_005, 2)));

    // The row that waited is the one the next batch needs.
    lookup.advance(&[1_005]).await.unwrap();
    assert_eq!(keys(&lookup), [(1_005, 0)]);
    assert_eq!(carried(&lookup), Some((1_006, 3)));

    // A batch of many blocks, across several transactions batches.
    lookup.advance(&[1_006, 1_007, 1_010, 1_011]).await.unwrap();
    assert_eq!(
        keys(&lookup),
        [
            (1_006, 0),
            (1_006, 1),
            (1_007, 0),
            (1_007, 1),
            (1_007, 2),
            (1_010, 0),
            (1_010, 1),
            (1_011, 0),
            (1_011, 1),
            (1_011, 2),
        ]
    );
    assert_eq!(carried(&lookup).map(|(block, _)| block), Some(1_013));

    // The last block of the date, to the end of the stream, and again: the
    // window holds what the driver is at, never the date.
    for _ in 0..2 {
        lookup.advance(&[1_019]).await.unwrap();
        assert_eq!(keys(&lookup), [(1_019, 0), (1_019, 1), (1_019, 2)]);
        assert_eq!(carried(&lookup), None);
    }
    // A batch of no row asks for nothing.
    lookup.advance(&[]).await.unwrap();
    assert_eq!(keys(&lookup).len(), 3);
}

#[tokio::test]
async fn the_lookup_reads_only_the_blocks_of_the_step() {
    let lake = empty_lake();
    lake.flush(&chain(), 1_000..=1_019).await;
    let source = source(&lake);
    source.refresh().await.unwrap();
    // The step (1005, 1010]: block 1005 is before it, 1011 after it.
    let mut lookup = lookup_of(&source, day(20), (1_005, 1_010), 4);
    lookup.advance(&[1_005, 1_006, 1_010, 1_011]).await.unwrap();
    assert_eq!(
        keys(&lookup),
        [(1_006, 0), (1_006, 1), (1_010, 0), (1_010, 1)]
    );
    assert_eq!(carried(&lookup), None);
}

#[tokio::test]
async fn a_lookup_table_needs_a_key_of_one_column() {
    let lake = empty_lake();
    lake.flush(&chain(), 1_000..=1_019).await;
    let source = source(&lake);
    source.refresh().await.unwrap();
    let files = source.date_files("calls", day(20)).unwrap();
    let store = source.object_store("calls").unwrap();
    let calls = native_transfers::CALLS;
    let rows = Rows::new(store, calls, Pushdown::none(), files, (999, 1_019), 4);
    let Err(ScanError::Internal(message)) = Lookup::new(rows, calls, day(20)) else {
        panic!("a lookup by two columns");
    };
    assert!(
        message.contains("must have a key of one column"),
        "{message}"
    );
}

#[tokio::test]
async fn a_step_can_be_derived_on_another_thread() {
    fn sendable<T: Send>(value: T) -> T {
        value
    }
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let all = chain().rows(FIRST..=LAST);
    let step = whole(&pinned, day(20));
    let (expected, _) = oracle(&native_transfers::SPEC, &all, step.after, step.through);
    let task = tokio::spawn(sendable(async move {
        run(&source, &pinned, &native_transfers::SPEC, step, 8).await
    }));
    let (derived, _, _) = task.await.unwrap().unwrap();
    assert_eq!(derived, expected);
}

// ---------------------------------------------------------------------------
// Several tables, one read
// ---------------------------------------------------------------------------

/// The events the chain of [`two_days_of_events`] emits.
const EMITTED: [&Event; 3] = [&uniswap_v2::SWAP, &uniswap_v3::SWAP, &uniswap_v4::SWAP];

fn emitting(rows: &mut ChainRows) {
    rows.emit(&EMITTED);
}

/// [`two_days`] of the chain as `edit` changes it.
async fn two_days_as(edit: fn(&mut ChainRows)) -> Fixture {
    let fixture = empty_lake();
    let mut first = FIRST;
    while first <= LAST {
        fixture.flush_with(&chain(), first..=first + 4, edit).await;
        first += 5;
    }
    fixture
}

/// [`two_days`] of a chain that emits [`EMITTED`].
async fn two_days_of_events() -> Fixture {
    two_days_as(emitting).await
}

/// Tables that read `logs` and `transactions`: the ERC-20 transfers, the
/// three events the chain emits, and one it never does.
fn sharing() -> Vec<TableSpec> {
    let mut specs = vec![erc20_transfers::SPEC];
    specs.extend(
        EMITTED
            .iter()
            .map(|event| *tables::find(event.table).unwrap()),
    );
    specs.push(*tables::find("uniswap_v1_factory_evt_new_exchange").unwrap());
    specs
}

fn source_of(lake: &Lake, specs: &[TableSpec]) -> Source {
    Source::new(lake.store(), &specs.iter().collect::<Vec<_>>())
}

/// The rows `edit` leaves of the chain's blocks `FIRST` to `LAST`.
fn edited(edit: fn(&mut ChainRows)) -> ChainRows {
    let mut all = chain().rows(FIRST..=LAST);
    edit(&mut all);
    all
}

/// One step of every table of `specs` in one read, each into a sink that
/// keeps the rows.
async fn run_all(
    source: &Source,
    pinned: &Pinned,
    specs: &[TableSpec],
    step: Step,
    batch_rows: usize,
) -> Result<(Vec<Result<Derived, ScanError>>, Vec<Collected>), ScanError> {
    let mut sinks: Vec<Collected> = specs.iter().map(|_| Collected::default()).collect();
    let derived = derive_all(source, pinned, specs, step, batch_rows, &mut sinks).await?;
    Ok((derived, sinks))
}

#[tokio::test]
async fn tables_that_share_a_read_derive_what_each_derives_alone() {
    let lake = two_days_of_events().await;
    let specs = sharing();
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    let all = edited(emitting);
    for on in [day(20), day(21)] {
        let step = whole(&pinned, on);
        for batch_rows in [1, 3, BATCH_ROWS] {
            let (derived, sinks) = run_all(&source, &pinned, &specs, step, batch_rows)
                .await
                .unwrap();
            assert_eq!(derived.len(), specs.len());
            for ((spec, derived), sink) in specs.iter().zip(derived).zip(&sinks) {
                let derived = derived.unwrap();
                // What the rules derive in memory, and what the table's own
                // read derives.
                let (expected, counters) = oracle(spec, &all, step.after, step.through);
                let name = spec.name;
                assert_eq!(canonical(&sink.rows(spec)), expected, "{name}");
                assert_eq!(derived.counters, counters, "{name}");
                assert_eq!((derived.attempts, sink.restarts), (1, 0), "{name}");
                let (alone, counted, _) =
                    run(&source, &pinned, spec, step, batch_rows).await.unwrap();
                assert_eq!(alone, expected, "{name}");
                assert_eq!(counted, derived, "{name}");
                // A sink gets its table's rows in the source's order, at
                // least `batch_rows` at a time but for the last.
                let sizes: Vec<usize> = sink.batches.iter().map(RecordBatch::num_rows).collect();
                if let Some((_, full)) = sizes.split_last() {
                    assert!(
                        full.iter().all(|rows| *rows >= batch_rows),
                        "{name}: {sizes:?}"
                    );
                }
                let emitted = EMITTED.iter().any(|event| event.table == name);
                assert_eq!(
                    counters.rows > 0,
                    emitted || name == "erc20_transfers",
                    "{name}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_shared_read_asks_for_each_file_once_whatever_the_tables() {
    let lake = two_days_of_events().await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let specs = sharing();
    let source = Source::new(bucket.store("lake"), &specs.iter().collect::<Vec<_>>());
    let pinned = source.refresh().await.unwrap();
    let step = whole(&pinned, day(20));
    let files = |asked: &[String]| {
        let mut files = asked.to_vec();
        files.sort();
        files.dedup();
        files
    };

    bucket.take_requests();
    // Each table by itself: a table without a candidate, as the last one
    // is, asks for no transaction.
    let mut alone_requests = 0;
    let mut alone_files = Vec::new();
    for spec in &specs {
        run(&source, &pinned, spec, step, BATCH_ROWS).await.unwrap();
        let asked = bucket.take_requests();
        alone_requests += asked.len();
        if spec.name == specs.last().unwrap().name {
            assert!(!asked.iter().any(|file| file.contains("/transactions/")));
        }
        alone_files.extend(asked);
    }
    let alone_files = files(&alone_files);
    run_all(&source, &pinned, &specs, step, BATCH_ROWS)
        .await
        .unwrap();
    let asked = bucket.take_requests();
    // The files the tables ask for between them: the date's four of
    // `blocks`, `logs` and `transactions`.
    assert_eq!(files(&asked), alone_files);
    assert_eq!(alone_files.len(), 12);
    // And about as many requests as one table's read, not five times that.
    assert!(
        asked.len() * 3 < alone_requests,
        "{} requests shared, {alone_requests} one table at a time",
        asked.len()
    );
}

/// The chain of [`emitting`], with the `data` of one Uniswap V3 swap of
/// block 1011, in a transaction that succeeded, no hex.
fn emitting_a_swap_that_is_no_hex(rows: &mut ChainRows) {
    rows.emit(&EMITTED);
    let swap = rows.logs.iter_mut().find(|log| {
        log.block_num == 1_011
            && log.topics[0].as_deref() == Some(uniswap_v3::SWAP.topic0)
            && (log.block_num + log.tx_index) % 5 != 0
    });
    if let Some(log) = swap {
        let bytes = (log.data.as_ref().expect("a swap's data").len() - 2) / 2;
        log.data = Some(format!("0x{}", "zz".repeat(bytes)));
    }
}

#[tokio::test]
async fn rows_that_one_table_cannot_derive_fail_that_table_and_no_other() {
    let lake = two_days_as(emitting_a_swap_that_is_no_hex).await;
    let specs = sharing();
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    let all = edited(emitting_a_swap_that_is_no_hex);
    let step = whole(&pinned, day(20));
    let broken = uniswap_v3::SWAP.table;

    for batch_rows in [2, BATCH_ROWS] {
        let (derived, sinks) = run_all(&source, &pinned, &specs, step, batch_rows)
            .await
            .unwrap();
        for ((spec, derived), sink) in specs.iter().zip(derived).zip(&sinks) {
            let alone = run(&source, &pinned, spec, step, batch_rows).await;
            if spec.name == broken {
                let error = derived.unwrap_err();
                assert!(matches!(error, ScanError::Decode(_)), "{error:?}");
                assert!(error.to_string().contains("block 1011"), "{error}");
                // As the table's own read fails.
                assert_eq!(error.to_string(), alone.unwrap_err().to_string());
                continue;
            }
            let derived = derived.unwrap();
            let (expected, counters) = oracle(spec, &all, step.after, step.through);
            assert_eq!(canonical(&sink.rows(spec)), expected, "{}", spec.name);
            assert_eq!(derived.counters, counters, "{}", spec.name);
            let (alone, counted, _) = alone.unwrap();
            assert_eq!((alone, counted), (expected, derived), "{}", spec.name);
        }
    }
    // The date after it is every table's.
    let (derived, _) = run_all(&source, &pinned, &specs, whole(&pinned, day(21)), 4)
        .await
        .unwrap();
    assert!(derived.iter().all(Result::is_ok));
}

#[tokio::test]
async fn a_read_ends_once_every_table_of_it_has_failed() {
    let lake = two_days_as(emitting_a_swap_that_is_no_hex).await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let swaps = *tables::find(uniswap_v3::SWAP.table).unwrap();
    // Twice the one table: a read of two that both fail at block 1011.
    let specs = [swaps, swaps];
    let source = Source::new(bucket.store("lake"), &[&swaps]);
    let pinned = source.refresh().await.unwrap();
    let on = day(20);
    let last = source.date_files("logs", on).unwrap()[3].path.clone();
    bucket.take_requests();
    let (derived, _) = run_all(&source, &pinned, &specs, whole(&pinned, on), 1)
        .await
        .unwrap();
    assert!(derived.iter().all(Result::is_err), "{derived:?}");
    // The file of blocks 1015 to 1019 was never opened.
    let asked = bucket.take_requests();
    assert!(asked.iter().any(|request| request.contains("/logs/")));
    assert!(
        !asked.iter().any(|request| request.ends_with(&last)),
        "{asked:?}"
    );
}

#[tokio::test]
async fn a_sink_that_fails_fails_its_table_and_no_other() {
    let lake = two_days_of_events().await;
    let specs = sharing();
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    let all = edited(emitting);
    let step = whole(&pinned, day(20));
    // The second table's sink refuses.
    let mut sinks: Vec<Refusing> = specs.iter().map(|_| Refusing::default()).collect();
    sinks[1].writes = true;
    let derived = derive_all(&source, &pinned, &specs, step, 4, &mut sinks)
        .await
        .unwrap();
    for (at, ((spec, derived), sink)) in specs.iter().zip(derived).zip(&sinks).enumerate() {
        if at == 1 {
            assert_eq!(
                derived.unwrap_err().to_string(),
                "writing the derived rows failed: the disk is full"
            );
            continue;
        }
        let (_, counters) = oracle(spec, &all, step.after, step.through);
        assert_eq!(derived.unwrap().counters, counters, "{}", spec.name);
        assert_eq!(sink.written as u64, counters.rows, "{}", spec.name);
    }
}

#[tokio::test]
async fn a_file_found_gone_is_read_again_once_for_every_table() {
    let all = edited(emitting);
    let on = day(20);
    let specs = sharing();
    for table in ["blocks", "logs", "transactions"] {
        let lake = two_days_of_events().await;
        let source = source_of(&lake, &specs);
        let pinned = source.refresh().await.unwrap();
        for path in lake.compact(table, on).await {
            lake.delete(table, &path);
        }
        let step = whole(&pinned, on);
        let (derived, sinks) = run_all(&source, &pinned, &specs, step, 4).await.unwrap();
        for ((spec, derived), sink) in specs.iter().zip(derived).zip(&sinks) {
            let derived = derived.unwrap();
            let (expected, counters) = oracle(spec, &all, step.after, step.through);
            // No row twice: every sink started over.
            assert_eq!(
                canonical(&sink.rows(spec)),
                expected,
                "{} {table}",
                spec.name
            );
            assert_eq!(derived.counters, counters);
            assert_eq!((derived.attempts, sink.restarts), (2, 1), "{}", spec.name);
        }
    }

    // A sink that cannot start over fails its table; the others are read
    // again.
    let lake = two_days_of_events().await;
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    for path in lake.compact("logs", on).await {
        lake.delete("logs", &path);
    }
    let mut sinks: Vec<Refusing> = specs.iter().map(|_| Refusing::default()).collect();
    sinks[2].restarts = true;
    let step = whole(&pinned, on);
    let derived = derive_all(&source, &pinned, &specs, step, 4, &mut sinks)
        .await
        .unwrap();
    for (at, ((spec, derived), sink)) in specs.iter().zip(derived).zip(&sinks).enumerate() {
        if at == 2 {
            assert_eq!(
                derived.unwrap_err().to_string(),
                "writing the derived rows failed: the files cannot be deleted"
            );
            continue;
        }
        let (_, counters) = oracle(spec, &all, step.after, step.through);
        let derived = derived.unwrap();
        assert_eq!((derived.counters, derived.attempts), (counters.clone(), 2));
        assert_eq!(sink.written as u64, counters.rows, "{}", spec.name);
    }
}

#[tokio::test]
async fn a_row_out_of_order_fails_every_table_of_the_read() {
    // Block 1010 whole in two files of `logs`: every log of it is there
    // twice, the events as much as the transfers.
    let lake = two_days_of_events().await;
    let on = day(20);
    let piece = |numbers| {
        let mut rows = chain().rows(numbers);
        emitting(&mut rows);
        FileSpec::tagged(on, logs(&rows.logs))
    };
    let twice = vec![
        piece(1_000..=1_010).named("first.parquet"),
        piece(1_010..=1_019).named("second.parquet"),
    ];
    lake.replace("logs", on, twice).await;
    let specs = sharing();
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    let step = whole(&pinned, on);
    let error = run_all(&source, &pinned, &specs, step, 4)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(refused(error).rule(), "rows_order");
    // A table without a row of the block is in the read, and fails with it;
    // read alone it meets no row at all.
    let never = specs.last().unwrap();
    let (_, derived, sink) = run(&source, &pinned, never, step, 4).await.unwrap();
    assert_eq!(derived.counters.candidates, 0);
    assert!(sink.batches.is_empty());
}

#[tokio::test]
async fn a_shared_read_is_of_tables_that_read_the_same_source_tables() {
    let lake = two_days().await;
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    let step = whole(&pinned, day(20));
    let message = |specs: &[TableSpec], sinks: usize| {
        let (source, pinned) = (&source, &pinned);
        let specs = specs.to_vec();
        async move {
            let mut sinks: Vec<Collected> = (0..sinks).map(|_| Collected::default()).collect();
            derive_all(source, pinned, &specs, step, 4, &mut sinks)
                .await
                .map(|_| ())
                .unwrap_err()
                .to_string()
        }
    };
    assert_eq!(
        message(&[erc20_transfers::SPEC, native_transfers::SPEC], 2).await,
        "a shared read cannot serve `native_transfers` with `erc20_transfers`: they read other \
         tables or other columns (a defect of fireparq derive)"
    );
    assert_eq!(
        message(&[], 0).await,
        "a shared read serves no table (a defect of fireparq derive)"
    );
    assert_eq!(
        message(&[erc20_transfers::SPEC], 2).await,
        "a shared read of 1 tables has 2 sinks (a defect of fireparq derive)"
    );
}

const TOPIC0: &str = "topic0";

/// Conditions of two shapes: one column and one value, and two columns.
static TRANSFERS: [Predicate; 1] = [Predicate::Equals {
    column: TOPIC0,
    value: erc20_transfers::TRANSFER_TOPIC,
}];
static V2_SWAPS: [Predicate; 1] = [Predicate::Equals {
    column: TOPIC0,
    value: uniswap_v2::SWAP.topic0,
}];
static V3_SWAPS_OF_OTHERS: [Predicate; 2] = [
    Predicate::Equals {
        column: TOPIC0,
        value: uniswap_v3::SWAP.topic0,
    },
    Predicate::Differs {
        column: "address",
        value: "0x0000000000000000000000000000000000000000",
    },
];

#[test]
fn the_conditions_of_a_read_are_each_tables_once_and_none_when_a_table_has_none() {
    let none = Pushdown::none();
    assert_eq!(Pushdown::any([]), none);
    assert_eq!(Pushdown::any([&TRANSFERS[..], &[]]), none);
    assert_eq!(none.columns().count(), 0);
    let one = Pushdown::any([&TRANSFERS[..]]);
    assert_eq!(Pushdown::any([&TRANSFERS[..], &TRANSFERS[..]]), one);
    assert_eq!(one.lists.len(), 1);

    // One lookup per row serves conditions that are each one value of one
    // column, and no others.
    let (column, values) = Pushdown::any([&TRANSFERS[..], &V2_SWAPS[..]])
        .one_of()
        .unwrap();
    assert_eq!(column, TOPIC0);
    assert_eq!(values.len(), 2);
    let mixed = Pushdown::any([&TRANSFERS[..], &V3_SWAPS_OF_OTHERS[..]]);
    assert!(mixed.one_of().is_none());
    let columns: Vec<&str> = mixed.columns().map(|(column, _)| column).collect();
    assert_eq!(columns, [TOPIC0, TOPIC0, "address"]);
    static ELSEWHERE: [Predicate; 1] = [Predicate::Equals {
        column: "address",
        value: "0x00",
    }];
    assert!(Pushdown::any([&TRANSFERS[..], &ELSEWHERE[..]])
        .one_of()
        .is_none());
}

/// The `block_index` of every row `rows` gives, in order.
async fn indexes(mut rows: Rows) -> Vec<(i64, i64)> {
    let mut found = Vec::new();
    while let Some(batch) = rows.next().await.unwrap() {
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone()
        };
        let (blocks, indexes) = (column(BLOCK_NUM), column("block_index"));
        found.extend((0..batch.num_rows()).map(|row| (blocks.value(row), indexes.value(row))));
    }
    found
}

#[tokio::test]
async fn a_read_with_several_tables_conditions_takes_the_rows_any_of_them_takes() {
    let lake = two_days_of_events().await;
    let specs = sharing();
    let source = source_of(&lake, &specs);
    let pinned = source.refresh().await.unwrap();
    let on = day(20);
    let range = pinned.dates.get(on).unwrap();
    let all = edited(emitting);
    let read = |pushdown: Pushdown| {
        let store = source.object_store("logs").unwrap();
        let files = source.date_files("logs", on).unwrap();
        let blocks = (range.first - 1, range.last);
        indexes(Rows::new(
            store,
            erc20_transfers::LOGS,
            pushdown,
            files,
            blocks,
            3,
        ))
    };
    // The rows of the date whose `topic0` is one of `topics`.
    let expected = |topics: &[&str]| -> Vec<(i64, i64)> {
        all.logs
            .iter()
            .filter(|log| log.block_num <= range.last)
            .filter(|log| topics.contains(&log.topics[0].as_deref().unwrap()))
            .map(|log| (log.block_num, log.block_index))
            .collect()
    };
    let transfers = erc20_transfers::TRANSFER_TOPIC;
    let (v2, v3) = (uniswap_v2::SWAP.topic0, uniswap_v3::SWAP.topic0);

    let one = read(Pushdown::any([&TRANSFERS[..]])).await;
    assert_eq!(one, expected(&[transfers]));
    // One value of one column each: one lookup per row.
    let two = read(Pushdown::any([&TRANSFERS[..], &V2_SWAPS[..]])).await;
    assert_eq!(two, expected(&[transfers, v2]));
    assert!(two.len() > one.len());
    // Conditions of other shapes: each list evaluated, and any of them
    // takes the row. No log of the chain is emitted by the zero address.
    let mixed = read(Pushdown::any([&V2_SWAPS[..], &V3_SWAPS_OF_OTHERS[..]])).await;
    assert_eq!(mixed, expected(&[v2, v3]));
    assert!(!mixed.is_empty() && mixed.len() < two.len() + one.len());
    // Without a condition, every row.
    let every = read(Pushdown::none()).await;
    assert_eq!(
        every.len(),
        all.logs
            .iter()
            .filter(|log| log.block_num <= range.last)
            .count()
    );
}

#[test]
fn event_rows_index_is_per_batch_and_preserves_source_order() {
    let specs = sharing();
    let mut index = EventRows::new(&specs);
    let emit = |event| rows::event_log(event, 0, 1, 0);
    let other = Log::transfer(0, 1, 2, rows::word(3));
    index.index(&logs(&[
        emit(EMITTED[0]),
        other.clone(),
        emit(EMITTED[1]),
        other.topic(0, None),
        emit(EMITTED[0]),
    ]));
    assert_eq!(index.rows(&specs[0]), None);
    assert_eq!(index.rows(&specs[1]), Some(&[0, 4][..]));
    assert_eq!(index.rows(&specs[2]), Some(&[2][..]));
    index.index(&logs(&[emit(EMITTED[1])]));
    assert_eq!(index.rows(&specs[1]), Some(&[][..]));
    assert_eq!(index.rows(&specs[2]), Some(&[0][..]));
}
