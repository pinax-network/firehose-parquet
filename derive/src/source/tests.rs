//! Tests of the source contract: the pure rules on hand-made files, then
//! the same rules read from the logs of small lakes on disk.

use std::sync::Arc;

use chrono::NaiveDate;
use deltalake_core::arrow::array::{ArrayRef, RecordBatch, StringArray};
use deltalake_core::arrow::datatypes::{DataType as ArrowType, Field, Schema};

use super::*;
use crate::tables::{self, erc20_transfers, native_transfers};
use crate::testing::bucket::Bucket;
use crate::testing::{
    blocks, date, extended_blocks, transactions, Block, Chain, FileSpec, Lake, Transaction,
};

/// September `day`, 2026.
fn day(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 9, day).unwrap()
}

/// A file of September `on`, as a log would describe it.
fn file(name: &str, on: u32, (first, last): (i64, i64), rows: u64, order: FileOrder) -> SourceFile {
    let path = format!("date={}/{name}", day(on));
    SourceFile::described(&path, day(on), (first, last), rows, order)
}

/// A part of `fireparq build` that holds one row per block.
fn part(name: &str, on: u32, blocks: (i64, i64)) -> SourceFile {
    let rows = u64::try_from(blocks.1 - blocks.0 + 1).unwrap();
    file(name, on, blocks, rows, FileOrder::Part)
}

fn tagged(name: &str, blocks: (i64, i64)) -> SourceFile {
    file(name, 20, blocks, 10, FileOrder::Tagged)
}

/// What a refusal says, and its likely cause.
fn said(table: &str, date: Option<NaiveDate>, problem: Problem) -> (String, String) {
    let text = SourceError::unsupported(table, date, problem).to_string();
    let (said, cause) = text
        .split_once(". Likely cause: ")
        .unwrap_or_else(|| panic!("no cause in: {text}"));
    (said.to_owned(), cause.to_owned())
}

/// The rule a refusal is about.
fn broken(error: SourceError) -> Problem {
    unsupported(error).problem
}

fn unsupported(error: SourceError) -> Unsupported {
    match error {
        SourceError::Unsupported(unsupported) => *unsupported,
        other => panic!("not a refusal of the contract: {other}"),
    }
}

fn paths(files: &[SourceFile]) -> Vec<&str> {
    files.iter().map(|file| file.path.as_str()).collect()
}

#[test]
fn a_date_is_its_days_since_1970() {
    assert_eq!(date32(date("1970-01-01")), 0);
    assert_eq!(date32(date("1970-01-02")), 1);
    assert_eq!(date32(date("1969-12-31")), -1);
    // The spike's two dates.
    assert_eq!(date32(date("2026-09-20")), 20_716);
    assert_eq!(date32(date("2026-09-21")), 20_717);
    assert_eq!(from_date32(20_716), Some(date("2026-09-20")));
    assert_eq!(from_date32(0), Some(date("1970-01-01")));
    assert_eq!(from_date32(i32::MAX), None);
    assert_eq!(from_date32(i32::MIN), None);
}

#[test]
fn a_partition_value_is_a_date_written_in_ten_characters() {
    assert_eq!(parse_date("2026-09-05"), Some(day(5)));
    for text in [
        "2026-9-5",
        "2026-09-5",
        "2026-09-31",
        "20260905",
        "2026-09-05 ",
        "",
    ] {
        assert_eq!(parse_date(text), None, "{text:?}");
    }
}

fn range(on: u32, first: i64, last: i64) -> DateRange {
    DateRange {
        date: day(on),
        first,
        last,
        files: 1,
    }
}

#[test]
fn a_date_map_needs_dates_that_ascend_and_blocks_that_continue() {
    assert!(DateMap::new(vec![range(20, 100, 103), range(21, 104, 107)]).is_some());
    // A date without a block in between is no gap.
    assert!(DateMap::new(vec![range(20, 100, 103), range(22, 104, 104)]).is_some());
    for (dates, why) in [
        (vec![], "no date"),
        (vec![range(20, 100, 99)], "a date without a block"),
        (
            vec![range(20, 100, 103), range(21, 105, 107)],
            "a block missing between two dates",
        ),
        (
            vec![range(20, 100, 103), range(21, 103, 107)],
            "a block in two dates",
        ),
        (
            vec![range(21, 100, 103), range(20, 104, 107)],
            "dates that go back",
        ),
        (
            vec![range(20, 100, 103), range(20, 104, 107)],
            "a date twice",
        ),
    ] {
        assert_eq!(DateMap::new(dates), None, "{why}");
    }
}

#[test]
fn a_date_map_knows_the_frontier_the_open_date_and_the_date_of_a_block() {
    let map = DateMap::new(vec![
        range(20, 100, 103),
        range(21, 104, 107),
        range(23, 108, 109),
    ])
    .unwrap();
    assert_eq!((map.first(), map.frontier(), map.len()), (100, 109, 3));
    assert_eq!(map.first_date().date, day(20));
    assert_eq!(map.open().date, day(23));
    assert_eq!(
        map.iter().map(|range| range.date).collect::<Vec<_>>(),
        [day(20), day(21), day(23)]
    );
    assert_eq!(map.get(day(21)), Some(&range(21, 104, 107)));
    assert_eq!(map.get(day(22)), None);
    assert_eq!(
        (map.get(day(21)).unwrap().blocks(), range(20, 5, 5).blocks()),
        (4, 1)
    );
    assert_eq!(range(20, 0, 0).date32(), 20_716);

    for (block, on) in [
        (100, Some(20)),
        (103, Some(20)),
        (104, Some(21)),
        (107, Some(21)),
        (108, Some(23)),
        (109, Some(23)),
        (99, None),
        (110, None),
    ] {
        let found = map.of_block(block).map(|range| range.date);
        assert_eq!(found, on.map(day), "block {block}");
    }

    // Closed: a date of the source that is not the newest.
    assert!(map.is_closed(day(20)) && map.is_closed(day(21)));
    assert!(!map.is_closed(day(23)), "the open date");
    assert!(!map.is_closed(day(22)), "no date of the source");
    assert!(!map.is_closed(day(19)) && !map.is_closed(day(24)));
}

#[test]
fn files_that_tile_give_every_date_its_blocks() {
    // Given out of order, two files in the first date.
    let files = vec![
        part("part-v1-c.parquet", 21, (104, 107)),
        part("part-v1-a.parquet", 20, (100, 101)),
        part("part-v1-d.parquet", 23, (108, 108)),
        part("part-v1-b.parquet", 20, (102, 103)),
    ];
    let map = tile(files).unwrap();
    assert_eq!(
        map.iter().cloned().collect::<Vec<_>>(),
        [
            DateRange {
                date: day(20),
                first: 100,
                last: 103,
                files: 2
            },
            range(21, 104, 107),
            range(23, 108, 108),
        ]
    );
}

const A: &str = "`date=2026-09-20/part-v1-a.parquet` (blocks 100 to 150, 51 rows)";

#[test]
fn a_hole_between_two_files_of_blocks_is_refused() {
    let (before, after) = (
        part("part-v1-a.parquet", 20, (100, 150)),
        part("part-v1-b.parquet", 20, (161, 200)),
    );
    let problem = broken(tile(vec![after.clone(), before.clone()]).unwrap_err());
    assert_eq!(problem, Problem::Gap { before, after });
    let (said, cause) = said("blocks", None, problem);
    assert_eq!(
        said,
        format!(
            "the source's `blocks` table: blocks 151 to 160 are missing, between {A} and \
             `date=2026-09-20/part-v1-b.parquet` (blocks 161 to 200, 40 rows)"
        )
    );
    assert_eq!(
        cause,
        "a hole in the lake, or a parallel backfill that is not sealed yet: derive needs every \
         block up to the frontier. Run it again once `fireparq backfill seal` has succeeded"
    );
}

#[test]
fn a_block_in_two_files_of_blocks_is_refused() {
    let (first, second) = (
        part("part-v1-a.parquet", 20, (100, 150)),
        part("part-v1-b.parquet", 20, (150, 200)),
    );
    let problem = broken(tile(vec![first.clone(), second.clone()]).unwrap_err());
    assert_eq!(problem, Problem::Duplicate { first, second });
    let (said, cause) = said("blocks", None, problem);
    assert_eq!(
        said,
        format!(
            "the source's `blocks` table: block 150 is in two files, {A} and \
             `date=2026-09-20/part-v1-b.parquet` (blocks 150 to 200, 51 rows)"
        )
    );
    assert_eq!(
        cause,
        "a day in the lake twice: two overlapping `fireparq maintenance` runs up to v1.8.0 could \
         both compact a date and leave its rows twice (#717). The date has to be rebuilt in the \
         source"
    );

    // A day compacted twice: the same blocks in two files.
    let twice = vec![
        file("x.parquet", 20, (100, 150), 51, FileOrder::Tagged),
        file("y.parquet", 20, (100, 150), 51, FileOrder::Tagged),
    ];
    assert!(matches!(
        broken(tile(twice).unwrap_err()),
        Problem::Duplicate { .. }
    ));
}

#[test]
fn a_file_of_blocks_that_does_not_hold_one_row_per_block_is_refused() {
    for rows in [50, 52, 102] {
        let odd = file("part-v1-a.parquet", 20, (100, 150), rows, FileOrder::Part);
        let problem = broken(tile(vec![odd.clone()]).unwrap_err());
        assert_eq!(problem, Problem::Records { file: odd });
        let (said, cause) = said("blocks", None, problem);
        assert_eq!(
            said,
            format!(
                "the source's `blocks` table: `date=2026-09-20/part-v1-a.parquet` (blocks 100 to \
                 150, {rows} rows) does not hold one row per block: its range has 51 blocks"
            )
        );
        assert!(
            cause
                .starts_with("a block is missing from the file or is in it twice; two overlapping"),
            "{cause}"
        );
    }
}

#[test]
fn a_later_block_in_an_earlier_date_is_refused() {
    // Block 161 is back in the date before the one of block 160.
    let files = vec![
        part("part-v1-a.parquet", 20, (100, 150)),
        part("part-v1-b.parquet", 21, (151, 160)),
        part("part-v1-c.parquet", 20, (161, 170)),
    ];
    let problem = broken(tile(files.clone()).unwrap_err());
    assert_eq!(
        problem,
        Problem::Dates {
            first: files[1].clone(),
            second: files[2].clone()
        }
    );
    let (said, cause) = said("blocks", None, problem);
    assert_eq!(
        said,
        "the source's `blocks` table: block 161 is in date 2026-09-20, after block 160 in date \
         2026-09-21: `date=2026-09-20/part-v1-c.parquet` (blocks 161 to 170, 10 rows) follows \
         `date=2026-09-21/part-v1-b.parquet` (blocks 151 to 160, 10 rows)"
    );
    assert_eq!(
        cause,
        "a block time that goes back across midnight UTC: a date that looked complete got \
         another block, so no date of this lake can be derived as a whole"
    );
}

#[test]
fn a_file_of_blocks_whose_log_entry_has_no_row_count_is_refused() {
    let mut blind = part("part-v1-a.parquet", 20, (100, 150));
    blind.rows = None;
    let problem = broken(tile(vec![blind]).unwrap_err());
    let (said, _) = said("blocks", None, problem);
    assert_eq!(
        said,
        "the source's `blocks` table: the log entry of `date=2026-09-20/part-v1-a.parquet` has \
         no `numRecords` (`add.stats`)"
    );
}

#[test]
fn the_files_of_a_date_come_in_block_order_then_by_path() {
    let files = vec![
        tagged("d.parquet", (30, 40)),
        tagged("b.parquet", (10, 20)),
        tagged("c.parquet", (20, 30)),
        tagged("a.parquet", (20, 20)),
    ];
    let ordered = in_writer_order("logs", day(20), files).unwrap();
    assert_eq!(
        paths(&ordered),
        [
            "date=2026-09-20/b.parquet",
            "date=2026-09-20/a.parquet",
            "date=2026-09-20/c.parquet",
            "date=2026-09-20/d.parquet",
        ]
    );
    // Two files of one block: the path decides.
    let same = vec![tagged("z.parquet", (7, 7)), tagged("y.parquet", (7, 7))];
    assert_eq!(
        paths(&in_writer_order("logs", day(20), same).unwrap()),
        ["date=2026-09-20/y.parquet", "date=2026-09-20/z.parquet"]
    );
    assert_eq!(in_writer_order("logs", day(20), vec![]), Ok(vec![]));
}

#[test]
fn a_file_that_is_neither_a_part_nor_tagged_is_refused() {
    let unknown = file(
        "part-00000-c000.zstd.parquet",
        20,
        (10, 20),
        500,
        FileOrder::Unknown,
    );
    let files = vec![
        part("part-v1-a.parquet", 20, (1, 9)),
        unknown.clone(),
        tagged("b.parquet", (21, 30)),
    ];
    let problem = broken(in_writer_order("logs", day(20), files).unwrap_err());
    assert_eq!(problem, Problem::RowOrder { file: unknown });
    let (said, cause) = said("logs", Some(day(20)), problem);
    assert_eq!(
        said,
        "the source's `logs` table, date 2026-09-20: \
         `date=2026-09-20/part-00000-c000.zstd.parquet` (blocks 10 to 20, 500 rows) is neither a \
         `part-v1-*` part of `fireparq build` nor tagged `fireparq.rowOrder = writer`, so nothing \
         says its rows are in the writer's order"
    );
    assert_eq!(
        cause,
        "a compaction by delta-rs's own OPTIMIZE (`fireparq maintenance` up to 1.0.5), which \
         does not keep the order of rows. `fireparq maintenance` on the source sorts such a date \
         back into the writer's order (a repair, `OPTIMIZE_REPAIR_DATES` dates per table per \
         run); derive it after that"
    );
}

#[test]
fn parts_and_tagged_files_are_in_the_writers_order() {
    let files = vec![
        part("part-v1-a.parquet", 20, (1, 9)),
        tagged("b.parquet", (10, 20)),
        part("part-v1-c.parquet", 20, (21, 30)),
    ];
    assert_eq!(in_writer_order("logs", day(20), files.clone()), Ok(files));
}

#[test]
fn files_of_a_date_that_overlap_are_refused() {
    let (first, second) = (tagged("a.parquet", (10, 20)), tagged("b.parquet", (19, 30)));
    let problem =
        broken(in_writer_order("logs", day(20), vec![second.clone(), first.clone()]).unwrap_err());
    assert_eq!(problem, Problem::Overlap { first, second });
    let (said, cause) = said("calls", Some(day(20)), problem);
    assert_eq!(
        said,
        "the source's `calls` table, date 2026-09-20: two files hold blocks 19 to 20: \
         `date=2026-09-20/a.parquet` (blocks 10 to 20, 10 rows) and `date=2026-09-20/b.parquet` \
         (blocks 19 to 30, 10 rows)"
    );
    assert!(
        cause.contains("`fireparq maintenance` on the source sorts such a date"),
        "{cause}"
    );
    assert!(cause.contains("has to be rebuilt in the source"), "{cause}");

    // A file inside another, and two parts that overlap.
    for (outer, inner) in [
        (tagged("a.parquet", (10, 30)), tagged("b.parquet", (15, 16))),
        (
            part("part-v1-a.parquet", 20, (10, 30)),
            part("part-v1-b.parquet", 20, (30, 31)),
        ),
    ] {
        let refused = broken(in_writer_order("logs", day(20), vec![outer, inner]).unwrap_err());
        assert!(
            matches!(
                refused,
                Problem::Overlap { .. } | Problem::SharedBlock { .. }
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn two_tagged_files_may_share_their_boundary_block() {
    // Block 20 is split across the first two files, block 30 across the
    // last two, and a file in between holds rows of block 20 alone.
    let files = vec![
        tagged("a.parquet", (10, 20)),
        tagged("b.parquet", (20, 20)),
        tagged("c.parquet", (20, 30)),
        tagged("d.parquet", (30, 40)),
    ];
    assert_eq!(in_writer_order("logs", day(20), files.clone()), Ok(files));
}

#[test]
fn a_block_shared_with_a_part_of_fireparq_build_is_refused() {
    for (first, second) in [
        (
            part("part-v1-a.parquet", 20, (10, 20)),
            tagged("b.parquet", (20, 30)),
        ),
        (
            tagged("a.parquet", (10, 20)),
            part("part-v1-b.parquet", 20, (20, 30)),
        ),
        (
            part("part-v1-a.parquet", 20, (10, 20)),
            part("part-v1-b.parquet", 20, (20, 30)),
        ),
    ] {
        let problem = broken(
            in_writer_order("logs", day(20), vec![first.clone(), second.clone()]).unwrap_err(),
        );
        assert_eq!(
            problem,
            Problem::SharedBlock {
                first: first.clone(),
                second: second.clone()
            }
        );
        let (said, cause) = said("transactions", Some(day(20)), problem);
        assert_eq!(
            said,
            format!(
                "the source's `transactions` table, date 2026-09-20: block 20 is in two files \
                 and one of them is a part of `fireparq build`: {first} and {second}"
            )
        );
        assert!(
            cause.starts_with(
                "a part of `fireparq build` holds whole blocks, so the block is in the date twice"
            ),
            "{cause}"
        );
    }
}

#[test]
fn every_refusal_has_a_name_its_files_and_a_cause() {
    let (a, b) = (tagged("a.parquet", (1, 2)), tagged("b.parquet", (3, 4)));
    let position = |block: i64| Position {
        block,
        key: vec![("tx_index", 1), ("call_index", 2)],
    };
    let named = |name: &str| name.to_owned();
    let problems = vec![
        (
            Problem::NotALake {
                property: "fireparq.chain",
            },
            0,
        ),
        (
            Problem::Family {
                found: named("solana"),
                expected: "evm",
            },
            0,
        ),
        (
            Problem::NotFinal {
                column: "fork_step",
            },
            0,
        ),
        (
            Problem::Stats {
                file: named("f"),
                lacks: "x",
            },
            1,
        ),
        (Problem::Records { file: a.clone() }, 1),
        (
            Problem::Gap {
                before: a.clone(),
                after: b.clone(),
            },
            2,
        ),
        (
            Problem::Duplicate {
                first: a.clone(),
                second: b.clone(),
            },
            2,
        ),
        (
            Problem::Dates {
                first: a.clone(),
                second: b.clone(),
            },
            2,
        ),
        (Problem::RowOrder { file: a.clone() }, 1),
        (
            Problem::Overlap {
                first: a.clone(),
                second: b.clone(),
            },
            2,
        ),
        (
            Problem::SharedBlock {
                first: a.clone(),
                second: b.clone(),
            },
            2,
        ),
        (
            Problem::Column {
                file: named("f"),
                column: named("topic0"),
                expected: named("Utf8"),
                found: None,
            },
            1,
        ),
        (
            Problem::NullKey {
                file: named("f"),
                column: named("index"),
            },
            1,
        ),
        (
            Problem::Order {
                file: named("f"),
                previous_file: Some(named("e")),
                previous: position(9),
                row: position(8),
            },
            2,
        ),
        (
            Problem::Detail {
                file: named("f"),
                block: 5,
                level: None,
            },
            1,
        ),
        (
            Problem::Blocks {
                file: Some(named("f")),
                expected: 5,
                found: Some(6),
            },
            1,
        ),
    ];
    let mut rules = Vec::new();
    for (problem, files) in problems {
        let refusal = unsupported(SourceError::unsupported("calls", Some(day(20)), problem));
        assert_eq!(refusal.files().len(), files, "{refusal}");
        assert!(refusal.cause().len() > 40, "{refusal}");
        let text = refusal.to_string();
        assert!(
            text.starts_with("the source's `calls` table, date 2026-09-20: "),
            "{text}"
        );
        assert!(text.ends_with(&refusal.cause()), "{text}");
        assert!(!rules.contains(&refusal.rule()), "{} twice", refusal.rule());
        rules.push(refusal.rule());
    }
    assert_eq!(
        rules,
        [
            "not_a_lake",
            "block_type",
            "not_final",
            "file_stats",
            "blocks_records",
            "blocks_gap",
            "blocks_duplicate",
            "blocks_dates",
            "row_order",
            "files_overlap",
            "shared_block",
            "column",
            "null_key",
            "rows_order",
            "detail_level",
            "blocks_rows",
        ]
    );
}

#[test]
fn a_file_overlaps_a_range_by_inclusive_bounds() {
    let held = tagged("a.parquet", (10, 20));
    // (after, through]: `after` is not read, `through` is.
    for (after, through, overlaps) in [
        (0, 9, false),
        (0, 10, true),
        (9, 10, true),
        (10, 11, true),
        (19, 20, true),
        (19, 99, true),
        (20, 99, false),
        (20, 21, false),
    ] {
        assert_eq!(
            held.overlaps(after, through),
            overlaps,
            "({after}, {through}]"
        );
    }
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

/// Four blocks a day from block 100, the first of 2026-09-20.
fn chain() -> Chain {
    Chain::new(day(20), 100, 4)
}

/// Blocks 100 to 109 of [`chain`]: two whole days and half of a third.
async fn three_days() -> Fixture {
    let fixture = empty_lake();
    fixture.flush(&chain(), 100..=109).await;
    fixture
}

fn core() -> Vec<&'static TableSpec> {
    tables::core().iter().collect()
}

fn source(lake: &Lake) -> Source {
    Source::new(lake.store(), &core())
}

/// The `metaData.id` of `table`, from its first commit.
fn table_id(lake: &Lake, table: &str) -> String {
    let commit = lake.file(table, "_delta_log/00000000000000000000.json");
    std::fs::read_to_string(commit)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find_map(|action| Some(action.get("metaData")?.get("id")?.as_str()?.to_owned()))
        .expect("a metaData action")
}

#[tokio::test]
async fn a_round_pins_the_chain_the_frontier_and_the_dates_from_the_log_of_blocks() {
    let lake = three_days().await;
    let pinned = source(&lake).refresh().await.unwrap();

    assert_eq!(pinned.chain, "eth-mainnet");
    assert_eq!(pinned.block_type, "evm");
    assert_eq!(pinned.table_id, table_id(&lake, "blocks"));
    assert_ne!(pinned.table_id, table_id(&lake, "logs"));
    // Created, then one commit per date.
    assert_eq!(pinned.version, 3);
    assert_eq!((pinned.first(), pinned.frontier()), (100, 109));
    assert_eq!(
        pinned.dates.iter().cloned().collect::<Vec<_>>(),
        [
            range(20, 100, 103),
            range(21, 104, 107),
            range(22, 108, 109)
        ]
    );
    assert_eq!(pinned.dates.open().date, day(22));
    assert!(pinned.dates.is_closed(day(21)));
}

#[tokio::test]
async fn a_later_round_sees_what_was_committed_since_and_an_earlier_pin_stands() {
    let lake = three_days().await;
    let source = source(&lake);
    let first = source.refresh().await.unwrap();
    assert_eq!(source.date_files("logs", day(22)).unwrap().len(), 1);

    // The open date grows, then closes.
    lake.flush(&chain(), 110..=113).await;
    assert_eq!(first.frontier(), 109, "a pin is what its round saw");
    assert_eq!(
        source.date_files("logs", day(22)).unwrap().len(),
        1,
        "the handles are those of the round"
    );

    let second = source.refresh().await.unwrap();
    assert_eq!((second.first(), second.frontier()), (100, 113));
    assert_eq!(second.version, 5);
    assert_eq!(second.table_id, first.table_id);
    assert_eq!(second.dates.open().date, day(23));
    assert!(second.dates.is_closed(day(22)));
    assert_eq!(
        second.dates.get(day(22)),
        Some(&DateRange {
            date: day(22),
            first: 108,
            last: 111,
            files: 2
        })
    );
    assert_eq!(source.date_files("logs", day(22)).unwrap().len(), 2);
}

/// The table each request of `requests` is for, without repeats in a row.
fn tables_asked(requests: &[String]) -> Vec<String> {
    let mut tables: Vec<String> = Vec::new();
    for request in requests {
        let key = request.split(' ').nth(1).unwrap();
        let table = key.split('/').nth(1).unwrap_or_default().to_owned();
        if tables.last() != Some(&table) {
            tables.push(table);
        }
    }
    tables
}

#[tokio::test]
async fn blocks_is_refreshed_before_every_other_table_and_no_data_file_is_read() {
    let lake = three_days().await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &core());
    let expected = [
        "blocks",
        "logs",
        "transactions",
        "calls",
        "set_code_authorizations",
        "balance_changes",
        "nonce_changes",
        "account_creations",
        "gas_changes",
        "code_changes",
        "system_calls",
        "system_balance_changes",
        "call_logs",
        "storage_changes",
        "keccak_preimages",
        "system_code_changes",
        "system_storage_changes",
    ];

    let first = source.refresh().await.unwrap();
    let requests = bucket.take_requests();
    assert_eq!(
        tables_asked(&requests),
        expected,
        "blocks first, then each table the selected tables read, once"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.contains("/_delta_log")),
        "only the logs are read: {requests:?}"
    );
    assert_eq!((first.first(), first.frontier()), (100, 109));

    // The same on every later round, with what was committed since.
    lake.flush(&chain(), 110..=111).await;
    let second = source.refresh().await.unwrap();
    let requests = bucket.take_requests();
    assert_eq!(tables_asked(&requests), expected);
    assert!(requests
        .iter()
        .all(|request| request.contains("/_delta_log")));
    assert_eq!(second.frontier(), 111);

    // And the files of a date come from the handles: nothing is requested.
    assert_eq!(source.date_files("calls", day(22)).unwrap().len(), 2);
    assert_eq!(bucket.take_requests(), Vec::<String>::new());
}

#[tokio::test]
async fn a_lake_with_a_hole_is_refused_with_the_two_files_around_it() {
    let lake = empty_lake();
    let before = lake
        .append(
            "blocks",
            vec![FileSpec::part(day(20), extended_blocks(100..=103))],
        )
        .await;
    let after = lake
        .append(
            "blocks",
            vec![FileSpec::part(day(21), extended_blocks(106..=107))],
        )
        .await;

    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_gap");
    assert_eq!((refusal.table.as_str(), refusal.date), ("blocks", None));
    assert_eq!(refusal.files(), [before[0].as_str(), after[0].as_str()]);
    let text = refusal.to_string();
    assert!(text.contains("blocks 104 to 105 are missing"), "{text}");
    assert!(
        text.contains("a parallel backfill that is not sealed yet"),
        "{text}"
    );
}

#[tokio::test]
async fn a_day_of_blocks_that_is_there_twice_is_refused() {
    // The same day in two files, as two overlapping compactions left it.
    let lake = empty_lake();
    let twice = vec![
        FileSpec::tagged(day(20), extended_blocks(100..=103)),
        FileSpec::tagged(day(20), extended_blocks(100..=103)),
    ];
    let mut files = lake.append("blocks", twice).await;
    files.sort();

    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_duplicate");
    assert_eq!(refusal.files(), files);
    assert!(refusal.cause().contains("#717"), "{refusal}");

    // And in one file, which only the row count shows.
    let lake = empty_lake();
    let doubled = FileSpec::tagged(day(20), extended_blocks(100..=103)).claiming(100, 103, 8);
    lake.append("blocks", vec![doubled]).await;
    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_records");
    let text = refusal.to_string();
    assert!(
        text.contains("(blocks 100 to 103, 8 rows) does not hold one row per block"),
        "{text}"
    );
}

#[tokio::test]
async fn a_block_time_that_went_back_across_midnight_is_refused() {
    let lake = empty_lake();
    for (on, numbers) in [(20, 100..=103), (21, 104..=105), (20, 106..=106)] {
        lake.append(
            "blocks",
            vec![FileSpec::part(day(on), extended_blocks(numbers))],
        )
        .await;
    }
    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_dates");
    let text = refusal.to_string();
    assert!(
        text.contains("block 106 is in date 2026-09-20, after block 105 in date 2026-09-21"),
        "{text}"
    );
}

#[tokio::test]
async fn a_file_of_blocks_without_statistics_in_the_log_is_refused() {
    for (file, lacks) in [
        (
            FileSpec::part(day(20), extended_blocks(100..=103)).without_stats(),
            "has no `block_num` bounds (`add.stats`)",
        ),
        (
            FileSpec::part(day(20), extended_blocks(100..=103)).without_records(),
            "has no `numRecords` (`add.stats`)",
        ),
        (
            FileSpec::part(day(20), extended_blocks(100..=103)).claiming(103, 100, 4),
            "has no `block_num` range: its minimum is above its maximum",
        ),
    ] {
        let lake = empty_lake();
        let files = lake.append("blocks", vec![file]).await;
        let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
        assert_eq!(refusal.rule(), "file_stats");
        assert_eq!(refusal.files(), files);
        let text = refusal.to_string();
        assert!(text.contains(lacks), "{text}");
    }
}

/// Blocks 100 to 103 with one more column, `name`, of text.
fn blocks_with_column(name: &str) -> RecordBatch {
    let rows = extended_blocks(100..=103);
    let mut fields: Vec<Field> = rows
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.push(Field::new(name, ArrowType::Utf8, true));
    let mut columns = rows.columns().to_vec();
    let extra: ArrayRef = Arc::new(StringArray::from(vec![Some("new"); 4]));
    columns.push(extra);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[tokio::test]
async fn a_lake_of_non_final_events_is_refused() {
    for column in ["fork_step", "stream_ordinal"] {
        let lake = empty_lake();
        lake.append(
            "blocks",
            vec![FileSpec::part(day(20), blocks_with_column(column))],
        )
        .await;
        let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
        assert_eq!(refusal.rule(), "not_final");
        assert_eq!(refusal.files(), Vec::<&str>::new());
        assert_eq!(
            refusal.to_string(),
            format!(
                "the source's `blocks` table: it has a `{column}` column. Likely cause: the lake \
                 was built with `--final-blocks-only=false`: its rows are events a later event \
                 can undo. Derive from a lake built with the default, final blocks only"
            )
        );
    }
    // Any other column is none of derive's business.
    let lake = empty_lake();
    lake.append(
        "blocks",
        vec![FileSpec::part(day(20), blocks_with_column("extra_data"))],
    )
    .await;
    assert_eq!(source(&lake).refresh().await.unwrap().frontier(), 103);
}

#[tokio::test]
async fn a_lake_of_another_block_family_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let lake = Lake::new(&root).of("solana", "solana-mainnet-beta");
    lake.append(
        "blocks",
        vec![FileSpec::part(day(20), extended_blocks(100..=103))],
    )
    .await;
    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "block_type");
    assert_eq!(
        refusal.to_string(),
        "the source's `blocks` table: it is a table of a `solana` lake (`fireparq.blockType`). \
         Likely cause: the tables selected are derived from `evm` lakes only (`fireparq build \
         --block-type evm`)"
    );
}

#[tokio::test]
async fn tables_without_the_properties_of_fireparq_build_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let lake = Lake::new(&root).without_identity();
    lake.append(
        "blocks",
        vec![FileSpec::part(day(20), extended_blocks(100..=103))],
    )
    .await;
    let refusal = unsupported(source(&lake).refresh().await.unwrap_err());
    assert_eq!(refusal.rule(), "not_a_lake");
    let text = refusal.to_string();
    assert!(
        text.starts_with("the source's `blocks` table: it has no `fireparq.blockType` property."),
        "{text}"
    );
    assert!(
        text.contains("give `--source` the directory or prefix"),
        "{text}"
    );
}

#[tokio::test]
async fn a_table_without_a_log_is_missing_and_fails_only_the_tables_derived_from_it() {
    // Model a damaged source missing its calls table.
    let lake = three_days().await;
    std::fs::remove_dir_all(lake.root().join("calls")).unwrap();
    let source = source(&lake);
    let pinned = source.refresh().await.unwrap();
    assert_eq!(pinned.frontier(), 109, "the source itself is fine");

    assert_eq!(source.require(&erc20_transfers::SPEC), Ok(()));
    let missing = source.require(&native_transfers::SPEC).unwrap_err();
    assert_eq!(
        missing,
        SourceError::Missing {
            table: "calls".to_owned()
        }
    );
    assert_eq!(
        missing.to_string(),
        "the source has no `calls` table: there is no Delta log at `<source>/calls`"
    );
    assert_eq!(source.date_files("calls", day(20)), Err(missing));

    // A directory without a log, and a log directory without a commit, are
    // no table either.
    for leftover in ["calls/date=2026-09-20", "calls/_delta_log"] {
        std::fs::create_dir_all(lake.root().join(leftover)).unwrap();
        source.refresh().await.unwrap();
        assert!(matches!(
            source.require(&native_transfers::SPEC),
            Err(SourceError::Missing { .. })
        ));
    }
}

#[tokio::test]
async fn a_table_created_after_a_round_is_found_by_the_next() {
    let lake = three_days().await;
    let kept = lake.root().join("calls.aside");
    std::fs::rename(lake.root().join("calls"), &kept).unwrap();
    let source = source(&lake);
    source.refresh().await.unwrap();
    assert!(source.require(&native_transfers::SPEC).is_err());

    std::fs::rename(&kept, lake.root().join("calls")).unwrap();
    assert!(
        source.require(&native_transfers::SPEC).is_err(),
        "a round keeps what its refresh found"
    );
    source.refresh().await.unwrap();
    assert_eq!(source.require(&native_transfers::SPEC), Ok(()));
    assert_eq!(source.date_files("calls", day(20)).unwrap().len(), 1);
}

#[tokio::test]
async fn a_source_without_blocks_is_missing_as_a_whole() {
    let lake = empty_lake();
    let error = source(&lake).refresh().await.unwrap_err();
    assert_eq!(
        error,
        SourceError::Missing {
            table: "blocks".to_owned()
        }
    );

    // With every other table in place.
    let lake = three_days().await;
    std::fs::remove_dir_all(lake.root().join("blocks")).unwrap();
    let source = source(&lake);
    assert!(matches!(
        source.refresh().await,
        Err(SourceError::Missing { table }) if table == "blocks"
    ));
}

#[tokio::test]
async fn a_blocks_table_without_a_block_is_empty() {
    let lake = empty_lake();
    lake.create("blocks", &extended_blocks(100..=100)).await;
    let error = source(&lake).refresh().await.unwrap_err();
    assert_eq!(error, SourceError::Empty);
    assert_eq!(
        error.to_string(),
        "the source's `blocks` table holds no block yet: there is nothing to derive until \
         `fireparq build` has written its first blocks"
    );
}

#[tokio::test]
async fn a_table_whose_log_cannot_be_read_is_a_failure_never_missing() {
    let lake = three_days().await;
    let commit = lake.file("calls", "_delta_log/00000000000000000000.json");
    std::fs::write(commit, b"not a commit\n").unwrap();
    let source = source(&lake);
    source.refresh().await.unwrap();

    let error = source.require(&native_transfers::SPEC).unwrap_err();
    let SourceError::Failed { table, action, .. } = &error else {
        panic!("not a failure: {error:?}");
    };
    assert_eq!(
        (table.as_str(), action.as_str()),
        ("calls", "loading its log")
    );
    assert!(
        error
            .to_string()
            .starts_with("the source's `calls` table: loading its log failed: "),
        "{error}"
    );
    // The table that does not read `calls` is not failed by it.
    assert_eq!(source.require(&erc20_transfers::SPEC), Ok(()));
    assert_eq!(source.date_files("calls", day(20)), Err(error));
}

#[tokio::test]
async fn access_denied_is_a_failure_never_a_missing_table() {
    let lake = three_days().await;
    let bucket = Bucket::new(lake.root().parent().unwrap());
    bucket.deny("lake/calls/");
    let source = Source::new(bucket.store("lake"), &core());
    source.refresh().await.unwrap();

    let error = source.require(&native_transfers::SPEC).unwrap_err();
    let SourceError::Failed {
        table,
        action,
        message,
    } = &error
    else {
        panic!("access denied read as: {error:?}");
    };
    assert_eq!(
        (table.as_str(), action.as_str()),
        ("calls", "listing its log")
    );
    assert!(message.contains("AccessDenied"), "{message}");
    assert_eq!(source.require(&erc20_transfers::SPEC), Ok(()));

    // Denied `blocks` fails the round.
    bucket.deny("lake/blocks/");
    let fresh = Source::new(bucket.store("lake"), &core());
    let error = fresh.refresh().await.unwrap_err();
    assert!(
        matches!(&error, SourceError::Failed { table, .. } if table == "blocks"),
        "{error:?}"
    );
    // Also once it was open: a refresh that fails is not served from the
    // snapshot of the round before.
    let error = source.refresh().await.unwrap_err();
    assert!(
        matches!(&error, SourceError::Failed { table, action, .. }
            if table == "blocks" && action == "refreshing its log"),
        "{error:?}"
    );
    assert!(matches!(
        source.date_files("blocks", day(20)),
        Err(SourceError::Failed { .. })
    ));
}

#[tokio::test]
async fn a_table_no_round_refreshed_cannot_be_read() {
    let lake = three_days().await;
    let only_erc20 = Source::new(lake.store(), &[&erc20_transfers::SPEC]);
    // Before the first round.
    assert!(matches!(
        only_erc20.date_files("logs", day(20)),
        Err(SourceError::Failed { .. })
    ));
    only_erc20.refresh().await.unwrap();
    assert_eq!(only_erc20.date_files("logs", day(20)).unwrap().len(), 1);
    // `calls` is no source of the selected table.
    let error = only_erc20.date_files("calls", day(20)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the table was not refreshed in this run"),
        "{error}"
    );
}

#[tokio::test]
async fn the_files_of_a_date_are_those_the_log_has_for_it_in_block_order() {
    let lake = empty_lake();
    let chain = chain();
    // 2026-09-20 in three flushes, 2026-09-21 in one.
    for numbers in [100..=100, 101..=102, 103..=103, 104..=107] {
        lake.flush(&chain, numbers).await;
    }
    let source = source(&lake);
    source.refresh().await.unwrap();

    let files = source.date_files("transactions", day(20)).unwrap();
    assert_eq!(
        files
            .iter()
            .map(|file| (file.first_block, file.last_block, file.rows, file.order))
            .collect::<Vec<_>>(),
        [
            // Block 100 has no transaction: no file for it.
            (101, 102, Some(3), FileOrder::Part),
            (103, 103, Some(3), FileOrder::Part),
        ]
    );
    for file in &files {
        assert_eq!(file.date, day(20));
        assert!(
            file.path.starts_with("date=2026-09-20/part-v1-"),
            "{}",
            file.path
        );
        assert_eq!(file.location().as_ref(), file.path);
        let on_disk = std::fs::metadata(lake.file("transactions", &file.path)).unwrap();
        assert_eq!(file.size, on_disk.len());
    }
    assert_eq!(source.date_files("blocks", day(20)).unwrap().len(), 3);
    assert_eq!(source.date_files("blocks", day(21)).unwrap().len(), 1);
    // A date the table has no row of.
    assert_eq!(source.date_files("logs", day(25)), Ok(vec![]));

    // A compaction leaves one tagged file, which a refresh of the table
    // shows.
    let replaced = lake.compact("transactions", day(20)).await;
    assert_eq!(replaced.len(), 2);
    assert_eq!(source.date_files("transactions", day(20)).unwrap(), files);
    source.refresh_table("transactions").await.unwrap();
    let compacted = source.date_files("transactions", day(20)).unwrap();
    assert_eq!(
        compacted
            .iter()
            .map(|file| (file.first_block, file.last_block, file.rows, file.order))
            .collect::<Vec<_>>(),
        [(101, 103, Some(6), FileOrder::Tagged)]
    );
}

#[tokio::test]
async fn a_date_with_a_file_out_of_the_writers_order_is_refused_and_the_others_are_not() {
    let lake = three_days().await;
    // 2026-09-21 as delta-rs's OPTIMIZE would leave it: one untagged file.
    let rows = lake.rows("logs", day(21)).await;
    lake.replace("logs", day(21), vec![FileSpec::untagged(day(21), rows)])
        .await;
    let untagged = lake.active("logs").await;
    let source = source(&lake);
    source.refresh().await.unwrap();

    let refusal = unsupported(source.date_files("logs", day(21)).unwrap_err());
    assert_eq!(refusal.rule(), "row_order");
    assert_eq!(
        (refusal.table.as_str(), refusal.date),
        ("logs", Some(day(21)))
    );
    let file = refusal.files()[0];
    assert!(untagged.iter().any(|path| path == file), "{file}");
    assert!(file.starts_with("date=2026-09-21/part-00000-"), "{file}");
    assert!(
        refusal.cause().contains("`OPTIMIZE_REPAIR_DATES`"),
        "{refusal}"
    );

    assert_eq!(source.date_files("logs", day(20)).unwrap().len(), 1);
    assert_eq!(source.date_files("logs", day(22)).unwrap().len(), 1);
}

/// Only `fireparq.rowOrder = writer` says a compacted file's rows are in the
/// writer's order: a file tagged with any other value is refused like an
/// untagged one, and the same file tagged `writer` is read.
#[tokio::test]
async fn a_file_tagged_with_another_row_order_is_refused() {
    for (order, refused) in [
        ("sorted", true),
        ("Writer", true),
        ("writer ", true),
        ("", true),
        (WRITER_ORDER, false),
    ] {
        let lake = three_days().await;
        let rows = lake.rows("logs", day(21)).await;
        lake.replace(
            "logs",
            day(21),
            vec![FileSpec::tagged_as(day(21), rows, order)],
        )
        .await;
        let source = source(&lake);
        source.refresh().await.unwrap();

        let files = source.date_files("logs", day(21));
        if refused {
            let refusal = unsupported(files.unwrap_err());
            assert_eq!(refusal.rule(), "row_order", "{order:?}");
            assert_eq!(
                (refusal.table.as_str(), refusal.date),
                ("logs", Some(day(21))),
                "{order:?}"
            );
            let file = refusal.files()[0];
            assert!(file.starts_with("date=2026-09-21/part-00000-"), "{file}");
        } else {
            let files = files.unwrap();
            assert_eq!(
                files.iter().map(|file| file.order).collect::<Vec<_>>(),
                [FileOrder::Tagged]
            );
        }
        assert_eq!(source.date_files("logs", day(20)).unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_dates_file_without_block_bounds_in_the_log_is_refused() {
    let lake = three_days().await;
    let rows = lake.rows("calls", day(21)).await;
    lake.append(
        "calls",
        vec![FileSpec::tagged(day(21), rows).without_stats()],
    )
    .await;
    let source = source(&lake);
    source.refresh().await.unwrap();
    let refusal = unsupported(source.date_files("calls", day(21)).unwrap_err());
    assert_eq!(refusal.rule(), "file_stats");
    assert_eq!(
        (refusal.table.as_str(), refusal.date),
        ("calls", Some(day(21)))
    );
}

#[tokio::test]
async fn every_block_of_a_range_must_be_extended() {
    let level = |number: i64| match number {
        102 => Some("BASE".to_owned()),
        105 => None,
        _ => Some(EXTENDED.to_owned()),
    };
    let rows = |numbers: std::ops::RangeInclusive<i64>| {
        let rows: Vec<Block> = numbers
            .map(|number| Block {
                number,
                timestamp: number * 1_000_000,
                detail_level: level(number),
            })
            .collect();
        blocks(&rows)
    };
    let lake = empty_lake();
    let first = lake
        .append("blocks", vec![FileSpec::part(day(20), rows(100..=103))])
        .await;
    let second = lake
        .append("blocks", vec![FileSpec::part(day(20), rows(104..=107))])
        .await;
    let source = source(&lake);
    source.refresh().await.unwrap();

    // Ranges without block 102 or 105.
    for (after, through) in [(99, 101), (102, 104), (105, 107), (106, 107)] {
        assert_eq!(
            source.require_extended(day(20), after, through).await,
            Ok(())
        );
    }
    for (after, through, block, found, file) in [
        (99, 107, 102, "BASE", &first),
        (101, 102, 102, "BASE", &first),
        (102, 107, 105, "NULL", &second),
        (104, 105, 105, "NULL", &second),
    ] {
        let error = source
            .require_extended_in(day(20), after, through, 3)
            .await
            .unwrap_err();
        let refusal = unsupported(error);
        assert_eq!(refusal.rule(), "detail_level");
        assert_eq!(
            (refusal.table.as_str(), refusal.date),
            ("blocks", Some(day(20)))
        );
        assert_eq!(refusal.files(), [file[0].as_str()]);
        let text = refusal.to_string();
        assert!(
            text.contains(&format!(
                "block {block} (`{}`) has detail level `{found}`, not `EXTENDED`",
                file[0]
            )),
            "{text}"
        );
        assert!(
            text.contains("served the block without its traces"),
            "{text}"
        );
    }
}

#[tokio::test]
async fn the_rows_of_blocks_in_a_range_are_its_blocks_each_once() {
    // A file that holds block 102 twice and no block 103, under a log entry
    // that the tiling check passes.
    let lake = empty_lake();
    let rows: Vec<Block> = [100, 101, 102, 102]
        .into_iter()
        .map(|number| Block::extended(number, number * 1_000_000))
        .collect();
    let lying = FileSpec::part(day(20), blocks(&rows)).claiming(100, 103, 4);
    let file = lake.append("blocks", vec![lying]).await;
    let source = source(&lake);
    assert_eq!(source.refresh().await.unwrap().frontier(), 103);

    assert_eq!(source.require_extended(day(20), 99, 101).await, Ok(()));
    let refusal = unsupported(source.require_extended(day(20), 99, 103).await.unwrap_err());
    assert_eq!(refusal.rule(), "rows_order");
    assert_eq!(refusal.files(), [file[0].as_str()]);
    assert!(
        refusal
            .to_string()
            .contains("the row at block 102 follows the row at block 102"),
        "{refusal}"
    );

    // A file that lacks a block of its range.
    let lake = empty_lake();
    let rows: Vec<Block> = [100, 101, 103]
        .into_iter()
        .map(|number| Block::extended(number, number * 1_000_000))
        .collect();
    let lying = FileSpec::part(day(20), blocks(&rows)).claiming(100, 103, 4);
    let file = lake.append("blocks", vec![lying]).await;
    let source = self::source(&lake);
    assert_eq!(source.refresh().await.unwrap().frontier(), 103);
    let refusal = unsupported(source.require_extended(day(20), 99, 103).await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_rows");
    assert_eq!(refusal.files(), [file[0].as_str()]);
    assert!(
        refusal
            .to_string()
            .contains("block 103 is where block 102 belongs"),
        "{refusal}"
    );
    // And one whose rows end before the range does.
    let refusal = unsupported(
        source
            .require_extended(day(20), 102, 104)
            .await
            .unwrap_err(),
    );
    assert_eq!(refusal.rule(), "blocks_rows");
    assert_eq!(refusal.files(), Vec::<&str>::new());
    assert!(
        refusal
            .to_string()
            .contains("the rows end before block 104"),
        "{refusal}"
    );
}

#[tokio::test]
async fn the_detail_levels_are_one_projected_read_of_the_files_the_range_needs() {
    let lake = empty_lake();
    let chain = chain();
    for numbers in [100..=101, 102..=103, 104..=107] {
        lake.flush(&chain, numbers).await;
    }
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &core());
    source.refresh().await.unwrap();
    let files = source.date_files("blocks", day(20)).unwrap();
    bucket.take_requests();

    // Blocks 103 only: the first file of the date holds none of them.
    assert_eq!(source.require_extended(day(20), 102, 103).await, Ok(()));
    let requests = bucket.take_requests();
    let second = format!("GET lake/blocks/{}", files[1].path);
    assert!(!requests.is_empty());
    assert!(
        requests.iter().all(|request| *request == second),
        "only the file that holds the range: {requests:?}"
    );
}

#[tokio::test]
async fn clones_of_a_source_share_its_handles() {
    let lake = three_days().await;
    let source = source(&lake);
    let clone = source.clone();
    source.refresh().await.unwrap();
    assert_eq!(clone.date_files("logs", day(20)).unwrap().len(), 1);

    lake.compact("logs", day(20)).await;
    clone.refresh_table("logs").await.unwrap();
    let files = source.date_files("logs", day(20)).unwrap();
    assert_eq!(files[0].order, FileOrder::Tagged);
}

/// A transaction of block `block_num`.
fn transaction(block_num: i64, index: i64) -> Transaction {
    Transaction {
        block_num,
        index,
        from: Chain::sender(block_num, index),
        to: Chain::recipient(block_num, index),
        status: "SUCCEEDED".to_owned(),
        begin_ordinal: 7,
    }
}

#[tokio::test]
async fn a_dates_files_that_share_a_block_are_accepted_only_between_tagged_files() {
    let txs = |blocks: &[i64]| {
        let rows: Vec<Transaction> = blocks
            .iter()
            .enumerate()
            .map(|(index, block)| transaction(*block, index as i64))
            .collect();
        transactions(&rows)
    };
    // Block 102 split across two compacted files.
    let lake = three_days().await;
    let halves = vec![
        FileSpec::tagged(day(20), txs(&[101, 102])),
        FileSpec::tagged(day(20), txs(&[102, 103])),
    ];
    lake.replace("transactions", day(20), halves).await;
    let source = source(&lake);
    source.refresh().await.unwrap();
    let files = source.date_files("transactions", day(20)).unwrap();
    assert_eq!(
        files
            .iter()
            .map(|file| (file.first_block, file.last_block))
            .collect::<Vec<_>>(),
        [(101, 102), (102, 103)]
    );

    // The same next to a part of `fireparq build`.
    let beside_a_part = vec![
        FileSpec::tagged(day(20), txs(&[101, 102])),
        FileSpec::part(day(20), txs(&[102, 103])),
    ];
    lake.replace("transactions", day(20), beside_a_part).await;
    source.refresh_table("transactions").await.unwrap();
    let refusal = unsupported(source.date_files("transactions", day(20)).unwrap_err());
    assert_eq!(refusal.rule(), "shared_block");
    assert_eq!(refusal.files().len(), 2);

    // And files that overlap by more than a block.
    let overlapping = vec![
        FileSpec::tagged(day(20), txs(&[101, 103])),
        FileSpec::tagged(day(20), txs(&[102, 103])),
    ];
    lake.replace("transactions", day(20), overlapping).await;
    source.refresh_table("transactions").await.unwrap();
    let refusal = unsupported(source.date_files("transactions", day(20)).unwrap_err());
    assert_eq!(refusal.rule(), "files_overlap");
}

#[test]
fn the_blocks_table_is_read_as_block_numbers_and_detail_levels() {
    assert_eq!(BLOCKS.name, "blocks");
    assert_eq!(
        BLOCKS
            .columns
            .iter()
            .map(|column| (column.name, column.ty))
            .collect::<Vec<_>>(),
        [
            ("block_num", ColumnType::Long),
            ("detail_level", ColumnType::String)
        ]
    );
    // One row per block: `block_num` alone must strictly ascend.
    assert!(BLOCKS.key.is_empty());
}

#[tokio::test]
async fn the_time_of_a_block_is_one_read_of_the_blocks_file_that_holds_it() {
    let lake = three_days().await;
    let chain = chain();
    let bucket = Bucket::new(lake.root().parent().unwrap());
    let source = Source::new(bucket.store("lake"), &core());
    source.refresh().await.unwrap();
    bucket.take_requests();

    for block in [100, 103, 104, 105, 109] {
        let on = chain.date_of(block);
        assert_eq!(source.block_time(on, block).await, Ok(chain.time_of(block)));
        let files = source.date_files("blocks", on).unwrap();
        let only = format!("GET lake/blocks/{}", files[0].path);
        assert!(bucket
            .take_requests()
            .iter()
            .all(|request| *request == only));
    }
    // 2026-09-21T06:00:00Z: the second of the four blocks of its day.
    assert_eq!(
        source.block_time(day(21), 105).await,
        Ok(1_789_970_400_000_000)
    );

    // A block the date does not hold.
    let refusal = unsupported(source.block_time(day(20), 104).await.unwrap_err());
    assert_eq!(refusal.rule(), "blocks_rows");
    assert!(
        refusal
            .to_string()
            .contains("the rows end before block 104"),
        "{refusal}"
    );
}
