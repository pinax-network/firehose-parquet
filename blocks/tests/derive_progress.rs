//! `fireparq derive core` keeps its derived tables in step with a source
//! that grows, through the real binary with a cleared environment (design
//! §5, §6, §7, §10, §12 "Progress", "Rebuild", "Source"): the head follows
//! the source run after run, a date that closes is sealed by a pure rewrite,
//! a range without a row still moves the head, a run with nothing new
//! commits nothing, an outage is caught up date by date, the backfill and a
//! rebuild run newest first under `--max-dates` and `--max-seconds`, a low
//! date whose blocks the lake later starts lower (a parallel backfill whose
//! lower lanes land last) is derived again from its new first block
//! (`refill`), the tables a run selects, and the sources a run refuses or
//! adopts (a table that holds nothing adopts a rebuilt lake by itself).
//!
//! Every commit carries the four progress records (`fireparq-derive:version`,
//! `:head`, `:low` and `:first`, the first source block the low date was
//! derived from), and every table is asserted to cover the source's blocks
//! from its `first` record to its head exactly.
//!
//! The library proves the planner, the commit function and the source
//! contract on lakes it writes itself (`derive/src/run/tests.rs`). Here the
//! process and the stores are real: the lake is written by the real
//! `fireparq build` from protobuf blocks a loopback Firehose serves
//! (`common::derive::roots::build`) wherever the build can write the shape,
//! and by `fireparq_derive::testing::Lake` where it cannot (a hole, a date out
//! of order, another block family, a date compacted out of row order). After
//! every scenario each derived table is read the way a reader reads it (a
//! delta-rs snapshot and the Parquet files its log names) and compared row
//! for row and column for column with the independent oracle of
//! `common::derive::oracle` (for a lake of `build`) or with the rules applied
//! in memory (`common::derive::small`, for a lake of `testing::Lake`), with
//! its key unique and in the documented order.
//!
//! The time budget is real time: the tests that spend it read the source
//! from the loopback S3 server with a fixed latency on every request, so a
//! date cannot cost less than its requests take; no test sleeps to wait for
//! anything.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use common::derive::firehose::Firehose;
use common::derive::oracle::{columns_of, key_of};
use common::derive::read::{
    actions_of, days_of_date, log_actions, progress_of_commit, source_first_of,
    DECODER_VERSION_TAG, FIRST_APP, KIND_TAG, ROW_ORDER_TAG,
};
use common::derive::run::{fireparq, output_of};
use common::derive::small::{small_day, SmallLake, SMALL_FIRST};
use common::derive::{
    assert_rows, build, derive_core, Bucket, Build, DerivedTable, Oracle, ProtoChain, Root, Rows,
    Run, Scratch, ERC20, NATIVE, TABLES,
};
use firehose_protos::eth;
use fireparq_derive::tables::{erc20_transfers, native_transfers, TableSpec};
use fireparq_derive::testing::{blocks as blocks_batch, Block, Chain, FileSpec, Lake, CHAIN};
use serde_json::{json, Value};

/// `--file-rows` of the progress runs: a full block of the synthetic chain
/// derives at least six rows of each table, so every block with a row ends
/// a file and a date's rows lie in several files.
const FILE_ROWS: u64 = 5;

/// The property a derived table records the source's `blocks` table id in
/// (design §3.9).
const SOURCE_TABLE_ID: &str = "fireparq.derive.sourceTableId";

/// The footer key that names a file's decoder version (design §4.5).
const DECODER_VERSION_FOOTER: &str = "firehose-parquet.derive.decoder_version";

/// What every successful run leaves: exit 0, nothing but JSON lines, no
/// line that says something went wrong, and every table it names `ok`.
#[track_caller]
fn assert_clean(run: &Run) {
    run.assert_ok();
    assert_eq!(run.stderr, "", "nothing but JSON lines is printed");
    for event in [
        "inconsistency",
        "conflict",
        "date_error",
        "refused",
        "source_unsupported",
        "source_behind",
        "source_changed",
        "checkpoint_error",
    ] {
        assert!(run.of(event).is_empty(), "no {event}: {run:?}");
    }
    for line in run.of("table") {
        assert_eq!(line["state"], "ok", "{line}");
    }
    let done = run.done();
    for list in ["failed", "skipped", "conflicts", "refused"] {
        assert_eq!(done[list], json!([]), "{done}");
    }
}

/// `(kind, date)` pairs, as [`Run::steps`] gives them.
fn steps(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(kind, date)| ((*kind).to_owned(), (*date).to_owned()))
        .collect()
}

/// The `[lo, hi]` of a `date` line.
fn blocks_of(line: &Value) -> (u64, u64) {
    (
        line["blocks"][0].as_u64().unwrap(),
        line["blocks"][1].as_u64().unwrap(),
    )
}

/// The files a step writes for `rows` (a step's rows, in order) with
/// `--file-rows file_rows`: a file ends at a block boundary once it holds at
/// least `file_rows` rows, and the last one at the end of the step.
fn files_for(rows: &Rows, file_rows: u64) -> u64 {
    let mut per_block: Vec<(u64, u64)> = Vec::new();
    for block in rows.column("block_num") {
        let block = block.as_u64().unwrap();
        match per_block.last_mut() {
            Some((last, count)) if *last == block => *count += 1,
            _ => per_block.push((block, 1)),
        }
    }
    let (mut files, mut open) = (0, 0);
    for (_, count) in per_block {
        open += count;
        if open >= file_rows {
            files += 1;
            open = 0;
        }
    }
    files + u64::from(open > 0)
}

/// Asserts the fields of one `date` line against the oracle: its blocks,
/// candidates, rejects by reason, rows, files (at `file_rows`), whether it
/// is a data change, the files and rows it removed, and that it took one
/// attempt and one read.
#[track_caller]
fn assert_date_line(
    line: &Value,
    oracle: &Oracle,
    table: &str,
    (lo, hi): (u64, u64),
    data_change: bool,
    (files_removed, rows_removed): (u64, u64),
    file_rows: u64,
) {
    assert_eq!(line["table"], table, "{line}");
    assert_eq!(line["blocks"], json!([lo, hi]), "{line}");
    let counts = oracle.counts(table, lo, hi);
    let rows = oracle.rows_in(table, lo, hi);
    assert_eq!(
        counts.rows,
        rows.len() as u64,
        "the oracle agrees with itself"
    );
    assert_eq!(line["candidates"], json!(counts.candidates), "{line}");
    assert_eq!(line["rejected"], counts.rejected_json(), "{line}");
    assert_eq!(line["rows"], json!(counts.rows), "{line}");
    assert_eq!(line["files"], json!(files_for(&rows, file_rows)), "{line}");
    assert_eq!(line["data_change"], json!(data_change), "{line}");
    assert_eq!(line["files_removed"], json!(files_removed), "{line}");
    assert_eq!(line["rows_removed"], json!(rows_removed), "{line}");
    assert_eq!(
        (&line["attempts"], &line["reads"], &line["recovered"]),
        (&json!(1), &json!(1), &json!(false)),
        "{line}"
    );
    assert!(line["seconds"].is_number(), "{line}");
}

/// The block time of `block` as a `table` line writes it.
fn time_of(chain: &ProtoChain, block: u64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(chain.seconds_of(block), 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

/// The first block of `date` in `chain`.
fn first_of_date(chain: &ProtoChain, date: &str) -> u64 {
    let day = (1..=10_000)
        .find(|n| chain.day(*n) == date)
        .unwrap_or_else(|| panic!("{date} is no day of the chain"));
    chain.first_of(day)
}

/// Asserts the `table` line of a successful run whose table ends at `head`,
/// the source frontier, with its low date `low` derived from the date's
/// first block (a lake that starts at the chain's first block) and no
/// refill left.
#[track_caller]
fn assert_table_line(run: &Run, chain: &ProtoChain, table: &str, head: u64, low: &str) {
    let line = run.table(table);
    assert_eq!(line["state"], "ok", "{line}");
    assert_eq!(line["reason"], Value::Null, "{line}");
    assert_eq!(line["version"], 1, "{line}");
    assert_eq!(line["head"], head, "{line}");
    assert_eq!(line["low"], low, "{line}");
    assert_eq!(line["first"], first_of_date(chain, low), "{line}");
    assert_eq!(line["refill_pending"], false, "{line}");
    assert_eq!(line["source_frontier"], head, "{line}");
    assert_eq!(line["lag_blocks"], 0, "{line}");
    assert_eq!(line["lag_seconds"], 0.0, "{line}");
    assert_eq!(line["head_timestamp"], time_of(chain, head), "{line}");
    assert_eq!(line["source_frontier_timestamp"], time_of(chain, head));
    assert_eq!(line["source_first_date"], chain.day(1), "{line}");
    assert_eq!(line["backfill_blocked"], Value::Null, "{line}");
    let remaining = (1..)
        .map(|n| chain.day(n))
        .take_while(|day| day.as_str() < low)
        .count();
    assert_eq!(line["backfill_remaining_dates"], remaining, "{line}");
    assert_eq!(
        line["dates_committed"],
        run.dates(table).len(),
        "one date line per commit: {line}"
    );
}

/// Asserts what a reader finds in the active files of `date`: each tagged
/// with its kind and decoder version `version` and nothing else (never the
/// row-order tag of a raw lake, never a `part-v1-` name), holding whole
/// blocks one file after the other, and with `numRecords` in its stats.
#[track_caller]
fn assert_files(read: &DerivedTable, date: &str, version: i64) {
    let mut last = i64::MIN;
    for file in read.files_of(date) {
        let name = &read.name;
        assert_eq!(file.decoder_version, Some(version), "{name}: {file:?}");
        let kind = file.kind.as_deref().unwrap_or_default();
        assert!(kind == "whole" || kind == "append", "{name}: {file:?}");
        let tags: BTreeSet<&str> = file.tags.keys().map(String::as_str).collect();
        assert_eq!(
            tags,
            BTreeSet::from([KIND_TAG, DECODER_VERSION_TAG]),
            "{name}: {file:?}"
        );
        assert!(!file.tags.contains_key(ROW_ORDER_TAG));
        assert!(!file.name().starts_with("part-v1-"), "{name}: {file:?}");
        assert!(file.records.unwrap() > 0, "{name}: {file:?}");
        let (first, final_block) = file.blocks();
        assert!(last < first && first <= final_block, "{name}: {file:?}");
        last = final_block;
    }
}

/// Asserts that `rows` hold each key of `table` once, in the documented
/// order (strictly ascending).
#[track_caller]
fn assert_keys_ascend(rows: &Rows, table: &str) {
    let keys: Vec<Vec<u64>> = rows
        .keys(key_of(table))
        .into_iter()
        .map(|key| key.iter().map(|cell| cell.as_u64().unwrap()).collect())
        .collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{table}: key {:?} after {:?}",
            pair[1],
            pair[0]
        );
    }
}

/// Reads `table` of `core` as a reader would and asserts that it is derived
/// up to `head` from `low` on, at decoder version 1: every date of the
/// region holds exactly the oracle's rows of its blocks up to the head, in
/// files of whole blocks; no date outside the region has a file; the whole
/// table, read in its documented order, holds each key once; and the low
/// date was derived from its first block (the `first` record), as for a
/// lake that starts at the oracle's first block.
async fn assert_derived(
    core: &Root,
    oracle: &Oracle,
    table: &str,
    head: u64,
    low: &str,
) -> DerivedTable {
    let (first, _) = oracle
        .blocks_of(low)
        .unwrap_or_else(|| panic!("{low} is no date of the oracle"));
    assert_derived_from(core, oracle, table, head, low, first).await
}

/// [`assert_derived`] for a table whose low date was derived from the block
/// `first` on (its `first` record): the low date holds the oracle's rows of
/// its blocks from `first` to the head and none below `first`, which is how
/// the table covers a lake that starts at `first`.
async fn assert_derived_from(
    core: &Root,
    oracle: &Oracle,
    table: &str,
    head: u64,
    low: &str,
    first: u64,
) -> DerivedTable {
    let read = DerivedTable::open(core, table).await;
    assert_eq!(
        read.progress.expect_all(),
        (1, head as i64, low.to_owned(), first as i64),
        "{table}: (version, head, low, first)"
    );
    let head_date = oracle.date_of(head);
    let region: Vec<String> = oracle
        .dates()
        .into_iter()
        .filter(|date| low <= date.as_str() && date <= &head_date)
        .collect();
    for date in read.dates() {
        assert!(region.contains(&date), "{table}: a file of {date}");
    }
    let mut expected = Rows::new(columns_of(table));
    for date in &region {
        let wanted = oracle
            .rows_of_date(table, date, head)
            .in_blocks(first, u64::MAX);
        assert_rows(
            &read.rows_of(date).await,
            &wanted,
            &format!("{table} {date}"),
        );
        assert_eq!(read.records_of(date), wanted.len() as u64, "{table} {date}");
        assert_files(&read, date, 1);
        expected.extend(&wanted);
    }
    let all = read.rows().await;
    assert_rows(&all, &expected, table);
    assert_keys_ascend(&all, table);
    read
}

/// The kinds of the active files of `date`, in block order.
fn kinds(read: &DerivedTable, date: &str) -> Vec<String> {
    read.files_of(date)
        .iter()
        .map(|file| file.kind.clone().unwrap())
        .collect()
}

/// The Delta version of each derived table of `core`.
async fn table_versions(core: &Root) -> Vec<u64> {
    let mut versions = Vec::new();
    for table in TABLES {
        versions.push(DerivedTable::open(core, table).await.version);
    }
    versions
}

/// Every Parquet file below `table` of a local root, whether its log names
/// it or not.
fn parquet_files(core: &Root, table: &str) -> BTreeSet<PathBuf> {
    fn walk(dir: &Path, found: &mut BTreeSet<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                found.insert(path);
            }
        }
    }
    let mut found = BTreeSet::new();
    walk(&core.table_dir(table), &mut found);
    found
}

/// Asserts that the `date` lines of `table` in `run` commit one version each,
/// in order, from the version after `before`, and returns the last.
#[track_caller]
fn assert_versions_follow(run: &Run, table: &str, before: u64) -> u64 {
    let mut version = before;
    for line in run.dates(table) {
        version += 1;
        assert_eq!(line["delta_version"], version, "{line}");
    }
    version
}

/// Asserts that the commit of a `seal` line is a pure rewrite (design §5):
/// it removes exactly the files the date had at the version before, adds
/// the same rows in the same order as `whole` files, every action without a
/// data change, and its counts say so.
async fn assert_pure_seal(core: &Root, table: &str, line: &Value) {
    assert_eq!(line["kind"], "seal", "{line}");
    assert_eq!(line["data_change"], false, "{line}");
    assert_eq!(line["rows"], line["rows_removed"], "{line}");
    let date = line["date"].as_str().unwrap();
    let version = line["delta_version"].as_u64().unwrap();
    let before = DerivedTable::at(core, table, version - 1).await;
    let after = DerivedTable::at(core, table, version).await;
    let removed: BTreeSet<&str> = before
        .files_of(date)
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(line["files_removed"], removed.len(), "{line}");
    assert_eq!(line["rows_removed"], before.records_of(date), "{line}");
    let log = log_actions(core, table).await;
    let actions = &log[&version];
    let removes = actions_of(actions, "remove");
    let adds = actions_of(actions, "add");
    let paths: BTreeSet<&str> = removes
        .iter()
        .map(|remove| remove["path"].as_str().unwrap())
        .collect();
    assert_eq!(
        paths, removed,
        "{table} {date}: the seal removes the date's files"
    );
    assert_eq!(adds.len() as u64, line["files"].as_u64().unwrap());
    for action in removes.iter().chain(&adds) {
        assert_eq!(action["dataChange"], false, "{action}");
    }
    for add in &adds {
        assert_eq!(add["tags"][KIND_TAG], "whole", "{add}");
        assert_eq!(add["tags"][DECODER_VERSION_TAG], "1", "{add}");
    }
    assert!(kinds(&after, date).iter().all(|kind| kind == "whole"));
    // The same rows, in the same order: nothing a reader sees changed.
    assert_rows(
        &after.rows_of(date).await,
        &before.rows_of(date).await,
        &format!("{table} {date} sealed"),
    );
}

/// Asserts that version `version` of `table` commits the four progress
/// records and no data file, and returns them.
async fn assert_txn_only(
    core: &Root,
    table: &str,
    version: u64,
    head: u64,
) -> common::derive::Progress {
    let log = log_actions(core, table).await;
    let actions = &log[&version];
    assert!(actions_of(actions, "add").is_empty(), "{actions:?}");
    assert!(actions_of(actions, "remove").is_empty(), "{actions:?}");
    let progress = progress_of_commit(actions, &format!("{table} v{version}"))
        .unwrap_or_else(|| panic!("{table} v{version} carries no progress: {actions:?}"));
    assert_eq!(actions_of(actions, "txn").len(), 4, "{actions:?}");
    assert_eq!(progress.head, Some(head as i64), "{actions:?}");
    progress
}

/// The synthetic chain of the progress scenario: four blocks a day from
/// block 1,000 on 2026-09-20, blocks 1,018 and 1,019 quiet (rows in the
/// lake, none derived).
fn progress_chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", 1_000, 4).quiet(1_018..=1_019)
}

/// The lake of `dir` grown to `last` by the real `fireparq build`, two
/// blocks a part: within a date a table's rows lie in several files.
async fn grow(dir: &Scratch, chain: &ProtoChain, last: u64) {
    let how = Build::default().flushing_every(2);
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=last), &how).await;
}

/// One source, grown by the real `fireparq build` over ten runs of the real
/// `fireparq derive`: the head appends, a date closes from a mid-day head
/// (its tail, then a pure seal), the previous run stopped at a date's last
/// block (a seal without a tail), a range without a row moves the head
/// (a commit of the progress records alone), a run with nothing new commits
/// nothing, an outage is caught up date by date, and `--max-dates` bounds
/// the backfill, newest first. Output files are small (`--file-rows 5`), so
/// every date of every table lies in several files.
#[tokio::test(flavor = "multi_thread")]
async fn the_head_follows_a_growing_source_and_every_date_is_derived_once_in_order() {
    let dir = Scratch::new();
    let chain = progress_chain();
    let oracle = Oracle::new(&chain.blocks(1_000..=1_030));
    let (d1, d2, d3, d4) = (chain.day(1), chain.day(2), chain.day(3), chain.day(4));
    let (d5, d6, d7, d8) = (chain.day(5), chain.day(6), chain.day(7), chain.day(8));
    let core = dir.core();
    const HEAD_ONLY: &[&str] = &["--file-rows", "5", "--max-dates", "0"];
    let derive = |args: &'static [&'static str]| {
        let (dir, lake, core) = (dir.path().to_owned(), dir.lake(), dir.core());
        async move { derive_core(&dir, &lake, &core, args, &[]).await }
    };
    let mut versions = [0_u64; 2];
    let follow = |run: &Run, versions: &mut [u64; 2]| {
        for (at, table) in TABLES.iter().enumerate() {
            versions[at] = assert_versions_follow(run, table, versions[at]);
        }
    };

    // Run 1: the lake ends inside day 3; the tables start at its open date.
    grow(&dir, &chain, 1_009).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    assert_eq!(run.start()["file_rows"], FILE_ROWS, "{run:?}");
    assert_eq!(run.start()["max_dates"], 0, "{run:?}");
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("start", &d3)]), "{run:?}");
        let line = run.date_line(table, "start", &d3);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_008, 1_009),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_table_line(&run, &chain, table, 1_009, &d3);
        let read = assert_derived(&core, &oracle, table, 1_009, &d3).await;
        assert!(read.files_of(&d3).len() > 1, "{table}: {read:?}");
        assert!(kinds(&read, &d3).iter().all(|kind| kind == "append"));
    }

    // Run 2: one more block of day 3, appended.
    grow(&dir, &chain, 1_010).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("append", &d3)]), "{run:?}");
        let line = run.date_line(table, "append", &d3);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_010, 1_010),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_table_line(&run, &chain, table, 1_010, &d3);
        assert_derived(&core, &oracle, table, 1_010, &d3).await;
    }

    // Run 3: day 3 closed while the head was inside it, and day 4 began.
    // The tail of day 3 is appended, day 4 derived up to the frontier, and
    // only then, both heads at the frontier, day 3 sealed: a pure rewrite.
    grow(&dir, &chain, 1_013).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    let order: Vec<&str> = run
        .of("date")
        .iter()
        .map(|line| line["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        order,
        ["append", "whole", "append", "whole", "seal", "seal"]
    );
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[("append", &d3), ("whole", &d4), ("seal", &d3)]),
            "{run:?}"
        );
        let tail = run.date_line(table, "append", &d3);
        assert_date_line(
            tail,
            &oracle,
            table,
            (1_011, 1_011),
            true,
            (0, 0),
            FILE_ROWS,
        );
        let open = run.date_line(table, "whole", &d4);
        assert_date_line(
            open,
            &oracle,
            table,
            (1_012, 1_013),
            true,
            (0, 0),
            FILE_ROWS,
        );
        let seal = run.date_line(table, "seal", &d3);
        let removed = DerivedTable::at(&core, table, seal["delta_version"].as_u64().unwrap() - 1)
            .await
            .files_of(&d3)
            .len() as u64;
        let rows = oracle.rows_of_date(table, &d3, 1_011).len() as u64;
        assert_date_line(
            seal,
            &oracle,
            table,
            (1_008, 1_011),
            false,
            (removed, rows),
            FILE_ROWS,
        );
        assert_pure_seal(&core, table, seal).await;
        assert_table_line(&run, &chain, table, 1_013, &d3);
        let read = assert_derived(&core, &oracle, table, 1_013, &d3).await;
        assert!(kinds(&read, &d3).iter().all(|kind| kind == "whole"));
        assert!(kinds(&read, &d4).iter().all(|kind| kind == "append"));
    }

    // Run 4: the source ends exactly at the last block of day 4.
    grow(&dir, &chain, 1_015).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("append", &d4)]), "{run:?}");
        let line = run.date_line(table, "append", &d4);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_014, 1_015),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_derived(&core, &oracle, table, 1_015, &d3).await;
    }

    // Run 5: the previous run stopped at the day's last block, so day 4 has
    // no tail: day 5 is derived, then day 4 sealed.
    grow(&dir, &chain, 1_017).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[("whole", &d5), ("seal", &d4)]),
            "{run:?}"
        );
        let open = run.date_line(table, "whole", &d5);
        assert_date_line(
            open,
            &oracle,
            table,
            (1_016, 1_017),
            true,
            (0, 0),
            FILE_ROWS,
        );
        let seal = run.date_line(table, "seal", &d4);
        assert_eq!(blocks_of(seal), (1_012, 1_015), "{seal}");
        assert_pure_seal(&core, table, seal).await;
        assert_derived(&core, &oracle, table, 1_017, &d3).await;
    }

    // Run 6: blocks 1,018 and 1,019 derive no row (their candidates are in
    // a failed transaction). The head moves all the same, by a commit of the
    // four progress records and nothing else; the low date and the block it
    // was derived from are carried as they were.
    grow(&dir, &chain, 1_019).await;
    let files_before: Vec<BTreeSet<PathBuf>> = TABLES
        .iter()
        .map(|table| parquet_files(&core, table))
        .collect();
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for (at, table) in TABLES.iter().enumerate() {
        assert_eq!(run.steps(*table), steps(&[("append", &d5)]), "{run:?}");
        let line = run.date_line(*table, "append", &d5);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_018, 1_019),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_eq!((&line["rows"], &line["files"]), (&json!(0), &json!(0)));
        assert!(line["candidates"].as_u64().unwrap() > 0, "{line}");
        let records = assert_txn_only(&core, table, versions[at], 1_019).await;
        assert_eq!(
            (records.version, records.low, records.first),
            (Some(1), Some(days_of_date(&d3)), Some(1_008)),
            "{table}: {records:?}"
        );
        assert_eq!(parquet_files(&core, table), files_before[at], "{table}");
        assert_table_line(&run, &chain, table, 1_019, &d3);
        assert_derived(&core, &oracle, table, 1_019, &d3).await;
    }

    // Run 7: nothing new. No commit, no file, the same versions.
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    assert!(run.of("date").is_empty(), "{run:?}");
    assert_eq!(run.lines.len(), 4, "start, two table lines, done: {run:?}");
    assert_eq!(table_versions(&core).await, versions);
    for (at, table) in TABLES.iter().enumerate() {
        assert_eq!(parquet_files(&core, table), files_before[at], "{table}");
        assert_table_line(&run, &chain, table, 1_019, &d3);
    }

    // Run 8: an outage. The source went on three days: each closed date is
    // derived whole in one commit of its own, the open one up to the
    // frontier, and day 5, whose last piece was a commit without a file, is
    // sealed.
    grow(&dir, &chain, 1_030).await;
    let run = derive(HEAD_ONLY).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[
                ("whole", &d6),
                ("whole", &d7),
                ("whole", &d8),
                ("seal", &d5)
            ]),
            "{run:?}"
        );
        for (date, blocks) in [
            (&d6, (1_020, 1_023)),
            (&d7, (1_024, 1_027)),
            (&d8, (1_028, 1_030)),
        ] {
            let line = run.date_line(table, "whole", date);
            assert_date_line(line, &oracle, table, blocks, true, (0, 0), FILE_ROWS);
        }
        let seal = run.date_line(table, "seal", &d5);
        assert_eq!(blocks_of(seal), (1_016, 1_019), "{seal}");
        assert_pure_seal(&core, table, seal).await;
        assert_table_line(&run, &chain, table, 1_030, &d3);
        let read = assert_derived(&core, &oracle, table, 1_030, &d3).await;
        for date in [&d5, &d6, &d7] {
            assert!(
                kinds(&read, date).iter().all(|kind| kind == "whole"),
                "{date}"
            );
        }
        assert!(kinds(&read, &d8).iter().all(|kind| kind == "append"));
    }

    // Run 9: one backfill date per table (`--max-dates 1`), the newest below
    // the low date.
    let run = derive(&["--file-rows", "5", "--max-dates", "1"]).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("backfill", &d2)]), "{run:?}");
        let line = run.date_line(table, "backfill", &d2);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_004, 1_007),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_table_line(&run, &chain, table, 1_030, &d2);
        assert_derived(&core, &oracle, table, 1_030, &d2).await;
    }

    // Run 10: no cap; the backfill ends at the source's first date.
    let run = derive(&["--file-rows", "5"]).await;
    assert_clean(&run);
    follow(&run, &mut versions);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("backfill", &d1)]), "{run:?}");
        let line = run.date_line(table, "backfill", &d1);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_000, 1_003),
            true,
            (0, 0),
            FILE_ROWS,
        );
        assert_table_line(&run, &chain, table, 1_030, &d1);
        let read = assert_derived(&core, &oracle, table, 1_030, &d1).await;
        assert_rows(&read.rows().await, &oracle.rows(table), table);
        for date in [&d1, &d2, &d3, &d4, &d5, &d6, &d7] {
            assert!(
                kinds(&read, date).iter().all(|kind| kind == "whole"),
                "{date}"
            );
        }
    }
    assert_eq!(table_versions(&core).await, versions);
}

/// The table the time-budget tests derive, from a [`SmallLake`] (twenty
/// blocks a day from block 100, written in process).
const BUDGET_SPEC: TableSpec = erc20_transfers::SPEC;

/// Copies every file of the local directory `from` into `server`'s bucket
/// below `prefix`, as they are: the same Delta tables, ids included.
fn upload(server: &s3::Server, from: &Path, prefix: &str) {
    fn walk(dir: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, found);
            } else {
                found.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(from, &mut files);
    for file in files {
        let relative = file.strip_prefix(from).unwrap().to_str().unwrap();
        let bytes = bytes::Bytes::from(std::fs::read(&file).unwrap());
        server.put(&format!("{prefix}/{relative}"), bytes);
    }
}

/// A loopback S3 server whose every request takes `latency_ms`, with the
/// lake of `roots` copied below `lake/`: the same source as the local lake
/// (the same Delta table ids), read slowly.
async fn slow_copy(roots: &SmallLake, latency_ms: u64) -> (s3::Server, Root) {
    let latency = s3::Latency {
        base_ms: latency_ms,
        slow_every: 0,
        slow_ms: 0,
    };
    let server = s3::Server::start(&roots.root.join("tls"), "derive", latency)
        .await
        .unwrap();
    upload(&server, &roots.lake(), "lake");
    let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
    (server, Root::s3(&bucket, "lake"))
}

/// The dates of `table`'s `date` lines of `kind`, in order.
fn dates_of(run: &Run, table: &str, kind: &str) -> Vec<String> {
    run.steps(table)
        .into_iter()
        .filter(|(of, _)| of == kind)
        .map(|(_, date)| date)
        .collect()
}

/// `--max-seconds` through the binary: a budget spent in the middle of the
/// backfill ends the run with exit 0 (the head is at the frontier) and
/// `budget_exhausted`, and the next run goes on below, newest first.
///
/// The budgeted run reads the source from the loopback S3 server, where
/// every request takes 50 ms: the start of the table takes about two
/// seconds there and a backfill date hundreds of milliseconds (about five
/// dates fit in the rest of six seconds), so nineteen cannot. The next run
/// reads the same lake from disk.
#[tokio::test(flavor = "multi_thread")]
async fn a_time_budget_spent_mid_backfill_exits_0_and_the_next_run_goes_on_newest_first() {
    let roots = SmallLake::new();
    // Twenty days: day 20 is open, nineteen closed days below it.
    roots.flush(SMALL_FIRST, 499).await;
    let (server, slow) = slow_copy(&roots, 50).await;
    let args = [
        "--tables",
        "erc20_transfers",
        "--concurrency",
        "1",
        "--max-seconds",
        "6",
    ];
    let run = derive_core(&roots.root, &slow, &roots.output(), &args, &[]).await;
    assert_eq!(run.status, Some(0), "{run:?}");
    assert_eq!(run.start()["max_seconds"], 6, "{run:?}");
    let done = run.done();
    assert_eq!(done["budget_exhausted"], true, "{run:?}");
    assert_eq!(done["failed"], json!([]), "{done}");
    let day = |n: u64| small_day(n).to_string();
    assert_eq!(dates_of(&run, ERC20, "start"), [day(20)], "{run:?}");
    // The backfill went newest first, one date after the other, and
    // stopped before the first date.
    let backfilled = dates_of(&run, ERC20, "backfill");
    let expected: Vec<String> = (1..=19).rev().map(day).take(backfilled.len()).collect();
    assert_eq!(backfilled, expected, "{run:?}");
    assert!(!backfilled.is_empty(), "the backfill began: {run:?}");
    assert!(
        backfilled.len() < 19,
        "the budget ended the backfill: {run:?}"
    );
    let line = run.table(ERC20);
    assert_eq!(line["state"], "ok", "{line}");
    assert_eq!(
        (&line["head"], &line["lag_blocks"]),
        (&json!(499), &json!(0))
    );
    let low = 20 - backfilled.len() as u64;
    assert_eq!(line["low"], day(low), "{line}");
    assert_eq!(line["backfill_remaining_dates"], low - 1, "{line}");
    assert!(server.log().len() > 100, "the run read the slow copy");
    roots.assert_derived(&BUDGET_SPEC, 499, low).await;
    assert!(
        !roots.core().join(NATIVE).exists(),
        "{NATIVE} was not selected"
    );

    // The next run, without a time limit and from the lake on disk, goes on
    // from the day below the low date, newest first, down to the first.
    let run = roots
        .derive(&["--tables", "erc20_transfers", "--max-seconds", "0"], &[])
        .await;
    assert_clean(&run);
    assert_eq!(run.done()["budget_exhausted"], false, "{run:?}");
    let expected: Vec<String> = (1..low).rev().map(day).collect();
    assert_eq!(dates_of(&run, ERC20, "backfill"), expected, "{run:?}");
    assert_eq!(run.steps(ERC20).len(), expected.len(), "{run:?}");
    assert_eq!(run.table(ERC20)["backfill_remaining_dates"], 0);
    roots.assert_derived(&BUDGET_SPEC, 499, 1).await;
}

/// A head the time budget leaves short of the frontier the run first saw
/// fails the run (exit 1), whatever it did commit is whole, and the next
/// run catches up and seals the date the head was in.
///
/// As above, the budgeted run reads a slow copy of the lake: fourteen
/// dates to catch up cannot fit in three seconds there.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_the_time_budget_leaves_short_of_the_first_frontier_exits_1() {
    let roots = SmallLake::new();
    roots.flush(SMALL_FIRST, 119).await;
    roots
        .derive(&["--tables", "erc20_transfers"], &[])
        .await
        .assert_ok();
    roots.assert_derived(&BUDGET_SPEC, 119, 1).await;
    // An outage: the source went on fourteen days.
    roots.flush(120, 399).await;
    let (_server, slow) = slow_copy(&roots, 50).await;

    let args = ["--tables", "erc20_transfers", "--max-seconds", "3"];
    let run = derive_core(&roots.root, &slow, &roots.output(), &args, &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let day = |n: u64| small_day(n).to_string();
    // Whatever was started is the catch-up, date by date from day 2.
    let caught_up = dates_of(&run, ERC20, "whole");
    let expected: Vec<String> = (2..=15).map(day).take(caught_up.len()).collect();
    assert_eq!(caught_up, expected, "{run:?}");
    assert!(
        caught_up.len() < 14,
        "the budget ended the catch-up: {run:?}"
    );
    assert_eq!(run.steps(ERC20).len(), caught_up.len(), "no seal: {run:?}");
    let line = run.table(ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    let head = 119 + 20 * caught_up.len() as u64;
    assert_eq!(line["head"], head, "{line}");
    assert_eq!(line["source_frontier"], 399, "{line}");
    assert_eq!(line["lag_blocks"], 399 - head, "{line}");
    let reason = line["reason"].as_str().unwrap();
    assert!(
        reason.contains(&format!(
            "the head is at block {head} and the source frontier was 399"
        )) && reason.contains("`--max-seconds`"),
        "{reason}"
    );
    let done = run.done();
    assert_eq!(done["budget_exhausted"], true, "{done}");
    assert_eq!(done["failed"], json!(["erc20_transfers"]), "{done}");
    roots.assert_derived(&BUDGET_SPEC, head as i64, 1).await;

    let run = roots.derive(&["--tables", "erc20_transfers"], &[]).await;
    assert_clean(&run);
    let mut expected: Vec<(String, String)> = ((caught_up.len() as u64 + 2)..=15)
        .map(|n| ("whole".to_owned(), day(n)))
        .collect();
    expected.push(("seal".to_owned(), day(1)));
    assert_eq!(run.steps(ERC20), expected, "{run:?}");
    roots.assert_derived(&BUDGET_SPEC, 399, 1).await;
}

/// The rebuild chain: two blocks a day from block 1,000. Every full block
/// holds a mint of zero, which `skip-zero-amount` drops, so every date tells
/// a row of decoder version 1 from one of version 2.
#[cfg(debug_assertions)]
fn rebuild_chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", 1_000, 2)
}

/// A later release of the `erc20_transfers` decoder (debug builds).
#[cfg(debug_assertions)]
const BUMP: (&str, &str) = (
    "FIREPARQ_DEBUG_DERIVE_DECODER",
    "erc20_transfers:2:skip-zero-amount",
);

/// The rows decoder version `version` of `erc20_transfers` derives from
/// `rows`: version 2 drops the zero amounts.
#[cfg(debug_assertions)]
fn of_version(version: i64, rows: &Rows) -> Rows {
    match version {
        1 => rows.clone(),
        2 => common::derive::oracle::under_debug_rule(rows, "skip-zero-amount"),
        other => panic!("no decoder version {other}"),
    }
}

/// A rebuild through the binary (design §5, §6, D5): a release with a higher
/// decoder version and a changed rule starts at the open date, follows the
/// head while the source grows over several bounded runs, and rebuilds the
/// dates below newest first. At every version of the log, each date holds
/// the rows of one decoder version only; at the end every date carries the
/// new version. The release before the bump is refused and writes nothing.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_decoder_bump_rebuilds_newest_first_and_no_date_ever_mixes_two_versions() {
    use common::derive::oracle::dropped_by_debug_rule;
    let dir = Scratch::new();
    let chain = rebuild_chain();
    let oracle = Oracle::new(&chain.blocks(1_000..=1_013));
    let core = dir.core();
    let day = |n: u64| chain.day(n);
    let grow = |last: u64| {
        let (lake, cwd, blocks) = (
            dir.lake(),
            dir.path().to_owned(),
            chain.blocks(1_000..=last),
        );
        async move { build(&lake, &cwd, &blocks, &Build::default().flushing_every(2)).await }
    };
    for n in 1..=7 {
        let rows = oracle.rows_of_date(ERC20, &day(n), u64::MAX);
        assert!(
            dropped_by_debug_rule(&rows, "skip-zero-amount") > 0,
            "day {n}"
        );
        assert!(!of_version(2, &rows).is_empty(), "day {n}");
    }

    // The release derives five days.
    grow(1_009).await;
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_clean(&run);
    let old_head = 1_009;
    assert_derived(&core, &oracle, ERC20, old_head, &day(1)).await;

    // A release with decoder version 2, one backfill date per run. The
    // source has not moved: the start replaces the open date's version-1
    // files in the commit that raises the version.
    const BOUNDED: &[&str] = &["--max-dates", "1"];
    let bumped = |args: &'static [&'static str]| {
        let (cwd, lake, core) = (dir.path().to_owned(), dir.lake(), dir.core());
        async move { derive_core(&cwd, &lake, &core, args, &[BUMP]).await }
    };
    let before = DerivedTable::open(&core, ERC20).await;
    let run = bumped(BOUNDED).await;
    assert_clean(&run);
    let start = run.start();
    assert_eq!(
        start["decoder_versions"],
        json!({"erc20_transfers": 2, "native_transfers": 1}),
        "{start}"
    );
    assert_eq!(start["debug_faults"]["decoder"], BUMP.1, "{start}");
    assert_eq!(
        run.steps(ERC20),
        steps(&[("start", &day(5)), ("backfill", &day(4))]),
        "{run:?}"
    );
    let line = run.date_line(ERC20, "start", &day(5));
    assert_eq!(
        line["files_removed"],
        before.files_of(&day(5)).len(),
        "{line}"
    );
    assert_eq!(line["rows_removed"], before.records_of(&day(5)), "{line}");
    assert_eq!(line["data_change"], true, "{line}");
    let rows = oracle.rows_in(ERC20, 1_008, 1_009);
    assert_eq!(line["rows"], of_version(2, &rows).len(), "{line}");
    assert_eq!(
        line["rejected"]["debug:skip-zero-amount"],
        dropped_by_debug_rule(&rows, "skip-zero-amount"),
        "{line}"
    );
    let table = run.table(ERC20);
    assert_eq!(
        (&table["version"], &table["head"], &table["low"]),
        (&json!(2), &json!(1_009), &json!(day(4))),
        "{table}"
    );
    assert_eq!(table["backfill_remaining_dates"], 3, "{table}");
    assert!(run.steps(NATIVE).is_empty(), "{run:?}");

    // The release before the bump must not write the table again.
    let versions = table_versions(&core).await;
    let files = parquet_files(&core, ERC20);
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("refused");
    assert_eq!(refused.len(), 1, "{run:?}");
    assert_eq!(
        (
            &refused[0]["table"],
            &refused[0]["reason"],
            &refused[0]["table_version"],
            &refused[0]["release_version"]
        ),
        (
            &json!(ERC20),
            &json!("decoder_version_ahead"),
            &json!(2),
            &json!(1)
        )
    );
    assert_eq!(run.table(ERC20)["state"], "refused", "{run:?}");
    assert_eq!(run.table(NATIVE)["state"], "ok", "{run:?}");
    assert_eq!(run.done()["refused"], json!([ERC20]), "{run:?}");
    assert!(run.of("date").is_empty(), "{run:?}");
    assert_eq!(table_versions(&core).await, versions, "no commit");
    assert_eq!(parquet_files(&core, ERC20), files, "no file");

    // The source grows while the rebuild goes on, one bounded run at a time:
    // the head follows it, the dates it closes are sealed, and the rebuild
    // goes on below the low date.
    grow(1_011).await;
    let run = bumped(BOUNDED).await;
    assert_clean(&run);
    assert_eq!(
        run.steps(ERC20),
        steps(&[("whole", &day(6)), ("seal", &day(5)), ("backfill", &day(3))]),
        "{run:?}"
    );
    assert_eq!(
        run.steps(NATIVE),
        steps(&[("whole", &day(6)), ("seal", &day(5))]),
        "{run:?}"
    );
    grow(1_012).await;
    let run = bumped(BOUNDED).await;
    assert_clean(&run);
    assert_eq!(
        run.steps(ERC20),
        steps(&[("whole", &day(7)), ("seal", &day(6)), ("backfill", &day(2))]),
        "{run:?}"
    );
    grow(1_013).await;
    let run = bumped(BOUNDED).await;
    assert_clean(&run);
    assert_eq!(
        run.steps(ERC20),
        steps(&[("append", &day(7)), ("backfill", &day(1))]),
        "{run:?}"
    );
    assert_eq!(run.table(ERC20)["backfill_remaining_dates"], 0);
    assert_eq!(run.table(ERC20)["version"], 2);
    let run = bumped(&[]).await;
    assert_clean(&run);
    assert!(run.of("date").is_empty(), "the rebuild is done: {run:?}");

    // At every version of the log, each date holds the rows of one decoder
    // version: the new rows up to the head in the region, the old rows of
    // the whole date below it.
    let mut seen = BTreeSet::new();
    for snapshot in common::derive::read::each_version(&core, ERC20).await {
        let at = snapshot.version;
        let Some(version) = snapshot.progress.version else {
            assert!(snapshot.files.is_empty(), "version {at}");
            continue;
        };
        seen.insert(version);
        let (_, head, low, first) = snapshot.progress.expect_all();
        // A start and every backfill record the first block of the date
        // they derive: the lake starts at the chain's first block, so it is
        // always the low date's first.
        assert_eq!(
            Some(first as u64),
            oracle.blocks_of(&low).map(|(first, _)| first),
            "version {at}"
        );
        let head_date = oracle.date_of(head as u64);
        for date in snapshot.dates() {
            let tags: BTreeSet<Option<i64>> = snapshot
                .files_of(&date)
                .iter()
                .map(|file| file.decoder_version)
                .collect();
            assert_eq!(tags.len(), 1, "version {at}, {date}: {tags:?}");
            let of = tags.into_iter().next().unwrap().unwrap();
            let in_region = low <= date && date <= head_date;
            let expected = if in_region {
                assert_eq!(of, version, "version {at}, {date}");
                of_version(of, &oracle.rows_of_date(ERC20, &date, head as u64))
            } else {
                assert!(of < version, "version {at}, {date}: {of} below the region");
                of_version(of, &oracle.rows_of_date(ERC20, &date, old_head))
            };
            assert_rows(
                &snapshot.rows_of(&date).await,
                &expected,
                &format!("version {at}, {date}"),
            );
        }
        for date in oracle.dates() {
            if low <= date && date <= head_date {
                assert!(!snapshot.files_of(&date).is_empty(), "version {at}: {date}");
            }
        }
    }
    assert_eq!(seen, BTreeSet::from([1, 2]));

    // At the end every date carries version 2, in its tags and footers.
    let read = DerivedTable::open(&core, ERC20).await;
    assert_eq!(read.progress.expect(), (2, 1_013, day(1)));
    assert_eq!(read.dates(), (1..=7).map(day).collect::<Vec<_>>());
    for file in &read.files {
        assert_eq!(file.decoder_version, Some(2), "{file:?}");
        let (_, footer) = read.read_file(file).await;
        assert_eq!(footer[DECODER_VERSION_FOOTER], "2", "{file:?}");
    }
    let all = read.rows().await;
    assert_rows(&all, &of_version(2, &oracle.rows(ERC20)), ERC20);
    assert_keys_ascend(&all, ERC20);
    // The other table never left version 1.
    assert_derived(&core, &oracle, NATIVE, 1_013, &day(1)).await;
}

/// Which tables a run derives (design D12): a lake built without the
/// extended tables cannot feed `native_transfers`, which the default
/// selection skips and a run that names it fails; a run that names one
/// table leaves the other alone; a name that is no table is exit 2.
#[tokio::test(flavor = "multi_thread")]
async fn tables_a_source_cannot_feed_are_skipped_unless_named_and_one_table_leaves_the_other() {
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_009));
    let (d1, d3) = (chain.day(1), chain.day(3));

    // A lake without `calls`.
    let base = Scratch::new();
    let how = Build::default().flushing_every(8).arg("--without-extended");
    build(
        &base.lake(),
        base.path(),
        &chain.blocks(1_000..=1_007),
        &how,
    )
    .await;
    assert!(!DerivedTable::exists(&base.lake(), "calls").await);
    assert!(DerivedTable::exists(&base.lake(), "logs").await);
    let run = derive_core(base.path(), &base.lake(), &base.core(), &[], &[]).await;
    run.assert_ok();
    let skipped = run.table(NATIVE);
    assert_eq!(skipped["state"], "skipped", "{skipped}");
    assert_eq!(
        skipped["reason"],
        "the source has no `calls` table, which `native_transfers` is derived from: the lake \
         was built without it"
    );
    assert_eq!(
        (
            &skipped["head"],
            &skipped["version"],
            &skipped["dates_committed"]
        ),
        (&Value::Null, &Value::Null, &json!(0)),
        "{skipped}"
    );
    assert_eq!(run.table(ERC20)["state"], "ok");
    assert_eq!(run.done()["skipped"], json!([NATIVE]));
    assert!(run.steps(NATIVE).is_empty(), "{run:?}");
    assert!(!DerivedTable::exists(&base.core(), NATIVE).await);
    assert_derived(&base.core(), &oracle, ERC20, 1_007, &d1).await;
    let erc20 = DerivedTable::open(&base.core(), ERC20).await.version;

    // Named, it fails the run; its table line is the only line about it.
    let run = derive_core(
        base.path(),
        &base.lake(),
        &base.core(),
        &["--tables", "native_transfers"],
        &[],
    )
    .await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let events: Vec<&str> = run
        .lines
        .iter()
        .map(|line| line["event"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["start", "table", "done"], "{run:?}");
    assert_eq!(run.start()["tables"], json!([NATIVE]), "{run:?}");
    let failed = run.table(NATIVE);
    assert_eq!(failed["state"], "failed", "{failed}");
    assert!(
        failed["reason"]
            .as_str()
            .unwrap()
            .starts_with("the source has no `calls` table"),
        "{failed}"
    );
    assert_eq!(run.done()["failed"], json!([NATIVE]), "{run:?}");
    assert_eq!(run.done()["skipped"], json!([]), "{run:?}");
    assert!(!DerivedTable::exists(&base.core(), NATIVE).await);
    assert_eq!(DerivedTable::open(&base.core(), ERC20).await.version, erc20);

    // Both named: the one the lake feeds is derived, the other fails.
    let both = ["--tables", "erc20_transfers,native_transfers"];
    let run = derive_core(base.path(), &base.lake(), &base.core(), &both, &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    assert_eq!(run.table(ERC20)["state"], "ok", "{run:?}");
    assert_eq!(run.table(NATIVE)["state"], "failed", "{run:?}");

    // A name that is no table, as an option or as a variable: exit 2 and
    // one line, before anything is read or written.
    for (args, env) in [
        (
            &["--tables", "erc20_transfers,native_transfer"][..],
            &[][..],
        ),
        (&[][..], &[("DERIVE_TABLES", "native_transfer")][..]),
    ] {
        let run = derive_core(base.path(), &base.lake(), &base.core(), args, env).await;
        assert_eq!(run.status, Some(2), "{run:?}");
        assert_eq!(run.lines.len(), 1, "{run:?}");
        assert_eq!(run.lines[0]["event"], "config_error", "{run:?}");
        let message = run.lines[0]["message"].as_str().unwrap();
        assert!(
            message.contains("names no table of `fireparq derive core`: native_transfer"),
            "{message}"
        );
    }
    assert_eq!(DerivedTable::open(&base.core(), ERC20).await.version, erc20);
    assert!(!DerivedTable::exists(&base.core(), NATIVE).await);

    // A full lake: one table named, the other is not even created; then the
    // other alone, and the first is left as it was.
    let full = Scratch::new();
    let how = Build::default().flushing_every(8);
    build(
        &full.lake(),
        full.path(),
        &chain.blocks(1_000..=1_007),
        &how,
    )
    .await;
    let run = derive_core(
        full.path(),
        &full.lake(),
        &full.core(),
        &["--tables", "erc20_transfers"],
        &[],
    )
    .await;
    assert_clean(&run);
    assert_eq!(run.of("table").len(), 1, "{run:?}");
    assert!(!full.core().table_dir(NATIVE).exists());
    assert_derived(&full.core(), &oracle, ERC20, 1_007, &d1).await;
    let erc20 = DerivedTable::open(&full.core(), ERC20).await.version;
    let erc20_files = parquet_files(&full.core(), ERC20);

    build(
        &full.lake(),
        full.path(),
        &chain.blocks(1_000..=1_009),
        &how,
    )
    .await;
    let run = derive_core(
        full.path(),
        &full.lake(),
        &full.core(),
        &["--tables", "native_transfers"],
        &[],
    )
    .await;
    assert_clean(&run);
    assert_eq!(run.of("table").len(), 1, "{run:?}");
    assert!(run.steps(ERC20).is_empty(), "{run:?}");
    assert_eq!(run.steps(NATIVE)[0], ("start".to_owned(), d3.clone()));
    assert_derived(&full.core(), &oracle, NATIVE, 1_009, &d1).await;
    assert_eq!(DerivedTable::open(&full.core(), ERC20).await.version, erc20);
    assert_eq!(parquet_files(&full.core(), ERC20), erc20_files);
    assert_derived(&full.core(), &oracle, ERC20, 1_007, &d1).await;

    // The default selection catches the first one up.
    let run = derive_core(full.path(), &full.lake(), &full.core(), &[], &[]).await;
    assert_clean(&run);
    assert_eq!(
        run.steps(ERC20),
        steps(&[("whole", &d3), ("seal", &chain.day(2))])
    );
    assert!(run.steps(NATIVE).is_empty(), "{run:?}");
    for table in TABLES {
        assert_derived(&full.core(), &oracle, table, 1_009, &d1).await;
    }
}

/// Copies the directory `from` to `to`, recursively.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Asserts that a run touched no derived table of `core`: the same versions
/// and the same files on disk.
#[track_caller]
fn assert_untouched(
    core: &Root,
    versions: &[u64],
    now: &[u64],
    files: &[BTreeSet<PathBuf>],
    run: &Run,
) {
    assert_eq!(now, versions, "no commit: {run:?}");
    for (at, table) in TABLES.iter().enumerate() {
        assert_eq!(parquet_files(core, table), files[at], "no file: {run:?}");
    }
    assert!(run.of("date").is_empty(), "{run:?}");
}

/// The identity of the source (design §3.9, §6): a copy of the lake left
/// behind the head is refused (`source_behind`); the lake deleted and built
/// again (a new `blocks` table id) is refused (`source_changed`) unless the
/// run adopts it, which it does when the head is inside the new lake's
/// blocks and refuses when it is not; a lake of another chain or another
/// block family is refused whatever the flag. A refused run commits nothing
/// and writes no file.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_is_not_the_lake_the_tables_were_derived_from_is_refused_or_adopted() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_015));
    let core = dir.core();
    let (d1, d2, d3) = (chain.day(1), chain.day(2), chain.day(3));
    let how = Build::default().flushing_every(8);
    let lake_of = |name: &str| dir.root(name);
    let snapshot = || async {
        let versions = table_versions(&core).await;
        let files: Vec<BTreeSet<PathBuf>> = TABLES
            .iter()
            .map(|table| parquet_files(&core, table))
            .collect();
        (versions, files)
    };

    // A copy of the lake at block 1,005, then the lake goes on to 1,007 and
    // the tables follow it.
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_005), &how).await;
    let stale = lake_of("stale");
    copy_tree(dir.lake().dir(), stale.dir());
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_007), &how).await;
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_clean(&run);
    let recorded = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    for table in TABLES {
        let read = assert_derived(&core, &oracle, table, 1_007, &d1).await;
        assert_eq!(read.property(SOURCE_TABLE_ID), Some(recorded.as_str()));
    }
    let (versions, files) = snapshot().await;

    // The copy left behind: the same lake as far as its tables go, behind
    // the head. Refused, with and without `--adopt-source`.
    assert_eq!(
        DerivedTable::open(&stale, "blocks").await.table_id,
        recorded
    );
    for args in [&[][..], &["--adopt-source"][..]] {
        let run = derive_core(dir.path(), &stale, &core, args, &[]).await;
        assert_eq!(run.status, Some(1), "{run:?}");
        let behind = run.of("source_behind");
        assert_eq!(behind.len(), 2, "{run:?}");
        for line in behind {
            assert_eq!(
                (&line["head"], &line["first"], &line["frontier"]),
                (&json!(1_007), &json!(1_000), &json!(1_005)),
                "{line}"
            );
        }
        for table in TABLES {
            let line = run.table(table);
            assert_eq!(line["state"], "refused", "{line}");
            assert_eq!(line["head"], 1_007, "{line}");
        }
        assert!(run.of("source_adopted").is_empty(), "{run:?}");
        assert_eq!(run.done()["refused"], json!(TABLES), "{run:?}");
        assert_untouched(&core, &versions, &table_versions(&core).await, &files, &run);
    }

    // The lake is deleted and built again, two blocks further: another
    // `blocks` table.
    std::fs::remove_dir_all(dir.lake().dir()).unwrap();
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_009), &how).await;
    let found = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    assert_ne!(found, recorded);
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let changed = run.of("source_changed");
    assert_eq!(changed.len(), 2, "{run:?}");
    for (line, table) in changed.iter().zip(TABLES) {
        assert_eq!(
            (&line["table"], &line["recorded"], &line["found"]),
            (&json!(table), &json!(recorded), &json!(found)),
            "{line}"
        );
        // A table with a head is offered the flag, for that head.
        let message = line["message"].as_str().unwrap();
        assert!(
            message.ends_with(
                "`--adopt-source` accepts it when the new lake holds the table's head block 1007"
            ),
            "{message}"
        );
        assert_eq!(run.table(table)["state"], "refused", "{run:?}");
    }
    assert_untouched(&core, &versions, &table_versions(&core).await, &files, &run);

    // Told to adopt it: the head (1,007) is in the new lake, which is
    // recorded in one commit of its own, and the run goes on from the head.
    // The new lake starts at the same block, so nothing is derived again.
    let run = derive_core(dir.path(), &dir.lake(), &core, &["--adopt-source"], &[]).await;
    assert_clean(&run);
    let adopted = run.of("source_adopted");
    assert_eq!(adopted.len(), 2, "{run:?}");
    for ((line, table), before) in adopted.iter().zip(TABLES).zip(&versions) {
        assert_eq!(
            (
                &line["table"],
                &line["recorded"],
                &line["source"],
                &line["reason"]
            ),
            (
                &json!(table),
                &json!(recorded),
                &json!(found),
                &json!("`--adopt-source` was given, and the new lake holds the table's head block")
            ),
            "{line}"
        );
        assert_eq!(line["delta_version"], before + 1, "{line}");
        let log = log_actions(&core, table).await;
        let actions = &log[&(before + 1)];
        assert!(actions_of(actions, "add").is_empty(), "{actions:?}");
        assert!(actions_of(actions, "remove").is_empty(), "{actions:?}");
        let metadata = actions_of(actions, "metaData");
        assert_eq!(metadata.len(), 1, "{actions:?}");
        assert_eq!(metadata[0]["configuration"][SOURCE_TABLE_ID], json!(found));
        // An adoption of a table with progress carries its four records.
        let records = progress_of_commit(actions, &format!("{table} v{}", before + 1)).unwrap();
        assert_eq!(
            records.expect_all(),
            (1, 1_007, d1.clone(), 1_000),
            "{actions:?}"
        );
        assert_eq!(
            run.steps(table),
            steps(&[("whole", &d3), ("seal", &d2)]),
            "{run:?}"
        );
        assert_eq!(run.table(table)["refill_pending"], false, "{run:?}");
        assert_eq!(assert_versions_follow(&run, table, before + 1), before + 3);
        let read = assert_derived(&core, &oracle, table, 1_009, &d1).await;
        assert_eq!(read.property(SOURCE_TABLE_ID), Some(found.as_str()));
    }
    // Recorded: the next run needs no flag.
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_clean(&run);
    assert!(run.of("date").is_empty(), "{run:?}");
    let (versions, files) = snapshot().await;

    // Lakes of the same chain that do not hold the head: one that starts
    // after it, one that ends before it. Not adopted.
    let later = lake_of("later");
    build(&later, dir.path(), &chain.blocks(1_012..=1_015), &how).await;
    let shorter = lake_of("shorter");
    build(&shorter, dir.path(), &chain.blocks(1_000..=1_005), &how).await;
    for (lake, first, frontier) in [(&later, 1_012, 1_015), (&shorter, 1_000, 1_005)] {
        let run = derive_core(dir.path(), lake, &core, &["--adopt-source"], &[]).await;
        assert_eq!(run.status, Some(1), "{run:?}");
        let behind = run.of("source_behind");
        assert_eq!(behind.len(), 2, "{run:?}");
        for line in behind {
            assert_eq!(
                (&line["head"], &line["first"], &line["frontier"]),
                (&json!(1_009), &json!(first), &json!(frontier)),
                "{line}"
            );
        }
        assert!(run.of("source_adopted").is_empty(), "{run:?}");
        assert_untouched(&core, &versions, &table_versions(&core).await, &files, &run);
    }

    // A lake of another chain, and one of another block family: refused
    // whatever the flag.
    let other = lake_of("other");
    let other_chain = Build::of_chain("another-chain").flushing_every(8);
    build(
        &other,
        dir.path(),
        &chain.blocks(1_000..=1_011),
        &other_chain,
    )
    .await;
    let family = lake_of("family");
    Lake::new(family.dir())
        .of("solana", CHAIN)
        .flush(&Chain::new(small_day(1), 100, 20), 100..=125)
        .await;
    for args in [&[][..], &["--adopt-source"][..]] {
        let run = derive_core(dir.path(), &other, &core, args, &[]).await;
        assert_eq!(run.status, Some(1), "{run:?}");
        let refused = run.of("refused");
        assert_eq!(refused.len(), 2, "{run:?}");
        for (line, table) in refused.iter().zip(TABLES) {
            assert_eq!(
                (&line["table"], &line["reason"]),
                (&json!(table), &json!("source"))
            );
            let message = line["message"].as_str().unwrap();
            assert!(message.contains("another-chain"), "{message}");
            assert_eq!(run.table(table)["state"], "refused", "{run:?}");
        }
        assert!(run.of("source_adopted").is_empty(), "{run:?}");
        assert_untouched(&core, &versions, &table_versions(&core).await, &files, &run);

        let run = derive_core(dir.path(), &family, &core, args, &[]).await;
        assert_eq!(run.status, Some(1), "{run:?}");
        let refused = run.of("source_unsupported");
        assert_eq!(refused.len(), 1, "{run:?}");
        assert_eq!(
            (
                &refused[0]["rule"],
                &refused[0]["source_table"],
                &refused[0]["table"]
            ),
            (&json!("block_type"), &json!("blocks"), &Value::Null),
            "{run:?}"
        );
        assert!(refused[0]["message"].as_str().unwrap().contains("solana"));
        for table in TABLES {
            assert_eq!(run.table(table)["state"], "refused", "{run:?}");
        }
        assert_untouched(&core, &versions, &table_versions(&core).await, &files, &run);
    }
    for table in TABLES {
        assert_derived(&core, &oracle, table, 1_009, &d1).await;
    }
}

/// Asserts that `run` was refused for the whole source by `rule` before
/// anything was created: exit 1, one `source_unsupported` line about the
/// source table `source_table` and no derived table, both tables refused,
/// and no output root.
#[track_caller]
fn assert_source_refused(run: &Run, rule: &str, source_table: &str, files: usize, core: &Root) {
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{run:?}");
    let line = refused[0];
    assert_eq!(
        (&line["rule"], &line["source_table"], &line["table"]),
        (&json!(rule), &json!(source_table), &Value::Null),
        "{line}"
    );
    assert_eq!(line["files"].as_array().unwrap().len(), files, "{line}");
    assert!(line["cause"]
        .as_str()
        .is_some_and(|cause| !cause.is_empty()));
    for table in TABLES {
        let table_line = run.table(table);
        assert_eq!(table_line["state"], "refused", "{table_line}");
        assert_eq!(table_line["reason"], line["message"], "{table_line}");
        assert_eq!(table_line["head"], Value::Null, "{table_line}");
        assert_eq!(table_line["source_frontier"], Value::Null, "{table_line}");
    }
    assert_eq!(run.done()["refused"], json!(TABLES), "{run:?}");
    assert!(run.of("date").is_empty(), "{run:?}");
    assert!(!core.dir().exists(), "nothing was created: {run:?}");
}

/// Sources that break the contract as a whole (design §3.1 to §3.3, §10):
/// a lake that is not final, `blocks` with a hole, a date that comes after
/// a later one, a lake of another block family. Each is refused by its rule
/// with exit 1, and nothing is written to the output root.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_breaks_the_contract_as_a_whole_is_refused_before_anything_is_written() {
    // Not final: the real build with `--final-blocks-only=false`.
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let non_final = Build::default()
        .flushing_every(4)
        .arg("--final-blocks-only=false");
    build(
        &dir.lake(),
        dir.path(),
        &chain.blocks(1_000..=1_003),
        &non_final,
    )
    .await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_source_refused(&run, "not_final", "blocks", 0, &dir.core());
    let message = run.of("source_unsupported")[0]["message"].as_str().unwrap();
    assert!(message.contains("has a `fork_step` column"), "{message}");

    // A hole: blocks 111 to 114 are not in the lake.
    let roots = SmallLake::new();
    roots.flush(SMALL_FIRST, 110).await;
    roots.flush(115, 125).await;
    let run = roots.derive(&[], &[]).await;
    assert_source_refused(&run, "blocks_gap", "blocks", 2, &roots.output());
    let message = run.of("source_unsupported")[0]["message"].as_str().unwrap();
    assert!(
        message.contains("blocks 111 to 114 are missing"),
        "{message}"
    );

    // A date out of block order: block 126 is a part of day 1, after day 2.
    let roots = SmallLake::new();
    roots.flush(SMALL_FIRST, 125).await;
    let late = Block::extended(126, roots.chain.time_of(119) + 1);
    Lake::new(&roots.lake())
        .append(
            "blocks",
            vec![FileSpec::part(small_day(1), blocks_batch(&[late]))],
        )
        .await;
    let run = roots.derive(&[], &[]).await;
    assert_source_refused(&run, "blocks_dates", "blocks", 2, &roots.output());
    let message = run.of("source_unsupported")[0]["message"].as_str().unwrap();
    assert!(
        message.contains(&format!("block 126 is in date {}", small_day(1))),
        "{message}"
    );

    // Another block family.
    let roots = SmallLake::new();
    Lake::new(&roots.lake())
        .of("solana", CHAIN)
        .flush(&roots.chain, 100..=125)
        .await;
    let run = roots.derive(&[], &[]).await;
    assert_source_refused(&run, "block_type", "blocks", 0, &roots.output());
}

/// Dates a table's step cannot be derived from (design §3.7, §3.10): a
/// block the Firehose served at `BASE` detail (written by the real build)
/// and a date of `logs` compacted out of the writer's row order. Each fails
/// the table whose step reads it, with exit 1, the rule, the date and the
/// file, commits nothing for that table and leaves no file behind; the
/// other table goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_that_breaks_the_contract_fails_its_table_and_nothing_of_it_is_written() {
    // BASE detail in the head's next block, through the real build.
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_005));
    let how = Build::default().flushing_every(2);
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_005), &how).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    let versions = table_versions(&dir.core()).await;
    let files: Vec<BTreeSet<PathBuf>> = TABLES
        .iter()
        .map(|table| parquet_files(&dir.core(), table))
        .collect();
    let mut grown = chain.blocks(1_000..=1_007);
    grown[6].detail_level = eth::block::DetailLevel::DetaillevelBase as i32;
    build(&dir.lake(), dir.path(), &grown, &how).await;
    let detail = DerivedTable::open(&dir.lake(), "blocks").await.rows().await;
    assert_eq!(
        detail.one(&[("number", json!(1_006))])["detail_level"],
        "BASE"
    );
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("source_unsupported");
    assert_eq!(refused.len(), 2, "{run:?}");
    for (line, table) in refused.iter().zip(TABLES) {
        assert_eq!(
            (
                &line["table"],
                &line["source_table"],
                &line["rule"],
                &line["kind"],
                &line["date"]
            ),
            (
                &json!(table),
                &json!("blocks"),
                &json!("detail_level"),
                &json!("append"),
                &json!(chain.day(2))
            ),
            "{line}"
        );
        assert_eq!(line["files"].as_array().unwrap().len(), 1, "{line}");
        assert!(line["message"].as_str().unwrap().contains("block 1006"));
        let table_line = run.table(table);
        assert_eq!(table_line["state"], "failed", "{table_line}");
        assert_eq!(table_line["head"], 1_005, "{table_line}");
        assert_eq!(table_line["dates_committed"], 0, "{table_line}");
    }
    assert_eq!(run.done()["failed"], json!(TABLES), "{run:?}");
    assert_untouched(
        &dir.core(),
        &versions,
        &table_versions(&dir.core()).await,
        &files,
        &run,
    );
    for table in TABLES {
        assert_derived(&dir.core(), &oracle, table, 1_005, &chain.day(1)).await;
    }

    // A date of `logs` compacted by something that keeps no row order: the
    // backfill of `erc20_transfers` stops above it; `native_transfers`,
    // which reads no `logs`, is derived whole.
    let roots = SmallLake::new();
    roots.flush(SMALL_FIRST, 165).await;
    roots.derive(&["--max-dates", "0"], &[]).await.assert_ok();
    let lake = Lake::new(&roots.lake());
    let day_three = lake.rows("logs", small_day(3)).await;
    lake.replace(
        "logs",
        small_day(3),
        vec![FileSpec::untagged(small_day(3), day_three)],
    )
    .await;
    let erc20 = DerivedTable::open(&roots.output(), ERC20).await.version;
    let erc20_files = parquet_files(&roots.output(), ERC20);
    let run = roots.derive(&[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{run:?}");
    assert_eq!(
        (
            &refused[0]["table"],
            &refused[0]["source_table"],
            &refused[0]["rule"],
            &refused[0]["kind"],
            &refused[0]["date"]
        ),
        (
            &json!(ERC20),
            &json!("logs"),
            &json!("row_order"),
            &json!("backfill"),
            &json!(small_day(3).to_string())
        ),
        "{run:?}"
    );
    let line = run.table(ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["backfill_blocked"]["date"], small_day(3).to_string());
    assert_eq!(line["low"], small_day(4).to_string(), "{line}");
    assert!(run.steps(ERC20).is_empty(), "{run:?}");
    assert_eq!(
        DerivedTable::open(&roots.output(), ERC20).await.version,
        erc20
    );
    assert_eq!(
        parquet_files(&roots.output(), ERC20),
        erc20_files,
        "no file left"
    );
    roots.assert_derived(&erc20_transfers::SPEC, 165, 4).await;
    assert_eq!(run.table(NATIVE)["state"], "ok", "{run:?}");
    roots.assert_derived(&native_transfers::SPEC, 165, 1).await;
}

/// The reason of the `source_adopted` line of a table that holds nothing.
const UNBOUND: &str = "the table holds nothing yet: no commit derived anything into it, so it is \
                       bound to no lake and takes the source's `blocks` table as its own";

/// A first run on a source whose open date it must refuse (a block served
/// at `BASE` detail, through the real build) fails the date (design §3.10)
/// and leaves both tables created but empty: no progress record, no file,
/// only the identity of the lake it read. Such a table is bound to no lake:
/// the lake the operator builds again from an `EXTENDED` endpoint (another
/// `blocks` table) is adopted without `--adopt-source`, in a commit of its
/// own, and derived (exit 0, every row the oracle's).
#[tokio::test(flavor = "multi_thread")]
async fn a_first_run_that_refuses_the_open_date_leaves_empty_tables_that_adopt_a_rebuilt_lake() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_005));
    let mut blocks = chain.blocks(1_000..=1_005);
    blocks[5].detail_level = eth::block::DetailLevel::DetaillevelBase as i32;
    let how = Build::default().flushing_every(6);
    build(&dir.lake(), dir.path(), &blocks, &how).await;
    let recorded = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("source_unsupported");
    assert_eq!(refused.len(), 2, "{run:?}");
    for line in refused {
        assert_eq!(
            (&line["rule"], &line["kind"], &line["date"]),
            (
                &json!("detail_level"),
                &json!("start"),
                &json!(chain.day(2))
            ),
            "{line}"
        );
    }
    assert!(run.of("date").is_empty(), "{run:?}");
    for table in TABLES {
        let line = run.table(table);
        assert_eq!(line["state"], "failed", "{line}");
        for field in ["version", "head", "low", "first", "refill_pending"] {
            assert_eq!(line[field], Value::Null, "{field}: {line}");
        }
        // Created, holding nothing but the source it was created for.
        assert!(parquet_files(&dir.core(), table).is_empty(), "{table}");
        let read = DerivedTable::open(&dir.core(), table).await;
        assert_eq!(read.version, 0, "{table}: only the creation");
        assert!(read.progress.is_empty(), "{table}: {:?}", read.progress);
        assert!(read.files.is_empty(), "{table}");
        assert_eq!(read.property(SOURCE_TABLE_ID), Some(recorded.as_str()));
    }
    assert_eq!(run.done()["failed"], json!(TABLES), "{run:?}");

    // The operator builds the lake again from an `EXTENDED` endpoint: another
    // `blocks` table, which the tables adopt by themselves.
    std::fs::remove_dir_all(dir.lake().dir()).unwrap();
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_005), &how).await;
    let found = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    assert_ne!(found, recorded);
    let again = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&again);
    assert_eq!(again.start()["adopt_source"], false, "{again:?}");
    let adopted = again.of("source_adopted");
    assert_eq!(adopted.len(), 2, "{again:?}");
    for (line, table) in adopted.iter().zip(TABLES) {
        assert_eq!(
            (
                &line["table"],
                &line["recorded"],
                &line["source"],
                &line["reason"],
                &line["delta_version"]
            ),
            (
                &json!(table),
                &json!(recorded),
                &json!(found),
                &json!(UNBOUND),
                &json!(1)
            ),
            "{line}"
        );
        // The adoption is a commit of the new identity alone, before the
        // table's start.
        let log = log_actions(&dir.core(), table).await;
        let actions = &log[&1];
        assert!(actions_of(actions, "add").is_empty(), "{actions:?}");
        assert!(actions_of(actions, "txn").is_empty(), "{actions:?}");
        let metadata = actions_of(actions, "metaData");
        assert_eq!(metadata.len(), 1, "{actions:?}");
        assert_eq!(metadata[0]["configuration"][SOURCE_TABLE_ID], json!(found));
        assert_eq!(
            again.steps(table),
            steps(&[("start", &chain.day(2)), ("backfill", &chain.day(1))]),
            "{again:?}"
        );
        assert_eq!(assert_versions_follow(&again, table, 1), 3, "{again:?}");
        assert_table_line(&again, &chain, table, 1_005, &chain.day(1));
        let read = assert_derived(&dir.core(), &oracle, table, 1_005, &chain.day(1)).await;
        assert_eq!(read.property(SOURCE_TABLE_ID), Some(found.as_str()));
    }

    // Bound now: a third lake is `source_changed`, for a table with a head.
    std::fs::remove_dir_all(dir.lake().dir()).unwrap();
    build(&dir.lake(), dir.path(), &chain.blocks(1_000..=1_005), &how).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    assert_eq!(run.of("source_changed").len(), 2, "{run:?}");
    assert!(run.of("source_adopted").is_empty(), "{run:?}");
}

/// The lanes of the parallel backfill of
/// [`a_low_date_the_lake_later_starts_lower_is_derived_again_from_its_new_first_block`]:
/// `[start, stop)`, five blocks each over a chain of four blocks a day, so
/// that lane boundaries fall inside dates (block 1,010 is the third block of
/// day 3, block 1,005 the second of day 2).
const LANES: [(u64, u64); 4] = [
    (1_000, 1_005),
    (1_005, 1_010),
    (1_010, 1_015),
    (1_015, 1_018),
];

/// `fireparq <command>` of the parallel backfill of `lake` over
/// `[start, stop)`, with the options every lane shares, from the loopback
/// Firehose `firehose`: the `backfill open` of the whole range or the
/// `build` of one lane. It must succeed.
async fn backfill(
    dir: &Scratch,
    firehose: &Firehose,
    lake: &Root,
    command: &[&str],
    (start, stop): (u64, u64),
) {
    let (start, stop, url) = (start.to_string(), stop.to_string(), lake.url());
    let mut args = command.to_vec();
    args.extend(["--endpoint", &firehose.endpoint, "--block-type", "evm"]);
    args.extend(["--flush-blocks", "2", "--stream-idle-timeout-secs", "0"]);
    args.extend([
        "--output",
        &url,
        "--start-block",
        &start,
        "--stop-block",
        &stop,
    ]);
    let output = output_of(fireparq(dir.path(), &args, &lake.env()), "fireparq").await;
    assert!(
        output.status.success(),
        "fireparq {args:?}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A parallel backfill whose lanes land out of order
/// (`docs/parallel-backfill.md`; the `refill` step of design §5,
/// review finding F1), through the real `fireparq backfill
/// open`, the real `fireparq build` of each lane and `fireparq backfill
/// seal` on a loopback S3, read by derive before the seal:
///
/// 1. the two upper lanes land: the lake starts at block 1,010, inside day 3,
///    so the table's low date is day 3 derived from block 1,010 (its `first`
///    record);
/// 2. the lowest lane lands: a hole between the lanes, refused as a whole
///    (`blocks_gap`), nothing committed;
/// 3. the lane between lands: the lake starts at block 1,000 and day 3 at
///    block 1,008, below the `first` record. The run derives day 3 again
///    from block 1,008 (`refill`: one commit that replaces the date's files,
///    a data change, the head and the low date unchanged, `first` moved down
///    to 1,008), then backfills the two dates below it;
/// 4. the backfill is sealed: the same lake, and nothing is left to derive.
///
/// After every run each date equals the oracle from the table's `first`
/// record to its head, and no block of the lake is left underived.
#[tokio::test(flavor = "multi_thread")]
async fn a_low_date_the_lake_later_starts_lower_is_derived_again_from_its_new_first_block() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let blocks = chain.blocks(1_000..=1_017);
    let oracle = Oracle::new(&blocks);
    let (d1, d2, d3, d4, d5) = (
        chain.day(1),
        chain.day(2),
        chain.day(3),
        chain.day(4),
        chain.day(5),
    );
    let latency = s3::Latency {
        base_ms: 0,
        slow_every: 0,
        slow_ms: 0,
    };
    let server = s3::Server::start(&dir.path().join("tls"), "derive", latency)
        .await
        .unwrap();
    let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
    let lake = Root::s3(&bucket, "lake");
    let core = dir.core();
    let payloads: Vec<Vec<u8>> = blocks.iter().map(common::derive::chain::payload).collect();
    let firehose = Firehose::start_at("derive-test", &payloads, 1_000);
    let open = ["backfill", "open", "--lane-blocks", "5"];
    backfill(&dir, &firehose, &lake, &open, (1_000, 1_018)).await;
    let lane = |n: usize| backfill(&dir, &firehose, &lake, &["build"], LANES[n]);
    let derive = || derive_core(dir.path(), &lake, &core, &["--file-rows", "5"], &[]);

    // 1. The upper lanes first: the lake is blocks 1,010 to 1,017, no hole.
    lane(3).await;
    lane(2).await;
    assert_eq!(source_first_of(&lake, &d3).await, Some(1_010));
    let run = derive().await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[("start", &d5), ("backfill", &d4), ("backfill", &d3)]),
            "{run:?}"
        );
        let line = run.date_line(table, "backfill", &d3);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_010, 1_011),
            true,
            (0, 0),
            FILE_ROWS,
        );
        let line = run.table(table);
        assert_eq!(
            (
                &line["low"],
                &line["first"],
                &line["refill_pending"],
                &line["source_first_date"],
                &line["backfill_remaining_dates"]
            ),
            (
                &json!(d3),
                &json!(1_010),
                &json!(false),
                &json!(d3),
                &json!(0)
            ),
            "{line}"
        );
        assert_derived_from(&core, &oracle, table, 1_017, &d3, 1_010).await;
    }
    let versions = table_versions(&core).await;

    // 2. The lowest lane: blocks 1,005 to 1,009 are missing between the
    // lanes. Refused, nothing committed, the tables as they were.
    lane(0).await;
    let run = derive().await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{run:?}");
    assert_eq!(
        (
            &refused[0]["rule"],
            &refused[0]["source_table"],
            &refused[0]["table"]
        ),
        (&json!("blocks_gap"), &json!("blocks"), &Value::Null),
        "{run:?}"
    );
    let message = refused[0]["message"].as_str().unwrap();
    assert!(
        message.contains("blocks 1005 to 1009 are missing"),
        "{message}"
    );
    for table in TABLES {
        assert_eq!(run.table(table)["state"], "refused", "{run:?}");
    }
    assert!(run.of("date").is_empty(), "{run:?}");
    assert_eq!(table_versions(&core).await, versions, "no commit");
    for table in TABLES {
        assert_derived_from(&core, &oracle, table, 1_017, &d3, 1_010).await;
    }

    // 3. The lane between: no hole, and day 3 now starts at block 1,008.
    lane(1).await;
    assert_eq!(source_first_of(&lake, &d3).await, Some(1_008));
    let mut before = Vec::new();
    for table in TABLES {
        before.push(DerivedTable::open(&core, table).await);
    }
    let run = derive().await;
    assert_clean(&run);
    for (table, before) in TABLES.iter().zip(&before) {
        let table = *table;
        // The refill comes before the backfill below it.
        assert_eq!(
            run.steps(table),
            steps(&[("refill", &d3), ("backfill", &d2), ("backfill", &d1)]),
            "{run:?}"
        );
        let removed: BTreeSet<&str> = before
            .files_of(&d3)
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        let rows_removed = before.records_of(&d3);
        assert_eq!(
            rows_removed,
            oracle.rows_in(table, 1_010, 1_011).len() as u64,
            "{table}: day 3 held the rows of blocks 1,010 and 1,011"
        );
        let line = run.date_line(table, "refill", &d3);
        assert_date_line(
            line,
            &oracle,
            table,
            (1_008, 1_011),
            true,
            (removed.len() as u64, rows_removed),
            FILE_ROWS,
        );
        // Its commit replaces the date's files with `whole` files, as data
        // changes, and moves the `first` record down; the head and the low
        // date stay.
        let version = line["delta_version"].as_u64().unwrap();
        assert_eq!(version, before.version + 1, "{line}");
        let log = log_actions(&core, table).await;
        let actions = &log[&version];
        let removes = actions_of(actions, "remove");
        let paths: BTreeSet<&str> = removes
            .iter()
            .map(|remove| remove["path"].as_str().unwrap())
            .collect();
        assert_eq!(paths, removed, "{table}: the refill removes day 3's files");
        let adds = actions_of(actions, "add");
        assert_eq!(adds.len() as u64, line["files"].as_u64().unwrap());
        for action in removes.iter().chain(&adds) {
            assert_eq!(action["dataChange"], true, "{action}");
        }
        for add in &adds {
            assert_eq!(add["partitionValues"]["date"], json!(d3), "{add}");
            assert_eq!(add["tags"][KIND_TAG], "whole", "{add}");
            assert_eq!(add["tags"][DECODER_VERSION_TAG], "1", "{add}");
        }
        let info = actions_of(actions, "commitInfo")[0];
        assert_eq!(info["fireparq.derive.step"], "refill", "{info}");
        assert_eq!(info["operation"], "WRITE", "{info}");
        assert_eq!(
            info["operationParameters"]["predicate"],
            json!(format!("date = '{d3}'")),
            "{info}"
        );
        let records = progress_of_commit(actions, &format!("{table} v{version}")).unwrap();
        assert_eq!(
            records.expect_all(),
            (1, 1_017, d3.clone(), 1_008),
            "{actions:?}"
        );
        assert_eq!(
            log[&(version + 2)]
                .iter()
                .filter_map(|action| action.get("txn"))
                .find(|txn| txn["appId"] == FIRST_APP)
                .map(|txn| txn["version"].clone()),
            Some(json!(1_000)),
            "{table}: the backfill of day 1 records its first block"
        );
        assert_table_line(&run, &chain, table, 1_017, &d1);
        let read = assert_derived(&core, &oracle, table, 1_017, &d1).await;
        assert_rows(&read.rows().await, &oracle.rows(table), table);
        for date in [&d1, &d2, &d3, &d4] {
            assert!(
                kinds(&read, date).iter().all(|kind| kind == "whole"),
                "{table} {date}"
            );
        }
    }
    let versions = table_versions(&core).await;

    // 4. Sealed, the backfill is an ordinary lake: nothing is left to derive.
    let url = lake.url();
    let seal = output_of(
        fireparq(dir.path(), &["backfill", "seal", &url], &lake.env()),
        "fireparq backfill seal",
    )
    .await;
    assert!(
        seal.status.success(),
        "fireparq backfill seal: {}{}",
        String::from_utf8_lossy(&seal.stdout),
        String::from_utf8_lossy(&seal.stderr)
    );
    let run = derive().await;
    assert_clean(&run);
    assert!(run.of("date").is_empty(), "{run:?}");
    assert_eq!(table_versions(&core).await, versions);
    drop(server);
}
