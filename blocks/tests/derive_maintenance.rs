//! `fireparq derive` and `fireparq maintenance` on the same lakes and roots
//! (design §9, §10, the "Maintenance beside derive" and "Source" items of
//! §12, and F6 of its amendments). Both are the real binary, run with a
//! cleared environment; every raw lake is written by the real `fireparq
//! build` from the protobuf blocks of `common::derive::chain`, served by a
//! loopback Firehose.
//!
//! The source side, a raw lake the maintenance job compacts and vacuums:
//!
//! - between two derive runs on one output: nothing derived before is derived
//!   again, and the backfill reads the compacted files;
//! - under a head that lies inside a compacted file: the tail is appended and
//!   the date sealed, and no row of the head block is there twice;
//! - while a derive run that pinned the old files is held between its pin and
//!   its reads, by a [`Hold`] in front of the loopback S3 server that holds
//!   every request of the run to its output root (a round pins the source
//!   before it opens the output tables): the run reads each date whose files
//!   are gone once more after one refresh (`reads: 2`) and derives exactly
//!   the oracle;
//! - a table of `build`, without the property, is compacted as before.
//!
//! The derived side, maintenance on a derived root:
//!
//! - nothing is ever compacted, with `OPTIMIZE=0`, with the defaults, with
//!   `OPTIMIZE_DATES=all`, and on a copy whose files are tagged
//!   `fireparq.rowOrder = writer` (a copy without the property is compacted,
//!   and loses its tags);
//! - the documented VACUUMs (the daily lite one at 144 h, the weekly full one
//!   at 168 h) delete the files derive replaced only past their retention,
//!   never an active one, also when a checkpoint is written in between; a
//!   tombstone a checkpoint drops leaves its file to the weekly full VACUUM
//!   (what the 144 h prevent);
//! - the checkpoint and the log cleanup keep the four progress records and
//!   the add tags, and derive goes on from them;
//! - a lite VACUUM and a derive replace with `dataChange: true` (a rebuild
//!   under a later decoder) that race, made to by a [`Hold`] on one commit:
//!   a replace inside the VACUUM, before its `VACUUM START` or its `VACUUM
//!   END`, is a maintenance `conflict` and exit 0, and the next run vacuums;
//!   a VACUUM inside a replace is a derive commit retried on top of it and
//!   exit 0;
//! - maintenance rounds beside repeated derive runs (a rebuild under a later
//!   decoder over a growing source) lose no row, and a lost commit race on
//!   either side ends in exit 0;
//! - a run without `LAKE_TABLES` is a configuration error, and only a run with
//!   OPTIMIZE on reads `<root>/blocks`: a 404 there closes no date, a 403
//!   fails the run.
//!
//! After every scenario each derived table is read as a reader reads it
//! (`common::derive::read::DerivedTable`: a delta-rs snapshot and the Parquet
//! files it names) and compared, every row and every column, with the oracle
//! of `common::derive::oracle`, which calls nothing of `fireparq_derive`; its
//! key is unique and in the documented order, and its four progress records
//! (decoder version, head, low date and the first block the low date was
//! derived from) are the ones the scenario leads to.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use common::derive::oracle::key_of;
use common::derive::read::{actions_of, log_actions, KIND_TAG, ROW_ORDER_TAG};
use common::derive::run::TIMEOUT;
use common::derive::{
    assert_rows, build, derive_core, maintenance, spawn_derive_core, Bucket, Build, DerivedTable,
    Oracle, ProtoChain, Root, Rows, Run, Scratch, SmallLake, ERC20, NATIVE, TABLES,
};
use common::JobRun;
use serde_json::{json, Value};

/// The chain of every scenario: four blocks a day from block 1,000 at
/// 2026-09-20 00:00 UTC, so day `n` holds blocks `1_000 + 4 (n - 1)` to
/// `1_003 + 4 (n - 1)`.
fn chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", FIRST, 4)
}

const FIRST: u64 = 1_000;

/// The source tables the two derived tables read.
const READ_TABLES: [&str; 4] = ["blocks", "transactions", "logs", "calls"];

/// What a derived table's `table` line says about OPTIMIZE.
const OPTIMIZE_SKIPPED: &str = "the table property fireparq.maintenance.optimize is false: only \
                                the table's own writer adds or removes its data files";

/// The derived root's daily maintenance as `docs/derived-tables.md`
/// ("Maintenance on a derived root") and `deploy/examples/derive-cronjob.yaml`
/// prescribe it: a lite VACUUM at 144 h (the tables' 7 days less the daily
/// interval, F6), the checkpoint and the log cleanup.
const DAILY: &[(&str, &str)] = &[("OPTIMIZE", "0"), ("VACUUM_RETENTION_HOURS", "144")];

/// The derived root's weekly full VACUUM: 168 h in its own environment,
/// which overrides the shared 144.
const WEEKLY: &[(&str, &str)] = &[
    ("OPTIMIZE", "0"),
    ("FULL_VACUUM", "1"),
    ("VACUUM_RETENTION_HOURS", "168"),
];

/// A run that only checkpoints and cleans up the log, as derive's own
/// checkpoint after its hundredth commit does between two daily runs.
const CHECKPOINT_ONLY: &[(&str, &str)] = &[("OPTIMIZE", "0"), ("VACUUM", "0")];

/// A lite VACUUM to which every tombstone has expired: what the races need,
/// whose tombstones are seconds old.
const AT_ONCE: &[(&str, &str)] = &[("OPTIMIZE", "0"), ("VACUUM_RETENTION_HOURS", "0")];

/// The keys of the maintenance job's `table` line for a table without the
/// property, as they were before the property existed
/// (`maintenance/tests/compaction.rs`).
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

/// Writes or grows the lake of `dir` with the chain's blocks `numbers`
/// through the real `fireparq build`, one part per block and table.
async fn grow(dir: &Scratch, chain: &ProtoChain, numbers: RangeInclusive<u64>) {
    let how = Build::default().starting_at(FIRST);
    build(&dir.lake(), dir.path(), &chain.blocks(numbers), &how).await;
}

/// The oracle of the chain's blocks from the first to `last`.
fn oracle(chain: &ProtoChain, last: u64) -> Oracle {
    Oracle::new(&chain.blocks(FIRST..=last))
}

/// The first block of `date`: every lake here starts at block 1,000 and
/// holds every block up to its frontier, so this is the `first` record of a
/// table whose low date `date` is.
#[track_caller]
fn first_of(oracle: &Oracle, date: &str) -> i64 {
    let (first, _) = oracle
        .blocks_of(date)
        .unwrap_or_else(|| panic!("the oracle has no block of {date}"));
    first as i64
}

/// `(kind, date)` pairs, as [`Run::steps`] gives them.
fn want(steps: &[(&str, &str)]) -> Vec<(String, String)> {
    steps
        .iter()
        .map(|(kind, date)| ((*kind).to_owned(), (*date).to_owned()))
        .collect()
}

/// Asserts what every successful derive run here leaves: exit 0, a `done`
/// line, no refusal, conflict, failed date or inconsistency, both tables
/// `ok` with no refill pending, and no date line of a commit that took more
/// than one attempt or was recovered from the log.
#[track_caller]
fn assert_clean(run: &Run) {
    assert_clean_but_retries(run);
    for table in TABLES {
        for line in run.dates(table) {
            assert_eq!(line["attempts"], 1, "{line}");
        }
    }
}

/// [`assert_clean`], allowing a commit that lost its version to another
/// writer and landed on top of it (`attempts` above 1).
#[track_caller]
fn assert_clean_but_retries(run: &Run) {
    run.assert_ok();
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
        assert!(run.of(event).is_empty(), "{event}: {run:?}");
    }
    for table in TABLES {
        let line = run.table(table);
        assert_eq!(line["state"], "ok", "{run:?}");
        assert_eq!(line["refill_pending"], false, "{line}");
        assert_eq!(line["backfill_blocked"], Value::Null, "{line}");
        for date in run.dates(table) {
            assert_eq!(date["recovered"], false, "{date}");
        }
    }
    let done = run.done();
    for list in ["failed", "skipped", "conflicts", "refused"] {
        assert_eq!(done[list], json!([]), "{list}: {done}");
    }
}

/// Asserts that each `table` line of `run` says what its table holds after
/// the run, as a reader finds it in `root`: the four progress records.
async fn assert_table_lines(run: &Run, root: &Root) {
    for table in TABLES {
        let line = run.table(table);
        let (version, head, low, first) =
            DerivedTable::open(root, table).await.progress.expect_all();
        assert_eq!(line["version"], version, "{line}");
        assert_eq!(line["head"], head, "{line}");
        assert_eq!(line["low"], low.as_str(), "{line}");
        assert_eq!(line["first"], first, "{line}");
    }
}

/// The `date` line of one step, checked against the oracle: its blocks, the
/// rows, candidates and rejects of those blocks, `data_change` (false for a
/// seal only) and one attempt.
#[track_caller]
fn step_line<'a>(
    run: &'a Run,
    oracle: &Oracle,
    table: &str,
    kind: &str,
    date: &str,
    (lo, hi): (u64, u64),
) -> &'a Value {
    let line = run.date_line(table, kind, date);
    assert_eq!(line["blocks"], json!([lo, hi]), "{line}");
    let counts = oracle.counts(table, lo, hi);
    assert_eq!(line["rows"], json!(counts.rows), "{line}");
    assert_eq!(line["candidates"], json!(counts.candidates), "{line}");
    assert_eq!(line["rejected"], counts.rejected_json(), "{line}");
    assert_eq!(line["data_change"], json!(kind != "seal"), "{line}");
    assert_eq!(line["attempts"], 1, "{line}");
    if kind == "seal" {
        assert_eq!(line["rows_removed"], line["rows"], "a pure rewrite: {line}");
    }
    line
}

/// The rows `table` must hold derived up to `head` from the date `low` on.
fn expected(oracle: &Oracle, table: &str, head: u64, low: &str) -> Rows {
    oracle.rows(table).filter(|row| {
        row["date"].as_str().unwrap() >= low && row["block_num"].as_u64().unwrap() <= head
    })
}

/// Asserts that the key of `table` strictly increases from row to row: no
/// row twice, and the documented order (dates, then blocks, then the
/// source's order within a block).
#[track_caller]
fn assert_key_order(rows: &Rows, table: &str) {
    let keys: Vec<Vec<u64>> = rows
        .keys(key_of(table))
        .into_iter()
        .map(|key| key.iter().map(|cell| cell.as_u64().unwrap()).collect())
        .collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{table}: the key {:?} is followed by {:?}",
            pair[0],
            pair[1]
        );
    }
}

/// Asserts that both derived tables of `core` hold the four progress records
/// of decoder version 1 at `head` from the date `low` on, derived from its
/// first block, and every row and column the oracle derives up to `head`
/// from `low` on, in order, each once; and that each date's `numRecords` add
/// up to its rows. Returns the tables.
async fn assert_rows_derived(
    core: &Root,
    oracle: &Oracle,
    head: u64,
    low: &str,
) -> Vec<DerivedTable> {
    let mut tables = Vec::new();
    for table in TABLES {
        let read = DerivedTable::open(core, table).await;
        assert_eq!(
            read.progress.expect_all(),
            (1, head as i64, low.to_owned(), first_of(oracle, low)),
            "{table}"
        );
        let rows = read.rows().await;
        assert_rows(&rows, &expected(oracle, table, head, low), table);
        assert_key_order(&rows, table);
        for date in read.dates() {
            assert!(date.as_str() >= low, "{table}: a file below the low date");
            let rows_of_date = rows.of_date(&date).len() as u64;
            assert_eq!(read.records_of(&date), rows_of_date, "{table} {date}");
        }
        tables.push(read);
    }
    tables
}

/// [`assert_rows_derived`], and every file carries derive's tags (decoder
/// version 1) and never the row-order tag of a compaction, and each closed
/// date below the head's is one sealed (`whole`) piece or more.
async fn assert_derived(core: &Root, oracle: &Oracle, head: u64, low: &str) {
    let head_date = oracle.date_of(head);
    for read in assert_rows_derived(core, oracle, head, low).await {
        let table = &read.name;
        for file in &read.files {
            assert_eq!(file.decoder_version, Some(1), "{table}: {file:?}");
            assert!(
                matches!(file.kind.as_deref(), Some("whole" | "append")),
                "{table}: {file:?}"
            );
            assert!(!file.tags.contains_key(ROW_ORDER_TAG), "{table}: {file:?}");
            assert!(!file.name().starts_with("part-v1-"), "{table}: {file:?}");
            if file.date < head_date {
                assert_eq!(file.kind.as_deref(), Some("whole"), "sealed: {file:?}");
            }
        }
    }
}

/// The active file paths of `table`, by date.
async fn active_files(root: &Root, table: &str) -> BTreeMap<String, Vec<String>> {
    let read = DerivedTable::open(root, table).await;
    let mut files: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for file in &read.files {
        files
            .entry(file.date.clone())
            .or_default()
            .push(file.path.clone());
    }
    files
}

/// The active file paths of `table`, relative to the table.
async fn active(root: &Root, table: &str) -> BTreeSet<String> {
    active_files(root, table)
        .await
        .into_values()
        .flatten()
        .collect()
}

/// The Parquet files below a local table's directory, outside its log,
/// relative to the table: whatever the log says.
fn parquet_on_disk(table_dir: &Path) -> BTreeSet<String> {
    fn walk(dir: &Path, base: &Path, found: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().unwrap() != "_delta_log" {
                    walk(&path, base, found);
                }
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                let relative = path.strip_prefix(base).unwrap();
                found.insert(relative.to_str().unwrap().to_owned());
            }
        }
    }
    let mut found = BTreeSet::new();
    walk(table_dir, table_dir, &mut found);
    found
}

/// Every table of the lake of `build` at `lake`.
fn raw_tables(lake: &Root) -> Vec<String> {
    common::delta_tables(lake.dir())
}

/// The real maintenance job on a lake of `build` whose newest date is
/// `open`, as its CronJobs run: one run compacts every closed date
/// (`VACUUM=0`), the next deletes what the compaction replaced (`OPTIMIZE=0`,
/// retention 0). Asserts that every table, none of which has the property
/// `fireparq.maintenance.optimize`, is compacted as before the property
/// existed: the regular line, each closed date of several files compacted
/// into one file tagged `fireparq.rowOrder = writer` and holding the same
/// rows in the same order, nothing else changed, and the replaced parts
/// deleted. Returns the compacted dates of each table.
async fn compact_source(lake: &Root, open: &str) -> BTreeMap<String, Vec<String>> {
    let tables = raw_tables(lake);
    let names: Vec<&str> = tables.iter().map(String::as_str).collect();
    let mut before = BTreeMap::new();
    for table in &tables {
        let read = DerivedTable::open(lake, table).await;
        assert_eq!(read.property("fireparq.maintenance.optimize"), None);
        let rows = read.rows().await;
        before.insert(table.clone(), (active_files(lake, table).await, rows));
    }

    let job = maintenance(lake, &names, &[("VACUUM", "0")]).await;
    job.assert_clean();
    assert_eq!(job.lines[0]["optimize"], true, "{job:?}");
    let mut compacted = BTreeMap::new();
    for table in &tables {
        let line = job.table(table);
        let keys: Vec<&str> = line
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, TABLE_KEYS, "{line}");
        assert_eq!(line["open_date"], open, "{line}");
        assert_eq!(line["vacuum"]["mode"], "off", "{line}");
        let (files, rows) = &before[table];
        let due: Vec<String> = files
            .iter()
            .filter(|(date, paths)| date.as_str() < open && paths.len() > 1)
            .map(|(date, _)| date.clone())
            .collect();
        let mut dates: Vec<String> = Vec::new();
        for entry in line["compacted"].as_array().unwrap() {
            let date = entry["date"].as_str().unwrap().to_owned();
            assert_eq!(
                entry["files_removed"],
                json!(files[&date].len()),
                "{table}: {entry}"
            );
            assert_eq!(entry["files_added"], 1, "{table}: {entry}");
            dates.push(date);
        }
        dates.sort();
        assert_eq!(dates, due, "{table}: the closed dates of several parts");

        let after = DerivedTable::open(lake, table).await;
        assert_rows(&after.rows().await, rows, &format!("{table} compacted"));
        for (date, paths) in files {
            let now = after.files_of(date);
            if due.contains(date) {
                assert_eq!(now.len(), 1, "{table} {date}: {now:?}");
                assert_eq!(
                    now[0].tags.get(ROW_ORDER_TAG),
                    Some(&Some("writer".to_owned())),
                    "{table} {date}: {now:?}"
                );
                assert!(!now[0].name().starts_with("part-v1-"), "{now:?}");
            } else {
                let now: Vec<&String> = now.iter().map(|file| &file.path).collect();
                assert_eq!(now, paths.iter().collect::<Vec<_>>(), "{table} {date}");
            }
        }
        compacted.insert(table.clone(), dates);
    }

    let vacuum = maintenance(
        lake,
        &names,
        &[("OPTIMIZE", "0"), ("VACUUM_RETENTION_HOURS", "0")],
    )
    .await;
    vacuum.assert_clean();
    for table in &tables {
        let line = vacuum.table(table);
        let replaced: usize = compacted[table]
            .iter()
            .map(|date| before[table].0[date].len())
            .sum();
        assert_eq!(line["vacuum"]["files_deleted"], json!(replaced), "{line}");
        assert_eq!(line["compacted"], json!([]), "{line}");
        // Only the active files are left in storage.
        let active = active(lake, table).await;
        assert_eq!(parquet_on_disk(&lake.table_dir(table)), active, "{table}");
    }
    compacted
}

/// Asserts that the source's tables derive reads had every closed date
/// below `open` compacted.
#[track_caller]
fn assert_compacted(compacted: &BTreeMap<String, Vec<String>>, closed: &[String]) {
    for table in READ_TABLES {
        assert_eq!(compacted[table], closed, "{table}");
    }
}

/// A run that derives two dates whole, compacted and vacuumed in the source
/// between it and the next run, which follows the grown source: nothing
/// derived before is derived again, and the date left for the backfill is
/// derived from the compacted files.
#[tokio::test]
async fn a_source_compacted_between_two_runs_is_derived_on_without_deriving_anything_twice() {
    let dir = Scratch::new();
    let chain = chain();
    let day = |n: u64| chain.day(n);
    let oracle = oracle(&chain, 1_017);

    // Days 1 and 2, and the first half of day 3.
    grow(&dir, &chain, 1_000..=1_009).await;
    let first = derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--max-dates", "1"],
        &[],
    )
    .await;
    assert_clean(&first);
    for table in TABLES {
        assert_eq!(
            first.steps(table),
            want(&[("start", &day(3)), ("backfill", &day(2))])
        );
        step_line(&first, &oracle, table, "start", &day(3), (1_008, 1_009));
        step_line(&first, &oracle, table, "backfill", &day(2), (1_004, 1_007));
    }
    assert_derived(&dir.core(), &oracle, 1_009, &day(2)).await;
    assert_table_lines(&first, &dir.core()).await;
    let mut derived_before = BTreeMap::new();
    for table in TABLES {
        derived_before.insert(table, active_files(&dir.core(), table).await);
    }

    // The source's CronJobs: days 1 and 2 are closed, day 3 is open.
    let compacted = compact_source(&dir.lake(), &day(3)).await;
    assert_compacted(&compacted, &[day(1), day(2)]);

    // The source goes on to day 5.
    grow(&dir, &chain, 1_010..=1_017).await;
    let second = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&second);
    for table in TABLES {
        assert_eq!(
            second.steps(table),
            want(&[
                ("append", &day(3)),
                ("whole", &day(4)),
                ("whole", &day(5)),
                ("seal", &day(3)),
                ("backfill", &day(1)),
            ]),
            "{second:?}"
        );
        step_line(&second, &oracle, table, "append", &day(3), (1_010, 1_011));
        step_line(&second, &oracle, table, "whole", &day(4), (1_012, 1_015));
        step_line(&second, &oracle, table, "whole", &day(5), (1_016, 1_017));
        let seal = step_line(&second, &oracle, table, "seal", &day(3), (1_008, 1_011));
        assert_eq!(seal["files_removed"], 2, "{seal}");
        // From the compacted files of day 1, the only ones left.
        let backfill = step_line(&second, &oracle, table, "backfill", &day(1), (1_000, 1_003));
        assert_eq!(backfill["files_removed"], 0, "{backfill}");
        for line in second.dates(table) {
            assert_eq!(line["reads"], 1, "{line}");
        }
    }
    assert_derived(&dir.core(), &oracle, 1_017, &day(1)).await;
    assert_table_lines(&second, &dir.core()).await;
    // Day 2, derived before its source was compacted, is the same files.
    for table in TABLES {
        let now = active_files(&dir.core(), table).await;
        assert_eq!(now[&day(2)], derived_before[table][&day(2)], "{table}");
    }

    // And nothing is left to do.
    let versions = [
        DerivedTable::open(&dir.core(), ERC20).await.version,
        DerivedTable::open(&dir.core(), NATIVE).await.version,
    ];
    let third = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&third);
    assert!(third.of("date").is_empty(), "{third:?}");
    assert_eq!(
        versions,
        [
            DerivedTable::open(&dir.core(), ERC20).await.version,
            DerivedTable::open(&dir.core(), NATIVE).await.version,
        ]
    );
}

/// A head in the middle of a date, which then closes and is compacted in
/// the source into one file per table holding blocks below and above the
/// head: the next run appends the tail from that file, then seals the date
/// from it, and no row of the head block or the one after is there twice.
#[tokio::test]
async fn a_head_inside_a_compacted_source_file_gets_its_tail_then_a_seal_and_no_row_twice() {
    let dir = Scratch::new();
    let chain = chain();
    let day = |n: u64| chain.day(n);
    let oracle = oracle(&chain, 1_013);

    grow(&dir, &chain, 1_000..=1_009).await;
    let first = derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--max-dates", "0"],
        &[],
    )
    .await;
    assert_clean(&first);
    for table in TABLES {
        assert_eq!(first.steps(table), want(&[("start", &day(3))]));
    }
    assert_derived(&dir.core(), &oracle, 1_009, &day(3)).await;
    assert_table_lines(&first, &dir.core()).await;

    // Day 3 closes, and the source's CronJobs compact it with days 1 and 2.
    grow(&dir, &chain, 1_010..=1_013).await;
    let compacted = compact_source(&dir.lake(), &day(4)).await;
    assert_compacted(&compacted, &[day(1), day(2), day(3)]);
    // The head, block 1,009, is inside the one file of day 3 of every table
    // derive reads.
    for table in READ_TABLES {
        let read = DerivedTable::open(&dir.lake(), table).await;
        let files = read.files_of(&day(3));
        assert_eq!(files.len(), 1, "{table}: {files:?}");
        assert_eq!(files[0].blocks(), (1_008, 1_011), "{table}");
    }

    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            want(&[
                ("append", &day(3)),
                ("whole", &day(4)),
                ("seal", &day(3)),
                ("backfill", &day(2)),
                ("backfill", &day(1)),
            ]),
            "{run:?}"
        );
        let tail = step_line(&run, &oracle, table, "append", &day(3), (1_010, 1_011));
        assert_eq!(tail["files_removed"], 0, "{tail}");
        step_line(&run, &oracle, table, "whole", &day(4), (1_012, 1_013));
        let seal = step_line(&run, &oracle, table, "seal", &day(3), (1_008, 1_011));
        assert_eq!(seal["files_removed"], 2, "the start and the tail: {seal}");
        step_line(&run, &oracle, table, "backfill", &day(2), (1_004, 1_007));
        step_line(&run, &oracle, table, "backfill", &day(1), (1_000, 1_003));
    }
    assert_derived(&dir.core(), &oracle, 1_013, &day(1)).await;
    assert_table_lines(&run, &dir.core()).await;
    for table in TABLES {
        let read = DerivedTable::open(&dir.core(), table).await;
        let rows = read.rows().await;
        assert_rows(
            &rows.in_blocks(1_009, 1_010),
            &oracle.rows_in(table, 1_009, 1_010),
            &format!("{table}: the head block and the next"),
        );
        let files = read.files_of(&day(3));
        assert_eq!(files.len(), 1, "{table}: {files:?}");
        assert_eq!(files[0].kind.as_deref(), Some("whole"), "{files:?}");
        assert_eq!(files[0].blocks(), (1_008, 1_011), "{files:?}");
    }
}

/// A loopback HTTPS proxy in front of the S3 server that holds chosen
/// requests until the test lets them through: the gate of the scenarios that
/// need two processes to interleave in one order.
///
/// It ends each client's TLS with the server's own certificate (the child
/// trusts its CA through `SSL_CERT_FILE`), reads every HTTP/1.1 request
/// whole (its head, then its `Content-Length` body: the clients here send no
/// other kind, and [`Hold::assert_sound`] fails a test that met one), and
/// sends it to the server over a TLS connection of its own, one per client
/// connection; the answers flow back as they come. While a rule is armed
/// ([`Hold::arm`]), every request it matches waits before it is sent, until
/// [`Hold::release`]; [`Hold::held`] returns the first such request line
/// once it waits. No sleep synchronizes anything.
struct Hold {
    endpoint: String,
    shared: Arc<Mutex<Holding>>,
    held: tokio::sync::mpsc::UnboundedReceiver<String>,
    released: tokio::sync::watch::Sender<u64>,
    task: tokio::task::JoinHandle<()>,
}

/// What a [`Hold`] and its connections share.
#[derive(Default)]
struct Holding {
    /// The method (any when none) and the start of the path (`/<bucket>/<key>`,
    /// without the query) of the requests to hold.
    rule: Option<(Option<&'static str>, String)>,
    /// How often the hold was released: a held request waits for the next.
    releases: u64,
    /// Requests the hold could not pass on as they came.
    errors: Vec<String>,
}

/// One HTTP/1.1 request as a client sent it.
struct Request {
    line: String,
    method: String,
    path: String,
    bytes: Vec<u8>,
}

impl Hold {
    /// A proxy for `server`, whose certificate and key `s3::Server::start`
    /// wrote to `tls`.
    async fn start(server: &s3::Server, tls: &Path) -> Self {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let chain = CertificateDer::pem_file_iter(tls.join("leaf.pem"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_file(tls.join("leaf.key")).unwrap();
        let mut accepting = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
        accepting.alpn_protocols = vec![b"http/1.1".to_vec()];
        let mut roots = rustls::RootCertStore::empty();
        for certificate in CertificateDer::pem_file_iter(&server.ca_file).unwrap() {
            roots.add(certificate.unwrap()).unwrap();
        }
        let mut connecting = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        connecting.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(accepting));
        let connector = tokio_rustls::TlsConnector::from(Arc::new(connecting));

        let upstream = server
            .endpoint
            .strip_prefix("https://")
            .expect("an https endpoint")
            .to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let shared = Arc::new(Mutex::new(Holding::default()));
        let (holding, held) = tokio::sync::mpsc::unbounded_channel();
        let (released, waiting) = tokio::sync::watch::channel(0);
        let task = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    tokio::spawn(relay(
                        client,
                        upstream.clone(),
                        (acceptor.clone(), connector.clone()),
                        Arc::clone(&shared),
                        holding.clone(),
                        waiting.clone(),
                    ));
                }
            }
        });
        Self {
            endpoint,
            shared,
            held,
            released,
            task,
        }
    }

    /// Holds every later request with `method` (any when none) whose path
    /// (`/<bucket>/<key>`, without the query) starts with `path`.
    fn arm(&self, method: Option<&'static str>, path: &str) {
        self.shared.lock().unwrap().rule = Some((method, path.to_owned()));
    }

    /// Waits until a request is held and returns its request line; panics
    /// after [`TIMEOUT`].
    async fn held(&mut self) -> String {
        tokio::time::timeout(TIMEOUT, self.held.recv())
            .await
            .expect("no request reached the hold")
            .expect("the hold stopped")
    }

    /// Lets every held request through, and holds no more.
    fn release(&self) {
        let mut shared = self.shared.lock().unwrap();
        shared.rule = None;
        shared.releases += 1;
        self.released.send_replace(shared.releases);
    }

    /// Asserts that every request was passed on as it came.
    #[track_caller]
    fn assert_sound(&self) {
        let shared = self.shared.lock().unwrap();
        assert_eq!(shared.errors, Vec::<String>::new());
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.release();
        self.task.abort();
    }
}

/// One client connection through the [`Hold`].
async fn relay(
    client: tokio::net::TcpStream,
    upstream: String,
    (acceptor, connector): (tokio_rustls::TlsAcceptor, tokio_rustls::TlsConnector),
    shared: Arc<Mutex<Holding>>,
    holding: tokio::sync::mpsc::UnboundedSender<String>,
    mut released: tokio::sync::watch::Receiver<u64>,
) {
    use tokio::io::AsyncWriteExt;
    let Ok(client) = acceptor.accept(client).await else {
        return;
    };
    let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else {
        return;
    };
    let name = rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap();
    let Ok(server) = connector.connect(name, server).await else {
        return;
    };
    let (mut from_client, mut to_client) = tokio::io::split(client);
    let (mut from_server, mut to_server) = tokio::io::split(server);
    let back = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
        let _ = to_client.shutdown().await;
    });
    let mut buffer = Vec::new();
    loop {
        let request = match next_request(&mut from_client, &mut buffer).await {
            Ok(Some(request)) => request,
            Ok(None) => break,
            Err(error) => {
                shared.lock().unwrap().errors.push(error);
                break;
            }
        };
        let wait = {
            let shared = shared.lock().unwrap();
            match &shared.rule {
                Some((method, path))
                    if method.is_none_or(|method| method == request.method)
                        && request.path.starts_with(path.as_str()) =>
                {
                    Some(shared.releases)
                }
                _ => None,
            }
        };
        if let Some(releases) = wait {
            let _ = holding.send(request.line.clone());
            let _ = released.wait_for(|now| *now > releases).await;
        }
        if to_server.write_all(&request.bytes).await.is_err() {
            break;
        }
    }
    let _ = to_server.shutdown().await;
    let _ = back.await;
}

/// The next whole request of a client connection: none when the client
/// closed it; an error for a request this proxy cannot pass on whole.
async fn next_request(
    from: &mut (impl tokio::io::AsyncRead + Unpin),
    buffer: &mut Vec<u8>,
) -> Result<Option<Request>, String> {
    use tokio::io::AsyncReadExt;
    let mut chunk = vec![0; 64 * 1024];
    let head = loop {
        if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        match from.read(&mut chunk).await {
            Ok(0) | Err(_) => return Ok(None),
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    };
    let text = String::from_utf8_lossy(&buffer[..head]).into_owned();
    let line = text.lines().next().unwrap_or_default().to_owned();
    let mut words = line.split(' ');
    let method = words.next().unwrap_or_default().to_owned();
    let target = words.next().unwrap_or_default();
    let path = target.split('?').next().unwrap_or_default().to_owned();
    let mut length = 0;
    for header in text.lines().skip(1) {
        let Some((name, value)) = header.split_once(':') else {
            continue;
        };
        match name.trim().to_ascii_lowercase().as_str() {
            "content-length" => {
                length = value
                    .trim()
                    .parse()
                    .map_err(|_| format!("{line}: {header}"))?;
            }
            "transfer-encoding" | "expect" => {
                return Err(format!("{line}: {header}: only whole requests pass"));
            }
            _ => {}
        }
    }
    while buffer.len() < head + length {
        match from.read(&mut chunk).await {
            Ok(0) | Err(_) => return Ok(None),
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    }
    let bytes = buffer.drain(..head + length).collect();
    Ok(Some(Request {
        line,
        method,
        path,
        bytes,
    }))
}

/// The loopback S3 server, in `dir` (its certificate in `<dir>/tls`).
async fn s3_server(dir: &Scratch) -> s3::Server {
    let latency = s3::Latency {
        base_ms: 0,
        slow_every: 0,
        slow_ms: 0,
    };
    s3::Server::start(&dir.path().join("tls"), "derive", latency)
        .await
        .unwrap()
}

/// Design §3.11 through the process: a run pins the source, the source's
/// closed dates are then compacted and their old files vacuumed, and only
/// then does the run read them. Each date it reads with that pin finds a file
/// gone, refreshes the tables it reads once and reads the date again from the
/// compacted files (`reads: 2`), and the tables hold exactly the oracle's
/// rows.
///
/// The run is held between its pin and its reads by the [`Hold`] in front of
/// its output root (a bucket of the loopback S3 server), armed on every
/// request to the bucket: a round pins the source before it opens its output
/// tables, and the source is a local lake, so the run's first request to the
/// bucket comes after its pin and before any read of a source date.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_vacuum_under_a_pinned_run_is_answered_by_one_refresh_and_a_second_read() {
    let dir = Scratch::new();
    let chain = chain();
    let day = |n: u64| chain.day(n);
    let oracle = oracle(&chain, 1_013);
    // Days 1 to 3 closed, day 4 open.
    grow(&dir, &chain, 1_000..=1_013).await;

    let server = s3_server(&dir).await;
    let mut hold = Hold::start(&server, &dir.path().join("tls")).await;
    let core = Root::s3(
        &Bucket::new("derive", &hold.endpoint, &server.ca_file),
        "core",
    );
    let reader = Root::s3(
        &Bucket::new("derive", &server.endpoint, &server.ca_file),
        "core",
    );
    hold.arm(None, "/derive");
    let running = spawn_derive_core(dir.path(), &dir.lake(), &core, &[], &[]);
    let first = hold.held().await;
    assert!(first.starts_with("GET /derive"), "{first}");
    // Held at its first request, after its pin: nothing has reached the
    // bucket and no date was derived.
    let log = server.log();
    assert!(
        log.is_empty(),
        "{:?}",
        log.iter()
            .map(|entry| format!("{} {}", entry.method, entry.key))
            .collect::<Vec<_>>()
    );
    let mut running = running;
    let start = running
        .wait_for(TIMEOUT, |line| line["event"] == "start")
        .await;
    assert!(start.is_some(), "no start line");
    let printed = running.lines();
    assert_eq!(printed.len(), 1, "{printed:?}");
    assert_eq!(printed[0]["event"], "start", "{printed:?}");

    // The source's CronJobs, under the pin.
    let compacted = compact_source(&dir.lake(), &day(4)).await;
    assert_compacted(&compacted, &[day(1), day(2), day(3)]);

    hold.release();
    let run = running.wait().await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            want(&[
                ("start", &day(4)),
                ("backfill", &day(3)),
                ("backfill", &day(2)),
                ("backfill", &day(1)),
            ]),
            "{run:?}"
        );
        // Day 4 is open: the compaction left it alone.
        let start = step_line(&run, &oracle, table, "start", &day(4), (1_012, 1_013));
        assert_eq!(start["reads"], 1, "{start}");
        // The first backfill batch (two dates, `--concurrency 2`) was read
        // with the first round's pin: their files were gone.
        for (n, blocks) in [(3, (1_008, 1_011)), (2, (1_004, 1_007))] {
            let line = step_line(&run, &oracle, table, "backfill", &day(n), blocks);
            assert_eq!(line["reads"], 2, "{line}");
        }
        // The second round pinned the compacted source.
        let last = step_line(&run, &oracle, table, "backfill", &day(1), (1_000, 1_003));
        assert_eq!(last["reads"], 1, "{last}");
    }
    assert_derived(&reader, &oracle, 1_013, &day(1)).await;
    assert_table_lines(&run, &reader).await;
    hold.assert_sound();
}

/// A derived root (the local core of `dir`) whose dates are several files
/// each, derived from days 1 and 2 and half of day 3 with `--file-rows 1`
/// (a file per block): what a compaction would merge.
async fn derived_in_small_files(dir: &Scratch, chain: &ProtoChain, oracle: &Oracle) {
    grow(dir, chain, 1_000..=1_009).await;
    let run = derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--file-rows", "1"],
        &[],
    )
    .await;
    assert_clean(&run);
    assert_derived(&dir.core(), oracle, 1_009, &chain.day(1)).await;
    for table in TABLES {
        let files = active_files(&dir.core(), table).await;
        let counts: Vec<usize> = files.values().map(Vec::len).collect();
        assert_eq!(counts, [4, 4, 2], "{table}: {files:?}");
    }
}

/// The `table` line of a derived table after a run that compacts nothing,
/// without what changes from run to run.
#[track_caller]
fn assert_left_alone(job: &JobRun, table: &str) -> Value {
    let line = job.table(table);
    assert_eq!(line["optimize_skipped"], OPTIMIZE_SKIPPED, "{line}");
    assert_eq!(line["dates_to_compact"], json!([]), "{line}");
    assert_eq!(line["compacted"], json!([]), "{line}");
    assert_eq!(line["errors"], json!([]), "{line}");
    assert_eq!(line["conflicts"], json!([]), "{line}");
    assert_eq!(line["checkpoint_version"], line["version_after"], "{line}");
    let mut line = line.clone();
    for key in [
        "seconds",
        "version_before",
        "version_after",
        "checkpoint_version",
    ] {
        line.as_object_mut().unwrap().remove(key);
    }
    line
}

/// Asserts the `vacuum` field of a maintenance `table` line: a VACUUM of
/// `mode` at `hours` that deleted `deleted` files.
#[track_caller]
fn assert_vacuum(line: &Value, mode: &str, hours: u64, deleted: usize) {
    let vacuum = &line["vacuum"];
    assert_eq!(vacuum["mode"], mode, "{line}");
    assert_eq!(vacuum["retention_hours"], hours, "{line}");
    assert_eq!(vacuum["files_deleted"], deleted, "{line}");
}

/// The property makes every setting the same run on a derived root: with
/// `OPTIMIZE=0` (the documented setting), with the defaults (which read
/// `<root>/blocks` and find none) and with `OPTIMIZE_DATES=all`, no date is
/// planned, no add and no remove is committed, the line says why, and the
/// tables are what derive left. Derive goes on after the three runs.
#[tokio::test]
async fn maintenance_never_compacts_a_derived_root_with_optimize_off_its_defaults_or_all_dates() {
    let dir = Scratch::new();
    let chain = chain();
    let oracle = oracle(&chain, 1_013);
    derived_in_small_files(&dir, &chain, &oracle).await;
    let core = dir.core();
    let mut before = BTreeMap::new();
    for table in TABLES {
        let read = DerivedTable::open(&core, table).await;
        before.insert(table, (read.version, active_files(&core, table).await));
    }

    let runs: [&[(&str, &str)]; 3] = [
        &[("OPTIMIZE", "0")],
        &[],
        &[("OPTIMIZE", "1"), ("OPTIMIZE_DATES", "all")],
    ];
    let mut lines: Vec<Value> = Vec::new();
    for settings in runs {
        let job = maintenance(&core, &TABLES, settings).await;
        job.assert_clean();
        assert_eq!(
            job.lines[0]["optimize"],
            json!(settings != [("OPTIMIZE", "0")]),
            "{job:?}"
        );
        for table in TABLES {
            let line = assert_left_alone(&job, table);
            assert_eq!(line["open_date"], Value::Null, "{line}");
            assert_eq!(line["vacuum"]["mode"], "lite", "{line}");
            assert_eq!(line["vacuum"]["files_deleted"], 0, "{line}");
            lines.push(line);
            // Whatever the job committed holds no add and no remove.
            let (version, files) = &before[table];
            for (at, actions) in log_actions(&core, table).await {
                if at > *version {
                    assert!(actions_of(&actions, "add").is_empty(), "{actions:?}");
                    assert!(actions_of(&actions, "remove").is_empty(), "{actions:?}");
                }
            }
            assert_eq!(&active_files(&core, table).await, files, "{table}");
        }
        assert_derived(&core, &oracle, 1_009, &chain.day(1)).await;
    }
    // The three runs are one run, table by table.
    for table in 0..2 {
        assert_eq!(lines[table], lines[2 + table]);
        assert_eq!(lines[table], lines[4 + table]);
    }

    grow(&dir, &chain, 1_010..=1_013).await;
    let run = derive_core(dir.path(), &dir.lake(), &core, &["--file-rows", "1"], &[]).await;
    assert_clean(&run);
    assert_derived(&core, &oracle, 1_013, &chain.day(1)).await;
    assert_table_lines(&run, &core).await;
}

/// `src` copied to `dst`, a directory tree.
fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let path = entry.unwrap().path();
        let to = dst.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_tree(&path, &to);
        } else {
            std::fs::copy(&path, &to).unwrap();
        }
    }
}

/// Rewrites every action of every JSON commit of a local table with `edit`.
fn edit_log(table_dir: &Path, edit: impl Fn(&mut Value)) {
    for entry in std::fs::read_dir(table_dir.join("_delta_log")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let mut text = String::new();
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            let mut action: Value = serde_json::from_str(line).unwrap();
            edit(&mut action);
            text.push_str(&action.to_string());
            text.push('\n');
        }
        std::fs::write(&path, text).unwrap();
    }
}

/// The property, not the shape of derive's files, is what keeps the
/// maintenance job away. Two copies of a derived root get every add tagged
/// `fireparq.rowOrder = writer`, which makes the job concatenate a date's
/// files: with the property kept, `OPTIMIZE_DATES=all` compacts nothing;
/// without it, the same run compacts every date of several files, keeps its
/// rows, and drops derive's tags (why derive opts out).
#[tokio::test]
async fn optimize_dates_all_compacts_a_copy_without_the_property_and_never_a_derived_table() {
    let dir = Scratch::new();
    let chain = chain();
    let oracle = oracle(&chain, 1_009);
    derived_in_small_files(&dir, &chain, &oracle).await;
    let tagged = dir.root("tagged");
    let control = dir.root("control");
    for (root, keep_property) in [(&tagged, true), (&control, false)] {
        copy_tree(dir.core().dir(), root.dir());
        for table in TABLES {
            edit_log(&root.table_dir(table), |action| {
                if let Some(add) = action.get_mut("add") {
                    add["tags"][ROW_ORDER_TAG] = json!("writer");
                }
                if let (Some(metadata), false) = (action.get_mut("metaData"), keep_property) {
                    let configuration = metadata["configuration"].as_object_mut().unwrap();
                    assert!(configuration
                        .remove("fireparq.maintenance.optimize")
                        .is_some());
                }
            });
        }
    }
    let all = [("OPTIMIZE_DATES", "all"), ("VACUUM_RETENTION_HOURS", "0")];
    let tagged_url = tagged.url();

    for root in [&dir.core(), &tagged] {
        let before: Vec<_> = [
            active_files(root, ERC20).await,
            active_files(root, NATIVE).await,
        ]
        .into();
        let job = maintenance(root, &TABLES, &all).await;
        job.assert_clean();
        for table in TABLES {
            assert_left_alone(&job, table);
        }
        let after: Vec<_> = [
            active_files(root, ERC20).await,
            active_files(root, NATIVE).await,
        ]
        .into();
        assert_eq!(before, after, "{}", root.url());
        for read in assert_rows_derived(root, &oracle, 1_009, &chain.day(1)).await {
            for file in &read.files {
                let tagged = file.tags.get(ROW_ORDER_TAG) == Some(&Some("writer".to_owned()));
                assert_eq!(tagged, root.url() == tagged_url, "{file:?}");
                assert_eq!(file.decoder_version, Some(1), "{file:?}");
            }
        }
    }

    let job = maintenance(&control, &TABLES, &all).await;
    job.assert_clean();
    for table in TABLES {
        let line = job.table(table);
        assert_eq!(line.get("optimize_skipped"), None, "{line}");
        let mut dates: Vec<&str> = line["compacted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["date"].as_str().unwrap())
            .collect();
        dates.sort();
        assert_eq!(dates, [chain.day(1), chain.day(2), chain.day(3)], "{line}");
        let read = DerivedTable::open(&control, table).await;
        assert_rows(
            &read.rows().await,
            &oracle.rows(table),
            &format!("{table} compacted"),
        );
        for file in &read.files {
            assert_eq!(file.kind, None, "the compaction dropped the tag: {file:?}");
            assert_eq!(file.decoder_version, None, "{file:?}");
        }
        assert_eq!(read.files.len(), 3, "{table}: {:?}", read.files);
    }
}

/// The derive history both VACUUM and checkpoint scenarios start from: a
/// head in day 3, then the source to block 1,013, so day 3 gets its tail and
/// a seal that replaces its two pieces (`dataChange: false` removes).
/// Returns the paths the seal removed, per table.
async fn sealed_history(
    dir: &Scratch,
    chain: &ProtoChain,
    oracle: &Oracle,
) -> BTreeMap<&'static str, BTreeSet<String>> {
    grow(dir, chain, 1_000..=1_009).await;
    let run = derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--max-dates", "0"],
        &[],
    )
    .await;
    assert_clean(&run);
    grow(dir, chain, 1_010..=1_013).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    assert_derived(&dir.core(), oracle, 1_013, &chain.day(1)).await;
    let mut replaced = BTreeMap::new();
    for table in TABLES {
        let mut removed = BTreeSet::new();
        for actions in log_actions(&dir.core(), table).await.values() {
            for remove in actions_of(actions, "remove") {
                assert_eq!(remove["dataChange"], false, "{remove}");
                assert!(remove["deletionTimestamp"].is_number(), "{remove}");
                removed.insert(remove["path"].as_str().unwrap().to_owned());
            }
        }
        assert_eq!(removed.len(), 2, "{table}: the two pieces of day 3");
        replaced.insert(table, removed);
    }
    replaced
}

/// Moves the `deletionTimestamp` of every `remove` in the JSON commits of
/// each derived table of the local root `root` `age` into the past, as if
/// derive had replaced the files then; asserts that each table has two.
fn age_tombstones(root: &Root, age: Duration) {
    let when = SystemTime::now() - age;
    let millis = when
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    for table in TABLES {
        let aged = std::sync::atomic::AtomicUsize::new(0);
        edit_log(&root.table_dir(table), |action| {
            if let Some(remove) = action.get_mut("remove") {
                remove["deletionTimestamp"] = json!(millis);
                aged.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
        assert_eq!(aged.into_inner(), 2, "{table}");
    }
}

/// Moves the modification time of every file below `dir` whose name `pick`
/// says yes to `age` into the past, as if it had been written then.
fn backdate(dir: &Path, age: Duration, pick: &impl Fn(&Path) -> bool) {
    let when = SystemTime::now() - age;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            backdate(&path, age, pick);
        } else if pick(&path) {
            let file = std::fs::File::options().write(true).open(&path).unwrap();
            file.set_modified(when).unwrap();
        }
    }
}

/// The documented VACUUMs of a derived root (F6). A moment after derive
/// replaced files, neither the daily lite VACUUM (144 h) nor the weekly full
/// one (168 h) deletes a file. Once the tombstones are 6.5 days old, past the
/// daily retention and inside the tables' 7 days, a checkpoint written
/// between two daily runs (derive's own after its hundredth commit, here a
/// `VACUUM=0` run's) keeps them, and the daily run deletes exactly the files
/// derive replaced, and again the next day without harm. Tombstones 7.5 days
/// old when a checkpoint is written are dropped by it: the lite VACUUM never
/// finds their files again (with the daily runs at 144 h every tombstone is
/// met between 144 and 168 h old, before that can happen), and only the
/// weekly full VACUUM deletes them, as untracked files once 168 h old. No
/// run deletes an active file, and the tables hold the oracle's rows.
#[tokio::test]
async fn vacuum_deletes_what_derive_replaced_only_after_the_retention_and_never_an_active_file() {
    let dir = Scratch::new();
    let chain = chain();
    let oracle = oracle(&chain, 1_013);
    let replaced = sealed_history(&dir, &chain, &oracle).await;
    let core = dir.core();
    // The root as derive left it, twice, before any run writes a checkpoint.
    let (aged, late) = (dir.root("aged"), dir.root("late"));
    copy_tree(core.dir(), aged.dir());
    copy_tree(core.dir(), late.dir());
    let on_disk = |root: &Root, table: &str| parquet_on_disk(&root.table_dir(table));
    let with_replaced = |mut files: BTreeSet<String>, table: &str| {
        files.extend(replaced[table].iter().cloned());
        files
    };

    // A moment after the seal.
    for (settings, mode, hours) in [(DAILY, "lite", 144), (WEEKLY, "full", 168)] {
        let job = maintenance(&core, &TABLES, settings).await;
        job.assert_clean();
        for table in TABLES {
            let line = assert_left_alone(&job, table);
            assert_vacuum(&line, mode, hours, 0);
            let expected = with_replaced(active(&core, table).await, table);
            assert_eq!(
                on_disk(&core, table),
                expected,
                "{table} after {settings:?}"
            );
        }
        assert_derived(&core, &oracle, 1_013, &chain.day(1)).await;
    }

    // 6.5 days later, with a checkpoint before the daily run.
    age_tombstones(&aged, Duration::from_secs(156 * 3_600));
    let checkpoint = maintenance(&aged, &TABLES, CHECKPOINT_ONLY).await;
    checkpoint.assert_clean();
    for table in TABLES {
        let line = assert_left_alone(&checkpoint, table);
        assert_eq!(line["vacuum"], json!({"mode": "off"}), "{line}");
        let version = DerivedTable::open(&aged, table).await.version;
        assert_eq!(checkpoint.table(table)["checkpoint_version"], version);
    }
    for day in ["today", "the next day"] {
        let job = maintenance(&aged, &TABLES, DAILY).await;
        job.assert_clean();
        for table in TABLES {
            let line = assert_left_alone(&job, table);
            assert_vacuum(&line, "lite", 144, 2);
            let active = active(&aged, table).await;
            assert!(active.is_disjoint(&replaced[table]), "{table}");
            assert_eq!(on_disk(&aged, table), active, "{table} {day}");
        }
        assert_derived(&aged, &oracle, 1_013, &chain.day(1)).await;
    }

    // 7.5 days later, with a checkpoint before the daily run.
    age_tombstones(&late, Duration::from_secs(180 * 3_600));
    maintenance(&late, &TABLES, CHECKPOINT_ONLY)
        .await
        .assert_clean();
    let job = maintenance(&late, &TABLES, DAILY).await;
    job.assert_clean();
    for table in TABLES {
        assert_vacuum(&assert_left_alone(&job, table), "lite", 144, 0);
        let expected = with_replaced(active(&late, table).await, table);
        assert_eq!(on_disk(&late, table), expected, "{table}: orphans");
    }
    // Every Parquet file is 8 days old, the active ones too.
    for table in TABLES {
        let parquet = |path: &Path| path.extension().is_some_and(|ext| ext == "parquet");
        backdate(
            &late.table_dir(table),
            Duration::from_secs(192 * 3_600),
            &parquet,
        );
    }
    let job = maintenance(&late, &TABLES, WEEKLY).await;
    job.assert_clean();
    for table in TABLES {
        assert_vacuum(&assert_left_alone(&job, table), "full", 168, 2);
        assert_eq!(on_disk(&late, table), active(&late, table).await, "{table}");
    }
    assert_derived(&late, &oracle, 1_013, &chain.day(1)).await;
}

/// The checkpoint the job writes, and its log cleanup once the commits
/// before it are past the tables' 7 days, keep what derive reads: the four
/// progress records and every add with its tags. A reader finds the same
/// table, and derive goes on from the checkpoint alone.
#[tokio::test]
async fn a_checkpoint_and_the_log_cleanup_keep_the_progress_records_and_the_add_tags() {
    let dir = Scratch::new();
    let chain = chain();
    let oracle = oracle(&chain, 1_017);
    sealed_history(&dir, &chain, &oracle).await;
    let core = dir.core();
    let mut before = BTreeMap::new();
    for table in TABLES {
        let read = DerivedTable::open(&core, table).await;
        assert_eq!(
            read.progress.expect_all(),
            (1, 1_013, chain.day(1), 1_000),
            "{table}"
        );
        before.insert(table, (read.version, read.progress, read.files.clone()));
        let json = |path: &Path| path.extension().is_some_and(|ext| ext == "json");
        backdate(
            &core.table_dir(table).join("_delta_log"),
            Duration::from_secs(8 * 86_400),
            &json,
        );
    }

    let job = maintenance(&core, &TABLES, DAILY).await;
    job.assert_clean();
    for table in TABLES {
        let line = assert_left_alone(&job, table);
        assert_vacuum(&line, "lite", 144, 0);
        let line = job.table(table);
        let (version, progress, files) = &before[table];
        assert_eq!(line["checkpoint_version"], json!(version), "{line}");
        let log = core.table_dir(table).join("_delta_log");
        let commit = |at: u64| log.join(format!("{at:020}.json"));
        assert!(
            (0..*version).all(|at| !commit(at).exists()),
            "{table}: the commits before the checkpoint are deleted"
        );
        assert!(log
            .join(format!("{version:020}.checkpoint.parquet"))
            .exists());
        assert!(log.join("_last_checkpoint").exists());

        let read = DerivedTable::open(&core, table).await;
        assert_eq!(read.version, *version, "{table}");
        assert_eq!(read.progress, *progress, "{table}: the four records");
        assert_eq!(&read.files, files, "{table}: every add with its tags");
        for file in &read.files {
            assert!(file.tags.contains_key(KIND_TAG), "{file:?}");
        }
    }
    assert_derived(&core, &oracle, 1_013, &chain.day(1)).await;

    // Derive reads its progress from the checkpoint and goes on.
    grow(&dir, &chain, 1_014..=1_017).await;
    let run = derive_core(dir.path(), &dir.lake(), &core, &[], &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            want(&[
                ("append", &chain.day(4)),
                ("whole", &chain.day(5)),
                ("seal", &chain.day(4)),
            ]),
            "{run:?}"
        );
        step_line(
            &run,
            &oracle,
            table,
            "append",
            &chain.day(4),
            (1_014, 1_015),
        );
        step_line(&run, &oracle, table, "whole", &chain.day(5), (1_016, 1_017));
        step_line(&run, &oracle, table, "seal", &chain.day(4), (1_012, 1_015));
    }
    assert_derived(&core, &oracle, 1_017, &chain.day(1)).await;
    assert_table_lines(&run, &core).await;
}

/// The rule must not change the lakes of `build`: their tables have no
/// property and are compacted as before, the regular line and one file per
/// closed date with the same rows in the same order, the writer's footer
/// metadata and the row-order tag ([`compact_source`]), and the open date
/// with `OPTIMIZE_DATES=all`.
#[tokio::test]
async fn a_table_of_build_without_the_property_is_compacted_as_before() {
    let dir = Scratch::new();
    let chain = chain();
    grow(&dir, &chain, 1_000..=1_009).await;
    let lake = dir.lake();
    // The writer's footer pairs (`firehose-parquet.*`) every part of day 1 of
    // a table agrees on: what a compaction carries
    // (docs/delta-maintenance.md).
    let mut agreed = BTreeMap::new();
    for table in READ_TABLES {
        let read = DerivedTable::open(&lake, table).await;
        let mut shared: Option<BTreeMap<String, String>> = None;
        for file in read.files_of(&chain.day(1)) {
            assert!(file.name().starts_with("part-v1-"), "{file:?}");
            let (_, mut footer) = read.read_file(file).await;
            footer.retain(|key, _| key.starts_with("firehose-parquet."));
            shared = Some(match shared {
                None => footer,
                Some(shared) => shared
                    .into_iter()
                    .filter(|(key, value)| footer.get(key) == Some(value))
                    .collect(),
            });
        }
        let shared = shared.unwrap();
        assert!(
            !shared.is_empty(),
            "{table}: the parts share no footer pair"
        );
        agreed.insert(table, shared);
    }
    let compacted = compact_source(&lake, &chain.day(3)).await;
    assert_compacted(&compacted, &[chain.day(1), chain.day(2)]);
    for table in READ_TABLES {
        let read = DerivedTable::open(&lake, table).await;
        let files = read.files_of(&chain.day(1));
        let (_, footer) = read.read_file(files[0]).await;
        let mut want = agreed[table].clone();
        want.insert("fireparq.row_order".to_owned(), "writer".to_owned());
        for (key, value) in &want {
            assert_eq!(footer.get(key), Some(value), "{table}: {key} in {footer:?}");
        }
    }

    let tables = raw_tables(&lake);
    let names: Vec<&str> = tables.iter().map(String::as_str).collect();
    let open: Vec<(String, Rows)> = {
        let mut open = Vec::new();
        for table in READ_TABLES {
            let read = DerivedTable::open(&lake, table).await;
            open.push((table.to_owned(), read.rows_of(&chain.day(3)).await));
        }
        open
    };
    let job = maintenance(&lake, &names, &[("OPTIMIZE_DATES", "all"), ("VACUUM", "0")]).await;
    job.assert_clean();
    for (table, rows) in open {
        let line = job.table(&table);
        assert_eq!(line.get("optimize_skipped"), None, "{line}");
        assert_eq!(line["compacted"][0]["date"], chain.day(3), "{line}");
        let read = DerivedTable::open(&lake, &table).await;
        assert_eq!(read.files_of(&chain.day(3)).len(), 1, "{table}");
        assert_rows(&read.rows_of(&chain.day(3)).await, &rows, &table);
    }
}

/// `fireparq maintenance` on a derived root in a bucket: it needs its tables
/// named (`LAKE_TABLES` unset is a configuration error before any request,
/// as for any root: `LAKE_TABLES` is required, docs/delta-maintenance.md),
/// and only with OPTIMIZE on does it read `<root>/blocks`, which a derived
/// root lacks: a 404 closes no date (exit 0), a read the bucket's policy
/// denies (403) is a `blocks_error` (exit 1), and `OPTIMIZE=0`, the
/// documented setting, never asks.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_of_a_derived_root_needs_its_tables_and_reads_blocks_only_with_optimize_on() {
    let small = SmallLake::new();
    small.flush(100, 145).await;
    let dir = Scratch::new();
    let server = s3_server(&dir).await;
    let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
    let core = Root::s3(&bucket, "core");
    let run = derive_core(&small.root, &small.source(), &core, &[], &[]).await;
    assert_clean(&run);
    let to_blocks = |from: usize| -> Vec<String> {
        server.log()[from..]
            .iter()
            .filter(|entry| {
                entry.key.starts_with("core/blocks")
                    || entry
                        .prefix
                        .as_deref()
                        .is_some_and(|prefix| prefix.starts_with("core/blocks"))
            })
            .map(|entry| {
                format!(
                    "{} {} {:?} {}",
                    entry.method, entry.key, entry.prefix, entry.status
                )
            })
            .collect()
    };

    // No tables named: refused before anything is asked of the bucket.
    let unnamed: Vec<(&str, String)> = core
        .maintenance_env(&TABLES)
        .into_iter()
        .filter(|(key, _)| *key != "LAKE_TABLES")
        .collect();
    let requests = server.log().len();
    let job = common::maintenance_job(&common::maintenance_bin(), &unnamed).await;
    assert_eq!(job.status, 2, "{job:?}");
    assert_eq!(job.lines.len(), 1, "{job:?}");
    assert_eq!(job.lines[0]["event"], "config_error", "{job:?}");
    assert_eq!(
        job.lines[0]["error"], "LAKE_TABLES must name the tables, for example blocks,transactions",
        "{job:?}"
    );
    assert_eq!(server.log().len(), requests, "a request was sent");

    // The defaults: `blocks` is read, is not there, and no date is closed.
    let requests = server.log().len();
    let job = maintenance(&core, &TABLES, &[]).await;
    job.assert_clean();
    let asked = to_blocks(requests);
    assert!(!asked.is_empty(), "the run did not read <root>/blocks");
    for table in TABLES {
        let line = assert_left_alone(&job, table);
        assert_eq!(line["open_date"], Value::Null, "{line}");
    }

    // A policy that denies `blocks`: the run fails, after maintaining both
    // tables.
    server.inject(
        "GET",
        "core/blocks/_delta_log/_last_checkpoint",
        s3::Fault::Status(403),
        1_000,
    );
    server.inject_list("core/blocks", s3::Fault::Status(403), 1_000);
    let job = maintenance(&core, &TABLES, &[]).await;
    assert_eq!(job.status, 1, "{job:?}");
    let errors: Vec<&Value> = job.events("blocks_error").collect();
    assert_eq!(errors.len(), 1, "{job:?}");
    assert_eq!(job.done()["failed"], json!(["blocks"]), "{job:?}");
    for table in TABLES {
        assert_left_alone(&job, table);
    }

    // OPTIMIZE=0 does not ask for `blocks` at all.
    let requests = server.log().len();
    let job = maintenance(&core, &TABLES, DAILY).await;
    job.assert_clean();
    assert_eq!(to_blocks(requests), Vec::<String>::new());
    for table in TABLES {
        assert_vacuum(&assert_left_alone(&job, table), "lite", 144, 0);
    }
    assert!(!DerivedTable::exists(&core, "blocks").await);
}

/// The later decoder of a rebuild beside maintenance.
#[cfg(debug_assertions)]
const DECODER: (&str, &str) = (
    "FIREPARQ_DEBUG_DERIVE_DECODER",
    "erc20_transfers:2:skip-zero-amount",
);

/// Asserts the tables in the middle of a rebuild of `erc20_transfers` at
/// version 2 (`skip-zero-amount`): every date from its low date to its head
/// holds the version-2 rows up to the head and only version-2 files, every
/// date below holds all its version-1 rows and only version-1 files, and its
/// `first` record is the low date's first block; and `native_transfers` is
/// derived at version 1 up to the head from day 1.
#[cfg(debug_assertions)]
async fn assert_rebuilding(core: &Root, oracle: &Oracle, head: u64, first_day: &str) {
    let read = DerivedTable::open(core, ERC20).await;
    let (version, at, low, first) = read.progress.expect_all();
    assert_eq!((version, at), (2, head as i64), "{ERC20}");
    assert_eq!(first, first_of(oracle, &low), "{ERC20}");
    let mut all = read.no_rows();
    for date in read.dates() {
        let rows = read.rows_of(&date).await;
        let versions: BTreeSet<Option<i64>> = read
            .files_of(&date)
            .iter()
            .map(|file| file.decoder_version)
            .collect();
        let v1 = oracle.rows_of_date(ERC20, &date, head);
        if date >= low {
            assert_eq!(versions, BTreeSet::from([Some(2)]), "{date}");
            let v2 = common::derive::oracle::under_debug_rule(&v1, "skip-zero-amount");
            assert_rows(&rows, &v2, &format!("{ERC20} {date} at version 2"));
        } else {
            assert_eq!(versions, BTreeSet::from([Some(1)]), "{date}");
            assert_rows(&rows, &v1, &format!("{ERC20} {date} at version 1"));
        }
        all.extend(&rows);
    }
    assert_eq!(read.dates().first().map(String::as_str), Some(first_day));
    assert_key_order(&all, ERC20);
    let read = DerivedTable::open(core, NATIVE).await;
    assert_eq!(
        read.progress.expect_all(),
        (
            1,
            head as i64,
            first_day.to_owned(),
            first_of(oracle, first_day)
        )
    );
    let rows = read.rows().await;
    assert_rows(&rows, &expected(oracle, NATIVE, head, first_day), NATIVE);
    assert_key_order(&rows, NATIVE);
}

/// The path of the log entry `version` of `table` of `root` (a bucket), as
/// a request names it: `/<bucket>/<prefix>/<table>/_delta_log/<v>.json`.
fn log_entry(root: &Root, table: &str, version: u64) -> String {
    let Root::S3 { bucket, .. } = root else {
        panic!("{} is not in a bucket", root.url());
    };
    let key = root.key(&format!("{table}/_delta_log/{version:020}.json"));
    format!("/{}/{key}", bucket.name)
}

/// The Parquet keys the bucket holds for `table` of `root`, relative to the
/// table: whatever its log says.
fn in_bucket(server: &s3::Server, root: &Root, table: &str) -> BTreeSet<String> {
    let prefix = root.key(&format!("{table}/"));
    server
        .objects(&prefix)
        .into_iter()
        .map(|(key, _)| key[prefix.len()..].to_owned())
        .filter(|key| key.ends_with(".parquet") && !key.starts_with("_delta_log/"))
        .collect()
}

/// The data files of `table` of `root` the requests from the `from`th on
/// deleted (a `DELETE`, or a key of a `POST ?delete`), relative to the table.
fn deleted_since(server: &s3::Server, from: usize, root: &Root, table: &str) -> BTreeSet<String> {
    let prefix = root.key(&format!("{table}/"));
    let mut deleted = BTreeSet::new();
    for entry in &server.log()[from..] {
        let keys: Vec<&String> = match entry.method.as_str() {
            "DELETE" => vec![&entry.key],
            _ => entry.delete_keys.iter().collect(),
        };
        for key in keys {
            if let Some(file) = key.strip_prefix(&prefix) {
                if !file.starts_with("_delta_log/") {
                    deleted.insert(file.to_owned());
                }
            }
        }
    }
    deleted
}

/// Every file a `remove` of `table`'s JSON commits names: its tombstones,
/// which a lite VACUUM to which they have all expired deletes, again for a
/// file already gone.
async fn tombstones(root: &Root, table: &str) -> BTreeSet<String> {
    let mut removed = BTreeSet::new();
    for actions in log_actions(root, table).await.values() {
        for remove in actions_of(actions, "remove") {
            removed.insert(remove["path"].as_str().unwrap().to_owned());
        }
    }
    removed
}

/// The `operation` of commit `version` of `table` (`VACUUM START`, `WRITE`,
/// ...) and the derive step it is, if any.
async fn commit_of(root: &Root, table: &str, version: u64) -> (String, Option<String>) {
    let log = log_actions(root, table).await;
    let info = actions_of(&log[&version], "commitInfo")[0];
    let text = |value: &Value| value.as_str().map(str::to_owned);
    (
        text(&info["operation"]).unwrap(),
        text(&info["fireparq.derive.step"]),
    )
}

/// `fireparq maintenance` of the derived tables of `root` with `settings`,
/// as a task of its own.
fn spawn_maintenance(
    root: &Root,
    settings: &'static [(&'static str, &'static str)],
) -> tokio::task::JoinHandle<JobRun> {
    let root = root.clone();
    tokio::spawn(async move { maintenance(&root, &TABLES, settings).await })
}

/// Asserts that the maintenance job lost the VACUUM of `table` to another
/// commit: exit 0, the VACUUM one conflict of that table and no error, no
/// file count, no checkpoint, nothing compacted, and the run's only conflict.
#[cfg(debug_assertions)]
#[track_caller]
fn assert_vacuum_lost(job: &JobRun, table: &str) {
    assert_eq!(job.status, 0, "{job:?}");
    let done = job.done();
    assert_eq!(done["failed"], json!([]), "{done}");
    assert_eq!(done["conflicts"], 1, "{done}");
    let line = job.table(table);
    assert_eq!(line["errors"], json!([]), "{line}");
    let conflicts = line["conflicts"].as_array().unwrap();
    assert_eq!(conflicts.len(), 1, "{line}");
    // delta-rs's `ConcurrentDeleteRead`: the replace removed, with a data
    // change, files the VACUUM's snapshot holds.
    let conflict = conflicts[0].as_str().unwrap();
    assert!(conflict.starts_with("vacuum: "), "{line}");
    assert!(
        conflict.contains("a concurrent transaction deleted data this operation read"),
        "{line}"
    );
    assert_eq!(line["optimize_skipped"], OPTIMIZE_SKIPPED, "{line}");
    assert_eq!(line["dates_to_compact"], json!([]), "{line}");
    assert_eq!(line["compacted"], json!([]), "{line}");
    assert_eq!(
        line["vacuum"],
        json!({"mode": "lite", "retention_hours": 0}),
        "{line}"
    );
    assert_eq!(line.get("checkpoint_version"), None, "{line}");
}

/// Asserts the `date` line of a rebuild's replace of the date of the blocks
/// `lo` to `hi` at version 2: its blocks, the version-2 rows of those
/// blocks, the version-1 rows and the `files` it replaced, `dataChange:
/// true`, and `attempts`.
#[cfg(debug_assertions)]
#[track_caller]
fn assert_replaced(
    line: &Value,
    oracle: &Oracle,
    (lo, hi): (u64, u64),
    files: usize,
    attempts: u64,
) {
    let v1 = oracle.rows_in(ERC20, lo, hi);
    let v2 = common::derive::oracle::under_debug_rule(&v1, "skip-zero-amount");
    assert_eq!(line["blocks"], json!([lo, hi]), "{line}");
    assert_eq!(line["rows"], v2.len(), "{line}");
    assert_eq!(line["rows_removed"], v1.len(), "{line}");
    assert_eq!(line["files_removed"], files, "{line}");
    assert_eq!(line["data_change"], true, "{line}");
    assert_eq!(line["attempts"], attempts, "{line}");
    assert_eq!(line["recovered"], false, "{line}");
}

/// A lite VACUUM and a replace with `dataChange: true` (a rebuild of
/// `erc20_transfers` under a later decoder) that race on a derived root in a
/// bucket, made to by the [`Hold`] on one commit, end in exit 0 whichever
/// loses (design §9 rule 2, §10's foreign commit):
///
/// 1. the rebuild's `start` of day 4 commits while the VACUUM, which read the
///    table before it, is sending its `VACUUM START`: a maintenance
///    `conflict`, nothing of the table deleted, no checkpoint;
/// 2. its backfill of day 3 commits between the VACUUM's `VACUUM START` (its
///    files already deleted) and its `VACUUM END`: a `conflict` again;
/// 3. a whole VACUUM (`START`, deletes, `END`, checkpoint) lands while the
///    backfill of day 2 is sending its commit: derive reloads, finds another
///    writer's entry, and commits on top of it (`attempts: 2`).
///
/// The other table, which nothing replaces, is vacuumed each time; the next
/// run deletes what a lost VACUUM left; no request deletes an active file;
/// and after every step both tables hold exactly the oracle's rows (version
/// 2 from the low date, version 1 below it).
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_lite_vacuum_and_a_replace_of_derive_that_race_end_in_exit_0_whichever_loses() {
    let dir = Scratch::new();
    let chain = chain();
    let day = |n: u64| chain.day(n);
    let oracle = oracle(&chain, 1_013);
    let server = s3_server(&dir).await;
    let mut hold = Hold::start(&server, &dir.path().join("tls")).await;
    let core = Root::s3(
        &Bucket::new("derive", &server.endpoint, &server.ca_file),
        "core",
    );
    let held = Root::s3(
        &Bucket::new("derive", &hold.endpoint, &server.ca_file),
        "core",
    );
    let lake = dir.lake();
    let rebuild = |max_dates: &'static str| {
        let (dir, lake, core) = (dir.path(), lake.clone(), core.clone());
        async move { derive_core(dir, &lake, &core, &["--max-dates", max_dates], &[DECODER]).await }
    };

    // A seal of day 3, so each table has two tombstones.
    grow(&dir, &chain, 1_000..=1_009).await;
    assert_clean(&derive_core(dir.path(), &lake, &core, &["--max-dates", "0"], &[]).await);
    grow(&dir, &chain, 1_010..=1_013).await;
    assert_clean(&derive_core(dir.path(), &lake, &core, &[], &[]).await);
    assert_derived(&core, &oracle, 1_013, &day(1)).await;
    let v1_files = active_files(&core, ERC20).await;
    let native_tombstones = tombstones(&core, NATIVE).await;
    assert_eq!(native_tombstones.len(), 2);

    // 1. The replace inside the VACUUM, before its `VACUUM START`.
    let version = DerivedTable::open(&core, ERC20).await.version;
    let entry = log_entry(&core, ERC20, version + 1);
    hold.arm(Some("PUT"), &entry);
    let from = server.log().len();
    let job = spawn_maintenance(&held, AT_ONCE);
    assert_eq!(hold.held().await, format!("PUT {entry} HTTP/1.1"));
    let run = rebuild("0").await;
    assert_clean(&run);
    assert_eq!(run.steps(ERC20), want(&[("start", &day(4))]), "{run:?}");
    assert_eq!(run.steps(NATIVE), want(&[]), "{run:?}");
    let line = run.date_line(ERC20, "start", &day(4));
    assert_replaced(line, &oracle, (1_012, 1_013), v1_files[&day(4)].len(), 1);
    hold.release();
    let job = job.await.unwrap();
    assert_vacuum_lost(&job, ERC20);
    assert_vacuum(&assert_left_alone(&job, NATIVE), "lite", 0, 2);
    assert_eq!(
        commit_of(&core, ERC20, version + 1).await,
        ("WRITE".to_owned(), Some("start".to_owned()))
    );
    // `version_after` is the table as the job left it, derive's start included.
    assert_eq!(job.table(ERC20)["version_after"], version + 1);
    assert_eq!(DerivedTable::open(&core, ERC20).await.version, version + 1);
    assert_eq!(deleted_since(&server, from, &core, ERC20), BTreeSet::new());
    assert_eq!(
        deleted_since(&server, from, &core, NATIVE),
        native_tombstones
    );
    let mut kept = active(&core, ERC20).await;
    kept.extend(tombstones(&core, ERC20).await);
    assert_eq!(in_bucket(&server, &core, ERC20), kept);
    assert_eq!(
        in_bucket(&server, &core, NATIVE),
        active(&core, NATIVE).await
    );
    assert_rebuilding(&core, &oracle, 1_013, &day(1)).await;

    // 2. The replace inside the VACUUM, between its `VACUUM START` and its
    // `VACUUM END`.
    let version = DerivedTable::open(&core, ERC20).await.version;
    let expired = tombstones(&core, ERC20).await;
    assert_eq!(
        expired.len(),
        3,
        "day 3's two pieces and day 4 at version 1"
    );
    let entry = log_entry(&core, ERC20, version + 2);
    hold.arm(Some("PUT"), &entry);
    let from = server.log().len();
    let job = spawn_maintenance(&held, AT_ONCE);
    assert_eq!(hold.held().await, format!("PUT {entry} HTTP/1.1"));
    assert_eq!(
        commit_of(&core, ERC20, version + 1).await,
        ("VACUUM START".to_owned(), None)
    );
    assert_eq!(deleted_since(&server, from, &core, ERC20), expired);
    let run = rebuild("1").await;
    assert_clean(&run);
    assert_eq!(run.steps(ERC20), want(&[("backfill", &day(3))]), "{run:?}");
    assert_eq!(run.steps(NATIVE), want(&[]), "{run:?}");
    let line = run.date_line(ERC20, "backfill", &day(3));
    assert_replaced(line, &oracle, (1_008, 1_011), 1, 1);
    hold.release();
    let job = job.await.unwrap();
    assert_vacuum_lost(&job, ERC20);
    assert_vacuum(&assert_left_alone(&job, NATIVE), "lite", 0, 2);
    assert_eq!(
        commit_of(&core, ERC20, version + 2).await,
        ("WRITE".to_owned(), Some("backfill".to_owned()))
    );
    // Never below the job's own `VACUUM START` at `version + 1`.
    assert_eq!(job.table(ERC20)["version_after"], version + 2);
    assert_eq!(DerivedTable::open(&core, ERC20).await.version, version + 2);
    assert_eq!(deleted_since(&server, from, &core, ERC20), expired);
    let mut kept = active(&core, ERC20).await;
    kept.extend(v1_files[&day(3)].iter().cloned());
    assert_eq!(in_bucket(&server, &core, ERC20), kept);
    assert_rebuilding(&core, &oracle, 1_013, &day(1)).await;

    // 3. A whole VACUUM inside the replace, before its commit.
    let version = DerivedTable::open(&core, ERC20).await.version;
    let expired = tombstones(&core, ERC20).await;
    assert_eq!(expired.len(), 4, "and day 3 at version 1");
    let entry = log_entry(&core, ERC20, version + 1);
    hold.arm(Some("PUT"), &entry);
    let running = spawn_derive_core(dir.path(), &lake, &held, &["--max-dates", "1"], &[DECODER]);
    assert_eq!(hold.held().await, format!("PUT {entry} HTTP/1.1"));
    let from = server.log().len();
    let job = maintenance(&core, &TABLES, AT_ONCE).await;
    job.assert_clean();
    assert_vacuum(&assert_left_alone(&job, ERC20), "lite", 0, 4);
    assert_eq!(job.table(ERC20)["checkpoint_version"], version + 2);
    assert_vacuum(&assert_left_alone(&job, NATIVE), "lite", 0, 2);
    assert_eq!(deleted_since(&server, from, &core, ERC20), expired);
    hold.release();
    let run = running.wait().await;
    assert_clean_but_retries(&run);
    assert_eq!(run.steps(ERC20), want(&[("backfill", &day(2))]), "{run:?}");
    assert_eq!(run.steps(NATIVE), want(&[]), "{run:?}");
    let line = run.date_line(ERC20, "backfill", &day(2));
    assert_replaced(line, &oracle, (1_004, 1_007), 1, 2);
    for (at, operation, step) in [
        (1, "VACUUM START", None),
        (2, "VACUUM END", None),
        (3, "WRITE", Some("backfill")),
    ] {
        let found = commit_of(&core, ERC20, version + at).await;
        assert_eq!(found, (operation.to_owned(), step.map(str::to_owned)));
    }
    assert_rebuilding(&core, &oracle, 1_013, &day(1)).await;
    assert_table_lines(&run, &core).await;

    // The next run deletes what the lost VACUUMs and the replace left, and
    // nothing else.
    let expired = tombstones(&core, ERC20).await;
    let from = server.log().len();
    let job = maintenance(&core, &TABLES, AT_ONCE).await;
    job.assert_clean();
    assert_vacuum(&assert_left_alone(&job, ERC20), "lite", 0, 5);
    assert_eq!(deleted_since(&server, from, &core, ERC20), expired);
    for table in TABLES {
        let active = active(&core, table).await;
        assert_eq!(in_bucket(&server, &core, table), active, "{table}");
        let tombstones = tombstones(&core, table).await;
        assert!(active.is_disjoint(&tombstones), "{table}");
    }
    assert_rebuilding(&core, &oracle, 1_013, &day(1)).await;
    hold.assert_sound();
}

/// The maintenance job's modes, cycled through beside derive: a lite VACUUM
/// past the retention, the same with OPTIMIZE on and every date, and the
/// weekly full VACUUM; each also checkpoints.
const MODES: [&[(&str, &str)]; 3] = [
    AT_ONCE,
    &[("OPTIMIZE_DATES", "all"), ("VACUUM_RETENTION_HOURS", "0")],
    WEEKLY,
];

/// The pattern of `delta_maintenance.rs`'s `maintenance_beside_build` for a
/// derived root: maintenance rounds run back to back (lite VACUUMs past the
/// retention, OPTIMIZE on every date, full VACUUMs, a checkpoint each) while
/// the source grows and derive runs again and again, rebuilding
/// `erc20_transfers` under a later decoder one backfill date a run, so its
/// commits replace dates with `dataChange: true` between the job's VACUUM
/// commits. After every derive run the tables hold exactly the oracle's rows
/// (version 2 from the low date, version 1 below it), every run of either
/// job exits 0, a lost race is a retried derive commit or a maintenance
/// `conflict` (never an error), and nothing is ever compacted. Which races
/// happen is up to the scheduler; the race test above makes each one happen.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_rounds_beside_repeated_derive_runs_keep_every_row_and_exit_0() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = Scratch::new();
    let chain = chain();
    let day = |n: u64| chain.day(n);
    let last = 1_021;
    let oracle = oracle(&chain, last);
    grow(&dir, &chain, 1_000..=1_011).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    assert_derived(&dir.core(), &oracle, 1_011, &day(1)).await;

    let stop = Arc::new(AtomicBool::new(false));
    let rounds = tokio::spawn({
        let (core, stop) = (dir.core(), Arc::clone(&stop));
        async move {
            let mut rounds: Vec<JobRun> = Vec::new();
            while !stop.load(Ordering::SeqCst) {
                let mode = MODES[rounds.len() % MODES.len()];
                rounds.push(maintenance(&core, &TABLES, mode).await);
                assert!(rounds.len() < 10_000, "the rounds do not stop");
            }
            rounds
        }
    });

    let mut retried = 0;
    let mut head = 1_011;
    while head < last {
        grow(&dir, &chain, head + 1..=head + 2).await;
        head += 2;
        let run = derive_core(
            dir.path(),
            &dir.lake(),
            &dir.core(),
            &["--max-dates", "1"],
            &[DECODER],
        )
        .await;
        assert_clean_but_retries(&run);
        for table in TABLES {
            for line in run.dates(table) {
                retried += usize::from(line["attempts"].as_u64().unwrap() > 1);
            }
        }
        let low = DerivedTable::open(&dir.core(), ERC20)
            .await
            .progress
            .low_date()
            .unwrap();
        eprintln!("derive to {head}: erc20_transfers at version 2 from {low}");
        assert_rebuilding(&dir.core(), &oracle, head, &day(1)).await;
        assert_table_lines(&run, &dir.core()).await;
    }
    stop.store(true, Ordering::SeqCst);
    let rounds = rounds.await.unwrap();

    let mut conflicts = 0;
    for round in &rounds {
        assert_eq!(round.status, 0, "{round:?}");
        assert_eq!(round.done()["failed"], json!([]), "{round:?}");
        for table in TABLES {
            let line = round.table(table);
            assert_eq!(line["errors"], json!([]), "{line}");
            assert_eq!(line["compacted"], json!([]), "{line}");
            assert_eq!(line["optimize_skipped"], OPTIMIZE_SKIPPED, "{line}");
            for conflict in line["conflicts"].as_array().unwrap() {
                assert!(conflict.as_str().unwrap().starts_with("vacuum"), "{line}");
                conflicts += 1;
            }
        }
    }
    eprintln!(
        "{} maintenance rounds beside {} derive runs: {conflicts} VACUUM conflicts, {retried} \
         derive commits retried after another writer's",
        rounds.len(),
        (last - 1_011) / 2
    );
    assert!(rounds.len() > 1, "no round ran beside derive");

    // The rebuild finished: every date at version 2.
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[DECODER]).await;
    assert_clean(&run);
    let job = maintenance(&dir.core(), &TABLES, MODES[0]).await;
    job.assert_clean();
    assert_rebuilding(&dir.core(), &oracle, last, &day(1)).await;
    let read = DerivedTable::open(&dir.core(), ERC20).await;
    assert_eq!(read.progress.low_date(), Some(day(1)));
}
