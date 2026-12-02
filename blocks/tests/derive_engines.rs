//! The tables of `fireparq derive core` as the target engines read them
//! (design §12, Engines): DuckDB's `delta_scan` and delta-rs snapshots.
//!
//! Every derived root here is written by the real binary (with a cleared
//! environment) from a lake of the real `fireparq build`, except the one of
//! more than 65,536 rows, whose lake `fireparq_derive::testing::Lake` writes
//! in process. Every scenario ends with each derived table read the way a
//! reader reads it, compared row for row and column for column with what it
//! must hold: the independent oracle of `common::derive::oracle`, or rows the
//! test spells out.
//!
//! - a history of every kind of commit (a start, a txn-only append, a whole
//!   date, a seal, backfills, a checkpoint by `fireparq maintenance`, the
//!   lake built again from a lower block and adopted, a refill that replaces
//!   the low date, a rebuild that replaces every date in debug builds, the
//!   JSON entries below the checkpoint deleted): after every run, delta-rs
//!   and DuckDB read every row, a count and a SHA-256 of every column equal
//!   the oracle's, and the four progress records are what the run left;
//! - exact sums through `BIGNUM`, by the quoted `"from"` and `"to"`, of
//!   amounts above 2^128;
//! - `date` pruning and `block_num` statistics: what DuckDB scans, what
//!   delta-rs prunes, and each file's `add.stats` against its rows;
//! - the files: ZSTD, row groups of at most 65,536 rows, the Bloom filters,
//!   the footer keys, no `date` column, the types and nullability of
//!   docs/schemas/evm-core.md (parsed from it);
//! - every SQL statement of docs/derived-tables.md's Example queries (the
//!   union view read whole, Q6's four records and its empty answer for a
//!   root that holds nothing yet) and the consistent read of
//!   docs/reading-tables.md's Derived tables;
//! - a reader holding an old snapshot while a rebuild replaces its dates
//!   (debug builds): it reads its rows until a VACUUM deletes the files.
//!
//! DuckDB is optional locally, as in the other engine tests: without the CLI
//! the DuckDB checks are skipped and the delta-rs ones still run.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use common::derive::chain::{created, token, tx, zero_address};
use common::derive::oracle::{columns_of, key_of, under_debug_rule, ERC20_COLUMNS};
use common::derive::read::{log_actions, DerivedTable};
use common::derive::{
    assert_rows, build, derive_core, maintenance, Build, Oracle, ProtoChain, Root, Rows, Run,
    Scratch, SmallLake, ERC20, NATIVE, TABLES, U256_MAX,
};
use common::{delta_day_files, section_sql, DuckDb};
use deltalake_core::arrow::datatypes::{DataType, TimeUnit};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::basic::Compression;
use deltalake_core::parquet::file::properties::ReaderProperties;
use deltalake_core::parquet::file::reader::{FileReader, SerializedFileReader};
use deltalake_core::parquet::file::serialized_reader::ReadOptionsBuilder;
use deltalake_core::parquet::file::statistics::Statistics;
use firehose_protos::eth;
use num_bigint::{BigInt, BigUint};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const DERIVED_TABLES_MD: &str = include_str!("../../docs/derived-tables.md");
const READING_TABLES_MD: &str = include_str!("../../docs/reading-tables.md");
const EVM_CORE_MD: &str = include_str!("../../docs/schemas/evm-core.md");

/// The most rows a row group of a derived file holds (design §4.5).
const ROW_GROUP_ROWS: usize = 65_536;

/// The columns that carry a Bloom filter, of those a table has (design
/// §4.5).
const BLOOM_COLUMNS: [&str; 4] = ["tx_hash", "contract_address", "from", "to"];

/// The footer keys of every derived file.
const TABLE_KEY: &str = "firehose-parquet.derive.table";
const DECODER_VERSION_KEY: &str = "firehose-parquet.derive.decoder_version";

/// A later release of the `erc20_transfers` decoder (debug builds): every
/// full block of a `ProtoChain` has a mint of zero, which it drops, so each
/// rebuilt date differs from the date before the bump.
#[cfg(debug_assertions)]
const BUMP: (&str, &str) = (
    "FIREPARQ_DEBUG_DERIVE_DECODER",
    "erc20_transfers:2:skip-zero-amount",
);

// ---------------------------------------------------------------------------
// Runs.

/// Asserts what every successful run here leaves: exit 0, nothing but JSON
/// lines, no refusal, conflict, failed date or inconsistency, every table
/// `ok`.
#[track_caller]
fn assert_clean(run: &Run) {
    run.assert_ok();
    assert_eq!(run.stderr, "", "nothing but JSON lines is printed");
    for event in ["inconsistency", "conflict", "date_error", "refused"] {
        assert!(run.of(event).is_empty(), "{run:?}");
    }
    for line in run.of("table") {
        assert_eq!(line["state"], "ok", "{run:?}");
    }
}

/// Extends the lake of `dir`, whose first build started at block `start`,
/// with the blocks `first` to `last` of `chain`.
async fn grow_from(dir: &Scratch, chain: &ProtoChain, start: u64, first: u64, last: u64) {
    let how = Build::default().starting_at(start);
    build(&dir.lake(), dir.path(), &chain.blocks(first..=last), &how).await;
}

/// Extends the lake of `dir`, which starts at the chain's first block, with
/// the blocks `first` to `last` of `chain`.
async fn grow(dir: &Scratch, chain: &ProtoChain, first: u64, last: u64) {
    grow_from(dir, chain, chain.first_block, first, last).await;
}

/// `fireparq derive core` from the lake of `dir` into its derived root.
async fn derive(dir: &Scratch, args: &[&str], env: &[(&str, &str)]) -> Run {
    derive_core(dir.path(), &dir.lake(), &dir.core(), args, env).await
}

fn steps(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(kind, date)| ((*kind).to_owned(), (*date).to_owned()))
        .collect()
}

// ---------------------------------------------------------------------------
// What a table must hold, and the two readers.

/// What one derived table must hold: its rows in the documented order and
/// its four progress records `(decoder version, head, low date, first
/// block)`.
struct Want {
    rows: Rows,
    progress: (i64, i64, String, i64),
}

/// The rows of `table` from block `first` to block `head` of `chain`, of
/// decoder version `version` (2: the debug decoder of [`BUMP`]): a table
/// that covers the source's blocks `[first, head]`, whose low date is the
/// date of `first`.
fn want(
    oracle: &Oracle,
    chain: &ProtoChain,
    table: &str,
    version: i64,
    first: u64,
    head: u64,
) -> Want {
    let rows = oracle.rows_in(table, first, head);
    let rows = match version {
        1 => rows,
        2 => under_debug_rule(&rows, "skip-zero-amount"),
        other => panic!("no decoder version {other}"),
    };
    Want {
        rows,
        progress: (version, head as i64, chain.date_of(first), first as i64),
    }
}

/// Asserts that the key of `table` is unique and strictly ascending in
/// `rows`.
#[track_caller]
fn assert_key_order(rows: &Rows, table: &str, context: &str) {
    let keys: Vec<Vec<i64>> = rows
        .keys(key_of(table))
        .iter()
        .map(|key| key.iter().map(|cell| cell.as_i64().unwrap()).collect())
        .collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{context}: {table} key {:?} then {:?}",
            pair[0],
            pair[1]
        );
    }
}

/// Asserts that each table of `root` holds what `wants` says, read through
/// a delta-rs snapshot and its files and, when the CLI is there, through
/// DuckDB's `delta_scan`.
async fn assert_reads(
    root: &Root,
    duckdb: Option<&DuckDb>,
    wants: &[(&str, &Want)],
    context: &str,
) {
    for (table, want) in wants {
        assert_key_order(&want.rows, table, "the oracle");
        let derived = DerivedTable::open(root, table).await;
        assert_eq!(
            derived.progress.expect_all(),
            want.progress,
            "{context}: the progress of {table}"
        );
        let rows = derived.rows().await;
        assert_rows(&rows, &want.rows, &format!("{context}: delta-rs {table}"));
        assert_key_order(&rows, table, context);
    }
    if let Some(duckdb) = duckdb {
        let rows: Vec<(&str, &Rows)> = wants
            .iter()
            .map(|(table, want)| (*table, &want.rows))
            .collect();
        assert_duckdb_reads(duckdb, root, None, &rows, context);
    }
}

/// The `delta_scan` of `table` of `root`, at `version` or the latest.
fn scan(root: &Root, table: &str, version: Option<u64>) -> String {
    match version {
        Some(version) => format!("delta_scan('{}/{table}', version => {version})", root.url()),
        None => format!("delta_scan('{}/{table}')", root.url()),
    }
}

/// A column of the scan aliased `t` as text in DuckDB: a `timestamp` as its
/// microseconds since the epoch (the oracle's cell), a `date` as
/// `YYYY-MM-DD`, any other as itself.
fn duckdb_text(column: &str) -> String {
    match column {
        "timestamp" => "CAST(epoch_us(t.\"timestamp\") AS VARCHAR)".to_owned(),
        other => format!("CAST(t.\"{other}\" AS VARCHAR)"),
    }
}

/// The key of `table` as an `ORDER BY` of the scan aliased `t`: qualified,
/// so that it orders by the typed columns and not by the text aliases of
/// the same names in the select list (DuckDB binds an unqualified `ORDER
/// BY` name to the alias first, and `"29"` sorts before `"3"`).
fn duckdb_key(table: &str) -> String {
    key_of(table)
        .iter()
        .map(|column| format!("t.\"{column}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A cell as text, as DuckDB's `CAST(.. AS VARCHAR)` prints it.
fn text(cell: &Value) -> Value {
    match cell {
        Value::Null => Value::Null,
        Value::String(_) => cell.clone(),
        Value::Number(number) => Value::from(number.to_string()),
        other => panic!("no derived cell is {other}"),
    }
}

/// `rows` with every cell as text.
fn as_text(rows: &Rows) -> Rows {
    Rows {
        columns: rows.columns.clone(),
        rows: rows
            .rows
            .iter()
            .map(|row| row.iter().map(text).collect())
            .collect(),
    }
}

/// The SHA-256, lowercase hex, of the cells of `column` as text, in row
/// order, joined by newlines; NULL for no row (as DuckDB's `string_agg` of
/// no row).
fn checksum(rows: &Rows, column: &str) -> Value {
    if rows.is_empty() {
        return Value::Null;
    }
    let cells: Vec<String> = rows
        .column(column)
        .iter()
        .map(|cell| text(cell).as_str().expect("no NULL").to_owned())
        .collect();
    let digest = Sha256::digest(cells.join("\n").as_bytes());
    Value::from(
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    )
}

/// Asserts that DuckDB reads `rows` from each table of `root` (at
/// `version`, or the latest): every row and column in key order, and, in an
/// aggregate of its own, the count and a SHA-256 of every column.
fn assert_duckdb_reads(
    duckdb: &DuckDb,
    root: &Root,
    version: Option<u64>,
    wants: &[(&str, &Rows)],
    context: &str,
) {
    let mut sql = String::new();
    for (table, _) in wants {
        let from = format!("{} AS t", scan(root, table, version));
        let key = duckdb_key(table);
        let cells: Vec<String> = columns_of(table)
            .iter()
            .map(|column| format!("{} AS \"{column}\"", duckdb_text(column)))
            .collect();
        sql.push_str(&format!(
            "SELECT '{table}:rows' AS q, {} FROM {from} ORDER BY {key};\n",
            cells.join(", ")
        ));
        let sums: Vec<String> = columns_of(table)
            .iter()
            .map(|column| {
                format!(
                    "sha256(string_agg({}, chr(10) ORDER BY {key})) AS \"{column}\"",
                    duckdb_text(column)
                )
            })
            .collect();
        sql.push_str(&format!(
            "SELECT '{table}:sums' AS q, CAST(count(*) AS VARCHAR) AS n, {} FROM {from};\n",
            sums.join(", ")
        ));
    }
    let found = duckdb.query(&sql);
    for (table, expected) in wants {
        let columns = columns_of(table);
        let mut read = Rows::new(columns);
        for row in found.get(&format!("{table}:rows")).into_iter().flatten() {
            read.push(columns.iter().map(|column| row[*column].clone()).collect());
        }
        assert_rows(
            &read,
            &as_text(expected),
            &format!("{context}: DuckDB {} {table}", duckdb.version),
        );
        let sums = &found[&format!("{table}:sums")][0];
        assert_eq!(
            sums["n"],
            json!(expected.len().to_string()),
            "{context}: DuckDB count(*) of {table}"
        );
        for column in columns {
            assert_eq!(
                sums[*column],
                checksum(expected, column),
                "{context}: DuckDB checksum of {table}.{column}"
            );
        }
    }
}

/// The CLI's major version.
fn duckdb_major(duckdb: &DuckDb) -> u32 {
    let version = duckdb.version.trim_start_matches('v');
    version.split('.').next().unwrap().parse().unwrap()
}

// ---------------------------------------------------------------------------
// 1. A history of every kind of commit, read by both engines after every
//    run.

/// Four blocks a day from block 1,000 (2026-09-20); blocks 1,014 and 1,015
/// (the end of day 4) and 1,022 and 1,023 (the end of day 6) are quiet:
/// they are in the lake and derive no row.
fn history_chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", 1_000, 4)
        .quiet(1_014..=1_015)
        .quiet(1_022..=1_023)
}

/// Small files, so that a date has several.
const HISTORY_ARGS: &[&str] = &["--file-rows", "8"];

/// The first block of the history's first lake: one block into day 1, so
/// that day 1 is first derived from block 1,001, and derived again from
/// block 1,000 (a refill) once the lake is built again from there.
const HISTORY_LAKE_FIRST: u64 = 1_001;

/// The kinds of the actions of commit `version` of `table`.
async fn action_kinds(root: &Root, table: &str, version: u64) -> BTreeSet<String> {
    let log = log_actions(root, table).await;
    log[&version]
        .iter()
        .filter_map(|action| action.as_object()?.keys().next().cloned())
        .collect()
}

/// The four progress records of a derive commit, by appId.
fn records_of_commit(actions: &[Value]) -> BTreeMap<String, i64> {
    actions
        .iter()
        .filter_map(|action| {
            let txn = action.get("txn")?;
            Some((txn["appId"].as_str()?.to_owned(), txn["version"].as_i64()?))
        })
        .collect()
}

/// The four records as a log holds them: `(version, head, low, first)` by
/// appId, the low date in days since 1970-01-01.
fn records(version: i64, head: i64, low: &str, first: i64) -> BTreeMap<String, i64> {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let low = chrono::NaiveDate::parse_from_str(low, "%Y-%m-%d").unwrap();
    BTreeMap::from([
        ("fireparq-derive:version".to_owned(), version),
        ("fireparq-derive:head".to_owned(), head),
        ("fireparq-derive:low".to_owned(), (low - epoch).num_days()),
        ("fireparq-derive:first".to_owned(), first),
    ])
}

/// Asserts that commit `version` of `table` holds no data file and only
/// the four progress records, which are `expected`: a txn-only commit.
async fn assert_txn_only(root: &Root, table: &str, version: u64, expected: &BTreeMap<String, i64>) {
    let kinds = action_kinds(root, table, version).await;
    let log = log_actions(root, table).await;
    let actions = &log[&version];
    assert_eq!(
        kinds,
        BTreeSet::from(["commitInfo".to_owned(), "txn".to_owned()]),
        "{table} {version}: {actions:?}"
    );
    let txns = actions.iter().filter(|action| action.get("txn").is_some());
    assert_eq!(txns.count(), 4, "{table} {version}: {actions:?}");
    assert_eq!(&records_of_commit(actions), expected, "{table} {version}");
}

/// Every `add` and `remove` of commit `version` of `table`, as
/// `(kind, dataChange)`.
async fn file_actions(root: &Root, table: &str, version: u64) -> Vec<(String, bool)> {
    let log = log_actions(root, table).await;
    log[&version]
        .iter()
        .filter_map(|action| {
            let (kind, body) = action.as_object()?.iter().next()?;
            (kind == "add" || kind == "remove")
                .then(|| (kind.clone(), body["dataChange"].as_bool().unwrap()))
        })
        .collect()
}

/// The history (design §12 Engines): a start, a txn-only append, a whole
/// date, a seal, three backfills, a checkpoint, another whole date and seal,
/// a txn-only append in the tail, the lake built again from a lower block
/// and adopted (`--adopt-source`), a refill that replaces the low date and,
/// in debug builds, a rebuild that replaces every date of
/// `erc20_transfers`. After every run both tables read the same through
/// delta-rs and DuckDB, every row and column, their four progress records
/// included, and after the JSON entries below the checkpoint are deleted
/// too.
#[tokio::test(flavor = "multi_thread")]
async fn delta_rs_and_duckdb_read_every_row_through_seals_backfills_refills_txn_only_commits_and_a_checkpoint(
) {
    let dir = Scratch::new();
    let chain = history_chain();
    let oracle = Oracle::new(&chain.blocks(1_000..=1_023));
    let core = dir.core();
    let duckdb = DuckDb::open(dir.path());
    let day = |n: u64| chain.day(n);
    let wants = |version: i64, first: u64, head: u64| {
        [ERC20, NATIVE].map(|table| {
            let version = if table == ERC20 { version } else { 1 };
            want(&oracle, &chain, table, version, first, head)
        })
    };
    let check = |first: u64, head: u64, context: &'static str| {
        let all = wants(1, first, head);
        let (core, duckdb) = (core.clone(), duckdb.as_ref());
        async move {
            assert_reads(
                &core,
                duckdb,
                &[(ERC20, &all[0]), (NATIVE, &all[1])],
                context,
            )
            .await;
        }
    };
    let start = HISTORY_LAKE_FIRST;

    // 1. Following the head only: day 4 is started at its first block.
    grow_from(&dir, &chain, start, start, 1_013).await;
    let mut args = vec!["--max-dates", "0"];
    args.extend(HISTORY_ARGS);
    let run = derive(&dir, &args, &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("start", &day(4))]), "{run:?}");
        let line = run.date_line(table, "start", &day(4));
        assert_eq!(line["blocks"], json!([1_012, 1_013]), "{line}");
        assert_eq!(
            line["rows"],
            oracle.rows_in(table, 1_012, 1_013).len(),
            "{line}"
        );
        assert_eq!(line["data_change"], true, "{line}");
        let line = run.table(table);
        assert_eq!(
            (&line["first"], &line["low"]),
            (&json!(1_012), &json!(day(4)))
        );
    }
    check(1_012, 1_013, "a start").await;

    // 2. Two quiet blocks: an append with no row, a commit of the progress
    // records alone.
    grow_from(&dir, &chain, start, 1_014, 1_015).await;
    let run = derive(&dir, &args, &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("append", &day(4))]), "{run:?}");
        let line = run.date_line(table, "append", &day(4));
        assert_eq!(
            (&line["rows"], &line["files"], &line["files_removed"]),
            (&json!(0), &json!(0), &json!(0)),
            "{line}"
        );
        assert_eq!(line["blocks"], json!([1_014, 1_015]), "{line}");
        let version = line["delta_version"].as_u64().unwrap();
        let expected = records(1, 1_015, &day(4), 1_012);
        assert_txn_only(&core, table, version, &expected).await;
    }
    check(1_012, 1_015, "a txn-only append").await;

    // 3. No cap: day 5 whole, day 4 sealed (its pieces replaced by the same
    // rows, `dataChange: false`), days 3 to 1 backfilled, day 1 from the
    // lake's first block.
    grow_from(&dir, &chain, start, 1_016, 1_019).await;
    let run = derive(&dir, HISTORY_ARGS, &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[
                ("whole", &day(5)),
                ("seal", &day(4)),
                ("backfill", &day(3)),
                ("backfill", &day(2)),
                ("backfill", &day(1)),
            ]),
            "{run:?}"
        );
        let seal = run.date_line(table, "seal", &day(4));
        assert_eq!(seal["data_change"], false, "{seal}");
        assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
        assert_eq!(
            seal["rows"],
            oracle.rows_of_date(table, &day(4), u64::MAX).len(),
            "{seal}"
        );
        assert!(seal["files_removed"].as_u64().unwrap() >= 1, "{seal}");
        let version = seal["delta_version"].as_u64().unwrap();
        let actions = file_actions(&core, table, version).await;
        assert!(
            actions.iter().any(|(kind, _)| kind == "remove"),
            "{actions:?}"
        );
        assert!(
            actions.iter().all(|(_, data_change)| !data_change),
            "a seal changes no data: {actions:?}"
        );
        for n in 1..=3 {
            let first = if n == 1 { start } else { chain.first_of(n) };
            let line = run.date_line(table, "backfill", &day(n));
            assert_eq!(line["blocks"], json!([first, chain.last_of(n)]), "{line}");
            assert_eq!(
                line["rows"],
                oracle.rows_in(table, first, chain.last_of(n)).len(),
                "{line}"
            );
        }
    }
    check(start, 1_019, "a seal and backfills").await;

    // 4. Maintenance checkpoints both tables.
    let job = maintenance(&core, &TABLES, &[("OPTIMIZE", "0")]).await;
    job.assert_clean();
    let mut checkpoints = BTreeMap::new();
    for table in TABLES {
        let line = job.table(table);
        assert_eq!(line["checkpoint_version"], line["version_after"], "{line}");
        let version = line["checkpoint_version"].as_u64().unwrap();
        let log = core.table_dir(table).join("_delta_log");
        assert!(
            log.join(format!("{version:020}.checkpoint.parquet"))
                .is_file(),
            "{table}: a checkpoint at {version}"
        );
        let last: Value =
            serde_json::from_slice(&std::fs::read(log.join("_last_checkpoint")).unwrap()).unwrap();
        assert_eq!(last["version"], version, "{last}");
        checkpoints.insert(table, version);
    }
    check(start, 1_019, "a checkpoint").await;

    // 5. Day 6 started whole, day 5 sealed; then a txn-only append in the
    // tail.
    grow_from(&dir, &chain, start, 1_020, 1_021).await;
    let run = derive(&dir, HISTORY_ARGS, &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            steps(&[("whole", &day(6)), ("seal", &day(5))]),
            "{run:?}"
        );
    }
    check(start, 1_021, "after the checkpoint").await;
    grow_from(&dir, &chain, start, 1_022, 1_023).await;
    let run = derive(&dir, HISTORY_ARGS, &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(run.steps(table), steps(&[("append", &day(6))]), "{run:?}");
        let line = run.date_line(table, "append", &day(6));
        assert_eq!(line["rows"], 0, "{line}");
        let version = line["delta_version"].as_u64().unwrap();
        let expected = records(1, 1_023, &day(1), start as i64);
        assert_txn_only(&core, table, version, &expected).await;
    }
    check(start, 1_023, "a txn-only append in the tail").await;

    // 6. The lake is built again from block 1,000: another `blocks` table,
    // which the run is told to adopt. The adopt commit holds the new
    // metadata and the four records alone; then day 1 is refilled from
    // block 1,000: one commit that replaces every file of the date
    // (`dataChange: true` removes and adds), the head and the low date
    // unchanged and `first` moved down to 1,000.
    let mut before = Vec::new();
    for table in TABLES {
        before.push(DerivedTable::open(&core, table).await);
    }
    let recorded = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    std::fs::remove_dir_all(dir.lake().dir()).unwrap();
    grow(&dir, &chain, 1_000, 1_023).await;
    let source = DerivedTable::open(&dir.lake(), "blocks").await.table_id;
    assert_ne!(source, recorded, "the lake was built again");
    let mut args = vec!["--adopt-source"];
    args.extend(HISTORY_ARGS);
    let run = derive(&dir, &args, &[]).await;
    assert_clean(&run);
    let adopted = run.of("source_adopted");
    assert_eq!(adopted.len(), 2, "{run:?}");
    for (table, before) in TABLES.iter().zip(&before) {
        let table = *table;
        let line = adopted
            .iter()
            .find(|line| line["table"] == table)
            .unwrap_or_else(|| panic!("{table} adopts: {run:?}"));
        assert_eq!(
            (&line["recorded"], &line["source"], &line["reason"]),
            (
                &json!(recorded),
                &json!(source),
                &json!("`--adopt-source` was given, and the new lake holds the table's head block")
            ),
            "{line}"
        );
        let adopt = line["delta_version"].as_u64().unwrap();
        assert_eq!(adopt, before.version + 1, "{line}");
        let kinds = action_kinds(&core, table, adopt).await;
        let expected: BTreeSet<String> = ["commitInfo", "metaData", "txn"].map(String::from).into();
        assert_eq!(kinds, expected, "{table} {adopt}");
        let log = log_actions(&core, table).await;
        let unchanged = records(1, 1_023, &day(1), start as i64);
        assert_eq!(
            records_of_commit(&log[&adopt]),
            unchanged,
            "{table} {adopt}"
        );
        let of = |kind: &str| log[&adopt].iter().find_map(|action| action.get(kind));
        assert_eq!(
            of("metaData").unwrap()["configuration"]["fireparq.derive.sourceTableId"],
            json!(source),
            "{table} {adopt}"
        );
        assert_eq!(
            of("commitInfo").unwrap()["fireparq.derive.step"],
            "adopt",
            "{table} {adopt}"
        );

        assert_eq!(run.steps(table), steps(&[("refill", &day(1))]), "{run:?}");
        let refill = run.date_line(table, "refill", &day(1));
        let removed: BTreeSet<&str> = before
            .files_of(&day(1))
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        let counts = oracle.counts(table, 1_000, 1_003);
        assert_eq!(
            (
                &refill["table"],
                &refill["kind"],
                &refill["blocks"],
                &refill["data_change"],
                &refill["rows"],
                &refill["candidates"],
                &refill["rejected"],
                &refill["files_removed"],
                &refill["rows_removed"]
            ),
            (
                &json!(table),
                &json!("refill"),
                &json!([1_000, 1_003]),
                &json!(true),
                &json!(oracle.rows_in(table, 1_000, 1_003).len()),
                &json!(counts.candidates),
                &counts.rejected_json(),
                &json!(removed.len()),
                &json!(oracle.rows_in(table, start, 1_003).len())
            ),
            "{refill}"
        );
        assert_eq!(
            (&refill["attempts"], &refill["reads"], &refill["recovered"]),
            (&json!(1), &json!(1), &json!(false)),
            "{refill}"
        );
        assert!(refill["seconds"].is_number(), "{refill}");
        assert!(
            refill["rows"].as_u64() > refill["rows_removed"].as_u64(),
            "{refill}"
        );
        let version = refill["delta_version"].as_u64().unwrap();
        assert_eq!(version, adopt + 1, "{refill}");
        let actions = &log[&version];
        let info = actions.iter().find_map(|action| action.get("commitInfo"));
        let info = info.unwrap_or_else(|| panic!("{table} {version}: {actions:?}"));
        assert_eq!(
            (
                &info["fireparq.derive.step"],
                &info["operation"],
                &info["operationParameters"]["predicate"]
            ),
            (
                &json!("refill"),
                &json!("WRITE"),
                &json!(format!("date = '{}'", day(1)))
            ),
            "{info}"
        );
        let adds = actions.iter().filter(|action| action.get("add").is_some());
        assert_eq!(json!(adds.count()), refill["files"], "{refill}");
        assert!(refill["files"].as_u64().unwrap() >= 1, "{refill}");
        let removes: BTreeSet<&str> = actions
            .iter()
            .filter_map(|action| action.get("remove")?["path"].as_str())
            .collect();
        assert_eq!(
            removes, removed,
            "{table}: the refill removes day 1's files"
        );
        let changes = file_actions(&core, table, version).await;
        assert!(
            changes.iter().all(|(_, data_change)| *data_change),
            "a refill changes data: {changes:?}"
        );
        assert_eq!(
            records_of_commit(actions),
            records(1, 1_023, &day(1), 1_000),
            "{table} {version}"
        );
        let line = run.table(table);
        assert_eq!(
            (
                &line["head"],
                &line["low"],
                &line["first"],
                &line["refill_pending"],
                &line["backfill_remaining_dates"]
            ),
            (
                &json!(1_023),
                &json!(day(1)),
                &json!(1_000),
                &json!(false),
                &json!(0)
            ),
            "{line}"
        );
        let after = DerivedTable::open(&core, table).await;
        for file in after.files_of(&day(1)) {
            assert_eq!(file.kind.as_deref(), Some("whole"), "{file:?}");
        }
    }
    check(1_000, 1_023, "a refill").await;

    // 7. A rebuild replaces every date of erc20_transfers (`dataChange:
    // true` removes), newest first.
    #[cfg(debug_assertions)]
    let erc20_version = {
        let before = DerivedTable::open(&core, ERC20).await;
        let run = derive(&dir, HISTORY_ARGS, &[BUMP]).await;
        assert_clean(&run);
        let mut expected = vec![("start".to_owned(), day(6))];
        expected.extend((1..=5).rev().map(|n| ("backfill".to_owned(), day(n))));
        assert_eq!(run.steps(ERC20), expected, "{run:?}");
        assert!(run.steps(NATIVE).is_empty(), "{run:?}");
        for line in run.dates(ERC20) {
            let date = line["date"].as_str().unwrap();
            assert_eq!(line["data_change"], true, "{line}");
            assert_eq!(line["files_removed"], before.files_of(date).len(), "{line}");
            assert_eq!(line["rows_removed"], before.records_of(date), "{line}");
            let version = line["delta_version"].as_u64().unwrap();
            let actions = file_actions(&core, ERC20, version).await;
            assert!(
                actions
                    .iter()
                    .any(|(kind, data_change)| kind == "remove" && *data_change),
                "{date} is replaced: {actions:?}"
            );
        }
        2
    };
    #[cfg(not(debug_assertions))]
    let erc20_version = 1;
    let all = wants(erc20_version, 1_000, 1_023);
    let read = [(ERC20, &all[0]), (NATIVE, &all[1])];
    assert_reads(&core, duckdb.as_ref(), &read, "the end").await;

    // 8. The JSON entries below the checkpoint deleted, as a log cleanup
    // does: both readers start from the checkpoint and read the same.
    for (table, checkpoint) in &checkpoints {
        let log = core.table_dir(table).join("_delta_log");
        for version in 0..*checkpoint {
            std::fs::remove_file(log.join(format!("{version:020}.json"))).unwrap();
        }
    }
    assert_reads(&core, duckdb.as_ref(), &read, "from the checkpoint").await;
}

// ---------------------------------------------------------------------------
// 2. Quoted columns and exact sums.

/// Per value of `key`, the rows and the exact sum of their `amount`.
fn sums_by(rows: &Rows, key: &str) -> BTreeMap<String, (String, String)> {
    let mut sums: BTreeMap<String, (u64, BigUint)> = BTreeMap::new();
    for row in rows.objects() {
        let entry = sums
            .entry(row[key].as_str().unwrap().to_owned())
            .or_default();
        entry.0 += 1;
        entry.1 += row["amount"].as_str().unwrap().parse::<BigUint>().unwrap();
    }
    sums.into_iter()
        .map(|(key, (n, sum))| (key, (n.to_string(), sum.to_string())))
        .collect()
}

/// DuckDB sums the decimal `amount` of both tables exactly through
/// `BIGNUM`, per `contract_address` and per the quoted `"from"` and `"to"`,
/// equal to the oracle's `BigUint` sums; the tables hold amounts above
/// 2^128, up to 2^256 - 1.
#[tokio::test(flavor = "multi_thread")]
async fn duckdb_sums_amounts_above_2_128_exactly_as_bignum_by_quoted_from_and_to() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_007));
    grow(&dir, &chain, 1_000, 1_007).await;
    assert_clean(&derive(&dir, &[], &[]).await);
    let all = [ERC20, NATIVE].map(|table| want(&oracle, &chain, table, 1, 1_000, 1_007));
    assert_reads(
        &dir.core(),
        None,
        &[(ERC20, &all[0]), (NATIVE, &all[1])],
        "derived",
    )
    .await;

    let wide = BigUint::from(1u8) << 128;
    let above = |rows: &Rows| {
        let amounts = rows.column("amount");
        let amounts = amounts
            .iter()
            .map(|a| a.as_str().unwrap().parse::<BigUint>());
        amounts
            .filter(|amount| *amount.as_ref().unwrap() >= wide)
            .count()
    };
    for (table, want) in [(ERC20, &all[0]), (NATIVE, &all[1])] {
        assert!(above(&want.rows) >= 4, "{table} has amounts above 2^128");
        assert!(want.rows.find(&[("amount", json!(U256_MAX))]).len() >= 4);
    }

    let Some(duckdb) = DuckDb::open(dir.path()) else {
        return;
    };
    if duckdb_major(&duckdb) < 2 {
        eprintln!(
            "skipping BIGNUM: DuckDB {} is older than 2.0",
            duckdb.version
        );
        return;
    }
    let core = dir.core();
    let groups: [(&str, &str, &Rows); 5] = [
        (ERC20, "contract_address", &all[0].rows),
        (ERC20, "from", &all[0].rows),
        (ERC20, "to", &all[0].rows),
        (NATIVE, "from", &all[1].rows),
        (NATIVE, "to", &all[1].rows),
    ];
    let mut sql = String::new();
    for (table, key, _) in groups {
        sql.push_str(&format!(
            "SELECT '{table}.{key}' AS q, \"{key}\" AS k, CAST(count(*) AS VARCHAR) AS n, \
             CAST(sum(amount::BIGNUM) AS VARCHAR) AS total FROM {} GROUP BY \"{key}\";\n",
            scan(&core, table, None)
        ));
    }
    for table in TABLES {
        sql.push_str(&format!(
            "SELECT '{table}' AS q, CAST(sum(amount::BIGNUM) AS VARCHAR) AS total, \
             CAST(max(amount::BIGNUM) AS VARCHAR) AS largest, \
             CAST(count(*) FILTER (WHERE amount::BIGNUM >= '{wide}'::BIGNUM) AS VARCHAR) AS above \
             FROM {};\n",
            scan(&core, table, None)
        ));
    }
    let found = duckdb.query(&sql);
    for (table, key, rows) in groups {
        let read: BTreeMap<String, (String, String)> = found[&format!("{table}.{key}")]
            .iter()
            .map(|row| {
                let cell = |name: &str| row[name].as_str().unwrap().to_owned();
                (cell("k"), (cell("n"), cell("total")))
            })
            .collect();
        assert_eq!(read, sums_by(rows, key), "{table} by \"{key}\"");
    }
    for (table, want) in [(ERC20, &all[0]), (NATIVE, &all[1])] {
        let row = &found[table][0];
        let total: BigUint = want
            .rows
            .column("amount")
            .iter()
            .map(|amount| amount.as_str().unwrap().parse::<BigUint>().unwrap())
            .sum();
        assert_eq!(row["total"], json!(total.to_string()), "{table}: {row}");
        assert_eq!(row["largest"], json!(U256_MAX), "{table}: {row}");
        assert_eq!(
            row["above"],
            json!(above(&want.rows).to_string()),
            "{table}"
        );
    }
}

// ---------------------------------------------------------------------------
// 3. Partition pruning and statistics.

/// The `Scanning Files` value (`read/total`) of the Delta scan in a DuckDB
/// JSON profile (as `engine_compat.rs` reads it).
fn scanning_files(profile: &Value) -> Option<String> {
    if let Some(files) = profile["extra_info"]["Scanning Files"].as_str() {
        return Some(files.to_string());
    }
    ["children", "operator"]
        .iter()
        .filter_map(|key| profile[*key].as_array())
        .flatten()
        .find_map(scanning_files)
}

/// Runs `select` (tagged `n`) with DuckDB's profiling on and returns its
/// rows and the files its Delta scan read of all.
fn profiled(duckdb: &DuckDb, cwd: &Path, name: &str, select: &str) -> (Vec<Value>, String) {
    let profile = cwd.join(format!("profile-{name}.json"));
    let rows = duckdb.query(&format!(
        "SET enable_profiling = 'json'; SET profiling_output = '{}'; {select} \
         PRAGMA disable_profiling;",
        profile.display()
    ));
    let profile: Value = serde_json::from_slice(&std::fs::read(&profile).unwrap()).unwrap();
    let files = scanning_files(&profile).unwrap_or_else(|| panic!("no Delta scan: {profile}"));
    (rows.get("n").cloned().unwrap_or_default(), files)
}

/// The microseconds of an `add.stats` timestamp.
fn stats_micros(value: &Value) -> i64 {
    let text = value
        .as_str()
        .unwrap_or_else(|| panic!("a timestamp: {value}"));
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap_or_else(|error| panic!("{text}: {error}"))
        .timestamp_micros()
}

/// `date` prunes by partition and `block_num` by the files' statistics: a
/// date-bounded DuckDB query scans only that date's files, a `block_num`
/// range inside one date scans only the files whose bounds overlap it (one
/// file per block here, `--file-rows 1`), delta-rs's partition pruning lists
/// the date's files, and each file's `add.stats` hold its exact row count,
/// bounds and null counts of `block_num` and `timestamp`, and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_query_reads_only_its_files_and_a_block_range_skips_files_by_stats() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_011));
    grow(&dir, &chain, 1_000, 1_011).await;
    assert_clean(&derive(&dir, &["--file-rows", "1"], &[]).await);
    let core = dir.core();
    let all = [ERC20, NATIVE].map(|table| want(&oracle, &chain, table, 1, 1_000, 1_011));
    let duckdb = DuckDb::open(dir.path());
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &all[0]), (NATIVE, &all[1])],
        "derived",
    )
    .await;
    let date = chain.day(2);
    let (first, last) = (chain.first_of(2) + 1, chain.first_of(2) + 2);

    for (table, want) in [(ERC20, &all[0]), (NATIVE, &all[1])] {
        let derived = DerivedTable::open(&core, table).await;
        let of_date = derived.files_of(&date);
        assert_eq!(of_date.len(), 4, "{table}: a file per block of {date}");
        assert_eq!(derived.files.len(), 12, "{table}: a file per block");

        // delta-rs prunes by partition.
        let mut paths: Vec<String> = of_date.iter().map(|file| file.path.clone()).collect();
        paths.sort();
        assert_eq!(
            delta_day_files(derived.delta(), &date).await,
            paths,
            "{table}"
        );

        // Each file's statistics are its rows'.
        let log = log_actions(&core, table).await;
        let stats_of: BTreeMap<&str, Value> = log
            .values()
            .flatten()
            .filter_map(|action| {
                let add = action.get("add")?;
                let stats = serde_json::from_str(add["stats"].as_str()?).unwrap();
                Some((add["path"].as_str()?, stats))
            })
            .collect();
        for file in &derived.files {
            let (rows, _) = derived.read_file(file).await;
            let stats = &stats_of[file.path.as_str()];
            let blocks = rows.column("block_num");
            let blocks: Vec<i64> = blocks.iter().map(|b| b.as_i64().unwrap()).collect();
            let times = rows.column("timestamp");
            let times: Vec<i64> = times.iter().map(|t| t.as_i64().unwrap()).collect();
            assert_eq!(stats["numRecords"], rows.len(), "{}: {stats}", file.path);
            for (bound, block, time) in [
                (
                    "minValues",
                    blocks.iter().min(),
                    times.iter().min().copied(),
                ),
                (
                    "maxValues",
                    blocks.iter().max(),
                    times.iter().max().copied(),
                ),
            ] {
                let keys: BTreeSet<&str> = stats[bound]
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect();
                assert_eq!(keys, BTreeSet::from(["block_num", "timestamp"]), "{stats}");
                assert_eq!(
                    stats[bound]["block_num"].as_i64().as_ref(),
                    block,
                    "{stats}"
                );
                assert_eq!(Some(stats_micros(&stats[bound]["timestamp"])), time);
            }
            assert_eq!(
                stats["nullCount"],
                json!({"block_num": 0, "timestamp": 0}),
                "{stats}"
            );
        }

        let Some(duckdb) = duckdb.as_ref() else {
            continue;
        };
        let from = scan(&core, table, None);
        let total = derived.files.len();
        let (rows, files) = profiled(
            duckdb,
            dir.path(),
            &format!("{table}-date"),
            &format!(
                "SELECT 'n' AS q, CAST(count(*) AS VARCHAR) AS n FROM {from} \
                 WHERE date = DATE '{date}';"
            ),
        );
        assert_eq!(
            rows[0]["n"],
            json!(want.rows.of_date(&date).len().to_string())
        );
        assert_eq!(files, format!("{}/{total}", of_date.len()), "{table}: date");

        let overlapping = derived
            .files
            .iter()
            .filter(|file| {
                let (low, high) = file.blocks();
                low <= last as i64 && first as i64 <= high
            })
            .count();
        assert!(
            (1..of_date.len()).contains(&overlapping),
            "{table}: the range is inside one date and skips some of its files"
        );
        let (rows, files) = profiled(
            duckdb,
            dir.path(),
            &format!("{table}-blocks"),
            &format!(
                "SELECT 'n' AS q, CAST(count(*) AS VARCHAR) AS n FROM {from} \
                 WHERE block_num BETWEEN {first} AND {last};"
            ),
        );
        let expected = want.rows.in_blocks(first, last).len();
        assert_eq!(rows[0]["n"], json!(expected.to_string()), "{table}");
        assert_eq!(files, format!("{overlapping}/{total}"), "{table}: blocks");
    }
}

// ---------------------------------------------------------------------------
// 4. The files themselves.

/// One column as docs/schemas/evm-core.md documents it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DocColumn {
    name: String,
    /// The Delta type: `long`, `string`, `timestamp`, `date`.
    delta_type: String,
    nullable: bool,
    partition: bool,
}

/// The columns of `table`, parsed from the generated
/// docs/schemas/evm-core.md: the rows of the column table of its section.
fn documented_columns(table: &str) -> Vec<DocColumn> {
    let section = EVM_CORE_MD
        .split(&format!("\n## `{table}`\n"))
        .nth(1)
        .unwrap_or_else(|| panic!("evm-core.md has no section of {table}"))
        .split("\n## ")
        .next()
        .unwrap();
    let columns: Vec<DocColumn> = section
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(|line| {
            let cells: Vec<&str> = line.trim_matches('|').split(" | ").map(str::trim).collect();
            let partition = cells[1].ends_with("(partition)");
            DocColumn {
                name: cells[0].trim_matches('`').to_owned(),
                delta_type: cells[1]
                    .trim_end_matches("(partition)")
                    .trim()
                    .trim_matches('`')
                    .to_owned(),
                nullable: match cells[2] {
                    "no" => false,
                    "yes" => true,
                    other => panic!("{table}: nullable `{other}` in {line}"),
                },
                partition,
            }
        })
        .collect();
    assert_eq!(columns.len(), 15, "{table}: {columns:?}");
    columns
}

/// The Arrow type a data file stores a Delta type as.
fn arrow_type(delta_type: &str) -> DataType {
    match delta_type {
        "long" => DataType::Int64,
        "string" => DataType::Utf8,
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        other => panic!("no stored column is of type {other}"),
    }
}

/// The DuckDB type `delta_scan` reads a Delta type as.
fn duckdb_type(delta_type: &str) -> &'static str {
    match delta_type {
        "long" => "BIGINT",
        "string" => "VARCHAR",
        "timestamp" => "TIMESTAMP WITH TIME ZONE",
        "date" => "DATE",
        other => panic!("no column is of type {other}"),
    }
}

/// Asserts what every active file of `derived` must be, and returns, per
/// file, the rows of its row groups: ZSTD on every column chunk, row groups
/// of at most 65,536 rows with `block_num` declared as their sort and its
/// statistics their bounds, a Bloom filter on exactly the table's
/// [`BLOOM_COLUMNS`] that holds every value of its row group, the two footer
/// keys, and the stored columns of evm-core.md, without `date`, in their
/// Arrow types and nullability.
async fn assert_files(root: &Root, derived: &DerivedTable) -> Vec<Vec<usize>> {
    let table = derived.name.as_str();
    let documented = documented_columns(table);
    let stored: Vec<&DocColumn> = documented.iter().filter(|c| !c.partition).collect();
    let expected_schema: Vec<(String, DataType, bool)> = stored
        .iter()
        .map(|c| (c.name.clone(), arrow_type(&c.delta_type), c.nullable))
        .collect();
    let blooms: BTreeSet<String> = BLOOM_COLUMNS
        .iter()
        .filter(|name| stored.iter().any(|c| c.name == **name))
        .map(|name| (*name).to_owned())
        .collect();
    let block_num = stored.iter().position(|c| c.name == "block_num").unwrap();
    assert!(!derived.files.is_empty(), "{table} has files");
    let mut groups_of_files = Vec::new();
    for file in &derived.files {
        let context = format!("{table}/{}", file.path);
        let (rows, footer) = derived.read_file(file).await;
        assert_eq!(
            footer.get(TABLE_KEY).map(String::as_str),
            Some(table),
            "{context}: {footer:?}"
        );
        let version = file.decoder_version.expect("a decoder version tag");
        assert_eq!(
            footer.get(DECODER_VERSION_KEY),
            Some(&version.to_string()),
            "{context}: {footer:?}"
        );

        let path = root.table_dir(table).join(&file.path);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let schema: Vec<(String, DataType, bool)> = builder
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
            .collect();
        assert_eq!(schema, expected_schema, "{context}");
        assert!(
            !schema.iter().any(|(name, _, _)| name == "date"),
            "{context}"
        );

        let options = ReadOptionsBuilder::new()
            .with_reader_properties(
                ReaderProperties::builder()
                    .set_read_bloom_filter(true)
                    .build(),
            )
            .build();
        let reader =
            SerializedFileReader::new_with_options(std::fs::File::open(&path).unwrap(), options)
                .unwrap();
        let metadata = reader.metadata();
        let mut offset = 0;
        let mut groups = Vec::new();
        for index in 0..metadata.num_row_groups() {
            let group = metadata.row_group(index);
            let n = usize::try_from(group.num_rows()).unwrap();
            assert!((1..=ROW_GROUP_ROWS).contains(&n), "{context}: {n} rows");
            groups.push(n);
            let sorting = group.sorting_columns().expect("a declared sort");
            assert_eq!(sorting.len(), 1, "{context}");
            assert_eq!(sorting[0].column_idx, block_num as i32, "{context}");
            assert!(!sorting[0].descending, "{context}");
            let group_reader = reader.get_row_group(index).unwrap();
            let mut filtered = BTreeSet::new();
            for (at, column) in group.columns().iter().enumerate() {
                let name = column.column_path().string();
                assert!(
                    matches!(column.compression(), Compression::ZSTD(_)),
                    "{context}: {name} is {:?}",
                    column.compression()
                );
                let filter = group_reader.get_column_bloom_filter(at);
                assert_eq!(
                    filter.is_some(),
                    column.bloom_filter_offset().is_some(),
                    "{context}: {name}"
                );
                if let Some(filter) = filter {
                    filtered.insert(name.clone());
                    for row in offset..offset + n {
                        let value = rows.value(row, &name).as_str().unwrap();
                        assert!(filter.check(value), "{context}: {name} {value}");
                    }
                }
                if name == "block_num" {
                    let Some(Statistics::Int64(stats)) = column.statistics() else {
                        panic!("{context}: block_num statistics");
                    };
                    let blocks: Vec<i64> = (offset..offset + n)
                        .map(|row| rows.value(row, "block_num").as_i64().unwrap())
                        .collect();
                    assert_eq!(stats.min_opt(), blocks.iter().min(), "{context}");
                    assert_eq!(stats.max_opt(), blocks.iter().max(), "{context}");
                }
            }
            assert_eq!(filtered, blooms, "{context}: row group {index}");
            offset += n;
        }
        assert_eq!(offset, rows.len(), "{context}");
        assert_eq!(file.records, Some(rows.len() as u64), "{context}");
        groups_of_files.push(groups);
    }
    groups_of_files
}

/// The data files of both tables are what design §4.5 and evm-core.md say:
/// ZSTD, row groups of at most 65,536 rows sorted by `block_num`, Bloom
/// filters on exactly `tx_hash`, `contract_address`, `from` and `to` (no
/// `contract_address` in `native_transfers`), the footer keys of the table
/// and its decoder version, no `date` column, and the Arrow type and
/// nullability of every column of the generated schema document; delta-rs
/// and DuckDB read the same types.
#[tokio::test(flavor = "multi_thread")]
async fn derived_files_are_zstd_with_bloom_filters_footer_keys_and_the_documented_schema() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_011));
    grow(&dir, &chain, 1_000, 1_011).await;
    assert_clean(&derive(&dir, &["--file-rows", "10"], &[]).await);
    let core = dir.core();
    let all = [ERC20, NATIVE].map(|table| want(&oracle, &chain, table, 1, 1_000, 1_011));
    let duckdb = DuckDb::open(dir.path());
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &all[0]), (NATIVE, &all[1])],
        "derived",
    )
    .await;

    let mut sql = String::new();
    for table in TABLES {
        let documented = documented_columns(table);
        let derived = DerivedTable::open(&core, table).await;
        // The Delta schema is the document's, `date` its partition column.
        let delta: Vec<(String, String, bool)> = documented
            .iter()
            .map(|c| (c.name.clone(), c.delta_type.clone(), c.nullable))
            .collect();
        assert_eq!(derived.schema, delta, "{table}");
        assert_eq!(
            derived.partition_columns,
            vec!["date".to_owned()],
            "{table}"
        );
        let partitions: Vec<&str> = documented
            .iter()
            .filter(|c| c.partition)
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(partitions, vec!["date"], "{table}");
        let groups = assert_files(&core, &derived).await;
        assert!(groups.len() > 3, "{table}: several files");
        sql.push_str(&format!(
            "SELECT '{table}' AS q, column_name, column_type FROM (DESCRIBE SELECT * FROM {});\n",
            scan(&core, table, None)
        ));
    }
    let Some(duckdb) = duckdb else {
        return;
    };
    let found = duckdb.query(&sql);
    for table in TABLES {
        let read: Vec<(String, String)> = found[table]
            .iter()
            .map(|row| {
                let cell = |name: &str| row[name].as_str().unwrap().to_owned();
                (cell("column_name"), cell("column_type"))
            })
            .collect();
        let expected: Vec<(String, String)> = documented_columns(table)
            .iter()
            .map(|c| (c.name.clone(), duckdb_type(&c.delta_type).to_owned()))
            .collect();
        assert_eq!(read, expected, "{table}");
    }
}

/// The 32-byte topic of the 20-byte address `address`.
fn topic_of(address: &str) -> String {
    format!("0x{}{}", "00".repeat(12), address.trim_start_matches("0x"))
}

/// A date of more than 65,536 rows in one file is written in row groups of
/// 65,536 rows and one of the rest, each with its Bloom filters and
/// statistics; every row is read back as it was emitted.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_of_more_than_65_536_rows_is_written_in_row_groups_of_65_536() {
    use fireparq_derive::tables::testing::{address, block_id, tx_hash, word, Log};
    use fireparq_derive::testing::Chain;
    const ROWS: i64 = 70_000;
    const BLOCK: i64 = 101;
    let lake = SmallLake::new();
    let time = lake.chain.time_of(BLOCK);
    let from = |at: i64| format!("0x{:040x}", (1u128 << 120) + at as u128);
    let to = |at: i64| format!("0x{:040x}", (2u128 << 120) + at as u128);
    // Block 101 has one transaction, which succeeded: it emits the rows,
    // and nothing else of the date is a candidate or a call.
    lake.flush_with(100, BLOCK, |rows| {
        rows.logs.clear();
        rows.calls.clear();
        for at in 0..ROWS {
            let mut log = Log::transfer(at, 0, 0, word(at as u128 + 1))
                .topic(1, Some(topic_of(&from(at))))
                .topic(2, Some(topic_of(&to(at))))
                .of(BLOCK, 0, at);
            log.timestamp = time;
            log.ordinal = 1_000 + at;
            rows.logs.push(log);
        }
    })
    .await;
    let run = lake.derive(&[], &[]).await;
    assert_clean(&run);
    let line = run.date_line(ERC20, "start", &lake.chain.date_of(100).to_string());
    assert_eq!(line["rows"], ROWS, "{line}");

    let date = lake.chain.date_of(BLOCK).to_string();
    let mut expected = Rows::new(&ERC20_COLUMNS);
    for at in 0..ROWS {
        expected.push(vec![
            json!(BLOCK),
            json!(block_id(BLOCK)),
            json!(time),
            json!(tx_hash(BLOCK, 0)),
            json!(0),
            json!(at),
            json!(at),
            json!(1_000 + at),
            json!(address(0xcc)),
            json!(from(at)),
            json!(to(at)),
            json!((at + 1).to_string()),
            json!(Chain::sender(BLOCK, 0)),
            json!(Chain::recipient(BLOCK, 0)),
            json!(date),
        ]);
    }
    // The lake starts at block 100, the first block of the date: the start
    // derived the date from it.
    assert_eq!(lake.chain.date_of(100), lake.chain.date_of(BLOCK));
    let low = date.clone();
    let erc20 = Want {
        rows: expected,
        progress: (1, BLOCK, low.clone(), 100),
    };
    let native = Want {
        rows: Rows::new(columns_of(NATIVE)),
        progress: (1, BLOCK, low, 100),
    };
    let root = lake.output();
    assert_reads(
        &root,
        None,
        &[(ERC20, &erc20), (NATIVE, &native)],
        "derived",
    )
    .await;

    let derived = DerivedTable::open(&root, ERC20).await;
    assert_eq!(derived.files.len(), 1, "{derived:?}");
    let groups = assert_files(&root, &derived).await;
    assert_eq!(
        groups,
        vec![vec![ROW_GROUP_ROWS, ROWS as usize - ROW_GROUP_ROWS]]
    );
}

// ---------------------------------------------------------------------------
// 5. The SQL of docs/derived-tables.md and docs/reading-tables.md.

/// The placeholder root of docs/derived-tables.md's queries.
const DOC_ROOT: &str = "s3://\u{2026}/core";

/// The root of docs/reading-tables.md's consistent read.
const READING_ROOT: &str = "s3://eth-core-v1-datasets";

/// `sql` with `from` replaced by `to`; `from` must be in it.
#[track_caller]
fn substitute(sql: &str, from: &str, to: &str) -> String {
    assert!(sql.contains(from), "`{from}` in {sql}");
    sql.replace(from, to)
}

/// `statement` (one query, `;` last) as a query whose rows carry the tag
/// `tag` and every column as text.
fn tagged(tag: &str, statement: &str) -> String {
    let statement = statement.trim_end().trim_end_matches(';');
    format!("SELECT '{tag}' AS q, COLUMNS(*)::VARCHAR FROM (\n{statement}\n);\n")
}

/// The rows DuckDB returned under `tag`, without the tag.
fn returned(found: &BTreeMap<String, Vec<Value>>, tag: &str) -> Vec<Value> {
    let rows = found.get(tag).cloned().unwrap_or_default();
    rows.into_iter()
        .map(|mut row| {
            row.as_object_mut().unwrap().remove("q");
            row
        })
        .collect()
}

/// A row of the documented `transfers` view: `kind` and its columns, as
/// text, NULL where a column is the other table's.
type Transfer = BTreeMap<String, Value>;

const TRANSFER_COLUMNS: [&str; 15] = [
    "block_num",
    "block_id",
    "timestamp",
    "date",
    "tx_hash",
    "tx_index",
    "ordinal",
    "contract_address",
    "from",
    "to",
    "amount",
    "tx_from",
    "tx_to",
    "block_index",
    "call_index",
];

/// Both tables as the `transfers` view gives them.
fn transfers(erc20: &Rows, native: &Rows) -> Vec<Transfer> {
    let mut all = Vec::new();
    for (kind, rows) in [("erc20", erc20), ("native", native)] {
        for row in rows.objects() {
            let mut transfer = Transfer::new();
            transfer.insert("kind".to_owned(), json!(kind));
            for column in TRANSFER_COLUMNS {
                let cell = row.get(column).map(text).unwrap_or(Value::Null);
                transfer.insert(column.to_owned(), cell);
            }
            all.push(transfer);
        }
    }
    all
}

fn int(transfer: &Transfer, column: &str) -> i64 {
    transfer[column].as_str().unwrap().parse().unwrap()
}

/// `(block_num, tx_index, ordinal)`: the documented order of the view.
fn execution_order(transfer: &Transfer) -> (i64, i64, i64) {
    (
        int(transfer, "block_num"),
        int(transfer, "tx_index"),
        int(transfer, "ordinal"),
    )
}

fn pick(transfer: &Transfer, columns: &[&str]) -> Value {
    Value::Object(
        columns
            .iter()
            .map(|column| ((*column).to_owned(), transfer[*column].clone()))
            .collect(),
    )
}

/// Every statement of docs/derived-tables.md's Example queries runs against
/// a derived root and returns what the text says, computed from the oracle:
/// the two views registered by the documented lines, the union view (read
/// whole: every row of both tables, its NULLs, its total order), Q1 to Q6
/// with their literals (date, block, WETH, USDT) replaced by values of the
/// synthetic chain, Q6 giving the four progress records and no row for a
/// root whose tables hold nothing yet; and docs/reading-tables.md's
/// consistent read bounds both tables by the smaller head, which differ here
/// (native_transfers is two blocks ahead). Q3 and Q4 need DuckDB 2.0
/// (`BIGNUM`).
#[tokio::test(flavor = "multi_thread")]
async fn the_example_queries_of_derived_tables_md_return_what_the_text_says() {
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 4);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_011));
    grow(&dir, &chain, 1_000, 1_009).await;
    assert_clean(&derive(&dir, &[], &[]).await);
    grow(&dir, &chain, 1_010, 1_011).await;
    let run = derive(&dir, &["--tables", NATIVE], &[]).await;
    assert_clean(&run);
    assert!(run.steps(ERC20).is_empty(), "{run:?}");
    let core = dir.core();
    let erc20 = want(&oracle, &chain, ERC20, 1, 1_000, 1_009);
    let native = want(&oracle, &chain, NATIVE, 1, 1_000, 1_011);
    let duckdb = DuckDb::open(dir.path());
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &erc20), (NATIVE, &native)],
        "derived",
    )
    .await;

    let blocks = section_sql(DERIVED_TABLES_MD, "Example queries");
    assert_eq!(blocks.len(), 8, "{blocks:?}");
    assert_eq!(
        blocks[0],
        format!(
            "CREATE OR REPLACE VIEW erc20_transfers AS SELECT * FROM delta_scan('{DOC_ROOT}/erc20_transfers');\n\
             CREATE OR REPLACE VIEW native_transfers AS SELECT * FROM delta_scan('{DOC_ROOT}/native_transfers');"
        )
    );
    assert!(
        blocks[1].starts_with("CREATE OR REPLACE VIEW transfers AS"),
        "{}",
        blocks[1]
    );
    for (n, block) in blocks[2..].iter().enumerate() {
        assert!(block.starts_with(&format!("-- Q{}.", n + 1)), "{block}");
        assert!(block.ends_with(';'), "{block}");
    }
    let reading = section_sql(READING_TABLES_MD, "Derived tables");
    assert_eq!(reading.len(), 1, "{reading:?}");

    // A root whose tables hold nothing yet: the first run refuses its open
    // date (a block served at `BASE` detail), and both tables are created
    // with no progress record and no file.
    let (empty_lake, empty) = (dir.root("empty-lake"), dir.root("empty-core"));
    let mut base = chain.blocks(1_000..=1_005);
    base[5].detail_level = eth::block::DetailLevel::DetaillevelBase as i32;
    let how = Build::default().flushing_every(6);
    build(&empty_lake, dir.path(), &base, &how).await;
    let refused = derive_core(dir.path(), &empty_lake, &empty, &[], &[]).await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
    assert!(refused.of("date").is_empty(), "{refused:?}");
    for table in TABLES {
        let read = DerivedTable::open(&empty, table).await;
        assert!(read.progress.is_empty(), "{table}: {:?}", read.progress);
        assert!(read.files.is_empty(), "{table}: {read:?}");
    }

    let Some(duckdb) = duckdb else {
        return;
    };
    let bignum = duckdb_major(&duckdb) >= 2;
    if !bignum {
        eprintln!(
            "skipping Q3 and Q4: DuckDB {} has no BIGNUM",
            duckdb.version
        );
    }

    let root = core.url();
    let at_root = |sql: &str| substitute(sql, DOC_ROOT, &root);
    let (d2, d3) = (chain.day(2), chain.day(3));
    let on_d2 = |sql: &str| substitute(sql, "DATE '2026-11-28'", &format!("DATE '{d2}'"));
    const WETH: &str = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2";
    const USDT: &str = "0xdac17f958d2ee523a2206206994597c13d831ec7";
    let b5 = chain.first_of(2) + 1;
    let usdt = token(chain.first_of(2), tx::CATALOGUE);
    let addresses = [zero_address(), created(chain.first_of(2) + 2)];

    let mut sql = at_root(&blocks[0]);
    sql.push('\n');
    sql.push_str(&blocks[1]);
    sql.push('\n');
    // The union view itself, every column, in its documented order.
    let view: Vec<String> = TRANSFER_COLUMNS
        .iter()
        .map(|column| format!("{} AS \"{column}\"", duckdb_text(column)))
        .collect();
    sql.push_str(&format!(
        "SELECT 'view' AS q, t.kind, {} FROM transfers AS t \
         ORDER BY t.block_num, t.tx_index, t.ordinal;\n",
        view.join(", ")
    ));
    sql.push_str(&tagged("q1", &blocks[2]));
    for (at, address) in addresses.iter().enumerate() {
        let q2 = substitute(&on_d2(&blocks[3]), WETH, address);
        sql.push_str(&tagged(&format!("q2.{at}"), &q2));
    }
    if bignum {
        sql.push_str(&tagged("q3", &substitute(&on_d2(&blocks[4]), USDT, &usdt)));
        sql.push_str(&tagged("q4", &on_d2(&blocks[5])));
    }
    sql.push_str(&tagged(
        "q5",
        &substitute(&blocks[6], "26510000", &b5.to_string()),
    ));
    sql.push_str(&tagged("q6", &at_root(&blocks[7])));
    let q6_empty = substitute(&blocks[7], DOC_ROOT, &empty.url());
    sql.push_str(&tagged("q6.empty", &q6_empty));
    // docs/reading-tables.md: the head variable, then the bounded count.
    let consistent = substitute(&reading[0], READING_ROOT, &root);
    let consistent = substitute(&consistent, "DATE '2026-11-29'", &format!("DATE '{d3}'"));
    let (set, count) = consistent
        .split_once(";\n")
        .expect("a SET VARIABLE, then the count");
    assert!(set.contains("SET VARIABLE head"), "{set}");
    sql.push_str(set);
    sql.push_str(";\nSELECT 'head' AS q, CAST(getvariable('head') AS VARCHAR) AS head;\n");
    sql.push_str(&tagged("count", count));
    let found = duckdb.query(&sql);

    let all = transfers(&erc20.rows, &native.rows);

    // The union view: every row of both tables, `kind` saying which, NULL
    // for `contract_address` and `block_index` of a native row and for
    // `call_index` of an ERC-20 row, in an order that is total.
    let mut ordered: Vec<&Transfer> = all.iter().collect();
    ordered.sort_by_key(|t| execution_order(t));
    let orders: BTreeSet<(i64, i64, i64)> = ordered.iter().map(|t| execution_order(t)).collect();
    assert_eq!(orders.len(), ordered.len(), "the view's order is total");
    for transfer in &ordered {
        let native = transfer["kind"] == "native";
        for (column, null) in [
            ("contract_address", native),
            ("block_index", native),
            ("call_index", !native),
        ] {
            assert_eq!(transfer[column].is_null(), null, "{column}: {transfer:?}");
        }
    }
    let expected: Vec<Value> = ordered
        .iter()
        .map(|t| serde_json::to_value(t).unwrap())
        .collect();
    let view = returned(&found, "view");
    assert_eq!(view.len(), erc20.rows.len() + native.rows.len());
    assert_eq!(view, expected, "the union view");

    // Q1: per date and table, newest date first.
    let mut groups: BTreeMap<(String, String), (u64, i64, i64)> = BTreeMap::new();
    for transfer in &all {
        let key = (
            transfer["date"].as_str().unwrap().to_owned(),
            transfer["kind"].as_str().unwrap().to_owned(),
        );
        let block = int(transfer, "block_num");
        let entry = groups.entry(key).or_insert((0, block, block));
        *entry = (entry.0 + 1, entry.1.min(block), entry.2.max(block));
    }
    let mut q1: Vec<Value> = groups
        .into_iter()
        .map(|((date, kind), (rows, first, last))| {
            json!({
                "date": date, "kind": kind, "rows": rows.to_string(),
                "first_block": first.to_string(), "last_block": last.to_string()
            })
        })
        .collect();
    q1.sort_by(|a, b| {
        let text = |row: &Value, key: &str| row[key].as_str().unwrap().to_owned();
        (text(b, "date"), text(a, "kind")).cmp(&(text(a, "date"), text(b, "kind")))
    });
    assert_eq!(q1.len(), 6, "{q1:?}");
    assert_eq!(returned(&found, "q1"), q1, "Q1");

    // Q2: one address, into or out of, in execution order, both tables.
    for (at, address) in addresses.iter().enumerate() {
        let mut hits: Vec<&Transfer> = all
            .iter()
            .filter(|t| t["date"] == d2.as_str() && (t["from"] == *address || t["to"] == *address))
            .collect();
        hits.sort_by_key(|t| execution_order(t));
        let orders: BTreeSet<(i64, i64, i64)> = hits.iter().map(|t| execution_order(t)).collect();
        assert_eq!(orders.len(), hits.len(), "the order is total");
        hits.truncate(20);
        assert!(!hits.is_empty(), "{address}");
        let columns = [
            "block_num",
            "tx_index",
            "ordinal",
            "kind",
            "contract_address",
            "from",
            "to",
            "amount",
            "tx_hash",
        ];
        let q2: Vec<Value> = hits.iter().map(|t| pick(t, &columns)).collect();
        assert_eq!(returned(&found, &format!("q2.{at}")), q2, "Q2 of {address}");
    }
    let kinds: BTreeSet<String> = addresses
        .iter()
        .enumerate()
        .flat_map(|(at, _)| returned(&found, &format!("q2.{at}")))
        .map(|row| row["kind"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, BTreeSet::from(["erc20".into(), "native".into()]));

    if bignum {
        // Q3: received, sent and net per address of one token, exactly.
        let mut per: BTreeMap<String, (BigInt, BigInt)> = BTreeMap::new();
        for row in erc20.rows.objects() {
            if row["date"] != d2.as_str() || row["contract_address"] != usdt.as_str() {
                continue;
            }
            let amount: BigInt = row["amount"].as_str().unwrap().parse().unwrap();
            per.entry(row["to"].as_str().unwrap().to_owned())
                .or_default()
                .0 += amount.clone();
            per.entry(row["from"].as_str().unwrap().to_owned())
                .or_default()
                .1 += amount;
        }
        let mut nets: Vec<BigInt> = per.values().map(|(r, s)| r - s).collect();
        nets.sort_by(|a, b| b.cmp(a));
        nets.truncate(10);
        let q3 = returned(&found, "q3");
        assert_eq!(q3.len(), nets.len(), "{q3:?}");
        let big = |row: &Value, key: &str| row[key].as_str().unwrap().parse::<BigInt>().unwrap();
        for row in &q3 {
            let address = row["address"].as_str().unwrap();
            let (received, sent) = &per[address];
            assert_eq!(
                (big(row, "received"), big(row, "sent")),
                (received.clone(), sent.clone()),
                "Q3 {row}"
            );
            assert_eq!(big(row, "net"), received - sent, "Q3 {row}");
        }
        let read: Vec<BigInt> = q3.iter().map(|row| big(row, "net")).collect();
        assert_eq!(read, nets, "Q3: the largest nets, largest first");
        assert!(per.values().any(|(r, _)| *r > BigInt::from(1u8) << 128));

        // Q4: the largest native transfers by amount as a number.
        let mut largest: Vec<&Transfer> = all
            .iter()
            .filter(|t| t["kind"] == "native" && t["date"] == d2.as_str())
            .collect();
        let amount = |t: &Transfer| t["amount"].as_str().unwrap().parse::<BigUint>().unwrap();
        largest.sort_by(|a, b| {
            amount(b)
                .cmp(&amount(a))
                .then(execution_order(a).cmp(&execution_order(b)))
        });
        largest.truncate(10);
        let columns = ["block_num", "tx_index", "ordinal", "from", "to", "amount"];
        let q4 = returned(&found, "q4");
        assert_eq!(q4.len(), largest.len(), "{q4:?}");
        for (row, transfer) in q4.iter().zip(&largest) {
            let mut exact = row.clone();
            let eth: f64 = exact
                .as_object_mut()
                .unwrap()
                .remove("eth")
                .unwrap()
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(exact, pick(transfer, &columns), "Q4");
            let wanted = transfer["amount"].as_str().unwrap().parse::<f64>().unwrap() / 1e18;
            assert!(
                (eth - wanted).abs() <= wanted.abs() * 1e-12,
                "Q4 eth {eth} of {transfer:?}"
            );
        }
        assert_eq!(q4[0]["amount"], U256_MAX, "the largest is 2^256 - 1");
    }

    // Q5: one block, both tables interleaved in execution order.
    let mut block: Vec<&Transfer> = all
        .iter()
        .filter(|t| int(t, "block_num") == b5 as i64)
        .collect();
    block.sort_by_key(|t| execution_order(t));
    let columns = [
        "tx_index",
        "ordinal",
        "kind",
        "contract_address",
        "from",
        "to",
        "amount",
    ];
    let q5: Vec<Value> = block.iter().map(|t| pick(t, &columns)).collect();
    assert!(
        q5.iter().any(|row| row["kind"] == "erc20") && q5.iter().any(|row| row["kind"] == "native")
    );
    assert_eq!(returned(&found, "q5"), q5, "Q5");

    // Q6: each table's four progress records, from its log, equal to what a
    // delta-rs snapshot reads.
    let mut q6 = Vec::new();
    for table in TABLES {
        let read = DerivedTable::open(&core, table).await;
        let (version, head, low, first) = read.progress.expect_all();
        q6.push(json!({
            "table": table, "decoder_version": version.to_string(),
            "head": head.to_string(), "low": low, "first_block": first.to_string()
        }));
    }
    let d1 = chain.day(1);
    assert_eq!(
        q6,
        vec![
            json!({
                "table": ERC20, "decoder_version": "1", "head": "1009", "low": d1,
                "first_block": "1000"
            }),
            json!({
                "table": NATIVE, "decoder_version": "1", "head": "1011", "low": d1,
                "first_block": "1000"
            }),
        ]
    );
    assert_eq!(returned(&found, "q6"), q6, "Q6");
    // "A table that holds nothing yet has none, and Q6 returns no row for
    // it."
    assert_eq!(returned(&found, "q6.empty"), Vec::<Value>::new(), "Q6");

    // docs/reading-tables.md: both tables up to the smaller head.
    assert_eq!(returned(&found, "head"), vec![json!({"head": "1009"})]);
    let bounded = native.rows.of_date(&d3).in_blocks(0, 1_009).len();
    assert!(
        native.rows.of_date(&d3).len() > bounded,
        "the bound leaves rows out"
    );
    let count = returned(&found, "count");
    assert_eq!(count.len(), 1, "{count:?}");
    let values: Vec<&Value> = count[0].as_object().unwrap().values().collect();
    assert_eq!(values, vec![&json!(bounded.to_string())], "{count:?}");
}

// ---------------------------------------------------------------------------
// 6. An old snapshot while a rebuild replaces its dates.

/// A reader that holds the snapshot from before a rebuild reads its own
/// rows, all of them, while the rebuild replaces date after date: after a
/// run died with a backfill's files written and not committed (the latest
/// snapshot then holds each date at one version, and no row of the
/// uncommitted files), and after the rebuild finished; delta-rs through the
/// held snapshot and DuckDB at its version (`version =>`) both. A VACUUM of
/// 0 hours deletes the replaced files, the latest snapshot still reads.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_holding_the_old_snapshot_reads_its_rows_through_a_rebuild_until_vacuum() {
    // Debug builds only, as this test.
    use std::time::{Duration, Instant};
    let dir = Scratch::new();
    let chain = ProtoChain::new("2026-09-20", 1_000, 2);
    let oracle = Oracle::new(&chain.blocks(1_000..=1_005));
    let core = dir.core();
    let duckdb = DuckDb::open(dir.path());
    let day = |n: u64| chain.day(n);
    grow(&dir, &chain, 1_000, 1_005).await;
    assert_clean(&derive(&dir, &[], &[]).await);
    let old_rows = oracle.rows(ERC20);
    let new_rows = under_debug_rule(&old_rows, "skip-zero-amount");
    for n in 1..=3 {
        assert_ne!(
            old_rows.of_date(&day(n)),
            new_rows.of_date(&day(n)),
            "day {n}"
        );
    }
    let old = DerivedTable::open(&core, ERC20).await;
    assert_rows(&old.rows().await, &old_rows, "before the rebuild");
    let native = want(&oracle, &chain, NATIVE, 1, 1_000, 1_005);

    // The rebuild dies with the new files of its first backfill (day 2)
    // written and not committed; day 3 is already replaced.
    let fault = "crash-after-files-backfill:erc20_transfers";
    let run = derive(&dir, &[], &[BUMP, ("FIREPARQ_DEBUG_FAULT", fault)]).await;
    run.assert_died_at(fault);
    assert_eq!(run.steps(ERC20), steps(&[("start", &day(3))]), "{run:?}");
    let mut between = old_rows.of_date(&day(1));
    between.extend(&old_rows.of_date(&day(2)));
    between.extend(&new_rows.of_date(&day(3)));
    let latest = Want {
        rows: between,
        progress: (2, 1_005, day(3), chain.first_of(3) as i64),
    };
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &latest), (NATIVE, &native)],
        "mid-rebuild",
    )
    .await;
    let on_disk = std::fs::read_dir(core.table_dir(ERC20).join(format!("date={}", day(2))))
        .unwrap()
        .count();
    let latest_table = DerivedTable::open(&core, ERC20).await;
    assert!(
        on_disk > latest_table.files_of(&day(2)).len(),
        "the uncommitted files are on disk, and no reader sees them"
    );
    assert_rows(&old.rows().await, &old_rows, "the old snapshot mid-rebuild");
    if let Some(duckdb) = duckdb.as_ref() {
        let held = [(ERC20, &old_rows)];
        assert_duckdb_reads(duckdb, &core, Some(old.version), &held, "the old version");
    }

    // The rebuild finishes.
    let run = derive(&dir, &[], &[BUMP]).await;
    assert_clean(&run);
    assert_eq!(
        run.steps(ERC20),
        steps(&[("backfill", &day(2)), ("backfill", &day(1))]),
        "{run:?}"
    );
    let rebuilt = Want {
        rows: new_rows.clone(),
        progress: (2, 1_005, day(1), 1_000),
    };
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &rebuilt), (NATIVE, &native)],
        "rebuilt",
    )
    .await;
    assert_rows(
        &old.rows().await,
        &old_rows,
        "the old snapshot after the rebuild",
    );
    if let Some(duckdb) = duckdb.as_ref() {
        let held = [(ERC20, &old_rows)];
        assert_duckdb_reads(duckdb, &core, Some(old.version), &held, "the old version");
    }

    // A VACUUM of 0 hours deletes every file of the old snapshot (a
    // tombstone expires once it is older than the retention, so the job
    // runs again until it has, within a deadline).
    let latest_table = DerivedTable::open(&core, ERC20).await;
    let replaced: Vec<&str> = old
        .files
        .iter()
        .filter(|file| !latest_table.files.iter().any(|f| f.path == file.path))
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(
        replaced.len(),
        old.files.len(),
        "every old file is replaced"
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let settings = [("OPTIMIZE", "0"), ("VACUUM_RETENTION_HOURS", "0")];
        let job = maintenance(&core, &TABLES, &settings).await;
        job.assert_clean();
        let gone = replaced
            .iter()
            .all(|path| !core.table_dir(ERC20).join(path).exists());
        if gone {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "VACUUM deleted the old files: {job:?}"
        );
    }
    assert_reads(
        &core,
        duckdb.as_ref(),
        &[(ERC20, &rebuilt), (NATIVE, &native)],
        "after VACUUM",
    )
    .await;
}
