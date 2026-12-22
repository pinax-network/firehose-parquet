//! Whole runs ([`crate::run_with`]) on small lakes on disk, with a clock the
//! tests move, read back the way a reader would: the tables through delta-rs,
//! their rows from the Parquet files the log names, their commits from the
//! log's JSON.
//!
//! The lake is a synthetic chain ([`Chain`]) of twenty blocks a day from
//! block 100 on 2026-09-20, so day 1 holds blocks 100 to 119, day 2 blocks
//! 120 to 139, and so on. After every scenario the invariant of design §5 is
//! checked against a derivation of the same chain made in memory, by the
//! rules alone ([`World::check`]): every date of a table's region holds
//! exactly the rows of its blocks up to the head, in the source's order and
//! each key once, in files of one decoder version.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::Write;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::NaiveDate;
use deltalake_core::arrow::array::{BooleanArray, RecordBatch};
use deltalake_core::arrow::compute::{concat_batches, filter_record_batch};
use firehose_parquet::job::clock::{Clock, FakeClock};
use firehose_parquet::job::log::{Logger, MemoryLog};
use futures::future::BoxFuture;
use serde_json::{json, Value};

use crate::fault::Faults;
use crate::table::{rows_of, FileKind, Progress, Table};
use crate::tables::event::Event;
use crate::tables::protocols::{uniswap_v2, uniswap_v3, uniswap_v4};
use crate::tables::testing::{calls, canonical, cells, logs};
use crate::tables::{self, erc20_transfers, native_transfers, TableSpec, Tier};
use crate::testing::bucket::Bucket;
use crate::testing::derived::{actions_of, commit_json, file_batch, files_on_disk, output};
use crate::testing::{date, extended_blocks, lookup, Chain, ChainRows, FileSpec, Lake};
use crate::{run_with, Runtime, Settings};

const ERC20: TableSpec = erc20_transfers::SPEC;
const NATIVE: TableSpec = native_transfers::SPEC;

/// The first block of the chain, and its blocks per day.
const FIRST: i64 = 100;
const DAY: i64 = 20;

/// Day `n` of the chain, from 1.
fn d(n: u64) -> NaiveDate {
    date("2026-09-20") + chrono::Days::new(n - 1)
}

/// The first and the last block of day `n`.
fn day_blocks(n: u64) -> (i64, i64) {
    let first = FIRST + (n as i64 - 1) * DAY;
    (first, first + DAY - 1)
}

/// What a run printed and returned.
struct Ran {
    status: i32,
    text: String,
    events: Vec<Value>,
}

impl Ran {
    /// Every line of `event`, in order.
    fn of(&self, event: &str) -> Vec<&Value> {
        self.events
            .iter()
            .filter(|line| line["event"] == event)
            .collect()
    }

    /// The `date` lines as `(table, kind, date)`, in the order they were
    /// committed.
    fn dates(&self) -> Vec<(String, String, String)> {
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        self.of("date")
            .into_iter()
            .map(|line| {
                (
                    text(&line["table"]),
                    text(&line["kind"]),
                    text(&line["date"]),
                )
            })
            .collect()
    }

    /// The `date` lines of `table` as `(kind, date)`.
    fn steps(&self, table: &TableSpec) -> Vec<(String, NaiveDate)> {
        self.dates()
            .into_iter()
            .filter(|(of, _, _)| of == table.name)
            .map(|(_, kind, day)| (kind, date(&day)))
            .collect()
    }

    /// The one `date` line of `table` of `kind` for `date`.
    fn step(&self, table: &TableSpec, kind: &str, date: NaiveDate) -> &Value {
        let found: Vec<&Value> = self
            .of("date")
            .into_iter()
            .filter(|line| {
                line["table"] == table.name
                    && line["kind"] == kind
                    && line["date"] == date.to_string()
            })
            .collect();
        assert_eq!(found.len(), 1, "one {kind} of {date}: {}", self.text);
        found[0]
    }

    /// The `table` line of `table`.
    fn table(&self, table: &TableSpec) -> &Value {
        let found: Vec<&Value> = self
            .of("table")
            .into_iter()
            .filter(|line| line["table"] == table.name)
            .collect();
        assert_eq!(found.len(), 1, "one table line: {}", self.text);
        found[0]
    }

    fn done(&self) -> &Value {
        let last = self.events.last().unwrap();
        assert_eq!(last["event"], "done", "{}", self.text);
        last
    }

    /// The run succeeded, and says so in every line that could say
    /// otherwise.
    fn assert_ok(&self) {
        assert_eq!(self.status, 0, "{}", self.text);
        let done = self.done();
        assert_eq!(done["failed"], json!([]), "{}", self.text);
        assert_eq!(done["refused"], json!([]), "{}", self.text);
        for event in [
            "inconsistency",
            "date_error",
            "source_unsupported",
            "refused",
        ] {
            assert!(self.of(event).is_empty(), "no {event}: {}", self.text);
        }
    }
}

/// What a test does when a run prints a line.
type OnLine = Box<dyn FnMut(&Value) + Send>;

/// A run's output: kept, and shown line by line to a test's hook as the run
/// prints it.
struct Lines {
    out: Box<dyn Write + Send>,
    pending: Vec<u8>,
    on_line: OnLine,
}

impl Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.out.write_all(bytes)?;
        self.pending.extend_from_slice(bytes);
        while let Some(end) = self.pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            if let Ok(line) = serde_json::from_slice::<Value>(&line) {
                (self.on_line)(&line);
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

/// One run of the job.
async fn invoke(
    settings: Settings,
    env: &[(&str, &str)],
    clock: Arc<dyn Clock>,
    on_line: OnLine,
) -> Ran {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let lookup = move |name: &str| env.get(name).cloned();
    let memory = MemoryLog::new();
    let out = Lines {
        out: memory.writer(),
        pending: Vec::new(),
        on_line,
    };
    let runtime = Runtime {
        clock,
        env: &lookup,
    };
    let status = run_with(settings, runtime, Box::new(out)).await;
    Ran {
        status,
        text: memory.text(),
        events: memory.events(),
    }
}

/// Runs `work` to its end on a thread and a runtime of its own, while the
/// caller waits: what another process does meanwhile, as far as a table is
/// concerned.
fn elsewhere<T, F>(work: impl FnOnce() -> F + Send + 'static) -> T
where
    F: Future<Output = T>,
    T: Send + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(work())
    })
    .join()
    .unwrap()
}

/// One run of the job, from start to end, elsewhere.
fn invoke_elsewhere(settings: Settings) -> Ran {
    elsewhere(move || invoke(settings, &[], Arc::new(FakeClock::new()), Box::new(|_| {})))
}

/// A clock that calls a hook the `at`-th time the run asks it for the
/// monotonic time: a place inside a run where a test makes something else
/// happen.
struct Gate {
    clock: FakeClock,
    asked: AtomicUsize,
    at: usize,
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Clock for Gate {
    fn monotonic(&self) -> f64 {
        if self.asked.fetch_add(1, Ordering::SeqCst) + 1 == self.at {
            if let Some(hook) = self.hook.lock().unwrap().take() {
                hook();
            }
        }
        self.clock.monotonic()
    }

    fn now_micros(&self) -> i64 {
        self.clock.now_micros()
    }

    fn sleep(&self, seconds: f64) -> BoxFuture<'static, ()> {
        self.clock.sleep(seconds)
    }
}

/// A rule of a decoder version, as a test knows it without the code under
/// test: the column and the value of the rows the rule drops.
fn dropped_by(rule: &str) -> (&'static str, &'static str) {
    match rule {
        "skip-zero-amount" => ("amount", "0"),
        other => panic!("no rule {other}"),
    }
}

/// A decoder version a table holds or held: its rule, and for a version
/// that is no longer the table's, the head the table had when it was.
#[derive(Clone, Copy)]
struct Era {
    version: i64,
    rule: Option<&'static str>,
    head: Option<i64>,
}

/// A lake, an output root beside it, and the chain the lake holds.
struct World {
    _dir: tempfile::TempDir,
    root: PathBuf,
    chain: Chain,
    /// What the lake's rows differ from the chain's by.
    edit: fn(&mut ChainRows),
    /// The last block flushed to the lake.
    frontier: Cell<i64>,
    /// The first block of the lake the tables are derived from: the oracle
    /// of a date starts at it or at the date's first block, whichever is
    /// later.
    lake_first: Cell<i64>,
}

impl World {
    fn new() -> Self {
        Self::edited(|_| {})
    }

    /// A world whose lake holds the chain's rows as `edit` leaves them.
    fn edited(edit: fn(&mut ChainRows)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        Self {
            _dir: dir,
            root,
            chain: Chain::new(d(1), FIRST, DAY),
            edit,
            frontier: Cell::new(FIRST - 1),
            lake_first: Cell::new(i64::MAX),
        }
    }

    /// A world of a chain with `blocks` blocks a day instead of twenty.
    fn of_days_of(blocks: i64) -> Self {
        Self {
            chain: Chain::new(d(1), FIRST, blocks),
            ..Self::new()
        }
    }

    fn lake(&self) -> Lake {
        Lake::new(&self.root.join("lake"))
    }

    /// The output root.
    fn core(&self) -> PathBuf {
        self.root.join("core")
    }

    /// Flushes the chain's blocks up to `through` to the lake.
    async fn grow(&self, through: i64) {
        let next = self.frontier.get() + 1;
        self.flush(next..=through).await;
    }

    /// Flushes the chain's blocks `blocks` to the lake, wherever they are:
    /// above the frontier, or below the lake's first block (the lane of a
    /// parallel backfill that commits after the lane above it).
    async fn flush(&self, blocks: RangeInclusive<i64>) {
        let (first, last) = (*blocks.start(), *blocks.end());
        self.lake().flush_with(&self.chain, blocks, self.edit).await;
        if first <= last {
            self.lake_first.set(self.lake_first.get().min(first));
            self.frontier.set(self.frontier.get().max(last));
        }
    }

    /// Replaces every file of `date` in the lake's four tables by one part
    /// holding the chain's blocks `blocks` of it (none for a table without a
    /// row of them): within the same Delta tables (the same `blocks` id), the
    /// date loses blocks or gets them back, as when a lane of the lake is
    /// removed to be rebuilt or an older version of the lake is restored.
    async fn set_date(&self, date: NaiveDate, blocks: RangeInclusive<i64>) {
        let rows = self.rows(blocks);
        let lake = self.lake();
        for (table, batch) in [
            (
                "transactions",
                crate::testing::transactions(&rows.transactions),
            ),
            ("logs", logs(&rows.logs)),
            ("calls", calls(&rows.calls)),
            ("blocks", crate::testing::blocks(&rows.blocks)),
        ] {
            let files = if batch.num_rows() == 0 {
                Vec::new()
            } else {
                vec![FileSpec::part(date, batch)]
            };
            lake.replace(table, date, files).await;
        }
    }

    /// Removes every file of `date` from the lake's four tables: the lake
    /// lost the date, within the same Delta tables.
    async fn clear_date(&self, date: NaiveDate) {
        let lake = self.lake();
        for table in ["transactions", "logs", "calls", "blocks"] {
            lake.replace(table, date, Vec::new()).await;
        }
    }

    /// The first block of `date` the lake holds, as far as the tables are
    /// derived from it.
    fn first_in_lake(&self, date: NaiveDate) -> i64 {
        self.chain.first_of(date).max(self.lake_first.get())
    }

    /// Writes the chain's blocks up to `through` to the lake as [`World::grow`]
    /// does, a part per table and date, but in one commit per table: a lake
    /// of many dates without a log as long.
    async fn grow_at_once(&self, through: i64) {
        let lake = self.lake();
        let mut parts: BTreeMap<&str, Vec<FileSpec>> = BTreeMap::new();
        let mut next = self.frontier.get() + 1;
        self.lake_first.set(self.lake_first.get().min(next));
        while next <= through {
            let day = self.chain.date_of(next);
            let last = self.chain.last_of(day).min(through);
            let rows = self.rows(next..=last);
            for (table, batch) in [
                (
                    "transactions",
                    crate::testing::transactions(&rows.transactions),
                ),
                ("logs", logs(&rows.logs)),
                ("calls", calls(&rows.calls)),
                ("blocks", crate::testing::blocks(&rows.blocks)),
            ] {
                if batch.num_rows() > 0 {
                    parts
                        .entry(table)
                        .or_default()
                        .push(FileSpec::part(day, batch));
                }
            }
            next = last + 1;
        }
        // `blocks` last, as a flush commits it.
        for table in ["transactions", "logs", "calls", "blocks"] {
            lake.append(table, parts.remove(table).expect("rows of every table"))
                .await;
        }
        self.frontier.set(through);
    }

    /// Another lake of the same chain below the world's root, holding
    /// `blocks`: other Delta tables, and so another source.
    async fn another_lake(&self, name: &str, blocks: RangeInclusive<i64>) -> Lake {
        let lake = Lake::new(&self.root.join(name));
        lake.flush_with(&self.chain, blocks, self.edit).await;
        lake
    }

    fn settings(&self) -> Settings {
        Settings {
            source: Some(self.root.join("lake").display().to_string()),
            output: Some(self.core().display().to_string()),
            ..Settings::new()
        }
    }

    async fn run(&self, settings: Settings) -> Ran {
        self.run_in(settings, &[]).await
    }

    async fn run_in(&self, settings: Settings, env: &[(&str, &str)]) -> Ran {
        invoke(settings, env, Arc::new(FakeClock::new()), Box::new(|_| {})).await
    }

    /// A run in which every commit of a date takes `seconds` on the clock.
    async fn run_timed(&self, settings: Settings, seconds: f64) -> Ran {
        let clock = Arc::new(FakeClock::new());
        let ticking = Arc::clone(&clock);
        let on_line = move |line: &Value| {
            if line["event"] == "date" {
                ticking.advance(seconds);
            }
        };
        invoke(settings, &[], clock, Box::new(on_line)).await
    }

    /// The derived table of `spec` as a reader finds it, at `version` or at
    /// its latest.
    async fn table(&self, spec: &TableSpec, version: Option<u64>) -> Table {
        let mut table = output(&self.core())
            .open(spec)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .unwrap_or_else(|| panic!("no table {}", spec.name));
        if let Some(version) = version {
            table.delta_mut().load_version(version).await.unwrap();
        }
        table
    }

    /// The Delta version of `spec`'s table.
    async fn version(&self, spec: &TableSpec) -> u64 {
        self.table(spec, None).await.version()
    }

    /// The rows of `date` in `table`: its active files in block order, each
    /// in its own order.
    fn date_rows(&self, table: &Table, date: NaiveDate) -> RecordBatch {
        let files = table.date_files(date).unwrap();
        let batches: Vec<RecordBatch> = files
            .iter()
            .map(|file| file_batch(&self.core().join(table.name()).join(&file.path)))
            .collect();
        match batches.first() {
            Some(first) => concat_batches(&first.schema(), &batches).unwrap(),
            None => RecordBatch::new_empty(table.spec().file_schema()),
        }
    }

    /// The chain's rows of `blocks`, as the lake holds them.
    fn rows(&self, blocks: RangeInclusive<i64>) -> ChainRows {
        let mut rows = self.chain.rows(blocks);
        (self.edit)(&mut rows);
        rows
    }

    /// What `spec`'s rules, with `rule` added, derive from `blocks`: the
    /// oracle, which reads no lake and no table.
    fn oracle(
        &self,
        spec: &TableSpec,
        rule: Option<&str>,
        blocks: RangeInclusive<i64>,
    ) -> RecordBatch {
        let rows = self.rows(blocks);
        let driver = match spec.driver.name {
            "logs" => logs(&rows.logs),
            "calls" => calls(&rows.calls),
            other => panic!("no rows of {other}"),
        };
        let (derived, _) = tables::testing::derive(spec, &driver, &lookup(&rows.transactions))
            .unwrap_or_else(|error| panic!("{error}"));
        let Some(rule) = rule else {
            return derived;
        };
        let (column, dropped) = dropped_by(rule);
        let keep: BooleanArray = cells(&derived, column)
            .iter()
            .map(|value| Some(value != dropped))
            .collect();
        filter_record_batch(&derived, &keep).unwrap()
    }

    /// Asserts that `date` of `table` holds exactly what `rule` derives from
    /// the date's blocks in the lake up to `through`, in files of `version`.
    fn assert_date(
        &self,
        table: &Table,
        date: NaiveDate,
        (version, rule): (i64, Option<&str>),
        through: i64,
    ) {
        let name = table.name();
        let files = table.date_files(date).unwrap();
        let mut last_block = i64::MIN;
        for file in &files {
            assert_eq!(
                file.decoder_version,
                Some(version),
                "{name} {date}: {file:?}"
            );
            assert!(file.kind.is_some(), "{name} {date}: {file:?}");
            // Files hold whole blocks and follow one another.
            let (first, last) = file.blocks().expect("a file's block range");
            assert!(first > last_block, "{name} {date}: {files:?}");
            last_block = last;
        }
        let found = self.date_rows(table, date);
        let first = self.first_in_lake(date);
        let expected = self.oracle(table.spec(), rule, first..=through);
        assert_eq!(
            canonical(&found),
            canonical(&expected),
            "{name} {date} from block {first} up to block {through}, version {version}"
        );
        assert_eq!(
            rows_of(&files),
            Some(found.num_rows() as u64),
            "{name} {date}"
        );
        // Each key once, in the source's order.
        let columns: Vec<Vec<i64>> = table
            .spec()
            .key
            .iter()
            .map(|column| {
                let values = cells(&found, column);
                values.iter().map(|value| value.parse().unwrap()).collect()
            })
            .collect();
        let keys: Vec<Vec<i64>> = (0..found.num_rows())
            .map(|row| columns.iter().map(|column| column[row]).collect())
            .collect();
        assert!(
            keys.windows(2).all(|pair| pair[0] < pair[1]),
            "{name} {date}: keys not strictly ascending"
        );
    }

    /// The invariant of design §5 for `spec`'s table at `version` of its log
    /// (the latest when none): every date from the low date to the date of
    /// the head holds the rows of the table's decoder version up to the
    /// head; a date outside holds nothing, or the rows of an older version
    /// up to the head that version had. `eras` are the versions the table
    /// may hold. Returns the table's progress.
    async fn invariant(
        &self,
        spec: &TableSpec,
        version: Option<u64>,
        eras: &[Era],
    ) -> Option<Progress> {
        let table = self.table(spec, version).await;
        let files = table.files().unwrap();
        let Some(progress) = table.progress().await.unwrap() else {
            assert!(files.is_empty(), "files without progress in {}", spec.name);
            return None;
        };
        let era = |version: i64| {
            *eras
                .iter()
                .find(|era| era.version == version)
                .unwrap_or_else(|| panic!("{}: no decoder version {version}", spec.name))
        };
        let current = era(progress.version);
        let head_date = self.chain.date_of(progress.head);
        assert!(progress.low <= head_date, "{progress}");
        // The region starts at the first block the lake holds of its low
        // date, and the table records it.
        assert_eq!(
            progress.first,
            self.first_in_lake(progress.low),
            "{}: {progress}",
            spec.name
        );
        let mut region = BTreeSet::new();
        let mut day = progress.low;
        while day <= head_date {
            let through = self.chain.last_of(day).min(progress.head);
            self.assert_date(&table, day, (current.version, current.rule), through);
            region.insert(day);
            day = day.succ_opt().unwrap();
        }
        for day in files.dates().filter(|day| !region.contains(day)) {
            let versions: BTreeSet<Option<i64>> = files
                .of(day)
                .iter()
                .map(|file| file.decoder_version)
                .collect();
            assert_eq!(versions.len(), 1, "{} {day}: {versions:?}", spec.name);
            let older = era(versions.into_iter().next().unwrap().unwrap());
            assert!(older.version < progress.version, "{} {day}", spec.name);
            let through = self
                .chain
                .last_of(day)
                .min(older.head.expect("an older version's head"));
            self.assert_date(&table, day, (older.version, older.rule), through);
        }
        Some(progress)
    }

    /// The invariant of `spec`'s table at this release's decoder version.
    async fn check(&self, spec: &TableSpec) -> Progress {
        let release = Era {
            version: spec.decoder_version,
            rule: None,
            head: None,
        };
        self.invariant(spec, None, &[release])
            .await
            .unwrap_or_else(|| panic!("{} has no progress", spec.name))
    }

    /// The kinds of the files of `date`, in block order.
    async fn kinds(&self, spec: &TableSpec, date: NaiveDate) -> Vec<FileKind> {
        let table = self.table(spec, None).await;
        let files = table.date_files(date).unwrap();
        files.iter().map(|file| file.kind.unwrap()).collect()
    }

    /// The data files below `spec`'s table that no commit ever added: what a
    /// step left behind without committing it.
    async fn orphans(&self, spec: &TableSpec) -> BTreeSet<String> {
        let latest = self.version(spec).await;
        let mut added = BTreeSet::new();
        for version in 0..=latest {
            let actions = commit_json(&self.core(), spec.name, version);
            for add in actions_of(&actions, "add") {
                added.insert(add["path"].as_str().unwrap().to_owned());
            }
        }
        files_on_disk(&self.core(), spec.name)
            .difference(&added)
            .cloned()
            .collect()
    }
}

/// Steps as `(kind, day of the chain)`.
fn steps(expected: &[(&str, u64)]) -> Vec<(String, NaiveDate)> {
    expected
        .iter()
        .map(|(kind, day)| ((*kind).to_owned(), d(*day)))
        .collect()
}

fn only(table: &TableSpec) -> Option<Vec<String>> {
    Some(vec![table.name.to_owned()])
}

#[tokio::test]
async fn a_first_run_starts_at_the_open_date_and_backfills_newest_first() {
    let world = World::new();
    // Three closed days and the fourth up to block 165.
    world.grow(165).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();

    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[
                ("start", 4),
                ("backfill", 3),
                ("backfill", 2),
                ("backfill", 1)
            ]),
            "{}",
            ran.text
        );
        let start = ran.step(table, "start", d(4));
        assert_eq!(start["blocks"], json!([160, 165]), "{start}");
        assert_eq!(start["data_change"], true, "{start}");
        assert_eq!(start["files_removed"], 0, "{start}");
        assert_eq!(start["attempts"], 1, "{start}");
        let whole = ran.step(table, "backfill", d(2));
        assert_eq!(whole["blocks"], json!([120, 139]), "{whole}");

        let progress = world.check(table).await;
        assert_eq!((progress.head, progress.low), (165, d(1)));
        assert_eq!(world.kinds(table, d(4)).await, [FileKind::Append]);
        assert_eq!(world.kinds(table, d(2)).await, [FileKind::Whole]);

        let line = ran.table(table);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(line["reason"], Value::Null, "{line}");
        assert_eq!(line["version"], table.decoder_version, "{line}");
        assert_eq!(line["head"], 165, "{line}");
        assert_eq!(line["low"], "2026-09-20", "{line}");
        assert_eq!(line["source_frontier"], 165, "{line}");
        assert_eq!(line["lag_blocks"], 0, "{line}");
        assert_eq!(line["lag_seconds"], 0.0, "{line}");
        assert_eq!(line["source_first_date"], "2026-09-20", "{line}");
        assert_eq!(line["backfill_remaining_dates"], 0, "{line}");
        assert_eq!(line["backfill_blocked"], Value::Null, "{line}");
        assert_eq!(line["dates_committed"], 4, "{line}");
        // Block 165 is the sixth of day 4's twenty, 72 minutes apart.
        assert_eq!(line["head_timestamp"], "2026-09-23T06:00:00Z", "{line}");
        assert_eq!(line["source_frontier_timestamp"], line["head_timestamp"]);
        // The creation and four commits, and no checkpoint yet.
        assert_eq!(line["log_tail_commits"], 5, "{line}");
    }
    // Every head before any backfill of any table.
    let kinds: Vec<String> = ran.dates().into_iter().map(|(_, kind, _)| kind).collect();
    assert_eq!(kinds[..2], ["start", "start"], "{}", ran.text);
    assert!(kinds[2..].iter().all(|kind| kind == "backfill"));
    // The derived rows are something: the chain has transfers of both kinds.
    assert!(ran.step(&ERC20, "backfill", d(2))["rows"].as_u64().unwrap() > 0);
    assert!(
        ran.step(&NATIVE, "backfill", d(2))["rows"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(
        ran.done(),
        &json!({
            "event": "done",
            "run_id": ran.events[0]["run_id"],
            "failed": [],
            "skipped": [],
            "conflicts": [],
            "refused": [],
            "budget_exhausted": false,
            "seconds": 0.0,
        })
    );
}

#[tokio::test]
async fn a_date_line_carries_every_field_of_its_commit() {
    let world = World::new();
    world.grow(165).await;
    let settings = Settings {
        max_dates: Some(0),
        ..world.settings()
    };
    let ran = world.run(settings).await;
    ran.assert_ok();
    let line = ran.step(&ERC20, "start", d(4));
    let mut keys: Vec<&str> = line
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "attempts",
            "blocks",
            "candidates",
            "data_change",
            "date",
            "delta_version",
            "event",
            "files",
            "files_removed",
            "kind",
            "reads",
            "recovered",
            "rejected",
            "rows",
            "rows_removed",
            "seconds",
            "table",
        ]
    );
    // The counts are those of the rules on the same blocks.
    let rows = world.rows(160..=165);
    let (derived, counters) =
        tables::testing::derive(&ERC20, &logs(&rows.logs), &lookup(&rows.transactions)).unwrap();
    assert_eq!(line["rows"], derived.num_rows(), "{line}");
    assert_eq!(line["candidates"], counters.candidates, "{line}");
    let rejected: BTreeMap<&str, u64> = counters.rejected.iter().copied().collect();
    assert_eq!(line["rejected"], json!(rejected), "{line}");
    assert!(rejected.values().sum::<u64>() > 0, "the chain has rejects");
    assert_eq!(line["delta_version"], 1, "{line}");
    assert_eq!(line["files"], 1, "{line}");

    let table = ran.table(&ERC20);
    let mut keys: Vec<&str> = table
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "backfill_blocked",
            "backfill_remaining_dates",
            "dates_committed",
            "event",
            "first",
            "head",
            "head_timestamp",
            "lag_blocks",
            "lag_seconds",
            "log_tail_commits",
            "low",
            "reason",
            "refill_pending",
            "source_first_date",
            "source_frontier",
            "source_frontier_timestamp",
            "state",
            "table",
            "version",
        ]
    );
    // `--max-dates 0`: the head and nothing else, which is a success.
    assert_eq!(table["backfill_remaining_dates"], 3, "{table}");
    assert_eq!(table["low"], "2026-09-23", "{table}");
    // The region starts at the open date's first block, which the source
    // still starts at.
    assert_eq!(table["first"], 160, "{table}");
    assert_eq!(table["refill_pending"], false, "{table}");
}

#[tokio::test]
async fn a_run_appends_what_the_source_gained_and_commits_nothing_when_nothing_is_new() {
    let world = World::new();
    world.grow(165).await;
    world.run(world.settings()).await.assert_ok();

    world.grow(170).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.steps(table), steps(&[("append", 4)]), "{}", ran.text);
        let line = ran.step(table, "append", d(4));
        assert_eq!(line["blocks"], json!([166, 170]), "{line}");
        assert_eq!(line["files_removed"], 0, "{line}");
        assert_eq!(line["rows_removed"], 0, "{line}");
        assert_eq!(line["data_change"], true, "{line}");
        assert_eq!(world.check(table).await.head, 170);
        // The open date grows by pieces.
        assert_eq!(world.kinds(table, d(4)).await, [FileKind::Append; 2]);
    }

    // Nothing new: no commit, and the tables are at the version they had.
    let before = (world.version(&ERC20).await, world.version(&NATIVE).await);
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    assert_eq!(ran.table(&ERC20)["dates_committed"], 0);
    let after = (world.version(&ERC20).await, world.version(&NATIVE).await);
    assert_eq!(after, before);
    world.check(&ERC20).await;
    world.check(&NATIVE).await;
}

/// The seal of a date, as its commit is in the log: every action a rewrite
/// without a data change.
async fn assert_pure_rewrite(world: &World, table: &TableSpec, line: &Value) {
    assert_eq!(line["data_change"], false, "{line}");
    assert_eq!(line["rows"], line["rows_removed"], "{line}");
    let version = line["delta_version"].as_u64().unwrap();
    let actions = commit_json(&world.core(), table.name, version);
    let (removes, adds) = (actions_of(&actions, "remove"), actions_of(&actions, "add"));
    assert_eq!(
        removes.len() as u64,
        line["files_removed"].as_u64().unwrap()
    );
    assert_eq!(adds.len() as u64, line["files"].as_u64().unwrap());
    for action in removes.iter().chain(&adds) {
        assert_eq!(action["dataChange"], false, "{action}");
    }
    for add in adds {
        assert_eq!(add["tags"]["fireparq.derive.kind"], "whole", "{add}");
    }
}

#[tokio::test]
async fn a_date_that_closes_from_a_mid_day_head_gets_its_tail_then_a_pure_seal() {
    let world = World::new();
    world.grow(165).await;
    let head_only = Settings {
        max_dates: Some(0),
        ..world.settings()
    };
    world.run(head_only.clone()).await.assert_ok();

    // Day 4 ends at block 179 and day 5 has begun.
    world.grow(185).await;
    let ran = world.run(head_only).await;
    ran.assert_ok();
    assert!(ran.of("inconsistency").is_empty(), "{}", ran.text);
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 4), ("whole", 5), ("seal", 4)]),
            "{}",
            ran.text
        );
        // The tail is an ordinary append of the tail's rows alone.
        let tail = ran.step(table, "append", d(4));
        assert_eq!(tail["blocks"], json!([166, 179]), "{tail}");
        assert_eq!(tail["data_change"], true, "{tail}");
        assert_eq!(
            tail["rows"],
            world.oracle(table, None, 166..=179).num_rows(),
            "{tail}"
        );
        let open = ran.step(table, "whole", d(5));
        assert_eq!(open["blocks"], json!([180, 185]), "{open}");
        // The seal replaces the two pieces by the same rows as one file.
        let seal = ran.step(table, "seal", d(4));
        assert_eq!(seal["blocks"], json!([160, 179]), "{seal}");
        assert_eq!(seal["files_removed"], 2, "{seal}");
        assert_eq!(
            seal["rows"],
            world.oracle(table, None, 160..=179).num_rows()
        );
        assert_pure_rewrite(&world, table, seal).await;

        assert_eq!(world.check(table).await.head, 185);
        assert_eq!(world.kinds(table, d(4)).await, [FileKind::Whole]);
        assert_eq!(world.kinds(table, d(5)).await, [FileKind::Append]);
    }
    // Both heads reach the frontier before either date is sealed.
    let kinds: Vec<String> = ran.dates().into_iter().map(|(_, kind, _)| kind).collect();
    assert_eq!(
        kinds,
        ["append", "whole", "append", "whole", "seal", "seal"],
        "{}",
        ran.text
    );

    // A sealed date is not sealed again.
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert!(ran.dates().iter().all(|(_, kind, _)| kind == "backfill"));
}

#[tokio::test]
async fn a_date_the_previous_run_left_at_its_last_block_is_sealed_without_a_tail() {
    let world = World::new();
    // The source's frontier is exactly the last block of day 4.
    world.grow(179).await;
    let head_only = Settings {
        max_dates: Some(0),
        tables: only(&ERC20),
        ..world.settings()
    };
    world.run(head_only.clone()).await.assert_ok();
    assert_eq!(world.check(&ERC20).await.head, 179);

    world.grow(185).await;
    let ran = world.run(head_only).await;
    ran.assert_ok();
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("whole", 5), ("seal", 4)]),
        "{}",
        ran.text
    );
    let seal = ran.step(&ERC20, "seal", d(4));
    assert_eq!(seal["files_removed"], 1, "{seal}");
    assert_pure_rewrite(&world, &ERC20, seal).await;
    assert_eq!(world.check(&ERC20).await.head, 185);
    assert_eq!(world.kinds(&ERC20, d(4)).await, [FileKind::Whole]);
}

#[tokio::test]
async fn a_range_that_derives_no_row_still_moves_the_head() {
    let world = World::new();
    world.grow(103).await;
    world.run(world.settings()).await.assert_ok();
    // Block 104 has no transaction: nothing to derive from it.
    world.grow(104).await;
    assert!(world.rows(104..=104).transactions.is_empty());

    let before = world.version(&ERC20).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        let line = ran.step(table, "append", d(1));
        assert_eq!(line["blocks"], json!([104, 104]), "{line}");
        assert_eq!((&line["rows"], &line["files"]), (&json!(0), &json!(0)));
        assert_eq!(ran.table(table)["head"], 104);
        assert_eq!(world.check(table).await.head, 104);
    }
    // A commit of the four records and nothing else.
    assert_eq!(world.version(&ERC20).await, before + 1);
    let actions = commit_json(&world.core(), ERC20.name, before + 1);
    assert_eq!(actions_of(&actions, "txn").len(), 4, "{actions:?}");
    assert!(actions_of(&actions, "add").is_empty(), "{actions:?}");
    // The next run has nothing to read again.
    assert!(world.run(world.settings()).await.of("date").is_empty());
}

#[tokio::test]
async fn max_dates_bounds_the_backfill_of_a_run_newest_first() {
    let world = World::new();
    world.grow(185).await;
    let capped = |dates: u64| Settings {
        max_dates: Some(dates),
        ..world.settings()
    };

    // One date per table, although two would be derived at once.
    let ran = world.run(capped(1)).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.steps(table), steps(&[("start", 5), ("backfill", 4)]));
        assert_eq!(ran.table(table)["backfill_remaining_dates"], 3);
        assert_eq!(world.check(table).await.low, d(4));
    }
    assert_eq!(ran.done()["budget_exhausted"], false);

    // The next run goes on below it, two dates in one batch.
    let ran = world.run(capped(2)).await;
    ran.assert_ok();
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("backfill", 3), ("backfill", 2)])
    );
    assert_eq!(world.check(&ERC20).await.low, d(2));
    assert_eq!(world.check(&NATIVE).await.low, d(2));

    // `--max-dates 0`: nothing of the backfill, which is still a success.
    let ran = world.run(capped(0)).await;
    ran.assert_ok();
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    assert_eq!(ran.table(&ERC20)["backfill_remaining_dates"], 1);

    // Without a cap the run ends at the source's first date.
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&NATIVE), steps(&[("backfill", 1)]));
    assert_eq!(ran.table(&NATIVE)["backfill_remaining_dates"], 0);
    assert_eq!(world.check(&ERC20).await.low, d(1));
}

#[tokio::test]
async fn the_time_budget_ends_a_backfill_after_the_dates_in_flight() {
    let world = World::new();
    world.grow(185).await;
    let settings = Settings {
        tables: only(&ERC20),
        max_seconds: 150,
        ..world.settings()
    };
    // Every commit takes 100 s: the start ends at 100 s, and the two dates of
    // the first batch start then, inside the budget. The first lands at 200
    // s, past it, and the second was started and lands all the same.
    let ran = world.run_timed(settings, 100.0).await;
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("start", 5), ("backfill", 4), ("backfill", 3)]),
        "{}",
        ran.text
    );
    assert_eq!(ran.done()["budget_exhausted"], true, "{}", ran.text);
    assert_eq!(ran.done()["seconds"], 300.0);
    let line = ran.table(&ERC20);
    // The head reached the frontier: a backfill that is left is no failure.
    assert_eq!(line["state"], "ok", "{line}");
    assert_eq!(line["backfill_remaining_dates"], 2, "{line}");
    assert_eq!(world.check(&ERC20).await.low, d(3));

    // Without a time limit the next run finishes it.
    let unlimited = Settings {
        tables: only(&ERC20),
        max_seconds: 0,
        ..world.settings()
    };
    let ran = world.run_timed(unlimited, 100.0).await;
    ran.assert_ok();
    assert_eq!(ran.done()["budget_exhausted"], false);
    assert_eq!(world.check(&ERC20).await.low, d(1));
}

#[tokio::test]
async fn a_head_the_budget_leaves_short_of_the_first_frontier_fails_the_run() {
    let world = World::new();
    world.grow(105).await;
    let settings = Settings {
        tables: only(&ERC20),
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();

    // An outage: the source went on to day 4.
    world.grow(165).await;
    let short = Settings {
        max_seconds: 150,
        ..settings.clone()
    };
    let ran = world.run_timed(short, 100.0).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    // The tail of day 1 and day 2 were started inside the budget.
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 1), ("whole", 2)]));
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["head"], 139, "{line}");
    assert_eq!(line["lag_blocks"], 26, "{line}");
    assert!(line["lag_seconds"].as_f64().unwrap() > 86_400.0, "{line}");
    let reason = line["reason"].as_str().unwrap();
    assert!(
        reason.contains("the head is at block 139 and the source frontier was 165")
            && reason.contains("`--max-seconds`"),
        "{reason}"
    );
    assert_eq!(ran.done()["failed"], json!(["erc20_transfers"]));
    assert_eq!(ran.done()["budget_exhausted"], true);
    // What was committed is whole: the table is two days behind, not wrong.
    assert_eq!(world.check(&ERC20).await.head, 139);

    let ran = world.run(settings).await;
    ran.assert_ok();
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("whole", 3), ("whole", 4), ("seal", 1)]),
        "{}",
        ran.text
    );
    assert_eq!(world.check(&ERC20).await.head, 165);
}

#[tokio::test]
async fn a_head_at_the_first_frontier_succeeds_although_the_source_went_on() {
    let world = World::new();
    world.grow(165).await;
    let settings = Settings {
        tables: only(&ERC20),
        max_dates: Some(0),
        max_seconds: 150,
        ..world.settings()
    };
    // The start takes 200 s, longer than the budget, and the source gains
    // five blocks meanwhile: the second round pins them and may not start.
    let clock = Arc::new(FakeClock::new());
    let (ticking, lake, chain) = (Arc::clone(&clock), world.root.join("lake"), world.chain);
    let mut grown = false;
    let on_line = move |line: &Value| {
        if line["event"] == "date" && !grown {
            grown = true;
            ticking.advance(200.0);
            let lake = lake.clone();
            elsewhere(move || async move { Lake::new(&lake).flush(&chain, 166..=170).await });
        }
    };
    let ran = invoke(settings.clone(), &[], clock, Box::new(on_line)).await;
    world.frontier.set(170);

    // A run is measured by the frontier it first saw: a source that outruns
    // a run's budget is no failure, the next run follows.
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert_eq!(ran.steps(&ERC20), steps(&[("start", 4)]), "{}", ran.text);
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "ok", "{line}");
    assert_eq!(
        (&line["head"], &line["source_frontier"], &line["lag_blocks"]),
        (&json!(165), &json!(170), &json!(5)),
        "{line}"
    );
    // Five blocks of 72 minutes.
    assert_eq!(line["lag_seconds"], 21_600.0, "{line}");
    assert_eq!(ran.done()["budget_exhausted"], true);
    assert_eq!(world.check(&ERC20).await.head, 165);

    let ran = world.run(settings).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 4)]));
    assert_eq!(world.check(&ERC20).await.head, 170);
}

#[tokio::test]
async fn an_outage_is_caught_up_date_by_date_and_only_the_date_in_pieces_is_sealed() {
    let world = World::new();
    world.grow(105).await;
    world.run(world.settings()).await.assert_ok();

    world.grow(165).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[
                ("append", 1),
                ("whole", 2),
                ("whole", 3),
                ("whole", 4),
                ("seal", 1)
            ]),
            "{}",
            ran.text
        );
        // A closed date derived in one commit is whole at once.
        let closed = ran.step(table, "whole", d(2));
        assert_eq!(closed["blocks"], json!([120, 139]), "{closed}");
        assert_eq!(closed["data_change"], true, "{closed}");
        assert_pure_rewrite(&world, table, ran.step(table, "seal", d(1))).await;
        for day in 1..=3 {
            assert_eq!(world.kinds(table, d(day)).await, [FileKind::Whole]);
        }
        assert_eq!(world.kinds(table, d(4)).await, [FileKind::Append]);
        let progress = world.check(table).await;
        assert_eq!((progress.head, progress.low), (165, d(1)));
    }
}

#[tokio::test]
async fn small_files_hold_whole_blocks_in_the_order_of_the_source() {
    let world = World::new();
    world.grow(165).await;
    // A file ends at the first block boundary after four rows.
    let settings = Settings {
        file_rows: 4,
        ..world.settings()
    };
    let ran = world.run(settings).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert!(
            ran.step(table, "backfill", d(2))["files"].as_u64().unwrap() > 2,
            "{}",
            ran.text
        );
        // The invariant reads the files in block order: their rows are the
        // source's, in its order, each key once.
        world.check(table).await;
    }
}

/// A chain whose second day holds blocks and nothing else.
fn without_day_two(rows: &mut ChainRows) {
    let (first, last) = day_blocks(2);
    let outside = |block: i64| !(first..=last).contains(&block);
    rows.transactions.retain(|row| outside(row.block_num));
    rows.logs.retain(|row| outside(row.block_num));
    rows.calls.retain(|row| outside(row.block_num));
}

#[tokio::test]
async fn a_date_without_a_row_is_backfilled_by_a_commit_that_only_moves_the_low_date() {
    let world = World::edited(without_day_two);
    world.grow(165).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[
                ("start", 4),
                ("backfill", 3),
                ("backfill", 2),
                ("backfill", 1)
            ])
        );
        let empty = ran.step(table, "backfill", d(2));
        assert_eq!((&empty["rows"], &empty["files"]), (&json!(0), &json!(0)));
        assert_eq!(empty["candidates"], 0, "{empty}");
        assert_eq!(world.check(table).await.low, d(1));
        assert!(world.kinds(table, d(2)).await.is_empty());
    }
}

/// A chain in which every transaction 1 of a block transfers nothing: a
/// transfer the release's rules keep and `skip-zero-amount` drops.
#[cfg(debug_assertions)]
fn with_zero_amounts(rows: &mut ChainRows) {
    for log in rows.logs.iter_mut().filter(|log| log.tx_index == 1) {
        log.data = log.data.as_ref().map(|_| tables::testing::word(0));
    }
}

/// A later release of the `erc20_transfers` decoder, for a debug build.
#[cfg(debug_assertions)]
const BUMP: (&str, &str) = (
    "FIREPARQ_DEBUG_DERIVE_DECODER",
    "erc20_transfers:2:skip-zero-amount",
);

#[cfg(debug_assertions)]
#[tokio::test]
async fn a_decoder_bump_rebuilds_newest_first_and_no_date_ever_mixes_two_versions() {
    let world = World::edited(with_zero_amounts);
    world.grow(165).await;
    let settings = Settings {
        tables: only(&ERC20),
        ..world.settings()
    };
    // The release's decoder derives every date.
    world.run(settings.clone()).await.assert_ok();
    assert_eq!(world.check(&ERC20).await.low, d(1));
    let old = Era {
        version: 1,
        rule: None,
        head: Some(165),
    };
    let new = Era {
        version: 2,
        rule: Some("skip-zero-amount"),
        head: None,
    };
    // The rule changes the rows of every date, so a date tells its version.
    for day in 1..=4 {
        let (first, last) = day_blocks(day);
        let (before, after) = (
            world.oracle(&ERC20, None, first..=last),
            world.oracle(&ERC20, new.rule, first..=last),
        );
        assert!(after.num_rows() < before.num_rows(), "day {day}");
        assert!(after.num_rows() > 0, "day {day}");
    }

    // The source goes on, and a release with another decoder version runs,
    // one backfill date per run.
    world.grow(170).await;
    let bounded = Settings {
        max_dates: Some(1),
        ..settings.clone()
    };
    let ran = world.run_in(bounded.clone(), &[BUMP]).await;
    ran.assert_ok();
    assert_eq!(
        ran.events[0]["decoder_versions"],
        json!({"erc20_transfers": 2})
    );
    assert_eq!(
        ran.events[0]["debug_faults"]["decoder"],
        "erc20_transfers:2:skip-zero-amount"
    );
    assert_eq!(ran.steps(&ERC20), steps(&[("start", 4), ("backfill", 3)]));
    // The start replaces the open date's old files in the commit that
    // raises the version.
    let start = ran.step(&ERC20, "start", d(4));
    assert_eq!(start["files_removed"], 1, "{start}");
    assert_eq!(start["data_change"], true, "{start}");
    assert!(
        start["rejected"]["debug:skip-zero-amount"]
            .as_u64()
            .unwrap()
            > 0
    );
    let line = ran.table(&ERC20);
    assert_eq!(
        (&line["version"], &line["low"]),
        (&json!(2), &json!("2026-09-22"))
    );
    assert_eq!(line["backfill_remaining_dates"], 2, "{line}");

    // The release before the bump must not write the table again.
    let before = world.version(&ERC20).await;
    let ran = world.run(settings.clone()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let refused = ran.of("refused");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(refused[0]["reason"], "decoder_version_ahead");
    assert_eq!(refused[0]["table_version"], 2);
    assert_eq!(refused[0]["release_version"], 1);
    assert_eq!(ran.table(&ERC20)["state"], "refused");
    assert_eq!(ran.done()["refused"], json!(["erc20_transfers"]));
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    assert_eq!(world.version(&ERC20).await, before, "no commit");

    // The source keeps growing while the rebuild goes on.
    world.grow(172).await;
    let ran = world.run_in(bounded.clone(), &[BUMP]).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 4), ("backfill", 2)]));
    let ran = world.run_in(bounded, &[BUMP]).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("backfill", 1)]));
    assert_eq!(ran.table(&ERC20)["backfill_remaining_dates"], 0);

    // At every version of the log, each date is all one decoder version:
    // the old rows up to the old head, or the new rows up to the new one.
    let latest = world.version(&ERC20).await;
    let mut versions = BTreeSet::new();
    for version in 0..=latest {
        let progress = world.invariant(&ERC20, Some(version), &[old, new]).await;
        versions.extend(progress.map(|progress| progress.version));
    }
    assert_eq!(versions, BTreeSet::from([1, 2]));
    let end = world.invariant(&ERC20, None, &[new]).await.unwrap();
    assert_eq!((end.version, end.head, end.low), (2, 172, d(1)));
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn a_fault_that_names_nothing_is_a_configuration_error() {
    let world = World::new();
    world.grow(105).await;
    for (variable, value, message) in [
        (
            "FIREPARQ_DEBUG_DERIVE_DECODER",
            "erc20_transfers:1:skip-zero-amount",
            "is not above this release's 1",
        ),
        (
            "FIREPARQ_DEBUG_DERIVE_DECODER",
            "erc20_transfers:2:skip-create",
            "reads the column `call_type`, which `erc20_transfers` does not have",
        ),
        (
            "FIREPARQ_DEBUG_FAULT",
            "crash-after-commit-vacuum:erc20_transfers",
            "names the point `crash-after-commit-vacuum`",
        ),
        (
            "FIREPARQ_DEBUG_FAULT",
            "crash-before-seal:logs",
            "names the table `logs`, which this run does not derive",
        ),
    ] {
        let ran = world.run_in(world.settings(), &[(variable, value)]).await;
        assert_eq!(ran.status, 2, "{}", ran.text);
        assert_eq!(ran.events.len(), 1, "{}", ran.text);
        assert_eq!(ran.events[0]["event"], "config_error");
        let found = ran.events[0]["message"].as_str().unwrap();
        assert!(found.contains(message), "{found}");
    }
    // Nothing was requested: no table was created.
    assert!(!world.core().exists());
}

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

#[tokio::test]
async fn a_source_behind_the_head_is_refused_and_nothing_is_committed() {
    let world = World::new();
    world.grow(150).await;
    // A copy of the lake as it is now: the same Delta tables, left behind.
    let stale = world.root.join("stale");
    copy_tree(&world.root.join("lake"), &stale);
    world.grow(165).await;
    world.run(world.settings()).await.assert_ok();
    let before = (world.version(&ERC20).await, world.version(&NATIVE).await);

    let behind = Settings {
        source: Some(stale.display().to_string()),
        ..world.settings()
    };
    let ran = world.run(behind).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let lines = ran.of("source_behind");
    assert_eq!(lines.len(), 2, "{}", ran.text);
    for line in lines {
        assert_eq!(
            (&line["head"], &line["first"], &line["frontier"]),
            (&json!(165), &json!(100), &json!(150)),
            "{line}"
        );
    }
    for table in [&ERC20, &NATIVE] {
        let line = ran.table(table);
        assert_eq!(line["state"], "refused", "{line}");
        assert_eq!(line["head"], 165, "{line}");
        assert_eq!(line["lag_blocks"], 0, "{line}");
    }
    assert_eq!(
        ran.done()["refused"],
        json!(["erc20_transfers", "native_transfers"])
    );
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    let after = (world.version(&ERC20).await, world.version(&NATIVE).await);
    assert_eq!(after, before, "no commit of any kind");

    // The lake the tables were derived from goes on as if nothing happened.
    world.grow(170).await;
    world.run(world.settings()).await.assert_ok();
    assert_eq!(world.check(&ERC20).await.head, 170);
    assert_eq!(world.check(&NATIVE).await.head, 170);
}

#[tokio::test]
async fn a_recreated_source_is_refused_until_the_run_is_told_to_adopt_it() {
    let world = World::new();
    world.grow(165).await;
    let settings = Settings {
        tables: only(&ERC20),
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();
    let recorded = world.table(&ERC20, None).await.source().unwrap().table_id;

    // The lake was built again: the same chain in other Delta tables.
    let rebuilt = world.another_lake("rebuilt", FIRST..=170).await;
    let from_rebuilt = Settings {
        source: Some(rebuilt.root().display().to_string()),
        ..settings.clone()
    };
    let before = world.version(&ERC20).await;
    let ran = world.run(from_rebuilt.clone()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let changed = ran.of("source_changed");
    assert_eq!(changed.len(), 1, "{}", ran.text);
    assert_eq!(changed[0]["recorded"], json!(recorded));
    let found = changed[0]["found"].as_str().unwrap().to_owned();
    assert_ne!(found, recorded);
    assert_eq!(ran.table(&ERC20)["state"], "refused");
    assert_eq!(world.version(&ERC20).await, before, "no commit");

    // Told to adopt it, the run records the new source and goes on from the
    // head it has.
    let adopting = Settings {
        adopt_source: true,
        ..from_rebuilt.clone()
    };
    let ran = world.run(adopting).await;
    ran.assert_ok();
    let adopted = ran.of("source_adopted");
    assert_eq!(adopted.len(), 1, "{}", ran.text);
    assert_eq!(
        (&adopted[0]["recorded"], &adopted[0]["source"]),
        (&json!(recorded), &json!(found))
    );
    assert_eq!(
        adopted[0]["reason"],
        "`--adopt-source` was given, and the new lake holds the table's head block"
    );
    assert_eq!(adopted[0]["delta_version"], before + 1);
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 4)]));
    let table = world.table(&ERC20, None).await;
    assert_eq!(table.source().unwrap().table_id, found);
    assert_eq!(world.check(&ERC20).await.head, 170);

    // The adoption is recorded: the next run needs no flag, and the lake the
    // table came from first is now the one that is refused.
    world.run(from_rebuilt).await.assert_ok();
    let ran = world.run(settings).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.of("source_changed").len(), 1, "{}", ran.text);
}

#[tokio::test]
async fn a_source_that_does_not_hold_the_head_is_not_adopted() {
    let world = World::new();
    world.grow(165).await;
    let settings = Settings {
        tables: only(&ERC20),
        adopt_source: true,
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();
    let before = world.version(&ERC20).await;

    // Another lake of the chain that starts after the table's head, and one
    // that ends before it.
    let later = world.another_lake("later", 180..=185).await;
    let earlier = world.another_lake("earlier", FIRST..=150).await;
    for (lake, first, frontier) in [(&later, 180, 185), (&earlier, 100, 150)] {
        let other = Settings {
            source: Some(lake.root().display().to_string()),
            ..settings.clone()
        };
        let ran = world.run(other).await;
        assert_eq!(ran.status, 1, "{}", ran.text);
        let behind = ran.of("source_behind");
        assert_eq!(behind.len(), 1, "{}", ran.text);
        assert_eq!(
            (
                &behind[0]["head"],
                &behind[0]["first"],
                &behind[0]["frontier"]
            ),
            (&json!(165), &json!(first), &json!(frontier))
        );
        assert!(ran.of("source_adopted").is_empty(), "{}", ran.text);
        assert_eq!(world.version(&ERC20).await, before, "no commit");
    }
}

#[tokio::test]
async fn a_table_the_lake_cannot_feed_is_skipped_unless_it_was_asked_for() {
    let world = World::new();
    // A lake built without the extended tables has no `calls`, however far
    // it grows.
    let grow = |through: i64| {
        let world = &world;
        async move {
            world.grow(through).await;
            std::fs::remove_dir_all(world.root.join("lake/calls")).unwrap();
        }
    };
    grow(165).await;

    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    let skipped = ran.table(&NATIVE);
    assert_eq!(skipped["state"], "skipped", "{skipped}");
    assert_eq!(
        skipped["reason"],
        "the source has no `calls` table, which `native_transfers` is derived from: the lake \
         was built without it"
    );
    assert_eq!(skipped["head"], Value::Null, "{skipped}");
    assert_eq!(ran.done()["skipped"], json!(["native_transfers"]));
    assert_eq!(ran.table(&ERC20)["state"], "ok");
    assert_eq!(world.check(&ERC20).await.low, d(1));
    assert!(!world.core().join("native_transfers").exists());

    // Asked for by name, the same table fails the run, and the other one is
    // still derived.
    grow(170).await;
    let named = Settings {
        tables: Some(vec!["erc20_transfers".into(), "native_transfers".into()]),
        ..world.settings()
    };
    let ran = world.run(named).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let failed = ran.table(&NATIVE);
    assert_eq!(failed["state"], "failed", "{failed}");
    assert!(
        failed["reason"]
            .as_str()
            .unwrap()
            .starts_with("the source has no `calls` table"),
        "{failed}"
    );
    assert_eq!(ran.done()["failed"], json!(["native_transfers"]));
    assert_eq!(ran.done()["skipped"], json!([]));
    assert_eq!(ran.table(&ERC20)["state"], "ok");
    assert_eq!(world.check(&ERC20).await.head, 170);
    assert!(!world.core().join("native_transfers").exists());
}

#[tokio::test]
async fn a_source_that_breaks_its_contract_is_refused_before_anything_is_created() {
    let world = World::new();
    world.grow(110).await;
    // Blocks 111 to 114 are missing.
    world.frontier.set(114);
    world.grow(120).await;

    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let refused = ran.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(refused[0]["rule"], "blocks_gap");
    assert_eq!(refused[0]["source_table"], "blocks");
    assert_eq!(refused[0]["table"], Value::Null);
    assert_eq!(refused[0]["files"].as_array().unwrap().len(), 2);
    for table in [&ERC20, &NATIVE] {
        let line = ran.table(table);
        assert_eq!(line["state"], "refused", "{line}");
        assert!(line["reason"]
            .as_str()
            .unwrap()
            .contains("blocks 111 to 114 are missing"));
        assert_eq!(line["source_frontier"], Value::Null, "{line}");
    }
    assert!(!world.core().exists(), "nothing was created");
}

#[tokio::test]
async fn a_backfill_date_the_source_refuses_blocks_the_dates_below_it_and_never_the_head() {
    let world = World::new();
    world.grow(165).await;
    // Day 2 of `logs` was compacted by something that keeps no row order.
    let lake = world.lake();
    let day_two = lake.rows("logs", d(2)).await;
    lake.replace(
        "logs",
        d(2),
        vec![FileSpec::untagged(d(2), day_two.clone())],
    )
    .await;

    // Three dates at once: day 3 lands, day 2 is refused, and day 1, which
    // was derived beside them, is not committed below it.
    let three = Settings {
        concurrency: 3,
        ..world.settings()
    };
    let ran = world.run(three.clone()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.steps(&ERC20), steps(&[("start", 4), ("backfill", 3)]));
    let refused = ran.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(
        (
            &refused[0]["table"],
            &refused[0]["source_table"],
            &refused[0]["rule"]
        ),
        (
            &json!("erc20_transfers"),
            &json!("logs"),
            &json!("row_order")
        )
    );
    assert_eq!(refused[0]["date"], "2026-09-21");
    assert_eq!(refused[0]["kind"], "backfill");
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["backfill_blocked"]["date"], "2026-09-21", "{line}");
    assert!(line["reason"]
        .as_str()
        .unwrap()
        .starts_with("the backfill is blocked at 2026-09-21: the source's `logs` table"));
    assert_eq!(
        (&line["head"], &line["low"]),
        (&json!(165), &json!("2026-09-22"))
    );
    assert_eq!(line["backfill_remaining_dates"], 2, "{line}");
    // The files of day 1 were deleted, not left behind, and no commit of
    // them was tried: the run stops by itself, it does not lean on the
    // commit's precondition.
    assert!(world.orphans(&ERC20).await.is_empty());
    assert!(ran.of("conflict").is_empty(), "{}", ran.text);
    assert_eq!(world.check(&ERC20).await.low, d(3));
    // The other table reads no `logs`: it is whole.
    assert_eq!(ran.table(&NATIVE)["state"], "ok");
    assert_eq!(world.check(&NATIVE).await.low, d(1));
    assert_eq!(ran.done()["failed"], json!(["erc20_transfers"]));

    // The head follows the source all the same, run after run.
    world.grow(170).await;
    let ran = world.run(three.clone()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 4)]));
    assert_eq!(ran.table(&ERC20)["head"], 170);
    assert_eq!(ran.table(&ERC20)["backfill_blocked"]["date"], "2026-09-21");
    assert!(world.orphans(&ERC20).await.is_empty());

    // Once the source's date is repaired, the backfill goes on.
    lake.replace("logs", d(2), vec![FileSpec::tagged(d(2), day_two)])
        .await;
    let ran = world.run(three).await;
    ran.assert_ok();
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("backfill", 2), ("backfill", 1)])
    );
    assert_eq!(world.check(&ERC20).await.low, d(1));
}

#[tokio::test]
async fn a_head_the_source_refuses_fails_its_table_and_not_the_other() {
    let world = World::new();
    world.grow(165).await;
    let lake = world.lake();
    let open = lake.rows("calls", d(4)).await;
    lake.replace("calls", d(4), vec![FileSpec::untagged(d(4), open)])
        .await;

    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let refused = ran.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(
        (
            &refused[0]["table"],
            &refused[0]["kind"],
            &refused[0]["rule"]
        ),
        (
            &json!("native_transfers"),
            &json!("start"),
            &json!("row_order")
        )
    );
    let line = ran.table(&NATIVE);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["head"], Value::Null, "{line}");
    assert_eq!(line["dates_committed"], 0, "{line}");
    // Nothing of the failed step is left, and the other table is whole.
    assert!(files_on_disk(&world.core(), NATIVE.name).is_empty());
    assert_eq!(ran.table(&ERC20)["state"], "ok");
    assert_eq!(world.check(&ERC20).await.low, d(1));
    assert_eq!(ran.done()["failed"], json!(["native_transfers"]));
}

#[tokio::test]
async fn a_date_whose_source_file_is_gone_fails_with_a_date_error() {
    let world = World::new();
    world.grow(165).await;
    // A file the log of `logs` still names was deleted: no rule of the
    // contract is broken, the read just fails, also after the refresh that
    // answers a compaction and its VACUUM.
    let lake = world.lake();
    let open = format!("date={}/", d(4));
    let gone: Vec<String> = lake
        .active("logs")
        .await
        .into_iter()
        .filter(|path| path.starts_with(&open))
        .collect();
    assert_eq!(gone.len(), 1, "{gone:?}");
    lake.delete("logs", &gone[0]);

    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert!(ran.of("source_unsupported").is_empty(), "{}", ran.text);
    let errors = ran.of("date_error");
    assert_eq!(errors.len(), 1, "{}", ran.text);
    let error = errors[0];
    assert_eq!(
        (&error["table"], &error["kind"], &error["date"]),
        (
            &json!("erc20_transfers"),
            &json!("start"),
            &json!("2026-09-23")
        ),
        "{error}"
    );
    let message = error["error"].as_str().unwrap();
    assert!(
        message.starts_with(&format!("the source's `logs` file `{}` is gone", gone[0])),
        "{message}"
    );
    assert!(error["seconds"].is_number(), "{error}");
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["reason"], json!(message), "{line}");
    assert!(files_on_disk(&world.core(), ERC20.name).is_empty());
    // The table that reads no `logs` is derived.
    assert_eq!(ran.table(&NATIVE)["state"], "ok");
    assert_eq!(world.check(&NATIVE).await.low, d(1));
}

#[tokio::test]
async fn a_checkpoint_follows_the_hundredth_commit_and_one_that_fails_is_only_reported() {
    // One block a day: every date is one commit, and 104 of them pass the
    // tables' checkpoint interval of 100.
    let world = World::of_days_of(1);
    world.grow_at_once(FIRST + 103).await;
    let capped = |dates: u64| Settings {
        max_dates: Some(dates),
        concurrency: 4,
        ..world.settings()
    };
    // The creation, the start and 96 dates: version 97.
    let ran = world.run(capped(96)).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(world.version(table).await, 97);
        assert_eq!(
            ran.table(table)["log_tail_commits"],
            98,
            "no checkpoint yet"
        );
    }

    // Where the checkpoint of one table goes there is a directory.
    let checkpoint = |table: &TableSpec| {
        let log = world.core().join(table.name).join("_delta_log");
        log.join(format!("{:020}.checkpoint.parquet", 99))
    };
    std::fs::create_dir_all(checkpoint(&ERC20)).unwrap();
    std::fs::write(checkpoint(&ERC20).join("in the way"), b"").unwrap();

    // Versions 98, 99 and 100: the checkpoint follows version 99.
    let ran = world.run(capped(3)).await;
    ran.assert_ok();
    let errors = ran.of("checkpoint_error");
    assert_eq!(errors.len(), 1, "{}", ran.text);
    assert_eq!(
        (&errors[0]["table"], &errors[0]["delta_version"]),
        (&json!("erc20_transfers"), &json!(99)),
        "{}",
        errors[0]
    );
    assert!(!errors[0]["error"].as_str().unwrap().is_empty());
    // Every commit of the run landed once, on its first attempt, and none
    // was settled by reading the log: the failed checkpoint left nothing in
    // the way of the commit after it.
    for line in ran.of("date") {
        assert_eq!(
            (&line["attempts"], &line["recovered"]),
            (&json!(1), &json!(false)),
            "{line}"
        );
    }
    // The commit stands and the run goes on; only the log's tail stays long.
    assert_eq!(ran.steps(&ERC20).len(), 3, "{}", ran.text);
    assert_eq!(ran.table(&ERC20)["state"], "ok");
    assert_eq!(ran.table(&ERC20)["log_tail_commits"], 101);
    // The other table has its checkpoint, and one commit after it.
    assert!(checkpoint(&NATIVE).is_file());
    assert_eq!(ran.table(&NATIVE)["log_tail_commits"], 1);

    // The rest of the backfill, and both tables read back whole: through
    // the checkpoint, which keeps the progress records and the files' tags.
    world.run(capped(100)).await.assert_ok();
    for table in [&ERC20, &NATIVE] {
        let progress = world.check(table).await;
        assert_eq!((progress.head, progress.low), (FIRST + 103, d(1)));
    }
}

#[tokio::test]
async fn a_seal_that_is_no_pure_rewrite_commits_as_a_data_change_and_fails_the_run() {
    let world = World::new();
    world.grow(105).await;
    let settings = Settings {
        tables: only(&ERC20),
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();
    let derived = world.oracle(&ERC20, None, 100..=105).num_rows() as u64;

    // The source goes on, and its first day loses the logs of block 101: a
    // lake that was changed under the table.
    world.grow(125).await;
    let lake = world.lake();
    let mut rows = world.rows(100..=119);
    rows.logs.retain(|log| log.block_num != 101);
    lake.replace("logs", d(1), vec![FileSpec::part(d(1), logs(&rows.logs))])
        .await;

    let ran = world.run(settings).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("append", 1), ("whole", 2), ("seal", 1)])
    );
    let seal = ran.step(&ERC20, "seal", d(1));
    assert_eq!(seal["data_change"], true, "{seal}");
    let lines = ran.of("inconsistency");
    assert_eq!(lines.len(), 1, "{}", ran.text);
    let line = lines[0];
    assert_eq!(line["date"], "2026-09-20", "{line}");
    assert_eq!(line["files_removed"], 2, "{line}");
    assert_eq!(line["rows_written"], seal["rows"], "{line}");
    let (removed, written) = (
        line["rows_removed"].as_u64().unwrap(),
        line["rows_written"].as_u64().unwrap(),
    );
    assert!(written < removed, "{line}");
    assert!(removed > derived, "the tail was appended first: {line}");
    // The run went on to the end and reports the table as failed.
    let table = ran.table(&ERC20);
    assert_eq!(table["state"], "failed", "{table}");
    assert_eq!(table["head"], 125, "{table}");
    assert!(table["reason"]
        .as_str()
        .unwrap()
        .starts_with("the seal of 2026-09-20"));
    assert_eq!(ran.done()["failed"], json!(["erc20_transfers"]));
    // The commit says what it is.
    let version = seal["delta_version"].as_u64().unwrap();
    let actions = commit_json(&world.core(), ERC20.name, version);
    for action in actions_of(&actions, "remove")
        .iter()
        .chain(&actions_of(&actions, "add"))
    {
        assert_eq!(action["dataChange"], true, "{action}");
    }
}

#[tokio::test]
async fn a_run_another_run_overtook_ends_in_conflicts_and_succeeds() {
    let world = World::new();
    world.grow(165).await;
    // No time limit: the run reads the clock once at its start and then
    // when its first step begins, after it pinned the source and admitted
    // both tables. Right there another run does all the work.
    let settings = Settings {
        max_seconds: 0,
        ..world.settings()
    };
    let other = Arc::new(Mutex::new(None));
    let (elsewhere, kept) = (settings.clone(), Arc::clone(&other));
    let gate = Gate {
        clock: FakeClock::new(),
        asked: AtomicUsize::new(0),
        at: 2,
        hook: Mutex::new(Some(Box::new(move || {
            *kept.lock().unwrap() = Some(invoke_elsewhere(elsewhere));
        }))),
    };
    let ran = invoke(settings, &[], Arc::new(gate), Box::new(|_| {})).await;

    let other = other.lock().unwrap().take().expect("the other run ran");
    other.assert_ok();
    assert_eq!(other.steps(&ERC20).len(), 4, "{}", other.text);

    // This run's two starts found the tables started: nothing of them
    // landed, their files are gone, and that is no failure.
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    let conflicts = ran.of("conflict");
    assert_eq!(conflicts.len(), 2, "{}", ran.text);
    for conflict in conflicts {
        assert_eq!(conflict["kind"], "start", "{conflict}");
        assert_eq!(conflict["date"], "2026-09-23", "{conflict}");
        assert_eq!(
            (&conflict["files_deleted"], &conflict["files_kept"]),
            (&json!(1), &json!(0)),
            "{conflict}"
        );
        assert!(conflict["reason"]
            .as_str()
            .unwrap()
            .contains("another run committed first"));
    }
    assert_eq!(
        ran.done()["conflicts"],
        json!(["erc20_transfers", "native_transfers"])
    );
    for table in [&ERC20, &NATIVE] {
        let line = ran.table(table);
        assert_eq!(line["state"], "conflict", "{line}");
        // The line shows the table as the other run left it.
        assert_eq!(
            (&line["head"], &line["low"]),
            (&json!(165), &json!("2026-09-20"))
        );
        assert_eq!(line["dates_committed"], 0, "{line}");
        assert!(world.orphans(table).await.is_empty());
        assert_eq!(world.check(table).await.low, d(1));
    }
}

#[tokio::test]
async fn a_run_with_an_older_pin_leaves_a_table_another_run_advanced() {
    let world = World::new();
    world.grow(165).await;
    let native = Settings {
        tables: only(&NATIVE),
        ..world.settings()
    };
    world.run(native.clone()).await.assert_ok();
    // Where the first table would go, there is a table of `fireparq build`:
    // the run says so while it admits its tables, after it pinned the source
    // at block 165 and before it reads the second table.
    Lake::new(&world.core())
        .create(ERC20.name, &extended_blocks(1..=1))
        .await;
    // Right then the source goes on to block 170 and another run, which pins
    // it there, brings the second table to it.
    let other = Arc::new(Mutex::new(None));
    let kept = Arc::clone(&other);
    let (lake, chain) = (world.root.join("lake"), world.chain);
    let mut elsewhere_once = Some(native);
    let on_line = move |line: &Value| {
        if line["event"] != "refused" {
            return;
        }
        let Some(native) = elsewhere_once.take() else {
            return;
        };
        let lake = lake.clone();
        let ran = elsewhere(move || async move {
            Lake::new(&lake).flush(&chain, 166..=170).await;
            invoke(native, &[], Arc::new(FakeClock::new()), Box::new(|_| {})).await
        });
        *kept.lock().unwrap() = Some(ran);
    };
    let clock = Arc::new(FakeClock::new());
    let ran = invoke(world.settings(), &[], clock, Box::new(on_line)).await;
    world.frontier.set(170);

    let other = other.lock().unwrap().take().expect("the other run ran");
    other.assert_ok();
    assert_eq!(other.steps(&NATIVE), steps(&[("append", 4)]));
    let version = world.version(&NATIVE).await;

    // This run found the table's head above the frontier it had pinned,
    // pinned again, found the head there, and left the table alone.
    let conflicts = ran.of("conflict");
    assert_eq!(conflicts.len(), 1, "{}", ran.text);
    let conflict = conflicts[0];
    assert_eq!(conflict["table"], "native_transfers", "{conflict}");
    assert_eq!(
        (
            &conflict["head"],
            &conflict["pinned"],
            &conflict["frontier"]
        ),
        (&json!(170), &json!(165), &json!(170)),
        "{conflict}"
    );
    assert!(conflict["reason"]
        .as_str()
        .unwrap()
        .contains("another run, which read the source later, is ahead"));
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    assert!(ran.of("source_behind").is_empty(), "{}", ran.text);
    let line = ran.table(&NATIVE);
    assert_eq!(line["state"], "conflict", "{line}");
    assert_eq!(line["head"], 170, "no head regression: {line}");
    assert_eq!(line["dates_committed"], 0, "{line}");
    assert_eq!(world.version(&NATIVE).await, version, "no commit");
    assert_eq!(world.check(&NATIVE).await.head, 170);
    // The run fails for the other table's sake alone.
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.of("refused")[0]["reason"], "descriptor");
    assert_eq!(ran.table(&ERC20)["state"], "refused");
    assert_eq!(ran.done()["conflicts"], json!(["native_transfers"]));
    assert_eq!(ran.done()["refused"], json!(["erc20_transfers"]));
    assert_eq!(ran.done()["failed"], json!([]));
}

#[tokio::test]
async fn a_table_another_run_moved_is_read_again_in_the_next_round() {
    let world = World::new();
    world.grow(165).await;
    // When this run's first commit is out, another run does everything
    // that is left. This run then finds its plans overtaken, table by table.
    let other = Arc::new(Mutex::new(None));
    let (elsewhere, kept) = (world.settings(), Arc::clone(&other));
    let on_line = move |line: &Value| {
        if line["event"] == "date" && kept.lock().unwrap().is_none() {
            *kept.lock().unwrap() = Some(invoke_elsewhere(elsewhere.clone()));
        }
    };
    let clock = Arc::new(FakeClock::new());
    let ran = invoke(world.settings(), &[], clock, Box::new(on_line)).await;

    let other = other.lock().unwrap().take().expect("the other run ran");
    other.assert_ok();
    // This run started the first table; the other run started the second
    // and backfilled both.
    assert_eq!(ran.steps(&ERC20), steps(&[("start", 4)]), "{}", ran.text);
    assert!(ran.steps(&NATIVE).is_empty(), "{}", ran.text);
    assert!(other
        .steps(&ERC20)
        .iter()
        .all(|(kind, _)| kind == "backfill"));
    assert_eq!(other.steps(&NATIVE).len(), 4, "{}", other.text);

    // Its start of the second table and its backfill of the first lost,
    // and the round after read both tables again and found nothing to do.
    let conflicts: Vec<(String, String)> = ran
        .of("conflict")
        .into_iter()
        .map(|line| {
            let text = |key: &str| line[key].as_str().unwrap().to_owned();
            (text("table"), text("kind"))
        })
        .collect();
    assert_eq!(
        conflicts,
        [
            ("native_transfers".to_owned(), "start".to_owned()),
            ("erc20_transfers".to_owned(), "backfill".to_owned()),
        ],
        "{}",
        ran.text
    );
    ran.assert_ok();
    assert_eq!(ran.done()["conflicts"], json!([]), "{}", ran.text);
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.table(table)["state"], "ok");
        assert!(world.orphans(table).await.is_empty());
        let progress = world.check(table).await;
        assert_eq!((progress.head, progress.low), (165, d(1)));
    }
}

/// Every table derived up to the head from the first block the lake holds
/// of each date, after every run: [`World::check`] for both tables.
async fn check_both(world: &World) -> [Progress; 2] {
    [world.check(&ERC20).await, world.check(&NATIVE).await]
}

#[tokio::test]
async fn the_lanes_of_a_parallel_backfill_committed_out_of_order_are_derived_whole() {
    // Lanes [100, 130), [130, 160) and [160, 190) of a backfill, and the
    // middle one commits its first batch first: day 2 (blocks 120 to 139)
    // is in the lake from block 130 only.
    let world = World::new();
    world.flush(130..=145).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("start", 3), ("backfill", 2)]),
            "{}",
            ran.text
        );
        assert_eq!(ran.table(table)["first"], 130);
        assert_eq!(ran.table(table)["refill_pending"], false);
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (145, d(2), 130)
        );
    }

    // The top lane's first batch: blocks 146 to 159 are missing, and the
    // lake is refused as it is.
    world.flush(160..=170).await;
    let before = (world.version(&ERC20).await, world.version(&NATIVE).await);
    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let refused = ran.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(refused[0]["rule"], "blocks_gap");
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    let after = (world.version(&ERC20).await, world.version(&NATIVE).await);
    assert_eq!(after, before, "no commit");
    check_both(&world).await;

    // Every lane completes: the low date gained blocks 120 to 129 at its
    // front. It is derived again whole from block 120, after the heads and
    // before the backfill below it, and the date the head was in is sealed.
    world.flush(146..=159).await;
    world.flush(100..=129).await;
    world.flush(171..=189).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[
                ("append", 3),
                ("whole", 4),
                ("whole", 5),
                ("refill", 2),
                ("seal", 3),
                ("backfill", 1),
            ]),
            "{}",
            ran.text
        );
        let refill = ran.step(table, "refill", d(2));
        assert_eq!(refill["blocks"], json!([120, 139]), "{refill}");
        assert_eq!(refill["data_change"], true, "{refill}");
        assert_eq!(refill["files_removed"], 1, "{refill}");
        let short = world.oracle(table, None, 130..=139).num_rows();
        assert_eq!(refill["rows_removed"], short, "{refill}");
        assert_eq!(
            refill["rows"],
            world.oracle(table, None, 120..=139).num_rows(),
            "{refill}"
        );
        assert_eq!(world.kinds(table, d(2)).await, [FileKind::Whole]);
        assert_eq!(ran.table(table)["first"], 100);
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (189, d(1), 100)
        );
    }

    // The live writer goes on, run after run.
    world.grow(230).await;
    world.run(world.settings()).await.assert_ok();
    check_both(&world).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    for progress in check_both(&world).await {
        assert_eq!((progress.head, progress.low), (230, d(1)));
    }
}

#[tokio::test]
async fn a_lake_adopted_that_was_rebuilt_from_a_lower_block_is_derived_from_it() {
    let world = World::new();
    world.flush(130..=165).await;
    world.run(world.settings()).await.assert_ok();
    for progress in check_both(&world).await {
        assert_eq!((progress.low, progress.first), (d(2), 130));
    }

    // The lake is rebuilt from block 100, and the run is told to adopt it.
    let rebuilt = world.another_lake("rebuilt", FIRST..=170).await;
    world.lake_first.set(FIRST);
    let adopting = Settings {
        source: Some(rebuilt.root().display().to_string()),
        adopt_source: true,
        ..world.settings()
    };
    let ran = world.run(adopting).await;
    ran.assert_ok();
    assert_eq!(ran.of("source_adopted").len(), 2, "{}", ran.text);
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 4), ("refill", 2), ("backfill", 1)]),
            "{}",
            ran.text
        );
        assert_eq!(ran.step(table, "refill", d(2))["blocks"], json!([120, 139]));
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (170, d(1), 100)
        );
    }
}

#[tokio::test]
async fn the_open_low_date_that_grows_at_its_front_is_derived_again_up_to_the_head() {
    // The lake holds one date, from block 130 of the twenty of day 2.
    let world = World::new();
    world.flush(130..=135).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("start", 2)]));
    check_both(&world).await;

    // Blocks 120 to 129 arrive below it: the open date is derived again
    // from block 120 up to the head, as the piece an open date is.
    world.flush(120..=129).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.steps(table), steps(&[("refill", 2)]), "{}", ran.text);
        let refill = ran.step(table, "refill", d(2));
        assert_eq!(refill["blocks"], json!([120, 135]), "{refill}");
        assert_eq!(refill["files_removed"], 1, "{refill}");
        assert_eq!(world.kinds(table, d(2)).await, [FileKind::Append]);
        let line = ran.table(table);
        assert_eq!(
            (&line["head"], &line["first"], &line["refill_pending"]),
            (&json!(135), &json!(120), &json!(false)),
            "{line}"
        );
    }
    for progress in check_both(&world).await {
        assert_eq!((progress.head, progress.first), (135, 120));
    }

    // The date closes and the lake reaches block 100: its seal is a pure
    // rewrite of the refilled piece and the tail, and the backfill goes on.
    world.flush(100..=119).await;
    world.flush(136..=150).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 2), ("whole", 3), ("seal", 2), ("backfill", 1)]),
            "{}",
            ran.text
        );
        assert_eq!(ran.step(table, "seal", d(2))["data_change"], false);
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (150, d(1), 100)
        );
    }
}

#[tokio::test]
async fn a_closed_low_date_in_pieces_that_grew_at_its_front_is_refilled_in_place_of_its_seal() {
    let world = World::new();
    world.flush(130..=135).await;
    world.run(world.settings()).await.assert_ok();

    // Day 2 closes, and gains its blocks 120 to 129: its pieces hold fewer
    // rows than the date derived whole, which a seal would report as an
    // inconsistency. The refill derives it whole instead.
    world.flush(100..=129).await;
    world.flush(136..=150).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 2), ("whole", 3), ("refill", 2), ("backfill", 1)]),
            "{}",
            ran.text
        );
        let refill = ran.step(table, "refill", d(2));
        assert_eq!(refill["blocks"], json!([120, 139]), "{refill}");
        assert_eq!(
            (&refill["files_removed"], &refill["data_change"]),
            (&json!(2), &json!(true)),
            "{refill}"
        );
        assert_eq!(world.kinds(table, d(2)).await, [FileKind::Whole]);
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (150, d(1), 100)
        );
    }
    // Nothing is left to do.
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert!(ran.of("date").is_empty(), "{}", ran.text);
}

#[tokio::test]
async fn a_refill_another_run_committed_first_is_a_conflict_and_its_files_are_deleted() {
    let world = World::new();
    world.flush(130..=165).await;
    let settings = Settings {
        tables: only(&ERC20),
        max_seconds: 0,
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();
    world.flush(100..=129).await;

    // No time limit: the run reads the clock at its start and when its
    // refill begins (its head is at the frontier). Right there another run
    // refills the date, and nothing else (one date of a cap).
    let other = Arc::new(Mutex::new(None));
    let one = Settings {
        max_dates: Some(1),
        ..settings.clone()
    };
    let (elsewhere, kept) = (one, Arc::clone(&other));
    let gate = Gate {
        clock: FakeClock::new(),
        asked: AtomicUsize::new(0),
        at: 2,
        hook: Mutex::new(Some(Box::new(move || {
            *kept.lock().unwrap() = Some(invoke_elsewhere(elsewhere));
        }))),
    };
    let ran = invoke(settings, &[], Arc::new(gate), Box::new(|_| {})).await;
    let other = other.lock().unwrap().take().expect("the other run ran");
    other.assert_ok();
    assert_eq!(other.steps(&ERC20), steps(&[("refill", 2)]));

    // This run's refill was planned at the first block 130, and found 120.
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    let conflicts = ran.of("conflict");
    assert_eq!(conflicts.len(), 1, "{}", ran.text);
    let conflict = conflicts[0];
    assert_eq!(
        (&conflict["kind"], &conflict["date"]),
        (&json!("refill"), &json!("2026-09-21")),
        "{conflict}"
    );
    assert_eq!(
        conflict["reason"],
        "the table's first block is 120, and the step was planned at 130: another run \
         committed first"
    );
    assert_eq!(
        (&conflict["files_deleted"], &conflict["files_kept"]),
        (&json!(1), &json!(0)),
        "{conflict}"
    );
    assert_eq!(ran.done()["conflicts"], json!(["erc20_transfers"]));
    assert_eq!(ran.table(&ERC20)["state"], "conflict");
    assert!(world.orphans(&ERC20).await.is_empty());
    let progress = world.check(&ERC20).await;
    assert_eq!((progress.low, progress.first), (d(2), 120));

    // The next run backfills the date below.
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("backfill", 1)]));
    let progress = world.check(&ERC20).await;
    assert_eq!((progress.low, progress.first), (d(1), 100));
}

#[tokio::test]
async fn max_dates_zero_leaves_a_refill_pending_and_succeeds() {
    let world = World::new();
    world.flush(130..=165).await;
    world.run(world.settings()).await.assert_ok();
    world.flush(100..=129).await;

    // `--max-dates 0`: the refill counts as a date of the backfill.
    let capped = Settings {
        max_dates: Some(0),
        ..world.settings()
    };
    let ran = world.run(capped).await;
    ran.assert_ok();
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    for table in [&ERC20, &NATIVE] {
        let line = ran.table(table);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(
            (&line["low"], &line["first"], &line["refill_pending"]),
            (&json!("2026-09-21"), &json!(130), &json!(true)),
            "{line}"
        );
        assert_eq!(line["backfill_remaining_dates"], 1, "{line}");
    }

    // One date of a cap: the refill, and the date below it waits for the
    // next run.
    let one = Settings {
        max_dates: Some(1),
        ..world.settings()
    };
    let ran = world.run(one).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("refill", 2)]), "{}", ran.text);
    assert_eq!(ran.table(&ERC20)["refill_pending"], false);
    assert_eq!(ran.table(&ERC20)["backfill_remaining_dates"], 1);
    check_both(&world).await;

    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&NATIVE), steps(&[("backfill", 1)]));
    for progress in check_both(&world).await {
        assert_eq!((progress.low, progress.first), (d(1), 100));
    }
}

#[tokio::test]
async fn a_refill_the_source_refuses_blocks_the_backfill_and_fails_the_run() {
    let world = World::new();
    world.flush(130..=165).await;
    world.run(world.settings()).await.assert_ok();
    world.flush(100..=129).await;
    // Day 2 of `logs`, the date to refill, was compacted by something that
    // keeps no row order.
    let lake = world.lake();
    let day_two = lake.rows("logs", d(2)).await;
    lake.replace(
        "logs",
        d(2),
        vec![FileSpec::untagged(d(2), day_two.clone())],
    )
    .await;

    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert!(ran.steps(&ERC20).is_empty(), "{}", ran.text);
    let refused = ran.of("source_unsupported");
    assert_eq!(refused.len(), 1, "{}", ran.text);
    assert_eq!(
        (
            &refused[0]["kind"],
            &refused[0]["date"],
            &refused[0]["rule"]
        ),
        (&json!("refill"), &json!("2026-09-21"), &json!("row_order"))
    );
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["backfill_blocked"]["date"], "2026-09-21", "{line}");
    assert!(line["reason"]
        .as_str()
        .unwrap()
        .starts_with("the backfill is blocked at 2026-09-21:"));
    assert_eq!(line["refill_pending"], true, "{line}");
    assert!(world.orphans(&ERC20).await.is_empty());
    // The other table reads no `logs`.
    assert_eq!(ran.steps(&NATIVE), steps(&[("refill", 2), ("backfill", 1)]));
    world.check(&NATIVE).await;

    // Repaired, the refill lands and the backfill goes on.
    lake.replace("logs", d(2), vec![FileSpec::tagged(d(2), day_two)])
        .await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ERC20), steps(&[("refill", 2), ("backfill", 1)]));
    check_both(&world).await;
}

#[tokio::test]
async fn a_table_that_holds_nothing_adopts_a_rebuilt_lake_without_being_told_to() {
    let world = World::new();
    world.grow(165).await;
    // The open date of both tables is refused: their first run creates them
    // and derives nothing into them.
    let lake = world.lake();
    for table in ["logs", "calls"] {
        let open = lake.rows(table, d(4)).await;
        lake.replace(table, d(4), vec![FileSpec::untagged(d(4), open)])
            .await;
    }
    let ran = world.run(world.settings()).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let mut recorded = Vec::new();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.table(table)["head"], Value::Null);
        let derived = world.table(table, None).await;
        assert_eq!(derived.progress().await.unwrap(), None);
        recorded.push(derived.source().unwrap().table_id);
    }

    // The lake is rebuilt: a run without `--adopt-source` takes it.
    let rebuilt = world.another_lake("rebuilt", FIRST..=170).await;
    let from_rebuilt = Settings {
        source: Some(rebuilt.root().display().to_string()),
        ..world.settings()
    };
    let ran = world.run(from_rebuilt.clone()).await;
    ran.assert_ok();
    assert!(ran.of("source_changed").is_empty(), "{}", ran.text);
    let adopted = ran.of("source_adopted");
    assert_eq!(adopted.len(), 2, "{}", ran.text);
    for (line, recorded) in adopted.iter().zip(&recorded) {
        assert_eq!(line["recorded"], json!(recorded), "{line}");
        assert_ne!(line["source"], json!(recorded), "{line}");
        assert_eq!(line["delta_version"], 1, "{line}");
        assert_eq!(
            line["reason"],
            "the table holds nothing yet: no commit derived anything into it, so it is bound \
             to no lake and takes the source's `blocks` table as its own"
        );
    }
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[
                ("start", 4),
                ("backfill", 3),
                ("backfill", 2),
                ("backfill", 1)
            ]),
            "{}",
            ran.text
        );
        assert_eq!(
            world.table(table, None).await.source().unwrap().table_id,
            adopted[0]["source"].as_str().unwrap()
        );
    }
    for progress in check_both(&world).await {
        assert_eq!((progress.head, progress.low), (170, d(1)));
    }
    // From now on the table is bound to the rebuilt lake.
    world.run(from_rebuilt).await.assert_ok();
}

#[tokio::test]
async fn a_closed_date_the_lake_lost_the_first_blocks_of_is_not_sealed_until_they_are_back() {
    // Day 2 is blocks 120 to 139. The lake starts at block 125, and the first
    // run starts both tables there: low date day 2, first block 125.
    let world = World::new();
    world.flush(125..=135).await;
    world.run(world.settings()).await.assert_ok();

    // The lake loses blocks 125 to 129, within the same Delta tables, and
    // day 2 closes. Its pieces are the only rows of those blocks: no seal
    // derives the date without them.
    world.set_date(d(2), 130..=135).await;
    world.flush(136..=145).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    assert!(ran.of("inconsistency").is_empty(), "{}", ran.text);
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 2), ("whole", 3)]),
            "{}",
            ran.text
        );
        assert_eq!(
            world.kinds(table, d(2)).await,
            [FileKind::Append, FileKind::Append]
        );
        let line = ran.table(table);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(
            (&line["head"], &line["first"], &line["refill_pending"]),
            (&json!(145), &json!(125), &json!(false)),
            "{line}"
        );
    }
    // Day 2 still holds the rows of its blocks from 125.
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (145, d(2), 125)
        );
    }

    // The blocks are back: day 2 is sealed, as the pure rewrite it is.
    world.set_date(d(2), 125..=139).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.steps(table), steps(&[("seal", 2)]), "{}", ran.text);
        assert_pure_rewrite(&world, table, ran.step(table, "seal", d(2))).await;
        assert_eq!(world.kinds(table, d(2)).await, [FileKind::Whole]);
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (145, d(2), 125)
        );
    }
}

#[tokio::test]
async fn a_date_above_a_low_date_the_lake_lost_is_not_sealed_until_the_lake_holds_both_again() {
    // Day 2 is blocks 120 to 139 and day 3 140 to 159. The tables start at
    // block 125; day 2 is sealed once day 3 opens, which holds pieces.
    let world = World::new();
    world.flush(125..=135).await;
    world.run(world.settings()).await.assert_ok();
    world.flush(136..=150).await;
    world.run(world.settings()).await.assert_ok();

    // The lake loses all of day 2 and day 3's blocks 140 to 144, and day 3
    // closes: the lake starts at block 145, above the first block 125.
    world.clear_date(d(2)).await;
    world.set_date(d(3), 145..=150).await;
    world.flush(151..=165).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            ran.steps(table),
            steps(&[("append", 3), ("whole", 4)]),
            "{}",
            ran.text
        );
        assert_eq!(
            world.kinds(table, d(3)).await,
            [FileKind::Append, FileKind::Append]
        );
        assert_eq!(ran.table(table)["source_first_date"], "2026-09-22");
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (165, d(2), 125)
        );
    }

    // Every block is back: day 3 is sealed as a pure rewrite of its blocks
    // from 140, and nothing else is derived again.
    world.set_date(d(2), 125..=139).await;
    world.set_date(d(3), 140..=159).await;
    let ran = world.run(world.settings()).await;
    ran.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(ran.steps(table), steps(&[("seal", 3)]), "{}", ran.text);
        assert_pure_rewrite(&world, table, ran.step(table, "seal", d(3))).await;
    }
    for progress in check_both(&world).await {
        assert_eq!(
            (progress.head, progress.low, progress.first),
            (165, d(2), 125)
        );
    }
}

#[tokio::test]
async fn the_time_budget_spent_by_the_head_leaves_the_refill_pending() {
    let world = World::new();
    world.flush(130..=165).await;
    let settings = Settings {
        tables: only(&ERC20),
        ..world.settings()
    };
    world.run(settings.clone()).await.assert_ok();
    // A refill of day 2 is due, and the head has five blocks to append.
    world.flush(100..=129).await;
    world.grow(170).await;

    // Every commit takes 100 s and the budget is 50 s: the append starts
    // inside it, and the refill after it may not start.
    let budget = Settings {
        max_seconds: 50,
        ..settings.clone()
    };
    let ran = world.run_timed(budget, 100.0).await;
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert_eq!(ran.steps(&ERC20), steps(&[("append", 4)]), "{}", ran.text);
    assert_eq!(ran.done()["budget_exhausted"], true, "{}", ran.text);
    let line = ran.table(&ERC20);
    assert_eq!(line["state"], "ok", "{line}");
    assert_eq!(
        (&line["head"], &line["first"], &line["refill_pending"]),
        (&json!(170), &json!(130), &json!(true)),
        "{line}"
    );

    // The next run, without a budget, refills it and backfills below.
    let ran = world.run(settings).await;
    ran.assert_ok();
    assert_eq!(
        ran.steps(&ERC20),
        steps(&[("refill", 2), ("backfill", 1)]),
        "{}",
        ran.text
    );
    let progress = world.check(&ERC20).await;
    assert_eq!((progress.low, progress.first), (d(1), 100));
}

/// A clock that moves ten seconds each time it is read: a run with a budget
/// of a second has spent it before its first date starts.
struct Hurried(FakeClock);

impl Clock for Hurried {
    fn monotonic(&self) -> f64 {
        self.0.advance(10.0);
        self.0.monotonic()
    }

    fn now_micros(&self) -> i64 {
        self.0.now_micros()
    }

    fn sleep(&self, seconds: f64) -> BoxFuture<'static, ()> {
        self.0.sleep(seconds)
    }
}

/// The chain's rows as another lake of it holds them, without the transfers
/// of blocks 101 and 121: a lake whose tables derive other rows.
fn without_two_transfers(rows: &mut ChainRows) {
    rows.logs
        .retain(|log| log.block_num != 101 && log.block_num != 121);
}

/// A lake of the world's chain below its root, at `name`, holding `blocks`
/// as `edit` leaves them.
async fn lake_of(
    world: &World,
    name: &str,
    blocks: RangeInclusive<i64>,
    edit: fn(&mut ChainRows),
) -> Lake {
    let lake = Lake::new(&world.root.join(name));
    lake.flush_with(&world.chain, blocks, edit).await;
    lake
}

/// A run of `settings` elsewhere, on a [`Hurried`] clock: a run on another
/// lake that adopts a table and starts nothing.
fn hurried_elsewhere(settings: Settings) -> Ran {
    elsewhere(move || {
        invoke(
            settings,
            &[],
            Arc::new(Hurried(FakeClock::new())),
            Box::new(|_| {}),
        )
    })
}

/// The message of a step derived from the lake `pinned` while the table is
/// bound to `recorded`.
fn adopted_away(recorded: &str, pinned: &str) -> String {
    format!(
        "the table records the source table id {recorded}, and the step was derived from \
         {pinned}: another run adopted another lake first"
    )
}

#[tokio::test]
async fn a_start_planned_before_another_run_adopted_another_lake_is_a_conflict() {
    let world = World::new();
    world.grow(125).await;
    let other_lake = lake_of(&world, "y", FIRST..=125, without_two_transfers).await;
    let on_x = Settings {
        tables: only(&ERC20),
        max_seconds: 0,
        ..world.settings()
    };
    let on_y = Settings {
        source: Some(other_lake.root().display().to_string()),
        ..on_x.clone()
    };

    // The run on X creates the table and reads the clock as its start
    // begins. Right there a run on Y adopts the table, which holds nothing,
    // and spends its budget before its own start.
    let other = Arc::new(Mutex::new(None));
    let (hurried, kept) = (
        Settings {
            max_seconds: 1,
            ..on_y.clone()
        },
        Arc::clone(&other),
    );
    let gate = Gate {
        clock: FakeClock::new(),
        asked: AtomicUsize::new(0),
        at: 2,
        hook: Mutex::new(Some(Box::new(move || {
            *kept.lock().unwrap() = Some(hurried_elsewhere(hurried));
        }))),
    };
    let ran = invoke(on_x.clone(), &[], Arc::new(gate), Box::new(|_| {})).await;
    let other = other.lock().unwrap().take().expect("the run on Y ran");
    assert_eq!(other.status, 1, "{}", other.text);
    assert!(other.of("date").is_empty(), "{}", other.text);
    let adopted = other.of("source_adopted");
    assert_eq!(adopted.len(), 1, "{}", other.text);
    let x = adopted[0]["recorded"].as_str().unwrap().to_owned();
    let y = adopted[0]["source"].as_str().unwrap().to_owned();

    // The start was derived from X: it does not land on a table bound to Y.
    assert_eq!(ran.status, 0, "{}", ran.text);
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    let conflicts = ran.of("conflict");
    assert_eq!(conflicts.len(), 1, "{}", ran.text);
    assert_eq!(conflicts[0]["kind"], "start", "{}", ran.text);
    assert_eq!(conflicts[0]["reason"], adopted_away(&y, &x));
    assert_eq!(
        (&conflicts[0]["files_deleted"], &conflicts[0]["files_kept"]),
        (&json!(1), &json!(0))
    );
    assert_eq!(ran.table(&ERC20)["state"], "conflict");
    assert!(world.orphans(&ERC20).await.is_empty());
    let table = world.table(&ERC20, None).await;
    assert_eq!(table.source().unwrap().table_id, y);
    assert_eq!(table.progress().await.unwrap(), None);

    // The table holds nothing: the next run on X takes it back by itself
    // and derives it, and from then on the run on Y is refused.
    let ran = world.run(on_x).await;
    ran.assert_ok();
    assert_eq!(ran.of("source_adopted").len(), 1, "{}", ran.text);
    assert_eq!(world.check(&ERC20).await.head, 125);
    let ran = world.run(on_y).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.of("source_changed").len(), 1, "{}", ran.text);
}

#[tokio::test]
async fn a_table_another_run_adopts_away_after_this_one_adopted_it_is_refused() {
    let world = World::new();
    world.grow(125).await;
    // The open date of `logs` is refused: the first run creates the table
    // and derives nothing into it.
    let lake = world.lake();
    let open = lake.rows("logs", d(2)).await;
    lake.replace("logs", d(2), vec![FileSpec::untagged(d(2), open)])
        .await;
    let first = Settings {
        tables: only(&ERC20),
        max_seconds: 0,
        ..world.settings()
    };
    assert_eq!(world.run(first.clone()).await.status, 1);

    // Two other lakes of the chain. The run on X adopts the table; as it
    // says so, a run on Y adopts it in turn and starts nothing.
    let lake_x = lake_of(&world, "x", FIRST..=125, |_| {}).await;
    let lake_y = lake_of(&world, "y", FIRST..=125, without_two_transfers).await;
    let on = |lake: &Lake| Settings {
        source: Some(lake.root().display().to_string()),
        ..first.clone()
    };
    let (on_x, on_y) = (on(&lake_x), on(&lake_y));
    let other = Arc::new(Mutex::new(None));
    let (hurried, kept) = (
        Settings {
            max_seconds: 1,
            ..on_y.clone()
        },
        Arc::clone(&other),
    );
    let mut hurried = Some(hurried);
    let on_line = move |line: &Value| {
        if line["event"] == "source_adopted" {
            if let Some(settings) = hurried.take() {
                *kept.lock().unwrap() = Some(hurried_elsewhere(settings));
            }
        }
    };
    let ran = invoke(
        on_x.clone(),
        &[],
        Arc::new(FakeClock::new()),
        Box::new(on_line),
    )
    .await;
    let other = other.lock().unwrap().take().expect("the run on Y ran");
    let adopted = other.of("source_adopted");
    assert_eq!(adopted.len(), 1, "{}", other.text);
    let x = adopted[0]["recorded"].as_str().unwrap().to_owned();
    let y = adopted[0]["source"].as_str().unwrap().to_owned();

    // The run on X adopted the table once and lost it: its start is a
    // conflict, and the table is not adopted back and forth. The run is
    // refused, and names both lakes.
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert!(ran.of("date").is_empty(), "{}", ran.text);
    assert_eq!(ran.of("source_adopted").len(), 1, "{}", ran.text);
    let conflicts = ran.of("conflict");
    assert_eq!(conflicts.len(), 1, "{}", ran.text);
    assert_eq!(conflicts[0]["reason"], adopted_away(&y, &x));
    let changed = ran.of("source_changed");
    assert_eq!(changed.len(), 1, "{}", ran.text);
    assert_eq!(
        (&changed[0]["recorded"], &changed[0]["found"]),
        (&json!(y), &json!(x)),
        "{}",
        ran.text
    );
    let message = changed[0]["message"].as_str().unwrap();
    assert!(
        message.contains(&y) && message.contains(&x) && message.contains("another run"),
        "{message}"
    );
    assert_eq!(ran.table(&ERC20)["state"], "refused");
    assert!(world.orphans(&ERC20).await.is_empty());
    let table = world.table(&ERC20, None).await;
    assert_eq!(table.source().unwrap().table_id, y);
    assert_eq!(table.progress().await.unwrap(), None);

    // The next run on X adopts it once more and derives it.
    let ran = world.run(on_x).await;
    ran.assert_ok();
    assert_eq!(ran.of("source_adopted").len(), 1, "{}", ran.text);
    assert_eq!(world.check(&ERC20).await.head, 125);
}

/// The rows `edit` leaves of the chain's blocks `blocks` derive.
fn oracle_with(world: &World, edit: fn(&mut ChainRows), blocks: RangeInclusive<i64>) -> String {
    let mut rows = world.chain.rows(blocks);
    edit(&mut rows);
    let (derived, _) =
        tables::testing::derive(&ERC20, &logs(&rows.logs), &lookup(&rows.transactions))
            .unwrap_or_else(|error| panic!("{error}"));
    canonical(&derived)
}

/// The Delta table id of `lake`'s `blocks` table.
async fn blocks_id(lake: &Lake) -> String {
    let table = lake.open("blocks").await;
    let id = table.snapshot().unwrap().metadata().id().to_owned();
    id
}

/// Two runs at once on one output root, each reading another lake of the
/// chain: the misconfiguration the source binding is for. Whichever run
/// creates or adopts the table first, a table that holds rows is bound to
/// the lake they come from, and the other run never ends `ok`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_runs_on_two_lakes_at_once_bind_the_table_to_the_lake_whose_rows_it_holds() {
    const ITERATIONS: usize = 40;
    let mut tally: BTreeMap<String, usize> = BTreeMap::new();
    for iteration in 0..ITERATIONS {
        let world = World::new();
        world.grow(125).await;
        let lake_y = lake_of(&world, "y", FIRST..=125, without_two_transfers).await;
        let (x_id, y_id) = (blocks_id(&world.lake()).await, blocks_id(&lake_y).await);
        let on_x = Settings {
            tables: only(&ERC20),
            ..world.settings()
        };
        let on_y = Settings {
            source: Some(lake_y.root().display().to_string()),
            ..on_x.clone()
        };
        let run = |settings: Settings| {
            invoke(settings, &[], Arc::new(FakeClock::new()), Box::new(|_| {}))
        };
        let (x, y) = if iteration % 2 == 0 {
            tokio::join!(run(on_x), run(on_y))
        } else {
            let (y, x) = tokio::join!(run(on_y), run(on_x));
            (x, y)
        };

        let table = world.table(&ERC20, None).await;
        let bound = table.source().unwrap().table_id;
        let bound_to = if bound == x_id {
            "x"
        } else if bound == y_id {
            "y"
        } else {
            "another lake"
        };
        let held: Vec<String> = [d(1), d(2)]
            .into_iter()
            .map(|day| canonical(&world.date_rows(&table, day)))
            .collect();
        let derived = |edit: fn(&mut ChainRows)| {
            vec![
                oracle_with(&world, edit, 100..=119),
                oracle_with(&world, edit, 120..=125),
            ]
        };
        let rows = if held == derived(|_| {}) {
            "x"
        } else if held == derived(without_two_transfers) {
            "y"
        } else {
            "neither"
        };
        let state = |ran: &Ran| ran.table(&ERC20)["state"].as_str().unwrap().to_owned();
        let class = format!(
            "bound {bound_to}, rows {rows}, x {} {}, y {} {}",
            x.status,
            state(&x),
            y.status,
            state(&y)
        );
        *tally.entry(class.clone()).or_default() += 1;
        if table.progress().await.unwrap().is_some() {
            assert_eq!(bound_to, rows, "iteration {iteration}: {class}");
            let other = if rows == "x" { &y } else { &x };
            assert_ne!(state(other), "ok", "iteration {iteration}: {class}");
        } else {
            assert!(
                x.status == 1 || y.status == 1,
                "iteration {iteration}: {class}"
            );
        }
    }
    println!("{tally:#?}");
}

/// The events the chain of [`with_events`] emits. Most tables never get a row.
const EMITTED: [&Event; 5] = [
    &uniswap_v2::SWAP,
    &uniswap_v3::SWAP,
    &uniswap_v3::SET_FEE_PROTOCOL,
    &uniswap_v3::POOL_CREATED,
    &uniswap_v4::SWAP,
];

/// The chain with events of DEX protocols in it ([`ChainRows::emit`]): each
/// transaction emits one of [`EMITTED`] beside its transfers, a failed
/// transaction like any other.
fn with_events(rows: &mut ChainRows) {
    rows.emit(&EMITTED);
}

/// The settings of the protocols job between a world's lake and its output
/// root.
fn protocols(world: &World) -> Settings {
    Settings {
        tier: Tier::Protocols,
        ..world.settings()
    }
}

#[tokio::test]
async fn concurrent_commits_are_bounded_and_drain_the_entire_date() {
    for limit in [1, 2, 4, 8] {
        let (active, peak, finished) = (Cell::new(0), Cell::new(0), Cell::new(0));
        let commits = (0..5).map(|_| async {
            active.set(active.get() + 1);
            peak.set(peak.get().max(active.get()));
            tokio::task::yield_now().await;
            active.set(active.get() - 1);
            finished.set(finished.get() + 1);
            // A successful first commit must not end the stream early.
            finished.get() == 1
        });
        assert!(super::finish_date(commits, limit).await);
        assert_eq!(peak.get(), limit.min(5));
        assert_eq!(finished.get(), 5);
    }
}

#[tokio::test]
async fn concurrent_backfill_commits_keep_each_tables_dates_contiguous_on_failure_and_retry() {
    let mut world = World::edited(spoiled_in_day_3);
    world.grow(day_blocks(5).0 + 4).await;
    let specs = [uniswap_v2::SWAP, uniswap_v3::SWAP, uniswap_v4::SWAP]
        .map(|event| tables::find(event.table).unwrap());
    let settings = Settings {
        tables: Some(specs.iter().map(|spec| spec.name.to_owned()).collect()),
        concurrency: 4,
        commit_concurrency: 2,
        ..protocols(&world)
    };
    let failed = world.run(settings.clone()).await;
    let [v2, v3, v4] = specs;
    assert_eq!(failed.status, 1, "{}", failed.text);
    assert_eq!(failed.done()["failed"], json!([v3.name]));
    assert_eq!(failed.steps(v3), steps(&[("start", 5), ("backfill", 4)]));
    assert_eq!(world.check(v3).await.low, d(4));
    // Days 2 and 1 were also derived for V3. The gap on day 3 must
    // discard their files without stopping either neighboring table.
    assert!(world.orphans(v3).await.is_empty());
    for spec in [v2, v4] {
        assert_eq!(world.check(spec).await.low, d(1));
        assert_eq!(
            failed.steps(spec),
            steps(&[
                ("start", 5),
                ("backfill", 4),
                ("backfill", 3),
                ("backfill", 2),
                ("backfill", 1)
            ])
        );
    }

    world.edit = with_events;
    let (first, last) = day_blocks(3);
    world.set_date(d(3), first..=last).await;
    let resumed = world.run(settings.clone()).await;
    resumed.assert_ok();
    assert_eq!(resumed.dates().len(), 3);
    assert_eq!(
        resumed.steps(v3),
        steps(&[("backfill", 3), ("backfill", 2), ("backfill", 1)])
    );
    for spec in specs {
        assert_eq!(world.check(spec).await.low, d(1));
        assert!(world.orphans(spec).await.is_empty());
    }
    let replay = world.run(settings).await;
    replay.assert_ok();
    assert!(replay.dates().is_empty());
}

/// The protocols job is the core job over other tables: every table of the
/// tier is created, a table whose event the chain emits holds its rows, and
/// a table whose event it never emits is an empty Delta table, with its
/// progress and no data file.
#[tokio::test]
async fn the_protocols_job_derives_each_event_into_its_table_and_leaves_the_others_empty() {
    let world = World::edited(with_events);
    let frontier = day_blocks(3).0 + 4;
    world.grow(frontier).await;
    let ran = world.run(protocols(&world)).await;
    ran.assert_ok();

    let registered: Vec<&str> = tables::protocols().iter().map(|spec| spec.name).collect();
    assert_eq!(registered.len(), 106);
    let start = &ran.events[0];
    assert_eq!(start["event"], "start", "{start}");
    assert_eq!(start["mode"], "protocols", "{start}");
    assert!(
        start["run_id"].as_str().unwrap().starts_with("protocols-"),
        "{start}"
    );
    assert_eq!(start["tables"], json!(registered), "{start}");
    assert_eq!(start["tables_named"], false, "{start}");
    let versions = start["decoder_versions"].as_object().unwrap();
    assert_eq!(versions.len(), registered.len(), "{start}");
    assert!(versions.values().all(|version| version == 1), "{start}");

    let mut filled = Vec::new();
    for spec in tables::protocols() {
        // Each date of the table holds what the rules derive from the
        // chain's blocks of it, and nothing else.
        let progress = world.check(spec).await;
        assert_eq!(
            (progress.version, progress.head, progress.low),
            (spec.decoder_version, frontier, d(1)),
            "{}",
            spec.name
        );
        // A first run: the open date, then the history, newest first.
        assert_eq!(
            ran.steps(spec),
            steps(&[("start", 3), ("backfill", 2), ("backfill", 1)]),
            "{}",
            spec.name
        );
        let line = ran.table(spec);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(line["head"], frontier, "{line}");
        assert_eq!(line["backfill_remaining_dates"], 0, "{line}");

        let expected = world.oracle(spec, None, FIRST..=frontier).num_rows();
        let rows: u64 = ran
            .of("date")
            .into_iter()
            .filter(|line| line["table"] == spec.name)
            .map(|line| line["rows"].as_u64().unwrap())
            .sum();
        assert_eq!(rows, expected as u64, "{}", spec.name);
        let emitted = EMITTED.iter().any(|event| event.table == spec.name);
        assert_eq!(expected > 0, emitted, "{}", spec.name);
        if emitted {
            filled.push(spec.name);
        } else {
            // A log and nothing else: no data file, written or left behind.
            assert!(
                files_on_disk(&world.core(), spec.name).is_empty(),
                "{}",
                spec.name
            );
            let table = world.table(spec, None).await;
            assert!(table.files().unwrap().is_empty(), "{}", spec.name);
        }
        assert!(world.orphans(spec).await.is_empty(), "{}", spec.name);

        // The table says which tier it is of.
        let created = commit_json(&world.core(), spec.name, 0);
        let metadata = actions_of(&created, "metaData");
        assert_eq!(
            metadata[0]["configuration"]["fireparq.derive.tier"], "protocols",
            "{}",
            spec.name
        );
    }
    let emitted: Vec<&str> = tables::protocols()
        .iter()
        .map(|spec| spec.name)
        .filter(|name| EMITTED.iter().any(|event| event.table == *name))
        .collect();
    assert_eq!(filled, emitted);
    assert_eq!(filled.len(), EMITTED.len());
    // The output root holds the tier's tables and no other.
    let mut directories: Vec<String> = std::fs::read_dir(world.core())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    directories.sort();
    let mut sorted = registered.clone();
    sorted.sort_unstable();
    assert_eq!(directories, sorted);
}

/// What the source gains is appended to every table, the empty ones
/// included, whose heads move without a file; and a run with nothing new
/// commits nothing.
#[tokio::test]
async fn the_protocols_job_follows_the_source_and_commits_nothing_when_nothing_is_new() {
    let world = World::edited(with_events);
    world.grow(day_blocks(1).0 + 9).await;
    world.run(protocols(&world)).await.assert_ok();
    let swap = *tables::find("uniswap_v3_pool_evt_swap").unwrap();
    let never = *tables::find("uniswap_v1_factory_evt_new_exchange").unwrap();
    let before = (world.version(&swap).await, world.version(&never).await);

    let frontier = day_blocks(2).0 + 5;
    world.grow(frontier).await;
    let ran = world.run(protocols(&world)).await;
    ran.assert_ok();
    for spec in tables::protocols() {
        // The rest of day 1, then day 2 up to the frontier; and day 1, now
        // closed, is sealed where it holds pieces, which a table without a
        // row does not.
        let taken = ran.steps(spec);
        assert_eq!(
            taken[..2],
            steps(&[("append", 1), ("whole", 2)]),
            "{}",
            spec.name
        );
        let emitted = EMITTED.iter().any(|event| event.table == spec.name);
        let seals = if emitted {
            steps(&[("seal", 1)])
        } else {
            Vec::new()
        };
        assert_eq!(taken[2..], seals, "{}", spec.name);
        assert_eq!(world.check(spec).await.head, frontier, "{}", spec.name);
    }
    assert!(world.version(&swap).await > before.0);
    // The head of a table without rows moved too, by commits without a file.
    assert!(world.version(&never).await > before.1);
    let moved = ran.step(&never, "whole", d(2));
    assert_eq!((&moved["rows"], &moved["files"]), (&json!(0), &json!(0)));
    assert!(files_on_disk(&world.core(), never.name).is_empty());

    let versions = (world.version(&swap).await, world.version(&never).await);
    let idle = world.run(protocols(&world)).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty(), "{}", idle.text);
    assert_eq!(
        (world.version(&swap).await, world.version(&never).await),
        versions
    );
}

/// `--tables` selects among the tier's tables, and only those are created.
#[tokio::test]
async fn the_protocols_job_derives_only_the_tables_it_is_given() {
    let world = World::edited(with_events);
    let frontier = day_blocks(2).1;
    world.grow(frontier).await;
    let settings = Settings {
        tables: Some(vec![
            "uniswap_v4_pool_manager_evt_swap".into(),
            "uniswap_v2_pair_evt_swap".into(),
        ]),
        ..protocols(&world)
    };
    let ran = world.run(settings).await;
    ran.assert_ok();
    // In the registry's order, whatever the order they were named in.
    assert_eq!(
        ran.events[0]["tables"],
        json!([
            "uniswap_v2_pair_evt_swap",
            "uniswap_v4_pool_manager_evt_swap"
        ])
    );
    assert_eq!(ran.events[0]["tables_named"], true);
    let mut directories: Vec<String> = std::fs::read_dir(world.core())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    directories.sort();
    assert_eq!(
        directories,
        [
            "uniswap_v2_pair_evt_swap",
            "uniswap_v4_pool_manager_evt_swap"
        ]
    );
    for name in &directories {
        let spec = *tables::find(name).unwrap();
        assert_eq!(world.check(&spec).await.head, frontier);
        assert!(world.oracle(&spec, None, FIRST..=frontier).num_rows() > 0);
    }
}

/// The two jobs read one lake and write a root each: neither creates, reads
/// or moves a table of the other.
#[tokio::test]
async fn the_two_jobs_derive_one_lake_into_a_root_each() {
    let world = World::edited(with_events);
    let frontier = day_blocks(2).0 + 3;
    world.grow(frontier).await;
    let elsewhere = world.root.join("protocols");
    let into = Settings {
        output: Some(elsewhere.display().to_string()),
        ..protocols(&world)
    };
    let job = world.run(into).await;
    job.assert_ok();
    let core = world.run(world.settings()).await;
    core.assert_ok();
    assert_eq!(core.events[0]["mode"], "core");
    assert_eq!(
        core.events[0]["tables"],
        json!(["erc20_transfers", "native_transfers"])
    );
    // The chain's transfers are where they were, beside the events.
    for spec in [ERC20, NATIVE] {
        assert_eq!(world.check(&spec).await.head, frontier);
    }
    let names = |root: &Path| -> BTreeSet<String> {
        std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };
    let core_tables: BTreeSet<String> = ["erc20_transfers", "native_transfers"]
        .map(str::to_owned)
        .into();
    assert_eq!(names(&world.core()), core_tables);
    let tier: BTreeSet<String> = tables::protocols()
        .iter()
        .map(|spec| spec.name.to_owned())
        .collect();
    assert_eq!(names(&elsewhere), tier);
}

// ---------------------------------------------------------------------------
// One read for the tables that read the same blocks
// ---------------------------------------------------------------------------

/// One run of the protocols job whose source is read through `bucket`, which
/// records every request: the lines, and the data files of `logs` the run
/// asked for, one entry per request.
async fn run_through(bucket: &Arc<Bucket>, settings: Settings) -> (Ran, Vec<String>) {
    let lookup = |_: &str| None;
    let mut config = settings.check(&lookup).unwrap();
    config.source_store = bucket.store("lake");
    let memory = MemoryLog::new();
    let log = Logger::new(Box::new(memory.writer()), Vec::new());
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new());
    let started = clock.monotonic();
    let runtime = Runtime {
        clock,
        env: &lookup,
    };
    bucket.take_requests();
    let faults = Faults::default();
    let status = super::execute(&config, &runtime, &log, "protocols-test", started, &faults).await;
    let asked = bucket
        .take_requests()
        .into_iter()
        .filter(|request| request.starts_with("GET lake/logs/date="))
        .collect();
    let ran = Ran {
        status,
        text: memory.text(),
        events: memory.events(),
    };
    (ran, asked)
}

/// How often the most asked-for file of `asked` was asked for.
fn most(asked: &[String]) -> usize {
    let mut by_file: BTreeMap<&str, usize> = BTreeMap::new();
    for request in asked {
        *by_file.entry(request.as_str()).or_default() += 1;
    }
    by_file.into_values().max().unwrap_or(0)
}

/// The tables of the protocols tier move together, so every step of theirs
/// reads the same blocks: a date of `logs` is read once for all of them, as
/// often as for one table alone.
#[tokio::test]
async fn the_tables_of_the_protocols_job_share_one_read_of_each_date() {
    let frontier = day_blocks(3).0 + 4;
    // The same lake twice: one table derived from one, the tier from the
    // other.
    let one = World::edited(with_events);
    let all = World::edited(with_events);
    for world in [&one, &all] {
        world.grow_at_once(frontier).await;
    }
    let table = "uniswap_v3_pool_evt_swap";
    let (ran, alone) = run_through(
        &Bucket::new(&one.root),
        Settings {
            tables: Some(vec![table.into()]),
            ..protocols(&one)
        },
    )
    .await;
    ran.assert_ok();
    let bucket = Bucket::new(&all.root);
    let (ran, shared) = run_through(&bucket, protocols(&all)).await;
    ran.assert_ok();
    assert_eq!(
        ran.of("date").len(),
        tables::protocols().len() * 3,
        "{}",
        ran.text
    );

    // Three steps, each one read of its date. The shared scan asks for
    // each file as often as a single table does.
    let files = |asked: &[String]| -> BTreeSet<String> { asked.iter().cloned().collect() };
    let name = |request: &String| request.rsplit('/').next().unwrap().to_owned();
    let names = |asked: &[String]| -> BTreeSet<String> { asked.iter().map(name).collect() };
    assert_eq!(files(&shared).len(), 3);
    assert_eq!(names(&shared).len(), names(&alone).len());
    assert_eq!(most(&shared), most(&alone), "{shared:?}");
    assert!(most(&shared) < 25, "{shared:?}");
    for spec in tables::protocols() {
        assert_eq!(all.check(spec).await.head, frontier, "{}", spec.name);
    }

    // What the source gains is one read too, and so is the seal of the date
    // it closes.
    let next = day_blocks(4).0 + 2;
    all.grow_at_once(next).await;
    let (ran, shared) = run_through(&bucket, protocols(&all)).await;
    ran.assert_ok();
    assert!(most(&shared) < 25, "{shared:?}");
    for spec in tables::protocols() {
        assert_eq!(all.check(spec).await.head, next, "{}", spec.name);
    }
}

/// [`with_events`], with the `data` of one Uniswap V3 swap of `block` no
/// hex: the first such log of the block in a transaction that succeeded.
fn spoil(rows: &mut ChainRows, block: i64) {
    rows.emit(&EMITTED);
    let swap = rows.logs.iter_mut().find(|log| {
        log.block_num == block
            && log.topics[0].as_deref() == Some(uniswap_v3::SWAP.topic0)
            && (log.block_num + log.tx_index) % 5 != 0
    });
    if let Some(log) = swap {
        let bytes = (log.data.as_ref().expect("a swap's data").len() - 2) / 2;
        log.data = Some(format!("0x{}", "zz".repeat(bytes)));
    }
}

/// A block of day 1 and a block of day 3 that hold such a swap.
const SPOILED_OLD: i64 = FIRST + 11;
const SPOILED_NEW: i64 = FIRST + 2 * DAY + 1;

fn spoiled_in_day_1(rows: &mut ChainRows) {
    spoil(rows, SPOILED_OLD);
}

fn spoiled_in_day_3(rows: &mut ChainRows) {
    spoil(rows, SPOILED_NEW);
}

/// Rows one table cannot derive fail that table's step, in a read it
/// shares: its head is not derived, or its backfill stops at the date, and
/// every other table of the read is derived as if it were not there.
#[tokio::test]
async fn rows_one_table_cannot_derive_fail_its_step_and_no_other_tables() {
    let swaps = *tables::find(uniswap_v3::SWAP.table).unwrap();
    let frontier = day_blocks(3).0 + 9;
    let others = || {
        tables::protocols()
            .iter()
            .filter(|spec| spec.name != swaps.name)
    };

    // In the open date: the table's head fails, and it takes no further
    // part in the run.
    let world = World::edited(spoiled_in_day_3);
    world.grow(frontier).await;
    assert!(
        world
            .rows(SPOILED_NEW..=SPOILED_NEW)
            .logs
            .iter()
            .any(|log| {
                log.data
                    .as_deref()
                    .is_some_and(|data| data.starts_with("0xzz"))
            }),
        "the chain has a swap to spoil in block {SPOILED_NEW}"
    );
    let ran = world.run(protocols(&world)).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.done()["failed"], json!([swaps.name]), "{}", ran.text);
    let errors = ran.of("date_error");
    assert_eq!(errors.len(), 1, "{}", ran.text);
    assert_eq!(
        (&errors[0]["table"], &errors[0]["kind"], &errors[0]["date"]),
        (
            &json!(swaps.name),
            &json!("start"),
            &json!(d(3).to_string())
        ),
        "{}",
        errors[0]
    );
    assert!(ran.steps(&swaps).is_empty());
    let line = ran.table(&swaps);
    assert_eq!(line["state"], "failed", "{line}");
    assert_eq!(line["head"], Value::Null, "{line}");
    // The table exists, with no progress and no file.
    assert!(world.invariant(&swaps, None, &[]).await.is_none());
    for spec in others() {
        assert_eq!(world.check(spec).await.head, frontier, "{}", spec.name);
        assert_eq!(
            ran.steps(spec),
            steps(&[("start", 3), ("backfill", 2), ("backfill", 1)]),
            "{}",
            spec.name
        );
    }

    // In a date of the backfill: the table's head and the dates above are
    // derived, its backfill stops at the date, and the run says why.
    let world = World::edited(spoiled_in_day_1);
    world.grow(frontier).await;
    let ran = world.run(protocols(&world)).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    assert_eq!(ran.done()["failed"], json!([swaps.name]), "{}", ran.text);
    assert_eq!(
        ran.steps(&swaps),
        steps(&[("start", 3), ("backfill", 2)]),
        "{}",
        ran.text
    );
    let errors = ran.of("date_error");
    assert_eq!(errors.len(), 1, "{}", ran.text);
    assert_eq!(
        (&errors[0]["table"], &errors[0]["kind"], &errors[0]["date"]),
        (
            &json!(swaps.name),
            &json!("backfill"),
            &json!(d(1).to_string())
        ),
        "{}",
        errors[0]
    );
    let line = ran.table(&swaps);
    assert_eq!(
        (
            &line["head"],
            &line["low"],
            &line["backfill_remaining_dates"]
        ),
        (&json!(frontier), &json!(d(2).to_string()), &json!(1)),
        "{line}"
    );
    assert!(
        line["reason"]
            .as_str()
            .unwrap()
            .starts_with(&format!("the backfill is blocked at {}: ", d(1))),
        "{line}"
    );
    // Nothing of the date was left behind for it.
    assert!(world.orphans(&swaps).await.is_empty());
    assert_eq!(world.check(&swaps).await.low, d(2));
    for spec in others() {
        let progress = world.check(spec).await;
        assert_eq!(
            (progress.head, progress.low),
            (frontier, d(1)),
            "{}",
            spec.name
        );
    }
}

/// Tables that are not where the others are read for themselves, and join
/// the others' reads where their steps meet: a table derived ahead of the
/// tier, and a tier that catches up with it.
#[tokio::test]
async fn a_table_at_another_place_is_read_for_by_itself_until_its_steps_are_the_others() {
    let world = World::edited(with_events);
    let bucket = Bucket::new(&world.root);
    let ahead = *tables::find("uniswap_v2_pair_evt_swap").unwrap();
    let rest = *tables::find("uniswap_v4_pool_manager_evt_swap").unwrap();

    // One table first, to the middle of day 2.
    let first = day_blocks(2).0 + 6;
    world.grow_at_once(first).await;
    let only = Settings {
        tables: Some(vec![ahead.name.into()]),
        ..protocols(&world)
    };
    let (ran, _) = run_through(&bucket, only).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ahead), steps(&[("start", 2), ("backfill", 1)]));

    // Then the tier, later the same day: the table that is ahead appends
    // what is new, the others start the day, and day 1 is theirs alone.
    let frontier = day_blocks(2).0 + 15;
    world.grow_at_once(frontier).await;
    let (ran, asked) = run_through(&bucket, protocols(&world)).await;
    ran.assert_ok();
    assert_eq!(ran.steps(&ahead), steps(&[("append", 2)]));
    assert_eq!(ran.steps(&rest), steps(&[("start", 2), ("backfill", 1)]));
    // Two reads of day 2's new file (the append, and the others' start) and
    // one of each older file: never one per table.
    assert!(most(&asked) < 2 * most_of_one(&world, &bucket, &rest).await + 1);
    for spec in tables::protocols() {
        let progress = world.check(spec).await;
        assert_eq!(
            (progress.head, progress.low),
            (frontier, d(1)),
            "{}",
            spec.name
        );
    }

    // From here on they are all at one place: the next day is one read.
    let next = day_blocks(3).0 + 1;
    world.grow_at_once(next).await;
    let (ran, asked) = run_through(&bucket, protocols(&world)).await;
    ran.assert_ok();
    for spec in [&ahead, &rest] {
        assert_eq!(ran.steps(spec)[..2], steps(&[("append", 2), ("whole", 3)]));
    }
    assert!(most(&asked) < 25, "{asked:?}");
    for spec in tables::protocols() {
        assert_eq!(world.check(spec).await.head, next, "{}", spec.name);
    }
}

/// How often one table's first run asks for the file of `logs` it asks for
/// most, on a copy of nothing: the tables of `world` as they are, read into
/// a root of its own.
async fn most_of_one(world: &World, bucket: &Arc<Bucket>, spec: &TableSpec) -> usize {
    let settings = Settings {
        tables: Some(vec![spec.name.into()]),
        output: Some(world.root.join("one").display().to_string()),
        ..protocols(world)
    };
    let (ran, asked) = run_through(bucket, settings).await;
    ran.assert_ok();
    most(&asked)
}
