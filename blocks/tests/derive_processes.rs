//! `fireparq derive core` as real processes: two of them on one output root
//! at once, one killed (`SIGKILL`, `SIGTERM`) at any moment, one aborted at a
//! crash point beside another, one whose output root is read-only or whose
//! source disappears (design §10, the failure matrix, and §12, "Two runs").
//!
//! The library plays two runs on threads of one process
//! (`derive/src/run/tests.rs`); here they are processes of the built binary
//! with a cleared environment, which race for real, die where the operating
//! system stops them and are finished by the next run with no operator step.
//! Every lake is written by the real `fireparq build` from the protobuf
//! blocks of `common::derive::chain` (served by a loopback Firehose; the
//! lake whose low date later starts lower is a real parallel backfill on the
//! loopback S3), and after every scenario each derived table is read the way
//! a reader reads it (a delta-rs snapshot, then the Parquet files it names)
//! and compared row for row and column for column with the independent
//! oracle (`common::derive::oracle`): no duplicate, no missing row, the
//! documented order, the four progress records, every closed date sealed.
//! Every commit of the log is checked to be reported by one run's `date`
//! line and never to move the progress back, and every file on disk is
//! either named by the log or an orphan, which delta-rs's own full VACUUM
//! lists.
//!
//! Nothing here sleeps to synchronize: a process is observed through its
//! output lines and the files it writes (polled with a deadline), held with
//! `SIGSTOP` (until the system reports it stopped) and let go with `SIGCONT`
//! where one interleaving must happen, and made to die at a crash point
//! (`FIREPARQ_DEBUG_FAULT`, debug builds). A race that no seam can order
//! (two processes started together) is run many times, every outcome must
//! be one the docs allow, and the test reports how often the race really
//! happened.

#![cfg(unix)]

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::derive::oracle::key_of;
use common::derive::read::{actions_of, commit_progress, log_actions, DerivedTable, ROW_ORDER_TAG};
use common::derive::run::{fireparq, json_lines, TIMEOUT};
use common::derive::{
    assert_rows, build, derive_core, Bucket, Build, Oracle, ProtoChain, Root, Rows, Run, Scratch,
    ERC20, NATIVE, TABLES,
};
use serde_json::{json, Value};

/// The first block of every lake here; the chain has four blocks a day, so
/// day 1 holds blocks 1,000 to 1,003, day 2 blocks 1,004 to 1,007, and so on.
const FIRST: u64 = 1_000;
const PER_DAY: u64 = 4;

/// The head of the smaller lake: inside day 3.
const SEED: u64 = 1_009;
/// The head of the larger lake: inside day 6, the open date.
const HEAD: u64 = 1_021;

/// The settings of every run that races another: two dates derived at once
/// and files of about ten rows (a full block has seven ERC-20 rows and nine
/// native ones), so that a date is written as several files.
const BUSY: [&str; 4] = ["--concurrency", "2", "--file-rows", "10"];

/// The settings of a backfill run held between two of its commits: one date
/// of each table a round, so that every round commits `erc20_transfers`,
/// then `native_transfers`.
const ONE_DATE: [&str; 4] = ["--concurrency", "1", "--file-rows", "10"];

/// The step kinds of a `date` or `conflict` line.
const KINDS: [&str; 6] = ["start", "append", "whole", "refill", "seal", "backfill"];

/// The events of a run that failed or was refused: never printed by a run
/// beside another, nor by the run after a kill.
const FAILURES: [&str; 7] = [
    "refused",
    "inconsistency",
    "date_error",
    "source_unsupported",
    "source_behind",
    "source_changed",
    "checkpoint_error",
];

fn chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", FIRST, PER_DAY)
}

/// Day `n` of the chain, from 1.
fn day(n: u64) -> String {
    chain().day(n)
}

/// The loopback S3 server of a test, answering at once.
async fn s3_server(dir: &Scratch) -> (s3::Server, Bucket) {
    let latency = s3::Latency {
        base_ms: 0,
        slow_every: 0,
        slow_ms: 0,
    };
    let server = s3::Server::start(&dir.path().join("tls"), "derive", latency)
        .await
        .unwrap();
    let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
    (server, bucket)
}

// ---------------------------------------------------------------------------
// Lakes and roots

/// Writes the chain's blocks `first..=last` into the lake `root` with the
/// real `fireparq build`, three blocks a flush, so that a date's rows lie in
/// parts that do not begin with the date. A lake that already exists is
/// grown: `first` is the block after its head.
async fn build_into(root: &Root, cwd: &Path, first: u64, last: u64) {
    let how = Build::default().flushing_every(3).starting_at(FIRST);
    build(root, cwd, &chain().blocks(first..=last), &how).await;
}

/// A new lake `name` of the chain from `FIRST` to `last`.
async fn new_lake(dir: &Scratch, name: &str, last: u64) -> Root {
    let root = dir.root(name);
    build_into(&root, dir.path(), FIRST, last).await;
    root
}

/// A copy of `lake` as it is now, named `name`: the same lake earlier, with
/// the same Delta table ids, once `lake` has grown. (`fireparq build` grows
/// only the lake at the root it was bound to, never a copy.)
fn snapshot(dir: &Scratch, lake: &Root, name: &str) -> Root {
    let root = dir.root(name);
    copy_tree(lake.dir(), root.dir());
    root
}

/// Lakes of the chain to `SEED` (`small`) and to `HEAD` (`lake`): one lake
/// at two moments, so that what is derived from the first is derived from
/// the second too.
async fn lakes(dir: &Scratch) -> (Root, Root) {
    let lake = new_lake(dir, "lake", SEED).await;
    let small = snapshot(dir, &lake, "small");
    build_into(&lake, dir.path(), SEED + 1, HEAD).await;
    (small, lake)
}

/// Copies the directory `from` into `to`, replacing what `to` holds under
/// the same names.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// The latest version of each derived table at `core` (none when it has no
/// log yet): what a scenario starts from.
async fn versions_of(core: &Root) -> BTreeMap<&'static str, Option<u64>> {
    let mut versions = BTreeMap::new();
    for table in TABLES {
        let version = if DerivedTable::exists(core, table).await {
            Some(DerivedTable::open(core, table).await.version)
        } else {
            None
        };
        versions.insert(table, version);
    }
    versions
}

// ---------------------------------------------------------------------------
// Processes

/// A `fireparq derive core` child whose stdout and stderr go to files in its
/// working directory, so that nothing it printed is lost when it is killed.
/// It can be held (`SIGSTOP`), let go (`SIGCONT`) and sent any signal;
/// dropping it kills it.
struct Proc {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

/// How a [`Proc`] ended: its exit status (a code, or the signal that ended
/// it) and what it printed.
struct Ended {
    status: ExitStatus,
    run: Run,
}

impl std::fmt::Debug for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {:?}", self.status, self.run)
    }
}

/// Starts `fireparq derive core --source <source> --output <output> <args>`
/// in `cwd` with a cleared environment, what the roots need to be reached
/// (nothing for local roots; a bucket's keys, region, endpoint and CA) and
/// exactly `env`, and returns at once.
fn spawn(cwd: &Path, source: &Root, output: &Root, args: &[&str], env: &[(&str, &str)]) -> Proc {
    static SPAWNED: AtomicUsize = AtomicUsize::new(0);
    let nth = SPAWNED.fetch_add(1, Ordering::SeqCst);
    let stdout = cwd.join(format!("process-{nth}.stdout"));
    let stderr = cwd.join(format!("process-{nth}.stderr"));
    let (from, to) = (source.url(), output.url());
    let mut all = vec!["derive", "core", "--source", &from, "--output", &to];
    all.extend(args);
    // One endpoint and one pair of keys serves both roots, as for
    // `common::derive::run::derive_core`.
    let reach = if output.is_local() { source } else { output };
    let mut vars: Vec<(String, String)> = reach
        .env()
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect();
    vars.extend(
        env.iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
    );
    let mut command = fireparq(cwd, &all, &vars);
    command
        .stdin(Stdio::null())
        .stdout(File::create(&stdout).unwrap())
        .stderr(File::create(&stderr).unwrap());
    Proc {
        child: command.spawn().unwrap(),
        stdout,
        stderr,
    }
}

/// Sends the signal `name` (`STOP`, `CONT`, `TERM`) to the process `pid`
/// with kill(1), as `parallel_backfill.rs` does.
fn send(pid: u32, name: &str) {
    let sent = std::process::Command::new("kill")
        .args([format!("-{name}"), pid.to_string()])
        .status()
        .unwrap();
    assert!(sent.success(), "kill -{name} {pid}");
}

/// Whether ps(1) reports the process `pid` stopped (state `T`).
fn is_stopped(pid: u32) -> bool {
    let ps = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&ps.stdout)
        .trim_start()
        .starts_with('T')
}

impl Proc {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// The complete lines printed so far.
    fn lines(&self) -> Vec<Value> {
        let printed = std::fs::read_to_string(&self.stdout).unwrap_or_default();
        let complete = printed.rfind('\n').map_or("", |end| &printed[..=end]);
        json_lines(complete)
    }

    fn ended(&mut self) -> bool {
        self.child.try_wait().unwrap().is_some()
    }

    /// Polls `found` until it holds and returns true, or returns whether it
    /// holds once the child has ended. Fails the test after [`TIMEOUT`]. The
    /// poll is a fraction of a millisecond: what a test does once `found`
    /// holds (a kill, a stop) follows it closely.
    fn until(&mut self, what: &str, mut found: impl FnMut(&Self) -> bool) -> bool {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if found(self) {
                return true;
            }
            if self.ended() {
                return found(self);
            }
            assert!(Instant::now() < deadline, "waiting for {what}: timed out");
            std::thread::sleep(Duration::from_micros(200));
        }
    }

    /// Waits until the child has printed `n` lines (or ended); whether it
    /// had.
    fn until_lines(&mut self, n: usize) -> bool {
        self.until(&format!("{n} lines"), |proc| proc.lines().len() >= n)
    }

    /// Waits until the child has printed a line `found` says yes to (or
    /// ended); whether it had.
    fn until_line(&mut self, what: &str, found: impl Fn(&Value) -> bool) -> bool {
        self.until(what, |proc| proc.lines().iter().any(&found))
    }

    /// Holds the child (`SIGSTOP`) and waits until the system reports it
    /// stopped, so that what it has printed and written by then is all it
    /// does until [`Proc::release`]. It must not have ended.
    fn hold(&mut self, context: &str) {
        assert!(!self.ended(), "{context}: it ended before it was held");
        send(self.pid(), "STOP");
        let deadline = Instant::now() + TIMEOUT;
        while !is_stopped(self.pid()) {
            assert!(!self.ended(), "{context}: it ended as it was held");
            assert!(Instant::now() < deadline, "{context}: not stopped");
            std::thread::sleep(Duration::from_micros(200));
        }
    }

    /// Lets a held child go on (`SIGCONT`).
    fn release(&self) {
        send(self.pid(), "CONT");
    }

    /// Waits for the child to end ([`TIMEOUT`] at most).
    fn wait(mut self) -> Ended {
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "fireparq derive core timed out");
            std::thread::sleep(Duration::from_millis(1));
        };
        Ended {
            status,
            run: Run::new(
                status.code(),
                std::fs::read_to_string(&self.stdout).unwrap(),
                std::fs::read_to_string(&self.stderr).unwrap(),
            ),
        }
    }

    /// `SIGKILL` at once, then how it ended.
    fn kill(mut self) -> Ended {
        let _ = self.child.kill();
        self.wait()
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        // A child a failed test left behind (held or not) must not outlive
        // it.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The `date` lines a child has printed so far.
fn dated(proc: &Proc) -> usize {
    proc.lines()
        .iter()
        .filter(|line| line["event"] == "date")
        .count()
}

/// The `date` lines of backfill steps a child has printed so far (for the
/// tests of a debug build's crash points).
#[cfg(debug_assertions)]
fn backfilled(proc: &Proc) -> usize {
    proc.lines()
        .iter()
        .filter(|line| line["event"] == "date" && line["kind"] == "backfill")
        .count()
}

// ---------------------------------------------------------------------------
// What a run printed

/// Asserts that `ended` is a run that ended as one beside another may: exit
/// 0 with a `done` line, no line of a failure or a refusal, every table `ok`
/// or in a `conflict`, and every `conflict` line as `docs/derived-tables.md`
/// documents it (a step's: `date`, `kind`, `attempts`, `files_deleted`,
/// `files_kept`; a run behind another's: `head`, `pinned`, `frontier`).
/// Returns its conflict lines.
#[track_caller]
fn assert_ended_well(ended: &Ended, context: &str) -> Vec<Value> {
    let run = &ended.run;
    assert_eq!(ended.status.code(), Some(0), "{context}: {ended:?}");
    run.assert_ok();
    for event in FAILURES {
        assert!(run.of(event).is_empty(), "{context}: {event}: {ended:?}");
    }
    let done = run.done();
    for list in ["failed", "refused", "skipped"] {
        assert_eq!(done[list], json!([]), "{context}: {done}");
    }
    let mut in_conflict = Vec::new();
    for table in TABLES {
        let line = run.table(table);
        assert!(
            line["state"] == "ok" || line["state"] == "conflict",
            "{context}: {line}"
        );
        if line["state"] == "conflict" {
            in_conflict.push(table);
        }
    }
    assert_eq!(done["conflicts"], json!(in_conflict), "{context}: {done}");
    let mut conflicts = Vec::new();
    for line in run.of("conflict") {
        assert!(TABLES.contains(&line["table"].as_str().unwrap()), "{line}");
        let reason = line["reason"].as_str().unwrap_or_default();
        if line.get("kind").is_some() {
            assert!(KINDS.contains(&line["kind"].as_str().unwrap()), "{line}");
            assert!(
                chain_dates().contains(&line["date"].as_str().unwrap().to_owned()),
                "{line}"
            );
            assert!(line["attempts"].as_u64().unwrap() >= 1, "{line}");
            assert!(line["files_deleted"].is_u64(), "{line}");
            // What the other run's snapshot names is never this run's to
            // delete, and a step writes files of its own only.
            assert_eq!(line["files_kept"], 0, "{context}: {line}");
            // The reasons of a lost step (derive/src/commit.rs).
            assert!(
                [
                    ": another run committed first",
                    ": another run sealed it",
                    ": another run adopted a source first",
                ]
                .iter()
                .any(|end| reason.ends_with(end)),
                "{line}"
            );
        } else {
            let (head, pinned, frontier) = (
                line["head"].as_u64().unwrap(),
                line["pinned"].as_u64().unwrap(),
                line["frontier"].as_u64().unwrap(),
            );
            assert!(pinned < head && head <= frontier, "{context}: {line}");
            assert!(
                reason.ends_with("another run, which read the source later, is ahead"),
                "{line}"
            );
        }
        conflicts.push(line.clone());
    }
    conflicts
}

/// Every date of the chain up to `HEAD`.
fn chain_dates() -> Vec<String> {
    (1..=6).map(day).collect()
}

/// Asserts that a run after a kill or beside nothing ended clean: exit 0,
/// both tables `ok`, no conflict and no failure.
#[track_caller]
fn assert_clean(run: &Run, context: &str) {
    run.assert_ok();
    assert_clean_lines(run, context);
}

/// Asserts that the lines of `run` are those of a clean run, whatever its
/// exit status: a `done` line, both tables `ok`, no conflict and no failure.
#[track_caller]
fn assert_clean_lines(run: &Run, context: &str) {
    assert_eq!(run.done()["failed"], json!([]), "{context}: {run:?}");
    for event in FAILURES.iter().chain(&["conflict"]) {
        assert!(run.of(event).is_empty(), "{context}: {event}: {run:?}");
    }
    for table in TABLES {
        assert_eq!(run.table(table)["state"], "ok", "{context}: {run:?}");
    }
}

/// The `fireparq.derive.run_id` of the run's `start` line.
fn run_id(run: &Run) -> String {
    run.start()["run_id"].as_str().unwrap().to_owned()
}

// ---------------------------------------------------------------------------
// What the tables hold

/// Asserts that both tables at `core` hold the chain derived from block
/// `first` to `head`, as a reader reads them (a delta-rs snapshot, then the
/// Parquet files it names): every row and every column the oracle's, in the
/// documented order (dates ascending, blocks ascending, then the source's
/// order), each key once; the four progress records (decoder version 1, the
/// head, the date of `first` as the low date and `first` as the block it
/// was derived from); every date from `first` to `head`, each closed one
/// sealed (`whole` files only), at decoder version 1; `numRecords` true to
/// the files.
async fn assert_derived_from(core: &Root, first: u64, head: u64, context: &str) {
    let chain = chain();
    let oracle = Oracle::new(&chain.blocks(first..=head));
    let open = chain.date_of(head);
    for table in TABLES {
        let read = DerivedTable::open(core, table).await;
        let context = format!("{context}: {table} v{}", read.version);
        assert_eq!(
            read.progress.expect_all(),
            (1, head as i64, chain.date_of(first), first as i64),
            "{context}"
        );
        assert_eq!(read.dates(), oracle.dates(), "{context}");
        let rows = read.rows().await;
        assert_rows(&rows, &oracle.rows(table), &context);
        assert_keys_ascending(&rows, table, &context);
        for file in &read.files {
            let kind = if file.date == open { "append" } else { "whole" };
            assert_eq!(file.kind.as_deref(), Some(kind), "{context}: {file:?}");
            assert_eq!(file.decoder_version, Some(1), "{context}: {file:?}");
            assert!(
                !file.tags.contains_key(ROW_ORDER_TAG),
                "{context}: {file:?}"
            );
        }
        for date in read.dates() {
            let records = read.records_of(&date);
            assert_eq!(
                records,
                rows.of_date(&date).len() as u64,
                "{context} {date}"
            );
        }
    }
}

/// [`assert_derived_from`] the lake's first block, `FIRST`: the low date is
/// day 1.
async fn assert_derived(core: &Root, head: u64, context: &str) {
    assert_derived_from(core, FIRST, head, context).await;
}

/// Asserts that the key of `table` strictly ascends in `rows`: no key twice,
/// and the order is the table's.
#[track_caller]
fn assert_keys_ascending(rows: &Rows, table: &str, context: &str) {
    let keys: Vec<Vec<u64>> = rows
        .keys(key_of(table))
        .into_iter()
        .map(|key| key.iter().map(|cell| cell.as_u64().unwrap()).collect())
        .collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{context}: the key {:?} after {:?}",
            pair[1],
            pair[0]
        );
    }
}

/// The four progress records of every commit of `table` that carries them,
/// by version, as `(version, head, low, first)`: each such commit carries
/// all four, once each ([`commit_progress`] asserts it).
async fn progress_by_version(core: &Root, table: &str) -> BTreeMap<u64, (i64, i64, i64, i64)> {
    commit_progress(core, table)
        .await
        .into_iter()
        .map(|(version, progress)| {
            let (v, head, _, first) = progress.expect_all();
            (version, (v, head, progress.low.unwrap(), first))
        })
        .collect()
}

/// Asserts that no commit of `table` moved its progress back: the decoder
/// version never fell, the head never fell, the low date never rose at one
/// decoder version, and at one decoder version and one low date the first
/// block it was derived from never rose (design, amendment F1).
async fn assert_never_rewound(core: &Root, table: &str, context: &str) {
    let progress = progress_by_version(core, table).await;
    assert!(!progress.is_empty(), "{context}: {table} has no progress");
    for (before, after) in progress.iter().zip(progress.iter().skip(1)) {
        let ((v0, (version0, head0, low0, first0)), (v1, (version1, head1, low1, first1))) =
            (before, after);
        let context = format!(
            "{context}: {table} v{v0} {:?} -> v{v1} {:?}",
            before.1, after.1
        );
        assert!(version1 >= version0, "{context}");
        assert!(head1 >= head0, "{context}: the head went back");
        if version1 == version0 {
            assert!(low1 <= low0, "{context}: the low date went up");
            if low1 == low0 {
                assert!(first1 <= first0, "{context}: the first block went up");
            }
        }
    }
}

/// The `fireparq.derive.run_id` of each commit of `table` after version
/// `after` that has one, in version order.
async fn committers(core: &Root, table: &str, after: Option<u64>) -> Vec<String> {
    log_actions(core, table)
        .await
        .into_iter()
        .filter(|(version, _)| after.is_none_or(|after| *version > after))
        .filter_map(|(_, actions)| {
            actions_of(&actions, "commitInfo")[0]
                .get("fireparq.derive.run_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

/// Asserts that each commit of `table` after version `after` was made by
/// one of `runs` and reported by exactly one of its `date` lines, with that
/// version, and that no `date` line reports a commit that is not in the log
/// or is another run's: no unreported commit, no version claimed twice.
async fn assert_commits_reported(
    core: &Root,
    table: &str,
    after: Option<u64>,
    runs: &[&Run],
    context: &str,
) {
    let ids: Vec<String> = runs.iter().map(|run| run_id(run)).collect();
    let mut reported: BTreeMap<u64, String> = BTreeMap::new();
    for (run, id) in runs.iter().zip(&ids) {
        for line in run.dates(table) {
            let version = line["delta_version"].as_u64().unwrap();
            let earlier = reported.insert(version, id.clone());
            assert!(earlier.is_none(), "{context}: {table} v{version} twice");
        }
    }
    let mut committed: BTreeMap<u64, String> = BTreeMap::new();
    for (version, actions) in log_actions(core, table).await {
        if after.is_some_and(|after| version <= after) {
            continue;
        }
        let info = actions_of(&actions, "commitInfo");
        let id = info[0]
            .get("fireparq.derive.run_id")
            .and_then(Value::as_str);
        match id {
            Some(id) => {
                assert!(
                    ids.contains(&id.to_owned()),
                    "{context}: {table} v{version}: {id}"
                );
                committed.insert(version, id.to_owned());
            }
            // The creation (version 0) is the only commit without a run.
            None => assert_eq!(version, 0, "{context}: {table}: {actions:?}"),
        }
    }
    assert_eq!(committed, reported, "{context}: {table}");
}

/// The files below a local table's directory, outside its log, relative to
/// it (as the log names them).
fn files_on_disk(core: &Root, table: &str) -> BTreeSet<String> {
    fn walk(dir: &Path, base: &Path, found: &mut BTreeSet<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().unwrap() != "_delta_log" {
                    walk(&path, base, found);
                }
            } else {
                let relative = path.strip_prefix(base).unwrap();
                found.insert(relative.to_str().unwrap().to_owned());
            }
        }
    }
    let base = core.table_dir(table);
    let mut found = BTreeSet::new();
    walk(&base, &base, &mut found);
    found
}

/// The objects of a bucket table outside its log, relative to the table (as
/// the log names them).
fn objects_of(server: &s3::Server, core: &Root, table: &str) -> BTreeSet<String> {
    let base = core.key(&format!("{table}/"));
    server
        .objects(&base)
        .into_iter()
        .map(|(key, _)| key[base.len()..].to_owned())
        .filter(|path| !path.starts_with("_delta_log/"))
        .collect()
}

/// A path of the log with its percent escapes decoded.
fn unescaped(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' && at + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[at + 1..at + 3]).unwrap();
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                at += 3;
                continue;
            }
        }
        out.push(bytes[at]);
        at += 1;
    }
    String::from_utf8(out).unwrap()
}

/// Every path an `add` or a `remove` of any commit of `table` names, and
/// those a `remove` names.
async fn named_by_log(core: &Root, table: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut named = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for actions in log_actions(core, table).await.values() {
        for add in actions_of(actions, "add") {
            named.insert(unescaped(add["path"].as_str().unwrap()));
        }
        for remove in actions_of(actions, "remove") {
            let path = unescaped(remove["path"].as_str().unwrap());
            named.insert(path.clone());
            removed.insert(path);
        }
    }
    (named, removed)
}

/// What the files of a table's directory are to its log: `named`, every
/// path an `add` or a `remove` of any commit names; `orphans`, the files on
/// disk no commit names (written by a step that never committed); `staged`,
/// the staging files of data files ([`staged_name`]) no commit names either
/// (a write cut short); `removed`, the files on disk the log removed (a
/// replaced date's files, until a VACUUM).
struct Files {
    named: BTreeSet<String>,
    orphans: BTreeSet<String>,
    staged: BTreeSet<String>,
    removed: BTreeSet<String>,
}

async fn files_of(core: &Root, table: &str) -> Files {
    let (named, removed_paths) = named_by_log(core, table).await;
    let read = DerivedTable::open(core, table).await;
    let on_disk = files_on_disk(core, table);
    // Every file a reader is sent to is there.
    for file in &read.files {
        assert!(
            on_disk.contains(&unescaped(&file.path)),
            "{table}: {} is active and not on disk",
            file.path
        );
    }
    let active: BTreeSet<String> = read.files.iter().map(|f| unescaped(&f.path)).collect();
    let (staged, orphans) = on_disk
        .difference(&named)
        .cloned()
        .partition(|path| staged_name(path).is_some());
    let removed = on_disk
        .intersection(&removed_paths)
        .filter(|path| !active.contains(*path))
        .cloned()
        .collect();
    Files {
        named,
        orphans,
        staged,
        removed,
    }
}

/// What a full VACUUM of `table` with no retention would delete, as
/// delta-rs's own VACUUM lists it (a dry run): its untracked files and the
/// files its log removed.
async fn full_vacuum_listing(core: &Root, table: &str) -> BTreeSet<String> {
    let delta = common::open_local(core.dir(), table).await;
    common::delta_vacuum_now(delta, true, true)
        .await
        .into_iter()
        .map(|path| {
            let path = unescaped(&path);
            let prefix = format!("{}/", core.table_dir(table).display());
            path.strip_prefix(&prefix)
                .or_else(|| {
                    path.strip_prefix("file://")
                        .and_then(|p| p.strip_prefix(&prefix))
                })
                .unwrap_or(&path)
                .to_owned()
        })
        .collect()
}

/// Whether `name`, a file of a `_delta_log`, is a commit, a checkpoint or
/// `_last_checkpoint`.
fn is_log_entry(name: &str) -> bool {
    let digits = |text: &str| text.len() == 20 && text.bytes().all(|b| b.is_ascii_digit());
    let commit = name.strip_suffix(".json").is_some_and(digits);
    let checkpoint = name.strip_suffix(".checkpoint.parquet").is_some_and(digits);
    commit || checkpoint || name == "_last_checkpoint"
}

/// Whether `name` is a staging file of `object_store`'s local `put`, and the
/// name it stages. The `put` writes the object whole to `<name>#<n>`, then
/// renames it to `<name>` (a data file) or links it there with no clobber
/// and deletes it (a log entry), so a process that dies before the rename,
/// or between the link and the delete, leaves it. `object_store`'s listing
/// never shows such a file, so no reader and no VACUUM ever sees it.
fn staged_name(name: &str) -> Option<&str> {
    let (staged, n) = name.split_once('#')?;
    (!n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then_some(staged)
}

/// The staging files ([`staged_name`]) on disk of every table of `core`,
/// in its data directories and its `_delta_log`, as paths below `core`.
fn strays_of(core: &Root) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for table in TABLES {
        for file in files_on_disk(core, table) {
            if staged_name(&file).is_some() {
                found.insert(format!("{table}/{file}"));
            }
        }
        for name in stray_log_files(core, table) {
            found.insert(format!("{table}/_delta_log/{name}"));
        }
    }
    found
}

/// Asserts that the staging files a run that died left (`at_death`, listed
/// the moment it died) are all that are left: each `stray` (what the runs
/// after it left) is one of them, and either the staging file of a data
/// file, or that of a commit whose version is now in the log, written by
/// the run that died or by the run after it. Nothing reclaims them: no run,
/// and no VACUUM (`object_store` hides them from its listing, and a VACUUM
/// never lists `_delta_log`).
fn assert_strays_of_a_death(
    core: &Root,
    stray: &[String],
    at_death: &BTreeSet<String>,
    context: &str,
) {
    for path in stray {
        assert!(
            at_death.contains(path),
            "{context}: {path}: a run that did not die left it"
        );
        if let Some((table, name)) = path.split_once("/_delta_log/") {
            let entry =
                staged_name(name).filter(|entry| entry.ends_with(".json") && is_log_entry(entry));
            assert!(entry.is_some(), "{context}: {path}: not a staged commit");
            let landed = core
                .table_dir(table)
                .join("_delta_log")
                .join(entry.unwrap());
            assert!(
                landed.is_file(),
                "{context}: {path}: its version is not in the log"
            );
        } else {
            let staged = staged_name(path);
            assert!(
                staged.is_some_and(|file| file.ends_with(".parquet")),
                "{context}: {path}: not a staged data file"
            );
        }
    }
}

/// The files of a local table's `_delta_log` that are neither a commit, nor
/// a checkpoint, nor `_last_checkpoint`: what a write cut short left there.
fn stray_log_files(core: &Root, table: &str) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(core.table_dir(table).join("_delta_log")) else {
        return Vec::new();
    };
    let mut stray: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
        .filter(|name| !is_log_entry(name))
        .collect();
    stray.sort();
    stray
}

/// Asserts what every scenario ends with: both tables derived from block
/// `first` to `head` (every row), never rewound, and each file on disk named
/// by the log, an orphan of a step that never committed, which a full
/// VACUUM lists, or a staging file, which it does not. Returns the orphans,
/// and the stray files (the staging files of data files, and every file of
/// a `_delta_log` that is not a log entry), as paths below `core`.
async fn assert_finished_from(core: &Root, first: u64, head: u64, context: &str) -> Leftovers {
    assert_derived_from(core, first, head, context).await;
    let mut leftovers = Leftovers::default();
    for table in TABLES {
        assert_never_rewound(core, table, context).await;
        let files = files_of(core, table).await;
        let listing = full_vacuum_listing(core, table).await;
        let reclaimed: BTreeSet<String> = files.orphans.union(&files.removed).cloned().collect();
        assert_eq!(
            listing, reclaimed,
            "{context}: {table}: the full VACUUM listing"
        );
        assert!(
            files.orphans.is_disjoint(&files.named),
            "{context}: {table}"
        );
        leftovers
            .orphans
            .extend(files.orphans.iter().map(|f| format!("{table}/{f}")));
        leftovers
            .stray
            .extend(files.staged.iter().map(|f| format!("{table}/{f}")));
        leftovers.stray.extend(
            stray_log_files(core, table)
                .into_iter()
                .map(|f| format!("{table}/_delta_log/{f}")),
        );
    }
    leftovers
}

/// [`assert_finished_from`] the lake's first block, `FIRST`.
async fn assert_finished(core: &Root, head: u64, context: &str) -> Leftovers {
    assert_finished_from(core, FIRST, head, context).await
}

/// What a scenario left beside the tables.
#[derive(Debug, Default)]
struct Leftovers {
    orphans: Vec<String>,
    stray: Vec<String>,
}

/// Asserts that `run`, the run after the scenario, has nothing left to do:
/// clean, and no commit.
async fn assert_nothing_left(dir: &Scratch, source: &Root, core: &Root, context: &str) {
    let again = derive_core(dir.path(), source, core, &BUSY, &[]).await;
    assert_clean(&again, context);
    assert!(again.of("date").is_empty(), "{context}: {again:?}");
}

/// The derived root `name` of `dir`: a copy of `seed`, or empty.
fn output(dir: &Scratch, name: &str, seed: Option<&Root>) -> Root {
    let core = dir.root(name);
    if let Some(seed) = seed {
        copy_tree(seed.dir(), core.dir());
    }
    core
}

/// The table of `small` derived as a run that follows the head leaves it:
/// `start` of day 3 inside it (block `SEED`), nothing backfilled.
async fn seed(dir: &Scratch, small: &Root) -> Root {
    let seed = dir.root("seed");
    let run = derive_core(dir.path(), small, &seed, &["--max-dates", "0"], &[]).await;
    assert_clean(&run, "the seed");
    seed
}

/// A moment of a run a test waits for: it has printed `n` lines, or written
/// `n` more data files or `n` more commits than the output root held when
/// it started.
#[derive(Clone, Copy, Debug)]
enum Moment {
    Lines(usize),
    DataFiles(usize),
    Commits(usize),
}

/// The data files and the commits of both tables at `core`.
fn written(core: &Root) -> (usize, usize) {
    let mut files = 0;
    let mut commits = 0;
    for table in TABLES {
        files += files_on_disk(core, table)
            .iter()
            .filter(|file| file.ends_with(".parquet"))
            .count();
        if let Ok(entries) = std::fs::read_dir(core.table_dir(table).join("_delta_log")) {
            commits += entries
                .filter(|entry| {
                    let name = entry.as_ref().unwrap().file_name();
                    let name = name.to_str().unwrap();
                    name.len() == 25 && name.ends_with(".json")
                })
                .count();
        }
    }
    (files, commits)
}

impl Proc {
    /// Waits for `moment` (or the end of the run); whether it came.
    fn until_moment(&mut self, moment: Moment, core: &Root, before: (usize, usize)) -> bool {
        match moment {
            Moment::Lines(n) => self.until_lines(n),
            Moment::DataFiles(n) => {
                self.until(&format!("{moment:?}"), |_| written(core).0 >= before.0 + n)
            }
            Moment::Commits(n) => {
                self.until(&format!("{moment:?}"), |_| written(core).1 >= before.1 + n)
            }
        }
    }
}

/// How many lines a run prints that nothing stops: a run from `source` into
/// a copy of `seed` (or an empty root), with [`BUSY`].
async fn lines_of_a_whole_run(
    dir: &Scratch,
    source: &Root,
    seed: Option<&Root>,
    name: &str,
) -> usize {
    let core = output(dir, name, seed);
    let run = derive_core(dir.path(), source, &core, &BUSY, &[]).await;
    assert_clean(&run, name);
    assert_finished(&core, HEAD, name).await;
    run.lines.len()
}

// ---------------------------------------------------------------------------
// Two runs at once

/// How many races each two-run scenario runs.
const RACES: usize = 24;

/// Two runs on one output root at once, again and again (design §10, "Two
/// derive runs at once"; docs/derived-tables.md, "One run per output
/// root"): from no table, where both create the tables, start them and
/// backfill five dates, and from a table a run left inside day 3, where both
/// append its tail, derive days 4 to 6, seal day 3 and backfill days 2 and
/// 1. The second run starts once the first has printed 0 to 5 lines, so
/// that they meet at another step each time.
///
/// In the first half of the races nothing orders them further. In the
/// second half the first run is held (`SIGSTOP`) the moment it has printed
/// those lines and let go once the second has committed one to three steps:
/// it resumes in the middle of whatever it was doing, on snapshots and a
/// plan the second run has made stale.
///
/// Every race must end in an outcome the docs allow: both exit 0, every
/// table `ok` or in a documented `conflict`; the tables hold every row once
/// in order; every commit is one run's reported step and none moves the
/// progress back; a third run has nothing to do. At least 20 of the races
/// must really overlap: one run lost a step to the other, or both committed
/// to one table; and in one race at least a step must be lost (the
/// documented `conflict`). The test also counts the races in which one
/// table's log has a commit of one run between two of the other's.
///
/// Orphans: none. A step that loses deletes the files it wrote (its
/// `conflict` line's `files_deleted`, with `files_kept` 0), and so does a
/// backfill batch for its dates below one that did not land. The documented
/// cases that leave files no commit names are a run that dies between a
/// step's files and its commit
/// ([`a_run_killed_at_any_moment_is_finished_by_the_next_run`]), a commit
/// whose outcome is unknown, whose files are kept because the next run reads
/// the log ([`a_read_only_output_root_fails_the_run_and_the_next_run_goes_on`]),
/// and a lost step whose delete is refused (`files_kept` above 0). None of
/// them happens to two runs on a writable local disk.
#[tokio::test]
async fn two_runs_at_once_on_one_output_root_derive_every_row_once() {
    let dir = Scratch::new();
    let (small, lake) = lakes(&dir).await;
    let seed = seed(&dir, &small).await;
    let mut conflicts: BTreeMap<String, usize> = BTreeMap::new();
    let (mut overlapped, mut raced, mut both, mut interleaved) = (0, 0, 0, 0);
    for race in 0..RACES {
        let seeded = race % 2 == 1;
        let held = race >= RACES / 2;
        let lead = [0, 1, 2, 3, 5][(race / 2) % 5];
        let ahead = 1 + race % 3;
        let context = format!(
            "race {race} ({}, the second run after {lead} lines of the first{})",
            if seeded {
                "from day 3"
            } else {
                "from no table"
            },
            if held {
                format!(", the first held until the second committed {ahead} steps")
            } else {
                String::new()
            }
        );
        let core = output(&dir, &format!("core-{race}"), seeded.then_some(&seed));
        let before = versions_of(&core).await;
        let mut first = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        assert!(first.until_lines(lead), "{context}");
        if held {
            first.hold(&context);
        }
        let mut second = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        if held {
            let reached = second.until("its commits", |proc| dated(proc) >= ahead);
            assert!(reached, "{context}: the second run committed less");
            first.release();
        }
        let (first, second) = (first.wait(), second.wait());
        let mut lost = 0;
        for (ended, which) in [(&first, "first"), (&second, "second")] {
            for line in assert_ended_well(ended, &format!("{context}: the {which} run")) {
                lost += 1;
                let kind = line["kind"].as_str().unwrap_or("pin");
                *conflicts.entry(kind.to_owned()).or_default() += 1;
            }
        }
        let (mut shared, mut switched) = (false, false);
        for table in TABLES {
            let runs = [&first.run, &second.run];
            assert_commits_reported(&core, table, before[table], &runs, &context).await;
            shared |= !first.run.dates(table).is_empty() && !second.run.dates(table).is_empty();
            let mut by = committers(&core, table, before[table]).await;
            by.dedup();
            switched |= by.len() >= 3;
        }
        overlapped += usize::from(lost > 0 || shared);
        raced += usize::from(lost > 0);
        both += usize::from(shared);
        interleaved += usize::from(switched);
        let leftovers = assert_finished(&core, HEAD, &context).await;
        assert!(
            leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
            "{context}: {leftovers:?}"
        );
        assert_nothing_left(&dir, &lake, &core, &context).await;
    }
    println!(
        "{RACES} races: {overlapped} overlapped ({raced} with a lost step, {both} with both runs \
         committing to one table, {interleaved} with one run's commit between two of the \
         other's in a log); conflicts by step: {conflicts:?}"
    );
    assert!(overlapped >= 20, "{overlapped} of {RACES} races overlapped");
    assert!(raced >= 1, "no run lost a step to the other");
}

/// The run with the older pin (design §10, "Run with an older pin reaches a
/// table another run advanced"): a run pins the source inside day 5 and is
/// held; the source goes on into day 6 and another run takes
/// `native_transfers` there, past the first run's frontier; the first run is
/// let go. It reaches that table with a plan made before the other run
/// committed, or reads it after: either way it records one `conflict`
/// (a lost step, or "another run, which read the source later, is ahead"),
/// commits nothing to it, never moves its head back, takes
/// `erc20_transfers` to its own frontier and then, in its next round, to the
/// newer one, and exits 0.
///
/// It is held at two places: after its first commit to `erc20_transfers`
/// (both tables admitted, so its plan for `native_transfers` is the older
/// one: a lost step, every time), and the moment it has created
/// `erc20_transfers`, when it has pinned the source and may not have read
/// `native_transfers` yet (the stale pin, when the hold comes first).
#[tokio::test]
async fn a_run_with_an_older_pin_never_rewinds_a_table_another_run_took_past_it() {
    let dir = Scratch::new();
    // One lake at three moments: inside day 2, inside day 5, inside day 6.
    let lake = new_lake(&dir, "lake", 1_005).await;
    let day_2 = snapshot(&dir, &lake, "lake-day-2");
    build_into(&lake, dir.path(), 1_006, 1_017).await;
    let day_5 = snapshot(&dir, &lake, "lake-day-5");
    build_into(&lake, dir.path(), 1_018, HEAD).await;
    // Both tables derived inside day 2; and `native_transfers` alone.
    let both = dir.root("seed-both");
    assert_clean(
        &derive_core(dir.path(), &day_2, &both, &[], &[]).await,
        "seed",
    );
    let native_only = dir.root("seed-native");
    let run = derive_core(dir.path(), &day_2, &native_only, &["--tables", NATIVE], &[]).await;
    run.assert_ok();

    let mut stale_pins = 0;
    for attempt in 0..6 {
        let at_create = attempt % 2 == 1;
        let context = format!(
            "attempt {attempt}, held {}",
            if at_create {
                "as it created erc20_transfers"
            } else {
                "after its first commit"
            }
        );
        let source = output(&dir, &format!("source-{attempt}"), Some(&day_5));
        let seed = if at_create { &native_only } else { &both };
        let core = output(&dir, &format!("core-{attempt}"), Some(seed));
        let before = versions_of(&core).await;

        let mut older = spawn(dir.path(), &source, &core, &[], &[]);
        let created = core
            .table_dir(ERC20)
            .join("_delta_log/00000000000000000000.json");
        let reached = if at_create {
            older.until("erc20_transfers created", |_| created.exists())
        } else {
            older.until_line("its first commit", |line| {
                line["event"] == "date" && line["table"] == ERC20
            })
        };
        assert!(reached, "{context}");
        older.hold(&context);

        // The source goes on into day 6, and another run takes
        // `native_transfers` there.
        copy_tree(lake.dir(), source.dir());
        let newer = derive_core(dir.path(), &source, &core, &["--tables", NATIVE], &[]).await;
        newer.assert_ok();
        assert_eq!(newer.table(NATIVE)["state"], "ok", "{context}: {newer:?}");
        assert_eq!(newer.table(NATIVE)["head"], HEAD, "{context}");
        let advanced = DerivedTable::open(&core, NATIVE).await.version;

        older.release();
        let older = older.wait();
        let conflicts = assert_ended_well(&older, &context);
        assert_eq!(conflicts.len(), 1, "{context}: {older:?}");
        let conflict = &conflicts[0];
        assert_eq!(conflict["table"], NATIVE, "{context}: {conflict}");
        if conflict.get("kind").is_some() {
            // Its plan, made at head 1,005: the tail of day 2 first.
            assert_eq!(
                (&conflict["kind"], &conflict["date"]),
                (&json!("append"), &json!(day(2))),
                "{context}: {conflict}"
            );
            assert!(
                conflict["files_deleted"].as_u64().unwrap() >= 1,
                "{conflict}"
            );
        } else {
            assert!(
                at_create,
                "{context}: a plan made before the hold: {conflict}"
            );
            assert_eq!(
                (
                    &conflict["head"],
                    &conflict["pinned"],
                    &conflict["frontier"]
                ),
                (&json!(HEAD), &json!(1_017), &json!(HEAD)),
                "{context}: {conflict}"
            );
            stale_pins += 1;
        }
        // Nothing of it reached the table: no commit, no step reported.
        assert!(older.run.dates(NATIVE).is_empty(), "{context}: {older:?}");
        assert_eq!(DerivedTable::open(&core, NATIVE).await.version, advanced);
        // It took `erc20_transfers` to the frontier it pinned, then on.
        let erc20 = older.run.dates(ERC20);
        let heads: Vec<u64> = erc20
            .iter()
            .filter(|line| line["kind"] != "seal" && line["kind"] != "backfill")
            .map(|line| line["blocks"][1].as_u64().unwrap())
            .collect();
        assert!(
            heads.contains(&1_017) && heads.last() == Some(&HEAD),
            "{context}: {heads:?}"
        );
        assert_eq!(older.run.table(ERC20)["state"], "ok", "{context}");
        for table in TABLES {
            let runs = [&older.run, &newer];
            assert_commits_reported(&core, table, before[table], &runs, &context).await;
        }
        let leftovers = assert_finished(&core, HEAD, &context).await;
        assert!(
            leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
            "{context}: {leftovers:?}"
        );
        assert_nothing_left(&dir, &source, &core, &context).await;
    }
    println!("6 runs with an older pin, {stale_pins} of them held before they read the table");
}

/// A process aborted the moment its seal is committed, while another
/// process is in the middle of a backfill of the same tables (design §10,
/// "Crash after the PUT" beside "A foreign commit between plan and
/// commit"). The backfill run (one date of each table a round) is held
/// (`SIGSTOP`) after its first to fourth backfill commit; the source closes
/// day 5; a run that follows the head appends the tail of day 5 and derives
/// day 6 in both tables, seals day 5 of `erc20_transfers` and dies there
/// (`crash-after-commit-seal`). The backfill run is let go.
///
/// Held after an odd number of commits, it is in the middle of a round: its
/// `erc20_transfers` date is in, and its `native_transfers` date, planned
/// on the older snapshot, is next. That commit lost its version to the other
/// run's and lands on top of them (its `attempts` above 1); then the run
/// seals day 5 of `native_transfers` itself, finishes the backfill and exits
/// 0 with no conflict. Held after an even number, it is between two rounds:
/// either its next round pins the closed source and goes on as above, or it
/// had pinned the older source before the hold and finds a table it admits
/// after the other run's commits past that pin: a `conflict` of a run
/// behind another, which commits nothing to that table and ends its round.
/// When both tables are behind, the round does no work and the run is over
/// (exit 0, both tables `conflict`); when only `native_transfers` is (it had
/// admitted `erc20_transfers` before the hold and goes on with it), its next
/// round, on a new pin, takes `native_transfers` up again (`ok`) and seals
/// its day 5. The next run seals what was not sealed and backfills the
/// rest, with no operator step. Either way day 5 is sealed once in each
/// table and the run after has nothing to do.
#[cfg(debug_assertions)]
#[tokio::test]
async fn a_run_aborted_after_its_seal_commit_leaves_the_backfill_beside_it_whole() {
    let dir = Scratch::new();
    // One lake inside day 5 and later inside day 6; the tables follow its
    // head inside day 5, nothing backfilled.
    let lake = new_lake(&dir, "lake", 1_017).await;
    let day_5 = snapshot(&dir, &lake, "lake-day-5");
    build_into(&lake, dir.path(), 1_018, HEAD).await;
    let oracle = Oracle::new(&chain().blocks(FIRST..=HEAD));
    let seed = dir.root("seed");
    let run = derive_core(dir.path(), &day_5, &seed, &["--max-dates", "0"], &[]).await;
    assert_clean(&run, "seed");
    let fault = "crash-after-commit-seal:erc20_transfers";

    let (mut lost_versions, mut behind) = (0, 0);
    let mut outcomes = Vec::new();
    for hold in 1..=4 {
        let source = output(&dir, &format!("source-{hold}"), Some(&day_5));
        let core = output(&dir, &format!("core-{hold}"), Some(&seed));
        let before = versions_of(&core).await;
        let mut backfill = spawn(dir.path(), &source, &core, &ONE_DATE, &[]);
        let reached = backfill.until("backfill commits", |proc| backfilled(proc) >= hold);
        assert!(reached, "held after {hold} backfill commits");
        backfill.hold(&format!("held after {hold} backfill commits"));
        // What it printed by the time it stopped.
        let at_stop = backfilled(&backfill);
        let context = format!("held after {at_stop} backfill commits");

        copy_tree(lake.dir(), source.dir());
        let env = [("FIREPARQ_DEBUG_FAULT", fault)];
        let head = derive_core(dir.path(), &source, &core, &["--max-dates", "0"], &env).await;
        head.assert_died_at(fault);
        let tail = [("append".to_owned(), day(5)), ("whole".to_owned(), day(6))];
        assert_eq!(head.steps(NATIVE), tail, "{context}: {head:?}");
        let mut sealed = tail.to_vec();
        sealed.push(("seal".to_owned(), day(5)));
        assert_eq!(head.steps(ERC20), sealed, "{context}: {head:?}");
        let seal = head.date_line(ERC20, "seal", &day(5));
        assert_eq!(seal["data_change"], false, "{seal}");
        assert_eq!(seal["blocks"], json!([1_016, 1_019]), "{seal}");
        assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
        assert_eq!(
            seal["rows"],
            oracle.rows_in(ERC20, 1_016, 1_019).len(),
            "{seal}"
        );
        // The seal is in the log: day 5 is whole files only, and day 5 of
        // `native_transfers` still holds its pieces.
        let kinds = |table: &DerivedTable| -> BTreeSet<Option<String>> {
            table
                .files_of(&day(5))
                .iter()
                .map(|file| file.kind.clone())
                .collect()
        };
        let erc20 = DerivedTable::open(&core, ERC20).await;
        assert_eq!(kinds(&erc20), BTreeSet::from([Some("whole".to_owned())]));
        let native = DerivedTable::open(&core, NATIVE).await;
        assert!(
            kinds(&native).contains(&Some("append".to_owned())),
            "{context}"
        );
        let head_native = native.version;

        backfill.release();
        let backfill = backfill.wait();
        let conflicts = assert_ended_well(&backfill, &context);
        // It never seals what the other run sealed.
        assert!(
            backfill
                .run
                .dates(ERC20)
                .iter()
                .all(|line| line["kind"] == "backfill"),
            "{context}: {:?}",
            backfill.run
        );
        let mut runs = vec![&backfill.run, &head];
        let next;
        if conflicts.is_empty() {
            let lines = backfill.run.of("date");
            if at_stop % 2 == 1 {
                // Its `native_transfers` date was next, planned on the older
                // snapshot.
                let pending = lines[at_stop];
                assert_eq!(
                    (&pending["table"], &pending["kind"]),
                    (&json!(NATIVE), &json!("backfill")),
                    "{context}: {pending}"
                );
                let version = pending["delta_version"].as_u64().unwrap();
                if version > head_native {
                    // It lost its version to the other run's commits and
                    // landed on top of them.
                    assert!(
                        pending["attempts"].as_u64().unwrap() >= 2,
                        "{context}: {pending}"
                    );
                    lost_versions += 1;
                } else {
                    // It had landed before the hold took effect.
                    assert_eq!(pending["attempts"], 1, "{context}: {pending}");
                }
            }
            let seal = backfill.run.date_line(NATIVE, "seal", &day(5));
            assert_eq!(seal["data_change"], false, "{seal}");
            assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
            outcomes.push(format!("{at_stop}: went on"));
        } else {
            // A conflict only at a round's start: it had pinned the source
            // inside day 5 and admits its tables one by one (`admit`); a
            // table it admitted after the other run's commits is past that
            // pin. One it admitted before the hold goes on.
            assert_eq!(at_stop % 2, 0, "{context}: {conflicts:?}");
            let (mut behind_in, mut over) = (BTreeSet::new(), BTreeSet::new());
            for conflict in &conflicts {
                let table = conflict["table"].as_str().unwrap();
                assert!(conflict.get("kind").is_none(), "{conflict}");
                assert_eq!(
                    (
                        &conflict["head"],
                        &conflict["pinned"],
                        &conflict["frontier"]
                    ),
                    (&json!(HEAD), &json!(1_017), &json!(HEAD)),
                    "{conflict}"
                );
                assert!(behind_in.insert(table), "{context}: {conflicts:?}");
                // The conflict ends the table's round. A later round of the
                // run, on a new pin, takes it up again (`ok`), unless the
                // run is over first (`conflict`).
                match backfill.run.table(table)["state"].as_str().unwrap() {
                    "conflict" => {
                        over.insert(table);
                    }
                    state => assert_eq!(state, "ok", "{context}: {table}"),
                }
            }
            // Nothing after the hold in a table the run is over in.
            for line in &backfill.run.of("date")[at_stop..] {
                let table = line["table"].as_str().unwrap();
                assert!(!over.contains(table), "{context}: {line}");
            }
            // The next run seals what it did not and backfills the rest,
            // with no operator step; day 5 of `native_transfers` is sealed
            // once, by the run that went on with it.
            next = derive_core(dir.path(), &source, &core, &BUSY, &[]).await;
            assert_clean(&next, &context);
            let seals = |run: &Run| {
                run.dates(NATIVE)
                    .iter()
                    .filter(|line| line["kind"] == "seal")
                    .count()
            };
            assert_eq!(
                (seals(&backfill.run), seals(&next)),
                if over.contains(NATIVE) {
                    (0, 1)
                } else {
                    (1, 0)
                },
                "{context}: {next:?}"
            );
            let sealer = if over.contains(NATIVE) {
                &next
            } else {
                &backfill.run
            };
            let seal = sealer.date_line(NATIVE, "seal", &day(5));
            assert_eq!(seal["data_change"], false, "{seal}");
            assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
            assert!(next.dates(ERC20).iter().all(|line| line["kind"] != "seal"));
            runs.push(&next);
            behind += 1;
            outcomes.push(format!(
                "{at_stop}: behind the other run in {behind_in:?}, over in {over:?}"
            ));
        }
        for table in TABLES {
            assert_commits_reported(&core, table, before[table], &runs, &context).await;
        }
        let leftovers = assert_finished(&core, HEAD, &context).await;
        assert!(
            leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
            "{context}: {leftovers:?}"
        );
        assert_nothing_left(&dir, &source, &core, &context).await;
    }
    println!(
        "held after (backfill commits: outcome) {outcomes:?}; {lost_versions} commits lost their \
         version to the aborted run's and landed on top; {behind} rounds behind the other run"
    );
    assert!(
        lost_versions >= 1,
        "no held commit was built on the snapshot before the other run's"
    );
}

/// The lanes of the parallel backfill of
/// [`a_run_aborted_after_its_refill_commit_leaves_the_backfill_beside_it_whole`]:
/// `[start, stop)`, five blocks each, so that their boundaries fall inside
/// dates (block 1,010 is the third block of day 3, block 1,005 the second of
/// day 2).
#[cfg(debug_assertions)]
const LANES: [(u64, u64); 5] = [
    (1_000, 1_005),
    (1_005, 1_010),
    (1_010, 1_015),
    (1_015, 1_020),
    (1_020, HEAD + 1),
];

/// `fireparq <command>` of the parallel backfill of `lake` over
/// `[start, stop)` from the loopback Firehose `firehose`, with the options
/// every lane shares: the `backfill open` of the whole range or the `build`
/// of one lane. It must succeed.
#[cfg(debug_assertions)]
async fn lane_command(
    dir: &Scratch,
    firehose: &common::derive::firehose::Firehose,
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
    let output =
        common::derive::run::output_of(fireparq(dir.path(), &args, &lake.env()), "fireparq").await;
    assert!(
        output.status.success(),
        "fireparq {args:?}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A process aborted the moment its `refill` is committed, while another
/// process is in the middle of a backfill of the same tables (design,
/// amendment F1; §10 "Crash after the PUT"). The lake is a real parallel
/// backfill on the loopback S3 (`fireparq backfill open`, then one `fireparq
/// build` per lane) whose lanes land out of order:
///
/// 1. the three upper lanes: the lake starts at block 1,010, inside day 3; a
///    run that follows the head starts both tables at day 6;
/// 2. the backfill run (one date of each table a round) derives days 5 and 4
///    and day 3 of `erc20_transfers` from block 1,010, and is held before
///    its `native_transfers` date 3;
/// 3. the lane below lands: day 3 now starts at block 1,008, below the first
///    block `erc20_transfers` derived it from. A run refills day 3 of
///    `erc20_transfers` (`refill`, blocks 1,008 to 1,011: the date's files
///    replaced, a data change, `first` moved down to 1,008, head and low date
///    unchanged) and dies there (`crash-after-commit-refill`);
/// 4. the backfill run is let go: its date 3 of `native_transfers` lands
///    (planned at block 1,010), its next round refills that date itself and
///    never `erc20_transfers`' again, then backfills day 2 of both from block
///    1,005, and it exits 0 with no conflict;
/// 5. the lowest lane lands, and the next run refills day 2 and backfills
///    day 1; once the backfill is sealed, nothing is left to derive.
///
/// After the refill the refilled date equals the oracle from block 1,008;
/// after the backfill run and after the last run every date of both tables
/// equals the oracle from their `first` record to their head, every commit
/// is one run's reported step, and no file is left that the log does not
/// name.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_run_aborted_after_its_refill_commit_leaves_the_backfill_beside_it_whole() {
    let dir = Scratch::new();
    let (server, bucket) = s3_server(&dir).await;
    let lake = Root::s3(&bucket, "lake");
    let core = dir.core();
    let blocks = chain().blocks(FIRST..=HEAD);
    let oracle = Oracle::new(&blocks);
    let payloads: Vec<Vec<u8>> = blocks.iter().map(common::derive::chain::payload).collect();
    let firehose = common::derive::firehose::Firehose::start_at("derive-test", &payloads, FIRST);
    let open = ["backfill", "open", "--lane-blocks", "5"];
    lane_command(&dir, &firehose, &lake, &open, (FIRST, HEAD + 1)).await;
    let lane = |n: usize| lane_command(&dir, &firehose, &lake, &["build"], LANES[n]);
    let file_rows = ["--file-rows", "10"];

    // 1. The upper lanes, and the head.
    for n in [4, 3, 2] {
        lane(n).await;
    }
    assert_eq!(
        common::derive::read::source_first_of(&lake, &day(3)).await,
        Some(1_010)
    );
    let run = derive_core(dir.path(), &lake, &core, &["--max-dates", "0"], &[]).await;
    assert_clean(&run, "the head");
    for table in TABLES {
        assert_eq!(run.steps(table), [("start".to_owned(), day(6))], "{run:?}");
        assert_eq!(
            run.date_line(table, "start", &day(6))["blocks"],
            json!([1_020, HEAD])
        );
    }
    let before = versions_of(&core).await;

    // 2. The backfill run, held before its `native_transfers` date 3.
    let mut backfill = spawn(dir.path(), &lake, &core, &ONE_DATE, &[]);
    let reached = backfill.until("day 3 of erc20_transfers", |proc| backfilled(proc) >= 5);
    assert!(reached, "the backfill run");
    backfill.hold("the backfill run");
    let held: Vec<(String, String)> = backfill
        .lines()
        .iter()
        .filter(|line| line["event"] == "date")
        .map(|line| {
            (
                line["table"].as_str().unwrap().to_owned(),
                line["date"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let pair = |table: &str, n: u64| (table.to_owned(), day(n));
    assert_eq!(
        held,
        [
            pair(ERC20, 5),
            pair(NATIVE, 5),
            pair(ERC20, 4),
            pair(NATIVE, 4),
            pair(ERC20, 3)
        ],
        "held before its next commit"
    );

    // 3. The lane below, and the refill that dies once it is committed.
    lane(1).await;
    assert_eq!(
        common::derive::read::source_first_of(&lake, &day(3)).await,
        Some(1_008)
    );
    let erc20 = DerivedTable::open(&core, ERC20).await;
    assert_eq!(erc20.progress.expect_all(), (1, 1_021, day(3), 1_010));
    let fault = "crash-after-commit-refill:erc20_transfers";
    let env = [("FIREPARQ_DEBUG_FAULT", fault)];
    let refill = derive_core(dir.path(), &lake, &core, &file_rows, &env).await;
    refill.assert_died_at(fault);
    assert!(refill.dates(NATIVE).is_empty(), "{refill:?}");
    assert_eq!(
        refill.steps(ERC20),
        [("refill".to_owned(), day(3))],
        "{refill:?}"
    );
    let line = refill.date_line(ERC20, "refill", &day(3));
    assert_eq!(
        (
            &line["blocks"],
            &line["data_change"],
            &line["rows"],
            &line["files_removed"],
            &line["rows_removed"],
            &line["delta_version"],
            &line["attempts"],
        ),
        (
            &json!([1_008, 1_011]),
            &json!(true),
            &json!(oracle.rows_in(ERC20, 1_008, 1_011).len()),
            &json!(erc20.files_of(&day(3)).len()),
            &json!(oracle.rows_in(ERC20, 1_010, 1_011).len()),
            &json!(erc20.version + 1),
            &json!(1),
        ),
        "{line}"
    );
    let refilled = DerivedTable::open(&core, ERC20).await;
    assert_eq!(refilled.progress.expect_all(), (1, 1_021, day(3), 1_008));
    assert_rows(
        &refilled.rows_of(&day(3)).await,
        &oracle.rows_in(ERC20, 1_008, 1_011),
        "day 3 refilled",
    );
    let native = DerivedTable::open(&core, NATIVE).await;

    // 4. The backfill run goes on.
    backfill.release();
    let backfill = backfill.wait();
    let conflicts = assert_ended_well(&backfill, "the backfill run");
    assert!(conflicts.is_empty(), "{conflicts:?}");
    let steps = |kinds: &[(&str, u64)]| -> Vec<(String, String)> {
        kinds
            .iter()
            .map(|(kind, n)| ((*kind).to_owned(), day(*n)))
            .collect()
    };
    assert_eq!(
        backfill.run.steps(ERC20),
        steps(&[
            ("backfill", 5),
            ("backfill", 4),
            ("backfill", 3),
            ("backfill", 2)
        ]),
        "{:?}",
        backfill.run
    );
    assert_eq!(
        backfill.run.steps(NATIVE),
        steps(&[
            ("backfill", 5),
            ("backfill", 4),
            ("backfill", 3),
            ("refill", 3),
            ("backfill", 2)
        ]),
        "{:?}",
        backfill.run
    );
    // Its date 3, planned on the pin before the lane below: from block
    // 1,010, on a log no other run had written to since.
    let pending = backfill.run.date_line(NATIVE, "backfill", &day(3));
    assert_eq!(
        (
            &pending["blocks"],
            &pending["attempts"],
            &pending["delta_version"]
        ),
        (
            &json!([1_010, 1_011]),
            &json!(1),
            &json!(native.version + 1)
        ),
        "{pending}"
    );
    let line = backfill.run.date_line(NATIVE, "refill", &day(3));
    assert_eq!(
        (
            &line["blocks"],
            &line["data_change"],
            &line["rows"],
            &line["files_removed"],
            &line["rows_removed"],
        ),
        (
            &json!([1_008, 1_011]),
            &json!(true),
            &json!(oracle.rows_in(NATIVE, 1_008, 1_011).len()),
            &pending["files"],
            &pending["rows"],
        ),
        "{line}"
    );
    for table in TABLES {
        assert_eq!(
            backfill.run.date_line(table, "backfill", &day(2))["blocks"],
            json!([1_005, 1_007])
        );
        let line = backfill.run.table(table);
        assert_eq!(
            (
                &line["low"],
                &line["first"],
                &line["refill_pending"],
                &line["backfill_remaining_dates"]
            ),
            (&json!(day(2)), &json!(1_005), &json!(false), &json!(0)),
            "{line}"
        );
        let runs = [&backfill.run, &refill];
        assert_commits_reported(&core, table, before[table], &runs, "the backfill run").await;
    }
    let leftovers = assert_finished_from(&core, 1_005, HEAD, "the backfill run").await;
    assert!(
        leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
        "{leftovers:?}"
    );

    // 5. The lowest lane, then the seal.
    lane(0).await;
    let versions = versions_of(&core).await;
    let next = derive_core(dir.path(), &lake, &core, &file_rows, &[]).await;
    assert_clean(&next, "the lowest lane");
    for table in TABLES {
        assert_eq!(
            next.steps(table),
            steps(&[("refill", 2), ("backfill", 1)]),
            "{next:?}"
        );
        assert_eq!(
            next.date_line(table, "refill", &day(2))["blocks"],
            json!([1_004, 1_007])
        );
        assert_commits_reported(&core, table, versions[table], &[&next], "the lowest lane").await;
    }
    let leftovers = assert_finished(&core, HEAD, "the lowest lane").await;
    assert!(
        leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
        "{leftovers:?}"
    );
    let url = lake.url();
    let seal = common::derive::run::output_of(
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
    assert_nothing_left(&dir, &lake, &core, "sealed").await;
    drop(server);
}

/// How many creation races each creation scenario runs.
const CREATIONS: usize = 20;

/// Two runs that both find no table (design §4.2: "on any create error,
/// probe; if a table now exists, load and validate it"), started together
/// twenty times on an empty local output root with a lake of two days. Each
/// table is created once (one version 0, the only `metaData` and `protocol`
/// of its log), both runs exit 0, and the tables hold every row once.
///
/// Statistical: on a local disk, whether both really reached the creation
/// before either had made it cannot be seen from outside (a lost creation
/// leaves no trace; the bucket of
/// [`two_runs_that_find_no_table_on_s3_put_its_first_entry_once`] shows
/// it). The test counts the races in which both runs had printed their
/// `start` line before either table had a log, and the `start` steps one of
/// them lost (both planned to start the table: both had found it without
/// progress), which must happen once at least.
#[tokio::test]
async fn two_runs_that_find_no_table_create_each_table_once() {
    let dir = Scratch::new();
    let lake = new_lake(&dir, "lake", 1_005).await;
    let (mut together, mut lost_starts) = (0, 0);
    for race in 0..CREATIONS {
        let context = format!("race {race}");
        let core = dir.root(&format!("core-{race}"));
        let mut first = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        let second = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        let created = |table: &str| {
            core.table_dir(table)
                .join("_delta_log/00000000000000000000.json")
                .exists()
        };
        let mut both_started = false;
        first.until("a table", |first| {
            if TABLES.iter().any(|table| created(table)) {
                return true;
            }
            both_started |= !first.lines().is_empty() && !second.lines().is_empty();
            false
        });
        together += usize::from(both_started);
        let (first, second) = (first.wait(), second.wait());
        lost_starts += assert_created_once(&core, &first, &second, &context).await;
        for table in TABLES {
            assert!(
                stray_log_files(&core, table).is_empty(),
                "{context}: {table}"
            );
            let files = files_of(&core, table).await;
            assert!(
                files.orphans.is_empty() && files.staged.is_empty(),
                "{context}: {table}"
            );
        }
    }
    println!(
        "{CREATIONS} creation races on a local disk: in {together} both runs had started before \
         a table existed; {lost_starts} `start` steps lost"
    );
    assert!(lost_starts >= 1, "no race had both runs plan a `start`");
}

/// What both runs of a creation race must leave: both ended well, each
/// table's log begins with the one creation (version 0, the only `metaData`
/// and `protocol`), every commit is reported, nothing is rewound, and both
/// tables hold every row of the two-day lake. Returns the `start` steps the
/// runs lost.
async fn assert_created_once(core: &Root, first: &Ended, second: &Ended, context: &str) -> usize {
    let mut lost_starts = 0;
    for (ended, which) in [(first, "first"), (second, "second")] {
        for line in assert_ended_well(ended, &format!("{context}: the {which} run")) {
            lost_starts += usize::from(line["kind"] == "start");
        }
    }
    for table in TABLES {
        let log = log_actions(core, table).await;
        assert_eq!(log.keys().next(), Some(&0), "{context}: {table}");
        for (version, actions) in &log {
            let expected = usize::from(*version == 0);
            assert_eq!(
                actions_of(actions, "metaData").len(),
                expected,
                "{context}: {table} v{version}"
            );
            assert_eq!(
                actions_of(actions, "protocol").len(),
                expected,
                "{context}: {table} v{version}"
            );
        }
        let runs = [&first.run, &second.run];
        assert_commits_reported(core, table, None, &runs, context).await;
        assert_never_rewound(core, table, context).await;
        let read = DerivedTable::open(core, table).await;
        assert_eq!(read.property("fireparq.derive.table"), Some(table));
    }
    assert_derived(core, 1_005, context).await;
    lost_starts
}

/// [`two_runs_that_find_no_table_create_each_table_once`] on an output root
/// in the loopback bucket, where the creation is a conditional put of the
/// table's first log entry (`If-None-Match: *`) that the server logs: twenty
/// races, and in each one exactly one put of each table's version 0
/// succeeded; every other was refused with 412 (the run that lost the
/// creation, which then loads the table the other created). The test counts
/// those lost creations, the races that really were a run starting while
/// the other created the table, and requires one at least. No object is
/// left that the log does not name, and no log object is anything but a
/// commit or a checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn two_runs_that_find_no_table_on_s3_put_its_first_entry_once() {
    let dir = Scratch::new();
    let lake = new_lake(&dir, "lake", 1_005).await;
    let (server, bucket) = s3_server(&dir).await;
    let (mut lost_creations, mut lost_starts) = (0, 0);
    for race in 0..CREATIONS {
        let context = format!("race {race} on S3");
        let core = Root::s3(&bucket, &format!("core-{race}"));
        let first = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        let second = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        let (first, second) = (first.wait(), second.wait());
        lost_starts += assert_created_once(&core, &first, &second, &context).await;
        let log = server.log();
        for table in TABLES {
            let key = core.key(&format!("{table}/_delta_log/00000000000000000000.json"));
            let puts: Vec<&s3::Entry> = log
                .iter()
                .filter(|entry| entry.method == "PUT" && entry.key == key)
                .collect();
            for put in &puts {
                assert_eq!(
                    put.if_none_match.as_deref(),
                    Some("*"),
                    "{context}: {table}: {put:?}"
                );
                assert!([200, 412].contains(&put.status), "{context}: {put:?}");
            }
            let created = puts.iter().filter(|put| put.status == 200).count();
            assert_eq!(created, 1, "{context}: {table}: {puts:?}");
            lost_creations += puts.len() - created;
            let (named, _) = named_by_log(&core, table).await;
            let orphans: BTreeSet<String> = objects_of(&server, &core, table)
                .difference(&named)
                .cloned()
                .collect();
            assert!(orphans.is_empty(), "{context}: {table}: {orphans:?}");
            let base = core.key(&format!("{table}/_delta_log/"));
            for (key, _) in server.objects(&base) {
                assert!(is_log_entry(&key[base.len()..]), "{context}: {key}");
            }
        }
    }
    println!(
        "{CREATIONS} creation races on S3: {lost_creations} creations lost to the other run \
         (412), {lost_starts} `start` steps lost"
    );
    assert!(
        lost_creations >= 1,
        "no run started while the other created a table"
    );
    drop(server);
}

// ---------------------------------------------------------------------------
// A run killed

/// The moments of a run of `lines` lines to kill it at: after each number
/// of lines from 0 to all of them, and when it has written 1, 3 or 6 data
/// files or 2 or 5 commits (likely inside a step: its files written, its
/// commit not sent; or the commit landed and its line not printed yet).
fn moments(lines: usize) -> Vec<Moment> {
    let mut moments: Vec<Moment> = (0..=lines).map(Moment::Lines).collect();
    moments.extend([1, 3, 6].map(Moment::DataFiles));
    moments.extend([2, 5].map(Moment::Commits));
    moments
}

/// `kill -9` of a run at any moment (design §10, "Crash before the commit
/// PUT" and "Crash after the PUT"; §12, "kill -9 then a clean run with no
/// operator step"): a run from no table and a run from a table inside day
/// 3, each killed at every one of [`moments`], then a run with the same
/// settings and no operator step. It is clean (no conflict, no failure),
/// the tables hold every row once in order, and a third run has nothing to
/// do.
///
/// A kill between a step's files and its commit leaves those files on
/// disk, named by no commit: the orphans. They are files the killed run
/// wrote (on disk when it died), never one the log names, and exactly what
/// the full VACUUM listing of delta-rs shows beside the replaced files
/// (design §5: "orphans are reclaimed by the weekly full VACUUM"). A kill
/// inside a local `put` leaves its staging file ([`staged_name`]): a data
/// file cut short, or a commit's entry beside the `_delta_log` entry it was
/// linked to (or not yet). Such a file must be the killed run's, a staged
/// commit's version must be in the log after the next run, and no later run
/// adds one. No run and no VACUUM ever deletes it (reported; an output root
/// on S3 has no staging file). The test reports how many of each every
/// moment left.
#[tokio::test]
async fn a_run_killed_at_any_moment_is_finished_by_the_next_run() {
    let dir = Scratch::new();
    let (small, lake) = lakes(&dir).await;
    let seed = seed(&dir, &small).await;
    let mut report = Vec::new();
    let (mut kills, mut orphans, mut staged) = (0, 0, 0);
    for seeded in [false, true] {
        let seed = seeded.then_some(&seed);
        let name = if seeded {
            "from-day-3"
        } else {
            "from-no-table"
        };
        let lines = lines_of_a_whole_run(&dir, &lake, seed, &format!("whole-{name}")).await;
        for (at, moment) in moments(lines).into_iter().enumerate() {
            let context = format!("{name}, killed at {moment:?}");
            let core = output(&dir, &format!("killed-{name}-{at}"), seed);
            let before = written(&core);
            let mut run = spawn(dir.path(), &lake, &core, &BUSY, &[]);
            run.until_moment(moment, &core, before);
            let killed = run.kill();
            if killed.run.of("done").is_empty() {
                // Killed in the middle of the run.
                assert_eq!(killed.status.signal(), Some(9), "{context}: {killed:?}");
                kills += 1;
            } else {
                // It had printed its last line: killed before its exit, or
                // it had ended.
                assert_clean_lines(&killed.run, &context);
            }
            let left: BTreeSet<String> = TABLES
                .iter()
                .flat_map(|table| {
                    files_on_disk(&core, table)
                        .into_iter()
                        .map(move |file| format!("{table}/{file}"))
                })
                .collect();
            let at_death = strays_of(&core);
            let next = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
            assert_clean(&next, &context);
            let leftovers = assert_finished(&core, HEAD, &context).await;
            // Every orphan is a file the killed run wrote and never
            // committed: the clean run after it leaves none.
            for orphan in &leftovers.orphans {
                assert!(left.contains(orphan), "{context}: {orphan}");
            }
            assert_strays_of_a_death(&core, &leftovers.stray, &at_death, &context);
            orphans += leftovers.orphans.len();
            staged += leftovers.stray.len();
            assert_nothing_left(&dir, &lake, &core, &context).await;
            assert_eq!(
                strays_of(&core),
                leftovers.stray.iter().cloned().collect(),
                "{context}: the third run"
            );
            report.push(format!(
                "{name} {moment:?}: {} orphans, {} staging files",
                leftovers.orphans.len(),
                leftovers.stray.len()
            ));
        }
    }
    println!(
        "{kills} kills in the middle of a run, {orphans} orphans and {staged} staging files in \
         all:\n{}",
        report.join("\n")
    );
    assert!(kills >= 15, "{kills} runs were killed before they ended");
}

/// `SIGTERM`, what a Kubernetes pod deletion sends first. `fireparq derive`
/// installs no handler for it (only `fireparq build` does), so the default
/// action ends the process where it is, as `SIGKILL` would: no `done` line,
/// exit by signal 15, nothing on stderr, no grace period used. That is safe
/// in the middle of a commit: a commit is one conditional put of the next
/// log entry (a local one is a no-clobber link of a fully written file), so
/// it is in the log whole or not at all, and the next run repairs the rest
/// with no operator step, exactly as after `kill -9` (a staging file the
/// signal left included).
#[tokio::test]
async fn sigterm_ends_a_run_where_it_is_and_the_next_run_repairs_it() {
    let dir = Scratch::new();
    let (small, lake) = lakes(&dir).await;
    let seed = seed(&dir, &small).await;
    let moments = [
        Moment::Lines(1),
        Moment::Lines(4),
        Moment::Lines(9),
        Moment::DataFiles(2),
        Moment::Commits(1),
        Moment::Commits(4),
    ];
    let mut terminated = 0;
    for (at, moment) in moments.into_iter().enumerate() {
        let seed = (at % 2 == 1).then_some(&seed);
        let context = format!(
            "SIGTERM at {moment:?}, {}",
            if seed.is_some() {
                "from day 3"
            } else {
                "from no table"
            }
        );
        let core = output(&dir, &format!("core-{at}"), seed);
        let before = written(&core);
        let mut run = spawn(dir.path(), &lake, &core, &BUSY, &[]);
        assert!(run.until_moment(moment, &core, before), "{context}");
        send(run.pid(), "TERM");
        let ended = run.wait();
        if ended.run.of("done").is_empty() {
            // Ended where it was by the default action of the signal: no
            // exit code, no line after the signal, nothing on stderr.
            assert_eq!(ended.status.signal(), Some(15), "{context}: {ended:?}");
            assert_eq!(ended.status.code(), None, "{context}");
            assert_eq!(ended.run.stderr.trim(), "", "{context}: {ended:?}");
            terminated += 1;
        } else {
            assert_clean_lines(&ended.run, &context);
        }
        let at_death = strays_of(&core);
        let next = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
        assert_clean(&next, &context);
        let leftovers = assert_finished(&core, HEAD, &context).await;
        assert_strays_of_a_death(&core, &leftovers.stray, &at_death, &context);
        println!(
            "{context}: {} orphans, {} staging files",
            leftovers.orphans.len(),
            leftovers.stray.len()
        );
    }
    assert!(terminated >= 4, "{terminated} runs ended by SIGTERM");
}

// ---------------------------------------------------------------------------
// A root that fails

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// An output root the run may not write: exit 1, each table `failed` with
/// the cause, nothing created; once it is writable, the next run derives
/// everything. Then a table whose log may not be written while a run goes
/// on: the step's files are written, its commit is refused (an outcome the
/// run cannot know: design §5, "absent → the table fails for this run; its
/// files are NOT deleted"), a `date_error` names the cause, the other table
/// is derived to the end, and the next run, with the log writable again,
/// goes on from what is there. The files of the refused commit stay as
/// orphans of the full VACUUM.
#[tokio::test]
async fn a_read_only_output_root_fails_the_run_and_the_next_run_goes_on() {
    let dir = Scratch::new();
    let (small, lake) = lakes(&dir).await;

    let core = dir.core();
    std::fs::create_dir_all(core.dir()).unwrap();
    set_mode(core.dir(), 0o555);
    let run = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
    set_mode(core.dir(), 0o755);
    assert_eq!(run.status, Some(1), "{run:?}");
    assert!(run.of("date").is_empty(), "{run:?}");
    for table in TABLES {
        let line = run.table(table);
        assert_eq!(line["state"], "failed", "{line}");
        let reason = line["reason"].as_str().unwrap();
        let path = core.table_dir(table).join("_delta_log");
        assert!(
            reason.starts_with(&format!("the output's `{table}` table: creating it failed"))
                && reason.contains(path.to_str().unwrap())
                && reason.contains("Permission denied"),
            "{line}"
        );
    }
    assert_eq!(run.done()["failed"], json!(TABLES), "{run:?}");
    assert_eq!(
        std::fs::read_dir(core.dir()).unwrap().count(),
        0,
        "nothing was created"
    );
    let next = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
    assert_clean(&next, "writable again");
    assert_finished(&core, HEAD, "writable again").await;

    let core = output(&dir, "core-log", Some(&seed(&dir, &small).await));
    let log = core.table_dir(ERC20).join("_delta_log");
    let before = files_on_disk(&core, ERC20);
    let version = DerivedTable::open(&core, ERC20).await.version;
    set_mode(&log, 0o555);
    let run = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
    set_mode(&log, 0o755);
    assert_eq!(run.status, Some(1), "{run:?}");
    let errors = run.of("date_error");
    assert_eq!(errors.len(), 1, "{run:?}");
    let error = errors[0];
    assert_eq!(
        (&error["table"], &error["kind"], &error["date"]),
        (&json!(ERC20), &json!("append"), &json!(day(3))),
        "{error}"
    );
    let text = error["error"].as_str().unwrap();
    assert!(
        text.starts_with(&format!("the commit of version {} failed", version + 1))
            && text.contains(log.to_str().unwrap())
            && text.contains("Permission denied")
            && text.ends_with(
                "whether it landed is unknown. The table fails for this run, its files are \
                 kept, and the next run reads the log"
            ),
        "{error}"
    );
    assert!(run.dates(ERC20).is_empty(), "{run:?}");
    // The table stands where it was: its head inside day 3.
    let line = run.table(ERC20);
    assert_eq!(
        (&line["state"], &line["reason"], &line["head"]),
        (&json!("failed"), &error["error"], &json!(SEED)),
        "{line}"
    );
    assert_eq!(DerivedTable::open(&core, ERC20).await.version, version);
    assert_eq!(run.table(NATIVE)["state"], "ok", "{run:?}");
    assert_eq!(run.done()["failed"], json!([ERC20]), "{run:?}");
    let kept: BTreeSet<String> = files_on_disk(&core, ERC20)
        .difference(&before)
        .cloned()
        .collect();
    assert!(!kept.is_empty(), "the refused step's files are kept");
    let next = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
    assert_clean(&next, "the log writable again");
    let leftovers = assert_finished(&core, HEAD, "the log writable again").await;
    assert!(leftovers.stray.is_empty(), "{leftovers:?}");
    let orphans: BTreeSet<String> = leftovers.orphans.iter().cloned().collect();
    let expected: BTreeSet<String> = kept.iter().map(|file| format!("{ERC20}/{file}")).collect();
    assert_eq!(
        orphans, expected,
        "the orphans are the refused step's files"
    );
    println!("orphans of the refused commit: {orphans:?}");
}

/// A source that disappears while a run reads it (its directory moved away
/// between two backfill dates; the run is held while it is moved): the run
/// exits 1 and each table's backfill is blocked at the date it could not
/// read, with a `date_error` that names the source's `blocks` table, the
/// missing file and that it is gone with the table's log (rule 11: the run
/// refreshed the tables and read the date again first, `reads` would be 2,
/// and the log tells a source moved away from a VACUUM). Nothing it committed
/// needs an operator: its heads stand, and once the source is back the next
/// run goes on from the log and derives every row once.
#[tokio::test]
async fn a_source_that_disappears_mid_run_fails_it_and_the_next_run_goes_on() {
    let dir = Scratch::new();
    let lake = new_lake(&dir, "lake", HEAD).await;
    let core = dir.core();
    let mut run = spawn(dir.path(), &lake, &core, &ONE_DATE, &[]);
    let reached = run.until_line("a backfill commit", |line| {
        line["event"] == "date" && line["kind"] == "backfill"
    });
    assert!(reached);
    run.hold("the run");
    let away = dir.path().join("lake-away");
    std::fs::rename(lake.dir(), &away).unwrap();
    run.release();
    let ended = run.wait();
    std::fs::rename(&away, lake.dir()).unwrap();
    assert_eq!(ended.status.code(), Some(1), "{ended:?}");
    let done = ended.run.done();
    assert_eq!(done["failed"], json!(TABLES), "{done}");
    let errors = ended.run.of("date_error");
    assert_eq!(errors.len(), 2, "{ended:?}");
    for table in TABLES {
        let line = ended.run.table(table);
        assert_eq!(line["state"], "failed", "{line}");
        let error = errors
            .iter()
            .find(|error| error["table"] == table)
            .unwrap_or_else(|| panic!("no date_error of {table}: {ended:?}"));
        assert_eq!(error["kind"], "backfill", "{error}");
        let text = error["error"].as_str().unwrap();
        assert!(
            text.starts_with("the source's `blocks` file `date=")
                && text.contains(&format!("date={}/", error["date"].as_str().unwrap()))
                && text.contains(".parquet` is gone")
                // The log is gone too: not a compaction and a VACUUM.
                && text.contains(
                    ".parquet` is gone, and so is the table's Delta log: the source was \
                     deleted or moved after this run read it."
                ),
            "{error}"
        );
        // The backfill stops at that date; the head stands.
        assert_eq!(
            line["backfill_blocked"],
            json!({"date": error["date"], "reason": error["error"]}),
            "{line}"
        );
        assert_eq!(
            line["reason"],
            json!(format!(
                "the backfill is blocked at {}: {text}",
                error["date"].as_str().unwrap()
            )),
            "{line}"
        );
        assert_eq!(line["head"], HEAD, "{line}");
        // Every date it committed holds the oracle's rows.
        let read = DerivedTable::open(&core, table).await;
        let low = read.progress.low_date().unwrap();
        let oracle = Oracle::new(&chain().blocks(FIRST..=HEAD));
        for date in read.dates() {
            assert!(date >= low, "{table}: {date} below {low}");
            assert_rows(
                &read.rows_of(&date).await,
                &oracle.rows_of_date(table, &date, HEAD),
                &format!("{table} {date}"),
            );
        }
    }
    let next = derive_core(dir.path(), &lake, &core, &BUSY, &[]).await;
    assert_clean(&next, "the source back");
    let leftovers = assert_finished(&core, HEAD, "the source back").await;
    assert!(
        leftovers.orphans.is_empty() && leftovers.stray.is_empty(),
        "{leftovers:?}"
    );
}
