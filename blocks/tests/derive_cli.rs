//! `fireparq derive core`, the real binary with a cleared environment, on a
//! small lake on disk (`fireparq_derive::testing`): what it prints and how it
//! exits, a configuration error before anything is touched, a table that is
//! not derive's, `fireparq maintenance` on the derived root (it vacuums and
//! checkpoints and never compacts), a low date the lake later starts lower
//! than it was derived from (its `refill` left pending by `--max-dates 0`,
//! then done), and a run that dies at each of its durable steps (a
//! refill's included) and is finished by the next one with no operator
//! step, no duplicate row and no missing one. And `fireparq derive
//! protocols`, the other job: its tables created in a root of its own, those
//! whose events the lake holds derived, the others left empty.
//!
//! The rounds, the planner, the commit function and the source contract are
//! tested at the library (`derive/`). Here the process is real, because a
//! crash cannot be shown inside one: a debug build aborts where
//! `FIREPARQ_DEBUG_FAULT` says (`derive/src/fault.rs`).
//!
//! After every scenario each derived table is read the way a reader would,
//! through delta-rs and the Parquet files its log names, and compared row
//! for row with what the rules derive in memory from the same chain
//! (`common::derive::small::SmallLake`, shared with the other derive tests).

mod common;
#[path = "derive_cli/lanes.rs"]
mod lanes;

use std::collections::BTreeSet;
use std::net::{TcpListener, TcpStream};
use std::process::Command;

use chrono::NaiveDate;
use common::derive::small::{small_day, SmallLake, SMALL_FIRST};
use common::derive::{derive_job, DerivedTable, Root, Run};
use deltalake_core::arrow::array::RecordBatch;
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use firehose_parquet::delta::store::DeltaStore;
use fireparq_derive::table::Output;
use fireparq_derive::tables::protocols::{uniswap_v2, uniswap_v3};
use fireparq_derive::tables::testing::{canonical, logs};
use fireparq_derive::tables::{self, erc20_transfers, native_transfers, TableSpec};
use fireparq_derive::testing::{extended_blocks, lookup, ChainRows, Lake};
use serde_json::{json, Value};

const ERC20: TableSpec = erc20_transfers::SPEC;
const NATIVE: TableSpec = native_transfers::SPEC;

/// The chain's first block: day 1 holds blocks 100 to 119, day 2 blocks 120
/// to 139, and so on (`SMALL_DAY` blocks a day).
const FIRST: i64 = SMALL_FIRST;

/// Day `n` of the chain, from 1.
fn d(n: u64) -> NaiveDate {
    small_day(n)
}

/// The run of the manual smoke test, kept: two runs of the real binary on a
/// lake of three closed days and an open one.
#[tokio::test]
async fn derive_core_derives_a_lake_and_a_second_run_commits_nothing() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 165).await;

    let first = roots.derive(&[], &[]).await;
    println!("first run:\n{}", first.stdout);
    first.assert_ok();
    assert_eq!(first.stderr, "", "nothing but JSON lines is printed");
    let start = &first.lines[0];
    assert_eq!(start["event"], "start", "{first:?}");
    assert_eq!(start["source"], json!(roots.lake().to_str().unwrap()));
    assert_eq!(start["output"], json!(roots.core().to_str().unwrap()));
    assert_eq!(
        start["tables"],
        json!(["erc20_transfers", "native_transfers"])
    );
    assert_eq!(start.get("debug_faults"), None, "{start}");
    for table in [&ERC20, &NATIVE] {
        let expected: Vec<(String, String)> = [
            ("start", 4),
            ("backfill", 3),
            ("backfill", 2),
            ("backfill", 1),
        ]
        .iter()
        .map(|(kind, day)| ((*kind).to_owned(), d(*day).to_string()))
        .collect();
        assert_eq!(first.steps(table), expected, "{first:?}");
        let line = first.table(table);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(
            (
                &line["head"],
                &line["low"],
                &line["first"],
                &line["refill_pending"]
            ),
            (
                &json!(165),
                &json!("2026-09-20"),
                &json!(FIRST),
                &json!(false)
            ),
            "{line}"
        );
        assert_eq!(line["lag_blocks"], 0, "{line}");
        roots.assert_derived(table, 165, 1).await;
    }
    let done = first.lines.last().unwrap();
    assert_eq!(done["failed"], json!([]), "{done}");
    assert_eq!(done["budget_exhausted"], false, "{done}");

    let second = roots.derive(&[], &[]).await;
    println!("second run:\n{}", second.stdout);
    second.assert_ok();
    assert!(second.of("date").is_empty(), "{second:?}");
    assert_eq!(second.lines.len(), 4, "start, two tables, done: {second:?}");
    for table in [&ERC20, &NATIVE] {
        assert_eq!(second.table(table)["dates_committed"], 0);
        roots.assert_derived(table, 165, 1).await;
    }
}

#[tokio::test]
async fn a_configuration_error_is_one_line_and_exit_2_before_anything_is_touched() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 105).await;
    let (lake, core) = (roots.lake(), roots.core());
    let inside = lake.join("core");
    let refused = [
        // The output root inside the source root.
        vec![
            "--source",
            lake.to_str().unwrap(),
            "--output",
            inside.to_str().unwrap(),
        ],
        // A relative root.
        vec!["--source", "lake", "--output", core.to_str().unwrap()],
        // No output root at all.
        vec!["--source", lake.to_str().unwrap()],
    ];
    for args in &refused {
        let run = roots.derive_with(args, &[]).await;
        assert_eq!(run.status, Some(2), "{run:?}");
        assert_eq!(run.lines.len(), 1, "{run:?}");
        assert_eq!(run.lines[0]["event"], "config_error", "{run:?}");
    }
    let unknown = roots
        .derive(&["--tables", "erc20_transfers,blocks"], &[])
        .await;
    assert_eq!(unknown.status, Some(2), "{unknown:?}");
    assert!(
        unknown.lines[0]["message"]
            .as_str()
            .unwrap()
            .contains("names no table of `fireparq derive core`: blocks"),
        "{unknown:?}"
    );
    // A debug variable that names nothing is refused the same way; a release
    // build never reads it.
    if cfg!(debug_assertions) {
        let fault = [("FIREPARQ_DEBUG_FAULT", "crash-somewhere:erc20_transfers")];
        let run = roots.derive(&[], &fault).await;
        assert_eq!(run.status, Some(2), "{run:?}");
        assert_eq!(run.lines[0]["event"], "config_error", "{run:?}");
    }
    assert!(
        !roots.core().exists() && !inside.exists(),
        "nothing was created"
    );
}

/// An S3 endpoint nobody may talk to: a loopback listener that never
/// answers, and counts the connections made to it.
struct Endpoint {
    listener: TcpListener,
}

impl Endpoint {
    fn listen() -> Self {
        Self {
            listener: TcpListener::bind("127.0.0.1:0").unwrap(),
        }
    }

    fn url(&self) -> String {
        format!(
            "https://127.0.0.1:{}",
            self.listener.local_addr().unwrap().port()
        )
    }

    /// The connections made since the last call, closed or not: it makes one
    /// of its own and accepts up to it, since the listener hands them out in
    /// the order they arrived.
    fn connections(&self) -> usize {
        let marker = TcpStream::connect(self.listener.local_addr().unwrap()).unwrap();
        let marker = marker.local_addr().unwrap();
        let mut others = 0;
        loop {
            let (_, peer) = self.listener.accept().unwrap();
            if peer == marker {
                return others;
            }
            others += 1;
        }
    }
}

/// The line break that ends a Secret made from a file, in a root or in a
/// credential: object_store would panic building the request (exit 101,
/// after the `start` line) or sign and send it. The binary exits 2 with one
/// `config_error` line that names the setting, before the `start` line,
/// with nothing requested and no credential printed.
#[tokio::test]
async fn a_line_break_in_a_root_or_a_credential_is_refused_before_any_request() {
    const KEY: &str = "AKIADERIVECLITESTKEY";
    const SECRET: &str = "derive-cli-test-secret-access-key";
    const TOKEN: &str = "derive-cli-test-session-token";
    let roots = SmallLake::new();
    let endpoint = Endpoint::listen();
    // The fixture counts a connection even when it was closed before it was
    // accepted, as a process that exits closes its own.
    drop(TcpStream::connect(endpoint.listener.local_addr().unwrap()).unwrap());
    assert_eq!(endpoint.connections(), 1);
    assert_eq!(endpoint.connections(), 0);

    let url = endpoint.url();
    let directory = roots.root.join("never-created");
    let local = directory.to_str().unwrap().to_owned();
    let keys = |spoiled: &str| -> Vec<(String, String)> {
        [
            ("AWS_ACCESS_KEY_ID", KEY),
            ("AWS_SECRET_ACCESS_KEY", SECRET),
            ("AWS_SESSION_TOKEN", TOKEN),
            ("AWS_REGION", "us-east-1"),
        ]
        .into_iter()
        .map(|(name, value)| {
            let value = if name == spoiled {
                format!("{value}\n")
            } else {
                value.to_owned()
            };
            (name.to_owned(), value)
        })
        .collect()
    };
    let roots_env = |source: &str, output: &str| -> Vec<(String, String)> {
        vec![
            ("DERIVE_SOURCE".to_owned(), source.to_owned()),
            ("DERIVE_OUTPUT".to_owned(), output.to_owned()),
            ("AWS_ENDPOINT_URL_S3".to_owned(), url.clone()),
        ]
    };
    let mut cases: Vec<(String, Vec<(String, String)>)> = vec![
        // A source read unsigned beside a local output.
        (
            "--source or DERIVE_SOURCE is \"s3://eth\\n\", which holds the control character \
             '\\n'"
                .to_owned(),
            roots_env("s3://eth\n", &local),
        ),
        (
            "--output or DERIVE_OUTPUT is \"s3://eth-core\\n\", which holds the control \
             character '\\n'"
                .to_owned(),
            [roots_env("s3://eth", "s3://eth-core\n"), keys("")].concat(),
        ),
        // The bucket is what fails, and is named: not the prefix.
        (
            "--source or DERIVE_SOURCE: the bucket \"eth lake\" holds ' ': a bucket's name is"
                .to_owned(),
            roots_env("s3://eth lake", &local),
        ),
    ];
    for name in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
    ] {
        cases.push((
            format!("{name} holds whitespace or a control character"),
            [roots_env("s3://eth", "s3://eth-core"), keys(name)].concat(),
        ));
    }

    for (message, env) in &cases {
        let env: Vec<(&str, &str)> = env
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let run = roots.derive_with(&[], &env).await;
        assert_eq!(run.status, Some(2), "{message}: {run:?}");
        assert_eq!(run.stderr, "", "no panic: {run:?}");
        assert_eq!(run.lines.len(), 1, "one line, no `start`: {run:?}");
        let line = &run.lines[0];
        assert_eq!(line["event"], "config_error", "{run:?}");
        let text = line["message"].as_str().unwrap();
        assert!(text.starts_with(message.as_str()), "{message}\n{text}");
        for secret in [KEY, SECRET, TOKEN] {
            assert!(
                !run.stdout.contains(secret) && !run.stderr.contains(secret),
                "{run:?}"
            );
        }
        assert_eq!(endpoint.connections(), 0, "nothing requested: {run:?}");
        assert!(!directory.exists(), "nothing created: {run:?}");
    }
}

/// A table at the output root that `fireparq build` wrote is never written:
/// the output root was pointed at a lake.
#[tokio::test]
async fn a_table_of_build_at_the_output_root_is_refused_and_the_other_table_is_derived() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 165).await;
    // A table with `fireparq.descriptor`, where `erc20_transfers` would go.
    Lake::new(&roots.core())
        .create(ERC20.name, &extended_blocks(1..=1))
        .await;

    let run = roots.derive(&[], &[]).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let refused = run.of("refused");
    assert_eq!(refused.len(), 1, "{run:?}");
    assert_eq!(
        (&refused[0]["table"], &refused[0]["reason"]),
        (&json!("erc20_transfers"), &json!("descriptor"))
    );
    assert_eq!(run.table(&ERC20)["state"], "refused");
    assert!(run.steps(&ERC20).is_empty(), "{run:?}");
    assert_eq!(run.table(&NATIVE)["state"], "ok");
    roots.assert_derived(&NATIVE, 165, 1).await;
    let done = run.lines.last().unwrap();
    assert_eq!(done["refused"], json!(["erc20_transfers"]), "{done}");
}

/// The two jobs on one root (design §9): `fireparq maintenance` vacuums and
/// checkpoints a derived table and never compacts it, whatever it is told,
/// and `fireparq derive` goes on from the log maintenance left.
#[tokio::test]
async fn maintenance_on_a_derived_root_vacuums_and_checkpoints_and_never_compacts() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 145).await;
    roots.derive(&["--max-dates", "0"], &[]).await.assert_ok();
    // Day 3 closes: its two pieces are replaced by one file, and stay on
    // disk beside it until a VACUUM.
    roots.flush(146, 165).await;
    let run = roots.derive(&[], &[]).await;
    run.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert!(run
            .steps(table)
            .contains(&("seal".to_owned(), d(3).to_string())));
        assert_eq!(roots.files_on_disk(table, d(3)), 3, "{}", table.name);
    }
    // A tombstone expires when it is older than the retention (0 h below).
    std::thread::sleep(std::time::Duration::from_millis(20));

    // A run that compacts every date of every table it is given.
    let everything = [
        ("OPTIMIZE", "1"),
        ("OPTIMIZE_DATES", "all"),
        ("VACUUM_RETENTION_HOURS", "0"),
    ];
    let job = roots.maintenance(&everything).await;
    let (status, lines) = (Some(job.status), &job.lines);
    assert_eq!(status, Some(0), "{lines:?}");
    let tables: Vec<&Value> = lines
        .iter()
        .filter(|line| line["event"] == "table")
        .collect();
    assert_eq!(tables.len(), 2, "{lines:?}");
    for line in tables {
        assert_eq!(
            line["optimize_skipped"],
            "the table property fireparq.maintenance.optimize is false: only the table's own \
             writer adds or removes its data files",
            "{line}"
        );
        assert_eq!(line["dates_to_compact"], json!([]), "{line}");
        assert_eq!(line["compacted"], json!([]), "{line}");
        assert_eq!(line["errors"], json!([]), "{line}");
        // The two pieces the seal replaced are deleted, and the table is
        // checkpointed at the version the VACUUM left.
        assert_eq!(line["vacuum"]["files_deleted"], 2, "{line}");
        assert_eq!(line["checkpoint_version"], line["version_after"], "{line}");
    }
    for table in [&ERC20, &NATIVE] {
        assert_eq!(roots.files_on_disk(table, d(3)), 1, "{}", table.name);
        // Read through the checkpoint: the progress records, the files and
        // their rows are what derive left, and every file kept its tags.
        roots.assert_derived(table, 165, 1).await;
        let output = Output::new(DeltaStore::local(&roots.core()).unwrap(), None);
        let opened = output.open(table).await.unwrap().unwrap();
        let files = opened.files().unwrap();
        for day in files.dates() {
            for file in files.of(day) {
                assert!(file.kind.is_some(), "{file:?}");
                assert_eq!(file.decoder_version, Some(table.decoder_version));
            }
        }
    }

    // Derive commits on top of the VACUUM's two commits and the checkpoint.
    roots.flush(166, 170).await;
    let run = roots.derive(&[], &[]).await;
    run.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(run.steps(table), [("append".to_owned(), d(4).to_string())]);
        roots.assert_derived(table, 170, 1).await;
    }

    // With its default settings the job finds no `blocks` table at a derived
    // root, so no date is closed; with OPTIMIZE=0, the setting for such a
    // root, it does not look for one. Either way nothing is compacted.
    for settings in [&[][..], &[("OPTIMIZE", "0")][..]] {
        let job = roots.maintenance(settings).await;
        let (status, lines) = (Some(job.status), &job.lines);
        assert_eq!(status, Some(0), "{lines:?}");
        for line in lines.iter().filter(|line| line["event"] == "table") {
            assert_eq!(line["compacted"], json!([]), "{line}");
            assert!(line["optimize_skipped"].is_string(), "{line}");
        }
        roots.assert_derived(&ERC20, 170, 1).await;
        roots.assert_derived(&NATIVE, 170, 1).await;
    }
}

/// A lake that starts at block 130, inside day 2, derived whole (day 2, the
/// low date, from block 130: its `first` record), then grown below its first
/// block by blocks 100 to 129, as when the lower lane of an unsealed
/// parallel backfill lands last: day 2 now starts at block 120, below the
/// tables' `first` record, and day 1 is new.
async fn grown_below() -> SmallLake {
    let roots = SmallLake::new();
    roots.flush(130, 165).await;
    let run = roots.derive(&[], &[]).await;
    run.assert_ok();
    let day = |n: u64| d(n).to_string();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            run.steps(table),
            [
                ("start".to_owned(), day(4)),
                ("backfill".to_owned(), day(3)),
                ("backfill".to_owned(), day(2)),
            ],
            "{run:?}"
        );
        assert_eq!(
            run.date_line(table, "backfill", &day(2))["blocks"],
            json!([130, 139])
        );
        roots.assert_derived_at(table, 165, d(2), 130).await;
    }
    roots.flush(FIRST, 129).await;
    roots
}

/// A refill (design §5, review finding F1) counts against `--max-dates` like
/// a backfill date: with `--max-dates 0` the run follows the head only,
/// exits 0 and says on the `table` line that the refill is pending, and the
/// table stays as it was. The next run derives day 2 again from block 120,
/// replacing its files, then backfills day 1 below it.
#[tokio::test]
async fn a_refill_is_left_pending_by_max_dates_0_and_done_by_the_next_run() {
    let roots = grown_below().await;
    let day = |n: u64| d(n).to_string();
    let run = roots.derive(&["--max-dates", "0"], &[]).await;
    run.assert_ok();
    assert!(run.of("date").is_empty(), "{run:?}");
    for table in [&ERC20, &NATIVE] {
        let line = run.table(table);
        assert_eq!(
            (
                &line["state"],
                &line["low"],
                &line["first"],
                &line["refill_pending"],
                &line["backfill_remaining_dates"]
            ),
            (
                &json!("ok"),
                &json!(day(2)),
                &json!(130),
                &json!(true),
                &json!(1)
            ),
            "{line}"
        );
        roots.assert_derived_at(table, 165, d(2), 130).await;
    }

    let run = roots.derive(&[], &[]).await;
    run.assert_ok();
    for table in [&ERC20, &NATIVE] {
        assert_eq!(
            run.steps(table),
            [
                ("refill".to_owned(), day(2)),
                ("backfill".to_owned(), day(1))
            ],
            "{run:?}"
        );
        let refill = run.date_line(table, "refill", &day(2));
        assert_eq!(refill["blocks"], json!([120, 139]), "{refill}");
        assert_eq!(refill["data_change"], true, "{refill}");
        assert!(refill["files_removed"].as_u64().unwrap() > 0, "{refill}");
        let line = run.table(table);
        assert_eq!(
            (
                &line["low"],
                &line["first"],
                &line["refill_pending"],
                &line["backfill_remaining_dates"]
            ),
            (&json!(day(1)), &json!(FIRST), &json!(false), &json!(0)),
            "{line}"
        );
        roots.assert_derived(table, 165, 1).await;
    }
    let again = roots.derive(&[], &[]).await;
    again.assert_ok();
    assert!(again.of("date").is_empty(), "{again:?}");
}

/// The points the scenario below reaches, with the step that reaches each:
/// every point a run has but a refill's ([`REFILL_POINTS`]).
#[cfg(debug_assertions)]
const POINTS: [&str; 12] = [
    "crash-after-files-start",
    "crash-after-commit-start",
    "crash-after-files-append",
    "crash-after-commit-append",
    "crash-after-files-whole",
    "crash-after-commit-whole",
    "crash-before-seal",
    "crash-after-files-seal",
    "crash-after-commit-seal",
    "crash-after-files-backfill",
    "crash-between-backfill",
    "crash-after-commit-backfill",
];

/// The design's failure matrix, the rows about a process that dies: before
/// a commit (its files are orphans and the step is done again), after one
/// (the next run reads the new state), between the append that closes a
/// date and the date's seal, and between two backfill dates of one batch.
///
/// One scenario reaches every step. A first run starts the tables inside
/// day 3. The source then goes on to day 5, so the second run appends the
/// tail of day 3, derives day 4 and day 5 whole, seals day 3 and backfills
/// days 2 and 1 as one batch. The process is made to die at one point of one
/// table, and the run after it, with no fault and no operator step, must
/// leave both tables exactly as a run that never died.
#[cfg(debug_assertions)]
#[tokio::test]
async fn a_run_that_dies_at_any_durable_step_is_finished_by_the_next_run() {
    for (at, point) in POINTS.iter().enumerate() {
        // Each table takes its turn at being the one the run dies in.
        let table = if at % 2 == 0 { &ERC20 } else { &NATIVE };
        let fault = format!("{point}:{}", table.name);
        let env = [("FIREPARQ_DEBUG_FAULT", fault.as_str())];
        let died = |run: &Run| {
            assert!(
                run.status.is_none_or(|status| status != 0),
                "{fault}: {run:?}"
            );
            let aborted = format!("FIREPARQ_DEBUG_FAULT: aborting at {fault}");
            assert!(run.stderr.contains(&aborted), "{fault}: {run:?}");
            assert!(run.of("done").is_empty(), "{fault}: {run:?}");
        };
        let roots = SmallLake::new();
        roots.flush(FIRST, 145).await;
        let in_first_run = point.ends_with("-start");

        // The first run: the head only, so the backfill is the second's.
        if in_first_run {
            let run = roots.derive(&["--max-dates", "0"], &env).await;
            died(&run);
            assert_eq!(run.lines[0]["debug_faults"]["crash"], json!(fault));
        }
        roots.derive(&["--max-dates", "0"], &[]).await.assert_ok();
        roots.assert_derived(&ERC20, 145, 3).await;
        roots.assert_derived(&NATIVE, 145, 3).await;

        // The second run, after the source went on.
        roots.flush(146, 185).await;
        if !in_first_run {
            died(&roots.derive(&[], &env).await);
        }
        let finished = roots.derive(&[], &[]).await;
        finished.assert_ok();
        assert_eq!(finished.status, Some(0), "{fault}: {finished:?}");
        for event in ["inconsistency", "conflict", "date_error", "refused"] {
            assert!(finished.of(event).is_empty(), "{fault}: {finished:?}");
        }
        // A seal after a crash is still a pure rewrite.
        for line in finished.of("date") {
            if line["kind"] == "seal" {
                assert_eq!(line["data_change"], false, "{fault}: {line}");
                assert_eq!(line["rows"], line["rows_removed"], "{fault}: {line}");
            }
        }
        for table in [&ERC20, &NATIVE] {
            assert_eq!(finished.table(table)["state"], "ok", "{fault}");
            roots.assert_derived(table, 185, 1).await;
        }
        // And nothing is left to do.
        let again = roots.derive(&[], &[]).await;
        again.assert_ok();
        assert!(again.of("date").is_empty(), "{fault}: {again:?}");
    }
}

/// A fault names one table: a run that dies in one table's step has already
/// committed what came before it, in that table and in the other.
#[cfg(debug_assertions)]
#[tokio::test]
async fn a_crash_point_fires_in_its_own_table_and_step_only() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 165).await;
    // Both heads come before any backfill: the run dies in the second
    // table's first backfill commit, with the first table's batch committed.
    let env = [(
        "FIREPARQ_DEBUG_FAULT",
        "crash-after-commit-backfill:native_transfers",
    )];
    let run = roots.derive(&[], &env).await;
    assert!(run.status.is_none_or(|status| status != 0), "{run:?}");
    let day = |n: u64| d(n).to_string();
    assert_eq!(
        run.steps(&ERC20),
        [
            ("start".to_owned(), day(4)),
            ("backfill".to_owned(), day(3)),
            ("backfill".to_owned(), day(2)),
        ],
        "{run:?}"
    );
    assert_eq!(
        run.steps(&NATIVE),
        [
            ("start".to_owned(), day(4)),
            ("backfill".to_owned(), day(3))
        ],
        "{run:?}"
    );
    roots.assert_derived(&ERC20, 165, 2).await;
    roots.assert_derived(&NATIVE, 165, 3).await;

    roots.derive(&[], &[]).await.assert_ok();
    roots.assert_derived(&ERC20, 165, 1).await;
    roots.assert_derived(&NATIVE, 165, 1).await;
}

/// The points of a refill, which [`grown_below`] reaches.
#[cfg(debug_assertions)]
const REFILL_POINTS: [&str; 2] = ["crash-after-files-refill", "crash-after-commit-refill"];

/// A run that dies in the refill of day 2 ([`grown_below`]), in either
/// table: after the refill's files are written (they are orphans, the old
/// files of day 2 stay the active ones, and the `first` record is still 130)
/// or after its commit landed (`first` is 120). The run after it, with no
/// fault and no operator step, refills what was not refilled, backfills day
/// 1, and leaves both tables as a run that never died.
#[cfg(debug_assertions)]
#[tokio::test]
async fn a_run_that_dies_in_a_refill_is_finished_by_the_next_run() {
    let refill = ("refill".to_owned(), d(2).to_string());
    for point in REFILL_POINTS {
        for table in [&ERC20, &NATIVE] {
            let fault = format!("{point}:{}", table.name);
            let env = [("FIREPARQ_DEBUG_FAULT", fault.as_str())];
            let roots = grown_below().await;
            roots.derive(&[], &env).await.assert_died_at(&fault);
            let landed = point == "crash-after-commit-refill";
            let read = DerivedTable::open(&roots.output(), table.name).await;
            assert_eq!(
                read.progress.expect_all(),
                (1, 165, d(2).to_string(), if landed { 120 } else { 130 }),
                "{fault}"
            );

            let finished = roots.derive(&[], &[]).await;
            finished.assert_ok();
            for event in ["inconsistency", "conflict", "date_error", "refused"] {
                assert!(finished.of(event).is_empty(), "{fault}: {finished:?}");
            }
            assert_eq!(
                finished.steps(table).contains(&refill),
                !landed,
                "{fault}: {finished:?}"
            );
            for table in [&ERC20, &NATIVE] {
                assert_eq!(finished.table(table)["state"], "ok", "{fault}");
                roots.assert_derived(table, 165, 1).await;
            }
            let again = roots.derive(&[], &[]).await;
            again.assert_ok();
            assert!(again.of("date").is_empty(), "{fault}: {again:?}");
        }
    }
}

/// The crash tests reach every point the binary has: the points
/// `FIREPARQ_DEBUG_FAULT` accepts, as its refusal of an unknown one lists
/// them, are exactly [`POINTS`] and [`REFILL_POINTS`].
#[cfg(debug_assertions)]
#[tokio::test]
async fn the_crash_tests_reach_every_point_the_binary_has() {
    let roots = SmallLake::new();
    roots.flush(FIRST, 105).await;
    let fault = [("FIREPARQ_DEBUG_FAULT", "crash-nowhere:erc20_transfers")];
    let run = roots.derive(&[], &fault).await;
    assert_eq!(run.status, Some(2), "{run:?}");
    assert_eq!(run.lines.len(), 1, "{run:?}");
    let message = run.lines[0]["message"].as_str().unwrap();
    let (_, listed) = message
        .split_once("its points are ")
        .unwrap_or_else(|| panic!("{message}"));
    let listed: BTreeSet<&str> = listed.split(", ").collect();
    let tested: BTreeSet<&str> = POINTS.iter().chain(&REFILL_POINTS).copied().collect();
    assert_eq!(listed, tested, "{message}");
}

/// The chain's logs that are no transfer, as Uniswap V3 `Swap` and V2
/// `Sync` events in turn: the lake of the protocols job's run.
fn with_swaps_and_syncs(rows: &mut ChainRows) {
    rows.emit(&[&uniswap_v3::SWAP, &uniswap_v2::SYNC]);
}

/// Asserts that every table of the protocols tier in `<root>/protocols`
/// holds, date by date as a reader finds it, what its rules derive in memory
/// from the chain's blocks up to `head` as [`with_swaps_and_syncs`] changes
/// them, and that a table without a row is a log and nothing else. Returns
/// the tables that have rows.
async fn assert_protocols(roots: &SmallLake, head: i64) -> Vec<&'static str> {
    let root = roots.root.join("protocols");
    let store = Output::new(DeltaStore::local(&root).unwrap(), None);
    let days = u64::try_from((head - FIRST) / 20 + 1).unwrap();
    let mut filled = Vec::new();
    for spec in tables::protocols() {
        let table = store.open(spec).await.unwrap().expect("the table exists");
        let mut rows = 0;
        for day in 1..=days {
            let low = FIRST + (i64::try_from(day).unwrap() - 1) * 20;
            let mut chain = roots.chain.rows(low..=(low + 19).min(head));
            with_swaps_and_syncs(&mut chain);
            let (expected, _) =
                tables::testing::derive(spec, &logs(&chain.logs), &lookup(&chain.transactions))
                    .unwrap();
            let mut batches = Vec::new();
            for file in table.date_files(d(day)).unwrap() {
                let path = root.join(spec.name).join(&file.path);
                let reader =
                    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
                        .unwrap()
                        .build()
                        .unwrap();
                for batch in reader {
                    batches.push(batch.unwrap());
                }
            }
            let found = match batches.first() {
                Some(first) => concat_batches(&first.schema(), &batches).unwrap(),
                None => RecordBatch::new_empty(spec.file_schema()),
            };
            assert_eq!(
                canonical(&found),
                canonical(&expected),
                "{} {}",
                spec.name,
                d(day)
            );
            rows += found.num_rows();
        }
        if rows > 0 {
            filled.push(spec.name);
        } else if table.files().unwrap().dates().next().is_none() {
            // Never a file: a log, and no directory of a date.
            let entries: Vec<String> = std::fs::read_dir(root.join(spec.name))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            assert_eq!(entries, ["_delta_log"], "{}", spec.name);
        }
    }
    filled
}

/// Grow the v1.10 inventory through v2.5 and the new events in the same root.
/// Every event occurs once on both the open day and the backfill day.
#[tokio::test]
async fn adding_protocols_backfills_only_new_tables_and_preserves_typed_values() {
    use fireparq_derive::tables::testing::{bytes, event_log};
    use fireparq_derive::testing::Chain;
    let roots = SmallLake::with_chain(Chain::new(d(1), FIRST, 100));
    roots
        .flush_with(FIRST, FIRST + 199, |rows| {
            let succeeded: BTreeSet<_> = rows
                .transactions
                .iter()
                .filter(|tx| tx.status == "SUCCEEDED")
                .map(|tx| (tx.block_num, tx.index))
                .collect();
            let other = bytes(0xee, 32);
            let mut logs = rows.logs.iter_mut().filter(|log| {
                log.topics[0].as_ref() == Some(&other)
                    && succeeded.contains(&(log.block_num, log.tx_index))
            });
            for event in tables::protocols::events() {
                let log = logs.next().unwrap();
                let emitted = event_log(event, 0, 1, 0);
                log.topics = emitted.topics;
                log.data = emitted.data;
            }
        })
        .await;
    let root = roots.root.join("protocols");
    let output = Root::local(&root);
    let tables: Vec<_> = tables::protocols()
        .iter()
        .map(|spec| spec.name.to_owned())
        .collect();
    let original = &tables[..25];
    assert!(original.iter().all(|name| name.starts_with("uniswap_")));
    let first = derive_job(
        "protocols",
        &roots.root,
        &roots.source(),
        &output,
        &["--tables", &original.join(",")],
        &[],
    )
    .await;
    first.assert_ok();
    let logs = |n: usize| {
        tables[..n]
            .iter()
            .map(|name| common::delta_log(&root.join(name)))
            .collect::<Vec<_>>()
    };
    assert_eq!(tables.len(), 106);
    let eighty = tables[..80].join(",");
    let v2_5 = tables[..84].join(",");
    let selected: &[&str] = &["--tables", &eighty];
    for (present, requested, args) in [
        (25, 80, selected),
        (80, 84, &["--tables", &v2_5]),
        (84, tables.len(), &[]),
    ] {
        let before = logs(present);
        let upgraded = derive_job(
            "protocols",
            &roots.root,
            &roots.source(),
            &output,
            args,
            &[],
        )
        .await;
        upgraded.assert_ok();
        assert_eq!(logs(present), before, "no commits to existing tables");
        assert_eq!(common::delta_tables(&root).len(), requested);
        for spec in &tables::protocols()[..present] {
            assert!(upgraded.steps(spec).is_empty(), "{}", spec.name);
        }
        for spec in &tables::protocols()[present..requested] {
            assert_eq!(
                upgraded.steps(spec),
                [
                    ("start".to_owned(), d(2).to_string()),
                    ("backfill".to_owned(), d(1).to_string()),
                ],
                "{}",
                spec.name
            );
        }
    }
    for spec in tables::protocols() {
        // Read the active Parquet files through delta-rs even on machines
        // without the optional DuckDB CLI.
        let snapshot = DerivedTable::open(&output, spec.name).await;
        let rows = snapshot.rows().await;
        assert_eq!(
            rows.column("date"),
            [d(1).to_string(), d(2).to_string()],
            "{}",
            spec.name
        );
    }
    let idle = derive_job("protocols", &roots.root, &roots.source(), &output, &[], &[]).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty());

    if let Some(duckdb) = common::DuckDb::open(&roots.root) {
        for (name, count) in common::duckdb_counts(&duckdb, &root, &tables) {
            assert_eq!(count, 2, "{name}");
        }
        let rows = duckdb.query(
            "SELECT 'pool' AS q, token_config[1].token AS token, token_config[1].pays_yield_fees AS pays,
                    liquidity_management.enable_donation AS donation
             FROM delta_scan('protocols/balancer_v3_vault_evt_pool_registered');
             SELECT 'curve' AS q, len(token_amounts) AS n, token_amounts[1] AS amount
             FROM delta_scan('protocols/curve_pool_evt_add_liquidity');
             SELECT 'cow' AS q, order_uid FROM delta_scan('protocols/cow_gpv2_settlement_evt_trade');"
        );
        assert_eq!(rows["pool"][0]["token"], bytes(1, 20));
        assert_eq!(rows["pool"][0]["pays"], false);
        assert_eq!(rows["pool"][0]["donation"], false);
        assert_eq!(common::number(&rows["curve"][0]["n"]), 3);
        assert_eq!(
            rows["curve"][0]["amount"],
            "454086624460063511464984254936031011189294057512315937409637584344757371137"
        );
        assert_eq!(rows["cow"][0]["order_uid"], "0x01");
    }
}

/// The protocols job killed inside a step its tables share: the tables
/// before the one the fault names have committed the step, the others have
/// only files no commit names. The next run, with no fault and no operator
/// step, finishes every table, each from where its own log says it is.
#[cfg(debug_assertions)]
#[tokio::test]
async fn derive_protocols_killed_inside_a_shared_step_is_finished_by_the_next_run() {
    let registered: Vec<&str> = tables::protocols().iter().map(|spec| spec.name).collect();
    for (point, table, kind) in [
        (
            "crash-after-commit-start",
            "uniswap_v2_pair_evt_sync",
            "start",
        ),
        (
            "crash-after-files-start",
            "uniswap_v3_pool_evt_swap",
            "start",
        ),
        (
            "crash-after-commit-backfill",
            "uniswap_v3_pool_evt_swap",
            "backfill",
        ),
        (
            "crash-between-backfill",
            "uniswap_v2_pair_evt_sync",
            "backfill",
        ),
    ] {
        let roots = SmallLake::new();
        roots.flush_with(FIRST, 145, with_swaps_and_syncs).await;
        let output = Root::local(&roots.root.join("protocols"));
        let fault = format!("{point}:{table}");
        let env = [("FIREPARQ_DEBUG_FAULT", fault.as_str())];
        let died = derive_job(
            "protocols",
            &roots.root,
            &roots.source(),
            &output,
            &[],
            &env,
        )
        .await;
        died.assert_died_at(&fault);

        // The tables commit a shared step in the registry's order: those
        // before the table named have the step the run died in, those after
        // it do not.
        let at = registered.iter().position(|name| *name == table).unwrap();
        let committed = |name: &str| {
            died.dates(name)
                .iter()
                .filter(|line| line["kind"] == kind)
                .count()
        };
        let dies_before_its_commit = point == "crash-after-files-start";
        for (nth, name) in registered.iter().enumerate() {
            let has = committed(name) > 0;
            let expected = nth < at || (nth == at && !dies_before_its_commit);
            assert_eq!(has, expected, "{fault}: {name}: {died:?}");
        }

        let next = derive_job("protocols", &roots.root, &roots.source(), &output, &[], &[]).await;
        next.assert_ok();
        assert_eq!(next.done()["failed"], json!([]), "{fault}: {next:?}");
        for spec in tables::protocols() {
            let line = next.table(spec);
            assert_eq!(
                (&line["state"], &line["head"], &line["low"]),
                (&json!("ok"), &json!(145), &json!("2026-09-20")),
                "{fault}: {line}"
            );
        }
        assert_eq!(
            assert_protocols(&roots, 145).await,
            ["uniswap_v2_pair_evt_sync", "uniswap_v3_pool_evt_swap"],
            "{fault}"
        );
        // And nothing is left to do.
        let idle = derive_job("protocols", &roots.root, &roots.source(), &output, &[], &[]).await;
        idle.assert_ok();
        assert!(idle.of("date").is_empty(), "{fault}: {idle:?}");
    }
}

/// `fireparq derive protocols`, the real binary: every table of the tier is
/// created in the root it is given, the two whose events the lake holds get
/// their rows, the others stay empty tables, and a second run commits
/// nothing. The other job refuses its tables, and it refuses the other's.
#[tokio::test]
async fn derive_protocols_derives_the_event_tables_and_a_second_run_commits_nothing() {
    let roots = SmallLake::new();
    roots.flush_with(FIRST, 145, with_swaps_and_syncs).await;
    let output = Root::local(&roots.root.join("protocols"));
    let protocols = |args: &'static [&'static str]| {
        let (cwd, source, output) = (roots.root.clone(), roots.source(), output.clone());
        async move { derive_job("protocols", &cwd, &source, &output, args, &[]).await }
    };

    let first = protocols(&["--commit-concurrency", "4"]).await;
    println!("first run:\n{}", first.stdout);
    first.assert_ok();
    assert_eq!(first.stderr, "", "nothing but JSON lines is printed");
    let registered: Vec<&str> = tables::protocols().iter().map(|spec| spec.name).collect();
    let start = first.start();
    assert_eq!(start["mode"], "protocols", "{start}");
    assert_eq!(start["commit_concurrency"], 4);
    assert!(start["run_id"].as_str().unwrap().starts_with("protocols-"));
    assert_eq!(start["tables"], json!(registered), "{start}");
    assert_eq!(
        start["output"],
        json!(roots.root.join("protocols").to_str().unwrap())
    );
    let done = first.done();
    assert_eq!(done["failed"], json!([]), "{done}");
    assert_eq!(done["skipped"], json!([]), "{done}");

    for spec in tables::protocols() {
        let line = first.table(spec);
        assert_eq!(line["state"], "ok", "{line}");
        assert_eq!(
            (&line["head"], &line["low"]),
            (&json!(145), &json!("2026-09-20"))
        );
        assert_eq!(
            first.steps(spec),
            [
                ("start".to_owned(), d(3).to_string()),
                ("backfill".to_owned(), d(2).to_string()),
                ("backfill".to_owned(), d(1).to_string()),
            ],
            "{}",
            spec.name
        );
    }
    let filled = assert_protocols(&roots, 145).await;
    assert_eq!(
        filled,
        ["uniswap_v2_pair_evt_sync", "uniswap_v3_pool_evt_swap"]
    );
    // The core job's root was never made.
    assert!(!roots.core().exists());

    let second = protocols(&[]).await;
    second.assert_ok();
    assert!(second.of("date").is_empty(), "{second:?}");
    assert_eq!(second.lines.len(), registered.len() + 2, "{second:?}");

    // A table is a table of its own job.
    let refused = protocols(&["--tables", "erc20_transfers"]).await;
    assert_eq!(refused.status, Some(2), "{refused:?}");
    assert_eq!(refused.lines.len(), 1, "{refused:?}");
    let message = refused.lines[0]["message"].as_str().unwrap();
    assert!(
        message.starts_with(
            "--tables or DERIVE_TABLES names no table of `fireparq derive protocols`: \
             erc20_transfers (it derives uniswap_v1_exchange_evt_token_purchase, "
        ) && message.ends_with("; `fireparq derive core` derives it, into a root of its own"),
        "{message}"
    );
    let refused = roots
        .derive(&["--tables", "uniswap_v3_pool_evt_swap"], &[])
        .await;
    assert_eq!(refused.status, Some(2), "{refused:?}");
    assert_eq!(
        refused.lines[0]["message"],
        "--tables or DERIVE_TABLES names no table of `fireparq derive core`: \
         uniswap_v3_pool_evt_swap (it derives erc20_transfers, native_transfers, erc20_balances, native_balances); `fireparq \
         derive protocols` derives it, into a root of its own"
    );
    assert!(!roots.core().exists());
}

/// `derive --help` lists the block jobs and the Protocols lane commands.
#[test]
fn the_help_of_derive_lists_the_jobs_and_their_options() {
    let roots = SmallLake::new();
    let help = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_fireparq"))
            .args(args)
            .current_dir(&roots.root)
            .env_clear()
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let derive = help(&["derive", "--help"]);
    let commands = derive.split_whitespace().collect::<Vec<_>>().join(" ");
    for line in [
        "core EVM transfers from the lake and optional balances from Extended blocks",
        "protocols The EVM protocols tables, one per DEX event, from an EVM lake",
        "protocol-lanes",
    ] {
        assert!(commands.contains(line), "{line}\n{derive}");
    }
    let lanes = help(&["derive", "protocol-lanes", "--help"]);
    for command in ["plan", "stage", "publish"] {
        assert!(
            lanes
                .lines()
                .any(|line| line.split_whitespace().next() == Some(command)),
            "{lanes}"
        );
    }
    let (core, protocols) = (
        help(&["derive", "core", "--help"]),
        help(&["derive", "protocols", "--help"]),
    );
    // The same options, under the job's own name.
    assert_eq!(
        protocols.replace("fireparq derive protocols [OPTIONS]", ""),
        core.replace("fireparq derive core [OPTIONS]", "").replace(
            "EVM transfers from the lake and optional balances from Extended blocks",
            "The EVM protocols tables, one per DEX event, \
                 from an EVM lake"
        )
    );
    assert!(
        protocols.contains("fireparq derive protocols [OPTIONS]"),
        "{protocols}"
    );
    assert!(!derive.contains("FIREPARQ_DEBUG"), "{derive}");
}

#[test]
fn the_help_of_derive_core_lists_its_options() {
    let roots = SmallLake::new();
    let output = Command::new(env!("CARGO_BIN_EXE_fireparq"))
        .args(["derive", "core", "--help"])
        .current_dir(&roots.root)
        .env_clear()
        .output()
        .unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    for option in [
        "--source",
        "--output",
        "--tables",
        "--balances-endpoint",
        "--max-seconds",
        "--max-dates",
        "--concurrency",
        "--file-rows",
        "--adopt-source",
    ] {
        assert!(help.contains(option), "{option}\n{help}");
    }
    // The debug variables are no settings.
    assert!(!help.contains("FIREPARQ_DEBUG"), "{help}");
}
