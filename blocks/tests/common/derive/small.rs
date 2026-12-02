//! A small lake written in process by `fireparq_derive::testing::Lake` (not
//! by `fireparq build`), an output root beside it, and the in-memory
//! comparison of a derived table with what the rules derive from the same
//! chain ([`SmallLake::assert_derived`]).
//!
//! Such a lake holds only the columns derive reads, in the shape `build`
//! leaves them, and is written in milliseconds: the progress, crash and
//! rebuild tests that run derive many times use it. Its chain is
//! `fireparq_derive::testing::Chain` (block `b` has `b % 4` transactions;
//! see its doc), not [`super::chain::ProtoChain`], and its oracle is the
//! derive crate's own rules applied in memory, so a test that must show the
//! rules right compares a lake of `fireparq build` with
//! [`super::oracle::Oracle`] instead.

use std::path::PathBuf;

use chrono::NaiveDate;
use deltalake_core::arrow::array::RecordBatch;
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use firehose_parquet::delta::store::DeltaStore;
use fireparq_derive::table::{Output, Table};
use fireparq_derive::tables::testing::{calls, canonical, logs};
use fireparq_derive::tables::{self, TableSpec};
use fireparq_derive::testing::{date, lookup, Chain, ChainRows, Lake};

use super::super::JobRun;
use super::read::source_first_of;
use super::roots::Root;
use super::run::{derive_core, derive_core_raw, maintenance, spawn_derive_core, Run, Running};

/// The first block of [`SmallLake::new`]'s chain.
pub const SMALL_FIRST: i64 = 100;
/// Blocks per day of [`SmallLake::new`]'s chain: day 1 holds blocks 100 to
/// 119, day 2 blocks 120 to 139, and so on.
pub const SMALL_DAY: i64 = 20;
/// The first day of [`SmallLake::new`]'s chain.
pub const SMALL_START: &str = "2026-09-20";

/// Day `n` (from 1) of [`SmallLake::new`]'s chain.
pub fn small_day(n: u64) -> NaiveDate {
    date(SMALL_START) + chrono::Days::new(n - 1)
}

/// A lake (`<dir>/lake`) and an output root (`<dir>/core`) in a temp
/// directory of their own, which is also the working directory of every
/// process run on them (so no `./.env` of the checkout is read).
pub struct SmallLake {
    _dir: tempfile::TempDir,
    /// The temp directory, canonical (on macOS `/var` is a link).
    pub root: PathBuf,
    pub chain: Chain,
}

impl Default for SmallLake {
    fn default() -> Self {
        Self::new()
    }
}

impl SmallLake {
    /// An empty lake of the chain of [`SMALL_START`], [`SMALL_FIRST`],
    /// [`SMALL_DAY`].
    pub fn new() -> Self {
        Self::with_chain(Chain::new(small_day(1), SMALL_FIRST, SMALL_DAY))
    }

    /// An empty lake of `chain`.
    pub fn with_chain(chain: Chain) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        Self {
            _dir: dir,
            root,
            chain,
        }
    }

    /// The lake's directory.
    pub fn lake(&self) -> PathBuf {
        self.root.join("lake")
    }

    /// The output root's directory.
    pub fn core(&self) -> PathBuf {
        self.root.join("core")
    }

    /// The lake as a [`Root`].
    pub fn source(&self) -> Root {
        Root::local(&self.lake())
    }

    /// The output root as a [`Root`] (for [`super::read::DerivedTable`]).
    pub fn output(&self) -> Root {
        Root::local(&self.core())
    }

    /// Flushes the chain's blocks `first` to `last` to the lake: one part
    /// per table per date, `blocks` last, as `fireparq build` commits.
    pub async fn flush(&self, first: i64, last: i64) {
        Lake::new(&self.lake())
            .flush(&self.chain, first..=last)
            .await;
    }

    /// [`SmallLake::flush`] with the rows changed by `edit` first.
    pub async fn flush_with(&self, first: i64, last: i64, edit: impl Fn(&mut ChainRows)) {
        Lake::new(&self.lake())
            .flush_with(&self.chain, first..=last, edit)
            .await;
    }

    /// `fireparq derive core` from the lake into the output root, with
    /// `args` after the roots and exactly `env`.
    pub async fn derive(&self, args: &[&str], env: &[(&str, &str)]) -> Run {
        derive_core(&self.root, &self.source(), &self.output(), args, env).await
    }

    /// `fireparq derive core <args>` with exactly `env` and no root added.
    pub async fn derive_with(&self, args: &[&str], env: &[(&str, &str)]) -> Run {
        derive_core_raw(&self.root, args, env).await
    }

    /// [`SmallLake::derive`] as a child the test waits for or kills.
    pub fn spawn(&self, args: &[&str], env: &[(&str, &str)]) -> Running {
        spawn_derive_core(&self.root, &self.source(), &self.output(), args, env)
    }

    /// `fireparq maintenance` on the output root for both derived tables,
    /// with `settings` beside the root and the tables.
    pub async fn maintenance(&self, settings: &[(&str, &str)]) -> JobRun {
        maintenance(
            &self.output(),
            &["erc20_transfers", "native_transfers"],
            settings,
        )
        .await
    }

    /// The Parquet files in the directory of `date` of `spec`'s table,
    /// whether the log still names them or not.
    pub fn files_on_disk(&self, spec: &TableSpec, date: NaiveDate) -> usize {
        let directory = self.core().join(spec.name).join(format!("date={date}"));
        std::fs::read_dir(directory)
            .unwrap()
            .filter(|entry| {
                let path = entry.as_ref().unwrap().path();
                path.extension()
                    .is_some_and(|extension| extension == "parquet")
            })
            .count()
    }

    /// `spec`'s table at the output root, opened and validated by derive's
    /// own reader (`fireparq_derive::table::Output`).
    pub async fn table(&self, spec: &TableSpec) -> Table {
        let output = Output::new(DeltaStore::local(&self.core()).unwrap(), None);
        output.open(spec).await.unwrap().expect("the table exists")
    }

    /// The rows of `date` in `table`: the active files its log names, in
    /// block order, as one Arrow 59 batch of the table's file schema.
    pub fn date_rows(&self, table: &Table, date: NaiveDate) -> RecordBatch {
        let mut batches = Vec::new();
        for file in table.date_files(date).unwrap() {
            let path = self.core().join(table.name()).join(&file.path);
            let reader = ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(&path).unwrap_or_else(|error| panic!("{path:?}: {error}")),
            )
            .unwrap()
            .build()
            .unwrap();
            for batch in reader {
                batches.push(batch.unwrap());
            }
        }
        match batches.first() {
            Some(first) => concat_batches(&first.schema(), &batches).unwrap(),
            None => RecordBatch::new_empty(table.spec().file_schema()),
        }
    }

    /// What `spec`'s rules derive from the chain's blocks `first` to `last`,
    /// in memory.
    pub fn oracle(&self, spec: &TableSpec, first: i64, last: i64) -> RecordBatch {
        let rows = self.chain.rows(first..=last);
        let driver = match spec.driver.name {
            "logs" => logs(&rows.logs),
            "calls" => calls(&rows.calls),
            other => panic!("no rows of {other}"),
        };
        let (derived, _) =
            tables::testing::derive(spec, &driver, &lookup(&rows.transactions)).unwrap();
        derived
    }

    /// Asserts that `spec`'s table is derived up to `head` from the chain's
    /// day `low` (from 1) on, at the release's decoder version, and that
    /// each of those days holds exactly the rows of its blocks up to the
    /// head, in the source's order: no row twice, none missing; that no
    /// date below the region has a file; and that the low date was derived
    /// from the lake's first block of that date (the `first` record), so
    /// nothing of the lake below it is left to derive again.
    pub async fn assert_derived(&self, spec: &TableSpec, head: i64, low: u64) {
        let low = self.chain.date_of(self.chain.first_block) + chrono::Days::new(low - 1);
        self.assert_derived_from(spec, head, low).await;
    }

    /// [`SmallLake::assert_derived`] with the low date given as a date.
    pub async fn assert_derived_from(&self, spec: &TableSpec, head: i64, low: NaiveDate) {
        let first = source_first_of(&self.source(), &low.to_string())
            .await
            .unwrap_or_else(|| panic!("{}: the lake holds no block of {low}", spec.name));
        self.assert_derived_at(spec, head, low, first).await;
    }

    /// [`SmallLake::assert_derived_from`] with the first block the low date
    /// was derived from given (the `first` record): the low date holds the
    /// rows of its blocks from `first` to the head, and none below `first`.
    /// For a table whose low date the lake now starts lower than it was
    /// derived from (a refill left pending, `--max-dates 0`).
    pub async fn assert_derived_at(&self, spec: &TableSpec, head: i64, low: NaiveDate, first: i64) {
        let table = self.table(spec).await;
        let progress = table.progress().await.unwrap().expect("its progress");
        assert_eq!(
            (
                progress.version,
                progress.head,
                progress.low,
                progress.first
            ),
            (spec.decoder_version, head, low, first),
            "{}: (version, head, low, first)",
            spec.name
        );
        let mut day = low;
        while day <= self.chain.date_of(head) {
            let last = self.chain.last_of(day).min(head);
            let from = if day == low {
                first
            } else {
                self.chain.first_of(day)
            };
            let expected = self.oracle(spec, from, last);
            assert_eq!(
                canonical(&self.date_rows(&table, day)),
                canonical(&expected),
                "{} {day}",
                spec.name
            );
            day = day.succ_opt().unwrap();
        }
        // Nothing outside the region.
        let files = table.files().unwrap();
        assert!(files.dates().all(|day| day >= low), "{}", spec.name);
    }
}
