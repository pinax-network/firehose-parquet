//! Helpers of the `fireparq derive` tests (`blocks/tests/derive_*.rs`): the
//! real binary, real raw lakes, a synthetic chain, an independent oracle
//! and a reader of derived tables. Each item's own doc says what it is for.
//!
//! - [`run`]: `fireparq derive core` with a cleared environment, to its end
//!   ([`run::derive_core`], [`run::Run`]: exit status, JSON lines, stdout,
//!   stderr) or as a child to kill or wait for ([`run::spawn_derive_core`],
//!   [`run::Running`]); `fireparq maintenance` on a root
//!   ([`run::maintenance`], over `common::maintenance_job`). The debug
//!   variables `FIREPARQ_DEBUG_FAULT` and `FIREPARQ_DEBUG_DERIVE_DECODER` are
//!   env pairs like any other.
//! - [`roots`]: where a lake or a derived root lives ([`roots::Root`]: a
//!   local directory or a prefix of the loopback S3 bucket
//!   ([`roots::Bucket`])), and a raw lake written by the real `fireparq
//!   build` from blocks a test hands it ([`roots::build`],
//!   [`roots::build_payloads`], [`roots::Build`] for its options), through
//!   the loopback Firehose of [`firehose`].
//! - [`chain`]: a synthetic EVM chain as protobuf blocks over several UTC
//!   days ([`chain::ProtoChain`]): every accept and reject case of the
//!   rules, distinct values per (block, transaction, index), failed
//!   transactions, version-3 root calls, a creation transaction, a
//!   NULL-data transfer, a zero-topic log; and the two retained mainnet
//!   blocks ([`chain::mainnet_26049575`], [`chain::mainnet_26000004`]).
//! - [`oracle`]: what both derived tables must hold for a list of protobuf
//!   blocks, every column, and the `candidates` and `rejected` counts of a
//!   `date` line ([`oracle::Oracle`]); it calls no rule of
//!   `fireparq_derive`. [`oracle::under_debug_rule`] gives the rows a run
//!   under `FIREPARQ_DEBUG_DERIVE_DECODER` derives.
//! - [`read`]: a derived table as a reader finds it, at the latest or any
//!   version ([`read::DerivedTable`]): its rows in the documented order, its
//!   four progress records ([`read::Progress`]: version, head, low date and
//!   the `first` block the low date was derived from; [`read::progress_at`]
//!   at any version, [`read::commit_progress`] per commit), per active file
//!   its tags, `numRecords` and block range ([`read::DerivedFile`]); every
//!   version ([`read::each_version`]); the raw log actions
//!   ([`read::log_actions`]); the first block of a date in a lake's `blocks`
//!   ([`read::source_first_of`]).
//! - [`rows`]: rows as JSON cells ([`rows::Rows`]), compared with
//!   [`rows::assert_rows`], which names the first differing row and column.
//! - [`small`]: a small lake written in process by
//!   `fireparq_derive::testing::Lake` and compared in memory with the
//!   derive crate's rules ([`small::SmallLake`]), for the tests that run
//!   derive many times; [`small::SmallLake::assert_derived`] also asserts
//!   the `first` record against the lake's `blocks`, and
//!   [`small::SmallLake::assert_derived_at`] takes it as given (a refill
//!   left pending).
//!
//! [`Scratch`] is a scenario's temp directory: the working directory of
//! every child, with a lake root and a derived root in it.
//!
//! A typical equivalence test (`derive_equivalence.rs` has the real ones):
//!
//! ```text
//! let dir = Scratch::new();
//! let chain = ProtoChain::new("2026-09-20", 1_000, 4);
//! let blocks = chain.blocks(1_000..=1_011);
//! build(&dir.lake(), dir.path(), &blocks, &Build::default()).await;
//! derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await.assert_ok();
//! let oracle = Oracle::new(&blocks);
//! let table = DerivedTable::open(&dir.core(), ERC20).await;
//! assert_rows(&table.rows().await, &oracle.rows(ERC20), "erc20_transfers");
//! ```

// Every test binary includes `common`; each uses a few of these.
#![allow(unused_imports)]

pub mod chain;
pub mod firehose;
pub mod oracle;
pub mod read;
pub mod roots;
pub mod rows;
pub mod run;
pub mod small;

pub use chain::{ProtoChain, U256_MAX};
pub use oracle::{Counts, Oracle, ERC20, NATIVE, TABLES};
pub use read::{DerivedFile, DerivedTable, Progress};
pub use roots::{build, build_payloads, Bucket, Build, Root};
pub use rows::{assert_rows, compare_rows, Rows};
pub use run::{
    derive_core, derive_core_raw, derive_job, maintenance, spawn_derive_core, Run, Running,
};
pub use small::SmallLake;

use std::path::{Path, PathBuf};

/// A temp directory for one scenario: the working directory of every
/// process the scenario runs (so no `./.env` of the checkout is read), with
/// a raw lake at `lake/` and a derived root at `core/`.
pub struct Scratch {
    // Removed with the scratch.
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl Default for Scratch {
    fn default() -> Self {
        Self::new()
    }
}

impl Scratch {
    /// A new empty directory, canonical (on macOS `/var` is a link).
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        Self { _dir: dir, path }
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The local root `<dir>/<name>`.
    pub fn root(&self, name: &str) -> Root {
        Root::local(&self.path.join(name))
    }

    /// The raw lake, `<dir>/lake`.
    pub fn lake(&self) -> Root {
        self.root("lake")
    }

    /// The derived root, `<dir>/core`.
    pub fn core(&self) -> Root {
        self.root("core")
    }
}
