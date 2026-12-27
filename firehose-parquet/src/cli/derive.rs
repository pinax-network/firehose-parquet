//! Arguments of `fireparq derive`, the derived tables job
//! (docs/derived-tables.md).
//!
//! Only the command line lives here, because `Commands` does: the job is the
//! `fireparq-derive` crate (`derive/`), which converts these arguments into
//! its own settings. A job is one tier of derived tables, and every option
//! follows it, as in `fireparq derive core --source s3://eth-v1-datasets
//! --output s3://eth-core-v1-datasets`. The daily job reads balance
//! observations in the Core root and pins UTC boundaries in the raw lake.
//!
//! What the job reports as a `config_error` line (a missing or overlapping
//! root, a root with a control character, an unknown table, a zero
//! `--concurrency` or `--file-rows`, the S3 guards, a key, token or region
//! with whitespace) is checked by the job, so that `kubectl logs | tail -1`
//! shows it;
//! the parsers here only refuse what is not a number, a list or a switch at
//! all, which is a usage error. A blank value, such as an empty variable of a
//! ConfigMap, is unset: a number is its default, a list is no list, a switch
//! is off.
//!
//! The AWS credentials are never shown: their environment values are hidden
//! from `--help`, and `Debug` leaves them out.

use clap::{Args, Subcommand};

use super::hypercore_reference::number_or;
use super::AwsArgs;

/// `fireparq derive <JOB> [OPTIONS]`.
#[derive(Args, Clone, Debug)]
#[command(
    subcommand_value_name = "JOB",
    subcommand_help_heading = "Jobs",
    disable_help_subcommand = true
)]
pub struct DeriveArgs {
    #[command(subcommand)]
    pub job: DeriveJob,
}

#[derive(clap::ValueEnum, Clone, Debug, Copy)]
pub enum SolanaTier {
    Core,
    Protocols,
    /// Advance a local, persistent pool creation registry in finalized block order.
    PoolIndex,
}

/// The tier of tables to derive.
#[derive(Subcommand, Clone, Debug)]
pub enum DeriveJob {
    /// Index Solana pools or derive Core or Protocols from finalized Raw v1
    #[command(
        mut_arg("tables", |a| a.hide(true)),
        mut_arg("balances_endpoint", |a| a.hide(true)),
        mut_arg("max_seconds", |a| a.hide(true)),
        mut_arg("max_dates", |a| a.hide(true)),
        mut_arg("file_rows", |a| a.hide(true)),
        mut_arg("concurrency", |a| a.hide(true)),
        mut_arg("commit_concurrency", |a| a.hide(true)),
        mut_arg("adopt_source", |a| a.hide(true)),
        mut_arg("output", |a| a.help("Absolute local directory, or s3://<bucket>[/<prefix>] with --incremental")),
        after_long_help = "Reads seven finalized Delta tables with failed transactions retained and standalone votes excluded. By default, core and protocols write a new local snapshot. Additional roots must cover disjoint ranges on the same network. pool-index resumes from its local output directory. With --incremental, core and protocols resume from one continuous Raw root and require --max-blocks. No RPC or Firehose. See docs/chains/solana.md."
    )]
    Solana {
        #[arg(value_enum)]
        tier: SolanaTier,
        /// Protocols only. Absolute local pool index directory. Required with --incremental, optional read-only index for snapshots.
        #[arg(long, value_name = "DIRECTORY")]
        pool_index: Option<std::path::PathBuf>,
        /// Resume Core or Protocols from a single Raw v1 root. Requires --max-blocks.
        #[arg(long)]
        incremental: bool,
        /// Pool-index or --incremental only. Stop after this many additional produced blocks.
        #[arg(long, value_name = "N")]
        max_blocks: Option<std::num::NonZeroU64>,
        /// Pool-index only. Accept disconnected captures for a sparse pilot.
        #[arg(long)]
        allow_gaps: bool,
        /// Additional Raw v1 root, for example an earlier capture of pool creations. Repeat for each range.
        #[arg(long, value_name = "ROOT")]
        additional_source: Vec<String>,
        /// File listing additional Raw v1 roots, one absolute directory or S3 URI per line.
        #[arg(long, value_name = "FILE")]
        source_list: Option<std::path::PathBuf>,
        #[command(flatten)]
        args: JobArgs,
    },
    /// EVM transfers from the lake and optional balances from Extended blocks
    #[command(
        after_long_help = SETTINGS_HELP,
        // The shared AWS arguments say nothing of a default; this job's
        // region is object_store's.
        mut_arg("aws_region", |arg| arg.help(AWS_REGION_HELP))
    )]
    Core(JobArgs),

    /// Account-sorted daily intervals from the Core root's two balance tables
    #[command(
        after_long_help = SETTINGS_HELP,
        mut_arg("aws_region", |arg| arg.help(AWS_REGION_HELP))
    )]
    Daily(JobArgs),

    /// The EVM protocols tables, one per DEX event, from an EVM lake
    #[command(
        after_long_help = SETTINGS_HELP,
        mut_arg("aws_region", |arg| arg.help(AWS_REGION_HELP))
    )]
    Protocols(JobArgs),

    /// Replay a hash-pinned lending window from raw v2 into a new local Delta root
    #[command(
        mut_arg("tables", |a| a.hide(true)),
        mut_arg("balances_endpoint", |a| a.hide(true)),
        mut_arg("max_seconds", |a| a.hide(true)),
        mut_arg("max_dates", |a| a.hide(true)),
        mut_arg("file_rows", |a| a.hide(true)),
        mut_arg("concurrency", |a| a.hide(true)),
        mut_arg("commit_concurrency", |a| a.hide(true)),
        mut_arg("adopt_source", |a| a.hide(true)),
        mut_arg("output", |a| a.help("New absolute local directory for one complete snapshot")),
        after_long_help = "Preview. Reads a local or S3 raw v2 lake. Supply a reviewed window and model parameters. The output must be a new absolute local path. The qualification file selects every block and table. See docs/lending.md."
    )]
    Lending {
        /// JSON manifest with protocol, first block, parent, block hashes and parameters
        #[arg(long, value_name = "FILE")]
        qualification: std::path::PathBuf,
        #[command(flatten)]
        args: JobArgs,
    },

    /// Derive swaps and pools from decoded DEX events for one closed UTC day
    #[command(
        mut_arg("tables", |a| a.hide(true)),
        mut_arg("balances_endpoint", |a| a.hide(true)),
        mut_arg("max_seconds", |a| a.hide(true)),
        mut_arg("max_dates", |a| a.hide(true)),
        mut_arg("file_rows", |a| a.hide(true)),
        mut_arg("concurrency", |a| a.hide(true)),
        mut_arg("commit_concurrency", |a| a.hide(true)),
        mut_arg("adopt_source", |a| a.hide(true)),
        mut_arg("output", |a| a.help("Existing Protocols root containing the decoded event tables")),
        after_long_help = "Reads finalized block coverage from the raw lake and sealed events from the Protocols root. Appends per-family registries, then pools and swaps in that root. See docs/swaps.md."
    )]
    Swaps {
        /// Chain-specific JSON manifest of approved deployments, Curve assets and optional release label
        #[arg(long, value_name = "FILE")]
        factories: std::path::PathBuf,
        /// One closed UTC date, in increasing order
        #[arg(long, value_name = "YYYY-MM-DD")]
        date: String,
        #[command(flatten)]
        args: JobArgs,
    },
}

impl DeriveJob {
    /// The job's name on the command line.
    pub const fn name(&self) -> &'static str {
        match self {
            DeriveJob::Solana { .. } => "solana",
            DeriveJob::Lending { .. } => "lending",
            DeriveJob::Swaps { .. } => "swaps",
            DeriveJob::Core(_) => "core",
            DeriveJob::Daily(_) => "daily",
            DeriveJob::Protocols(_) => "protocols",
        }
    }

    /// The job's options, which every job takes alike.
    pub const fn args(&self) -> &JobArgs {
        match self {
            DeriveJob::Solana { args, .. }
            | DeriveJob::Lending { args, .. }
            | DeriveJob::Swaps { args, .. }
            | DeriveJob::Core(args)
            | DeriveJob::Daily(args)
            | DeriveJob::Protocols(args) => args,
        }
    }
}

/// `fireparq derive <job> --help` on `--aws-region`.
pub const AWS_REGION_HELP: &str = "AWS region of both roots (default: us-east-1)";

/// Options shared across derive jobs.
#[derive(Args, Clone)]
pub struct JobArgs {
    /// The raw lake to derive from, which is only read: s3://<bucket>[/<prefix>]
    /// or an absolute local directory (required)
    #[arg(
        long,
        env = "DERIVE_SOURCE",
        value_name = "ROOT",
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub source: Option<String>,

    /// The derived tables' own root, never the source, inside it or above it:
    /// s3://<bucket>[/<prefix>] or an absolute local directory (required)
    #[arg(
        long,
        env = "DERIVE_OUTPUT",
        value_name = "ROOT",
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub output: Option<String>,

    /// Only these comma-separated tables, each of which the source must be
    /// able to feed (default: every table of the job that the source can feed)
    #[arg(
        long,
        env = "DERIVE_TABLES",
        value_parser = table_list,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub tables: Option<TableList>,

    /// Core only. Use a checked Extended Firehose stream for balances.
    /// Leave unset to read the named balance tables directly from raw v2
    /// Parquet. Without a table list or endpoint, Core derives transfers.
    #[arg(
        long,
        env = "DERIVE_BALANCES_ENDPOINT",
        value_name = "URL",
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub balances_endpoint: Option<String>,

    /// Start no date after this many seconds; the dates in flight finish and
    /// the next run continues (0: no time limit)
    #[arg(
        long,
        env = "DERIVE_MAX_SECONDS",
        value_name = "SECONDS",
        default_value_t = MAX_SECONDS,
        value_parser = max_seconds,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub max_seconds: u64,

    /// Backfill, rebuild or refill at most this many dates per table in one run
    /// (daily counts every date, 0 checks only. Other jobs still follow
    /// the source's newest blocks at 0. Default: no cap)
    #[arg(
        long,
        env = "DERIVE_MAX_DATES",
        value_name = "DATES",
        value_parser = max_dates,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub max_dates: Option<DateCap>,

    /// Dates of a backfill batch derived at once; heads, refills and seals
    /// run one date at a time (a run with one 2026 Ethereum date in flight
    /// peaked at 850 MB)
    #[arg(
        long,
        env = "DERIVE_CONCURRENCY",
        value_name = "DATES",
        default_value_t = CONCURRENCY,
        value_parser = concurrency,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub concurrency: u32,

    /// Maximum independent table commits in flight for a Protocols backfill
    /// date. Other jobs require the default of one.
    #[arg(
        long,
        env = "DERIVE_COMMIT_CONCURRENCY",
        value_name = "TABLES",
        default_value_t = COMMIT_CONCURRENCY,
        value_parser = commit_concurrency,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub commit_concurrency: usize,

    /// Start another file at a block boundary (daily: an account boundary)
    /// once one holds this many rows
    #[arg(
        long,
        env = "DERIVE_FILE_ROWS",
        value_name = "ROWS",
        default_value_t = FILE_ROWS,
        value_parser = file_rows,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub file_rows: u64,

    /// Accept a source whose `blocks` table was recreated since the tables
    /// were derived from it: record the new one and continue
    #[arg(
        long,
        env = "DERIVE_ADOPT_SOURCE",
        value_parser = switch,
        hide_env_values = true,
        help_heading = "Derived tables"
    )]
    pub adopt_source: bool,

    #[command(flatten)]
    pub aws: AwsArgs,
}

impl std::fmt::Debug for JobArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `aws` holds the credentials.
        f.debug_struct("JobArgs")
            .field("source", &self.source)
            .field("output", &self.output)
            .field("tables", &self.tables)
            .field("max_seconds", &self.max_seconds)
            .field("max_dates", &self.max_dates)
            .field("concurrency", &self.concurrency)
            .field("commit_concurrency", &self.commit_concurrency)
            .field("file_rows", &self.file_rows)
            .field("adopt_source", &self.adopt_source)
            .finish_non_exhaustive()
    }
}

/// Comma-separated table names (`--tables`), trimmed; none when the value
/// was blank, which is the default selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableList(pub Vec<String>);

/// `--max-dates`: the cap, or none when the value was blank.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateCap(pub Option<u64>);

/// `--max-seconds`'s default.
pub const MAX_SECONDS: u64 = 600;
/// `--concurrency`'s default.
pub const CONCURRENCY: u32 = 2;
/// Keep commits serial unless a Protocols worker explicitly opts in.
pub const COMMIT_CONCURRENCY: usize = 1;
/// `--file-rows`'s default.
pub const FILE_ROWS: u64 = 4_000_000;

/// `--max-seconds`, `DERIVE_MAX_SECONDS`.
pub fn max_seconds(text: &str) -> Result<u64, String> {
    number_or(text, MAX_SECONDS)
}

/// `--concurrency`, `DERIVE_CONCURRENCY`. Zero is the job's to refuse.
pub fn concurrency(text: &str) -> Result<u32, String> {
    number_or(text, CONCURRENCY)
}

/// Independent table commits per Protocols backfill date.
pub fn commit_concurrency(text: &str) -> Result<usize, String> {
    number_or(text, COMMIT_CONCURRENCY)
}

/// `--file-rows`, `DERIVE_FILE_ROWS`. Zero is the job's to refuse.
pub fn file_rows(text: &str) -> Result<u64, String> {
    number_or(text, FILE_ROWS)
}

/// `--max-dates`, `DERIVE_MAX_DATES`: a blank value is no cap, which `0` is
/// not.
pub fn max_dates(text: &str) -> Result<DateCap, String> {
    match text.trim() {
        "" => Ok(DateCap(None)),
        text => text
            .parse()
            .map(|dates| DateCap(Some(dates)))
            .map_err(|error: std::num::ParseIntError| error.to_string()),
    }
}

/// `"erc20_transfers, native_transfers"`: the trimmed items that are not
/// blank. A blank value is unset, as an empty `DERIVE_TABLES` is; a value of
/// separators alone is refused, since it is not clear what it selects.
pub fn table_list(text: &str) -> Result<TableList, String> {
    if text.trim().is_empty() {
        return Ok(TableList(Vec::new()));
    }
    let names: Vec<String> = text
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect();
    if names.is_empty() {
        return Err("expected comma-separated table names".into());
    }
    Ok(TableList(names))
}

/// `--adopt-source`, `DERIVE_ADOPT_SOURCE`: on for `1`, `true`, `yes` or
/// `on`, off for `0`, `false`, `no`, `off` or a blank value, in any case.
/// Anything else is refused: a switch that accepts a recreated source must
/// not be turned on by a typo.
pub fn switch(text: &str) -> Result<bool, String> {
    match text.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "" | "0" | "false" | "no" | "off" => Ok(false),
        _ => Err("expected true or false".into()),
    }
}

/// What `fireparq derive --help` and each job's `--help` end with: the
/// settings by environment name, the exit statuses and examples.
pub const SETTINGS_HELP: &str = "\
Settings (a flag, or its environment variable; an empty value is unset):
  DERIVE_SOURCE                   --source: the raw lake that `fireparq build` writes, s3://<bucket>[/<prefix>]
                                  or an absolute local directory (required; only read)
  DERIVE_OUTPUT                   --output: the derived tables' own root, never the source, inside it or
                                  above it (required)
  DERIVE_TABLES                   --tables: comma-separated tables (default: every table the source can feed)
  DERIVE_MAX_SECONDS              Seconds after which no date is started: the dates in flight finish and
                                  the next run continues (default 600; 0: no limit)
  DERIVE_BALANCES_ENDPOINT        Optional Extended Firehose URL for Core balances. With no URL, name
                                  balance tables to read raw v2 Parquet. The default is transfers only
  DERIVE_MAX_DATES                Dates a table backfills, rebuilds or refills per run (default: no cap;
                                  0: none, the run only follows the source's newest blocks)
  DERIVE_CONCURRENCY              Dates of a backfill batch derived at once (default 2); heads, refills and
                                  seals run one date at a time. A run with one 2026 Ethereum date in flight
                                  peaked at 850 MB
  DERIVE_COMMIT_CONCURRENCY       Concurrent table commits per date for Protocols backfill (default 1)
  DERIVE_FILE_ROWS                Rows after which an output file ends at a block boundary (default 4000000)
  DERIVE_ADOPT_SOURCE             --adopt-source: accept a source whose `blocks` table was recreated
  AWS_ENDPOINT_URL_S3, AWS_REGION S3 endpoint (https; default AWS) and region (default us-east-1), of both roots
  AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
                                  Credentials (both keys required for an s3:// output; without keys, an
                                  s3:// source beside a local output is read unsigned; never printed)
S3_ENDPOINT and AWS_ENDPOINT_URL are not read: a value that differs from AWS_ENDPOINT_URL_S3 is
refused. AWS_S3_ALLOW_UNSAFE_RENAME=true is refused: every commit is a conditional put. A root with
a control character, a bucket with a character a URL's host cannot hold or named `.` or `..`, an
s3:// prefix with a character other than letters, digits, spaces and `/!$&'()+,-.:;=@_` (its
object keys would not be where the Delta log says), and a key, token or region with whitespace or a
control character (the line break that ends a Secret made from a file) are refused, never trimmed.

Exit status:
  0  Every table reached the source's newest block as the run first saw it, or was skipped because
     the source lacks its tables, or was left to another run that is ahead. An exhausted time
     budget with history still to backfill is 0 too
  1  A table failed, was refused or is inconsistent, or did not reach the source's newest block
  2  Configuration error: one config_error line, before any request. A value that is not a number,
     a list or a switch at all is a usage error instead: clap's message on stderr and no line

Examples:
  # Completed UTC days. Daily runs serially from existing Core observations.
  # --max-dates counts both catch-up and backfill dates per table.
  fireparq derive daily --source /lake/mainnet --output /lake/mainnet-core

  # The scheduled job: one run per output root at a time
  DERIVE_SOURCE=s3://eth-v1-datasets DERIVE_OUTPUT=s3://eth-core-v1-datasets fireparq derive core

  # One table between two local directories, without a time limit
  fireparq derive core --source /lake/mainnet --output /lake/mainnet-core \\
    --tables erc20_transfers --max-seconds 0

  # The protocols tier, into a root of its own: one table per event, and a table
  # whose event the chain never emitted stays empty
  DERIVE_SOURCE=s3://eth-v1-datasets DERIVE_OUTPUT=s3://eth-protocols-v1-datasets \\
    fireparq derive protocols
";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blank_numbers_are_their_defaults() {
        for text in ["", " ", "\n"] {
            assert_eq!(max_seconds(text), Ok(MAX_SECONDS));
            assert_eq!(concurrency(text), Ok(CONCURRENCY));
            assert_eq!(commit_concurrency(text), Ok(COMMIT_CONCURRENCY));
            assert_eq!(file_rows(text), Ok(FILE_ROWS));
            assert_eq!(max_dates(text), Ok(DateCap(None)));
        }
        assert_eq!(max_seconds(" 0 "), Ok(0));
        assert_eq!(max_seconds("86400"), Ok(86_400));
        // Zero reaches the job, whose `config_error` refuses it.
        assert_eq!(concurrency("0"), Ok(0));
        assert_eq!(file_rows("0"), Ok(0));
        assert_eq!(concurrency("8"), Ok(8));
        assert_eq!(file_rows("1000"), Ok(1000));
        // No cap and a cap of zero are different settings.
        assert_eq!(max_dates("0"), Ok(DateCap(Some(0))));
        assert_eq!(max_dates(" 30\n"), Ok(DateCap(Some(30))));
        assert!(max_seconds("soon").is_err());
        assert!(max_seconds("-1").is_err());
        assert!(max_seconds("1.5").is_err());
        assert!(concurrency("-2").is_err());
        assert!(concurrency("two").is_err());
        assert!(file_rows("4e6").is_err());
        assert!(max_dates("-1").is_err());
        assert!(max_dates("all").is_err());
    }

    #[test]
    fn a_blank_table_list_is_unset_and_separators_alone_are_refused() {
        assert_eq!(
            table_list(" erc20_transfers, native_transfers ,,"),
            Ok(TableList(vec![
                "erc20_transfers".into(),
                "native_transfers".into()
            ]))
        );
        assert_eq!(
            table_list("erc20_transfers"),
            Ok(TableList(vec!["erc20_transfers".into()]))
        );
        for blank in ["", " ", "\n"] {
            assert_eq!(table_list(blank), Ok(TableList(Vec::new())), "{blank:?}");
        }
        for separators in [",", " , ", ",,"] {
            assert!(table_list(separators).is_err(), "{separators:?}");
        }
    }

    #[test]
    fn a_switch_is_on_only_for_a_word_that_says_so() {
        for on in ["1", "true", "TRUE", " yes ", "on"] {
            assert_eq!(switch(on), Ok(true), "{on:?}");
        }
        for off in ["", " ", "0", "false", "False", "no", "off"] {
            assert_eq!(switch(off), Ok(false), "{off:?}");
        }
        for typo in ["ture", "2", "adopt", "y es"] {
            assert_eq!(
                switch(typo),
                Err("expected true or false".into()),
                "{typo:?}"
            );
        }
    }

    /// The summary of `derive` and the root help's own text are checked in
    /// `blocks/src/bin/main.rs`; this is the text both help pages end with.
    #[test]
    fn the_settings_help_names_every_variable_and_exit_status() {
        for name in [
            "DERIVE_SOURCE",
            "DERIVE_OUTPUT",
            "DERIVE_TABLES",
            "DERIVE_MAX_SECONDS",
            "DERIVE_MAX_DATES",
            "DERIVE_CONCURRENCY",
            "DERIVE_COMMIT_CONCURRENCY",
            "DERIVE_FILE_ROWS",
            "DERIVE_ADOPT_SOURCE",
            "AWS_ENDPOINT_URL_S3",
            "AWS_REGION",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_S3_ALLOW_UNSAFE_RENAME",
        ] {
            assert!(SETTINGS_HELP.contains(name), "{name}");
        }
        for status in ["\n  0  ", "\n  1  ", "\n  2  "] {
            assert!(SETTINGS_HELP.contains(status), "{status:?}");
        }
        // Exit status 2 is also clap's, for a value its parsers refuse.
        assert!(SETTINGS_HELP
            .contains("is a usage error instead: clap's message on stderr and no line"));
        // The concurrency is a backfill batch's, and its memory a measurement.
        assert!(SETTINGS_HELP.contains("Dates of a backfill batch derived at once (default 2)"));
        assert!(SETTINGS_HELP.contains("peaked at 850 MB"));
        // A refill counts against `--max-dates` like a backfill date.
        assert!(SETTINGS_HELP.contains("Dates a table backfills, rebuilds or refills per run"));
        // The roots' characters, as `Root::parse` refuses them.
        assert!(SETTINGS_HELP.contains("cannot hold or named `.` or `..`"));
        assert!(SETTINGS_HELP.contains("letters, digits, spaces and `/!$&'()+,-.:;=@_`"));
        assert!(!SETTINGS_HELP.contains("GiB"));
        // The defaults it states are the parsers'.
        assert!(SETTINGS_HELP.contains(&format!("(default {MAX_SECONDS}; 0: no limit)")));
        assert!(SETTINGS_HELP.contains(&format!("(default {CONCURRENCY})")));
        assert!(SETTINGS_HELP.contains(&format!("(default {FILE_ROWS})")));
        // An example of each job, each into a root of its own.
        assert!(
            SETTINGS_HELP.contains("DERIVE_OUTPUT=s3://eth-core-v1-datasets fireparq derive core")
        );
        assert!(SETTINGS_HELP.contains(
            "DERIVE_OUTPUT=s3://eth-protocols-v1-datasets \\\n    fireparq derive protocols"
        ));
    }
}
