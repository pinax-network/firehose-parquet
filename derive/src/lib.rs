//! Derived tables from the Delta tables of a fireparq lake, the library
//! behind `fireparq derive` (#745, phase 1).
//!
//! `fireparq build` writes what Firehose delivers, one raw table per kind of
//! record. The tables people ask for first (who sent which token to whom)
//! are filters and joins over those. This crate derives them from the raw
//! lake's own Delta tables, in a separate process and into a separate root,
//! so that ingestion never waits for a decoder and a decoder fix rewrites
//! derived data only. The EVM core tier combines transfers with optional
//! balance observations projected from raw v2 Parquet or a final Extended
//! stream checked against the lake (`fireparq derive core`). The EVM protocols tier, one
//! table per event of a DEX protocol (#762), is a second job of the same
//! kind, `fireparq derive protocols`. The `swaps` job normalizes one closed
//! day from approved emitters or the first approved creation of each pool.
//! The bounded `fireparq derive lending`
//! replay uses a separate root and exact block hashes instead of a tier cursor.
//!
//! - [`tables`]: the tables, their decoder versions and the rules that
//!   derive their rows;
//! - [`source`]: what a run may assume of the raw lake, checked from its
//!   Delta logs;
//! - [`scan`]: reading one date of the source in block order;
//! - [`table`]: a derived table, its identity and its progress;
//! - [`writer`]: its data files;
//! - [`commit`]: the one function every commit goes through;
//! - [`plan`]: what a round does, as pure functions;
//! - `run`: the rounds, the time budget, the output lines and the exit
//!   status;
//! - `fault`: what a debug build can be asked to do to a run, for the tests
//!   of crashes and of decoder changes (never a setting, never in a release
//!   build).
//!
//! [`run_with`] runs one job: the configuration checks, `start`, the run,
//! `done`, and the exit status (0 every table reached the source's frontier,
//! 1 a table failed, was refused or fell behind, 2 configuration). [`run()`] is
//! the command, whose arguments (`firehose_parquet::cli::derive`) live beside
//! the binary's other commands. What it shares with the other jobs (the JSON
//! lines, the roots and their S3 guards, the clock) is
//! `firehose_parquet::job`.
//!
//! A run takes no owner record and no lock. Every commit is one conditional
//! put of exactly the version after the snapshot its plan was checked
//! against, and all progress is in the tables' own logs, so the log decides
//! between two runs and a killed run leaves nothing to release.
//!
//! Nothing here links DataFusion; Arrow and Parquet are delta-rs's own 59,
//! never the workspace's 60; and no serde_json feature beyond the binary's
//! is enabled (#698).

pub mod commit;
pub mod daily;
mod fault;
mod lending;
pub mod plan;
mod run;
pub mod scan;
pub mod solana;
pub mod source;
mod swaps;
pub mod table;
pub mod tables;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
pub mod writer;

use std::io::Write;
use std::sync::Arc;

use chrono::{DateTime, Datelike as _, Timelike as _};
use deltalake_core::logstore::ObjectStoreRef;
use firehose_parquet::cli::derive::{
    DeriveArgs, DeriveJob, JobArgs, COMMIT_CONCURRENCY, CONCURRENCY, FILE_ROWS, MAX_SECONDS,
};
use firehose_parquet::delta::store::{s3_data_client, s3_log_client, s3_read_client, DeltaStore};
use firehose_parquet::job::clock::{Clock, SystemClock};
use firehose_parquet::job::log::Logger;
use firehose_parquet::job::root::{Credentials, Overlap, Root, S3Guards};
use firehose_parquet::s3::AwsConfig;
use serde_json::{json, Map, Value};
use uuid::Uuid;

pub use firehose_parquet::job::{ConfigError, Env};

use crate::tables::{TableSpec, Tier};

/// The command, as its messages and the S3 guards name it.
const COMMAND: &str = "fireparq derive";

/// How the messages name the source root's setting.
const SOURCE: &str = "--source or DERIVE_SOURCE";

/// How the messages name the output root's setting.
const OUTPUT: &str = "--output or DERIVE_OUTPUT";

/// A run's settings, as given. An empty value is unset: clap passes an empty
/// environment value through, and [`Settings::check`] drops it. No `Debug`:
/// it holds the AWS credentials.
#[derive(Clone)]
pub struct Settings {
    /// Solana jobs use the inventory declared by the shared Raw mapper.
    pub solana: Option<solana::Job>,
    /// Roll up existing Core balances instead of decoding source blocks.
    pub daily: bool,
    /// A bounded, isolated lending replay. No default market or window.
    pub qualification: Option<std::path::PathBuf>,
    /// Explicit factory policy and closed date for the Protocols rollup.
    pub swaps: Option<(std::path::PathBuf, String)>,
    /// The job: the tier whose tables the run derives. Its label is the
    /// events' `mode` and the run id's prefix.
    pub tier: Tier,
    /// The raw lake, which is only read: `s3://<bucket>[/<prefix>]` or an
    /// absolute local directory; required.
    pub source: Option<String>,
    /// The derived tables' own root, in the same forms; required.
    pub output: Option<String>,
    /// The tables to derive. None or an empty list: every table the source
    /// can feed.
    pub tables: Option<Vec<String>>,
    /// Firehose gRPC URL for replaying the original Extended EVM blocks.
    pub balances_endpoint: Option<String>,
    /// Seconds after which no date is started; 0: no time limit.
    pub max_seconds: u64,
    /// Dates a table backfills, rebuilds or refills per run; none: no cap.
    pub max_dates: Option<u64>,
    /// Dates derived at once; at least 1.
    pub concurrency: usize,
    /// Maximum concurrent table commits on one Protocols backfill date.
    pub commit_concurrency: usize,
    /// Rows after which an output file ends at a block boundary; at least 1.
    pub file_rows: u64,
    /// Accept a source whose `blocks` table was recreated (design §3.9).
    pub adopt_source: bool,
    /// One set of S3 settings for both roots.
    pub aws: AwsConfig,
}

impl Settings {
    /// The defaults: the core tier, no roots, every table, a 600 s budget,
    /// no date cap, two dates at once, files of 4,000,000 rows, no AWS
    /// settings.
    pub fn new() -> Self {
        Self {
            solana: None,
            daily: false,
            qualification: None,
            swaps: None,
            tier: Tier::Core,
            source: None,
            output: None,
            tables: None,
            balances_endpoint: None,
            max_seconds: MAX_SECONDS,
            max_dates: None,
            concurrency: CONCURRENCY as usize,
            commit_concurrency: COMMIT_CONCURRENCY,
            file_rows: FILE_ROWS,
            adopt_source: false,
            aws: AwsConfig {
                aws_access_key_id: None,
                aws_secret_access_key: None,
                aws_session_token: None,
                aws_region: None,
                aws_endpoint_url: None,
            },
        }
    }

    /// Every empty value unset: an empty root is missing, an empty table
    /// list is the default selection, an empty key is no key, an empty token,
    /// region or endpoint is not sent.
    fn normalized(mut self) -> Self {
        let nonempty = |value: Option<String>| value.filter(|value| !value.is_empty());
        self.source = nonempty(self.source);
        self.output = nonempty(self.output);
        self.balances_endpoint = nonempty(self.balances_endpoint);
        self.tables = self.tables.filter(|tables| !tables.is_empty());
        let aws = &mut self.aws;
        aws.aws_access_key_id = nonempty(aws.aws_access_key_id.take());
        aws.aws_secret_access_key = nonempty(aws.aws_secret_access_key.take());
        aws.aws_session_token = nonempty(aws.aws_session_token.take());
        aws.aws_region = nonempty(aws.aws_region.take());
        aws.aws_endpoint_url = nonempty(aws.aws_endpoint_url.take());
        self
    }

    /// What the output never shows: the credentials. The logger ignores any
    /// shorter than `firehose_parquet::job::log::MIN_SECRET_CHARS`.
    fn secrets(&self) -> Vec<String> {
        let aws = &self.aws;
        [
            &aws.aws_access_key_id,
            &aws.aws_secret_access_key,
            &aws.aws_session_token,
        ]
        .into_iter()
        .flatten()
        .cloned()
        .collect()
    }

    /// The run's configuration, or the first setting that makes the run
    /// unsafe or impossible. Nothing is requested: the roots are compared
    /// lexically and the S3 clients are only built.
    ///
    /// In this order: both roots, each `s3://<bucket>[/<prefix>]` or an
    /// absolute local directory, without a control character, and a bucket
    /// only of what a URL's host holds; the output root is not the source
    /// root, inside it or above it; for an `s3://` root the S3 guards (`env`
    /// is read only for them), with both keys when the output is in a bucket
    /// and both or neither when only the source is, then the keys, the token
    /// and the region, none of which may hold whitespace or a control
    /// character; the table names; the concurrency and the file size; then
    /// the stores.
    pub fn check(&self, env: Env<'_>) -> Result<Config, ConfigError> {
        let settings = self.clone().normalized();
        let source = Root::parse(settings.source.as_deref().unwrap_or_default(), SOURCE)?;
        let output = Root::parse(settings.output.as_deref().unwrap_or_default(), OUTPUT)?;
        apart(&output, &source)?;
        if let Some(job) = &settings.solana {
            if job.incremental {
                if job.build_index {
                    return Err(ConfigError(
                        "--incremental requires solana core or protocols".into(),
                    ));
                }
                if job.max_blocks.is_none() {
                    return Err(ConfigError("--incremental requires --max-blocks".into()));
                }
                if job.allow_gaps || !job.additional.is_empty() || job.source_list.is_some() {
                    return Err(ConfigError(
                        "--incremental requires one continuous Raw v1 source without --allow-gaps, --additional-source or --source-list".into(),
                    ));
                }
                if settings.tier == Tier::Protocols && job.pool_index.is_none() {
                    return Err(ConfigError(
                        "solana protocols --incremental requires --pool-index".into(),
                    ));
                }
            } else if (job.max_blocks.is_some() || job.allow_gaps) && !job.build_index {
                return Err(ConfigError(
                    "Solana snapshots do not accept --max-blocks or --allow-gaps".into(),
                ));
            }
            if (job.pool_index.is_some() && job.build_index)
                || ((job.pool_index.is_some() || job.build_index)
                    && settings.tier != Tier::Protocols)
            {
                return Err(ConfigError("--pool-index requires solana protocols".into()));
            }
            if let Some(path) = &job.pool_index {
                let root = Root::parse(path.to_str().unwrap_or_default(), "--pool-index")?;
                if root.is_s3() {
                    return Err(ConfigError(
                        "--pool-index must be an absolute local directory".into(),
                    ));
                }
                if root.overlap(&output).is_some() || root.overlap(&source).is_some() {
                    return Err(ConfigError(
                        "--pool-index must be separate from --source and --output".into(),
                    ));
                }
            }
            if output.is_s3() && !job.incremental {
                return Err(ConfigError(
                    "Solana snapshots and pool-index require local output".into(),
                ));
            }
            if settings.daily
                || settings.qualification.is_some()
                || settings.swaps.is_some()
                || settings.adopt_source
                || settings.tables.is_some()
                || settings.balances_endpoint.is_some()
                || settings.max_dates.is_some()
                || settings.max_seconds != MAX_SECONDS
                || settings.concurrency != CONCURRENCY as usize
                || settings.commit_concurrency != COMMIT_CONCURRENCY
                || settings.file_rows != FILE_ROWS
            {
                return Err(ConfigError(
                    "Solana accepts only Solana options, --source, --output and optional S3 settings".into(),
                ));
            }
        }
        if settings.swaps.is_some()
            && (settings.tier != Tier::Protocols
                || settings.daily
                || settings.qualification.is_some()
                || settings.adopt_source
                || settings.tables.is_some()
                || settings.balances_endpoint.is_some()
                || settings.max_dates.is_some()
                || settings.max_seconds != MAX_SECONDS
                || settings.concurrency != CONCURRENCY as usize
                || settings.file_rows != FILE_ROWS)
        {
            return Err(ConfigError(
                "swaps uses only --source, --output, --date, --factories and optional S3 settings"
                    .into(),
            ));
        }
        if settings.qualification.is_some()
            && (settings.daily
                || settings.tier != Tier::Core
                || output.is_s3()
                || settings.adopt_source
                || settings.balances_endpoint.is_some()
                || settings.max_dates.is_some()
                || settings.tables.is_some()
                || settings.concurrency != CONCURRENCY as usize
                || settings.file_rows != FILE_ROWS
                || settings.max_seconds != MAX_SECONDS)
        {
            return Err(ConfigError("lending requires a new local output and uses only --qualification, --source, --output and optional S3 read settings".into()));
        }
        let guards = if output.is_s3() {
            Some(S3Guards {
                command: COMMAND,
                root: OUTPUT,
                credentials: Credentials::Required,
            })
        } else if source.is_s3() {
            // Without keys a public lake is read with unsigned requests,
            // which only a run that writes to disk may do.
            Some(S3Guards {
                command: COMMAND,
                root: SOURCE,
                credentials: Credentials::Optional,
            })
        } else {
            None
        };
        if let Some(guards) = guards {
            guards.check(&settings.aws, env)?;
            verbatim(&settings.aws)?;
        }
        let mut tables = if settings.solana.is_some() {
            Vec::new()
        } else if settings.daily {
            if settings.tier != Tier::Core || settings.adopt_source {
                return Err(ConfigError(
                    "daily requires the original Core source and cannot adopt another lake".into(),
                ));
            }
            daily::inputs(settings.tables.as_deref())?
        } else {
            select(settings.tier, settings.tables.as_deref())?
        };
        if !settings.daily && settings.tables.is_none() && settings.balances_endpoint.is_none() {
            tables.retain(|spec| !spec.needs_extended_stream());
        }
        let stream = if !settings.daily && tables.iter().any(|spec| spec.needs_extended_stream()) {
            settings
                .balances_endpoint
                .as_deref()
                .map(|endpoint| scan::balances::configuration(endpoint, env))
                .transpose()?
        } else {
            None
        };
        if settings.concurrency == 0 {
            return Err(ConfigError(
                "--concurrency or DERIVE_CONCURRENCY must be at least 1".into(),
            ));
        }
        if settings.commit_concurrency == 0 {
            return Err(ConfigError(
                "--commit-concurrency or DERIVE_COMMIT_CONCURRENCY must be at least 1".into(),
            ));
        }
        if settings.commit_concurrency != COMMIT_CONCURRENCY
            && (settings.tier != Tier::Protocols || settings.swaps.is_some())
        {
            return Err(ConfigError(
                "--commit-concurrency only applies to derive protocols".into(),
            ));
        }
        if settings.file_rows == 0 {
            return Err(ConfigError(
                "--file-rows or DERIVE_FILE_ROWS must be at least 1".into(),
            ));
        }
        let source_store = match &source {
            Root::Local(path) => local_store(path, SOURCE)?,
            Root::S3 { bucket, prefix } => {
                let client =
                    s3_read_client(&settings.aws, bucket).map_err(|e| client_error(SOURCE, &e))?;
                s3_store(bucket, prefix, client, SOURCE)?
            }
        };
        let (output_store, output_data) = match &output {
            Root::Local(path) => (local_store(path, OUTPUT)?, None),
            Root::S3 { bucket, prefix } => {
                let client = |e| client_error(OUTPUT, &e);
                let log = s3_log_client(&settings.aws, bucket).map_err(client)?;
                let data = s3_data_client(&settings.aws, bucket).map_err(client)?;
                (s3_store(bucket, prefix, log, OUTPUT)?, Some(data))
            }
        };
        Ok(Config {
            daily: settings.daily,
            tier: settings.tier,
            source,
            output,
            tables,
            tables_named: settings.tables.is_some(),
            stream,
            max_seconds: (settings.max_seconds != 0).then_some(settings.max_seconds),
            max_dates: settings.max_dates,
            concurrency: settings.concurrency,
            commit_concurrency: settings.commit_concurrency,
            file_rows: settings.file_rows,
            adopt_source: settings.adopt_source,
            source_store,
            output_store,
            output_data,
        })
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self::new()
    }
}

impl From<&DeriveArgs> for Settings {
    /// The command line's settings, every empty value unset (clap passes an
    /// empty environment value through).
    fn from(args: &DeriveArgs) -> Self {
        let tier = match &args.job {
            DeriveJob::Solana { tier, .. } => match tier {
                firehose_parquet::cli::derive::SolanaTier::Core => Tier::Core,
                firehose_parquet::cli::derive::SolanaTier::Protocols
                | firehose_parquet::cli::derive::SolanaTier::PoolIndex => Tier::Protocols,
            },
            DeriveJob::Core(_) | DeriveJob::Daily(_) | DeriveJob::Lending { .. } => Tier::Core,
            DeriveJob::Protocols(_) | DeriveJob::Swaps { .. } => Tier::Protocols,
        };
        let mut settings = Self::of(tier, args.job.args());
        if let DeriveJob::Solana {
            tier,
            pool_index,
            incremental,
            max_blocks,
            allow_gaps,
            additional_source,
            source_list,
            ..
        } = &args.job
        {
            settings.solana = Some(solana::Job {
                build_index: matches!(tier, firehose_parquet::cli::derive::SolanaTier::PoolIndex),
                pool_index: pool_index.clone(),
                incremental: *incremental,
                max_blocks: *max_blocks,
                allow_gaps: *allow_gaps,
                additional: additional_source.clone(),
                source_list: source_list.clone(),
                ..Default::default()
            });
        }
        if let DeriveJob::Lending { qualification, .. } = &args.job {
            settings.qualification = Some(qualification.clone());
        }
        settings.daily = matches!(args.job, DeriveJob::Daily(_));
        if let DeriveJob::Swaps {
            factories, date, ..
        } = &args.job
        {
            settings.swaps = Some((factories.clone(), date.clone()));
        }
        settings
    }
}

impl Settings {
    /// The settings of the job of `tier` with these options.
    fn of(tier: Tier, args: &JobArgs) -> Self {
        Self {
            solana: None,
            daily: false,
            qualification: None,
            swaps: None,
            tier,
            source: args.source.clone(),
            output: args.output.clone(),
            tables: args.tables.as_ref().map(|tables| tables.0.clone()),
            balances_endpoint: args.balances_endpoint.clone(),
            max_seconds: args.max_seconds,
            max_dates: args.max_dates.and_then(|cap| cap.0),
            // One beyond `usize` is as unlimited as `usize::MAX`.
            concurrency: usize::try_from(args.concurrency).unwrap_or(usize::MAX),
            commit_concurrency: args.commit_concurrency,
            file_rows: args.file_rows,
            adopt_source: args.adopt_source,
            aws: AwsConfig::from(&args.aws),
        }
        .normalized()
    }
}

/// Refuses an output root that is the source root, inside it or above it.
/// Each root has one program that writes its tables and its own maintenance
/// rules (a derived root is never compacted, design §9): in one tree, the
/// tables of one would fall under the rules of the other.
fn apart(output: &Root, source: &Root) -> Result<(), ConfigError> {
    let lies = match output.overlap(source) {
        None => return Ok(()),
        Some(Overlap::Equal) => "is",
        Some(Overlap::Inside) => "is inside",
        Some(Overlap::Above) => "is above",
    };
    Err(ConfigError(format!(
        "the output root ({OUTPUT}) {lies} the source root ({SOURCE}): derived tables need a root \
         of their own, apart from the raw lake"
    )))
}

/// Refuses a key, the token or the region that holds whitespace or a control
/// character, naming the variable and never the value. object_store sends
/// them as they are, in a header, the signature or the endpoint's host, and a
/// request it cannot build is a panic; a space would be signed and sent. The
/// usual cause is the line break that ends a Secret made from a file, which
/// is part of the value: it is refused, never trimmed, so that the Secret is
/// fixed rather than read differently by each program.
fn verbatim(aws: &AwsConfig) -> Result<(), ConfigError> {
    let unprintable = |value: &Option<String>| {
        value
            .as_deref()
            .is_some_and(|value| value.chars().any(|c| c.is_whitespace() || c.is_control()))
    };
    for (name, value) in [
        ("AWS_ACCESS_KEY_ID", &aws.aws_access_key_id),
        ("AWS_SECRET_ACCESS_KEY", &aws.aws_secret_access_key),
        ("AWS_SESSION_TOKEN", &aws.aws_session_token),
        ("AWS_REGION", &aws.aws_region),
    ] {
        if unprintable(value) {
            return Err(ConfigError(format!(
                "{name} holds whitespace or a control character, such as the line break that \
                 ends a Secret made from a file: the value is used as it is, never trimmed"
            )));
        }
    }
    Ok(())
}

/// The tables of `tier` that `names` selects, in the registry's order, each
/// once; without names, every table of the tier. A table of another tier is
/// no table of this job: each tier has a root of its own.
fn select(tier: Tier, names: Option<&[String]>) -> Result<Vec<&'static TableSpec>, ConfigError> {
    let known = tables::tier(tier);
    let Some(names) = names else {
        return Ok(known.iter().collect());
    };
    if let Some(unknown) = names
        .iter()
        .find(|name| !known.iter().any(|table| table.name == name.as_str()))
    {
        let derived: Vec<&str> = known.iter().map(|table| table.name).collect();
        let mode = tier.label();
        // Where the table is, when another job derives it.
        let elsewhere = tables::find(unknown).map_or_else(String::new, |table| {
            format!(
                "; `{COMMAND} {}` derives it, into a root of its own",
                table.tier.label()
            )
        });
        return Err(ConfigError(format!(
            "--tables or DERIVE_TABLES names no table of `{COMMAND} {mode}`: {unknown} (it \
             derives {}){elsewhere}",
            derived.join(", ")
        )));
    }
    Ok(known
        .iter()
        .filter(|table| names.iter().any(|name| name == table.name))
        .collect())
}

/// The store of a local root, which [`Root::parse`] made absolute.
fn local_store(path: &std::path::Path, setting: &str) -> Result<DeltaStore, ConfigError> {
    DeltaStore::local(path).map_err(|_| ConfigError(format!("{setting} is not an absolute path")))
}

/// The store of an `s3://` root through `client`. What it refuses is named:
/// the bucket, when it cannot be the host of the root's URL even at the
/// bucket's root, else the prefix. [`Root::parse`] has already refused every
/// bucket this crate knows to fail.
fn s3_store(
    bucket: &str,
    prefix: &str,
    client: ObjectStoreRef,
    setting: &str,
) -> Result<DeltaStore, ConfigError> {
    if DeltaStore::s3(bucket, "", Arc::clone(&client)).is_err() {
        return Err(ConfigError(format!(
            "{setting}: the bucket {bucket:?} cannot be the host of an s3:// URL"
        )));
    }
    DeltaStore::s3(bucket, prefix, client).map_err(|_| {
        ConfigError(format!(
            "{setting}: the s3:// prefix is not a path fireparq can address (a `\\`, `?` or `#`, \
             a segment over 255 bytes, or a control name such as .fireparq-ingest)"
        ))
    })
}

/// A client that cannot be built: its error chain. The logger redacts it.
fn client_error(setting: &str, error: &dyn std::fmt::Display) -> ConfigError {
    ConfigError(format!(
        "the S3 client of {setting} cannot be built: {error:#}"
    ))
}

/// A run's configuration once every check has passed, with the stores of
/// its two roots. Building it requested nothing.
pub struct Config {
    /// For a daily run `tables` contains the input balance specifications.
    pub daily: bool,
    /// The job: the tier of [`Config::tables`].
    pub tier: Tier,
    /// The raw lake.
    pub source: Root,
    /// The derived tables' root: not the source, inside it or above it.
    pub output: Root,
    /// The tables to derive, in the registry's order.
    pub tables: Vec<&'static TableSpec>,
    /// Whether `--tables` named them. A named table whose source tables are
    /// missing fails; under the default selection it is skipped (design
    /// D12).
    pub tables_named: bool,
    stream: Option<Arc<firehose_parquet::config::Config>>,
    /// Seconds after which no date is started; none: no time limit.
    pub max_seconds: Option<u64>,
    /// Dates a table backfills, rebuilds or refills per run; none: no cap.
    pub max_dates: Option<u64>,
    /// Dates derived at once; at least 1.
    pub concurrency: usize,
    /// Maximum concurrent table commits on one Protocols backfill date.
    pub commit_concurrency: usize,
    /// Rows after which an output file ends at a block boundary; at least 1.
    pub file_rows: u64,
    /// Accept a source whose `blocks` table was recreated (design §3.9).
    pub adopt_source: bool,
    /// The source's Delta tables. On S3 a read-only client with
    /// object_store's retries, unsigned when no key was given.
    pub source_store: DeltaStore,
    /// The derived tables' Delta logs. On S3 the log client, which sends
    /// every write once: a commit must never be resent.
    pub output_store: DeltaStore,
    /// On S3, the client the derived tables' data files go through, which
    /// retries: their names are unique. Never a commit.
    output_data: Option<ObjectStoreRef>,
}

impl Config {
    /// The output root as the run opens, creates and writes its tables: the
    /// logs through [`Config::output_store`], the data files through the
    /// retried data client when the root is in a bucket.
    pub fn output_root(&self) -> table::Output {
        let data = match (&self.output_data, &self.output) {
            (Some(data), Root::S3 { prefix, .. }) => Some((Arc::clone(data), prefix.clone())),
            _ => None,
        };
        table::Output::new(self.output_store.clone(), data)
    }

    /// Where `table`'s data files are written and deleted: on S3 the retried
    /// data client under `<prefix>/<table>`, on disk `own`, the table's own
    /// store (`DeltaTable::object_store`).
    pub fn data_store(&self, table: &str, own: ObjectStoreRef) -> ObjectStoreRef {
        self.output_root().data_store(table, own)
    }
}

/// What a run needs from its process: injected by tests.
pub struct Runtime<'a> {
    /// The time budget's clock and the wall clock of what the run records.
    pub clock: Arc<dyn Clock>,
    /// The environment, read for the S3 guards (`AWS_S3_ALLOW_UNSAFE_RENAME`,
    /// and the `S3_ENDPOINT` and `AWS_ENDPOINT_URL` this job does not read).
    pub env: Env<'a>,
}

impl<'a> Runtime<'a> {
    /// The process's clocks, and `env` as the environment.
    pub fn system(env: Env<'a>) -> Self {
        Self {
            clock: Arc::new(SystemClock::new()),
            env,
        }
    }
}

/// `<mode>-<UTC %Y%m%dT%H%M%SZ>-<6 lowercase hex>`.
fn run_id(mode: &str, now_micros: i64) -> String {
    let moment = DateTime::from_timestamp_micros(now_micros).unwrap_or(DateTime::UNIX_EPOCH);
    let random = Uuid::new_v4().simple().to_string();
    format!(
        "{mode}-{:04}{:02}{:02}T{:02}{:02}{:02}Z-{}",
        moment.year(),
        moment.month(),
        moment.day(),
        moment.hour(),
        moment.minute(),
        moment.second(),
        &random[..6]
    )
}

/// `fireparq derive`: runs the command line's job on the process's clocks,
/// writing JSON lines to `out`; the exit status. `env` is read only for the
/// S3 guards.
pub async fn run(args: &DeriveArgs, env: Env<'_>, out: Box<dyn Write + Send>) -> i32 {
    run_with(Settings::from(args), Runtime::system(env), out).await
}

/// Runs the job of `settings`, writing JSON lines to `out`: the exit status.
///
/// The configuration is checked before any request ([`Settings::check`]): a
/// failure is one `config_error` line and exit status 2. Then `start`, with
/// the settings in effect and each table's decoder version, the run, and
/// `done`: exit 0 when every selected table reached the source's frontier as
/// the run first saw it (or was skipped, or left to a run that is ahead), 1
/// otherwise.
pub async fn run_with(settings: Settings, rt: Runtime<'_>, out: Box<dyn Write + Send>) -> i32 {
    let started = rt.clock.monotonic();
    let settings = settings.normalized();
    let log = Logger::new(out, settings.secrets());
    let config = match settings.check(rt.env) {
        Ok(config) => config,
        Err(error) => {
            log.emit("config_error", json!({"message": error.0}));
            return 2;
        }
    };
    if let Some(job) = &settings.solana {
        return solana::execute(job, &settings, config, rt.env, &log).await;
    }
    if let Some((path, date)) = &settings.swaps {
        return swaps::execute(
            &config,
            path,
            date,
            &log,
            &run_id("swaps", rt.clock.now_micros()),
        )
        .await;
    }
    if let Some(path) = &settings.qualification {
        return lending::execute(&config, path, &log).await;
    }
    if config.daily {
        return daily::execute(&config, &rt, &log, started).await;
    }
    // What a debug build was asked to do to the run (`fault`): nothing in a
    // release build, and a value that names nothing is refused like a setting.
    let faults = match fault::Faults::read(rt.env, &config.tables) {
        Ok(faults) => faults,
        Err(error) => {
            log.emit("config_error", json!({"message": error.0}));
            return 2;
        }
    };
    let mode = config.tier.label();
    let run_id = run_id(mode, rt.clock.now_micros());
    let names: Vec<&str> = config.tables.iter().map(|table| table.name).collect();
    let decoder_versions: Map<String, Value> = config
        .tables
        .iter()
        .map(|table| {
            let version = faults.spec(table).decoder_version;
            (table.name.to_owned(), json!(version))
        })
        .collect();
    let mut start = json!({
        "version": env!("CARGO_PKG_VERSION"),
        "run_id": run_id,
        "mode": mode,
        "source": config.source.to_string(),
        "output": config.output.to_string(),
        "tables": names,
        "tables_named": config.tables_named,
        "decoder_versions": decoder_versions,
        "max_seconds": config.max_seconds.unwrap_or(0),
        "max_dates": config.max_dates,
        "concurrency": config.concurrency,
        "file_rows": config.file_rows,
        "adopt_source": config.adopt_source,
        "deltalake": deltalake_core::crate_version(),
    });
    if config.commit_concurrency != COMMIT_CONCURRENCY {
        start["commit_concurrency"] = json!(config.commit_concurrency);
    }
    // Only a run that was asked for a fault says so.
    if let Some(debug) = faults.describe() {
        start["debug_faults"] = debug;
    }
    log.emit("start", start);
    run::execute(&config, &rt, &log, &run_id, started, &faults).await
}

#[cfg(test)]
mod tests;
