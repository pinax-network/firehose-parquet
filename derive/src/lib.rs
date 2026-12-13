//! Derived tables from the Delta tables of a fireparq lake, the library
//! behind `fireparq derive` (#745, phase 1).
//!
//! `fireparq build` writes what Firehose delivers, one raw table per kind of
//! record. The tables people ask for first (who sent which token to whom)
//! are filters and joins over those. This crate derives them from the raw
//! lake's own Delta tables, in a separate process and into a separate root,
//! so that ingestion never waits for a decoder and a decoder fix rewrites
//! derived data only. The EVM core tier combines transfers with optional
//! balance observations projected from final Extended blocks checked against
//! the lake (`fireparq derive core`). Core can also read those inputs from
//! a private root populated by `fireparq derive inputs`. The EVM protocols tier, one
//! table per event of a DEX protocol (#762), is a second job of the same
//! kind, `fireparq derive protocols`: a job is a tier ([`tables::Tier`]),
//! the tables it selects from, and nothing else of a run differs.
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
pub mod plan;
mod run;
pub mod scan;
pub mod source;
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
    DeriveArgs, DeriveJob, JobArgs, CONCURRENCY, FILE_ROWS, MAX_SECONDS,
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

/// The private, read-only root produced by `derive inputs`.
const BALANCE_INPUTS: &str = "--balance-inputs or DERIVE_BALANCE_INPUTS";

/// The inputs job stores one potentially large payload per block.
const INPUT_FILE_ROWS: u64 = 256;

/// A run's settings, as given. An empty value is unset: clap passes an empty
/// environment value through, and [`Settings::check`] drops it. No `Debug`:
/// it holds the AWS credentials.
#[derive(Clone)]
pub struct Settings {
    /// Roll up existing Core balances instead of decoding source blocks.
    pub daily: bool,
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
    /// Core's alternative to replay, the private output of `derive inputs`.
    pub balance_inputs: Option<String>,
    /// Seconds after which no date is started; 0: no time limit.
    pub max_seconds: u64,
    /// Dates a table backfills, rebuilds or refills per run; none: no cap.
    pub max_dates: Option<u64>,
    /// Dates derived at once; at least 1.
    pub concurrency: usize,
    /// Rows after which an output file ends at a block boundary; at least 1.
    pub file_rows: u64,
    /// Accept a source whose `blocks` table was recreated (design §3.9).
    pub adopt_source: bool,
    /// One set of S3 settings for all roots.
    pub aws: AwsConfig,
}

impl Settings {
    /// The defaults: the core tier, no roots, every table, a 600 s budget,
    /// no date cap, two dates at once, files of 4,000,000 rows, no AWS
    /// settings.
    pub fn new() -> Self {
        Self {
            daily: false,
            tier: Tier::Core,
            source: None,
            output: None,
            tables: None,
            balances_endpoint: None,
            balance_inputs: None,
            max_seconds: MAX_SECONDS,
            max_dates: None,
            concurrency: CONCURRENCY as usize,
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
        self.balance_inputs = nonempty(self.balance_inputs);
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
    /// In this order: all roots, each `s3://<bucket>[/<prefix>]` or an
    /// absolute local directory, without a control character, and a bucket
    /// only of what a URL's host holds; no roots overlap; for an `s3://`
    /// root the S3 guards, with both keys for output or private balance inputs
    /// and both or neither when only the source is, then the keys, the token
    /// and the region, none of which may hold whitespace or a control
    /// character; the table names; the concurrency and the file size; then
    /// the stores.
    pub fn check(&self, env: Env<'_>) -> Result<Config, ConfigError> {
        let settings = self.clone().normalized();
        let source = Root::parse(settings.source.as_deref().unwrap_or_default(), SOURCE)?;
        let output = Root::parse(settings.output.as_deref().unwrap_or_default(), OUTPUT)?;
        apart(&output, &source)?;
        let inputs = settings.inputs_root(&source, &output)?;
        if settings.adopt_source && (settings.tier == Tier::Inputs || inputs.is_some()) {
            return Err(ConfigError(
                "balance inputs are bound to the original lake and cannot use --adopt-source"
                    .into(),
            ));
        }
        let private_s3 = inputs.as_ref().is_some_and(Root::is_s3);
        if private_s3
            && (settings.aws.aws_access_key_id.is_none()
                || settings.aws.aws_secret_access_key.is_none())
        {
            return Err(ConfigError(format!(
                "{BALANCE_INPUTS} is a private s3:// root: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
            )));
        }
        let guards = if output.is_s3() {
            Some(S3Guards {
                command: COMMAND,
                root: OUTPUT,
                credentials: Credentials::Required,
            })
        } else if private_s3 || source.is_s3() {
            // The shared guard requires complete pairs for read-only roots.
            // Only a public raw lake can be read without a pair.
            Some(S3Guards {
                command: COMMAND,
                root: if private_s3 { BALANCE_INPUTS } else { SOURCE },
                credentials: Credentials::Optional,
            })
        } else {
            None
        };
        if let Some(guards) = guards {
            guards.check(&settings.aws, env)?;
            verbatim(&settings.aws)?;
        }
        let mut tables = if settings.daily {
            if settings.tier != Tier::Core || settings.adopt_source {
                return Err(ConfigError(
                    "daily requires the original Core source and cannot adopt another lake".into(),
                ));
            }
            daily::inputs(settings.tables.as_deref())?
        } else {
            select(settings.tier, settings.tables.as_deref())?
        };
        if inputs.is_some() {
            if settings.tables.is_none() || tables.iter().any(|spec| !spec.needs_extended_stream())
            {
                return Err(ConfigError(
                    "--balance-inputs requires --tables to name only native_balances, erc20_balances or both".into()
                ));
            }
        } else if !settings.daily
            && settings.tier == Tier::Core
            && settings.tables.is_none()
            && settings.balances_endpoint.is_none()
        {
            tables.retain(|spec| !spec.needs_extended_stream());
        }
        let needs_stream = !settings.daily
            && inputs.is_none()
            && tables.iter().any(|spec| spec.needs_extended_stream());
        let stream = if needs_stream {
            let endpoint = settings.balances_endpoint.as_deref().ok_or_else(|| {
                let message = if settings.tier == Tier::Inputs {
                    "derive inputs requires --balances-endpoint or DERIVE_BALANCES_ENDPOINT"
                } else {
                    "balance tables require --balances-endpoint (DERIVE_BALANCES_ENDPOINT) \
                     or --balance-inputs (DERIVE_BALANCE_INPUTS)"
                };
                ConfigError(message.into())
            })?;
            Some(scan::balances::configuration(endpoint, env)?)
        } else {
            None
        };
        if settings.concurrency == 0 {
            return Err(ConfigError(
                "--concurrency or DERIVE_CONCURRENCY must be at least 1".into(),
            ));
        }
        if settings.file_rows == 0 {
            return Err(ConfigError(
                "--file-rows or DERIVE_FILE_ROWS must be at least 1".into(),
            ));
        }
        let source_store = read_store(&source, SOURCE, &settings.aws)?;
        let balance_inputs = inputs
            .as_ref()
            .map(|root| read_store(root, BALANCE_INPUTS, &settings.aws))
            .transpose()?;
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
            balance_inputs,
            max_seconds: (settings.max_seconds != 0).then_some(settings.max_seconds),
            max_dates: settings.max_dates,
            concurrency: settings.concurrency,
            file_rows: if settings.tier == Tier::Inputs {
                settings.file_rows.min(INPUT_FILE_ROWS)
            } else {
                settings.file_rows
            },
            adopt_source: settings.adopt_source,
            source_store,
            output_store,
            output_data,
        })
    }

    /// A saved input belongs to a separate private root and can be read
    /// only by Core. The writer always needs an Extended stream.
    fn inputs_root(&self, source: &Root, output: &Root) -> Result<Option<Root>, ConfigError> {
        let Some(value) = &self.balance_inputs else {
            return Ok(None);
        };
        if self.daily || self.tier != Tier::Core {
            return Err(ConfigError(format!(
                "{BALANCE_INPUTS} is only supported by `{COMMAND} core`"
            )));
        }
        if self.balances_endpoint.is_some() {
            return Err(ConfigError(
                "set only one of --balance-inputs and --balances-endpoint".into(),
            ));
        }
        let inputs = Root::parse(value, BALANCE_INPUTS)?;
        for (other, setting) in [(source, SOURCE), (output, OUTPUT)] {
            if inputs.overlap(other).is_some() {
                return Err(ConfigError(format!(
                    "the private balance inputs ({BALANCE_INPUTS}) overlap {setting}"
                )));
            }
        }
        Ok(Some(inputs))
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
            DeriveJob::Core(_) | DeriveJob::Daily(_) => Tier::Core,
            DeriveJob::Protocols(_) => Tier::Protocols,
            DeriveJob::Inputs(_) => Tier::Inputs,
        };
        let mut settings = Self::of(tier, args.job.args());
        settings.daily = matches!(args.job, DeriveJob::Daily(_));
        settings
    }
}

impl Settings {
    /// The settings of the job of `tier` with these options.
    fn of(tier: Tier, args: &JobArgs) -> Self {
        Self {
            daily: false,
            tier,
            source: args.source.clone(),
            output: args.output.clone(),
            tables: args.tables.as_ref().map(|tables| tables.0.clone()),
            balances_endpoint: args.balances_endpoint.clone(),
            balance_inputs: args.balance_inputs.clone(),
            max_seconds: args.max_seconds,
            max_dates: args.max_dates.and_then(|cap| cap.0),
            // One beyond `usize` is as unlimited as `usize::MAX`.
            concurrency: usize::try_from(args.concurrency).unwrap_or(usize::MAX),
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

/// A read-only Delta root, with the same S3 client policy for lake and inputs.
fn read_store(root: &Root, setting: &str, aws: &AwsConfig) -> Result<DeltaStore, ConfigError> {
    match root {
        Root::Local(path) => local_store(path, setting),
        Root::S3 { bucket, prefix } => {
            let client = s3_read_client(aws, bucket).map_err(|e| client_error(setting, &e))?;
            s3_store(bucket, prefix, client, setting)
        }
    }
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
/// its roots. Building it requested nothing.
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
    /// Saved Extended data, read only by Core and mutually exclusive with replay.
    pub(crate) balance_inputs: Option<DeltaStore>,
    /// Seconds after which no date is started; none: no time limit.
    pub max_seconds: Option<u64>,
    /// Dates a table backfills, rebuilds or refills per run; none: no cap.
    pub max_dates: Option<u64>,
    /// Dates derived at once; at least 1.
    pub concurrency: usize,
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
    if config.balance_inputs.is_some() {
        start["balance_inputs"] = json!(true);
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
