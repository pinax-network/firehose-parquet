//! The Delta maintenance job of a fireparq lake (#643,
//! `docs/design/delta-lake.md` §9), run as `fireparq maintenance`: one binary
//! and one version with the writer.
//!
//! Compaction and cleanup of fireparq's Delta tables are platform-side policy:
//! this job runs on a schedule, a Kubernetes CronJob in
//! `deploy/examples/delta-maintenance-cronjob.yaml`, with delta-rs
//! (`deltalake-core` 1.0.0) for VACUUM, checkpoints and log cleanup, and its
//! own compaction ([`compact`]), which keeps the writer's row order. It is safe
//! beside a running `fireparq build`: fireparq's commits are blind appends that
//! rebase over OPTIMIZE, and VACUUM follows the rule of design §4.1. Two runs
//! of one lake at once are safe too, if wasteful: of two compactions of a
//! date, the second to commit is a conflict (#717, [`compact`]). Every step is
//! idempotent, so a failed or conflicting run is simply repeated by the next
//! one.
//!
//! For each table, in this order:
//!
//! 1. OPTIMIZE (compact) each closed `date` partition, to the table's
//!    `delta.targetFileSize`, keeping the rows in the order `fireparq build`
//!    wrote them ([`compact`]): writer parts are concatenated in block order,
//!    and a file an earlier compaction left out of that order (delta-rs's
//!    OPTIMIZE, up to 1.0.5) is sorted back into it, a few dates per run. A
//!    date is closed once `blocks` holds a later date: `blocks` commits last in
//!    every fireparq transaction, so every earlier date is complete in every
//!    table. The compacted files keep fireparq's dataset-level footer metadata
//!    ([`carried_metadata`]). A table whose property
//!    `fireparq.maintenance.optimize` is `false` ([`OPTIMIZE_PROPERTY`]) is
//!    never compacted, whatever `OPTIMIZE` and `OPTIMIZE_DATES` say: its own
//!    writer is the only program that adds or removes its data files (the
//!    derived tables of `fireparq derive`). Its line says so
//!    (`optimize_skipped`), and the steps below still run.
//! 2. VACUUM. Lite (the default) deletes only files that a `remove` tombstone
//!    older than the retention names, and never a part that fireparq
//!    published but has not committed yet. Full (`FULL_VACUUM=1`, weekly)
//!    also deletes untracked files older than the retention, so it runs only
//!    with the enforced retention of at least 168 h
//!    (`delta.deletedFileRetentionDuration`). It never deletes the table's
//!    top-level `metadata/` directory ([`ICEBERG_METADATA_DIR`]), the Iceberg
//!    metadata of an Apache XTable sync: delta-rs plans it (a dry run), and
//!    the job deletes the other planned files itself, without delta-rs's
//!    `VACUUM START` and `VACUUM END` commits. A lite VACUUM whose
//!    `VACUUM START` or `VACUUM END` commit loses to a concurrent commit (a
//!    writer that replaced files of the table meanwhile, as `fireparq
//!    derive` does) is a conflict like a lost compaction race, not a failure:
//!    the next run vacuums. `VACUUM=0` skips this step
//!    (#702): a lite VACUUM with a retention below the table's deletes again,
//!    every run, the files of every tombstone between the two ages, so
//!    frequent runs leave it to a daily one.
//! 3. A checkpoint, after VACUUM: a checkpoint drops expired tombstones, so a
//!    lite VACUUM after it would never see them and their files would stay as
//!    orphans. The checkpoint is skipped when VACUUM failed, and no OPTIMIZE
//!    or VACUUM commit writes one on its own. A run with `VACUUM=0`
//!    checkpoints too: its checkpoint drops only tombstones older than
//!    `delta.deletedFileRetentionDuration` (7 days), whose files the daily
//!    VACUUM (24 h) deleted days before.
//! 4. Log cleanup: commits older than `delta.logRetentionDuration` behind a
//!    checkpoint.
//!
//! A table that does not exist yet (the writer has not created it) is
//! skipped, not failed (#680).
//!
//! Settings are environment variables ([`Settings::from_env`]; credentials
//! are read, never printed):
//!
//! - `LAKE_ROOT`: the dataset root, `s3://bucket[/prefix]` or a local path;
//!   or `LAKE_BUCKET`, shorthand for `s3://<bucket>` (a lake at the bucket
//!   root).
//! - `LAKE_TABLES` (required): comma-separated table names, for example
//!   `blocks,transactions,logs`.
//! - S3: `S3_ENDPOINT` (for example the in-cluster RGW URL), `AWS_REGION`
//!   (default `us-east-1`), `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
//!   optional `AWS_SESSION_TOKEN`, `AWS_ALLOW_HTTP` (default `false`) and
//!   `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` (default `false`, path-style). Log
//!   commits use conditional puts (`If-None-Match: *`), and no request sends
//!   `If-Match`; `SSL_CERT_FILE` names a private CA.
//!   `AWS_S3_ALLOW_UNSAFE_RENAME` is refused.
//! - `OPTIMIZE`: `0` skips OPTIMIZE (default `1`). With `VACUUM=0` the run
//!   only checkpoints and cleans up the log: for frequent runs beside a
//!   compaction run that takes hours.
//! - `VACUUM`: `0` skips VACUUM (default `1`); refused with `FULL_VACUUM=1`.
//!   For the frequent runs beside a daily VACUUM, when `VACUUM_RETENTION_HOURS`
//!   is below the table's `delta.deletedFileRetentionDuration`.
//! - `FULL_VACUUM`: `1` for a full VACUUM (default `0`, lite).
//! - `VACUUM_RETENTION_HOURS`: default the table's
//!   `delta.deletedFileRetentionDuration` (7 days). A lite VACUUM may go
//!   lower, which only shortens how long readers of older snapshots find
//!   removed files; a full VACUUM refuses anything below 168.
//! - `OPTIMIZE_DATES`: `closed` (default) or `all`, which also compacts the
//!   open date (safe beside the writer, but repeated every run; for a lake
//!   whose writer has stopped).
//! - `OPTIMIZE_TARGET_SIZE`: bytes, default the table's `delta.targetFileSize`.
//! - `OPTIMIZE_ZSTD_LEVEL`: default 3, as fireparq writes.
//! - `OPTIMIZE_REPAIR_DATES`: how many dates per table a run sorts back into
//!   the writer's order (default 1; `0` repairs none). New dates are never
//!   sorted, only concatenated.
//! - `OPTIMIZE_REPAIR_WINDOW_BYTES`: uncompressed bytes a repair sorts at once
//!   (default 256 MiB); memory peaks at about three times as much.
//! - `OPTIMIZE_CONCURRENT_DATES`: dates of a table compacted at once, each its
//!   own commit (default 1, at most [`MAX_CONCURRENT_DATES`]); memory grows
//!   with it ([`dates`]).
//! - `DRY_RUN`: `1` reports the plan and the files VACUUM would delete, and
//!   changes nothing.
//!
//! Output ([`run`]): one JSON object per line on stdout (`start`, a `date` or
//! `date_error` line as each date commits or fails, one `table` or `skipped`
//! line per table, `done`). Exit status: 0 when every table was
//! maintained or skipped (a lost commit race is reported as a conflict and
//! left to the next run), 1 when a table failed, 2 for a configuration error.

pub mod compact;
mod dates;
pub mod row_order;
mod s3_deletes;

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use deltalake_core::checkpoints::{cleanup_metadata, create_checkpoint};
use deltalake_core::kernel::transaction::{CommitProperties, TransactionError};
use deltalake_core::logstore::{
    default_logstore, logstore_factories, logstore_with, LogStore, LogStoreFactory, LogStoreRef,
    StorageConfig,
};
use deltalake_core::operations::vacuum::VacuumMode;
use deltalake_core::parquet::basic::{Compression, ZstdLevel};
use deltalake_core::parquet::errors::ParquetError;
use deltalake_core::parquet::file::metadata::{FooterTail, KeyValue, ParquetMetaDataReader};
use deltalake_core::parquet::file::properties::WriterProperties;
use deltalake_core::parquet::file::FOOTER_SIZE;
use deltalake_core::table::config::TablePropertiesExt as _;
use deltalake_core::{DeltaResult, DeltaTable, DeltaTableError};
use futures::stream::{self, StreamExt};
use futures::FutureExt as _;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStore};
use serde_json::{json, Map, Value};
use url::Url;

/// A full VACUUM deletes untracked files, so it never runs with a shorter
/// retention (design §4.1).
pub const MIN_FULL_VACUUM_HOURS: u64 = 168;

/// The top-level directory of a table where an Apache XTable sync writes the
/// table's Iceberg metadata (`*.metadata.json`, `snap-*.avro`, manifests and
/// `version-hint.text`), beside `_delta_log/` and over the same Parquet
/// files. Delta never writes there (the data is under `date=<day>/`), but
/// delta-rs's full VACUUM takes every file that the log does not name, outside
/// `_` and `.` directories, for an orphan: the job never deletes it.
pub const ICEBERG_METADATA_DIR: &str = "metadata";

/// The prefix of fireparq's dataset-level footer metadata (chain, endpoint,
/// block type, encodings, version, ...), which a compaction carries over. Its
/// per-part `fireparq.ingest.*` provenance (ordinals, transaction, stream)
/// describes the parts being merged, not the compacted file, and is not.
pub const CARRIED_METADATA_PREFIX: &str = "firehose-parquet.";

/// The most dates of a table that `OPTIMIZE_CONCURRENT_DATES` compacts at
/// once.
pub const MAX_CONCURRENT_DATES: u64 = 64;

/// Writer family in Delta table metadata. A table name can be shared by
/// families with different source positions.
const BLOCK_TYPE_PROPERTY: &str = "fireparq.blockType";

/// Table property (`metaData.configuration`): `false` turns OPTIMIZE off for
/// the table, whatever `OPTIMIZE` and `OPTIMIZE_DATES` say. It is for a table
/// whose data files only its own writer may add or remove: a derived table of
/// `fireparq derive`, whose files carry tags, footer keys and Bloom filters
/// that a compaction would drop. VACUUM, the checkpoint and the log cleanup
/// still run on such a table.
pub const OPTIMIZE_PROPERTY: &str = "fireparq.maintenance.optimize";

/// The value of [`OPTIMIZE_PROPERTY`] that turns OPTIMIZE off.
pub const OPTIMIZE_OFF: &str = "false";

/// Footers read at once while planning a compaction.
const FOOTER_READS: usize = 16;

/// Where the job reads its settings: the process environment in the binary,
/// an explicit map in tests. `None` is an unset variable.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// A setting that makes the job unsafe or incomplete: exit status 2.
#[derive(Debug)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn config<T>(message: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(message.into()))
}

fn var(env: Env<'_>, name: &str, default: &str) -> String {
    env(name).unwrap_or_else(|| default.to_string())
}

fn flag(env: Env<'_>, name: &str, default: &str) -> Result<bool, ConfigError> {
    let value = var(env, name, default).trim().to_lowercase();
    // An empty value is unset: `VACUUM=` must not turn VACUUM off.
    let value = if value.is_empty() {
        default.to_string()
    } else {
        value
    };
    match value.as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => config(format!("{name} must be 0 or 1, got '{value}'")),
    }
}

fn integer(
    env: Env<'_>,
    name: &str,
    minimum: u64,
    maximum: Option<u64>,
) -> Result<Option<u64>, ConfigError> {
    let value = var(env, name, "").trim().to_string();
    if value.is_empty() {
        return Ok(None);
    }
    let Ok(number) = value.parse::<i128>() else {
        return config(format!("{name} must be an integer, got '{value}'"));
    };
    if number < i128::from(minimum) || maximum.is_some_and(|maximum| number > i128::from(maximum)) {
        let maximum = maximum.map_or("...".to_string(), |maximum| maximum.to_string());
        return config(format!(
            "{name} must be in [{minimum}, {maximum}], got {number}"
        ));
    }
    u64::try_from(number)
        .map(Some)
        .or_else(|_| config(format!("{name} is too large: {number}")))
}

/// The S3 client settings of a lake.
#[derive(Clone, Debug, Default)]
pub struct S3Options {
    pub region: String,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    /// For example the in-cluster RGW URL; `None` is AWS.
    pub endpoint: Option<String>,
    pub allow_http: bool,
    pub virtual_hosted_style_request: bool,
}

#[derive(Clone, Debug)]
enum Root {
    /// An absolute directory.
    Local(PathBuf),
    /// `s3://<bucket>/<prefix>`; `prefix` has no leading or trailing `/`.
    S3 { bucket: String, prefix: String },
}

/// The Delta tables below one dataset root, opened through delta-rs's
/// default log store: conditional-create commits (`If-None-Match: *` on S3,
/// a no-clobber hard link on local disk), as fireparq commits.
#[derive(Clone)]
pub struct Lake {
    root: Root,
    store: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for Lake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Lake({:?})", self.root)
    }
}

impl Lake {
    /// The tables below a local directory (made absolute, need not exist).
    pub fn local(root: &Path) -> std::io::Result<Self> {
        Ok(Self {
            root: Root::Local(std::path::absolute(root)?),
            store: Arc::new(LocalFileSystem::new()),
        })
    }

    /// The tables below `s3://<bucket>/<prefix>`. TLS trusts the platform's
    /// roots, or only `SSL_CERT_FILE`'s when it is set (rustls-native-certs).
    pub fn s3(bucket: &str, prefix: &str, options: &S3Options) -> Result<Self, String> {
        let client = ClientOptions::new().with_allow_http(options.allow_http);
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(&options.region)
            // Log commits with `If-None-Match: *`; no DynamoDB lock.
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_virtual_hosted_style_request(options.virtual_hosted_style_request);
        if let Some(key) = &options.access_key_id {
            builder = builder.with_access_key_id(key);
        }
        if let Some(secret) = &options.secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }
        if let Some(token) = &options.session_token {
            builder = builder.with_token(token);
        }
        if let Some(endpoint) = &options.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        // RGW can acknowledge a delete before it finishes the per-key results.
        // Only the delete stream needs more time to consume the response.
        let deletes = builder
            .clone()
            .with_client_options(client.clone().with_timeout(Duration::from_secs(120)))
            .build()
            .map_err(|error| format!("building the S3 delete client: {error}"))?;
        let store = builder
            .with_client_options(client)
            .build()
            .map_err(|error| format!("building the S3 client: {error}"))?;
        Ok(Self {
            root: Root::S3 {
                bucket: bucket.to_string(),
                prefix: prefix.trim_matches('/').to_string(),
            },
            store: Arc::new(s3_deletes::BoundedDeletes {
                inner: Arc::new(store),
                deletes: Arc::new(deletes),
            }),
        })
    }

    /// The URL of `table`'s Delta table: `<root>/<table>/`.
    pub fn table_url(&self, table: &str) -> DeltaResult<Url> {
        let url = match &self.root {
            Root::Local(root) => Url::from_directory_path(root.join(table)).map_err(|()| {
                DeltaTableError::InvalidTableLocation(format!("{}", root.join(table).display()))
            })?,
            Root::S3 { bucket, prefix } if prefix.is_empty() => {
                Url::parse(&format!("s3://{bucket}/{table}/"))
                    .map_err(|error| DeltaTableError::InvalidTableLocation(error.to_string()))?
            }
            Root::S3 { bucket, prefix } => Url::parse(&format!("s3://{bucket}/{prefix}/{table}/"))
                .map_err(|error| DeltaTableError::InvalidTableLocation(error.to_string()))?,
        };
        Ok(url)
    }

    /// The log store of `table`, which need not exist yet.
    pub fn log_store(&self, table: &str) -> DeltaResult<LogStoreRef> {
        let url = self.table_url(table)?;
        if matches!(self.root, Root::S3 { .. }) {
            register_s3_log_store();
        }
        logstore_with(Arc::clone(&self.store), &url, StorageConfig::default())
    }

    /// Opens `table` at its latest version.
    pub async fn open(&self, table: &str) -> DeltaResult<DeltaTable> {
        let mut table = DeltaTable::new(self.log_store(table)?);
        table.load().await?;
        Ok(table)
    }
}

/// delta-rs's `DefaultLogStore` (conditional-put commits) for `s3://` URLs:
/// without `deltalake-aws` (and its AWS SDK) delta-rs registers none.
struct ConditionalPutLogStoreFactory;

impl LogStoreFactory for ConditionalPutLogStoreFactory {
    fn with_options(
        &self,
        prefixed_store: Arc<dyn ObjectStore>,
        root_store: Arc<dyn ObjectStore>,
        location: &Url,
        options: &StorageConfig,
    ) -> DeltaResult<Arc<dyn LogStore>> {
        Ok(default_logstore(
            prefixed_store,
            root_store,
            location,
            options,
        ))
    }
}

fn register_s3_log_store() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        logstore_factories().insert(
            Url::parse("s3://").expect("static scheme"),
            Arc::new(ConditionalPutLogStoreFactory),
        );
    });
}

/// The job's settings, from the environment.
#[derive(Debug)]
pub struct Settings {
    /// `LAKE_ROOT` without a trailing `/`, or `s3://<LAKE_BUCKET>`.
    pub root: String,
    pub tables: Vec<String>,
    /// `OPTIMIZE=0` skips step 1: with `VACUUM=0`, a checkpoint-only run.
    pub optimize: bool,
    /// `VACUUM=0` skips step 2 (#702).
    pub vacuum: bool,
    pub full_vacuum: bool,
    pub dry_run: bool,
    pub retention_hours: Option<u64>,
    pub optimize_all_dates: bool,
    pub target_size: Option<u64>,
    pub zstd_level: i32,
    pub repair_dates: u64,
    pub repair_window_bytes: u64,
    /// `OPTIMIZE_CONCURRENT_DATES`: dates of a table compacted at once.
    pub concurrent_dates: u64,
    s3: Option<S3Options>,
    secrets: Vec<String>,
}

impl Settings {
    /// Reads and checks every setting; nothing is requested yet.
    pub fn from_env(env: Env<'_>) -> Result<Self, ConfigError> {
        let root = var(env, "LAKE_ROOT", "").trim().to_string();
        let bucket = var(env, "LAKE_BUCKET", "").trim().to_string();
        if root.is_empty() == bucket.is_empty() {
            return config("set exactly one of LAKE_ROOT and LAKE_BUCKET");
        }
        let root = if root.is_empty() {
            format!("s3://{bucket}")
        } else {
            root
        };
        let is_s3 = root.starts_with("s3://");
        let root = root.trim_end_matches('/').to_string();
        let no_bucket = is_s3 && root.len() <= "s3://".len();
        if (root.contains("://") && !is_s3) || no_bucket {
            return config("LAKE_ROOT must be s3://bucket[/prefix] or a local path");
        }
        let tables: Vec<String> = var(env, "LAKE_TABLES", "")
            .split(',')
            .map(str::trim)
            .filter(|table| !table.is_empty())
            .map(str::to_string)
            .collect();
        if tables.is_empty() {
            return config("LAKE_TABLES must name the tables, for example blocks,transactions");
        }
        for table in &tables {
            if !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return config(format!("not a table name: '{table}'"));
            }
        }
        let optimize = flag(env, "OPTIMIZE", "1")?;
        let vacuum = flag(env, "VACUUM", "1")?;
        let full_vacuum = flag(env, "FULL_VACUUM", "0")?;
        if full_vacuum && !vacuum {
            return config("FULL_VACUUM=1 runs a VACUUM: it needs VACUUM=1");
        }
        let dry_run = flag(env, "DRY_RUN", "0")?;
        let retention_hours = integer(env, "VACUUM_RETENTION_HOURS", 0, None)?;
        if full_vacuum && retention_hours.is_some_and(|hours| hours < MIN_FULL_VACUUM_HOURS) {
            return config(format!(
                "a full VACUUM deletes untracked files, including parts fireparq has not \
                 committed yet, so it needs VACUUM_RETENTION_HOURS >= {MIN_FULL_VACUUM_HOURS}"
            ));
        }
        let dates = var(env, "OPTIMIZE_DATES", "closed").trim().to_lowercase();
        if dates != "closed" && dates != "all" {
            return config(format!(
                "OPTIMIZE_DATES must be closed or all, got '{dates}'"
            ));
        }
        let target_size = integer(env, "OPTIMIZE_TARGET_SIZE", 1, None)?;
        let zstd_level = integer(env, "OPTIMIZE_ZSTD_LEVEL", 1, Some(22))?.unwrap_or(3);
        let repair_dates = integer(env, "OPTIMIZE_REPAIR_DATES", 0, None)?.unwrap_or(1);
        let repair_window_bytes =
            integer(env, "OPTIMIZE_REPAIR_WINDOW_BYTES", 1 << 20, None)?.unwrap_or(256 << 20);
        let concurrent_dates = integer(
            env,
            "OPTIMIZE_CONCURRENT_DATES",
            1,
            Some(MAX_CONCURRENT_DATES),
        )?
        .unwrap_or(1);
        let mut settings = Self {
            root,
            tables,
            optimize,
            vacuum,
            full_vacuum,
            dry_run,
            retention_hours,
            optimize_all_dates: dates == "all",
            target_size,
            zstd_level: zstd_level as i32,
            repair_dates,
            repair_window_bytes,
            concurrent_dates,
            s3: None,
            secrets: Vec::new(),
        };
        if is_s3 {
            settings.s3 = Some(settings.s3_options(env)?);
        }
        Ok(settings)
    }

    fn s3_options(&mut self, env: Env<'_>) -> Result<S3Options, ConfigError> {
        if flag(env, "AWS_S3_ALLOW_UNSAFE_RENAME", "0")? {
            return config("AWS_S3_ALLOW_UNSAFE_RENAME is unsafe beside a running writer");
        }
        let key = var(env, "AWS_ACCESS_KEY_ID", "");
        let secret = var(env, "AWS_SECRET_ACCESS_KEY", "");
        if key.is_empty() || secret.is_empty() {
            return config(
                "maintenance writes to S3: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY",
            );
        }
        let allow_http = flag(env, "AWS_ALLOW_HTTP", "false")?;
        let virtual_hosted_style_request = flag(env, "AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false")?;
        self.secrets = vec![key.clone(), secret.clone()];
        let token = var(env, "AWS_SESSION_TOKEN", "");
        let session_token = (!token.is_empty()).then(|| {
            self.secrets.push(token.clone());
            token
        });
        let endpoint = var(env, "S3_ENDPOINT", "").trim().to_string();
        Ok(S3Options {
            region: var(env, "AWS_REGION", "us-east-1"),
            access_key_id: Some(key),
            secret_access_key: Some(secret),
            session_token,
            endpoint: (!endpoint.is_empty()).then_some(endpoint),
            allow_http,
            virtual_hosted_style_request,
        })
    }

    /// The lake at [`Settings::root`].
    pub fn lake(&self) -> Result<Lake, ConfigError> {
        match (&self.s3, self.root.strip_prefix("s3://")) {
            (Some(options), Some(location)) => {
                let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
                Lake::s3(bucket, prefix, options).map_err(|error| ConfigError(self.redact(&error)))
            }
            _ => Lake::local(Path::new(&self.root))
                .map_err(|error| ConfigError(format!("LAKE_ROOT: {error}"))),
        }
    }

    /// `text` with every credential replaced by `***`.
    pub fn redact(&self, text: &str) -> String {
        let mut text = text.to_string();
        for secret in &self.secrets {
            text = text.replace(secret.as_str(), "***");
        }
        text
    }
}

/// `delta.deletedFileRetentionDuration` in hours (default 7 days), or `None`
/// when it is not an `interval <n> <unit>` value.
fn table_retention_hours(configuration: &HashMap<String, String>) -> Option<f64> {
    let value = configuration
        .get("delta.deletedFileRetentionDuration")
        .map_or("interval 7 days", String::as_str);
    let value = value.to_lowercase();
    let mut words = value.split_whitespace();
    if words.next()? != "interval" {
        return None;
    }
    let number = words.next()?;
    if number.is_empty() || !number.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let number: f64 = number.parse().ok()?;
    let unit = words.next()?;
    if words.next().is_some() {
        return None;
    }
    let hours = match unit.strip_suffix('s').unwrap_or(unit) {
        "second" => 1.0 / 3600.0,
        "minute" => 1.0 / 60.0,
        "hour" => 1.0,
        "day" => 24.0,
        "week" => 168.0,
        _ => return None,
    };
    Some(number * hours)
}

/// What a table's [`OPTIMIZE_PROPERTY`] says.
#[derive(Debug, PartialEq, Eq)]
enum TableOptimize {
    /// Absent or `true`: the run's settings decide.
    On,
    /// `false`: the table is never compacted.
    Off,
    /// Anything else, as it is written. The table is not compacted either:
    /// whoever set the property meant something by it, and a compaction
    /// cannot be undone.
    Unknown(String),
}

fn table_optimize(configuration: &HashMap<String, String>) -> TableOptimize {
    let Some(value) = configuration.get(OPTIMIZE_PROPERTY) else {
        return TableOptimize::On;
    };
    match value.trim().to_lowercase().as_str() {
        "true" => TableOptimize::On,
        OPTIMIZE_OFF => TableOptimize::Off,
        _ => TableOptimize::Unknown(value.clone()),
    }
}

/// The number of active files per `date` partition.
fn active_files_per_date(table: &DeltaTable) -> DeltaResult<BTreeMap<String, u64>> {
    let snapshot = table.snapshot()?;
    let files = snapshot.log_data();
    let mut counts = BTreeMap::new();
    if files.num_files() == 0 {
        return Ok(counts);
    }
    if !snapshot
        .metadata()
        .partition_columns()
        .iter()
        .any(|column| column == "date")
    {
        return Err(DeltaTableError::Generic(
            "the table is not partitioned by date".into(),
        ));
    }
    for file in files.iter() {
        let date = file
            .partition_values_map()
            .get("date")
            .cloned()
            .flatten()
            .unwrap_or_else(|| "None".into());
        *counts.entry(date).or_insert(0) += 1;
    }
    Ok(counts)
}

/// The footer metadata of a compaction of `date`: each `firehose-parquet.*`
/// key with the same value in every file of the date that has it. A key whose
/// values differ (for example
/// `firehose-parquet.version` on a day that spans a writer upgrade) is left
/// out; a file without the key (compacted before the job kept metadata) does
/// not drop it. delta-rs's OPTIMIZE writes new files with its own writer and
/// would keep none of it.
pub async fn carried_metadata(table: &DeltaTable, date: &str) -> DeltaResult<Vec<KeyValue>> {
    let snapshot = table.snapshot()?;
    let files: Vec<_> = snapshot
        .log_data()
        .iter()
        .filter(|file| {
            file.partition_values_map()
                .get("date")
                .cloned()
                .flatten()
                .is_some_and(|value| value == date)
        })
        .map(|file| (file.object_store_path(), file.size()))
        .collect();
    let store = table.object_store();
    let mut footers = stream::iter(files.into_iter().map(|(path, size)| {
        let store = store.clone();
        async move { footer_metadata(store.as_ref(), &path, size).await }
    }))
    .buffer_unordered(FOOTER_READS);
    let mut files = Vec::new();
    while let Some(pairs) = footers.next().await {
        files.push(pairs?);
    }
    Ok(agreed_metadata(files))
}

/// The carried footer metadata of files with these `firehose-parquet.*`
/// pairs: each key with one value among the files that have it.
fn agreed_metadata(files: Vec<Vec<(String, String)>>) -> Vec<KeyValue> {
    // Some(value) while every file with the key agrees; None once two differ.
    let mut agreed: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (key, value) in files.into_iter().flatten() {
        agreed
            .entry(key)
            .and_modify(|seen| {
                if seen.as_ref() != Some(&value) {
                    *seen = None;
                }
            })
            .or_insert(Some(value));
    }
    agreed
        .into_iter()
        .filter_map(|(key, value)| Some(KeyValue::new(key, value?)))
        .collect()
}

/// The `firehose-parquet.*` pairs of one data file's footer: its last 8 bytes
/// give the metadata length, then one more range read the metadata itself.
async fn footer_metadata(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    size: i64,
) -> DeltaResult<Vec<(String, String)>> {
    let size = u64::try_from(size).unwrap_or(0);
    let footer_size = FOOTER_SIZE as u64;
    if size < footer_size {
        return Err(
            ParquetError::General(format!("{path}: {size} bytes is not a Parquet file")).into(),
        );
    }
    let tail = read_range(store, path, size - footer_size..size).await?;
    let tail = <[u8; FOOTER_SIZE]>::try_from(&tail[..])
        .map_err(|_| ParquetError::General(format!("{path}: short read of the footer")))?;
    let length = FooterTail::try_new(&tail)?.metadata_length() as u64;
    let start = size
        .checked_sub(footer_size + length)
        .ok_or_else(|| ParquetError::General(format!("{path}: metadata longer than the file")))?;
    let bytes = read_range(store, path, start..size - footer_size).await?;
    let metadata = ParquetMetaDataReader::decode_metadata(&bytes)?;
    Ok(metadata
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .filter(|pair| pair.key.starts_with(CARRIED_METADATA_PREFIX))
        .filter_map(|pair| Some((pair.key.clone(), pair.value.clone()?)))
        .collect())
}

/// One byte range of a file (a footer is a few KB, so it is copied out).
async fn read_range(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    range: std::ops::Range<u64>,
) -> DeltaResult<Vec<u8>> {
    let mut ranges = store.get_ranges(path, &[range]).await?;
    Ok(ranges.pop().map(|range| range.to_vec()).unwrap_or_default())
}

/// The newest `date` of `blocks` (still being written), or `None`.
async fn open_date_of(lake: &Lake) -> DeltaResult<Option<String>> {
    let table = lake.open("blocks").await?;
    Ok(active_files_per_date(&table)?.into_keys().next_back())
}

/// Whether opening a table failed because it does not exist yet: no
/// `_delta_log/` commit at all (delta-rs's "No files in log segment"), or no
/// local table directory (the kernel's "Invalid table location").
pub fn is_missing_table(error: &DeltaTableError) -> bool {
    if matches!(
        error,
        DeltaTableError::NotATable(_) | DeltaTableError::InvalidTableLocation(_)
    ) {
        return true;
    }
    let text = error.to_string();
    text.contains("No files in log segment")
        || (matches!(error, DeltaTableError::KernelError(_))
            && text.contains("Invalid table location"))
}

/// A lost commit race: reported as a conflict and left to the next run.
///
/// That is `VersionAlreadyExists`, `CommitConflict` or `MaxCommitAttempts`.
/// A compaction reports another compaction of its date as `CommitConflict`,
/// and a race it still loses after [`compact::COMMIT_ATTEMPTS`] as
/// `MaxCommitAttempts`.
pub fn is_conflict(error: &DeltaTableError) -> bool {
    matches!(
        error,
        DeltaTableError::VersionAlreadyExists(_)
            | DeltaTableError::Transaction {
                source: TransactionError::CommitConflict(_)
                    | TransactionError::MaxCommitAttempts(_)
                    | TransactionError::VersionAlreadyExists(_),
            }
    )
}

/// Deletes the files of a full VACUUM's plan (delta-rs's dry run, paths
/// relative to the table root) but those in [`ICEBERG_METADATA_DIR`], and none
/// in a dry run. Returns the number of files deleted (or that would be) and of
/// Iceberg metadata files kept.
async fn delete_planned(
    table: &DeltaTable,
    planned: &[String],
    dry_run: bool,
) -> DeltaResult<(usize, usize)> {
    let mut to_delete = Vec::with_capacity(planned.len());
    let mut kept = 0;
    for path in planned {
        // As delta-rs deletes: `Path::parse` keeps the plan's percent-encoding,
        // where `Path::from` would encode each `%` again.
        let path = ObjectPath::parse(path).map_err(object_store::Error::from)?;
        if path
            .parts()
            .next()
            .is_some_and(|part| part.as_ref() == ICEBERG_METADATA_DIR)
        {
            kept += 1;
        } else {
            to_delete.push(path);
        }
    }
    let deleted = to_delete.len();
    if dry_run {
        return Ok((deleted, kept));
    }
    let mut results = table
        .object_store()
        .delete_stream(stream::iter(to_delete.into_iter().map(Ok)).boxed());
    while let Some(result) = results.next().await {
        match result {
            // Already gone (a concurrent run): deleted, as delta-rs counts it.
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok((deleted, kept))
}

/// No checkpoint and no log cleanup after an OPTIMIZE or VACUUM commit: the
/// job checkpoints once, after VACUUM.
fn no_post_commit_hooks() -> CommitProperties {
    CommitProperties::default()
        .with_create_checkpoint(false)
        .with_cleanup_expired_logs(Some(false))
}

fn seconds(started: Instant) -> f64 {
    (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0
}

/// One table's report while it is maintained.
struct Report<'a> {
    settings: &'a Settings,
    /// The table's name.
    name: &'a str,
    fields: Map<String, Value>,
    compacted: Vec<Value>,
    conflicts: Vec<String>,
    errors: Vec<String>,
}

impl Report<'_> {
    fn failed(&mut self, step: &str, error: &DeltaTableError) {
        let text = self.settings.redact(&format!("{step}: {error}"));
        self.record(text, is_conflict(error));
    }

    fn record(&mut self, text: String, conflict: bool) {
        if conflict {
            self.conflicts.push(text);
        } else {
            self.errors.push(text);
        }
    }

    /// A date left for the next run: in the table's `conflicts` or `errors`,
    /// and at once on its own `date_error` line.
    fn date_failed(
        &mut self,
        out: &mut dyn Write,
        date: &str,
        step: &str,
        error: &DeltaTableError,
        started: Instant,
    ) {
        let text = self.settings.redact(&format!("{step}: {error}"));
        let conflict = is_conflict(error);
        emit(
            out,
            "date_error",
            object(json!({
                "table": self.name,
                "date": date,
                "conflict": conflict,
                "error": text,
                "seconds": seconds(started),
            })),
        );
        self.record(text, conflict);
    }

    fn refused(&mut self, step: &str, reason: &str) {
        self.errors
            .push(self.settings.redact(&format!("{step}: {reason}")));
    }

    fn set(&mut self, key: &str, value: Value) {
        self.fields.insert(key.to_string(), value);
    }

    fn finish(mut self, started: Instant) -> Map<String, Value> {
        self.set("compacted", Value::Array(self.compacted.clone()));
        self.set("conflicts", json!(self.conflicts));
        self.set("errors", json!(self.errors));
        self.set("seconds", json!(seconds(started)));
        self.fields
    }
}

enum Outcome {
    Maintained(Map<String, Value>),
    /// The table does not exist yet; the reason.
    Skipped(String),
}

/// What every date's compaction of a table shares.
struct DateJob {
    name: String,
    target: NonZeroU64,
    level: ZstdLevel,
    window_bytes: u64,
}

impl DateJob {
    /// One date, from `table` as it was when the date started.
    async fn compact(
        &self,
        table: &DeltaTable,
        date: &str,
        bins: &[compact::Bin],
    ) -> dates::DateResult {
        // A footer that can't be read leaves the date for the next run rather
        // than compacting it without its metadata.
        let mut metadata = carried_metadata(table, date)
            .await
            .map_err(|error| (Some("footer metadata"), error))?;
        metadata.push(KeyValue::new(
            compact::ROW_ORDER_KEY.to_string(),
            compact::WRITER_ORDER.to_string(),
        ));
        let footer_keys = metadata.len();
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(self.level))
            .set_key_value_metadata(Some(metadata))
            .build();
        let compaction = compact::Compaction {
            table,
            name: &self.name,
            date,
            target: self.target,
            properties,
            window_bytes: self.window_bytes,
            commit: no_post_commit_hooks(),
        };
        match compaction.run(bins).await {
            Ok(done) => Ok((done, footer_keys)),
            Err(error) => Err((None, error)),
        }
    }
}

/// Step 2 of [`maintain`]: the VACUUM of `table` as the settings ask for it,
/// lite unless `FULL_VACUUM=1` and none with `VACUUM=0`. Returns the `vacuum`
/// field of the table's line and whether a VACUUM ran to its end, which is
/// what the checkpoint waits for.
///
/// A VACUUM that fails is in the report, as a conflict when one of its
/// commits (delta-rs's `VACUUM START` and `VACUUM END` of a lite VACUUM)
/// lost to a concurrent commit ([`is_conflict`]): a writer that replaced
/// files of the table meanwhile makes delta-rs give the VACUUM up, nothing is
/// wrong with the table, and the next run vacuums.
async fn vacuum(
    settings: &Settings,
    table: &mut DeltaTable,
    report: &mut Report<'_>,
) -> (Map<String, Value>, bool) {
    let table_hours = table
        .snapshot()
        .ok()
        .and_then(|snapshot| table_retention_hours(snapshot.metadata().configuration()));
    let hours = settings.retention_hours;
    let mut vacuum = Map::new();
    let mut vacuumed = false;
    if settings.vacuum {
        vacuum.insert(
            "mode".into(),
            json!(if settings.full_vacuum { "full" } else { "lite" }),
        );
        vacuum.insert("retention_hours".into(), json!(hours));
        if settings.full_vacuum
            && table_hours.is_none_or(|table_hours| table_hours < MIN_FULL_VACUUM_HOURS as f64)
        {
            report.refused(
                "vacuum",
                &format!(
                    "refusing a full VACUUM: delta.deletedFileRetentionDuration is below \
                     {MIN_FULL_VACUUM_HOURS} h"
                ),
            );
        } else {
            // A full VACUUM always enforces the table's retention; a lite one may
            // go below it (it never deletes an untracked part).
            let enforce = settings.full_vacuum
                || hours.is_none()
                || table_hours.is_some_and(|table_hours| hours.unwrap() as f64 >= table_hours);
            let mut builder = table
                .clone()
                .vacuum()
                // A full VACUUM only plans here: the job deletes the planned
                // files itself, keeping the Iceberg metadata (`delete_planned`).
                .with_dry_run(settings.dry_run || settings.full_vacuum)
                .with_enforce_retention_duration(enforce)
                .with_mode(if settings.full_vacuum {
                    VacuumMode::Full
                } else {
                    VacuumMode::Lite
                })
                .with_commit_properties(no_post_commit_hooks());
            if let Some(hours) = hours {
                builder = builder.with_retention_period(chrono::Duration::hours(
                    i64::try_from(hours).unwrap_or(i64::MAX / 3_600_000),
                ));
            }
            let deleted = match builder.await {
                Ok((after, metrics)) if settings.full_vacuum => {
                    *table = after;
                    delete_planned(table, &metrics.files_deleted, settings.dry_run)
                        .await
                        .map(|(deleted, kept)| {
                            vacuum.insert("iceberg_metadata_kept".into(), json!(kept));
                            deleted
                        })
                }
                Ok((after, metrics)) => {
                    *table = after;
                    Ok(metrics.files_deleted.len())
                }
                Err(error) => Err(error),
            };
            match deleted {
                Ok(deleted) => {
                    vacuum.insert("files_deleted".into(), json!(deleted));
                    vacuumed = true;
                }
                Err(error) => {
                    report.failed("vacuum", &error);
                    // The VACUUM may have committed its `VACUUM START` before
                    // it failed, and its handle is the one it read: reloaded,
                    // `version_after` is never behind a commit of the job's
                    // own. A reload that fails leaves the handle as it was;
                    // the failure is in the report already.
                    let _ = table.update_state().await;
                }
            }
        }
    } else {
        // VACUUM=0: nothing is planned, deleted or committed.
        vacuum.insert("mode".into(), json!("off"));
    }
    (vacuum, vacuumed)
}

/// One table. Never fails: every error is in the report.
async fn maintain(
    settings: &Settings,
    lake: &Lake,
    name: &str,
    open_date: Option<&str>,
    out: &mut dyn Write,
) -> Outcome {
    let started = Instant::now();
    let mut report = Report {
        settings,
        name,
        fields: Map::new(),
        compacted: Vec::new(),
        conflicts: Vec::new(),
        errors: Vec::new(),
    };
    report.set("table", json!(name));
    let mut table = match lake.open(name).await {
        Ok(table) => table,
        Err(error) if is_missing_table(&error) => {
            return Outcome::Skipped(settings.redact(&error.to_string()))
        }
        Err(error) => {
            report.failed("open", &error);
            return Outcome::Maintained(report.finish(started));
        }
    };
    report.set("version_before", json!(table.version()));
    // A table that turns OPTIMIZE off is never planned, whatever the settings
    // say, and its line says why nothing was compacted.
    let (optimize, known_order) = match table.snapshot() {
        Ok(snapshot) => {
            let configuration = snapshot.metadata().configuration();
            let family = configuration.get(BLOCK_TYPE_PROPERTY).map(String::as_str);
            let schema = snapshot.schema();
            let key = row_order::row_order_for_schema(name, family, |column| {
                schema.field(column).is_some()
            });
            (table_optimize(configuration), key.is_some())
        }
        Err(error) => {
            report.failed("open", &error);
            return Outcome::Maintained(report.finish(started));
        }
    };
    match &optimize {
        TableOptimize::On => {}
        TableOptimize::Off => report.set(
            "optimize_skipped",
            json!(format!(
                "the table property {OPTIMIZE_PROPERTY} is {OPTIMIZE_OFF}: only the table's own \
                 writer adds or removes its data files"
            )),
        ),
        TableOptimize::Unknown(value) => {
            let reason = format!(
                "the table property {OPTIMIZE_PROPERTY} is `{value}`, neither true nor \
                 {OPTIMIZE_OFF}: the table is not compacted. Set it to {OPTIMIZE_OFF} (never \
                 compact) or to true"
            );
            report.set("optimize_skipped", json!(reason));
            report.refused("optimize", &reason);
        }
    }
    // OPTIMIZE=0 plans no date, so step 1 below does nothing.
    let files = if settings.optimize && optimize == TableOptimize::On {
        match active_files_per_date(&table) {
            Ok(files) => files,
            Err(error) => {
                report.failed("open", &error);
                return Outcome::Maintained(report.finish(started));
            }
        }
    } else {
        BTreeMap::new()
    };

    // 1. OPTIMIZE closed dates (or all, OPTIMIZE_DATES=all), up to
    // OPTIMIZE_CONCURRENT_DATES at once: concatenate writer parts, and repair
    // up to OPTIMIZE_REPAIR_DATES dates out of order.
    let target = match settings.target_size.and_then(NonZeroU64::new) {
        Some(size) => size,
        None => match table.snapshot() {
            Ok(snapshot) => snapshot.table_config().target_file_size(),
            Err(error) => {
                report.failed("optimize", &error);
                return Outcome::Maintained(report.finish(started));
            }
        },
    };
    // Newest first, so a repair reaches the most read dates first.
    let mut plans: Vec<(String, Vec<compact::Bin>)> = Vec::new();
    for date in files.keys().rev() {
        let closed = open_date.is_some_and(|open| date.as_str() < open);
        if !(settings.optimize_all_dates || closed) {
            continue;
        }
        let planning = Instant::now();
        match compact::date_files(&table, date) {
            Ok(date_files) => plans.push((date.clone(), compact::plan(date_files, target.get()))),
            Err(error) => {
                report.date_failed(out, date, &format!("optimize {date}"), &error, planning)
            }
        }
    }
    // A repair takes one of the OPTIMIZE_REPAIR_DATES turns when it starts and
    // gives it back if it fails: no more repairs run or commit than that, and
    // a date that keeps failing (reported every run) holds back no other
    // ([`dates`]). A table with no known row order keeps its files out of
    // order: nothing to fail for, and nothing to repair them with.
    let mut planner = dates::Planner::new(plans, known_order, settings.repair_dates);
    if settings.dry_run {
        while let Some(plan) = planner.next() {
            planner.finished(plan.repairing, true);
        }
    } else {
        let job = Arc::new(DateJob {
            name: name.to_string(),
            target,
            level: ZstdLevel::try_new(settings.zstd_level).expect("checked to be 1..=22"),
            window_bytes: settings.repair_window_bytes,
        });
        // Each date gets the table as it is when the date starts.
        let start = |table: &DeltaTable, date: &str, bins: Vec<compact::Bin>| {
            let (job, table, date) = (Arc::clone(&job), table.clone(), date.to_string());
            async move { job.compact(&table, &date, &bins).await }.boxed()
        };
        let concurrent = usize::try_from(settings.concurrent_dates).unwrap_or(1);
        dates::compact_dates(
            &mut table,
            &mut planner,
            concurrent,
            &mut report,
            out,
            start,
            dates::reload,
        )
        .await;
    }
    report.set("dates_to_compact", json!(planner.handed_out()));
    report.set("repairs_deferred", json!(planner.deferred));
    report.set("repairs_unsupported", json!(planner.unrepairable));

    // 2. VACUUM, lite unless FULL_VACUUM=1 (weekly, >= 168 h enforced), and
    // none with VACUUM=0 (#702).
    let (vacuum, vacuumed) = vacuum(settings, &mut table, &mut report).await;
    report.set("vacuum", Value::Object(vacuum));

    // 3. Checkpoint, only after a successful VACUUM (design §4.1), or with
    // VACUUM=0: its checkpoint drops only tombstones older than the table's
    // retention (7 days), whose files the daily VACUUM deleted days before.
    // Then 4. log cleanup behind it.
    if (vacuumed || !settings.vacuum) && !settings.dry_run {
        match create_checkpoint(&table, None).await {
            Ok(()) => {
                report.set("checkpoint_version", json!(table.version()));
                if let Err(error) = cleanup_metadata(&table, None).await {
                    report.failed("checkpoint", &error);
                }
            }
            Err(error) => report.failed("checkpoint", &error),
        }
    }
    report.set("version_after", json!(table.version()));
    Outcome::Maintained(report.finish(started))
}

/// `value` with every object's keys in sorted order, whatever map serde_json
/// was built with.
pub fn sorted(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let entries: BTreeMap<String, Value> = map
                .into_iter()
                .map(|(key, value)| (key, sorted(value)))
                .collect();
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(values) => Value::Array(values.into_iter().map(sorted).collect()),
        other => other,
    }
}

fn emit(out: &mut dyn Write, event: &str, mut fields: Map<String, Value>) {
    fields.insert("event".into(), json!(event));
    // A closed stdout must not stop maintenance.
    let _ = writeln!(out, "{}", sorted(Value::Object(fields)));
    let _ = out.flush();
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => unreachable!("json! object"),
    }
}

/// Runs the job with the settings in `env`, writing its JSON lines to `out`;
/// returns the exit status: 0 when every table was maintained or skipped, 1
/// when a table failed, 2 for a configuration error.
pub async fn run(env: Env<'_>, out: &mut dyn Write) -> i32 {
    let started = Instant::now();
    let (settings, lake) = match Settings::from_env(env).and_then(|settings| {
        let lake = settings.lake()?;
        Ok((settings, lake))
    }) {
        Ok(ready) => ready,
        Err(error) => {
            emit(out, "config_error", object(json!({"error": error.0})));
            return 2;
        }
    };
    emit(
        out,
        "start",
        object(json!({
            "root": settings.root,
            "tables": settings.tables.len(),
            "optimize": settings.optimize,
            "vacuum": settings.vacuum,
            "full_vacuum": settings.full_vacuum,
            "retention_hours": settings.retention_hours,
            "optimize_dates": if settings.optimize_all_dates { "all" } else { "closed" },
            "optimize_concurrent_dates": settings.concurrent_dates,
            "dry_run": settings.dry_run,
            "deltalake": deltalake_core::crate_version(),
            "version": env!("CARGO_PKG_VERSION"),
        })),
    );
    let mut failed: Vec<String> = Vec::new();
    let mut skipped: Vec<String> = Vec::new();
    let mut conflicts = 0;
    // Only OPTIMIZE needs the open date: OPTIMIZE=0 doesn't read `blocks` for it.
    let open_date = if !settings.optimize {
        None
    } else {
        match open_date_of(&lake).await {
            Ok(open_date) => open_date,
            // No `blocks` yet: no date is closed, and its line says skipped.
            Err(error) if is_missing_table(&error) => None,
            // Without blocks no date is closed.
            Err(error) => {
                emit(
                    out,
                    "blocks_error",
                    object(json!({"error": settings.redact(&error.to_string())})),
                );
                failed.push("blocks".into());
                None
            }
        }
    };
    for name in &settings.tables {
        match maintain(&settings, &lake, name, open_date.as_deref(), out).await {
            Outcome::Skipped(reason) => {
                emit(
                    out,
                    "skipped",
                    object(json!({
                        "table": name,
                        "reason": format!("the table does not exist yet: {reason}"),
                        "open_date": open_date,
                    })),
                );
                skipped.push(name.clone());
            }
            Outcome::Maintained(mut report) => {
                report.insert("open_date".into(), json!(open_date));
                conflicts += report["conflicts"].as_array().map_or(0, Vec::len);
                let errors = report["errors"].as_array().is_some_and(|e| !e.is_empty());
                emit(out, "table", report);
                if errors && !failed.contains(name) {
                    failed.push(name.clone());
                }
            }
        }
    }
    emit(
        out,
        "done",
        object(json!({
            "tables": settings.tables.len(),
            "failed": failed,
            "skipped": skipped,
            "conflicts": conflicts,
            "seconds": seconds(started),
        })),
    );
    i32::from(!failed.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compactions_carry_the_footer_keys_the_files_agree_on() {
        let pairs = |items: &[(&str, &str)]| -> Vec<(String, String)> {
            items
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let metadata = agreed_metadata(vec![
            pairs(&[
                ("firehose-parquet.chain_name", "mainnet"),
                ("firehose-parquet.version", "1.0.3"),
                (
                    "firehose-parquet.endpoint",
                    "https://eth.firehose.pinax.network:443",
                ),
            ]),
            // A writer upgrade within the day: the version differs.
            pairs(&[
                ("firehose-parquet.chain_name", "mainnet"),
                ("firehose-parquet.version", "1.0.4"),
                (
                    "firehose-parquet.endpoint",
                    "https://eth.firehose.pinax.network:443",
                ),
            ]),
            // A file compacted before the job kept metadata has none.
            pairs(&[]),
        ]);
        let found: Vec<(&str, &str)> = metadata
            .iter()
            .map(|pair| (pair.key.as_str(), pair.value.as_deref().unwrap()))
            .collect();
        assert_eq!(
            found,
            vec![
                ("firehose-parquet.chain_name", "mainnet"),
                (
                    "firehose-parquet.endpoint",
                    "https://eth.firehose.pinax.network:443"
                ),
            ]
        );
        assert!(agreed_metadata(vec![pairs(&[]), pairs(&[])]).is_empty());
    }

    #[test]
    fn retention_intervals_parse_like_delta() {
        let hours = |value: &str| {
            table_retention_hours(&HashMap::from([(
                "delta.deletedFileRetentionDuration".to_string(),
                value.to_string(),
            )]))
        };
        assert_eq!(table_retention_hours(&HashMap::new()), Some(168.0));
        assert_eq!(hours("interval 7 days"), Some(168.0));
        assert_eq!(hours("  INTERVAL 2 Weeks "), Some(336.0));
        assert_eq!(hours("interval 1 hour"), Some(1.0));
        assert_eq!(hours("interval 2 seconds"), Some(2.0 / 3600.0));
        for invalid in [
            "7 days",
            "interval days",
            "interval -1 days",
            "interval 1 fortnight",
        ] {
            assert_eq!(hours(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn vacuum_is_on_unless_turned_off() {
        let vacuum = |value: Option<&str>| {
            let mut env = BTreeMap::from([("LAKE_ROOT", "/lake"), ("LAKE_TABLES", "blocks")]);
            if let Some(value) = value {
                env.insert("VACUUM", value);
            }
            let lookup = |name: &str| env.get(name).map(|value| value.to_string());
            Settings::from_env(&lookup).map(|settings| settings.vacuum)
        };
        assert!(vacuum(None).unwrap());
        // An empty value is unset, not off.
        assert!(vacuum(Some("")).unwrap());
        assert!(vacuum(Some(" 1 ")).unwrap());
        assert!(!vacuum(Some("0")).unwrap());
        assert!(!vacuum(Some("false")).unwrap());
        assert!(vacuum(Some("sometimes")).is_err());
    }

    #[test]
    fn optimize_is_on_unless_turned_off() {
        let optimize = |value: Option<&str>| {
            let mut env = BTreeMap::from([("LAKE_ROOT", "/lake"), ("LAKE_TABLES", "blocks")]);
            if let Some(value) = value {
                env.insert("OPTIMIZE", value);
            }
            let lookup = |name: &str| env.get(name).map(|value| value.to_string());
            Settings::from_env(&lookup).map(|settings| settings.optimize)
        };
        assert!(optimize(None).unwrap());
        assert!(optimize(Some("")).unwrap());
        assert!(!optimize(Some("0")).unwrap());
        assert!(optimize(Some("never")).is_err());
    }

    #[test]
    fn concurrent_dates_default_to_one_and_are_bounded() {
        let concurrent = |value: Option<&str>| {
            let mut env = BTreeMap::from([("LAKE_ROOT", "/lake"), ("LAKE_TABLES", "blocks")]);
            if let Some(value) = value {
                env.insert("OPTIMIZE_CONCURRENT_DATES", value);
            }
            let lookup = |name: &str| env.get(name).map(|value| value.to_string());
            Settings::from_env(&lookup).map(|settings| settings.concurrent_dates)
        };
        assert_eq!(concurrent(None).unwrap(), 1);
        assert_eq!(concurrent(Some("")).unwrap(), 1);
        assert_eq!(concurrent(Some(" 8 ")).unwrap(), 8);
        assert_eq!(concurrent(Some("64")).unwrap(), MAX_CONCURRENT_DATES);
        for refused in ["0", "65", "-1", "many", "1.5"] {
            let error = concurrent(Some(refused)).unwrap_err();
            assert!(error.0.contains("OPTIMIZE_CONCURRENT_DATES"), "{error}");
        }
    }

    #[test]
    fn a_table_turns_optimize_off_with_its_own_property() {
        let said = |value: Option<&str>| {
            let configuration: HashMap<String, String> = value
                .map(|value| (OPTIMIZE_PROPERTY.to_string(), value.to_string()))
                .into_iter()
                .collect();
            table_optimize(&configuration)
        };
        assert_eq!(said(None), TableOptimize::On);
        assert_eq!(said(Some("true")), TableOptimize::On);
        assert_eq!(said(Some("false")), TableOptimize::Off);
        // As Delta reads its own boolean properties: any case, and trimmed.
        assert_eq!(said(Some(" False ")), TableOptimize::Off);
        assert_eq!(said(Some("TRUE")), TableOptimize::On);
        // Anything else is not a reason to compact.
        for unknown in ["", "0", "no", "off", "never"] {
            assert_eq!(
                said(Some(unknown)),
                TableOptimize::Unknown(unknown.to_string()),
                "{unknown:?}"
            );
        }
        // Another table's property says nothing of this one.
        let other = HashMap::from([("delta.appendOnly".to_string(), "false".to_string())]);
        assert_eq!(table_optimize(&other), TableOptimize::On);
    }

    mod vacuum_conflicts {
        //! A lite VACUUM beside a writer that replaces files (`fireparq
        //! derive`): delta-rs gives the VACUUM up when one of its two commits
        //! finds a file of its snapshot removed with a data change, which is
        //! a conflict and never a failed table.

        use std::time::Duration;

        use deltalake_core::kernel::transaction::CommitBuilder;
        use deltalake_core::kernel::{Action, Add, DataType, StructField};
        use deltalake_core::protocol::{DeltaOperation, SaveMode};
        use object_store::ObjectStoreExt as _;

        use super::*;

        const TABLE: &str = "erc20_transfers";

        fn settings(root: &Path) -> Settings {
            let env = BTreeMap::from([
                ("LAKE_ROOT", root.display().to_string()),
                ("LAKE_TABLES", TABLE.to_string()),
                // Every tombstone has expired: only a lite VACUUM may go
                // below the table's retention.
                ("VACUUM_RETENTION_HOURS", "0".to_string()),
            ]);
            let lookup = |name: &str| env.get(name).cloned();
            Settings::from_env(&lookup).unwrap()
        }

        fn report(settings: &Settings) -> Report<'_> {
            Report {
                settings,
                name: TABLE,
                fields: Map::new(),
                compacted: Vec::new(),
                conflicts: Vec::new(),
                errors: Vec::new(),
            }
        }

        /// One commit of a writer on top of `table`: the files `removed`
        /// taken out with a data change, as a replace of a date does, and the
        /// files `added` written and added.
        async fn commit(table: &mut DeltaTable, removed: &[&str], added: &[&str]) {
            let snapshot = table.snapshot().unwrap();
            let mut actions = Vec::new();
            for file in snapshot.log_data().iter() {
                if removed.contains(&file.path().as_ref()) {
                    actions.push(Action::Remove(file.remove_action(true)));
                }
            }
            assert_eq!(actions.len(), removed.len(), "every removed file is active");
            for path in added {
                table
                    .object_store()
                    .put(&ObjectPath::from(*path), b"rows".to_vec().into())
                    .await
                    .unwrap();
                actions.push(Action::Add(Add {
                    path: (*path).to_string(),
                    size: 4,
                    data_change: true,
                    ..Default::default()
                }));
            }
            let operation = DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            };
            CommitBuilder::from(no_post_commit_hooks())
                .with_actions(actions)
                .build(Some(snapshot), table.log_store(), operation)
                .await
                .unwrap();
            table.load().await.unwrap();
        }

        /// A table with the files `a` and `b`, of which `a` was then
        /// replaced by `c`: one tombstone for a VACUUM to act on.
        async fn replaced_once(lake: &Lake) -> DeltaTable {
            let mut table = DeltaTable::new(lake.log_store(TABLE).unwrap())
                .create()
                .with_columns([StructField::new("block_num", DataType::LONG, false)])
                .await
                .unwrap();
            commit(&mut table, &[], &["a.parquet", "b.parquet"]).await;
            commit(&mut table, &["a.parquet"], &["c.parquet"]).await;
            // A tombstone expires when it is older than the retention, by at
            // least a millisecond.
            tokio::time::sleep(Duration::from_millis(20)).await;
            table
        }

        fn on_disk(root: &Path, file: &str) -> bool {
            root.join(TABLE).join(file).exists()
        }

        #[tokio::test]
        async fn a_vacuum_that_loses_to_a_replace_is_a_conflict_and_the_next_run_vacuums() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let lake = Lake::local(root).unwrap();
            let mut writer = replaced_once(&lake).await;
            let settings = settings(root);

            // The job opens the table, and before its VACUUM commits a
            // writer replaces another file.
            let mut job = lake.open(TABLE).await.unwrap();
            commit(&mut writer, &["b.parquet"], &["d.parquet"]).await;
            let mut found = report(&settings);
            let (line, vacuumed) = vacuum(&settings, &mut job, &mut found).await;
            assert!(!vacuumed, "the checkpoint waits for a VACUUM that ran");
            assert_eq!(found.errors, Vec::<String>::new(), "no failed table");
            assert_eq!(found.conflicts.len(), 1, "{:?}", found.conflicts);
            assert!(
                found.conflicts[0].starts_with("vacuum: "),
                "{:?}",
                found.conflicts
            );
            assert_eq!(line.get("files_deleted"), None, "{line:?}");
            assert!(on_disk(root, "a.parquet"), "nothing was deleted");
            // The job's handle, which `version_after` reports, is the table
            // as the VACUUM left it: the writer's commit included, never
            // behind a commit of the job's own.
            assert_eq!(job.version(), writer.version());

            // The next run reads the table as it is now and vacuums both
            // replaced files.
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut job = lake.open(TABLE).await.unwrap();
            let mut found = report(&settings);
            let (line, vacuumed) = vacuum(&settings, &mut job, &mut found).await;
            assert!(vacuumed, "{:?} {:?}", found.conflicts, found.errors);
            assert_eq!(line["files_deleted"], 2, "{line:?}");
            assert!(found.conflicts.is_empty() && found.errors.is_empty());
            assert!(!on_disk(root, "a.parquet") && !on_disk(root, "b.parquet"));
            assert!(on_disk(root, "c.parquet") && on_disk(root, "d.parquet"));
        }

        #[tokio::test]
        async fn a_vacuum_commits_on_top_of_an_append() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let lake = Lake::local(root).unwrap();
            let mut writer = replaced_once(&lake).await;
            let settings = settings(root);

            // An append removes nothing the VACUUM read: no conflict.
            let mut job = lake.open(TABLE).await.unwrap();
            commit(&mut writer, &[], &["d.parquet"]).await;
            let mut found = report(&settings);
            let (line, vacuumed) = vacuum(&settings, &mut job, &mut found).await;
            assert!(vacuumed, "{:?} {:?}", found.conflicts, found.errors);
            assert_eq!(line["files_deleted"], 1, "{line:?}");
            assert!(!on_disk(root, "a.parquet"));
            assert!(on_disk(root, "d.parquet"));
        }
    }

    #[test]
    fn credentials_are_redacted() {
        let env: BTreeMap<&str, &str> = BTreeMap::from([
            ("LAKE_BUCKET", "eth-v1-datasets"),
            ("LAKE_TABLES", "blocks"),
            ("AWS_ACCESS_KEY_ID", "the-key"),
            ("AWS_SECRET_ACCESS_KEY", "the-secret"),
            ("AWS_SESSION_TOKEN", "the-token"),
        ]);
        let lookup = |name: &str| env.get(name).map(|value| value.to_string());
        let settings = Settings::from_env(&lookup).unwrap();
        assert_eq!(settings.root, "s3://eth-v1-datasets");
        assert_eq!(
            settings.redact("the-key the-secret the-token"),
            "*** *** ***"
        );
    }
}
