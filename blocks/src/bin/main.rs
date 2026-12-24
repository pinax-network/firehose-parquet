use anyhow::{anyhow, bail, Context, Result};
use arrow::record_batch::RecordBatch;
use clap::{Args, Parser};
use firehose_parquet::cli::{
    build_config, init_tracing, load_env_file, resolve_output_root, validate_s3_output_credentials,
    AwsConfig, BuildArgs, Commands,
};
use firehose_parquet::config::{BlockMetadata, Compression, Config};
use firehose_parquet::cursor::{CursorLocation, CursorState};
use firehose_parquet::dataset_lock::DatasetOwnership;
use firehose_parquet::encode::EncodeBytes;
use firehose_parquet::flush::{
    FlushSizing, MapperBufferEstimate, PaceCause, PaceDetector, PaceTiming, PaceTransition,
    SizeFlushTrigger, StreamPace,
};
use firehose_parquet::grpc::{
    is_shutdown_error, unless_shutdown, CancellationToken, EndpointInfo, FirehoseClient,
    ShutdownRequested,
};
use firehose_parquet::ingest::{
    declare_data_schemas, declare_inventory, ingestion_mutation_scopes, load_authoritative_resume,
    IngestionSession, MapperSemantics, CURSOR_OVERRIDE_REFUSED, SOLANA_GENESIS_ROUTING_SECONDS,
};
use firehose_parquet::metrics;
use firehose_parquet::networks::{
    network_data_origin, resolve_network_endpoint, EndpointSource, NetworkDataOrigin,
};
use firehose_parquet::traits::{fork_step_name, BlockIdentity, BlockMapper, StreamEvent};
use firehose_parquet::writer::ParquetFileMetadata;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

use blocks::chain::{ChainKind, ChainProfile, ExtendedOutput, MapperOptions};

#[cfg(test)]
mod chain_profile_tests;
mod ingestion;
use ingestion::run_ingestion;

/// Supported block types.
const BLOCK_TYPES: &[&str] = &[
    "auto",
    "evm",
    "bitcoin",
    "solana",
    "near",
    "antelope",
    "cosmos",
    "beacon",
    "sec",
    "hypercore",
];
const WITHOUT_EXTENDED_WARNING: &str =
    "--without-extended had no effect because extended output is not supported for this chain";
const WITHOUT_VOTES_NON_SOLANA_WARNING: &str =
    "--without-votes had no effect because vote_transactions are only available for Solana";

#[derive(Parser, Debug)]
#[command(
    name = "fireparq",
    version,
    subcommand_required = true,
    arg_required_else_help = true,
    about = "Build Delta Lake tables from Firehose gRPC streams",
    after_long_help = "\
Primary workflow:
  Use `fireparq build` to run the ingestion pipeline.
  Run `fireparq maintenance` beside it to compact and vacuum the tables; `inspect`,
  `validate` and `recovery` are the utility subcommands.
  `fireparq hypercore-reference` writes HyperLiquid's /info names and labels to
  their own reference tables, beside a HyperCore lake.
  `fireparq derive` writes EVM Core transfers, per-block and daily balances,
  and EVM protocols tables (one per DEX event) in separate tier roots.
  Read the tables with DuckDB (`delta_scan`) or Polars (`scan_delta`).

Examples:
  # Run a bounded historical ingestion
  fireparq build --network mainnet \\
    --start-block 20000000 --stop-block 20001000

  # Backfill from a block and keep following finalized blocks
  fireparq build --network solana-mainnet-beta \\
    --start-block 250000000

  # Resume an existing output from its authoritative .fireparq-ingest/
  # state, or start a new one at the endpoint's first streamable block
  # (_fireparq/cursor.parquet is only an optional mirror; --cursor none disables it)
  fireparq build --network mainnet

  # See all build options
  fireparq build --help
"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    #[command(flatten)]
    global: GlobalArgs,
}

#[derive(Args, Debug)]
struct GlobalArgs {
    /// Log level: trace, debug, info, warn, error
    #[arg(
        long,
        env = "LOG_LEVEL",
        default_value = "info",
        hide_env_values = true,
        global = true,
        help_heading = "Runtime / Logging"
    )]
    log_level: String,

    /// Enable verbose operational logs for debugging without making normal runs noisy
    #[arg(
        long,
        env = "VERBOSE",
        default_value = "false",
        hide_env_values = true,
        global = true,
        help_heading = "Runtime / Logging"
    )]
    verbose: bool,

    /// Load settings from this env file instead of ./.env (parent directories are never searched)
    #[arg(
        long,
        env = "FIREPARQ_ENV_FILE",
        value_name = "PATH",
        hide_env_values = true,
        global = true,
        help_heading = "Runtime / Logging"
    )]
    env_file: Option<PathBuf>,
}

/// Detect block type from a protobuf `Any.type_url`.
/// Build Parquet file-level metadata with pipeline context.
fn log_file_metadata(meta: &ParquetFileMetadata) {
    for (key, value) in &meta.entries {
        info!(key = %key, value = %value, "parquet metadata");
    }
}

/// Convert `InfoResponse.BlockIdEncoding` integer to a human-readable label.
fn block_id_encoding_label(encoding: i32) -> &'static str {
    match encoding {
        1 => "hex",
        2 => "hex_0x",
        3 => "base58",
        4 => "base64",
        5 => "base64url",
        _ => "0",
    }
}

fn encode_bytes_label(encoding: &EncodeBytes) -> &'static str {
    match encoding {
        EncodeBytes::Binary => "binary",
        EncodeBytes::Hex => "hex",
        EncodeBytes::HexNoPrefix => "hex_no_prefix",
        EncodeBytes::Base58 => "base58",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MapperFlushTrigger {
    Memory,
    Bytes,
    Blocks,
    Rows,
    Interval,
    /// `--flush-idle-secs`: the stream went quiet, at any pace. Checked
    /// between messages, not after a block.
    Idle,
}

impl MapperFlushTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Bytes => "bytes",
            Self::Blocks => "blocks",
            Self::Rows => "rows",
            Self::Interval => "interval",
            Self::Idle => "idle",
        }
    }
}

/// The trigger that flushes the open window after a block, if any. Pure: the
/// caller passes the window's age and the stream pace, so tests inject both.
fn next_mapper_flush_trigger(
    flush_rows: Option<usize>,
    max_table_rows: usize,
    flush_blocks: Option<u64>,
    blocks_since_flush: u64,
    flush_interval_secs: Option<u64>,
    window_age: Duration,
    pace: StreamPace,
    sizing: &FlushSizing,
    estimate: MapperBufferEstimate,
) -> Option<MapperFlushTrigger> {
    // Zero disables the row and interval triggers, like `--flush-bytes 0`;
    // `rows >= 0` or `elapsed >= 0` would otherwise flush after every block.
    // The interval bounds how long rows wait at the chain head; while the
    // stream replays history only the size, row and block triggers apply (#659).
    let time_to_flush = !pace.is_catching_up()
        && flush_interval_secs
            .filter(|secs| *secs > 0)
            .is_some_and(|secs| window_age >= Duration::from_secs(secs));

    let rows_to_flush = flush_rows
        .filter(|limit| *limit > 0)
        .is_some_and(|limit| max_table_rows >= limit);

    let blocks_to_flush = flush_blocks
        .map(|limit| blocks_since_flush >= limit)
        .unwrap_or(false);

    if let Some(trigger) = sizing.trigger(estimate) {
        Some(match trigger {
            SizeFlushTrigger::Memory => MapperFlushTrigger::Memory,
            SizeFlushTrigger::Bytes => MapperFlushTrigger::Bytes,
        })
    } else if blocks_to_flush {
        Some(MapperFlushTrigger::Blocks)
    } else if rows_to_flush {
        Some(MapperFlushTrigger::Rows)
    } else if time_to_flush {
        Some(MapperFlushTrigger::Interval)
    } else {
        None
    }
}

/// Log one pace switch (#659) with the evidence that decided it.
fn log_pace_transition(
    transition: &PaceTransition,
    block_num: u64,
    flush_interval_secs: Option<u64>,
) {
    let pace = transition.pace.as_str();
    let ratio = transition
        .ratio
        .map_or_else(|| "unknown".to_string(), |ratio| format!("{ratio:.1}"));
    let blocks_per_sec = format!("{:.1}", transition.blocks_per_sec);
    let evidence_secs = format!("{:.1}", transition.evidence.as_secs_f64());
    let interval = flush_interval_secs.filter(|secs| *secs > 0);
    match (transition.pace, transition.cause, interval) {
        (StreamPace::CatchingUp, _, Some(flush_interval_secs)) => info!(
            pace, block_num, block_time_ratio = %ratio, blocks_per_sec = %blocks_per_sec,
            evidence_secs = %evidence_secs, flush_interval_secs,
            "catching up: block time advances faster than wall-clock time, so --flush-interval-secs is suspended and the size, row and block triggers flush"
        ),
        (StreamPace::CatchingUp, _, None) => info!(
            pace, block_num, block_time_ratio = %ratio, blocks_per_sec = %blocks_per_sec,
            evidence_secs = %evidence_secs,
            "catching up: block time advances faster than wall-clock time"
        ),
        (StreamPace::CaughtUp, PaceCause::MissingTimestamps, _) => {
            info!(
                pace, block_num, block_time_ratio = %ratio, blocks_per_sec = %blocks_per_sec,
                evidence_secs = %evidence_secs, flush_interval_secs = ?interval,
                "caught up: no block timestamp to measure the pace, so the stream is treated as following the chain head"
            )
        }
        (StreamPace::CaughtUp, _, Some(flush_interval_secs)) => info!(
            pace, block_num, block_time_ratio = %ratio, blocks_per_sec = %blocks_per_sec,
            evidence_secs = %evidence_secs, flush_interval_secs,
            "caught up: block time advances at about wall-clock speed, so --flush-interval-secs applies again"
        ),
        (StreamPace::CaughtUp, _, None) => info!(
            pace, block_num, block_time_ratio = %ratio, blocks_per_sec = %blocks_per_sec,
            evidence_secs = %evidence_secs,
            "caught up: block time advances at about wall-clock speed"
        ),
    }
}

/// Protected transactions publish every table of a flush or none, so no writer
/// buffer is retained between flushes and there are no buffered stats to log.
fn log_writer_flush_outcome(trigger: &str, tables: usize, rows: usize, materialized: bool) {
    if materialized {
        info!(
            trigger,
            tables, rows, "writer materialized parquet output for mapper flush"
        );
    } else {
        info!(
            trigger,
            tables, rows, "mapper flush contained no nonempty table output"
        );
    }
}

/// How the Firehose stream ended, which decides whether the remaining mapper
/// window is committed through the protected session on exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamExit {
    /// The stream ended cleanly (stop block reached or server closed it).
    Completed,
    /// SIGINT/SIGTERM was received.
    Shutdown,
    /// A mapper, writer or stream error ended the run.
    Failed,
}

/// SIGINT (Ctrl-C) and, on Unix, SIGTERM.
struct ShutdownSignals {
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
}

impl ShutdownSignals {
    fn install() -> Self {
        Self {
            #[cfg(unix)]
            sigterm: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("failed to install SIGTERM handler"),
            #[cfg(unix)]
            sigint: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                .expect("failed to install SIGINT handler"),
        }
    }

    /// Wait for the next shutdown signal.
    async fn next(&mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.sigint.recv() => {}
            _ = self.sigterm.recv() => {}
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await.ok();
        }
    }
}

fn spawn_ingestion_shutdown_handler(shutdown: CancellationToken, cursor_shutdown: Arc<AtomicBool>) {
    // Install both Unix signals before yielding to another task. Otherwise an
    // early SIGINT could arrive before a lazily polled ctrl_c future registers.
    let mut signals = ShutdownSignals::install();
    tokio::spawn(async move {
        signals.next().await;
        info!("shutdown signal received, stopping after the current block (send it again to exit immediately)");
        cursor_shutdown.store(true, Ordering::SeqCst);
        shutdown.cancel();

        signals.next().await;
        // No destructor or release runs: an interrupted request may still take
        // effect, so any S3 bucket ownership stays held for operator recovery.
        warn!("second shutdown signal received, exiting immediately; in-flight writes may be interrupted and any S3 bucket ownership is retained (inspect it with `fireparq recovery status <output>`)");
        std::process::exit(130);
    });
}

impl StreamExit {
    fn from_result(result: &Result<()>) -> Self {
        match result {
            Ok(()) => Self::Completed,
            Err(e) if is_shutdown_error(e) => Self::Shutdown,
            Err(_) => Self::Failed,
        }
    }

    /// Only a completed stream commits its partial mapper window (one all-table
    /// transaction that also advances authority and the mirror). After a
    /// shutdown or a failure the window is discarded and authority stays at the
    /// last committed flush, so the next run replays it; committing after a
    /// failure could advance authority past rows whose mapping or write failed.
    fn materializes_buffers(self) -> bool {
        matches!(self, Self::Completed)
    }
}

/// `firehose-parquet.block_id_encoding` of a family whose block ids are
/// decimal text (`ChainProfile::block_id_text`).
const DECIMAL_BLOCK_ID_ENCODING: &str = "decimal";

fn output_block_id_encoding_label(encoding: &EncodeBytes) -> Option<&'static str> {
    match encoding {
        EncodeBytes::Binary => None,
        EncodeBytes::Hex => Some("hex_0x"),
        EncodeBytes::HexNoPrefix => Some("hex_no_prefix"),
        EncodeBytes::Base58 => Some("base58"),
    }
}

/// A known family's output encoding contract wins over the endpoint's
/// block-id encoding hint; an unknown family uses the hint, then hex.
fn resolve_auto_encode_bytes(
    block_type: Option<ChainKind>,
    endpoint_info: &Option<EndpointInfo>,
) -> EncodeBytes {
    if let Some(kind) = block_type {
        return kind.default_bytes_encoding();
    }

    endpoint_info
        .as_ref()
        .and_then(|ei| encode_bytes_from_block_id_encoding(ei.block_id_encoding))
        .unwrap_or(EncodeBytes::Hex)
}

/// Endpoint chain names in inference order: the nonempty `chain_name`, then
/// its aliases.
fn endpoint_chain_names(endpoint_info: &Option<EndpointInfo>) -> impl Iterator<Item = &str> {
    endpoint_info.iter().flat_map(|info| {
        (!info.chain_name.is_empty())
            .then_some(info.chain_name.as_str())
            .into_iter()
            .chain(info.chain_name_aliases.iter().map(String::as_str))
    })
}

fn inferred_block_type_from_endpoint_info(
    endpoint_info: &Option<EndpointInfo>,
) -> Option<ChainKind> {
    ChainKind::infer_from_chain_names(endpoint_chain_names(endpoint_info))
}

/// Bare network names can lack a family alias. An explicit endpoint
/// family match takes precedence over these additional EVM labels.
fn inferred_build_family(info: &Option<EndpointInfo>) -> Option<ChainKind> {
    inferred_block_type_from_endpoint_info(info).or_else(|| {
        endpoint_chain_names(info)
            .any(|name| {
                ["eth", "base", "bsc", "unichain"]
                    .iter()
                    .any(|alias| name.eq_ignore_ascii_case(alias))
            })
            .then_some(ChainKind::Evm)
    })
}

/// A custom endpoint can lack family metadata. A contradictory family
/// must fail before creating the root, even when no payload will be read
/// (for example, when opening a parallel backfill).
fn validate_evm_endpoint(requested: Option<ChainKind>, inferred: Option<ChainKind>) -> Result<()> {
    if let (Some(ChainKind::Evm), Some(actual)) = (requested, inferred) {
        if actual != ChainKind::Evm {
            bail!("raw EVM v2 requires an EVM endpoint, received {actual}");
        }
    }
    Ok(())
}

/// The best family known before streaming (`--block-type`, else endpoint
/// inference), and the family that decides failed-transaction defaults, which
/// falls back to the cursor's `block_type` label. An unknown cursor label has
/// no family and gets the non-EVM default, as before.
fn pre_stream_block_types(
    block_type: Option<ChainKind>,
    endpoint_info: &Option<EndpointInfo>,
    cursor_state: Option<&CursorState>,
) -> (Option<ChainKind>, Option<ChainKind>) {
    let initial = block_type.or_else(|| inferred_build_family(endpoint_info));
    let failed_transactions = initial
        .or_else(|| cursor_metadata_block_type(cursor_state).and_then(ChainKind::from_label));
    (initial, failed_transactions)
}

fn add_common_file_metadata(
    meta: &mut ParquetFileMetadata,
    block_type: Option<ChainKind>,
    encoding: Option<&EncodeBytes>,
    endpoint: &str,
    endpoint_info: &Option<EndpointInfo>,
) {
    meta.add("firehose-parquet.version", env!("CARGO_PKG_VERSION"));
    if let Some(kind) = block_type {
        meta.add("firehose-parquet.block_type", kind.label());
    }
    if let Some(encoding) = encoding {
        meta.add(
            "firehose-parquet.bytes_encoding",
            encode_bytes_label(encoding),
        );
    }
    meta.add("firehose-parquet.endpoint", endpoint);
    if let Some(ref ei) = endpoint_info {
        if !ei.chain_name.is_empty() {
            meta.add("firehose-parquet.chain_name", &ei.chain_name);
        }
        if !ei.chain_name_aliases.is_empty() {
            meta.add(
                "firehose-parquet.chain_name_aliases",
                ei.chain_name_aliases.join(","),
            );
        }
        if !ei.first_streamable_block_id.is_empty() {
            meta.add(
                "firehose-parquet.first_streamable_block_id",
                &ei.first_streamable_block_id,
            );
            meta.add(
                "firehose-parquet.first_streamable_block_num",
                ei.first_streamable_block_num.to_string(),
            );
        } else if ei.first_streamable_block_num > 0 {
            meta.add(
                "firehose-parquet.first_streamable_block_num",
                ei.first_streamable_block_num.to_string(),
            );
        }
        if !ei.block_features.is_empty() {
            meta.add(
                "firehose-parquet.block_features",
                ei.block_features.join(","),
            );
        }
    }
    if block_type.is_some_and(|kind| kind.profile().block_id_text) {
        // The ids are the decimal block number as text, whatever the bytes
        // encoding (`ChainProfile::block_id_text`).
        meta.add(
            "firehose-parquet.block_id_encoding",
            DECIMAL_BLOCK_ID_ENCODING,
        );
    } else if let Some(encoding) = encoding {
        if let Some(block_id_encoding) = output_block_id_encoding_label(encoding) {
            meta.add("firehose-parquet.block_id_encoding", block_id_encoding);
        }
    } else if let Some(ref ei) = endpoint_info {
        if ei.block_id_encoding > 0 {
            meta.add(
                "firehose-parquet.block_id_encoding",
                block_id_encoding_label(ei.block_id_encoding),
            );
        }
    }
}

fn build_file_metadata(
    block_type: ChainKind,
    encoding: &firehose_parquet::encode::EncodeBytes,
    endpoint: &str,
    compression: Compression,
    endpoint_info: &Option<EndpointInfo>,
) -> ParquetFileMetadata {
    let mut meta = ParquetFileMetadata::new();
    add_common_file_metadata(
        &mut meta,
        Some(block_type),
        Some(encoding),
        endpoint,
        endpoint_info,
    );
    meta.add("firehose-parquet.compression", compression.to_string());
    meta
}

fn maybe_add_synthetic_timestamp_metadata(
    meta: &mut ParquetFileMetadata,
    block_type: ChainKind,
    synthetic_partition_routing: bool,
) {
    if block_type.profile().nullable_timestamps && synthetic_partition_routing {
        meta.add("firehose-parquet.synthetic_timestamps", "true");
        meta.add(
            "firehose-parquet.synthetic_timestamp_policy",
            "last_known_partition_routing",
        );
    }
}

/// EVM always writes all executions. A filtered cursor can only be
/// ignored for a read-only preview. Other families retain their filters.
fn resolve_include_failed_transactions(
    block_type: Option<ChainKind>,
    include_flag: bool,
    exclude_flag: bool,
    cursor_state: Option<&CursorState>,
    cursor_override: bool,
) -> Result<(bool, Vec<String>)> {
    let mut warnings = Vec::new();
    if block_type.is_some_and(|kind| kind.profile().failed_transactions_by_default) {
        if exclude_flag {
            bail!("raw EVM v2 includes all execution and cannot use --exclude-failed-transactions");
        }
        if !cursor_override
            && cursor_state.is_some_and(|cursor| !cursor.include_failed_transactions)
        {
            bail!("raw EVM v2 requires failed transactions. Use a new empty output root or keep this dataset on fireparq 1.x");
        }
        if include_flag {
            warnings.push("--include-failed-transactions is deprecated for EVM. All transactions are always included".to_string());
        }
        return Ok((true, warnings));
    }
    if exclude_flag && include_flag {
        warnings.push(
            "--include-failed-transactions is ignored because --exclude-failed-transactions is set"
                .to_string(),
        );
    }
    Ok((include_flag && !exclude_flag, warnings))
}

fn add_cursor_compatibility_metadata(
    meta: &mut ParquetFileMetadata,
    extended: bool,
    final_blocks_only: bool,
    include_failed_transactions: bool,
) {
    meta.add("firehose-parquet.extended", extended.to_string());
    meta.add(
        "firehose-parquet.final_blocks_only",
        final_blocks_only.to_string(),
    );
    meta.add(
        "firehose-parquet.include_failed_transactions",
        include_failed_transactions.to_string(),
    );
}

fn build_cursor_file_metadata(
    block_type: Option<ChainKind>,
    encoding: Option<&EncodeBytes>,
    endpoint: &str,
    compression: Compression,
    endpoint_info: &Option<EndpointInfo>,
    extended: bool,
    final_blocks_only: bool,
    include_failed_transactions: bool,
) -> ParquetFileMetadata {
    let mut meta = ParquetFileMetadata::new();
    add_common_file_metadata(&mut meta, block_type, encoding, endpoint, endpoint_info);
    meta.add("firehose-parquet.compression", compression.to_string());
    meta.add("firehose-parquet.partition", "date");
    add_cursor_compatibility_metadata(
        &mut meta,
        extended,
        final_blocks_only,
        include_failed_transactions,
    );
    meta
}

/// Whether blocks of this family route by the last known block time: every
/// table is partitioned by date, and these families may omit block times.
fn use_last_known_timestamp_partition_routing(block_type: ChainKind) -> bool {
    block_type.profile().nullable_timestamps
}

fn validate_block_timestamp(block_num: u64, timestamp: i64) -> Result<()> {
    firehose_parquet::traits::checked_timestamp(timestamp)?;
    if timestamp != 0 {
        return Ok(());
    }
    Err(anyhow!(
        "block {block_num} is missing timestamp metadata; date partitioning requires timestamps"
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GenesisTimestampBootstrapAction {
    None,
    Buffer,
    Anchored {
        anchor_block: u64,
        buffered_blocks: u64,
        first_buffered_block: u64,
    },
}

#[derive(Debug, Clone)]
struct GenesisTimestampBootstrap {
    enabled: bool,
    requested_start_block: Option<u64>,
    first_buffered_block: Option<u64>,
    buffered_blocks: u64,
}

#[derive(Debug, Clone)]
struct BufferedBootstrapBlock {
    received_ordinal: u64,
    block_bytes: prost::bytes::Bytes,
    cursor: String,
    fork_step: Option<String>,
    identity: BlockIdentity,
}

impl GenesisTimestampBootstrap {
    fn new(requested_start_block: Option<u64>) -> Self {
        Self {
            enabled: true,
            requested_start_block,
            first_buffered_block: None,
            buffered_blocks: 0,
        }
    }

    fn observe_block(
        &mut self,
        blocks_processed: u64,
        block_number: u64,
        timestamp: i64,
    ) -> GenesisTimestampBootstrapAction {
        if !self.enabled {
            return GenesisTimestampBootstrapAction::None;
        }

        if blocks_processed > 0 {
            self.enabled = false;
            return GenesisTimestampBootstrapAction::None;
        }

        if let Some(first_buffered_block) = self.first_buffered_block {
            if timestamp == 0 {
                self.buffered_blocks += 1;
                return GenesisTimestampBootstrapAction::Buffer;
            }

            self.enabled = false;
            return GenesisTimestampBootstrapAction::Anchored {
                anchor_block: block_number,
                buffered_blocks: self.buffered_blocks,
                first_buffered_block,
            };
        }

        if self.requested_start_block != Some(block_number) || timestamp != 0 {
            self.enabled = false;
            return GenesisTimestampBootstrapAction::None;
        }

        self.first_buffered_block = Some(block_number);
        self.buffered_blocks = 1;
        GenesisTimestampBootstrapAction::Buffer
    }
}

fn missing_genesis_timestamp_bootstrap_error(
    first_buffered_block: u64,
    buffered_blocks: u64,
) -> anyhow::Error {
    anyhow!(
        "buffered {buffered_blocks} timestamp-less bootstrap block(s) starting at block {first_buffered_block}, but no later block with timestamp metadata was found before the stream ended"
    )
}

fn take_anchored_bootstrap_blocks(
    buffered_blocks: &mut Vec<BufferedBootstrapBlock>,
    anchor_timestamp: i64,
) -> Vec<BufferedBootstrapBlock> {
    buffered_blocks
        .drain(..)
        .map(|mut block| {
            block.identity.timestamp = anchor_timestamp;
            block
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimestampAnchor {
    block_num: u64,
    timestamp: i64,
}

#[derive(Debug, Clone, Default)]
struct TimestampRouting {
    enabled: bool,
    last_anchor: Option<TimestampAnchor>,
}

impl TimestampRouting {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            last_anchor: enabled.then_some(TimestampAnchor {
                block_num: 0,
                timestamp: SOLANA_GENESIS_ROUTING_SECONDS,
            }),
        }
    }

    fn restore_anchor(&mut self, block_num: u64, timestamp: i64) {
        if self.enabled {
            self.last_anchor = Some(TimestampAnchor {
                block_num,
                timestamp,
            });
        }
    }

    fn route_block(
        &mut self,
        block_bytes: impl Into<prost::bytes::Bytes>,
        cursor: String,
        fork_step: Option<String>,
        identity: BlockIdentity,
    ) -> anyhow::Result<BufferedBootstrapBlock> {
        let current = BufferedBootstrapBlock {
            received_ordinal: 0,
            block_bytes: block_bytes.into(),
            cursor,
            fork_step,
            identity,
        };

        if !self.enabled {
            if current.identity.timestamp != 0 {
                self.last_anchor = Some(TimestampAnchor {
                    block_num: current.identity.block_num,
                    timestamp: current.identity.timestamp,
                });
            }
            return Ok(current);
        }

        if current.identity.timestamp == 0 {
            let mut current = current;
            let anchor = self.last_anchor.ok_or_else(|| {
                anyhow!(
                    "nullable-timestamp partition routing requires a last-known timestamp anchor"
                )
            })?;
            current.identity.timestamp = anchor.timestamp;
            return Ok(current);
        }

        let anchor = TimestampAnchor {
            block_num: current.identity.block_num,
            timestamp: current.identity.timestamp,
        };
        self.last_anchor = Some(anchor);
        Ok(current)
    }
}

fn restore_sparse_routing_cursor_anchor(
    timestamp_routing: &mut TimestampRouting,
    cursor_state: Option<&CursorState>,
    cursor_override: bool,
    block_type: ChainKind,
) {
    if cursor_override || !use_last_known_timestamp_partition_routing(block_type) {
        return;
    }

    let Some(cursor_state) = cursor_state else {
        return;
    };

    if let Some(last_timestamp) = cursor_state.last_timestamp {
        timestamp_routing.restore_anchor(cursor_state.last_block_num, last_timestamp);
        info!(
            stored_cursor_last_block_num = cursor_state.last_block_num,
            last_timestamp, "restored sparse-routing timestamp anchor from cursor.parquet"
        );
    } else {
        warn!(
            stored_cursor_last_block_num = cursor_state.last_block_num,
            "legacy cursor.parquet is missing last_timestamp; resume timestamp anchoring may be less precise until a new timestamped block arrives"
        );
    }
}

fn update_bootstrap_buffer_metrics(
    pipeline_metrics: &metrics::PipelineMetrics,
    buffered: &[BufferedBootstrapBlock],
) {
    pipeline_metrics
        .bootstrap_buffered_bytes
        .set(buffered.iter().fold(0_i64, |sum, block| {
            sum.saturating_add(i64::try_from(block.block_bytes.len()).unwrap_or(i64::MAX))
        }));
    pipeline_metrics
        .bootstrap_buffered_blocks
        .set(i64::try_from(buffered.len()).unwrap_or(i64::MAX));
}

fn update_mapper_buffer_metrics(
    metrics: &metrics::PipelineMetrics,
    mapper: &mut dyn BlockMapper,
) -> MapperBufferEstimate {
    let rows = mapper.total_rows();
    // Empty builders can retain offset-array headers/capacity; these gauges
    // describe populated logical buffers, not allocator reserve.
    let estimates = if rows == 0 {
        MapperBufferEstimate::default()
    } else {
        MapperBufferEstimate::from_table_sizes(
            mapper.table_estimates().into_iter().map(|(_, bytes)| bytes),
        )
    };
    metrics.record_mapper_buffer(
        rows,
        usize::try_from(estimates.largest_table_bytes).unwrap_or(usize::MAX),
    );
    metrics
        .mapper_buffer_estimated_bytes
        .set(i64::try_from(estimates.total_bytes).unwrap_or(i64::MAX));
    estimates
}

fn should_emit_progress_log(counter: u64) -> bool {
    counter > 0 && counter % 100 == 0
}

/// Parse `--block-type`; `None` is `auto`.
fn parse_requested_block_type(block_type: &str) -> Result<Option<ChainKind>> {
    let block_type = block_type.to_lowercase();
    if block_type == "auto" {
        return Ok(None);
    }
    ChainKind::from_label(&block_type).map(Some).ok_or_else(|| {
        anyhow!(
            "unsupported block type: {block_type}. Supported: {}",
            BLOCK_TYPES.join(", ")
        )
    })
}

fn detect_block_type(type_url: &str) -> Result<ChainKind> {
    ChainKind::from_type_url(type_url)
        .ok_or_else(|| anyhow!("unable to auto-detect block type from type_url: {type_url}"))
}

/// Resolve `EncodeBytes` from the endpoint info `block_id_encoding` field.
///
/// Encoding values (from `InfoResponse.BlockIdEncoding`):
///   0 = UNSET, 1 = HEX, 2 = 0X_HEX, 3 = BASE58
fn encode_bytes_from_block_id_encoding(encoding: i32) -> Option<EncodeBytes> {
    match encoding {
        1 => Some(EncodeBytes::Hex),    // BLOCK_ID_ENCODING_HEX
        2 => Some(EncodeBytes::Hex),    // BLOCK_ID_ENCODING_0X_HEX
        3 => Some(EncodeBytes::Base58), // BLOCK_ID_ENCODING_BASE58
        _ => None,                      // UNSET or unknown
    }
}

/// Resolve the output only after a successful metadata lookup. Neither a
/// network alias nor a block family proves the endpoint's canonical suffix.
///
/// The dataset root is `--output` as given, with `{chain}` expanded to the
/// endpoint's `chain_name` ([`resolve_output_root`]). A nonempty `chain_name`
/// is required either way: it stays in file metadata and in the protected
/// dataset identity.
fn resolve_output(output: &Path, endpoint_info: &Option<EndpointInfo>) -> Result<PathBuf> {
    let chain_name = endpoint_info
        .as_ref()
        .map_or("", |info| info.chain_name.as_str());
    let output = output.to_str().context("--output must be valid UTF-8")?;
    Ok(PathBuf::from(resolve_output_root(output, chain_name)?))
}

async fn ensure_endpoint_available(
    client: &FirehoseClient,
    endpoint: &str,
    network: Option<&str>,
) -> Result<()> {
    client.healthcheck().await.map_err(|err| {
        if let Some(network) = network {
            anyhow!(
                "resolved endpoint for --network `{network}` is unavailable or unhealthy: {endpoint}. verify the network is still supported or provide --endpoint explicitly. root cause: {err}"
            )
        } else {
            anyhow!(
                "Firehose endpoint `{endpoint}` is unavailable or unhealthy; verify --endpoint/ENDPOINT and try again. root cause: {err}"
            )
        }
    })
}

fn infer_ingestion_live_mode(stop_block: Option<u64>) -> bool {
    stop_block.is_none()
}

/// The data origin of the streamed network (`NETWORK_DATA_ORIGINS`), by the
/// EndpointInfo chain name, or by the resolved `--network` alias when
/// EndpointInfo has no chain name. The alias fallback is defensive only:
/// `build` refuses an EndpointInfo with an empty chain name
/// (`retry_endpoint_info` in `firehose-parquet/src/grpc.rs`).
fn resolve_network_data_origin(
    endpoint_info: &Option<EndpointInfo>,
    network: Option<&str>,
) -> Option<&'static NetworkDataOrigin> {
    endpoint_info
        .as_ref()
        .map(|info| info.chain_name.trim())
        .filter(|chain_name| !chain_name.is_empty())
        .or(network)
        .and_then(network_data_origin)
}

/// The start block of a run. A stored cursor's start wins unless
/// `--cursor-override`. Otherwise `--start-block`, else the endpoint's first
/// streamable block. A network with a data origin starts there when the
/// endpoint advertises earlier blocks, and refuses an explicit earlier start;
/// resuming from a stored cursor is unaffected.
fn resolve_ingestion_start_block(
    start_block: Option<u64>,
    cursor_state: Option<&CursorState>,
    endpoint_info: &Option<EndpointInfo>,
    cursor_override: bool,
    data_origin: Option<&NetworkDataOrigin>,
) -> Result<Option<u64>> {
    if !cursor_override {
        if let Some(cursor_start_block) = cursor_state.and_then(|state| state.start_block) {
            return Ok(Some(cursor_start_block));
        }
    }
    // A stored cursor resumes the stream: the origin only bounds new starts.
    let data_origin = data_origin.filter(|_| cursor_override || cursor_state.is_none());
    let first_streamable = endpoint_info
        .as_ref()
        .map(|info| info.first_streamable_block_num);

    if let Some(start_block) = start_block {
        if let Some(origin) = data_origin.filter(|origin| start_block < origin.first_block) {
            // The start an omitted --start-block gets: the later of the
            // origin and the endpoint's first streamable block.
            let default_start =
                first_streamable.map_or(origin.first_block, |first| first.max(origin.first_block));
            bail!(
                "--start-block {start_block} is before the data origin of network `{network}`, block {first}: {reason}. Use --start-block {first} or later, or omit --start-block to start at block {default_start}",
                network = origin.chain_name,
                first = origin.first_block,
                reason = origin.reason,
            );
        }
        return Ok(Some(start_block));
    }

    match (first_streamable, data_origin) {
        (first_streamable, Some(origin))
            if first_streamable.is_none_or(|first| first < origin.first_block) =>
        {
            info!(
                network = origin.chain_name,
                data_origin_block = origin.first_block,
                // Recorded as a plain number, and omitted without EndpointInfo.
                first_streamable_block_num = first_streamable,
                reason = origin.reason,
                "no --start-block: starting at the network's data origin instead of the endpoint's first streamable block"
            );
            Ok(Some(origin.first_block))
        }
        (Some(first_streamable), _) => Ok(Some(first_streamable)),
        (None, _) => Err(anyhow!(
            "--start-block is required when neither an existing cursor nor the endpoint exposes first_streamable_block_num"
        )),
    }
}

/// `validate_stop_block_after_start` for the resolved start block. When the
/// start is a network's data origin rather than an explicit `--start-block`,
/// the error says so, because the user never passed that block.
fn validate_stop_block_after_resolved_start(
    requested_start_block: Option<u64>,
    start_block: Option<u64>,
    stop_block: Option<u64>,
    data_origin: Option<&NetworkDataOrigin>,
) -> Result<()> {
    firehose_parquet::cli::validate_stop_block_after_start(start_block, stop_block).map_err(
        |err| match data_origin {
            Some(origin)
                if requested_start_block.is_none() && start_block == Some(origin.first_block) =>
            {
                anyhow!(
                    "{err} (the start block is the data origin of network `{network}`; --stop-block must be after {first})",
                    network = origin.chain_name,
                    first = origin.first_block,
                )
            }
            _ => err,
        },
    )
}

fn stream_resume_cursor(
    cursor_state: Option<&CursorState>,
    cursor_override: bool,
) -> Option<String> {
    if cursor_override {
        None
    } else {
        cursor_state.map(|state| state.cursor.clone())
    }
}

/// Drops blocks below the effective start block before they are mapped.
///
/// Without a resume cursor, a Firehose request whose start block is above the
/// last irreversible block (LIB) is served from LIB+1, so the first blocks can
/// be below `--start-block`. With a cursor the server resumes after the cursor,
/// which is never below the run's start block, so the filter is only a guard.
#[derive(Debug)]
struct StartBlockFilter {
    start_block: Option<u64>,
    skipped: u64,
}

impl StartBlockFilter {
    fn new(start_block: Option<u64>) -> Self {
        Self {
            start_block,
            skipped: 0,
        }
    }

    /// Returns `true` when the block should be mapped. Blocks below the start
    /// block are counted and rejected; the first one is logged.
    fn admit(&mut self, block_num: u64) -> bool {
        match self.start_block {
            Some(start_block) if block_num < start_block => {
                if self.skipped == 0 {
                    warn!(
                        block_num,
                        start_block,
                        "Firehose streamed a block below --start-block (a start above the last irreversible block is served from LIB+1); skipping blocks below the start block"
                    );
                }
                self.skipped += 1;
                false
            }
            _ => true,
        }
    }
}

/// Dry-run check that a bounded stream which ended cleanly reached its last
/// requested block (`stop_block - 1`). `last_block_num` is the highest block
/// processed by this run or recorded in the legacy cursor it previewed.
///
/// This mirrors the protected completion rule (`Checkpoint::complete_request`)
/// on every chain: a sparse or empty tail cannot prove the bound, even where
/// block numbers legitimately skip (Solana, NEAR, Beacon). A dry run therefore
/// fails exactly where the real build would retain its prefix and exit nonzero.
fn ensure_bounded_stream_reached_stop(stop_block: u64, last_block_num: Option<u64>) -> Result<()> {
    let last_requested_block = stop_block.saturating_sub(1);
    if last_block_num.is_some_and(|block| block >= last_requested_block) {
        return Ok(());
    }
    let reached =
        last_block_num.map_or_else(|| "no block".to_string(), |block| format!("block {block}"));
    Err(anyhow!(
        "Firehose stream ended at {reached}, before the last requested block {last_requested_block} (--stop-block {stop_block} is exclusive). A real build would keep the accepted prefix but exit nonzero, on every chain, because a sparse or empty tail cannot prove the bound; choose a stop bound ending at an observed block"
    ))
}

/// Validate the effective cursor before startup I/O.
fn validate_cursor_storage(config: &Config) -> Result<()> {
    firehose_parquet::s3::validate_output_bucket(
        config.output.to_string_lossy().as_ref(),
        config.s3_bucket.as_deref(),
    )?;
    for path in std::iter::once(config.output.to_string_lossy().into_owned())
        .chain(config.cursor_path.iter().cloned())
        .filter(|path| path.starts_with("s3://"))
    {
        validate_s3_output_credentials(
            &path,
            config.aws_access_key_id.as_deref(),
            config.aws_secret_access_key.as_deref(),
        )?;
        let (bucket, _) = firehose_parquet::writer::parse_s3_url(&path)?;
        if let Some(endpoint) = config.aws_endpoint_url.as_deref() {
            firehose_parquet::s3::endpoint_is_bucket_bound(endpoint, &bucket)?;
        }
    }
    Ok(())
}

fn resolve_cursor_location(
    config: &firehose_parquet::config::Config,
) -> Result<Option<CursorLocation>> {
    validate_cursor_storage(config)?;
    if let Some(ref cp) = config.cursor_path {
        let output_str = config.output.to_string_lossy().to_string();
        Ok(Some(CursorLocation::resolve(&output_str, cp, |bucket| {
            firehose_parquet::s3::build_ingestion_mutation_client(config, bucket)
        })?))
    } else {
        Ok(None)
    }
}

/// Load a legacy cursor for a read-only `fireparq build --dry-run`.
///
/// Protected builds never call this: they resume only from output authority.
/// A cursor that exists but cannot be read (permission denied, S3 5xx/403,
/// truncated or corrupt file) is a hard error rather than a silent fresh
/// start. With `--cursor-override` the dry run ignores the unreadable cursor
/// and previews the CLI bounds instead.
fn load_existing_cursor(
    cursor_location: Option<&CursorLocation>,
    cursor_override: bool,
) -> Result<Option<CursorState>> {
    let Some(cursor_location) = cursor_location else {
        return Ok(None);
    };
    match cursor_location.load() {
        Ok(state) => Ok(state),
        Err(error) if cursor_override => {
            warn!(
                error = %format!("{error:#}"),
                "ignoring unreadable cursor because --cursor-override is set; restarting from CLI-provided/default bounds"
            );
            Ok(None)
        }
        Err(error) => Err(error.context(
            "stored cursor exists but could not be loaded; this read-only dry run refuses to guess a resume point. Fix access to the cursor, or pass --cursor-override to ignore it for this dry run only. A real build never resumes from this file: it reads output authority, repairs a missing mirror and refuses a corrupt one",
        )),
    }
}

fn format_block_timestamp(timestamp: i64) -> Result<String> {
    let dt = time::OffsetDateTime::from_unix_timestamp(timestamp)
        .map_err(|err| anyhow!("invalid unix timestamp {timestamp}: {err}"))?;
    Ok(format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        dt.year(),
        dt.month() as u8,
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    ))
}

// Progress logging must never turn an otherwise successful operation into an error.
fn format_optional_block_timestamp(timestamp: i64) -> Option<String> {
    (timestamp != 0).then(|| {
        format_block_timestamp(timestamp)
            .unwrap_or_else(|_| format!("invalid unix timestamp {timestamp}"))
    })
}

/// Check if the endpoint supports `extended` block features.
fn supports_extended(endpoint_info: &Option<EndpointInfo>) -> bool {
    endpoint_info.as_ref().map_or(false, |ei| {
        ei.block_features.iter().any(|f| f == "extended")
    })
}

/// A [`ChainProfile`] property that decides chain-specific flag handling.
type ProfileProperty = fn(&ChainProfile) -> bool;

fn has_vote_transactions(profile: &ChainProfile) -> bool {
    profile.vote_transactions
}

fn has_unsupported_extended_output(profile: &ChainProfile) -> bool {
    profile.extended == ExtendedOutput::Unsupported
}

/// Whether `name` strictly identifies a family with `property` (see
/// `ChainProfile::strict_chain_names`).
fn chain_name_has(name: &str, property: ProfileProperty) -> bool {
    ChainKind::ALL
        .into_iter()
        .any(|kind| property(kind.profile()) && kind.matches_chain_name(name))
}

fn endpoint_chain_has(endpoint_info: &Option<EndpointInfo>, property: ProfileProperty) -> bool {
    endpoint_info.as_ref().is_some_and(|ei| {
        chain_name_has(&ei.chain_name, property)
            || ei
                .chain_name_aliases
                .iter()
                .any(|alias| chain_name_has(alias, property))
    })
}

fn cursor_metadata_block_type<'a>(cursor_state: Option<&'a CursorState>) -> Option<&'a str> {
    cursor_state.and_then(|state| state.get_metadata("firehose-parquet.block_type"))
}

fn cursor_chain_has(cursor_state: Option<&CursorState>, property: ProfileProperty) -> bool {
    cursor_metadata_block_type(cursor_state).is_some_and(|name| chain_name_has(name, property))
        || cursor_state.is_some_and(|state| {
            state
                .get_metadata("firehose-parquet.chain_name")
                .is_some_and(|name| chain_name_has(name, property))
                || state
                    .get_metadata("firehose-parquet.chain_name_aliases")
                    .is_some_and(|aliases| {
                        aliases
                            .split(',')
                            .any(|alias| chain_name_has(alias, property))
                    })
        })
}

/// Whether the chain has `property` before the first block: from an explicit
/// `--block-type`, or for `auto` (`None`) from a strict chain-name match in the
/// endpoint or cursor metadata.
fn chain_has(
    requested_block_type: Option<ChainKind>,
    endpoint_info: &Option<EndpointInfo>,
    cursor_state: Option<&CursorState>,
    property: ProfileProperty,
) -> bool {
    match requested_block_type {
        Some(kind) => property(kind.profile()),
        None => {
            endpoint_chain_has(endpoint_info, property) || cursor_chain_has(cursor_state, property)
        }
    }
}

/// Whether the chain is known to lack `property` before the first block. For
/// `auto`, endpoint metadata decides when present; otherwise only a cursor
/// `block_type` makes the chain known.
fn chain_known_without(
    requested_block_type: Option<ChainKind>,
    endpoint_info: &Option<EndpointInfo>,
    cursor_state: Option<&CursorState>,
    property: ProfileProperty,
) -> bool {
    match requested_block_type {
        Some(kind) => !property(kind.profile()),
        None => {
            if endpoint_info.is_some() {
                !endpoint_chain_has(endpoint_info, property)
            } else {
                cursor_metadata_block_type(cursor_state)
                    .is_some_and(|block_type| !chain_name_has(block_type, property))
            }
        }
    }
}

/// Chain-specific feature handling that is resolved before the first block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PreStreamChainFeatures {
    /// The chain writes `vote_transactions`; `--without-votes` applies.
    vote_transactions: bool,
    /// Extended output is statically unsupported and always disabled.
    extended_unsupported: bool,
    /// The chain is known and has no `vote_transactions`: `--without-votes`
    /// warns, and extended output follows the endpoint capability.
    known_without_votes: bool,
}

impl PreStreamChainFeatures {
    fn resolve(
        requested_block_type: Option<ChainKind>,
        endpoint_info: &Option<EndpointInfo>,
        cursor_state: Option<&CursorState>,
    ) -> Self {
        Self {
            vote_transactions: chain_has(
                requested_block_type,
                endpoint_info,
                cursor_state,
                has_vote_transactions,
            ),
            extended_unsupported: chain_has(
                requested_block_type,
                endpoint_info,
                cursor_state,
                has_unsupported_extended_output,
            ),
            known_without_votes: chain_known_without(
                requested_block_type,
                endpoint_info,
                cursor_state,
                has_vote_transactions,
            ),
        }
    }
}

fn unsupported_chain_feature_flag_warnings(
    requested_block_type: Option<ChainKind>,
    endpoint_info: &Option<EndpointInfo>,
    cursor_state: Option<&CursorState>,
    without_extended: bool,
    without_votes: bool,
) -> Vec<&'static str> {
    let mut warnings = Vec::new();
    let features =
        PreStreamChainFeatures::resolve(requested_block_type, endpoint_info, cursor_state);

    if without_extended && features.extended_unsupported {
        warnings.push(without_extended_warning_message());
    }
    if without_votes && features.known_without_votes {
        warnings.push(without_votes_warning_message());
    }

    warnings
}

/// Extended output before the first block. Statically unsupported chains
/// disable it; other known chains log the endpoint capability. Protected runs
/// keep it only for a family that maps extended tables.
fn resolve_pre_stream_extended(
    features: PreStreamChainFeatures,
    block_type: Option<ChainKind>,
    extended_enabled: bool,
    without_extended: bool,
    endpoint_info: &Option<EndpointInfo>,
    dry_run: bool,
) -> bool {
    let mut extended = extended_enabled;
    if features.extended_unsupported {
        extended = false;
    } else if features.known_without_votes {
        extended = resolve_extended_mode(extended, without_extended, endpoint_info);
    }
    let maps_extended_tables =
        block_type.is_some_and(|kind| kind.profile().extended == ExtendedOutput::Supported);
    if !dry_run && !maps_extended_tables {
        extended = false;
    }
    extended
}

/// Extended output for a family detected from the first payload (dry-run `auto`).
fn resolve_detected_extended(
    detected: ChainKind,
    extended_enabled: bool,
    without_extended: bool,
    endpoint_info: &Option<EndpointInfo>,
) -> bool {
    if has_unsupported_extended_output(detected.profile()) {
        false
    } else {
        resolve_extended_mode(extended_enabled, without_extended, endpoint_info)
    }
}

/// Check explicit options before contacting Firehose. The endpoint's
/// canonical chain name is checked separately once Info is available.
fn validate_solana_reader_request(
    args: &BuildArgs,
    requested: Option<ChainKind>,
    build: bool,
) -> Result<()> {
    if args.solana_readers == 1 {
        return Ok(());
    }
    if !build {
        bail!("--solana-readers requires build and cannot be used with backfill open");
    }
    let common = &args.common;
    if common.dry_run || args.cursor_override || !common.final_blocks_only {
        bail!("multiple Solana readers require --final-blocks-only=true and cannot use --dry-run or --cursor-override");
    }
    if requested.is_some_and(|kind| kind != ChainKind::Solana)
        || (common.endpoint.is_none()
            && args
                .network
                .as_deref()
                .is_some_and(|name| name != "solana-mainnet-beta"))
    {
        bail!(
            "multiple Solana readers require solana-mainnet-beta with --block-type solana or auto"
        );
    }
    let (Some(start), Some(stop)) = (common.start_block, common.stop_block) else {
        bail!("multiple Solana readers require explicit --start-block and --stop-block");
    };
    firehose_parquet::cli::validate_stop_block_after_start(Some(start), Some(stop))?;
    // Any requested slot can start an internal Firehose request, whose
    // start_block_num is signed. Never wrap a large slot to a relative start.
    if i64::try_from(stop - 1).is_err() {
        bail!("the last slot for multiple Solana readers must fit a signed Firehose start block");
    }
    Ok(())
}

fn validate_solana_reader_endpoint(args: &BuildArgs, info: &Option<EndpointInfo>) -> Result<()> {
    if args.solana_readers > 1
        && info.as_ref().map(|endpoint| endpoint.chain_name.as_str()) != Some("solana-mainnet-beta")
    {
        bail!("multiple Solana readers require a solana-mainnet-beta endpoint");
    }
    Ok(())
}

/// Refuse incompatible requests before taking ownership. An unresolved
/// dry-run mapper repeats this check when its first payload identifies it.
fn validate_evm_build(args: &BuildArgs, kind: Option<ChainKind>) -> Result<()> {
    if kind == Some(ChainKind::Evm) {
        if args.without_extended {
            bail!("raw EVM v2 requires Extended blocks and cannot use --without-extended");
        }
        if args.exclude_failed_transactions {
            bail!("raw EVM v2 includes all execution and cannot use --exclude-failed-transactions");
        }
    }
    Ok(())
}

fn without_extended_warning_message() -> &'static str {
    WITHOUT_EXTENDED_WARNING
}

fn without_votes_warning_message() -> &'static str {
    WITHOUT_VOTES_NON_SOLANA_WARNING
}

fn log_solana_vote_mode(with_votes: bool) {
    if with_votes {
        info!("Solana vote_transactions enabled");
    } else {
        info!("Solana vote_transactions disabled via --without-votes");
    }
}

fn add_with_votes_metadata(meta: &mut ParquetFileMetadata, with_votes: bool) {
    meta.add("firehose-parquet.with_votes", with_votes.to_string());
}

fn maybe_add_with_votes_metadata(
    meta: &mut ParquetFileMetadata,
    block_type: ChainKind,
    with_votes: bool,
) {
    if block_type.profile().vote_transactions {
        add_with_votes_metadata(meta, with_votes);
    }
}

fn parse_metadata_bool(value: &str) -> Option<bool> {
    match value {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn solana_with_votes_from_cursor(cursor_state: &CursorState) -> Option<bool> {
    cursor_state
        .get_metadata("firehose-parquet.with_votes")
        .and_then(parse_metadata_bool)
}

fn apply_solana_cursor_feature_validation(
    mismatches: &mut Vec<String>,
    cursor_state: &CursorState,
    with_votes: bool,
) {
    if let Some(stored_with_votes) = solana_with_votes_from_cursor(cursor_state) {
        if stored_with_votes != with_votes {
            mismatches.push(format!(
                "with_votes: cursor={} vs current={}",
                stored_with_votes, with_votes
            ));
        }
    } else if with_votes
        && !mismatches
            .iter()
            .any(|mismatch| mismatch.starts_with("extended:"))
    {
        mismatches.push(format!(
            "with_votes: cursor=unknown vs current={}",
            with_votes
        ));
    }
}

fn apply_antelope_cursor_feature_validation(mismatches: &mut Vec<String>) {
    mismatches.retain(|mismatch| !mismatch.starts_with("extended:"));
}

/// Keep extended output enabled by default while logging endpoint capability
/// when available.
fn resolve_extended_mode(
    extended_enabled: bool,
    without_extended: bool,
    endpoint_info: &Option<EndpointInfo>,
) -> bool {
    let endpoint_supports_extended = supports_extended(endpoint_info);

    if endpoint_supports_extended {
        if extended_enabled {
            info!("endpoint advertises extended block features; extended output enabled");
        } else {
            info!(
                "endpoint advertises extended block features; extended output disabled via --without-extended"
            );
        }
    } else if without_extended {
        warn!("{}", without_extended_warning_message());
    }

    extended_enabled
}

/// Whether to report the loaded env file on stderr. Commands that install the
/// tracing subscriber log it there instead (`init_tracing`); completions stay
/// silent because their output is a script.
fn env_file_notice_on_stderr(command: Option<&Commands>) -> bool {
    !matches!(
        command,
        Some(Commands::Build(_) | Commands::Completions { .. })
    )
}

/// An invocation that reads no setting: it only shows help or the version, or
/// prints a completion script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DisplayOnly {
    HelpOrVersion,
    Completions,
}

/// Whether clap, given these arguments alone, would only show help or the
/// version (`-h`, `--help`, `help`, `-V`, `--version`, or no arguments) or run
/// `completions`. Such a run needs no env file, so a file that cannot be loaded
/// does not stop it (#637); every other command still fails on it.
fn display_only<I, T>(args: I) -> Option<DisplayOnly>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    use clap::error::ErrorKind;
    match Cli::try_parse_from(args) {
        Ok(Cli {
            command: Some(Commands::Completions { .. }),
            ..
        }) => Some(DisplayOnly::Completions),
        Ok(_) => None,
        Err(error) => matches!(
            error.kind(),
            ErrorKind::DisplayHelp
                | ErrorKind::DisplayVersion
                | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
        )
        .then_some(DisplayOnly::HelpOrVersion),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Only ./.env or an explicit --env-file / FIREPARQ_ENV_FILE; never parents
    // (#617). It is loaded before clap parses, so that env-backed arguments see
    // its values. A file that cannot be loaded fails every command except help,
    // the version and completions, which read no setting (#637).
    let env_file = match load_env_file(std::env::args_os()) {
        Ok(loaded) => loaded,
        Err(error) => match display_only(std::env::args_os()) {
            Some(DisplayOnly::HelpOrVersion) => {
                eprintln!("warning: {error:#}; ignored, since this only shows help or the version");
                None
            }
            // Silent: the output is a script.
            Some(DisplayOnly::Completions) => None,
            None => return Err(error),
        },
    };
    let cli = Cli::parse();
    if env_file_notice_on_stderr(cli.command.as_ref()) {
        // Commands without a log subscriber still say which file supplied settings.
        if let Some(loaded) = env_file.as_ref() {
            eprintln!("{}", loaded.summary());
        }
    }

    if let Some(ref cmd) = cli.command {
        match cmd {
            Commands::Recovery(command) => {
                firehose_parquet::recovery::run_recovery(command).await?;
                return Ok(());
            }
            Commands::Backfill(firehose_parquet::backfill::BackfillCommands::Open(args)) => {
                ingestion::run_backfill_open(args, &cli.global).await?;
                return Ok(());
            }
            Commands::Backfill(command) => {
                firehose_parquet::backfill::run_backfill(command).await?;
                return Ok(());
            }
            Commands::Completions { shell } => {
                firehose_parquet::cli::generate_completions::<Cli>(*shell);
                return Ok(());
            }
            Commands::Build(build_args) => {
                run_ingestion(build_args, &cli.global).await?;
                return Ok(());
            }
            Commands::Maintenance => {
                // Its JSON lines are stdout; the exit status is the job's.
                let env = |name: &str| std::env::var(name).ok();
                let status = fireparq_maintenance::run(&env, &mut std::io::stdout()).await;
                std::process::exit(status);
            }
            Commands::HypercoreReference(args) => {
                // Likewise. Exiting here never waits for the HTTP client's
                // pool, so a run cannot hang into its activeDeadlineSeconds.
                let env = |name: &str| std::env::var(name).ok();
                let status = fireparq_reference::run(args, &env, Box::new(std::io::stdout())).await;
                std::process::exit(status);
            }
            Commands::Derive(args) => {
                // Likewise: JSON lines on stdout, and the job's exit status.
                let env = |name: &str| std::env::var(name).ok();
                let mut settings = fireparq_derive::Settings::from(args);
                if let Some(job) = &mut settings.solana {
                    let kind = ChainKind::Solana;
                    let mut mapper = kind.create_mapper(MapperOptions {
                        with_votes: false,
                        include_failed_transactions: true,
                        include_fork_step: false,
                        synthetic_partition_routing: false,
                        encode_bytes: kind.default_bytes_encoding(),
                    });
                    let batches = mapper.flush()?;
                    let names = mapper.table_names();
                    let types = kind.profile().delta_types();
                    job.inventory = declare_inventory(&batches, &names, &types)?;
                    for (name, schema) in declare_data_schemas(&batches, &names, &types)? {
                        job.columns
                            .insert(name, firehose_parquet::delta::delta_columns(&schema)?);
                    }
                }
                let status = fireparq_derive::run_with(
                    settings,
                    fireparq_derive::Runtime::system(&env),
                    Box::new(std::io::stdout()),
                )
                .await;
                std::process::exit(status);
            }
            Commands::Inspect {
                path,
                schema_only,
                json,
                aws,
            } => {
                let aws = AwsConfig::from(aws);
                firehose_parquet::cli::inspect_parquet(path, *schema_only, *json, Some(&aws))?;
                return Ok(());
            }
            Commands::Validate {
                path,
                cross_partition,
                allow_gaps,
                aws,
            } => {
                let aws = AwsConfig::from(aws);
                let opts = firehose_parquet::cli::ValidateOptions {
                    cross_partition: *cross_partition,
                    allow_gaps: *allow_gaps,
                };
                let result = firehose_parquet::cli::validate_table(path, Some(&aws), &opts)?;
                result.print(path);
                if !result.is_valid() {
                    std::process::exit(1);
                }
                return Ok(());
            }
        }
    }

    unreachable!("clap enforces a subcommand")
}

#[cfg(test)]
mod tests;
