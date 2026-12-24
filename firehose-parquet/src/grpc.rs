use crate::config::Config;
use crate::metrics::PipelineMetrics;
use crate::traits::BlockIdentity;
use anyhow::{Context, Result};
use backoff::ReconnectBackoff;
use firehose_protos::firehose;
use std::time::{Duration, Instant};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::{interceptor::InterceptedService, Interceptor};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tracing::{debug, info, warn};

pub use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod auth_tests;
mod backoff;
mod ordered;
pub use ordered::SolanaReaders;
#[cfg(test)]
mod transport_tests;

/// Error returned when work stops because shutdown was requested
/// (SIGINT/SIGTERM). Callers detect it with [`is_shutdown_error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("shutdown requested")]
pub struct ShutdownRequested;

/// Whether `error` (or any error in its chain) is [`ShutdownRequested`].
pub fn is_shutdown_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<ShutdownRequested>())
}

/// Await `future`, or return [`ShutdownRequested`] as soon as `shutdown` is
/// cancelled, whichever comes first.
pub async fn unless_shutdown<T>(
    shutdown: &CancellationToken,
    future: impl std::future::Future<Output = T>,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => Err(ShutdownRequested.into()),
        value = future => Ok(value),
    }
}

const FIREHOSE_TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const FIREHOSE_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const FIREHOSE_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EndpointKeepaliveSettings {
    tcp_keepalive: Duration,
    http2_keep_alive_interval: Duration,
    keep_alive_timeout: Duration,
    keep_alive_while_idle: bool,
}

/// Information about the Firehose endpoint, returned by the `EndpointInfo/Info` RPC.
#[derive(Debug, Clone)]
pub struct EndpointInfo {
    pub chain_name: String,
    pub chain_name_aliases: Vec<String>,
    pub first_streamable_block_num: u64,
    pub first_streamable_block_id: String,
    pub block_id_encoding: i32,
    pub block_features: Vec<String>,
}

/// A thin wrapper around the Firehose v2 gRPC `Stream` client that handles
/// connection, authentication, and streaming with automatic retry/resume.
pub struct FirehoseClient {
    config: Config,
    auth: AuthMetadata,
    metrics: Option<PipelineMetrics>,
}

/// gRPC authentication metadata, parsed once from the configured API key and
/// JWT token.
#[derive(Clone, Default)]
struct AuthMetadata {
    api_key: Option<MetadataValue<Ascii>>,
    bearer: Option<MetadataValue<Ascii>>,
}

impl AuthMetadata {
    /// Trim the credentials (a secret file often ends with a newline) and
    /// parse them into header values. Blank credentials are ignored.
    fn from_config(config: &Config) -> Result<Self> {
        let parse = |value: &Option<String>, format: fn(&str) -> String, what: &str| {
            value
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| {
                    MetadataValue::try_from(format(value)).map_err(|_| {
                        anyhow::anyhow!(
                            "{what} contains characters that are not allowed in a gRPC header (control characters or line breaks inside the value)"
                        )
                    })
                })
                .transpose()
        };
        Ok(Self {
            api_key: parse(&config.api_key, str::to_string, "the API key")?,
            bearer: parse(
                &config.jwt_token,
                |token| format!("Bearer {token}"),
                "the JWT token",
            )?,
        })
    }
}

impl Interceptor for AuthMetadata {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(ref key) = self.api_key {
            request.metadata_mut().insert("x-api-key", key.clone());
        }
        if let Some(ref bearer) = self.bearer {
            request
                .metadata_mut()
                .insert("authorization", bearer.clone());
        }
        Ok(request)
    }
}

// Generated tonic clients have separate concrete types with identical transport
// setters. Keep their private constructors typed while defining auth, response
// negotiation and the receive limit once for every RPC path.
macro_rules! rpc_client {
    ($constructor:ident, $module:ident, $client:ident) => {
        fn $constructor(
            &self,
            channel: Channel,
        ) -> firehose::$module::$client<InterceptedService<Channel, AuthMetadata>> {
            firehose::$module::$client::with_interceptor(channel, self.auth.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Zstd)
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                .max_decoding_message_size(self.config.grpc.max_message_bytes as usize)
        }
    };
}

impl FirehoseClient {
    /// Create a client. Fails if the API key or JWT token cannot be sent as a
    /// gRPC header.
    pub fn new(config: Config) -> Result<Self> {
        anyhow::ensure!(
            config.grpc.max_message_bytes > 0,
            "grpc.max_message_bytes must be greater than zero"
        );
        anyhow::ensure!(config.grpc.initial_window_bytes.is_none_or(|bytes| bytes > 0 && bytes <= i32::MAX as u32),
            "grpc.initial_window_bytes must be between 1 and 2147483647, or None for library defaults");
        let auth = AuthMetadata::from_config(&config)?;
        Ok(Self {
            config,
            auth,
            metrics: None,
        })
    }

    /// Set the pipeline metrics for Prometheus instrumentation.
    pub fn set_metrics(&mut self, metrics: PipelineMetrics) {
        self.metrics = Some(metrics);
    }

    fn endpoint_keepalive_settings() -> EndpointKeepaliveSettings {
        EndpointKeepaliveSettings {
            tcp_keepalive: FIREHOSE_TCP_KEEPALIVE,
            http2_keep_alive_interval: FIREHOSE_HTTP2_KEEPALIVE_INTERVAL,
            keep_alive_timeout: FIREHOSE_HTTP2_KEEPALIVE_TIMEOUT,
            keep_alive_while_idle: true,
        }
    }

    fn endpoint(&self) -> Result<Endpoint> {
        let uri = self.config.endpoint.clone();
        let keepalive = Self::endpoint_keepalive_settings();
        Endpoint::from_shared(uri.clone())
            .with_context(|| format!("invalid endpoint URI: {uri}"))
            .map(|endpoint| {
                endpoint
                    .initial_stream_window_size(self.config.grpc.initial_window_bytes)
                    .initial_connection_window_size(self.config.grpc.initial_window_bytes)
                    .http2_adaptive_window(self.config.grpc.adaptive_window)
                    .timeout(Duration::from_secs(300))
                    .connect_timeout(Duration::from_secs(30))
                    .tcp_keepalive(Some(keepalive.tcp_keepalive))
                    .http2_keep_alive_interval(keepalive.http2_keep_alive_interval)
                    .keep_alive_timeout(keepalive.keep_alive_timeout)
                    .keep_alive_while_idle(keepalive.keep_alive_while_idle)
            })
    }

    /// Build a tonic channel to the configured endpoint.
    async fn connect_with_log(&self, log_connect: bool) -> Result<Channel> {
        let uri = self.config.endpoint.clone();
        let mut endpoint = self.endpoint()?;

        // Determine if TLS should be used based on the URL scheme.
        // https:// → TLS enabled; http:// → plaintext (no TLS).
        let use_tls = self.config.endpoint.starts_with("https");

        if use_tls {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
        }

        let channel = endpoint
            .connect()
            .await
            .with_context(|| format!("connecting to {uri}"))?;
        if log_connect {
            info!(endpoint = %uri, tls = use_tls, "connected to Firehose");
        } else {
            debug!(endpoint = %uri, tls = use_tls, "connected to Firehose for sparse probe");
        }
        Ok(channel)
    }

    async fn connect(&self) -> Result<Channel> {
        self.connect_with_log(true).await
    }

    // Requests remain uncompressed; servers choose response compression.
    rpc_client!(stream_client, stream_client, StreamClient);
    rpc_client!(info_client, endpoint_info_client, EndpointInfoClient);

    /// Verify that the configured Firehose endpoint is reachable before
    /// startup relies on endpoint metadata or begins streaming.
    pub async fn healthcheck(&self) -> Result<()> {
        let uri = self.config.endpoint.clone();
        self.connect_with_log(false)
            .await
            .with_context(|| format!("Firehose endpoint `{uri}` is unavailable or unhealthy"))?;
        Ok(())
    }

    /// Fetch endpoint metadata with three attempts, a ten-second timeout per
    /// attempt, and bounded exponential backoff. Transient failures are errors,
    /// never a successful response without a chain name.
    pub async fn info(&self) -> Result<EndpointInfo> {
        let response = retry_endpoint_info(
            || async {
                let channel = self.connect().await?;
                let mut client = self.info_client(channel);
                let request = tonic::Request::new(firehose::InfoRequest {});
                Ok(client.info(request).await?.into_inner())
            },
            Duration::from_secs(10),
            Duration::from_millis(250),
        )
        .await?;
        let info = EndpointInfo {
            chain_name: response.chain_name,
            chain_name_aliases: response.chain_name_aliases,
            first_streamable_block_num: response.first_streamable_block_num,
            first_streamable_block_id: response.first_streamable_block_id,
            block_id_encoding: response.block_id_encoding,
            block_features: response.block_features,
        };
        info!(
            chain_name = %info.chain_name,
            block_id_encoding = info.block_id_encoding,
            block_features = ?info.block_features,
            "received endpoint info"
        );
        Ok(info)
    }

    /// Start streaming blocks. Calls `handler` for every block received as
    /// raw bytes (the `Any.value` field). The handler receives the raw bytes
    /// and the cursor string. When `initial_cursor` is provided, the stream
    /// resumes from that cursor; otherwise it starts fresh from
    /// `self.config.start_block`.
    ///
    /// On stream errors the client will retry with exponential back-off
    /// and resume from the last cursor. A clean end of stream is handled by
    /// [`clean_end_action`]: live streams reconnect, and a bounded stream that
    /// ends before its last requested block is resumed to confirm the range
    /// has no more blocks.
    ///
    /// Returns when a bounded stream is exhausted or an unrecoverable error
    /// occurs. Callers should still check which blocks were received, since
    /// an exhausted range can end below `stop_block - 1` (e.g. skipped slots).
    ///
    /// Every wait (connecting, the `Blocks` call, the next message, back-off)
    /// also watches `shutdown`, and returns [`ShutdownRequested`] as soon as
    /// it is cancelled. A block already passed to `handler` is never cut short.
    pub async fn stream_blocks<F>(
        &self,
        initial_cursor: Option<String>,
        shutdown: &CancellationToken,
        handler: F,
    ) -> Result<()>
    where
        F: FnMut(Vec<u8>, String, String, BlockIdentity, i32) -> Result<()>,
    {
        self.stream_blocks_with_quiet(initial_cursor, shutdown, None, &mut BlockFn(handler))
            .await
    }

    /// [`Self::stream_blocks`], which also calls [`StreamHandler::quiet`] once
    /// the stream has delivered no message for `quiet_after`: once per quiet
    /// period, which the next message ends. Reconnects do not end it, and the
    /// call comes as well while reconnecting (connecting, the `Blocks` call,
    /// back-off). The wait in progress continues after the call, so a quiet
    /// period never cancels a read. `None` never calls it.
    pub async fn stream_blocks_with_quiet<H: StreamHandler>(
        &self,
        initial_cursor: Option<String>,
        shutdown: &CancellationToken,
        quiet_after: Option<Duration>,
        handler: &mut H,
    ) -> Result<()> {
        let _activity = self.metrics.as_ref().map(PipelineMetrics::begin_stream);
        self.stream_range(
            initial_cursor,
            shutdown,
            quiet_after,
            handler,
            ReadMode::Direct,
            None,
        )
        .await
        .map(drop)
    }

    async fn stream_range<H: StreamHandler>(
        &self,
        initial_cursor: Option<String>,
        shutdown: &CancellationToken,
        quiet_after: Option<Duration>,
        handler: &mut H,
        mode: ReadMode,
        mut reusable: Option<Channel>,
    ) -> Result<Channel> {
        let mut cursor = initial_cursor;
        // A timeout of 0 means disabled.
        let stream_idle_timeout = self
            .config
            .stream_idle_timeout_secs
            .filter(|secs| *secs > 0)
            .map(Duration::from_secs);
        let reconnect_stall_timeout = self
            .config
            .reconnect_stall_timeout_secs
            .filter(|secs| *secs > 0)
            .map(Duration::from_secs);

        let mut reconnect = ReconnectState::new(reconnect_stall_timeout);
        // Highest block number received so far, across reconnects.
        let mut last_block_num: Option<u64> = None;
        // Set once a bounded stream ended before its last requested block.
        let mut resumed_after_early_end = false;
        let mut quiet = QuietPeriod::new(quiet_after);

        loop {
            if shutdown.is_cancelled() {
                return Err(ShutdownRequested.into());
            }
            let mut blocks_this_connection = 0u64;
            let mut received_message = false;
            // Reuse the HTTP/2 connection of a completed range once. A
            // failed request still reconnects with a fresh channel.
            let connected = quiet.await_unless_shutdown(shutdown, handler, async {
                match reusable.take() {
                    Some(channel) => Ok(channel),
                    None => self.connect().await,
                }
            });
            let channel = match connected.await? {
                Ok(ch) => ch,
                Err(e) => {
                    let wait = reconnect.record_failure(Instant::now(), &e)?;
                    warn!(
                        attempt = reconnect.failed_attempts,
                        error = %e,
                        retry_in = ?wait,
                        "connection failed, retrying"
                    );
                    self.record_reconnect_metric(mode);
                    let backoff = tokio::time::sleep(wait);
                    quiet
                        .await_unless_shutdown(shutdown, handler, backoff)
                        .await?;
                    continue;
                }
            };

            let mut client = self.stream_client(channel.clone());

            let start_block_num = match &cursor {
                Some(_) => self.config.start_block.unwrap_or(0) as i64,
                None => self.config.start_block.unwrap_or(0) as i64,
            };

            let req = firehose::Request {
                start_block_num,
                cursor: cursor.clone().unwrap_or_default(),
                stop_block_num: firehose_stop_block_num(self.config.stop_block),
                final_blocks_only: self.config.final_blocks_only,
                transforms: vec![],
            };

            let request = tonic::Request::new(req);

            // Accepting the RPC is not progress: the back-off and the stall
            // timer are only reset once a message arrives.
            let accepted = quiet.await_unless_shutdown(shutdown, handler, client.blocks(request));
            let stream = match accepted.await? {
                Ok(resp) => resp.into_inner(),
                Err(status) => {
                    self.fail_on_fatal_status(&status)?;
                    let wait = reconnect.record_failure(Instant::now(), &status)?;
                    warn!(
                        attempt = reconnect.failed_attempts,
                        error = %status,
                        retry_in = ?wait,
                        "Blocks RPC failed, will retry"
                    );
                    self.record_reconnect_metric(mode);
                    let backoff = tokio::time::sleep(wait);
                    quiet
                        .await_unless_shutdown(shutdown, handler, backoff)
                        .await?;
                    continue;
                }
            };

            let mut stream = stream;

            let session_end = loop {
                // Only the idle timeout ends this wait without a message.
                let idle = idle_timeout(tokio::time::Instant::now(), stream_idle_timeout);
                let next_message = quiet
                    .await_unless_shutdown(shutdown, handler, async {
                        tokio::select! {
                            biased;
                            msg = stream.message() => Ok(msg),
                            idle_for = idle => Err(idle_for),
                        }
                    })
                    .await?;
                let next_message = match next_message {
                    Ok(next_message) => next_message,
                    Err(idle_for) => {
                        warn!(?idle_for, "stream idle timeout reached, will reconnect");
                        break SessionEnd::Idle;
                    }
                };

                match next_message {
                    Ok(Some(resp)) => {
                        if !received_message {
                            received_message = true;
                            reconnect.record_progress();
                        }
                        let new_cursor = resp.cursor.clone();
                        debug!(step = ?resp.step, "received response");

                        let fork_step = if self.config.final_blocks_only {
                            None
                        } else {
                            Some(match resp.step {
                                1 => "NEW".to_string(),
                                2 => "UNDO".to_string(),
                                3 => "FINAL".to_string(),
                                other => format!("UNKNOWN_{other}"),
                            })
                        };

                        let metadata = resp.metadata.as_ref().ok_or_else(|| anyhow::anyhow!(
                            "Firehose response is missing block metadata; cannot safely identify or checkpoint this block"))?;
                        let identity = checked_block_identity(metadata, fork_step)?;
                        if let Some(metrics) =
                            self.metrics.as_ref().filter(|_| mode == ReadMode::Direct)
                        {
                            metrics.record_stream_message(metadata.time.as_ref().map(|time| {
                                time.seconds as f64 + f64::from(time.nanos) / 1_000_000_000.0
                            }));
                        }

                        if let Some(any) = resp.block {
                            blocks_this_connection += 1;
                            last_block_num =
                                Some(last_block_num.map_or(identity.block_num, |last| {
                                    last.max(identity.block_num)
                                }));
                            // `--stop-block` is exclusive. The request may ask
                            // for one block more than wanted (see
                            // `firehose_stop_block_num`), so never pass blocks
                            // at or above the stop block to the handler.
                            let past_stop_block = self
                                .config
                                .stop_block
                                .is_some_and(|stop_block| identity.block_num >= stop_block);
                            if past_stop_block {
                                debug!(
                                    block_num = identity.block_num,
                                    "dropping block at or above the exclusive stop block"
                                );
                            } else {
                                handler.block(
                                    any.value,
                                    any.type_url,
                                    new_cursor.clone(),
                                    identity,
                                    resp.step,
                                )?;
                                handler.drain().await?;
                            }
                        }

                        cursor = Some(new_cursor.clone());
                        quiet.restart();
                    }
                    // An interior Solana range may end in skipped slots or be
                    // entirely empty. The next produced block must extend the
                    // ordered prefix. Only the outer stop needs an end probe.
                    Ok(None) if mode == ReadMode::Interior => return Ok(channel),
                    Ok(None) => {
                        let stop_block = self.config.stop_block;
                        match clean_end_action(
                            stop_block,
                            last_block_num,
                            blocks_this_connection,
                            resumed_after_early_end,
                        ) {
                            CleanEndAction::Complete => {
                                info!("stream ended (stop block reached)");
                                return Ok(channel);
                            }
                            CleanEndAction::Exhausted => {
                                // The caller checks whether the range is complete.
                                info!(
                                    last_block_num = ?last_block_num,
                                    stop_block = ?stop_block,
                                    "resumed stream ended without new blocks; the server has no more blocks before the stop block"
                                );
                                return Ok(channel);
                            }
                            CleanEndAction::Reconnect => {
                                if stop_block.is_some() {
                                    resumed_after_early_end = true;
                                    if last_block_num.is_some() {
                                        warn!(
                                            last_block_num = ?last_block_num,
                                            stop_block = ?stop_block,
                                            "stream ended before the last requested block, resuming from the last cursor"
                                        );
                                    } else {
                                        // Typical when rerunning a finished range.
                                        info!(
                                            stop_block = ?stop_block,
                                            "stream ended without blocks, resuming once to confirm the range is exhausted"
                                        );
                                    }
                                } else {
                                    warn!(
                                        last_block_num = ?last_block_num,
                                        "live stream closed by the server, will reconnect"
                                    );
                                }
                                break SessionEnd::Closed;
                            }
                        }
                    }
                    Err(status) => {
                        self.fail_on_fatal_status(&status)?;
                        warn!(
                            attempt = reconnect.failed_attempts + 1,
                            error = %status,
                            "stream error, will reconnect"
                        );
                        break SessionEnd::Failed(status);
                    }
                }
            };

            self.record_reconnect_metric(mode);
            let wait = match session_end {
                // A quiet stream is not a failure (e.g. slow block times).
                SessionEnd::Idle => reconnect.next_delay(),
                SessionEnd::Closed if received_message => reconnect.next_delay(),
                SessionEnd::Closed => reconnect.record_failure(
                    Instant::now(),
                    &"stream closed by the server without sending a message",
                )?,
                SessionEnd::Failed(status) => reconnect.record_failure(Instant::now(), &status)?,
            };
            let backoff = tokio::time::sleep(wait);
            quiet
                .await_unless_shutdown(shutdown, handler, backoff)
                .await?;
        }
    }

    fn record_reconnect_metric(&self, mode: ReadMode) {
        if let Some(ref m) = self.metrics {
            if mode == ReadMode::Direct {
                m.stream_disconnected();
            }
            m.grpc_reconnects_total.inc();
            m.errors_total
                .get_or_create(&crate::metrics::ErrorLabels {
                    kind: "grpc_reconnect".to_string(),
                })
                .inc();
        }
    }

    /// Return an error for a gRPC status that reconnecting cannot fix.
    fn fail_on_fatal_status(&self, status: &tonic::Status) -> Result<()> {
        let Some(error) = fatal_status_error(status) else {
            return Ok(());
        };
        if let Some(ref m) = self.metrics {
            m.errors_total
                .get_or_create(&crate::metrics::ErrorLabels {
                    kind: "grpc_fatal".to_string(),
                })
                .inc();
        }
        Err(error)
    }
}

/// Receives what [`FirehoseClient::stream_blocks_with_quiet`] streams.
pub trait StreamHandler {
    /// Allow a bounded downstream writer to accept this block before
    /// advancing the cursor. Synchronous handlers are already drained.
    fn drain(&mut self) -> impl std::future::Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }

    /// One block: its payload, `Any.type_url`, cursor, identity and step.
    fn block(
        &mut self,
        payload: Vec<u8>,
        type_url: String,
        cursor: String,
        identity: BlockIdentity,
        step: i32,
    ) -> Result<()>;

    /// The stream has delivered no message for the quiet period. An error
    /// ends the stream like a block handler error.
    fn quiet(&mut self) -> Result<()> {
        Ok(())
    }
}

/// A block closure as a [`StreamHandler`] that ignores quiet periods.
struct BlockFn<F>(F);

impl<F> StreamHandler for BlockFn<F>
where
    F: FnMut(Vec<u8>, String, String, BlockIdentity, i32) -> Result<()>,
{
    fn block(
        &mut self,
        payload: Vec<u8>,
        type_url: String,
        cursor: String,
        identity: BlockIdentity,
        step: i32,
    ) -> Result<()> {
        (self.0)(payload, type_url, cursor, identity, step)
    }
}

/// Sleep until `at`, or forever without a deadline.
async fn sleep_until_some(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Sleep for `timeout` from `since` and return it, or forever without one.
async fn idle_timeout(since: tokio::time::Instant, timeout: Option<Duration>) -> Duration {
    match timeout {
        Some(timeout) => {
            tokio::time::sleep_until(since + timeout).await;
            timeout
        }
        None => std::future::pending().await,
    }
}

/// The quiet period of [`FirehoseClient::stream_blocks_with_quiet`]. It
/// starts with the call and restarts once each message is handled, so the
/// handler's own work (a commit) is not quiet time; reconnecting does not
/// restart it.
struct QuietPeriod {
    /// `None` (or zero) never calls [`StreamHandler::quiet`].
    after: Option<Duration>,
    since: tokio::time::Instant,
    reported: bool,
}

impl QuietPeriod {
    fn new(after: Option<Duration>) -> Self {
        Self {
            after: after.filter(|after| !after.is_zero()),
            since: tokio::time::Instant::now(),
            reported: false,
        }
    }

    /// A message was handled: a new quiet period starts.
    fn restart(&mut self) {
        self.since = tokio::time::Instant::now();
        self.reported = false;
    }

    /// Await `future`, unless `shutdown` is cancelled first
    /// ([`unless_shutdown`]). When the quiet period passes meanwhile, call
    /// `handler.quiet()` (once per period) and keep awaiting the same
    /// `future`; an error from the handler ends the wait.
    async fn await_unless_shutdown<T>(
        &mut self,
        shutdown: &CancellationToken,
        handler: &mut impl StreamHandler,
        future: impl std::future::Future<Output = T>,
    ) -> Result<T> {
        tokio::pin!(future);
        loop {
            let quiet_at = self
                .after
                .filter(|_| !self.reported)
                .map(|after| self.since + after);
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(ShutdownRequested.into()),
                output = &mut future => return Ok(output),
                _ = sleep_until_some(quiet_at) => {
                    self.reported = true;
                    debug!(quiet_for = ?self.after, "stream quiet");
                    handler.quiet()?;
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Direct,
    Interior,
    Last,
}

/// How a streaming session ended without finishing the run.
enum SessionEnd {
    /// No message arrived within the idle timeout.
    Idle,
    /// The server closed the stream cleanly and the loop reconnects.
    Closed,
    /// The stream failed with a retryable status.
    Failed(tonic::Status),
}

/// Consecutive failed attempts without receiving a message after which the
/// stream gives up, even when `--reconnect-stall-timeout-secs` is disabled.
/// With the 60 s maximum back-off this takes over 20 minutes.
const MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS: u64 = 30;

/// Reconnect bookkeeping for [`FirehoseClient::stream_blocks`].
///
/// Only a received message counts as progress. Connection failures, failed
/// RPCs, stream errors and clean closes without a message are failures: they
/// grow the back-off, run the stall timer and count toward
/// [`MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS`].
struct ReconnectState {
    backoff: ReconnectBackoff,
    stall_timeout: Option<Duration>,
    stall_started_at: Option<Instant>,
    failed_attempts: u64,
}

impl ReconnectState {
    fn new(stall_timeout: Option<Duration>) -> Self {
        Self {
            // It never runs out: the limits are enforced here.
            backoff: ReconnectBackoff::new(),
            stall_timeout,
            stall_started_at: None,
            failed_attempts: 0,
        }
    }

    /// A message arrived: reset the back-off, the stall timer and the count.
    fn record_progress(&mut self) {
        self.backoff.reset();
        self.stall_started_at = None;
        self.failed_attempts = 0;
    }

    /// Record a failed attempt. Returns the delay before the next attempt, or
    /// an error once the stall timeout or the attempt cap is reached.
    fn record_failure(&mut self, now: Instant, error: &dyn std::fmt::Display) -> Result<Duration> {
        self.failed_attempts += 1;
        let stall_elapsed =
            now.saturating_duration_since(*self.stall_started_at.get_or_insert(now));
        if let Some(stall_timeout) = self.stall_timeout {
            if stall_elapsed >= stall_timeout {
                return Err(anyhow::anyhow!(
                    "reconnect stalled: no stream message for {:?} (limit {:?}) after {} failed attempts; last error: {}",
                    stall_elapsed,
                    stall_timeout,
                    self.failed_attempts,
                    error
                ));
            }
        }
        if self.failed_attempts >= MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS {
            return Err(anyhow::anyhow!(
                "giving up after {} consecutive failed attempts without a stream message ({:?} since the first failure); last error: {}",
                self.failed_attempts,
                stall_elapsed,
                error
            ));
        }
        Ok(self.next_delay())
    }

    /// Delay before reconnecting, without recording a failure.
    fn next_delay(&mut self) -> Duration {
        self.backoff.next_delay()
    }
}

/// Endpoint metadata could not be obtained. Startup must stop before resolving
/// output and cursor paths; a network alias or block family cannot substitute
/// for the endpoint identity and metadata.
#[derive(Debug, thiserror::Error)]
#[error("EndpointInfo is unavailable; refusing to infer a different output or cursor path")]
pub struct EndpointInfoUnavailable;

async fn retry_endpoint_info<F, Fut>(
    mut request: F,
    timeout: Duration,
    initial_backoff: Duration,
) -> Result<firehose::InfoResponse>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<firehose::InfoResponse>>,
{
    for attempt in 1..=3 {
        let result = tokio::time::timeout(timeout, request()).await;
        let error = match result {
            Ok(Ok(response)) => {
                if response.chain_name.trim().is_empty() {
                    anyhow::bail!("EndpointInfo returned an empty chain_name; refusing to change the output or cursor path");
                }
                return Ok(response);
            }
            Ok(Err(error)) => error,
            Err(_) => anyhow::anyhow!("EndpointInfo attempt timed out after {timeout:?}"),
        };
        if let Some(status) = error.downcast_ref::<tonic::Status>() {
            if effective_status_code(status) == tonic::Code::Unimplemented {
                return Err(error.context(EndpointInfoUnavailable));
            }
            if fatal_status_error(status).is_some() {
                return Err(error.context("EndpointInfo rejected the request; not retrying"));
            }
        }
        if attempt == 3 {
            return Err(error
                .context("EndpointInfo failed after 3 attempts")
                .context(EndpointInfoUnavailable));
        }
        let backoff = initial_backoff * (1 << (attempt - 1));
        warn!(attempt, retry_in_ms = backoff.as_millis(), error = %error,
            "EndpointInfo failed; retrying before resolving output");
        tokio::time::sleep(backoff).await;
    }
    unreachable!("the final attempt always returns")
}

/// gRPC status codes that reconnecting with the same request and credentials
/// cannot fix.
fn is_fatal_code(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unauthenticated
            | tonic::Code::PermissionDenied
            | tonic::Code::InvalidArgument
            | tonic::Code::FailedPrecondition
            | tonic::Code::OutOfRange
            | tonic::Code::Unimplemented
    )
}

/// The code a status really carries. Firehose can relay an upstream error as
/// `Unknown` with the original status in the message, e.g.
/// `rpc error: code = InvalidArgument desc = start block 5 is after stop block 4`.
fn effective_status_code(status: &tonic::Status) -> tonic::Code {
    if status.code() != tonic::Code::Unknown {
        return status.code();
    }
    status
        .message()
        .split_once("code = ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(status_code_from_name)
        .unwrap_or(tonic::Code::Unknown)
}

/// Parse a gRPC status code name as Go's `status` package prints it.
fn status_code_from_name(name: &str) -> Option<tonic::Code> {
    use tonic::Code;
    Some(match name {
        "OK" => Code::Ok,
        "Canceled" => Code::Cancelled,
        "Unknown" => Code::Unknown,
        "InvalidArgument" => Code::InvalidArgument,
        "DeadlineExceeded" => Code::DeadlineExceeded,
        "NotFound" => Code::NotFound,
        "AlreadyExists" => Code::AlreadyExists,
        "PermissionDenied" => Code::PermissionDenied,
        "ResourceExhausted" => Code::ResourceExhausted,
        "FailedPrecondition" => Code::FailedPrecondition,
        "Aborted" => Code::Aborted,
        "OutOfRange" => Code::OutOfRange,
        "Unimplemented" => Code::Unimplemented,
        "Internal" => Code::Internal,
        "Unavailable" => Code::Unavailable,
        "DataLoss" => Code::DataLoss,
        "Unauthenticated" => Code::Unauthenticated,
        _ => return None,
    })
}

/// Build the error for a fatal status, with a hint on what to fix, or `None`
/// when the status is worth retrying.
fn fatal_status_error(status: &tonic::Status) -> Option<anyhow::Error> {
    if let Some(limit) = decompression_limit(status) {
        return Some(anyhow::Error::new(status.clone()).context(format!(
            "gRPC response exceeds --grpc-max-message-bytes={limit}; not retrying the same oversized message"
        )));
    }
    let code = effective_status_code(status);
    // `ResourceExhausted` is usually a rate limit worth backing off for, but
    // an exhausted quota (e.g. "billable egress bytes quota exceeded") does
    // not recover within the run.
    let quota_exhausted = code == tonic::Code::ResourceExhausted
        && status.message().to_ascii_lowercase().contains("quota");
    if !is_fatal_code(code) && !quota_exhausted {
        return None;
    }
    let hint = match code {
        tonic::Code::ResourceExhausted => {
            "the credential's quota is used up; use another API key or token, or wait for the quota to reset"
        }
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied => {
            "check that the API key or token (--api-key-envvar / --api-token-envvar) is valid for this endpoint"
        }
        tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition => {
            "check --start-block, --stop-block and the resume cursor; protected output cannot be rewound, so to restart from other bounds build into a new empty output root (inspect the current one with `fireparq recovery status`)"
        }
        tonic::Code::OutOfRange => {
            "the request or a response is out of range, e.g. a block past the chain head or larger than --grpc-max-message-bytes"
        }
        _ => "the endpoint does not serve the Firehose v2 Stream API",
    };
    Some(anyhow::anyhow!(
        "Firehose rejected the stream with {code:?}: {}; not retrying: {hint}",
        status.message()
    ))
}

/// tonic 0.14 uses ResourceExhausted specifically for a local decompression
/// limit. Match its whole diagnostic, not arbitrary rate-limit/server text.
fn decompression_limit(status: &tonic::Status) -> Option<u32> {
    if status.code() != tonic::Code::ResourceExhausted {
        return None;
    }
    let bytes = status
        .message()
        .strip_prefix("Error decompressing: size limit, of ")?
        .strip_suffix(" bytes, exceeded while decompressing message")?;
    let limit = bytes.parse::<u32>().ok()?;
    (limit.to_string() == bytes).then_some(limit)
}

/// Convert the exclusive `--stop-block` into Firehose's inclusive
/// `stop_block_num`, where 0 means "stream forever".
///
/// A bounded run never sends 0: `--stop-block 1` (only block 0) asks for
/// blocks up to 1, and the stream loop drops block 1.
fn firehose_stop_block_num(stop_block: Option<u64>) -> u64 {
    match stop_block {
        None => 0,
        Some(stop_block) => stop_block.saturating_sub(1).max(1),
    }
}

/// What the stream loop does when the server ends a stream cleanly (`Ok(None)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CleanEndAction {
    /// The last requested block (`stop_block - 1`) was received.
    Complete,
    /// A resumed bounded stream ended without delivering any block, so the
    /// server has no more blocks in the range (e.g. skipped slots at the end).
    Exhausted,
    /// Resume from the last cursor after the usual back-off.
    Reconnect,
}

/// Decide what a clean end of stream means.
///
/// - Live runs (no stop block) never end on their own, so a clean close came
///   from the server or a proxy: reconnect.
/// - Bounded runs complete once `stop_block - 1` was received.
/// - A bounded stream that ends earlier is resumed from the cursor. If that
///   resumed stream ends without delivering a block, the range is exhausted.
fn clean_end_action(
    stop_block: Option<u64>,
    last_block_num: Option<u64>,
    blocks_this_connection: u64,
    resumed_after_early_end: bool,
) -> CleanEndAction {
    let Some(stop_block) = stop_block else {
        return CleanEndAction::Reconnect;
    };
    let last_requested_block = stop_block.saturating_sub(1);
    if last_block_num.is_some_and(|block| block >= last_requested_block) {
        CleanEndAction::Complete
    } else if resumed_after_early_end && blocks_this_connection == 0 {
        CleanEndAction::Exhausted
    } else {
        CleanEndAction::Reconnect
    }
}

/// Build an identity only after all present time metadata has been validated.
fn checked_block_identity(
    metadata: &firehose::BlockMetadata,
    fork_step: Option<String>,
) -> Result<BlockIdentity> {
    if let Some(time) = &metadata.time {
        crate::traits::timestamp_millis(time.seconds, time.nanos)
            .with_context(|| format!("invalid timestamp metadata for block {}", metadata.num))?;
    }
    Ok(BlockIdentity {
        block_num: metadata.num,
        block_id: metadata.id.clone(),
        parent_num: metadata.parent_num,
        parent_id: metadata.parent_id.clone(),
        lib_num: metadata.lib_num,
        timestamp: metadata.time.as_ref().map_or(0, |time| time.seconds),
        timestamp_nanos: metadata.time.as_ref().map_or(0, |time| time.nanos),
        fork_step,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Compression;
    use std::path::PathBuf;
    use tokio::net::TcpListener;

    /// A real local gRPC stream, so handler failure is checked through the
    /// production reconnect loop rather than a model of its control flow.
    #[derive(Clone)]
    struct TwoBlockService(Vec<firehose::Response>);

    impl tonic::server::ServerStreamingService<firehose::Request> for TwoBlockService {
        type Response = firehose::Response;
        type ResponseStream =
            futures::stream::BoxStream<'static, Result<firehose::Response, tonic::Status>>;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(&mut self, _: tonic::Request<firehose::Request>) -> Self::Future {
            let responses = self.0.clone();
            Box::pin(async move {
                let stream = futures::stream::iter(responses.into_iter().map(Ok));
                Ok(tonic::Response::new(
                    Box::pin(stream) as Self::ResponseStream
                ))
            })
        }
    }

    fn test_response(num: u64) -> firehose::Response {
        firehose::Response {
            block: Some(prost_types::Any {
                type_url: "test.Block".into(),
                value: vec![],
            }),
            step: 3,
            cursor: format!("cursor-{num}"),
            metadata: Some(firehose::BlockMetadata {
                num,
                ..Default::default()
            }),
        }
    }

    impl tonic::server::NamedService for TwoBlockService {
        const NAME: &'static str = "sf.firehose.v2.Stream";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for TwoBlockService {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            request: tonic::codegen::http::Request<tonic::body::Body>,
        ) -> Self::Future {
            let service = self.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.server_streaming(service, request).await)
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn handler_error_stops_stream_before_the_next_block() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async {
            Some((listener.accept().await.map(|(socket, _)| socket), listener))
        });
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async {
            tonic::transport::Server::builder()
                .add_service(TwoBlockService(vec![
                    test_response(100),
                    test_response(101),
                ]))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        let (_, metrics) = crate::metrics::init();
        let mut config = test_config(&endpoint);
        config.start_block = Some(100);
        config.stop_block = Some(102);
        let mut client = FirehoseClient::new(config).unwrap();
        client.set_metrics(metrics.clone());
        let mut processed = vec![];
        let result = client
            .stream_blocks(None, &CancellationToken::new(), |_, _, _, identity, _| {
                // A durable commit failure in the protected session surfaces
                // exactly like this handler error.
                processed.push(identity.block_num);
                Err(anyhow::anyhow!("injected checkpoint persistence failure"))
            })
            .await;
        stop.send(()).unwrap();
        server.await.unwrap();
        let error = result.unwrap_err();
        assert!(format!("{error:#}").contains("injected checkpoint persistence failure"));
        assert_eq!(
            processed,
            vec![100],
            "a failed checkpoint must stop ingestion"
        );
        assert_eq!(metrics.grpc_reconnects_total.get(), 0);
    }

    /// Serves its responses, each after its delay from the previous one.
    #[derive(Clone)]
    struct PausedService(Vec<(Duration, firehose::Response)>);

    impl tonic::server::NamedService for PausedService {
        const NAME: &'static str = "sf.firehose.v2.Stream";
    }

    impl tonic::server::ServerStreamingService<firehose::Request> for PausedService {
        type Response = firehose::Response;
        type ResponseStream =
            futures::stream::BoxStream<'static, Result<firehose::Response, tonic::Status>>;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(&mut self, _: tonic::Request<firehose::Request>) -> Self::Future {
            let responses = self.0.clone();
            Box::pin(async move {
                let stream = futures::stream::unfold(responses.into_iter(), |mut rest| async {
                    let (delay, response) = rest.next()?;
                    tokio::time::sleep(delay).await;
                    Some((Ok(response), rest))
                });
                Ok(tonic::Response::new(
                    Box::pin(stream) as Self::ResponseStream
                ))
            })
        }
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for PausedService {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            request: tonic::codegen::http::Request<tonic::body::Body>,
        ) -> Self::Future {
            let service = self.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.server_streaming(service, request).await)
            })
        }
    }

    /// Records blocks and quiet periods in order; `fail_quiet` makes the
    /// first quiet call fail.
    struct Recorder {
        events: Vec<String>,
        fail_quiet: bool,
    }

    impl StreamHandler for Recorder {
        fn block(
            &mut self,
            _: Vec<u8>,
            _: String,
            _: String,
            identity: BlockIdentity,
            _: i32,
        ) -> Result<()> {
            self.events.push(identity.block_num.to_string());
            Ok(())
        }

        fn quiet(&mut self) -> Result<()> {
            self.events.push("quiet".into());
            if self.fail_quiet {
                anyhow::bail!("injected quiet flush failure");
            }
            Ok(())
        }
    }

    /// `--flush-idle-secs` (review finding: a burst feed held its rows until
    /// the next burst): one quiet call per quiet period, none while blocks
    /// keep coming, no message lost around it, and an error ends the stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quiet_periods_call_the_handler_once_and_lose_no_message() {
        let pause = Duration::from_millis(900);
        let schedule = vec![
            (Duration::ZERO, test_response(100)),
            (Duration::from_millis(10), test_response(101)),
            (pause, test_response(102)),
            (Duration::from_millis(10), test_response(103)),
            (pause, test_response(104)),
        ];
        for fail_quiet in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            let service = PausedService(schedule.clone());
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming(incoming)
                    .await
                    .unwrap();
            });
            let mut config = test_config(&endpoint);
            config.start_block = Some(100);
            config.stop_block = Some(105);
            // The idle timeout is longer than the pauses: no reconnect.
            config.stream_idle_timeout_secs = Some(30);
            let client = FirehoseClient::new(config).unwrap();
            let mut recorder = Recorder {
                events: Vec::new(),
                fail_quiet,
            };
            let result = tokio::time::timeout(
                Duration::from_secs(20),
                client.stream_blocks_with_quiet(
                    None,
                    &CancellationToken::new(),
                    Some(Duration::from_millis(300)),
                    &mut recorder,
                ),
            )
            .await
            .expect("bounded stream must end");
            server.abort();
            let _ = server.await;
            if fail_quiet {
                let error = result.unwrap_err();
                assert!(format!("{error:#}").contains("injected quiet flush failure"));
                assert_eq!(recorder.events, ["100", "101", "quiet"]);
            } else {
                result.unwrap();
                assert_eq!(
                    recorder.events,
                    ["100", "101", "quiet", "102", "103", "quiet", "104"]
                );
            }
        }
    }

    /// Streams blocks 100 and 101, then fails the stream; every later
    /// `Blocks` call fails: an endpoint that goes down after a burst.
    #[derive(Clone, Default)]
    struct DownAfterBurstService(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl tonic::server::NamedService for DownAfterBurstService {
        const NAME: &'static str = "sf.firehose.v2.Stream";
    }

    impl tonic::server::ServerStreamingService<firehose::Request> for DownAfterBurstService {
        type Response = firehose::Response;
        type ResponseStream =
            futures::stream::BoxStream<'static, Result<firehose::Response, tonic::Status>>;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(&mut self, _: tonic::Request<firehose::Request>) -> Self::Future {
            let first = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            Box::pin(async move {
                if !first {
                    return Err(tonic::Status::unavailable("endpoint down"));
                }
                let burst = futures::stream::iter([
                    Ok(test_response(100)),
                    Ok(test_response(101)),
                    Err(tonic::Status::unavailable("node restart")),
                ]);
                Ok(tonic::Response::new(Box::pin(burst) as Self::ResponseStream))
            })
        }
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>>
        for DownAfterBurstService
    {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            request: tonic::codegen::http::Request<tonic::body::Body>,
        ) -> Self::Future {
            let service = self.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.server_streaming(service, request).await)
            })
        }
    }

    /// #711: the quiet period also runs while reconnecting. Blocks 100 and
    /// 101 arrive, the stream fails right after, and every reconnect fails:
    /// the handler is told the stream is quiet during the reconnect back-off
    /// (once, since no message starts a new period), before the stall timeout
    /// ends the run. Before, the burst stayed unflushed until a new stream.
    /// A failing quiet call ends the run with its error, as in a session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quiet_periods_also_pass_while_reconnecting() {
        for fail_quiet in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            let service = DownAfterBurstService::default();
            let calls = std::sync::Arc::clone(&service.0);
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming(incoming)
                    .await
                    .unwrap();
            });
            let mut config = test_config(&endpoint);
            config.start_block = Some(100);
            config.stream_idle_timeout_secs = Some(30);
            // Over within a few back-offs (0.5 s to 1.5 s, then longer).
            config.reconnect_stall_timeout_secs = Some(2);
            let client = FirehoseClient::new(config).unwrap();
            let mut recorder = Recorder {
                events: Vec::new(),
                fail_quiet,
            };
            let result = tokio::time::timeout(
                Duration::from_secs(20),
                client.stream_blocks_with_quiet(
                    None,
                    &CancellationToken::new(),
                    Some(Duration::from_millis(200)),
                    &mut recorder,
                ),
            )
            .await
            .expect("the stall timeout must end the stream");
            server.abort();
            let _ = server.await;
            let error = format!("{:#}", result.unwrap_err());
            assert_eq!(recorder.events, ["100", "101", "quiet"], "{error}");
            if fail_quiet {
                assert!(error.contains("injected quiet flush failure"), "{error}");
                assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            } else {
                assert!(error.contains("reconnect stalled"), "{error}");
                assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 2);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn malformed_stream_identity_never_reaches_handler_or_checkpoint() {
        for invalid in [
            None,
            Some((i64::MIN, 0)),
            Some((i64::MAX, 0)),
            Some((1_700_000_000_000, 0)),
            Some((0, -1)),
            Some((0, 1_000_000_000)),
        ] {
            let mut bad = test_response(100);
            bad.metadata = invalid.map(|(seconds, nanos)| firehose::BlockMetadata {
                num: 100,
                time: Some(prost_types::Timestamp { seconds, nanos }),
                ..Default::default()
            });
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            let (stop, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(TwoBlockService(vec![bad, test_response(101)]))
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = stopped.await;
                    })
                    .await
                    .unwrap();
            });
            let mut config = test_config(&endpoint);
            config.start_block = Some(100);
            config.stop_block = Some(102);
            let client = FirehoseClient::new(config).unwrap();
            let dir = tempfile::tempdir().unwrap();
            let cursor = dir.path().join("cursor.parquet");
            std::fs::write(&cursor, b"existing checkpoint").unwrap();
            let mut handled = 0;
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                client.stream_blocks(None, &CancellationToken::new(), |_, _, _, _, _| {
                    handled += 1;
                    std::fs::write(&cursor, b"advanced checkpoint")?;
                    std::fs::write(dir.path().join("published.parquet"), b"published")?;
                    Ok(())
                }),
            )
            .await
            .expect("invalid metadata must fail promptly");
            stop.send(()).unwrap();
            server.await.unwrap();
            let error = format!("{:#}", result.unwrap_err());
            assert!(error.contains("metadata"), "{error}");
            assert_eq!(handled, 0);
            assert_eq!(std::fs::read(&cursor).unwrap(), b"existing checkpoint");
            assert!(!dir.path().join("published.parquet").exists());
        }
    }

    #[test]
    fn metadata_identity_preserves_negative_and_absent_times() {
        let mut metadata = firehose::BlockMetadata {
            num: 42,
            ..Default::default()
        };
        assert_eq!(
            checked_block_identity(&metadata, None).unwrap().timestamp,
            0
        );
        metadata.time = Some(prost_types::Timestamp {
            seconds: -1,
            nanos: 500_000_000,
        });
        let identity = checked_block_identity(&metadata, Some("UNDO".into())).unwrap();
        assert_eq!(identity.timestamp_millis().unwrap(), -500);
        assert_eq!(identity.fork_step.as_deref(), Some("UNDO"));
    }

    pub(super) fn test_config(endpoint: &str) -> Config {
        Config {
            endpoint: endpoint.to_string(),
            grpc: Default::default(),
            api_key: None,
            jwt_token: None,
            start_block: None,
            stop_block: None,
            cursor_path: None,
            output: PathBuf::from("/tmp/output"),
            flush_rows: None,
            flush_blocks: None,
            flush_bytes: 0,
            flush_memory_bytes: crate::config::DEFAULT_FLUSH_MEMORY_BYTES,
            flush_interval_secs: None,
            flush_idle_secs: None,
            flush_concurrency: crate::config::FlushConcurrency::default(),
            compression: Compression::Zstd,
            final_blocks_only: true,
            dry_run: false,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
            aws_region: None,
            aws_endpoint_url: None,
            s3_bucket: None,
            cache_control: None,
            metrics_port: None,
            stream_idle_timeout_secs: None,
            reconnect_stall_timeout_secs: None,
            backfill_lane: None,
            lane_commit_flushes: crate::config::DEFAULT_LANE_COMMIT_FLUSHES,
        }
    }

    #[test]
    fn test_endpoint_enables_keepalive_settings() {
        let client = FirehoseClient::new(test_config("https://example.com")).unwrap();
        let endpoint = client.endpoint().expect("endpoint should build");
        let keepalive = FirehoseClient::endpoint_keepalive_settings();

        assert_eq!(
            endpoint.get_connect_timeout(),
            Some(Duration::from_secs(30))
        );
        assert_eq!(endpoint.get_tcp_keepalive(), Some(keepalive.tcp_keepalive));
        assert_eq!(
            keepalive,
            EndpointKeepaliveSettings {
                tcp_keepalive: Duration::from_secs(30),
                http2_keep_alive_interval: Duration::from_secs(30),
                keep_alive_timeout: Duration::from_secs(10),
                keep_alive_while_idle: true,
            }
        );
    }

    #[test]
    fn test_provider_scoping_applies_to_rpc_auth_metadata() {
        for (endpoint, expected_key, expected_bearer) in [
            (
                "https://eth.firehose.pinax.network",
                Some("pinax-key"),
                Some("Bearer pinax-token"),
            ),
            ("https://mainnet.injective.streamingfast.io", None, None),
            ("https://custom.example", None, None),
        ] {
            let credentials = crate::auth::resolve_with(endpoint, None, None, |name| match name {
                "PINAX_API_KEY" => Some("pinax-key".into()),
                "PINAX_API_TOKEN" => Some("pinax-token".into()),
                "SUBSTREAMS_API_KEY" => Some("legacy-pinax-key".into()),
                "STREAMINGFAST_API_TOKEN" => Some("sf-token".into()),
                _ => None,
            })
            .unwrap();
            let mut config = test_config(endpoint);
            config.api_key = credentials.api_key;
            config.jwt_token = credentials.jwt_token;
            let client = FirehoseClient::new(config).unwrap();
            // Every typed RPC client uses this same interceptor.
            let request = tonic::Request::new(());
            let request = client.auth.clone().call(request).unwrap();
            assert_eq!(
                request
                    .metadata()
                    .get("x-api-key")
                    .map(|v| v.to_str().unwrap()),
                expected_key
            );
            assert_eq!(
                request
                    .metadata()
                    .get("authorization")
                    .map(|v| v.to_str().unwrap()),
                expected_bearer
            );
        }
    }

    #[test]
    fn test_auth_metadata_trims_credentials_from_secret_files() {
        let mut config = test_config("https://example.com");
        config.api_key = Some("key-from-k8s-secret\n".to_string());
        config.jwt_token = Some("  token\r\n".to_string());

        let auth = AuthMetadata::from_config(&config).unwrap();
        let request = tonic::Request::new(());
        let request = auth.clone().call(request).unwrap();

        assert_eq!(
            request.metadata().get("x-api-key").unwrap(),
            "key-from-k8s-secret"
        );
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer token"
        );
    }

    #[test]
    fn test_auth_metadata_ignores_blank_credentials() {
        let mut config = test_config("https://example.com");
        config.api_key = Some(" \n".to_string());

        let auth = AuthMetadata::from_config(&config).unwrap();
        let request = tonic::Request::new(());
        let request = auth.clone().call(request).unwrap();

        assert!(request.metadata().get("x-api-key").is_none());
        assert!(request.metadata().get("authorization").is_none());
    }

    #[test]
    fn test_invalid_auth_header_value_is_an_error_not_a_panic() {
        let mut config = test_config("https://example.com");
        config.api_key = Some("key\nwith-embedded-newline".to_string());
        let error = FirehoseClient::new(config).err().expect("invalid API key");
        assert!(error.to_string().contains("API key"), "{error}");

        let mut config = test_config("https://example.com");
        config.jwt_token = Some("tok\u{7}en".to_string());
        let error = FirehoseClient::new(config)
            .err()
            .expect("invalid JWT token");
        assert!(error.to_string().contains("JWT token"), "{error}");
    }

    #[test]
    fn test_bounded_request_never_sends_unbounded_stop_block_num() {
        assert_eq!(firehose_stop_block_num(None), 0);
        // --stop-block 1 only wants block 0, which Firehose cannot express.
        assert_eq!(firehose_stop_block_num(Some(1)), 1);
        assert_eq!(firehose_stop_block_num(Some(2)), 1);
        assert_eq!(firehose_stop_block_num(Some(200)), 199);
    }

    #[test]
    fn test_fatal_status_codes_fail_fast() {
        for status in [
            tonic::Status::unauthenticated("invalid JWT token"),
            tonic::Status::permission_denied("quota plan does not allow this network"),
            tonic::Status::invalid_argument("invalid cursor"),
            tonic::Status::failed_precondition("cursor is on a forked block"),
            tonic::Status::out_of_range(
                "Error, decoded message length too large: found 200000000 bytes, the limit is: 134217728 bytes",
            ),
            tonic::Status::unimplemented("unknown service sf.firehose.v2.Stream"),
        ] {
            assert!(
                fatal_status_error(&status).is_some(),
                "{:?} should be fatal",
                status.code()
            );
        }
    }

    #[test]
    fn test_exhausted_quota_fails_fast_but_rate_limits_are_retried() {
        // Seen live on Pinax for a JWT over its egress quota.
        let quota = tonic::Status::resource_exhausted(
            "resource exhausted: billable egress bytes quota exceeded (quota '5368709120', current '15762311347')",
        );
        let error = fatal_status_error(&quota).expect("fatal").to_string();
        assert!(error.contains("ResourceExhausted"), "{error}");
        assert!(error.contains("quota is used up"), "{error}");

        let relayed = tonic::Status::unknown(
            "rpc error: code = ResourceExhausted desc = monthly Quota exceeded",
        );
        assert!(fatal_status_error(&relayed).is_some());

        let rate_limit = tonic::Status::resource_exhausted("rate limit: too many requests");
        assert!(fatal_status_error(&rate_limit).is_none());
    }

    #[test]
    fn test_transient_status_codes_are_retried() {
        for status in [
            tonic::Status::unavailable("connection reset"),
            tonic::Status::internal("h2 protocol error"),
            tonic::Status::resource_exhausted("rate limited"),
            tonic::Status::deadline_exceeded("timeout"),
            tonic::Status::cancelled("stream cancelled"),
            tonic::Status::aborted("aborted"),
            tonic::Status::unknown("transport error"),
        ] {
            assert!(
                fatal_status_error(&status).is_none(),
                "{:?} should be retried",
                status.code()
            );
        }
    }

    #[test]
    fn test_status_relayed_as_unknown_uses_the_wrapped_code() {
        // Seen live: start > stop comes back as `Unknown` with the upstream
        // status in the message, and used to be retried forever.
        let status = tonic::Status::unknown(
            "rpc error: code = InvalidArgument desc = start block 24000005 is after stop block 24000004",
        );
        assert_eq!(effective_status_code(&status), tonic::Code::InvalidArgument);
        let error = fatal_status_error(&status).expect("fatal").to_string();
        assert!(error.contains("InvalidArgument"), "{error}");
        assert!(error.contains("start block 24000005"), "{error}");
        assert!(error.contains("new empty output root"), "{error}");
        assert!(!error.contains("--cursor-override"), "{error}");

        let status = tonic::Status::unknown("rpc error: code = Unavailable desc = backend down");
        assert_eq!(effective_status_code(&status), tonic::Code::Unavailable);
        assert!(fatal_status_error(&status).is_none());
    }

    #[test]
    fn test_unauthenticated_error_points_at_the_credentials() {
        let error = fatal_status_error(&tonic::Status::unauthenticated("invalid JWT token"))
            .expect("fatal")
            .to_string();
        assert!(error.contains("invalid JWT token"), "{error}");
        assert!(error.contains("--api-token-envvar"), "{error}");
    }

    #[test]
    fn test_stall_timer_runs_from_first_failure_and_resets_only_on_progress() {
        let t0 = Instant::now();
        let mut state = ReconnectState::new(Some(Duration::from_secs(900)));

        // Failed sessions whose RPC was accepted but that never delivered a
        // message do not reset the timer.
        assert!(state.record_failure(t0, &"accepted, then Internal").is_ok());
        assert!(state
            .record_failure(t0 + Duration::from_secs(899), &"accepted, then Internal")
            .is_ok());
        let error = state
            .record_failure(t0 + Duration::from_secs(900), &"accepted, then Internal")
            .unwrap_err()
            .to_string();
        assert!(error.contains("reconnect stalled"), "{error}");
        assert!(error.contains("3 failed attempts"), "{error}");

        // A received message restarts the timer at the next failure.
        let mut state = ReconnectState::new(Some(Duration::from_secs(900)));
        assert!(state.record_failure(t0, &"down").is_ok());
        state.record_progress();
        assert!(state
            .record_failure(t0 + Duration::from_secs(1000), &"down")
            .is_ok());
        assert!(state
            .record_failure(t0 + Duration::from_secs(1899), &"down")
            .is_ok());
        assert!(state
            .record_failure(t0 + Duration::from_secs(1900), &"down")
            .is_err());
    }

    /// #633: each failure waits by the schedule `backoff` 0.4 gave (1 s,
    /// times 1.5 per attempt up to 60 s, each delay ±50 %), a message resets
    /// it, and an idle or clean reconnect (`next_delay`) advances it without
    /// counting a failure.
    #[test]
    fn test_reconnect_delays_follow_the_backoff_schedule_and_reset_on_progress() {
        let within = |wait: Duration, interval: f64| {
            let wait = wait.as_secs_f64();
            wait >= interval * 0.5 - 1e-9 && wait <= interval * 1.5 + 1e-9
        };
        let t0 = Instant::now();
        let mut state = ReconnectState::new(None);
        let mut interval = 1.0_f64;
        for attempt in 1..MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS {
            let wait = state.record_failure(t0, &"down").unwrap();
            assert!(within(wait, interval), "attempt {attempt}: {wait:?}");
            interval = (interval * 1.5).min(60.0);
        }
        assert_eq!(interval, 60.0);

        state.record_progress();
        assert!(within(state.next_delay(), 1.0));
        assert!(within(state.next_delay(), 1.5));
        assert_eq!(state.failed_attempts, 0);
        assert!(within(state.record_failure(t0, &"down").unwrap(), 2.25));
        state.record_progress();
        assert!(within(state.record_failure(t0, &"down").unwrap(), 1.0));
    }

    #[test]
    fn test_failed_attempts_are_counted_and_capped_without_stall_timeout() {
        let t0 = Instant::now();
        let mut state = ReconnectState::new(None);
        for attempt in 1..MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS {
            assert!(state.record_failure(t0, &"down").is_ok());
            assert_eq!(state.failed_attempts, attempt);
        }
        let error = state.record_failure(t0, &"down").unwrap_err().to_string();
        assert!(error.contains("30 consecutive failed attempts"), "{error}");

        state.record_progress();
        assert_eq!(state.failed_attempts, 0);
        assert!(state.record_failure(t0, &"down").is_ok());
    }

    /// #711: with the generic 900 s, a quiet SEC day (no message for about a
    /// day) stopped a healthy writer on its second disconnect 15 minutes
    /// after the first. SEC's 36 h stall timeout lets 29 disconnects an hour
    /// apart pass, and the cap still stops a dead endpoint, whose attempts
    /// fail one back-off after another, after 10 to 31 minutes.
    #[test]
    fn test_a_long_stall_timeout_survives_a_quiet_day_and_still_stops_a_dead_endpoint() {
        let sec_stall = Some(Duration::from_secs(36 * 3600));
        let t0 = Instant::now();

        let mut generic = ReconnectState::new(Some(Duration::from_secs(900)));
        generic.record_failure(t0, &"reset").unwrap();
        let error = generic
            .record_failure(t0 + Duration::from_secs(15 * 60), &"reset")
            .unwrap_err()
            .to_string();
        assert!(error.contains("reconnect stalled"), "{error}");

        let mut quiet_day = ReconnectState::new(sec_stall);
        for hour in 0..MAX_FAILED_ATTEMPTS_WITHOUT_PROGRESS - 1 {
            quiet_day
                .record_failure(t0 + Duration::from_secs(hour * 3600), &"reset")
                .unwrap();
        }

        let mut dead = ReconnectState::new(sec_stall);
        let mut now = t0;
        let error = loop {
            match dead.record_failure(now, &"connection refused") {
                Ok(wait) => now += wait,
                Err(error) => break error.to_string(),
            }
        };
        assert!(error.contains("30 consecutive failed attempts"), "{error}");
        let elapsed = now - t0;
        // 29 waits: 11 growing (85.5 s to 256.5 s in all), then 18 at the cap.
        assert!(
            elapsed >= Duration::from_secs(85 + 18 * 30)
                && elapsed <= Duration::from_secs(257 + 18 * 90),
            "{elapsed:?}"
        );
    }

    #[test]
    fn test_clean_end_of_live_stream_reconnects() {
        assert_eq!(
            clean_end_action(None, Some(100), 5, false),
            CleanEndAction::Reconnect
        );
        assert_eq!(
            clean_end_action(None, None, 0, true),
            CleanEndAction::Reconnect
        );
    }

    #[test]
    fn test_clean_end_of_bounded_stream_completes_at_last_requested_block() {
        // --stop-block is exclusive: 200 means the last requested block is 199.
        assert_eq!(
            clean_end_action(Some(200), Some(199), 10, false),
            CleanEndAction::Complete
        );
        assert_eq!(
            clean_end_action(Some(200), Some(199), 0, true),
            CleanEndAction::Complete
        );
    }

    #[test]
    fn test_early_clean_end_of_bounded_stream_resumes_then_finishes_when_exhausted() {
        // The stream ends at 150: resume from the cursor instead of finishing.
        assert_eq!(
            clean_end_action(Some(200), Some(150), 10, false),
            CleanEndAction::Reconnect
        );
        // The resumed stream made progress but ended early again: resume again.
        assert_eq!(
            clean_end_action(Some(200), Some(180), 30, true),
            CleanEndAction::Reconnect
        );
        // The resumed stream delivered nothing: no more blocks in the range.
        assert_eq!(
            clean_end_action(Some(200), Some(180), 0, true),
            CleanEndAction::Exhausted
        );
        // A range with no blocks at all gets one resume before finishing.
        assert_eq!(
            clean_end_action(Some(200), None, 0, false),
            CleanEndAction::Reconnect
        );
        assert_eq!(
            clean_end_action(Some(200), None, 0, true),
            CleanEndAction::Exhausted
        );
    }

    #[tokio::test]
    async fn test_endpoint_info_retries_transient_failures_with_backoff() {
        let attempts = std::sync::Mutex::new(Vec::new());
        let response = retry_endpoint_info(
            || {
                let mut attempts = attempts.lock().unwrap();
                attempts.push(Instant::now());
                let result = if attempts.len() < 3 {
                    Err(tonic::Status::unavailable("temporary outage").into())
                } else {
                    Ok(firehose::InfoResponse {
                        chain_name: "mainnet".into(),
                        ..Default::default()
                    })
                };
                std::future::ready(result)
            },
            Duration::from_secs(1),
            Duration::from_millis(2),
        )
        .await
        .unwrap();
        assert_eq!(response.chain_name, "mainnet");
        let attempts = attempts.lock().unwrap();
        assert_eq!(attempts.len(), 3);
        assert!(attempts[1].duration_since(attempts[0]) >= Duration::from_millis(2));
        assert!(attempts[2].duration_since(attempts[1]) >= Duration::from_millis(4));
    }

    #[tokio::test]
    async fn test_endpoint_info_exhaustion_and_hanging_attempts_are_errors() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let attempts = AtomicUsize::new(0);
        let error = retry_endpoint_info(
            || {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Err(tonic::Status::unavailable("outage").into()))
            },
            Duration::from_millis(5),
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();
        assert!(error.is::<EndpointInfoUnavailable>());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert!(format!("{error:#}").contains("3 attempts"));

        attempts.store(0, Ordering::SeqCst);
        let error = retry_endpoint_info(
            || {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<Result<firehose::InfoResponse>>()
            },
            Duration::from_millis(5),
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();
        assert!(error.is::<EndpointInfoUnavailable>());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert!(format!("{error:#}").contains("timed out"));
    }

    #[tokio::test]
    async fn test_endpoint_info_rejects_fatal_statuses_and_empty_names_without_retrying() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for status in [
            tonic::Status::unauthenticated("invalid credential"),
            tonic::Status::permission_denied("denied"),
            tonic::Status::resource_exhausted("quota exceeded"),
            tonic::Status::unimplemented("no Info RPC"),
        ] {
            let attempts = AtomicUsize::new(0);
            let error = retry_endpoint_info(
                || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Err(status.clone().into()))
                },
                Duration::from_secs(1),
                Duration::from_millis(1),
            )
            .await;
            assert!(error.is_err());
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }
        for chain_name in ["", " \t"] {
            let attempts = AtomicUsize::new(0);
            let error = retry_endpoint_info(
                || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Ok(firehose::InfoResponse {
                        chain_name: chain_name.into(),
                        ..Default::default()
                    }))
                },
                Duration::from_secs(1),
                Duration::from_millis(1),
            )
            .await
            .unwrap_err();
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert!(error.to_string().contains("empty chain_name"));
        }
    }

    #[tokio::test]
    async fn test_healthcheck_reports_unavailable_endpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let endpoint = format!("http://127.0.0.1:{port}");
        let client = FirehoseClient::new(test_config(&endpoint)).unwrap();
        let err = client
            .healthcheck()
            .await
            .expect_err("closed port should fail the endpoint healthcheck");

        let error = err.to_string();
        assert!(error.contains("unavailable or unhealthy"));
        assert!(error.contains(&endpoint));
    }

    #[derive(Clone, Copy, Debug)]
    enum CancellationScenario {
        PendingRpc,
        Idle,
        RpcFailure,
        StreamFailure,
    }

    #[derive(Clone)]
    struct CancellationService {
        scenario: CancellationScenario,
        called: std::sync::Arc<tokio::sync::Notify>,
    }

    impl tonic::server::ServerStreamingService<firehose::Request> for CancellationService {
        type Response = firehose::Response;
        type ResponseStream =
            futures::stream::BoxStream<'static, Result<firehose::Response, tonic::Status>>;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(&mut self, _: tonic::Request<firehose::Request>) -> Self::Future {
            use futures::StreamExt;
            let scenario = self.scenario;
            self.called.notify_one();
            Box::pin(async move {
                match scenario {
                    CancellationScenario::PendingRpc => std::future::pending().await,
                    CancellationScenario::RpcFailure => {
                        Err(tonic::Status::unavailable("retry fixture"))
                    }
                    CancellationScenario::Idle | CancellationScenario::StreamFailure => {
                        let first = futures::stream::once(async {
                            Ok(firehose::Response {
                                block: Some(prost_types::Any {
                                    type_url: "test.Block".into(),
                                    value: vec![],
                                }),
                                step: 3,
                                cursor: "cursor-100".into(),
                                metadata: Some(firehose::BlockMetadata {
                                    num: 100,
                                    ..Default::default()
                                }),
                            })
                        });
                        let rest: Self::ResponseStream = match scenario {
                            CancellationScenario::Idle => Box::pin(futures::stream::pending()),
                            CancellationScenario::StreamFailure => {
                                Box::pin(futures::stream::once(async {
                                    Err(tonic::Status::unavailable("stream retry fixture"))
                                }))
                            }
                            _ => unreachable!(),
                        };
                        Ok(tonic::Response::new(
                            Box::pin(first.chain(rest)) as Self::ResponseStream
                        ))
                    }
                }
            })
        }
    }

    impl tonic::server::NamedService for CancellationService {
        const NAME: &'static str = "sf.firehose.v2.Stream";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>>
        for CancellationService
    {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            request: tonic::codegen::http::Request<tonic::body::Body>,
        ) -> Self::Future {
            let service = self.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.server_streaming(service, request).await)
            })
        }
    }

    #[tokio::test]
    async fn test_shutdown_interrupts_established_stream_waits_and_backoffs() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        for (scenario, idle_timeout) in [
            (CancellationScenario::PendingRpc, Some(120)),
            (CancellationScenario::Idle, Some(120)),
            (CancellationScenario::Idle, None),
            (CancellationScenario::RpcFailure, Some(120)),
            (CancellationScenario::StreamFailure, Some(120)),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            let called = Arc::new(tokio::sync::Notify::new());
            let service = CancellationService {
                scenario,
                called: Arc::clone(&called),
            };
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming(incoming)
                    .await
                    .unwrap();
            });
            let mut config = test_config(&endpoint);
            config.stream_idle_timeout_secs = idle_timeout;
            let (_, metrics) = crate::metrics::init();
            let mut client = FirehoseClient::new(config).unwrap();
            client.set_metrics(metrics.clone());
            let processed = Arc::new(AtomicUsize::new(0));
            let handler_processed = Arc::clone(&processed);
            let shutdown = CancellationToken::new();
            let stream_shutdown = shutdown.clone();
            let stream_task = tokio::spawn(async move {
                client
                    .stream_blocks(None, &stream_shutdown, |_, _, _, _, _| {
                        handler_processed.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
            });
            // Observe the actual production wait state, rather than assuming
            // that a fixed delay was long enough to establish the stream.
            tokio::time::timeout(Duration::from_secs(5), async {
                called.notified().await;
                match scenario {
                    CancellationScenario::PendingRpc => {}
                    CancellationScenario::Idle => {
                        while processed.load(Ordering::SeqCst) == 0 {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    CancellationScenario::RpcFailure | CancellationScenario::StreamFailure => {
                        while metrics.grpc_reconnects_total.get() == 0 {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            })
            .await
            .expect("fixture must reach the selected wait");
            let started = Instant::now();
            shutdown.cancel();
            let error = tokio::time::timeout(Duration::from_secs(2), stream_task)
                .await
                .expect("cancellation must interrupt the real RPC wait or backoff")
                .unwrap()
                .unwrap_err();
            assert!(is_shutdown_error(&error), "{scenario:?}: {error:#}");
            assert!(started.elapsed() < Duration::from_secs(2));
            let expected_processed = usize::from(matches!(
                scenario,
                CancellationScenario::Idle | CancellationScenario::StreamFailure
            ));
            assert_eq!(processed.load(Ordering::SeqCst), expected_processed);
            assert_eq!(
                metrics.grpc_reconnects_total.get(),
                u64::from(matches!(
                    scenario,
                    CancellationScenario::RpcFailure | CancellationScenario::StreamFailure
                ))
            );
            server.abort();
            let _ = server.await;
        }
    }

    /// Run `stream_blocks` against `endpoint`, cancel `shutdown` after
    /// `cancel_after`, and return the result plus how long the call took.
    async fn stream_until_cancelled(
        endpoint: &str,
        cancel_after: Duration,
    ) -> (Result<()>, Duration) {
        let client = FirehoseClient::new(test_config(endpoint)).unwrap();
        let shutdown = CancellationToken::new();
        let canceller = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(cancel_after).await;
            canceller.cancel();
        });
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.stream_blocks(None, &shutdown, |_, _, _, _, _| {
                panic!("no block should be delivered")
            }),
        )
        .await
        .expect("stream_blocks must return promptly after shutdown");
        (result, started.elapsed())
    }

    /// #711: the idle reconnect logs the timeout, `idle_for=1s`, as it did
    /// before the SEC change made it `idle_for=Some(1s)`.
    #[test]
    fn idle_reconnect_logs_the_timeout_as_a_duration() {
        // Tracing caches callsite interest process-wide (as in auth.rs):
        // capture in a child process, isolated from concurrent tests.
        const CHILD: &str = "FIREPARQ_IDLE_LOG_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "grpc::tests::idle_reconnect_logs_the_timeout_as_a_duration",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout).contains("1 passed; 0 failed"),
                "isolated log test failed: {}{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            return;
        }
        let output = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(output.reopen().unwrap()))
            .finish();
        let _default = tracing::subscriber::set_default(subscriber);
        // One thread, so the server and the client log to this subscriber.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            // Block 100, then silence.
            let service = CancellationService {
                scenario: CancellationScenario::Idle,
                called: std::sync::Arc::new(tokio::sync::Notify::new()),
            };
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming(incoming)
                    .await
                    .unwrap();
            });
            let mut config = test_config(&endpoint);
            config.stream_idle_timeout_secs = Some(1);
            let client = FirehoseClient::new(config).unwrap();
            let shutdown = CancellationToken::new();
            let canceller = shutdown.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1700)).await;
                canceller.cancel();
            });
            let result = client
                .stream_blocks(None, &shutdown, |_, _, _, _, _| Ok(()))
                .await;
            assert!(is_shutdown_error(&result.unwrap_err()));
            server.abort();
        });
        let log = std::fs::read_to_string(output.path()).unwrap();
        assert!(
            log.contains("stream idle timeout reached, will reconnect idle_for=1s"),
            "{log}"
        );
        assert!(!log.contains("idle_for=Some"), "{log}");
    }

    #[tokio::test]
    async fn test_unless_shutdown_interrupts_a_long_wait() {
        // Back-off sleeps (up to 60 s) and idle waits (120 s by default) are
        // wrapped like this one-hour sleep.
        let shutdown = CancellationToken::new();
        let canceller = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            canceller.cancel();
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            unless_shutdown(&shutdown, tokio::time::sleep(Duration::from_secs(3600))),
        )
        .await
        .expect("the wait must end as soon as shutdown is requested");
        assert!(is_shutdown_error(&result.unwrap_err()));
    }

    #[tokio::test]
    async fn test_shutdown_while_reconnecting_to_a_closed_port_returns_shutdown() {
        // A closed port fails to connect at once, so the loop alternates
        // between failed connects and back-off sleeps.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let (result, elapsed) = stream_until_cancelled(
            &format!("http://127.0.0.1:{port}"),
            Duration::from_millis(200),
        )
        .await;
        let error = result.expect_err("shutdown must end the stream");
        assert!(is_shutdown_error(&error), "{error:#}");
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
    }

    #[tokio::test]
    async fn test_shutdown_while_waiting_on_a_silent_server_returns_promptly() {
        // The server accepts TCP but never answers, so the client waits in
        // the connect / Blocks call (30 s and 300 s timeouts) when shutdown is
        // requested.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });

        let (result, elapsed) = stream_until_cancelled(
            &format!("http://127.0.0.1:{port}"),
            Duration::from_millis(200),
        )
        .await;
        let error = result.expect_err("shutdown must end the stream");
        assert!(is_shutdown_error(&error), "{error:#}");
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
    }

    #[tokio::test]
    async fn test_already_cancelled_shutdown_returns_before_connecting() {
        let client = FirehoseClient::new(test_config("http://127.0.0.1:1")).unwrap();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let error = client
            .stream_blocks(None, &shutdown, |_, _, _, _, _| Ok(()))
            .await
            .expect_err("shutdown must end the stream");
        assert!(is_shutdown_error(&error));
    }

    #[test]
    fn test_shutdown_error_is_detected_through_context() {
        let error = anyhow::Error::from(ShutdownRequested).context("while mapping block 42");
        assert!(is_shutdown_error(&error));
        assert!(!is_shutdown_error(&anyhow::anyhow!("shutdown requested")));
    }
}
