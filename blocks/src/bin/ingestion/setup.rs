//! Endpoint preflight and resumed configuration. Ownership stays in the caller:
//! startup resolves its complete scopes before the resumed state is read.
use super::*;

pub(super) struct ResolvedEndpoint {
    config: Config,
    /// `None` is `--block-type auto`.
    block_type: Option<ChainKind>,
    endpoint_info: Option<EndpointInfo>,
    cursor_location: Option<CursorLocation>,
    /// The built-in alias `--network` resolved to; `None` with `--endpoint`.
    network: Option<&'static str>,
}

impl ResolvedEndpoint {
    /// `lanes`: whether this command may fill a lane of an open parallel
    /// backfill (`build`), or addresses the dataset itself (`backfill open`).
    pub(super) async fn resolve(
        args: &BuildArgs,
        shutdown: &CancellationToken,
        lanes: bool,
    ) -> Result<Option<Self>> {
        let mut block_type = parse_requested_block_type(&args.block_type)?;
        validate_raw_v2(args, block_type)?;
        // Refuse before any endpoint or storage access, so a new root behaves
        // like every later run instead of silently ignoring the flag once.
        if args.cursor_override && !args.common.dry_run {
            return Err(anyhow!(CURSOR_OVERRIDE_REFUSED));
        }

        let mut common = args.common.clone();
        let mut resolved_network_name: Option<String> = None;
        let mut network_alias: Option<&'static str> = None;
        if common.endpoint.is_none() {
            if let Some(network) = args.network.as_deref() {
                let resolved = resolve_network_endpoint(network)?;
                match &resolved.source {
                    EndpointSource::Builtin => info!(
                        network = %resolved.requested,
                        chain_name = resolved.chain_name,
                        endpoint = %resolved.endpoint,
                        "resolved built-in network endpoint"
                    ),
                    EndpointSource::EnvOverride { env_var } => info!(
                        network = %resolved.requested,
                        chain_name = resolved.chain_name,
                        endpoint = %resolved.endpoint,
                        env_var = %env_var,
                        "resolved network endpoint from environment override"
                    ),
                }
                resolved_network_name = Some(resolved.requested.clone());
                network_alias = Some(resolved.chain_name);
                common.endpoint = Some(resolved.endpoint);
            }
        } else if let Some(network) = args.network.as_deref() {
            info!(
                endpoint = %common.endpoint.as_deref().unwrap_or_default(),
                network,
                "ignoring --network because --endpoint or ENDPOINT is already set"
            );
        }

        let mut config = build_config(&common)?;
        validate_cursor_storage(&config)?;

        // Fetch endpoint info for auto-detection of encoding, the {chain}
        // output placeholder, and feature capability logging.
        let client = FirehoseClient::new(config.clone())?;
        // A signal during endpoint startup stops before anything is written.
        // Preserve the required Info result; cancellation does not restore fallback
        // output identity when Info is unavailable.
        let startup = async {
            ensure_endpoint_available(&client, &config.endpoint, resolved_network_name.as_deref())
                .await?;
            client.info().await
        };
        let endpoint_info = match unless_shutdown(&shutdown, startup).await {
            Ok(endpoint_info) => Some(endpoint_info?),
            Err(error) if is_shutdown_error(&error) => {
                info!("shutdown requested during startup, exiting");
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        debug!(endpoint_info = ?endpoint_info, "fetched endpoint metadata");

        // --output is the dataset root, with any {chain} expanded to the
        // endpoint's chain_name. The cursor mirror, authority, ownership and
        // recovery all follow this root.
        let output_template = std::mem::take(&mut config.output);
        config.output = resolve_output(&output_template, &endpoint_info)?;
        if config.output != output_template {
            info!(
                output_template = %output_template.display(),
                output = %config.output.display(),
                "resolved --output template"
            );
        }

        // Protected authority must bind the actual mapper before opening Blocks.
        // Unknown custom endpoint metadata therefore requires an explicit family.
        let inferred = inferred_build_family(&endpoint_info, args.evm_raw_v2);
        validate_raw_v2(args, inferred)?;
        if !config.dry_run && block_type.is_none() {
            block_type = Some(inferred.context("cannot resolve the mapper from EndpointInfo before protected recovery; provide --block-type explicitly")?);
        }
        // A build into a root whose parallel backfill is not sealed (#725) is
        // one of its lanes, or it is refused, before any ownership request.
        let lane = match lanes {
            true => firehose_parquet::ingest::enter_backfill_lane(&mut config).await?,
            false => None,
        };
        if let Some((start, stop)) = lane {
            info!(
                lane_start = start,
                lane_stop = stop,
                "this build fills a lane of the dataset's parallel backfill"
            );
        }
        let cursor_location = resolve_cursor_location(&config)?;
        log_write_destinations(&config);
        Ok(Some(Self {
            config,
            block_type,
            endpoint_info,
            cursor_location,
            network: network_alias,
        }))
    }

    pub(super) async fn acquire_ownership(&self) -> Result<Option<DatasetOwnership>> {
        let config = &self.config;
        let ownership = if config.dry_run {
            None
        } else {
            let aws = AwsConfig::from(config);
            // The mirror scope comes from the same binding the session records,
            // after template expansion, never from a second bucket derivation.
            Some(
                DatasetOwnership::acquire_for_ingestion(
                    ingestion_mutation_scopes(config)?,
                    Some(&aws),
                    config
                        .output
                        .to_str()
                        .context("output path must be UTF-8")?,
                    config.backfill_lane,
                )
                .await?,
            )
        };
        Ok(ownership)
    }
}

pub(super) struct IngestionSetup {
    pub config: Config,
    /// Requested or protected-resolved family; `None` is dry-run `auto`.
    pub block_type: Option<ChainKind>,
    pub endpoint_info: Option<EndpointInfo>,
    pub existing_cursor_state: Option<CursorState>,
    pub extended: bool,
    pub with_votes: bool,
    pub include_failed_transactions: bool,
    /// `block_type`, else the family inferred from endpoint chain names.
    pub initial_block_type: Option<ChainKind>,
    pub failed_transactions_block_type: Option<ChainKind>,
    pub initial_bytes_encoding: EncodeBytes,
    pub initial_bytes_encoding_label: String,
    pub chain_features: PreStreamChainFeatures,
    /// `--metrics-stale-after-secs`, else the family's or the generic default.
    pub metrics_stale_after_secs: u64,
}

/// Apply the family's `build` defaults ([`ChainProfile::build_defaults`]) to
/// the settings the operator left unset: neither the flag nor its environment
/// variable. Returns the `/ready` staleness and the applied defaults.
pub(super) fn apply_family_build_defaults(
    config: &mut Config,
    common: &firehose_parquet::cli::CommonArgs,
    family: Option<ChainKind>,
) -> (u64, Vec<String>) {
    let defaults = family.map_or(blocks::chain::BuildDefaults::GENERIC, |kind| {
        kind.profile().build_defaults
    });
    let mut applied = Vec::new();
    if let (None, Some(bytes)) = (
        common.grpc.max_message_bytes,
        defaults.grpc_max_message_bytes,
    ) {
        config.grpc.max_message_bytes = bytes;
        applied.push(format!("grpc_max_message_bytes={bytes}"));
    }
    if let (None, Some(secs)) = (common.flush_idle_secs, defaults.flush_idle_secs) {
        config.flush_idle_secs = Some(secs).filter(|secs| *secs > 0);
        applied.push(format!("flush_idle_secs={secs}"));
    }
    if let (None, Some(secs)) = (
        common.stream_idle_timeout_secs,
        defaults.stream_idle_timeout_secs,
    ) {
        config.stream_idle_timeout_secs = Some(secs).filter(|secs| *secs > 0);
        applied.push(format!("stream_idle_timeout_secs={secs}"));
    }
    if let (None, Some(secs)) = (
        common.reconnect_stall_timeout_secs,
        defaults.reconnect_stall_timeout_secs,
    ) {
        config.reconnect_stall_timeout_secs = Some(secs).filter(|secs| *secs > 0);
        applied.push(format!("reconnect_stall_timeout_secs={secs}"));
    }
    let stale_after = match (
        common.metrics_stale_after_secs,
        defaults.metrics_stale_after_secs,
    ) {
        (Some(secs), _) => secs,
        (None, Some(secs)) => {
            applied.push(format!("metrics_stale_after_secs={secs}"));
            secs
        }
        (None, None) => firehose_parquet::config::DEFAULT_METRICS_STALE_AFTER_SECS,
    };
    (stale_after, applied)
}

impl IngestionSetup {
    pub(super) async fn resolve(
        args: &BuildArgs,
        endpoint: ResolvedEndpoint,
        ownership: Option<&DatasetOwnership>,
    ) -> Result<Self> {
        let ResolvedEndpoint {
            mut config,
            block_type,
            endpoint_info,
            cursor_location,
            network,
        } = endpoint;
        let extended = !args.without_extended;
        let with_votes = !args.without_votes;
        let existing_cursor_state = if let Some(ownership) = ownership {
            load_authoritative_resume(&config, ownership, args.cursor_override).await?
        } else {
            load_existing_cursor(cursor_location.as_ref(), args.cursor_override)?
        };
        let chain_features = PreStreamChainFeatures::resolve(
            block_type,
            &endpoint_info,
            existing_cursor_state.as_ref(),
        );

        for warning in unsupported_chain_feature_flag_warnings(
            block_type,
            &endpoint_info,
            existing_cursor_state.as_ref(),
            args.without_extended,
            args.without_votes,
        ) {
            warn!("{}", warning);
        }

        let live = infer_ingestion_live_mode(config.stop_block);
        // Before the stop-block check, which must hold for the adjusted start.
        let requested_start_block = config.start_block;
        let data_origin = resolve_network_data_origin(&endpoint_info, network);
        config.start_block = resolve_ingestion_start_block(
            config.start_block,
            existing_cursor_state.as_ref(),
            &endpoint_info,
            args.cursor_override,
            data_origin,
        )?;
        validate_stop_block_after_resolved_start(
            requested_start_block,
            config.start_block,
            config.stop_block,
            data_origin,
        )?;
        debug!(
            requested_start_block = ?args.common.start_block,
            resolved_start_block = ?config.start_block,
            resolved_stop_block = ?config.stop_block,
            cursor_override = args.cursor_override,
            has_cursor = existing_cursor_state.is_some(),
            "resolved ingestion bounds"
        );
        if chain_features.vote_transactions {
            log_solana_vote_mode(with_votes);
        }
        let extended = resolve_pre_stream_extended(
            chain_features,
            block_type,
            extended,
            args.without_extended,
            &endpoint_info,
            config.dry_run,
        );
        let tables = opt_in_tables(args);
        for warning in opt_in_tables_warnings(block_type, extended, tables) {
            warn!("{warning}");
        }

        // Failed-transaction handling depends on the chain, so resolve it from the
        // best block type known before streaming; auto-detection re-resolves it.
        let (initial_block_type, failed_transactions_block_type) =
            pre_stream_block_types(block_type, &endpoint_info, existing_cursor_state.as_ref());
        let (include_failed_transactions, failed_transactions_warnings) =
            resolve_include_failed_transactions(
                failed_transactions_block_type,
                args.include_failed_transactions,
                args.exclude_failed_transactions,
                existing_cursor_state.as_ref(),
                args.cursor_override,
            );
        // Existing v1 cursors can override inclusion of failed transactions.
        // That inherited filter is incompatible with the v2 inventory.
        if args.evm_raw_v2
            && failed_transactions_block_type == Some(ChainKind::Evm)
            && !include_failed_transactions
        {
            bail!("--evm-raw-v2 requires failed transactions and a new output root for v1 data");
        }
        for warning in failed_transactions_warnings {
            warn!("{}", warning);
        }
        let (metrics_stale_after_secs, family_defaults) =
            apply_family_build_defaults(&mut config, &args.common, initial_block_type);
        if !family_defaults.is_empty() {
            info!(
                block_type = initial_block_type.map_or("auto", ChainKind::label),
                defaults = %family_defaults.join(" "),
                "applied the block family's build defaults to settings left unset"
            );
        }
        let initial_bytes_encoding = resolve_auto_encode_bytes(initial_block_type, &endpoint_info);
        let initial_bytes_encoding_label = encode_bytes_label(&initial_bytes_encoding).to_string();

        info!(
            block_type = block_type.map_or("auto", ChainKind::label),
            extended,
            evm_raw_v2 = tables.raw_v2,
            with_gas_changes = tables.gas_changes,
            with_account_creations = tables.account_creations,
            with_system_nonce_changes = tables.system_nonce_changes,
            with_keccak_preimages = tables.keccak_preimages,
            with_votes,
            bytes_encoding = %initial_bytes_encoding_label,
            include_failed_transactions,
            "starting pipeline\n{config}"
        );

        if let Some(cursor_state) = existing_cursor_state.as_ref() {
            if args.cursor_override {
                info!(
                    stored_cursor_last_block_num = cursor_state.last_block_num,
                    requested_start_block = ?config.start_block,
                    requested_stop_block = ?config.stop_block,
                    live,
                    "cursor override enabled, restarting from CLI-provided/default bounds"
                );
            } else {
                info!(
                    stored_cursor_last_block_num = cursor_state.last_block_num,
                    requested_start_block = ?config.start_block,
                    requested_stop_block = ?config.stop_block,
                    live,
                    "resuming from stored cursor"
                );
            }
        } else {
            info!(
                requested_start_block = ?config.start_block,
                requested_stop_block = ?config.stop_block,
                live,
                "starting without stored cursor"
            );
        }

        Ok(Self {
            config,
            block_type,
            endpoint_info,
            existing_cursor_state,
            extended,
            with_votes,
            include_failed_transactions,
            initial_block_type,
            failed_transactions_block_type,
            initial_bytes_encoding,
            initial_bytes_encoding_label,
            chain_features,
            metrics_stale_after_secs,
        })
    }

    pub(super) fn configure_metrics(
        &self,
        metrics_registry: &mut prometheus_client::registry::Registry,
        pipeline_metrics: &metrics::PipelineMetrics,
    ) {
        let Self {
            config,
            existing_cursor_state,
            initial_bytes_encoding_label,
            extended,
            with_votes,
            endpoint_info,
            metrics_stale_after_secs,
            ..
        } = self;
        pipeline_metrics.set_readiness_timeout(Duration::from_secs(*metrics_stale_after_secs));
        if let Some(cursor) = existing_cursor_state.as_ref() {
            pipeline_metrics
                .cursor_last_block_num
                .set(i64::try_from(cursor.last_block_num).unwrap_or(i64::MAX));
        }

        // Register the info metric with endpoint metadata labels.
        {
            let mut labels = vec![
                ("endpoint".to_string(), config.endpoint.clone()),
                ("compression".to_string(), config.compression.to_string()),
                (
                    "bytes_encoding".to_string(),
                    initial_bytes_encoding_label.clone(),
                ),
                ("extended".to_string(), extended.to_string()),
                ("with_votes".to_string(), with_votes.to_string()),
                (
                    "final_blocks_only".to_string(),
                    config.final_blocks_only.to_string(),
                ),
                ("version".to_string(), env!("CARGO_PKG_VERSION").to_string()),
                (
                    "block_start".to_string(),
                    config
                        .start_block
                        .map_or("N/A".to_string(), |n| n.to_string()),
                ),
                (
                    "block_end".to_string(),
                    config
                        .stop_block
                        .map_or("N/A".to_string(), |n| n.to_string()),
                ),
                (
                    "block_restarted_at".to_string(),
                    existing_cursor_state
                        .as_ref()
                        .map_or("N/A".to_string(), |cs| cs.last_block_num.to_string()),
                ),
            ];
            if let Some(ref ei) = endpoint_info {
                labels.push(("chain_name".to_string(), ei.chain_name.clone()));
                if !ei.chain_name_aliases.is_empty() {
                    labels.push((
                        "chain_name_aliases".to_string(),
                        ei.chain_name_aliases.join(","),
                    ));
                }
                labels.push((
                    "first_streamable_block_num".to_string(),
                    ei.first_streamable_block_num.to_string(),
                ));
                if !ei.first_streamable_block_id.is_empty() {
                    labels.push((
                        "first_streamable_block_id".to_string(),
                        ei.first_streamable_block_id.clone(),
                    ));
                }
                if ei.block_id_encoding > 0 {
                    labels.push((
                        "block_id_encoding".to_string(),
                        block_id_encoding_label(ei.block_id_encoding).to_string(),
                    ));
                }
                if !ei.block_features.is_empty() {
                    labels.push(("block_features".to_string(), ei.block_features.join(",")));
                }
            }
            metrics::register_info_metric(metrics_registry, labels);
        }
    }
}

#[cfg(test)]
mod native_upload_tests {
    use super::*;

    #[tokio::test]
    async fn native_http_endpoint_fails_before_any_ownership_request_and_dry_run_stays_read_only() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut endpoint = ResolvedEndpoint {
            config: Config {
                output: "s3://bucket/dataset".into(),
                aws_access_key_id: Some("fixture-key".into()),
                aws_secret_access_key: Some("fixture-secret".into()),
                aws_endpoint_url: Some(format!("http://{}", listener.local_addr().unwrap())),
                ..Config::default()
            },
            block_type: Some(ChainKind::Evm),
            endpoint_info: None,
            cursor_location: None,
            network: None,
        };
        let error = endpoint
            .acquire_ownership()
            .await
            .err()
            .expect("native endpoint preflight");
        assert!(error.to_string().contains("requires an HTTPS"));
        endpoint.config.dry_run = true;
        assert!(endpoint.acquire_ownership().await.unwrap().is_none());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod family_defaults_tests {
    use super::*;

    fn common(flags: &[&str]) -> firehose_parquet::cli::CommonArgs {
        let mut argv = vec!["fireparq", "build", "--endpoint", "http://localhost:1"];
        argv.extend_from_slice(flags);
        match Cli::parse_from(argv).command {
            Some(Commands::Build(build_args)) => build_args.common,
            _ => panic!("expected Commands::Build"),
        }
    }

    fn resolve(flags: &[&str], family: Option<ChainKind>) -> (Config, u64, Vec<String>) {
        let common = common(flags);
        let mut config = build_config(&common).unwrap();
        let (stale_after, applied) = apply_family_build_defaults(&mut config, &common, family);
        (config, stale_after, applied)
    }

    /// Review finding: a SEC build at default settings stopped with
    /// `OutOfRange` on the 143.9 MB deadline-day window 2977878, held each
    /// feed day's last rows uncommitted until the next day, and failed
    /// `/ready` for most of the day.
    #[test]
    fn sec_defaults_fill_only_unset_settings() {
        let (config, stale_after, applied) = resolve(&[], Some(ChainKind::Sec));
        assert_eq!(config.grpc.max_message_bytes, 512 * 1024 * 1024);
        assert!(config.grpc.max_message_bytes as u64 > 143_854_065);
        assert_eq!(config.flush_idle_secs, Some(60));
        assert_eq!(config.stream_idle_timeout_secs, Some(93_600));
        assert_eq!(config.reconnect_stall_timeout_secs, Some(129_600));
        assert_eq!(stale_after, 129_600);
        assert_eq!(
            applied,
            [
                "grpc_max_message_bytes=536870912",
                "flush_idle_secs=60",
                "stream_idle_timeout_secs=93600",
                "reconnect_stall_timeout_secs=129600",
                "metrics_stale_after_secs=129600"
            ]
        );

        // An explicit flag always wins, 0 included.
        let (config, stale_after, applied) = resolve(
            &[
                "--grpc-max-message-bytes",
                "134217728",
                "--flush-idle-secs",
                "0",
                "--stream-idle-timeout-secs",
                "0",
                "--reconnect-stall-timeout-secs",
                "0",
                "--metrics-stale-after-secs",
                "120",
            ],
            Some(ChainKind::Sec),
        );
        assert_eq!(config.grpc.max_message_bytes, 134_217_728);
        assert_eq!(config.flush_idle_secs, None);
        assert_eq!(config.stream_idle_timeout_secs, None);
        assert_eq!(config.reconnect_stall_timeout_secs, None);
        assert_eq!(stale_after, 120);
        assert!(applied.is_empty(), "{applied:?}");
        let (config, _, applied) = resolve(
            &["--reconnect-stall-timeout-secs", "900"],
            Some(ChainKind::Sec),
        );
        assert_eq!(config.reconnect_stall_timeout_secs, Some(900));
        assert!(!applied
            .iter()
            .any(|setting| setting.starts_with("reconnect_stall")));
    }

    /// #711: the stall timer runs from the first failed reconnect until a
    /// message arrives, so a family whose stream may stay quiet up to its idle
    /// timeout must not give up reconnecting sooner, or a healthy writer stops
    /// on two disconnects in one quiet period.
    #[test]
    fn a_raised_idle_timeout_comes_with_a_stall_timeout_at_least_as_long() {
        for kind in ChainKind::ALL {
            let defaults = kind.profile().build_defaults;
            let Some(idle) = defaults.stream_idle_timeout_secs else {
                continue;
            };
            let stall = defaults
                .reconnect_stall_timeout_secs
                .unwrap_or(firehose_parquet::config::DEFAULT_RECONNECT_STALL_TIMEOUT_SECS);
            assert!(stall >= idle, "{kind:?}: stall {stall} s < idle {idle} s");
            assert!(
                stall <= defaults.metrics_stale_after_secs.unwrap_or(u64::MAX),
                "{kind:?}: the writer keeps reconnecting after /ready fails"
            );
        }
    }

    #[test]
    fn other_families_keep_the_generic_defaults() {
        for family in ChainKind::ALL
            .into_iter()
            .filter(|kind| *kind != ChainKind::Sec)
            .map(Some)
            .chain([None])
        {
            let (config, stale_after, applied) = resolve(&[], family);
            assert_eq!(
                config.grpc.max_message_bytes,
                firehose_parquet::config::DEFAULT_GRPC_MAX_MESSAGE_BYTES
            );
            assert_eq!(config.flush_idle_secs, None);
            assert_eq!(config.stream_idle_timeout_secs, Some(120));
            assert_eq!(config.reconnect_stall_timeout_secs, Some(900));
            assert_eq!(stale_after, 120);
            assert!(applied.is_empty(), "{family:?}: {applied:?}");
        }
        let (config, _, _) = resolve(&["--flush-idle-secs", "30"], Some(ChainKind::Evm));
        assert_eq!(config.flush_idle_secs, Some(30));
    }
}

/// Name the resolved absolute output and cursor-mirror destinations before any
/// ownership record, part or cursor is written (#617).
fn log_write_destinations(config: &Config) {
    let output = config.output.to_string_lossy();
    let cursor = config
        .cursor_path
        .as_deref()
        .map(|cursor| firehose_parquet::cli::display_cursor_destination(&output, cursor))
        .unwrap_or_else(|| "disabled".to_string());
    info!(
        output = %firehose_parquet::cli::display_destination(&output),
        cursor = %cursor,
        dry_run = config.dry_run,
        "resolved write destinations"
    );
}
