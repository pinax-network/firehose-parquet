use super::*;
use crate::config::Compression;
use clap::{CommandFactory, Parser};
use serial_test::serial;

/// Minimal CLI wrapper used only for testing CommonArgs parsing.
#[derive(Parser, Debug)]
#[command(name = "test-cli")]
struct TestCli {
    #[command(flatten)]
    common: CommonArgs,

    #[command(subcommand)]
    command: Option<Commands>,
}

fn parse(args: &[&str]) -> TestCli {
    TestCli::parse_from(args)
}

fn try_parse(args: &[&str]) -> Result<TestCli, clap::Error> {
    TestCli::try_parse_from(args)
}

struct CurrentDirGuard {
    previous: PathBuf,
}

impl CurrentDirGuard {
    fn set(path: &Path) -> Self {
        let previous = std::env::current_dir().expect("current dir");
        std::env::set_current_dir(path).expect("set current dir");
        Self { previous }
    }
}

impl Drop for CurrentDirGuard {
    fn drop(&mut self) {
        std::env::set_current_dir(&self.previous).expect("restore current dir");
    }
}

struct EnvVarGuard {
    key: &'static str,
    previous: Option<String>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var(key).ok();
        std::env::set_var(key, value);
        Self { key, previous }
    }

    fn remove(key: &'static str) -> Self {
        let previous = std::env::var(key).ok();
        std::env::remove_var(key);
        Self { key, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

#[test]
#[serial]
fn final_blocks_only_accepts_explicit_values_and_preserves_bare_flag() {
    let _env = EnvVarGuard::remove("FINAL_BLOCKS_ONLY");
    for (args, expected) in [
        (vec!["test-cli"], true),
        (vec!["test-cli", "--final-blocks-only"], true),
        (vec!["test-cli", "--final-blocks-only=true"], true),
        (vec!["test-cli", "--final-blocks-only=false"], false),
    ] {
        let mut args = args;
        args.extend(["--endpoint", "http://localhost:9000"]);
        let parsed = try_parse(&args).unwrap();
        assert_eq!(parsed.common.final_blocks_only, expected);
        assert_eq!(
            build_config(&parsed.common).unwrap().final_blocks_only,
            expected
        );
    }
    assert!(try_parse(&["test-cli", "--final-blocks-only=maybe"]).is_err());
    // An optional bool must not consume the next subcommand as its value.
    assert!(try_parse(&["test-cli", "--final-blocks-only", "completions", "zsh"]).is_ok());
}

#[test]
#[serial]
fn final_blocks_only_environment_is_overridden_by_explicit_cli() {
    let _env = EnvVarGuard::set("FINAL_BLOCKS_ONLY", "false");
    assert!(!parse(&["test-cli"]).common.final_blocks_only);
    assert!(
        parse(&["test-cli", "--final-blocks-only"])
            .common
            .final_blocks_only
    );
    assert!(
        parse(&["test-cli", "--final-blocks-only=true"])
            .common
            .final_blocks_only
    );
    let _env_true = EnvVarGuard::set("FINAL_BLOCKS_ONLY", "true");
    assert!(
        !parse(&["test-cli", "--final-blocks-only=false"])
            .common
            .final_blocks_only
    );
}

#[test]
fn bounded_tail_warning_applies_only_to_non_final_bounded_runs() {
    assert!(non_final_bounded_warning(true, Some(100)).is_none());
    assert!(non_final_bounded_warning(true, None).is_none());
    assert!(non_final_bounded_warning(false, None).is_none());
    assert!(non_final_bounded_warning(false, Some(100))
        .unwrap()
        .contains("does not prove its tail is final"));
}

#[test]
#[serial]
fn grpc_transport_flags_validate_limits_and_apply_to_build() {
    let _adaptive = EnvVarGuard::set("GRPC_ADAPTIVE_WINDOW", "false");
    let _window = EnvVarGuard::set("GRPC_WINDOW_BYTES", "16777216");
    let _limit = EnvVarGuard::set("GRPC_MAX_MESSAGE_BYTES", "134217728");
    let parsed = parse(&["test-cli", "--endpoint", "http://localhost"]);
    let default = build_config(&parsed.common).unwrap();
    assert_eq!(default.grpc, crate::config::GrpcConfig::default());
    let parsed = try_parse(&[
        "test-cli",
        "--endpoint",
        "http://localhost",
        "--grpc-adaptive-window=false",
        "--grpc-max-message-bytes",
        "268435456",
    ])
    .unwrap();
    let grpc = build_config(&parsed.common).unwrap().grpc;
    assert!(!grpc.adaptive_window);
    assert_eq!(grpc.max_message_bytes, 268435456);
    for value in ["0", "-1", "4294967296", "nope"] {
        assert!(try_parse(&["test-cli", "--grpc-max-message-bytes", value]).is_err());
    }
    assert!(try_parse(&["test-cli", "--grpc-adaptive-window=maybe"]).is_err());
    for value in ["-1", "2147483648", "nope"] {
        assert!(try_parse(&["test-cli", "--grpc-window-bytes", value]).is_err());
    }
    assert_eq!(
        parse(&["test-cli", "--grpc-window-bytes", "0"])
            .common
            .grpc
            .config()
            .initial_window_bytes,
        None
    );
    assert_eq!(
        parse(&["test-cli", "--grpc-window-bytes", "65535"])
            .common
            .grpc
            .config()
            .initial_window_bytes,
        Some(65535)
    );
    let _enabled = EnvVarGuard::set("GRPC_ADAPTIVE_WINDOW", "true");
    assert!(
        !parse(&["test-cli", "--grpc-adaptive-window=false"])
            .common
            .grpc
            .adaptive_window
    );
    let _adaptive = EnvVarGuard::set("GRPC_ADAPTIVE_WINDOW", "false");
    let _limit = EnvVarGuard::set("GRPC_MAX_MESSAGE_BYTES", "4096");
    let parsed = parse(&["test-cli"]);
    assert!(!parsed.common.grpc.adaptive_window);
    assert_eq!(parsed.common.grpc.max_message_bytes, Some(4096));
    let parsed = parse(&[
        "test-cli",
        "--grpc-adaptive-window",
        "--grpc-max-message-bytes",
        "8192",
    ]);
    assert!(parsed.common.grpc.adaptive_window);
    assert_eq!(parsed.common.grpc.max_message_bytes, Some(8192));
}

#[test]
#[serial]
fn shared_aws_args_preserve_env_precedence() {
    use crate::recovery::RecoveryCommands;
    let _key = EnvVarGuard::set("AWS_ACCESS_KEY_ID", "synthetic-env-key");
    let _secret = EnvVarGuard::set("AWS_SECRET_ACCESS_KEY", "synthetic-env-secret");
    let _token = EnvVarGuard::set("AWS_SESSION_TOKEN", "synthetic-env-token");
    let _region = EnvVarGuard::set("AWS_REGION", "synthetic-env-region");
    let _endpoint = EnvVarGuard::set("AWS_ENDPOINT_URL_S3", "https://ordinary.example");
    // Recovery's legacy name never overrides AWS_ENDPOINT_URL_S3.
    let _legacy = EnvVarGuard::set("AWS_ENDPOINT_URL", "https://legacy.example");
    for base in [
        vec!["test-cli"],
        vec!["test-cli", "inspect", "fixture.parquet"],
        vec!["test-cli", "recovery", "status", "fixture"],
    ] {
        for explicit in [false, true] {
            let mut args = base.clone();
            if explicit {
                args.extend([
                    "--aws-access-key-id",
                    "synthetic-cli-key",
                    "--aws-secret-access-key",
                    "synthetic-cli-secret",
                    "--aws-session-token",
                    "synthetic-cli-token",
                    "--aws-region",
                    "synthetic-cli-region",
                    "--aws-endpoint-url",
                    "https://explicit.example",
                ]);
            }
            let cli = try_parse(&args).unwrap();
            let config = match cli.command {
                None => AwsConfig::from(&cli.common.aws),
                Some(Commands::Inspect { aws, .. }) => AwsConfig::from(&aws),
                Some(Commands::Recovery(RecoveryCommands::Status(storage))) => storage.aws(),
                _ => panic!("unexpected fixture command"),
            };
            let source = if explicit { "cli" } else { "env" };
            assert_eq!(
                config.aws_access_key_id,
                Some(format!("synthetic-{source}-key"))
            );
            assert_eq!(
                config.aws_secret_access_key,
                Some(format!("synthetic-{source}-secret"))
            );
            assert_eq!(
                config.aws_session_token,
                Some(format!("synthetic-{source}-token"))
            );
            assert_eq!(
                config.aws_region,
                Some(format!("synthetic-{source}-region"))
            );
            assert_eq!(
                config.aws_endpoint_url.as_deref(),
                Some(if explicit {
                    "https://explicit.example"
                } else {
                    "https://ordinary.example"
                })
            );
        }
    }
    let help = TestCli::command().render_long_help().to_string();
    for secret in [
        "synthetic-env-key",
        "synthetic-env-secret",
        "synthetic-env-token",
    ] {
        assert!(!help.contains(secret));
    }
}

/// `recovery` reads `AWS_ENDPOINT_URL_S3` like every other command. Its former
/// `AWS_ENDPOINT_URL` is a fallback used only when `AWS_ENDPOINT_URL_S3` is unset
/// (not merely empty) and no `--aws-endpoint-url` is given.
#[test]
#[serial]
fn recovery_endpoint_reads_aws_endpoint_url_s3_then_the_legacy_name() {
    use crate::recovery::{RecoveryCommands, RecoveryStorageArgs};
    fn storage(args: &[&str]) -> RecoveryStorageArgs {
        match try_parse(args).unwrap().command {
            Some(Commands::Recovery(RecoveryCommands::Status(storage)))
            | Some(Commands::Recovery(RecoveryCommands::Recover(storage))) => storage,
            Some(Commands::Recovery(RecoveryCommands::Release(release))) => release.storage,
            _ => panic!("unexpected fixture command"),
        }
    }
    let commands: [&[&str]; 3] = [
        &["test-cli", "recovery", "status", "fixture"],
        &["test-cli", "recovery", "recover", "fixture"],
        &[
            "test-cli",
            "recovery",
            "release",
            "fixture",
            "--expected-owner",
            "owner",
            "--expected-generation",
            "1",
            "--stopped-writer-evidence",
            "stopped",
            "--provider-quiescence-evidence",
            "drained",
        ],
    ];
    let cases = [
        // (AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL, --aws-endpoint-url, expected)
        (
            Some("https://s3.example"),
            Some("https://legacy.example"),
            false,
            Some("https://s3.example"),
        ),
        (
            Some("https://s3.example"),
            None,
            false,
            Some("https://s3.example"),
        ),
        (
            None,
            Some("https://legacy.example"),
            false,
            Some("https://legacy.example"),
        ),
        (
            None,
            Some("https://legacy.example"),
            true,
            Some("https://explicit.example"),
        ),
        (Some(""), Some("https://legacy.example"), false, Some("")),
        (None, None, false, None),
    ];
    for (s3, legacy, explicit, expected) in cases {
        let _s3 = match s3 {
            Some(value) => EnvVarGuard::set("AWS_ENDPOINT_URL_S3", value),
            None => EnvVarGuard::remove("AWS_ENDPOINT_URL_S3"),
        };
        let _legacy = match legacy {
            Some(value) => EnvVarGuard::set("AWS_ENDPOINT_URL", value),
            None => EnvVarGuard::remove("AWS_ENDPOINT_URL"),
        };
        for command in commands {
            let mut args = command.to_vec();
            if explicit {
                args.extend(["--aws-endpoint-url", "https://explicit.example"]);
            }
            assert_eq!(
                storage(&args).aws().aws_endpoint_url.as_deref(),
                expected,
                "{args:?} with AWS_ENDPOINT_URL_S3={s3:?} AWS_ENDPOINT_URL={legacy:?}"
            );
        }
    }

    let mut command = TestCli::command();
    let status = command
        .find_subcommand_mut("recovery")
        .and_then(|recovery| recovery.find_subcommand_mut("status"))
        .expect("recovery status");
    let help = status.render_long_help().to_string();
    assert!(help.contains("AWS_ENDPOINT_URL_S3"), "{help}");
    let endpoint = status
        .get_arguments()
        .find(|arg| arg.get_id() == "aws_endpoint_url")
        .expect("endpoint argument");
    assert_eq!(
        endpoint.get_env(),
        Some(std::ffi::OsStr::new("AWS_ENDPOINT_URL_S3"))
    );
}

#[test]
#[serial]
fn test_required_endpoint() {
    // endpoint is optional at the clap level (for subcommands like completions)
    // but build_config will fail without it
    let cli = parse(&["test-cli"]);
    assert!(cli.common.endpoint.is_none());
    assert!(build_config(&cli.common).is_err());
}

#[test]
#[serial]
fn test_defaults() {
    // Clear any AWS env vars that may leak from .env
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
    }
    let cli = parse(&["test-cli", "--endpoint", "http://localhost:9000"]);
    assert_eq!(
        cli.common.endpoint.as_deref(),
        Some("http://localhost:9000")
    );
    assert_eq!(cli.common.output, PathBuf::from("."));
    assert!(cli.common.flush_rows.is_none());
    assert!(cli.common.flush_blocks.is_none());
    assert_eq!(cli.common.flush_bytes, DEFAULT_FLUSH_BYTES);
    assert_eq!(cli.common.flush_memory_bytes, DEFAULT_FLUSH_MEMORY_BYTES);
    assert_eq!(cli.common.compression, "zstd");
    assert_eq!(cli.common.log_level, "info");
    assert!(!cli.common.verbose);
    assert!(!cli.common.dry_run);
    assert!(cli.common.final_blocks_only);
    assert_eq!(cli.common.api_key_envvar, None);
    assert_eq!(cli.common.api_token_envvar, None);
    assert!(cli.common.start_block.is_none());
    assert!(cli.common.stop_block.is_none());
    // The default mirror lives in the dataset's `_fireparq/` directory.
    assert_eq!(cli.common.cursor, PathBuf::from("_fireparq/cursor.parquet"));
    assert_eq!(
        cli.common.cursor,
        PathBuf::from(crate::artifacts::DEFAULT_CURSOR_MIRROR)
    );
    assert!(cli.common.flush_interval_secs.is_none());
    assert!(cli.common.aws.aws_access_key_id.is_none());
    assert!(cli.common.aws.aws_secret_access_key.is_none());
    assert!(cli.common.aws.aws_session_token.is_none());
    assert!(cli.common.aws.aws_region.is_none());
    assert!(cli.common.aws.aws_endpoint_url.is_none());
    assert!(cli.common.s3_bucket.is_none());
    // Unset, so `build` can tell an explicit value from its family default;
    // build_config applies the generic defaults (120 s, 128 MiB, 900 s).
    assert_eq!(cli.common.stream_idle_timeout_secs, None);
    assert_eq!(cli.common.metrics_stale_after_secs, None);
    assert_eq!(cli.common.grpc.max_message_bytes, None);
    assert_eq!(cli.common.flush_idle_secs, None);
    assert_eq!(cli.common.reconnect_stall_timeout_secs, None);
}

#[test]
#[serial]
fn test_all_flags() {
    let cli = parse(&[
        "test-cli",
        "-e",
        "https://eth.firehose.pinax.network:443",
        "--api-key-envvar",
        "MY_KEY_VAR",
        "--api-token-envvar",
        "MY_TOKEN_VAR",
        "-s",
        "100",
        "-t",
        "200",
        "-c",
        "cursor-mainnet-date.parquet",
        "--output",
        "/tmp/out",
        "--flush-rows",
        "10000",
        "--flush-blocks",
        "250",
        "--flush-bytes",
        "1000000",
        "--flush-interval-secs",
        "60",
        "--flush-idle-secs",
        "30",
        "--metrics-stale-after-secs",
        "600",
        "--stream-idle-timeout-secs",
        "45",
        "--reconnect-stall-timeout-secs",
        "120",
        "--compression",
        "snappy",
        "--log-level",
        "debug",
        "--verbose",
        "--dry-run",
    ]);
    assert_eq!(
        cli.common.endpoint.as_deref(),
        Some("https://eth.firehose.pinax.network:443")
    );
    assert_eq!(cli.common.api_key_envvar.as_deref(), Some("MY_KEY_VAR"));
    assert_eq!(cli.common.api_token_envvar.as_deref(), Some("MY_TOKEN_VAR"));
    assert_eq!(cli.common.start_block, Some(100));
    assert_eq!(cli.common.stop_block, Some(200));
    assert_eq!(
        cli.common.cursor,
        PathBuf::from("cursor-mainnet-date.parquet")
    );
    assert_eq!(cli.common.output, PathBuf::from("/tmp/out"));
    assert_eq!(cli.common.flush_rows, Some(10000));
    assert_eq!(cli.common.flush_blocks, Some(250));
    assert_eq!(cli.common.flush_bytes, 1000000);
    assert_eq!(cli.common.flush_interval_secs, Some(60));
    assert_eq!(cli.common.flush_idle_secs, Some(30));
    assert_eq!(cli.common.metrics_stale_after_secs, Some(600));
    assert_eq!(cli.common.stream_idle_timeout_secs, Some(45));
    assert_eq!(cli.common.reconnect_stall_timeout_secs, Some(120));
    assert_eq!(cli.common.compression, "snappy");
    assert_eq!(cli.common.log_level, "debug");
    assert!(cli.common.verbose);
    assert!(cli.common.dry_run);
}

#[test]
fn delta_log_crates_default_to_warn_unless_the_filter_names_them() {
    assert_eq!(
        with_quiet_delta_logs("info"),
        "info,deltalake_core=warn,buoyant_kernel=warn,buoyant_kernel_engine=warn"
    );
    assert_eq!(
        with_quiet_delta_logs("fireparq=debug"),
        "fireparq=debug,deltalake_core=warn,buoyant_kernel=warn,buoyant_kernel_engine=warn"
    );
    assert_eq!(
        with_quiet_delta_logs("info,deltalake_core=debug"),
        "info,deltalake_core=debug"
    );
    for filter in ["info", "debug", "warn,fireparq=trace"] {
        tracing_subscriber::EnvFilter::try_new(with_quiet_delta_logs(filter)).unwrap();
    }
}

#[test]
fn test_effective_log_level_promotes_info_when_verbose() {
    assert_eq!(effective_log_level("info", true), "debug");
    assert_eq!(effective_log_level("INFO", true), "debug");
    assert_eq!(effective_log_level("Info", true), "debug");
    assert_eq!(effective_log_level("debug", true), "debug");
    assert_eq!(effective_log_level("warn", true), "warn");
    assert_eq!(effective_log_level("info", false), "info");
}

#[test]
#[serial]
fn test_parse_compression() {
    assert_eq!(parse_compression("zstd").unwrap(), Compression::Zstd);
    assert_eq!(parse_compression("snappy").unwrap(), Compression::Snappy);
    assert_eq!(parse_compression("gzip").unwrap(), Compression::Gzip);
    assert_eq!(parse_compression("none").unwrap(), Compression::None);
    assert_eq!(parse_compression("ZSTD").unwrap(), Compression::Zstd);
    assert!(parse_compression("unknown").is_err());
    assert_eq!(parse_compression("zstd:3").unwrap(), Compression::Zstd);
    assert_eq!(parse_compression("ZSTD:6").unwrap().to_string(), "zstd:6");
    assert_eq!(parse_compression("zstd:-7").unwrap().to_string(), "zstd:-7");
    for invalid in [
        "zstd:0",
        "zstd:23",
        "zstd:-131073",
        "zstd:",
        "zstd:nan",
        "snappy:3",
    ] {
        assert!(parse_compression(invalid).is_err(), "{invalid}");
    }
}

#[test]
#[serial]
fn test_build_config() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--start-block",
        "100",
        "--compression",
        "gzip",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.endpoint, "https://example.com:443");
    assert_eq!(config.start_block, Some(100));
    assert_eq!(config.compression, Compression::Gzip);
    assert!(config.flush_rows.is_none());
    assert!(config.flush_blocks.is_none());
    assert!(config.final_blocks_only);
    assert_eq!(config.stream_idle_timeout_secs, Some(120));
    assert_eq!(config.flush_idle_secs, None);
    assert_eq!(
        config.grpc.max_message_bytes,
        crate::config::DEFAULT_GRPC_MAX_MESSAGE_BYTES
    );
    assert_eq!(config.reconnect_stall_timeout_secs, Some(900));
    // cursor defaults to the mirror in the dataset's `_fireparq/` directory
    assert_eq!(
        config.cursor_path,
        Some("_fireparq/cursor.parquet".to_string())
    );
}

fn assert_rejected_value(args: &[&str], flag: &str) {
    let error = try_parse(args).expect_err("zero should be rejected");
    assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    assert!(error.to_string().contains(flag), "{error}");
}

/// `build` writes every table as `<table>/date=YYYY-MM-DD/` (#652): the
/// `--partition` output flag, `--block-range-size` and `PARTITION` are gone.
#[test]
#[serial]
fn build_has_no_partition_mode() {
    for args in [
        &["test-cli", "--partition", "date"][..],
        &["test-cli", "--partition", "block_range"],
        &["test-cli", "--block-range-size", "1000"],
    ] {
        let error = try_parse(args).expect_err("output partition flags are removed");
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::UnknownArgument,
            "{args:?}"
        );
    }
    let _partition = EnvVarGuard::set("PARTITION", "hour");
    let cli = parse(&["test-cli", "--endpoint", "http://localhost:9000"]);
    let config = build_config(&cli.common).expect("PARTITION is not read");
    assert!(config.to_string().contains("partition          date"));
    let cli = TestCli::command();
    let build = cli.find_subcommand("build").expect("build subcommand");
    assert!(build
        .get_arguments()
        .all(|arg| arg.get_id() != "partition" && arg.get_id() != "block_range_size"));
}

#[test]
#[serial]
fn test_stop_block_zero_is_rejected() {
    assert_rejected_value(&["test-cli", "--stop-block", "0"], "--stop-block");
}

#[test]
#[serial]
fn test_build_config_rejects_stop_block_not_after_start_block() {
    for (start, stop) in [("100", "100"), ("100", "50"), ("0", "0")] {
        let cli = TestCli::try_parse_from([
            "test-cli",
            "--endpoint",
            "https://example.com:443",
            "--start-block",
            start,
            "--stop-block",
            stop,
        ]);
        // --stop-block 0 is already rejected by the parser.
        let Ok(cli) = cli else { continue };
        let error = build_config(&cli.common).expect_err("empty range");
        assert!(
            error.to_string().contains("must be greater than"),
            "{error}"
        );
    }

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--start-block",
        "0",
        "--stop-block",
        "1",
    ]);
    let config = build_config(&cli.common).expect("block 0 only is a valid range");
    assert_eq!(config.stop_block, Some(1));
    assert!(validate_stop_block_after_start(None, Some(1)).is_ok());
    assert!(validate_stop_block_after_start(Some(5), None).is_ok());
}

#[test]
#[serial]
fn test_zero_connection_timeouts_mean_disabled() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--stream-idle-timeout-secs",
        "0",
        "--reconnect-stall-timeout-secs",
        "0",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.stream_idle_timeout_secs, None);
    assert_eq!(config.reconnect_stall_timeout_secs, None);
    let rendered = config.to_string();
    assert!(
        rendered.contains("stream_idle_timeout disabled"),
        "{rendered}"
    );
    assert!(
        rendered.contains("reconnect_stall_timeout disabled"),
        "{rendered}"
    );
}

#[test]
#[serial]
fn test_flush_bytes_zero_means_disabled() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--flush-bytes",
        "0",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.flush_bytes, 0);
    assert!(config.to_string().contains("flush_bytes        disabled"));
}

#[test]
#[serial]
fn test_flush_rows_and_interval_zero_mean_disabled() {
    // `--flush-rows 0` / `--flush-interval-secs 0` used to flush after every
    // block (`rows >= 0`, `elapsed >= 0`); zero now disables them like
    // `--flush-bytes 0`.
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--flush-rows",
        "0",
        "--flush-interval-secs",
        "0",
    ]);
    assert_eq!(cli.common.flush_rows, Some(0));
    assert_eq!(cli.common.flush_interval_secs, Some(0));
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.flush_rows, None);
    assert_eq!(config.flush_interval_secs, None);
    let rendered = config.to_string();
    assert!(!rendered.contains("flush_rows"), "{rendered}");
    assert!(!rendered.contains("flush_interval"), "{rendered}");

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--flush-rows",
        "5",
        "--flush-interval-secs",
        "7",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.flush_rows, Some(5));
    assert_eq!(config.flush_interval_secs, Some(7));
}

#[test]
#[serial]
fn test_credentials_are_trimmed_and_blank_values_ignored() {
    let _key = EnvVarGuard::set("FIREPARQ_TEST_API_KEY_471", "key-from-secret-file\n");
    let _token = EnvVarGuard::set("FIREPARQ_TEST_API_TOKEN_471", " \n");
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--api-key-envvar",
        "FIREPARQ_TEST_API_KEY_471",
        "--api-token-envvar",
        "FIREPARQ_TEST_API_TOKEN_471",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.api_key.as_deref(), Some("key-from-secret-file"));
    assert_eq!(config.jwt_token, None);
}

#[test]
#[serial]
fn test_stop_block_can_be_omitted_for_inferred_live_mode() {
    let cli = parse(&["test-cli", "--endpoint", "https://example.com:443"]);

    assert!(cli.common.stop_block.is_none());
}

#[test]
#[serial]
fn test_cursor_must_be_parquet() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--cursor",
        "cursor.txt",
    ]);
    let result = build_config(&cli.common);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains(".parquet"));
}

#[test]
#[serial]
fn test_cursor_custom_parquet_name() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--cursor",
        "cursor-mainnet-date.parquet",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(
        config.cursor_path,
        Some("cursor-mainnet-date.parquet".to_string())
    );
}

#[test]
#[serial]
fn test_cursor_none_disables_the_mirror_case_insensitively() {
    for value in ["none", "NONE", "None", " none "] {
        let cli = parse(&[
            "test-cli",
            "--endpoint",
            "https://example.com:443",
            "--cursor",
            value,
        ]);
        let config = build_config(&cli.common).expect("--cursor none should be accepted");
        assert_eq!(config.cursor_path, None, "{value:?}");
    }
    // The environment form uses the same parser.
    let _cursor = EnvVarGuard::set("CURSOR", "None");
    let cli = parse(&["test-cli", "--endpoint", "https://example.com:443"]);
    assert_eq!(build_config(&cli.common).unwrap().cursor_path, None);
}

#[test]
#[serial]
fn test_cursor_none_rejects_near_misses() {
    for value in ["nothing", "none.txt", "no"] {
        let cli = parse(&[
            "test-cli",
            "--endpoint",
            "https://example.com:443",
            "--cursor",
            value,
        ]);
        let error = build_config(&cli.common).unwrap_err().to_string();
        assert!(error.contains(".parquet"), "{value}: {error}");
    }
    // A mirror file literally named none.parquet remains an ordinary path.
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--cursor",
        "none.parquet",
    ]);
    assert_eq!(
        build_config(&cli.common).unwrap().cursor_path.as_deref(),
        Some("none.parquet")
    );
}

#[test]
#[serial]
fn test_completions_subcommand_parse() {
    let cli = parse(&["test-cli", "completions", "bash"]);
    assert!(cli.command.is_some());
    match cli.command.unwrap() {
        Commands::Completions { shell } => assert_eq!(shell, Shell::Bash),
        _ => panic!("expected Completions subcommand"),
    }
}

#[test]
fn test_build_help_clarifies_flush_semantics() {
    let cmd = TestCli::command();
    let build = cmd
        .get_subcommands()
        .find(|subcmd| subcmd.get_name() == "build")
        .expect("build subcommand should exist");

    let help = build.clone().render_long_help().to_string();

    assert!(help.contains("Flush mapper state and write Parquet after this many rows"));
    assert!(help.contains("Flush written files after this many processed blocks"));
    assert!(help.contains("Target compressed bytes in the largest table file"));
    assert!(help.contains("--flush-memory-bytes"));
    assert!(help.contains("summed mapper byte estimate"));
    assert!(help.contains("Flush mapper state and write Parquet every N seconds"));
    assert!(help.contains("suspended while the stream catches up"));
}

#[test]
fn test_build_help_shows_the_default_flush_target() {
    let build = TestCli::command()
        .get_subcommands()
        .find(|subcmd| subcmd.get_name() == "build")
        .expect("build subcommand should exist")
        .clone()
        .render_long_help()
        .to_string();

    assert!(build.contains(&DEFAULT_FLUSH_BYTES.to_string()));
    assert_eq!(Config::default().flush_bytes, DEFAULT_FLUSH_BYTES);
    assert_eq!(
        Config::default().flush_memory_bytes,
        DEFAULT_FLUSH_MEMORY_BYTES
    );
}

#[test]
#[serial]
fn test_flush_memory_threshold_is_positive_and_propagated() {
    assert!(TestCli::try_parse_from([
        "test-cli",
        "--endpoint",
        "http://localhost",
        "--flush-memory-bytes",
        "0"
    ])
    .is_err());
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "http://localhost",
        "--flush-memory-bytes",
        "123456",
    ]);
    assert_eq!(
        build_config(&cli.common).unwrap().flush_memory_bytes,
        123456
    );
}

#[test]
fn test_flush_blocks_rejects_zero() {
    let err = try_parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--flush-blocks",
        "0",
    ])
    .expect_err("flush-blocks=0 should fail clap parsing");

    let rendered = err.to_string();
    assert!(rendered.contains("--flush-blocks"));
}

#[test]
fn test_build_help_does_not_mention_antelope_extended_behavior() {
    let cmd = TestCli::command();
    let build = cmd
        .get_subcommands()
        .find(|subcmd| subcmd.get_name() == "build")
        .expect("build subcommand should exist");

    let help = build.clone().render_long_help().to_string();

    assert!(!help.contains("Antelope always includes `db_ops` by default"));
    assert!(!help.contains("Enable extended detail level (extra tables: EVM calls/balance_changes/etc., Antelope db_ops)"));
    assert!(help.contains("Stream Antelope blocks"));
    assert!(help.contains("fireparq build --network hypercore"));
    assert!(!help.contains("--api-key-envvar PINAX_API_KEY"));
    assert!(help.contains("--without-extended"));
    assert!(help.contains("EVM requires Extended blocks"));
    assert!(help.contains("--without-votes"));
    assert!(help.contains("Disable Solana `vote_transactions` output"));
    assert!(!help.contains("--extended [<EXTENDED>]"));
    assert!(!help.contains("--with-votes [<WITH_VOTES>]"));
}

#[test]
fn test_inspect_subcommand_schema_only_parse() {
    let cli = parse(&[
        "test-cli",
        "inspect",
        "s3://bucket/mainnet/part-000001.parquet",
        "--schema-only",
    ]);
    match cli.command.expect("command should exist") {
        Commands::Inspect {
            path,
            schema_only,
            json,
            ..
        } => {
            assert_eq!(path, "s3://bucket/mainnet/part-000001.parquet");
            assert!(schema_only);
            assert!(!json);
        }
        _ => panic!("expected inspect subcommand"),
    }
}

#[test]
fn test_inspect_subcommand_schema_only_json_parse() {
    let cli = parse(&[
        "test-cli",
        "inspect",
        "./output/mainnet/part-000001.parquet",
        "--schema-only",
        "--json",
    ]);
    match cli.command.expect("command should exist") {
        Commands::Inspect {
            path,
            schema_only,
            json,
            ..
        } => {
            assert_eq!(path, "./output/mainnet/part-000001.parquet");
            assert!(schema_only);
            assert!(json);
        }
        _ => panic!("expected inspect subcommand"),
    }
}

#[test]
#[serial]
fn test_configured_s3_bucket_ignores_blank_values() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "   ");

    assert_eq!(configured_s3_bucket(), None);
}

#[test]
fn test_shorthand_s3_key_normalizes_relative_paths() {
    assert_eq!(
        shorthand_s3_key(".//mainnet//part-000001.parquet"),
        Some("mainnet/part-000001.parquet".to_string())
    );
}

#[test]
fn test_shorthand_s3_key_rejects_empty_and_non_relative_paths() {
    assert_eq!(shorthand_s3_key(""), None);
    assert_eq!(shorthand_s3_key("./"), None);
    assert_eq!(shorthand_s3_key("../part-000001.parquet"), None);
    assert_eq!(shorthand_s3_key("/part-000001.parquet"), None);
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_prefers_existing_local_relative_path() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());
    let local_path = dir.path().join("mainnet").join("part-000001.parquet");
    std::fs::create_dir_all(local_path.parent().expect("parent")).expect("create dir");
    std::fs::write(&local_path, b"not-a-real-parquet").expect("write file");

    let resolved = resolve_parquet_input_path("./mainnet/part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::Local(PathBuf::from("./mainnet/part-000001.parquet"))
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_falls_back_to_configured_s3_bucket() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let resolved = resolve_parquet_input_path("./mainnet/part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::S3("s3://configured-bucket/mainnet/part-000001.parquet".to_string())
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_keeps_missing_local_path_without_bucket() {
    let _bucket = EnvVarGuard::remove("S3_BUCKET");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let resolved = resolve_parquet_input_path("./mainnet/part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::Local(PathBuf::from("./mainnet/part-000001.parquet"))
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_keeps_explicit_s3_uri() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");

    let resolved = resolve_parquet_input_path("s3://other-bucket/mainnet/part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::S3("s3://other-bucket/mainnet/part-000001.parquet".to_string())
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_does_not_rewrite_missing_absolute_paths() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");

    let resolved = resolve_parquet_input_path("/definitely/missing/part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::Local(PathBuf::from("/definitely/missing/part-000001.parquet"))
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_does_not_rewrite_parent_relative_paths() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let resolved = resolve_parquet_input_path("./../../part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::Local(PathBuf::from("./../../part-000001.parquet"))
    );
}

#[test]
#[serial]
fn test_resolve_parquet_input_path_normalizes_redundant_current_dir_segments() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let resolved = resolve_parquet_input_path(".//mainnet//part-000001.parquet");

    assert_eq!(
        resolved,
        ParquetInputPath::S3("s3://configured-bucket/mainnet/part-000001.parquet".to_string())
    );
}

#[test]
#[serial]
fn test_validate_falls_back_to_configured_s3_bucket_for_missing_relative_paths() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let validate_err = match validate_table(
        "./mainnet/blocks/",
        None,
        &ValidateOptions {
            cross_partition: false,
            allow_gaps: false,
        },
    ) {
        Ok(_) => panic!("validate should resolve to S3 without a local path"),
        Err(err) => err,
    };
    assert!(validate_err
        .to_string()
        .contains("AWS config required for S3 paths"));
}

#[test]
#[serial]
fn test_validate_prefers_existing_local_paths_over_configured_s3_bucket() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "configured-bucket");
    let dir = tempfile::tempdir().expect("tempdir");
    let _cwd = CurrentDirGuard::set(dir.path());

    let blocks_dir = dir.path().join("mainnet").join("blocks");
    std::fs::create_dir_all(&blocks_dir).expect("create blocks dir");

    // The local directory wins; it is not a Delta table, so it is refused
    // instead of being walked.
    let error = validate_table(
        "./mainnet/blocks/",
        None,
        &ValidateOptions {
            cross_partition: false,
            allow_gaps: false,
        },
    )
    .expect_err("a directory without a Delta log is not a table");
    let error = format!("{error:#}");
    assert!(error.contains("is not a Delta table"), "{error}");
    assert!(error.contains("_delta_log"), "{error}");
}

/// `scan` is removed (#643): engines read the tables through their Delta
/// logs, and `deltalake` summarizes a log (docs/reading-tables.md).
#[test]
fn scan_subcommand_is_removed() {
    let error =
        try_parse(&["test-cli", "scan", "./output/blocks/"]).expect_err("scan is not a subcommand");
    assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);
    assert!(TestCli::command().find_subcommand("scan").is_none());
}

/// `rollup` is removed (#652): with one `date` partition key there is no
/// coarser layout to roll up into.
#[test]
fn rollup_subcommand_is_removed() {
    let error = try_parse(&["test-cli", "rollup", "./output/blocks/"])
        .expect_err("rollup is not a subcommand");
    assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);
    assert!(TestCli::command().find_subcommand("rollup").is_none());
}

/// `partitions` and every subcommand are removed (#653): Delta log metadata
/// replaces `partitions.parquet`.
#[test]
fn partitions_subcommands_are_removed() {
    for subcommand in ["build", "ls", "validate", "resolve", "shard"] {
        let error = try_parse(&["test-cli", "partitions", subcommand])
            .expect_err("partitions is not a subcommand");
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }
    assert!(TestCli::command().find_subcommand("partitions").is_none());
}

/// `merge`, `truncate` and `verify` are removed with no compatibility path
/// (#643): the Delta maintenance CronJob compacts, a bad dataset is rebuilt
/// into a new root, and `verify` returns over Delta snapshots in #666.
#[test]
fn merge_truncate_and_verify_are_removed() {
    for subcommand in ["merge", "truncate", "verify"] {
        let error = try_parse(&["test-cli", subcommand, "./output/blocks/"])
            .expect_err("removed command must be rejected");
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::InvalidSubcommand,
            "{subcommand}"
        );
        assert!(
            TestCli::command().find_subcommand(subcommand).is_none(),
            "{subcommand}"
        );
    }
}

#[test]
#[serial]
fn test_completions_generation() {
    // Verify that shell completion generation runs without panicking
    // for each supported shell type.
    for shell in [
        Shell::Bash,
        Shell::Zsh,
        Shell::Fish,
        Shell::Elvish,
        Shell::PowerShell,
    ] {
        let mut cmd = TestCli::command();
        let name = cmd.get_name().to_string();
        let mut buf = Vec::new();
        generate(shell, &mut cmd, name, &mut buf);
        assert!(
            !buf.is_empty(),
            "completions for {shell:?} should not be empty"
        );
    }
}

#[test]
#[serial]
fn test_env_var_fallback() {
    // Verify that env vars are picked up when no CLI flags are given.
    // We set a few env vars and then parse with no CLI arguments.
    // Safety: test-only; concurrent tests that also touch these env vars
    // could race, but cargo test runs tests in separate processes for
    // integration tests and the clap env lookup is point-in-time.
    unsafe {
        std::env::set_var("ENDPOINT", "https://from-env.example.com:443");
        std::env::set_var("START_BLOCK", "42");
        std::env::set_var("COMPRESSION", "snappy");
    }

    let cli = parse(&["test-cli"]);
    assert_eq!(
        cli.common.endpoint.as_deref(),
        Some("https://from-env.example.com:443")
    );
    assert_eq!(cli.common.start_block, Some(42));
    assert_eq!(cli.common.compression, "snappy");

    // CLI flags take precedence over env vars
    let cli = parse(&[
        "test-cli",
        "-e",
        "https://from-cli.example.com:443",
        "--compression",
        "gzip",
    ]);
    assert_eq!(
        cli.common.endpoint.as_deref(),
        Some("https://from-cli.example.com:443")
    );
    assert_eq!(cli.common.compression, "gzip");
    // env var still applies for start_block since no CLI flag overrides it
    assert_eq!(cli.common.start_block, Some(42));

    // Clean up
    unsafe {
        std::env::remove_var("ENDPOINT");
        std::env::remove_var("START_BLOCK");
        std::env::remove_var("COMPRESSION");
    }
}

#[test]
#[serial]
fn test_credentials_are_selected_from_resolved_endpoint_and_explicit_flags() {
    let _selector_key = EnvVarGuard::remove("API_KEY_ENVVAR");
    let _selector_token = EnvVarGuard::remove("API_TOKEN_ENVVAR");
    let _pinax = EnvVarGuard::set("PINAX_API_KEY", "pinax-test-key");
    let _legacy = EnvVarGuard::set("SUBSTREAMS_API_KEY", "legacy-test-key");
    let _sf_key = EnvVarGuard::remove("STREAMINGFAST_API_KEY");
    let _sf_token = EnvVarGuard::set("STREAMINGFAST_API_TOKEN", "sf-test-token");
    // No built-in alias is a StreamingFast host: STREAMINGFAST_API_TOKEN goes
    // only where a selector sends it.
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://mainnet.injective.streamingfast.io",
    ]);
    let config = build_config(&cli.common).unwrap();
    assert_eq!(config.api_key, None);
    assert_eq!(config.jwt_token, None);
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://mainnet.injective.streamingfast.io",
        "--api-token-envvar",
        "STREAMINGFAST_API_TOKEN",
    ]);
    let config = build_config(&cli.common).unwrap();
    assert_eq!(config.api_key, None);
    assert_eq!(config.jwt_token.as_deref(), Some("sf-test-token"));

    let cli = parse(&["test-cli", "--endpoint", "https://custom.example"]);
    let config = build_config(&cli.common).unwrap();
    assert_eq!(config.api_key, None);
    assert_eq!(config.jwt_token, None);

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://custom.example",
        "--api-key-envvar",
        "SUBSTREAMS_API_KEY",
    ]);
    let config = build_config(&cli.common).unwrap();
    assert_eq!(config.api_key.as_deref(), Some("legacy-test-key"));
    assert_eq!(config.jwt_token, None);

    let _selector_key = EnvVarGuard::set("API_KEY_ENVVAR", "SUBSTREAMS_API_KEY");
    let cli = parse(&["test-cli", "--endpoint", "https://custom.example"]);
    assert_eq!(
        build_config(&cli.common).unwrap().api_key.as_deref(),
        Some("legacy-test-key")
    );
}

#[test]
#[serial]
fn test_api_key_envvar_resolution() {
    let _pinax_key = EnvVarGuard::remove("PINAX_API_KEY");
    let _pinax_token = EnvVarGuard::remove("PINAX_API_TOKEN");
    let _selector_key = EnvVarGuard::remove("API_KEY_ENVVAR");
    let _selector_token = EnvVarGuard::remove("API_TOKEN_ENVVAR");
    let _legacy_key = EnvVarGuard::set("SUBSTREAMS_API_KEY", "my-test-key");
    let _legacy_token = EnvVarGuard::set("SUBSTREAMS_API_TOKEN", "my-test-token");

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://eth.firehose.pinax.network:443",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.api_key.as_deref(), Some("my-test-key"));
    assert_eq!(config.jwt_token.as_deref(), Some("my-test-token"));
}

#[test]
#[serial]
fn test_custom_api_key_envvar() {
    // Test using a custom envvar name
    unsafe {
        std::env::set_var("MY_CUSTOM_KEY", "custom-key-value");
    }

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--api-key-envvar",
        "MY_CUSTOM_KEY",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.api_key.as_deref(), Some("custom-key-value"));

    // Clean up
    unsafe {
        std::env::remove_var("MY_CUSTOM_KEY");
    }
}

#[test]
#[serial]
fn test_aws_credentials_flags() {
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--aws-access-key-id",
        "AKID123",
        "--aws-secret-access-key",
        "secret456",
        "--aws-session-token",
        "token789",
        "--aws-region",
        "us-east-1",
        "--aws-endpoint-url",
        "https://s3.custom.endpoint",
    ]);
    assert_eq!(cli.common.aws.aws_access_key_id.as_deref(), Some("AKID123"));
    assert_eq!(
        cli.common.aws.aws_secret_access_key.as_deref(),
        Some("secret456")
    );
    assert_eq!(
        cli.common.aws.aws_session_token.as_deref(),
        Some("token789")
    );
    assert_eq!(cli.common.aws.aws_region.as_deref(), Some("us-east-1"));
    assert_eq!(
        cli.common.aws.aws_endpoint_url.as_deref(),
        Some("https://s3.custom.endpoint")
    );

    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.aws_access_key_id.as_deref(), Some("AKID123"));
    assert_eq!(config.aws_secret_access_key.as_deref(), Some("secret456"));
    assert_eq!(config.aws_session_token.as_deref(), Some("token789"));
    assert_eq!(config.aws_region.as_deref(), Some("us-east-1"));
    assert_eq!(
        config.aws_endpoint_url.as_deref(),
        Some("https://s3.custom.endpoint")
    );
}

#[test]
#[serial]
fn test_aws_credentials_defaults_none() {
    // Clear any AWS env vars that may leak from .env
    unsafe {
        std::env::remove_var("ACCESS_KEY_ID");
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
    }
    let cli = parse(&["test-cli", "--endpoint", "http://localhost:9000"]);
    assert!(cli.common.aws.aws_access_key_id.is_none());
    assert!(cli.common.aws.aws_secret_access_key.is_none());
    assert!(cli.common.aws.aws_session_token.is_none());
    assert!(cli.common.aws.aws_region.is_none());
    assert!(cli.common.aws.aws_endpoint_url.is_none());
    assert!(cli.common.s3_bucket.is_none());
}

#[test]
#[serial]
fn test_build_config_rejects_s3_bucket_without_explicit_aws_credentials() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::set_var("ACCESS_KEY_ID", "alias-only-access-key");
        std::env::set_var("SECRET_ACCESS_KEY", "alias-only-secret-key");
    }

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--s3-bucket",
        "my-bucket",
        "--output",
        "s3://my-bucket/my-prefix",
    ]);
    let err =
        build_config(&cli.common).expect_err("build_config should fail without AWS_* credentials");
    let message = err.to_string();
    assert!(message.contains("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY"));
    assert!(message.contains("metadata providers"));

    unsafe {
        std::env::remove_var("ACCESS_KEY_ID");
        std::env::remove_var("SECRET_ACCESS_KEY");
    }
}

#[test]
#[serial]
fn test_build_config_rejects_direct_s3_output_without_explicit_aws_credentials() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
    }

    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--output",
        "s3://my-bucket/my-prefix",
    ]);
    let err = build_config(&cli.common)
        .expect_err("build_config should fail for direct s3 output without credentials");
    let message = err.to_string();
    assert!(message.contains("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY"));
    assert!(message.contains("metadata providers"));
}

#[test]
#[serial]
fn test_s3_bucket_never_expands_relative_output() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
    }
    // #617: a relative output with a bucket set used to become
    // s3://bucket/output. Writes now require the explicit URI.
    let args = |output: &'static str| {
        parse(&[
            "test-cli",
            "--endpoint",
            "https://example.com:443",
            "--aws-access-key-id",
            "AKID123",
            "--aws-secret-access-key",
            "secret456",
            "--s3-bucket",
            "my-bucket",
            "--output",
            output,
        ])
    };
    for output in ["my-prefix", "target/test-output", "."] {
        let message = build_config(&args(output).common)
            .expect_err("relative output with a bucket must be rejected")
            .to_string();
        assert!(message.contains("relative path"), "{message}");
        assert!(message.contains("S3_BUCKET"), "{message}");
        assert!(message.contains("s3://my-bucket/"), "{message}");
    }
    let config = build_config(&args("s3://my-bucket/my-prefix").common)
        .expect("explicit S3 output should succeed");
    assert_eq!(config.output, PathBuf::from("s3://my-bucket/my-prefix"));
    assert_eq!(config.s3_bucket.as_deref(), Some("my-bucket"));
}

#[test]
#[serial]
fn test_s3_bucket_env_does_not_redirect_relative_build_output() {
    // The #617 incident: S3_BUCKET inherited from an env file plus a relative
    // --output must never produce an S3 destination.
    let _bucket = EnvVarGuard::set("S3_BUCKET", "production-bucket");
    let _key = EnvVarGuard::set("AWS_ACCESS_KEY_ID", "AKID123");
    let _secret = EnvVarGuard::set("AWS_SECRET_ACCESS_KEY", "secret456");
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--output",
        "target/test-output",
    ]);
    assert_eq!(cli.common.s3_bucket.as_deref(), Some("production-bucket"));
    let message = build_config(&cli.common)
        .expect_err("inherited S3_BUCKET must not turn relative output into S3")
        .to_string();
    assert!(
        message.contains("s3://production-bucket/target/test-output"),
        "{message}"
    );
    assert!(message.contains("./target/test-output"), "{message}");
}

#[test]
#[serial]
fn test_relative_build_output_without_bucket_stays_local() {
    let _bucket = EnvVarGuard::remove("S3_BUCKET");
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--output",
        "target/test-output",
    ]);
    let config = build_config(&cli.common).expect("relative local output");
    assert_eq!(config.output, PathBuf::from("target/test-output"));
}

#[test]
#[serial]
fn test_s3_bucket_preserves_explicit_local_output() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
    }
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--aws-access-key-id",
        "AKID123",
        "--aws-secret-access-key",
        "secret456",
        "--s3-bucket",
        "my-bucket",
        "--output",
        "./output",
    ]);
    let config = build_config(&cli.common).expect("build_config should succeed");
    assert_eq!(config.output, PathBuf::from("./output"));
    assert_eq!(config.s3_bucket.as_deref(), Some("my-bucket"));
}

#[test]
#[serial]
fn test_s3_bucket_rejects_conflicting_explicit_output() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
    }
    // Conflicting buckets must fail before data and cursors can diverge.
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--aws-access-key-id",
        "AKID123",
        "--aws-secret-access-key",
        "secret456",
        "--s3-bucket",
        "my-bucket",
        "--output",
        "s3://other-bucket/prefix",
    ]);
    let error = build_config(&cli.common).expect_err("conflicting buckets must fail");
    let message = error.to_string();
    assert!(message.contains("S3 output bucket `other-bucket` disagrees"));
    assert!(message.contains("--s3-bucket / S3_BUCKET `my-bucket`"));
}

#[test]
#[serial]
fn test_s3_bucket_default_output() {
    unsafe {
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
        std::env::remove_var("AWS_REGION");
        std::env::remove_var("AWS_ENDPOINT_URL_S3");
        std::env::remove_var("S3_BUCKET");
        std::env::remove_var("OUTPUT");
    }
    // The default output `.` with a bucket used to mean the bucket root; it is
    // now rejected rather than silently written locally or remotely (#617).
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "https://example.com:443",
        "--aws-access-key-id",
        "AKID123",
        "--aws-secret-access-key",
        "secret456",
        "--s3-bucket",
        "my-bucket",
    ]);
    let message = build_config(&cli.common)
        .expect_err("default output with a bucket is ambiguous")
        .to_string();
    assert!(
        message.contains("output `.` is a relative path"),
        "{message}"
    );
    assert!(message.contains("s3://my-bucket/<prefix>"), "{message}");
}

#[test]
fn test_common_args_reject_removed_partition_and_cursor_template_flags() {
    for (flag, value) in [
        ("--partitions-index", "./partitions.parquet"),
        ("--partition-from", "2015-07-30 15:00:00"),
        ("--partition-to", "2015-07-30 18:00:00"),
        ("--cursor-template", "cursor/{chain}.parquet"),
    ] {
        let err = try_parse(&[
            "test-cli",
            "--endpoint",
            "https://example.com:443",
            flag,
            value,
        ])
        .expect_err("removed build flag must be rejected");
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
        assert!(err.to_string().contains(flag));
    }
}

/// One active file of a blocks table in `partition`: blocks
/// `first..first + n` with a valid parent chain, whose `timestamp` column is
/// `timestamps`, encoded and read back as validate reads a data file.
fn validate_file(
    partition: &str,
    first: i64,
    timestamps: arrow::array::ArrayRef,
) -> anyhow::Result<super::validate::FileInfo> {
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let block_nums = (first..first + timestamps.len() as i64).collect::<Vec<_>>();
    let block_ids = block_nums
        .iter()
        .map(|num| format!("id{num}"))
        .collect::<Vec<_>>();
    let parent_ids = block_nums
        .iter()
        .map(|num| format!("id{}", num - 1))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(vec![
        Field::new("block_num", DataType::Int64, false),
        Field::new("block_id", DataType::Utf8, false),
        Field::new("parent_id", DataType::Utf8, false),
        Field::new("timestamp", timestamps.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(block_nums)),
            Arc::new(StringArray::from(block_ids)),
            Arc::new(StringArray::from(parent_ids)),
            timestamps,
        ],
    )
    .expect("record batch");
    let bytes = crate::writer::encode_parquet(
        &batch,
        Compression::Zstd,
        &crate::writer::ParquetFileMetadata::new(),
    )
    .expect("encode");
    Ok(super::validate::FileInfo {
        partition: partition.to_string(),
        tuples: super::validate::read_validation_columns(bytes::Bytes::from(bytes))?,
    })
}

fn validate_one(timestamps: arrow::array::ArrayRef) -> ValidateResult {
    super::validate::validate_from_files(
        vec![validate_file("date=2023-07-31", 1, timestamps).expect("readable file")],
        &ValidateOptions::default(),
    )
}

fn reversal_summary(reversals: &[TimestampReversal]) -> Vec<(u64, i64, u64, i64)> {
    reversals
        .iter()
        .map(|r| {
            (
                r.block_num,
                r.timestamp_ms,
                r.prev_block_num,
                r.prev_timestamp_ms,
            )
        })
        .collect()
}

#[test]
fn test_validate_reports_timestamp_reversal_in_any_timestamp_unit() {
    use arrow::array::{
        ArrayRef, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use std::sync::Arc;

    // Epoch seconds with a reversal at block 3 (1_690_815_595 < 1_690_815_600).
    let seconds = [
        1_690_815_590_i64,
        1_690_815_600,
        1_690_815_595,
        1_690_815_610,
    ];
    let scaled = |factor: i64| seconds.iter().map(|s| s * factor).collect::<Vec<_>>();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "timestamp_second_utc",
            Arc::new(TimestampSecondArray::from(scaled(1)).with_timezone("UTC")),
        ),
        (
            "timestamp_millisecond_utc",
            Arc::new(TimestampMillisecondArray::from(scaled(1_000)).with_timezone("UTC")),
        ),
        (
            "timestamp_microsecond_utc (the Delta timestamp)",
            Arc::new(TimestampMicrosecondArray::from(scaled(1_000_000)).with_timezone("UTC")),
        ),
        (
            "timestamp_nanosecond",
            Arc::new(TimestampNanosecondArray::from(scaled(1_000_000_000))),
        ),
    ];

    for (label, column) in columns {
        let result = validate_one(column);
        assert_eq!(
            reversal_summary(&result.timestamp_reversals),
            [(3, 1_690_815_595_000, 2, 1_690_815_600_000)],
            "{label}"
        );
        assert_eq!(result.total_blocks, 4, "{label}");
        // A reversal is a warning.
        assert!(result.is_valid(), "{label}");
    }
}

#[test]
fn test_validate_reports_sub_second_timestamp_reversal() {
    use arrow::array::{
        ArrayRef, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use std::sync::Arc;

    // Canonical millisecond timestamps: .900 then .100 within the same second is a
    // reversal that whole-second comparison would miss.
    let millis = [
        1_690_815_600_000_i64,
        1_690_815_600_900,
        1_690_815_600_100,
        1_690_815_601_000,
    ];
    let scaled = |factor: i64| millis.iter().map(|ms| ms * factor).collect::<Vec<_>>();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "timestamp_millisecond_utc",
            Arc::new(TimestampMillisecondArray::from(scaled(1)).with_timezone("UTC")),
        ),
        (
            "timestamp_microsecond_utc",
            Arc::new(TimestampMicrosecondArray::from(scaled(1_000)).with_timezone("UTC")),
        ),
        (
            "timestamp_nanosecond",
            Arc::new(TimestampNanosecondArray::from(scaled(1_000_000))),
        ),
    ];
    for (label, column) in columns {
        let result = validate_one(column);
        assert_eq!(
            reversal_summary(&result.timestamp_reversals),
            [(3, 1_690_815_600_100, 2, 1_690_815_600_900)],
            "{label}"
        );
    }

    // Second-precision data with equal and increasing times stays clean, and its
    // values are compared (and reported) in milliseconds.
    let result = validate_one(Arc::new(
        TimestampSecondArray::from(vec![
            1_690_815_600,
            1_690_815_600,
            1_690_815_601,
            1_690_815_612,
        ])
        .with_timezone("UTC"),
    ));
    assert!(result.timestamp_reversals.is_empty());
    assert!(result.is_valid());

    assert_eq!(
        super::validate::format_epoch_millis(1_690_815_600_100),
        "2023-07-31 15:00:00.100"
    );
    assert_eq!(
        super::validate::format_epoch_millis(-1),
        "1969-12-31 23:59:59.999"
    );
}

#[test]
fn test_validate_compares_null_timestamps_against_last_known_timestamp() {
    use arrow::array::TimestampSecondArray;
    use std::sync::Arc;

    let result = validate_one(Arc::new(
        TimestampSecondArray::from(vec![
            None,
            Some(1_690_815_600),
            None,
            Some(1_690_815_590),
            Some(1_690_815_610),
        ])
        .with_timezone("UTC"),
    ));
    assert_eq!(
        reversal_summary(&result.timestamp_reversals),
        [(4, 1_690_815_590_000, 2, 1_690_815_600_000)]
    );
}

#[test]
fn test_validate_reports_timestamp_reversal_per_partition() {
    use arrow::array::TimestampSecondArray;
    use std::sync::Arc;

    let result = super::validate::validate_from_files(
        vec![
            validate_file(
                "date=2023-07-31",
                1,
                Arc::new(
                    TimestampSecondArray::from(vec![1_690_815_590, 1_690_815_580])
                        .with_timezone("UTC"),
                ),
            )
            .unwrap(),
            validate_file(
                "date=2023-08-01",
                3,
                Arc::new(
                    TimestampSecondArray::from(vec![1_690_900_000, 1_690_900_010])
                        .with_timezone("UTC"),
                ),
            )
            .unwrap(),
        ],
        &ValidateOptions::default(),
    );
    let reversals = result
        .partitions
        .iter()
        .map(|p| {
            (
                p.partition.as_str(),
                reversal_summary(&p.timestamp_reversals),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        reversals,
        [
            (
                "date=2023-07-31",
                vec![(2, 1_690_815_580_000, 1, 1_690_815_590_000)]
            ),
            ("date=2023-08-01", vec![]),
        ]
    );
}

#[test]
fn test_validate_rejects_unsupported_timestamp_types() {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use std::sync::Arc;

    for column in [
        Arc::new(StringArray::from(vec!["2023-07-31 14:59:50"])) as ArrayRef,
        // Epoch seconds in a plain Int64 are not a timestamp either.
        Arc::new(Int64Array::from(vec![1_690_815_590])),
    ] {
        let err = match validate_file("date=2023-07-31", 1, column) {
            Ok(_) => panic!("a non-timestamp column should be rejected, not read as 0"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("timestamp"), "{err}");
    }
}

#[test]
#[serial]
fn test_build_config_allows_independent_cursor_bucket_with_local_output() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "data");
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "http://localhost:9000",
        "--output",
        "./output",
        "--cursor",
        "s3://state/worker.parquet",
        "--aws-access-key-id",
        "test-key",
        "--aws-secret-access-key",
        "test-secret",
    ]);
    let config = build_config(&cli.common).unwrap();
    assert_eq!(config.output, PathBuf::from("./output"));
    assert_eq!(
        config.cursor_path.as_deref(),
        Some("s3://state/worker.parquet")
    );
}

#[test]
#[serial]
fn test_s3_bucket_env_rejects_conflicting_explicit_output() {
    let _bucket = EnvVarGuard::set("S3_BUCKET", "env-bucket");
    let cli = parse(&[
        "test-cli",
        "--endpoint",
        "http://localhost:9000",
        "--output",
        "s3://data/mainnet",
    ]);
    let error = build_config(&cli.common).unwrap_err();
    assert!(error
        .to_string()
        .contains("--s3-bucket / S3_BUCKET `env-bucket`"));
}

#[test]
fn test_resolve_s3_output_root_rejects_mismatched_buckets() {
    let error = resolve_s3_output_root(Some("s3://data/mainnet"), Some("other")).unwrap_err();
    assert!(error
        .to_string()
        .contains("S3 output bucket `data` disagrees"));
    assert_eq!(
        resolve_s3_output_root(Some("s3://data/mainnet"), Some("data")).unwrap(),
        "s3://data/mainnet"
    );
    assert_eq!(
        resolve_s3_output_root(Some("/tmp/local"), Some("other")).unwrap(),
        "/tmp/local"
    );
}

#[test]
fn test_resolve_s3_output_root_prefers_explicit_output() {
    let resolved = resolve_s3_output_root(Some("./output"), Some("bucket-name")).expect("resolve");
    assert_eq!(resolved, "./output");

    let resolved =
        resolve_s3_output_root(Some("s3://other-bucket/prefix"), None).expect("resolve s3");
    assert_eq!(resolved, "s3://other-bucket/prefix");
}

#[test]
fn test_resolve_s3_output_root_requires_explicit_output_with_bucket() {
    let message = resolve_s3_output_root(None, Some("bucket-name"))
        .expect_err("a bucket alone no longer selects the output")
        .to_string();
    assert!(message.contains("--output is required"), "{message}");
    assert!(message.contains("s3://bucket-name/<prefix>"), "{message}");
}

#[test]
fn test_resolve_s3_output_root_rejects_implicit_relative_output() {
    for output in ["output", ".", "a/b"] {
        let message = resolve_s3_output_root(Some(output), Some("bucket-name"))
            .expect_err("relative output with a bucket is ambiguous")
            .to_string();
        assert!(message.contains("relative path"), "{output}: {message}");
    }
    // Without a bucket a relative output is local, and explicit forms are kept.
    assert_eq!(
        resolve_s3_output_root(Some("output"), None).unwrap(),
        "output"
    );
    for output in ["./output", "../output", "/abs/output", "s3://bucket-name/p"] {
        assert_eq!(
            resolve_s3_output_root(Some(output), Some("bucket-name")).unwrap(),
            output
        );
    }
}

/// The default output `.` gets natural local suggestions (never `./.`); other
/// relative outputs keep their own name in both suggestions.
#[test]
fn test_resolve_s3_output_root_suggests_natural_local_paths() {
    let message = resolve_s3_output_root(Some("."), Some("bucket-name"))
        .expect_err("`.` with a bucket is ambiguous")
        .to_string();
    assert!(
        message.contains("output `.` is a relative path"),
        "{message}"
    );
    assert!(message.contains("s3://bucket-name/<prefix>"), "{message}");
    assert!(
        message.contains("--output \"$(pwd)\" for the current directory"),
        "{message}"
    );
    assert!(message.contains("such as ./output"), "{message}");
    assert!(!message.contains("./."), "{message}");

    let message = resolve_s3_output_root(Some("data/eth"), Some("bucket-name"))
        .expect_err("relative output with a bucket is ambiguous")
        .to_string();
    assert!(message.contains("s3://bucket-name/data/eth"), "{message}");
    assert!(
        message.contains("--output ./data/eth or an absolute path"),
        "{message}"
    );
}

#[test]
fn test_resolve_s3_output_root_requires_output() {
    let err = resolve_s3_output_root(None, None).expect_err("missing output should fail");
    assert!(err.to_string().contains("--output is required"));
}

#[test]
// Reads the process cwd, which the `CurrentDirGuard` tests change.
#[serial]
fn test_write_destinations_are_absolute_for_logs() {
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(display_destination("s3://b/p"), "s3://b/p");
    assert_eq!(
        display_destination("out/data"),
        cwd.join("out/data").to_string_lossy()
    );
    assert_eq!(
        display_cursor_destination("s3://b/p", "cursor.parquet"),
        "s3://b/p/cursor.parquet"
    );
    assert_eq!(
        display_cursor_destination("s3://b", "w/cursor.parquet"),
        "s3://b/w/cursor.parquet"
    );
    assert_eq!(
        display_cursor_destination("out", "cursor.parquet"),
        cwd.join("out/cursor.parquet").to_string_lossy()
    );
    assert_eq!(
        display_cursor_destination("out", "s3://c/cursor.parquet"),
        "s3://c/cursor.parquet"
    );
    assert_eq!(
        display_cursor_destination("s3://b/p", "/abs/cursor.parquet"),
        "/abs/cursor.parquet"
    );
}

/// Without a placeholder, `--output` is the dataset root byte for byte: no
/// `<chain_name>` directory is appended, locally or on S3.
#[test]
fn test_output_root_default_is_byte_identical_to_output() {
    for output in [
        ".",
        "output",
        "./output",
        "./output/",
        "../output",
        "/data/output",
        "/data/output/",
        "./out put/mainnet-v1",
        "s3://eth-v1-datasets",
        "s3://bucket/v1",
        "s3://bucket/v1/raw",
    ] {
        let root = resolve_output_root(output, "mainnet").unwrap();
        assert_eq!(root, output, "{output}");
        // The chain name is not needed by the template, so any nonempty
        // EndpointInfo name leaves the root unchanged.
        assert_eq!(resolve_output_root(output, "a/b c").unwrap(), output);
    }
}

/// `s3://bucket/` and `s3://bucket` are the same bucket root, and a trailing
/// `/` never changes an S3 prefix root. Local roots keep their spelling.
#[test]
fn test_output_root_normalizes_s3_trailing_slashes() {
    for (output, root) in [
        ("s3://eth-v1-datasets/", "s3://eth-v1-datasets"),
        ("s3://eth-v1-datasets//", "s3://eth-v1-datasets"),
        ("s3://bucket/v1/", "s3://bucket/v1"),
        ("s3://bucket/{chain}/", "s3://bucket/mainnet"),
        ("./output/", "./output/"),
    ] {
        assert_eq!(resolve_output_root(output, "mainnet").unwrap(), root);
    }
}

/// `{chain}` expands to the EndpointInfo chain name in any position of a local
/// path or an S3 key prefix, as many times as it appears.
#[test]
fn test_output_root_expands_the_chain_placeholder() {
    for (output, root) in [
        // Local: the whole path, prefix, middle, suffix and inside a segment.
        ("{chain}", "mainnet"),
        ("{chain}/raw", "mainnet/raw"),
        ("./output/{chain}", "./output/mainnet"),
        ("/data/{chain}/raw", "/data/mainnet/raw"),
        ("./output/{chain}-final", "./output/mainnet-final"),
        ("./{chain}/{chain}", "./mainnet/mainnet"),
        // S3: first key segment, middle, suffix and inside a segment.
        ("s3://datasets/{chain}", "s3://datasets/mainnet"),
        ("s3://datasets/{chain}/v1", "s3://datasets/mainnet/v1"),
        (
            "s3://datasets/v1/{chain}/raw",
            "s3://datasets/v1/mainnet/raw",
        ),
        ("s3://datasets/eth-{chain}", "s3://datasets/eth-mainnet"),
    ] {
        assert_eq!(
            resolve_output_root(output, "mainnet").unwrap(),
            root,
            "{output}"
        );
    }
    assert_eq!(
        resolve_output_root("s3://datasets/{chain}", "solana-mainnet-beta").unwrap(),
        "s3://datasets/solana-mainnet-beta"
    );
}

/// `{{` and `}}` are literal braces; an escaped `{{chain}}` is not a
/// placeholder.
#[test]
fn test_output_root_escapes_braces() {
    for (output, root) in [
        ("./output/{{chain}}", "./output/{chain}"),
        ("./output/{{{chain}}}", "./output/{mainnet}"),
        ("./a}}b{{c", "./a}b{c"),
        (
            "s3://bucket/{{chain}}/{chain}",
            "s3://bucket/{chain}/mainnet",
        ),
    ] {
        assert_eq!(
            resolve_output_root(output, "mainnet").unwrap(),
            root,
            "{output}"
        );
        validate_output_template(output).unwrap();
    }
}

/// Unknown variables, unterminated or unmatched braces, a placeholder or brace
/// in the S3 bucket name, a missing bucket and a chain name that is not one
/// safe path segment are errors. Template errors surface through
/// `resolve_s3_output_root`, before any endpoint request.
#[test]
fn test_output_root_template_errors() {
    for (output, expected) in [
        ("./output/{network}", "unknown --output variable {network}"),
        ("./output/{Chain}", "unknown --output variable {Chain}"),
        ("./output/{}", "unknown --output variable {}"),
        (
            "s3://bucket/{chain_name}",
            "unknown --output variable {chain_name}",
        ),
        ("./output/{chain", "unterminated --output variable"),
        ("s3://bucket/v1/{", "unterminated --output variable"),
        ("./output/chain}", "unmatched } in --output"),
        ("s3://bucket/}", "unmatched } in --output"),
        ("s3://{chain}", "S3 bucket name"),
        ("s3://{chain}/raw", "S3 bucket name"),
        ("s3://data-{chain}/raw", "S3 bucket name"),
        ("s3://{{data}}/raw", "S3 bucket name"),
    ] {
        let resolved = resolve_output_root(output, "mainnet")
            .unwrap_err()
            .to_string();
        assert!(resolved.contains(expected), "{output}: {resolved}");
        let early = resolve_s3_output_root(Some(output), None)
            .unwrap_err()
            .to_string();
        assert_eq!(early, resolved, "{output}");
        // An S3_BUCKET value never masks the template error.
        let with_bucket = resolve_s3_output_root(Some(output), Some("bucket"))
            .unwrap_err()
            .to_string();
        assert_eq!(with_bucket, resolved, "{output}");
    }
    let message = resolve_output_root("s3://{chain}/raw", "mainnet")
        .unwrap_err()
        .to_string();
    assert!(message.contains("s3://<bucket>/{chain}"), "{message}");

    for output in ["s3://", "s3:///raw", "s3:///{chain}"] {
        let error = resolve_output_root(output, "mainnet")
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing bucket name"), "{output}: {error}");
    }

    // EndpointInfo must name the chain, whether or not the template uses it.
    for output in ["./output", "./output/{chain}", "s3://bucket"] {
        for chain_name in ["", "  "] {
            let error = resolve_output_root(output, chain_name)
                .unwrap_err()
                .to_string();
            assert!(error.contains("nonempty chain_name"), "{output}: {error}");
        }
    }
    // {chain} only expands to one safe path segment.
    for chain_name in ["a/b", "a\\b", ".", "..", "s3:", "main net", "main\nnet"] {
        let error = resolve_output_root("./output/{chain}", chain_name)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("cannot expand {chain}"),
            "{chain_name:?}: {error}"
        );
    }
}

/// `resolve_s3_output_root` keeps the template for `resolve_output_root`: the
/// bucket is literal, so the S3_BUCKET check still applies before the endpoint
/// is contacted.
#[test]
fn test_resolve_s3_output_root_keeps_a_valid_output_template() {
    assert_eq!(
        resolve_s3_output_root(Some("s3://data/{chain}"), Some("data")).unwrap(),
        "s3://data/{chain}"
    );
    assert_eq!(
        resolve_s3_output_root(Some("./output/{chain}"), None).unwrap(),
        "./output/{chain}"
    );
    let error = resolve_s3_output_root(Some("s3://data/{chain}"), Some("other"))
        .unwrap_err()
        .to_string();
    assert!(error.contains("disagrees with --s3-bucket"), "{error}");
}

fn env_file_load(
    explicit: Option<&Path>,
    cwd: &Path,
    preset: &[&str],
) -> anyhow::Result<(Option<EnvFileLoad>, Vec<(String, String)>)> {
    let mut set = Vec::new();
    let loaded = load_env_file_with(
        explicit,
        cwd,
        |name| preset.contains(&name),
        |name, value| set.push((name.to_string(), value.to_string())),
    )?;
    Ok((loaded, set))
}

#[test]
fn env_file_in_a_parent_directory_is_never_loaded() {
    // #617: a worktree below a checkout must not inherit the checkout's .env.
    let checkout = tempfile::tempdir().unwrap();
    std::fs::write(
        checkout.path().join(".env"),
        "S3_BUCKET=production-bucket\nAWS_SECRET_ACCESS_KEY=secret-value\n",
    )
    .unwrap();
    let worktree = checkout.path().join("worktree/nested");
    std::fs::create_dir_all(&worktree).unwrap();
    let (loaded, set) = env_file_load(None, &worktree, &[]).unwrap();
    assert!(loaded.is_none());
    assert!(set.is_empty());

    // The same file is loaded from the current directory.
    let (loaded, set) = env_file_load(None, checkout.path(), &[]).unwrap();
    let loaded = loaded.unwrap();
    assert!(!loaded.explicit);
    assert_eq!(loaded.path, checkout.path().join(".env"));
    assert_eq!(loaded.supplied, ["S3_BUCKET", "AWS_SECRET_ACCESS_KEY"]);
    assert_eq!(set.len(), 2);
    let summary = loaded.summary();
    assert!(
        summary.contains("S3_BUCKET, AWS_SECRET_ACCESS_KEY"),
        "{summary}"
    );
    assert!(!summary.contains("secret-value"), "{summary}");
    assert!(!summary.contains("production-bucket"), "{summary}");
}

#[test]
fn explicit_env_file_replaces_the_current_directory_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".env"), "S3_BUCKET=cwd-bucket\n").unwrap();
    std::fs::write(
        dir.path().join("custom.env"),
        "OUTPUT=./data\nFIREPARQ_ENV_FILE=other.env\nLOG_LEVEL=debug\nOUTPUT=./second\n",
    )
    .unwrap();
    let (loaded, set) =
        env_file_load(Some(Path::new("custom.env")), dir.path(), &["LOG_LEVEL"]).unwrap();
    let loaded = loaded.unwrap();
    assert!(loaded.explicit);
    assert_eq!(loaded.path, dir.path().join("custom.env"));
    // First value wins, process variables win, and the selector key is ignored.
    assert_eq!(set, [("OUTPUT".to_string(), "./data".to_string())]);
    assert_eq!(loaded.supplied, ["OUTPUT"]);
    assert_eq!(loaded.ignored, ["FIREPARQ_ENV_FILE", "LOG_LEVEL"]);

    let missing = env_file_load(Some(Path::new("absent.env")), dir.path(), &[])
        .expect_err("an explicit env file must exist");
    assert!(missing.to_string().contains("absent.env"), "{missing}");
}

#[test]
fn env_file_parse_errors_never_echo_the_line() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join(".env"),
        "GOOD=1\nnot a valid line with secret-token\n",
    )
    .unwrap();
    let error = env_file_load(None, dir.path(), &[])
        .expect_err("a malformed env file must fail")
        .to_string();
    assert!(error.contains(".env"), "{error}");
    assert!(!error.contains("secret-token"), "{error}");
}

#[test]
fn explicit_env_file_argument_is_found_before_clap_parsing() {
    let parse = |args: &[&str]| explicit_env_file_arg(args.iter().copied());
    assert_eq!(parse(&["fireparq", "build"]).unwrap(), None);
    assert_eq!(
        parse(&["fireparq", "--env-file", "a.env", "build"]).unwrap(),
        Some(PathBuf::from("a.env"))
    );
    assert_eq!(
        parse(&["fireparq", "build", "--env-file=b.env"]).unwrap(),
        Some(PathBuf::from("b.env"))
    );
    assert_eq!(
        parse(&["fireparq", "inspect", "--", "--env-file=c.env"]).unwrap(),
        None
    );
    assert!(parse(&["fireparq", "--env-file"]).is_err());
    assert!(parse(&["fireparq", "--env-file="]).is_err());
}

/// Every environment variable `fireparq derive core` reads, which are those
/// of `fireparq derive protocols`.
const DERIVE_CORE_ENV: [&str; 15] = [
    "DERIVE_SOURCE",
    "DERIVE_OUTPUT",
    "DERIVE_TABLES",
    "DERIVE_BALANCES_ENDPOINT",
    "DERIVE_MAX_SECONDS",
    "DERIVE_MAX_DATES",
    "DERIVE_CONCURRENCY",
    "DERIVE_COMMIT_CONCURRENCY",
    "DERIVE_FILE_ROWS",
    "DERIVE_ADOPT_SOURCE",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_ENDPOINT_URL_S3",
];

/// `derive core` with none of its variables in the environment.
fn without_derive_env() -> Vec<EnvVarGuard> {
    DERIVE_CORE_ENV
        .into_iter()
        .map(EnvVarGuard::remove)
        .collect()
}

fn derive_core(args: &[&str]) -> Result<derive::JobArgs, clap::Error> {
    let arguments = ["test-cli", "derive", "core"];
    let arguments: Vec<&str> = arguments.iter().chain(args).copied().collect();
    match try_parse(&arguments)?.command {
        Some(Commands::Derive(derive::DeriveArgs {
            job: derive::DeriveJob::Core(core),
        })) => Ok(core),
        other => panic!("expected derive core, got {other:?}"),
    }
}

#[test]
#[serial]
fn protocols_commit_concurrency_reads_env_and_flag() {
    let _env = without_derive_env();
    let parse_protocols = |args: &[&str]| {
        let mut arguments = vec!["test-cli", "derive", "protocols"];
        arguments.extend_from_slice(args);
        let Some(Commands::Derive(args)) = try_parse(&arguments).unwrap().command else {
            panic!("expected derive")
        };
        args.job.args().commit_concurrency
    };
    assert_eq!(parse_protocols(&[]), 1);
    let _set = EnvVarGuard::set("DERIVE_COMMIT_CONCURRENCY", "4");
    assert_eq!(parse_protocols(&[]), 4);
    assert_eq!(parse_protocols(&["--commit-concurrency", "2"]), 2);
}

#[test]
#[serial]
fn derive_core_defaults_are_unset_roots_and_the_documented_numbers() {
    let _env = without_derive_env();
    let core = derive_core(&[]).unwrap();
    assert_eq!((core.source, core.output, core.tables), (None, None, None));
    assert_eq!(core.max_seconds, 600);
    assert_eq!(core.max_dates, None);
    assert_eq!(core.concurrency, 2);
    assert_eq!(core.file_rows, 4_000_000);
    assert!(!core.adopt_source);
    let aws = AwsConfig::from(&core.aws);
    assert_eq!(
        (
            aws.aws_access_key_id,
            aws.aws_secret_access_key,
            aws.aws_session_token,
            aws.aws_region,
            aws.aws_endpoint_url
        ),
        (None, None, None, None, None)
    );
}

#[test]
fn derive_core_declares_exactly_its_environment_names_and_hides_their_values() {
    let command = TestCli::command();
    for job in ["core", "daily", "protocols"] {
        let job = command
            .find_subcommand("derive")
            .and_then(|derive| derive.find_subcommand(job))
            .unwrap_or_else(|| panic!("derive {job}"));
        let mut declared: Vec<String> = job
            .get_arguments()
            .filter_map(|arg| {
                let name = arg.get_env()?.to_string_lossy().into_owned();
                assert!(arg.is_hide_env_values_set(), "{name} would show its value");
                Some(name)
            })
            .collect();
        declared.sort();
        let mut expected = DERIVE_CORE_ENV.map(str::to_owned).to_vec();
        expected.sort();
        assert_eq!(declared, expected);
    }
    // Every option of the job follows the job: `derive` itself has none.
    let derive = command.find_subcommand("derive").unwrap();
    assert!(derive.get_arguments().all(|arg| arg.get_env().is_none()));
    assert!(derive
        .get_arguments()
        .all(|arg| arg.get_long().is_none_or(|long| long == "help")));
}

/// `derive core --help` says which region the job uses without one; the
/// shared AWS arguments of every other command keep their own text.
#[test]
fn derive_core_states_its_region_default_and_no_other_command_changes() {
    fn regions(command: &clap::Command, path: &str, found: &mut Vec<(String, String)>) {
        for arg in command.get_arguments() {
            if arg.get_id() == "aws_region" {
                let help = arg.get_help().map(ToString::to_string).unwrap_or_default();
                found.push((path.to_owned(), help));
            }
        }
        for subcommand in command.get_subcommands() {
            let path = format!("{path} {}", subcommand.get_name());
            regions(subcommand, &path, found);
        }
    }
    let mut found = Vec::new();
    regions(&TestCli::command(), "test-cli", &mut found);
    assert!(found.len() > 2, "{found:?}");
    let jobs = [
        "test-cli derive core",
        "test-cli derive daily",
        "test-cli derive protocols",
    ];
    for (path, help) in &found {
        if jobs.contains(&path.as_str()) {
            assert_eq!(help, derive::AWS_REGION_HELP);
        } else {
            assert_eq!(help, "AWS region (for S3 access)", "{path}");
        }
    }
    for job in jobs {
        assert!(found.iter().any(|(path, _)| path == job), "{job}");
    }
    assert_eq!(
        derive::AWS_REGION_HELP,
        "AWS region of both roots (default: us-east-1)"
    );
    // The value stays hidden, as every credential's is.
    let core = TestCli::command();
    let core = core
        .find_subcommand("derive")
        .and_then(|derive| derive.find_subcommand("core"))
        .unwrap();
    let region = core
        .get_arguments()
        .find(|arg| arg.get_id() == "aws_region")
        .unwrap();
    assert!(region.is_hide_env_values_set());
    assert_eq!(region.get_help_heading(), Some("AWS / S3"));
}

#[test]
#[serial]
fn solana_snapshots_require_a_tier_and_preserve_all_raw_sources() {
    let _env = without_derive_env();
    for tier in ["core", "protocols"] {
        let cli = try_parse(&[
            "test-cli",
            "derive",
            "solana",
            tier,
            "--source",
            "/raw",
            "--additional-source",
            "/first",
            "--additional-source",
            "/second",
            "--source-list",
            "/windows.txt",
            "--output",
            "/snapshot",
        ])
        .unwrap();
        let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
            panic!("expected derive");
        };
        assert_eq!(job.name(), "solana");
        assert_eq!(job.args().source.as_deref(), Some("/raw"));
        assert_eq!(job.args().output.as_deref(), Some("/snapshot"));
        let derive::DeriveJob::Solana {
            tier: parsed,
            incremental,
            additional_source,
            source_list,
            ..
        } = job
        else {
            panic!("expected solana");
        };
        assert!(matches!(
            (tier, parsed),
            ("core", derive::SolanaTier::Core) | ("protocols", derive::SolanaTier::Protocols)
        ));
        assert!(!incremental);
        assert_eq!(additional_source, ["/first", "/second"]);
        assert_eq!(source_list.unwrap(), std::path::Path::new("/windows.txt"));
    }
    assert!(try_parse(&["test-cli", "derive", "solana"]).is_err());
    assert!(try_parse(&["test-cli", "derive", "solana", "daily"]).is_err());
}

#[test]
#[serial]
fn solana_incremental_parses_a_positive_produced_block_limit() {
    let _env = without_derive_env();
    let parse = |limit| {
        try_parse(&[
            "test-cli",
            "derive",
            "solana",
            "protocols",
            "--incremental",
            "--source",
            "s3://raw",
            "--output",
            "s3://protocols",
            "--pool-index",
            "/index",
            "--max-blocks",
            limit,
        ])
    };
    assert!(parse("0").is_err());
    let Some(Commands::Derive(derive::DeriveArgs {
        job:
            derive::DeriveJob::Solana {
                incremental,
                max_blocks,
                pool_index,
                ..
            },
    })) = parse("128").unwrap().command
    else {
        panic!("expected derive solana");
    };
    assert!(incremental);
    assert_eq!(max_blocks.unwrap().get(), 128);
    assert_eq!(pool_index.unwrap(), std::path::Path::new("/index"));
}

/// Daily and protocols accept the same CLI options as the Core job.
#[test]
#[serial]
fn daily_and_protocols_share_the_options_of_derive_core() {
    let _env = without_derive_env();
    let command = TestCli::command();
    let derive = command.find_subcommand("derive").expect("derive");
    let jobs: Vec<&str> = derive
        .get_subcommands()
        .map(clap::Command::get_name)
        .collect();
    assert_eq!(
        jobs,
        ["solana", "core", "daily", "protocols", "lending", "swaps"]
    );
    let options = |job: &str| -> Vec<(String, Option<String>)> {
        derive
            .find_subcommand(job)
            .unwrap()
            .get_arguments()
            .map(|arg| {
                (
                    arg.get_id().to_string(),
                    arg.get_help().map(ToString::to_string),
                )
            })
            .collect()
    };
    assert_eq!(options("protocols"), options("core"));
    assert_eq!(options("daily"), options("core"));
    let about = derive
        .find_subcommand("protocols")
        .and_then(clap::Command::get_about)
        .map(ToString::to_string)
        .unwrap_or_default();
    assert_eq!(
        about,
        "The EVM protocols tables, one per DEX event, from an \
         EVM lake"
    );

    let _source = EnvVarGuard::set("DERIVE_SOURCE", "s3://eth-v1-datasets");
    let _dates = EnvVarGuard::set("DERIVE_MAX_DATES", "30");
    let cli = try_parse(&[
        "test-cli",
        "derive",
        "protocols",
        "--output",
        "s3://eth-protocols-v1-datasets",
        "--tables",
        "uniswap_v3_pool_evt_swap, uniswap_v2_pair_evt_swap",
        "--max-seconds",
        "0",
    ])
    .unwrap();
    let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
        panic!("expected derive");
    };
    assert_eq!(job.name(), "protocols");
    assert!(matches!(job, derive::DeriveJob::Protocols(_)));
    let args = job.args();
    assert_eq!(args.source.as_deref(), Some("s3://eth-v1-datasets"));
    assert_eq!(
        args.output.as_deref(),
        Some("s3://eth-protocols-v1-datasets")
    );
    assert_eq!(
        args.tables,
        Some(derive::TableList(vec![
            "uniswap_v3_pool_evt_swap".into(),
            "uniswap_v2_pair_evt_swap".into()
        ]))
    );
    assert_eq!(args.max_seconds, 0);
    assert_eq!(args.max_dates, Some(derive::DateCap(Some(30))));
    assert_eq!((args.concurrency, args.file_rows), (2, 4_000_000));

    let cli = try_parse(&[
        "test-cli",
        "derive",
        "daily",
        "--tables",
        "native_balances_daily",
    ])
    .unwrap();
    let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
        panic!("expected derive");
    };
    assert_eq!(job.name(), "daily");
    assert!(matches!(job, derive::DeriveJob::Daily(_)));
    assert_eq!(job.args().source.as_deref(), Some("s3://eth-v1-datasets"));
    assert_eq!(job.args().max_dates, Some(derive::DateCap(Some(30))));
    assert_eq!(
        job.args().tables,
        Some(derive::TableList(vec!["native_balances_daily".into()]))
    );
    // And `core` is the job it was.
    let cli = try_parse(&["test-cli", "derive", "core"]).unwrap();
    let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
        panic!("expected derive");
    };
    assert_eq!(job.name(), "core");
    assert!(matches!(job, derive::DeriveJob::Core(_)));
    // A job is required: `derive` alone derives nothing.
    assert!(try_parse(&["test-cli", "derive"]).is_err());
    assert!(try_parse(&["test-cli", "derive", "decoded"]).is_err());
}

#[test]
#[serial]
fn derive_core_reads_every_setting_from_its_variable_and_a_flag_overrides_it() {
    let _env = without_derive_env();
    let _set: Vec<EnvVarGuard> = [
        ("DERIVE_SOURCE", "s3://eth-v1-datasets"),
        ("DERIVE_OUTPUT", "s3://eth-core-v1-datasets/"),
        ("DERIVE_TABLES", "native_transfers, erc20_transfers"),
        ("DERIVE_MAX_SECONDS", "0"),
        ("DERIVE_MAX_DATES", "30"),
        ("DERIVE_CONCURRENCY", "4"),
        ("DERIVE_FILE_ROWS", "1000"),
        ("DERIVE_ADOPT_SOURCE", "true"),
        ("AWS_ACCESS_KEY_ID", "synthetic-env-key"),
        ("AWS_SECRET_ACCESS_KEY", "synthetic-env-secret"),
        ("AWS_SESSION_TOKEN", "synthetic-env-token"),
        ("AWS_REGION", "synthetic-env-region"),
        ("AWS_ENDPOINT_URL_S3", "https://ordinary.example"),
    ]
    .into_iter()
    .map(|(name, value)| EnvVarGuard::set(name, value))
    .collect();
    let core = derive_core(&[]).unwrap();
    assert_eq!(core.source.as_deref(), Some("s3://eth-v1-datasets"));
    assert_eq!(core.output.as_deref(), Some("s3://eth-core-v1-datasets/"));
    assert_eq!(
        core.tables,
        Some(derive::TableList(vec![
            "native_transfers".into(),
            "erc20_transfers".into()
        ]))
    );
    assert_eq!(core.max_seconds, 0);
    assert_eq!(core.max_dates, Some(derive::DateCap(Some(30))));
    assert_eq!(core.concurrency, 4);
    assert_eq!(core.file_rows, 1000);
    assert!(core.adopt_source);
    let aws = AwsConfig::from(&core.aws);
    assert_eq!(aws.aws_access_key_id.as_deref(), Some("synthetic-env-key"));
    assert_eq!(
        aws.aws_secret_access_key.as_deref(),
        Some("synthetic-env-secret")
    );
    assert_eq!(
        aws.aws_session_token.as_deref(),
        Some("synthetic-env-token")
    );
    assert_eq!(aws.aws_region.as_deref(), Some("synthetic-env-region"));
    assert_eq!(
        aws.aws_endpoint_url.as_deref(),
        Some("https://ordinary.example")
    );

    let core = derive_core(&[
        "--source",
        "/lake/mainnet",
        "--output",
        "/lake/mainnet-core",
        "--tables",
        "erc20_transfers",
        "--max-seconds",
        "86400",
        "--max-dates",
        "0",
        "--concurrency",
        "1",
        "--file-rows",
        "2000000",
        "--aws-endpoint-url",
        "https://explicit.example",
    ])
    .unwrap();
    assert_eq!(core.source.as_deref(), Some("/lake/mainnet"));
    assert_eq!(core.output.as_deref(), Some("/lake/mainnet-core"));
    assert_eq!(
        core.tables,
        Some(derive::TableList(vec!["erc20_transfers".into()]))
    );
    assert_eq!(core.max_seconds, 86_400);
    assert_eq!(core.max_dates, Some(derive::DateCap(Some(0))));
    assert_eq!(core.concurrency, 1);
    assert_eq!(core.file_rows, 2_000_000);
    assert_eq!(
        core.aws.aws_endpoint_url.as_deref(),
        Some("https://explicit.example")
    );
    // A switch has no value on the command line; the variable alone set it.
    assert!(core.adopt_source);
    for off in ["false", "0", "no", "off"] {
        let _off = EnvVarGuard::set("DERIVE_ADOPT_SOURCE", off);
        assert!(!derive_core(&[]).unwrap().adopt_source, "{off}");
        assert!(derive_core(&["--adopt-source"]).unwrap().adopt_source);
    }
}

/// An empty variable of a ConfigMap is unset: a number is its default, a
/// list is no list, a switch is off, and a root or a key is passed through
/// empty for the job to treat as missing.
#[test]
#[serial]
fn derive_core_empty_values_are_unset() {
    let _env = without_derive_env();
    let _empty: Vec<EnvVarGuard> = DERIVE_CORE_ENV
        .into_iter()
        .map(|name| EnvVarGuard::set(name, ""))
        .collect();
    let core = derive_core(&[]).unwrap();
    assert_eq!(core.source.as_deref(), Some(""));
    assert_eq!(core.output.as_deref(), Some(""));
    assert_eq!(core.tables, Some(derive::TableList(Vec::new())));
    assert_eq!(core.max_seconds, 600);
    assert_eq!(core.max_dates, Some(derive::DateCap(None)));
    assert_eq!(core.concurrency, 2);
    assert_eq!(core.file_rows, 4_000_000);
    assert!(!core.adopt_source);
    assert_eq!(core.aws.aws_access_key_id.as_deref(), Some(""));
    // The same on the command line.
    let _env = without_derive_env();
    let core = derive_core(&[
        "--tables",
        "",
        "--max-seconds",
        "",
        "--max-dates",
        " ",
        "--concurrency",
        "",
        "--file-rows",
        "",
    ])
    .unwrap();
    assert_eq!(core.tables, Some(derive::TableList(Vec::new())));
    assert_eq!(
        (core.max_seconds, core.max_dates),
        (600, Some(derive::DateCap(None)))
    );
    assert_eq!((core.concurrency, core.file_rows), (2, 4_000_000));
}

#[test]
#[serial]
fn derive_core_debug_never_shows_a_credential() {
    let _env = without_derive_env();
    let _key = EnvVarGuard::set("AWS_ACCESS_KEY_ID", "synthetic-env-key");
    let _secret = EnvVarGuard::set("AWS_SECRET_ACCESS_KEY", "synthetic-env-secret");
    let cli = try_parse(&[
        "test-cli",
        "derive",
        "core",
        "--source",
        "s3://eth-v1-datasets",
        "--output",
        "s3://eth-core-v1-datasets",
        "--aws-session-token",
        "synthetic-cli-token",
        "--aws-endpoint-url",
        "https://user:synthetic-password@rgw.example",
    ])
    .unwrap();
    let command = cli.command.expect("derive");
    // `Commands` is what a panic or a log line would print.
    let debug = format!("{command:?} {command:#?}");
    assert!(debug.contains("s3://eth-core-v1-datasets"), "{debug}");
    assert!(debug.contains("max_seconds: 600"), "{debug}");
    for secret in [
        "synthetic-env-key",
        "synthetic-env-secret",
        "synthetic-cli-token",
        "synthetic-password",
    ] {
        assert!(!debug.contains(secret), "{debug}");
    }
    let Commands::Derive(derive::DeriveArgs {
        job: derive::DeriveJob::Core(core),
    }) = command
    else {
        panic!("expected derive core");
    };
    // The values are there; only `Debug` leaves them out.
    assert_eq!(
        core.aws.aws_access_key_id.as_deref(),
        Some("synthetic-env-key")
    );
    assert_eq!(
        core.aws.aws_session_token.as_deref(),
        Some("synthetic-cli-token")
    );
    let help = [
        try_parse(&["test-cli", "derive", "--help"]),
        try_parse(&["test-cli", "derive", "core", "--help"]),
    ]
    .map(|help| help.expect_err("help").to_string())
    .join("\n");
    assert!(help.contains("DERIVE_SOURCE"), "{help}");
    for secret in ["synthetic-env-key", "synthetic-env-secret"] {
        assert!(!help.contains(secret), "{help}");
    }
}

#[test]
#[serial]
fn derive_core_usage_errors_are_claps() {
    use clap::error::ErrorKind;
    let _env = without_derive_env();
    for (arguments, kind) in [
        // A job is required, and every option follows it.
        (
            &["test-cli", "derive"][..],
            ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
        ),
        (
            &["test-cli", "derive", "decoded"],
            ErrorKind::InvalidSubcommand,
        ),
        (
            &["test-cli", "derive", "--source", "/lake", "core"],
            ErrorKind::UnknownArgument,
        ),
        (
            &["test-cli", "derive", "core", "--max-seconds=-1"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--max-seconds", "soon"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--max-dates", "all"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--concurrency=-2"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--concurrency", "two"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--file-rows", "4e6"],
            ErrorKind::ValueValidation,
        ),
        (
            &["test-cli", "derive", "core", "--tables", " , "],
            ErrorKind::ValueValidation,
        ),
        // No shorthand of the read-only commands.
        (
            &["test-cli", "derive", "core", "--s3-bucket", "lake"],
            ErrorKind::UnknownArgument,
        ),
    ] {
        let error = try_parse(arguments)
            .err()
            .unwrap_or_else(|| panic!("{arguments:?} should be refused"));
        assert_eq!(error.kind(), kind, "{arguments:?}: {error}");
        // Exit status 2, as the help says, with clap's message on stderr.
        assert_eq!(error.exit_code(), 2, "{arguments:?}");
        assert!(error.use_stderr(), "{arguments:?}");
    }
    // Zero is a number: the job refuses it with a `config_error` line.
    let core = derive_core(&["--concurrency", "0", "--file-rows", "0"]).unwrap();
    assert_eq!((core.concurrency, core.file_rows), (0, 0));
    // A switch that accepts a recreated source is not turned on by a typo.
    let _typo = EnvVarGuard::set("DERIVE_ADOPT_SOURCE", "ture");
    let error = derive_core(&[]).expect_err("a typo is not a switch");
    assert_eq!(error.kind(), ErrorKind::ValueValidation, "{error}");
}

#[test]
fn lending_requires_a_qualification_and_has_no_stream_or_table_menu() {
    assert!(try_parse(&["test-cli", "derive", "lending"]).is_err());
    let cli = try_parse(&[
        "test-cli",
        "derive",
        "lending",
        "--qualification",
        "one.json",
    ])
    .unwrap();
    let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
        panic!()
    };
    assert_eq!(job.name(), "lending");
    let help = try_parse(&["test-cli", "derive", "lending", "--help"])
        .unwrap_err()
        .to_string();
    assert!(help.contains("--qualification"));
    assert!(!help.contains("--balances-endpoint") && !help.contains("--tables"));
}

#[test]
fn swaps_requires_a_day_and_a_manifest_and_hides_unrelated_options() {
    for flag in [["--factories", "one.json"], ["--date", "2026-09-21"]] {
        assert!(try_parse(&["test-cli", "derive", "swaps", flag[0], flag[1]]).is_err());
    }
    let cli = try_parse(&[
        "test-cli",
        "derive",
        "swaps",
        "--factories",
        "one.json",
        "--date",
        "2026-09-21",
    ])
    .unwrap();
    let Some(Commands::Derive(derive::DeriveArgs { job })) = cli.command else {
        panic!()
    };
    assert_eq!(job.name(), "swaps");
    let help = try_parse(&["test-cli", "derive", "swaps", "--help"])
        .unwrap_err()
        .to_string();
    assert!(help.contains("--factories") && help.contains("--date"));
    assert!(help.contains("pools") && help.contains("release"));
    assert!(!help.contains("--balances-endpoint") && !help.contains("--tables"));
}
