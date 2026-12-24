//! Parsing and help of the `fireparq` command line.

use super::*;

#[test]
fn test_build_subcommand_rejects_zero_stop_block_and_has_no_partition_mode() {
    let error = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--stop-block",
        "0",
    ])
    .expect_err("zero should be rejected");
    assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    assert!(error.to_string().contains("--stop-block"), "{error}");
    // Every table is written as <table>/date=YYYY-MM-DD/ (#652).
    for (flag, value) in [("--partition", "date"), ("--block-range-size", "100")] {
        let error = Cli::try_parse_from(["fireparq", "build", "--network", "mainnet", flag, value])
            .expect_err("output partition flags are removed");
        assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
    }
}

#[test]
fn test_env_example_matches_cli_environment_variables() {
    use std::collections::BTreeSet;
    fn collect(command: &clap::Command, names: &mut BTreeSet<String>) {
        for arg in command.get_arguments() {
            if let Some(env) = arg.get_env() {
                names.insert(env.to_string_lossy().into_owned());
            }
        }
        for subcommand in command.get_subcommands() {
            collect(subcommand, names);
        }
    }
    let mut cli_names = BTreeSet::new();
    collect(&Cli::command(), &mut cli_names);
    assert!(cli_names.contains("FLUSH_MEMORY_BYTES"));

    let example = include_str!("../../../../.env.example");
    let listed: BTreeSet<String> = example
        .lines()
        .filter_map(|line| {
            let (name, _) = line.trim_start_matches('#').trim().split_once('=')?;
            (!name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'))
            .then(|| name.to_string())
        })
        .collect();
    let missing: Vec<_> = cli_names.difference(&listed).collect();
    assert!(
        missing.is_empty(),
        ".env.example is missing CLI variables: {missing:?}"
    );

    let credentials: BTreeSet<&str> = firehose_parquet::auth::PINAX_API_KEY_ENV_VARS
        .iter()
        .chain(firehose_parquet::auth::PINAX_API_TOKEN_ENV_VARS)
        .copied()
        .collect();
    for name in &credentials {
        assert!(listed.contains(*name), ".env.example is missing {name}");
    }
    let unknown: Vec<_> = listed
        .iter()
        .filter(|name| {
            !cli_names.contains(*name)
                && !credentials.contains(name.as_str())
                && !name.starts_with("FIREHOSE_ENDPOINT_")
        })
        .collect();
    assert!(
        unknown.is_empty(),
        ".env.example lists variables the CLI does not read: {unknown:?}"
    );
    assert!(!example.contains("FLUSH_BYTES=134217728"));
    assert!(example.contains(&format!(
        "FLUSH_BYTES={}",
        firehose_parquet::config::DEFAULT_FLUSH_BYTES
    )));
    assert!(example.contains(&format!(
        "FLUSH_MEMORY_BYTES={}",
        firehose_parquet::config::DEFAULT_FLUSH_MEMORY_BYTES
    )));
    assert!(example.contains(&format!(
        "GRPC_WINDOW_BYTES={}",
        firehose_parquet::config::DEFAULT_GRPC_WINDOW_BYTES
    )));
    assert!(example.contains(&format!(
        "GRPC_MAX_MESSAGE_BYTES={}",
        firehose_parquet::config::DEFAULT_GRPC_MAX_MESSAGE_BYTES
    )));
}

#[test]
fn test_cli_name_is_fireparq() {
    let cmd = Cli::command();
    assert_eq!(cmd.get_name(), "fireparq");
}

#[test]
fn test_cli_long_help_mentions_build_subcommand() {
    let mut cmd = Cli::command();
    let help = cmd.render_long_help().to_string();
    assert!(help.contains("fireparq build"));
    assert!(help.contains("fireparq"));
}

fn subcommand_help(name: &str) -> String {
    let cmd = Cli::command();
    let subcommand = cmd
        .get_subcommands()
        .find(|sc| sc.get_name() == name)
        .unwrap_or_else(|| panic!("subcommand `{name}` should exist"));
    subcommand.clone().render_long_help().to_string()
}

fn command_help(args: &[&str]) -> String {
    let err = Cli::try_parse_from(args).expect_err("`--help` should short-circuit parsing");
    assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);
    err.to_string()
}

/// `build` resumes from `.fireparq-ingest/` authority, not from the optional
/// `cursor.parquet` mirror, and never probes missing blocks.
#[test]
fn test_root_and_build_help_describe_authoritative_resume() {
    let root = Cli::command().render_long_help().to_string();
    let build = command_help(&["fireparq", "build", "--help"]);
    for help in [&root, &build] {
        assert!(help.contains(".fireparq-ingest/"), "{help}");
        assert!(help.contains("--cursor none"), "{help}");
        assert!(!help.contains("Resume from cursor"), "{help}");
        assert!(!help.contains("probe retries"), "{help}");
    }
}

#[test]
fn test_build_subcommand_parses_network_flag() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--start-block",
        "100",
        "--stop-block",
        "200",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert_eq!(build_args.network.as_deref(), Some("mainnet"));
        assert_eq!(build_args.common.start_block, Some(100));
        assert_eq!(build_args.common.stop_block, Some(200));
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_global_verbose_flag_parses_after_build_subcommand() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--verbose",
    ]);

    assert!(cli.global.verbose);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert_eq!(build_args.network.as_deref(), Some("mainnet"));
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_help_mentions_shared_verbose_flag() {
    let help = command_help(&["fireparq", "build", "--help"]);
    assert!(help.contains("--verbose"));
    assert!(help.contains("verbose operational logs"));
}

#[test]
fn test_build_subcommand_parses_extended_and_block_type() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--block-type",
        "evm",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert!(!build_args.without_extended);
        assert!(!build_args.without_votes);
        assert_eq!(build_args.block_type, "evm");
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_subcommand_accepts_disable_feature_flags() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--without-extended",
        "--without-votes",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert!(build_args.without_extended);
        assert!(build_args.without_votes);
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn build_rejects_removed_raw_evm_selectors() {
    for flag in [
        "--evm-raw-v2",
        "--with-gas-changes",
        "--with-account-creations",
        "--with-system-nonce-changes",
        "--with-keccak-preimages",
    ] {
        let err =
            Cli::try_parse_from(["fireparq", "build", "--network", "mainnet", flag]).unwrap_err();
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::UnknownArgument,
            "{flag}"
        );
    }
}

#[test]
fn raw_v2_infers_only_the_four_bare_evm_aliases_when_family_is_unknown() {
    let info = |name: &str, aliases: &[&str]| {
        Some(EndpointInfo {
            chain_name: name.to_owned(),
            chain_name_aliases: aliases.iter().map(|a| a.to_string()).collect(),
            first_streamable_block_num: 0,
            first_streamable_block_id: String::new(),
            block_id_encoding: 1,
            block_features: vec![],
        })
    };
    for label in ["eth", "base", "bsc", "unichain"] {
        for endpoint in [info(label, &[]), info("custom", &[label])] {
            assert_eq!(inferred_build_family(&endpoint), Some(ChainKind::Evm));
        }
    }
    assert_eq!(inferred_build_family(&info("base-other", &[])), None);
    assert_eq!(
        inferred_build_family(&info("base", &["solana"])),
        Some(ChainKind::Solana)
    );
}

#[test]
fn explicit_evm_checks_the_endpoint_even_before_opening_a_backfill() {
    validate_evm_endpoint(Some(ChainKind::Evm), None).unwrap();
    for kind in ChainKind::ALL {
        assert_eq!(
            validate_evm_endpoint(Some(ChainKind::Evm), Some(kind)).is_ok(),
            kind == ChainKind::Evm
        );
        validate_evm_endpoint(None, Some(kind)).unwrap();
    }
}

#[test]
fn only_evm_forbids_reduced_detail_or_filtering_failures() {
    for conflict in ["--without-extended", "--exclude-failed-transactions"] {
        let Some(Commands::Build(build)) =
            Cli::parse_from(["fireparq", "build", "--network", "mainnet", conflict]).command
        else {
            panic!("expected Commands::Build");
        };
        validate_evm_build(&build, None).unwrap();
        for kind in ChainKind::ALL {
            let result = validate_evm_build(&build, Some(kind));
            if kind == ChainKind::Evm {
                let err = result.unwrap_err();
                assert!(err.to_string().contains(conflict), "{err}");
            } else {
                result.unwrap();
            }
        }
    }
}

#[test]
fn solana_reader_cli_defaults_limits_and_environment() {
    let Some(Commands::Build(defaults)) = Cli::parse_from(["fireparq", "build"]).command else {
        panic!("expected build");
    };
    assert_eq!(defaults.solana_readers, 1);
    assert_eq!(defaults.solana_reader_slots, 512);
    validate_solana_reader_request(&defaults, Some(ChainKind::Evm), false).unwrap();
    validate_solana_reader_endpoint(&defaults, &None).unwrap();

    let command = Cli::command();
    let build = command.find_subcommand("build").unwrap();
    for (flag, env, max) in [
        ("solana-readers", "SOLANA_READERS", 16),
        ("solana-reader-slots", "SOLANA_READER_SLOTS", 65_536),
    ] {
        let arg = build
            .get_arguments()
            .find(|arg| arg.get_long() == Some(flag))
            .unwrap();
        assert_eq!(arg.get_env().unwrap(), std::ffi::OsStr::new(env));
        for n in [0, 1, max, max + 1] {
            let option = format!("--{flag}={n}");
            assert_eq!(
                Cli::try_parse_from(["fireparq", "build", &option]).is_ok(),
                (1..=max).contains(&n),
                "{option}"
            );
        }
    }
}

#[test]
fn multiple_solana_readers_require_a_bounded_finalized_build_on_mainnet() {
    let Some(Commands::Build(build)) = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--solana-readers",
        "2",
        "--solana-reader-slots",
        "16",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--without-votes",
        "--include-failed-transactions",
    ])
    .command
    else {
        panic!("expected build");
    };
    assert_eq!((build.solana_readers, build.solana_reader_slots), (2, 16));
    validate_solana_reader_request(&build, None, true).unwrap();
    validate_solana_reader_request(&build, Some(ChainKind::Solana), true).unwrap();
    assert!(validate_solana_reader_request(&build, Some(ChainKind::Evm), true).is_err());
    assert!(validate_solana_reader_request(&build, None, false).is_err());
    let endpoint = endpoint_info_named("solana-mainnet-beta");
    validate_solana_reader_endpoint(&build, &endpoint).unwrap();
    let mut other = endpoint_info_named("solana-devnet");
    other
        .as_mut()
        .unwrap()
        .chain_name_aliases
        .push("solana-mainnet-beta".into());
    assert!(validate_solana_reader_endpoint(&build, &other).is_err());
    assert!(validate_solana_reader_endpoint(&build, &None).is_err());

    let reject = |change: fn(&mut BuildArgs)| {
        let mut args = build.clone();
        change(&mut args);
        assert!(validate_solana_reader_request(&args, None, true).is_err());
    };
    reject(|args| args.common.start_block = None);
    reject(|args| args.common.stop_block = None);
    reject(|args| args.common.stop_block = Some(100));
    reject(|args| args.common.stop_block = Some(u64::MAX));
    reject(|args| args.common.final_blocks_only = false);
    reject(|args| args.common.dry_run = true);
    reject(|args| args.cursor_override = true);
    reject(|args| {
        args.network = Some("mainnet".into());
        args.common.endpoint = None;
    });
}

#[test]
fn test_build_subcommand_parses_with_votes_for_solana() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "100",
        "--stop-block",
        "200",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert!(!build_args.without_votes);
        assert!(!build_args.without_extended);
        assert_eq!(build_args.network.as_deref(), Some("solana-mainnet-beta"));
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_subcommand_rejects_removed_feature_toggle_flags() {
    for args in [
        vec![
            "fireparq",
            "build",
            "--network",
            "mainnet",
            "--start-block",
            "100",
            "--stop-block",
            "200",
            "--extended",
            "false",
        ],
        vec![
            "fireparq",
            "build",
            "--network",
            "solana-mainnet-beta",
            "--start-block",
            "100",
            "--stop-block",
            "200",
            "--with-votes",
            "false",
        ],
    ] {
        let err = Cli::try_parse_from(args).expect_err("removed feature toggle should fail");
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
        assert!(err.to_string().contains("unexpected argument"));
    }
}

#[test]
fn test_build_subcommand_rejects_removed_backfill_missing_timestamps_flag() {
    let err = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--backfill-missing-timestamps",
    ])
    .expect_err("removed backfill flag should fail clap parsing");

    let rendered = err.to_string();
    assert!(rendered.contains("--backfill-missing-timestamps"));
    assert!(rendered.contains("unexpected argument"));
}

#[test]
fn test_build_subcommand_rejects_removed_backfill_missing_timestamps_buffer_limit_flag() {
    let err = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--backfill-missing-timestamps-buffer-bytes",
        "2048",
    ])
    .expect_err("removed backfill buffer flag should fail clap parsing");

    let rendered = err.to_string();
    assert!(rendered.contains("--backfill-missing-timestamps-buffer-bytes"));
    assert!(rendered.contains("unexpected argument"));
}

/// #637: only help, the version and completions run without the env
/// file; every other invocation, a mistyped one included, still needs it.
#[test]
fn only_help_version_and_completions_run_without_the_env_file() {
    let help_or_version: &[&[&str]] = &[
        &["fireparq"],
        &["fireparq", "--help"],
        &["fireparq", "-h"],
        &["fireparq", "--version"],
        &["fireparq", "-V"],
        &["fireparq", "help"],
        &["fireparq", "help", "build"],
        &["fireparq", "build", "--help"],
        &["fireparq", "build", "-h"],
        &["fireparq", "build", "--network", "mainnet", "--help"],
        &["fireparq", "recovery"],
        &["fireparq", "recovery", "status", "--help"],
        &["fireparq", "backfill", "open", "--help"],
        &["fireparq", "--env-file", "missing.env", "--version"],
    ];
    for argv in help_or_version {
        assert_eq!(
            display_only(*argv),
            Some(DisplayOnly::HelpOrVersion),
            "{argv:?}"
        );
    }
    assert_eq!(
        display_only(["fireparq", "completions", "zsh"]),
        Some(DisplayOnly::Completions)
    );
    assert_eq!(
        display_only([
            "fireparq",
            "--env-file",
            "missing.env",
            "completions",
            "bash"
        ]),
        Some(DisplayOnly::Completions)
    );
    let real: &[&[&str]] = &[
        &["fireparq", "build", "--network", "mainnet"],
        &["fireparq", "maintenance"],
        &["fireparq", "recovery", "status", "out"],
        &["fireparq", "completions"],
        &["fireparq", "no-such-command"],
        &["fireparq", "build", "--no-such-flag", "--help"],
    ];
    for argv in real {
        assert_eq!(display_only(*argv), None, "{argv:?}");
    }
}

#[test]
fn test_build_subcommand_infers_live_mode_when_stop_block_is_omitted() {
    let cli = Cli::parse_from(["fireparq", "build", "--network", "mainnet"]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert!(infer_ingestion_live_mode(build_args.common.stop_block));
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_subcommand_infers_live_mode_without_stop_block_when_flush_blocks_is_set() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--flush-blocks",
        "100000",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert_eq!(build_args.common.flush_blocks, Some(100000));
        assert!(infer_ingestion_live_mode(build_args.common.stop_block));
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_subcommand_rejects_removed_live_flag() {
    let err = Cli::try_parse_from(["fireparq", "build", "--network", "mainnet", "--live"])
        .expect_err("--live should no longer be accepted");
    assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
}

#[test]
fn test_build_subcommand_cursor_override_default_false() {
    let cli = Cli::parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--start-block",
        "100",
        "--stop-block",
        "200",
    ]);
    if let Some(Commands::Build(build_args)) = cli.command {
        assert!(!build_args.cursor_override);
    } else {
        panic!("expected Commands::Build");
    }
}

#[test]
fn test_build_subcommand_failed_transaction_flags() {
    let parse = |extra: &[&str]| {
        let mut argv = vec!["fireparq", "build", "--network", "mainnet"];
        argv.extend_from_slice(extra);
        match Cli::parse_from(argv).command {
            Some(Commands::Build(build_args)) => (
                build_args.include_failed_transactions,
                build_args.exclude_failed_transactions,
            ),
            _ => panic!("expected Commands::Build"),
        }
    };
    assert_eq!(parse(&[]), (false, false));
    assert_eq!(parse(&["--exclude-failed-transactions"]), (false, true));
    assert_eq!(parse(&["--include-failed-transactions"]), (true, false));
}

#[test]
fn test_build_subcommand_rejects_removed_bootstrap_missing_genesis_timestamp_flag() {
    let err = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "mainnet",
        "--start-block",
        "0",
        "--stop-block",
        "200",
        "--bootstrap-missing-genesis-timestamp",
    ])
    .expect_err("removed bootstrap flag should fail clap parsing");

    let rendered = err.to_string();
    assert!(rendered.contains("--bootstrap-missing-genesis-timestamp"));
    assert!(rendered.contains("unexpected argument"));
}

#[test]
fn test_build_subcommand_rejects_unknown_network() {
    let err = Cli::try_parse_from(["fireparq", "build", "--network", "unknown"])
        .expect_err("unknown network should fail clap parsing");
    let rendered = err.to_string();
    assert!(rendered.contains("invalid value 'unknown'"));
    assert!(rendered.contains("solana-mainnet-beta"));
}

#[test]
fn test_build_subcommand_rejects_removed_builtin_network() {
    let err = Cli::try_parse_from(["fireparq", "build", "--network", "arbitrum-nova"])
        .expect_err("removed built-in network should fail clap parsing");
    let rendered = err.to_string();
    assert!(rendered.contains("invalid value 'arbitrum-nova'"));
    assert!(rendered.contains("arbitrum-one"));
}

#[test]
fn test_build_subcommand_help_contains_examples() {
    let cmd = Cli::command();
    // Find the build subcommand
    let build_subcmd = cmd
        .get_subcommands()
        .find(|sc| sc.get_name() == "build")
        .expect("build subcommand should exist");
    let help = build_subcmd.clone().render_long_help().to_string();
    assert!(help.contains("fireparq build --network"));
    assert!(help.contains("--without-votes"));
    assert!(help.contains("--start-block"));
    assert!(!help.contains("--live"));
    assert!(!help.contains("--partitions-index"));
    assert!(!help.contains("--partition-from"));
    assert!(!help.contains("--partition-to"));
    assert!(!help.contains("--strict-timestamps"));
    assert!(!help.contains("--with-votes [<WITH_VOTES>]"));
}

#[test]
fn test_cli_help_mentions_network() {
    let cmd = Cli::command();
    let build_subcmd = cmd
        .get_subcommands()
        .find(|sc| sc.get_name() == "build")
        .expect("build subcommand should exist");
    let help = build_subcmd.clone().render_long_help().to_string();
    assert!(help.contains("--network <NETWORK>"));
    assert!(help.contains("FIREHOSE_ENDPOINT_MAINNET"));
    assert!(!help.contains("--live"));
    assert!(help.contains("authoritative state"));
    assert!(help.contains("first streamable block"));
    assert!(help.contains("network's data origin"));
    assert!(help.contains("HyperCore: block 846903317"));
    assert!(help.contains("When omitted, the build runs in live mode"));
    // `build` never probes missing blocks.
    assert!(!help.contains("Missing blocks are skipped automatically"));
    assert!(!help.contains("--bootstrap-missing-genesis-timestamp"));
    assert!(!help.contains("--backfill-missing-timestamps"));
    assert!(!help.contains("--backfill-missing-timestamps-buffer-bytes"));
    assert!(!help.contains("--strict-timestamps"));
    assert!(!help.contains("--skip-missing-blocks"));
}

#[test]
fn test_build_subcommand_rejects_removed_strict_timestamps_flag() {
    let err = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "0",
        "--stop-block",
        "200",
        "--strict-timestamps",
        "false",
    ])
    .expect_err("removed strict timestamp flag should fail clap parsing");

    let rendered = err.to_string();
    assert!(rendered.contains("--strict-timestamps"));
    assert!(rendered.contains("unexpected argument"));
}

#[test]
fn test_build_help_has_no_bytes_encoding_flag() {
    let help = subcommand_help("build");
    assert!(!help.contains("--bytes-encoding"));
}

#[test]
fn test_build_subcommand_rejects_removed_skip_missing_blocks_flag() {
    let err = Cli::try_parse_from([
        "fireparq",
        "build",
        "--network",
        "solana-mainnet-beta",
        "--start-block",
        "100",
        "--stop-block",
        "200",
        "--skip-missing-blocks",
    ])
    .expect_err("removed skip-missing-blocks flag should fail clap parsing");

    assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
    let rendered = err.to_string();
    assert!(rendered.contains("--skip-missing-blocks"));
    assert!(rendered.contains("unexpected argument"));
}

/// `--output` is the only layout control of `build`: it has no
/// chain-directory flag or env var, and its help documents the opt-in
/// `{chain}` placeholder with an example.
#[test]
fn test_output_is_the_only_layout_control_and_help_documents_chain() {
    let command = Cli::command();
    let build = command.find_subcommand("build").unwrap();
    for argument in build.get_arguments() {
        let long = argument.get_long().unwrap_or_default();
        let env = argument
            .get_env()
            .map(|env| env.to_string_lossy().into_owned())
            .unwrap_or_default();
        assert!(
            !long.contains("chain-dir") && !env.contains("CHAIN_DIR"),
            "{long} {env}"
        );
    }
    let build = command_help(&["fireparq", "build", "--help"]);
    for snippet in [
        "Used exactly as given",
        "`{chain}` expands to the endpoint's chain_name",
        "--output 's3://datasets/v2/{chain}'",
        "--output s3://eth-v2-datasets",
    ] {
        assert!(build.contains(snippet), "{snippet}: {build}");
    }
}

/// `partitions` and all of its subcommands are removed (#653).
#[test]
fn test_partitions_subcommand_is_removed() {
    for subcommand in ["build", "ls", "validate", "resolve", "shard"] {
        let err = Cli::try_parse_from(["fireparq", "partitions", subcommand])
            .expect_err("partitions is not a subcommand");
        assert_eq!(err.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }
    assert!(Cli::command().find_subcommand("partitions").is_none());
    assert!(!command_help(&["fireparq", "--help"]).contains("partitions"));
}

/// `merge`, `truncate` and `verify` are removed with no compatibility path
/// (#643): the Delta maintenance CronJob compacts, a bad dataset is rebuilt
/// into a new root, and `verify` returns over Delta snapshots in #666.
#[test]
fn test_merge_truncate_and_verify_are_removed() {
    for subcommand in ["merge", "truncate", "verify"] {
        let err = Cli::try_parse_from(["fireparq", subcommand, "./output"])
            .expect_err("removed command must be rejected");
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::InvalidSubcommand,
            "{subcommand}"
        );
        assert!(
            Cli::command().find_subcommand(subcommand).is_none(),
            "{subcommand}"
        );
    }
    let root = Cli::command().render_long_help().to_string();
    for removed in ["merge", "truncate", "verify", "merkle"] {
        assert!(!root.contains(removed), "{removed}: {root}");
    }
}

/// `scan` is removed (#643): DuckDB `delta_scan` and Polars `scan_delta`
/// read the tables, and `deltalake` summarizes a table's log
/// (docs/reading-tables.md).
/// `validate` reads a pinned Delta snapshot, `inspect` one file.
#[test]
fn test_scan_is_removed_and_readers_follow_the_delta_log() {
    let err = Cli::try_parse_from(["fireparq", "scan", "./output/blocks"])
        .expect_err("scan is not a subcommand");
    assert_eq!(err.kind(), clap::error::ErrorKind::InvalidSubcommand);
    assert!(Cli::command().find_subcommand("scan").is_none());
    let root = command_help(&["fireparq", "--help"]);
    assert!(root.contains("`delta_scan`"), "{root}");
    assert!(!root.contains("`scan`"), "{root}");
    let validate = command_help(&["fireparq", "validate", "--help"]);
    for snippet in [
        "latest Delta snapshot",
        "never a directory listing",
        "fireparq validate s3://eth-v1-datasets/blocks",
    ] {
        assert!(validate.contains(snippet), "{snippet}: {validate}");
    }
    let inspect = command_help(&["fireparq", "inspect", "--help"]);
    assert!(inspect.contains("a Delta checkpoint"), "{inspect}");
}

#[test]
fn test_utility_subcommand_help_uses_grouped_headings() {
    for (name, headings, snippets) in [
        (
            "validate",
            vec![
                "Selection:",
                "Validation:",
                "AWS / S3:",
                "Runtime / Logging:",
            ],
            vec![
                "<PATH>",
                "--cross-partition",
                "--allow-gaps",
                "--aws-region",
                "--log-level",
            ],
        ),
        (
            "inspect",
            vec!["Selection:", "Display:", "AWS / S3:", "Runtime / Logging:"],
            vec![
                "<PATH>",
                "--schema-only",
                "--json",
                "--aws-region",
                "--log-level",
            ],
        ),
        (
            "hypercore-reference",
            vec![
                "Jobs:",
                "Reference tables:",
                "AWS / S3:",
                "Runtime / Logging:",
            ],
            vec![
                "<JOB>",
                "--root",
                "--info-url",
                "--weight-per-minute",
                "--time-budget-seconds",
                "--no-maintenance",
                "--aws-endpoint-url",
                "--log-level",
                "HLREF_MAX_PROBES",
                "AWS_ENDPOINT_URL_S3",
            ],
        ),
    ] {
        let help = command_help(&["fireparq", name, "--help"]);

        for heading in headings {
            assert!(
                help.contains(heading),
                "expected `{name}` help to contain heading `{heading}`\n{help}"
            );
        }

        for snippet in snippets {
            assert!(
                help.contains(snippet),
                "expected `{name}` help to mention `{snippet}`\n{help}"
            );
        }
    }
}

fn reference_settings(args: &[&str]) -> Result<fireparq_reference::Settings, clap::Error> {
    let arguments = ["fireparq", "hypercore-reference", "--root", "./reference"];
    match Cli::try_parse_from(arguments.iter().chain(args))?.command {
        Some(Commands::HypercoreReference(args)) => Ok(fireparq_reference::Settings::from(&args)),
        other => panic!("expected hypercore-reference, got {other:?}"),
    }
}

/// Python's test_mass_removal_is_allowed_only_when_asked: the flag reaches
/// the meta and outcomes jobs, and funding has none.
#[test]
fn hypercore_reference_allow_mass_removal_reaches_the_job() {
    use fireparq_reference::Job;
    let job = |args: &[&str]| reference_settings(args).unwrap().job;
    assert_eq!(
        job(&["meta"]),
        Job::Meta {
            allow_mass_removal: false
        }
    );
    assert_eq!(
        job(&["meta", "--allow-mass-removal"]),
        Job::Meta {
            allow_mass_removal: true
        }
    );
    let Job::Outcomes(outcomes) = job(&["outcomes", "--allow-mass-removal"]) else {
        panic!("expected outcomes");
    };
    assert!(outcomes.allow_mass_removal);
    let Job::Outcomes(outcomes) = job(&["outcomes"]) else {
        panic!("expected outcomes");
    };
    assert!(!outcomes.allow_mass_removal);
    let error = reference_settings(&["funding", "--allow-mass-removal"])
        .err()
        .expect("funding has no --allow-mass-removal");
    assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
    assert_eq!(error.exit_code(), 2);
}

/// Options come before the job and job options after it, as in the Python
/// job; the job's values reach its settings.
#[test]
fn hypercore_reference_options_precede_the_job() {
    use fireparq_reference::{FundingOptions, Job, OutcomesOptions};
    let settings = Cli::try_parse_from([
        "fireparq",
        "hypercore-reference",
        "--root",
        "s3://hypercore-ref/",
        "--info-url",
        "https://gw.example/info",
        "--weight-per-minute",
        "200",
        "--time-budget-seconds",
        "2.5",
        "--no-maintenance",
        "outcomes",
        "--max-probes",
        "60",
        "--reprobe-after-minutes",
        "5",
        "--sweep-from",
        "9970",
        "--sweep-to",
        "9980",
        "--outcome-ids",
        "1, 2,3",
    ])
    .map(|cli| match cli.command {
        Some(Commands::HypercoreReference(args)) => fireparq_reference::Settings::from(&args),
        other => panic!("expected hypercore-reference, got {other:?}"),
    })
    .unwrap();
    assert_eq!(settings.root.as_deref(), Some("s3://hypercore-ref/"));
    assert_eq!(
        settings.info_url.as_deref(),
        Some("https://gw.example/info")
    );
    assert_eq!(settings.weight_per_minute, 200);
    assert_eq!(settings.time_budget_seconds, 2.5);
    assert!(!settings.maintenance);
    assert_eq!(
        settings.job,
        Job::Outcomes(OutcomesOptions {
            max_probes: 60,
            reprobe_after_minutes: 5,
            sweep_from: 9970,
            sweep_to: Some(9980),
            outcome_ids: Some(vec![1, 2, 3]),
            allow_mass_removal: false,
        })
    );
    assert_eq!(
        reference_settings(&[
            "funding",
            "--funding-start",
            "2026-03-01",
            "--funding-end",
            "2026-03-08T00:00Z",
            "--coins",
            "BTC, xyz:XYZ100",
            "--commit-rows",
            "10"
        ])
        .unwrap()
        .job,
        Job::Funding(FundingOptions {
            funding_start: 1_772_323_200_000_000,
            funding_end: Some(1_772_928_000_000_000),
            coins: Some(vec!["BTC".into(), "xyz:XYZ100".into()]),
            commit_rows: 10,
        })
    );
    // The defaults are the library's.
    assert_eq!(
        reference_settings(&["funding"]).unwrap().job,
        Job::Funding(FundingOptions::default())
    );
    assert_eq!(
        reference_settings(&["maintain", "--tables", "hl_outcomes,_hlref/outcome_probes"])
            .unwrap()
            .job,
        Job::Maintain {
            tables: Some(vec!["hl_outcomes".into(), "_hlref/outcome_probes".into()])
        }
    );
    assert_eq!(reference_settings(&["verify"]).unwrap().job, Job::Verify);
    // An empty value is unset, as an empty environment variable is.
    let settings = reference_settings(&[
        "--info-url",
        "",
        "--aws-session-token",
        "",
        "--aws-endpoint-url",
        "",
        "verify",
    ])
    .unwrap();
    assert_eq!(settings.info_url, None);
    assert_eq!(settings.aws.aws_session_token, None);
    assert_eq!(settings.aws.aws_endpoint_url, None);
    // A negative weight or budget reaches the job, whose `config_error`
    // refuses it, as Python's did; a weight beyond u32 is u32::MAX.
    let settings = reference_settings(&[
        "--weight-per-minute",
        "-5",
        "--time-budget-seconds",
        "-1",
        "verify",
    ])
    .unwrap();
    assert_eq!(
        (settings.weight_per_minute, settings.time_budget_seconds),
        (0, -1.0)
    );
    let settings = reference_settings(&["--weight-per-minute", "99999999999", "verify"]).unwrap();
    assert_eq!(settings.weight_per_minute, u32::MAX);
    for (args, kind) in [
        // Options after the job, and job options before it.
        (
            &["verify", "--root", "./other"][..],
            clap::error::ErrorKind::UnknownArgument,
        ),
        (
            &["--max-probes", "5", "outcomes"],
            clap::error::ErrorKind::UnknownArgument,
        ),
        (&[], clap::error::ErrorKind::MissingSubcommand),
        (&["views"], clap::error::ErrorKind::InvalidSubcommand),
        (
            &["outcomes", "--outcome-ids", " , "],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["outcomes", "--sweep-from=-1"],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["outcomes", "--max-probes=-1"],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["outcomes", "--reprobe-after-minutes=-5"],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["funding", "--coins", ""],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["funding", "--commit-rows", "0"],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["funding", "--funding-start", "2026-W09-7"],
            clap::error::ErrorKind::ValueValidation,
        ),
    ] {
        let error = reference_settings(args)
            .err()
            .unwrap_or_else(|| panic!("{args:?} should be refused"));
        assert_eq!(error.kind(), kind, "{args:?}: {error}");
        assert_eq!(error.exit_code(), 2, "{args:?}");
    }
}

fn derive_settings(args: &[&str]) -> Result<fireparq_derive::Settings, clap::Error> {
    let arguments = ["fireparq", "derive", "core"];
    match Cli::try_parse_from(arguments.iter().chain(args))?.command {
        Some(Commands::Derive(args)) => Ok(fireparq_derive::Settings::from(&args)),
        other => panic!("expected derive, got {other:?}"),
    }
}

/// `derive` is in the root help with a one-line summary, and both of its
/// help pages end with the settings and the exit statuses.
#[test]
fn derive_help_lists_the_job_its_settings_and_exit_statuses() {
    let root = Cli::command().render_long_help().to_string();
    assert!(
        root.contains("Derive EVM Core transfers and balances"),
        "{root}"
    );
    assert!(root.contains("`fireparq derive` writes"), "{root}");
    let derive = command_help(&["fireparq", "derive", "--help"]);
    for snippet in [
        "Jobs:",
        "<JOB>",
        "core",
        "daily",
        "protocols",
        "docs/derived-tables.md",
    ] {
        assert!(derive.contains(snippet), "{snippet}\n{derive}");
    }
    assert!(
        root.contains("or the EVM protocols tables (DEX events) from a dataset"),
        "{root}"
    );
    // The job is the tier of the settings.
    let job = |job: &str| match Cli::try_parse_from(["fireparq", "derive", job])
        .unwrap()
        .command
    {
        Some(Commands::Derive(args)) => fireparq_derive::Settings::from(&args).tier,
        other => panic!("expected derive, got {other:?}"),
    };
    assert_eq!(job("core"), fireparq_derive::tables::Tier::Core);
    assert_eq!(job("daily"), fireparq_derive::tables::Tier::Core);
    let daily = command_help(&["fireparq", "derive", "daily", "--help"]);
    assert!(daily.contains("fireparq derive daily [OPTIONS]"), "{daily}");
    assert_eq!(job("protocols"), fireparq_derive::tables::Tier::Protocols);
    let protocols = command_help(&["fireparq", "derive", "protocols", "--help"]);
    assert!(
        protocols.contains("fireparq derive protocols [OPTIONS]"),
        "{protocols}"
    );
    let core = command_help(&["fireparq", "derive", "core", "--help"]);
    for snippet in [
        "Derived tables:",
        "AWS / S3:",
        "Runtime / Logging:",
        "--source <ROOT>",
        "--output <ROOT>",
        "--tables",
        "--max-seconds",
        "--max-dates",
        "--concurrency",
        "--file-rows",
        "--adopt-source",
        "--aws-endpoint-url",
        "--log-level",
        // The job's own region default, which the shared option lacks.
        "AWS region of both roots (default: us-east-1)",
        "Dates of a backfill batch derived at once; heads, refills and seals run one date at",
        "Backfill, rebuild or refill at most this many dates per table in one run",
    ] {
        assert!(core.contains(snippet), "{snippet}\n{core}");
    }
    for help in [&derive, &core, &protocols, &daily] {
        for snippet in [
            "DERIVE_SOURCE",
            "DERIVE_OUTPUT",
            "DERIVE_TABLES",
            "DERIVE_MAX_SECONDS",
            "DERIVE_MAX_DATES",
            "DERIVE_CONCURRENCY",
            "DERIVE_FILE_ROWS",
            "DERIVE_ADOPT_SOURCE",
            "AWS_ENDPOINT_URL_S3",
            "Exit status:",
            "one config_error line, before any request",
            // A value clap's parsers refuse is exit status 2 without it.
            "is a usage error instead: clap's message on stderr and no line",
            "Dates of a backfill batch derived at once (default 2)",
            "fireparq derive core --source /lake/mainnet",
        ] {
            assert!(help.contains(snippet), "{snippet}\n{help}");
        }
    }
}

/// The command line reaches the job's settings, whose defaults are the
/// library's; an empty value is unset.
#[test]
fn derive_options_follow_the_job_and_reach_its_settings() {
    let settings = derive_settings(&[
        "--source",
        "s3://eth-v1-datasets/",
        "--output",
        "s3://eth-core-v1-datasets",
        "--tables",
        "native_transfers, erc20_transfers",
        "--max-seconds",
        "0",
        "--max-dates",
        "30",
        "--concurrency",
        "4",
        "--file-rows",
        "1000",
        "--adopt-source",
        "--aws-access-key-id",
        "synthetic-key",
        "--aws-secret-access-key",
        "synthetic-secret",
        "--aws-region",
        "us-east-1",
        "--aws-endpoint-url",
        "https://datasets-rgw.example",
    ])
    .unwrap();
    assert_eq!(settings.source.as_deref(), Some("s3://eth-v1-datasets/"));
    assert_eq!(
        settings.output.as_deref(),
        Some("s3://eth-core-v1-datasets")
    );
    assert_eq!(
        settings.tables,
        Some(vec!["native_transfers".into(), "erc20_transfers".into()])
    );
    assert_eq!((settings.max_seconds, settings.max_dates), (0, Some(30)));
    assert_eq!((settings.concurrency, settings.file_rows), (4, 1000));
    assert!(settings.adopt_source);
    assert_eq!(
        settings.aws.aws_access_key_id.as_deref(),
        Some("synthetic-key")
    );
    assert_eq!(
        settings.aws.aws_endpoint_url.as_deref(),
        Some("https://datasets-rgw.example")
    );

    // The defaults are the library's.
    let given = derive_settings(&[
        "--source",
        "/lake/mainnet",
        "--output",
        "/lake/mainnet-core",
    ])
    .unwrap();
    let defaults = fireparq_derive::Settings::new();
    assert_eq!(given.source.as_deref(), Some("/lake/mainnet"));
    assert_eq!(given.output.as_deref(), Some("/lake/mainnet-core"));
    assert_eq!(given.tables, defaults.tables);
    assert_eq!(
        (given.max_seconds, given.max_dates),
        (defaults.max_seconds, defaults.max_dates)
    );
    assert_eq!(
        (given.concurrency, given.file_rows, given.adopt_source),
        (
            defaults.concurrency,
            defaults.file_rows,
            defaults.adopt_source
        )
    );

    // An empty value is unset, as an empty environment variable is.
    let settings = derive_settings(&[
        "--source",
        "",
        "--output",
        "",
        "--tables",
        "",
        "--max-dates",
        "",
        "--max-seconds",
        "",
        "--aws-session-token",
        "",
        "--aws-endpoint-url",
        "",
    ])
    .unwrap();
    assert_eq!((settings.source, settings.output), (None, None));
    assert_eq!(settings.tables, None);
    assert_eq!(
        (settings.max_seconds, settings.max_dates),
        (defaults.max_seconds, None)
    );
    assert_eq!(settings.aws.aws_session_token, None);
    assert_eq!(settings.aws.aws_endpoint_url, None);

    // Zero reaches the job, whose `config_error` refuses it.
    let settings = derive_settings(&["--concurrency", "0", "--file-rows", "0"]).unwrap();
    assert_eq!((settings.concurrency, settings.file_rows), (0, 0));

    for (args, kind) in [
        (
            &["--max-seconds=-1"][..],
            clap::error::ErrorKind::ValueValidation,
        ),
        (&["--tables", ","], clap::error::ErrorKind::ValueValidation),
        // Not a number at all: clap's usage error, exit status 2 and no
        // `config_error` line, as the help says.
        (
            &["--concurrency", "two"],
            clap::error::ErrorKind::ValueValidation,
        ),
        (
            &["--root", "./other"],
            clap::error::ErrorKind::UnknownArgument,
        ),
        (&["core"], clap::error::ErrorKind::UnknownArgument),
    ] {
        let error = derive_settings(args)
            .err()
            .unwrap_or_else(|| panic!("{args:?} should be refused"));
        assert_eq!(error.kind(), kind, "{args:?}: {error}");
        assert_eq!(error.exit_code(), 2, "{args:?}");
    }
    // Options before the job are refused: none belongs to `derive`.
    let error = Cli::try_parse_from(["fireparq", "derive", "--source", "/lake", "core"])
        .expect_err("options follow the job");
    assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
}

#[test]
fn test_build_subcommand_rejects_removed_partition_index_flags() {
    for (flag, value) in [
        ("--partitions-index", "./partitions.parquet"),
        ("--partition-from", "2015-07-30 14:00:00"),
        ("--partition-to", "2015-07-30 18:00:00"),
        ("--cursor-template", "cursor/{chain}.parquet"),
    ] {
        let err = Cli::try_parse_from([
            "fireparq",
            "build",
            "--network",
            "mainnet",
            "--start-block",
            "100",
            "--stop-block",
            "200",
            flag,
            value,
        ])
        .expect_err("removed build flag must be rejected");
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
        assert!(err.to_string().contains(flag));
    }
}

#[test]
fn test_cli_requires_subcommand() {
    let err = Cli::try_parse_from(["fireparq"]).expect_err("subcommand should be required");
    assert_eq!(
        err.kind(),
        clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    );
}
