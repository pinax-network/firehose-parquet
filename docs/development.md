# Development

How to build and test the workspace, how it is organized, and how the CLI is put together. [Repository navigation](repo-navigation.md) maps every module and where to edit for common tasks.

## Build and test

```bash
# Build
cargo build --workspace

# Test (as CI runs it, with the golden-refresh examples' tests)
cargo test --workspace --locked
cargo test -p blocks --example refresh_evm_golden --example refresh_sec_golden --locked

# The HyperLiquid reference job: the crate, then the real binary (its views and
# joins in DuckDB, its S3 traffic on the loopback endpoint)
cargo test -p fireparq-reference --locked
FIREPARQ_DUCKDB=/path/to/duckdb-2.0.1 cargo test -p blocks --locked \
  --test hypercore_reference_cli --test hypercore_reference_s3 --test engine_compat

# Build release (`fireparq`, the maintenance and reference jobs included)
cargo build --release -p blocks

# Install
cargo install --path blocks
```

The build needs the Rust toolchain of `rust-toolchain.toml` (1.98) and `protoc`
on `PATH`. All code is Rust; building and testing need no Python, and nothing
links DataFusion (CI checks both). The DuckDB tests use the DuckDB CLI when it
is installed (`FIREPARQ_DUCKDB`, else `duckdb` on `PATH`, 1.5 or later; CI
pins 2.0.1 and requires it with `FIREPARQ_REQUIRE_DUCKDB`), and the Delta
maintenance tests run `fireparq maintenance` of the binary under test.
[Repository navigation](repo-navigation.md#build-run-and-ci-anchors) lists the
CI pins and the focused test commands.

## Repository structure

```
firehose-parquet/
├── Cargo.toml                              # workspace root (firehose-protos, firehose-parquet, blocks, maintenance,
│                                           #   reference)
├── rust-toolchain.toml                     # the pinned Rust toolchain
├── Dockerfile                              # multi-stage Docker build of `fireparq`
├── .env.example                            # environment variables template (drift-tested against the CLI)
├── .github/workflows/                      # ci, advisories, docker-publish, release, network-endpoints
├── proto/                                  # chain and Firehose .proto files, and the SEC and
│                                           #   HyperCore proto/pinax/ packages
├── firehose-protos/                        # compiles the .proto files (build.rs) and exposes the modules
├── scripts/                                # generate_networks.rs, check_network_endpoints.sh
├── maintenance/                            # `fireparq maintenance`: the Delta maintenance job (row-order
│                                           #   compaction, delta-rs VACUUM, checkpoints, log cleanup)
├── reference/                              # `fireparq hypercore-reference`: the HyperLiquid /info reference
│                                           #   tables (hl_*), their jobs, Delta store, OPTIMIZE and VACUUM
├── deploy/examples/                        # example Kubernetes manifests (the maintenance and reference CronJobs)
├── docs/                                   # user guides, chain notes, design, schema reference (generated),
│                                           #   release notes, audit records
├── firehose-parquet/                       # core library
│   └── src/
│       ├── cli.rs, cli/                    # shared Clap args and subcommands; configuration, paths,
│       │                                   #   inspect and validate helpers, hypercore-reference arguments
│       ├── ingest/                         # all-table transactions, output authority, cursor mirror, recovery
│       ├── date_partition.rs               # the date=YYYY-MM-DD key, formatted and parsed in one place
│       ├── writer.rs, writer/              # Arrow -> Parquet part encoding, partition routing, protected parts
│       ├── delta/                          # Delta tables: type mapping, log stores, stats, commits
│       ├── dataset_lock/, dataset_lock_s3.rs  # local directory and bucket-wide S3 ownership
│       ├── durable_state.rs, durable_state_s3.rs  # versioned control records
│       ├── recovery.rs                     # `fireparq recovery`
│       ├── maintenance/                    # shared read-only listings (startup and recovery checks)
│       ├── grpc.rs, grpc/                  # Firehose stream client, auth, reconnects
│       ├── s3.rs, s3/                      # AWS config, bounded uploads
│       ├── auth.rs                         # provider-scoped credential selection
│       ├── networks.rs, networks_generated.rs  # built-in --network names (generated)
│       ├── config.rs, flush.rs, cursor.rs  # config model, flush sizing, cursor Parquet format
│       ├── encode.rs, encode/              # identifier encodings
│       └── artifacts.rs, metrics.rs, traits.rs  # artifact names, Prometheus, BlockMapper trait
├── blocks/                                 # chain mappers + unified binary
│   ├── src/
│   │   ├── bin/main.rs                     # `fireparq` entrypoint and command dispatch
│   │   ├── bin/tests/                      # unit tests of the binary, one file per area (cli.rs, start_stop.rs, ...)
│   │   ├── bin/ingestion/                  # `build`: mod.rs, setup.rs (endpoint/resume), runtime.rs
│   │   ├── chain.rs                        # ChainKind / ChainProfile per chain family
│   │   ├── schema_docs.rs                  # renders docs/schemas/ (examples/dump_schemas.rs writes it)
│   │   └── evm/, solana/, bitcoin/, beacon/, cosmos/, antelope/, near/, sec/, hypercore/
│   │                                       # per chain: proto.rs, schema.rs, mapper.rs
│   ├── examples/                           # replay, benchmark and golden-refresh tools
│   └── tests/                              # integration tests, including `fireparq` runs against a mock Firehose
└── target/                                 # build output
```

## CLI architecture

The binary is built with [`clap`](https://docs.rs/clap) v4 derive macros.

### Key crates

| Crate | Purpose |
|---|---|
| `clap` (derive) | `#[derive(Parser)]` / `#[derive(Args)]` argument parsing with type-safe enums and defaults |
| `clap_complete` | Generates shell completions for Bash, Zsh, Fish, Elvish, and PowerShell |
| `anyhow` | Ergonomic error handling with context in binary crates |
| `thiserror` | Structured error types in the core library |
| `tracing` / `tracing-subscriber` | Structured, filterable logging |
| `tokio` | Async runtime for gRPC streaming |
| `prometheus-client` | Prometheus metrics exposition |
| `object_store` | S3-compatible object storage (data + cursor) |
| `deltalake-core` | Delta logs: table creation and commits, snapshots, and the maintenance job's VACUUM and checkpoints (pinned `=1.0.0`, no DataFusion) |

### Shared CLI module

Subcommands, shared arguments (`AwsArgs`, `CommonArgs`, `BuildArgs`), parsing
helpers and completions are defined once in `firehose_parquet::cli`. The binary
in `blocks/src/bin/main.rs` only adds the global logging flags and dispatches:

```rust
use firehose_parquet::cli::{build_config, init_tracing, Commands};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>, // Build(BuildArgs), Maintenance, HypercoreReference, Validate, Inspect, Recovery, Completions

    #[command(flatten)]
    global: GlobalArgs, // --log-level, --verbose, --env-file
}
```

`BuildArgs` flattens `CommonArgs` (connection, range, output, flush and AWS
flags) and adds the chain flags (`--network`, `--block-type`,
`--without-extended`, `--with-gas-changes`, `--with-account-creations`,
`--with-system-nonce-changes`, `--without-votes`, the
failed-transaction flags and `--cursor-override`). `Commands::Build` runs
`ingestion::run_ingestion` in `blocks/src/bin/ingestion/`.
`Commands::Maintenance` has no flags of its own:
it runs `fireparq_maintenance::run` (`maintenance/`), which reads its settings
from the environment ([Delta maintenance](delta-maintenance.md)).
`Commands::HypercoreReference` takes the arguments of
`firehose-parquet/src/cli/hypercore_reference.rs` and runs
`fireparq_reference::run` (`reference/`), which prints JSON lines and exits
with the job's status ([HyperLiquid reference tables](hypercore-reference.md)).
