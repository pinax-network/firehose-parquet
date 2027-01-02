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

# The derive job: the crate (rules, planner, commits, source contract, whole
# runs on disk, the decoder-version guard), the generated schema reference,
# then the real binary
cargo test -p fireparq-derive --lib --locked
cargo test -p blocks --lib schema_docs --locked
cargo test -p blocks --locked --test derive_cli --test derive_source_columns --test derive_equivalence \
  --test derive_progress

# Build release (`fireparq`, the maintenance, reference and derive jobs included)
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

When adding an EVM network, follow the [block 0 fixture guide](../blocks/tests/fixtures/evm-genesis/README.md)
to check the genesis timestamp, UTC partition and balance coverage offline.

## Repository structure

```
firehose-parquet/
├── Cargo.toml                              # workspace root (firehose-protos, firehose-parquet, blocks, maintenance,
│                                           #   reference, derive)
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
├── derive/                                 # `fireparq derive`: core transfers and balances, and DEX
│                                           #   events, in separate roots for core and protocols
├── deploy/examples/                        # example Kubernetes manifests (the maintenance, reference and
│                                           #   derive CronJobs)
├── docs/                                   # user guides, chain notes, design, schema reference (generated),
│                                           #   release notes, audit records
├── firehose-parquet/                       # core library
│   └── src/
│       ├── cli.rs, cli/                    # shared Clap args and subcommands; configuration, paths,
│       │                                   #   inspect and validate helpers, hypercore-reference and
│       │                                   #   derive arguments
│       ├── job.rs, job/                    # what the scheduled jobs share: JSON lines, roots, clock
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
    command: Option<Commands>, // Build(BuildArgs), Maintenance, Derive, HypercoreReference, Validate, Inspect, Recovery, Completions

    #[command(flatten)]
    global: GlobalArgs, // --log-level, --verbose, --env-file
}
```

`BuildArgs` flattens `CommonArgs` (connection, range, output, flush and AWS
flags) and adds the chain flags (`--network`, `--block-type`,
`--without-extended`, `--without-votes`, the
failed-transaction flags and `--cursor-override`). EVM requires Extended blocks and all failed transactions. Its 23 tables are fixed by the release. `Commands::Build` runs
`ingestion::run_ingestion` in `blocks/src/bin/ingestion/`.
`Commands::Maintenance` has no flags of its own:
it runs `fireparq_maintenance::run` (`maintenance/`), which reads its settings
from the environment ([Delta maintenance](delta-maintenance.md)).
`Commands::HypercoreReference` takes the arguments of
`firehose-parquet/src/cli/hypercore_reference.rs` and runs
`fireparq_reference::run` (`reference/`), which prints JSON lines and exits
with the job's status ([HyperLiquid reference tables](hypercore-reference.md)).
`Commands::Derive` takes the arguments of
`firehose-parquet/src/cli/derive.rs` (the `core`, `daily` and `protocols` jobs) and
runs `fireparq_derive::run` (`derive/`), which also prints JSON lines and
exits with the job's status ([Derived tables](derived-tables.md)).

### Changing a derived table

The [daily balance](derived-tables.md#daily-balance-intervals) job defines
its unpartitioned schemas in `derive/src/daily.rs`. Its `columns` function
feeds the same generated Core reference as the two per-block balance tables.
Update the interval descriptions in `blocks/src/schema_docs.rs` when
changing that schema, then regenerate and run the schema tests above.

A block-based derived table's columns, source columns, pushed-down filter and rules are
its `TableSpec` and its module in `derive/src/tables/`. Every row of a date is
of one decoder version, and a run rebuilds a table only when its version
rises, so a change to the columns, or to the rows derived from the same
source, needs a higher `decoder_version` in the table's module. The guard
`tables::tests::a_changed_shape_or_changed_rows_need_a_higher_decoder_version`
pins each version to the table's shape and to the rows its rules derive from a
fixed input; its failure prints the pin to paste. A decoder version never goes
down. Then regenerate the reference (`cargo run -p blocks --example
dump_schemas`) and commit `docs/schemas/evm-core.md` (or
`evm-protocols.md`, whose tables' guard is
`tables::protocols::tests::a_changed_shape_or_changed_rows_need_a_higher_decoder_version`).

```bash
cargo test -p fireparq-derive --lib a_changed_shape_or_changed_rows_need_a_higher_decoder_version --locked
```

### Adding DEX coverage

Start in [substreams-abis](https://github.com/pinax-network/substreams-abis).
Compare the contract's creation and execution events against the ABI in
`abi/`, the generated Rust readers and real receipts. Check parameter order,
widths, signedness, tuples and which fields are indexed. A matching `topic0`
does not establish indexing or venue identity.

- Reuse an exact binding for a new factory or fork, even if the venue needs
  a new protocol ID. For a missing or changed layout, add its ABI, regenerate
  the reader and test valid and malformed logs in `substreams-abis` first.
  Consumer tests can run against that change during review. Before merging
  dependent work, pin a reviewed upstream release tag or immutable commit.
  Never pin a moving branch.
- [Substreams EVM DEX](https://github.com/pinax-network/substreams-evm-dex)
  consumes the pinned generated readers directly, without local ABI copies.
  It handles venue validation, pool stores and swap normalization.
- In fireparq, mirror the verified layout in the native `Event` definition.
  Cite the pinned ABI revision and source path in the module. This
  requires no Substreams runtime or generated code in the writer.
  Reuse existing Protocols tables for matching layouts.
  For a new signature follow the table procedure below. If indexing differs
  under an existing signature, resolve the layout conflict before accepting
  that deployment. A second table cannot reuse the same `topic0`.

Keep venue rules in [`derive/src/swaps/`](../derive/src/swaps/). Use decoded
history with the [reviewed manifest](swaps.md#coverage-rules). Preserve the
first valid creation from a trusted active deployment for each pool key,
including manager and pool ID where applicable. Require it to precede the
swap, even in the same block. Follow the [direct emitter rules](swaps.md#deployments-approved-directly)
for venues without registration. Keep the ordered assets and source evidence.

Before a decoded backfill, record the chain, deployment address and activation
block, source links, pinned revisions and required event inventory. Replay
the same receipt fixtures through both consumers. Match executions by
`(chain, block_num, block_index)` on finalized blocks. Compare decoded
fields, acceptance, venue, pool keys, ordered assets, direction and raw
quantities. Include a competing factory, out-of-order registration and
ambiguous amounts. Resolve differences and report coverage gaps before
approving the affected venue. Reusing complete input histories avoids
redecoding them. A changed manifest requires [rebuilding the affected
registries and aggregates](swaps.md#adding-a-protocol) under one policy.
Protect served data. For unpublished staging, follow the operator's
approved reset procedure. A new ABI or coverage revision alone does
not require another bucket generation.

```bash
cargo test -p fireparq-derive --lib --locked
cargo test -p blocks --test derive_swaps --locked
```

### Adding an event's table

A table of the protocols tier (#762; `fireparq derive protocols` derives the
tier) is an
`Event` (`derive/src/tables/event.rs`), which is data: the table's name, the
protocol, contract and event it is named after, the event's `topic0`, and its
parameters in the ABI's order, each with its column, its type and whether it
is indexed. The rules are shared (`event::Rules`): an event needs no code of
its own.

1. Add the constant to its protocol's module in
   `derive/src/tables/protocols/` and to `EVENTS` in `protocols/mod.rs`,
   where the reference should list it. The table is
   `<protocol>_<contract>_evt_<event>` and a parameter's column is its name,
   both in snake_case.
2. Indexed parameters must be scalars (`address`, `bytes4`, `bytes32`,
   `bool`, `uint<N>`, `int<N>`). The data can also hold `bytes`, UTF-8 `string`, fixed or
   dynamic arrays of static elements and tuples of static fields. A new
   layout needs support in `tables/abi.rs` and `tables/event/parameters.rs`
   before an event can use it.
3. `tables::protocols::tests` asks for the event's declaration in
   `DECLARED`, spelled a second time from the contract's ABI, and compares
   `topic0` with the keccak256 of the signature the parameters spell: a
   wrong type, order or hash fails there, with both values. No two tables
   may share a `topic0`.
4. The guard there prints the table's pin to add to `PINS`. A table whose
   columns change is a new table under a new name, so after a table was
   derived anywhere, only its rows may change, with a higher
   `decoder_version`.
5. Regenerate the reference (`cargo run -p blocks --example dump_schemas`)
   and commit `docs/schemas/evm-protocols.md`.
6. The job needs nothing more: it derives every table of `EVENTS`, and
   creates the new one on its next run. Wherever the tier is deployed, the
   output's policy and its maintenance job have to name the table before that
   run ([The protocols job](derived-tables.md#the-protocols-job)).

```bash
cargo test -p fireparq-derive --lib tables::protocols --locked
```
