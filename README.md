# firehose-parquet

`fireparq`, the binary of this repository, streams blockchain blocks from
[StreamingFast Firehose](https://firehose.streamingfast.io/) v2 gRPC endpoints,
such as Pinax's, into **Delta Lake** tables: one table per chain table, with
Parquet data files partitioned by UTC day and a `_delta_log/`, on local disk or
S3. It writes finalized blocks only by default. The recommended deployment is a
final-only lake with one bucket per network and one continuous writer per
bucket. Ingestion is crash-safe: every flush commits all tables in one
protected transaction, and a restart finishes an interrupted one exactly once
before it streams again. DuckDB (`delta_scan`) and Polars (`scan_delta`) read
the tables directly, and `fireparq maintenance`, the same binary, compacts,
vacuums and checkpoints them beside the writer. `fireparq derive` derives
ERC-20 and native transfers and DEX events from an EVM lake. It also derives
balances directly from raw v2 Parquet and turns those observations
into [daily balance history](#evm-core-tables) for account lookups.

## Supported chains

| `--block-type` | Example `--network` → endpoint | Tables, columns and types | Notes |
|---|---|---|---|
| `evm` | `mainnet` → `eth.firehose.pinax.network:443` | [Raw EVM v2 schema](docs/schemas/evm.md) | [Execution and joins](docs/chains/evm-v2.md) · [Source coverage](docs/chains/evm.md) |
| `solana` | `solana-mainnet-beta` → `solana.firehose.pinax.network:443` | [Solana schema](docs/schemas/solana.md) | [Solana notes](docs/chains/solana.md). `--without-votes` drops `vote_transactions` |
| `bitcoin` | `btc` → `bitcoin.firehose.pinax.network:443` | [Bitcoin schema](docs/schemas/bitcoin.md) | [Bitcoin notes](docs/chains/bitcoin.md) |
| `beacon` | `mainnet-cl` → `eth-cl.firehose.pinax.network:443` | [Beacon schema](docs/schemas/beacon.md) | [Beacon notes](docs/chains/beacon.md) (fork coverage) |
| `cosmos` | no built-in name; `--endpoint https://mainnet.injective.streamingfast.io:443` | [Cosmos schema](docs/schemas/cosmos.md) | [Cosmos notes](docs/chains/cosmos.md) |
| `antelope` | `eos` → `eos.firehose.pinax.network:443` | [Antelope schema](docs/schemas/antelope.md) | [Antelope notes](docs/chains/antelope.md) |
| `near` | no built-in name; `--endpoint` of a NEAR Firehose (StreamingFast's no longer resolves) | [NEAR schema](docs/schemas/near.md) | [NEAR notes](docs/chains/near.md) |
| `sec` | no built-in name; `--endpoint` of a firesec ≥ 0.13.0 Firehose (SEC EDGAR filings, one block per 10-minute window) | [SEC schema](docs/schemas/sec.md) | [SEC notes](docs/chains/sec.md): shipped views, `parse_issues`, 13F units |
| `hypercore` | `hypercore` → `hypercore.firehose.pinax.network:443` (Pinax-served, not in the networks registry); data from block 846903317 (2026-01-01), the default start; earlier starts are refused | [HyperCore schema](docs/schemas/hypercore.md) | [HyperCore notes](docs/chains/hypercore.md): twelve tables by product family, `decimal(38,10)` amounts, decimal block ids, the data origin, views and cookbook |

> **Tip:** Use `--block-type auto` (the default) to auto-detect the chain from the Firehose stream's protobuf `type_url`.

The generated [schema reference](docs/schemas/README.md) lists every table,
column, Delta type and nullability. The [chain notes](docs/chains/README.md)
explain semantics, joins and queries. Select columns by name, not position: the
non-final `fork_step` and `stream_ordinal` are not always the last columns,
because later additions follow them on several Solana, Antelope and NEAR
tables.

The [Solana v1 design](docs/chains/solana.md#dataset-tiers) selects seven
finalized Raw tables with `--without-votes --include-failed-transactions`.
The [Core](docs/schemas/solana-core.md) and
[Protocols](docs/schemas/solana-protocols.md) jobs each read Raw directly.
Use a one-shot snapshot or [append bounded intervals](docs/chains/solana.md#incremental-core-and-protocols)
with `--incremental --max-blocks N`. Incremental Protocols also requires
a persistent local `--pool-index`.
The JSON export covers all three tiers.

## Raw EVM v2

**Starting with v2.3.0, every EVM build writes the same [23 raw tables](docs/schemas/evm.md).**
The writer reads Extended Firehose blocks, including failed transactions,
reverted changes, uncle headers, frame logs and both Keccak preimage maps.
Use `persisted IS TRUE` to select changes classified as durable.

For each network, rebuild into a **new empty root and its own cursor**.
Keep existing 25-table roots on their pinned 2.0–2.2 releases and v1 roots
on 1.x. The [new layout](docs/chains/evm-v2.md#gas-and-balance-replay)
retains transaction gas usage and the call evidence needed for balance
replay without storing the two per-event gas tables.

```sh
fireparq build --network mainnet --start-block 26049570 --stop-block 26049580 \
  --output ./output/mainnet-raw-v2
```

```mermaid
flowchart LR
    source["Extended EVM block"] --> headers["Blocks, transactions and uncles"]
    source --> receipts["logs · receipt events"]
    source --> frames["calls and system_calls"]
    frames --> logs["call_logs and system_call_logs"]
    frames --> hashes["Keccak preimages in both scopes"]
    frames --> changes["All observed changes"]
    changes --> durable["persisted IS TRUE"]
```

Read the [raw v2 guide](docs/chains/evm-v2.md) for join keys, SQL examples,
source limitations and the checks required before migrating readers.

## EVM Core tables

Each network has one Core root, separate from the raw lake and the
protocols root. Use **transfers** to follow a payment, **balances** to
inspect intraday changes and **balances_daily** to reconstruct holdings
at the close of a UTC day. Click a table name for its full schema and rules.

```mermaid
flowchart LR
    logs["Logs + transactions"] --> ercTx["erc20_transfers"]
    calls["Calls + transactions"] --> natTx["native_transfers"]
    blocks["Raw v2 Parquet<br/>transactions, frames and effects"] --> erc["erc20_balances"]
    blocks --> nat["native_balances"]
    erc --> ercD["erc20_balances_daily"]
    nat --> natD["native_balances_daily"]
    subgraph Core["Core root"]
        ercTx
        natTx
        erc
        nat
        ercD
        natD
    end
```

| Table | Unique key | Other columns |
|---|---|---|
| [`erc20_transfers`](docs/schemas/evm-core.md#erc20_transfers) | `block_num`, `block_index` | `block_id`, `timestamp`, `tx_hash`, `tx_index`, `log_index`, `ordinal`, `contract_address`, `from`, `to`, `amount`, `tx_from`, `tx_to`, `date` |
| [`native_transfers`](docs/schemas/evm-core.md#native_transfers) | `block_num`, `tx_index`, `call_index` | `block_id`, `timestamp`, `tx_hash`, `depth`, `ordinal`, `call_type`, `from`, `to`, `amount`, `tx_from`, `tx_to`, `date` |
| [`erc20_balances`](docs/schemas/evm-core.md#erc20_balances) | `block_num`, `contract_address`, `address` | `block_id`, `timestamp`, `amount`, `date` |
| [`native_balances`](docs/schemas/evm-core.md#native_balances) | `block_num`, `address` | `block_id`, `timestamp`, `amount`, `date` |
| [`erc20_balances_daily`](docs/schemas/evm-core.md#erc20_balances_daily) | `address`, `contract_address`, `valid_from` | `amount`, `valid_to`, `block_num`, `timestamp` |
| [`native_balances_daily`](docs/schemas/evm-core.md#native_balances_daily) | `address`, `valid_from` | `amount`, `valid_to`, `block_num`, `timestamp` |

All six schemas use non-null columns. Block numbers, indexes, `ordinal` and
`depth` are Delta `long`. Block time is a UTC `timestamp`. The partition
`date` and the interval bounds `valid_from` and `valid_to` are Delta `date`.
All other fields are `string`. Addresses and hashes use lowercase `0x` hex.
`amount` is an exact unsigned decimal integer in raw units.

### Reading a closing balance

Run the [balance projections](docs/derived-tables.md#core-balance-observations)
on a finalized raw v2 root with `DERIVE_BALANCES_ENDPOINT` unset.

```sh
fireparq derive core --source "$PWD/raw-v2" --output "$PWD/core" \
  --tables native_balances,erc20_balances
```

The default Core job still writes transfers. An explicit `--balances-endpoint`
selects direct Extended replay for comparison.
`fireparq derive daily` reads each balance table
independently, keeping the last observation for each completed UTC day.
Equal closes share one row. For example, if an account closes at 200 units
on November 1 and again on November 3, with no activity on November 2,
one interval covers all three days.

```mermaid
gantt
    title One account and token, four stored intervals
    dateFormat YYYY-MM-DD
    axisFormat %b %d
    tickInterval 1day
    section Closed days
    200 units :a, 2026-11-01, 2026-11-04
    500 units :b, 2026-11-04, 2026-11-06
    0 units   :c, 2026-11-06, 2026-11-08
    300 units :d, 2026-11-08, 2026-11-10
    section Open day
    Per block :active, e, 2026-11-10, 2026-11-11
```

The chart shows coverage through November 9. Use
`valid_from <= day AND day < valid_to` within the table's
[published coverage](docs/derived-tables.md#daily-balance-intervals).
November 7 returns **zero**. Before the first observation the balance
is unknown. An ongoing interval uses `9999-12-31` as its end. Use the
per-block table on the open day.

Daily Parquet files are ordered by account, then by contract for ERC-20,
then by newest interval first. These tables have no `date` partition.
The native table has no contract column. See the
[worker setup and DuckDB queries](docs/derived-tables.md#daily-balance-intervals).

## Lending and AAVE governance preview

Use [`fireparq derive lending`](docs/lending.md) to replay one
reviewed window from raw v2 into a fresh local Delta root. Every block
hash and the first parent are required. No markets run by default.
The [seven schemas](docs/lending-schemas.md) separate token closes from
the inputs used to calculate interest-bearing positions.

```mermaid
flowchart LR
    raw["Final raw v2 Delta tables"] --> check["Verify block hashes, receipts and calls"]
    cfg["Window and model parameters"] --> check
    check --> gov["Ethereum AAVE"]
    gov --> close["aave_governance_balances"]
    check --> lending["Aave V3 or Compound V2 / V3"]
    lending --> clock["lending_clocks"]
    lending --> state["lending_holder_basis and lending_global_state"]
    lending --> bindings["lending_epochs, lending_dependencies and lending_aliases"]
```

AAVE governance rows flag overlaps with the generic ERC-20 decoder.
Aave V3 scaled units, Compound V2 shares and Compound V3 signed principal
need the applicable market state and clock before valuation. These rows
stay separate from Core daily intervals.

## Other table schemas

- [Raw chain schemas](docs/schemas/README.md) cover all nine supported chain families.
- [EVM protocols](docs/schemas/evm-protocols.md#tables) lists all 106 DEX event schemas with their typed ABI parameters and [shared signatures](docs/derived-tables.md#the-protocols-tiers-tables).
- [HyperLiquid reference tables](docs/hypercore-reference.md#tables) cover the `hl_*` tables written by `fireparq hypercore-reference` in their own root.

## Features

- **Raw Delta Lake tables**, partitioned by `date` (`date=YYYY-MM-DD`) and read through their logs ([reading the tables](docs/reading-tables.md)).
- **Exactly-once crash recovery**: all-table transactions and an output authority under `.fireparq-ingest/` ([cursor and resume](docs/cursor-and-resume.md)).
- **One consistent schema across chains**: canonical identity columns on every table, checked Delta types and per-chain encodings ([output layout](docs/output-layout.md)).
- **Finalized output by default**; non-final streams write an append-only event history with a documented live view ([non-final streams](docs/non-final-streams.md)).
- **Failed transactions modeled explicitly** on every chain that has them ([failed transaction filtering](docs/chains/failed-transactions.md)).
- **Adaptive flushing**: an interval at the chain head, full-size files while catching up ([flush interval and catch-up](docs/cli.md#flush-interval-and-catch-up)).
- **Derived tables** include ERC-20 and native transfers, block and daily balances, and 106 DEX event tables for EVM protocols. Each table tracks its progress in its own Delta log ([derived tables](docs/derived-tables.md)).
- **Operations**: Prometheus metrics with `/health` and `/ready` ([metrics](docs/metrics.md)), and the maintenance job with example CronJobs ([Delta maintenance](docs/delta-maintenance.md)).

The [full feature list](docs/features.md) links each feature to its page.

## Install

Each GitHub release attaches the `fireparq` binary for Linux and macOS
(`x86_64` and `aarch64`), with build provenance attestations:

```bash
curl -LO https://github.com/pinax-network/firehose-parquet/releases/download/v2.11.2/fireparq-linux-x86_64.tar.gz
tar xzf fireparq-linux-x86_64.tar.gz
./fireparq-linux-x86_64/fireparq --version
```

Each release also publishes the image `ghcr.io/pinax-network/firehose-parquet`
to GitHub Container Registry, with `fireparq` as its entrypoint
([Docker](docs/getting-started.md#docker)); this release is tagged `2.11.2`,
`2.11`, `2` and `latest`. The writer runs it as `fireparq build`, the
[Delta maintenance](docs/delta-maintenance.md) job as `fireparq maintenance`
and the [derived tables](docs/derived-tables.md) job as `fireparq derive`.

To build from source, run `cargo install --path blocks`; the one binary
includes `fireparq maintenance`. See [Getting started](docs/getting-started.md)
for every archive and more examples.

## Quick start

Credentials are selected by endpoint provider ([authentication](docs/authentication.md)).
`--output` is the dataset root; `{chain}` names a directory after the
endpoint's chain name.

```bash
export PINAX_API_KEY=your-pinax-api-key

# Local: 1,000 Ethereum mainnet blocks into ./output/mainnet
fireparq build \
  --network mainnet \
  --start-block 20000000 \
  --stop-block 20001000 \
  --output './output/{chain}'

# S3: one bucket per network, the dataset at the bucket root. S3 output needs
# an explicit s3:// URI and both keys (AWS_ENDPOINT_URL_S3 for other stores).
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
fireparq build \
  --network mainnet \
  --start-block 20000000 \
  --stop-block 20001000 \
  --output s3://eth-v2-datasets
```

Without `--stop-block`, `build` keeps following finalized blocks, and a restart
resumes from the dataset's own authority. Read every table through its Delta
log, never by globbing its files. With DuckDB 1.5 or later:

```bash
duckdb -c "INSTALL delta; LOAD delta;
  SELECT count(*), min(block_num), max(block_num), min(date), max(date)
  FROM delta_scan('output/mainnet/blocks')"
```

With Polars (`pip install polars deltalake`):

```python
import polars as pl

blocks = pl.scan_delta("output/mainnet/blocks")
print(blocks.select(
    rows=pl.len(),
    first_block=pl.col("block_num").min(),
    last_block=pl.col("block_num").max(),
).collect())
```

[Reading the tables](docs/reading-tables.md) covers S3 reads, consistent reads
across tables and engine compatibility.

## Recommended deployment

A **final-only lake**: one bucket per network with the dataset at the bucket
root, one continuous final-only `build` per network (a single replica: a second
writer on the bucket fails with `bucket ownership is held`), and the
`fireparq maintenance` job hourly beside it, with a weekly full VACUUM.

```bash
OUTPUT=s3://eth-v2-datasets \
FLUSH_INTERVAL_SECS=60 \
METRICS_PORT=9102 \
fireparq build --network mainnet
```

[Recommended deployment](docs/deployment.md) has the settings, memory sizing,
alerts and Kubernetes notes, and
[`deploy/examples/delta-maintenance-cronjob.yaml`](deploy/examples/delta-maintenance-cronjob.yaml)
the maintenance CronJobs, and
[`deploy/examples/derive-cronjob.yaml`](deploy/examples/derive-cronjob.yaml)
the derived tables' CronJobs.

## Documentation

| Topic | Page | Covers |
|---|---|---|
| Using fireparq | [Getting started](docs/getting-started.md) | Install, `build` examples, Docker |
| | [Authentication](docs/authentication.md) | Provider-scoped Firehose credentials and explicit selectors |
| | [CLI reference](docs/cli.md) | Flags, network aliases, environment variables, flush sizing, the `inspect`, `validate`, `recovery`, `maintenance`, `derive`, `hypercore-reference` and `completions` subcommands |
| | [Non-final streams and reorgs](docs/non-final-streams.md) | `--final-blocks-only=false`, `fork_step`, `stream_ordinal`, the canonical live view |
| | [Features](docs/features.md) | The full feature list |
| Output and schemas | [Output layout](docs/output-layout.md) | Dataset root and `{chain}`, directory tree, single-network buckets, identity columns, encodings, file metadata |
| | [Reading the tables](docs/reading-tables.md) | DuckDB and Polars reads, the frontier rule, engine compatibility |
| | [Schema reference](docs/schemas/README.md) | Every table, column, Delta type and nullability (generated), the derived tables' included |
| | [Derived tables](docs/derived-tables.md) | `fireparq derive core` for transfers and block balances, `fireparq derive daily` for historical balances and `fireparq derive protocols` for DEX events. Includes coverage, progress, maintenance and queries |
| | [Swaps and pools](docs/swaps.md) | `fireparq derive swaps` writes `swaps` and `pools` from decoded DEX events |
| | [Partition vocabulary](docs/partition-vocabulary.md) | The `date=YYYY-MM-DD` key, and the layouts and commands it replaced |
| Chain-specific notes | [Chain notes](docs/chains/README.md) | Index of the chain pages |
| | [Failed transaction filtering](docs/chains/failed-transactions.md) | Flags, failure conditions and outcome columns per chain |
| | [EVM](docs/chains/evm.md), [Solana](docs/chains/solana.md), [Bitcoin](docs/chains/bitcoin.md), [Beacon](docs/chains/beacon.md), [Cosmos](docs/chains/cosmos.md), [Antelope](docs/chains/antelope.md), [NEAR](docs/chains/near.md), [SEC](docs/chains/sec.md), [HyperCore](docs/chains/hypercore.md) | Joins, ordering and example queries per chain |
| Operations | [Recommended deployment](docs/deployment.md) | Final-only lake, one writer per network, settings and alerts |
| | [Cursor and resume](docs/cursor-and-resume.md) | Output authority, crash recovery, S3 cursors, ownership, shutdown |
| | [Parallel backfill](docs/parallel-backfill.md) | `fireparq backfill`: fill a new dataset's history with one `build` per block range, then seal it |
| | [Delta maintenance](docs/delta-maintenance.md) | `fireparq maintenance`: compaction in the writer's row order, VACUUM, checkpoints, CronJobs |
| | [HyperLiquid reference tables](docs/hypercore-reference.md) | `fireparq hypercore-reference`: HyperLiquid `/info` names and labels as `hl_*` Delta tables beside a HyperCore lake, their views and joins, CronJobs |
| | [Prometheus metrics](docs/metrics.md) | Metrics, `/health` and `/ready` |
| | [Network registry integration](docs/network-registry-integration.md) | Built-in `--network` aliases (registry and internal Pinax list), provider policy, endpoint check |
| Design and audit | [Delta Lake design](docs/design/delta-lake.md) | The v1.0.0 Delta Lake output design (#643) |
| | [Audit records](docs/audit/README.md) | Implementation and validation records of the September 2026 audit (#463) |
| Development | [Development](docs/development.md) | Build and test, repository structure, CLI architecture |
| | [Repository navigation](docs/repo-navigation.md) | Module map, data flow and where to edit |
| Releases | [v2.11.2](docs/releases/v2.11.2.md), [v2.11.1](docs/releases/v2.11.1.md), [v2.11.0](docs/releases/v2.11.0.md), [v2.10.1](docs/releases/v2.10.1.md), [v2.10.0](docs/releases/v2.10.0.md), [v2.9.0](docs/releases/v2.9.0.md), [v2.8.0](docs/releases/v2.8.0.md), [v2.7.0](docs/releases/v2.7.0.md), [v2.6.1](docs/releases/v2.6.1.md), [v2.6.0](docs/releases/v2.6.0.md), [v2.5.0](docs/releases/v2.5.0.md), [v2.4.0](docs/releases/v2.4.0.md), [v2.3.2](docs/releases/v2.3.2.md), [v2.3.1](docs/releases/v2.3.1.md), [v2.3.0](docs/releases/v2.3.0.md), [v2.2.0](docs/releases/v2.2.0.md), [v2.1.0](docs/releases/v2.1.0.md), [v2.0.0](docs/releases/v2.0.0.md), [v1.11.1](docs/releases/v1.11.1.md), [v1.11.0](docs/releases/v1.11.0.md), [v1.10.0](docs/releases/v1.10.0.md), [v1.9.0](docs/releases/v1.9.0.md), [v1.8.0](docs/releases/v1.8.0.md), [v1.7.0](docs/releases/v1.7.0.md), [v1.6.0](docs/releases/v1.6.0.md), [v1.5.1](docs/releases/v1.5.1.md), [v1.5.0](docs/releases/v1.5.0.md), [v1.4.0](docs/releases/v1.4.0.md), [v1.3.1](docs/releases/v1.3.1.md), [v1.3.0](docs/releases/v1.3.0.md), [v1.2.0](docs/releases/v1.2.0.md), [v1.1.2](docs/releases/v1.1.2.md), [v1.1.1](docs/releases/v1.1.1.md), [v1.1.0](docs/releases/v1.1.0.md), [v1.0.7](docs/releases/v1.0.7.md), [v1.0.6](docs/releases/v1.0.6.md), [v1.0.5](docs/releases/v1.0.5.md), [v1.0.4](docs/releases/v1.0.4.md), [v1.0.3](docs/releases/v1.0.3.md), [v1.0.2](docs/releases/v1.0.2.md), [v1.0.1](docs/releases/v1.0.1.md), [v1.0.0](docs/releases/v1.0.0.md) | Release notes; v1.0.0 has the [upgrade guide](docs/releases/v1.0.0.md#upgrade-guide-read-first) from v0.7 |
| | [Unreleased](docs/releases/unreleased.md), [all releases](docs/releases/) | Changes since the last release, and older notes |

## License

[MIT](LICENSE)
