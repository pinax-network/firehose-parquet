# Derived tables

`fireparq derive` reads a finalized EVM lake and writes public Delta tables to
separate Core and Protocols roots. Optional balance replay uses a third,
private root. The raw lake stays read-only.

| Job | Output root | Tables |
|---|---|---|
| `fireparq derive core` | Core | Two transfer tables, plus two per-block balance tables from Extended Firehose or [private Parquet inputs](#parquet-balance-replay) (#745) |
| `fireparq derive inputs` | Private | Optional `balance_inputs` for repeatable balance derivation from Parquet |
| `fireparq derive daily` | Same Core root | Two [daily balance tables](#daily-balance-intervals) derived from the corresponding per-block observations |
| `fireparq derive protocols` | Protocols | [One table per DEX event signature](#the-protocols-tiers-tables) (#762) |

Run each job on a schedule like [`fireparq maintenance`](delta-maintenance.md).
See the [Kubernetes CronJob example](../deploy/examples/derive-cronjob.yaml).
A run takes no lock. Each table change uses a conditional write of its next
log entry, and the next run continues from committed progress.

```
fireparq derive core [OPTIONS]
fireparq derive inputs [OPTIONS]
fireparq derive daily [OPTIONS]
fireparq derive protocols [OPTIONS]
DERIVE_SOURCE=s3://eth-v1-datasets DERIVE_OUTPUT=s3://eth-core-v1-datasets fireparq derive core --balances-endpoint https://eth.firehose.pinax.network:443
DERIVE_SOURCE=s3://eth-v1-datasets DERIVE_OUTPUT=s3://eth-core-v1-datasets fireparq derive daily
DERIVE_SOURCE=s3://eth-v1-datasets DERIVE_OUTPUT=s3://eth-protocols-v1-datasets fireparq derive protocols
```

The [daily job](#daily-balance-intervals) has its own interval layout,
progress records and scheduling rules. The block-based jobs (`core`,
`inputs` and `protocols`) share a plan. They follow the newest blocks first, then work
back through history. [The protocols job](#the-protocols-job) describes the
differences between them.

## Tables

| Table | Decoder version | Key | One row per | Derived from |
|---|---|---|---|---|
| `erc20_transfers` | 1 | `(block_num, block_index)` | ERC-20 `Transfer(address,address,uint256)` receipt log of a successful transaction | `logs`, joined to `transactions` |
| `native_transfers` | 1 | `(block_num, tx_index, call_index)` | `CALL` or `CREATE` of a successful transaction that moved a non-zero value and whose effects were kept, root calls included | `calls`, joined to `transactions` |
| `erc20_balances` | 2 | `(block_num, contract_address, address)` | Inferred token balance of a holder at block end | `blocks` and Extended Firehose traces |
| `native_balances` | 1 | `(block_num, address)` | Final persisted native balance of an affected account | `blocks` and Extended Firehose traces |
| `erc20_balances_daily` | 1 | `(address, contract_address, valid_from)` | Interval of equal ERC-20 closes for a holder and token | `erc20_balances` |
| `native_balances_daily` | 1 | `(address, valid_from)` | Interval of equal native closes for an account | `native_balances` |

The generated [EVM core schema reference](schemas/evm-core.md) lists every
column, its Delta type and source, and the rules that govern each row. The
transfer rules follow.

- An ERC-20 row is a log whose `topic0` is the `Transfer` signature, with
  exactly three topics (four topics is an ERC-721 transfer), a 20-byte
  `address`, `topic1` and `topic2` of 32 bytes each starting with 12 zero
  bytes, and `data` of exactly 32 bytes, in a transaction whose `status` is
  `SUCCEEDED`. Zero amounts, mints (from the zero address), burns (to the
  zero address) and transfers to self are rows.
- A native row is a call whose `call_type` is `CALL` or `CREATE` (a `CREATE2`
  is a `CREATE`), whose `value` is not `0`, and whose `status_failed`,
  `status_reverted` and `state_reverted` are all false, in a successful
  transaction, with a 20-byte `caller` and `address`. `DELEGATE`, `CALLCODE`
  and `STATIC` calls move nothing, whatever `value` they carry. The root call
  is a row like any other; the transaction's own `value` is the root call's
  and never a second row.
- A candidate whose transaction is not in `transactions` fails the date. So
  does a byte value a rule reads that is not `0x` hex (an `address`, `topic1`,
  `topic2` or `data` of `erc20_transfers`, a `caller` or `address` of
  `native_transfers`), or a NULL in a column the raw lake declares NOT NULL,
  once the rules reach it: in a candidate no earlier rule rejected. A
  candidate an earlier rule rejected is counted under that rule, whatever the
  values it was not read for hold (`native_transfers` reads `address` as hex
  only when `caller` is 20 bytes). A value no rule reads is copied as it is,
  as text: `block_id`, `tx_hash` and the transaction's `from` and `to` are
  not checked as hex. No row is ever derived with a NULL in place of a value
  the rules could not read.

Each `date` line counts the candidates and the rejected rows by rule
(`rejected`), so a rule that starts rejecting rows shows in the output. On
Ethereum's 2026-11-28, 621,377 of 4,198,408 ERC-20 candidates were rejected by
`topics` (ERC-721 transfers) and none by any other rule.

### Core balance observations

By default the lake supplies both transfer tables. Set
`--balances-endpoint` (`DERIVE_BALANCES_ENDPOINT`) to enable all four tables
of `derive core`, or run just the balance pair alongside the transfer job.

```sh
fireparq derive core --source s3://eth-v1-datasets --output s3://eth-core-v1-datasets \
  --tables erc20_balances,native_balances \
  --balances-endpoint https://eth.firehose.pinax.network:443 --concurrency 1
```

Use the network's final Extended Firehose endpoint. The normal
[Pinax credentials](authentication.md) are selected by destination.
Raw tables alone omit details such as frame-local logs and original message
lengths. The job reads original protobuf bytes for the lake's
pinned range and checks each block's number, hash and time against the lake.
Missing blocks, base detail, a different fork or a truncated stream fail
the step without committing it. The two tables share one stream whenever
their ranges agree. A refusal by one projection leaves the other free to
commit. No RPC calls or token lists are needed.

On BSC and Base the Extended payload can carry a whole-second header
while the Firehose metadata and lake include milliseconds. When the
header time differs, the job verifies the exact millisecond remainder
against the [BSC mix hash](https://github.com/bnb-chain/bsc/blob/26d60afe34077c39b428c79a51f1e3b4dfb669d7/core/types/block.go#L161-L173)
or the [BaseTime deposit](https://github.com/base/base/blob/a84a0011235137ca26cb48a72f1a37489d0d00aa/crates/common/consensus/src/base_time.rs#L77-L150).
On Base only the system deposit at transaction index 1 can supply the
remainder, in 200 ms increments. Older ranges where all three times
already agree retain their original precision. Balance rows always use
the lake timestamp.

The [pinned upstream code](https://github.com/pinax-network/substreams-evm-balances/tree/2e30091816d1d9b01732bb2ce540aaf376b896d0)
provides both rules. `native_balances::project` (0.7.12) resolves persisted
changes including gas effects of failed transactions, block rewards and
withdrawals. `erc20_balances::run_sized` (0.7.7) infers balances from
transfers and persisted storage, using the delivered block size. It omits
uncertain observations. Neither table sums transfers.

`amount` is the absolute end-of-block value in raw units as an exact
unsigned decimal string. An observed zero is a row. A missing row says
nothing about the balance. For the last observation of an account, filter
by `address` and, for ERC-20, `contract_address`, then order by
`block_num DESC`. A partial backfill can leave older observations unknown.

Add these tables to the existing core bucket's write, read and maintenance
policies and catalog inventory before enabling the job. An initial backfill
replays historical blocks over the network and can incur provider charges.
Use `--max-dates 0` to follow only the head and measure a full date before
increasing concurrency. The time budget is checked between dates. The
transfer timing measurements below do not cover replay.

### Parquet balance replay

For repeated projections, capture the extra raw inputs to a **private Delta
root**. Keep the root disjoint from the lake and the public outputs. An
existing private storage prefix works if its policy restricts access to the
workers. The command does not create a bucket or change access policies.

```sh
fireparq derive inputs --source /lake/mainnet --output /private/mainnet \
  --balances-endpoint https://eth.firehose.pinax.network:443 \
  --concurrency 1 --max-dates 1

fireparq derive core --source /lake/mainnet --output /lake/mainnet-core \
  --balance-inputs /private/mainnet --tables native_balances,erc20_balances
```

```mermaid
flowchart TD
    blocks["Raw blocks<br/>number, hash, time, detail"] --> capture
    stream["Final Extended stream"] --> capture["Capture and check both projections"]
    changes["Raw balance_changes, system_balance_changes, system_calls"] --> capture
    capture --> inputs["Private balance_inputs<br/>one row per block"]
    changes --> native["Final persisted change by account"]
    inputs -->|"Corrections + digest"| native
    maps["Shared raw keccak_preimages when present"] --> capture
    maps --> token["ERC-20 projection"]
    inputs -->|"Frames, Keccak digest or inline data, version, original length"| token
    blocks --> check["Match lake block and verify result"]
    native --> check
    token --> check
    check --> core["Core balance tables"]
```

**Backfill.** Run `inputs` first. The existing `blocks` table supplies the
reference block and requires no rebuild. The delivered protobuf length is
different from the chain's block size. It and the producer version are
captured alongside the missing call data. The capture needs one final
Extended stream for both projections, including for newly ingested blocks.
Re-running follows the head and fills older dates newest first, continuing
from committed progress. `--max-dates 1` allows one historical date plus
head work. `--max-dates 0` follows the head only. The time limit is checked
between dates. Rollovers keep append files to avoid downloading yesterday
again. A failed uncommitted step, a low-date refill or a decoder rebuild
can read those blocks again.

**Replay.** Name either balance table or both. Run transfers separately.
The consumer works without Firehose credentials. It pins the private table
to the raw `blocks` Delta ID, chain and family. It processes only overlapping
coverage and checks block number, hash and timestamp in order, including
blocks with no observations. The table report shows the available head in
`balance_inputs_frontier`. The `source_frontier` and lag fields still track
the raw lake, so stalled capture remains visible. Wait for the capture to cover existing Core
progress before switching an existing worker. A new lake needs a fresh
capture. Both capture and replay reject `--adopt-source`. Missing or mismatched inputs
fail the affected step. There is no automatic fallback to a live endpoint.
The daily job continues to read the same two Core tables.

**Recovery.** A retry fills uncommitted ranges. It cannot recreate an
object missing from an already committed snapshot. Restore the exact
private object from backup or capture into a fresh private root and switch
after checking its coverage. Leave the original Delta log intact.

**Decoder upgrade.** ERC-20 v0.7.7 checks the complete transfer and approval
arguments, call flags and checkpoint preimages. The per-block ERC-20 decoder
advances to version 2 and rebuilds by date. The native decoder stays at 1.
Capture version 2 inputs before replay. A version 1 capture cannot prove it
retained all the evidence required by the new rules. Use a fresh private
prefix and verify its coverage before switching readers.

**Private schema.** Version 2 of `balance_inputs` has one non-null row per
block, keyed by `block_num` and partitioned by UTC `date`. Files contain at
most 256 blocks with at most 16 per row group.

| Column | Delta type | Meaning |
|---|---|---|
| `block_num`, `block_id`, `timestamp`, `date` | long, string, timestamp, date | Final lake block identity and UTC date |
| `native_corrections` | binary | Empty bytes for agreement. Otherwise a JSON map of account to decimal amount or null for removal |
| `native_digest` | binary | SHA-256 over block identity, raw reduction, corrections and expected native rows |
| `producer_version`, `encoded_length` | long | Extended producer version and delivered block protobuf byte count |
| `erc20_frames` | binary | Reduced EVM protobuf preserving projection-specific call structure, writes, logs and ordering |
| `keccak_preimages` | binary | SHA-256 of the shared raw transaction maps, or inline call-scoped evidence on a lake without those tables |
| `erc20_digest` | binary | SHA-256 over block identity, ERC-20 inputs and expected token rows |

Native replay reads the three raw change and system tables, selects the
last persisted non-no-op change per account by ordinal and applies the
sparse differences observed against the upstream projection. A zero is
retained. This accounts for cases such as failed-transaction gas effects
where the raw persistence flag alone is insufficient. Native-only reads
skip the ERC-20 payload. Token-only reads skip the native source tables.

**Shared Keccak maps.** On a lake with the [raw Keccak tables](https://github.com/pinax-network/firehose-parquet/pull/774),
capture compares every `keccak_preimages` entry with the Extended payload,
including empty inputs and calls unrelated to token activity. The private
column stores a 32-byte digest per block, including blocks with no pairs.
Replay restores maps by block identity, transaction index and call index.
Missing, extra, duplicated or changed entries fail the check. The projection
does not use system preimages. Keep failed transactions enabled. Capture
requires the original transaction maps to use unprefixed lowercase hash keys
and unprefixed hex values. It rejects keys whose normalization would change
the decoder's case-sensitive lookup behavior. Native-only replay
does not scan either Keccak table.

On older lakes without the tables, capture retains the inline 32- and
64-byte evidence needed by the pinned projection. This includes checkpoint
array roots. If filtering would empty a Base B-20 candidate's nonempty map,
the private frame keeps one original pair because any entry rules out the
precompile inference. Both paths reconstruct the call-scoped maps and run the same Rust
projection with the **original** delivered length. A mismatch with the
projection of the original block prevents capture. The digests detect
drift or corruption on replay. Restrict writes to trusted capture workers.
This format is specific to the pinned rules. A projection upgrade needs a
fresh review of the retained fields and a versioned rebuild if they change.

### Daily balance intervals

For an account's holdings on a completed UTC date, use
[`erc20_balances_daily`](schemas/evm-core.md#erc20_balances_daily) or
[`native_balances_daily`](schemas/evm-core.md#native_balances_daily). Both
live alongside their inputs. An ERC-20 query needs only the ERC-20 table.
There is no contract column in the native table. Amounts stay in raw units.

Run the daily job after [the per-block balance job](#core-balance-observations).
Pass the same raw lake and Core root. The daily job checks coverage against
the lake's `blocks` and reads balance observations from the Core root.
It needs no Firehose endpoint, token list or price feed.

```sh
fireparq derive daily --source s3://eth-v1-datasets --output s3://eth-core-v1-datasets \
  --tables erc20_balances_daily,native_balances_daily --max-dates 7
```

The two tables advance independently. Omit `--tables` to select both and
skip missing inputs. Name one table to maintain it alone. A named table
with a missing input fails. A combined run processes ERC-20 before native
and shares a single `--max-seconds` budget. For independent time budgets,
schedule two workers with one table each.

Expand the Core bucket's read, write, catalog
and maintenance policies for both new table directories before scheduling.

#### From blocks to intervals

For each account (and token contract for ERC-20), take the observation
with the highest `block_num` on the day. A day without an observation
carries the last observed close forward. The result is a history of
observed balances, subject to the [projection limits](#core-balance-observations).
Before the first observation the amount is unknown. An observed zero
remains a row, including when the account later holds the asset again.

```mermaid
flowchart TD
    head["Pinned per-block coverage"] --> closed{"Day complete and sealed?"}
    closed -->|No| wait["Leave intraday observations in the block table"]
    closed -->|Yes| last["Take the last observation per account and asset"]
    last --> compare{"Compare with the adjacent closing balance"}
    compare -->|First observation| first["Start an interval"]
    compare -->|Equal| same["Keep a single interval"]
    compare -->|Changed| split["End the earlier interval and start the next"]
    first --> publish["Commit rows and coverage together"]
    same --> publish
    split --> publish
```

For example, these rows describe one account and asset through November 9.
On November 3, an intraday change to 250 and back to 200 leaves the first
interval intact.

| `amount` | `valid_from` | `valid_to` | Covered days in this snapshot |
|---:|---|---|---|
| 300 | 2026-11-08 | 9999-12-31 | Nov 8–9 |
| 0 | 2026-11-06 | 2026-11-08 | Nov 6–7 |
| 500 | 2026-11-04 | 2026-11-06 | Nov 4–5 |
| 200 | 2026-11-01 | 2026-11-04 | Nov 1–3 |

`block_num` and `timestamp` identify the closing observation that **began**
the interval. For example, the first interval in time refers to November 1
even though the account was also observed on November 3.

#### Coverage and scheduling

Each daily table stores the inclusive first and last covered UTC dates as
Delta application transactions `fireparq-daily:from` and
`fireparq-daily:through`. The versions count days since 1970-01-01. A
reader must check those bounds on the **same snapshot** it queries. An
active interval's `9999-12-31` is an exclusive upper bound that means no
later close has changed the amount. It gives no coverage beyond `through`.
When reading both tables, use the intersection of their covered dates.

The job resolves the date of the input's finalized head against the lake.
That date stays open even after midnight on the worker's clock. The first
run starts with the newest closed date. Subsequent runs add newly completed
dates first, then extend history backwards one day at a time. The covered
range stays contiguous. Earlier observations can extend or split the first
interval of an account. Until backfill catches up, a missing holding may
simply predate the covered range.

For example, version 12 of the ERC-20 daily table might be a daily commit
covering November 1–9. If its JSON entry is retained, inspect that exact
commit in DuckDB before using the snapshot in the next example.

```sql
SELECT txn.appId AS bound, DATE '1970-01-01' + txn.version::INTEGER AS day
FROM read_json(
  '/lake/mainnet-core/erc20_balances_daily/_delta_log/00000000000000000012.json',
  format = 'newline_delimited',
  columns = {txn: 'STRUCT(appId VARCHAR, version BIGINT)'}
)
WHERE txn.appId IN ('fireparq-daily:from', 'fireparq-daily:through');
```

Use the **daily table's own Delta version** in the query. The log line's
`input_version` refers to the per-block source. For a maintenance commit
or a cleaned-up JSON entry, read the two transactions from the Delta
snapshot, including its checkpoint. Only serve a date when both bounds
are available and include it.

Each date and its coverage are published in one conditional Delta commit,
including days with no new rows. `--max-dates` counts **all** dates
per table in either direction, and `0` checks inputs without processing
dates. `--max-seconds` limits the run between dates. The job rejects
`--adopt-source`. A `pending_seal` line means `derive core` still has
incremental files to merge for that date. Check each `table` line's
`from`, `through` and `next_date` even on a successful run. A cap or a
pending seal can leave work for the next run.

The daily table records the identity and decoder version of its per-block
input. The `fireparq-daily:manifest` transaction fingerprints the input
files already covered. A replaced input date, even after a successful Core
refill, can change later intervals. The job stops on a mismatch. Check the
input and rebuild the affected daily history from a consistent source
before relying on it again. A failed run exits 1. Configuration errors
exit 2.

#### Account lookups in DuckDB

Replace the example root, snapshot version and address. For the sample
coverage above, this filter selects the balance at the **end** of November 7
for every observed token, including zero balances.

```sql
LOAD delta;
CREATE OR REPLACE VIEW wallet_intervals AS
SELECT contract_address, amount, valid_from, valid_to
FROM delta_scan('/lake/mainnet-core/erc20_balances_daily', version = 12)
WHERE address = '0x1234567890123456789012345678901234567890';

SELECT contract_address, amount
FROM wallet_intervals
WHERE valid_from <= DATE '2026-11-07' AND DATE '2026-11-07' < valid_to;
```

To plot a series, expand just the requested window. A left join keeps
unknown days as NULL. Filtering the token in the join preserves those days.

```sql
WITH days AS (
  SELECT d::DATE AS day
  FROM generate_series(DATE '2026-11-01', DATE '2026-11-09', INTERVAL 1 DAY) AS dates(d)
)
SELECT day, amount
FROM days LEFT JOIN wallet_intervals
  ON contract_address = '0xabcdefabcdefabcdefabcdefabcdefabcdefabcd'
 AND valid_from <= day AND day < valid_to
ORDER BY day;
```

For native balances use `native_balances_daily` at its own covered snapshot
and omit `contract_address` from both the projection and join. For an
intraday lookup, start with the previous covered close and apply the
per-block observations through the requested block. If the daily table
lags, include every intervening block since that close.

#### Parquet layout

Daily tables have no `date` partition. An interval that starts years
before a query can still cover the requested day. Within a file, rows sort
by `address`, then `contract_address` for ERC-20, then `valid_from DESC`.
Use an equality predicate on the lowercase account address so the reader
can use exact Delta address bounds to skip unrelated files. Parquet uses
ZSTD level 3 and row groups of at most 65,536 rows. The Bloom filters
cover `address` on both tables and `contract_address` on ERC-20 only.
The native schema omits the contract entirely.

The file target is the smaller of `--file-rows` and 262,144 rows.
The writer finishes the current account before starting the next file,
so an unusually large account can exceed the target. Delta's
`fireparq.derive.kind` tag distinguishes two sets of files.

- **`boundary`** files hold the first and ongoing intervals for each key.
  When there is only one interval, it appears once. A later close can
  end the ongoing interval. Older observations from a backfill can move
  the first interval's start. The worker reads affected address ranges
  and replaces a boundary file only when its rows change.
- **`history`** files hold the intervals between those two ends. Adding
  days at either end leaves the existing interior files in place.

Read both sets together via the Delta snapshot. The file split is internal
to each table. Memory use depends on the number of distinct keys in a
day's observations and the size of the boundary file being merged.

### The protocols tier's tables

`fireparq derive protocols` derives a second tier, `protocols` (#762), into a
root of its own: never the lake's, and not the core tier's. The
[EVM protocols schema reference](schemas/evm-protocols.md) lists its tables,
generated from their specifications as the core tier's is.

Each table holds the typed parameters of one event signature from the lake's
`logs`. Names follow `<protocol>_<contract>_evt_<event>`, for example
`uniswap_v3_pool_evt_swap`. The 80 tables cover the EVM events in
[substreams-evm-dex](https://github.com/pinax-network/substreams-evm-dex/tree/d8c3634/dex)
at `d8c3634`, using the ABIs in `substreams-abis` v2.0.0 and the exclusions
in [#762](https://github.com/pinax-network/firehose-parquet/issues/762).

| Protocol | Tables | Coverage |
|---|---:|---|
| Uniswap V1 to V4 | 25 | Factory, Exchange, Pair, Pool and PoolManager events, including V3 `SetFeeProtocol` and V4 `ProtocolFeeUpdated` |
| Aerodrome | 6 | Pool swaps, reserves, burns, fees, claims and factory pool creation |
| Balancer V3 | 5 | Vault swaps, liquidity changes, pool initialization and registration |
| Bancor | 15 | Conversions, liquidity changes, activation, `TokenRateUpdate`, registry and factory events |
| CoW Protocol | 5 | GPv2 settlement, trades, interactions, invalidations and pre-signatures |
| Curve | 16 | StableSwap and CryptoSwap pools and factories, including `ClaimAdminFee` |
| DODO V2 | 1 | RouteProxy order history |
| Kyber Elastic | 1 | Reinvestment token burns |
| Trader Joe | 5 | Liquidity Book swaps, bin deposits and withdrawals, composition fees and pair creation |
| WOOFi | 1 | WooPP V2 swaps |

- A row requires a successful transaction, the signature hash as `topic0`,
  one more 32-byte topic per indexed parameter and a 20-byte emitter.
  The ABI decoder checks widths, sign extension, boolean values and byte
  padding. Offsets must point to contiguous tails in declaration order.
  Invalid lengths, overlapping tails and trailing data reject the log.
- Matching includes forks. Use `contract_address` to identify the emitter.
  Aerodrome's `Mint` goes to `uniswap_v2_pair_evt_mint`. Kyber Elastic's
  `Swap`, `Mint`, `Burn`, `Flash`, `Initialize` and `PoolCreated` share the
  corresponding Uniswap V3 tables. An event alone does not prove that a
  protocol deployed on a network.
- The tables omit Tron-only events and the admin list in #762. They include
  the Uniswap fee settings because no swap states the protocol's share.
  V4's `Swap.fee` is the whole fee. Rows carry no pool state, token metadata
  or prices. Curve array lengths are part of the ABI, so a `uint256[3]`
  signature only captures the three-coin variant.
- The columns are the log's identity (`block_num`, `block_id`, `timestamp`,
  `tx_hash`, `tx_index`, `log_index`, `block_index`, `ordinal`),
  `contract_address`, the event's parameters in the ABI's order under their
  names in snake_case (`sqrtPriceX96` is `sqrt_price_x96`), then `tx_from`
  and `tx_to`. The key is `(block_num, block_index)`, as `erc20_transfers`'.
- An `address`, `bytes4`, `bytes32` or `bytes` is a `string` of `0x` and lowercase hex. A
  `uint8` to `uint56` or an `int8` to `int64` is a `long`. A wider integer is
  a `string` holding the exact decimal number, with `-` before a negative
  one. A `long` cannot hold every `uint64`.
- A `bool` is a Delta `boolean`. Fixed and variable arrays retain typed,
  non-null elements in ABI order. Balancer's `PoolRegistered` uses an array
  of token configuration structs and three named structs for the roles,
  hooks and liquidity settings. Trader Joe's packed amounts stay in hex.
- The failures of a date are the core tier's: a candidate without its
  transaction, a value a rule reads that is not `0x` hex, a NULL in a column
  the lake declares NOT NULL.

### The protocols job

`fireparq derive protocols` is the core job over the protocols tier's tables:
the rounds, the progress records, the commits, the settings, the lines and
the exit statuses are those of the rest of this page. What differs:

- **Every table is created, and a table may stay empty.** A run creates each
  table it derives before it reads a row for it. A table whose event the lake
  does not hold (no contract of the network emits it, or none has yet) is an
  empty Delta table: a log with its progress records, and no data file. Its
  head, its low date and its backfill advance as any table's, by commits that
  add no file, and its `date` lines say `"rows":0,"files":0`. A reader gets
  the table's columns and no row. Whatever lists the tier's tables for people
  (a catalog, a website) and should show only tables with rows has to ask for
  a data file: a table's directory and its log exist either way.
- **A root per tier.** `--tables` selects among the job's own tables; a table
  of the other tier is a `config_error` that names the job that derives it.
  Nothing ties the tables of two tiers together, so nothing refuses one
  output root for both jobs. Give each its own all the same: a bucket, its
  policy and its maintenance job are then those of one set of tables.
- **The lines.** The `start` line has `"mode":"protocols"`, a `run_id` that
  starts with `protocols-`, and the job's 80 tables. Each table has the
  property `fireparq.derive.tier` = `protocols` (`core` on a core table).
- **The source.** It reads `blocks`, `transactions` and `logs`, never
  `calls`.
- **Bloom filters** are on `tx_hash`, `contract_address` and every `address`
  and `bytes32` parameter of the table's event (a pool's `id`, a `sender`, a
  `token0`); not on `tx_from` and `tx_to`.
- **One read per matching block range.** Tables that need the same blocks
  share the reads of `logs` and `transactions`. A per-batch index of
  `topic0` values sends each event decoder its candidate rows in source
  order. Each table commits independently in the
  [order of the run](#what-a-run-does).
  - A table that is somewhere else (a release added it, `--tables` derived it
    alone, a step of it failed) is read for by itself until its next step
    reads what the others' does.
  - What the read finds wrong is wrong for every table of it: a file gone a
    second time, a missing column, rows out of order (the order is asserted
    on the logs read, those of all the tables). Rows that one table's rules
    cannot derive fail that table's step alone, and the others are derived.
  - Each table's `date` line counts the read it shares in its `seconds`, so
    the `seconds` of the tables of one step do not add up to the time the
    step took.
- **Adding events to an existing root.** Keep the existing protocols
  bucket and namespace. Expand the bucket and gateway policies first and
  include the new tables in `DERIVE_TABLES` if set, in the maintenance
  jobs' `LAKE_TABLES`, and in the catalog sync. The job creates all 80
  logs even on networks where only a few tables have rows. Configure
  the sync to register each table only after its first data file.
  New tables begin on the open day and backfill newest first. Existing
  tables keep their decoder versions and progress.
- **Sizing.** A shared scan can hold one writer for each active table per
  date in flight. Measure memory and time with the expanded set at
  `--concurrency 1` before increasing it. The [measurements
  below](#measured-on-ethereum-base-and-bsc) are for the core job.

## Coverage and limits

- **Not a ledger.** `native_transfers` holds the value that calls moved. What
  moves the native currency outside a call is not a row: gas fees and their
  payment to the block producer, block and validator rewards, beacon-chain
  withdrawals, `SELFDESTRUCT` payouts, the mint of an OP Stack deposit (the
  deposit shows only as its `from -> to` value call), and BSC's move of
  collected fees to the validator (a balance change; the validator reward
  deposit of BSC's system transaction is a call, and a row). A balance
  rebuilt from transfers alone can miss these effects. Use `native_balances`
  for observations or inspect `balance_changes` and `system_balance_changes`
  ([EVM notes](chains/evm.md)). Arbitrum, whose ArbOS moves ETH outside EVM
  calls, has not been checked.
- **A call to itself** is a row with `"from" = "to"`, and so is an ERC-20
  transfer to self.
- **`tx_to` of a contract creation** is the created contract, as Firehose
  records it, where JSON-RPC and most explorers give NULL.
- **Hex is lowercase**, with a `0x` prefix, and comparisons are case-sensitive:
  a checksummed address matches nothing. Lowercase what you compare
  (`lower('0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2')`).
- **`from` and `to` are SQL keywords**: quote them, `"from"` and `"to"`.
  `SELECT from, to FROM erc20_transfers` is a parser error.
- **`amount` is an exact decimal string** of up to 78 digits (a uint256). Cast
  it to `BIGNUM` in DuckDB to add, sum, compare or sort it
  (`sum(amount::BIGNUM)` is exact). `UHUGEINT` overflows: 26 ERC-20 amounts of
  Ethereum's 2026-11-28 are above 2^128, and `amount::UHUGEINT` stops the
  query (`TRY_CAST` gives NULL). `ORDER BY amount` and `max(amount)` compare
  text: on that date `max(amount)` is `999999999999999999999999991`, and the
  largest amount has 77 digits.
- **The safe transfer order is `block_num, tx_index, ordinal`**, in each
  transfer table and across both. `ordinal` is the Firehose execution ordinal
  within the block. With `block_num` and `tx_index` it orders an ERC-20 row against the native
  rows of its transaction. On Ethereum's 2026-11-28 and 29, no two rows of
  the two tables tie on it. Not `timestamp` (every row of a block has the same
  one), not `log_index` (Firehose `Log.index`: per transaction, counting the
  logs of reverted calls, so it has gaps), and `block_index` (the JSON-RPC
  `logIndex`) orders ERC-20 rows only. Firehose block version 3 (Ethereum up
  to block 22,431,083, older BSC) records `begin_ordinal = 0` for every root
  call; a native row of such a root call takes the transaction's
  `begin_ordinal` instead, so the order holds there too.
- **Block identity.** The daily tables keep only the starting observation's
  `block_num` and `timestamp`. The block-based tables have
  `block_num`, `block_id`, `timestamp` and `date`, without
  `parent_num`, `parent_id` or `lib_num`: join the lake's `blocks` on
  `block_num` for those. `block_id` is the hash of the row's block, copied
  from the source row (`logs.block_id`, `calls.block_id`). Every row is of a
  final block: derive refuses a lake built with `--final-blocks-only=false`.
- **`EXTENDED` blocks only.** A block a Firehose endpoint served without
  traces (`BASE` detail) has no calls, and its log indexes, ordinals and
  statuses mean something else: derive refuses the date (`detail_level`).

## Column names and the pinax-streams contract

The pinax-streams file contract (its `erc20_transfers` dataset) names the same
values differently. `native_transfers` has no counterpart there.

| pinax-streams `erc20_transfers` | `erc20_transfers` here |
|---|---|
| `block_num` | `block_num` |
| `block_id` | `block_id` |
| `parent_num`, `parent_id` | none: join the lake's `blocks` on `block_num` |
| `timestamp_seconds`, `timestamp_nanos` | `timestamp` (UTC, whole milliseconds, stored in microseconds) |
| `network` | none: the table property `fireparq.derive.sourceChain` |
| `decoder_revision` | the decoder version: the `txn` record, the `add` tag and the footer key (below) |
| `finality` | none: every row is final |
| `id` | none: the key is `(block_num, block_index)` |
| `contract_version`, `dataset`, `schema_version`, `execution_scope` | none |
| `asset` | `contract_address` |
| `from`, `to`, `amount` | `from`, `to`, `amount` (decimal text) |
| `transaction_hash`, `transaction_index`, `transaction_from`, `transaction_to` | `tx_hash`, `tx_index`, `tx_from`, `tx_to` |
| `log_index` | `log_index`, Firehose `Log.index`, per transaction (check which index pinax-streams means before joining on it; the block's JSON-RPC `logIndex` is `block_index`) |
| none | `block_index` (pinax-streams calls it `block_log_index` in its `evm_swaps`) |
| `ordinal` | `ordinal` |

## Progress and versions

This section describes `derive core` and `derive protocols`. For
`derive daily`, see [Coverage and scheduling](#coverage-and-scheduling).

### Progress records

Each table records its progress in its own Delta log, as four Delta
application transactions (`txn` actions). Every commit derive makes to a
table with progress carries all four; another writer's commits (the
maintenance job's `VACUUM START` and `VACUUM END`) carry none, and so does
the creation of a table and the adoption of a lake by a table that holds
nothing yet. A table with some of the four and not the others is refused
(`progress`):

| `txn.appId` | `txn.version` |
|---|---|
| `fireparq-derive:version` | `V`, the decoder version the table is derived at |
| `fireparq-derive:head` | `H`, the head: the newest block derived |
| `fireparq-derive:low` | `L`, the low date: the oldest date derived at `V`, as days since 1970-01-01 (Delta `date32`) |
| `fireparq-derive:first` | `P`, the first source block the low date was derived from |

The table covers the source's blocks from `P` to `H` exactly: every block of
that range is derived at version `V`, from the low date up, each once. `P` is
the low date's first block in the lake as it was when the date was derived.
The lake's blocks of the low date start below `P` only when the lake gained
blocks below its first one since: a [parallel backfill](parallel-backfill.md)
whose lower lane landed after derive read the upper ones, or a lake rebuilt
from a lower block and adopted (`--adopt-source`). The next run then derives
the low date again from its new first block (`refill`, below). The dates
below `L` are still to be backfilled, or, during a rebuild, are still of the
older version.
[Q6](#example-queries) reads the four records with DuckDB; delta-rs reads
them as the snapshot's application transactions.

### What a run does

A run works in rounds. Each round pins the source (its `blocks` table, the
frontier `F` and the map of its dates) and then, for every table:

1. **admits** it: opens or creates it and refuses one it may not write
   ([Running it](#running-it) lists the refusals). A table that holds
   nothing yet takes a recreated `blocks` table as its own (`adopt`);
2. **heads**, every table before any refill, seal or backfill: `start` on a
   new table (or one of an older decoder version) derives the open date, the
   source's newest, up to `F`, and sets `V`, `H = F`, `L` to the open date
   and `P` to its first block; then `append` derives the blocks `(H, F]` of
   the date of `H`, and `whole` each newer date the head crosses into;
3. **refills** the low date when the lake's blocks of it now start below
   `P`: the date is derived again from its new first block, up to its last
   block or to `H` when it is the date of the head, and its files are
   replaced in one commit that moves `P` down. It takes the place of the
   date's seal, and the backfill waits for it: a refill whose date cannot be
   derived blocks the backfill (`backfill_blocked`, exit 1), never the head;
4. **seals** each closed date from `L` up that still has `append` files: the
   date is derived again whole and its pieces are replaced in one commit. Not
   the region's first date while the lake lacks blocks the table derived of
   it (the lake lost blocks at its front: a lane removed to be rebuilt, an
   older copy restored): its pieces hold the only rows of those blocks, so it
   waits, with its pieces, until the lake holds them again and is then sealed
   as the pure rewrite it is;
5. **backfills** one batch: up to `--concurrency` dates below `L`, newest
   first, derived at once and committed one after the other, newest first.
   The open date is never backfilled.

A run ends when a round commits nothing, when the time budget is spent, or
when no table is left. The budget is checked before each date, a head's as
much as a refill's or a backfill's: the dates in flight finish. Tables are
worked one after the other within each step; heads, refills and seals are
one date at a time, and only a backfill batch derives `--concurrency` dates
at once. `--max-dates` caps a table's refills and backfill dates together.

Tables whose next step reads the same blocks of the same source tables share
one read of them. Within each of the steps 2 to 5 the first table with work
left leads, the tables whose next step reads what its does are derived from
the same read, and each then commits to its own log. The core tier's two
tables never share (one reads `logs`, the other `calls`), so each takes its
steps before the next table's; the protocols tier's tables, which all read
`logs`, nearly always do ([The protocols job](#the-protocols-job)).

| Step | Delta operation | Removes | Adds (`fireparq.derive.kind`) | Records after it |
|---|---|---|---|---|
| `start` | `WRITE`, `Overwrite`, predicate `date = 'YYYY-MM-DD'` | the open date's files (a rebuild) | `append` files | `V = N`, `H = F`, `L` = open date, `P` = its first block |
| `append` | `WRITE`, `Append` | nothing | `append` files | `H` = the last block read |
| `whole` | `WRITE`, `Overwrite`, predicate | the date's files, if any | `whole` files for a closed date read to its last block, else `append` | `H` = the last block read |
| `refill` | `WRITE`, `Overwrite`, predicate | the low date's files | `whole` files, or `append` files when the low date is the date of the head and is open or not read to its last block | `P` = the low date's new first block |
| `seal` | `WRITE`, `Overwrite`, predicate | the date's files, `dataChange: false` | `whole` files, `dataChange: false` | unchanged |
| `backfill` | `WRITE`, `Overwrite`, predicate | the date's files (a rebuild) | `whole` files | `L` = the date, `P` = its first block |
| `adopt` | `SET TBLPROPERTIES` | nothing | nothing | unchanged (none for a table that holds nothing) |

`N` is the release's decoder version. Every step but `seal` and `adopt` is a
data change (`dataChange: true` on its adds and removes). A step that derived
no row still commits, so that the head and the low date move over a range
without transfers. The `kind` of a `date` line is the step, not the tag of
its files.

Each step is checked against the snapshot it commits on: `start` against the
version, head and first block it was planned at; `append` and `whole`
against the version and head; `refill` against the version, head, low date
and first block; `backfill` against the version, low date and first block;
`seal` against the version and against the date still being a closed date of
the region with an `append` file. When another run committed first, the step
is a `conflict`: its files are deleted and the table's round ends. Every step
but `adopt` is also checked against the source id the table records: a step
derived from one lake never lands on a table another run bound to another lake
meanwhile, and an `adopt` against the id and the progress it was planned at.
Whatever the step, the decoder version and the head never go down, the low
date never goes up within one version, and `P` never goes up while the low
date stands.

### Tags, footer keys and commit information

- Every `add` carries the tags `fireparq.derive.decoderVersion` (the decoder
  version of its rows) and `fireparq.derive.kind` (`whole`: the date
  derived as a whole; `append`: a piece of a date that was still open). Never
  `fireparq.rowOrder`.
- Every data file's Parquet footer carries `firehose-parquet.derive.table` and
  `firehose-parquet.derive.decoder_version`. Files are named
  `part-00000-<uuid>-c000.zstd.parquet`: ZSTD level 3, row groups of at most
  65,536 rows, `sorting_columns` on `block_num`, column statistics, and Bloom
  filters (1% false positives) on `tx_hash`, `contract_address` (ERC-20 only),
  `from` and `to`, and in an event's table on its `address` and `bytes32`
  parameters too. A file ends at a block boundary once it holds
  `--file-rows` rows.
- Every `commitInfo` carries `fireparq.derive.commit` (an id per attempt,
  which tells derive whether a commit whose answer was lost landed),
  `fireparq.derive.run_id`, `fireparq.derive.version` (the release of the
  binary, for example `1.11.1`; not the decoder version, which is
  `fireparq.derive.decoder_version`), `fireparq.derive.step`
  (`start`, `append`, `whole`, `refill`, `seal`, `backfill` or `adopt`),
  `fireparq.derive.source_frontier` and `fireparq.derive.source_table_id`.

The seal of 2026-09-22 in a test lake, as its log entry records it (shortened):

```json
{"commitInfo":{"operation":"WRITE","operationParameters":{"mode":"Overwrite","predicate":"date = '2026-09-22'"},"fireparq.derive.step":"seal","fireparq.derive.decoder_version":1,"fireparq.derive.source_frontier":165,"fireparq.derive.version":"1.11.1", ...}}
{"remove":{"path":"date=2026-09-22/part-00000-9468…-c000.zstd.parquet","dataChange":false, ...}}
{"remove":{"path":"date=2026-09-22/part-00000-c25d…-c000.zstd.parquet","dataChange":false, ...}}
{"add":{"path":"date=2026-09-22/part-00000-5f74…-c000.zstd.parquet","dataChange":false,"stats":"{\"numRecords\":24, ...}","tags":{"fireparq.derive.decoderVersion":"1","fireparq.derive.kind":"whole"}, ...}}
{"txn":{"appId":"fireparq-derive:version","version":1}}
{"txn":{"appId":"fireparq-derive:head","version":165}}
{"txn":{"appId":"fireparq-derive:low","version":20716}}
{"txn":{"appId":"fireparq-derive:first","version":100}}
```

### The tables are not append-only

A derived table is not `delta.appendOnly`. A seal replaces a date's pieces
with the same rows, with `dataChange: false` on its removes and adds: a
reader that follows the log by that flag sees nothing new. Derive checks that
claim before it commits: as many rows written as the removed files held, in
total and for each removed file whose block range no other file shares. A
seal that fails the check still commits, as a data change, and prints an
`inconsistency` line. A rebuild replaces a date with `dataChange: true`
removes, and so does a refill of the low date (its rows from a lower first
block). A consumer that tails the log reloads a date on a `dataChange: true`
remove, and treats `dataChange: true` adds as new rows.

### Decoder versions

A table's decoder version is the version of its rules and columns. All rows of
a date are of one version (the `add` tags and footer keys say which). A
release with a higher version rebuilds the table date by date, without a new
root: its `start` derives the open date again at the new version, then the
backfill replaces the older dates, newest first. While it runs, the dates from
`L` up are of the new version and the dates below `L` of the old one.

That holds for a change of the rules. A change of a table's columns raises its
decoder version too, but a run refuses a table whose columns are not its
release's (`shape`), and column evolution in place is not implemented: such a
release derives the table again into a new, empty root.

There is no rollback below a raised decoder version: an older release refuses
a table written at a higher version (`decoder_version_ahead`, exit 1), so that
it never mixes its rows into it. Run the release that wrote the table, or a
later one; to go back to the old rules, derive into a new root.

## The source contract

Derive reads the source's `blocks` table first, and the tables a derived table
reads (`logs`, `calls`, `transactions`) one date at a time, from the active
files of a pinned snapshot of each log. It relies on what `fireparq build` and
`fireparq maintenance` leave in a lake, and checks it as it reads: one row per
block in `blocks`, no hole below the frontier, no block in two files, the
writer's row order within each file. A lake that breaks a rule is refused,
never guessed at: a `source_unsupported` line names the rule, the source table,
the date when the rule is about one, the files, the likely cause and the
remedy, and nothing is committed for the dates it touches. A rule broken by
`blocks` refuses every table; one broken by a date of another table fails that
table's step, and a backfill stops there (`backfill_blocked`).

| Rule | Broken by | Likely cause and remedy |
|---|---|---|
| `not_a_lake` | `blocks` has no `fireparq.blockType` or `fireparq.chain` property | the root is not the root of a lake `fireparq build` wrote: give `--source` the directory or prefix that holds `blocks/`, `transactions/` and the other raw tables |
| `block_type` | `blocks` is of another chain family (`fireparq.blockType`) | the tables are derived from `evm` lakes only (`fireparq build --block-type evm`) |
| `not_final` | `blocks` has a `fork_step` or `stream_ordinal` column | the lake was built with `--final-blocks-only=false`; derive from a lake built with the default, final blocks only |
| `file_stats` | a file's log entry has no `numRecords`, no `block_num` bounds or no valid `date` partition value | every file `build` and `maintenance` write has them: the file was added by another writer |
| `blocks_records` | a `blocks` file does not hold one row per block of its range | a block missing from the file or in it twice; two overlapping maintenance runs up to v1.8.0 could leave a date's rows twice (#717). Rebuild the date in the source |
| `blocks_gap` | blocks missing between two files of `blocks` | a hole in the lake, or a [parallel backfill](parallel-backfill.md) that is not sealed yet: derive needs every block up to the frontier. Run it again once the missing blocks are in the lake (the lanes below have committed, at the latest once `fireparq backfill seal` has succeeded) |
| `blocks_duplicate` | a block in two files of `blocks` | a date in the lake twice (#717). Rebuild the date in the source |
| `blocks_dates` | a block in a date after a block of a later date | a block time that goes back across midnight UTC: a date that looked complete got another block, so no date of this lake can be derived as a whole |
| `row_order` | a file that is neither a `part-v1-*` part of `build` nor tagged `fireparq.rowOrder = writer` | a compaction by delta-rs's own OPTIMIZE (`fireparq maintenance` up to 1.0.5), which does not keep the row order. `fireparq maintenance` on the source sorts such a date back into the writer's order (`OPTIMIZE_REPAIR_DATES` dates per table per run); derive it after that |
| `files_overlap` | two files of a date hold the same blocks | a date compacted out of block order, or one whose rows are there twice. The repair above; a repair that reports rows it cannot order found the date twice (#717), and the date has to be rebuilt in the source |
| `shared_block` | a block in two files, one a `part-v1-*` part | a part holds whole blocks, so the block is in the date twice (#717). Rebuild the date in the source |
| `column` | a file lacks a column derive reads, or holds it in another type | derive reads the columns and types `build` writes for an EVM lake, with byte values as `0x` hex text: the lake was written by another mapper version or with another encoding |
| `null_key` | a NULL in a column the raw lake declares NOT NULL | the file is damaged or was not written by `build` |
| `rows_order` | a row out of block order, or not strictly ascending by the table's key within a block | a block in the date twice (#717), or rows out of the writer's order: the repair above, or rebuild the date in the source |
| `detail_level` | a block whose `detail_level` is not `EXTENDED` | the endpoint served the block without its traces; the derived tables need a lake of `EXTENDED` blocks |
| `blocks_rows` | a row of `blocks` that is not the block its place in the file calls for | a block missing from a file of `blocks` or in it twice (#717). Rebuild the date in the source |

A file that maintenance replaced while derive read the date (`OPTIMIZE` beside
it) is not a broken rule: derive pins the tables again and reads the date once
more (`reads: 2` on its `date` line). A file gone on that second read fails
the step (`date_error`): as a compaction and a VACUUM, or, when the table's
Delta log is gone as well, as a source deleted or moved after the run read it.
Nothing of the date is committed either way.

A lake that gains blocks below its first one is not a broken rule either, as
long as no hole is left. During a [parallel backfill](parallel-backfill.md)
that is not sealed yet, the lake starts at its lowest committed lane, and
derive reads it as it is when it holds no hole: the tables cover it from that
first block, which is their low date's `first` record. When a lane further
down lands with a hole between it and the blocks above, every table is
refused (`blocks_gap`, exit 1) and nothing is committed until the lanes in
between land. Once they have, the next run derives the old low date again
from its new first block (`refill`, a `date` line of kind `refill`), then
backfills the dates below it, and a run after `fireparq backfill seal` has
nothing more to do for the backfill
(`a_low_date_the_lake_later_starts_lower_is_derived_again_from_its_new_first_block`
in `blocks/tests/derive_progress.rs`). A lake rebuilt from a lower block and
adopted is refilled the same way.

Three more refusals are about which lake the source is:

- `source_changed`: the source's `blocks` table is another Delta table (its
  id) than the one the table was derived from (`fireparq.derive.sourceTableId`):
  the lake was rebuilt, or `--source` names another lake of the same chain.
  `--adopt-source` (`DERIVE_ADOPT_SOURCE=true`) accepts it when the new lake
  holds the table's head block: the run records the new id (`source_adopted`,
  a `SET TBLPROPERTIES` commit that keeps the four records) and goes on, and
  refills the low date if the new lake starts it lower. Set it for one run,
  not in the CronJob. A table that holds nothing yet (no progress: every run
  so far was refused before its first step, for example by a rule the open
  date broke) is bound to no lake: it adopts a recreated `blocks` table
  without `--adopt-source`, in a `SET TBLPROPERTIES` commit with no progress
  record, and its `source_adopted` line says why (`reason`). A run adopts a
  table once: when another run, reading another lake of the chain, adopted it
  away in between (two deployments on one output root, each with its own
  lake), the step derived from the first lake is a `conflict` and the next
  round's adoption is refused with `source_changed`, naming both ids. Give
  each lake its own `--output`.
- `source_behind`: the table's head is above the source's frontier, read twice:
  the source is behind the table (a stale copy, a restored lake) or is not the
  lake it was derived from. Nothing is committed; give `--source` the right
  lake.
- `refused` with reason `source`: the table was derived from a lake of another
  chain (`fireparq.derive.sourceChain`) or block type.

## Running it

### Settings

Options follow the job name. An empty environment variable is unset.
The table gives the settings for `derive core`, `derive inputs` and `derive protocols`.
`derive daily` uses the same roots as `core`. See
[Daily balance intervals](#daily-balance-intervals) for its table selection,
date limits, file boundaries and progress.

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--source` | `DERIVE_SOURCE` | required | The raw lake, only read: `s3://<bucket>[/<prefix>]` or an absolute local directory |
| `--output` | `DERIVE_OUTPUT` | required | The derived tables' own root: never the source, inside it or above it |
| `--tables` | `DERIVE_TABLES` | every table of the job the source can feed | Comma-separated tables of the job. A named table the source cannot feed fails; under the default, it is skipped. A table of the other job is a `config_error` |
| `--balances-endpoint` | `DERIVE_BALANCES_ENDPOINT` | unset | Firehose gRPC URL for [core balances](#core-balance-observations). Required by `inputs` and by direct Core replay. |
| `--balance-inputs` | `DERIVE_BALANCE_INPUTS` | unset | Private root for [Parquet balance replay](#parquet-balance-replay). Requires explicit Core balance tables and excludes `--balances-endpoint`. Supply both AWS keys for a private S3 root. |
| `--max-seconds` | `DERIVE_MAX_SECONDS` | `600` | Seconds after which no date is started; the dates in flight finish (`0`: no limit) |
| `--max-dates` | `DERIVE_MAX_DATES` | no cap | Dates a table backfills, rebuilds or refills per run (`0`: none, the run only follows the newest blocks; a refill left is the `table` line's `refill_pending`) |
| `--concurrency` | `DERIVE_CONCURRENCY` | `2` | Dates of a backfill batch derived at once; heads, refills and seals run one date at a time (with one 2026 date in flight, runs peaked at 0.8 to 1.44 GB on Base, Ethereum and BSC; with two BSC dates at 1.60 GB) |
| `--file-rows` | `DERIVE_FILE_ROWS` | `4000000` | Rows after which an output file ends at the next block boundary |
| `--adopt-source` | `DERIVE_ADOPT_SOURCE` | `false` | Accept a source whose `blocks` table was recreated (`1`, `true`, `yes`, `on`; `0`, `false`, `no`, `off`) |
| `--aws-endpoint-url` | `AWS_ENDPOINT_URL_S3` | AWS | The S3 endpoint of both roots, `https://` only |
| `--aws-region` | `AWS_REGION` | `us-east-1` | AWS region of both roots |
| `--aws-access-key-id`, `--aws-secret-access-key`, `--aws-session-token` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | none | Credentials, never printed. Both keys are required for an `s3://` output; without keys an `s3://` source beside a local output is read with unsigned requests |

`S3_ENDPOINT` and `AWS_ENDPOINT_URL` are not read, and a value that differs
from `AWS_ENDPOINT_URL_S3` is refused (the maintenance job reads
`S3_ENDPOINT`: keep the two equal in a shared ConfigMap).
`AWS_S3_ALLOW_UNSAFE_RENAME=true` is refused: every commit is a conditional
put. A root with a control character, an `s3://` bucket with a character a
URL's host cannot hold or named `.` or `..` (a URL drops it), an `s3://`
prefix with a character other than ASCII letters, digits, spaces, `/` and
`!$&'()+,-.:;=@_` (object_store encodes the rest in a data file's key, and
delta-rs reads the log under the URL, which keeps them or decodes a `%`: the
files would not be where the log says), and a key, token or region with
whitespace or a control character (the line break that ends a Secret made
from a file) are refused (`config_error`, exit 2) before any request, never
trimmed. The
global `--log-level`, `--verbose` and `--env-file` apply as to every command.

### Scheduling jobs on a shared root

Run one derive per set of tables at a time with `concurrencyPolicy: Forbid`.
Separate transfer, balance and daily jobs share a Core root when each names
only its own output tables. Schedule `daily` after the balances job so
closed days have time to seal. Avoid concurrent daily writers. A competing
commit or uncertain write stops that run. The next run reads the log to
find the last committed day.

For `core` and `protocols`, two runs on the same tables waste work. Each
step is checked against the snapshot it commits on, so the second run to
commit a step finds the work done, deletes the files it wrote and reports a
`conflict` line, and both exit 0. A one-off backfill started by hand beside
the CronJob (`--max-seconds 0`) is therefore safe, but every date both of them
derive is derived twice; suspend the CronJob for it instead.

### Exit status

The table below and the following output lines describe the two
block-based jobs. For daily completion and errors see
[Coverage and scheduling](#coverage-and-scheduling).

| Status | When |
|---|---|
| 0 | Every table ended `ok` (its head reached the source frontier the run first pinned), `skipped` (the source lacks a table it reads, under the default selection) or `conflict` (another run is ahead). An exhausted time budget or a `--max-dates` cap with history still to backfill or a refill left is 0 too |
| 1 | A table was `refused` or `failed`: a refusal, a broken source rule, a failed read or commit, an `inconsistency`, a blocked backfill, or a head that did not reach the first frontier (a budget spent before it) |
| 2 | A configuration error: one `config_error` line, before any request. A usage error (an unknown flag, or a value that is not a number, a list or a switch at all) prints clap's message on stderr instead, and no line |

### Output

One JSON object per line on stdout, each with an `event`:

- `config_error`: `message`, then exit 2.
- `start`: `version` (the release), `run_id` (`core-<UTC time>-<6 hex>`, or
  `protocols-…`), `mode` (the job: `core` or `protocols`), `source`,
  `output`, `tables`, `tables_named`,
  `decoder_versions`, `max_seconds` (`0`: no limit), `max_dates` (`null`: no
  cap), `concurrency`, `file_rows`, `adopt_source` and `deltalake`.
- `date`, one per committed step: `table`, `date`, `kind` (the step:
  `start`, `append`, `whole`, `refill`, `seal` or `backfill`),
  `blocks` (`[first, last]` read), `rows`, `files`, `files_removed`,
  `rows_removed`, `data_change`, `candidates`, `rejected` (rows per rule),
  `delta_version`, `attempts` (one more than the commits of other writers it
  lost its version to), `recovered` (the answer to the commit was lost and
  the log showed it landed), `reads` (2 when a source file was replaced
  during the read) and `seconds`.
- `conflict`: `table` and `reason`; for a step also `date`, `kind`,
  `attempts`, `files_deleted` and `files_kept`; for a run behind another,
  `head`, `pinned` and `frontier`.
- `refused`: `table`, `reason` (`decoder_version_ahead`, with
  `table_version` and `release_version`; `source`; or what is wrong with the
  output's table: `descriptor` (a table of `build`), `not_derived`,
  `other_table` (a copied or renamed table), `protocol`, `partition`, `shape`,
  `property`, `progress`, `file`) and `message`.
- `source_changed`: `table`, `recorded`, `found`, `message`.
  `source_behind`: `table`, `head`, `first`, `frontier`, `message`.
  `source_adopted`: `table`, `recorded`, `source`, `reason` (`--adopt-source`
  was given, or the table holds nothing yet), `delta_version`.
- `source_unsupported`: `table` (`null` when `blocks` breaks the rule),
  `source_table`, `date`, `kind` (for a step), `rule`, `files`, `cause` and
  `message`.
- `inconsistency`: `table`, `date`, `rows_removed`, `rows_written`,
  `files_removed`, `file`, `delta_version`, `message`.
- `checkpoint_error`: `table`, `delta_version`, `error` (the commit stands;
  the next due checkpoint is written as usual).
- `date_error`: `table`, `date`, `kind`, `error`, `seconds`.
- `table`, one per table at the end: `table`, `state` (`ok`, `skipped`,
  `conflict`, `refused` or `failed`), `reason`, `version`, `head`,
  `head_timestamp`, `low`, `first` (the `first` record), `refill_pending`
  (the low date is still to be derived again from a lower first block; `null`
  for a table without progress or of another decoder version, or when the
  source was not pinned), `source_frontier`, `source_frontier_timestamp`,
  `lag_blocks`, `lag_seconds`, `source_first_date`,
  `backfill_remaining_dates`, `backfill_blocked` (`{date, reason}`),
  `dates_committed` and `log_tail_commits` (commits since the last
  checkpoint).
- `done`: `run_id`, `failed`, `skipped`, `conflicts` and `refused` (table
  names), `budget_exhausted` and `seconds`.

Derive writes a checkpoint itself after each hundredth commit
(`delta.checkpointInterval = 100`); log cleanup is the maintenance job's.

A first run on Ethereum with `--max-dates 0` (lines shortened) started at the
open date, and the next run with `--max-dates 1` appended 32 blocks and
backfilled the date before it:

```json
{"event":"date","table":"erc20_transfers","date":"2026-11-29","kind":"start","blocks":[26517183,26517969],"rows":271017,"candidates":423897,"rejected":{"topics":152880,"tx_status":0, ...},"delta_version":1,"seconds":48.3, ...}
{"event":"date","table":"erc20_transfers","date":"2026-11-29","kind":"append","blocks":[26517970,26518001],"rows":10833,"delta_version":2,"seconds":1.6, ...}
{"event":"date","table":"erc20_transfers","date":"2026-11-28","kind":"backfill","blocks":[26509994,26517182],"rows":3577031,"candidates":4198408,"delta_version":3,"seconds":28.68, ...}
{"event":"table","table":"erc20_transfers","state":"ok","version":1,"head":26518001,"low":"2026-11-28","source_frontier":26518001,"lag_blocks":0,"source_first_date":"2015-07-30","backfill_remaining_dates":4139,"backfill_blocked":null,"dates_committed":2,"log_tail_commits":4, ...}
{"event":"done","failed":[],"skipped":[],"conflicts":[],"refused":[],"budget_exhausted":false,"seconds":97.8, ...}
```

A lake whose parallel backfill is not sealed yet, with a lane landed below a
lane still running (blocks 120 to 129 missing):

```json
{"event":"source_unsupported","table":null,"source_table":"blocks","date":null,"rule":"blocks_gap","files":["date=2026-09-20/part-v1-0000000100-0000000119-….parquet","date=2026-09-21/part-v1-0000000130-0000000139-….parquet"],"cause":"a hole in the lake, or a parallel backfill that is not sealed yet: derive needs every block up to the frontier. Run it again once `fireparq backfill seal` has succeeded", ...}
```

If the tables were derived while the lake started at block 130, their
`first` record is 130. Once blocks 120 to 129 land, the next run's first step
for each table is a `refill` of 2026-09-21 (`"blocks":[120,139]`,
`"data_change":true`, the date's old files in `files_removed`), then a
`backfill` of 2026-09-20; its `table` lines end with `"first":100` and
`"refill_pending":false`.

### Measured on Ethereum, Base and BSC

Release builds on a laptop read the production lakes over the internet, with
read-only keys, into a new local root; the times include the internet's round
trips.

Ethereum (2026-12-01): one run with `--max-dates 1` took 411 s and peaked at
868 MB:

| Step | Date | Blocks | `erc20_transfers` | `native_transfers` |
|---|---|---|---|---|
| `start` of the open date, not compacted yet | 2026-12-01 | 5,941 | 2,907,913 rows, 139.6 s | 1,157,542 rows, 229.9 s |
| `backfill`, compacted | 2026-11-30 | 7,183 | 3,198,869 rows, 15.0 s | 1,191,150 rows, 19.2 s |
| `append` | 2026-12-01 | 32 | 18,334 rows, 0.8 s | 6,291 rows, 1.4 s |

Base and BSC (2026-12-03, the v1.9.0 release binary): one run each with
`--max-dates 1`, both at once over the same connection. Base's took 1,649 s
and peaked at 803 MB, BSC's 3,347 s and 1.44 GB. A second BSC run with
`--max-dates 2` backfilled two dates at once (the default `--concurrency 2`)
and peaked at 1.60 GB:

| Lake | Step | Date | Blocks | `erc20_transfers` | `native_transfers` |
|---|---|---|---|---|---|
| Base | `start` of the open date, not compacted yet | 2026-12-03 | 270,230 | 9,783,594 rows, 322.1 s | 1,129,509 rows, 1,080.9 s |
| Base | `backfill`, compacted | 2026-12-02 | 432,000 | 10,780,285 rows, 65.8 s | 1,573,219 rows, 132.7 s |
| Base | `append` | 2026-12-03 | 8,301 | 346,485 rows, 9.5 s | 44,036 rows, 30.8 s |
| BSC | `start` of the open date, not compacted yet | 2026-12-03 | 120,110 | 34,108,064 rows, 714.2 s | 8,236,707 rows, 2,019.4 s |
| BSC | `backfill`, compacted | 2026-12-02 | 191,851 | 49,258,157 rows, 199.4 s | 8,307,960 rows, 268.1 s |
| BSC | `append` | 2026-12-03 | 6,606 | 2,011,747 rows, 38.3 s | 501,270 rows, 99.2 s |
| BSC | `backfill` of two dates at once | 2026-11-30 and 2026-12-01 | 383,692 | 101,093,456 rows, 246.1 s | 18,503,733 rows, 318.8 s |

- One day's files:
  - Ethereum (2026-11-30): 167 MB of `erc20_transfers` (52 bytes per row)
    and 87 MB of `native_transfers` (73 bytes per row). `block_id` is 0.2%
    and 0.3% of them: the rows of a block share one value.
  - Base (2026-12-02): 432 MB (40 bytes per row) and 110 MB (70 bytes per
    row).
  - BSC (2026-12-02): 2.08 GB (42 bytes per row) and 431 MB (52 bytes per
    row); 2026-11-30 and 2026-12-01 were 2.12 and 2.18 GB, and 487 and
    458 MB.
- A closed, compacted date reads fast. The first read of an open date that
  maintenance has not compacted yet is slow: many small files, each read
  with several round trips. It grows with the hour of the day and the
  chain: from the laptop, starting at 15:02 UTC, BSC's open date took
  2,019 s for `native_transfers` alone, and Base's 1,081 s. Inside
  the cluster the round trips are far shorter, but a first run that starts a
  busy chain's open date late in the day can still outlast the example
  CronJob's `activeDeadlineSeconds`: a killed run keeps the tables it
  committed, and the next one starts the others again, so raise it for the
  first runs if they are killed. Later appends read only the new files.
- History: Ethereum's from 2015-07-30 is about 4,140 dates, BSC's from
  2020-04-20 about 2,285 and Base's from 2023-06-15 about 1,266; most are far
  smaller than 2026's. Each run's `table` lines say how many are left
  (`backfill_remaining_dates`).
- Within a date, the two transfer tables are derived one after the other
  (they read different tables of the lake); the dates of a backfill batch
  run at once. Memory grows with those dates and with the
  chain's day: with one date in flight, runs peaked at 803 MB on Base, 850 to
  870 MB on Ethereum and 1.44 GB on BSC, and with two BSC dates at 1.60 GB.
  The example CronJob's 2 GiB request and 4 GiB limit, with the default
  `--concurrency 2`, fit all three. Raise the memory with the concurrency.

### Kubernetes

[`deploy/examples/derive-cronjob.yaml`](../deploy/examples/derive-cronjob.yaml)
has the derive CronJob (every 15 minutes, `concurrencyPolicy: Forbid`,
`backoffLimit: 0`, `activeDeadlineSeconds` above the time budget, a CPU limit
of 2, an S3 user as [The S3 user](#the-s3-user) says) and the derived root's
two maintenance CronJobs. Alert
on `kube_cronjob_status_last_successful_time` of the derive CronJob: a run
that exits 1 (a refusal, a broken source rule, a head that fell behind) is not
a success, and a successful run each schedule means the tables follow the
lake.

## Maintenance on a derived root

Run [`fireparq maintenance`](delta-maintenance.md) on a derived root for
VACUUM, checkpoints and log cleanup, never for compaction:

- Every derived table is created with the property
  `fireparq.maintenance.optimize = false`: the maintenance job never compacts
  it, whatever `OPTIMIZE` and `OPTIMIZE_DATES` say, and its `table` line
  says why (`optimize_skipped`). A compaction would drop the files' tags,
  footer keys and Bloom filters. The block jobs seal their own dates and
  the daily job keeps files in account order. A value other than `true` or `false` is not compacted either and
  fails the table (exit 1) until it is corrected.
- Run it with `OPTIMIZE=0`. With OPTIMIZE on, a run reads `<root>/blocks`
  first to find the closed dates; a derived root has none. A store that
  answers 404 is "no date closed" and exit 0, but one whose policy denies the
  read answers 403, a `blocks_error` and exit 1.
- What runs: VACUUM (a daily lite one with `VACUUM_RETENTION_HOURS=144` in
  the shared settings, and the weekly `FULL_VACUUM=1` with
  `VACUUM_RETENTION_HOURS=168`, the tables' 7 days, in its own environment,
  which overrides the shared value), the checkpoint and the log cleanup. Set
  `LAKE_TABLES=erc20_transfers,native_transfers,erc20_balances,native_balances,erc20_balances_daily,native_balances_daily`
  on a Core root with all six tables, or on a protocols root the
  tables of [that tier](schemas/evm-protocols.md).
- The daily retention is the tables' 7 days less the daily interval because
  derive checkpoints between the runs (after every hundredth commit). A
  checkpoint drops a `remove` tombstone once it is older than the 7 days,
  and a lite VACUUM finds a replaced file only by its tombstone: with a 7-day
  retention, a checkpoint derive writes between a tombstone's expiry and the
  next daily run leaves that file to the weekly full VACUUM. At 144 hours the
  daily run deletes it while the tombstone is still in the log
  ([VACUUM retention and schedule](delta-maintenance.md#vacuum-retention-and-schedule)).
- A lite VACUUM can lose its commit to a derive run that replaces a date
  (a rebuild, or a refill of the low date) in the meantime: a conflict, exit
  0, and that table's checkpoint waits for the next run.

[`deploy/examples/derive-cronjob.yaml`](../deploy/examples/derive-cronjob.yaml)
has both maintenance CronJobs; [Tables of another
writer](delta-maintenance.md#tables-of-another-writer) has the rule.

## The S3 user

One set of keys and one endpoint serve all roots in each run. Grant read
access to the sources and read and write access to the output. The job never sends a `PUT`, `POST` or
`DELETE` to the source, and it refuses an output that is the source, inside
it or above it.

Which user:

- **Its own user**, read-only on the required source tables and read and write
  on the output, is the tightest setup.
- **The source lake's maintenance user** also works. It already reads (and
  writes) the lake's tables and the
  output's bucket policy grants it the derived tables. derive gets no access
  to the lake that maintenance does not already have, and the lake's policy
  does not change. A policy that denies that user the writer's state
  (`_fireparq/`, `.fireparq-ingest/`) is fine: derive reads only the tables
  below. The same user can run the derived root's maintenance too.
- **Never the writer's keys.** They belong to the lake's one writer and its
  owner record, and they can change the writer's state.

| Root | Requests |
|---|---|
| source (`blocks`, `transactions`, `logs`, `calls`; the protocols job reads no `calls`) | `LIST prefix=<T>/_delta_log/`, `GET <T>/_delta_log/_last_checkpoint`, `GET` of log entries and checkpoint parts, ranged `GET` of data files. Nothing else: no `PUT`, `POST` or `DELETE` ever goes to the source |
| source for capture and native replay | Same source reads on `blocks`, `balance_changes`, `system_balance_changes` and `system_calls`. ERC-20 replay and direct balance projection only need `blocks` from the raw lake. |
| private `balance_inputs` | For replay, grant only the source reads above. For capture, grant the block-based output permissions below, including multipart uploads, conditional commits and cleanup. Keep this prefix out of public read policies and limit the capture worker's write access to it. |
| output (four block-based Core tables or 80 protocols tables) | the same reads; `PUT <T>/date=…/part-*.parquet` (a multipart upload for a large file); `PUT <T>/_delta_log/<v>.json` with `If-None-Match: *` (the table's creation is version 0); `PUT <T>/_delta_log/<v>.checkpoint.parquet` and `_last_checkpoint`; `DELETE` of its own data files that no commit names (a step given up after a lost race) |
| output (two daily Core tables) | Read `erc20_balances` and `native_balances` under the Core root. Allow the daily job to read and write the two `*_balances_daily` Delta logs and unpartitioned Parquet files. Policies restricted to `date=*` miss the interval files. |

A missing `_last_checkpoint` must answer 404, not 403, and a second
conditional `PUT` of one version 412: qualify both against the target store
before the first run. Never version the output bucket: a store that evaluates
`If-None-Match: *` against a new version accepts both writers of a race. The
maintenance job of the output root needs, on the output, `PUT` (its
`VACUUM START` and `VACUUM END` commits and checkpoints), `DELETE` and
`POST /?delete` (VACUUM and log cleanup): its own user, or derive's.

## Local roots

Every root can use a local directory for tests and one-off work.

- A local root must be absolute; a relative path is refused, and so is a root
  with `{` or `}` (templates are not expanded). An `s3://` prefix with an
  empty, `.` or `..` segment is refused, and so is one with a character
  [Settings](#settings) names.
- "Never the source, inside it or above it" is checked on the paths as
  written: a symlink, or `/var` and `/private/var` on macOS, are not seen
  through.
- Local commits are no-clobber (delta-rs's conditional create), but derive
  does not fsync them as `build` does: a power loss can lose the newest
  commits. Keep the roots a CronJob writes on S3.
- object_store writes a local file as `<name>#<n>` and renames it when it is
  complete. A run killed inside such a write (`SIGKILL`, or `SIGTERM`: derive
  has no handler of its own) leaves the `<name>#<n>` file behind, in
  a date's directory or in `_delta_log`. object_store leaves such names out
  of every listing, so neither the next run nor a VACUUM sees or deletes
  them: they take space and nothing else. Delete them by hand (`find <root>
  -name '*#[0-9]*'`) when no run is writing. On S3 a put is one request and
  leaves no such file.

## Example queries

The queries read the tables with DuckDB 2.0 (`INSTALL delta; LOAD delta;`).
Register the tables, and the union view, first. Replace `s3://…/core` with the
derived root; an S3 root needs a DuckDB secret
([Reading the tables](reading-tables.md)). The results quoted are from
Ethereum's 2026-11-28 and 29.

```sql
CREATE OR REPLACE VIEW erc20_transfers AS SELECT * FROM delta_scan('s3://…/core/erc20_transfers');
CREATE OR REPLACE VIEW native_transfers AS SELECT * FROM delta_scan('s3://…/core/native_transfers');
```

The union view gives both tables one shape, to order by `block_num, tx_index,
ordinal`. `kind` says which table a row comes from; `contract_address` and
`block_index` are NULL for a native row, `call_index` for an ERC-20 row:

```sql
CREATE OR REPLACE VIEW transfers AS
SELECT 'erc20' AS kind, block_num, block_id, timestamp, date, tx_hash, tx_index, ordinal,
       contract_address, "from", "to", amount, tx_from, tx_to,
       block_index, CAST(NULL AS BIGINT) AS call_index
FROM erc20_transfers
UNION ALL
SELECT 'native', block_num, block_id, timestamp, date, tx_hash, tx_index, ordinal,
       NULL, "from", "to", amount, tx_from, tx_to,
       NULL, call_index
FROM native_transfers;
```

Rows and blocks per date: which dates are derived so far, newest first (on
Ethereum, 3,577,031 ERC-20 and 1,139,186 native rows for 2026-11-28):

```sql
-- Q1. Rows and blocks per date and table, newest date first.
SELECT date, kind, count(*) AS rows, min(block_num) AS first_block, max(block_num) AS last_block
FROM transfers
GROUP BY date, kind
ORDER BY date DESC, kind;
```

The transfers of one address, with `"from"` and `"to"` quoted and the address
in lowercase:

```sql
-- Q2. Every transfer into or out of one address on one date, in execution order.
SELECT block_num, tx_index, ordinal, kind, contract_address, "from", "to", amount, tx_hash
FROM transfers
WHERE date = DATE '2026-11-28'
  AND '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2' IN ("from", "to")
ORDER BY block_num, tx_index, ordinal
LIMIT 20;
```

Exact sums of one token (USDT) per address, through `BIGNUM`:

```sql
-- Q3. USDT received, sent and net per address on one date, summed exactly.
SELECT address, sum(received) AS received, sum(sent) AS sent, sum(received) - sum(sent) AS net
FROM (
  SELECT "to" AS address, amount::BIGNUM AS received, 0::BIGNUM AS sent
  FROM erc20_transfers
  WHERE date = DATE '2026-11-28' AND contract_address = '0xdac17f958d2ee523a2206206994597c13d831ec7'
  UNION ALL
  SELECT "from", 0::BIGNUM, amount::BIGNUM
  FROM erc20_transfers
  WHERE date = DATE '2026-11-28' AND contract_address = '0xdac17f958d2ee523a2206206994597c13d831ec7'
)
GROUP BY address
ORDER BY net DESC
LIMIT 10;
```

The largest native transfers, sorted as numbers (`ORDER BY amount` would sort
text); `eth` is a `DOUBLE`, for display only. On 2026-11-28 the largest is
26,926.05 ETH in block 26,514,481:

```sql
-- Q4. The largest native transfers of one date, by amount as a number.
SELECT block_num, tx_index, ordinal, "from", "to", amount, amount::BIGNUM / 1e18 AS eth
FROM native_transfers
WHERE date = DATE '2026-11-28'
ORDER BY amount::BIGNUM DESC, block_num, tx_index, ordinal
LIMIT 10;
```

One block in execution order, ERC-20 and native rows interleaved (695 rows
for block 26,510,000):

```sql
-- Q5. The transfers of one block, ERC-20 and native interleaved in execution order.
SELECT tx_index, ordinal, kind, contract_address, "from", "to", amount
FROM transfers
WHERE block_num = 26510000
ORDER BY block_num, tx_index, ordinal;
```

Each table's progress, from its log: the newest commit that carries the
records (log entries are named by their zero-padded version, so the greatest
file name is the newest). A table's rows are complete up to `head` for every
date from `low` up:

```sql
-- Q6. Each table's progress: decoder version, head block, lowest date, and the
-- first block of the lowest date.
SELECT "table",
       max_by(txn.version, filename) FILTER (WHERE txn.appId = 'fireparq-derive:version') AS decoder_version,
       max_by(txn.version, filename) FILTER (WHERE txn.appId = 'fireparq-derive:head') AS head,
       DATE '1970-01-01' + CAST(max_by(txn.version, filename) FILTER (WHERE txn.appId = 'fireparq-derive:low') AS INTEGER) AS low,
       max_by(txn.version, filename) FILTER (WHERE txn.appId = 'fireparq-derive:first') AS first_block
FROM (
  SELECT 'erc20_transfers' AS "table", filename, txn
  FROM read_json('s3://…/core/erc20_transfers/_delta_log/*.json', format = 'newline_delimited',
                 filename = true, columns = {txn: 'STRUCT(appId VARCHAR, version BIGINT)'})
  UNION ALL
  SELECT 'native_transfers', filename, txn
  FROM read_json('s3://…/core/native_transfers/_delta_log/*.json', format = 'newline_delimited',
                 filename = true, columns = {txn: 'STRUCT(appId VARCHAR, version BIGINT)'})
)
WHERE txn IS NOT NULL
GROUP BY "table"
ORDER BY "table";
```

Q6 reads the JSON log entries, which the log cleanup deletes after 7 days once
a checkpoint covers them. Every derive commit to a table with progress
carries the four records, so they are in the log tail as long as derive
committed in the last 7 days. A table that holds nothing yet has none, and
Q6 returns no row for it.

## Reading the tables

Read a derived table through its log, as any table of the lake
([Reading the tables](reading-tables.md)): DuckDB's `delta_scan`, delta-rs,
or Polars' `scan_delta`. For daily interval queries use the
[account lookup examples](#account-lookups-in-duckdb). For the block-based
tables, two things differ from a lake of `fireparq build`:

- **There is no `blocks` table, and no frontier rule.** Each table advances on
  its own: its head is its `fireparq-derive:head` record, and the two tables'
  heads differ while a run is between them. To read both up to the same
  block, bound both by the smaller head (Q6), `block_num <= head`.
- **The dates below `low` are not derived yet** (or, during a rebuild, are of
  the older decoder version). Until `backfill_remaining_dates` is 0, a count
  over the whole history is a count over the dates derived so far. The low
  date itself holds the blocks from `first_block` (Q6) on: while a `table`
  line says `"refill_pending":true`, the lake holds lower blocks of that date
  that the next run derives, replacing the date's files.

`date` prunes by partition and `block_num` by the files' statistics, and the
Bloom filters let a reader that uses them skip row groups of a `tx_hash`,
`contract_address`, `from` or `to` lookup, and in an event's table of a
lookup by one of its `address` or `bytes32` parameters. The data files have
no `date` column: it is in the log and the directory, as in the lake.

## Tests

- `derive/src/daily/tests.rs` exercises pinned Delta inputs, independent
  source heads, backfills, day rollover, exact amounts and replay. It checks
  that changed source files and invalid amounts fail without advancing
  coverage. `cargo test -p blocks --lib schema_docs` also checks the daily
  schemas against the inputs and all six Core column lists in the README.
- `derive/src/**/tests.rs` (`cargo test -p fireparq-derive --lib --locked`): the
  rules of each table, the planner branch by branch, the commit function
  against another writer, the source contract, and whole runs on lakes on disk
  with a fake clock. `tables::tests::a_changed_shape_or_changed_rows_need_a_higher_decoder_version`
  pins each decoder version to its table's columns and to the rows its rules
  derive from a fixed input. For the protocols tier's tables the same guard
  is `tables::protocols::tests`, beside the checks that each event is spelled
  as its ABI declares it and that its `topic0` is the keccak256 of its
  signature; `tables::event::tests` holds the rules every event's table
  shares, and `tables::abi::tests` each ABI type's values against
  `num-bigint`. `run::tests` runs the protocols job on a lake whose logs
  hold five of its events: every table created, the others empty,
  what the source gains appended to all of them, the two jobs on one
  lake, each date of `logs` asked for as often by 80 tables as by one, rows
  that fail one table's step and no other's, and a table that is ahead of
  the others. `scan::tests` holds the shared read itself against each
  table's own read.
- `blocks/tests/derive_*.rs`, the real binary (helpers in
  `blocks/tests/common/derive.rs` and `blocks/tests/common/derive/`):
  - `derive_cli.rs`: lines, exit statuses, configuration errors (a line
    break in a root or a credential among them), a table of `build` at the
    output root, maintenance on a derived root, a refill left pending by
    `--max-dates 0` and done by the next run, a crash at every durable
    step, a refill's included, finished by the next run, and `derive
    protocols` on a lake with two of its events (the other tables empty,
    each job refusing the other's tables, and a run killed inside a step
    its tables share, finished by the next run). A two-day lake with all 80
    events exercises the upgrade from the original 25. Only the 55 new
    tables backfill. The test reads every table through delta-rs and checks
    row counts and nested values in DuckDB.
  - `derive_source_columns.rs`: the columns `build` writes are the ones derive
    reads, in the types its reads require;
  - `derive_equivalence.rs` replays a retained mainnet block through the
    balance projections, checks the shared stream and an idle rerun, and
    refuses mismatched or incomplete ranges. It also covers lakes written
    by the real `build` from protobuf
    blocks (two retained Ethereum blocks and a synthetic chain), derived and
    compared row by row with an independent oracle, on disk and on a loopback
    S3;
  - `derive_progress.rs` (several days, appends, seals, `--max-dates` and
    `--max-seconds`, rebuilds, a rebuilt lake adopted, by `--adopt-source` or
    by tables that hold nothing yet, and a parallel backfill of the real
    `build` whose lower lanes land last: the gap refused, then the low date
    refilled), `derive_processes.rs` (two runs at once, a
    killed run), `derive_s3.rs` (lost answers and retries on a loopback S3,
    no write to the source, the request envelope), `derive_maintenance.rs`
    (`fireparq maintenance` beside derive) and `derive_engines.rs` (DuckDB
    and delta-rs reads, and the SQL of [Example queries](#example-queries)).
- `blocks/src/schema_docs.rs`: [`docs/schemas/evm-core.md`](schemas/evm-core.md)
  and [`docs/schemas/evm-protocols.md`](schemas/evm-protocols.md) are
  generated from the specifications, a table derive creates has exactly
  the documented columns, and every source column a specification reads is a
  column the EVM mapper writes in that type.
