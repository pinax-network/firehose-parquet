# Derive swaps from decoded events

`fireparq derive swaps` writes **one row per accepted execution log** to
`evm_swaps` for one closed UTC day. Each row identifies both tokens and
both raw amounts. The 13 EVM families in
[Substreams DEX](https://github.com/pinax-network/substreams-evm-dex/tree/d8c3634/dex/swaps)
use 14 distinct decoded trade tables. The manifest selects trusted
deployments for a chain. SunPump is Tron-only and outside this EVM job.

For pool volume, filter on **`execution_type = 'pool'`**. A two-hop
transaction can emit two pool executions plus a DODO `route` or a CoW
`order` fill. Adding those layers together can count the same volume
twice. Order and route records use the settlement or proxy in `pool`.

The job checks the finalized raw lake's block coverage and reads
[decoded Protocols events](schemas/evm-protocols.md). It writes any
required pool registries and `evm_swaps` beside the event tables
in the same Protocols root. It needs no Firehose stream, RPC, live pool store
or price feed. Running `derive protocols` alone leaves these outputs untouched.

## Local example

From the repository root, run the self-contained
[integration test](../blocks/tests/derive_swaps.rs) with the
[development toolchain](development.md#build-and-test).

```bash
cargo test --locked -p blocks --test derive_swaps
```

The test builds a temporary lake from synthetic blocks on a loopback server,
decodes the events, runs the CLI and checks both legs of a transaction.
It also checks that repeating a date leaves Delta versions unchanged.
The test removes its temporary files on exit.

For reference, the test's accepted `factories.json` uses the fixture's
chain label and synthetic addresses. These are test data only.

```json
{
  "chain": "mainnet",
  "factories": [
    {"protocol": "uniswap_v2", "address": "0xf2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2", "from_block": 100},
    {"protocol": "uniswap_v3", "address": "0xf3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3", "from_block": 100}
  ]
}
```

With a local copy of the synthetic `lake/` and `factories.json`, the
equivalent CLI sequence first decodes the four required event tables,
then writes the pool registries and swaps.

```bash
fireparq derive protocols --source "$PWD/lake" --output "$PWD/protocols" \
  --tables uniswap_v2_factory_evt_pair_created,uniswap_v2_pair_evt_swap,uniswap_v3_factory_evt_pool_created,uniswap_v3_pool_evt_swap

fireparq derive swaps --source "$PWD/lake" --output "$PWD/protocols" \
  --factories factories.json --date 2026-09-21
```

In block 101 the V2 swap outputs 23 raw units. The V3 swap takes those
23 units as input. To inspect a retained local result, read its Delta
snapshot with [DuckDB](reading-tables.md).

```sql
SELECT block_num, block_index, protocol, pool,
       input_token, input_amount, output_token, output_amount
FROM delta_scan('./protocols/evm_swaps')
WHERE date = DATE '2026-09-21' AND execution_type = 'pool'
ORDER BY block_num, block_index
```

## Inputs and coverage

Use the same `--source` and `--output` as
[`derive protocols`](derived-tables.md#the-protocols-job).
The source is the raw lake. The output must already contain every listed
input for each selected family. Leave the other derive job options and
their environment overrides unset. The [shared storage settings](cli.md)
apply to both roots.

### Pools discovered from creation logs

| Manifest protocol | Creation table | Swap tables | Registry |
|---|---|---|---|
| `uniswap_v1` | `uniswap_v1_factory_evt_new_exchange` | `uniswap_v1_exchange_evt_token_purchase`, `uniswap_v1_exchange_evt_eth_purchase` | `uniswap_v1_pools` |
| `uniswap_v2` | `uniswap_v2_factory_evt_pair_created` | `uniswap_v2_pair_evt_swap` | `uniswap_v2_pools` |
| `uniswap_v3` | `uniswap_v3_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `uniswap_v3_pools` |
| `uniswap_v4` | `uniswap_v4_pool_manager_evt_initialize` | `uniswap_v4_pool_manager_evt_swap` | `uniswap_v4_pools` |
| `aerodrome` | `aerodrome_pool_factory_evt_pool_created` | `aerodrome_pool_evt_swap` | `aerodrome_pools` |
| `kyber_elastic` | `uniswap_v3_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `kyber_elastic_pools` |
| `traderjoe` | `traderjoe_lb_factory_evt_lb_pair_created` | `traderjoe_lb_pair_evt_swap` | `traderjoe_pools` |

### Deployments approved directly

The manifest's `factories` list also accepts the following event emitters.
These families require no creation table. The emitter address and inclusive
`from_block` govern admission. Every output requires a distinct input and
output asset and strictly positive quantities.

| Manifest protocol | Approved address | Trade tables | Execution |
|---|---|---|---|
| `balancer` | V3 vault | `balancer_v3_vault_evt_swap` | Pool named by the vault |
| `bancor` | Standard pool converter | `bancor_standard_pool_converter_evt_conversion` | Pool |
| `woofi` | WooPP V2 pool | `woofi_woo_pp_v2_evt_woo_swap` | Pool |
| `curvefi` | Pool with ordered coins | `curve_pool_evt_token_exchange`, `curve_cryptoswap_evt_token_exchange` | Pool |
| `cow` | GPv2 settlement | `cow_gpv2_settlement_evt_trade` | Order fill |
| `dodo` | V2 route proxy | `dodo_v2_route_proxy_evt_order_history` | Route |

Curve emits coin indices. Supply a reviewed `coins` array **in pool order**
for each Curve emitter. A deployment log naming coins alone does not
identify the emitting exchange reliably. Missing, repeated or malformed
coins fail manifest validation. Negative, unknown or repeated indices
exclude that execution. Changing the order changes the deployment policy.
This synthetic example selects a vault and a Curve pool.

```json
{
  "chain": "mainnet",
  "factories": [
    {"protocol": "balancer", "address": "0x1111111111111111111111111111111111111111", "from_block": 100},
    {"protocol": "curvefi", "address": "0x2222222222222222222222222222222222222222", "from_block": 100,
     "coins": ["0x5555555555555555555555555555555555555555", "0x3333333333333333333333333333333333333333"]}
  ]
}
```

### Coverage rules

- `chain` must equal the raw lake's `fireparq.chain`. Supply at least one
  deployment. Every deployment address must be distinct, nonzero and written as `0x`
  followed by 40 lowercase hex digits. For V4 use the **PoolManager**.
  Aerodrome covers classic pools only. Slipstream uses another factory ABI.
- Review each deployment independently. Compatible forks share event
  signatures. The manifest assigns each listed address to its project and
  version. Listing a fork as Uniswap would mislabel its trades.
- `from_block` is inclusive. For a factory or manager it must fall within
  the raw lake through the requested day. For a direct emitter it may
  predate the lake. Choose a start that covers every relevant pool
  creation. A later start loses subsequent trades on older pools. The
  first run reads creations back to the earliest configured start for
  each family, even for a single day of swaps.
- The raw lake must contain a later UTC date. All input tables must come
  from this lake, use the current decoder versions and have progressed
  beyond the last block of the requested day. The creation table must
  cover the earliest configured start. The swap table must cover the first
  day of swap output. Wait for sealed days and completed refills.

Within each family, the first valid creation from an approved deployment
defines the pool. Later duplicates and conflicts leave that record intact.
Contract pools use their address as the key. V4 uses the manager and pool
ID together. A swap must follow its creation in `(block_num, block_index)`
order, even when both logs occur in the same transaction. A contract claimed
by two families or a duplicate accepted swap position fails the run.

**Trust boundary.** Registered pools rely on the approved factory or
manager. Direct events rely on the reviewed emitter. The job does not
inspect the call frame for a successful
`CREATE` or `CREATE2`. A later registry match cannot by itself prove that
deployment occurred before a given swap. The first eligible log can only
be as reliable as the factory list and the creation history it covers.

## Reading the rows

All tables carry the source event's `block_num`, `block_id`, `timestamp`,
`tx_hash`, `tx_index`, `log_index`, `block_index`, `ordinal`, `contract_address`,
`tx_from` and `tx_to`. They partition by UTC `date`. Use `block_index` for
the block-wide receipt log index. `log_index` is transaction-relative.
`contract_address` is the event emitter. For V4 the manager emits both events.
For a finalized chain, identify a swap by `(chain, block_num, block_index)`
and retain `block_id` when comparing snapshots.

Both outputs include `chain`, `protocol`, `project`, `version`, `factory`
and `pool`. A contract pool has a 20-byte address. On `evm_swaps`,
`factory_role` tells you how to interpret `factory`. A `factory` created
the contract pool. A V4 `manager` identifies a 32-byte pool ID within
that manager. An `emitter` is the approved event source, which can be a
vault, converter, pool, settlement or proxy. The original deployment
factory can be unknown in this case. For registered pools, join on
`chain`, `protocol`, `factory` and `pool`. The registry's `date` is the
creation day and can precede the trade by years.

The registry adds `token0`, `token1`, `fee`, `tick_spacing` and `hooks`.
Trader Joe preserves X/Y order even when X has the larger address.
V1 uses the zero address for ETH, and V4 can use zero for native
currency. The job checks the V4 pool ID against the ABI-encoded currencies,
configured fee, tick spacing and hooks. V3, Kyber and V4 store `fee` and
`tick_spacing` as decimal strings. Only V4 stores a `hooks` address. The
other families leave inapplicable fields as empty strings. For a V4 pool
with dynamic fees, `fee` holds the configuration flag `8388608`. Read the
decoded swap event for the fee applied to a trade.

`evm_swaps` adds `sender`, `user`, `input_token`, `input_amount`,
`output_token` and `output_amount`. The amounts are positive, exact decimal
integer strings in raw token units. The table omits symbols, decimals and
USD values. Keep amounts as strings when a query engine cannot represent
the full integer width.

| Protocol | Input direction | `user` |
|---|---|---|
| Uniswap V1 | ETH for TokenPurchase, token for EthPurchase | `tx_from` |
| Uniswap V2 | Exactly one nonzero input and one output of the other token | `tx_from` |
| Uniswap V3 | Positive pool delta is input, negative is output | `tx_from` |
| Uniswap V4 | Negative swapper delta is input, positive is output | `tx_from` |
| Aerodrome classic | Same direction rule as V2 | Event `sender` |
| Kyber Elastic | [Positive pool delta](https://github.com/KyberNetwork/ks-elastic-sc/blob/main/contracts/Pool.sol#L455-L482) | Event `sender` |
| Trader Joe LB | [X is the low 128 bits, Y the high 128](https://github.com/traderjoe-xyz/joe-v2/blob/main/src/libraries/math/PackedUint128Math.sol#L92-L107) of each packed amount | Event `sender` |
| Balancer V3 | Vault token in and amount in | `tx_from` |
| Bancor | Source token and source amount | Trader |
| Curve pool and CryptoSwap | Coin at the sold index and tokens sold | Buyer |
| CoW GPv2 | Sell token and sell amount | Order owner |
| DODO V2 | From token and amount to return amount | Event `sender` |
| WOOFi V2 | From token and amount to destination amount | Event `from` |

`sender` uses the event actor above, the buyer on V1, the event caller on
V2–V4 and the transaction sender on Balancer, whose swap omits a caller.
Either actor may be a router. V4 emits its
pool swap before `afterSwap` hooks, which can affect final settlement.
An ambiguous direction or missing pool produces no swap row. A malformed
or out-of-range amount fails validation.

## Progress and retries

Choose the first output day deliberately. Table creation records the
initial block in `fireparq.swaps.firstBlock`, including when an interruption
leaves the first day unpublished. Advance one closed day at a
time in block order. A repeat of the latest committed date with unchanged
inputs returns `unchanged`. An earlier date or a gap fails. A quiet day
advances progress even when there are no swap rows.

Registry commits precede the swap commit. These are individual Delta
transactions. A failed run can leave a registry ahead of `evm_swaps`.
Retry the same day with the same manifest and inputs. Read only committed
snapshots and use the swap table's progress for trade coverage.
If a published registry or the swap table goes missing, restore the
matching tables together. The job refuses to silently start a new history
beside an existing registry or to skip an interrupted first day.

For each new day the job loads registries by swap signature. V3 and Kyber
share one swap scan and keep both registries in memory together.
It also tracks the contract addresses across families and all accepted log
positions for the day. Allow for registry growth even on quiet days.

The job records the normalized manifest's hash in `fireparq.swaps.policySha256`
and fingerprints the covered event tables and active files. Keep these
outputs append-only. Changing a deployment, replacing an input table or
rewriting a covered day can require a rebuild. Use a fresh
Protocols root populated from the intended lake for a new policy or a new
start. Preserve the previous root while checking the replacement.

## Checking a run

The CLI writes JSON lines. Each `inputs` entry records the chain, policy
hash, pinned Delta versions in `snapshots` and covered block ranges for one family.
Use `coverage` for per-table candidate, accepted and excluded totals.
Shared signatures count once there. The per-family counters below can
include the same candidate in two families, for example a V3 pool that
has no match in the Kyber registry.
On a new day inspect each `family` entry's
`counts` and the final `evm_swaps` table result. Creation counts cover newly
scanned events, which can span many days on the first run. Swap counts cover
only the requested day.

| Count | Meaning |
|---|---|
| `unapproved` | Creation from an unlisted deployment or before its start block |
| `invalid_creation` | Creation failed pool validation |
| `new_pools` | First accepted creations |
| `duplicate_creation`, `conflict` | Existing key with matching or conflicting details |
| `unmatched` | Swap without a registered pool |
| `unapproved_swap` | Unlisted direct emitter or swap before activation |
| `missing_tokens` | Unresolvable Curve coin indices |
| `before_creation` | Swap at or before the pool's creation position |
| `ambiguous` | Execution without distinct assets, a valid pool or two positive directional amounts |
| `accepted` | Swap rows selected for this family |

Check that the final `rows` equals the sum of `accepted` across families.
An `unchanged` result skips the family scan. Exit 0 covers successful and
unchanged runs. Exit 1 signals a failed run, including an invalid manifest.
Usage and configuration errors exit 2.

## Before publishing

1. Review the factories, managers, direct emitters, coin lists, chain and earliest covered blocks.
   Run one closed day in an isolated Protocols root. Record the pinned
   source versions, scan cost, peak memory and per-family counts. Repeat
   the day and compare Delta versions, then advance one day.
2. Sample distinct keys against creation receipts, successful deployment
   frames or a verified pool store where available. Check swap direction
   and log indices against receipts. Investigate conflicts and quantify
   unmatched signatures before attributing volume to any venue.
3. Review writer ownership, table access, maintenance, catalog registration
   and monitoring separately before exposing the tables to readers. Keep
   the decoded event tables available for independent reconciliation.
