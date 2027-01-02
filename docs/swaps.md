# Derive swaps and pools from decoded events

`fireparq derive swaps` writes **one row per accepted execution log** to
`swaps` for one closed UTC day. Each row identifies both tokens and
both raw amounts. The 33 EVM families use 24 primary trade tables and
two additional hook event tables. The manifest selects trusted
deployments for a chain. SunPump is Tron-only and outside this EVM job.

The same command writes **one row per accepted pool key** to `pools`.
It combines the `<protocol>_pools` registries of all selected pool families
(up to 30). Read `pools` on its own. Adding the family tables would count
their rows twice. Every row identifies the first qualifying evidence and
the source of its ordered assets. CoW orders, Goliath and DODO routes have no
pool registry. A run with only those families advances an empty `pools`.

For pool volume, filter on **`execution_type = 'pool'`**. A two-hop
transaction can emit two pool executions plus a DODO `route` or a CoW
`order` fill. Adding those layers together can count the same volume
twice. Order and route records use the settlement or proxy in `pool`.

The job checks the finalized raw lake's block coverage and reads
[decoded Protocols events](schemas/evm-protocols.md). It writes the
selected registries, `pools` and `swaps` beside the event tables in the same
Protocols root. It needs no Firehose stream, RPC, live pool store or price
feed. Running `derive protocols` alone leaves these outputs untouched.

## One pair of tables per network

Each network has a separate Protocols root. In a catalog the Base tables
would be `base_protocols.swaps` and `base_protocols.pools`. Ethereum
would have its own pair in `eth_protocols`. A future Solana adapter
could reuse both names in its own namespace. This command currently
accepts EVM inputs only.

A protocol is a value in the `protocol` column. One job owns the whole
table for a network and publishes a closed day once. Use
`(chain, block_num, block_index)` as the EVM execution key. Excluding
the protocol from this key catches two adapters claiming the same log.
A later swap in the same transaction has its own log index.

### Adding a protocol

First follow [Adding DEX coverage](development.md#adding-dex-coverage)
to check the shared ABI, identify which event tables can be reused and
compare receipt fixtures with Substreams EVM DEX.

The manifest accepts an optional `"release": "2.1"` for a compatible
coverage change. Use two decimal integers without leading zeros. The
writer records the supplied label as the `fireparq.swaps.release` Delta
table property on both tables and each family registry. Keep the label
unchanged for that root, including on replay. Omitting it leaves the
property absent. The row's `version` identifies the DEX version.
A release label changes neither table names nor bucket names.

A new pool from a configured factory flows through the normal daily job.
A new protocol or deployment changes the reviewed manifest. The writer
checks its policy hash before opening new registries. It refuses a changed
manifest on both a replay and the next day. Running a second writer for
just the new protocol against the same table would violate this contract.

For a changed manifest, build a replacement in a separate Protocols root
with the full set of deployments. Keep the original available. Validate
each overlapping day by execution key, compare existing rows and counts
per protocol, and investigate any changed attribution. Compare the
[pool keys](#joining-trades-to-pools), evidence and ordered assets too.
Verify new rows and their first covered date. Publish one validated pair
under the same logical names through a separately reviewed catalog change.
Never concatenate overlapping copies of the table. This command performs
no catalog switch or automatic policy migration.

## Local example

From the repository root, run the self-contained
[integration test](../blocks/tests/derive_swaps.rs) with the
[development toolchain](development.md#build-and-test).

```bash
cargo test --locked -p blocks --test derive_swaps
```

The tests build temporary lakes from synthetic blocks on a loopback
server, decode the events, run the CLI and check both legs of a
transaction. The [registration](../blocks/tests/derive_swaps/registrations.rs),
[direct emitter](../blocks/tests/derive_swaps/direct.rs) and
[Curve](../blocks/tests/derive_swaps/curve.rs) fixtures also exercise pool
identity and asset lists across days. Repeating a date leaves Delta
versions unchanged. The tests remove their temporary files on exit.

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
then writes the pool registries, `pools` and `swaps`.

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
FROM delta_scan('./protocols/swaps')
WHERE date = DATE '2026-09-21' AND execution_type = 'pool'
ORDER BY block_num, block_index
```

## Inputs and coverage

Use the same `--source` and `--output` as
[`derive protocols`](derived-tables.md#the-protocols-job).
The source is the raw lake. The output must already contain the trade
tables for each selected family and the creation or registration tables
required by the chosen roles. Leave the other derive job options and
their environment overrides unset. The [shared storage settings](cli.md)
apply to both roots.

### Pools discovered from creation logs

| Manifest protocol | Creation table | Swap tables | Registry |
|---|---|---|---|
| `uniswap_v1` | `uniswap_v1_factory_evt_new_exchange` | `uniswap_v1_exchange_evt_token_purchase`, `uniswap_v1_exchange_evt_eth_purchase` | `uniswap_v1_pools` |
| `uniswap_v2` | `uniswap_v2_factory_evt_pair_created` | `uniswap_v2_pair_evt_swap` | `uniswap_v2_pools` |
| `uniswap_v3` | `uniswap_v3_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `uniswap_v3_pools` |
| `uniswap_v4` | `uniswap_v4_pool_manager_evt_initialize` | `uniswap_v4_pool_manager_evt_swap` | `uniswap_v4_pools` |
| `velodrome` | `aerodrome_pool_factory_evt_pool_created` | `aerodrome_pool_evt_swap` | `velodrome_pools` |
| `dyorpump` | `uniswap_v2_factory_evt_pair_created` | `uniswap_v2_pair_evt_swap` | `dyorpump_pools` |
| `ring_v2` | `uniswap_v2_factory_evt_pair_created` | `uniswap_v2_pair_evt_swap` | `ring_v2_pools` |
| `aerodrome` | `aerodrome_pool_factory_evt_pool_created` | `aerodrome_pool_evt_swap` | `aerodrome_pools` |
| `kyber_elastic` | `uniswap_v3_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `kyber_elastic_pools` |
| `traderjoe` | `traderjoe_lb_factory_evt_lb_pair_created` | `traderjoe_lb_pair_evt_swap` | `traderjoe_pools` |
| `pancakeswap_v3` | `uniswap_v3_factory_evt_pool_created` | `pancakeswap_v3_pool_evt_swap` | `pancakeswap_v3_pools` |
| `dyorswap_v2` | `uniswap_v2_factory_evt_pair_created` | `uniswap_v2_pair_evt_swap` | `dyorswap_v2_pools` |
| `velodrome_slipstream` | `velodrome_slipstream_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `velodrome_slipstream_pools` |
| `aero_slipstream` | `velodrome_slipstream_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `aero_slipstream_pools` |
| `aerodrome_slipstream` | `velodrome_slipstream_factory_evt_pool_created` | `uniswap_v3_pool_evt_swap` | `aerodrome_slipstream_pools` |
| `eulerswap` | V4 Initialize | V4 Swap with `eulerswap_pool_evt_swap` | `eulerswap_pools` |
| `erc4626_hook` | V4 Initialize | V4 Swap with `erc4626_hook_evt_hook_swap` | `erc4626_hook_pools` |

Slipstream factories share one creation signature. Use the reviewed factory
for each chain to distinguish Velodrome, Aero and Aerodrome. For example,
Base has both [Aero](https://github.com/dromos-labs/metadex-slipstream-public/blob/f99f2095918cab69eafeffa2c3d0a8762de737b7/deployment-addresses/cl-base.json#L2)
and [Aerodrome](https://github.com/aerodrome-finance/slipstream/blob/f8717faaae6e6717db3c8e3850149c01a79c0603/script/constants/output/DeployCL-Base.json#L7)
deployments. Aerodrome and Velodrome classic share an event layout with an indexed
stable flag. Use distinct approved factories. Ring V2 uses both wrapped
tokens as registered, without substituting the underlying assets.
DyorPump requires a launch factory whose registered pair is one of the two
ordered tokens. Keep the separate DYORSwap pair distinct.
See the [multi-day receipt checks](audit/795-multi-day.md).

### Additional DEX families

The [Ethereum example](examples/swaps/ethereum-expansion.json) selects only
these nine families. It is a fixture for checking new coverage in isolation.
For a complete network build, review the combined deployment list before the
first write. A later manifest change requires rebuilding the registries and
both aggregates together. Keep the raw Protocols tables.

| Manifest protocol | Pool evidence | Execution | Registry |
|---|---|---|---|
| `supernova_algebra` | Algebra `CustomPool` and reviewed `custom_deployers` | Existing V3 `Swap` | `supernova_algebra_pools` |
| `algebra` | Algebra `Pool` | Nine-field `Swap` | `algebra_pools` |
| `metric` | `PoolCreated` with matching factory | Terminal `Swap` | `metric_pools` |
| `curve_crypto_ng` | `TricryptoPoolDeployed` or `TwocryptoPoolDeployed` | Seven-field `TokenExchange` | `curve_crypto_ng_pools` |
| `balancer_v1` | `LOG_NEW_POOL` | `LOG_SWAP` | `balancer_v1_pools` |
| `balancer_v2` | Vault `PoolRegistered` then `TokensRegistered` in one transaction | Vault `Swap` | `balancer_v2_pools` |
| `fluid` | `DexT1Deployed` | `Swap` | `fluid_pools` |
| `dodo_v2` | `NewDPP`, `NewDSP` or `NewDVM` | Pool `DODOSwap` | `dodo_v2_pools` |
| `maverick_v2` | `PoolCreated` | `PoolSwap` | `maverick_v2_pools` |

Supernova requires a nonempty list of unique custom deployer addresses.
The separate Algebra adapter covers the standard factory and the two
extra fee fields. Neither fee is an additional trade. Metric uses the
second data word of the terminal event. It preserves the factory's token
order even when the first address is numerically larger. Bin fills do
not add volume.

For Curve use role `tricrypto` or `twocrypto`, preserving all coins in
deployment order. The [Unichain example receipts](../blocks/tests/derive_swaps/unichain_twocrypto.json)
use the [TwoCrypto factory](https://knowledge.curve.finance/developer/deployments/crvusd)
at `0xc9fe0c63af9a39402e8a5514f9c43af0322b665f` from block 31,587,515.
Each transaction also trades through other pools. Use the execution log
index when comparing the two new legs with existing coverage.

For DODO use role `dpp`, `dsp` or `dvm` on the corresponding factory.
Keep `dodo` route rows separate from `dodo_v2` pool legs. Administrators
can register an existing pool, so use the registration's provenance
without inferring the pool's creation date.

Balancer V1 binds tokens after creation and can change them. Its registry
records factory membership and leaves `assets` empty. Balancer V2 uses the
Vault address and the complete 32-byte pool ID. Check the packed address
and specialization against the registration, and pin the initial token set.
Membership changes after registration are outside this adapter. An asset
absent from that first list cannot qualify. A route with the same topic
but different indexed fields does not qualify as a Vault swap.

### Reviewed V4 hooks

Declare each reviewed pool once under its manager. The example selects one
EulerSwap v1 pool on Unichain. Use a new output root when changing the policy.

```json
{
  "chain": "unichain",
  "release": "2.1",
  "factories": [{
    "protocol": "uniswap_v4",
    "address": "0x1f98400000000000000000000000000000000004",
    "from_block": 0,
    "hooks": [{
      "protocol": "eulerswap",
      "address": "0xb5c643879006742699d1cc2581c28f177963a8a8",
      "pool_id": "0xe97d693d41eeab488bedbfbebcfee35627a3ac07108982cfb867ff1516b48fe5",
      "from_block": 25219201
    }]
  }]
}
```

Use the manager's earliest covered block and the hook pool's initialization
block. Each assignment binds a manager, a 32-byte pool ID and the hook
address from the validated PoolKey. The associated registry owns this
initialization exclusively. Other keys remain in `uniswap_v4_pools`.
A conflicting hook address or a start after initialization fails the run.

For a manager execution, require a zero/zero swap with a hook event
at the immediately preceding `block_index` in the same block and transaction.
Check the emitter, sender and either the Euler recipient (the manager) or
the ERC-4626 event's pool ID. The manager supplies the execution key.
Wraps and unsupported hooks remain outside these adapters.

A reviewed Euler hook can also set `"direct": true`, as in the
[Unichain 2.2 example](examples/swaps/unichain-2.2.json). This changes
the policy fingerprint. Omitting the field preserves the original policy.
Require a unique hook address, verified factory deployment, and an earlier
matching manager initialization. A direct swap uses the Euler log as
its execution key and keeps the manager and full pool ID for the join.
Exclude zero and manager recipients. A same-pool zero-delta V4 anchor
immediately after an apparent direct execution makes the pair ambiguous.
Neither leg counts. Other pools in the same transaction remain independent.
See the [receipt and day checks](audit/795-ethereum-unichain-swaps.md).
The raw Protocols tables preserve all decoded events.

### Balancer and Bancor roles

Omitting `role` selects direct approval for these two families. To require
historical evidence, set the role on **every** entry for that family and
decode the additional tables below. Bancor can use both factory roles
together. Within a family, mixing direct entries with role-based entries
fails manifest validation.

| Protocol | Manifest `role` | Approved address | Additional table | Required event |
|---|---|---|---|---|
| `balancer` | `vault` | V3 vault | `balancer_v3_vault_evt_pool_registered` | `PoolRegistered` in the vault reporting the swap |
| `bancor` | `factory` | ConverterFactory | `bancor_converter_factory_evt_new_converter` | `NewConverter(uint16,address,address)` |
| `bancor` | `legacy_factory` | BancorConverterFactory | `bancor_bancor_converter_factory_evt_new_converter` | `NewConverter(address,address)` |

The Balancer vault reports both the pool and its factory. Both swap
tokens must belong to the registered pool in that vault. A Bancor
factory must emit the signature for its role. The resulting converter
emits the trades. A `NewConverter` event identifies the converter and
owner but gives no asset list.

This synthetic manifest requires registration for Balancer and creation
logs from two generations of Bancor factories.

```json
{
  "chain": "mainnet",
  "factories": [
    {"protocol": "balancer", "role": "vault", "address": "0x1111111111111111111111111111111111111111", "from_block": 100},
    {"protocol": "bancor", "role": "factory", "address": "0x2222222222222222222222222222222222222222", "from_block": 100},
    {"protocol": "bancor", "role": "legacy_factory", "address": "0x3333333333333333333333333333333333333333", "from_block": 100}
  ]
}
```

### Deployments approved directly

The following table gives the trade inputs for both Balancer and Bancor
modes and the remaining direct deployments. With `role` omitted, approve
the emitter in `factories` and supply only the trade inputs. A pool first
appears in its registry on its first accepted swap in the output window.
An approved address alone creates no pool row.

| Manifest protocol | Approved direct address | Trade tables | Registry |
|---|---|---|---|
| `balancer` | V3 vault | `balancer_v3_vault_evt_swap` | `balancer_pools` |
| `bancor` | Standard pool converter | `bancor_standard_pool_converter_evt_conversion` | `bancor_pools` |
| `woofi` | WooPP V2 pool | `woofi_woo_pp_v2_evt_woo_swap` | `woofi_pools` |
| `curvefi` | Pool with ordered coins | `curve_pool_evt_token_exchange`, `curve_cryptoswap_evt_token_exchange` | `curvefi_pools` |
| `goliath` | IPropAMM venue | `propamm_i_prop_amm_evt_swapped` | None (route) |
| `cow` | GPv2 settlement | `cow_gpv2_settlement_evt_trade` | None (order fill) |
| `dodo` | V2 route proxy | `dodo_v2_route_proxy_evt_order_history` | None (route) |

The [Goliath example](examples/swaps/ethereum-goliath.json) pins the
Ethereum emitter from block 26,122,996. The event identifies both tokens,
the actual amounts and the caller, who supplies `user`. The contract can
change the backing vault for a pair. Both address fields identify the
emitter for this `route`. Never count the venue as an independent pool or
assign it to a second emitter with the same event signature.

Curve emits coin indices. Supply a reviewed `coins` array **in pool order**
for each Curve emitter. `assets` is an alternative spelling for this list.
Include at least two distinct canonical addresses. Preserve the zero
address where it represents the native currency. A missing or malformed
list fails validation. Negative, unknown or repeated indices exclude the
execution. Reordering the list changes the deployment policy.

Direct WOOFi and Bancor entries accept an optional reviewed `assets`
array of at least two distinct canonical addresses. Both sides of a
trade must appear in that list for the job to accept the trade.
Keep all assets in their reviewed order, including any that never trade
in the selected window. Without a list the registry records `[]`.
Other deployments reject manifest asset lists. In particular, one
Balancer vault can report many pools, each with its own assets.

This synthetic example approves two pools with different asset lists.

```json
{
  "chain": "mainnet",
  "factories": [
    {"protocol": "woofi", "address": "0x1111111111111111111111111111111111111111", "from_block": 100,
     "assets": ["0x5555555555555555555555555555555555555555", "0x3333333333333333333333333333333333333333", "0x4444444444444444444444444444444444444444"]},
    {"protocol": "curvefi", "address": "0x2222222222222222222222222222222222222222", "from_block": 100,
     "assets": ["0x5555555555555555555555555555555555555555", "0x3333333333333333333333333333333333333333", "0x4444444444444444444444444444444444444444"]}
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
- `from_block` is inclusive. The raw lake must already cover each factory,
  manager and hook activation when the job first runs. The first swap
  day can precede any of those activations. Include the full deployment
  list from day one and keep the actual activation heights. The job
  rejects activations beyond the pinned raw frontier.
- For each creation, initialization or registration input, the first run
  reads back to the earliest configured start on that input. If that
  start is after the first swap day, coverage begins at the start of
  the first swap day instead. The job requires sealed history even for
  inactive families. Their registries advance without rows until eligible
  evidence appears. Logs before activation cannot establish a pool.
- A direct emitter's start can predate the lake. Its trades count from
  the later of activation and the first output block. A direct pool with
  no accepted trade in that window stays absent from the registry.
- The raw lake must contain a later UTC date. Every required input must
  come from this lake, use the current decoder and have progressed beyond
  the last block of the requested day. Require sealed days and completed
  refills back to the selected start for each history and to the first
  output day for trades. An empty day still needs committed coverage.

The first valid event for a pool key wins. Later duplicates and conflicts
leave the record intact. Where a creation, initialization or registration
is required, a trade must follow it in `(block_num, block_index)` order,
even within a transaction. A contract claimed by two families or a
duplicate accepted swap position fails the run. Every accepted execution
requires distinct input and output assets and strictly positive quantities.

**Trust boundary.** The manifest and the decoded history determine which
pools qualify. The job does not inspect the call frame for a successful
`CREATE` or `CREATE2`. Neither registration nor the first observed trade
establishes a contract's deployment time.

## Reading the rows

All tables carry the source event's `block_num`, `block_id`, `timestamp`,
`tx_hash`, `tx_index`, `log_index`, `block_index`, `ordinal`, `contract_address`,
`tx_from` and `tx_to`. They partition by UTC `date`. Use `block_index` for
the block-wide receipt log index. `log_index` is transaction-relative.
`contract_address` is the event emitter. For V4 the manager emits both events.
For a finalized chain, identify a swap by `(chain, block_num, block_index)`
and retain `block_id` when comparing snapshots.

### Joining trades to pools

Both outputs include `chain`, `protocol`, `project`, `version`, `factory`
and `pool`. A contract pool has a 20-byte address. V4 uses a 32-byte pool
ID within its manager. Balancer V2 uses a 32-byte pool ID within its Vault. In `swaps`, `factory_role` describes the value
of `factory`.

| `factory_role` | Value in `factory` |
|---|---|
| `factory` | The approved pool factory, or the factory named by a Balancer registration |
| `manager` | The V4 PoolManager |
| `emitter` | The approved direct source, including the Balancer V2 Vault and direct V3 Vault |

Filter on `execution_type = 'pool'` and join `swaps` to `pools` on
`(chain, protocol, factory, pool)`. **For Balancer V3**, join on
`(chain, protocol, contract_address, pool)` in both modes. The vault
emits both the registration and the swap, and a registration in a
different vault cannot qualify the trade. Leave `date` out of the join.
The registry date belongs to the evidence log and can precede the swap
by years.

```sql
SELECT s.tx_hash, s.block_index, s.protocol, s.pool,
       s.input_token, s.input_amount, s.output_token, s.output_amount,
       p.evidence, p.assets, p.created_at, p.creation_tx_hash, p.initiator
FROM delta_scan('./protocols/swaps') AS s
LEFT JOIN delta_scan('./protocols/pools') AS p
  ON s.chain = p.chain AND s.protocol = p.protocol AND s.pool = p.pool
 AND CASE WHEN s.protocol = 'balancer'
          THEN s.contract_address = p.contract_address
          ELSE s.factory = p.factory END
WHERE s.execution_type = 'pool' AND s.date = DATE '2026-09-21'
```

For every pool execution, expect exactly one match. A NULL `evidence`
or a repeated execution key indicates a missing or ambiguous join.
Do not assume a NULL `created_at` means the join failed.

### Pool evidence and assets

`pools` and all 30 registries share a schema. `evidence` describes the source
of the row. `timestamp`, `tx_hash` and `tx_from` always describe that
event, including when the first accepted trade supplied the evidence.

| `evidence` | Source event | `created_at`, `creation_tx_hash`, `initiator` |
|---|---|---|
| `creation` | Approved factory creation, including Bancor `NewConverter` | Event timestamp, transaction hash and transaction sender |
| `initialization` | V4 `Initialize` | Event timestamp, transaction hash and transaction sender |
| `registration` | Balancer V3 registration, Balancer V2 initial token registration or DODO V2 registration | All three NULL |
| `first_swap` | First accepted pool execution in the selected output window | All three NULL |

`initiator` identifies the transaction sender. The event can identify
other actors separately. Supernova and Curve NG record their deployer in
`pool_creator`. Balancer V1 records its caller there and DODO V2 records
the creator reported by its factory. Balancer V3 registration records
`role_accounts.pool_creator` as `pool_creator`, and Bancor creation records
`owner` from `NewConverter`. Both fields use an empty string when the
event omits the role.

`assets` is a non-null `ARRAY<STRING>` of token addresses in source order.
`asset_source` describes where the complete list comes from. The job
never infers a pool's inventory from traded pairs.

| `asset_source` | Contents of `assets` |
|---|---|
| `creation` | Ordered tokens from creation, including all Curve NG coins and native ETH first for Uniswap V1 |
| `initialization` | V4 currencies in PoolKey order |
| `registration` | Balancer V2 initial tokens, V3 `token_config[].token` in Vault order or DODO V2 base and quote |
| `manifest` | Reviewed Curve coins or the optional direct WOOFi or Bancor list |
| `unknown` | `[]` for Balancer V1, direct Balancer V3, Bancor creation, or direct WOOFi or Bancor without a reviewed list |

Preserve the order even when the addresses are unsorted, as for Trader
Joe X/Y. V1 uses the zero address for ETH. V4 and Curve can also use zero
for native currency. An empty list means the complete set is unknown.
Use the swap's `input_token` and `output_token` to identify the traded
pair regardless of the length of `assets`.

For example, DuckDB reads `assets` as `VARCHAR[]`. To find Curve pools
with at least three assets, query their Delta snapshot. DuckDB list
indices start at one, so `assets[3]` corresponds to Curve coin index 2.

```sql
SELECT chain, pool, assets, assets[3] AS third_token, evidence, asset_source
FROM delta_scan('./protocols/pools')
WHERE protocol IN ('curvefi', 'curve_crypto_ng') AND len(assets) >= 3
```

V3, PancakeSwap V3, Kyber and V4 store `fee` and `tick_spacing` as decimal strings.
Balancer registration stores its initial raw `swap_fee_percentage` in
`fee` and leaves `hooks` empty. V4 and reviewed V4 hooks retain the `hooks` address
and PoolKey settings. Slipstream stores the positive tick spacing and
leaves the fee empty because the factory event omits it.
Inapplicable configuration fields use empty strings. The job checks
the V4 pool ID against the ABI-encoded currencies, configured fee, tick
spacing and hooks. For a V4 pool with dynamic fees, `fee` holds the
configuration flag `8388608`. Read the decoded swap event for the fee
applied to a trade.

### Execution rows

`swaps` adds `sender`, `user`, `input_token`, `input_amount`,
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
| PancakeSwap V3 | V3 direction, keep the protocol fees separate from the two balance deltas | `tx_from` |
| DYORSwap V2 | Same direction rule as V2 | `tx_from` |
| Slipstream (Velodrome, Aero or Aerodrome) | Same direction rule as V3 | `tx_from` |
| EulerSwap v1 | One net input after fees and the opposite output, excluding reserves | `tx_from` |
| ERC-4626 hook | Positive hook delta is input, negative is output | `tx_from` |
| DyorPump | Same direction rule as V2 for the launch token | `tx_from` |
| Ring V2 | Same direction rule as V2, keeping the registered wrapped assets | `tx_from` |
| Aerodrome and Velodrome classic | Same direction rule as V2 | Event `sender` |
| Kyber Elastic | [Positive pool delta](https://github.com/KyberNetwork/ks-elastic-sc/blob/main/contracts/Pool.sol#L455-L482) | Event `sender` |
| Trader Joe LB | [X is the low 128 bits, Y the high 128](https://github.com/traderjoe-xyz/joe-v2/blob/main/src/libraries/math/PackedUint128Math.sol#L92-L107) of each packed amount | Event `sender` |
| Supernova and Algebra | Positive pool delta is input, negative is output | `tx_from` |
| Metric | Signed 128-bit pool deltas, token 0 high and token 1 low. Positive is input | `tx_from` |
| Curve CryptoSwap NG | Factory coin at the sold index and tokens sold | `tx_from` |
| Fluid T1 | `swap0to1` selects token 0 as input when true. Preserve the emitted native sentinel | `tx_from` |
| Maverick V2 | `params.token_a_in` selects the input. Use executed amounts for either request mode | `tx_from` |
| DODO V2 pools | Pool-reported token and amount on both sides | `tx_from` |
| Balancer V1, V2 and V3 | Explicit token in and amount in | `tx_from` |
| Bancor | Source token and source amount | Trader |
| Curve pool and CryptoSwap | Coin at the sold index and tokens sold | Buyer |
| CoW GPv2 | Sell token and sell amount | Order owner |
| DODO route | From token and amount to return amount | Event `sender` |
| WOOFi V2 | From token and amount to destination amount | Event `from` |

`sender` uses the event actor above, the buyer on V1, the event caller on
V2–V4 and the transaction sender on Fluid and Balancer V2/V3, which omit a caller.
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

The job commits the family registries first, then `pools`, then `swaps`.
These are separate Delta transactions. Use the `swaps` head as the last
complete day. For a consistent snapshot while a run is in progress, limit
pool evidence to that block too. A registry or `pools` can be one day
ahead after an interruption. Retry the same day and manifest. The job
reuses committed tables and completes missing work. If a published table
goes missing, restore the matching outputs together.

The first `pools` commit starts at the earlier of the first swap window
and the earliest registry start. The job streams accepted rows in batches
from committed registry files into independent Delta files by evidence
date. Later commits only copy newly covered partitions. Account for the
extra copy of pool rows and the read of new registry files. Before replay
or append, the writer checks the registry table identities, active files
through the published `pools` head and per-date row totals. A partially
committed next day leaves the earlier history verifiable.

For each new day the job loads registries by swap signature. V3, Kyber
and Slipstream share one scan, as do V2 and DYORSwap. V4 and its reviewed
hooks use one manager scan. Allow memory for each group's registries
and that day's matching hook events.
It also tracks the contract addresses across families and all accepted log
positions for the day. Registration and first-observation inputs keep one
candidate row per new pool until that day's signatures have been compared.
Allow for registry growth even on quiet days.

The job records the normalized manifest's hash in `fireparq.swaps.policySha256`
and fingerprints the covered event tables and active files. A registry
based on `first_swap` fingerprints its trade inputs. The other registries
fingerprint their creation, initialization or registration inputs. Keep
these outputs append-only. Changing a deployment, role, asset list or
start, replacing an input table or rewriting a covered day can require
a rebuild.

### Replacing prototype tables

The earlier prototype used `evm_swaps` and registries with `token0` and
`token1`. The `swaps` table has a new storage path and table identity.
Pool registries replace the two token columns with `assets` and add
provenance fields. Use a fresh Protocols root for the replacement.
This also applies to a prototype that published `swaps` without `pools`.
Preserve the old root while checking the new one.

1. Run `derive protocols` against the intended raw lake with the new
   output root. Include the trade tables and all history required by
   the manifest. Wait until the required ranges are sealed.
2. Pass the same roots to `derive swaps` and replay closed dates from
   the intended first output day in order. Rebuild the registries,
   `pools` and `swaps` together.
3. Compare execution counts, pool keys, evidence and asset order.
   Update readers to use `assets` and the corresponding join keys before
   switching them to the new root.

## Checking a run

The CLI writes JSON lines. Each `inputs` entry records the chain, policy
hash, pinned Delta versions in `snapshots` and covered block ranges for
one family. Use `snapshots` to check every input when a family reads
multiple tables. Direct emitters have no separate creation range.
Record `release` and each entry in `deployments` for coverage reviews.
`first_swap_block` is the later of the first swap window and `from_block`.
`first_swap_date` is its UTC date. These are eligibility bounds and can
fall after the requested day. For example, a first run on Monday with
a factory that activates on Wednesday records Wednesday as its first
eligible day. Replay Tuesday and Wednesday in order with the same manifest.
Check exclusions before comparing market share.

For each trade table, `coverage` reports `candidates`, `accepted` and
`excluded` for the requested day. Shared signatures count once there.
Manager-mediated hook legs supply evidence for the V4 count. An opted-in
Euler pool also reports `mode=direct` for candidate logs sent to nonzero
recipients outside the configured managers. The hook family's `inputs` entry lists its manager, hook address,
pool ID, direct execution setting and first eligible block.
The same candidate can appear in two families' counters, for example a
V3 pool with no match in the Kyber registry. Read the `counts` on each
`family` entry separately. Newly scanned creation, initialization and
registration events may cover many days on the first run. Trade counts
and new first-swap observations cover the requested day.

| Count | Meaning |
|---|---|
| `unapproved` | Pool event from an unlisted deployment, before activation or outside the configured role |
| `invalid_creation` | Pool event failed validation |
| `new_pools` | New registry rows, including pools established by their first accepted trade |
| `duplicate_creation`, `conflict` | Existing key with matching or conflicting details |
| `unmatched` | No qualifying pool, including a pool absent from the reporting vault or an unknown converter |
| `unapproved_swap` | Unlisted direct emitter or swap before activation |
| `missing_tokens` | Unresolvable Curve indices or an asset outside the reviewed or registered list |
| `before_creation` | Swap at or before the pool's creation, initialization or registration log |
| `ambiguous` | Execution without distinct assets, a valid pool or two positive directional amounts |
| `accepted` | Execution rows selected for this family |

The `pools` table log counts rows newly copied into the combined table.
After an interruption these can include an earlier attempt's registry
commits. Check that each trade table's `candidates` equals `accepted` plus `excluded`.
The final `swaps` row count should match both the sum of accepted
executions across tables and the sum across families. This count includes
pool executions, orders and routes. An `unchanged` result skips the
family scan. Exit 0 covers successful and unchanged runs. Exit 1 signals
a failed run, including an invalid manifest. Usage and configuration
errors exit 2.

## Before publishing

1. Review the chain, factories, managers, vaults, direct emitters, roles,
   asset lists and earliest covered blocks. Run one closed day in an
   isolated Protocols root. Record the pinned source versions, scan cost,
   peak memory and per-family counts. Repeat the day and compare Delta
   versions, then advance one day.
2. Sample pool keys against the receipts for their evidence logs. Check
   deployment frames where available and reconcile swap direction, assets
   and log indices with receipts. Investigate conflicts and quantify
   unmatched signatures before attributing volume to any venue.
3. Review writer ownership, table access, maintenance, catalog registration
   and monitoring separately before exposing the tables to readers. Keep
   the decoded event tables available for independent reconciliation.
