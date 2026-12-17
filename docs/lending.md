# Replay lending positions from raw v2

`fireparq derive lending` is a preview for **one reviewed window, one network
and one protocol**. It reads the [23-table raw v2 lake](chains/evm-v2.md#gas-and-balance-replay)
through the Delta log. It needs no Firehose connection, RPC or sink. A new
local root holds the [Delta tables](lending-schemas.md) and a `snapshot.json`
with the input table identity, pinned version, qualification digest, range
and row counts. The Core and DEX roots are untouched.

## Run a sample

Use an Ethereum raw v2 lake containing the full sample interval. Each
command needs a fresh absolute output path with an existing parent. For
a remote source, set the [normal S3 read settings](derived-tables.md)
and use an S3 URI for `--source`. Leave other derive options unset.

```bash
fireparq derive lending --source "$PWD/raw-v2" --output "$PWD/governance" \
  --qualification docs/examples/lending/aave-governance.json
fireparq derive lending --source "$PWD/raw-v2" --output "$PWD/ceth" \
  --qualification docs/examples/lending/ceth.json
```

The [AAVE sample](examples/lending/aave-governance.json) spans 26,610,415
through 26,610,421. The [cETH sample](examples/lending/ceth.json) spans
26,612,387 through 26,612,389. These dates select test windows.
Neither sample establishes a deployment height.

```sql
SELECT block_num, contract_address, address, amount
FROM delta_scan('governance/aave_governance_balances')
WHERE NOT also_in_erc20
ORDER BY block_num, address;

SELECT block_num, market, address, basis_kind, previous_value, value
FROM delta_scan('ceth/lending_holder_basis')
ORDER BY block_num, market, address;
```

## Choose the correct quantity

| Protocol | Network | Output |
| --- | --- | --- |
| `aave_governance` | Ethereum | `aave_governance_balances` holds low-104-bit AAVE token closes in base units. Includes zero. |
| `aave_v3` | BSC | Scaled aToken units and reserve state. Apply the correct index, clock and rounding. |
| `compound_v2` | Ethereum | cToken shares and market inputs. Stored and accrued underlying equivalents differ. |
| `compound_v3` | Ethereum | Signed Comet principal and supply and borrow indices. A borrower can have zero supply and growing debt. |

All three lending protocols write six tables. Start from `lending_clocks`
for the block time and expected counts, including quiet blocks.
`lending_epochs`, `lending_dependencies` and `lending_aliases` describe model
changes and bindings. `lending_holder_basis` and `lending_global_state` record
account changes and market inputs. Use the
[upstream valuation contract](https://github.com/pinax-network/substreams-evm-balances/blob/93db9eb6a4a748e37b6bb520d384cd50b52e4d75/docs/balance-state-contract.md)
with independently initialized holder and market state. Unknown holders
stay unknown. Interest can accrue without a write. These observations
cannot be forward-filled as daily token amounts.

Governance checks each close against the v0.7.8 ERC-20 projection of
the same block. `also_in_erc20` records an identical overlap. Conflicting
amounts abort publication. When augmenting the same Core decoder and source,
include only the additional rows, matching on network, block identity,
contract and address. For other versions, reconcile the actual Core keys
and amounts first. No rows are automatically inserted into Core.

## Qualify a window

A manifest specifies `protocol`, `first_block`, `parent_hash` for the
first block and a nonempty contiguous `block_hashes` array of lowercase
0x-prefixed 32-byte IDs. Use an independently verified finalized chain.
Governance accepts only the window. For the other models include
`parameters` with the corresponding upstream market configuration and
at least one market. Supply an object or a JSON string containing the
original JSON file. The string form preserves all original bytes including
a final newline for the clock's parameter hash. Preserve the manifest
alongside your evidence.

The job checks ancestry, raw v2 Extended v5 identity, header time, transaction
ordering, cumulative gas, receipts and frame evidence. It uses the pinned
[Substreams projections](https://github.com/pinax-network/substreams-evm-balances/tree/93db9eb6a4a748e37b6bb520d384cd50b52e4d75).
A model invalidation, suspension, refusal, missing input or mismatched clock
stops the entire snapshot. Qualify new epochs independently. Verify producer
and tracer semantics, proxy upgrades, market dependencies, and the state
preceding the first block before widening a window. A hash list alone
cannot authenticate a storage layout or establish continuous coverage.

The job stages every table beside the destination and renames the entire
snapshot into place once. It never resumes or appends to an earlier run.
After a failure use a fresh output path. A process killed without cleanup
may leave a private `.lending-*` staging directory. Treat only the requested
destination with a completed `snapshot.json` as published.

## Evidence

The [upstream observations](https://github.com/pinax-network/substreams-evm-balances/blob/93db9eb6a4a748e37b6bb520d384cd50b52e4d75/docs/lending-replay.md)
cover 34 sampled holder, market and block comparisons. No global holder
set was loaded. The Firehose Parquet comparison uses the same full captures
and the published Linux map packages, with no new archive calls.

| Replay | Blocks | Result |
| --- | --- | --- |
| AAVE governance | Ethereum 26,610,415–421 and 26,617,601–609 | 41 closes for 25 holders. 38 overlaps and three additions. |
| Compound V2 | Ethereum 26,612,387–389 and 26,616,602–604 | cETH redemption and cUSDC liquidation, including the rate-model declarations. |
| Compound V3 | Ethereum 26,616,012, 26,616,099, 26,616,819 and 26,617,026 with each parent and successor | Five USDC Comet holders, including negative principal. |
| Aave V3 | BSC 122,288,006–122,289,029 | 1,024 block clocks, four holder basis rows and 22 global state rows. |
