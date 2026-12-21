# December 19 UTC swap qualification

[Fireparq #795](https://github.com/pinax-network/firehose-parquet/pull/795)
uses the same event layouts as
[the shared ABI readers](https://github.com/pinax-network/substreams-abis/commit/d102840109a3caeb5658248c9e6f04bc0f99b024).
The reference consumer is
[Substreams EVM DEX](https://github.com/pinax-network/substreams-evm-dex/commit/8397419df493cefdb7ab6aa27c0338b8094256b6).
These are single-day, offline checks for December 19, 2026. They do not
change a catalog, a bucket policy, a scheduled worker or a release.

The [expanded multi-day audit](795-multi-day.md) supersedes the scope
below. The initial local comparison used [the earlier manifest](https://github.com/pinax-network/firehose-parquet/blob/758f71051b96b6cea5e8d3629b41827bd0a0153a/docs/examples/swaps/unichain-2.2.json).
Two further Velodrome classic executions bring the expected count for
December 19 to 55,548.

## Unichain

Read the day from the Raw v2 logs Delta snapshot at version 1,876.
That snapshot contains 260,588 logs for the day. Compare against
version 1 of both private 2.1 outputs. The raw source covered blocks
66,890,041 through 66,976,440. The existing pilot has 1,064,464 pool
rows, and every one of its 55,529 execution keys matches one prior pool
with both traded assets.

| Family | Pilot | Local check | Difference |
|---|---:|---:|---:|
| Uniswap V2 | 243 | 243 | 0 |
| DYORSwap V2 | 2 | 2 | 0 |
| Uniswap V3 | 6,094 | 6,094 | 0 |
| Velodrome Slipstream | 166 | 166 | 0 |
| Uniswap V4 | 49,008 | 49,008 | 0 |
| ERC-4626 hook | 1 | 1 | 0 |
| EulerSwap | 15 | 30 | +15 |
| Curve TwoCrypto NG | 0 | 2 | +2 |
| **Total** | **55,529** | **55,546** | **+17** |

For a local comparison, filter raw payloads by the V2, V3, V4, Euler,
ERC-4626 and extended Curve event signatures. These yielded 55,566 logs.
Replay them in block and receipt order. The 15 Euler and one ERC-4626
manager legs use their V4 anchors as execution keys. Three wraps and
one liquidity event have no swap. The other 55,546 execution keys are
distinct. Check each key against the old outputs plus the independently
verified additions. Compare protocol, pool, factory, both tokens and
amounts, transaction origin and transaction hash. The comparison used
reconstructed envelopes and the pilot's existing pool evidence for the
330 active prior keys. The new Curve pool was checked against its
creation receipt. It did not regenerate the entire registry from genesis.

- [Direct Euler evidence](../../blocks/tests/derive_swaps/unichain_euler.json)
  covers seven deployments and 15 executions across 13 transactions.
  The [Euler V1 factory](https://github.com/euler-xyz/euler-interfaces/blob/5f9bacae91f395efeb77ef448b6d21226ef85ad0/addresses/130/EulerSwapAddresses.json)
  emitted PoolDeployed in each initialization transaction. Each direct
  execution had an input transfer to the pool, forwarding to its vault,
  and the matching output to a non-manager recipient. Each net amount
  matched the gross input less the integer fee rounded down. Six existing
  V4 pool IDs move to Euler, the seventh was already in its registry.
  No pool in this group gains a second identity.
- [Curve evidence](../../blocks/tests/derive_swaps/unichain_twocrypto.json)
  covers both transfers on both swaps, the prior factory deployment and
  the token order. The executions at 66,920,401 / 21 and 66,966,175 / 9
  are distinct legs in transactions that contain other swaps.

The initial 2.2 example adds these reviewed
deployments to the pilot. Treat it as a new coverage policy. Never append
it to an existing 2.1 output. A full run must recompute the registry from
decoded events and repeat the join and replay checks. The sample does not
establish historical completeness, coverage of unknown signatures or the
correct direction of arbitrary exact-output hook transactions.

## Ethereum

The Raw v2 logs snapshot at Delta version 5,097 contains 6,528,165 logs for
the day. Filter the eight new execution signatures and include seven-field
V3 events only at previously verified Supernova emitters. Counts below
test ABI compatibility. Many deployments can emit the same ABI.

| Layout | Candidates | Decoded by both implementations |
|---|---:|---:|
| Metric terminal | 8,065 | 8,065 |
| Curve NG | 4,922 | 4,922 |
| Balancer V1 | 2,627 | 2,627 |
| Balancer V2 | 2,202 | 1,953 |
| Fluid | 2,051 | 2,051 |
| DODO V2 | 1,181 | 1,181 |
| Supernova V3 subset | 929 | 929 |
| Maverick V2 | 722 | 722 |
| Algebra nine-field | 69 | 69 |
| **Total** | **22,768** | **22,519** |

The [alternate emitter](https://etherscan.io/address/0xf76354d525cb238382168d64f6ee73c2b3afd6b5)
used the same Vault signature with only two topics and four data words.
All 249 logs carried the identifier `enso-fast-v1`. The canonical Vault
decoded 1,953 of 1,953. Do not count route summaries as pool volume.

Twelve observed deployments passed local creation, swap, pool join, next
day and replay checks with the [subset manifest](../examples/swaps/ethereum-expansion.json).
Before a full Ethereum build, combine the approved deployments with the
rest of the intended coverage. Verify every pool key using the required
decoded histories. This check cannot establish the number of unmatched
pool joins across the whole network.

## Repeat the committed receipt checks

The tests use real payloads and origins with shorter block and date
sequences. The day-wide comparisons above require the original source
snapshots. The full Delta datasets are outside this repository.

```sh
cargo test --locked -p fireparq-derive --lib
cargo test --locked -p blocks --test derive_swaps
```
