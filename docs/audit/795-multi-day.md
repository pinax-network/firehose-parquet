# December 2026 swap coverage

[Fireparq](https://github.com/pinax-network/firehose-parquet/pull/795),
[shared readers](https://github.com/pinax-network/substreams-abis/commit/b2eba7ef2f4f18a22f7b1aa39269f0ba1a66db50) and
[Substreams EVM DEX](https://github.com/pinax-network/substreams-evm-dex/pull/18)
use the same receipt shapes. The [single-day replay](795-ethereum-unichain-swaps.md)
used an earlier deployment list. The census below screens a wider set of logs.
None of the counts measure USD volume.

## Ethereum, December 1–19 UTC

Read the active adds for the 19 closed dates at Raw v2 logs Delta version
5,097, ID `d0e3cd85-0cac-4674-9556-5492eacb170c`. Select the partition date,
topic 0 and emitter. Check each date against the snapshot row counts.
The eight layouts are Metric terminal, Curve NG, Balancer V1 and V2,
Fluid T1, DODO V2, Maverick V2 and nine-field Algebra. Counts are signature
candidates before indexed-layout checks or historical joins. The wider
screen compared all topics against local bindings and looked up a sample
of frequent unknown topics. A signature match alone cannot qualify a venue.

| Day | Raw logs | Eight layouts | Swapped | Goliath |
|---|---:|---:|---:|---:|
| 1 | 6,006,343 | 26,315 | 15,446 | 4,970 |
| 2 | 6,010,370 | 25,214 | 16,693 | 5,657 |
| 3 | 5,397,229 | 23,014 | 20,205 | 7,592 |
| 4 | 5,921,881 | 43,333 | 20,975 | 9,574 |
| 5 | 5,464,970 | 26,587 | 22,841 | 11,335 |
| 6 | 6,273,283 | 23,525 | 21,164 | 11,911 |
| 7 | 5,666,122 | 24,951 | 17,772 | 8,997 |
| 8 | 5,466,311 | 24,556 | 12,611 | 6,758 |
| 9 | 6,991,499 | 20,614 | 15,377 | 8,484 |
| 10 | 6,595,729 | 23,286 | 16,902 | 7,979 |
| 11 | 6,747,804 | 21,598 | 17,197 | 7,685 |
| 12 | 6,379,383 | 19,491 | 12,942 | 5,439 |
| 13 | 5,535,421 | 14,138 | 10,646 | 3,893 |
| 14 | 6,628,821 | 20,692 | 15,709 | 4,979 |
| 15 | 7,372,211 | 21,900 | 18,574 | 6,624 |
| 16 | 6,861,999 | 22,221 | 21,559 | 8,989 |
| 17 | 6,828,095 | 22,129 | 20,066 | 5,002 |
| 18 | 6,540,224 | 29,543 | 20,743 | 11,828 |
| 19 | 6,528,165 | 21,839 | 16,168 | 9,835 |
| Total | 119,215,860 | 454,946 | 333,590 | 147,531 |

All 147,531 Goliath matches are included in the 333,590 Swapped matches.
Other emitters need independent checks. The [deployed code](https://etherscan.io/address/0x4367985a63063fc970b009c6e599e9225181f551#code)
can replace the vault for a pair. In the [sample receipt](https://etherscan.io/tx/0xca85f2f84457b08c2df7945a8407405d28ea9d067412095c8e2a3cbe8f16492d#eventlog)
logs 2544 and 2545 show 850741160645822720 raw WETH in and 1222187563
raw USDC out. Only log 2546 qualifies for the reviewed emitter. A second
emitter uses the same ABI at 2549. Count neither as proven vault volume.

The frequent Exchange topic beginning `0xa6fee243` had 316,075 occurrences.
Two other HookSwap shapes had 17,199 and 320. The caller, emitter,
transfer direction and possible overlap with a manager or route still
need independent proof. Whole-network Ethereum joins remain unmeasured.

## Unichain December 1–20, 2026 UTC

The local candidate census projected 1,820,807 distinct pool executions from 7,470,611 raw logs. This measures twenty closed days with real receipts, pool evidence and independent amount checks. It does not recreate the entire writer state from genesis or certify every transaction status, ABI or unknown signature. The private pilot only wrote December 19. That day's expected total rises from 55,529 to 55,548, up 15 direct EulerSwap, two Curve TwoCrypto and two Velodrome V2 executions.

### Evidence and accounting

- Raw v2 logs Delta 1,876, ID `4fdc572f-fad2-4b78-be46-9f773e2614b8`, with the next day's partition present. The scan used only active files named by the Delta log. The prior 2.1 pools table at Delta version 1 supplied creation evidence through December 19. The only additional traded V4 ID appeared on December 20 at block 67,016,022, log 0. [Initialize](https://uniscan.xyz/tx/0xf25a118dc9b52c098a7916c585d24341862de8481e40fd300c3d074cc96530da#eventlog) predates all 20 executions and recomputes to their pool ID.
- Checked all topics against the 105 layouts plus 11 distinct discovery signatures at [758f7105](https://github.com/pinax-network/firehose-parquet/commit/758f71051b96b6cea5e8d3629b41827bd0a0153a). The subsequent PropAMM signature returned zero. Eight execution signatures matched, covering V2, V3, V4, EulerSwap, ERC-4626, Velodrome V2, StableSwap and CryptoSwap NG. Identical signatures across venues are counted once. Each selected block number and block log index was unique within the date.
- 1,821,484 candidates minus 446 hook evidence logs and 231 exclusions gives 1,820,807 projected executions. Evidence comprises 385 Euler and 61 ERC-4626 legs counted at adjacent zero-delta V4 anchors in the same receipt. A further 355 direct Euler legs use their own log indices.
- Independent raw transfers checked for all 633 Velodrome V2, Ring, DyorPump, Curve and direct Euler legs. Four Euler outputs used two vault transfers to the same recipient. Their sums equal the event amounts. The incoming gross amount minus the integer fee matches the reported net input.
- Added coverage versus the original 2.2 example at 758f7105 is 183 executions. [Velodrome V2](https://github.com/velodrome-finance/indexer/blob/main/config.yaml) adds 79 across four pools. [Ring V2](https://ringprotocol.gitbook.io/ring/docs/deployments) adds 35 in one pair using the actual wrapped assets. [Curve TriCrypto](https://docs.curve.finance/developer/deployments/crosschain/) adds 16 across five pools. Ten further [EulerSwap V1](https://github.com/euler-xyz/euler-interfaces/blob/5f9bacae91f395efeb77ef448b6d21226ef85ad0/addresses/130/EulerSwapAddresses.json) pools add 44 direct and two manager executions. DyorPump adds seven trades in seven launch pools. Every new Euler hook has an earlier V4 initialization and a matching factory deployment in the same transaction. The ten pool IDs move from V4 to Euler without duplicating IDs.
- Projected totals by family are 1,575,225 Uniswap V4, 223,393 Uniswap V3, 15,633 Velodrome Slipstream, 5,436 Uniswap V2, 740 EulerSwap, 110 Curve StableSwap, 79 Velodrome V2, 61 ERC-4626, 47 Curve NG, 41 DYORSwap V2, 35 Ring V2 and seven DyorPump.

The seven DyorPump trades occur on the launch token itself. Each matches the [DyorPumpToken](https://unichain.blockscout.com/address/0x1713c16845aa5003adacb2e2b8de35225a507935?tab=contract) runtime, the [factory](https://uniscan.xyz/address/0xfeb89bb9f7ad834c86d52985bc656cd333427ff8), both raw asset transfers and the launch router while `complete()` is false. The [creation transaction](https://uniscan.xyz/tx/0x8e5924ba480f88c75bbe69c192b5fa2d05b00c0966a7b39529a51822233df28b#eventlog) registers a separate DYORSwap V2 pool earlier in the same transaction for the same token pair. Preserve both identities by factory and pool. In all seven trades, sellers paid the launch token and received WETH. The launch token was asset 0 twice and asset 1 five times. The factory order matched each token’s `token0()` and `token1()` at the trade block.

### Exclusions

| Count | Reason |
|---:|---|
| 160 | Zero V4 deltas on [WETHHook](https://uniscan.xyz/address/0x730b109bad65152c67ecc94eb8b0968603dba888#code), native ETH/WETH wrapping |
| 28 | Zero V4 deltas without a hook, accompanying liquidity changes |
| 16 | Zero V4 deltas with hook `0xc468a5e2a52d05e28b04802abe7ce31c13eda080`, two liquidity changes, no approved two-sided hook evidence |
| 7 | Zero V4 deltas with [virtual routing hook](https://unichain.blockscout.com/address/0x3d2571a74442d9114596f90da2a34e930c2b5840), all seven transactions contain an underlying V3 execution. [Example](https://uniscan.xyz/tx/0xbae0a3e0ef5a3b8762ec18e983f8f5b7383745c8234fe9bf49f56fbe7caa9869#eventlog). Counting the outer receipt as another trade risks duplicate volume. |
| 3 | Zero V4 deltas with [lending asset hook](https://uniscan.xyz/address/0xf1336bfdac8133f9ce612fd32939fdb56751c088), no approved hook amount event |
| 10 | One-sided V4 deltas, eight without hooks and two with SuperDCAGauge |
| 1 | V2 input and output on the same asset, [receipt](https://uniscan.xyz/tx/0xc106def1badb3e6579834e220990cf4bcb376cb90a4a3af1de2d20aee19a8104#eventlog) |
| 5 | Two pairs at [PancakeFactory-compatible deployment](https://unichain.blockscout.com/address/0x1ee365b3230cd52c17a7a40633a0c53b2f11411b). Reverse registration matches. The contract name does not prove an official Pancake deployment. |
| 1 | [SLAP pool](https://uniscan.xyz/address/0x48d02742bc1b6ccff63e0e463437d5c4d0c124e7) at `0x3bfbd9693b84cc03b698208284786d930f00c0ab`. Pair registration matches, venue unverified. |

The 231 exclusions include six unapproved V2 and 225 zero, one-sided or same-asset cases. Some candidates represent wraps or liquidity changes. A wider screen of 617 frequent topics outside the known inventory retrieved 509 signature hints, which remain unsuitable by themselves for venue attribution. Route, wrapper and fee reports need separate provenance.

### Daily reconciliation

The last three columns measure additions over the original 2.2 example, auxiliary hook events and excluded candidates. Velo V2, Ring, Tri, Euler+ and Pump show the five contributions to the added count. The eligible column includes those additions.

| day | logs | candidates | eligible | Velo V2 | Ring | Tri | Euler+ | Pump | added | evidence | excluded |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 346,043 | 80,151 | 80,070 | 2 | 1 | 2 | 0 | 0 | 5 | 75 | 6 |
| 2 | 290,599 | 62,697 | 62,654 | 0 | 0 | 3 | 0 | 0 | 3 | 30 | 13 |
| 3 | 916,658 | 226,643 | 226,591 | 10 | 2 | 3 | 7 | 0 | 22 | 35 | 17 |
| 4 | 730,193 | 205,552 | 205,518 | 11 | 2 | 0 | 9 | 0 | 22 | 25 | 9 |
| 5 | 825,042 | 223,630 | 223,575 | 19 | 5 | 4 | 9 | 0 | 37 | 30 | 25 |
| 6 | 378,056 | 94,204 | 94,191 | 5 | 5 | 0 | 3 | 0 | 13 | 3 | 10 |
| 7 | 384,088 | 97,599 | 97,555 | 12 | 2 | 0 | 2 | 0 | 16 | 34 | 10 |
| 8 | 263,234 | 62,136 | 62,105 | 1 | 0 | 0 | 0 | 0 | 1 | 19 | 12 |
| 9 | 367,220 | 90,392 | 90,353 | 1 | 2 | 0 | 5 | 0 | 8 | 26 | 13 |
| 10 | 291,214 | 68,129 | 68,090 | 0 | 1 | 1 | 3 | 0 | 5 | 27 | 12 |
| 11 | 267,953 | 61,188 | 61,171 | 3 | 1 | 0 | 0 | 0 | 4 | 11 | 6 |
| 12 | 134,590 | 22,662 | 22,650 | 0 | 2 | 1 | 0 | 0 | 3 | 10 | 2 |
| 13 | 154,680 | 31,061 | 31,043 | 2 | 1 | 0 | 1 | 0 | 4 | 9 | 9 |
| 14 | 284,735 | 70,482 | 70,433 | 2 | 2 | 0 | 0 | 0 | 4 | 11 | 38 |
| 15 | 307,135 | 72,991 | 72,959 | 0 | 0 | 1 | 3 | 0 | 4 | 19 | 13 |
| 16 | 316,437 | 76,811 | 76,775 | 2 | 2 | 0 | 1 | 7 | 12 | 26 | 10 |
| 17 | 321,366 | 75,116 | 75,102 | 4 | 5 | 1 | 1 | 0 | 11 | 7 | 7 |
| 18 | 338,782 | 83,714 | 83,693 | 3 | 1 | 0 | 1 | 0 | 5 | 13 | 8 |
| 19 | 260,588 | 55,568 | 55,548 | 2 | 0 | 0 | 0 | 0 | 2 | 16 | 4 |
| 20 | 291,998 | 60,758 | 60,731 | 0 | 1 | 0 | 1 | 0 | 2 | 20 | 7 |
| Total | 7,470,611 | 1,821,484 | 1,820,807 | 79 | 35 | 16 | 46 | 7 | 183 | 446 | 231 |


## Reproduction and limits

Use the [Unichain manifest](../examples/swaps/unichain-2.2.json) on a
replacement build. For each UTC date match pool events to their earliest
trusted creation before the execution, resolve manager evidence in the
same receipt, and compare unique block and log keys. Verify the asset
pair, both raw amounts and block hash before accepting any overlap.
Check ERC-4626 direction independently for exact-output transactions
([Fireparq issue 794](https://github.com/pinax-network/firehose-parquet/issues/794)).
The committed subset tests use shorter block envelopes. Repeating the
day-wide comparison requires access to the source Delta snapshots.

```sh
cargo test --locked -p blocks --test derive_swaps
cargo test --locked -p blocks --test derive_cli protocols
```
