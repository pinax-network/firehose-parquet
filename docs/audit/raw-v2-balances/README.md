# Balance parity on raw EVM v2

The native and ERC-20 rows matched their pinned Substreams modules on
152 saved Extended blocks. Each ERC-20 revision was compared with its own WASM.
These eight windows cross two UTC midnights. They cover a sample of emitted
updates. Full-history coverage and independent chain-state accuracy remain unverified.

| Network | First window, inclusive | Second window, inclusive | Native 0.7.12 | ERC-20 0.7.6 | ERC-20 0.7.7 | ERC-20 0.7.8 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Ethereum | 26610415–26610421 | 26617601–26617609 | 4,584 | 4,943 | 4,953 | 4,953 |
| Base | 69216112–69216124 | 69648112–69648126 | 701 | 682 | 731 | 733 |
| BSC | 138814485–138814497 | 139006281–139006295 | 2,705 | 4,735 | 4,735 | 4,736 |
| Unichain | 66285205–66285243 | 66371605–66371645 | 756 | 24 | 24 | 24 |
| Total | | | 8,746 | 10,384 | 10,443 | 10,446 |

## 23-table replay on 2026-12-17

We replayed all eight windows into fresh 2.3.0 candidate roots from the
same saved Extended blocks. All 23 tables were present. We resumed each
window and reran its completed range without another stream request.
The 8,746 native and 10,446 ERC-20 rows matched the pinned modules and
the per-block digests in [v078.csv](v078.csv). There were no missing,
extra or duplicate rows.

All 91,004 calls in these windows carried an empty
`set_code_gas_ordinals` list. This sample alone cannot test the occupied
boundary check. The [SetCode regression](../../../blocks/tests/derive_raw_balances.rs)
compares an accepted transaction against a second trace with a child
gas ordinal at the inferred boundary. Both Core readers reject the
collision as the direct Extended projections do, before publishing rows.
[Mapper tests](../../../blocks/tests/evm_v2.rs) cover zero and repeated
ordinals, input order and a known root boundary.

We also replayed a synthetic two-block dataset with 42 calls and 145
ordinals, including duplicates and the maximum signed 64-bit value.
We compared each list with the source through Delta before compaction,
after combining two files and after repairing deliberately reversed input
order in an isolated copy. The lists and both balance projections agreed
at each step. Compaction on the eight real windows also preserved all
19,192 rows. These checks exercise the reader and maintenance paths.
They do not measure production storage savings.

## ERC-20 revision 3

[v078.csv](v078.csv) uses the [merged Linux packages](https://github.com/pinax-network/substreams-evm-balances/tree/0e93a206222442553b3465e4258a8eec4a68d7bb/spkg)
for ERC-20 0.7.8 and native 0.7.12. All prior rows were unchanged. The
only additions were supply balances closing at zero on Base at 69216115
and 69216118, and a dividend tracker balance of `9985698351693531348690` on
BSC at 139006283. All three matched the [upstream archive checks](https://github.com/pinax-network/substreams-evm-balances/blob/0e93a206222442553b3465e4258a8eec4a68d7bb/erc20/balances/tests/fixtures/v078/archive.csv).
The packed AAVE sender at Ethereum 26617605 remains absent from both
outputs. Agreement between decoders cannot establish completeness.

The raw, compacted and repaired lakes produced identical per-block digests.
Running each balance table separately on the raw lake gave the same rows.
All five configurations resumed with zero lag and no new date commits.

We also upgraded scratch Core roots written by fireparq 2.1.0. Only
`erc20_balances` replaced dates. The existing ERC-20 daily table refused
the changed input decoder, and the old binary refused the newer per-block
revision. After rebuilding ERC-20 daily, the two daily tables matched
the last Substreams observation per account and asset on the one closed
date in each window. This gave 3,768 ERC-20 intervals (665 zeros) and
3,051 native intervals (247 zeros). The windows sample part of each day.

## Method

1. Verify each final Extended block against the [pinned input hashes](https://github.com/pinax-network/substreams-evm-balances/blob/59ba22130e17f59155f43817dbdfbefe99b9c722/docs/evidence/balance-coverage-2026-12-13/blocks.csv). Invoke the native and ERC-20 `map_events` WASM modules from the matching SPKGs on the original serialized block. [v076.csv](v076.csv) uses [df854c56](https://github.com/pinax-network/substreams-evm-balances/tree/df854c56d762e4c4c4ef7ee7d1553a2bf8a0f8a4/spkg) and [v077.csv](v077.csv) uses [2e300918](https://github.com/pinax-network/substreams-evm-balances/tree/2e30091816d1d9b01732bb2ce540aaf376b896d0/spkg).
2. Use separate raw and Core roots per network and window. Verify the raw blocks' IDs, timestamps, UTC dates and payload lengths. Run `derive core` with no endpoint, both before maintenance and on separately compacted and repaired copies of the lake. Rerunning completed windows should produce no additional commits.
3. Compare the committed Core Delta rows with the decoded Substreams results using `EXCEPT ALL` in both directions. Include the network, window, asset, block number and ID, timestamp in microseconds, UTC date, token contract if applicable, account and decimal amount. Check for duplicate keys separately. All comparisons had zero differences. Native included 639 zero balances. ERC-20 included 1,710 zeros at 0.7.6, 1,719 at 0.7.7 and 1,721 at 0.7.8.

## Recheck counts and digests

The CSVs contain counts and SHA-256 digests without account-level observations.
For each block and asset, form one line per observation with lowercase
hex addresses including the `0x` prefix. Use `contract,address,amount` with
an empty contract for native, an unsigned decimal amount and a final LF
on every line. Sort by bytes, concatenate, then hash. An empty asset list
hashes the empty string. Each sampled block has at least one observation.

Run from this directory with DuckDB and its Delta extension. Use a clean
Core output for exactly the selected window and replace `/path/to/raw`
and `/path/to/core` with absolute local paths. Leave `DERIVE_BALANCES_ENDPOINT`
unset in both the environment and any loaded `.env` file to use the raw
reader. Select the matching CSV.
The first window is `wide` and the second is `live-boundary`.
Ethereum's label here is `eth`.

```sh
fireparq derive core --source /path/to/raw --output /path/to/core \
  --tables native_balances,erc20_balances
duckdb -bail :memory: <<'SQL'
SET VARIABLE core = '/path/to/core';
SET VARIABLE evidence = 'v078.csv';
SET VARIABLE network = 'eth';
SET VARIABLE segment = 'wide';
.read verify.sql
SQL
```

The digest check covers the account, contract and amount per block.
The original full-row comparison also checked block identity and timestamps.
The sampled windows contained no type 121 or 125 transactions, no
producer-truncated frames, and no system-frame balance changes.
