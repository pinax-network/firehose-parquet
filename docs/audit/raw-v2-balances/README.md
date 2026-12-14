# Balance parity on raw EVM v2

The native and ERC-20 rows matched both pinned Substreams versions on
152 saved Extended blocks. Each revision was compared with its own WASM.
These eight windows cross two UTC midnights. They cover a sample of emitted
updates. Full-history coverage and independent chain-state accuracy remain unverified.

| Network | First window, inclusive | Second window, inclusive | Native 0.7.12 | ERC-20 0.7.6 | ERC-20 0.7.7 |
| --- | --- | --- | ---: | ---: | ---: |
| Ethereum | 26610415–26610421 | 26617601–26617609 | 4,584 | 4,943 | 4,953 |
| Base | 69216112–69216124 | 69648112–69648126 | 701 | 682 | 731 |
| BSC | 138814485–138814497 | 139006281–139006295 | 2,705 | 4,735 | 4,735 |
| Unichain | 66285205–66285243 | 66371605–66371645 | 756 | 24 | 24 |
| Total | | | 8,746 | 10,384 | 10,443 |

## Method

1. Verify each final Extended block against the [pinned input hashes](https://github.com/pinax-network/substreams-evm-balances/blob/59ba22130e17f59155f43817dbdfbefe99b9c722/docs/evidence/balance-coverage-2026-12-13/blocks.csv). Invoke the native and ERC-20 `map_events` WASM modules from the matching SPKGs on the original serialized block. [v076.csv](v076.csv) uses [df854c56](https://github.com/pinax-network/substreams-evm-balances/tree/df854c56d762e4c4c4ef7ee7d1553a2bf8a0f8a4/spkg) and [v077.csv](v077.csv) uses [2e300918](https://github.com/pinax-network/substreams-evm-balances/tree/2e30091816d1d9b01732bb2ce540aaf376b896d0/spkg).
2. Use separate raw and Core roots per network and window. Verify the raw blocks' IDs, timestamps, UTC dates and payload lengths. Run `derive core` with no endpoint, both before maintenance and on separately compacted and repaired copies of the lake. Rerunning completed windows should produce no additional commits.
3. Compare the committed Core Delta rows with the decoded Substreams results using `EXCEPT ALL` in both directions. Include the network, window, asset, block number and ID, timestamp in microseconds, UTC date, token contract if applicable, account and decimal amount. Check for duplicate keys separately. All comparisons had zero differences. Native included 639 zero balances. ERC-20 included 1,710 zeros at 0.7.6 and 1,719 at 0.7.7.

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
SET VARIABLE evidence = 'v077.csv';
SET VARIABLE network = 'eth';
SET VARIABLE segment = 'wide';
.read verify.sql
SQL
```

The digest check covers the account, contract and amount per block.
The original full-row comparison also checked block identity and timestamps.
The sampled windows contained no type 121 or 125 transactions, no
producer-truncated frames, and no system-frame balance changes.
