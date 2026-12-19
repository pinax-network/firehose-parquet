# EVM block 0 fixtures

Each `<chain>.pb.zst` contains the original `sf.ethereum.type.v2.Block`
payload of one finalized Extended block, captured on 2026-12-19 UTC.
Only the public block payload is retained. [expected.json](expected.json)
pins its uncompressed SHA-256, block hash, header time, lake time, UTC
partition and balance expectations.

| Chain | Firehose host | Header time (UTC) | Native rows |
| --- | --- | --- | ---: |
| mainnet | eth.firehose.pinax.network | zero | 8,891 |
| base | base.firehose.pinax.network | 2023-06-15 00:35:47 | 0 |
| bsc | bsc.firehose.pinax.network | 2020-04-20 13:46:54 | 3 |
| unichain | unichain.firehose.pinax.network | 2024-11-04 19:25:59 | 256 |

For Ethereum the lake uses block 1's time, 2015-07-30 15:26:28 UTC.
The test also removes the header timestamp in memory to cover an absent
clock. Of the 8,893 genesis changes, two have no old or new value and
produce no observation. The other networks keep their original times.
None of these blocks has ERC-20 observations. Base has no native changes
either. Both tables must still record coverage of block 0.

Run the [offline test](../../derive_raw_balances.rs) from the workspace root.
It builds a lake from block 0 alone and compares all balance rows and
progress from Raw Parquet with replay through a local Firehose server.

```sh
cargo test -p blocks --locked --test derive_raw_balances genesis_alone_matches_both_replay_paths
```

## Add a network

1. Choose the canonical chain name and an endpoint that serves finalized
   Extended block 0. Follow the [credential guidance](../evm-mainnet/README.md#refresh-or-add-a-fixture).
   The capture helper checks the chain name or alias advertised by the endpoint.
   It defaults to `mainnet`. For example, to capture Base in a fresh directory, run

   ```sh
   stage=$(mktemp -d)
   cargo run -p blocks --locked --example refresh_evm_golden -- \
     --chain base --endpoint https://base.firehose.pinax.network:443 \
     --block 0 --output "$stage/base"
   protoc -I proto --decode=sf.ethereum.type.v2.Block proto/ethereum.proto \
     < "$stage/base/block.pb" > "$stage/base/block.txt"
   zstd -19 "$stage/base/block.pb" -o "$stage/base.pb.zst"
   ```

2. Review the decoded header, logs and balance changes independently.
   Check the block hash and time against the public identity fields in
   `metadata.json`. Use `null` for an absent header clock and `0` for an
   explicit zero. The helper accepts an absent clock only at block 0 with
   zero time in the stream metadata. Investigate either case before choosing
   a lake time. Ethereum's fallback applies only to its genesis hash.
3. Add the compressed payload and one entry in `expected.json`. Use the
   SHA-256 from `metadata.json` and a `0x`-prefixed block ID. Record the
   first native amount in raw units by ascending address, or `null` if
   there are no observations. Run the offline test above. It checks that
   each capture has exactly one entry.
