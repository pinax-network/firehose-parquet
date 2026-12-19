# Ethereum mainnet golden block

`block.pb` is the unchanged `Any.value` payload of a finalized Firehose Stream
response for mainnet block **26,049,575**, captured on **2026-09-25** from
`https://eth.firehose.pinax.network:443`. Its protobuf type is
`sf.ethereum.type.v2.Block`; the source definition is `proto/ethereum.proto`.
The 2,094,485-byte file has SHA-256
`dad74257d32c66a056404add2a5f3360c288faedf0a026e5698394cd9d231b2a`.
`metadata.json` retains only public identity/type information and the payload
checksum. It contains no response cursor, credential or request header.

The payload has 182 transactions (181 succeeded, one reverted), including
legacy, dynamic-fee and blob transactions. It has 557 receipt logs, 580 frame
logs, 2,660 Keccak preimages, 16 withdrawals and four system calls.
`expected.json` pins counts for all 23 raw EVM tables (8,301 rows) and 364
selected values on 31 rows. Each selected row names its protobuf source.
Integers represented as decimal strings are computed from the raw big-endian
bytes. Delta `decimal(20,0)` columns such as `blocks.nonce` and
`withdrawals.amount_gwei` are exact decimal strings too. Other integers are
JSON numbers. Hex expectations include leading zeroes. Nullable values
distinguish absence from zero or empty bytes.

The v2 counts and source positions were derived independently with
`protoc --decode` on the retained payload. Transaction 56 reverted with
24 calls and no EIP-7702 authorizations. The three root-call balance changes
and one root nonce change persist. All 12 storage changes still appear among
the 1,538 transaction storage rows with `persisted = false`. The fixture also
checks a reverted log in `call_logs` and a preimage from that transaction.
System changes come from block-level changes and system calls. Eleven tables
are empty here. Synthetic tests cover mappings absent from these payloads.

`blocks/tests/evm_golden.rs` runs entirely offline in `cargo test --workspace`.
It checks the complete inventory, Binary/Hex schemas and optional fork-step
columns, plus canonical identity on every row. Each configuration maps the
payload through both the borrowed `map_block` and the owned `map_block_bytes`
entry point used by production ingestion, and requires identical tables,
schemas and rows. It then checks what a build writes: the Delta data file
batches of the flush boundary (#643, `firehose_parquet::delta::types`), with
only Delta types, `timestamp` in microseconds, no `date` column (its
partition is the block's UTC day) and each selected value in its Delta type.
It compares fixed expectations; it does not calculate its expected values using
the mapper under test.

## Fixture set

| Directory | Block | Adds |
|---|---|---|
| `evm-mainnet/` | 26,049,575 | Legacy, dynamic-fee and blob transactions, one reverted transaction, withdrawals and system calls. |
| `evm-mainnet-26000004/` | 26,000,004 | EIP-7702 `SET_CODE` transactions, 16 authorizations, 10 code changes and a reverted `SET_CODE` transaction with two authorizations from one authority. Stored as `block.pb.zst`. |

Neither payload records a gas change. Synthetic tests exercise the
SetCode ordinal evidence on root and child calls.

## Refresh or add a fixture

1. Use an explicitly selected provider credential in the environment. The
   capture helper does not load `.env`. With no selector flags, it uses the
   shared provider-scoped credential resolver; known HTTPS Pinax hosts accept
   `PINAX_API_KEY` / `PINAX_API_TOKEN` and legacy `SUBSTREAMS_*` fallbacks. Keep
   those variables appropriate to the provider, or choose explicit variable
   names with `--api-key-envvar` / `--api-token-envvar`. Merely changing the
   endpoint does not authorize credentials for an unknown or insecure host.
   Never put a secret value on the command line.
2. Capture one exact finalized block into a **new staging directory**:

   ```sh
   cargo run -p blocks --example refresh_evm_golden --locked -- \
     --block 26049575 --output /tmp/fireparq-evm-golden-candidate
   ```

   The helper defaults to Ethereum mainnet. For another network, specify
   `--chain` and `--endpoint` together as in the [genesis fixtures](../evm-genesis/README.md).
   It verifies the requested chain against endpoint metadata, checks payload
   identity/time against response metadata, refuses duplicate/wrong/non-final
   blocks and payloads over 16 MiB, and has a 45-second total deadline. It will
   not overwrite an existing directory and never generates expectations.
3. Inspect the candidate using the original protobuf definition, for example:

   ```sh
   protoc -I proto --decode=sf.ethereum.type.v2.Block proto/ethereum.proto \
     < /tmp/fireparq-evm-golden-candidate/block.pb
   ```

   If your `protoc` does not discover its standard includes, add its installation
   include directory with another `-I`. Review field values, repeated-list counts,
   failed-transaction persistence and source paths independently. Do not bless
   expected output by running the mapper and copying its result. For the same
   block, compare the raw hash/checksum and investigate changes before replacing
   the fixture; public trace representations can change even for a fixed block.
4. Copy the reviewed raw payload and public metadata into a fixture directory,
   update `expected.json` by reference to the raw protobuf, and update this
   provenance/coverage record. Store payloads over about 2 MB as
   `zstd -19 block.pb -o block.pb.zst`, keep the helper's `metadata.json`
   unchanged (its checksum describes the decompressed payload) and decompress
   in the test before the checksum check. `lib_num` is captured response
   metadata and can vary between captures; it is not derived from the block
   payload. Never retain the opaque response cursor, authorization headers or
   credentials.
5. Run `cargo test -p blocks --test evm_golden --locked`, then the workspace suite.
   Review the binary checksum, expectation changes and any new coverage limits
   in the PR. Add another small block when new fork-specific coverage is needed.
