# Ethereum mainnet EIP-7702 golden block

`block.pb.zst` is the unchanged `Any.value` payload of a finalized Firehose
Stream response for mainnet block **26,000,004**, captured on **2026-09-26**
from `https://eth.firehose.pinax.network:443` with
`blocks/examples/refresh_evm_golden.rs`, then compressed with `zstd -19`.
Its protobuf type is `sf.ethereum.type.v2.Block`; the source definition is
`proto/ethereum.proto`. The decompressed payload has 5,304,418 bytes and SHA-256
`ded7e47245becdf20d4b213a43d29cf3828140313e54fd8c849286b039178893`; the
compressed file has 762,362 bytes. `metadata.json` is the helper's output,
unchanged: public identity/type information and the checksum of the
decompressed payload. It contains no response cursor, credential or request
header. The test decompresses the file and verifies that checksum, so any
conforming zstd encoder can recompress it.

This block complements `../evm-mainnet/` with data that fixture lacks:
EIP-7702 `SET_CODE` transactions, `set_code_authorizations` rows, `code_changes`
rows and a failed `SET_CODE` transaction.

- 397 transactions: 391 succeeded, one failed (index 193) and five reverted
  (130, 249, 271, 276, 333). By type: 338 dynamic-fee, 51 legacy, seven
  `SET_CODE` and one blob transaction.
- 16 authorizations on the seven `SET_CODE` transactions, none discarded.
- 10 transaction code changes: five EIP-7702 delegation designators
  (`0xef0100 || address`; transaction 305 replaces an existing delegation) and
  five deployments by `CREATE` calls.
- 2,785 receipt logs, 16 withdrawals and four system calls.

Transaction 130 is a reverted `SET_CODE` transaction with two accepted
authorizations (nonces 1,235 and 1,236) from one authority,
`0x3c27c4d588170b79e07941de57229e972cb02f37`. Its root call records the gas
buy, gas refund and fee payment, the sender's nonce change and two nonce
changes for the authority (1,235 to 1,236 and 1,236 to 1,237), and no code
change. All six changes persist. The fixture also pins the Keccak preimage from
its third call. Transaction 193 shows why raw v2 preserves each change in source
order. Its failed transfer at change position 1 has `persisted = false`, while
its transaction fee at position 3 has `persisted = true`.

`expected.json` contains counts for all 25 raw EVM tables (21,512 rows) and
391 selected values on 30 rows. Each selected row names its original protobuf
source path. Delta `decimal(20,0)` values of `blocks.nonce` and
`set_code_authorizations.nonce` are exact decimal strings. Counts and source
positions were checked independently with `protoc --decode` on the decompressed
payload. The 2,700 balance changes and 2,621 storage changes include all
observations from failed and reverted transactions. There are 2,829 frame
logs and 4,621 transaction-frame Keccak preimages.

Nine tables have no source rows in this block. They are `account_creations`,
`gas_changes`, `uncles`, `system_account_creations`, `system_code_changes`,
`system_gas_changes`, `system_nonce_changes`, `system_call_logs` and
`system_keccak_preimages`. Synthetic tests cover those mappings.

`blocks/tests/evm_golden.rs` checks this fixture like the first one (all
configurations, both mapping entry points, canonical identity on every row),
plus a targeted raw/output check of transaction 130.
