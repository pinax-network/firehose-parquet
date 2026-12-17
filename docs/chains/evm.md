# EVM notes

The 2.3 writer requires Extended Firehose blocks and writes the
[23-table raw schema](../schemas/evm.md). Use a fresh root. Keep v1 and
25-table roots pinned to their original releases. The [v2 guide](evm-v2.md) covers creation, resume, join keys and
migration.

The examples below use finalized data from one network. Read all tables up to
the same [committed frontier](../reading-tables.md). For reversible streams,
first construct a [canonical view](../non-final-streams.md). If inspecting
delivery events directly, include `stream_ordinal` in each join.

## Persistent state changes of failed transactions

Reverted execution can leave a durable fee payment, nonce increment or
accepted EIP-7702 authorization. The raw tables preserve every supplied state change.
`state_reverted` describes its frame. Use `persisted IS TRUE` to select
durable changes, and check how many rows have an unknown verdict before
reconstructing state. The [persistence rules](evm-v2.md#persistence-rules-revision-1)
describe special cases such as partially committed account abstraction phases.

For example, in the [retained Ethereum block 26,000,004](../../blocks/tests/fixtures/evm-mainnet-26000004/README.md),
transaction 193 failed. Its root frame records a rolled-back transfer at
position 1 and a durable fee payment at position 3. This query shows the
execution and the effect side by side.

```sql
SELECT c.tx_position, c.call_position, c.change_position, c.reason,
       c.address, c.state_reverted, c.persisted
FROM delta_scan('./output/mainnet-raw-v2/balance_changes') AS c
WHERE c.block_num = 26000004 AND c.tx_position = 193
ORDER BY c.call_position, c.change_position;
```

## Which call recorded a change, and whether it persisted

- For transaction changes, join `calls` on `block_num`, `block_id`,
  `tx_position` and `call_position`. The producer's `tx_index` and
  `call_index` are useful for comparing traces.
- For system changes with `scope = 'SYSTEM_CALL'`, join `system_calls` on
  `block_num`, `block_id` and `system_call_index`. The producer's
  `call_index` can restart within a block.
- Direct block changes have `scope = 'BLOCK'` and a null
  `system_call_index`. Include them when reconstructing balances.
  An inner join to `system_calls` would drop these rows.

When auditing balances, count the verdicts from both change tables before
selecting the final state. The following query includes block-level
withdrawals and rewards wherever the source supplies them.

```sql
WITH changes AS (
  SELECT block_num, 'TRANSACTION' AS scope, persisted
  FROM delta_scan('./output/mainnet-raw-v2/balance_changes')
  UNION ALL
  SELECT block_num, scope, persisted
  FROM delta_scan('./output/mainnet-raw-v2/system_balance_changes')
)
SELECT scope, count(*) FILTER (WHERE persisted IS TRUE) AS durable,
       count(*) FILTER (WHERE persisted IS FALSE) AS rolled_back,
       count(*) FILTER (WHERE persisted IS NULL) AS unclassified
FROM changes
WHERE block_num BETWEEN 26049570 AND 26049579
GROUP BY scope;
```

## Receipt log indices and RPC joins

`logs` contains the supplied receipt events. `call_logs` and
`system_call_logs` capture frame emissions, including reverted attempts.
Combining the three as a single event stream can count an event twice.

| Column in `logs` | Source | Meaning |
|---|---|---|
| `receipt_log_position` | Position in `TransactionReceipt.logs` | Zero-based position in the supplied list. |
| `log_index` | Firehose `Log.index` | Transaction-relative index. Different transactions can share this value. |
| `block_index` | Firehose `Log.blockIndex` | Block-relative receipt index corresponding to RPC `logIndex`. |
| `tx_index` | Firehose transaction index | Corresponds to RPC `transactionIndex`. |

For an RPC comparison, match the network, `block_id` to RPC `blockHash`, and
`block_index` to RPC `logIndex` after converting the hexadecimal quantity to an
integer. Check `tx_hash` as well. The producer's indices are preserved even
when a receipt cannot be linked to one unique frame.

```sql
SELECT block_id, tx_hash,
       block_index AS rpc_log_index,
       tx_index AS rpc_transaction_index,
       log_index AS firehose_transaction_log_index
FROM delta_scan('./output/mainnet-raw-v2/logs');
```

## Keccak preimages

Both preimage tables retain recorded hash and input pairs for every contract,
including reverted frames and calls without storage writes. The same digest
can appear in many calls. The empty input is `0x` in hex and a zero-length,
non-null value in binary. Some older Extended traces use a single `.` for
empty input, as in Ethereum blocks 465,216 and 777,280. The writer accepts
that marker only when the recorded hash matches Keccak-256 of empty input.
An absent pair means the source did not provide it. Replaying that same
source cannot reveal an unrecorded input.

For example, inspect the 43 preimages recorded across the frames of reverted
transaction 56 in [Ethereum block 26,049,575](../../blocks/tests/fixtures/evm-mainnet/README.md).

```sql
SELECT p.tx_hash, p.call_position, c.address, p.hash, p.preimage
FROM delta_scan('./output/mainnet-raw-v2/keccak_preimages') AS p
JOIN delta_scan('./output/mainnet-raw-v2/calls') AS c
  USING (block_num, block_id, tx_position, call_position)
WHERE p.block_num = 26049575 AND p.tx_position = 56
ORDER BY p.call_position, p.hash;
```

## Tables that can be empty

A new build creates all 23 Delta tables. Until a table receives rows,
`delta_scan` returns an empty relation and the table has no data files or
`date=` directories. An absent table in an initialized v2 root warrants
investigation. Empty tables can be expected for some networks and eras.

The block versions below refer to the producer's `blocks.ver` field.
They are independent of the `fireparq` release.

### Withdrawals and block-level changes

- Pinax's historical Ethereum mainnet blocks before 25,740,000 lacked
  `Block.withdrawals` ([issue #742](https://github.com/pinax-network/firehose-parquet/issues/742)).
  For earlier withdrawals since Shanghai, `system_balance_changes` with
  reason `WITHDRAWAL` records the balance effect without the withdrawal or
  validator indexes.
- BSC and OP Stack chains such as Base have no beacon-chain withdrawals.
  OP Stack chains can also have no block rewards.
- `system_code_changes` can be sparse. Hard forks on BSC and OP Stack
  chains can rewrite system contracts.
- `uncles` needs supplied uncle headers. The retained proof-of-stake
  Ethereum blocks have none.

### Gas usage

Read transaction and receipt gas fields for usage. Firehose block version 5
omits gas-change records, even when a producer converts older traces.
The 23-table layout omits `gas_changes` and `system_gas_changes`. See
[gas and balance replay](evm-v2.md#gas-and-balance-replay) for the narrow
EIP-7702 exception on `calls`.

### Account-creation tables

The [source protobuf](../../proto/ethereum.proto) deprecates
`Call.account_creations` starting at block version 4. In the public lake on
2026-11-27, the last Ethereum mainnet row was at block 22,431,083, immediately
before Pectra. The last BSC row was at block 47,618,306 and Base had none.
Empty creation tables cannot rule out newly created accounts or contracts.

### System nonce changes

The system calls for EIP-4788, EIP-2935, EIP-7002 and EIP-7251 execute
without changing a nonce. On 2026-11-27, `system_nonce_changes` and
`system_account_creations` had no rows on Ethereum mainnet, BSC or Base.

## Withdrawals, access lists and EIP-7702 authorizations

| Table | One row per | Notes |
|---|---|---|
| `withdrawals` | Supplied beacon-chain withdrawal | `withdrawal_position` is local to the block. `index` is the global withdrawal index. `amount_gwei` is in gwei. |
| `access_lists` | EIP-2930 access-list entry | `access_index` gives the position. `storage_keys` can be empty. |
| `set_code_authorizations` | EIP-7702 authorization | `authorization_index` gives the position. `chain_id` is a decimal string and `0` allows any chain. |

Access lists and authorizations are retained for failed transactions.
`address` on an authorization is the delegation target and `authority` is the
recovered signer. Check `discarded` before treating an authorization as
accepted. The signer can be null if recovery failed.

Where both withdrawal representations are available, compare
`sum(amount_gwei) * 1000000000` per block and address with the summed balance
delta for `WITHDRAWAL` in wei. Use exact decimal arithmetic. Adding both
representations to a balance would double-count the withdrawal.

## Header, signature, blob and ordinal columns

- Fork-specific fields can be null before activation. Examples include
  `withdrawals_root` (Shanghai), `blob_gas_used`, `excess_blob_gas` and
  `parent_beacon_root` (Cancun), and `requests_hash` (Prague).
- Non-blob transactions have an empty `blob_hashes` list. Check
  `receipt_present` before interpreting the receipt's `logs_bloom`.
- `address_delegates_to` on a call records its EIP-7702 delegation target
  when supplied. Check `address_delegates_to_present` for presence.
- Execution ordinals can be zero or repeated. Firehose block version 3
  records `begin_ordinal = 0` on root calls. For those calls use the parent
  transaction's `begin_ordinal` to compare execution order, as the
  [derived tables](../derived-tables.md) do. Use source positions to
  reconstruct lists even when ordinals are ambiguous.
