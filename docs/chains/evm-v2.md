# Raw EVM v2

Starting with v2.3.0, `fireparq build` writes the [23-table schema](../schemas/evm.md)
for every EVM network. It records failed attempts as well as successful
execution. See [EVM source coverage](evm.md) for tables that can be empty.

## Create and resume

This command reads ten Ethereum mainnet blocks. Repeating it resumes the same dataset.

```bash
fireparq build --network mainnet --start-block 26049570 --stop-block 26049580 \
  --output ./output/mainnet-raw-v2
```

Use an empty root and its own cursor for each network. Pin the same v2 release
for [backfill open, all lanes](../parallel-backfill.md) and the live writer.
All tables are part of the inventory, including on resume. Remove old table
selection arguments from your commands. The writer rejects
`--without-extended` and `--exclude-failed-transactions` on EVM.

Keep a 1.x binary for any process that still needs v1. Pin the original
2.0–2.2 writer and maintenance image for existing 25-table roots. Do not
remove tables or replace a live backfill plan. Copying or rebinding
an old root cannot supply the missing fields. Rebuild the desired range
from Extended blocks and check reader results before switching sources.

The input must carry `sf.ethereum.type.v2.Block` at Extended detail.
The dataset version is independent of the protobuf package or the tracer
version in `blocks.ver`.

## Choose the right rows

| Question | Tables and rule |
|---|---|
| Which events were in the receipt? | Use `logs`. Its `receipt_log_position` is the position in that receipt. The producer's `log_index` and `block_index` have their own meanings. |
| What did each frame emit? | Use `call_logs` or `system_call_logs`. Both include reverted emissions. Receipt matches also appear in `call_logs`, so combining the lists double-counts events. |
| What storage or balance changes took effect? | Select `persisted IS TRUE` from the relevant change tables. Count unknown verdicts separately before claiming complete history. |
| What inputs were hashed? | Use `keccak_preimages` and `system_keccak_preimages`. Each recorded digest is verified against its input, including zero-length inputs. |
| Which uncles did a block include? | Join `uncles` to `blocks` on the including block identity. The uncle's own `number`, `hash` and timestamp describe the other header. |

### Keys and order

Within one network, start with `block_num` and `block_id`. Add
`stream_ordinal` to every join when reading non-final event history, or
first construct the [canonical view](../non-final-streams.md). Positions
are zero-based within the original array.

* Join transaction children on `tx_position`. Add `call_position` for a
  transaction frame, then `change_position`, `call_log_position` or the
  preimage `hash` within it. `tx_index` and `call_index` remain available
  for producer comparisons.
* Join system children on `system_call_index`. The same tracer
  `call_index` can recur in separate system traces. A block-level balance
  or code change has `scope = 'BLOCK'` and a null `system_call_index`.
  Include scope when grouping these records.
* A receipt points to its frame only when a unique nonzero ordinal and
  the whole log match a non-reverted frame. An ambiguous receipt keeps
  both positions null. Equal payloads can be emitted more than once.
* Use original positions to reconstruct lists. Reverted ordinals can be
  zero or repeated. The writer sorts each preimage map by decoded digest.
  Malformed hex, duplicate normalized digests in a decoded map and hash
  mismatches fail the block before any of its rows are appended.

For a finalized dataset, these DuckDB queries show how to join a frame and
how to select durable balance changes. Point `root` at the same committed
[read frontier](../reading-tables.md) for all tables.

```sql
SET VARIABLE root = './output/mainnet-raw-v2';
SELECT l.block_num, l.tx_index, f.call_index, l.call_log_position,
       l.address, l.topics, l.data, f.state_reverted
FROM delta_scan(getvariable('root') || '/call_logs') AS l
JOIN delta_scan(getvariable('root') || '/calls') AS f
  USING (block_num, block_id, tx_position, call_position)
ORDER BY l.block_num, l.tx_position, l.call_position, l.call_log_position
LIMIT 20;

SELECT block_num, tx_index, address, reason, old_value, new_value
FROM delta_scan(getvariable('root') || '/balance_changes')
WHERE persisted IS TRUE
ORDER BY block_num, tx_position, call_position, change_position
LIMIT 20;
```

## Gas and balance replay

The 23-table layout omits `gas_changes` and `system_gas_changes`. Transaction
and receipt gas usage, fee fields and fee-related balance changes remain.
Firehose block version 5 no longer supplies the two event streams.

Some producers omit the root call's start ordinal. On a non-successful
SetCode transaction (type 4) with a zero root begin ordinal, the balance
modules infer the boundary between EIP-7702 authorizations and execution.
A gas change in any frame can occupy that boundary and invalidate the
inference. Each transaction frame in this case stores its supplied gas
ordinals in `calls.set_code_gas_ordinals` in source order, including zeros
and duplicates. All other calls store an empty list. System frames do
not participate. An empty list gives no information about gas usage.

For a rebuild, pin one release across all lanes, seal and catch up, and
verify the new Core balances against the Substreams output before moving
readers. Keep the prior root intact. A missing evidence column must fail
the new balance reader even when the source has no recent SetCode rows.

### Persistence rules, revision 1

`state_reverted` is a frame observation. `persisted` is the mapper's
classification of a change. True and false mean durable and rolled back
respectively. Null means insufficient evidence. A no-op can still be classified as durable.

The mapper follows frame reversion for successful transactions and for
Base account abstraction (type 121), where earlier phases can commit even
if a later phase fails. For ordinary failures the classifier separately
checks fee effects including blob fees, sender nonces, EIP-7702
authorizations and OP deposit mints. A system change inherits its frame's
reversion. Direct block changes persist. See the [decision rules and
regressions](../../blocks/src/evm/persistence.rs) for the exact cases.

## Source limits and reader migration

* `timestamp` and the UTC partition use delivery metadata. For Ethereum
  mainnet block 0 only, a missing or zero time uses 2015-07-30 15:26:28 UTC
  (block 1). The genesis hash identifies the network. This matches earlier
  lakes that waited for the first timestamped block, so a build can now
  stop after genesis. The original header stays unchanged. Compare
  `header_timestamp_seconds` and `header_timestamp_nanos` when checking
  the original header. `size` is the chain block size. `payload_length`
  counts the original serialized block bytes inside Firehose's envelope.
* Preserve numeric enum codes even for `UNKNOWN` labels. Check presence
  flags before interpreting zero amounts or empty optional bytes. The
  truncation booleans reflect the producer. An older producer may never
  set them, so false alone cannot certify complete historical ABI input.
* Nested typed extensions such as account abstraction input and output
  are re-encoded [protobuf messages](../../proto/ethereum.proto). The
  relational projection cannot reproduce unknown tags, original wire
  order or duplicate wire keys collapsed by protobuf map decoding.
* Empty tables are expected in some eras. In particular, check the
  [historical withdrawal gap](https://github.com/pinax-network/firehose-parquet/issues/742)
  against the source. No mapping can recover missing validator indexes
  or unrecorded preimages.
* A raw v2 build leaves [derived datasets](../derived-tables.md) alone.
  Before switching readers, verify partially committed type 121 events
  against consumers that require successful transactions and valid
  zero-call OP post-execution transactions (type 125) against the balance
  reducers. Check previously derived history separately. Changing the
  source table identity alone cannot refresh past output.
