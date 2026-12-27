# Solana notes

Semantics of the Solana tables beyond their columns, which the [Solana schema reference](../schemas/solana.md) lists. The failed-transaction flags are in [Failed transaction filtering](failed-transactions.md).

## Dataset tiers

Solana starts at **dataset v1**. The version describes the first published
history and its schema. A Fireparq binary release, a DEX program revision
and a dataset generation have independent versions. The
[Datasets naming guide](https://github.com/pinax-network/k8s-s3-datasets/blob/52bc241cf9f2f4279b4ebb7c733f437a624f451b/docs/bucket-layout.md#bucket-names)
places the generation in the bucket name. Keep table names and namespaces
stable across reader cutovers.

| Tier | Planned bucket | Namespace | Status |
|---|---|---|---|
| [Raw (base)](../schemas/solana.md) | `solana-v1-datasets` | `solana` | Existing mapper, seven tables with standalone votes excluded |
| [Core](../schemas/solana-core.md) | `solana-core-v1-datasets` | `solana_core` | Transfers and transaction balance observations, snapshot or incremental |
| [Protocols](../schemas/solana-protocols.md) | `solana-protocols-v1-datasets` | `solana_protocols` | Venue observations, pool assets, accepted pools and swap legs, snapshot or incremental |

The bucket and namespace names describe the intended layout. Deriving
a tier creates no buckets, grants no access and publishes no catalog entries.

Use Firehose only for Raw. Set `--final-blocks-only=true --without-votes
--include-failed-transactions` from the first write to a fresh root. Keep
`--exclude-failed-transactions` off. Both derived tiers read committed Raw
Delta versions directly and can replay independently without Firehose or RPC.
Pin the source range, table versions and decoder revision. Rebuild account
history and the pool registry from earlier Raw partitions before joining a
later date. Keep gaps explicit when that history is unavailable.

The v1 profile omits `vote_transactions`. The generic mapper reference still
lists this optional table. [Vote filtering](#vote-filtering) keeps mixed
transactions and administrative calls. Fees and balance observations exclude
standalone votes, so they cannot establish network-wide totals.
`blocks.num_transactions` counts all source transactions before filtering.
Preserve sparse indices. Gaps alone cannot distinguish omitted votes from
missing source metadata.

To export all three tiers as JSON from the workspace root, run

```sh
cargo run --locked -p blocks --example dump_schemas -- --solana-v1-json > solana-v1.json
```

Each `tables["namespace.table"]` entry includes the row key, status and a
Delta `schema` object with field order, types and nullability. The last field
is the `date` partition, stored in the Delta log. The export describes
finalized blocks with base58 identifiers. Retain failed transactions in Raw
for fee and balance analysis. Read the finalized source through its Delta log,
keep the original transaction positions and use the source routing date
when block time is absent. If replay compacts the transaction list after
filtering votes or failures, map each SVM transaction index back to its Raw
position before forming any key or comparing creations with trades.
See [transaction replay](#transaction-replay)
before choosing a source root.

### Delta writes to S3

The single-owner Solana writer checks each table's Delta log tip before a
blind append. On an unchanged tip it sends one conditional create and
remembers the acknowledged version and transaction. This avoids reloading
the table after each flush. A competing commit goes through delta-rs's
conflict checks. A lost response stops the write for recovery from the
log. Child tables still commit before `blocks`.

This is automatic for both bounded and continuous writes. Existing
checkpoints, filters and table schemas are unchanged. Local files,
backfill lanes and recovery keep the full Delta commit path. See the
[append and conflict rules](../design/delta-lake.md#36-solana-s3-appends).

### Bounded historical ingestion

One protected writer can fetch multiple slot ranges concurrently.
For independent writers on private S3 see [Solana slot lanes](../parallel-backfill.md#solana-slot-lanes).
For finalized `solana-mainnet-beta`, ingestion checks the parent slot and ID
against the last accepted event, including after a restart. The first
produced slot may follow the requested start if its parent predates that
start. Starting at zero requires genesis. Only finalized events qualify.
A skipped slot contributes no synthetic row.

Choose an exclusive bound one past an observed finalized slot. Keep the
original start and location when extending it. For example, after confirming
slot 2047 is available, run

```sh
fireparq build --network solana-mainnet-beta --block-type solana \
  --start-block 0 --stop-block 2048 --final-blocks-only=true \
  --without-votes --include-failed-transactions --output /data/solana-raw
```

To run two readers against a small historical range with skipped slots,
use a fresh local output directory. Slot 58,459,712 is produced.

```sh
fireparq build --network solana-mainnet-beta --block-type solana \
  --start-block 58456801 --stop-block 58459713 --final-blocks-only=true \
  --without-votes --include-failed-transactions --flush-blocks 512 \
  --solana-readers 2 --solana-reader-slots 512 --output ./solana-sample
```

The [reader controls](../cli.md#solana-readers) affect transport only.
Each request covers a half-open slot range. Later ranges can arrive first.
The writer processes them in order and checks the next produced block against
the last accepted slot and hash, even across wholly empty ranges. A clean
interior close cannot prove coverage on its own. If a produced block was
lost, the next parent check or the final stop check fails. The writer keeps
one last-known-time anchor across these boundaries, so a missing timestamp
stays null and a reversal across UTC midnight preserves the source date.

Reader retries use that request's last cursor. A restart discards fetched
but uncommitted data and starts with the recovered writer cursor. Change
reader count or range size between runs without changing the original start,
root, endpoint or filters. A bounded run needs a known produced last slot.
Return to one reader and omit the stop to follow the live chain. Always stop
the previous writer and verify ownership release before starting another.

Repeating the same completed bound is a no-op. A missing final slot leaves a
durable prefix and an unsuccessful command. See [resume semantics](../cursor-and-resume.md#start-and-stop-blocks).
Before the first observed time, the genesis fallback routes rows to
`date=2020-03-16`. The actual timestamp remains null. An early range
containing only standalone votes can legitimately leave all transaction
tables empty.

### Writing a snapshot

Start with a finalized Solana mainnet Raw v1 root on disk or S3. Give each
tier a new directory under an existing local parent.

```sh
fireparq derive solana core --source /data/solana-raw --output /data/solana-core
fireparq derive solana protocols --source /data/solana-raw --output /data/solana-protocols
```

For a multi-window replay, add `--additional-source /data/earlier-raw`
for each extra Raw root, or use `--source-list FILE` with one additional
absolute path or S3 URI per line. Every root contributes rows to the result.
Use the same slot filter on candidates and accepted swaps when comparing
coverage across different histories.

The reader pins the blocks log first and follows active Delta files only.
It checks all seven schemas and the stream descriptor for the original
location, default or disabled cursor and first produced slot as start.
Custom cursor paths and starts before the first produced slot are unsupported.
Each input must be internally linked and have a disjoint slot range.
`snapshot.json` records gaps between ranges, source table IDs and versions,
decoder revision and output row counts. A prior creation across a gap
cannot prove uninterrupted pool lifetime.

By default, Protocols scans the same pinned inputs twice. It registers pool creations
and quarantines conflicting identities before evaluating executions. Core
uses a single pass. Each job stages every table, including empty ones, under
the output parent and renames the directory only after all commits succeed.
Read the published tables through Delta. For a changed decoder or longer
history, write a fresh snapshot. These jobs do not append to or resume an
existing output.

### Incremental Core and Protocols

Use one writer per tier and one growing, contiguous, finalized Raw v1 root.
Set a positive bound in **produced blocks**. Skipped slots do not count
toward the bound and must preserve parent links. Standalone votes may leave a block with no
derived rows. Give each tier a separate empty local directory or private S3
root. Protocols also needs a dedicated local redb directory on persistent
storage. Supply a new path under an existing parent on first use.

```sh
fireparq derive solana core --incremental --max-blocks 10000 \
  --source /data/solana-raw --output /data/solana-core-incremental
fireparq derive solana protocols --incremental --max-blocks 10000 \
  --source /data/solana-raw --output /data/solana-protocols-incremental \
  --pool-index /cache/solana-pools-incremental
```

For S3 use `s3://<bucket>[/<prefix>]` for either dataset root and supply the
usual [derive AWS settings](../cli.md). The writer checks the Raw backfill
plan and its seal under `.fireparq-ingest/` with read-only GETs. A missing
plan means ordinary ingestion. An active plan, unreadable control record
or broken parent chain stops the job. Wait for sealing before scheduling
derivation on a parallel backfill. Keep control records private.

When a timestamp crosses midnight and then goes backwards, compacted
date partitions can overlap in slot range. The Raw reader merges up to
four simultaneously active dates per table in slot order. It rejects a
slot found in two dates, contradictory file bounds and unordered rows.
Keep compaction within the writer's ordering contract.

* Repeat the same command on a schedule. The final JSON event reports
  `processed_blocks` for this interval, cumulative `blocks` and `rows`,
  `last_slot`, `last_hash`, pinned `sources` and output `versions`.
  `more` means the pinned Raw head has additional blocks. A caught-up
  invocation reports zero processed blocks and makes no Delta commit.
  The limit bounds new blocks after metadata checks and a replay of the
  checkpoint block. It does not cap file reads, memory or wall time.
* Protocols indexes and projects the same pinned interval. Only new
  observations enter the registry tables. An earlier swap stays excluded
  if a pool is first observed later. Exclusion reasons reflect the history
  known when that interval was published. A conflict that would invalidate
  a published pool stops publication. Rebuild a fresh Protocols root and
  index with the conflict covered by the initial interval, or use a full
  snapshot to quarantine the address across history.
* Keep `_fireparq/solana-v1.json` and all Delta logs. The marker binds the
  tier, location, decoder revision and Raw table identities. Each successful
  interval advances every table one Delta version, including empty tables.
  Publication proceeds in alphabetical order. For a consistent read, pin
  the version of the last table (`spl_transfers` or `swaps`) first and
  use that version for every table in that tier. Independent reads of the
  latest versions can see a partially committed interval.
* After a failed commit, repeat the command with the original block bound.
  The first committed table fixes the outstanding interval. A retry checks
  its provenance, ending block and row counts before finishing only the
  missing commits. Uncommitted data files are invisible to Delta readers.
  Keep output optimization and other writers off. Never move the root or
  edit the logs to advance a cursor.
* Give each Protocols output its own cache and a single writer. Fireparq
  locks the cache before opening output tables and holds it through the
  last commit. Independent caches on different hosts cannot share a lock.
  If an index is missing or ahead of a partially committed interval,
  rebuild it at a new local path with
  `derive solana pool-index` against the same Raw root, using the last
  fully published cumulative `blocks` as `--max-blocks`. With no published
  blocks, start with a new path. Resume with that directory as `--pool-index`.
  For a changed decoder, Raw repair, missing intervening Delta versions or
  source replacement, use fresh outputs. Append-only Raw changes above the
  frontier and pure Raw compactions are supported.

### Maintaining a pool index

Use a local redb index to scan historical creation events once. This is a
rebuildable cache of the seven finalized Raw v1 tables. It reads the same
native SVM projection as the two-pass writer. It needs no Firehose connection,
RPC lookups, account database or list of pool addresses.

Start at the earliest available finalized block. For a single growing Raw
root, schedule the first command repeatedly with one writer. Each invocation
pins the current Delta versions, processes up to the requested number of new
produced blocks, then exits. Run Protocols after catching up.

```sh
fireparq derive solana pool-index --source /data/solana-raw \
  --output /cache/solana-pools --max-blocks 10000
fireparq derive solana protocols --source /data/solana-raw \
  --pool-index /cache/solana-pools --output /data/protocols-run-001
```

* Use a dedicated local directory under an existing parent. Keep it separate
  from Raw and every snapshot. A read-only S3 Raw source works too. Serialize
  updates and exports. The index stays private and has no Delta tables.
* Read the final JSON event. `indexed_blocks` counts new blocks in this run.
  `blocks`, `last_slot`, `last_hash`, `observations`, `pools`, `conflicts` and
  `gaps` are cumulative. When `more` is true, repeat with the same source list.
  A non-null `incomplete` identifies the unfinished root by its first slot.
  An unchanged input produces zero new blocks. Omit `--max-blocks` to drain
  the pinned inputs. The cap limits indexing work after Delta metadata checks.
* The writer saves creations, per-address decisions, slot hashes, source
  versions and the checkpoint together every 128 produced blocks and at a
  clean stop. After an interruption, repeat the same command. The writer
  reopens the last committed state and rechecks the boundary block when a
  range advances. A skipped slot is valid when the parent slot and hash link.
* For consecutive Raw roots, use `--additional-source` or `--source-list`.
  The writer sorts by first slot. After a root finishes you can supply just
  the new roots. Only the newest root may grow. To add earlier history, build
  a fresh index from the earliest root and regenerate affected snapshots.
  Keep the original Raw inventory with the run so it can be reproduced.
* Use `--allow-gaps` on **every** index update only for a separate sparse
  experiment. This choice is fixed at creation. It permits missing ancestry
  between roots. Overlaps, broken links inside a root and contradictions at a
  known parent still fail. Report gaps and keep independent tests separate
  from runs that selected historical blocks using the test swaps.
* Treat historical inputs as immutable. With a previously indexed root
  supplied, Fireparq checks its binding, table IDs and Delta versions.
  Appends beyond the checkpoint and pure compactions are supported.
  Rebuild after source repairs, missing intervening commits, incompatible
  decoder or cache changes, or loss of the local state. Omitted roots are
  not rechecked. Use only trusted local storage.

Indexed Protocols exports all creation and asset observations and the
canonical `pools` from one index generation. It reads only the specified
trade roots to produce `swap_candidates` and `swaps`, once per block. Each
trade root must already be indexed through its current last block. If Raw
advanced, update the index and retry. Each run writes a complete new
snapshot. A growing single trade root still incurs a scan of all its trades.

The first matching creation in execution order supplies the pool identity.
A conflicting program, venue or ordered asset identity quarantines that
address across the generation. Historical evidence never comes from swap
amounts. A later creation cannot justify an earlier swap. Rebuild affected
snapshots if a later conflict changes a decision. In `snapshot.json`,
`sources`, `blocks` and `ancestry_gaps` describe trade inputs. `pool_index`
records the wider registry checkpoint and its gap policy. The snapshot
source digest includes both the trade pins and the index summary.

### Core

Use `native_transfers` for System Program candidates and `spl_transfers` for
SPL Token and Token-2022 candidates. Count only `transfer_success = true`.
Keep unknown outcomes for reconciliation. A token account, its owner,
the instruction authority and the fee payer can all differ. Resolve the
two endpoints at the instruction. A later associated token account (ATA)
owner cannot establish ownership at an earlier swap.

`native_balances` and `spl_balances` retain transaction snapshots, including
zero balances. A missing observation stays null. Keep failed transactions
for their fee and balance changes.
A local account index can be rebuilt from observed data. It must preserve
the observation position across account closure and reuse.

### Protocols

Use the [shared IDL readers](https://github.com/pinax-network/substreams-solana-idls/tree/5fe48e81c80fbcaa4385c654e8da7c67e173dfa0)
and the [reviewed SVM source](https://github.com/pinax-network/substreams-svm/tree/1a558ef242b0723cd68abe7dee53d67022325a94)
for the native projections. The
[v0.3.0 pool package](https://github.com/pinax-network/substreams-svm/releases/tag/dex-swaps-pools-v0.3.0)
emits store identities. Replay requires the native swap and pool projections
with their invocation and creation evidence.

1. Keep decoded venue rows by `protocol` and `program_id` in
   `swap_candidates` and `pool_creations`. Preserve the underlying instruction
   bytes and transaction logs in Raw. Use an explicit mapping between
   the two projectors' protocol names. Their enum numbers differ.
2. Keep all assets in creation order, including multi-asset pools.
   Join `pool_assets` on `(block_id, transaction_index, raw_instruction_index, pool)`
   and order by `asset_index`. Check `is_native` to distinguish native
   SOL from wrapped SOL. Store only the first trusted creation in `pools`.
   `initiator` records a signed, venue-specific role in a verified outer
   instruction. A CPI, a funder alone or an unsupported role leaves it null.
   The fee payer is a separate field.
3. Use one pinned registry for candidate decisions and `swaps`. It can
   include more history than the trade sample. Recompute both tables when
   historical evidence changes.
   An earlier inner index alone cannot prove a call had finished before
   the swap. Route summaries and unverified or unmatched legs remain
   inspectable in `swap_candidates`. Only accepted venue legs reach
   `swaps`. Never sum both tables. These amounts measure raw units,
   with no USD conversion.
4. For each direction, use the matching `input_decimals` or `output_decimals`
   only when present. The corresponding source records native SOL, wrapped
   SOL, a scale at creation or a matching SPL mint and program observed in
   this transaction. Conflicts and unavailable evidence leave the scale null.
   Later swaps never fill earlier creation metadata.

Reconcile candidate counts by venue before any cutover.
Require the accepted candidate keys to equal the keys in `swaps`. A missing
creation in a sampled range says nothing about pool existence before that range.

### Measuring pool coverage

Keep the original set of finalized blocks fixed when adding earlier Raw roots.
For disjoint windows, combine their original `blocks` queries with `UNION ALL`.
Using only the first and last dates would include swaps from added roots.
This DuckDB query counts venue legs and separates missing pool evidence from
unverified execution or invalid amounts.

```sql
WITH sample AS (
    SELECT slot, block_id FROM delta_scan('/data/solana-raw/blocks')
), legs AS (
    SELECT c.*, c.transaction_success AND c.verified_execution_context
           AND c.invocation_outcome = 'Succeeded'
           AND c.invocation_instruction_index IS NOT NULL
           AND c.execution_ordinal IS NOT NULL
           AND c.input_amount > 0 AND c.output_amount > 0 AS eligible
    FROM delta_scan('/data/solana-protocols/swap_candidates') c
    JOIN sample USING (slot, block_id)
    WHERE c.kind = 'PoolExecution'
)
SELECT protocol, count(*) AS venue_legs,
       count(*) FILTER (WHERE eligible) AS eligible_legs,
       count(*) FILTER (WHERE exclusion_reason IS NULL) AS matched,
       count(*) FILTER (WHERE exclusion_reason = 'no_creation_in_range') AS missing_creation,
       round(100.0 * matched / nullif(eligible_legs, 0), 2) AS eligible_pct
FROM legs GROUP BY protocol ORDER BY venue_legs DESC;
```

An empty eligible set has no match rate. Report it alongside the venue count.
Measure `swaps` on the same block keys. Counting every row in a snapshot
that also contains historical blocks inflates the numerator.

## Vote filtering

The optional `vote_transactions` table contains conservatively recognized simple
votes. `--without-votes` omits those transactions. A candidate must be a legacy
transaction with one or two signatures, a consistent message header, and exactly
one instruction whose program index resolves to the Vote program. Its complete,
canonical payload must decode as `Vote`, `VoteSwitch`, `UpdateVoteState`,
`UpdateVoteStateSwitch`, `CompactUpdateVoteState`,
`CompactUpdateVoteStateSwitch`, `TowerSync`, or `TowerSyncSwitch`, with a nonempty
vote history. Payloads larger than the current 1,232-byte packet ceiling stay in
ordinary output.

An explicit `version` or a present `transaction_config` also keeps the
transaction in ordinary output, even when the producer sets `versioned` to
false. This preserves contradictory metadata for inspection.

Administrative calls such as Withdraw, Authorize and InitializeAccount,
transactions with multiple instructions, versioned transactions, unused Vote
account keys, and unknown or malformed payloads keep their ordinary transaction,
message, instruction, balance, lookup and reward rows, subject to the usual
failed-transaction filter. This classification checks structure and recognized
payloads; it does not verify signatures cryptographically or prove execution
validity. A recognized vote writes only its transaction row, to
`vote_transactions`; it has no message, instruction, balance, lookup or reward
rows.

## Transaction outcome context

`messages`, `instructions`, `token_balances` and `account_lookups` carry a
non-null `boolean` `transaction_success`. It describes the parent transaction:
`false` means its source metadata contains nonempty error bytes; absent or empty
error bytes mean `true`. Transactions without metadata are not written.

`rewards.transaction_success` is nullable: transaction rewards carry their
parent's outcome; block rewards have `NULL` because they have no parent
transaction.

This is outcome context, not an instruction result or a `reverted` flag.
Submitted top-level instructions can include instructions that never executed;
recorded inner calls do not establish each call's success. Token balances are
literal pre/post snapshots. A failed transaction can still pay fees or advance a
durable nonce; do not discard its balance observations merely because
`transaction_success` is false. See the
[source evidence and offline comparison](../audit/550-solana-execution-context.md).

## Transaction replay

Read each table through its Delta log. Join finalized `transactions` and
`messages` on `block_id` and `transaction_index`. For non-final streams,
also match `stream_ordinal` so repeated deliveries stay separate.

- `signature` holds the first signature in base58. `num_signatures` counts
  all signatures. Append the raw bytes from `extra_signatures` in list order
  to the decoded first signature. The list is always present, preserves
  duplicates and is empty for zero or one signature. For zero signatures,
  the existing empty `signature` represents no bytes to prepend.
  The same columns apply to `vote_transactions`, which has no message rows.
- `messages.version` retains the optional unsigned number separately from
  `versioned`. Explicit v0 is zero. Legacy messages omit the number. Older
  producers may set `versioned` without a number. Keep that version unknown.
- `messages.transaction_config` contains the nested v1
  [`TransactionConfig`](../../proto/solana.proto) re-encoded as protobuf
  bytes in field order. Null means absent. Zero bytes means a present empty
  message. An explicit zero setting remains present. This preserves known
  fields only. Unknown protobuf fields and the original wire ordering are lost.

The field numbers follow
[`sf.solana.type.v1.Message`](https://github.com/streamingfast/firehose-solana/blob/642371265bc3a2222f15591cff797ec626f567b8/proto/sf/solana/type/v1/type.proto).
Raw retains the source metadata independently of decoder support. The
[Substreams SVM adapter](https://github.com/pinax-network/substreams-svm/blob/a3182cf6798177463d556d6b510b166a005c969e/spl/transfers/src/model.rs#L199-L223)
flags versions above 1, explicit versions with a missing version bit,
configuration outside v1, and lookups in v1. Check message support and
signature counts before projecting a transaction. Never invent missing
signatures or infer v0 from the version bit alone.

Older roots lack the replay fields. This includes pilot roots that already
have ordered signatures but lack producer time or numeric reward codes.
Rebuild from the original source into a fresh output root. Keep all inputs
for a snapshot on the same schema. The writer refuses to resume older roots
and the snapshot reader rejects them.

## Producer time

`blocks.block_producer_time_nanos` holds the optional unsigned Unix time in
nanoseconds from the [Solana block footer](https://github.com/streamingfast/firehose-solana/blob/ff8be827e15984597792401b8650e6aaca0843ea/proto/sf/solana/type/v1/type.proto).
Delta stores it as `decimal(20,0)`. Zero is a reported value. A block without
a footer has null here. Keep using `block_time` for the chain timestamp and
the original routing date for partitions. The current SVM adapter has no
producer time field, so this value is available in Raw only.

## Payloads and account indices

Opaque `instructions.data`, `transactions.err` / `return_data` and
`vote_transactions.err` / `return_data` are `binary`. First signatures, hashes, keys
and `return_data_program_id` are base58 text, like the other identifiers.
Missing return data is null; a present empty payload stays empty. Absent or
empty errors are null.

`instructions.accounts`, `account_lookups.writable_indexes` and
`account_lookups.readonly_indexes` are `array<non-null short>`, never null. They keep
source order, duplicates and empty lists. These are indices, not resolved keys.

```sql
-- Inspect payload bytes without requiring base58 conversion.
SELECT block_num, block_id, transaction_index, instruction_index,
       is_inner, inner_instruction_index, hex(data) AS data_hex, accounts
FROM delta_scan('output/solana-mainnet-beta/instructions');

-- Expand instruction account indices while preserving their source positions.
SELECT block_num, block_id, transaction_index, instruction_index,
       is_inner, inner_instruction_index,
       generate_subscripts(accounts, 1) - 1 AS account_position,
       unnest(accounts) AS account_index
FROM delta_scan('output/solana-mainnet-beta/instructions');
```

See the [measured validation](../audit/503-solana-binary-payloads.md).

## Instruction order

The `instructions` table preserves the upstream order inside each top-level
instruction's inner set with two nullable `long` columns:

| Column | Top-level instruction | Inner instruction |
|---|---|---|
| `parent_instruction_index` | `NULL` | Zero-based index of the top-level instruction that owns the inner set |
| `inner_instruction_index` | `NULL` | Zero-based position within that parent's inner set |

`instruction_index` numbers all top-level instructions first, then all inner
instructions in upstream group order. It is a row index, not call order.
`inner_index` holds the top-level parent's index, the same value as
`parent_instruction_index`.

For one transaction in one block event, order its instructions as follows:

```sql
SELECT *
FROM delta_scan('output/solana-mainnet-beta/instructions')
WHERE block_id = '<block id>' AND transaction_index = 0
ORDER BY coalesce(parent_instruction_index, instruction_index),
         is_inner,
         inner_instruction_index;
```

This puts each top-level instruction before its recorded inner calls and keeps
the upstream order of those calls, including nested calls. `stack_height`, when
present, provides depth; `parent_instruction_index` identifies the top-level
owner, not the immediate caller of a nested instruction. For failed transactions
included with `--include-failed-transactions`, listed top-level instructions may
include instructions that did not execute. Apply fork semantics first when
querying reversible output; the ordering fields do not identify event delivery
order or remove replay duplicates.

## Reward indices

`rewards.reward_type_code` retains the original signed protobuf number for
both transaction and block rewards. `reward_type` displays the name, including
`DeactivatedStake` (5), `VATDebit` (6) and `BlockRevenueSharing` (7).
Unrecognized numbers keep the label `UNKNOWN` and remain distinct from
`Unspecified` (0). Core and Protocols check the label against the number
and pass the number through even when SVM cannot name it. Neither uses
reward kinds as evidence for transfers or swaps. An old `UNKNOWN` label
alone cannot establish the original number.

`rewards.reward_index` is a zero-based index within one block envelope. Rewards
from included transactions are numbered in transaction order and in each
transaction's upstream reward order, followed by block rewards in their upstream
order. The counter restarts for every block; flush size and restarts do not change
it. `source` identifies `transaction` or `block`, and `transaction_index` is null
for block rewards.

For finalized output, use `(block_id, reward_index)` as the reward key. Include
the chain/network when combining datasets. With reversible output, NEW and UNDO
rows are separate events that can share this key; apply fork semantics before
using it as a unique key. Changing transaction filters can change indices.
