# Parallel backfill

A dataset has one writer, so its history is normally written by one
sequential `build`. A dense parallel backfill (#725) fills a bounded range of a
**new** dataset with one `build` per block range (lane), as many at a time as
wanted, then seals the result into an ordinary dataset that `build` continues
live. [Solana slot lanes](#solana-slot-lanes) can also extend an existing prefix.

```bash
# 1. Plan 0..20,000,000 in lanes of 250,000 blocks (writes the plan and empty tables)
fireparq backfill open --network base --output s3://base \
  --start-block 0 --stop-block 20000000 --lane-blocks 250000

# 2. One build per lane, with exactly its --start-block and --stop-block
fireparq build --network base --output s3://base \
  --start-block 250000 --stop-block 500000

# 3. Progress, then the seal
fireparq backfill status s3://base
fireparq backfill seal s3://base

# 4. Continue live from block 20,000,000
fireparq build --network base --output s3://base
```

## Dense range rules

| Step | Rule |
|---|---|
| `open` | The root must be empty, as for any new dataset. It takes the options of `build` and binds them: every lane must run with the same chain, block type, encoding, feature flags and storage. For [raw EVM v2](chains/evm-v2.md), pin the same 2.x release for all lanes and the live handoff. Opening the same backfill again changes nothing; a different range or lane size is refused |
| Lanes | `[start, start + lane-blocks)` from `--start-block`; the last one ends at `--stop-block`. A `build` whose range is not exactly one lane is refused |
| Before the seal | Only lanes write. A `build` without a lane's range (a live writer included) fails with `this dataset is being backfilled in parallel and is not sealed`, before any Blocks request |
| One lane | One worker at a time: a second fails with `backfill lane <start>-<stop> is owned by another worker` |
| Every block number | A lane's first block is its start, and each next block the following number; anything else fails the lane with `backfill lane expected block <n> but received block <m>` |
| A complete lane | Every file it wrote is in the Delta logs. Running it again is a no-op |
| `seal` | Refuses unless every lane is complete with its owner released, and `blocks` holds exactly the backfill's range: its first and last block, no gap, no duplicate, every block linked to its parent, lane boundaries included. The check reads `blocks` one `date` at a time, so its memory does not grow with the range; `--no-validate` skips it. Sealing twice changes nothing |
| After the seal | An ordinary dataset whose start is the backfill's. `build` resumes from the stored cursor, at the backfill's stop block; `--start-block` must be omitted or equal that start, so a lane's range is refused |

Limits: S3 output, final-only streams, and block families whose rows are
routed by their own block time (not Solana). The chain must have every block
number of the range: chains that skip block numbers (NEAR, Beacon) are not
supported, and `--start-block` must not be below the chain's first block. An
existing dataset cannot be backfilled below its start.

## Solana slot lanes

[Ordered readers](chains/solana.md#bounded-historical-ingestion) share one
writer and checkpoint. For **parallel writers**, use a bounded, finalized
Raw v1 slot plan on private S3. Each lane runs one reader, maps blocks,
writes parts and commits its own batch independently. This works across
skips and missing times using parent links. No calendar cutoff or separate
workflow for older dates is needed.

### Before opening

- Use the same slot-aware binary for planning, workers, recovery, seal and
  continuation. A plan is immutable and persists after seal. Use a disposable
  private root for a short trial. A second plan on the same root is refused.
- Stop the ordinary writer, any automation that restarts it, maintenance and
  downstream consumers. Confirm released ownership, no pending flush and the
  last durable **produced** slot. Keep the root private through verification.
  Never run an older writer against a frozen root.
- An existing ordinary root keeps its original start and stream settings.
  Supply its exact checkpoint slot as `--solana-resume-after`. Opening checks
  the table identities, Delta progress and the full prefix in `blocks` before
  installing the plan. The first new produced block must link to the prefix
  and carry a time. If it has no time, advance the ordinary writer to a
  suitable boundary before planning. On a fresh root omit this flag and start
  at a produced slot.
- Set the exclusive stop one past a known finalized **produced** slot.
  `--lane-blocks` is a target slot width, independent of concurrency. Allow
  up to 4,096 target ranges. Each boundary probe has a 60-second timeout.
  The planner finds a timed block at or beyond each interior target and
  ends the preceding lane just after that block's actual parent. A trailing
  untimed run can leave a target without a suitable cut. Choose a wider
  range or another stop if planning fails before the plan is installed.

### Example with an existing prefix

Set `ROOT`, `ENDPOINT`, `ORIGIN`, `LAST` and `STOP` from the verified
dataset and finalized archive. Use the original storage, cursor and encoding
settings throughout. The example limits concurrency to two workers.

```bash
set -euo pipefail
export ROOT ENDPOINT
fireparq backfill open --network solana-mainnet-beta --block-type solana \
  --endpoint "$ENDPOINT" --output "$ROOT" --final-blocks-only=true \
  --without-votes --include-failed-transactions --solana-slot-lanes \
  --start-block "$ORIGIN" --stop-block "$STOP" --lane-blocks 250000 \
  --solana-resume-after "$LAST"
fireparq backfill status "$ROOT" > plan.json
jq -e '.sealed == false and (.slot_ranges | length > 0)' plan.json >/dev/null
jq -er '.slot_ranges[] | @tsv' plan.json | xargs -n 2 -P 2 sh -c '
  exec fireparq build --network solana-mainnet-beta --block-type solana \
    --endpoint "$ENDPOINT" --output "$ROOT" --final-blocks-only=true \
    --without-votes --include-failed-transactions \
    --start-block "$1" --stop-block "$2"
' _
fireparq backfill status "$ROOT"
fireparq backfill seal "$ROOT"
fireparq backfill status "$ROOT" | jq -e '.sealed == true'
```

In Argo, run `fireparq backfill slot-ranges "$ROOT"` after a successful
open. Its stdout is a compact array such as `[{"start":103,"stop":107}]`
for `withParam`, with `{{item.start}}` and `{{item.stop}}` as worker bounds.
This reads only the plan and root checkpoint. It includes completed lanes
and fails on a sealed plan. Use `status` to check for a previous seal on a
workflow retry. Limit concurrent pods independently of the number of ranges.
Wait for all workers before one seal. Never generate a grid by
division or use a dense height check. Retry a stopped worker with its
original bounds. Recover a held owner by its exact lane. A completed lane
can safely run again. A skipped slot produces no row. Progress counts
accepted blocks, which can be fewer than the slot span.

The prefix stays frozen throughout. Seal requires every lane to be complete
and released with no pending work. It always reads the active `blocks`
Delta snapshot, even with `--no-validate`, checking the full chain, counts,
parents, hashes, time carry and partition dates across all boundaries. Plan
for this read at full history scale. Seal conditionally replaces the frozen
checkpoint (or creates the first checkpoint) and translates the final lane's
time anchor to the global block count. Verify the sealed state and all seven
tables. Run one ordinary `build` at the **original** start with the same
exclusive stop and settings to reconcile the cursor mirror without advancing.
Then remove the stop to continue from the final produced block's cursor.
The root's own Delta transaction may still refer to the prefix until the
next ordinary flush. Each lane has a distinct transaction ID. Check the next parent link and fresh progress
before restoring consumers.

## S3 log reads during a backfill

Opening a long Delta history can create a short burst of requests. The
kernel prefetches up to 1,000 JSON files per scan, and a worker can open
several tables at once. Fireparq shares **16 concurrent S3 log object
reads per process** across all tables and buckets opened through
[`DeltaStore`](../firehose-parquet/src/delta/store.rs). This applies to
planning, lane startup, snapshot refresh, validation and seal. Each GET,
HEAD or checkpoint byte range under `_delta_log/` uses one slot through
retries and body consumption. A cancelled read returns its slot.

Eight single-process workers allow up to 128 of these reads in flight.
Listings, Parquet data reads outside the log, writes, local files and
the separate maintenance client are outside this limit. Idle connections
can outlive reads. Conditional commit writes still have one attempt.
Changing the worker count leaves the plan, lane bounds and checkpoints
unchanged.

Before increasing concurrency, verify the running workers use a build
with this limit. Measure shared gateway connections, connection and
pending-request overflows, HTTP 503s and retries during simultaneous
starts and worker replacement. Check that other jobs remain healthy.
Compare accepted blocks and transactions per second over equal windows,
along with startup duration, memory and Delta conflicts. Hold the current
worker count if the gateway saturates. Adding lanes cannot reduce the
number of log objects each worker must read.

## How it works

- `open` writes `.fireparq-ingest/backfill.json` (the dataset's stream
  descriptor, the stop block and the lane size), then creates the empty
  tables. A new root has no authority until the seal. An existing Solana root
  keeps its frozen checkpoint. An interrupted `open` is
  completed by running it again.
- A lane is the ordinary [transaction machine](cursor-and-resume.md) for its
  range. Its owner record, checkpoint and pending journal are under
  `.fireparq-ingest/lanes/<start>-<stop>/`, it has no cursor mirror, and its
  parts go straight to `<table>/date=YYYY-MM-DD/`. Nothing is staged or copied.
- A lane does not commit every flush to the Delta logs, which all lanes
  share: lanes that did lost most of their commit attempts to one another
  (#728). A flush is published and accepted in the lane's own state, in one
  write that also lists its files as owed to the logs. The lane commits what
  it owes together, one commit per table and `blocks` last: every
  `--lane-commit-flushes` flushes (`LANE_COMMIT_FLUSHES`, default 64, 1-256),
  when it finishes, when it stops on SIGTERM, and at every start. A lane is
  complete only once it owes nothing.
- Each lane commits with its own `txn` application id, so lanes are blind
  appends beside one another, as `build` is beside the maintenance job. The
  tables record the dataset's `fireparq.descriptor`, not a lane's.
- `seal` writes the root's authority: the whole range accepted and complete,
  ending at the last lane's final block and cursor.

## Until the seal

- The [frontier rule](reading-tables.md#consistent-reads-across-tables) does
  not hold: the tables hold complete but disjoint ranges, and the newest
  `block_num` of `blocks` says nothing about the blocks below it. A running
  lane's newest flushes are in no table yet. Keep the bucket out of readers'
  hands until it is sealed.
- For the initial Solana rollout keep maintenance paused until the seal and
  handoff are verified. The concurrency guidance below applies to dense lanes.
- The [maintenance job](delta-maintenance.md) may run. It treats days a lane
  is still filling as closed and compacts them again as parts arrive, as
  `OPTIMIZE_DATES=all` does. Lanes commit in batches, which keeps the logs
  shorter, but a run over a large backfill takes hours and checkpoints each
  table once. A
  [checkpoint-only run](delta-maintenance.md#checkpoint-only-runs)
  (`OPTIMIZE=0`, `VACUUM=0`) beside it keeps the log tails short for readers
  and starting lanes; it does not make the backfill faster. A day
  two lanes share can be compacted before the earlier lane reaches it; the job then
  sorts that day back into block order as a
  [repair](delta-maintenance.md#row-order), `OPTIMIZE_REPAIR_DATES` days per
  table and run (default 1), so allow about one such day per lane.
- Several maintenance jobs may run at once, for example one compaction loop
  per group of tables beside the checkpoint-only run, then one final
  compaction per table after the seal. Jobs that compact the same table don't
  duplicate rows: of two compactions of a day, the second to commit is a
  conflict and keeps nothing. They only waste that work, so give each table
  to one job. This holds only when every job that compacts the root runs
  v1.9.0 or later, which has the fixes of #717 and #756
  ([Overlapping runs](delta-maintenance.md#overlapping-runs)).
- The files a lane owes to the logs are untracked until its next commit. The
  lite VACUUM never deletes an untracked file. The weekly full VACUUM
  (`FULL_VACUUM=1`) deletes those older than its retention, at least 7 days:
  do not leave a stopped lane that long beside it. Rerun the lane, or skip
  the full VACUUM until the seal. A lane whose owed file is gone stops with
  its state kept, and the backfill is redone into a new root.

## A lane that failed

Rerun it: the lane recovers its own journal before streaming, like any
`build`, and commits what it still owes to the Delta logs. If it stopped
inside such a commit, it reads each table's `txn` and adds only the files
that table lacks. `backfill status` reports a lane's owed flushes as
`uncommitted_flushes`. A lane that kept its owner (an uncertain request, a
killed process) blocks only itself and is released like a bucket owner, with
`--lane`:

```bash
fireparq recovery status s3://base --lane 250000-500000
fireparq recovery release s3://base --lane 250000-500000 \
  --expected-owner <owner-uuid-from-status> \
  --expected-generation <generation-from-status> \
  --stopped-writer-evidence <reference> \
  --provider-quiescence-evidence <reference>
```

`blocks/tests/parallel_backfill.rs` runs the whole sequence against a mock
Firehose and a loopback S3: concurrent lanes, a crashed lane, the refusals,
the seal and a `build` that extends the sealed dataset. Its second test
crashes a lane between two tables' commits and runs the maintenance job in
every mode before and while the lane recovers. Its third runs a lane that
commits every three flushes and dies inside the first such commit. Its fourth
stops a lane with SIGTERM: the flushes it accepted reach the logs, a block it
had only buffered is published nowhere, and its owner is released.
`firehose-parquet/src/ingest/controller/tests/deferred.rs` interrupts a
flush and a batch at every step.

Lanes written by v1.4.0, which committed every flush, are resumed by later
releases. The reverse is refused: v1.4.0 cannot read the state of a lane
that owes files, so it never drops them.


`blocks/tests/solana_readers.rs` runs 16 concurrent worker processes against
a sparse finalized source and HTTPS S3. It exercises a frozen prefix, a
fresh root, timed cuts, missing clocks, a UTC reversal, corrupt-file refusal,
out-of-order completion and a single-writer restart.
