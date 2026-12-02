# firehose-parquet: unreleased

Changes merged since [v1.8.0](v1.8.0.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

## New features

- **Derived tables: `fireparq derive core` (#745, phase 1).** A new job of the
  same binary and image derives the EVM core tables, `erc20_transfers` (ERC-20
  `Transfer` events of successful transactions) and `native_transfers` (value
  moved by the kept calls of successful transactions, root calls included),
  from the Delta tables of an EVM lake that `fireparq build` wrote. It reads
  the lake, never Firehose, and never writes to it: the tables go to a root of
  their own (`--output`, never the lake, inside it or above it). Each run
  follows the lake's newest blocks first, then backfills history, newest date
  first, within a time budget (`--max-seconds`, default 600), and the next run
  goes on from the tables' own logs; there is no lock to release after a
  killed run. [Derived tables](../derived-tables.md) has everything below;
  the columns and rules are in the generated
  [EVM core schema](../schemas/evm-core.md).
  - **Operators:** run it as a CronJob, one per output root
    (`concurrencyPolicy: Forbid`), with its own S3 user (read-only on the
    lake, read and write on the derived root) and `AWS_ENDPOINT_URL_S3`
    (`https://` only; a different `S3_ENDPOINT` or `AWS_ENDPOINT_URL` is
    refused): [`deploy/examples/derive-cronjob.yaml`](../../deploy/examples/derive-cronjob.yaml).
    It needs a final-only lake of `EXTENDED` blocks, and refuses, with a
    named rule, a lake that breaks what it relies on (for example a hole left
    by a parallel backfill whose lower lane landed before the lanes above it,
    or a date left twice by overlapping maintenance runs, #717). A lake that
    later gains blocks below its first one without a hole (the lower lanes of
    a parallel backfill landing last) is followed: the next run derives the
    tables' lowest date again from its new first block (a `refill`), then
    backfills below it. Exit 0 when every table reached the lake's newest
    block (an exhausted budget or `--max-dates` cap with history or a refill
    left included), 1 when a table was refused, failed or fell behind, 2 for
    a configuration error (a line break or other control character in a
    root, a key or the region among them, never trimmed; an `s3://` prefix
    with a character an object key would spell otherwise than its URL, or a
    bucket `.` or `..`). Alert on the
    CronJob's last successful time. A one-day Ethereum backfill peaked at
    850 MB; the default `--concurrency 2` backfills two dates at once and
    needs about 2 GiB, while heads, refills and seals run one date at a time.
  - **Maintenance of a derived root, two rules:** run `fireparq maintenance`
    on it with `OPTIMIZE=0` (the root has no `blocks` table) for VACUUM,
    checkpoints and log cleanup, a daily lite VACUUM with
    `VACUUM_RETENTION_HOURS=144` (derive checkpoints between the daily runs,
    so the retention plus the interval must stay below the tables' 7 days)
    and the weekly full VACUUM with 168 h; and never compact a derived
    table. The job enforces the second: a table whose property
    `fireparq.maintenance.optimize` is `false` is never compacted, whatever
    `OPTIMIZE` says, and its `table` line says so (`optimize_skipped`). A lite VACUUM that loses its commit to a derive
    rebuild or refill is a conflict for the next run, exit 0.
  - **Readers:** read the tables through their logs, as any lake table. There
    is no `blocks` table and no frontier: each table's progress is in its log
    (`txn` records `fireparq-derive:version`, `:head`, `:low` and `:first`,
    the first block of the lowest date), and the two tables advance
    separately. Quote `"from"` and `"to"`; addresses are
    lowercase hex; `amount` is decimal text, to sum as `amount::BIGNUM` in
    DuckDB (`UHUGEINT` overflows); order by `block_num, tx_index, ordinal`.
    Each row carries its block's `block_num`, `block_id` (the block hash),
    `timestamp` and `date`; join the lake's `blocks` on `block_num` for the
    parent block and the LIB. `native_transfers` is not a ledger: fees,
    rewards, withdrawals and other value moved outside calls are not rows.
    The tables are not append-only: a higher decoder version rebuilds them
    date by date, and an older release then refuses them; a refill replaces
    the lowest date.
  - **Nothing changes for existing datasets:** `build`, its tables, schemas,
    table digests and dataset state are unchanged, and `fireparq maintenance`
    behaves as before on every table without the new property.

## Fixes

- `fireparq maintenance`: after a VACUUM that failed or lost a race (one of
  its commits beside a writer that replaced files), a table's `version_after`
  is the table read again, never behind the job's own `VACUUM START`.
- **A maintenance run no longer compacts a day from a stale plan (follow-up
  to #717).** A run plans every day of a table from the table it opened, and
  starts each later day from the table as reloaded after its own commits. In
  v1.8.0 a day that another run compacted in between was compacted again from
  the old plan: delta-rs accepts a `remove` of a file that is no longer
  active, and the commits read after a lost race start at the reloaded table,
  so the day's rows were in the table twice. This needs two overlapping runs
  that each have several days to compact, one of which commits a day and then
  starts a day the other compacted meanwhile.
  - A compaction now first checks that the table it starts from holds every
    file of its plan. A missing file is a conflict, reported as before
    (`conflict: true` on its `date_error` line, the table's `conflicts`, exit
    status 0), with nothing written.
  - Overlapping runs are safe once **every** job that compacts a lake runs
    this fix (docs/delta-maintenance.md, "Overlapping runs"). Until then keep
    compaction runs of one lake from overlapping. To check a lake, use the
    queries of [v1.8.0's notes](v1.8.0.md#fixes).

## Performance

## Internal

- A sixth workspace crate, `derive/` (`fireparq-derive`), runs as
  `fireparq derive`; the shared pieces of scheduled jobs (JSON lines, roots,
  clock) are `firehose_parquet::job`, and `s3_read_client` (the read-only
  client of `validate`, now also derive's source) lives in
  `firehose-parquet/src/delta/store.rs`. `docs/schemas/evm-core.md` is
  generated from the derived tables' specifications. Nothing links
  DataFusion (#745).
- `docs/chains/evm.md`: no receipt log of a failed transaction is a property
  of the data Firehose gives, not a rule `fireparq` enforces; and the root
  calls of Firehose block version 3 (Ethereum up to block 22,431,083) all have
  `begin_ordinal = 0`, so ordinals are not unique within those blocks.
- **The binary's unit tests have files of their own.** The 157 unit tests of
  `blocks/src/bin/main.rs` moved, unchanged, to `blocks/src/bin/tests/`, one
  file per area (`cli.rs`, `start_stop.rs`, `cursor.rs`, `timestamps.rs`,
  `file_metadata.rs`, `block_types.rs`, `chain_features.rs`, `output.rs`,
  `runtime.rs`). `main.rs` goes from 5,280 lines to 1,704.
