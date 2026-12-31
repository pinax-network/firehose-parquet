# Delta maintenance

fireparq only appends: each flush adds one file per table and day, and one
Delta commit per table. Compacting those files, deleting replaced ones and
checkpointing the logs is platform-side policy, run on a schedule beside a
running `build` (#643). Use `fireparq maintenance` from the writer release
except for the [v1 lite VACUUM case](#s3-delete-batches).
The [maintenance crate](../maintenance/) uses delta-rs
(`deltalake-core` 1.0.0) for VACUUM, `create_checkpoint` and
`cleanup_metadata`, and compacts with its own planner over delta-rs's Parquet
writer and commit, so that compacted files keep the rows in the order `build`
wrote them ([Row order](#row-order)). Nothing links DataFusion. The job needs no fireparq ownership: fireparq's commits
are blind appends that rebase over the job's commits, and the job never touches
`.fireparq-ingest/` or `_fireparq/`.

For each table it runs, in order:

1. **OPTIMIZE** each closed `date`, to the table's `delta.targetFileSize`
   (256 MiB), keeping the writer's row order ([Row order](#row-order)). A day
   is closed once `blocks` holds a later day: `blocks` commits last, so every
   earlier day is complete in every table. delta-rs's Parquet writer keeps none
   of the parts' footer metadata, so the job first reads the day's footers and
   gives each compacted file:
   - every `firehose-parquet.*` key (chain, aliases, endpoint, block type and
     features, encodings, compression, version, first streamable block) with
     one value among the parts that have it. A key whose values differ, such as
     `firehose-parquet.version` on a day that spans a writer upgrade, is left
     out, and a file without the key (one compacted by an earlier job) doesn't
     drop it;
   - `fireparq.row_order = writer` (files compacted by 1.0.6 and 1.0.7 have
     `fireparq-maintenance.row_order` and `fireparq-maintenance.version`
     instead).

   The parts' `fireparq.ingest.*` keys (their ordinals, transaction and
   stream) describe the parts being merged, not the compacted file, and aren't
   carried. When a footer can't be read, the day is left for the next run
   (reported as an error) rather than compacted without its metadata. Days
   compacted by an earlier job keep no metadata until they are compacted
   again. `OPTIMIZE=0` skips this step
   ([Checkpoint-only runs](#checkpoint-only-runs)), and a table whose own
   property says so is never compacted
   ([Tables of another writer](#tables-of-another-writer)).
2. **VACUUM**, lite by default: it deletes only files that a `remove`
   tombstone older than the retention names, and never a part that `build`
   published but has not committed yet. A full VACUUM (`FULL_VACUUM=1`, run
   weekly) also deletes untracked files older than the retention (the files of
   a failed OPTIMIZE), so the job refuses it below 168 hours. It never deletes
   anything in a table's top-level `metadata/` directory, where an Apache
   XTable sync writes the table's Iceberg metadata (`*.metadata.json`,
   `snap-*.avro`, manifests, `version-hint.text`) over the same Parquet files;
   Delta writes nothing there. delta-rs's full VACUUM would take those files
   for orphans, so the job has delta-rs plan it (a dry run) and deletes every
   planned file outside `metadata/` itself. A full VACUUM therefore adds no
   `VACUUM START` or `VACUUM END` entry to the log (a lite one still does);
   its record is the job's `table` line. `VACUUM=0` skips this step, for
   frequent runs beside a daily VACUUM
   ([VACUUM retention and schedule](#vacuum-retention-and-schedule)).
3. **A checkpoint**, after VACUUM: a checkpoint drops expired tombstones, and
   a VACUUM after it would leave their files behind. It is skipped when
   VACUUM failed. A run with `VACUUM=0` checkpoints too.
4. **Log cleanup** of commits older than `delta.logRetentionDuration`
   (7 days) behind a checkpoint.

OPTIMIZE and VACUUM commit with their own post-commit checkpoint and log
cleanup turned off, so the only checkpoint is step 3. A day's OPTIMIZE is one
commit (`OPTIMIZE`, `dataChange: false`, as delta-rs's), which tables with
`delta.appendOnly` accept. A table that does not
exist yet (the writer has not created it) is skipped, not failed.

Every step is idempotent: a failed or conflicting run changes nothing that
the next run cannot finish, and the writer never notices. One JSON object per
line goes to stdout:

- `start`: `root`, `tables`, `optimize`, `vacuum`, `full_vacuum`, `retention_hours`,
  `optimize_dates`, `optimize_concurrent_dates`, `dry_run`, `deltalake` (the
  `deltalake-core` version) and `version` (the binary's);
- `date` as soon as a day's OPTIMIZE commits: `table`, `date`, `seconds`, and
  its `compacted` entry's `files_removed`, `files_added`, `footer_keys`,
  `rows` and `repaired_bins`; `date_error` as soon as a day fails or loses its
  commit race: `table`, `date`, `seconds`, `conflict` (a lost race) and
  `error`, as in the table's `conflicts` or `errors`. A run cut short by its
  deadline has a line for every day it finished;
- one line per table: `table` with `version_before`, `dates_to_compact`,
  `compacted` (`date`, `files_removed`, `files_added`, `rows`,
  `repaired_bins`: the bins sorted back into the writer's order, and
  `footer_keys`: the footer keys the compacted files were given),
  `repairs_deferred` (days out of order left for a later run),
  `repairs_unsupported` (days out of order in a table with no known row order,
  left as they are), `vacuum` (`mode`: `lite`, `full` or `off`;
  `retention_hours`, `files_deleted`, and for a full VACUUM
  `iceberg_metadata_kept`: the files in `metadata/` that were old enough to
  delete and were kept), `checkpoint_version`, `version_after` (the
  table's version as the job leaves it: after a VACUUM that failed or lost a
  race, read again, so its own `VACUUM START` and another writer's commits
  are counted), `conflicts`, `errors`, `open_date` and `seconds`, and
  `optimize_skipped` (the reason) for a table whose own property turns
  OPTIMIZE off; or `skipped` with `table`, `reason` and `open_date` for a
  table that does not exist yet;
- `blocks_error` when `blocks` cannot be read (no date is closed then);
- `done`: `tables`, `failed`, `skipped`, `conflicts` and `seconds`.

The exit status is 0 when every table was maintained or skipped, 1 when a
table failed, or 2 for a configuration error (a single `config_error` line,
before any request). A conflict is a lost commit race only (another
compaction of the same day, a metadata or protocol change, too many commit
attempts, a version that already exists, or a lite VACUUM whose `VACUUM START`
or `VACUUM END` commit lost to a writer that replaced files meanwhile), left
to the next run; any other commit error fails the table. See [Overlapping runs](#overlapping-runs). Credentials are read from
the environment and redacted from every error.

On S3, log commits are conditional creates (`If-None-Match: *`), as the
writer's are, with no DynamoDB lock; the job sends no `If-Match` request, so
Ceph RGW 19.2's `If-Match` quirk ([#678](audit/rgw-if-match-etag.md)) does
not apply to it. Requests use object_store's default retries.

| Variable | Default | Meaning |
|---|---|---|
| `LAKE_ROOT` or `LAKE_BUCKET` | (required) | The dataset root, `s3://bucket[/prefix]` or a local path; `LAKE_BUCKET=b` is `s3://b`, a dataset at the bucket root |
| `LAKE_TABLES` | (required) | Comma-separated tables, for example every table of the network's [schema](schemas/README.md) (HyperCore, twelve: `blocks,fills,outcome_fills,liquidations,transfers,bridge_transfers,vault_events,staking_events,other_events,funding_deltas,funding_rates,validator_rewards`); dates are closed by `blocks`, and a table that does not exist yet is skipped. Never list the `hl_*` reference tables: they are not partitioned by `date`, which the job refuses, and `fireparq hypercore-reference` compacts and vacuums them itself ([HyperLiquid reference tables](hypercore-reference.md#compaction-and-vacuum)) |
| `S3_ENDPOINT` | AWS | S3 endpoint URL, for example the in-cluster RGW |
| `AWS_REGION` | `us-east-1` | |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | (required on S3) | The maintenance user; `AWS_SESSION_TOKEN` is optional |
| `AWS_ALLOW_HTTP`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` | `false` | Plain HTTP; virtual-hosted instead of path-style requests |
| `SSL_CERT_FILE` | system roots | A PEM bundle of the CAs to trust instead, for example with the RGW's private CA |
| `AWS_S3_ALLOW_UNSAFE_RENAME` | | Refused: unsafe beside a running writer |
| `OPTIMIZE` | `1` | `0` skips OPTIMIZE and doesn't read `blocks` for the open date (`open_date` is `null`). With `VACUUM=0` the run only checkpoints and cleans up the log ([Checkpoint-only runs](#checkpoint-only-runs)) |
| `VACUUM` | `1` | `0` skips VACUUM: for the frequent runs beside a daily VACUUM, when `VACUUM_RETENTION_HOURS` is below the table's retention ([VACUUM retention and schedule](#vacuum-retention-and-schedule)). Refused with `FULL_VACUUM=1` |
| `FULL_VACUUM` | `0` | `1` for the weekly full VACUUM |
| `VACUUM_RETENTION_HOURS` | the table's 7 days | Lower only shortens how long readers of older snapshots find replaced files; a full VACUUM refuses less than 168 (override a lower shared value in its environment) |
| `OPTIMIZE_DATES` | `closed` | `all` also compacts the newest day: safe beside the writer, but repeated every run; use it once the writer has stopped for good |
| `OPTIMIZE_TARGET_SIZE` | `delta.targetFileSize` | Bytes |
| `OPTIMIZE_ZSTD_LEVEL` | `3` | Compression of the compacted files |
| `OPTIMIZE_REPAIR_DATES` | `1` | Days per table a run sorts back into the writer's order ([Row order](#row-order)); `0` repairs none. New days are only concatenated |
| `OPTIMIZE_REPAIR_WINDOW_BYTES` | 256 MiB | Decoded bytes a repair sorts at once, at least 1 MiB; a 256 MiB window peaks at about 1.3 GiB on Ethereum `calls` |
| `OPTIMIZE_CONCURRENT_DATES` | `1` | Days of a table compacted at once, each its own commit, 1 to 64 ([Several days at once](#several-days-at-once)); memory and CPUs grow with it |
| `DRY_RUN` | `0` | `1` reports what would be compacted and deleted, and changes nothing |

## S3 delete batches

As of 2.11.2, maintenance sends at most 100 keys per S3 `DeleteObjects`
request and keeps up to four requests in flight per delete stream. Lite
and full VACUUM use the same limit. The gateway may send HTTP 200 while
it is still deleting objects. A separate S3 client allows 120 seconds per
delete request, including its complete response body. The connection
timeout remains 5 seconds and other maintenance requests keep their
30-second deadline.

Check the per-table result and the
final summary. If a response was incomplete, the next run must recompute
eligible files from Delta. Never replay a captured list of object keys.

On an existing EVM v1 Raw or Core root, 2.11.2 can run the daily lite VACUUM
with `OPTIMIZE=0`, `FULL_VACUUM` unset and the existing table list,
retention and maintenance identity. It also checkpoints the log and cleans
up expired log entries. Keep all v1 writers, compaction, row-order repair
and weekly full VACUUM on the existing 1.x versions.

## Row order

For finalized raw EVM v2, `build` writes blocks in ascending order and
preserves the position of each item in the source array. Transactions use
`tx_position`, receipt logs add `receipt_log_position`, and calls add
`call_position`. A transaction change adds `change_position` within a
frame. System changes use `system_call_index` and `change_position`, with
block-level changes first. Preimages are ordered by digest within a frame.
See [EVM keys](chains/evm-v2.md#keys-and-order) for joins.

Repair requires the complete position key. Keep compaction and repair for
a v1 root on its 1.x release. The v2 job preserves writer order as follows.

- It plans a day by the files' `block_num` ranges, from the log's stats: files
  whose ranges overlap form one unit, and units are packed, oldest first, into
  bins of at most the target size. Two files in writer order that only share a
  boundary block don't overlap: the first holds the block's earlier rows. A
  unit larger than the target is a bin of its own, and a bin of one file
  already in writer order is left as it is. Each bin is written as one file,
  as delta-rs writes a bin, so no block is split across two files.
- A bin of files in writer order (`part-v1-*` parts, and files the job wrote,
  tagged `fireparq.rowOrder = writer` in the log) is **concatenated**: each
  file is read start to finish, one after the other, and its rows written as
  they are. A block lower than the one before it fails the bin.
- A bin with a file out of that order is **repaired**: its rows are sorted by
  `block_num` and the table's in-block key
  ([`maintenance/src/row_order.rs`](../maintenance/src/row_order.rs)), a window
  of blocks at a time. Each key is strictly increasing in the writer's order:
  `blocks/tests/evm_golden.rs` checks every table of the reviewed mainnet
  blocks. In an earlier audit of the v1 format on riv-dev1 the writer parts of eth, Base and BSC
  (about 560 million rows) held no tie and no row out of key order
  ([#690](audit/690-compaction-row-order.md)). Two rows of a block that tie on the
  key fail the bin, since their order can't be recovered. A table without a
  known key (another chain's) is never repaired.

A bin's written rows must equal its files' `numRecords`. Files written for a
bin or commit that fails are aborted or deleted; anything left behind is an
orphan the weekly full VACUUM reclaims.

Up to 1.0.5 the job ran delta-rs's own OPTIMIZE, which bins a day's files
newest first and reads each bin through a parallel DataFusion scan, writing
batches as they arrive. Its files hold the day's blocks in runs out of order,
some blocks in pieces, and now and then a block's rows out of their order
(on riv-dev1, one block a day in eth `logs` and in `calls`). No row was lost or
changed. From 1.0.6 the job repairs those days, `OPTIMIZE_REPAIR_DATES` per
table per run, newest first. Delta and Parquet don't promise readers any row
order: a query that needs one should still `ORDER BY` it.

## Several days at once

`OPTIMIZE_CONCURRENT_DATES=N` compacts up to N days of a table at once, each
in its own task and its own commit, for a long backlog such as the days of a
[parallel backfill](parallel-backfill.md). The default, 1, is one day at a
time.

- One planner per table hands out each day once, newest first. A file belongs
  to one day, so the commits of two days never touch the same file. A commit
  that loses the version race to another day is tried again on top of it, as
  on top of the writer's; a day that still loses, or fails, is reported
  (`date_error`, and in the table's `conflicts` or `errors`) and left to the
  next run, and the other days go on.
- A day compacts and commits from the table as it was when the day started.
  Its plan is older, of the table the run opened: a day whose planned files
  that table no longer holds, because another run compacted it meanwhile, is
  a conflict, and nothing is written for it
  ([Overlapping runs](#overlapping-runs)). The table is reloaded after each
  commit, and again if a day commits while it loads; a new day starts only
  from a table reloaded after every commit so far. Days that finish during a
  reload are reported at once.
- A repair takes one of the `OPTIMIZE_REPAIR_DATES` turns when it starts and
  gives it back if it fails, so no more repairs run or commit than that.
  Another day to repair waits for the turn meanwhile, so the same days are
  repaired as one day at a time.
- Split a table's backlog this way, inside one run, rather than over several
  jobs: two jobs that compact the same day waste the work of one of them
  ([Overlapping runs](#overlapping-runs)).
- Memory and CPU grow with N. Each running day takes about one CPU and what one
  day at a time takes (a concatenation stayed under 1 GiB on BSC and Base
  the historical `gas_changes` table and `calls`; a repair window peaks at about 1.3 GiB on Ethereum
  `calls`), plus its own copy of the table's file list, about 40 MB per 100,000
  active files. Raise the job's CPUs and memory limit with N.

## Overlapping runs

Two maintenance runs of one lake may overlap, for example the hourly job and
the weekly full VACUUM, a run started by hand, or one compaction job per group
of tables (#717):

- Two compactions of the same day both write their files, but only the first
  to commit keeps them. The second is a conflict (`conflict: true` on its
  `date_error` line, and in the table's `conflicts`), so its run still exits
  0. It commits nothing and deletes the files it wrote. Its work, up to a
  whole day's rewrite, is lost, which is the only cost of an overlap.
- A compaction commits with no delta-rs retry. When its commit loses the
  version race, the job reads the commits that won it. A commit that removes
  one of the day's files (another compaction of the day), or that changes the
  table's metadata or protocol, is a conflict. A commit that adds a file this
  compaction wrote is its own (the S3 client sent a commit again after losing
  its response), and the day is committed. Otherwise (the writer's appends,
  another day's compaction) the commit is tried again on top of them, up to 16
  attempts in all.
- A run plans every day of a table from the table it opened, and starts each
  later day from the table as reloaded after its own commits. A day that
  another run compacted in between, or that another job rewrote, is already in
  that table, so no commit after it names the day's files. A compaction
  therefore first checks that the table it starts from still holds every file
  of its plan. A missing file is the same conflict, before anything is
  written. v1.8.0 has no such check: of two overlapping runs that each had
  several days to compact, one that committed a day and then started a day
  the other had compacted meanwhile committed that day again, and its rows
  were in the table twice.
- delta-rs's own conflict checker ignores `remove` actions with
  `dataChange: false`, which every OPTIMIZE writes. Up to v1.7.0 the job
  relied on that checker, so two runs that compacted the same day both
  committed and duplicated the day's rows. A lake is safe only once **every**
  job that compacts it runs v1.9.0 or later, which has both fixes: a job up
  to v1.7.0 that loses the race to a newer one still commits the day again,
  and so does a v1.8.0 job whose plan of the day is stale. Retire or upgrade
  the old jobs before letting runs overlap.

## Tables of another writer

A table that only its own writer may add files to or remove files from says so
with the table property `fireparq.maintenance.optimize = false` (in the
table's `metaData.configuration`). The derived tables of
[`fireparq derive`](derived-tables.md) are created with it: their files carry
tags, footer keys and Bloom filters that a compaction would drop, and derive
rewrites a date whole itself once the date closes (its seal, a rewrite with
`dataChange: false`).

- **Such a table is never compacted**, whatever `OPTIMIZE` and
  `OPTIMIZE_DATES` say. Its `table` line says why (`optimize_skipped`) and
  plans no date. VACUUM, the checkpoint and the log cleanup run as on any
  table. A value that is neither `true` nor `false` is not compacted either,
  and is an error on the table's line until it is corrected.
- **A lite VACUUM beside such a writer can lose a commit race.** A commit that
  removes files with `dataChange: true` (derive replacing a date) between the
  VACUUM's read of the table and its `VACUUM START` or `VACUUM END` commit
  makes delta-rs give the VACUUM up. That is a conflict, in the table's
  `conflicts` and not in its `errors`: the run exits 0, the checkpoint is
  skipped for that table, and the next run vacuums. The tables of
  `fireparq build` never see it, because nothing removes their files with a
  data change.

A root of derived tables has no `blocks` table, which a run with OPTIMIZE on
reads first to find the closed dates: a store that answers 404 leaves no date
closed, but one whose policy denies the read answers 403, a `blocks_error`
that fails the run. Run its maintenance with `OPTIMIZE=0`, `LAKE_TABLES`
naming the derived tables, and `VACUUM_RETENTION_HOURS=144`: a daily lite
VACUUM, the weekly `FULL_VACUUM=1` (with `VACUUM_RETENTION_HOURS=168` in its
own environment), and the checkpoint and log cleanup of every run.

The 144 hours are the tables' 7 days less the daily interval, the rule of the
[`VACUUM=0` checkpoints](#vacuum-retention-and-schedule): derive writes a
checkpoint itself after every hundredth commit, at any hour, and a checkpoint
drops a tombstone once it is older than the 7 days. With the 7 days as the
daily run's retention, a checkpoint between a tombstone's expiry and the next
daily run hides its file from the lite VACUUM, and only the weekly full VACUUM
deletes it, as an untracked file. At 144 hours the daily run deletes it while
the tombstone is still in the log; a file may be deleted once more the next
day, which succeeds.
[`deploy/examples/derive-cronjob.yaml`](../deploy/examples/derive-cronjob.yaml)
has both CronJobs beside the derive one.

## Running the job

```bash
# Settings are environment variables, or an --env-file
DRY_RUN=1 LAKE_ROOT=output/mainnet LAKE_TABLES=blocks,transactions,logs \
  fireparq maintenance
```

In a container, the writer's image runs it, `fireparq` being its entrypoint:

```bash
docker run --rm -e DRY_RUN=1 -e LAKE_BUCKET=eth-v2-datasets -e LAKE_TABLES=blocks \
  -e S3_ENDPOINT=https://rgw.example.internal -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  ghcr.io/pinax-network/firehose-parquet:2.11.2 maintenance
```

Up to v1.0.7 the job was a separate binary, `fireparq-maintenance`, published
as the image `ghcr.io/pinax-network/firehose-parquet-maintenance` with the same
settings, output and exit statuses; images up to v1.0.1 held the former Python
job (`scripts/delta_maintenance.py`).

On Kubernetes,
[`deploy/examples/delta-maintenance-cronjob.yaml`](../deploy/examples/delta-maintenance-cronjob.yaml)
runs the writer's image with `args: ["maintenance"]` hourly (`17 * * * *`, `concurrencyPolicy: Forbid`) and a full VACUUM
weekly. `concurrencyPolicy: Forbid` covers only one CronJob; the two may
overlap, which only wastes work ([Overlapping runs](#overlapping-runs)), so
the example still schedules them half an hour apart. The example's `activeDeadlineSeconds` (3 h) leaves a run the time to repair a
table's day, which commits all or nothing: on riv-dev1 the first run of 1.0.6
took 6 min on eth, 35 min on Base and 90 min on BSC (`calls` alone 44 min).
It runs as an unprivileged user with a read-only root filesystem and a `/tmp`
`emptyDir`. Give the job its own S3 user, limited to the table prefixes
(their `_delta_log/` included), with no access to `.fireparq-ingest/`,
`_fireparq/` or the owner record, and give the writer no delete permission on
`*/_delta_log/*`.

- A transaction that `build` has committed but not yet added to every table's
  log (after a crash in between, until the next start recovers it) must not
  stay pending longer than `delta.deletedFileRetentionDuration` (7 days), or a
  full VACUUM may delete its parts. Alert on a writer that has been down for
  more than a day.
- Alert on `firehose_parquet_delta_log_tail_commits` (see
  [Prometheus Metrics](metrics.md)) growing past a few hundred: the
  hourly checkpoints have stopped, and every reader and restart replays the
  whole tail.
- `blocks/tests/delta_maintenance.rs` runs `fireparq maintenance` over and over
  beside a real `build`, on local disk and on a loopback S3 endpoint, and checks the
  exact rows (DuckDB and delta-rs), that every file holds its rows in writer
  order, the `txn` versions and the file counts afterwards;
  `maintenance/tests/compaction.rs` checks that a file out of order is sorted
  back into it (several windows), that a tie leaves it as it is, that
  repairs are spread over runs, and that days compacted at once give what one
  day at a time gives; `blocks/tests/maintenance_cli.rs` checks its
  configuration errors, exit statuses, redaction, skipped tables, and a full
  VACUUM that deletes old orphans but keeps `metadata/`.

### VACUUM retention and schedule

A replaced file's `remove` tombstone stays in the log for the table's
`delta.deletedFileRetentionDuration` (7 days), and a checkpoint drops it after
that. A lite VACUUM deletes the file of every tombstone older than its
retention, and doesn't check that the file still exists: deleting a missing
key succeeds. So:

- **With the default retention** (the table's 7 days), each file is deleted
  once, by the first run after its tombstone expires. That run's checkpoint
  then drops the tombstone. This is the example CronJob's setup.
- **With a shorter `VACUUM_RETENTION_HOURS`**, replaced files go sooner, but
  every run deletes again the files of every tombstone between the two ages.
  On riv-dev1 (24 h, every 15 min; [#702](https://github.com/pinax-network/firehose-parquet/issues/702))
  that was about 1,700 files per table per run, 10 million deletes a day over
  three networks, and a `VACUUM START`/`VACUUM END` pair per table per run, a
  third to a half of every table's log. There, set `VACUUM=0` on the frequent
  runs and add a run once a day with VACUUM, at an hour when no closed day is
  being compacted. Each file is then deleted about six times, once a day until
  its tombstone expires.

A run with `VACUUM=0` still checkpoints, so readers keep a short log tail. Its
checkpoint drops only tombstones older than the table's retention, which is
safe while the daily run's retention plus its interval stays below it (24 h +
24 h against 7 days). If the daily run fails for about five days in a row, a
file it missed loses its tombstone, and the weekly full VACUUM deletes it as an
untracked file.

### Checkpoint-only runs

A run only checkpoints a table after compacting it, and beside a
[parallel backfill](parallel-backfill.md) a run can take hours: every lane's
days count as closed and are compacted again as parts arrive. Tables then go
thousands of commits without a checkpoint
(`firehose_parquet_delta_log_tail_commits`; #728), and whatever opens one, a
reader or a starting lane, reads every commit since the last checkpoint.

Add a run with `OPTIMIZE=0` and `VACUUM=0` beside the long one to keep the
tail short. It opens each table, writes a checkpoint at its current version
and cleans up the log, and commits nothing, so it conflicts with neither the
writers nor the other run. When both runs checkpoint a table at once, the slower one may leave
`_last_checkpoint` at the older checkpoint until the next run; readers list
forward from it and still load the newest one
(`optimize_off_checkpoints_and_compacts_nothing`). Two runs at the same
version write the same checkpoint twice.

The log cleanup lists the table's whole `_delta_log/` on every run, and deletes
only commits older than `delta.logRetentionDuration` that are behind a
checkpoint no newer than the oldest commit still inside the retention. It
doesn't read `_last_checkpoint`. A table stays readable and writable after it
(`checkpoint_only_runs_keep_the_table_readable_after_log_cleanup`). Time one
run before choosing the interval: each checkpoint loads the table's whole
state.

It does not make a backfill faster. One run beside each of two backfills
(#732):

| | 15 lanes | 10 lanes |
|---|---|---|
| Log tail of the busy tables | up to 4,929 commits, then 15 to 51 | up to 1,220, then 24 |
| Mean commit time | 25.9 s, then 20.6 s | unchanged (`calls` 12.6 s, then 11.6 s) |
| Most improved table | `access_lists` 50.7 s, then 26.3 s | none |
| Blocks per second | unchanged | not measured |
| Run time, 20 tables | 147 s, 6 to 16 s per busy table | 63 s, 5 to 7 s |

Lanes commit in batches, there about once in 10 minutes, so commits were 5 to
8% of a lane's time. The log tail explains only part of a slow commit; the
rest is not explained yet.

The full VACUUM refuses a retention below 168 hours (exit 2,
`config_error`). When the settings the runs share set a shorter
`VACUUM_RETENTION_HOURS`, set it to `168` in the full VACUUM's own environment.
