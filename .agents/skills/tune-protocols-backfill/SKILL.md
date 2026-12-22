---
name: tune-protocols-backfill
description: Change or measure Fireparq derive protocols date or table commit concurrency, verify Delta progress after a failure and assess single-writer backfill throughput.
---

# Tune Protocols backfills

Keep one scheduled writer for the selected tables. Raw `backfill` lanes
have a separate ownership and seal protocol. Check the [released image](../release-fireparq/SKILL.md)
before changing settings. [Fireparq 2.7.0](../../../docs/releases/v2.7.0.md)
introduced independent table commit concurrency.

| Setting | Default | Scope |
|---|---:|---|
| `--concurrency` / `DERIVE_CONCURRENCY` | 2 | Historical dates decoded together. Higher values can increase memory. |
| `--commit-concurrency` / `DERIVE_COMMIT_CONCURRENCY` | 1 | Independent table commits within a single historical Protocols date. Higher values can increase storage requests. |

## Preserve Delta progress

- Keep [round order](../../../docs/derived-tables.md#what-a-run-does). Heads,
  refills and seals stay serial. Backfill newest first. In
  [`backfill_batch`](../../../derive/src/run.rs), drain all commits and cleanup
  for the current date before publishing the next older one. Let a started
  date finish when the time budget expires.
- On a table failure, discard that table's older staged files beyond the
  gap. Let unaffected tables finish. Shared read failures affect all users
  of that read. Resume from each table's [Delta transactions](../../../docs/derived-tables.md#progress-records)
  (`version`, `head`, `low`, `first`), including zero-row dates. Read active
  snapshots through Delta. Files alone cannot establish coverage.
- Exercise [bounded concurrency and retry tests](../../../derive/src/run/tests.rs).
  Check the limit, partial failure, cleanup, contiguous recovery and no new
  versions on unchanged replay. Test flag precedence, rejection of zero
  and refusal of commit limits above one by other jobs.

```sh
cargo test --locked -p firehose-parquet --lib protocols_commit_concurrency_reads_env_and_flag
cargo test --locked -p fireparq-derive --lib
cargo test --locked -p blocks --test derive_cli --test derive_progress
```

## Measure an authorized trial

- Change one setting on one writer. Keep the schedule, budget, inputs and
  selection stable. Compare completed historical dates per scheduled hour
  including idle time. Report rows per date and checkpoint timing.
- Use [JSON lines](../../../docs/derived-tables.md#output) grouped by run,
  table and UTC date. `start.tables` gives the selected set. An absent
  `commit_concurrency` means serial on 2.7.0. Count a date once when all
  selected tables cover it. Filter `date` events to `kind=backfill` and
  reconcile retries with Delta progress. Adding table seconds counts shared
  reads repeatedly. The first-to-last commit span omits the initial read.
- Check `table` and `done` even on exit zero. Investigate conflicts, retries,
  blocked dates, pending refills, checkpoint errors and unexplained version
  gaps. Verify contiguous block ranges per table. Compare head lag,
  throttled CPU periods, peak memory, storage
  latency and route errors. Shared route metrics include other workloads.
- When Raw advances mid-run, check each table's next head updates from
  the prior head plus one through the earlier source frontier. Across UTC
  midnight, check contiguous `append` and `whole` ranges. If the previous
  head ended the day, the next step can be `whole` alone. If throughput or
  health regresses, restore the prior setting through Git, let the current
  job finish and verify the next scheduled run. No replay is needed for a
  concurrency-only change.
