# Parallel Protocols backfills (preview)

Use this for closed historical dates of an **existing** EVM Protocols root.
The normal [Protocols job](derived-tables.md#the-protocols-job) still owns
initialization, live head updates, refills, seals and decoder upgrades.
`derive swaps` still builds registries, pools and swaps in chronological order
after its event inputs are complete. These lanes preserve the dataset layout,
Delta progress and decoder versions.

Try the smaller change first. On the ordinary writer, `--concurrency 2` can
decode two dates at once. Independently, `--commit-concurrency 4` can overlap
up to four table commits for the **same** backfill date. It defaults to one.
Each table has its own Delta log. The writer finishes the date's commits and
cleanup before publishing any older date. Measure this option before adding
workers, especially when most elapsed time is spent committing sparse tables.

## When separate workers are useful

When scanning and decoding dominate, schedule one process per date. Each one
shares the raw scan across the selected events. Workers can finish in any order.
The publisher is the only process that writes the Protocols root.

```text
                      ┌─ stage newer day ──┐
plan closed window ───┼─ stage middle day ─┼─ validate all ─ publish newest first ─ resume protocols
                      └─ stage older day ──┘
```

| Action | Reads | Writes | Successful JSON event |
|---|---|---|---|
| `plan --dates N` | Raw and Protocols Delta snapshots | New private workspace with `plan.json` | `lane_plan` with `plan_id`, array `dates` and table count `tables` |
| `stage --plan-id ID --date YYYY-MM-DD` | Plan and Raw | One atomic directory per date, Arrow streams and `receipt.json` | `lane_staged` with ID, date and table count |
| `publish --plan-id ID` | Plan, Raw metadata, staged dates and Protocols | Fresh Parquet files and conditional Delta commits | `lane_published` with ID, date and table counts, and new `commits` |

Plan a positive number of dates. Fireparq selects up to that many dates
immediately below the current low, skipping absent calendar days. The last
window can be short. With no eligible date it exits 1. All selected tables
must have the same head, low date and first block on that date, the current
decoder and the same admitted Raw source, with no refill pending.

The plan ID is the SHA-256 of the plan bytes. It binds roots, chain, source
table IDs and minimum Delta versions, inclusive block ranges, target IDs and
versions, decoder versions and initial progress. Raw may grow at the head.
A change to an input ID, an older snapshot or a changed planned interval
invalidates the work. Use the same consistent storage endpoint throughout.
The [source contract](derived-tables.md) requires immutable finalized history.

## Local two-date example

Use an existing finalized local lake with at least two earlier dates and
a dedicated local test output. The scratch parent must exist. This example
uses Bash and jq. Set `RAW`, `OUTPUT` and `SCRATCH` to disjoint absolute paths.
Run with the ordinary job's tuning and adoption environment variables unset.

```bash
set -euo pipefail
tables=uniswap_v2_pair_evt_sync,uniswap_v3_pool_evt_swap
roots=(--source "${RAW:?}" --output "${OUTPUT:?}" --tables "$tables")
fireparq derive protocols "${roots[@]}" --max-dates 0
workspace="${SCRATCH:?}/example-01"
job=(fireparq derive protocol-lanes "${roots[@]}" --workspace "$workspace")
plan=$("${job[@]}" plan --dates 2)
id=$(jq -er 'select(.event == "lane_plan") | .plan_id' <<<"$plan")
dates=$(jq -er '.dates[]' <<<"$plan")
pids=()
while read -r day; do
  "${job[@]}" stage --plan-id "$id" --date "$day" &
  pids+=("$!")
done <<<"$dates"
failed=0
for pid in "${pids[@]}"; do
  wait "$pid" || failed=1
done
(( failed == 0 )) || exit 1
"${job[@]}" --commit-concurrency 2 publish --plan-id "$id"
fireparq derive protocols "${roots[@]}" --max-dates 0
```

Use a fresh workspace name for the next window. Keep the same explicit
`--tables`, roots and image digest for all steps. In a full run supply the
entire deployed event inventory. The worker count is a scheduler setting.
Keep `--max-seconds`, `--max-dates`, `--adopt-source`, `--balances-endpoint`
and `--concurrency` unset on the lane commands. The scheduler controls their
time budget. Runtime failures emit `lane_error` and exit 1. Invalid settings
or usage exit 2.

## Argo integration and recovery

This is an orchestration contract. No CronJob or Workflow is installed.

1. Serialize workflows by destination across the whole window. Suspend and
   drain the scheduled Protocols writer and any other writer or maintenance
   job on that destination. Check the ordinary job's last per-table progress.
   For new outputs, bootstrap heads with `derive protocols --max-dates 0`.
2. Use one trusted shared filesystem mounted at the same absolute path and
   the same UID in every pod. Scope the workspace to the workflow UID. It
   must be outside both dataset roots and support atomic directory rename,
   directory fsync and cross-node exclusive file locking. Independent pod
   scratch volumes cannot carry the handoff. Size the volume for all staged
   Arrow streams, temporary attempts and retries. Checksums detect corruption.
   Anyone who can rewrite the workspace must be trusted with the dataset.
3. Give the planner read access to both roots and stage workers read access
   to Raw. For local roots mount both paths for canonicalization. With S3
   use scoped credentials and the existing endpoint. Only the publisher
   needs destination write access. Keep scratch on the shared volume.
4. Capture the planner's JSON result. Pass its `dates` array to Argo
   `withParam`, one date per task, and pass `plan_id` separately. Start
   with a two-date window and two workers. Require every stage to succeed
   before starting one publisher. Retrying plan with the same arguments
   recovers the ID. Retrying a completed stage verifies the stored result.
5. The publisher locks this workspace's plan file. Other workspace paths
   and the scheduled writer are outside that lock. Before writing, it
   verifies all dates, including zero-row streams, table inventory, hashes,
   schemas, row counts and ordered block bounds. It creates its own output
   files so conflict cleanup can only remove that attempt's files.
6. Delta commits are atomic per table. A crash can leave a partial date.
   On an error the publisher drains work for that date and skips older dates.
   Resolve competing writes or uncertain outcomes against the Delta logs.
   Keep scratch and retry `publish` with the same ID. It accepts only progress
   consistent with the planned prefix, skips completed commits and fills the
   missing ones. A completed retry reports zero new commits.
7. If the window is stale, scratch is lost or the trial is slower, drain
   every lane and publisher. Resume the ordinary writer from Delta progress.
   Never edit progress, delete committed files or reset the bucket. Verify
   all selected tables, then remove only this workflow's scratch. Use the
   regular writer between windows to catch up the head and seal dates.
   Check all required event histories and [swap prerequisites](swaps.md)
   separately before starting downstream work.

## Pilot decision

Compare the current writer, that writer with bounded table commits, and
two staged dates on comparable windows. Measure elapsed time through the
last confirmed commit, completed dates/hour, read and write requests,
peak memory, scratch usage, failures and head lag. Include both active and
sparse dates. Compare rows through Delta snapshots, empty-table progress
and the regular writer's next run. A faster decode alone cannot justify
extra workers if validation, Parquet encoding or Delta commits dominate.

Run `cargo test --locked -p blocks --test derive_cli lanes::` for the local
multi-process fixtures. Cross-node locking, storage throughput and production
resource limits need separate qualification.
