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

## Fixes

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

- **The binary's unit tests have files of their own.** The 157 unit tests of
  `blocks/src/bin/main.rs` moved, unchanged, to `blocks/src/bin/tests/`, one
  file per area (`cli.rs`, `start_stop.rs`, `cursor.rs`, `timestamps.rs`,
  `file_metadata.rs`, `block_types.rs`, `chain_features.rs`, `output.rs`,
  `runtime.rs`). `main.rs` goes from 5,280 lines to 1,704.
