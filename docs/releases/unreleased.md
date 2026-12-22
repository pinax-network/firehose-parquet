# firehose-parquet: unreleased

Changes merged since [v2.6.1](v2.6.1.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

## New features

- Preview [parallel Protocols backfills](../protocol-lanes.md) with
  `derive protocol-lanes`. Stage historical dates in a trusted shared
  workspace and use one publisher for the existing Protocols root.
  Drain the scheduled writer first. No dataset migration is needed (#797).

## Fixes

## Performance

- `derive protocols --commit-concurrency N` can overlap independent table
  commits within a backfill date. The default remains one. Measure storage
  load and completed dates per hour before raising the limit (#797).

## Internal
