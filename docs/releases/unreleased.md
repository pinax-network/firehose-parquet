# firehose-parquet: unreleased

Changes merged since [v2.5.0](v2.5.0.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

## New features

- [Fireparq #795](https://github.com/pinax-network/firehose-parquet/pull/795) adds
  [direct EulerSwap coverage](audit/795-ethereum-unichain-swaps.md) by explicit hook opt-in.
  [Swaps and pools](../swaps.md#additional-dex-families) support nine more
  families. The Protocols catalog grows from 84 to 105 event tables.
  Existing decoder versions and aggregate schemas are unchanged. Review
  new prefix permissions before writing, backfill required event histories
  and rebuild the registries and aggregates together for any new manifest.
  A later DODO registration does not establish a pool creation date.

## Fixes

## Performance

## Internal
