# firehose-parquet: unreleased

Changes merged since [v2.10.1](v2.10.1.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

## New features

- [Incremental Solana Core and Protocols](../chains/solana.md#incremental-core-and-protocols)
  can append bounded intervals from one finalized Raw v1 root to local or
  S3 Delta tables. Start each tier in a fresh root with `--incremental
  --max-blocks N`. Give Protocols a dedicated local `--pool-index`.
  Existing snapshot and standalone indexing commands remain available.

## Fixes

## Performance

## Internal
