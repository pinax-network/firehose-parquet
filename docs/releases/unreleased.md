# firehose-parquet: unreleased

Changes merged since [v2.3.1](v2.3.1.md). Fold this file into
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

* Ethereum genesis (#786). Raw can ingest block 0 alone. Core accepts
  its zero or missing timestamp in both raw Parquet and Extended replay
  after checking the genesis hash and the exact lake time. Rerun the
  same [balance job](../derived-tables.md#core-balance-observations) to
  fill the missing day. No Raw rebuild or decoder version change is needed.

## Performance

## Internal
