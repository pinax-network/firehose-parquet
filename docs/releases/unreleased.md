# firehose-parquet: unreleased

Changes merged since [v1.11.1](v1.11.1.md). Fold this file into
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

* Ethereum genesis (#786). Core checks Ethereum's zero or missing block 0
  timestamp against the genesis hash and the time assigned by the existing
  Raw build. Rerun the
  same [balance job](../derived-tables.md#core-balance-observations) to
  fill the missing day. No Raw rebuild or decoder version change is needed.

## Performance

## Internal
