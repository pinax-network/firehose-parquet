# firehose-parquet: unreleased

Changes merged since [v2.1.0](v2.1.0.md). Fold this file into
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

- Core now uses [ERC-20 v0.7.8](https://github.com/pinax-network/substreams-evm-balances/pull/187)
  to recover complete supply withdrawals to zero and dividend tracker
  mints supported by two matching mappings. The [four-network replay](../audit/raw-v2-balances/README.md)
  added two Base rows and one BSC row. The ERC-20 decoder advances to
  revision 3. [Finish the per-block rebuild](../derived-tables.md#core-balance-observations)
  before rebuilding the ERC-20 daily table. Native and transfer tables
  need no rebuild.

## Performance

## Internal
