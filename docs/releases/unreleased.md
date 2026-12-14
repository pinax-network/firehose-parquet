# firehose-parquet: unreleased

Changes merged since [v2.0.0](v2.0.0.md). Fold this file into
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

- Recover additional ERC-20 observations with the paired storage checks in
  [substreams-evm-balances #186](https://github.com/pinax-network/substreams-evm-balances/pull/186).
  Decoder revision 2 rebuilds `erc20_balances` by date. Plan a rebuild of
  `erc20_balances_daily` once the per-block history is consistent. The
  native decoder and all public column layouts stay unchanged.

## Performance

## Internal
