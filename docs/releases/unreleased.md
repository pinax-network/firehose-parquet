# firehose-parquet: unreleased

Changes merged since [v1.10.0](v1.10.0.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

## New features

- `fireparq derive protocols` adds 55 [event tables](../schemas/evm-protocols.md)
  for Aerodrome, Balancer V3, Bancor, CoW Protocol, Curve, DODO V2, Kyber
  Elastic, Trader Joe and WOOFi (#762). Booleans, arrays and structs keep
  their types. The 25 Uniswap tables keep their schemas and decoder versions.
  Use the existing protocols root. [Expand its policies and table
  lists](../derived-tables.md#the-protocols-job) before the first run.

## Fixes

## Performance

## Internal
