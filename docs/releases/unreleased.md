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

- `fireparq derive core` adds [ERC-20 and native balance observations](../derived-tables.md#core-balance-observations)
  from final Extended blocks (#745). Enable them with `--balances-endpoint`.
  Existing transfer jobs keep their defaults. The two new tables reuse the
  core root and require expanded access policies.

- `fireparq derive daily` adds [daily balance intervals](../derived-tables.md#daily-balance-intervals)
  to the same Core root (#770). Allow access to the unpartitioned
  `erc20_balances_daily` and `native_balances_daily` directories, include
  them in catalog and maintenance inventories, and schedule the job after
  per-block balances. Each table reports its own completed UTC date range.

- `fireparq derive protocols` adds 55 [event tables](../schemas/evm-protocols.md)
  for Aerodrome, Balancer V3, Bancor, CoW Protocol, Curve, DODO V2, Kyber
  Elastic, Trader Joe and WOOFi (#762). Booleans, arrays and structs keep
  their types. The 25 Uniswap tables keep their schemas and decoder versions.
  Use the existing protocols root. [Expand its policies and table
  lists](../derived-tables.md#the-protocols-job) before the first run.

## Fixes

## Performance

## Internal
