# firehose-parquet: unreleased

Changes merged since [v2.7.0](v2.7.0.md). Fold this file into
`docs/releases/vX.Y.Z.md` when the next release is cut, then reset it to this
template.

Add one entry per change under the matching heading, with its issue and PR
(`#N` refs are fine). Say what changed for operators or data consumers, what
they must do (for example rebuild into a new output root), and link the record
in `docs/audit/` or elsewhere when there is one. Remove headings that stay
empty when the release is cut.

## Breaking changes

- **Rebuild Solana pilot roots with the two new Raw columns.** Even a pilot
  with ordered signatures needs a fresh output root before resuming ingestion
  or deriving new snapshots. `blocks.block_producer_time_nanos` retains the
  optional [producer timestamp](../chains/solana.md#producer-time).
  `rewards.reward_type_code` preserves the original signed [reward number](../chains/solana.md#reward-indices)
  even when the label is unknown. Codes 5 through 7 now have names. Rebuild
  from source to recover codes that earlier roots recorded as `UNKNOWN`.
  See [Fireparq #801](https://github.com/pinax-network/firehose-parquet/pull/801).

- **Solana Raw requires a rebuild into a fresh output root.** The writer
  appends ordered binary `extra_signatures` to `transactions` and
  `vote_transactions`, and nullable `version` and `transaction_config` to
  `messages`. Explicit versions or inline configurations keep otherwise
  vote-like transactions in ordinary output. Existing Solana roots cannot
  resume under this schema. Other families keep their existing schemas.
  See [transaction replay](../chains/solana.md#transaction-replay).

## New features

- Export the [Solana v1 schemas](../chains/solana.md#dataset-tiers) with
  `cargo run --locked -p blocks --example dump_schemas -- --solana-v1-json`.
  The profile selects seven finalized Raw tables with `--without-votes`
  and `--include-failed-transactions`. Run `fireparq derive solana core` or
  `fireparq derive solana protocols` to write a new local Delta snapshot from
  those tables. CLI defaults and EVM jobs are unchanged.

## Fixes

## Performance

## Internal
