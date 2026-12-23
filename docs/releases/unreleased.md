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
  and `--include-failed-transactions`. Core and Protocols are proposed
  layouts derived from Raw. The export leaves CLI defaults and EVM jobs unchanged.

## Fixes

## Performance

## Internal
