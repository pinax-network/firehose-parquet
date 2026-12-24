# Agent Guidance

Start with `docs/repo-navigation.md` for the current workspace map, architecture/data-flow mental model, task routing, and command/CI anchors. `docs/development.md` has the build and test commands.

For EVM DEX deployments, Protocols events, swaps or pools, use [add-fireparq-dex](.agents/skills/add-fireparq-dex/SKILL.md). Check `pinax-network/substreams-abis` first and keep fireparq's native event engine aligned with the pinned bindings.

## Operating Notes

- Prefer updating tool-agnostic docs in `docs/` when capturing durable repository knowledge.
- Keep documentation aligned with actual workspace paths and manifests.
- The repository is Rust-only: add no Python, and nothing may link DataFusion (CI checks both).
- The workspace has six crates (`docs/repo-navigation.md`, "Workspace Layout"); `reference/` is `fireparq hypercore-reference`, whose `hl_*` tables live in their own root, never a fireparq dataset root (`docs/hypercore-reference.md`), and `derive/` is `fireparq derive`, whose derived tables (`erc20_transfers`, `native_transfers`) live in a root of their own too, never the lake's (`docs/derived-tables.md`).
- Regenerate, never hand-edit, `docs/schemas/*.md` (`cargo run -p blocks --example dump_schemas`) and `firehose-parquet/src/networks_generated.rs` (`docs/network-registry-integration.md`).
- Treat `target/`, Cargo `OUT_DIR` protobuf outputs, and `output/` as generated/runtime artifacts, not source.

## Repository skills

- [Prepare a Fireparq release](.agents/skills/release-fireparq/SKILL.md) for feature compatibility, CI, release artifacts and worker handoff. For EVM DEX changes, check `substreams-abis` first and verify [receipt parity](.agents/skills/release-fireparq/SKILL.md#dex-compatibility). For Solana, verify [Raw replay](.agents/skills/release-fireparq/SKILL.md#solana-raw-compatibility) against the upstream proto and Substreams SVM.
- [Tune Protocols backfills](.agents/skills/tune-protocols-backfill/SKILL.md) for date decoding, table commits, Delta retry safety and measured throughput.
