---
name: release-fireparq
description: Prepare or verify a Fireparq feature release, check decoder compatibility and identify the exact worker image and CLI capabilities for deployment.
---

# Prepare a Fireparq release

Check the target image's `--version` and relevant subcommand's `--help`
before proposing a release. If the pinned build already supports the
setting, a worker configuration change can suffice. Keep the binary
version, table decoder versions and deployment manifest revision distinct.

## Solana Raw compatibility

- Check [transaction replay](../../../docs/chains/solana.md#transaction-replay)
  against the upstream Solana Firehose proto and the Substreams SVM adapter.
  Compare the same capture before and after a Delta round trip. Check ordered
  signature bytes, explicit v0 versus an absent version, and empty versus absent
  configuration. Report unsupported messages separately from decoder mismatches.
- Run `cargo test --locked -p blocks --lib solana`. Schema changes require a
  fresh output root. Never fill missing historical evidence with defaults.

## DEX compatibility

- For EVM, check creation and execution layouts separately in [substreams-abis](https://github.com/pinax-network/substreams-abis).
  Add missing bindings and tests upstream first. [Substreams EVM DEX](https://github.com/pinax-network/substreams-evm-dex)
  consumes the generated readers. Cite the reviewed revisions and check
  Fireparq's native [event registry](../../../derive/src/tables/protocols/mod.rs)
  against the same real receipts, including indexed positions and signed amounts.
- Follow [the event procedure](../../../docs/development.md#adding-an-events-table)
  for a new signature. For creation-based pools verify the first trusted
  creation precedes the trade and later claims cannot replace its ordered
  assets. [Direct deployments](../../../docs/swaps.md#deployments-approved-directly)
  can use first-swap evidence. Routes and orders have no registry. Compare direction,
  both raw amounts and execution keys. Check exclusions and route duplication
  with `cargo test --locked -p blocks --test derive_swaps`.
- Expand policies before writing new tables. Preserve compatible histories.
  [Decoder changes](../../../docs/derived-tables.md#decoder-versions) can prevent
  a downgrade. A [new deployment policy](../../../docs/swaps.md#adding-a-protocol)
  requires rebuilding registries, `pools` and `swaps` together. Verify sealed
  inputs and the first closed day before writing. Swaps only extend forward.

## Release and handoff

1. Sync the workspace version and `Cargo.lock` without unrelated dependency
   churn. Fold [unreleased entries](../../../docs/releases/unreleased.md)
   into versioned notes, reset the template and update README, install
   instructions and pinned examples. For new options check `.env.example`,
   CLI help, precedence, defaults and unsupported jobs.
2. Follow [development checks](../../../docs/development.md#build-and-test)
   and [CI](../../../.github/workflows/ci.yml). Verify review status and
   the tested tree against the merged revision before tagging.
3. For authorized publication, verify `vX.Y.Z` resolves to that revision.
   A tag push runs [Docker](../../../.github/workflows/docker-publish.yml).
   Publishing the GitHub release runs the [archive builds](../../../.github/workflows/release.yml).
   Manual builds alone publish neither. Verify all four Linux/macOS archives
   and their provenance attestations, plus the GHCR image revision.
4. Record the immutable OCI index digest and target platform digest separately.
   Verify the pulled image's version and feature help without dataset mounts
   or credentials. Hand off the digest and compatibility limits to
   [Datasets](https://github.com/pinax-network/k8s-s3-datasets).
   Publishing a release grants no permission to deploy, reset or switch readers.
