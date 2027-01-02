---
name: add-fireparq-dex
description: Add or review an EVM DEX deployment, Protocols event table or swaps and pools adapter in firehose-parquet. Use for ABI reuse, receipt parity and decoded backfill readiness.
---

# Add DEX coverage to fireparq

Start with [substreams-abis](https://github.com/pinax-network/substreams-abis)
and the [DEX workflow](../../../docs/development.md#adding-dex-coverage).
Check creation and execution events independently. For example, PancakeSwap
V3 reuses the V3 creation table but needs its own swap layout.

- Compare the ABI and generated reader with receipt topics and data, including
  indexed positions. Reuse exact layouts even when a venue needs a new ID.
  For a missing or changed layout, add the ABI, generated reader and
  decoding tests upstream first. Test downstream in parallel. Before merge,
  pin a reviewed upstream release tag or immutable commit. Avoid floating
  branch references.
- Keep the native fireparq decoder. Check `derive/src/tables/protocols/` for
  existing tables. Route deployment selection, pool identity and direction
  to `derive/src/swaps/`. Reconstruct pools from decoded history using the
  [coverage rules](../../../docs/swaps.md#coverage-rules).
- Compare the same receipts with Substreams EVM DEX. Report the pinned
  revisions, deployment evidence, accepted and excluded examples, unresolved
  gaps and any new tables needed before a decoded backfill. For a changed
  manifest follow [Adding a protocol](../../../docs/swaps.md#adding-a-protocol).
  This workflow does not authorize publishing or running a backfill.
