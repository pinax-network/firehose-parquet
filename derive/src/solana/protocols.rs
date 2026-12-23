//! Native dex-swaps and dex-pools projections and their accepted tables.
//! The legacy swap protobuf alone lacks the positions and commitment evidence.

use super::{optional, required, Table};
use crate::tables::{ColumnType::*, Tier};

pub(super) fn tables() -> [Table; 5] {
    [
        swap_candidates(),
        pool_creations(),
        pool_assets(),
        pools(),
        swaps(),
    ]
}

// Derived indexes reference Raw rows so that every key component is non-null.
// The SVM positions below remain available for invocation ordering.
const SWAP_KEY: &[&str] = &[
    "block_id",
    "transaction_index",
    "evidence_kind",
    "evidence_index",
    "event_index",
];
const CREATION_KEY: &[&str] = &[
    "block_id",
    "transaction_index",
    "raw_instruction_index",
    "pool",
];

fn venue() -> Vec<super::Column> {
    let mut columns = super::transaction();
    columns.extend([
        required("protocol", String, "Derived.protocol", "Canonical venue name shared by both projectors. Map enum names explicitly because their numbers differ."),
        optional("version", String, "Derived.version", "DEX version when established by the adapter and deployment. Leave unknown versions null."),
        required("program_id", String, "SVM.program_id", "Program address in base58."),
        required("fee_payer", String, "Derived.fee_payer", "First static account key in the signed message."),
    ]);
    columns
}

fn creation_identity() -> Vec<super::Column> {
    let mut columns = venue();
    columns.extend([
        required(
            "pool",
            String,
            "SVM.Pool.address",
            "Pool, market or bonding curve address.",
        ),
        required(
            "raw_instruction_index",
            Long,
            "instructions.instruction_index",
            "Raw initializer row in the creation transaction.",
        ),
        required(
            "instruction_index",
            Long,
            "Derived.outer_instruction",
            "Top-level instruction containing the initializer.",
        ),
        optional(
            "inner_instruction_index",
            Long,
            "instructions.inner_instruction_index",
            "Initializer index within its outer instruction, null for a top-level call.",
        ),
    ]);
    columns
}

fn creation_columns() -> Vec<super::Column> {
    let mut columns = creation_identity();
    columns.extend([
        required("assets", NonNullStrings, "SVM.Pool.tokens", "All mint addresses in creation order, with no nulls or duplicates."),
        required("evidence_kind", String, "SVM.Creation.evidence", "One of initialization, instruction or log."),
        optional("evidence_instruction_index", Long, "SVM.Creation.evidence", "Outer index of a supporting event instruction."),
        optional("evidence_inner_instruction_index", Long, "SVM.Creation.evidence", "Inner event index within that outer instruction."),
        optional("log_index", Long, "SVM.Creation.evidence", "Original transaction log offset for log evidence only."),
        optional("initiator", String, "SVM.Creation.initiator", "Signer in the venue's top-level creation role. May differ from fee payer and economic owner. Null for inner calls or unproven roles."),
    ]);
    columns
}

fn pool_creations() -> Table {
    Table {
        name: "pool_creations",
        tier: Tier::Protocols,
        grain: "One creation observation per pool returned by the native block projection.",
        key: CREATION_KEY,
        rules: &[
            "Require a committed initializer and successful ancestors from dex-pools. Typed instruction candidates alone cannot establish creation.",
            "Reject zero addresses, a pool equal to its program and any mint equal to the pool.",
            "Initialization needs no extra evidence position. Instruction evidence identifies a separate event call. Log evidence uses only log_index.",
            "Keep observations across blocks by protocol, including later claims, so the registry can detect conflicts.",
        ],
        columns: creation_columns(),
    }
}

fn pool_assets() -> Table {
    let mut columns = creation_identity();
    columns.extend([
        required(
            "asset_index",
            Long,
            "Derived.asset_index",
            "Zero-based position in the creation's assets array.",
        ),
        required(
            "mint",
            String,
            "SVM.Token.mint",
            "Mint address at asset_index.",
        ),
        required(
            "is_native",
            Boolean,
            "SVM.Token.is_native",
            "Distinguishes native SOL from wrapped SOL with the same identifier.",
        ),
        optional(
            "vault",
            String,
            "SVM.Token.vault",
            "Custody token account when proven.",
        ),
        optional(
            "token_program",
            String,
            "SVM.Token.token_program",
            "SPL Token or Token-2022 program when known.",
        ),
        optional(
            "decimals",
            Long,
            "SVM.Token.decimals",
            "Decimal places when established at creation.",
        ),
    ]);
    Table {
        name: "pool_assets",
        tier: Tier::Protocols,
        grain: "One ordered asset of a specific pool creation.",
        key: &["block_id", "transaction_index", "raw_instruction_index", "pool", "asset_index"],
        rules: &[
            "Require 2 to 32 contiguous positions. Reconstruct exactly the parent assets in order and reject duplicate or zero vault addresses.",
            "Native SOL uses the normalized SOL mint and nine decimals with no vault or token program. Preserve unknown SPL metadata as null.",
        ],
        columns,
    }
}

fn pools() -> Table {
    let mut columns = creation_columns();
    columns.extend([
        optional(
            "created_at",
            Timestamp,
            "transactions.timestamp",
            "UTC time of the accepted creation when available.",
        ),
        required(
            "creation_tx_hash",
            String,
            "transactions.signature",
            "First signature of the accepted creation transaction.",
        ),
    ]);
    Table {
        name: "pools",
        tier: Tier::Protocols,
        grain: "One accepted identity per pool address within this network's covered history.",
        key: &["pool"],
        rules: &[
            "Select the earliest verified creation by slot, original transaction index, outer instruction and inner position. Require a reviewed protocol and program pair.",
            "Quarantine conflicting protocols, programs or ordered token details at one address. Never replace the first identity with a later claim.",
            "Join pool_assets on the creation key. Incomplete history cannot prove continuous validity.",
        ],
        columns,
    }
}

fn execution_evidence(accepted: bool) -> Vec<super::Column> {
    // Only the candidate table can include an event with no proved call.
    let proven = if accepted { required } else { optional };
    let mut columns = venue();
    columns.extend([
        required("evidence_kind", String, "SVM.ProjectedSwap.provenance", "Either instruction or log."),
        required("evidence_index", Long, "Derived.evidence_index", "Raw instruction row index for an event call or original transaction log index for a log."),
        required("event_index", Long, "SVM.ProjectedSwap.provenance", "Zero-based event offset within this evidence item."),
        optional("evidence_instruction_index", Long, "SVM.ProjectedSwap.provenance", "Outer index of the event instruction, null for logs."),
        optional("evidence_inner_instruction_index", Long, "SVM.ProjectedSwap.provenance", "Inner index of the event instruction, if nested."),
        optional("log_index", Long, "SVM.ProjectedSwap.provenance", "Original log offset, null for instruction evidence."),
        proven("invocation_instruction_index", Long, "SVM.ProjectedSwap.invocation", "Outer index of the proven evidence writer."),
        optional("invocation_inner_instruction_index", Long, "SVM.ProjectedSwap.invocation", "Inner index of that writer, if nested."),
        required("invocation_outcome", String, "SVM.ProjectedSwap.invocation_outcome", "Succeeded, Failed or Unknown for the writer and its ancestors."),
        proven("context_instruction_index", Long, "SVM.ProjectedSwap.verified_context", "Outer index of the call proven to reproduce this trade."),
        optional("context_inner_instruction_index", Long, "SVM.ProjectedSwap.verified_context", "Inner index of the proven trade, if nested."),
        optional("route_instruction_index", Long, "SVM.ProjectedSwap.aggregator_route", "Outermost enclosing aggregator's outer index. Membership is unknown without a proven writer."),
        optional("route_inner_instruction_index", Long, "SVM.ProjectedSwap.aggregator_route", "Inner index of that aggregator, if nested."),
        proven("execution_ordinal", Long, "SVM.ProjectedSwap.execution_ordinal", "Evidence order in the proved trace. Decoder changes can renumber rows."),
        optional("user", String, "SVM.Swap.user", "Adapter-reported user when present. Attribution varies by venue."),
        required("input_amount", Decimal20, "SVM.Swap.input_amount", "Raw input in token base units under the venue's fee convention."),
        required("output_amount", Decimal20, "SVM.Swap.output_amount", "Raw output in token base units under the venue's fee convention."),
    ]);
    columns
}

fn swap_candidates() -> Table {
    let mut columns = execution_evidence(false);
    columns.extend([
        required(
            "kind",
            String,
            "SVM.ProjectedSwap.kind",
            "PoolExecution or AggregatorSummary.",
        ),
        required(
            "stack_height",
            Long,
            "SVM.Swap.stack_height",
            "Adapter-reported stack height.",
        ),
        required(
            "amm",
            String,
            "SVM.Swap.amm",
            "AMM identifier reported separately from the pool.",
        ),
        optional(
            "pool",
            String,
            "SVM.Swap.amm_pool",
            "Reported pool address, null when absent.",
        ),
        required(
            "input_mint",
            String,
            "SVM.Swap.input_mint",
            "Reported input mint.",
        ),
        required(
            "output_mint",
            String,
            "SVM.Swap.output_mint",
            "Reported output mint.",
        ),
        required(
            "verified_execution_context",
            Boolean,
            "Derived.verified_context",
            "True exactly when context_instruction_index is present.",
        ),
        optional(
            "exclusion_reason",
            String,
            "Derived.exclusion_reason",
            "First failed admission check for this coverage run, null for accepted legs.",
        ),
    ]);
    Table {
        name: "swap_candidates",
        tier: Tier::Protocols,
        grain: "One native decoded event, including unverified legs and aggregator summaries.",
        key: SWAP_KEY,
        rules: &[
            "Retain each adapter's rows by protocol. Reject duplicate evidence across adapters even when the attributed venue differs.",
            "Resolve event calls by matching the outer and nullable inner position to Raw. A log offset never supplies an instruction position.",
            "Classify exclusions in order as route_or_other, unverified_context, invalid_amount, missing_pool, conflicting_creation, no_creation_in_range, wrong_protocol, wrong_program, fork_mismatch, signature_mismatch, creation_not_proven_earlier or asset_mismatch.",
        ],
        columns,
    }
}

fn swaps() -> Table {
    let mut columns = execution_evidence(true);
    columns.extend([
        required(
            "execution_type",
            String,
            "Derived.execution_type",
            "Always pool for accepted Solana venue legs.",
        ),
        required(
            "pool",
            String,
            "SVM.Swap.amm_pool",
            "Pool address matched to the accepted registry.",
        ),
        required(
            "input_token",
            String,
            "SVM.Swap.input_mint",
            "Mint sent into the venue.",
        ),
        required(
            "output_token",
            String,
            "SVM.Swap.output_mint",
            "Mint sent out of the venue.",
        ),
        required(
            "input_is_native",
            Boolean,
            "Derived.input_is_native",
            "Native SOL status from the input asset of the matched creation.",
        ),
        required(
            "output_is_native",
            Boolean,
            "Derived.output_is_native",
            "Native SOL status from the output asset of the matched creation.",
        ),
        required(
            "creation_slot",
            Long,
            "Derived.creation_slot",
            "Slot of the qualifying pool creation.",
        ),
        required(
            "creation_tx_hash",
            String,
            "Derived.creation_tx_hash",
            "First signature of the qualifying creation transaction.",
        ),
        optional(
            "input_decimals",
            Long,
            "Derived.input_decimals",
            "Decimal places of the input token at swap time. Zero is an observed value.",
        ),
        required(
            "input_decimals_source",
            String,
            "Derived.input_decimals_source",
            "Evidence for input_decimals or the reason it is null.",
        ),
        optional(
            "output_decimals",
            Long,
            "Derived.output_decimals",
            "Decimal places of the output token at swap time. Zero is an observed value.",
        ),
        required(
            "output_decimals_source",
            String,
            "Derived.output_decimals_source",
            "Evidence for output_decimals or the reason it is null.",
        ),
    ]);
    Table {
        name: "swaps",
        tier: Tier::Protocols,
        grain: "One accepted venue execution with a verified earlier pool creation.",
        key: SWAP_KEY,
        rules: &[
            "Require PoolExecution, a successful transaction, Succeeded invocation and verified context. Never add aggregator summaries to venue legs.",
            "Require two positive amounts and two distinct traded mints in the pool's assets. Match pool, protocol and program exactly.",
            "Creation must precede verified context by slot, original transaction index and outer instruction in that order. Inner positions alone cannot prove completion.",
            "On a shared slot require identical block IDs. On a shared transaction require identical signatures. Join pools across dates.",
            "The accepted keys must exactly match swap_candidates with a null exclusion_reason.",
            "Decimal sources are native_sol or wrapped_sol (nine places), pool_creation, or transaction_balance for matching pre/post mint and program observations. Earlier and later trades cannot supply a scale.",
            "Keep decimal places null for unavailable or conflict, including contradictory balances. Preserve the original integer amounts and never enrich creation metadata from later swaps.",
        ],
        columns,
    }
}
