//! Solana Core contracts for transfer candidates and observed account balances.

use super::{optional, required, Column, Table};
use crate::tables::{ColumnType::*, Tier};

pub(super) fn tables() -> [Table; 4] {
    [
        native_transfers(),
        spl_transfers(),
        native_balances(),
        spl_balances(),
    ]
}

const TRANSFER_KEY: &[&str] = &["block_id", "transaction_index", "raw_instruction_index"];
const TRANSFER_STATUS: &str = "Only successful non-vote transactions supply candidates. Count a transfer only when `transfer_success` is true. A successful transaction can contain a failed inner call.";
const TRANSFER_ORDER: &str = "Within a transaction, order by `instruction_index` then `inner_instruction_index` with nulls first. Raw numbers all outer instructions before all inner calls.";
const BALANCE_SCOPE: &str = "Keep observations from failed transactions when Raw includes them. Failed transactions can still pay fees. Simple votes lack message rows, so their accounts cannot be resolved here.";
const ACCOUNT_KEYS: &str = "Resolve each zero-based account index against message keys followed by loaded writable and then loaded read-only addresses. Reject out-of-range indices.";
const BALANCE_AMOUNTS: &str = "Keep observed zeros and unchanged amounts. A missing side is null. These observations do not establish a continuous balance history.";

fn transfer() -> Vec<Column> {
    let mut columns = super::transaction();
    columns.extend([
        required("raw_instruction_index", Long, "instructions.instruction_index", "Unique instruction row within the Raw transaction."),
        required("instruction_index", Long, "Derived.outer_instruction", "Top-level instruction index. For an inner call use the Raw parent instruction index."),
        optional("inner_instruction_index", Long, "instructions.inner_instruction_index", "Position within the top-level instruction's inner calls. Null for a top-level instruction."),
        optional("stack_height", Long, "instructions.stack_height", "Recorded inner call depth, when available."),
        required("program_id", String, "Derived.program_id", "Program address resolved from the instruction's program index."),
        required("kind", String, "SVM.kind", "Decoded instruction variant."),
        optional("transfer_success", Boolean, "Derived.invocation", "True when the call and all ancestors succeeded, false for a proven failure and null for incomplete or ambiguous evidence."),
    ]);
    columns
}

fn native_transfers() -> Table {
    let mut columns = transfer();
    columns.extend([
        required(
            "source_account",
            String,
            "SVM.source",
            "Funding account or nonce account for a withdrawal.",
        ),
        required(
            "destination_account",
            String,
            "SVM.destination",
            "Receiving account, including a newly created account.",
        ),
        required(
            "amount",
            Decimal20,
            "SVM.lamports",
            "Lamports specified by the instruction.",
        ),
    ]);
    Table {
        name: "native_transfers",
        tier: Tier::Core,
        grain: "One row per supported System Program instruction with a positive lamport amount.",
        key: TRANSFER_KEY,
        rules: &[
            TRANSFER_STATUS,
            TRANSFER_ORDER,
            "The native System Program projection supplies observed instructions. Use common::invocation::prove separately to establish the outcome.",
            "Include Transfer, TransferWithSeed, CreateAccount, CreateAccountWithSeed and WithdrawNonceAccount. The SVM decoder reports CreateAccountAllowPrefund as CreateAccount.",
            "Keep self transfers. Exclude fees, rewards, stake instructions and balance changes without a supported instruction.",
        ],
        columns,
    }
}

fn spl_transfers() -> Table {
    let mut columns = transfer();
    columns.extend([
        required("source_account", String, "SVM.source", "Sending token account."),
        required("destination_account", String, "SVM.destination", "Receiving token account."),
        required("authority", String, "SVM.authority", "Instruction authority, which can be a delegate or multisig."),
        required("amount", Decimal20, "SVM.amount", "Requested amount in base units before any Token-2022 transfer fee."),
        optional("mint", String, "SVM.mint", "Mint supplied by TransferChecked. Null for unchecked Transfer."),
        optional("decimals", Long, "SVM.decimals", "Decimals supplied by TransferChecked. Null for unchecked Transfer."),
        optional("source_mint", String, "SVM.source.mint", "Mint resolved for the sending account."),
        optional("source_owner", String, "SVM.source.owner", "Owner of the sending account at this instruction."),
        optional("source_ata", Boolean, "Derived.source_ata", "Whether the sending account is the associated token address for its owner, token program and mint."),
        optional("source_basis", String, "SVM.source.basis", "Evidence for the sending account identity."),
        optional("destination_mint", String, "SVM.destination.mint", "Mint resolved for the receiving account."),
        optional("destination_owner", String, "SVM.destination.owner", "Owner of the receiving account at this instruction."),
        optional("destination_ata", Boolean, "Derived.destination_ata", "Whether the receiving account is the associated token address for its owner, token program and mint."),
        optional("destination_basis", String, "SVM.destination.basis", "Evidence for the receiving account identity."),
    ]);
    Table {
        name: "spl_transfers",
        tier: Tier::Core,
        grain: "One row per Transfer or TransferChecked instruction from SPL Token or Token-2022.",
        key: TRANSFER_KEY,
        rules: &[
            TRANSFER_STATUS,
            TRANSFER_ORDER,
            "Pass outcomes from common::invocation::prove to spl_transfers::project_with_accounts. Preserve unknown calls with null transfer_success.",
            "Include inner calls, zero amounts and self transfers. Exclude mint, burn and extension-specific instruction variants.",
            "Resolve each side independently at the instruction using compatible token balances (`snapshot`) or a proven account initialization (`initialize_account`) within the same transaction. Respect closure and reuse.",
            "Leave the side's mint, owner, associated address flag and basis null for an unproven identity. Withhold both identities on conflicting mints or unconfirmed execution. Never substitute the fee payer, authority or a later owner.",
        ],
        columns,
    }
}

fn native_balances() -> Table {
    let mut columns = super::transaction();
    columns.extend([
        required(
            "account_index",
            Long,
            "Derived.balance_position",
            "Position in the transaction's pre or post balance array.",
        ),
        required(
            "account",
            String,
            "Derived.account_key",
            "Account address at this position.",
        ),
        optional(
            "pre_amount",
            Decimal20,
            "Derived.pre_lamports",
            "Lamports observed before the transaction.",
        ),
        optional(
            "post_amount",
            Decimal20,
            "Derived.post_lamports",
            "Lamports observed after the transaction.",
        ),
    ]);
    Table {
        name: "native_balances",
        tier: Tier::Core,
        grain: "One row per account index observed in a transaction's native balance arrays.",
        key: &["block_id", "transaction_index", "account_index"],
        rules: &[
            BALANCE_SCOPE,
            ACCOUNT_KEYS,
            "Pair transactions.pre_balances and transactions.post_balances by array position. Omit indices absent from both.",
            BALANCE_AMOUNTS,
        ],
        columns,
    }
}

fn spl_balances() -> Table {
    let mut columns = super::transaction();
    columns.extend([
        required(
            "account_index",
            Long,
            "token_balances.account_index",
            "Position of the token account in the resolved account list.",
        ),
        required(
            "account",
            String,
            "Derived.account_key",
            "Token account address at this position.",
        ),
        required(
            "mint",
            String,
            "token_balances.mint",
            "Token mint recorded in this observation.",
        ),
        optional(
            "pre_owner",
            String,
            "Derived.pre_owner",
            "Recorded token account owner before the transaction.",
        ),
        optional(
            "post_owner",
            String,
            "Derived.post_owner",
            "Recorded token account owner after the transaction.",
        ),
        optional(
            "pre_program_id",
            String,
            "Derived.pre_program_id",
            "Token program recorded before the transaction.",
        ),
        optional(
            "post_program_id",
            String,
            "Derived.post_program_id",
            "Token program recorded after the transaction.",
        ),
        optional(
            "pre_amount",
            Decimal20,
            "Derived.pre_token_amount",
            "Base units observed before the transaction.",
        ),
        optional(
            "post_amount",
            Decimal20,
            "Derived.post_token_amount",
            "Base units observed after the transaction.",
        ),
        optional(
            "pre_decimals",
            Long,
            "Derived.pre_decimals",
            "Decimals recorded with the pre-transaction amount.",
        ),
        optional(
            "post_decimals",
            Long,
            "Derived.post_decimals",
            "Decimals recorded with the post-transaction amount.",
        ),
    ]);
    Table {
        name: "spl_balances",
        tier: Tier::Core,
        grain: "One row per transaction, token account index and observed mint.",
        key: &["block_id", "transaction_index", "account_index", "mint"],
        rules: &[
            BALANCE_SCOPE,
            ACCOUNT_KEYS,
            "Pair token_balances rows by account index and mint within the transaction. The balance index restarts on each side. Reject duplicate observations for the same key and side.",
            "Preserve separate rows if an account changes mint. Keep each side's owner and program independently, treating empty identifiers as unknown.",
            "Parse the raw amount as an unsigned 64-bit integer. Reject malformed or overflowing values. An empty amount leaves both amount and decimals null. Never use the floating-point UI amount.",
            BALANCE_AMOUNTS,
        ],
        columns,
    }
}
