//! The Markdown schema reference in `docs/schemas/`, rendered from the
//! production mappers (`ChainKind::create_mapper`) so that it cannot drift from
//! the code.
//!
//! Regenerate it with `cargo run -p blocks --example dump_schemas`. The
//! `committed_schema_docs_match_the_code` test fails when the committed files
//! differ from what this module renders.
//!
//! Tables and columns come from an empty flush of each mapper. The column types
//! are the Delta types of the data files, mapped from the mapper's Arrow types
//! at the flush boundary with each chain's `ChainProfile::delta_types()`
//! (#643, `firehose_parquet::delta::types`); each file ends with that chain's
//! mapping. Descriptions are the code comments beside the fields in
//! `blocks/src/<chain>/schema.rs` (and the canonical fields in
//! `firehose_parquet::traits`), copied into the tables below: update both
//! together.
//!
//! The tables `fireparq derive` writes are rendered from their specifications
//! (`fireparq_derive::tables`) and the daily balance writer's schema
//! (`fireparq_derive::daily`).
//! Generation fails when a specification reads a source column the mapper
//! does not write in that Delta type and nullability.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Context, Result};
use arrow::datatypes::{DataType, Field, SchemaRef};
use firehose_parquet::delta::types::{Conversion, DecimalColumn, PARTITION_COLUMN};
use firehose_parquet::encode::EncodeBytes;
use firehose_parquet::ingest::EvmOptInGroup;
use firehose_parquet::traits::timestamp_millis_utc_type;
use fireparq_derive::daily;
use fireparq_derive::tables::{Family, TableSpec, Tier, PARTITION};

use crate::chain::{ChainKind, MapperOptions, OptInTables};

/// The command that rewrites `docs/schemas/`.
pub const REGENERATE_COMMAND: &str = "cargo run -p blocks --example dump_schemas";

/// The canonical identity columns every table starts with.
const CANONICAL_COLUMNS: [&str; 7] = [
    "block_num",
    "block_id",
    "parent_num",
    "parent_id",
    "lib_num",
    "timestamp",
    "date",
];

const FORK_STEP: &str = firehose_parquet::traits::FORK_STEP_COLUMN;
const STREAM_ORDINAL: &str = firehose_parquet::traits::STREAM_ORDINAL_COLUMN;

/// Columns that exist only on non-final streams, in their file order.
const NON_FINAL_COLUMNS: [&str; 2] = [FORK_STEP, STREAM_ORDINAL];

/// One rendered file of `docs/schemas/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDoc {
    pub file_name: String,
    pub contents: String,
}

/// `docs/schemas/` in this workspace.
pub fn docs_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the blocks crate is inside the workspace")
        .join("docs/schemas")
}

/// Render `README.md`, one file per family and version, and one per tier of derived
/// tables.
pub fn render_all() -> Result<Vec<SchemaDoc>> {
    let references = all_references()?;
    check_descriptions(&references)?;
    let derived = derived_references()?;
    for reference in &derived {
        check_derived_sources(reference)?;
    }

    let mut docs = vec![SchemaDoc {
        file_name: "README.md".to_string(),
        contents: render_index(&references, &derived),
    }];
    docs.extend(references.iter().map(|reference| SchemaDoc {
        file_name: reference.file_name(),
        contents: render_chain(reference),
    }));
    docs.extend(derived.iter().map(|reference| SchemaDoc {
        file_name: reference.file_name(),
        contents: render_derived(reference),
    }));
    Ok(docs)
}

/// Render every file into `dir`, returning the paths written.
pub fn write_all(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    render_all()?
        .into_iter()
        .map(|doc| {
            let path = dir.join(&doc.file_name);
            std::fs::write(&path, doc.contents)
                .with_context(|| format!("write {}", path.display()))?;
            Ok(path)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Descriptions harvested from the code comments beside each field
// ---------------------------------------------------------------------------

fn chain_title(kind: ChainKind) -> &'static str {
    match kind {
        ChainKind::Evm => "EVM",
        ChainKind::Bitcoin => "Bitcoin",
        ChainKind::Solana => "Solana",
        ChainKind::Near => "NEAR",
        ChainKind::Antelope => "Antelope",
        ChainKind::Cosmos => "Cosmos",
        ChainKind::Beacon => "Beacon",
        ChainKind::Sec => "SEC EDGAR",
        ChainKind::Hypercore => "HyperCore",
    }
}

/// Chain-wide notes, from the section comments of each `schema.rs`.
fn chain_notes(kind: ChainKind) -> &'static [&'static str] {
    match kind {
        ChainKind::Evm => &[
            "Extended tables are populated only from blocks at the EXTENDED detail level; \
             the `system_*` tables hold block-level events without `tx_hash`.",
        ],
        ChainKind::Bitcoin => &[
            "`outputs.value_sats` is a checked `long`, not a `decimal(20,0)`: consensus caps \
             it at 2.1·10^15 satoshis (`MAX_MONEY`).",
        ],
        ChainKind::Sec => &[
            "`block_id` and `parent_id` are decimal 10-minute window numbers (`\"2984687\"`, \
             `block_num = unix_seconds / 600`), written verbatim, not hashes. A feed day has 144 \
             windows, empty ones included: every window has a `blocks` row.",
            "Amounts are typed decimals in five `decimal(38,s)` scale families (M2 = 2, Q6 = 6, \
             N10 = 10, R12 = 12, S16 = 16), dates are `date`, and XSD integers are `integer` or \
             `long`. Every source value that a typed column does not reproduce exactly \
             (unparseable, sentinel, out of range, rounded, dropped time zone, overflow) has one \
             `parse_issues` row with the verbatim text, and its row has `has_parse_issues`.",
            "Rows are keyed `(block_num, filing_index[, child positions])`. `accession_number` is \
             not unique, because EDGAR re-disseminates filings: use the `sec_filings_first` view.",
            "13F `value` is raw (thousands before 2023-01-03, dollars after, with filer \
             exceptions): use the `sec_13f_holdings_usd` view.",
        ],
        ChainKind::Hypercore => &[
            "`block_id` and `parent_id` hold the decimal block number as text (ASCII bytes \
             under `binary`). HyperCore has no block hash.",
            "Amounts are `decimal(38,10)`, the exact values of HyperLiquid's decimal strings. \
             In DuckDB a product of two is `DECIMAL(38,20)`; cast to `DOUBLE` or \
             `DECIMAL(38,10)` (which rounds to 10 places) before a third multiplication.",
            "All-zero hashes and the zero address are stored as delivered: they mark system \
             and time-triggered items. Exclude zero hashes before joining on `hash`.",
            "The raw record is `blocks`, `fills` without its three derived columns, the five \
             event tables (`transfers`, `bridge_transfers`, `vault_events`, \
             `staking_events`, `other_events`; every event in exactly one), \
             `funding_deltas` and `validator_rewards`. `outcome_fills`, `liquidations`, \
             `funding_rates` and `fills.market_type`, `fills.dex` and `fills.counterparty` \
             are derived from the same block by fact-only rules (R-D1 to R-D6 in the chain \
             notes).",
            "Every table's schema carries the metadata `fireparq.hypercore.derivation = \
             \"1\"`, the version of those rules. It is part of each table's declared \
             digest, so a root refuses to resume under other rules; compacted files do not \
             carry it, so do not read it from files.",
            "`extra_json` is NULL in every row written by this schema version; it is reserved \
             for fields upstream adds later.",
            "Pairing, liquidation, funding, staking, routing and evolution notes: \
             [HyperCore notes](../chains/hypercore.md).",
        ],
        ChainKind::Solana
        | ChainKind::Near
        | ChainKind::Antelope
        | ChainKind::Cosmos
        | ChainKind::Beacon => &[],
    }
}

const TABLE_DESCRIPTIONS: &[(ChainKind, &str, &str)] = &[
    (
        ChainKind::Evm,
        "uncles",
        "One header per included uncle. The canonical columns identify the containing block. The uncle has its own number, hash and timestamp.",
    ),
    (
        ChainKind::Evm,
        "call_logs",
        "Ordered log entries from each transaction frame, including reverted emissions. Read `logs` for canonical receipt events.",
    ),
    (
        ChainKind::Evm,
        "system_call_logs",
        "Ordered emissions from system frames. Join to `system_calls` by block identity and `system_call_index`.",
    ),
    (
        ChainKind::Evm,
        "keccak_preimages",
        "Keccak hash and input bytes recorded by the producer, ordered by transaction, call and hash.",
    ),
    (
        ChainKind::Evm,
        "system_keccak_preimages",
        "Keccak pairs in system calls, ordered by position in the block's system calls and hash. Join with system_calls on block identity and begin_ordinal.",
    ),
    (
        ChainKind::Evm,
        "system_calls",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_balance_changes",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_code_changes",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_storage_changes",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_nonce_changes",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_gas_changes",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Evm,
        "system_account_creations",
        "System table: block-level events without `tx_hash`.",
    ),
    (
        ChainKind::Solana,
        "token_balances",
        "Token balance snapshots (pre/post) per transaction.",
    ),
    (
        ChainKind::Solana,
        "account_lookups",
        "Address table lookups from versioned transactions.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "One row per action of an executed action receipt.",
    ),
    (
        ChainKind::Near,
        "execution_logs",
        "One row per log line of an executed receipt (`ExecutionOutcome.logs`). NEP-297 events \
         such as NEP-141 and NEP-171 are logs starting with `EVENT_JSON:`.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "One row per entry of the block's `state_changes` (#507). The pinned producer never \
         fills that list, so this table is empty on its output.",
    ),
    (
        ChainKind::Beacon,
        "withdrawals",
        "Capella+: `execution_payload.withdrawals`, one row per withdrawal.",
    ),
    (
        ChainKind::Beacon,
        "bls_to_execution_changes",
        "Deneb+ (the Firehose Capella body does not carry them): signed BLS-to-execution \
         withdrawal credential changes.",
    ),
    (
        ChainKind::Beacon,
        "deposit_requests",
        "Electra+: EIP-6110 deposit requests from `execution_requests.deposits`.",
    ),
    (
        ChainKind::Beacon,
        "withdrawal_requests",
        "Electra+: EIP-7002 withdrawal requests from `execution_requests.withdrawals`.",
    ),
    (
        ChainKind::Beacon,
        "consolidation_requests",
        "Electra+: EIP-7251 consolidation requests from `execution_requests.consolidations`.",
    ),
    (
        ChainKind::Hypercore,
        "blocks",
        "One row per Firehose block, including blocks with no fills and no events (about a \
         third of all blocks).",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "One row per fill: each participant's side of a match, in execution order, for every \
         market (perps, spot and HIP-4 outcomes). A normal trade is two adjacent rows, `BUY` \
         then `ASK`, sharing `transaction_id`, `hash`, `price` and `size`, with exactly one \
         `crossed` leg. `market_type`, `dex` and `counterparty` are derived from the block.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "Derived: one row per HIP-4 outcome fill (`fills.market_type = 'outcome'`, coin \
         `#<n>`), in fill order, copied from `fills` with the outcome and its side parsed from \
         `coin`. These fills stay in `fills` too: never add the two tables.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "Derived: one row per liquidated leg, a fill with a liquidation whose `user` is the \
         liquidated account, in fill order, copied from `fills` with its paired leg. The \
         ledger `liquidation` event is joined in the `liquidations_v` view, not stored.",
    ),
    (
        ChainKind::Hypercore,
        "transfers",
        "One row per ledger `send`, `spot_transfer`, `internal_transfer`, \
         `sub_account_transfer` and `account_class_transfer` event, with the columns of \
         `other_events` these types set. HyperEVM↔HyperCore moves are `send` and \
         `spot_transfer` rows with a `0x20…` or `0x2222…` system address.",
    ),
    (
        ChainKind::Hypercore,
        "bridge_transfers",
        "One row per ledger `deposit` and `withdraw` event: the Arbitrum USDC bridge, not HYPE \
         staking.",
    ),
    (
        ChainKind::Hypercore,
        "vault_events",
        "One row per ledger `vault_create`, `vault_deposit`, `vault_withdraw`, \
         `vault_distribution` and `vault_leader_commission` event.",
    ),
    (
        ChainKind::Hypercore,
        "staking_events",
        "One row per HYPE staking event: `c_deposit`, `c_withdrawal`, `delegation` and ledger \
         `c_staking_transfer`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "One row per event of every other type: funding and validator-reward headers (their \
         items are in `funding_deltas` and `validator_rewards`), gossip auctions, lending, \
         sub-accounts, the ledger `liquidation`, HIP-3 dex events, gas and genesis, and later \
         types that fit no other event table. The event's single `EventBody`, and for ledger \
         updates its `LedgerUpdateDelta`, are flattened into the row; columns its type does \
         not have are NULL. The five event tables hold every event exactly once, with the \
         columns, types and descriptions of this table; the HyperCore chain notes list the \
         table and the columns of each type.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "One row per `FundingDelta`: the hourly funding settlement per account and perp coin, \
         which also snapshots every open perp position in coins with a non-zero rate that \
         hour (zero-rate coin-hours appear to be omitted upstream). All rows of one hour \
         arrive in one block.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "Derived: one row per funding event and coin with at least one `funding_deltas` row, \
         in event order, then in the order each coin first appears: the hourly settled \
         funding rate, the open-interest census and the funding flows, summed exactly from \
         the event's deltas. HyperLiquid appears to omit coins whose rate is 0, so a \
         coin-hour without a row most likely had a rate of 0 (inferred, not confirmed), \
         while its open interest and positions are unknown, not zero.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "One row per `ValidatorReward`: the per-minute reward accrual of every validator.",
    ),
];

const NEAR_RECEIPT_STATUS: &str = "The parent receipt's own outcome, as `receipts.status` \
    (#550). A `Failure` receipt's actions did not take effect.";
const PARENT_TRANSACTION_OUTCOME: &str = "Parent transaction outcome (#550).";
const YOCTO_NEAR: &str = "yoctoNEAR, as a decimal string.";
const HYPERCORE_EXTRA_JSON: &str = crate::hypercore::schema::EXTRA_JSON_DESCRIPTION;

/// `(chain, table, column, description)`.
const COLUMN_DESCRIPTIONS: &[(ChainKind, &str, &str, &str)] = &[
    // EVM
    (
        ChainKind::Evm,
        "logs",
        "log_index",
        "Firehose transaction-relative `Log.index` (guaranteed at EXTENDED detail).",
    ),
    (
        ChainKind::Evm,
        "logs",
        "block_index",
        "Firehose receipt `Log.blockIndex`, corresponding to JSON-RPC `logIndex`.",
    ),
    // Solana
    (
        ChainKind::Solana,
        "rewards",
        "source",
        "`block` for block-level rewards, `transaction` for per-transaction rewards.",
    ),
    (
        ChainKind::Solana,
        "token_balances",
        "balance_type",
        "`pre` or `post`.",
    ),
    // Antelope
    (
        ChainKind::Antelope,
        "transactions",
        "transaction_success",
        "Whether the transaction's effects persisted (#550).",
    ),
    (
        ChainKind::Antelope,
        "actions",
        "transaction_status",
        PARENT_TRANSACTION_OUTCOME,
    ),
    (
        ChainKind::Antelope,
        "actions",
        "transaction_success",
        PARENT_TRANSACTION_OUTCOME,
    ),
    (
        ChainKind::Antelope,
        "db_ops",
        "transaction_status",
        PARENT_TRANSACTION_OUTCOME,
    ),
    (
        ChainKind::Antelope,
        "db_ops",
        "transaction_success",
        PARENT_TRANSACTION_OUTCOME,
    ),
    // NEAR
    (
        ChainKind::Near,
        "transactions",
        "transaction_index",
        "Position in the block: chunks in shard order, then each chunk's transactions in \
         order. Transactions dropped by the failed-transaction filter keep their index, so \
         the written values can have gaps.",
    ),
    (
        ChainKind::Near,
        "transactions",
        "status",
        "The transaction's own outcome: its inclusion and conversion into a receipt. \
         `SuccessReceiptId` does not mean the contract calls succeeded; the final outcome \
         follows `receipts.success_receipt_id` (#507).",
    ),
    (ChainKind::Near, "transactions", "tokens_burnt", YOCTO_NEAR),
    (
        ChainKind::Near,
        "transactions",
        "receipt_ids",
        "The outcome's `receipt_ids`.",
    ),
    (
        ChainKind::Near,
        "transactions",
        "converted_into_receipt_id",
        "The receipt the transaction was converted into: the first (and only) entry of \
         `receipt_ids`. Joins `receipts.receipt_id`.",
    ),
    (
        ChainKind::Near,
        "receipts",
        "receipt_index",
        "Position of the execution outcome in the block: shards in order, then each shard's \
         executed receipts in order.",
    ),
    (
        ChainKind::Near,
        "receipts",
        "tx_hash",
        "The originating transaction, when it is in the same block; null otherwise.",
    ),
    (
        ChainKind::Near,
        "receipts",
        "signer_id",
        "`ReceiptAction.signer_id`: the signer of the transaction that started the receipt \
         chain. Null for data receipts.",
    ),
    (ChainKind::Near, "receipts", "tokens_burnt", YOCTO_NEAR),
    (
        ChainKind::Near,
        "receipts",
        "receipt_ids",
        "Receipts created by this execution (the outcome's `receipt_ids`).",
    ),
    (
        ChainKind::Near,
        "receipts",
        "success_receipt_id",
        "For a `SuccessReceiptId` outcome, the receipt whose outcome becomes this receipt's \
         result; null otherwise (#507).",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "action_index",
        "Position of the action in the receipt's action list.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "method_name",
        "FunctionCall only.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "args",
        "FunctionCall only. Raw bytes (usually JSON) whatever the encoding.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "gas",
        "FunctionCall only: the gas attached to the call.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "deposit",
        "FunctionCall and Transfer only: yoctoNEAR, as a decimal string.",
    ),
    (
        ChainKind::Near,
        "receipt_actions",
        "receipt_status",
        NEAR_RECEIPT_STATUS,
    ),
    (
        ChainKind::Near,
        "execution_logs",
        "log_index",
        "Position of the log in the outcome's logs.",
    ),
    (
        ChainKind::Near,
        "execution_logs",
        "executor_id",
        "The account whose code emitted the log.",
    ),
    (
        ChainKind::Near,
        "execution_logs",
        "receipt_status",
        NEAR_RECEIPT_STATUS,
    ),
    (
        ChainKind::Near,
        "state_changes",
        "state_change_index",
        "Position in the block's `state_changes`, counting skipped entries.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "cause_tx_hash",
        "`TransactionProcessing` causes only.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "cause_receipt_hash",
        "Receipt causes: ActionReceiptProcessingStarted, ActionReceiptGasReward, \
         ReceiptProcessing and PostponedReceipt. Joins `receipts.receipt_id`.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "data_key",
        "`DataUpdate` and `DataDeletion`: the storage key.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "data_value",
        "`DataUpdate`: the stored value.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "amount",
        "`AccountUpdate`: yoctoNEAR balance, as a decimal string.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "locked",
        "`AccountUpdate`: yoctoNEAR balance, as a decimal string.",
    ),
    (
        ChainKind::Near,
        "state_changes",
        "storage_usage",
        "`AccountUpdate`: storage in bytes.",
    ),
    // Beacon
    (
        ChainKind::Beacon,
        "blocks",
        "graffiti",
        "Null only when the block has no body.",
    ),
    (
        ChainKind::Beacon,
        "attestations",
        "committee_bits",
        "EIP-7549 (Electra+): the committees the attestation aggregates. Null before \
         Electra, where `committee_index` identifies the committee.",
    ),
    // HyperCore
    (
        ChainKind::Hypercore,
        "blocks",
        "block_time_ns",
        "Consensus block time in nanoseconds since the Unix epoch (UTC). The only exact block \
         time: `timestamp` is this value truncated to milliseconds.",
    ),
    (
        ChainKind::Hypercore,
        "blocks",
        "fill_count",
        "Number of fills in the block, equal to this block's row count in `fills`.",
    ),
    (
        ChainKind::Hypercore,
        "blocks",
        "event_count",
        "Number of events in the block, equal to this block's row count over the five event \
         tables (`transfers`, `bridge_transfers`, `vault_events`, `staking_events`, \
         `other_events`).",
    ),
    (
        ChainKind::Hypercore,
        "blocks",
        "extra_json",
        HYPERCORE_EXTRA_JSON,
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "fill_index",
        "0-based position of the fill in the block (execution order). With `block_num`, the \
         only key that is always unique.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "user",
        "Account this fill belongs to; every match writes one row per participant. The zero \
         address is the counterparty of delisted-perp `SETTLEMENT` fills.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "coin",
        "Market symbol, verbatim: core perp `BTC`; HIP-3 perp `<dex>:<SYMBOL>`; spot \
         `@<index>` or `PURR/USDC`; HIP-4 outcome `#<10·outcome_id + side>`.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "price",
        "Execution price: quote or collateral per unit of base. Never negative; outcome \
         prices are between 0 and 1.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "size",
        "Filled quantity in base units, positive.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "side",
        "`BUY` (HyperLiquid `B`, the buyer; `BID` in the Pinax API) or `ASK` (HyperLiquid \
         `A`, the seller). In a normal match the `BUY` row comes first.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "fill_time",
        "HyperLiquid fill time (epoch milliseconds). Equal to `timestamp` in every block \
         observed; stored as delivered, not checked.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "start_position",
        "Position before this fill, in coin units. Perps: signed size, negative = short. Spot \
         and outcomes: base balance.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "direction",
        "HyperLiquid direction label with the `TRADING_DIRECTION_` prefix removed, e.g. \
         `OPEN_LONG`, `LONG_TO_SHORT`, `SETTLEMENT`. Market liquidations use the ordinary \
         open and close labels.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "closed_pnl",
        "Realized PnL on the closed part, in the collateral or quote token; `0.0` on opening \
         fills. Whether it is gross or net of fees is not documented.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "hash",
        "L1 transaction hash of the taker action, shared by both legs and by every fill of a \
         sweeping order; not unique. All zero bytes when there is no L1 transaction (TWAP \
         slices and their counterparty, daily dust conversion, some outcome fills): exclude \
         it before joining on `hash`.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "order_id",
        "This participant's order id (HyperLiquid `oid`). The two legs of a match have \
         different ids, except delisted-perp `SETTLEMENT`.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "crossed",
        "True when this leg crossed the spread: the taker. Exactly one leg of a normal match \
         is crossed; single outcome fills (split, merge, negate) are crossed.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "fee",
        "Total fee in `fee_token`, including `builder_fee` and, by observation, \
         `deployer_fee`. Negative = maker rebate.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "transaction_id",
        "HyperLiquid trade id `tid` (proto name kept), not a transaction id: a 50-bit hash of \
         the buyer and seller order ids, shared by both legs. 0 on daily dust-conversion \
         fills. Not globally unique; HyperLiquid identifies a trade by time, coin and tid.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "fee_token",
        "Token `fee` is paid in: `USDC`, a HIP-3 dex collateral (`USDT0`, `USDH`, `USDE`), \
         the received asset on spot taker buys, or `+<n>` on May 2026 `BUY` legs of outcome \
         coin `#<n>` (other outcome legs pay `USDC`).",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "twap_id",
        "TWAP order id, set only on the TWAP slice leg (the crossed one). NULL when the fill \
         is not a TWAP slice.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "client_order_id",
        "Client order id (cloid, 16 bytes). NULL when the order had none. Not a taker marker.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "liquidated_user",
        "Liquidated account, on both legs of a liquidation fill; the liquidated side is the \
         row where `user = liquidated_user`. NULL when the fill is not a liquidation (or, \
         never observed, the account was not reported).",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "liquidation_mark_px",
        "Mark price at liquidation. NULL when the fill is not a liquidation.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "liquidation_method",
        "`market` (liquidation order sent to the book) or `backstop` (taken over by the \
         backstop liquidator, or settled against `AUTO_DELEVERAGING` counterparties; only \
         takeovers, where both legs are `LIQUIDATED_*`, have a ledger `liquidation` event of \
         the same hash), verbatim. Not NULL exactly when the fill is a liquidation.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "deployer_fee",
        "HIP-3 or HIP-4 deployer's share of `fee`, in `fee_token`; can be negative. NULL when \
         absent; before block 957002477 (2026-04-13) NULL means not captured.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "builder",
        "Builder-code address as delivered, `0x` plus 40 lowercase hex characters (a proto \
         string, so not re-encoded). NULL when none; before block 957002478 NULL can also \
         mean not captured (capture there is partial).",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "builder_fee",
        "Fee paid to `builder`, in `fee_token`, included in `fee`. HyperLiquid omits zero, so \
         a builder can appear with a NULL fee. Before block 957002478 NULL can also mean not \
         captured.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "priority_gas",
        "IOC priority fee paid in HYPE, on the taker leg only. NULL when none; the feature \
         launched around 2026-04-20.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "market_type",
        "Derived from `coin` (rule R-D1): `perp` (core and HIP-3 perps), `spot` (`@<n>` and \
         `PURR/USDC`) or `outcome` (HIP-4 `#<n>`). NULL when the coin has a form this version \
         does not know.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "dex",
        "Derived from `coin` (rule R-D1), perps only: `''` for the default (core) perp dex, \
         HyperLiquid's own name for it and the `source_dex` value of a `send`; otherwise the \
         HIP-3 dex name, the text before `:`. NULL for spot, outcomes and unknown coin forms. \
         HIP-3 is `market_type = 'perp' AND dex <> ''`.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "counterparty",
        "Derived (rule R-D2): the `user` of the other fill of the block with the same `coin` \
         and `transaction_id`, when exactly two fills share them and their sides differ. NULL \
         otherwise: `transaction_id` 0 (daily dust conversion) and single-leg HIP-4 fills \
         (mint, burn, split, merge, negate, merge-question). The zero address on delisted-perp \
         `SETTLEMENT` fills.",
    ),
    (
        ChainKind::Hypercore,
        "fills",
        "extra_json",
        HYPERCORE_EXTRA_JSON,
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "fill_index",
        "Position of the fill in the block: joins `fills` on `(block_num, fill_index)`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "user",
        "Account this fill belongs to (`fills.user`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "coin",
        "Outcome side coin `#<n>`, where `n = 10·outcome_id + side_index` (`fills.coin`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "outcome_id",
        "HIP-4 outcome id: `n div 10` of coin `#<n>`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "side_index",
        "Outcome side: `n mod 10` of coin `#<n>`. Side 0 is the first side of the outcome's \
         specification (\"Yes\" on a binary outcome). Not `side` (`BUY` or `ASK`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "price",
        "Price of one share, a probability between 0 and 1 (`fills.price`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "size",
        "Shares filled, positive (`fills.size`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "side",
        "`BUY` = shares received, `ASK` = shares given (`fills.side`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "direction",
        "`BUY`, `SELL`, `SETTLEMENT`, `SPLIT_OUTCOME`, `MERGE_OUTCOME`, `MERGE_QUESTION` or \
         `NEGATE_OUTCOME` (`fills.direction`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "start_position",
        "Share balance of this side coin before the fill (`fills.start_position`).",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "closed_pnl",
        "`fills.closed_pnl`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "hash",
        "`fills.hash`; all zero bytes when there is no L1 transaction.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "order_id",
        "`fills.order_id`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "crossed",
        "`fills.crossed`: the taker leg, and every single split, merge and negate fill.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "fee",
        "`fills.fee`, in `fee_token`: outcome fills do pay fees.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "fee_token",
        "`fills.fee_token`: in May 2026 `+<n>`, the leg's own outcome token, on `BUY` legs \
         and `USDC` on `ASK` legs; `USDC` on every leg by October 2026.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "transaction_id",
        "`fills.transaction_id`, the HyperLiquid trade id.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "twap_id",
        "`fills.twap_id`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "client_order_id",
        "`fills.client_order_id`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "deployer_fee",
        "`fills.deployer_fee`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "builder",
        "`fills.builder`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "builder_fee",
        "`fills.builder_fee`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "priority_gas",
        "`fills.priority_gas`.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "counterparty",
        "`fills.counterparty`: set on direct trades and settlements (a `0x3200…` system \
         account), NULL on mint, burn, split, merge, negate and merge-question legs.",
    ),
    (
        ChainKind::Hypercore,
        "outcome_fills",
        "extra_json",
        "The `extra_json` of the `fills` row, copied verbatim, so that a fill field upstream \
         adds later reaches this table without a rebuild. NULL in every row written by this \
         version.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "fill_index",
        "Position of the liquidated fill in the block: joins `fills` on `(block_num, \
         fill_index)`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "liquidated_user",
        "The liquidated account (`fills.user`, equal to `fills.liquidated_user`).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "coin",
        "`fills.coin`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "market_type",
        "`fills.market_type`: `perp`; `spot` only if a borrow liquidation ever carries a \
         liquidation object (never observed).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "dex",
        "`fills.dex`: `''` for the default (core) perp dex, else the HIP-3 dex name.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "side",
        "The liquidated side, `BUY` or `ASK` (`fills.side`).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "direction",
        "`fills.direction`: `market` liquidations use the ordinary `CLOSE_*` and `*_TO_*` \
         labels, `backstop` ones `LIQUIDATED_*`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "price",
        "`fills.price`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "size",
        "`fills.size`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "start_position",
        "`fills.start_position`: the liquidated position before the fill.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "closed_pnl",
        "`fills.closed_pnl`.",
    ),
    (ChainKind::Hypercore, "liquidations", "fee", "`fills.fee`."),
    (
        ChainKind::Hypercore,
        "liquidations",
        "fee_token",
        "`fills.fee_token`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "crossed",
        "`fills.crossed`: true on `market` liquidations (the liquidation order), false on \
         `backstop` ones (takeover and ADL alike).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "liquidation_method",
        "`market` (a liquidation order sent to the book) or `backstop` (taken over by the \
         backstop liquidator, or settled against `AUTO_DELEVERAGING` counterparties) \
         (`fills.liquidation_method`).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "mark_price",
        "Mark price at liquidation (`fills.liquidation_mark_px`).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "order_id",
        "`fills.order_id`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "transaction_id",
        "`fills.transaction_id`, the HyperLiquid trade id.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "hash",
        "`fills.hash`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "counterparty",
        "`fills.counterparty`: the other leg's `user`, the resting order's account on a \
         `market` liquidation, the backstop liquidator on a takeover, the deleveraged account \
         under ADL. NULL when the fill has no single opposite leg (never observed).",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "counterparty_direction",
        "The other leg's `direction`: `AUTO_DELEVERAGING` marks ADL, `LIQUIDATED_*` a \
         backstop takeover. NULL with `counterparty`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "counterparty_fill_index",
        "The other leg's `fill_index`: joins its `fills` row. NULL with `counterparty`.",
    ),
    (
        ChainKind::Hypercore,
        "liquidations",
        "extra_json",
        "The `extra_json` of the `fills` row, copied verbatim, so that a fill field upstream \
         adds later reaches this table without a rebuild. NULL in every row written by this \
         version.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "event_index",
        "0-based position of the event in the block (execution order), counted over all five \
         event tables. Key with `block_num`; joins `funding_deltas`, `funding_rates` and \
         `validator_rewards`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "event_type",
        "`EventBody` case: `ledger_update`, `funding`, `validator_rewards`, `c_withdrawal`, \
         `c_deposit`, `delegation`, `gossip_priority_auction_restart` or \
         `create_sub_account`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "ledger_type",
        "Ledger delta case for `ledger_update` rows (22 values, e.g. `send`, `withdraw`, \
         `liquidation`); NULL on other rows.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "hash",
        "Event hash, not unique. It is the HyperCore L1 transaction hash for user actions, \
         the Arbitrum One transaction hash for `deposit` and `withdraw`, and all zero bytes \
         for system and time-triggered events (funding, validator rewards, gossip restarts, \
         staking-withdrawal finalization and its transfer) and rare sends. Events from one \
         action share it.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "event_time_ns",
        "Event time in nanoseconds since the Unix epoch. Equal to `blocks.block_time_ns` in \
         every block observed; stored as delivered, not checked.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "users",
        "Accounts whose ledger changed (HyperLiquid's index for ledger history), proto order \
         kept, 1 or 2 entries; the order is a per-type convention, not a direction. For most \
         ledger types it holds the only address. NULL on non-ledger rows.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "user",
        "The body's own `user`: sender (`send`, `spot_transfer`, `internal_transfer`, \
         `sub_account_transfer`), withdrawing depositor (`vault_withdraw`), vault leader \
         (`vault_leader_commission`), staker (`c_deposit`, `c_withdrawal`), delegator \
         (`delegation`) or master account (`create_sub_account`). NULL for types without one: \
         use `users`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "destination",
        "Recipient of `send`, `spot_transfer`, `internal_transfer` and \
         `sub_account_transfer`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "vault",
        "Vault address.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "validator",
        "Validator of a `delegation`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "sub_account",
        "Sub-account created by `create_sub_account`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "token",
        "Token symbol of `amount`. NULL on `c_deposit`, `c_withdrawal` and `delegation`, \
         whose `amount` is HYPE.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "amount",
        "Quantity in `token` units; HYPE for `c_deposit`, `c_withdrawal` and `delegation`. A \
         `c_deposit` and its paired `c_staking_transfer` (same hash and amount) describe one \
         move: do not add them.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "usdc",
        "USDC amount, never negative; the direction comes from the type and its flags. For \
         `vault_create`, the leader's initial deposit.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "usdc_value",
        "USDC valuation of `amount`; the exact definition is not documented.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "fee",
        "Fee of the action: in `fee_token` for `send` and `spot_transfer` (`0.0` when \
         `fee_token` is NULL); USDC for `internal_transfer` (0 or 1), `withdraw` (bridge fee, \
         1) and `vault_create` (creation fee).",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "fee_token",
        "Token of `fee` for `send` and `spot_transfer`; NULL when there is no fee.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "native_token_fee",
        "Fee in HYPE, e.g. for HyperEVM bridging.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "nonce",
        "For `send` and `spot_transfer`: the action nonce, in epoch milliseconds for \
         user-signed actions or a global sequence number for HyperEVM-originated ones (can be \
         0). For `withdraw`: the action nonce times 1000. Not a clock.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "source_dex",
        "Balance a `send` debits: `''` = the default USDC perp dex (a value, not missing), \
         `spot`, or a HIP-3 dex name.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "destination_dex",
        "Balance a `send` credits, with the same values as `source_dex`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "dex",
        "HIP-3 dex name.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "is_deposit",
        "For `c_staking_transfer`: true = spot to staking (pairs with `c_deposit`); false = \
         staking to spot (pairs with a `c_withdrawal` finalization).",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "to_perp",
        "For `account_class_transfer`: true = spot to perp.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "is_undelegate",
        "For `delegation`: true = undelegate.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "is_finalized",
        "For `c_withdrawal`: false = unstake request (user's hash, no balance change); true = \
         finalization about 7 days later (zero hash, paired with a `c_staking_transfer` whose \
         `is_deposit` is false).",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "requested_usd",
        "For `vault_withdraw`: amount requested, USDC.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "commission",
        "For `vault_withdraw`: the leader's profit share, USDC.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "closing_cost",
        "For `vault_withdraw`: closing cost, USDC.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "basis",
        "For `vault_withdraw`: cost basis of the withdrawn equity, USDC.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "net_withdrawn_usd",
        "For `vault_withdraw`: net amount withdrawn, USDC.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "interest_amount",
        "For `borrow_lend`: interest realized with this operation, in `token`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "operation",
        "For `borrow_lend`: the operation, verbatim (`supply`, `withdraw`, `borrow`, `repay` \
         observed).",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "liquidated_ntl_pos",
        "For `liquidation`: notional liquidated, USDC. Ledger liquidations are backstop \
         takeovers; their hash equals the hash of the takeover's two `LIQUIDATED_*` fills. \
         ADL-settled backstop liquidations have no ledger event.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "account_value",
        "For `liquidation`: account value, can be negative.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "leverage_type",
        "For `liquidation`: `CROSS` or `ISOLATED`.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "liquidated_positions",
        "For `liquidation`: positions liquidated as `coin` and `szi`, in proto order. One \
         element and positive sizes in every observation.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "slot_id",
        "For `gossip_priority_auction_restart`: auction slot; 0 is a real slot.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "previous_winner_ip",
        "For `gossip_priority_auction_restart`: IPv4 address of the previous slot winner; \
         NULL when there was none (always together with `end_gas`). Before block 957002477 it \
         was never captured.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "end_gas",
        "For `gossip_priority_auction_restart`: HYPE clearing price the winner paid, equal to \
         the amount of the preceding `gossip_priority_gas_auction` ledger delta (paid a few \
         seconds before the restart, in the same 3-minute auction). NULL when there was no \
         winner.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "sub_account_name",
        "For `create_sub_account`: the user-chosen name, verbatim.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "item_count",
        "For `funding`: number of `funding_deltas` rows, 0 when the event had no payments. \
         For `validator_rewards`: number of `validator_rewards` rows. NULL for other types.",
    ),
    (
        ChainKind::Hypercore,
        "other_events",
        "extra_json",
        HYPERCORE_EXTRA_JSON,
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "event_index",
        "Position of the parent funding event in the block; joins its header in \
         `other_events` and its rows in `funding_rates`. The event's ordinal among the \
         block's funding events is the perp-dex index (observed, not documented upstream).",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "delta_index",
        "0-based position of the payment in its funding event.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "user",
        "Account paying or receiving funding.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "coin",
        "Perp symbol; HIP-3 coins carry their `<dex>:` prefix.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "funding_amount",
        "Signed change to the account balance in the dex collateral (USDC on the default \
         dex); negative = paid. Its sign is opposite to that of `szi` times `funding_rate`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "szi",
        "Signed position size at funding time, negative = short.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "funding_rate",
        "Hourly funding rate, signed; the same for every row of a coin in one event.",
    ),
    (
        ChainKind::Hypercore,
        "funding_deltas",
        "extra_json",
        HYPERCORE_EXTRA_JSON,
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "event_index",
        "Position of the funding event in the block: joins its header in `other_events` and \
         its `funding_deltas` rows.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "dex_index",
        "0-based ordinal of the event among the block's funding events. By observation it is \
         the perp-dex index of HyperLiquid's `perpDexs` (0 = the default dex); that meaning \
         is not documented upstream.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "coin",
        "Perp symbol (`funding_deltas.coin`); HIP-3 coins carry their `<dex>:` prefix.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "dex",
        "Perp dex from `coin`, as `fills.dex`: `''` for the default dex, else the HIP-3 dex \
         name. NULL only for a coin form this version does not know.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "funding_rate",
        "The hourly funding rate of the coin's deltas, signed. NULL if they differ (never \
         observed).",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "positions",
        "Number of the coin's deltas: its open positions (`szi` is never 0).",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "long_positions",
        "Number of deltas with `szi > 0`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "short_positions",
        "Number of deltas with `szi < 0`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "open_interest",
        "Σ|`szi`| in coin units: HyperLiquid's `openInterest`, which counts both sides. NULL \
         only if the sum does not fit `decimal(38,10)`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "long_size",
        "Σ`szi` over `szi > 0`. NULL only if the sum does not fit `decimal(38,10)`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "short_size",
        "−Σ`szi` over `szi < 0`, positive; equal to `long_size` up to `f64` noise. NULL only \
         if the sum does not fit `decimal(38,10)`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "positive_funding",
        "Σ`funding_amount` over amounts above 0 (received), in the dex collateral; the same \
         name and sign as the Pinax API's `/markets/oi`. NULL only if the sum does not fit \
         `decimal(38,10)`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "negative_funding",
        "Σ`funding_amount` over amounts below 0 (paid), kept negative; the same name and sign \
         as the Pinax API's `/markets/oi`. NULL only if the sum does not fit \
         `decimal(38,10)`.",
    ),
    (
        ChainKind::Hypercore,
        "funding_rates",
        "extra_json",
        "Reserved: NULL in every row. A field upstream adds to `Funding` or `FundingDelta` \
         goes to `other_events.extra_json` or `funding_deltas.extra_json`.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "event_index",
        "Position of the parent validator-rewards event in the block; joins its header in \
         `other_events`.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "reward_index",
        "0-based position of the validator in the reward list.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "validator",
        "Validator address.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "reward",
        "Reward accrued in this minute, HYPE (often 0). Whether it is before or after \
         commission is not documented.",
    ),
    (
        ChainKind::Hypercore,
        "validator_rewards",
        "extra_json",
        HYPERCORE_EXTRA_JSON,
    ),
];

/// The canonical identity columns (`firehose_parquet::traits`).
fn canonical_description(column: &str) -> Option<&'static str> {
    Some(match column {
        "block_num" => "Block number (Firehose block metadata).",
        "block_id" => "Block id (hash), in the chain's byte encoding.",
        "parent_num" => "Parent block number (Firehose block metadata).",
        "parent_id" => "Parent block id, in the chain's byte encoding.",
        "lib_num" => "Last irreversible block number reported with the block.",
        "timestamp" => "Block time, UTC, millisecond precision (stored in microseconds).",
        "date" => {
            "Partition column: the UTC date of the block time, stored in the Delta log \
             (`partitionValues.date`) and the `date=YYYY-MM-DD` directory, not in the data \
             files."
        }
        FORK_STEP => {
            "**Non-final streams only** (`--final-blocks-only=false`): the Firehose fork \
             step of the block, `NEW`, `UNDO` or `FINAL`."
        }
        STREAM_ORDINAL => {
            "**Non-final streams only** (`--final-blocks-only=false`): accepted-event \
             ordinal of the stream event (`NEW`, `UNDO` or `FINAL`) that produced the row. \
             Strictly increasing in delivery order and durable across reconnects and \
             restarts; every row of one event, in every table, has the same value."
        }
        _ => return None,
    })
}

/// A chain's own description of a canonical column, which replaces the
/// shared one: HyperCore's and SEC's ids are decimal text, not hashes.
fn chain_canonical_description(kind: ChainKind, column: &str) -> Option<&'static str> {
    match (kind, column) {
        (ChainKind::Hypercore, "block_id") => Some(
            "Decimal block number as text: HyperCore has no block hash, and this is the \
             Firehose block id.",
        ),
        (ChainKind::Hypercore, "parent_id") => Some("Decimal text of `parent_num`."),
        (ChainKind::Sec, "block_id") => Some(
            "Decimal 10-minute window number as text: SEC has no block hash, and this is the \
             Firehose block id.",
        ),
        (ChainKind::Sec, "parent_id") => Some("Decimal text of `parent_num`."),
        _ => None,
    }
}

/// Canonical id columns that hold text ids (`ChainProfile::block_id_text`).
fn is_text_id(kind: ChainKind, column: &str) -> bool {
    kind.profile().block_id_text && matches!(column, "block_id" | "parent_id")
}

fn column_description(kind: ChainKind, table: &str, column: &str) -> Option<&'static str> {
    // HyperCore's event tables share `other_events`' column catalogue and its
    // descriptions (`hypercore::schema::event_fields`).
    let table = match (kind, table) {
        (
            ChainKind::Hypercore,
            "transfers" | "bridge_transfers" | "vault_events" | "staking_events",
        ) => "other_events",
        _ => table,
    };
    chain_canonical_description(kind, column)
        .or_else(|| canonical_description(column))
        .or_else(|| {
            column_descriptions()
                .find(|(k, t, c, _)| *k == kind && *t == table && *c == column)
                .map(|(_, _, _, description)| description)
        })
}

/// Position columns are specific to the v2 source arrays. Keep their
/// semantics visible on every parent and child table.
fn raw_v2_description(table: &str, column: &str) -> Option<&'static str> {
    Some(match (table, column) {
        ("blocks", "ver") => "Firehose block version supplied by the producer.",
        ("blocks", "payload_length") => "Length of the delivered protobuf block in bytes, distinct from the chain block size.",
        ("blocks", "num_uncles") => "Number of supplied uncle headers.",
        ("blocks", "header_timestamp_seconds" | "header_timestamp_nanos") => "Source header time component. The canonical timestamp uses Firehose delivery metadata.",
        ("uncles", "uncle_position") => "Position in the containing block's uncle list.",
        ("uncles", "number" | "hash" | "timestamp_seconds" | "timestamp_nanos") => "From the included uncle's own header.",
        ("withdrawals", "withdrawal_position") => "Position in the supplied withdrawal array, independent of the protocol withdrawal index.",
        ("transactions", "num_calls") => "All supplied transaction frames, including reverted calls.",
        ("transactions", "num_logs") => "Receipt log count. Null when no receipt was supplied.",
        ("transactions", "committed_phases") => "Number of committed account abstraction phases reported by the receipt.",
        ("transactions", "payer") => "Resolved gas payer from the account abstraction input.",
        ("transactions", "num_call_phases") => "Number of signed phases, including phases skipped during execution.",
        ("transactions", "public_key") => "Source public key. Empty when omitted by the producer.",
        ("transactions", "receipt_state_root") => "Pre-Byzantium state root. Empty for a receipt without a root and null if the receipt was absent.",
        ("logs", "receipt_log_position") => "Position in the receipt log list. Independent of log_index and block_index.",
        ("logs", "call_position" | "call_log_position") => "Link to the matching non-reverted frame log. Null when ownership cannot be proven.",
        (_, "tx_position") => "Position in the block's transaction trace list.",
        (_, "call_position") => "Position in the transaction's call list. Retain the producer's call_index separately.",
        (_, "system_call_index") => "Position in the block's system call list. Null for changes made at block scope.",
        (_, "change_position") => "Position within the owning change list, including repeated and reverted observations.",
        (_, "call_log_position") => "Position in the owning frame's log list.",
        (_, "scope") => "BLOCK for block-level changes or SYSTEM_CALL for frame-local changes.",
        (_, "state_reverted") => "Producer's frame-level rollback flag, independent of the effect of an individual change.",
        (_, "persisted") => "Persistence verdict for this change. Null when unknown or inapplicable, including gas observations.",
        (_, "input_truncated" | "return_data_truncated") => "Producer truncation flag. False can also reflect a legacy producer without this flag.",
        (_, "call_type_code" | "type_code" | "reason_code" | "detail_level_code" | "status_code") => "Numeric enum value from the source, including unrecognized values.",
        (_, "block_access_list_rlp") => "Experimental RLP bytes supplied by the producer.",
        (_, "tx_dependency" | "account_abstraction_trx_input" | "account_abstraction_trx_output" | "morph_trx_input" | "morph_l1_message_trx_input" | "morph_trx_output") => "Re-encoded nested protobuf message, using the schema in `proto/ethereum.proto`.",
        _ => return None,
    })
}

fn table_description(kind: ChainKind, table: &str) -> Option<&'static str> {
    table_descriptions()
        .find(|(k, t, _)| *k == kind && *t == table)
        .map(|(_, _, description)| description)
}

/// [`TABLE_DESCRIPTIONS`] and the SEC table descriptions, which live beside
/// their columns in `blocks/src/sec/schema/`.
fn table_descriptions() -> impl Iterator<Item = (ChainKind, &'static str, &'static str)> {
    TABLE_DESCRIPTIONS.iter().copied().chain(
        crate::sec::schema::table_descriptions()
            .map(|(table, description)| (ChainKind::Sec, table, description)),
    )
}

/// [`COLUMN_DESCRIPTIONS`] and the SEC column descriptions (every SEC column
/// is described in `blocks/src/sec/schema/`).
fn column_descriptions(
) -> impl Iterator<Item = (ChainKind, &'static str, &'static str, &'static str)> {
    COLUMN_DESCRIPTIONS.iter().copied().chain(
        crate::sec::schema::column_descriptions()
            .map(|(table, column, description)| (ChainKind::Sec, table, column, description)),
    )
}

/// Every description must name a column (or table) that exists, so a renamed or
/// removed field fails generation instead of leaving a dead entry.
fn check_descriptions(references: &[ChainReference]) -> Result<()> {
    let present = |kind: ChainKind, table: &str, column: Option<&str>| {
        references
            .iter()
            .filter(|reference| reference.kind == kind)
            .flat_map(|reference| &reference.tables)
            .any(|t| {
                t.name == table
                    && column.is_none_or(|name| t.columns.iter().any(|c| c.name == name))
            })
    };
    for (kind, table, _) in table_descriptions() {
        ensure!(
            present(kind, table, None),
            "schema_docs: table description for {kind}.{table} names no table"
        );
    }
    for (kind, table, column, _) in column_descriptions() {
        ensure!(
            present(kind, table, Some(column)),
            "schema_docs: column description for {kind}.{table}.{column} names no column"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Reference model, built from the mappers
// ---------------------------------------------------------------------------

struct ChainReference {
    kind: ChainKind,
    encoding: EncodeBytes,
    tables: Vec<TableReference>,
    raw_v2: bool,
}

impl ChainReference {
    fn file_name(&self) -> String {
        if self.raw_v2 {
            "evm-v2.md".to_string()
        } else {
            format!("{}.md", self.kind.label())
        }
    }

    fn title(&self) -> &'static str {
        if self.raw_v2 {
            "EVM raw v2"
        } else {
            chain_title(self.kind)
        }
    }

    fn decimal_columns(&self) -> impl Iterator<Item = &'static DecimalColumn> + '_ {
        self.kind
            .profile()
            .decimal_columns
            .iter()
            .filter(|d| self.tables.iter().any(|t| t.name == d.table))
    }
}

struct TableReference {
    name: String,
    /// Omitted with `--without-extended`.
    extended_only: bool,
    /// Omitted with `--without-votes`.
    votes_only: bool,
    /// The opt-in group whose flag writes it, such as `--with-gas-changes`.
    opt_in: Option<EvmOptInGroup>,
    /// An earlier table with the same schema.
    same_as: Option<String>,
    /// Every column in file order, `fork_step` and `stream_ordinal` included.
    columns: Vec<ColumnReference>,
}

struct ColumnReference {
    name: String,
    /// The Delta type (`Date32` for the `date` partition column).
    data_type: DataType,
    nullable: bool,
    /// Binary data written as text in the chain's byte encoding.
    encoded: bool,
    /// The Arrow type the mapper builds.
    source_type: DataType,
    /// How the flush maps `source_type` onto `data_type`.
    conversions: BTreeSet<Conversion>,
}

impl TableReference {
    fn column_count_without_non_final_columns(&self) -> usize {
        self.columns
            .iter()
            .filter(|c| !NON_FINAL_COLUMNS.contains(&c.name.as_str()))
            .count()
    }
}

/// The mapper options that could change a chain's tables or schemas.
#[derive(Clone, Copy, Debug)]
struct Toggles {
    extended: bool,
    opt_in_tables: OptInTables,
    with_votes: bool,
    include_failed_transactions: bool,
    synthetic_partition_routing: bool,
}

impl Toggles {
    /// Every table: `--without-extended` and `--without-votes` unset, and
    /// `--with-gas-changes`, `--with-account-creations` and
    /// `--with-system-nonce-changes` and `--with-keccak-preimages` set.
    fn defaults(kind: ChainKind) -> Self {
        Self {
            extended: true,
            opt_in_tables: OptInTables::ALL,
            with_votes: true,
            include_failed_transactions: kind.profile().failed_transactions_by_default,
            synthetic_partition_routing: false,
        }
    }

    fn options(self, include_fork_step: bool, encoding: &EncodeBytes) -> MapperOptions {
        MapperOptions {
            extended: self.extended,
            opt_in_tables: self.opt_in_tables,
            with_votes: self.with_votes,
            include_fork_step,
            encode_bytes: encoding.clone(),
            synthetic_partition_routing: self.synthetic_partition_routing,
            include_failed_transactions: self.include_failed_transactions,
        }
    }
}

/// Every selection of the opt-in EVM table groups.
fn opt_in_selections() -> impl Iterator<Item = OptInTables> {
    (0..16_u8).map(|bits| OptInTables {
        gas_changes: bits & 1 != 0,
        account_creations: bits & 2 != 0,
        system_nonce_changes: bits & 4 != 0,
        keccak_preimages: bits & 8 != 0,
        raw_v2: false,
    })
}

type Tables = Vec<(String, SchemaRef)>;

/// Every table's schema in the mapper's declared order, from an empty flush.
fn mapper_tables(kind: ChainKind, options: MapperOptions) -> Result<Tables> {
    let context = format!("{kind} {options:?}");
    let mut mapper = kind.create_mapper(options);
    let names: Vec<String> = mapper
        .table_names()
        .into_iter()
        .map(str::to_string)
        .collect();
    let mut batches = mapper
        .flush()
        .with_context(|| format!("{context}: flush"))?;
    let flushed: BTreeSet<&String> = batches.keys().collect();
    ensure!(
        flushed == names.iter().collect::<BTreeSet<_>>() && names.len() == flushed.len(),
        "{context}: flushed tables {flushed:?} differ from table_names() {names:?}"
    );
    Ok(names
        .into_iter()
        .map(|name| {
            let schema = batches.remove(&name).expect("checked above").schema();
            (name, schema)
        })
        .collect())
}

fn table_names(tables: &Tables) -> Vec<&str> {
    tables.iter().map(|(name, _)| name.as_str()).collect()
}

fn all_references() -> Result<Vec<ChainReference>> {
    let mut references = Vec::new();
    for kind in ChainKind::ALL {
        references.push(chain_reference(kind)?);
        if kind == ChainKind::Evm {
            references.push(evm_v2_reference()?);
        }
    }
    Ok(references)
}

/// v2 has its own schema and no independently selectable table groups.
fn evm_v2_reference() -> Result<ChainReference> {
    let kind = ChainKind::Evm;
    let defaults = Toggles {
        opt_in_tables: OptInTables::V2,
        ..Toggles::defaults(kind)
    };
    let full = mapper_tables(kind, defaults.options(true, &kind.default_bytes_encoding()))?;
    ensure!(
        table_names(&full) == crate::evm::schema::V2_TABLE_NAMES,
        "raw EVM v2 inventory differs from V2_TABLE_NAMES"
    );
    inventory_reference(kind, defaults, full, |_| (false, false, None))
}

fn chain_reference(kind: ChainKind) -> Result<ChainReference> {
    let encoding = kind.default_bytes_encoding();
    let defaults = Toggles::defaults(kind);

    let full = mapper_tables(kind, defaults.options(true, &encoding))?;
    let without_extended = mapper_tables(
        kind,
        Toggles {
            extended: false,
            ..defaults
        }
        .options(true, &encoding),
    )?;
    let without_votes = mapper_tables(
        kind,
        Toggles {
            with_votes: false,
            ..defaults
        }
        .options(true, &encoding),
    )?;
    let extended_only = |name: &str| !table_names(&without_extended).contains(&name);
    let votes_only = |name: &str| !table_names(&without_votes).contains(&name);
    // The loop below checks that each group's flag selects exactly its
    // tables.
    let opt_in = |name: &str| {
        (kind == ChainKind::Evm)
            .then(|| {
                OptInTables::ALL
                    .groups()
                    .into_iter()
                    .map(|(group, _)| group)
                    .find(|group| group.tables.contains(&name))
            })
            .flatten()
    };

    // Only `extended`, `opt_in_tables` and `with_votes` may change the set of
    // tables, and no option may change a table's schema; otherwise this
    // reference would misdescribe some configuration.
    for extended in [false, true] {
        for opt_in_tables in opt_in_selections() {
            for with_votes in [false, true] {
                for include_failed_transactions in [false, true] {
                    for synthetic_partition_routing in [false, true] {
                        let toggles = Toggles {
                            extended,
                            opt_in_tables,
                            with_votes,
                            include_failed_transactions,
                            synthetic_partition_routing,
                        };
                        let tables = mapper_tables(kind, toggles.options(true, &encoding))?;
                        let expected: Tables = full
                            .iter()
                            .filter(|(name, _)| {
                                (extended || !extended_only(name))
                                    && (opt_in(name).is_none() || opt_in_tables.declares(name))
                                    && (with_votes || !votes_only(name))
                            })
                            .cloned()
                            .collect();
                        ensure!(
                            tables == expected,
                            "{kind} {toggles:?}: tables or schemas differ from the documented \
                             defaults; teach schema_docs to describe this option"
                        );
                    }
                }
            }
        }
    }

    inventory_reference(kind, defaults, full, |name| {
        (extended_only(name), votes_only(name), opt_in(name))
    })
}

fn inventory_reference(
    kind: ChainKind,
    defaults: Toggles,
    full: Tables,
    conditions: impl Fn(&str) -> (bool, bool, Option<EvmOptInGroup>),
) -> Result<ChainReference> {
    let profile = kind.profile();
    let types = profile.delta_types();
    let encoding = kind.default_bytes_encoding();
    let final_only = mapper_tables(kind, defaults.options(false, &encoding))?;
    let binary = mapper_tables(kind, defaults.options(true, &EncodeBytes::Binary))?;
    ensure!(
        table_names(&final_only) == table_names(&full)
            && table_names(&binary) == table_names(&full),
        "{kind}: fork_step, stream_ordinal or the encoding changes the set of tables"
    );

    let mut tables = Vec::with_capacity(full.len());
    for (index, (name, schema)) in full.iter().enumerate() {
        let context = format!("{kind}.{name}");
        let fields = schema.fields();

        let leading: Vec<&str> = fields
            .iter()
            .take(CANONICAL_COLUMNS.len())
            .map(|f| f.name().as_str())
            .collect();
        ensure!(
            leading == CANONICAL_COLUMNS,
            "{context}: does not start with the canonical columns"
        );
        for column in ["timestamp", "date"] {
            ensure!(
                schema.field_with_name(column)?.is_nullable() == profile.nullable_timestamps,
                "{context}: {column} nullability differs from ChainProfile::nullable_timestamps"
            );
        }
        ensure!(
            schema.field_with_name("timestamp")?.data_type() == &timestamp_millis_utc_type(),
            "{context}: canonical timestamp type"
        );

        for column in NON_FINAL_COLUMNS {
            ensure!(
                fields.iter().filter(|f| f.name() == column).count() == 1,
                "{context}: expected one {column} column on non-final streams"
            );
        }
        let fork_step = schema.index_of(FORK_STEP)?;
        ensure!(
            schema.index_of(STREAM_ORDINAL)? == fork_step + 1,
            "{context}: stream_ordinal must directly follow fork_step"
        );
        ensure!(
            schema.field(fork_step + 1).data_type() == &DataType::UInt64
                && !schema.field(fork_step + 1).is_nullable(),
            "{context}: stream_ordinal must be a non-null UInt64"
        );
        let without_fork_step: Vec<&Field> = fields
            .iter()
            .filter(|f| !NON_FINAL_COLUMNS.contains(&f.name().as_str()))
            .map(|f| f.as_ref())
            .collect();
        let final_fields: Vec<&Field> = final_only[index]
            .1
            .fields()
            .iter()
            .map(|f| f.as_ref())
            .collect();
        ensure!(
            without_fork_step == final_fields,
            "{context}: final-only schema is not the non-final schema without fork_step and stream_ordinal"
        );

        let binary_fields = binary[index].1.fields();
        ensure!(
            binary_fields.len() == fields.len()
                && binary_fields
                    .iter()
                    .zip(fields)
                    .all(|(b, f)| b.name() == f.name()),
            "{context}: the binary encoding changes the columns"
        );
        // The Delta data file schema: the mapper's columns without `date`,
        // with their Delta types.
        let data = types.data_schema(name, schema)?;
        let binary_data = types.data_schema(name, &binary[index].1)?;
        let columns = fields
            .iter()
            .map(|field| {
                let conversions = types.conversions(name, field);
                if field.name() == PARTITION_COLUMN {
                    // The partition value is always set: a Solana row
                    // without a block time takes its routing day.
                    return Ok(ColumnReference {
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        nullable: false,
                        encoded: false,
                        source_type: field.data_type().clone(),
                        conversions,
                    });
                }
                let delta = data.field_with_name(field.name())?;
                let binary_delta = binary_data.field_with_name(field.name())?;
                Ok(ColumnReference {
                    name: field.name().clone(),
                    data_type: delta.data_type().clone(),
                    nullable: delta.is_nullable(),
                    encoded: delta.data_type() != binary_delta.data_type(),
                    source_type: field.data_type().clone(),
                    conversions,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let (extended_only, votes_only, opt_in) = conditions(name);
        tables.push(TableReference {
            name: name.clone(),
            extended_only,
            votes_only,
            opt_in,
            same_as: full[..index]
                .iter()
                .find(|(earlier_name, earlier)| {
                    earlier == schema
                        && types.data_schema(earlier_name, earlier).ok().as_ref() == Some(&data)
                })
                .map(|(earlier, _)| earlier.clone()),
            columns,
        });
    }

    Ok(ChainReference {
        kind,
        encoding,
        tables,
        raw_v2: defaults.opt_in_tables.raw_v2,
    })
}

// ---------------------------------------------------------------------------
// Derived tables, from their specifications
// ---------------------------------------------------------------------------

/// One tier of derived tables of one block family (`fireparq derive
/// <tier>`): one file, `<family>-<tier>.md`.
struct DerivedReference {
    family: Family,
    tier: Tier,
    /// The family's mapper, whose tables the tier is derived from.
    kind: ChainKind,
    /// In the registry's order.
    tables: Vec<&'static TableSpec>,
}

impl DerivedReference {
    /// `evm-core.md`.
    fn file_name(&self) -> String {
        format!("{}-{}.md", self.family.label(), self.tier.label())
    }

    /// `EVM core`.
    fn title(&self) -> String {
        format!("{} {}", chain_title(self.kind), self.tier.label())
    }

    /// The command that writes the tier's tables: the job of `fireparq
    /// derive` named as the tier is.
    fn command(&self) -> String {
        format!("fireparq derive {}", self.tier.label())
    }
}

/// Every tier of derived tables, from the registries of
/// `fireparq_derive::tables`: the EVM core tier, then the EVM protocols
/// tier.
fn derived_references() -> Result<Vec<DerivedReference>> {
    let mut references: Vec<DerivedReference> = Vec::new();
    for spec in fireparq_derive::tables::all() {
        match references
            .iter_mut()
            .find(|reference| reference.family == spec.family && reference.tier == spec.tier)
        {
            Some(reference) => reference.tables.push(spec),
            None => references.push(DerivedReference {
                family: spec.family,
                tier: spec.tier,
                kind: ChainKind::from_label(spec.family.label()).with_context(|| {
                    format!(
                        "schema_docs: {} is derived from the family `{}`, which no mapper writes",
                        spec.name,
                        spec.family.label()
                    )
                })?,
                tables: vec![spec],
            }),
        }
    }
    Ok(references)
}

/// The Delta data file schema of every table `kind`'s mapper writes on a
/// final-only stream with every table enabled: what a derivation reads.
fn source_schemas(
    kind: ChainKind,
    opt_in_tables: OptInTables,
) -> Result<Vec<(String, arrow::datatypes::Schema)>> {
    let encoding = kind.default_bytes_encoding();
    let types = kind.profile().delta_types();
    let toggles = Toggles {
        opt_in_tables,
        ..Toggles::defaults(kind)
    };
    mapper_tables(kind, toggles.options(false, &encoding))?
        .into_iter()
        .map(|(name, schema)| {
            let data = types.data_schema(&name, &schema)?;
            Ok((name, data))
        })
        .collect()
}

/// A derived column's type as its row of the reference shows it: the Delta
/// type, then how the value is written when the specification says
/// (`Column::form`): `` `string` (uint160) ``.
fn derived_type_cell(column: &fireparq_derive::tables::Column) -> String {
    let delta = column.ty.delta_name();
    if column.form.is_empty() {
        format!("`{delta}`")
    } else {
        format!("`{delta}` ({})", column.form)
    }
}

/// `long` NOT NULL, or `string` (nullable).
fn typed(delta_type: &str, nullable: bool) -> String {
    let null = if nullable { "(nullable)" } else { "NOT NULL" };
    format!("`{delta_type}` {null}")
}

/// Every source column a specification names is a column the family's mapper
/// writes, in the Delta type and with the nullability the specification
/// reads it as. `fireparq-derive` cannot depend on this crate, so this is
/// where a renamed or retyped raw column meets the derivations that read it,
/// before a run does.
fn check_derived_sources(reference: &DerivedReference) -> Result<()> {
    check_derived_inventory(reference, OptInTables::ALL)?;
    if reference.kind == ChainKind::Evm {
        check_derived_inventory(reference, OptInTables::V2).context("EVM raw v2 compatibility")?;
    }
    Ok(())
}

fn check_derived_inventory(reference: &DerivedReference, inventory: OptInTables) -> Result<()> {
    let kind = reference.kind;
    let encoding = kind.default_bytes_encoding();
    ensure!(
        encoding == EncodeBytes::Hex,
        "schema_docs: derived tables read byte values as `0x` hex text, and a {kind} lake is \
         written in `{}`",
        encoding_label(&encoding)
    );
    let sources = source_schemas(kind, inventory)?;
    let written = |reader: &str, table: &str, column: &str| -> Result<(String, bool)> {
        let (_, schema) = sources
            .iter()
            .find(|(name, _)| name == table)
            .with_context(|| {
                format!("schema_docs: {reader} reads `{table}`, a table the {kind} mapper lacks")
            })?;
        let field = schema.field_with_name(column).map_err(|_| {
            anyhow!(
                "schema_docs: {reader} reads `{table}.{column}`, a column the {kind} mapper's \
                 `{table}` lacks"
            )
        })?;
        Ok((delta_type_name(field.data_type()), field.is_nullable()))
    };
    for spec in &reference.tables {
        for source in spec.sources() {
            for read in source.columns {
                let (delta_type, nullable) = written(spec.name, source.name, read.name)?;
                ensure!(
                    delta_type == read.ty.delta_name() && nullable == read.nullable,
                    "schema_docs: {} reads `{}.{}` as {}, and the {kind} mapper writes it as {}",
                    spec.name,
                    source.name,
                    read.name,
                    typed(&read.ty.delta_name(), read.nullable),
                    typed(&delta_type, nullable)
                );
            }
        }
        for column in spec.columns {
            let (table, name) = column.source.split_once('.').with_context(|| {
                format!(
                    "schema_docs: the source of {}.{} is `{}`, not `<table>.<column>`",
                    spec.name, column.name, column.source
                )
            })?;
            if spec.needs_extended_stream() && table == "Extended" {
                ensure!(
                    name == column.name
                        && matches!(name, "contract_address" | "address" | "amount"),
                    "unknown Extended projection field {}",
                    column.source
                );
            } else {
                written(&format!("{}.{}", spec.name, column.name), table, name)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

fn encoding_label(encoding: &EncodeBytes) -> &'static str {
    match encoding {
        EncodeBytes::Binary => "binary",
        EncodeBytes::Hex => "hex",
        EncodeBytes::HexNoPrefix => "hex_no_prefix",
        EncodeBytes::Base58 => "base58",
    }
}

/// How each encoding writes a byte value (`firehose_parquet::encode`).
/// When the chain's byte encoding was fixed. v1.0.0 fixed it for the chains
/// that existed then; a chain added later has had one encoding since it was
/// added. Exhaustive, so a new chain has to choose its wording.
fn encoding_fixed_since(kind: ChainKind) -> &'static str {
    match kind {
        ChainKind::Evm
        | ChainKind::Bitcoin
        | ChainKind::Solana
        | ChainKind::Near
        | ChainKind::Antelope
        | ChainKind::Cosmos
        | ChainKind::Beacon => "in v1.0.0",
        ChainKind::Sec => "since `--block-type sec` was added",
        ChainKind::Hypercore => "since `--block-type hypercore` was added",
    }
}

fn encoding_description(encoding: &EncodeBytes) -> &'static str {
    match encoding {
        EncodeBytes::Binary => "raw bytes",
        EncodeBytes::Hex => "lowercase hex with a `0x` prefix",
        EncodeBytes::HexNoPrefix => "lowercase hex without a `0x` prefix",
        EncodeBytes::Base58 => "Base58",
    }
}

/// A human-readable Arrow type, stable across Arrow releases: the types the
/// mappers build.
fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Timestamp(unit, Some(tz)) => format!("Timestamp({unit:?}, \"{tz}\")"),
        DataType::Timestamp(unit, None) => format!("Timestamp({unit:?})"),
        DataType::Dictionary(key, value) => {
            format!("Dictionary({}, {})", type_name(key), type_name(value))
        }
        DataType::List(item) => format!("List<{}>", nested_type_name(item, type_name)),
        DataType::Struct(fields) => {
            let fields: Vec<String> = fields
                .iter()
                .map(|field| format!("{}: {}", field.name(), nested_type_name(field, type_name)))
                .collect();
            format!("Struct<{}>", fields.join(", "))
        }
        other => other.to_string(),
    }
}

/// The Delta protocol name of a data file type: `long`, `decimal(20,0)`,
/// `timestamp`, `array<non-null short>`, `struct<name: T, ...>`.
fn delta_type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::List(item) => format!("array<{}>", nested_type_name(item, delta_type_name)),
        DataType::Struct(fields) => {
            let fields: Vec<String> = fields
                .iter()
                .map(|field| {
                    format!(
                        "{}: {}",
                        field.name(),
                        nested_type_name(field, delta_type_name)
                    )
                })
                .collect();
            format!("struct<{}>", fields.join(", "))
        }
        other => firehose_parquet::delta::types::delta_type_name(other),
    }
}

fn nested_type_name(field: &Field, name: fn(&DataType) -> String) -> String {
    let nullability = if field.is_nullable() { "" } else { "non-null " };
    format!("{nullability}{}", name(field.data_type()))
}

fn escape_cell(text: &str) -> String {
    text.replace('|', "\\|")
}

fn table_condition(table: &TableReference) -> Option<String> {
    let text = match (table.extended_only, table.votes_only, table.opt_in) {
        (false, false, None) => return None,
        (true, false, None) => "Extended output only: omitted with `--without-extended`.",
        (false, true, None) => "Votes only: omitted with `--without-votes`.",
        (true, true, None) => {
            "Extended output with votes only: omitted with `--without-extended` or \
             `--without-votes`."
        }
        (true, false, Some(group)) => {
            // `--with-gas-changes` → `Gas changes`.
            let words = group.flag.trim_start_matches("--with-").replace('-', " ");
            let mut label = words[..1].to_uppercase();
            label.push_str(&words[1..]);
            return Some(format!(
                "{label} only: written only with `{}` (off by default), and omitted with \
                 `--without-extended`.",
                group.flag
            ));
        }
        (_, _, Some(_)) => unreachable!("opt-in tables are EVM extended tables"),
    };
    Some(text.to_string())
}

/// `20 (14 extended only, 5 off by default)`.
fn table_count_summary(reference: &ChainReference) -> String {
    let total = reference.tables.len();
    let extended = reference.tables.iter().filter(|t| t.extended_only).count();
    let votes = reference.tables.iter().filter(|t| t.votes_only).count();
    let opt_in = reference
        .tables
        .iter()
        .filter(|t| t.opt_in.is_some())
        .count();
    let mut conditional = Vec::new();
    if extended > 0 {
        conditional.push(format!("{extended} extended only"));
    }
    if opt_in > 0 {
        conditional.push(format!("{opt_in} off by default"));
    }
    if votes > 0 {
        conditional.push(format!("{votes} votes only"));
    }
    if conditional.is_empty() {
        total.to_string()
    } else {
        format!("{total} ({})", conditional.join(", "))
    }
}

fn generated_notice() -> String {
    format!(
        "<!-- Generated by `{REGENERATE_COMMAND}` from blocks/src/schema_docs.rs. \
         Do not edit by hand. -->\n"
    )
}

fn render_index(references: &[ChainReference], derived: &[DerivedReference]) -> String {
    let mut out = generated_notice();
    out.push_str(
        "\n# Output schema reference\n\n\
         The reference for each chain family and dataset version lists every table `fireparq build` writes and every column \
         with its Delta type, nullability and, where the code documents it, a description, \
         then the chain's type mapping. The files are rendered from the production mappers \
         (`ChainKind::create_mapper` in `blocks/src/chain.rs`) with every table enabled \
         and each chain's default byte encoding, mapped onto Delta types as every flush is \
         (`ChainProfile::delta_types`), so they match what the current build writes.\n\n",
    );
    out.push_str(
        "| Chain | `--block-type` | Tables | Byte encoding | Reference |\n\
         |---|---|---|---|---|\n",
    );
    for reference in references {
        let label = reference.kind.label();
        let file = reference.file_name();
        let _ = writeln!(
            out,
            "| {} | `{label}` | {} | `{}` | [{file}]({file}) |",
            reference.title(),
            table_count_summary(reference),
            encoding_label(&reference.encoding),
        );
    }
    render_derived_index(derived, &mut out);
    out.push_str(
        "\n## Conventions\n\n\
         The conventions of the tables `fireparq build` writes, which the per-chain \
         references list. [Derived tables](#derived-tables) says which of them the tables \
         of `fireparq derive` share.\n\n\
         - Each table of `fireparq build` is a Delta table, one directory directly below \
         the dataset root, \
         which is `build --output` as given (`<output>/<table>/`; with \
         `--output '<prefix>/{chain}'` it is `<prefix>/<chain_name>/<table>/`), with its \
         log in `<table>/_delta_log/`. The `_fireparq/` directory and the dot-prefixed \
         entries beside the tables hold fireparq's artifacts (the cursor mirror) and \
         control state, not tables. Read a table through its log, with DuckDB \
         `delta_scan('<root>/<table>')` or Polars `scan_delta`, never by globbing its \
         files.\n\
         - Types are Delta Lake types (#643), the types of the data files: `long`, \
         `integer`, `short`, `decimal(20,0)`, `decimal(38,2)`, `decimal(38,6)`, \
         `decimal(38,10)`, `decimal(38,12)`, `decimal(38,16)`, `double`, `boolean`, \
         `string`, `binary`, `date`, `timestamp`, `array<T>` and `struct<...>`. Delta has \
         no unsigned, dictionary or millisecond types, so every flush maps the mapper's \
         Arrow types once, with checked casts, before anything is written \
         (`firehose_parquet::delta::types`): `UInt64` becomes a checked `long` (a value \
         above 9,223,372,036,854,775,807 refuses the flush), or `decimal(20,0)` for the \
         chain's currency amounts and values a sender or signer chooses without a range \
         check (`ChainProfile::decimal_columns`); `UInt32` and `UInt16` become `long`, \
         `UInt8` becomes `short`, dictionaries become `string`, and millisecond \
         timestamps become `timestamp` (microseconds, UTC) with the same instant; \
         `Decimal128` columns (HyperCore's exact amounts, `decimal(38,10)`, and SEC's \
         parsed amounts in five scales) are already Delta types and are written \
         unchanged. Each chain file ends with its mapping.\n\
         - Every table of `fireparq build` starts with the canonical block identity \
         columns `block_num`, \
         `block_id`, `parent_num`, `parent_id`, `lib_num`, `timestamp` and `date`, shared \
         by all chains (`firehose_parquet::traits`). `block_num`, `parent_num` and \
         `lib_num` are `long`; `timestamp` is a `timestamp` (UTC, whole milliseconds, \
         stored in microseconds), nullable only on chains whose blocks may lack a \
         timestamp (Solana); `date` is the partition column.\n\
         - Every table of `fireparq build` is partitioned by UTC day: its files are \
         `<table>/date=YYYY-MM-DD/*.parquet` (`part-*.parquet` in a table of `fireparq \
         build`). `date` is the partition column only: \
         its value is the directory (the Delta `partitionValues.date`), and the data files \
         have no `date` column. A Solana row without `block_time` has a null `timestamp` \
         and the `date` of its routing day, the last known block time. DuckDB and \
         Polars read `date` from the Delta log and prune by it.\n\
         - `fork_step` (`string`, `NEW`, `UNDO` or `FINAL`) and `stream_ordinal` (`long`) \
         exist only on non-final streams (`--final-blocks-only=false`). `stream_ordinal` \
         is the accepted-event ordinal of the stream event that produced the row: strictly \
         increasing in delivery order, durable across reconnects and restarts, and the \
         same for every row of one event in every table. The references list both where \
         they sit in that mode; with the default `--final-blocks-only=true` they are \
         absent and the other columns keep their order. They follow each table's \
         original columns, `stream_ordinal` directly after `fork_step`; columns added \
         later may come after them (for example `transaction_success`), so they are not \
         always the last columns.\n\
         - Select columns by name, not by position: new columns are sometimes inserted \
         in the middle of a table, and `fork_step` and `stream_ordinal` change the \
         positions of the columns after them.\n\
         - Byte encoding: binary values (hashes, addresses, keys) are written as text in the \
         chain's encoding, fixed per chain (`ChainProfile` in `blocks/src/chain.rs`): in \
         v1.0.0 for the families that existed then, and since its addition for a family \
         added later. Their type is suffixed with the encoding, for example \
         `string` (hex); other `string` columns hold chain-native text and do not depend \
         on the encoding. `binary` columns hold raw bytes whatever the encoding.\n\
         - Enum columns are `string` columns holding stable protobuf labels (the Parquet \
         enum convention in `docs/repo-navigation.md`). The mappers build them as \
         `Dictionary(Int32, Utf8)`, and Parquet still dictionary-encodes their pages.\n\
         - Type notation: `array<T>` is a list whose items may be null, \
         `array<non-null T>` one whose items may not; `struct<name: T, ...>` spells out the \
         struct fields the same way. Nullable refers to the column itself.\n\
         - Select the complete 25-table EVM v2 inventory with `--evm-raw-v2`.\n\
         - In EVM v1, extended tables are omitted with \
         `--without-extended`, and the EVM extended tables marked off by default are \
         written only with their flag (`--with-gas-changes`, `--with-account-creations`, \
         `--with-system-nonce-changes` or `--with-keccak-preimages`); Solana `vote_transactions` is omitted with \
         `--without-votes`. Every \
         other table is always part of the mapper's output; a table only gets files for \
         flushes in which it has rows.\n\n\
         ## Regenerating\n\n",
    );
    let _ = writeln!(
        out,
        "`{REGENERATE_COMMAND}` rewrites every file in this directory from \
         `blocks/src/schema_docs.rs`. The test \
         `schema_docs::tests::committed_schema_docs_match_the_code` (part of \
         `cargo test -p blocks`) fails when a committed file differs from the code, for \
         example after a schema change. Column descriptions are the code comments beside \
         each field in `blocks/src/<chain>/schema.rs`, copied into `schema_docs.rs`: \
         update both together. Columns without such a comment have no description. The \
         derived table schemas come from `fireparq_derive::tables` and `fireparq_derive::daily`."
    );
    out
}

/// The index of the derived tables: one row per tier, and what their tables
/// share with the tables of `fireparq build`.
fn render_derived_index(derived: &[DerivedReference], out: &mut String) {
    out.push_str(
        "\n## Derived tables\n\n\
         `fireparq derive` derives tables from the tables above, in a process and a root of \
         its own (`derive --output`), never in a dataset root of `fireparq build`. One file \
         per tier lists its tables with their columns, the source column of each, and the \
         rules that derive their rows. Both Core jobs write into the same Core root.\n\n\
         | Tier | Command | Derived from | Tables | Reference |\n\
         |---|---|---|---|---|\n",
    );
    for reference in derived {
        let _ = writeln!(
            out,
            "| {} | `{command}` | a lake of `--block-type {label}` \
             ([{label}.md]({label}.md)){extra} | {} | [{file}]({file}) |",
            reference.title(),
            reference.tables.len(),
            extra = if reference.tier == Tier::Core {
                " plus Extended Firehose blocks for balances"
            } else {
                ""
            },
            command = reference.command(),
            label = reference.kind.label(),
            file = reference.file_name(),
        );
        if reference.tier == Tier::Core {
            let _ = writeln!(
                out,
                "| EVM core | `fireparq derive daily` | Core balance observations and finalized lake coverage | {} | [evm-core.md](evm-core.md) |",
                DAILY_SOURCES.len()
            );
        }
    }
    out.push_str(
        "\nA derived table is a Delta table like the others, one directory directly below its \
         root (`<output>/<table>/`), read through its log. The daily balance tables are \
         unpartitioned and ordered by account. The others are partitioned by `date`. Its \
         types are Delta types, and its byte values are text in the source lake's byte \
         encoding. It does not start with the canonical block identity columns, has no \
         `fork_step` or `stream_ordinal` (it is derived from final blocks only), and is not \
         append-only. See \
         [Derived tables](../derived-tables.md).\n",
    );
}

fn render_chain(reference: &ChainReference) -> String {
    let kind = reference.kind;
    let profile = kind.profile();
    let encoding = encoding_label(&reference.encoding);
    let mut out = generated_notice();

    let _ = writeln!(out, "\n# {} schema\n", reference.title());
    let _ = writeln!(
        out,
        "Generated from the `{}` mapper; do not edit by hand. Regenerate with \
         `{REGENERATE_COMMAND}` (see [README](README.md) for the conventions).\n",
        kind.label()
    );
    let _ = writeln!(out, "- Block type: `--block-type {}`.", kind.label());
    if reference.raw_v2 {
        out.push_str(
            "- Select `--evm-raw-v2` on creation and every resume. This requires Extended blocks and includes failed transactions. All 25 tables belong to a dedicated root. See [EVM v1](evm.md) for the default inventory.\n\
             - Use block identity, `tx_position` and `call_position` to identify a transaction frame. Use block identity and `system_call_index` for system frames. Positions are zero-based. Include `stream_ordinal` on non-final streams.\n\
             - Use `logs` for receipt events. Both frame log tables preserve original executions, including reverted entries. A failed transaction can still commit selected state changes.\n"
        );
    } else if kind == ChainKind::Evm {
        out.push_str("- For the complete Extended inventory, see [EVM raw v2](evm-v2.md).\n");
    }
    let _ = write!(
        out,
        "- Byte encoding: `{encoding}` ({}), fixed for this chain {}.",
        encoding_description(&reference.encoding),
        encoding_fixed_since(kind)
    );
    out.push('\n');
    // In order of first appearance: `block_id` makes `string` first.
    let mut encoded_types: Vec<String> = Vec::new();
    for column in reference.tables.iter().flat_map(|table| &table.columns) {
        let encoded_type = format!("`{}` ({encoding})", delta_type_name(&column.data_type));
        if column.encoded
            && !is_text_id(kind, &column.name)
            && !encoded_types.contains(&encoded_type)
        {
            encoded_types.push(encoded_type);
        }
    }
    // A family whose only encoded columns are its text ids (SEC) has none.
    if !encoded_types.is_empty() {
        let _ = writeln!(
            out,
            "- Columns typed {} hold binary values written as text in that encoding.",
            encoded_types.join(" or ")
        );
    }
    let _ = writeln!(
        out,
        "- `fork_step` and `stream_ordinal` are listed where they sit on non-final streams \
         (`--final-blocks-only=false`); with the default `--final-blocks-only=true` they \
         are absent."
    );
    if profile.nullable_timestamps {
        let _ = writeln!(
            out,
            "- Blocks may lack a timestamp, so the canonical `timestamp` is nullable. The \
             `date` partition of such a row is its routing day, the last known block time."
        );
    }
    let _ = writeln!(
        out,
        "- Types are the Delta types of the data files; [Delta type mapping](#delta-type-mapping) \
         lists how each mapper column gets its type."
    );
    for note in chain_notes(kind) {
        let _ = writeln!(out, "- {note}");
    }

    out.push_str(
        "\n## Tables\n\n\
         | Table | Columns (without `fork_step`, `stream_ordinal`) | Written |\n\
         |---|---|---|\n",
    );
    for table in &reference.tables {
        let _ = writeln!(
            out,
            "| [`{name}`](#{name}) | {} | {} |",
            table.column_count_without_non_final_columns(),
            table_condition(table).as_deref().unwrap_or("Always."),
            name = table.name,
        );
    }

    for table in &reference.tables {
        let _ = writeln!(out, "\n## `{}`\n", table.name);
        let mut paragraphs = Vec::new();
        if let Some(condition) = table_condition(table) {
            paragraphs.push(condition);
        }
        if reference.raw_v2 && table.name == "system_keccak_preimages" {
            paragraphs.push("Keccak pairs recorded in system frames. Join to `system_calls` by block identity and `system_call_index`.".to_string());
        } else if let Some(description) = table_description(kind, &table.name) {
            paragraphs.push(description.to_string());
        }
        if let Some(same_as) = &table.same_as {
            paragraphs.push(format!("Same columns as `{same_as}`."));
        }
        for paragraph in paragraphs {
            let _ = writeln!(out, "{paragraph}\n");
        }
        out.push_str(
            "| Column | Type | Nullable | Description |\n\
             |---|---|---|---|\n",
        );
        for column in &table.columns {
            let encoded = if is_text_id(kind, &column.name) {
                " (decimal)".to_string()
            } else if column.encoded {
                format!(" ({encoding})")
            } else {
                String::new()
            };
            let description = column_description(kind, &table.name, &column.name)
                .or_else(|| {
                    if reference.raw_v2 {
                        raw_v2_description(&table.name, &column.name)
                    } else {
                        None
                    }
                })
                .map(|description| format!(" {} ", escape_cell(description)))
                .unwrap_or_else(|| " ".to_string());
            let partition = if column.conversions.contains(&Conversion::Partition) {
                " (partition)"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "| `{}` | `{}`{encoded}{partition} | {} |{description}|",
                column.name,
                delta_type_name(&column.data_type),
                if column.nullable { "yes" } else { "no" },
            );
        }
    }
    render_mapping(reference, &mut out);
    out
}

/// One row of a chain's type mapping: every column that goes through the
/// same conversion from the same Arrow type to the same Delta type.
struct MappingRow {
    source: String,
    delta: String,
    conversion: Conversion,
    /// `(column, tables)` in order of first appearance.
    columns: Vec<(String, Vec<String>)>,
}

/// The rows of a chain's type mapping, in [`Conversion`] order, then by first
/// appearance.
fn mapping_rows(reference: &ChainReference) -> Vec<MappingRow> {
    let mut rows: Vec<MappingRow> = Vec::new();
    for table in &reference.tables {
        for column in &table.columns {
            for conversion in &column.conversions {
                let (source, delta) = if *conversion == Conversion::Partition {
                    ("date".to_string(), "partition column".to_string())
                } else {
                    (
                        type_name(&column.source_type),
                        delta_type_name(&column.data_type),
                    )
                };
                let row = match rows.iter_mut().find(|row| {
                    row.conversion == *conversion && row.source == source && row.delta == delta
                }) {
                    Some(row) => row,
                    None => {
                        rows.push(MappingRow {
                            source,
                            delta,
                            conversion: *conversion,
                            columns: Vec::new(),
                        });
                        rows.last_mut().expect("just pushed")
                    }
                };
                match row
                    .columns
                    .iter_mut()
                    .find(|(name, _)| *name == column.name)
                {
                    Some((_, tables)) => tables.push(table.name.clone()),
                    None => row
                        .columns
                        .push((column.name.clone(), vec![table.name.clone()])),
                }
            }
        }
    }
    rows.sort_by_key(|row| row.conversion);
    rows
}

fn render_mapping(reference: &ChainReference, out: &mut String) {
    let every_table: Vec<&str> = reference.tables.iter().map(|t| t.name.as_str()).collect();
    out.push_str(
        "\n## Delta type mapping\n\n\
         The mapper builds Arrow types; every flush maps them onto the Delta types above \
         once, with checked casts, before anything is written (#643, \
         `firehose_parquet::delta::types`). Columns that are not listed are built with \
         their Delta type. A column is listed with its tables unless every table has it \
         (`stream_ordinal` on non-final streams only).\n\n\
         | Mapper Arrow type | Delta type | Conversion | Columns |\n\
         |---|---|---|---|\n",
    );
    for row in mapping_rows(reference) {
        let columns: Vec<String> = row
            .columns
            .iter()
            .map(|(column, tables)| {
                let missing: Vec<String> = every_table
                    .iter()
                    .filter(|table| !tables.iter().any(|t| t == *table))
                    .map(|table| format!("`{table}`"))
                    .collect();
                if missing.is_empty() {
                    format!("`{column}`")
                } else if missing.len() <= 2 && missing.len() < tables.len() {
                    format!("`{column}` (every table but {})", missing.join(" and "))
                } else {
                    let tables: Vec<String> = tables.iter().map(|t| format!("`{t}`")).collect();
                    format!("`{column}` ({})", tables.join(", "))
                }
            })
            .collect();
        let delta = if row.conversion == Conversion::Partition {
            row.delta.clone()
        } else {
            format!("`{}`", row.delta)
        };
        let source = if row.conversion == Conversion::Partition {
            format!("`{}` column (`Date32`)", row.source)
        } else {
            format!("`{}`", row.source)
        };
        let _ = writeln!(
            out,
            "| {source} | {delta} | {} | {} |",
            escape_cell(row.conversion.rule()),
            escape_cell(&columns.join("; ")),
        );
    }
    out.push_str(
        "\n### `decimal(20,0)` columns\n\n\
         The `UInt64` columns stored as `decimal(20,0)` instead of a checked `long` \
         (`ChainProfile::decimal_columns` in `blocks/src/chain.rs`). Every other `UInt64` \
         column is bounded by its protocol.\n\n",
    );
    let mut decimals = reference.decimal_columns().peekable();
    if decimals.peek().is_none() {
        out.push_str("None: every `UInt64` column of this chain is a checked `long`.\n");
        return;
    }
    out.push_str("| Column | Why not a checked `long` |\n|---|---|\n");
    for decimal in decimals {
        let _ = writeln!(
            out,
            "| `{}.{}` | {} |",
            decimal.table,
            decimal.column,
            escape_cell(decimal.reason)
        );
    }
}

/// `` `a`, `b` and `c` ``.
fn code_list(names: &[&str]) -> String {
    let names: Vec<String> = names.iter().map(|name| format!("`{name}`")).collect();
    match names.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        _ => names.concat(),
    }
}

/// `` `(block_num, block_index)` ``.
fn key_tuple(key: &[&str]) -> String {
    format!("`({})`", key.join(", "))
}

/// The daily tables live alongside their block sources. Keep their index,
/// version, key and five-column Markdown schema in the same format as the
/// other Core tables so catalog generators can read the whole tier.
const DAILY_SOURCES: [(&str, &[&str]); 2] = [
    (
        "erc20_balances",
        &["address", "contract_address", "valid_from"],
    ),
    ("native_balances", &["address", "valid_from"]),
];

fn render_daily(source: &str, key: &[&str], out: &mut String) {
    let erc20 = source == "erc20_balances";
    let asset = if erc20 {
        "ERC-20 token"
    } else {
        "native asset"
    };
    let _ = writeln!(
        out,
        "\n## `{source}_daily`\n\n\
         Closing {asset} balances for completed UTC days. Each row spans consecutive days with the same last observed balance.\n\n\
         - Decoder version: {}.\n\
         - Key: {}.\n\
         - Written by `fireparq derive daily` from [`{source}`](#{source}) in the same Core root.\n\
         - Files are unpartitioned. Rows are ordered by `{} DESC`.\n\n\
         | Column | Type | Nullable | From | Description |\n\
         |---|---|---|---|---|",
        daily::VERSION,
        key_tuple(key),
        key.join(", ")
    );
    for (column, ty) in daily::columns(erc20) {
        let description = match column {
            "address" => "Account whose balance was observed, in lowercase 0x hex.",
            "contract_address" => "ERC-20 token contract, in lowercase 0x hex.",
            "amount" => "Absolute balance in raw units, as an exact unsigned decimal integer.",
            "valid_from" => "First UTC date with this closing balance, inclusive.",
            "valid_to" => "First UTC date after this run, exclusive. An ongoing interval ends at `9999-12-31`.",
            "block_num" => "Block of the closing observation that began the interval.",
            "timestamp" => "UTC block time of the closing observation that began the interval.",
            _ => panic!("missing daily balance description for {column}"),
        };
        let field = match column {
            "valid_from" | "valid_to" => "date",
            _ => column,
        };
        let _ = writeln!(
            out,
            "| `{column}` | `{ty}` | no | `{source}.{field}` | {description} |"
        );
    }
    let _ = writeln!(
        out,
        "\n### Rules of `{source}_daily`\n\n\
         - The highest block number observed for the account and asset each day supplies its close. An explicit zero is a balance.\n\
         - Carry the previous close across quiet days. A missing observation before the first known balance leaves it unknown.\n\
         - Query `valid_from <= day AND day < valid_to` within [published coverage](../derived-tables.md#daily-balance-intervals)."
    );
}

/// The reference of one tier of derived tables: per table its decoder
/// version, key, source, columns and rules, all from its specification.
fn render_derived(reference: &DerivedReference) -> String {
    let label = reference.kind.label();
    let encoding = reference.kind.default_bytes_encoding();
    let mut out = generated_notice();

    let _ = writeln!(out, "\n# {} tables\n", reference.title());
    let _ = writeln!(
        out,
        "Generated from the table specifications of `fireparq derive` \
         (`fireparq_derive::tables` in `derive/src/tables/`); do not edit by hand. Regenerate \
         with `{REGENERATE_COMMAND}` (see [README](README.md) for the conventions).\n"
    );
    let _ = writeln!(
        out,
        "- Written by `{command}` into a root of its own (`--output`), from the tables of a \
         lake that `fireparq build --block-type {label}` wrote ([{label}.md]({label}.md)). \
         `fireparq build` writes none of these tables.",
        command = reference.command()
    );
    if reference.tier == Tier::Core {
        out.push_str(
            "- `fireparq derive daily` adds two unpartitioned, account-sorted interval tables to this Core root. Read balances only through the last completed UTC day in each table's [coverage](../derived-tables.md#daily-balance-intervals).\n\
             - The following layout and block identity rules describe the four tables written by `fireparq derive core`.\n"
        );
    }
    let _ = writeln!(
        out,
        "- Each table is a Delta table, `<output>/<table>/`, partitioned by `date`: its data \
         files hold every other column. Read it through its log."
    );
    let _ = writeln!(
        out,
        "- A run creates each table it derives, whether the lake holds a row of it or not: \
         a table without a row is a Delta log that names no data file."
    );
    let _ = writeln!(
        out,
        "- Types are Delta types. Byte values (hashes, addresses) are `string`: `{}` ({}), as \
         in the source lake.",
        encoding_label(&encoding),
        encoding_description(&encoding)
    );
    if reference
        .tables
        .iter()
        .any(|spec| spec.columns.iter().any(|column| !column.form.is_empty()))
    {
        let _ = writeln!(
            out,
            "- A name in parentheses after a type says how the value is written: `hex` is \
             bytes as text, and a Solidity integer type (`uint160`, `int24`) is the number an \
             event's parameter holds, as exact decimal text where the column is a `string`: \
             no leading zeros, `-` before a negative number."
        );
    }
    if reference.tier == Tier::Protocols {
        out.push_str(
            "- An array's type annotation applies to each element. Arrays and structs preserve ABI order and have no null elements or fields. In Balancer V3's structs, address fields use hex and `token_type` is a `uint8`.\n\
             - Each signature has one table across all emitters. Aerodrome's `Mint` shares Uniswap V2's table. Kyber Elastic's `Swap`, `Mint`, `Burn`, `Flash`, `Initialize` and `PoolCreated` share Uniswap V3's tables.\n"
        );
    }
    if reference.tier == Tier::Core {
        out.push_str("- The balance tables require `--balances-endpoint`. `Extended.*` denotes the upstream projection of the original Extended block. Its number, hash and time must match the lake. A missing observation says nothing about the balance. An observed zero is a row.\n");
    }
    // Which canonical columns the tables have, when they all have the same.
    let canonical = |spec: &TableSpec| -> Vec<&'static str> {
        CANONICAL_COLUMNS
            .into_iter()
            .filter(|name| *name == PARTITION.name || spec.column(name).is_some())
            .collect()
    };
    if let Some((first, rest)) = reference.tables.split_first() {
        let have = canonical(first);
        if rest.iter().all(|spec| canonical(spec) == have) {
            let lack: Vec<&str> = CANONICAL_COLUMNS
                .into_iter()
                .filter(|name| !have.contains(name))
                .collect();
            let _ = writeln!(
                out,
                "- Of the canonical block identity columns of a `fireparq build` table, these \
                 tables have {}, and not {}: join the source lake's `blocks` on `block_num` for \
                 those.",
                code_list(&have),
                code_list(&lack)
            );
        }
    }
    let _ = writeln!(
        out,
        "- **From** is the source column a value comes from, `<table>.<column>` of the source \
         lake; the table's rules say what happens to it on the way."
    );
    let _ = writeln!(
        out,
        "- Rows are in the order of the source table they are derived from, and a table's key \
         is unique."
    );
    let _ = writeln!(
        out,
        "- A table's decoder version is the version of its rules. All rows of a date are of \
         one version, and a higher version rebuilds the table date by date; see \
         [Derived tables](../derived-tables.md)."
    );

    out.push_str(
        "\n## Tables\n\n\
         | Table | Decoder version | Key | Columns | Derived from |\n\
         |---|---|---|---|---|\n",
    );
    for spec in &reference.tables {
        let _ = writeln!(
            out,
            "| [`{name}`](#{name}) | {} | {} | {} | {} |",
            spec.decoder_version,
            key_tuple(spec.key),
            spec.columns.len() + 1,
            if spec.needs_extended_stream() {
                "`blocks` and Extended Firehose blocks".to_owned()
            } else {
                code_list(&spec.sources().map(|source| source.name).collect::<Vec<_>>())
            },
            name = spec.name,
        );
    }
    if reference.tier == Tier::Core {
        for (source, key) in DAILY_SOURCES {
            let _ = writeln!(
                out,
                "| [`{source}_daily`](#{source}_daily) | {} | {} | {} | `{source}` |",
                daily::VERSION,
                key_tuple(key),
                daily::columns(source == "erc20_balances").len()
            );
        }
    }

    for spec in &reference.tables {
        let _ = writeln!(out, "\n## `{}`\n", spec.name);
        let _ = writeln!(out, "{}\n", spec.description);
        let _ = writeln!(out, "- Decoder version: {}.", spec.decoder_version);
        let _ = writeln!(out, "- Key: {}.", key_tuple(spec.key));
        if spec.needs_extended_stream() {
            out.push_str("- Derived from final Extended EVM blocks using the pinned [substreams-evm-balances projections](https://github.com/pinax-network/substreams-evm-balances/tree/df854c56d762e4c4c4ef7ee7d1553a2bf8a0f8a4). Each block can produce zero or more rows.\n");
        } else {
            let _ = writeln!(
                out,
                "- Derived from `{driver}`, at most one row from each of its rows, joined to \
             `{lookup}` on `block_num` and `{driver}.tx_index` = `{lookup}.{}`.",
                spec.lookup.key.join(", "),
                driver = spec.driver.name,
                lookup = spec.lookup.name,
            );
        }
        for source in spec.sources() {
            let columns: Vec<&str> = source.columns.iter().map(|column| column.name).collect();
            let _ = writeln!(
                out,
                "- Columns read of `{}`: {}.",
                source.name,
                code_list(&columns)
            );
        }
        let pushdown: Vec<String> = spec
            .pushdown
            .iter()
            .map(|predicate| format!("`{predicate}`"))
            .collect();
        if !pushdown.is_empty() {
            let _ = writeln!(
                out,
                "- Pushed into the read of `{}`: {}.",
                spec.driver.name,
                pushdown.join(" AND ")
            );
        }
        out.push_str(
            "\n| Column | Type | Nullable | From | Description |\n\
             |---|---|---|---|---|\n",
        );
        for column in spec.columns {
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | `{}` | {} |",
                column.name,
                derived_type_cell(column),
                if column.nullable { "yes" } else { "no" },
                column.source,
                escape_cell(column.description),
            );
        }
        let _ = writeln!(
            out,
            "| `{}` | `{}` (partition) | {} | {} | {} |",
            PARTITION.name,
            PARTITION.ty.delta_name(),
            if PARTITION.nullable { "yes" } else { "no" },
            PARTITION.source,
            escape_cell(PARTITION.description),
        );
        let _ = writeln!(out, "\n### Rules of `{}`\n", spec.name);
        for rule in spec.rules {
            let _ = writeln!(out, "- {rule}");
        }
    }
    if reference.tier == Tier::Core {
        for (source, key) in DAILY_SOURCES {
            render_daily(source, key, &mut out);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{antelope, beacon, bitcoin, cosmos, evm, hypercore, near, sec, solana};

    /// The first line where `committed` and `rendered` differ, for the failure message.
    fn first_difference(committed: &str, rendered: &str) -> String {
        let mut committed_lines = committed.lines();
        let mut rendered_lines = rendered.lines();
        for line in 1.. {
            match (committed_lines.next(), rendered_lines.next()) {
                (Some(a), Some(b)) if a == b => continue,
                (None, None) => break,
                (a, b) => {
                    return format!(
                        "line {line}: committed {:?}, rendered {:?}",
                        a.unwrap_or("<end of file>"),
                        b.unwrap_or("<end of file>")
                    )
                }
            }
        }
        "trailing whitespace differs".to_string()
    }

    /// Modeled on the `.env.example` drift test: the committed reference must be
    /// exactly what the code renders.
    #[test]
    fn committed_schema_docs_match_the_code() {
        let dir = docs_dir();
        let rendered = render_all().expect("render the schema reference");
        let mut problems = Vec::new();
        for doc in &rendered {
            let path = dir.join(&doc.file_name);
            match std::fs::read_to_string(&path) {
                Ok(committed) => {
                    let committed = committed.replace("\r\n", "\n");
                    if committed != doc.contents {
                        problems.push(format!(
                            "{} is out of date ({})",
                            doc.file_name,
                            first_difference(&committed, &doc.contents)
                        ));
                    }
                }
                Err(err) => problems.push(format!("{} is missing ({err})", doc.file_name)),
            }
        }
        let expected: BTreeSet<&str> = rendered.iter().map(|d| d.file_name.as_str()).collect();
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.ends_with(".md") && !expected.contains(name.as_str()) {
                    problems.push(format!("{name} is not generated by schema_docs; delete it"));
                }
            }
        }
        assert!(
            problems.is_empty(),
            "docs/schemas does not match the mapper schemas and the derived tables' \
             specifications; run `{REGENERATE_COMMAND}` and commit the result:\n  {}",
            problems.join("\n  ")
        );
        // Both kinds of reference are among what was compared.
        for file in [
            "README.md",
            "evm.md",
            "evm-v2.md",
            "evm-core.md",
            "evm-protocols.md",
        ] {
            assert!(expected.contains(file), "{file} is not rendered");
        }
    }

    /// The Conventions type list names every leaf Delta type the references
    /// use, so a type that a new column brings cannot drift out of it.
    #[test]
    fn conventions_list_every_delta_type() {
        fn leaves(data_type: &DataType, out: &mut BTreeSet<String>) {
            match data_type {
                DataType::List(item) => leaves(item.data_type(), out),
                DataType::Struct(fields) => {
                    for field in fields {
                        leaves(field.data_type(), out);
                    }
                }
                other => {
                    out.insert(delta_type_name(other));
                }
            }
        }
        let references = all_references().unwrap();
        let derived = derived_references().unwrap();
        let index = render_index(&references, &derived);
        let list = index
            .split("- Types are Delta Lake types")
            .nth(1)
            .and_then(|rest| rest.split(". Delta has no").next())
            .expect("the Conventions type list");
        let mut types = BTreeSet::new();
        for reference in &references {
            for table in &reference.tables {
                for column in &table.columns {
                    leaves(&column.data_type, &mut types);
                }
            }
        }
        // The derived tables' types are Delta types of the same list.
        let mut derived_types = BTreeSet::new();
        for spec in derived.iter().flat_map(|reference| &reference.tables) {
            for column in spec.columns.iter().chain([&PARTITION]) {
                leaves(&file_type(column.ty), &mut derived_types);
            }
        }
        assert_eq!(
            derived_types.iter().map(String::as_str).collect::<Vec<_>>(),
            ["boolean", "date", "long", "string", "timestamp"]
        );
        types.extend(derived_types);
        for name in types {
            assert!(
                list.contains(&format!("`{name}`")),
                "`{name}` is missing from the Conventions type list: {list}"
            );
        }
    }

    /// The rendered tables are exactly each mapper's `table_names()`, for the
    /// default options and with each table-selecting flag.
    #[test]
    fn rendered_tables_match_every_mapper_configuration() {
        let docs = render_all().expect("render the schema reference");
        for kind in ChainKind::ALL {
            let reference = chain_reference(kind).unwrap();
            let encoding = kind.default_bytes_encoding();
            for extended in [false, true] {
                for opt_in_tables in opt_in_selections() {
                    for with_votes in [false, true] {
                        let toggles = Toggles {
                            extended,
                            opt_in_tables,
                            with_votes,
                            ..Toggles::defaults(kind)
                        };
                        let mapper = kind.create_mapper(toggles.options(false, &encoding));
                        let rendered: Vec<&str> = reference
                            .tables
                            .iter()
                            .filter(|t| {
                                (extended || !t.extended_only)
                                    && (t.opt_in.is_none() || opt_in_tables.declares(&t.name))
                                    && (with_votes || !t.votes_only)
                            })
                            .map(|t| t.name.as_str())
                            .collect();
                        assert_eq!(rendered, mapper.table_names(), "{kind} {toggles:?}");
                    }
                }
            }

            let markdown = &docs
                .iter()
                .find(|doc| doc.file_name == format!("{}.md", kind.label()))
                .expect("a file per chain")
                .contents;
            for table in &reference.tables {
                assert!(
                    markdown.contains(&format!("\n## `{}`\n", table.name)),
                    "{kind}: {} has no section",
                    table.name
                );
            }
        }
    }

    /// The same table lists as the schema constants the cross-chain contract
    /// test counts (`schema_contract_tests::expected_table_count`).
    #[test]
    fn rendered_tables_match_the_schema_table_name_constants() {
        let names = |kind: ChainKind, keep: fn(&TableReference) -> bool| -> Vec<String> {
            chain_reference(kind)
                .unwrap()
                .tables
                .iter()
                .filter(|t| keep(t))
                .map(|t| t.name.clone())
                .collect()
        };
        let all = |_: &TableReference| true;
        let base = |t: &TableReference| !t.extended_only && !t.votes_only;
        let expect = |constants: &[&str]| -> Vec<String> {
            constants.iter().map(|name| name.to_string()).collect()
        };

        assert_eq!(
            names(ChainKind::Evm, all),
            expect(&evm::schema::EXTENDED_TABLE_NAMES)
        );
        assert_eq!(
            names(ChainKind::Evm, base),
            expect(&evm::schema::BASE_TABLE_NAMES)
        );
        let evm = chain_reference(ChainKind::Evm).unwrap();
        for (group, _) in OptInTables::ALL.groups() {
            let opt_in: Vec<String> = evm
                .tables
                .iter()
                .filter(|t| t.opt_in == Some(group))
                .map(|t| t.name.clone())
                .collect();
            assert_eq!(opt_in, expect(group.tables), "{}", group.flag);
        }
        assert_eq!(
            names(ChainKind::Solana, all),
            expect(&solana::schema::WITH_VOTES_TABLE_NAMES)
        );
        assert_eq!(
            names(ChainKind::Solana, base),
            expect(&solana::schema::BASE_TABLE_NAMES)
        );
        for (kind, constants) in [
            (ChainKind::Antelope, &antelope::schema::TABLE_NAMES[..]),
            (ChainKind::Beacon, &beacon::schema::TABLE_NAMES[..]),
            (ChainKind::Bitcoin, &bitcoin::schema::TABLE_NAMES[..]),
            (ChainKind::Cosmos, &cosmos::schema::TABLE_NAMES[..]),
            (ChainKind::Hypercore, &hypercore::schema::TABLE_NAMES[..]),
            (ChainKind::Near, &near::schema::TABLE_NAMES[..]),
            (ChainKind::Sec, &sec::schema::TABLE_NAMES[..]),
        ] {
            assert_eq!(names(kind, all), expect(constants), "{kind}");
            assert_eq!(names(kind, base), expect(constants), "{kind}");
        }
    }

    #[test]
    fn type_names_spell_out_nested_types() {
        use std::sync::Arc;
        let item = |data_type, nullable| Arc::new(Field::new("item", data_type, nullable));
        assert_eq!(
            type_name(&timestamp_millis_utc_type()),
            "Timestamp(Millisecond, \"UTC\")"
        );
        assert_eq!(
            type_name(&firehose_parquet::traits::enum_data_type()),
            "Dictionary(Int32, Utf8)"
        );
        assert_eq!(
            type_name(&DataType::List(item(DataType::UInt8, false))),
            "List<non-null UInt8>"
        );
        assert_eq!(
            type_name(&DataType::List(item(DataType::Utf8, true))),
            "List<Utf8>"
        );
        let fee = DataType::Struct(
            vec![
                Field::new("denom", DataType::Utf8, false),
                Field::new("memo", DataType::Utf8, true),
            ]
            .into(),
        );
        assert_eq!(
            type_name(&DataType::List(item(fee.clone(), false))),
            "List<non-null Struct<denom: non-null Utf8, memo: Utf8>>"
        );

        // The Delta names of the data file types.
        assert_eq!(
            delta_type_name(&firehose_parquet::traits::timestamp_micros_utc_type()),
            "timestamp"
        );
        assert_eq!(
            delta_type_name(&DataType::Decimal128(20, 0)),
            "decimal(20,0)"
        );
        assert_eq!(
            delta_type_name(&DataType::List(item(DataType::Int16, false))),
            "array<non-null short>"
        );
        assert_eq!(
            delta_type_name(&DataType::List(item(DataType::Decimal128(20, 0), true))),
            "array<decimal(20,0)>"
        );
        assert_eq!(
            delta_type_name(&DataType::List(item(fee, false))),
            "array<non-null struct<denom: non-null string, memo: string>>"
        );
        assert_eq!(
            delta_type_name(&DataType::Timestamp(
                arrow::datatypes::TimeUnit::Microsecond,
                None
            )),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None).to_string(),
            "a zone-less timestamp is not a Delta timestamp"
        );
    }

    /// HyperCore's column descriptions are the comments beside its fields in
    /// `blocks/src/hypercore/schema.rs`, word for word, and every HyperCore
    /// column has one.
    #[test]
    fn hypercore_schema_comments_are_the_column_descriptions() {
        let source = include_str!("hypercore/schema.rs");
        let reference = chain_reference(ChainKind::Hypercore).unwrap();
        for table in &reference.tables {
            for column in &table.columns {
                assert!(
                    column_description(ChainKind::Hypercore, &table.name, &column.name).is_some(),
                    "{}.{} has no description",
                    table.name,
                    column.name
                );
            }
        }
        let event_tables = hypercore::schema::EventTable::ALL.map(|table| table.name());
        for table in hypercore::schema::TABLE_NAMES {
            // The event tables select their columns from one catalogue.
            let function = if event_tables.contains(&table) {
                "pub fn event_fields(".to_string()
            } else {
                format!("pub fn {table}_schema(")
            };
            let start = source
                .find(&function)
                .unwrap_or_else(|| panic!("{function}"));
            let body = &source[start..];
            let body = &body[..body.find("\n}\n").expect("end of function")];
            let mut comment = Vec::new();
            let mut fields = 0;
            for line in body.lines().map(str::trim) {
                if let Some(text) = line.strip_prefix("// ") {
                    comment.push(text);
                } else if let Some(rest) = line.strip_prefix("Field::new(\"") {
                    let name = &rest[..rest.find('"').unwrap()];
                    let text = comment.join(" ");
                    comment.clear();
                    let event_table = hypercore::schema::EventTable::ALL
                        .into_iter()
                        .find(|event_table| event_table.name() == table);
                    if event_table.is_some_and(|event_table| !event_table.has_column(name)) {
                        continue;
                    }
                    let expected = column_description(ChainKind::Hypercore, table, name)
                        .unwrap_or_else(|| panic!("{table}.{name}"));
                    if text == "EXTRA_JSON_DESCRIPTION (the same in every table)." {
                        assert_eq!(expected, hypercore::schema::EXTRA_JSON_DESCRIPTION);
                    } else {
                        assert_eq!(text, expected, "{table}.{name}");
                    }
                    fields += 1;
                }
            }
            let table_reference = reference
                .tables
                .iter()
                .find(|t| t.name == table)
                .expect("a rendered table");
            assert_eq!(
                fields + CANONICAL_COLUMNS.len(),
                table_reference.column_count_without_non_final_columns(),
                "{table}"
            );
        }
    }

    /// Every chain file ends with its mapping: the partition column, the
    /// profile's `decimal(20,0)` columns with their reasons, and a row for
    /// every conversion its tables go through.
    #[test]
    fn every_chain_documents_its_delta_type_mapping() {
        for reference in all_references().unwrap() {
            let kind = reference.kind;
            let markdown = render_chain(&reference);
            assert!(markdown.contains("\n## Delta type mapping\n"), "{kind}");
            for decimal in reference.decimal_columns() {
                assert!(
                    markdown.contains(&format!(
                        "| `{}.{}` | {} |",
                        decimal.table, decimal.column, decimal.reason
                    )),
                    "{kind}: {decimal:?}"
                );
            }
            let rows = mapping_rows(&reference);
            let conversions: BTreeSet<Conversion> = rows.iter().map(|row| row.conversion).collect();
            for expected in [
                Conversion::CheckedLong,
                Conversion::LosslessInteger,
                Conversion::TimestampMicros,
                Conversion::Partition,
            ] {
                assert!(conversions.contains(&expected), "{kind}: {expected:?}");
            }
            assert_eq!(
                conversions.contains(&Conversion::Decimal),
                reference.decimal_columns().next().is_some(),
                "{kind}"
            );
            // Every converted column is in exactly the rows of its conversions.
            for table in &reference.tables {
                for column in &table.columns {
                    for conversion in &column.conversions {
                        assert!(
                            rows.iter().any(|row| row.conversion == *conversion
                                && row.columns.iter().any(|(name, tables)| {
                                    *name == column.name && tables.contains(&table.name)
                                })),
                            "{kind}: {}.{} {conversion:?}",
                            table.name,
                            column.name
                        );
                    }
                }
            }
        }
    }

    /// The Arrow type a data file of the raw lake holds a source column in:
    /// the workspace's Arrow 60 twin of `ColumnType::arrow`, which is
    /// delta-rs's Arrow 59.
    fn file_type(ty: fireparq_derive::tables::ColumnType) -> DataType {
        use fireparq_derive::tables::ColumnType;
        match ty {
            ColumnType::Long => DataType::Int64,
            ColumnType::String => DataType::Utf8,
            ColumnType::Boolean => DataType::Boolean,
            ColumnType::Timestamp => firehose_parquet::traits::timestamp_micros_utc_type(),
            ColumnType::Date => DataType::Date32,
            ColumnType::Array(item) => DataType::List(std::sync::Arc::new(Field::new(
                "element",
                file_type(item.column()),
                false,
            ))),
            ColumnType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|(name, ty)| Field::new(*name, file_type(ty.column()), false))
                    .collect(),
            ),
        }
    }

    /// Design §4.3: every source column a derived table's specification
    /// names exists in the EVM mapper's schema after `delta_types()`, the
    /// schema of the raw lake's data files, with the Delta type, the Arrow
    /// type and the nullability the specification reads it as. A raw column
    /// renamed or retyped without its derivations fails here.
    #[test]
    fn derived_source_columns_are_evm_mapper_columns_of_the_expected_type() {
        use firehose_parquet::traits::BlockMapper as _;

        // The raw lake a derivation reads: final blocks only, every extended
        // table, hex.
        let mut mapper = evm::mapper::EvmBlockMapper::new(true, false, EncodeBytes::Hex, true);
        let types = ChainKind::Evm.profile().delta_types();
        let schemas: std::collections::HashMap<String, arrow::datatypes::Schema> = mapper
            .flush()
            .unwrap()
            .into_iter()
            .map(|(table, batch)| {
                let data = types.data_schema(&table, &batch.schema()).unwrap();
                (table, data)
            })
            .collect();

        let mut read = Vec::new();
        for spec in fireparq_derive::tables::core() {
            assert_eq!(spec.family.label(), ChainKind::Evm.label(), "{}", spec.name);
            for source in spec.sources() {
                let schema = schemas
                    .get(source.name)
                    .unwrap_or_else(|| panic!("{}: no raw table {}", spec.name, source.name));
                // The partition column is no column of a data file.
                assert!(schema.field_with_name("date").is_err());
                for column in source.columns {
                    let context = format!("{} reads {}.{}", spec.name, source.name, column.name);
                    let field = schema
                        .field_with_name(column.name)
                        .unwrap_or_else(|_| panic!("{context}, which the mapper lacks"));
                    assert_eq!(
                        delta_type_name(field.data_type()),
                        column.ty.delta_name(),
                        "{context}"
                    );
                    assert_eq!(field.data_type(), &file_type(column.ty), "{context}");
                    assert_eq!(field.is_nullable(), column.nullable, "{context}");
                    read.push(format!("{}.{}", source.name, column.name));
                }
                // The in-block key is the maintenance job's row-order key.
                assert_eq!(
                    fireparq_maintenance::row_order::row_order_key(source.name),
                    Some(
                        source
                            .key
                            .iter()
                            .copied()
                            .map(fireparq_maintenance::row_order::KeyPart::Column)
                            .collect::<Vec<_>>()
                            .as_slice()
                    ),
                    "{}: the key of {}",
                    spec.name,
                    source.name
                );
            }
            // Every derived column comes from a column that is read.
            for column in spec.columns {
                assert!(
                    read.contains(&column.source.to_string())
                        || (spec.needs_extended_stream()
                            && column.source == format!("Extended.{}", column.name)),
                    "{}.{} comes from {}, which is not read",
                    spec.name,
                    column.name,
                    column.source
                );
            }
        }
        // 14 columns of `logs`, 15 of `calls`, 6 of `transactions` twice.
        // The two balance tables each read four identity/detail columns.
        assert_eq!(read.len(), 14 + 6 + 15 + 6 + 4 * 2);
        for (column, delta_type, nullable) in [
            ("logs.block_num", "long", false),
            ("logs.block_id", "string", false),
            ("logs.timestamp", "timestamp", false),
            ("logs.block_index", "long", false),
            ("logs.address", "string", false),
            ("logs.topic0", "string", true),
            ("logs.topic3", "string", true),
            ("logs.data", "string", true),
            ("calls.block_id", "string", false),
            ("calls.depth", "long", false),
            ("calls.call_type", "string", false),
            ("calls.value", "string", false),
            ("calls.state_reverted", "boolean", false),
            ("calls.begin_ordinal", "long", false),
            ("transactions.index", "long", false),
            ("transactions.to", "string", false),
            ("transactions.status", "string", false),
            ("transactions.begin_ordinal", "long", false),
        ] {
            assert!(read.contains(&column.to_string()), "{column} is read");
            let (table, name) = column.split_once('.').unwrap();
            let field = schemas[table].field_with_name(name).unwrap();
            assert_eq!(
                (
                    delta_type_name(field.data_type()).as_str(),
                    field.is_nullable()
                ),
                (delta_type, nullable),
                "{column}"
            );
        }

        // Generation makes the same check, and says what is wrong.
        let derived = derived_references().unwrap();
        assert_eq!(derived.len(), 2);
        let reference = &derived[0];
        assert_eq!(
            (
                reference.kind,
                reference.file_name().as_str(),
                reference.title().as_str()
            ),
            (ChainKind::Evm, "evm-core.md", "EVM core")
        );
        assert_eq!(
            reference.tables,
            fireparq_derive::tables::core().iter().collect::<Vec<_>>()
        );
        assert_eq!(reference.command(), "fireparq derive core");
        check_derived_sources(reference).unwrap();

        // The protocols tier's tables read the same two tables of the lake,
        // and are written by the job named as the tier is.
        let reference = &derived[1];
        assert_eq!(
            (
                reference.kind,
                reference.file_name().as_str(),
                reference.title().as_str()
            ),
            (ChainKind::Evm, "evm-protocols.md", "EVM protocols")
        );
        assert_eq!(
            reference.tables,
            fireparq_derive::tables::protocols()
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(reference.command(), "fireparq derive protocols");
        check_derived_sources(reference).unwrap();
    }

    /// A specification that reads a column the mapper does not write, or
    /// reads it in another type or nullability, fails generation.
    #[test]
    fn a_specification_that_misreads_a_source_column_fails_generation() {
        use fireparq_derive::tables::{Column, ColumnType, SourceColumn, SourceTable};

        let erc20 = fireparq_derive::tables::core()[0];
        let check = |spec: TableSpec| -> String {
            let reference = DerivedReference {
                family: spec.family,
                tier: spec.tier,
                kind: ChainKind::Evm,
                tables: vec![Box::leak(Box::new(spec))],
            };
            check_derived_sources(&reference)
                .expect_err("a misread source")
                .to_string()
        };
        // The specification, reading one column of one source table.
        let reading = |name: &'static str, column: SourceColumn| TableSpec {
            driver: SourceTable {
                name,
                columns: Box::leak(Box::new([column])),
                key: erc20.driver.key,
            },
            ..erc20
        };
        assert_eq!(
            check(reading(
                "logs",
                SourceColumn::required("token", ColumnType::String)
            )),
            "schema_docs: erc20_transfers reads `logs.token`, a column the evm mapper's `logs` \
             lacks"
        );
        assert_eq!(
            check(reading(
                "receipts",
                SourceColumn::required("block_num", ColumnType::Long)
            )),
            "schema_docs: erc20_transfers reads `receipts`, a table the evm mapper lacks"
        );
        assert_eq!(
            check(reading(
                "logs",
                SourceColumn::required("ordinal", ColumnType::String)
            )),
            "schema_docs: erc20_transfers reads `logs.ordinal` as `string` NOT NULL, and the evm \
             mapper writes it as `long` NOT NULL"
        );
        assert_eq!(
            check(reading(
                "logs",
                SourceColumn::required("topic1", ColumnType::String)
            )),
            "schema_docs: erc20_transfers reads `logs.topic1` as `string` NOT NULL, and the evm \
             mapper writes it as `string` (nullable)"
        );
        assert_eq!(
            check(reading(
                "logs",
                SourceColumn::nullable("address", ColumnType::String)
            )),
            "schema_docs: erc20_transfers reads `logs.address` as `string` (nullable), and the \
             evm mapper writes it as `string` NOT NULL"
        );
        // A derived column's own source.
        let from = |source: &'static str| -> TableSpec {
            let column: &'static [Column] = Box::leak(Box::new([Column {
                source,
                ..erc20.columns[0]
            }]));
            TableSpec {
                columns: column,
                ..erc20
            }
        };
        assert_eq!(
            check(from("logs.block_height")),
            "schema_docs: erc20_transfers.block_num reads `logs.block_height`, a column the evm \
             mapper's `logs` lacks"
        );
        assert_eq!(
            check(from("the block")),
            "schema_docs: the source of erc20_transfers.block_num is `the block`, not \
             `<table>.<column>`"
        );
    }

    /// The reference of the derived tables is their specifications, in full:
    /// every table with its decoder version and key, every column with its
    /// type, source and description, every rule.
    #[test]
    fn the_derived_reference_lists_every_table_column_source_and_rule() {
        let docs = render_all().expect("render the schema reference");
        let markdown = &docs
            .iter()
            .find(|doc| doc.file_name == "evm-core.md")
            .expect("the EVM core reference")
            .contents;
        assert!(markdown.starts_with(&generated_notice()));
        assert!(markdown.contains("\n# EVM core tables\n"));
        assert!(markdown.contains(
            "- Of the canonical block identity columns of a `fireparq build` table, these tables \
             have `block_num`, `block_id`, `timestamp` and `date`, and not `parent_num`, \
             `parent_id` and `lib_num`: join the source lake's `blocks` on `block_num` for \
             those."
        ));
        assert!(markdown.contains(
            "| [`erc20_transfers`](#erc20_transfers) | 1 | `(block_num, block_index)` | 15 | \
             `logs` and `transactions` |"
        ));
        assert!(markdown.contains(
            "| [`native_transfers`](#native_transfers) | 1 | `(block_num, tx_index, call_index)` \
             | 15 | `calls` and `transactions` |"
        ));
        let protocols = &docs
            .iter()
            .find(|doc| doc.file_name == "evm-protocols.md")
            .expect("the EVM protocols reference")
            .contents;
        assert!(protocols.starts_with(&generated_notice()));
        assert!(protocols.contains("\n# EVM protocols tables\n"));
        assert!(
            protocols.contains("- Written by `fireparq derive protocols` into a root of its own")
        );
        assert!(markdown.contains("- Written by `fireparq derive core` into a root of its own"));
        for tier in [protocols, markdown] {
            assert!(tier.contains(
                "- A run creates each table it derives, whether the lake holds a row of it or \
                 not: a table without a row is a Delta log that names no data file."
            ));
            assert!(!tier.contains("No release writes"));
        }
        // How a value is written follows its type, where the specification
        // says: nowhere in the core tier.
        assert!(protocols.contains(
            "\n| `sqrt_price_x96` | `string` (uint160) | no | `logs.data` | The pool's price after \
             the swap"
        ));
        assert!(protocols.contains("\n| `tick` | `long` (int24) | no | `logs.data` | "));
        assert!(protocols.contains("\n| `tx_hash` | `string` (hex) | no | `logs.tx_hash` | "));
        assert!(protocols.contains("\n| `block_num` | `long` | no | `logs.block_num` | "));
        assert!(protocols.contains("- A name in parentheses after a type says how the value"));
        assert!(!markdown.contains("A name in parentheses after a type"));
        assert!(!markdown.contains("` (hex) |"));
        assert!(protocols.contains(
            "| [`uniswap_v3_pool_evt_swap`](#uniswap_v3_pool_evt_swap) | 1 | `(block_num, \
             block_index)` | 19 | `logs` and `transactions` |"
        ));
        for spec in fireparq_derive::tables::all() {
            let markdown = match spec.tier {
                Tier::Core => markdown,
                Tier::Protocols => protocols,
            };
            let section = markdown
                .split(&format!("\n## `{}`\n", spec.name))
                .nth(1)
                .unwrap_or_else(|| panic!("{} has no section", spec.name));
            let section = section.split("\n## `").next().unwrap();
            assert!(section.starts_with(&format!("\n{}\n", spec.description)));
            assert!(section.contains(&format!("\n- Decoder version: {}.\n", spec.decoder_version)));
            assert!(section.contains(&format!("\n- Key: `({})`.\n", spec.key.join(", "))));
            for column in spec.columns {
                let ty = if column.form.is_empty() {
                    format!("`{}`", column.ty.delta_name())
                } else {
                    format!("`{}` ({})", column.ty.delta_name(), column.form)
                };
                assert!(
                    section.contains(&format!(
                        "\n| `{}` | {ty} | no | `{}` | {} |\n",
                        column.name, column.source, column.description
                    )),
                    "{}.{}",
                    spec.name,
                    column.name
                );
            }
            assert!(section.contains("\n| `date` | `date` (partition) | no | "));
            assert_eq!(
                section.matches("\n| `").count(),
                spec.columns.len() + 1,
                "{}: a row per column",
                spec.name
            );
            let rules = section
                .split(&format!("\n### Rules of `{}`\n\n", spec.name))
                .nth(1)
                .unwrap_or_else(|| panic!("{} has no rules", spec.name));
            let listed: Vec<&str> = rules
                .lines()
                .map(|line| line.strip_prefix("- ").expect("a rule per line"))
                .collect();
            assert_eq!(listed, spec.rules, "{}", spec.name);
            for source in spec.sources() {
                for column in source.columns {
                    assert!(
                        section
                            .lines()
                            .find(|line| line
                                .starts_with(&format!("- Columns read of `{}`: ", source.name)))
                            .is_some_and(|line| line.contains(&format!("`{}`", column.name))),
                        "{}: {}.{} is read",
                        spec.name,
                        source.name,
                        column.name
                    );
                }
            }
        }
        assert!(markdown.contains(
            "- Pushed into the read of `logs`: `topic0 = \
             '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'`.\n"
        ));
        assert!(markdown.contains(
            "- Pushed into the read of `calls`: `value <> '0'` AND `call_type IN ('CALL', \
             'CREATE')` AND `NOT status_failed` AND `NOT status_reverted` AND `NOT \
             state_reverted`.\n"
        ));
    }

    #[test]
    fn daily_balances_share_the_core_reference_and_use_unpartitioned_intervals() {
        let docs = render_all().expect("render the schema reference");
        let markdown = &docs
            .iter()
            .find(|doc| doc.file_name == "evm-core.md")
            .unwrap()
            .contents;
        for (source, key) in DAILY_SOURCES {
            let name = format!("{source}_daily");
            let erc20 = source == "erc20_balances";
            let columns = daily::columns(erc20);
            assert!(markdown.contains(&format!(
                "| [`{name}`](#{name}) | {} | {} | {} | `{source}` |",
                daily::VERSION,
                key_tuple(key),
                columns.len()
            )));
            let section = markdown
                .split(&format!("\n## `{name}`\n"))
                .nth(1)
                .unwrap()
                .split("\n## ")
                .next()
                .unwrap();
            assert!(section.contains(&format!("- Key: {}.", key_tuple(key))));
            assert!(!section.contains("(partition)"));
            assert_eq!(section.contains("`contract_address`"), erc20);
            let spec = fireparq_derive::tables::all()
                .find(|spec| spec.name == source)
                .unwrap();
            let rows: Vec<_> = section
                .lines()
                .filter(|line| line.starts_with("| `"))
                .collect();
            assert_eq!(rows.len(), columns.len());
            for ((field, ty), row) in columns.into_iter().zip(rows) {
                assert!(row.starts_with(&format!("| `{field}` | `{ty}` | no | ")));
                if matches!(field, "valid_from" | "valid_to") {
                    assert_eq!(ty, "date");
                } else {
                    let input = spec.column(field).expect("column in the per-block table");
                    assert_eq!(ty, input.ty.delta_name());
                    assert!(!input.nullable);
                }
            }
        }
    }

    /// Keep the compact Core catalog in the repository README aligned with
    /// the generated reference used by both dataset browsers.
    #[test]
    fn readme_lists_every_core_key_and_column() {
        let readme = include_str!("../../README.md");
        let check = |name: &str, key: &[&str], columns: &[&str]| {
            let link = format!("| [`{name}`](docs/schemas/evm-core.md#{name}) | ");
            let row = readme
                .lines()
                .find_map(|line| line.strip_prefix(&link))
                .unwrap_or_else(|| panic!("README lacks the {name} schema"));
            let (listed_key, rest) = row.split_once(" | ").expect("key and other columns");
            let names = |fields: &[&str]| {
                fields
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            assert_eq!(listed_key, names(key), "{name} key");
            let others: Vec<_> = columns
                .iter()
                .copied()
                .filter(|c| !key.contains(c))
                .collect();
            assert_eq!(
                rest,
                format!("{} |", names(&others)),
                "{name} other columns"
            );
        };
        for spec in fireparq_derive::tables::all().filter(|spec| spec.tier == Tier::Core) {
            let columns: Vec<_> = spec
                .columns
                .iter()
                .chain([&PARTITION])
                .map(|c| c.name)
                .collect();
            check(spec.name, spec.key, &columns);
        }
        for (source, key) in DAILY_SOURCES {
            let columns: Vec<_> = daily::columns(source == "erc20_balances")
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            check(&format!("{source}_daily"), key, &columns);
        }
    }

    /// The index lists the derived tables under their own heading, apart
    /// from the families `--block-type` selects, and the conventions that
    /// hold for `build` output only say so.
    #[test]
    fn the_index_keeps_derived_tables_apart_from_the_build_conventions() {
        let docs = render_all().expect("render the schema reference");
        let index = &docs[0].contents;
        assert_eq!(docs[0].file_name, "README.md");
        let at = |text: &str| {
            index
                .find(text)
                .unwrap_or_else(|| panic!("the index lacks {text:?}"))
        };
        let chains = at("| Chain | `--block-type` | Tables | Byte encoding | Reference |");
        let derived = at("\n## Derived tables\n");
        let conventions = at("\n## Conventions\n");
        assert!(chains < derived && derived < conventions);
        assert!(index[chains..derived]
            .contains("| EVM raw v2 | `evm` | 25 | `hex` | [evm-v2.md](evm-v2.md) |"));
        let row = at(
            "| EVM core | `fireparq derive core` | a lake of `--block-type evm` \
             ([evm.md](evm.md)) plus Extended Firehose blocks for balances | 4 | [evm-core.md](evm-core.md) |\n",
        );
        assert!(derived < row && row < conventions);
        let protocols = at(
            "| EVM protocols | `fireparq derive protocols` | a lake of `--block-type evm` \
             ([evm.md](evm.md)) | 80 | [evm-protocols.md](evm-protocols.md) |\n",
        );
        assert!(row < protocols && protocols < conventions);
        assert!(!index[chains..derived].contains("evm-protocols"));
        assert_eq!(index.matches("](evm-protocols.md)").count(), 1);
        // No derived table is a row of the `--block-type` table.
        assert!(!index[chains..derived].contains("evm-core"));
        assert!(!index[chains..derived].contains("derive"));
        assert_eq!(index.matches("](evm-core.md)").count(), 2);
        assert!(index.contains("| EVM core | `fireparq derive daily` | Core balance observations and finalized lake coverage | 2 | [evm-core.md](evm-core.md) |"));

        // What is true of `build` output only is said of it only.
        assert!(index.starts_with(&format!(
            "{}\n# Output schema reference\n\nThe reference for each chain family and dataset version lists every table \
             `fireparq build` writes",
            generated_notice()
        )));
        at(
            "- Each table of `fireparq build` is a Delta table, one directory directly below the \
             dataset root, which is `build --output` as given",
        );
        at(
            "- Every table of `fireparq build` starts with the canonical block identity columns \
             `block_num`, `block_id`, `parent_num`, `parent_id`, `lib_num`, `timestamp` and \
             `date`",
        );
        at("`<table>/date=YYYY-MM-DD/*.parquet` (`part-*.parquet` in a table of `fireparq build`)");
        assert!(!index.contains("- Every table starts with"));
        assert!(!index.contains("- Each table is a Delta table"));
        // And what the derived tables do not share is said where they are
        // listed.
        let section = &index[derived..conventions];
        for text in [
            "a root of its own (`derive --output`)",
            "It does not start with the canonical block identity columns",
            "has no `fork_step` or `stream_ordinal`",
            "is not append-only",
        ] {
            assert!(section.contains(text), "{text}");
        }
    }

    /// A table `fireparq derive` creates has exactly the columns its
    /// reference documents: the same names, Delta types and nullability in
    /// the same order, the partition column last. The table's side is its
    /// first commit as it is on disk, the reference's the rows of the
    /// rendered page.
    #[tokio::test]
    async fn a_table_created_by_derive_has_exactly_the_documented_columns() {
        use fireparq_derive::table::{Output, SourceIdentity};

        // Read the actual Delta JSON, including nested types. All elements
        // and fields in the event schema are required.
        fn type_name(ty: &serde_json::Value) -> String {
            if let Some(primitive) = ty.as_str() {
                return primitive.to_owned();
            }
            match ty["type"].as_str().unwrap() {
                "array" => {
                    assert_eq!(ty["containsNull"], false);
                    format!("array<{}>", type_name(&ty["elementType"]))
                }
                "struct" => {
                    let fields = ty["fields"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|field| {
                            assert_eq!(field["nullable"], false);
                            format!(
                                "{}: {}",
                                field["name"].as_str().unwrap(),
                                type_name(&field["type"])
                            )
                        })
                        .collect::<Vec<_>>();
                    format!("struct<{}>", fields.join(", "))
                }
                _ => panic!("unknown derived type {ty}"),
            }
        }

        let docs = render_all().expect("render the schema reference");
        let reference = |file: &str| -> &String {
            &docs
                .iter()
                .find(|doc| doc.file_name == file)
                .unwrap_or_else(|| panic!("no {file}"))
                .contents
        };
        let dir = tempfile::tempdir().expect("a temporary directory");
        let root = dir.path().canonicalize().expect("a canonical path");
        let store =
            firehose_parquet::delta::store::DeltaStore::local(&root).expect("an absolute root");
        let output = Output::new(store, None);
        let source = SourceIdentity {
            chain: "eth-mainnet".to_owned(),
            block_type: "evm".to_owned(),
            table_id: "the-id-of-the-lake's-blocks-table".to_owned(),
        };
        for spec in fireparq_derive::tables::all() {
            let markdown = reference(&format!("evm-{}.md", spec.tier.label()));
            let section = markdown
                .split(&format!("\n## `{}`\n", spec.name))
                .nth(1)
                .unwrap_or_else(|| panic!("{} has no section", spec.name));
            let section = section.split("\n## `").next().unwrap();
            let documented: Vec<(String, String, bool)> = section
                .lines()
                .filter(|line| line.starts_with("| `"))
                .map(|line| {
                    let cells: Vec<&str> = line.split(" | ").collect();
                    let name = cells[0].trim_start_matches("| ").trim_matches('`');
                    // The Delta type, without what follows it in
                    // parentheses: `(partition)`, or how the value is written.
                    let ty = cells[1].split('`').nth(1).expect("a type in backticks");
                    let nullable = match cells[2] {
                        "no" => false,
                        "yes" => true,
                        other => panic!("{}: nullability {other:?}", spec.name),
                    };
                    (name.to_owned(), ty.to_owned(), nullable)
                })
                .collect();
            assert_eq!(documented.len(), spec.columns.len() + 1, "{}", spec.name);

            output
                .create(spec, &source)
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            let commit = std::fs::read_to_string(
                root.join(spec.name)
                    .join("_delta_log/00000000000000000000.json"),
            )
            .expect("the table's first commit");
            let metadata = commit
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("an action"))
                .find_map(|action| action.get("metaData").cloned())
                .expect("a metaData action");
            let schema: serde_json::Value =
                serde_json::from_str(metadata["schemaString"].as_str().expect("a schema"))
                    .expect("the schema as JSON");
            let created: Vec<(String, String, bool)> = schema["fields"]
                .as_array()
                .expect("fields")
                .iter()
                .map(|field| {
                    (
                        field["name"].as_str().expect("a name").to_owned(),
                        type_name(&field["type"]),
                        field["nullable"].as_bool().expect("nullability"),
                    )
                })
                .collect();
            assert_eq!(created, documented, "{}", spec.name);
            assert_eq!(
                metadata["partitionColumns"],
                serde_json::json!(["date"]),
                "{}",
                spec.name
            );
            assert_eq!(
                documented.last().map(|column| column.0.as_str()),
                Some("date")
            );
        }
    }
}
