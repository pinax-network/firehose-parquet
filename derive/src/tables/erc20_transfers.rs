//! `erc20_transfers`: the ERC-20 `Transfer` events of successful
//! transactions.
//!
//! An ERC-20 transfer is a receipt log with a fixed shape: the event
//! signature in `topic0`, the sender and the recipient as ABI-encoded
//! addresses in `topic1` and `topic2`, and the amount as one 32-byte word of
//! data. The raw lake's `logs` table has every receipt log as one row, with
//! its topics and data as `0x` hex text, so deriving a transfer needs no ABI
//! library: one text comparison, a few length checks, two slices and one
//! conversion to decimal ([`super::uint256`]).
//!
//! The rules are those of #720's decoder, row for row, and stricter than the
//! event signature alone. Three of them reject logs a looser decoder would
//! pass:
//!
//! - only logs of **successful transactions**: the raw `logs` table holds the
//!   receipt logs of every mapped transaction, whatever its status;
//! - exactly **three topics**: an ERC-721 transfer has the same signature
//!   and a fourth topic (the token id);
//! - addresses with their **twelve zero bytes** of ABI padding, in a log
//!   whose own address is 20 bytes and whose data is exactly one word. A log
//!   that is not is not truncated into a transfer.
//!
//! What stays: transfers of zero, mints (from the zero address), burns (to
//! it) and transfers to self are events a token emitted, and are rows.
//!
//! Every rejected candidate is counted under the first rule that rejected
//! it, so a rule that is too strict, or a chain with another habit, shows in
//! a run's output instead of in rows that are not there.

use std::sync::Arc;

use deltalake_core::arrow::array::{
    ArrayBuilder, ArrayRef, Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::arrow::error::ArrowError;

use super::decode::{batch, long, micros, text, Source};
use super::hex::Hex;
use super::uint256::{self, WordError, WORD_BYTES};
use super::{
    Column, ColumnType, Counters, DecodeError, Derivation, Family, Predicate, RowRef, SourceColumn,
    SourceTable, TableSpec, Tier, Transactions, SUCCEEDED, TRANSACTIONS,
};

/// `keccak256("Transfer(address,address,uint256)")`: `topic0` of every
/// ERC-20 (and ERC-721) transfer, as the raw lake writes it.
pub const TRANSFER_TOPIC: &str =
    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

/// Bytes of an address.
const ADDRESS_BYTES: usize = 20;

/// The zero bytes an ABI word holds before an address.
const PADDING_BYTES: usize = WORD_BYTES - ADDRESS_BYTES;

/// Characters of an address as text: `0x` and two digits per byte.
const ADDRESS_CHARS: usize = 2 + 2 * ADDRESS_BYTES;

/// The raw lake's receipt logs, as the rules read them. A log's topics
/// beyond its topic count are NULL, and so is empty data.
pub const LOGS: SourceTable = SourceTable {
    name: "logs",
    columns: &[
        SourceColumn::required("block_num", ColumnType::Long),
        SourceColumn::required("block_id", ColumnType::String),
        SourceColumn::required("timestamp", ColumnType::Timestamp),
        SourceColumn::required("tx_hash", ColumnType::String),
        SourceColumn::required("tx_index", ColumnType::Long),
        SourceColumn::required("log_index", ColumnType::Long),
        SourceColumn::required("block_index", ColumnType::Long),
        SourceColumn::required("address", ColumnType::String),
        SourceColumn::nullable("topic0", ColumnType::String),
        SourceColumn::nullable("topic1", ColumnType::String),
        SourceColumn::nullable("topic2", ColumnType::String),
        SourceColumn::nullable("topic3", ColumnType::String),
        SourceColumn::nullable("data", ColumnType::String),
        SourceColumn::required("ordinal", ColumnType::Long),
    ],
    key: &["block_index"],
};

/// A NOT NULL column of the table.
const fn column(
    name: &'static str,
    ty: ColumnType,
    source: &'static str,
    description: &'static str,
) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        form: "",
        source,
        description,
    }
}

/// The reasons a candidate is rejected for, in the order of the rules.
const REJECTS: [&str; 6] = [
    "tx_status",
    "topics",
    "address_length",
    "topic_length",
    "padding",
    "data_length",
];

/// A rule that rejected a candidate: its position in [`REJECTS`].
#[derive(Clone, Copy)]
enum Reject {
    TxStatus,
    Topics,
    AddressLength,
    TopicLength,
    Padding,
    DataLength,
}

/// The table.
pub const SPEC: TableSpec = TableSpec {
    name: "erc20_transfers",
    tier: Tier::Core,
    family: Family::Evm,
    decoder_version: 1,
    description: "ERC-20 `Transfer(address,address,uint256)` events of successful transactions: \
                  one row per receipt log of that exact shape, in the order of the source's \
                  `logs`.",
    key: &["block_num", "block_index"],
    columns: &[
        column(
            "block_num",
            ColumnType::Long,
            "logs.block_num",
            "Block number.",
        ),
        column(
            "block_id",
            ColumnType::String,
            "logs.block_id",
            "Hash of the block, copied from the source: `0x` and lowercase hex.",
        ),
        column(
            "timestamp",
            ColumnType::Timestamp,
            "logs.timestamp",
            "Block time, UTC, copied from the source (whole milliseconds, stored in \
             microseconds). Rows are in block order, never ordered by this.",
        ),
        column(
            "tx_hash",
            ColumnType::String,
            "logs.tx_hash",
            "Hash of the transaction that emitted the log.",
        ),
        column(
            "tx_index",
            ColumnType::Long,
            "logs.tx_index",
            "Position of the transaction in its block.",
        ),
        column(
            "log_index",
            ColumnType::Long,
            "logs.log_index",
            "Index of the log within its transaction (Firehose `Log.index`). It counts the logs \
             of reverted calls too, so it has gaps and is not unique within a block.",
        ),
        column(
            "block_index",
            ColumnType::Long,
            "logs.block_index",
            "Index of the log within its block: the JSON-RPC `logIndex`.",
        ),
        column(
            "ordinal",
            ColumnType::Long,
            "logs.ordinal",
            "Firehose execution ordinal of the log within its block. With `block_num` and \
             `tx_index` it orders the row against the `native_transfers` rows of its \
             transaction.",
        ),
        column(
            "contract_address",
            ColumnType::String,
            "logs.address",
            "The contract that emitted the event: the token.",
        ),
        column(
            "from",
            ColumnType::String,
            "logs.topic1",
            "Sender: the last 20 bytes of `topic1`, as `0x` and lowercase hex. The zero address \
             for a mint.",
        ),
        column(
            "to",
            ColumnType::String,
            "logs.topic2",
            "Recipient: the last 20 bytes of `topic2`, as `0x` and lowercase hex. The zero \
             address for a burn.",
        ),
        column(
            "amount",
            ColumnType::String,
            "logs.data",
            "Amount in the token's raw units: `data`, one 32-byte word, as an exact decimal \
             uint256 without leading zeros (`0` for zero).",
        ),
        column(
            "tx_from",
            ColumnType::String,
            "transactions.from",
            "Sender of the transaction.",
        ),
        column(
            "tx_to",
            ColumnType::String,
            "transactions.to",
            "Recipient of the transaction; for a contract-creation transaction, the contract it \
             created.",
        ),
    ],
    driver: LOGS,
    pushdown: &[Predicate::Equals {
        column: "topic0",
        value: TRANSFER_TOPIC,
    }],
    lookup: TRANSACTIONS,
    rules: &[
        "A candidate is a `logs` row whose `topic0` is \
         `0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef`, the signature of \
         `Transfer(address,address,uint256)`, compared as text. It is the one condition pushed \
         into the read of `logs`.",
        "`tx_status`: the row's transaction, the `transactions` row with the same `block_num` \
         and `index = tx_index`, has `status = 'SUCCEEDED'`. The raw `logs` table is not \
         filtered by transaction status.",
        "`topics`: `topic1` and `topic2` are set and `topic3` is NULL, exactly three topics. A \
         `Transfer` with four topics is an ERC-721 transfer, which has the same signature.",
        "`address_length`: `address` is 20 bytes.",
        "`topic_length`: `topic1` and `topic2` are 32 bytes each.",
        "`padding`: `topic1` and `topic2` each start with 12 zero bytes, as an ABI-encoded \
         address does. A topic that does not is not truncated to an address.",
        "`data_length`: `data` is exactly 32 bytes, one ABI word. NULL `data` is empty data.",
        "Transfers of zero, mints (`from` is the zero address), burns (`to` is the zero \
         address) and transfers to self are rows.",
        "A candidate whose transaction is not in `transactions` fails the date. So does an \
         `address`, `topic1`, `topic2` or `data` that is not `0x` hex, or a NULL in a column the \
         raw lake declares NOT NULL, once the rules reach it, that is, in a candidate no earlier \
         rule rejected. A candidate an earlier rule rejected is counted under that rule, whatever \
         the values it was not read for hold. No row is derived with a NULL in place of a value \
         the rules could not read.",
    ],
    rejects: &REJECTS,
    derivation: Derivation::Erc20Transfers,
};

/// The rules, with the rows derived since the last [`Rules::finish`].
pub(super) struct Rules {
    schema: SchemaRef,
    counters: Counters,
    block_num: Int64Builder,
    block_id: StringBuilder,
    timestamp: TimestampMicrosecondBuilder,
    tx_hash: StringBuilder,
    tx_index: Int64Builder,
    log_index: Int64Builder,
    block_index: Int64Builder,
    ordinal: Int64Builder,
    contract_address: StringBuilder,
    from: StringBuilder,
    to: StringBuilder,
    amount: StringBuilder,
    tx_from: StringBuilder,
    tx_to: StringBuilder,
}

impl Rules {
    pub(super) fn new() -> Self {
        Self {
            schema: SPEC.file_schema(),
            counters: Counters::new(&SPEC),
            block_num: Int64Builder::new(),
            block_id: StringBuilder::new(),
            timestamp: TimestampMicrosecondBuilder::new(),
            tx_hash: StringBuilder::new(),
            tx_index: Int64Builder::new(),
            log_index: Int64Builder::new(),
            block_index: Int64Builder::new(),
            ordinal: Int64Builder::new(),
            contract_address: StringBuilder::new(),
            from: StringBuilder::new(),
            to: StringBuilder::new(),
            amount: StringBuilder::new(),
            tx_from: StringBuilder::new(),
            tx_to: StringBuilder::new(),
        }
    }

    pub(super) fn counters(&self) -> &Counters {
        &self.counters
    }

    pub(super) fn buffered(&self) -> usize {
        self.block_num.len()
    }

    /// Derives the transfers among `logs`, rows of the source's `logs`.
    pub(super) fn decode(
        &mut self,
        logs: &RecordBatch,
        transactions: &dyn Transactions,
    ) -> Result<(), DecodeError> {
        let source = Source::new(&LOGS, logs);
        let block_num = source.long("block_num")?;
        let block_id = source.text("block_id")?;
        let timestamp = source.micros("timestamp")?;
        let tx_hash = source.text("tx_hash")?;
        let tx_index = source.long("tx_index")?;
        let log_index = source.long("log_index")?;
        let block_index = source.long("block_index")?;
        let address = source.text("address")?;
        let topic0 = source.text("topic0")?;
        let topic1 = source.text("topic1")?;
        let topic2 = source.text("topic2")?;
        let topic3 = source.text("topic3")?;
        let data = source.text("data")?;
        let ordinal = source.long("ordinal")?;

        let mut digits = [0u8; uint256::DIGITS];
        let mut sender = [0u8; ADDRESS_CHARS];
        let mut recipient = [0u8; ADDRESS_CHARS];
        for row in 0..logs.num_rows() {
            // The pushed-down condition, applied here too: a batch nothing
            // was filtered from derives the same rows. A log without topics
            // has a NULL `topic0`.
            if text(topic0, row) != Some(TRANSFER_TOPIC) {
                continue;
            }
            self.counters.candidates += 1;

            let at = || RowRef {
                table: LOGS.name,
                block_num: long(block_num, row),
                key: vec![("block_index", long(block_index, row))],
            };
            let null = |column: &'static str| DecodeError::Null { row: at(), column };
            let hex = |column: &'static str, value| {
                Hex::parse(value).map_err(|problem| DecodeError::hex(at(), column, problem, value))
            };

            let block = long(block_num, row).ok_or_else(|| null("block_num"))?;
            let tx = long(tx_index, row).ok_or_else(|| null("tx_index"))?;
            let transaction =
                transactions
                    .get(block, tx)
                    .ok_or_else(|| DecodeError::MissingTransaction {
                        row: at(),
                        tx_index: tx,
                    })?;
            if transaction.status != SUCCEEDED {
                self.reject(Reject::TxStatus);
                continue;
            }

            let (Some(from), Some(to), None) =
                (text(topic1, row), text(topic2, row), text(topic3, row))
            else {
                self.reject(Reject::Topics);
                continue;
            };

            let contract = text(address, row).ok_or_else(|| null("address"))?;
            if hex("address", contract)?.len() != ADDRESS_BYTES {
                self.reject(Reject::AddressLength);
                continue;
            }

            let from = hex("topic1", from)?;
            let to = hex("topic2", to)?;
            if from.len() != WORD_BYTES || to.len() != WORD_BYTES {
                self.reject(Reject::TopicLength);
                continue;
            }
            if !from.starts_with_zeros(PADDING_BYTES) || !to.starts_with_zeros(PADDING_BYTES) {
                self.reject(Reject::Padding);
                continue;
            }

            let Some(word) = text(data, row) else {
                self.reject(Reject::DataLength);
                continue;
            };
            let amount = match uint256::from_hex(word, &mut digits) {
                Ok(amount) => amount,
                Err(WordError::Length(_)) => {
                    self.reject(Reject::DataLength);
                    continue;
                }
                Err(WordError::Hex(problem)) => {
                    return Err(DecodeError::hex(at(), "data", problem, word))
                }
            };

            // Every value of the row before any is appended.
            let block_hash = text(block_id, row).ok_or_else(|| null("block_id"))?;
            let time = micros(timestamp, row).ok_or_else(|| null("timestamp"))?;
            let hash = text(tx_hash, row).ok_or_else(|| null("tx_hash"))?;
            let log = long(log_index, row).ok_or_else(|| null("log_index"))?;
            let index = long(block_index, row).ok_or_else(|| null("block_index"))?;
            let ord = long(ordinal, row).ok_or_else(|| null("ordinal"))?;

            self.block_num.append_value(block);
            self.block_id.append_value(block_hash);
            self.timestamp.append_value(time);
            self.tx_hash.append_value(hash);
            self.tx_index.append_value(tx);
            self.log_index.append_value(log);
            self.block_index.append_value(index);
            self.ordinal.append_value(ord);
            self.contract_address.append_value(contract);
            self.from.append_value(topic_address(from, &mut sender));
            self.to.append_value(topic_address(to, &mut recipient));
            self.amount.append_value(amount);
            self.tx_from.append_value(transaction.from);
            self.tx_to.append_value(transaction.to);
            self.counters.rows += 1;
        }
        Ok(())
    }

    fn reject(&mut self, reason: Reject) {
        self.counters.reject(reason as usize);
    }

    /// The buffered rows as a batch of the table's data files.
    pub(super) fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        let columns: Vec<(&'static str, ArrayRef)> = vec![
            ("block_num", Arc::new(self.block_num.finish())),
            ("block_id", Arc::new(self.block_id.finish())),
            (
                "timestamp",
                Arc::new(self.timestamp.finish().with_timezone("UTC")),
            ),
            ("tx_hash", Arc::new(self.tx_hash.finish())),
            ("tx_index", Arc::new(self.tx_index.finish())),
            ("log_index", Arc::new(self.log_index.finish())),
            ("block_index", Arc::new(self.block_index.finish())),
            ("ordinal", Arc::new(self.ordinal.finish())),
            ("contract_address", Arc::new(self.contract_address.finish())),
            ("from", Arc::new(self.from.finish())),
            ("to", Arc::new(self.to.finish())),
            ("amount", Arc::new(self.amount.finish())),
            ("tx_from", Arc::new(self.tx_from.finish())),
            ("tx_to", Arc::new(self.tx_to.finish())),
        ];
        batch(&SPEC, &self.schema, columns)
    }
}

/// The address an ABI word holds, its last 20 bytes, as `0x` and lowercase
/// hex. `topic` is 32 bytes.
fn topic_address<'a>(topic: Hex<'_>, buf: &'a mut [u8; ADDRESS_CHARS]) -> &'a str {
    buf[..2].copy_from_slice(b"0x");
    let digits = &topic.digits()[PADDING_BYTES * 2..];
    for (out, digit) in buf[2..].iter_mut().zip(digits) {
        *out = digit.to_ascii_lowercase();
    }
    std::str::from_utf8(buf).expect("0x and hex digits are ASCII")
}

#[cfg(test)]
mod tests;
