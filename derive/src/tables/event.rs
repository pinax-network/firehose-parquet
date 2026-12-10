//! A table of one event: the receipt logs of one signature, each parameter a
//! column (#762).
//!
//! `erc20_transfers` is one such table written by hand. The tables of the
//! protocols tier are the same derivation many times over, so here a table
//! is data: an [`Event`] names the table, the event's signature hash and its
//! parameters in the order the ABI declares them, and [`spec`] makes the
//! table's [`TableSpec`] from it, columns, pushdown and documented rules
//! included. One set of rules ([`Rules`]) derives every such table.
//!
//! A log is a row of the table when (the reasons a candidate is rejected
//! for, in this order):
//!
//! - its transaction succeeded (`tx_status`): the raw `logs` table holds the
//!   receipt logs of every mapped transaction;
//! - it has exactly the event's topics (`topics`): the signature and one
//!   topic per indexed parameter. The same signature with another number of
//!   topics is another event, as an ERC-721 `Transfer` is to an ERC-20 one;
//! - its own address is 20 bytes and each topic 32 (`address_length`,
//!   `topic_length`);
//! - its data is exactly one word per parameter that is not indexed
//!   (`data_length`);
//! - every word is the encoding of its parameter's type (`encoding`,
//!   [`AbiType::decode`]): no value is cut to size.
//!
//! The contract that emitted the log is not a condition. A protocol is its
//! forks too, and no registry of contracts is kept: a reader who wants one
//! factory's pools joins the table of its creation event.
//!
//! Only parameters of one word are read ([`AbiType`]), which is every
//! parameter of most events. An event with an array, a string or a struct
//! needs offsets, and has no table yet.
//!
//! A row is the event and where it happened, nothing derived from other
//! rows: the columns a log already has in `erc20_transfers` (block,
//! transaction, the log's positions, the emitting contract), the event's
//! parameters in their order, and the transaction's sender and recipient.

use std::sync::Arc;

use deltalake_core::arrow::array::{
    ArrayBuilder, ArrayRef, Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::arrow::error::ArrowError;

use super::abi::{AbiType, Value, TEXT_CHARS};
use super::decode::{batch, long, micros, text, Source};
use super::erc20_transfers::LOGS;
use super::hex::Hex;
use super::uint256::WORD_BYTES;
use super::{
    Column, ColumnType, Counters, DecodeError, Derivation, Family, Predicate, RowRef, TableSpec,
    Tier, Transactions, SUCCEEDED, TRANSACTIONS,
};

/// Bytes of an address.
const ADDRESS_BYTES: usize = 20;

/// The topics a log has at most: the signature and three parameters.
const MAX_INDEXED: usize = 3;

/// One parameter of an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Param {
    /// The parameter's name in the ABI, as the contract's source spells it
    /// (`sqrtPriceX96`, `eth_sold`); empty for a parameter the ABI leaves
    /// unnamed.
    pub name: &'static str,
    /// The column: the name in snake_case, or a name of its own for an
    /// unnamed parameter.
    pub column: &'static str,
    pub ty: AbiType,
    /// Whether the event declares it `indexed`: its word is a topic, not a
    /// word of the data.
    pub indexed: bool,
    /// What the parameter holds, for the schema reference.
    pub description: &'static str,
}

/// An indexed parameter: a topic.
pub const fn indexed(
    name: &'static str,
    column: &'static str,
    ty: AbiType,
    description: &'static str,
) -> Param {
    Param {
        name,
        column,
        ty,
        indexed: true,
        description,
    }
}

/// A parameter that is not indexed: a word of the data.
pub const fn data(
    name: &'static str,
    column: &'static str,
    ty: AbiType,
    description: &'static str,
) -> Param {
    Param {
        name,
        column,
        ty,
        indexed: false,
        description,
    }
}

/// One event, and so one table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    /// The table: `<protocol>_<contract>_evt_<event>` in snake_case, as
    /// Dune names a decoded event table (`uniswap_v3_pool_evt_swap`).
    pub table: &'static str,
    /// The protocol whose contracts declare the event: `Uniswap V3`.
    pub protocol: &'static str,
    /// The contract of the protocol that declares it: `Pool`.
    pub contract: &'static str,
    /// The event's name in the ABI: `Swap`.
    pub name: &'static str,
    /// `keccak256` of [`Event::signature`], as the raw lake writes a
    /// `topic0`: `0x` and 64 lowercase hex digits.
    pub topic0: &'static str,
    /// The version of the rules that derive the table.
    pub decoder_version: i64,
    /// What the event records, for the schema reference.
    pub description: &'static str,
    /// The parameters, in the order the ABI declares them.
    pub params: &'static [Param],
}

impl Event {
    /// The signature the event's `topic0` is the hash of: the name and the
    /// parameters' types, `Swap(address,address,int256,int256,uint160,uint128,int24)`.
    pub fn signature(&self) -> String {
        let types: Vec<String> = self.params.iter().map(|param| param.ty.name()).collect();
        format!("{}({})", self.name, types.join(","))
    }

    /// The event as its contract declares it, with `indexed` and the
    /// parameters' names.
    pub fn declaration(&self) -> String {
        let params: Vec<String> = self
            .params
            .iter()
            .map(|param| {
                let mut text = param.ty.name();
                if param.indexed {
                    text.push_str(" indexed");
                }
                if !param.name.is_empty() {
                    text.push(' ');
                    text.push_str(param.name);
                }
                text
            })
            .collect();
        format!("{}({})", self.name, params.join(", "))
    }

    /// The indexed parameters: topics 1 to this many.
    pub fn indexed(&self) -> usize {
        self.params.iter().filter(|param| param.indexed).count()
    }

    /// The bytes of the event's data: one word per parameter that is not
    /// indexed.
    pub fn data_bytes(&self) -> usize {
        (self.params.len() - self.indexed()) * WORD_BYTES
    }
}

/// A NOT NULL column.
const fn column(
    name: &'static str,
    ty: ColumnType,
    form: &'static str,
    source: &'static str,
    description: &'static str,
) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        form,
        source,
        description,
    }
}

/// The columns every event table starts with: the log's block, transaction
/// and positions, and the contract that emitted it. They are those of
/// `erc20_transfers`, in its order.
const LOG_COLUMNS: [Column; 9] = [
    column(
        "block_num",
        ColumnType::Long,
        "",
        "logs.block_num",
        "Block number.",
    ),
    column(
        "block_id",
        ColumnType::String,
        "hex",
        "logs.block_id",
        "Hash of the block, copied from the source.",
    ),
    column(
        "timestamp",
        ColumnType::Timestamp,
        "",
        "logs.timestamp",
        "Block time, UTC, copied from the source (whole milliseconds, stored in microseconds). \
         Rows are in block order, never ordered by this.",
    ),
    column(
        "tx_hash",
        ColumnType::String,
        "hex",
        "logs.tx_hash",
        "Hash of the transaction that emitted the log.",
    ),
    column(
        "tx_index",
        ColumnType::Long,
        "",
        "logs.tx_index",
        "Position of the transaction in its block.",
    ),
    column(
        "log_index",
        ColumnType::Long,
        "",
        "logs.log_index",
        "Index of the log within its transaction (Firehose `Log.index`). It counts the logs of \
         reverted calls too, so it has gaps and is not unique within a block.",
    ),
    column(
        "block_index",
        ColumnType::Long,
        "",
        "logs.block_index",
        "Index of the log within its block: the JSON-RPC `logIndex`. With `block_num` it is the \
         key of the source's `logs` row.",
    ),
    column(
        "ordinal",
        ColumnType::Long,
        "",
        "logs.ordinal",
        "Firehose execution ordinal of the log within its block: it orders the row against the \
         calls and the other logs of its block.",
    ),
    column(
        "contract_address",
        ColumnType::String,
        "hex",
        "logs.address",
        "The contract that emitted the event. It is not checked against any list: a row is a \
         log with the event's signature and shape, whatever contract emitted it.",
    ),
];

/// The columns every event table ends with: who sent the transaction, and
/// to whom.
const TX_COLUMNS: [Column; 2] = [
    column(
        "tx_from",
        ColumnType::String,
        "hex",
        "transactions.from",
        "Sender of the transaction.",
    ),
    column(
        "tx_to",
        ColumnType::String,
        "hex",
        "transactions.to",
        "Recipient of the transaction; for a contract-creation transaction, the contract it \
         created.",
    ),
];

/// The reasons a candidate is rejected for, in the order of the rules.
const REJECTS: [&str; 6] = [
    "tx_status",
    "topics",
    "address_length",
    "topic_length",
    "data_length",
    "encoding",
];

/// A rule that rejected a candidate: its position in [`REJECTS`].
#[derive(Clone, Copy)]
enum Reject {
    TxStatus,
    Topics,
    AddressLength,
    TopicLength,
    DataLength,
    Encoding,
}

/// `text`, for the life of the process. A specification is made once
/// ([`super::protocols`]), and everything in it is `'static` so that it can
/// be copied like the specifications written as constants.
fn leaked(text: String) -> &'static str {
    Box::leak(text.into_boxed_str())
}

/// `` `topic1`, `topic2` and `topic3` ``: the topics `first` to `last`.
fn topic_list(first: usize, last: usize) -> String {
    let names: Vec<String> = (first..=last).map(|at| format!("`topic{at}`")).collect();
    match names.as_slice() {
        [] => String::new(),
        [one] => one.clone(),
        [head @ .., tail] => format!("{} and {tail}", head.join(", ")),
    }
}

/// The source column of the parameter at `at`, and what its column's
/// description says of where its word is.
fn word_of(event: &Event, at: usize) -> (&'static str, String) {
    let param = &event.params[at];
    let before = event.params[..at]
        .iter()
        .filter(|other| other.indexed == param.indexed)
        .count();
    if param.indexed {
        let topic = ["logs.topic1", "logs.topic2", "logs.topic3"][before];
        (topic, format!("`topic{}`", before + 1))
    } else {
        let first = before * WORD_BYTES;
        (
            "logs.data",
            format!("bytes {first} to {} of `data`", first + WORD_BYTES - 1),
        )
    }
}

/// How a word of type `ty` is written into its column.
fn written(ty: AbiType) -> &'static str {
    match (ty, ty.column()) {
        (AbiType::Address, _) => "its last 20 bytes, as `0x` and lowercase hex",
        (AbiType::Bytes32, _) => "the 32 bytes, as `0x` and lowercase hex",
        (_, ColumnType::Long) => "the number",
        (AbiType::Int(_), _) => {
            "the number as an exact decimal, `-` before a negative one, without leading zeros \
             (`0` for zero)"
        }
        _ => "the number as an exact decimal without leading zeros (`0` for zero)",
    }
}

/// The specification of `event`'s table.
///
/// It is made, not written, so everything a hand-written specification
/// holds as a constant is here allocated once and never freed: call it once
/// per event ([`super::protocols`]).
///
/// # Panics
///
/// When the event has more than three indexed parameters: no log has more
/// than four topics.
pub fn spec(event: &'static Event) -> TableSpec {
    let indexed = event.indexed();
    assert!(
        indexed <= MAX_INDEXED,
        "{}: {indexed} indexed parameters, and a log has at most {MAX_INDEXED} topics after its \
         signature",
        event.table
    );
    let unindexed = event.params.len() - indexed;
    let signature = event.signature();
    let topic0 = event.topic0;

    let mut columns = LOG_COLUMNS.to_vec();
    for (at, param) in event.params.iter().enumerate() {
        let (source, place) = word_of(event, at);
        let declared = if param.name.is_empty() {
            format!("unnamed `{}` parameter", param.ty.name())
        } else {
            let indexed = if param.indexed { "indexed " } else { "" };
            format!("`{} {indexed}{}`", param.ty.name(), param.name)
        };
        columns.push(Column {
            name: param.column,
            ty: param.ty.column(),
            nullable: false,
            form: leaked(param.ty.form()),
            source,
            description: leaked(format!(
                "{} The event's {declared}: {place}, {}.",
                param.description,
                written(param.ty)
            )),
        });
    }
    columns.extend(TX_COLUMNS);

    let topics = match indexed {
        0 => "`topics`: `topic1`, `topic2` and `topic3` are NULL: the log has one topic, the \
              signature, and the event has no indexed parameter. A log with the same signature \
              and more topics is another event."
            .to_owned(),
        1 => "`topics`: `topic1` is set and `topic2` and `topic3` are NULL: the log has exactly \
              two topics, the signature and the event's one indexed parameter. A log with the \
              same signature and another number of topics is another event."
            .to_owned(),
        2 => "`topics`: `topic1` and `topic2` are set and `topic3` is NULL: the log has exactly \
              three topics, the signature and the event's two indexed parameters. A log with \
              the same signature and another number of topics is another event."
            .to_owned(),
        _ => "`topics`: `topic1`, `topic2` and `topic3` are set: the log has four topics, the \
              signature and the event's three indexed parameters. A log with the same signature \
              and fewer topics is another event."
            .to_owned(),
    };
    let topic_length = match indexed {
        0 => "`topic_length`: every topic that holds a parameter is 32 bytes; this event has \
              none, so the rule rejects nothing."
            .to_owned(),
        1 => "`topic_length`: `topic1` is 32 bytes.".to_owned(),
        _ => format!(
            "`topic_length`: {} are 32 bytes each.",
            topic_list(1, indexed)
        ),
    };
    let data_length = match unindexed {
        0 => "`data_length`: `data` is empty, NULL or `0x`: every parameter of the event is \
              indexed."
            .to_owned(),
        1 => "`data_length`: `data` is exactly 32 bytes, one ABI word for the event's one \
              parameter that is not indexed. NULL `data` is empty data."
            .to_owned(),
        _ => format!(
            "`data_length`: `data` is exactly {} bytes, one ABI word for each of the event's \
             {unindexed} parameters that are not indexed. NULL `data` is empty data.",
            event.data_bytes()
        ),
    };
    let rules = vec![
        leaked(format!(
            "A candidate is a `logs` row whose `topic0` is `{topic0}`, the signature of \
             `{signature}`, compared as text. It is the one condition pushed into the read of \
             `logs`. The contract that emitted the log is no condition."
        )),
        "`tx_status`: the row's transaction, the `transactions` row with the same `block_num` \
         and `index = tx_index`, has `status = 'SUCCEEDED'`. The raw `logs` table is not \
         filtered by transaction status.",
        leaked(topics),
        "`address_length`: `address` is 20 bytes.",
        leaked(topic_length),
        leaked(data_length),
        "`encoding`: each parameter's word is the ABI encoding of its type: an `address` starts \
         with 12 zero bytes, a `uint<N>` has no bit set above its N, and an `int<N>` is \
         sign-extended from its N bits. A word that is not is not cut to a value.",
        "A candidate whose transaction is not in `transactions` fails the date. So does an \
         `address`, a topic or `data` that is not `0x` hex, or a NULL in a column the raw lake \
         declares NOT NULL, once the rules reach it, that is, in a candidate no earlier rule \
         rejected. A candidate an earlier rule rejected is counted under that rule, whatever \
         the values it was not read for hold. No row is derived with a NULL in place of a value \
         the rules could not read.",
    ];

    TableSpec {
        name: event.table,
        tier: Tier::Protocols,
        family: Family::Evm,
        decoder_version: event.decoder_version,
        description: leaked(format!(
            "{} {} `{}` events of successful transactions: one row per receipt log of that \
             exact shape, from whatever contract emitted it, in the order of the source's \
             `logs`. {}",
            event.protocol,
            event.contract,
            event.declaration(),
            event.description
        )),
        key: &["block_num", "block_index"],
        columns: Box::leak(columns.into_boxed_slice()),
        driver: LOGS,
        pushdown: Box::leak(Box::new([Predicate::Equals {
            column: "topic0",
            value: topic0,
        }])),
        lookup: TRANSACTIONS,
        rules: Box::leak(rules.into_boxed_slice()),
        rejects: &REJECTS,
        derivation: Derivation::Event(event),
    }
}

/// The rows of one column, as they are built.
enum Cells {
    Long(Int64Builder),
    Text(StringBuilder),
}

/// A parameter's value of the row at hand, held until every value of the
/// row is known to be one.
#[derive(Clone, Copy)]
struct Slot {
    long: i64,
    text: [u8; TEXT_CHARS],
    /// The characters of `text` in use; meaningless for a `long` column.
    chars: usize,
}

/// The rules of an event's table, with the rows derived since the last
/// [`Rules::finish`].
pub(super) struct Rules {
    spec: &'static TableSpec,
    event: &'static Event,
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
    /// One per parameter, in the event's order.
    params: Vec<Cells>,
    tx_from: StringBuilder,
    tx_to: StringBuilder,
    /// One per parameter: the row at hand.
    slots: Vec<Slot>,
}

impl Rules {
    /// The rules of `event`, whose registered specification is `spec`.
    pub(super) fn new(spec: &'static TableSpec, event: &'static Event) -> Self {
        let params = event
            .params
            .iter()
            .map(|param| match param.ty.column() {
                ColumnType::Long => Cells::Long(Int64Builder::new()),
                _ => Cells::Text(StringBuilder::new()),
            })
            .collect();
        let empty = Slot {
            long: 0,
            text: [0; TEXT_CHARS],
            chars: 0,
        };
        Self {
            spec,
            event,
            schema: spec.file_schema(),
            counters: Counters::new(spec),
            block_num: Int64Builder::new(),
            block_id: StringBuilder::new(),
            timestamp: TimestampMicrosecondBuilder::new(),
            tx_hash: StringBuilder::new(),
            tx_index: Int64Builder::new(),
            log_index: Int64Builder::new(),
            block_index: Int64Builder::new(),
            ordinal: Int64Builder::new(),
            contract_address: StringBuilder::new(),
            params,
            tx_from: StringBuilder::new(),
            tx_to: StringBuilder::new(),
            slots: vec![empty; event.params.len()],
        }
    }

    pub(super) fn spec(&self) -> &'static TableSpec {
        self.spec
    }

    pub(super) fn counters(&self) -> &Counters {
        &self.counters
    }

    pub(super) fn buffered(&self) -> usize {
        self.block_num.len()
    }

    /// Derives the event's rows among `logs`, rows of the source's `logs`.
    pub(super) fn decode(
        &mut self,
        logs: &RecordBatch,
        transactions: &dyn Transactions,
    ) -> Result<(), DecodeError> {
        let event = self.event;
        let indexed = event.indexed();
        let data_bytes = event.data_bytes();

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
        let topics = [
            ("topic1", source.text("topic1")?),
            ("topic2", source.text("topic2")?),
            ("topic3", source.text("topic3")?),
        ];
        let data = source.text("data")?;
        let ordinal = source.long("ordinal")?;

        for row in 0..logs.num_rows() {
            // The pushed-down condition, applied here too: a batch nothing
            // was filtered from derives the same rows. A log without topics
            // has a NULL `topic0`.
            if text(topic0, row) != Some(event.topic0) {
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

            // Exactly the event's topics: one per indexed parameter, and
            // none after them.
            let set = |at: usize| text(topics[at].1, row).is_some();
            if !(0..indexed).all(set) || (indexed..MAX_INDEXED).any(set) {
                self.reject(Reject::Topics);
                continue;
            }

            let contract = text(address, row).ok_or_else(|| null("address"))?;
            if hex("address", contract)?.len() != ADDRESS_BYTES {
                self.reject(Reject::AddressLength);
                continue;
            }

            let mut words = [None; MAX_INDEXED];
            for (word, (name, topic)) in words.iter_mut().zip(&topics[..indexed]) {
                let value = text(topic, row).expect("the topic is set");
                *word = hex(name, value)?.bytes::<WORD_BYTES>();
            }
            if words[..indexed].iter().any(Option::is_none) {
                self.reject(Reject::TopicLength);
                continue;
            }

            // NULL `data` is empty data.
            let payload = hex("data", text(data, row).unwrap_or("0x"))?;
            if payload.len() != data_bytes {
                self.reject(Reject::DataLength);
                continue;
            }

            // Each parameter's word, in the event's order: the next topic or
            // the next word of the data.
            let (mut topic, mut offset) = (0, 0);
            let mut encoded = true;
            for (param, slot) in event.params.iter().zip(&mut self.slots) {
                let word = if param.indexed {
                    topic += 1;
                    words[topic - 1]
                } else {
                    offset += WORD_BYTES;
                    payload
                        .slice(offset - WORD_BYTES, WORD_BYTES)
                        .and_then(|word| word.bytes::<WORD_BYTES>())
                };
                let word = word.expect("the topics and the data were measured");
                match param.ty.decode(&word, &mut slot.text) {
                    Some(Value::Long(value)) => slot.long = value,
                    Some(Value::Text(value)) => slot.chars = value.len(),
                    None => {
                        encoded = false;
                        break;
                    }
                }
            }
            if !encoded {
                self.reject(Reject::Encoding);
                continue;
            }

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
            for (cells, slot) in self.params.iter_mut().zip(&self.slots) {
                match cells {
                    Cells::Long(cells) => cells.append_value(slot.long),
                    Cells::Text(cells) => cells.append_value(
                        std::str::from_utf8(&slot.text[..slot.chars])
                            .expect("a word's text is ASCII"),
                    ),
                }
            }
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
        let mut columns: Vec<(&'static str, ArrayRef)> = vec![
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
        ];
        for (param, cells) in self.event.params.iter().zip(&mut self.params) {
            let array: ArrayRef = match cells {
                Cells::Long(cells) => Arc::new(cells.finish()),
                Cells::Text(cells) => Arc::new(cells.finish()),
            };
            columns.push((param.column, array));
        }
        columns.push(("tx_from", Arc::new(self.tx_from.finish())));
        columns.push(("tx_to", Arc::new(self.tx_to.finish())));
        batch(self.spec, &self.schema, columns)
    }
}

#[cfg(test)]
mod tests;
