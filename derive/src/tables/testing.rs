//! Driver rows and transactions for the tests of the rules.
//!
//! The batches are built from the tables' own projections ([`LOGS`],
//! [`CALLS`]), with the types and nullability the raw lake has, so a test
//! reads what a read of the source would hand the rules. The same rows are
//! what `crate::testing` writes into the files of a test lake, so this
//! module is built for this crate's tests and, with the `test-support`
//! feature, for those of `blocks`.
//!
//! [`mixed_logs`], [`mixed_calls`] and [`mixed_transactions`] are the fixed
//! input the decoder versions are pinned to: #720's synthetic block (every
//! shape its rules accept and reject, with its three non-succeeded
//! transactions), re-expressed as rows, plus what that block lacked: a log
//! without topics, a transfer without data, a creation transaction and root
//! calls recorded as Firehose block version 3 records them. Unlike #720's
//! block, every transaction has its own sender and recipient and none is the
//! caller or the callee of its calls, so a row joined to the wrong
//! transaction, or a column filled from the wrong source, shows.
//!
//! [`mixed_event_logs`] is the same for a table of the protocols tier, made
//! from its event: rows of every kind of value its parameters' types hold,
//! and a candidate for each side of each rule.
//!
//! Each side of a rule on lengths, padding or topics has a candidate of its
//! own that fails that side alone: each half of a rule on two columns
//! (sender and recipient, caller and callee), a length one byte short and
//! one byte long, and four topics with a data word. So a rule loosened by
//! half, or a `!=` made a `<` or a `>`, derives one row more from the fixed
//! input, and the decoder-version guard (`tables/tests.rs`) fails. All of
//! them are rejected, so none of them moves a pinned digest.

use std::collections::BTreeMap;
use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use deltalake_core::arrow::compute::{cast, filter_record_batch, nullif};
use deltalake_core::arrow::datatypes::{
    DataType as ArrowType, Field, Int64Type, Schema, TimestampMicrosecondType,
};

use super::abi::AbiType;
use super::erc20_transfers::{LOGS, TRANSFER_TOPIC};
use super::event::Event;
use super::native_transfers::CALLS;
use super::{Counters, DecodeError, Decoder, SourceTable, TableSpec, Transactions, Tx};

/// 2^256 - 1.
pub const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

/// The time of block 100, 2023-11-14T22:13:20Z, in microseconds.
pub const BLOCK_TIME: i64 = 1_700_000_000_000_000;

/// `len` bytes of `byte`, as the raw lake writes bytes.
pub fn bytes(byte: u8, len: usize) -> String {
    format!("0x{}", format!("{byte:02x}").repeat(len))
}

/// The 20-byte address of `byte`s.
pub fn address(byte: u8) -> String {
    bytes(byte, 20)
}

/// The topic that holds [`address`]`(byte)`: 12 zero bytes, then the address.
pub fn topic(byte: u8) -> String {
    format!("0x{}{}", "00".repeat(12), format!("{byte:02x}").repeat(20))
}

/// The 32-byte word of `value`.
pub fn word(value: u128) -> String {
    format!("0x{value:064x}")
}

/// The hash of transaction `index` of block `block_num`: 32 bytes that name
/// both.
pub fn tx_hash(block_num: i64, index: i64) -> String {
    format!("0x{block_num:032x}{index:032x}")
}

/// The hash of block `block_num` (`block_id`): 24 bytes of `0xb1`, then the
/// number in 8 bytes, so that no two blocks share one and none is a
/// transaction's hash.
pub fn block_id(block_num: i64) -> String {
    format!("0x{}{block_num:016x}", "b1".repeat(24))
}

/// A row of the source's `logs`, with the columns the rules read.
#[derive(Clone, Debug)]
pub struct Log {
    pub block_num: i64,
    pub block_id: String,
    pub timestamp: i64,
    pub tx_hash: String,
    pub tx_index: i64,
    pub log_index: i64,
    pub block_index: i64,
    pub address: String,
    pub topics: [Option<String>; 4],
    pub data: Option<String>,
    pub ordinal: i64,
}

impl Log {
    /// A well-formed `Transfer` of `data` from [`address`]`(from)` to
    /// [`address`]`(to)`, emitted by token `0xcc..cc` as log `index` of
    /// transaction 0 of block 100 (#720's `transfer_log`).
    pub fn transfer(index: i64, from: u8, to: u8, data: String) -> Self {
        Self {
            block_num: 100,
            block_id: block_id(100),
            timestamp: BLOCK_TIME,
            tx_hash: tx_hash(100, 0),
            tx_index: 0,
            log_index: index,
            block_index: index + 50,
            address: address(0xcc),
            topics: [
                Some(TRANSFER_TOPIC.to_owned()),
                Some(topic(from)),
                Some(topic(to)),
                None,
            ],
            data: Some(data),
            ordinal: index + 100,
        }
    }

    /// The same log in transaction `tx_index` of block `block_num`, as the
    /// block's log `block_index`.
    pub fn of(mut self, block_num: i64, tx_index: i64, block_index: i64) -> Self {
        self.timestamp = BLOCK_TIME + (block_num - 100) * 12_000_000;
        self.block_num = block_num;
        self.block_id = block_id(block_num);
        self.tx_index = tx_index;
        self.tx_hash = tx_hash(block_num, tx_index);
        self.block_index = block_index;
        self
    }

    /// The same log with topic `index` replaced.
    pub fn topic(mut self, index: usize, topic: Option<String>) -> Self {
        self.topics[index] = topic;
        self
    }

    /// The same log with other data.
    pub fn data(mut self, data: Option<String>) -> Self {
        self.data = data;
        self
    }

    /// The same log from another address.
    pub fn address(mut self, address: String) -> Self {
        self.address = address;
        self
    }
}

/// A row of the source's `calls`, with the columns the rules read.
#[derive(Clone, Debug)]
pub struct Call {
    pub block_num: i64,
    pub block_id: String,
    pub timestamp: i64,
    pub tx_hash: String,
    pub tx_index: i64,
    pub call_index: i64,
    pub depth: i64,
    pub call_type: String,
    pub caller: String,
    pub address: String,
    pub value: String,
    pub status_failed: bool,
    pub status_reverted: bool,
    pub state_reverted: bool,
    pub begin_ordinal: i64,
}

impl Call {
    /// Call `index` of transaction 0 of block 100, from `0x11..11` to
    /// `0x22..22`, with nothing failed or reverted, beginning at ordinal
    /// `1000 + index` (#720's `call`). As in a real block, call 1 is the root
    /// (depth 0) and every other call is one level down.
    pub fn new(index: i64, call_type: &str, value: &str) -> Self {
        Self {
            block_num: 100,
            block_id: block_id(100),
            timestamp: BLOCK_TIME,
            tx_hash: tx_hash(100, 0),
            tx_index: 0,
            call_index: index,
            depth: i64::from(index != 1),
            call_type: call_type.to_owned(),
            caller: address(0x11),
            address: address(0x22),
            value: value.to_owned(),
            status_failed: false,
            status_reverted: false,
            state_reverted: false,
            begin_ordinal: 1_000 + index,
        }
    }

    /// The same call in transaction `tx_index` of block `block_num`.
    pub fn of(mut self, block_num: i64, tx_index: i64) -> Self {
        self.timestamp = BLOCK_TIME + (block_num - 100) * 12_000_000;
        self.block_num = block_num;
        self.block_id = block_id(block_num);
        self.tx_index = tx_index;
        self.tx_hash = tx_hash(block_num, tx_index);
        self
    }

    /// The same call at another depth, beginning at another ordinal.
    pub fn began(mut self, depth: i64, begin_ordinal: i64) -> Self {
        self.depth = depth;
        self.begin_ordinal = begin_ordinal;
        self
    }

    /// The same call between other accounts.
    pub fn between(mut self, caller: String, address: String) -> Self {
        self.caller = caller;
        self.address = address;
        self
    }

    /// The same call with its three revert flags set as given:
    /// `status_failed`, `status_reverted`, `state_reverted`.
    pub fn reverts(mut self, failed: bool, reverted: bool, state: bool) -> Self {
        self.status_failed = failed;
        self.status_reverted = reverted;
        self.state_reverted = state;
        self
    }
}

/// A batch of `table`'s projection from its columns by name, with the types
/// and nullability the raw lake declares.
fn source_batch(table: &SourceTable, mut columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for column in table.columns {
        let at = columns
            .iter()
            .position(|(name, _)| *name == column.name)
            .unwrap_or_else(|| panic!("no test column {}.{}", table.name, column.name));
        fields.push(Field::new(column.name, column.ty.arrow(), column.nullable));
        arrays.push(columns.swap_remove(at).1);
    }
    assert!(columns.is_empty(), "a test column {} lacks", table.name);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a batch of the projection")
}

fn longs<T>(rows: &[T], value: impl Fn(&T) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(rows.iter().map(value)))
}

fn texts<T>(rows: &[T], value: impl Fn(&T) -> Option<&str>) -> ArrayRef {
    Arc::new(StringArray::from_iter(rows.iter().map(value)))
}

fn flags<T>(rows: &[T], value: impl Fn(&T) -> bool) -> ArrayRef {
    Arc::new(BooleanArray::from_iter(
        rows.iter().map(|row| Some(value(row))),
    ))
}

fn times<T>(rows: &[T], value: impl Fn(&T) -> i64) -> ArrayRef {
    Arc::new(
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(value)).with_timezone("UTC"),
    )
}

/// `rows` as a batch of the source's `logs`, in the projection of the rules.
pub fn logs(rows: &[Log]) -> RecordBatch {
    source_batch(
        &LOGS,
        vec![
            ("block_num", longs(rows, |log| log.block_num)),
            ("block_id", texts(rows, |log| Some(&log.block_id))),
            ("timestamp", times(rows, |log| log.timestamp)),
            ("tx_hash", texts(rows, |log| Some(&log.tx_hash))),
            ("tx_index", longs(rows, |log| log.tx_index)),
            ("log_index", longs(rows, |log| log.log_index)),
            ("block_index", longs(rows, |log| log.block_index)),
            ("address", texts(rows, |log| Some(&log.address))),
            ("topic0", texts(rows, |log| log.topics[0].as_deref())),
            ("topic1", texts(rows, |log| log.topics[1].as_deref())),
            ("topic2", texts(rows, |log| log.topics[2].as_deref())),
            ("topic3", texts(rows, |log| log.topics[3].as_deref())),
            ("data", texts(rows, |log| log.data.as_deref())),
            ("ordinal", longs(rows, |log| log.ordinal)),
        ],
    )
}

/// `rows` as a batch of the source's `calls`, in the projection of the rules.
pub fn calls(rows: &[Call]) -> RecordBatch {
    source_batch(
        &CALLS,
        vec![
            ("block_num", longs(rows, |call| call.block_num)),
            ("block_id", texts(rows, |call| Some(&call.block_id))),
            ("timestamp", times(rows, |call| call.timestamp)),
            ("tx_hash", texts(rows, |call| Some(&call.tx_hash))),
            ("tx_index", longs(rows, |call| call.tx_index)),
            ("call_index", longs(rows, |call| call.call_index)),
            ("depth", longs(rows, |call| call.depth)),
            ("call_type", texts(rows, |call| Some(&call.call_type))),
            ("caller", texts(rows, |call| Some(&call.caller))),
            ("address", texts(rows, |call| Some(&call.address))),
            ("value", texts(rows, |call| Some(&call.value))),
            ("status_failed", flags(rows, |call| call.status_failed)),
            ("status_reverted", flags(rows, |call| call.status_reverted)),
            ("state_reverted", flags(rows, |call| call.state_reverted)),
            ("begin_ordinal", longs(rows, |call| call.begin_ordinal)),
        ],
    )
}

/// Transactions by `(block_num, index)`.
#[derive(Clone, Debug, Default)]
pub struct Txs(BTreeMap<(i64, i64), (String, String, String, i64)>);

impl Txs {
    /// Transaction 0 of block 100, which [`Log::transfer`] and [`Call::new`]
    /// belong to: succeeded, from `0xa0..a0` to `0xb0..b0`, beginning at
    /// ordinal 7.
    pub fn one() -> Self {
        Self::default().with(100, 0, &address(0xa0), &address(0xb0), "SUCCEEDED", 7)
    }

    /// With transaction `index` of block `block_num`.
    pub fn with(
        mut self,
        block_num: i64,
        index: i64,
        from: &str,
        to: &str,
        status: &str,
        begin_ordinal: i64,
    ) -> Self {
        let tx = (
            from.to_owned(),
            to.to_owned(),
            status.to_owned(),
            begin_ordinal,
        );
        assert!(
            self.0.insert((block_num, index), tx).is_none(),
            "transaction ({block_num}, {index}) given twice"
        );
        self
    }
}

impl Transactions for Txs {
    fn get(&self, block_num: i64, index: i64) -> Option<Tx<'_>> {
        self.0
            .get(&(block_num, index))
            .map(|(from, to, status, begin_ordinal)| Tx {
                from,
                to,
                status,
                begin_ordinal: *begin_ordinal,
            })
    }
}

/// The rows and the counts `spec`'s rules derive from one batch of driver
/// rows.
pub fn derive(
    spec: &TableSpec,
    batch: &RecordBatch,
    transactions: &dyn Transactions,
) -> Result<(RecordBatch, Counters), DecodeError> {
    derive_batches(spec, std::slice::from_ref(batch), transactions)
}

/// The rows and the counts `spec`'s rules derive from `batches`, fed in
/// order.
pub fn derive_batches(
    spec: &TableSpec,
    batches: &[RecordBatch],
    transactions: &dyn Transactions,
) -> Result<(RecordBatch, Counters), DecodeError> {
    let mut decoder = Decoder::new(spec);
    for batch in batches {
        decoder.decode(batch, transactions)?;
    }
    let rows = decoder.finish().expect("a batch of the table's schema");
    assert_eq!(decoder.buffered(), 0, "finish empties the buffer");
    Ok((rows, decoder.counters().clone()))
}

/// The cell of `column` at `row` as text: an integer in decimal, a timestamp
/// in microseconds, text as it is, `NULL`.
pub fn cell(batch: &RecordBatch, column: &str, row: usize) -> String {
    let array = batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("no column {column}"));
    if array.is_null(row) {
        return "NULL".to_owned();
    }
    match array.data_type() {
        ArrowType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        ArrowType::Timestamp(_, _) => array
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        ArrowType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        ArrowType::Boolean => array.as_boolean().value(row).to_string(),
        ArrowType::List(_) | ArrowType::Struct(_) => {
            deltalake_core::arrow::util::display::array_value_to_string(array, row).unwrap()
        }
        other => panic!("{column}: no text for {other}"),
    }
}

/// Every cell of `column`, as text.
pub fn cells(batch: &RecordBatch, column: &str) -> Vec<String> {
    (0..batch.num_rows())
        .map(|row| cell(batch, column, row))
        .collect()
}

/// The canonical text of a batch: a line of column names, then a line per
/// row, cells separated by tabs. What two derivations are compared by, and
/// what the decoder version is pinned to.
pub fn canonical(batch: &RecordBatch) -> String {
    let schema = batch.schema();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    let mut text = names.join("\t");
    text.push('\n');
    for row in 0..batch.num_rows() {
        let cells: Vec<String> = names.iter().map(|name| cell(batch, name, row)).collect();
        text.push_str(&cells.join("\t"));
        text.push('\n');
    }
    text
}

/// `batch` with `column` replaced by `array`, declared nullable.
fn replaced(batch: &RecordBatch, column: &str, array: ArrayRef) -> RecordBatch {
    let schema = batch.schema();
    let at = schema.index_of(column).expect("the column to replace");
    let mut fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields[at] = Field::new(column, array.data_type().clone(), true);
    let mut arrays = batch.columns().to_vec();
    arrays[at] = array;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("the batch, one column new")
}

/// `batch` with a NULL in `column` at `row`.
pub fn with_null(batch: &RecordBatch, column: &str, row: usize) -> RecordBatch {
    let mask = BooleanArray::from_iter((0..batch.num_rows()).map(|at| Some(at == row)));
    let array = batch.column_by_name(column).expect("the column to null");
    replaced(
        batch,
        column,
        nullif(array, &mask).expect("a NULL in the column"),
    )
}

/// `batch` with `column` cast to another Arrow type.
pub fn retyped(batch: &RecordBatch, column: &str, to: &ArrowType) -> RecordBatch {
    let array = batch.column_by_name(column).expect("the column to cast");
    replaced(
        batch,
        column,
        cast(array, to).expect("a cast of the column"),
    )
}

/// `batch` without `column`.
pub fn without(batch: &RecordBatch, column: &str) -> RecordBatch {
    let keep: Vec<usize> = (0..batch.num_columns())
        .filter(|at| batch.schema().field(*at).name() != column)
        .collect();
    batch.project(&keep).expect("the batch without a column")
}

/// `batch` with its columns in the opposite order, after a column no rule
/// reads.
pub fn reordered(batch: &RecordBatch) -> RecordBatch {
    let schema = batch.schema();
    let mut fields = vec![Field::new("gas_limit", ArrowType::Int64, false)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(
        (0..batch.num_rows()).map(|row| row as i64),
    ))];
    for at in (0..batch.num_columns()).rev() {
        fields.push(schema.field(at).clone());
        arrays.push(Arc::clone(batch.column(at)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("the batch, reordered")
}

/// The rows of `batch` the pushdown of `spec` keeps: what a read would hand
/// the rules.
pub fn pushed_down(spec: &TableSpec, batch: &RecordBatch) -> RecordBatch {
    let mask = spec.pushdown_mask(batch).expect("the pushdown's mask");
    assert_eq!(mask.null_count(), 0, "a mask is true or false");
    filter_record_batch(batch, &mask).expect("the rows the mask keeps")
}

/// `batch` cut into batches of at most `rows` rows.
pub fn split(batch: &RecordBatch, rows: usize) -> Vec<RecordBatch> {
    (0..batch.num_rows())
        .step_by(rows)
        .map(|start| batch.slice(start, rows.min(batch.num_rows() - start)))
        .collect()
}

/// The bytes of a word that a value of `ty` takes: the rest is padding.
fn value_bytes(ty: AbiType) -> usize {
    match ty {
        AbiType::Bool => 1,
        AbiType::Bytes4 => 4,
        AbiType::Address => 20,
        AbiType::Bytes
        | AbiType::Utf8
        | AbiType::FixedArray(..)
        | AbiType::Array(_)
        | AbiType::Tuple(_) => {
            unreachable!("not a word")
        }
        AbiType::Bytes32 => 32,
        AbiType::Uint(bits) | AbiType::Int(bits) => usize::from(bits / 8),
    }
}

/// The word of a value of `ty` whose every byte is `seed`, as the ABI
/// encodes it: zero bytes above an address or an unsigned integer, the sign
/// above a signed one. So `0xff` is the largest unsigned integer and -1,
/// `0x80` a negative integer, `0x7f` a positive one, and `0x00` zero.
pub fn abi_word(ty: AbiType, seed: u8) -> String {
    match ty {
        AbiType::Bool => return word(u128::from(seed & 1)),
        AbiType::Bytes4 => return format!("{}{}", bytes(seed, 4), "00".repeat(28)),
        _ => {}
    }
    let bytes = value_bytes(ty);
    let negative = matches!(ty, AbiType::Int(_)) && seed & 0x80 != 0;
    let fill = if negative { "ff" } else { "00" };
    format!(
        "0x{}{}",
        fill.repeat(32 - bytes),
        format!("{seed:02x}").repeat(bytes)
    )
}

/// Test values in ABI form, without an outer offset. Vary the length of
/// dynamic values, including empty arrays and bytes spanning several words.
fn encoded(ty: AbiType, seed: u8) -> String {
    let mut out = "0x".to_owned();
    let mut add = |item, i: usize| out.push_str(&encoded(item, seed.wrapping_add(i as u8))[2..]);
    match ty {
        AbiType::Bytes | AbiType::Utf8 => {
            let n = usize::from(seed % 65);
            let seed = if ty == AbiType::Utf8 {
                b'A' + seed % 26
            } else {
                seed
            };
            format!(
                "{}{}{}",
                word(n as u128),
                &bytes(seed, n)[2..],
                "00".repeat((32 - n % 32) % 32)
            )
        }
        AbiType::Tuple(fields) => {
            for (i, (_, field)) in fields.iter().enumerate() {
                add(*field, i);
            }
            out
        }
        AbiType::Array(item) | AbiType::FixedArray(item, _) => {
            let n = if let AbiType::FixedArray(_, n) = ty {
                n
            } else {
                usize::from(seed % 4)
            };
            for i in 0..n {
                add(*item, i);
            }
            if ty.dynamic() {
                format!("{}{}", word(n as u128), &out[2..])
            } else {
                out
            }
        }
        _ => abi_word(ty, seed),
    }
}

/// A log of `event` with these values as its parameters, in the event's
/// order: the indexed ones as topics, the others as data (NULL when there
/// are none, as the raw lake has empty data). Emitted by contract `0xcc..cc`
/// as log `index` of transaction 0 of block 100.
pub fn event_log_of(event: &Event, index: i64, words: &[String]) -> Log {
    assert_eq!(words.len(), event.params.len(), "a value per parameter");
    let mut topics = [Some(event.topic0.to_owned()), None, None, None];
    let mut data = String::new();
    let mut tail = String::new();
    let mut topic = 0;
    for (param, word) in event.params.iter().zip(words) {
        if param.indexed {
            topic += 1;
            topics[topic] = Some(word.clone());
        } else if param.ty.dynamic() {
            let offset = event.head_bytes() + tail.len() / 2;
            data.push_str(&format!("{offset:064x}"));
            tail.push_str(&word[2..]);
        } else {
            data.push_str(word.strip_prefix("0x").expect("a word is 0x hex"));
        }
    }
    data.push_str(&tail);
    Log {
        block_num: 100,
        block_id: block_id(100),
        timestamp: BLOCK_TIME,
        tx_hash: tx_hash(100, 0),
        tx_index: 0,
        log_index: index,
        block_index: index + 50,
        address: address(0xcc),
        topics,
        data: (!data.is_empty()).then(|| format!("0x{data}")),
        ordinal: index + 100,
    }
}

/// The ABI-encoded values of a well-formed log of `event`, one per parameter.
/// Parameter `n` uses `seed + n * step`. [`event_log_of`] adds the offsets.
pub fn event_words(event: &Event, seed: u8, step: u8) -> Vec<String> {
    event
        .params
        .iter()
        .enumerate()
        .map(|(at, param)| encoded(param.ty, seed.wrapping_add((at as u8).wrapping_mul(step))))
        .collect()
}

/// A well-formed log of `event` ([`event_log_of`]) whose parameters hold
/// [`event_words`].
pub fn event_log(event: &Event, index: i64, seed: u8, step: u8) -> Log {
    event_log_of(event, index, &event_words(event, seed, step))
}

/// `word` with byte `at` replaced by `byte`.
fn with_byte(word: &str, at: usize, byte: u8) -> String {
    let mut word = word.to_owned();
    word.replace_range(2 + 2 * at..4 + 2 * at, &format!("{byte:02x}"));
    word
}

/// The `logs` rows of the fixed input of `event`'s table, in the source's
/// order, for [`mixed_transactions`]: eight rows of the table, and a
/// candidate for each side of each rule, rejected by that side alone.
pub fn mixed_event_logs(event: &Event) -> Vec<Log> {
    let indexed = event.indexed();
    let unindexed = event.params.len() - indexed;
    let base = || event_log(event, 0, 0x11, 0x11);
    let mut rows = vec![
        // Five rows: a value of its own in every parameter, then zeros, the
        // largest values (-1 for a signed integer), negative integers, and
        // the largest positive ones.
        base(),
        event_log(event, 0, 0x00, 0),
        event_log(event, 0, 0xff, 0),
        event_log(event, 0, 0x80, 0x0f),
        event_log(event, 0, 0x7f, 0),
        // Another event, and a log without topics.
        base().topic(0, Some(bytes(0xee, 32))),
        base()
            .topic(0, None)
            .topic(1, None)
            .topic(2, None)
            .topic(3, None),
        // An emitter of 19 and of 21 bytes.
        base().address(bytes(0xcc, 19)),
        base().address(bytes(0xcc, 21)),
    ];
    // A topic more than the event's, and one less.
    if indexed < 3 {
        rows.push(base().topic(indexed + 1, Some(topic(0x33))));
    }
    if indexed > 0 {
        rows.push(base().topic(indexed, None));
        // The first topic a byte short, the last a byte long.
        rows.push(base().topic(1, Some(bytes(0x00, 31))));
        rows.push(base().topic(indexed, Some(bytes(0x00, 33))));
    }
    // Data a byte short and a byte long, and none where there is some; or,
    // for an event without data, a word of it.
    let data = base().data.unwrap_or_else(|| "0x".to_owned());
    if unindexed > 0 {
        rows.push(base().data(Some(data[..data.len() - 2].to_owned())));
        rows.push(base().data(Some(format!("{data}00"))));
        rows.push(base().data(None));
    } else {
        rows.push(base().data(Some(word(0))));
    }
    // For each parameter whose type leaves padding in its word: the first
    // byte of the padding wrong, then the last. A signed integer is given a
    // negative value, whose padding is `0xff`.
    for (at, param) in event.params.iter().enumerate() {
        if !param.ty.scalar() {
            continue;
        }
        let padding = 32 - value_bytes(param.ty);
        if padding == 0 {
            continue;
        }
        let (seed, wrong) = match param.ty {
            AbiType::Int(_) => (0x80, 0x00),
            _ => (0x11, 0x01),
        };
        let first = if param.ty == AbiType::Bytes4 { 4 } else { 0 };
        for byte in [first, first + padding - 1] {
            let mut words = event_words(event, 0x11, 0x11);
            words[at] = with_byte(&abi_word(param.ty, seed), byte, wrong);
            rows.push(event_log_of(event, 0, &words));
        }
    }
    for (index, log) in rows.iter_mut().enumerate() {
        log.log_index = index as i64;
        log.block_index = 50 + index as i64;
        log.ordinal = 100 + index as i64;
    }
    // A well-formed log in each transaction that did not succeed.
    for tx_index in 1..=3 {
        rows.push(event_log(event, 0, 0x22, 0x01).of(100, tx_index, 200 + tx_index));
    }
    // Block 101: a log in a creation transaction, then two in the next
    // transaction, the second with the uppercase digits no lake holds: read
    // all the same, and written in lowercase.
    rows.push(event_log(event, 0, 0x33, 0x07).of(101, 0, 0));
    rows.push(event_log(event, 4, 0x44, 0x05).of(101, 1, 1));
    let mut upper = event_log(event, 5, 0xab, 0).of(101, 1, 2);
    for value in upper.topics[1..].iter_mut().chain([&mut upper.data]) {
        *value = value
            .take()
            .map(|text| format!("0x{}", text[2..].to_uppercase()));
    }
    rows.push(upper);
    rows
}

/// The transactions of the fixed input: four in block 100 (one succeeded,
/// then one failed, one reverted, one of unknown status) and two in block
/// 101, the first of which created the contract `0xc4..c4`.
pub fn mixed_transactions() -> Txs {
    Txs::default()
        .with(100, 0, &address(0xa0), &address(0xb0), "SUCCEEDED", 7)
        .with(100, 1, &address(0xa1), &address(0xb1), "FAILED", 2_000)
        .with(100, 2, &address(0xa2), &address(0xb2), "REVERTED", 3_000)
        .with(100, 3, &address(0xa3), &address(0xb3), "UNKNOWN", 4_000)
        .with(101, 0, &address(0xa4), &address(0xc4), "SUCCEEDED", 5)
        .with(101, 1, &address(0xa5), &address(0xb5), "SUCCEEDED", 40)
}

/// The `logs` rows of the fixed input, in the source's order: 30 rows, of
/// which 28 are candidates and 7 are transfers.
pub fn mixed_logs() -> Vec<Log> {
    let base = || Log::transfer(0, 0x11, 0x22, bytes(0xff, 32));
    let mut rows = vec![
        // Four transfers: the largest amount, then a mint of zero, a burn
        // and a transfer to self.
        base(),
        Log::transfer(1, 0x00, 0x22, word(0)),
        Log::transfer(2, 0x11, 0x00, word(1)),
        Log::transfer(3, 0x11, 0x11, word(2)),
        // Another event.
        base().topic(0, Some(bytes(0xee, 32))),
        // An ERC-721 transfer: a fourth topic and no data.
        base().topic(3, Some(topic(0x33))).data(None),
        // Data of 31 and of 33 bytes.
        base().data(Some(bytes(0xff, 31))),
        base().data(Some(bytes(0xff, 33))),
        // A sender topic that is not a padded address.
        base().topic(1, Some(format!("0x01{}", "11".repeat(31)))),
        // A recipient topic of 20 bytes.
        base().topic(2, Some(address(0x22))),
        // Two topics.
        base().topic(2, None),
        // A token address of 19 bytes.
        base().address(bytes(0xcc, 19)),
        // A log without topics.
        base().topic(0, None).topic(1, None).topic(2, None),
        // A transfer without data.
        base().data(None),
        // The signature alone.
        base().topic(1, None).topic(2, None),
    ];
    for (index, log) in rows.iter_mut().enumerate() {
        log.log_index = index as i64;
        log.block_index = 50 + index as i64;
        log.ordinal = 100 + index as i64;
    }
    // A well-formed transfer in each transaction that did not succeed.
    for tx_index in 1..=3 {
        rows.push(Log::transfer(0, 0x11, 0x22, word(9)).of(100, tx_index, 64 + tx_index));
    }
    // Block 101: a transfer in a creation transaction, then one of 2^128.
    rows.push(Log::transfer(0, 0x33, 0x44, word(1_000_000_000_000_000_000)).of(101, 0, 0));
    rows.push(
        Log::transfer(
            4,
            0x55,
            0x66,
            format!("0x{}1{}", "0".repeat(31), "0".repeat(32)),
        )
        .of(101, 1, 1),
    );
    // And one whose topics and data have uppercase digits, which no lake
    // holds: read all the same, its addresses written in lowercase.
    rows.push(
        Log::transfer(5, 0, 0, format!("0x{}4563918244F40000", "0".repeat(48)))
            .topic(1, Some(format!("0x{}{}", "00".repeat(12), "AB".repeat(20))))
            .topic(2, Some(format!("0x{}{}", "00".repeat(12), "Cd".repeat(20))))
            .of(101, 1, 2),
    );
    // Then a candidate for each side of a rule the rows above leave out,
    // each rejected by that side alone: a recipient topic of 32 bytes
    // without the padding (the sender's is above), four topics with a data
    // word (the ERC-721 transfer above has no data, so it is also rejected
    // for its data), a token address of 21 bytes (19 above), and a sender or
    // a recipient topic of 31 or 33 bytes that does start with the 12 zero
    // bytes (the 20-byte recipient topic above has no zero bytes, so it is
    // also rejected for its padding), and a sender or a recipient topic of
    // 32 bytes whose padding is one zero byte short (every other topic has
    // no zero byte or all 12 of them).
    let padded = |len: usize| Some(format!("0x{}{}", "00".repeat(12), "11".repeat(len - 12)));
    let short = |byte: &str| Some(format!("0x{}{}", "00".repeat(11), byte.repeat(21)));
    let sides = [
        Log::transfer(6, 0x11, 0x22, word(9)).topic(2, Some(format!("0x01{}", "22".repeat(31)))),
        Log::transfer(7, 0x11, 0x22, word(9)).topic(3, Some(topic(0x33))),
        Log::transfer(8, 0x11, 0x22, word(9)).address(bytes(0xcc, 21)),
        Log::transfer(9, 0x11, 0x22, word(9)).topic(1, padded(31)),
        Log::transfer(10, 0x11, 0x22, word(9)).topic(2, padded(31)),
        Log::transfer(11, 0x11, 0x22, word(9)).topic(1, padded(33)),
        Log::transfer(12, 0x11, 0x22, word(9)).topic(2, padded(33)),
        Log::transfer(13, 0x11, 0x22, word(9)).topic(1, short("11")),
        Log::transfer(14, 0x11, 0x22, word(9)).topic(2, short("22")),
    ];
    for (at, log) in sides.into_iter().enumerate() {
        rows.push(log.of(101, 1, 3 + at as i64));
    }
    rows
}

/// The `calls` rows of the fixed input, in the source's order: 29 rows, of
/// which 14 are candidates and 7 are transfers.
pub fn mixed_calls() -> Vec<Call> {
    let mut rows = vec![
        // The root call with the largest value, a CREATE, then every kind of
        // call that moves nothing (#720's block).
        Call::new(1, "CALL", U256_MAX),
        Call::new(2, "CREATE", "1"),
        Call::new(3, "CALL", "0"),
        Call::new(4, "DELEGATE", "1"),
        Call::new(5, "STATIC", "1"),
        Call::new(6, "CALLCODE", "1"),
        Call::new(7, "CALL", "1").reverts(true, false, false),
        Call::new(8, "CALL", "1").reverts(false, true, false),
        Call::new(9, "CALL", "1").reverts(false, false, true),
        Call::new(10, "CALL", "0"),
        Call::new(11, "UNSPECIFIED", "1"),
        Call::new(12, "CREATE", "0"),
        Call::new(13, "CALL", "1"),
        Call::new(14, "UNKNOWN", "1"),
        // A caller of 19 bytes and a callee of 21, then a caller of 21 and a
        // callee of 19: each side of each half of the length rule.
        Call::new(15, "CALL", "5").between(bytes(0x11, 19), address(0x22)),
        Call::new(16, "CALL", "5").between(address(0x11), bytes(0x22, 21)),
        Call::new(17, "CALL", "5").between(bytes(0x11, 21), address(0x22)),
        Call::new(18, "CALL", "5").between(address(0x11), bytes(0x22, 19)),
    ];
    // The transactions that did not succeed: a root call with a value and no
    // flag set, and in the last one a call a parent undid.
    for tx_index in 1..=3 {
        rows.push(Call::new(1, "CALL", "9").of(100, tx_index));
    }
    rows.push(
        Call::new(2, "CALL", "9")
            .of(100, 3)
            .reverts(false, false, true),
    );
    // Block 101, as Firehose block version 3 records it: every root call
    // begins at ordinal 0. A creation transaction that endows its contract,
    // with two inner calls, then a plain transfer and its inner call.
    rows.push(
        Call::new(1, "CREATE", "1000")
            .of(101, 0)
            .began(0, 0)
            .between(address(0xa4), address(0xc4)),
    );
    rows.push(Call::new(2, "CALL", "400").of(101, 0).began(1, 9));
    rows.push(Call::new(3, "CALL", "3").of(101, 0).began(1, 0));
    rows.push(Call::new(4, "STATIC", "0").of(101, 0).began(2, 11));
    rows.push(
        Call::new(1, "CALL", "77")
            .of(101, 1)
            .began(0, 0)
            .between(address(0xa5), address(0xb5)),
    );
    rows.push(Call::new(2, "DELEGATE", "77").of(101, 1).began(1, 41));
    rows.push(Call::new(3, "CALL", "0").of(101, 1).began(1, 44));
    rows
}
