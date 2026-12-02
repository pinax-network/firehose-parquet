//! The block-level oracle of the derived tables: what `erc20_transfers` and
//! `native_transfers` must hold for a list of Ethereum blocks, re-derived
//! from the protobuf alone.
//!
//! It is PR #720's `transfer_expectations` (branch
//! `codex/evm-transfer-tables`, `blocks/tests/evm_golden.rs`) ported to the
//! tables of `fireparq derive`: the same explicit checks over
//! `eth::Block` (prost) and `num_bigint::BigUint` for amounts, with the
//! columns #720 lacked (`block_id`, `timestamp`, `depth`, `tx_from`, `tx_to`,
//! `date`) and the two rules #720 skipped (20-byte caller and callee). It
//! calls nothing of `fireparq_derive`, of the EVM mapper, of the decimal
//! formatter or of a byte encoder, so a derived table that equals it was
//! derived right, not merely derived the same way twice.
//!
//! Every column of design section 4.3 is produced, in the tables' column
//! order, with `date` last:
//!
//! - `block_num` is `Block.number`; `block_id` is `Block.hash`;
//!   `timestamp` is `Block.header.timestamp` in microseconds, cut to the
//!   millisecond as the lake stores block times; `date` is its UTC day;
//! - `tx_hash`, `tx_index`, `tx_from`, `tx_to` are the transaction trace's
//!   `hash`, `index`, `from`, `to` (for a creation transaction Firehose
//!   records the created contract in `to`);
//! - `erc20_transfers`: `log_index` = `Log.index`, `block_index` =
//!   `Log.block_index`, `ordinal` = `Log.ordinal`, `contract_address` =
//!   `Log.address`, `from` / `to` = the last 20 bytes of topics 1 and 2,
//!   `amount` = `Log.data` as a big-endian integer;
//! - `native_transfers`: `call_index` = `Call.index`, `depth` = `Call.depth`,
//!   `call_type` = `CALL` or `CREATE`, `from` = `Call.caller`, `to` =
//!   `Call.address`, `amount` = `Call.value` as a big-endian integer, and
//!   `ordinal` = `Call.begin_ordinal`, except in a block of Firehose version
//!   3 (`Block.ver == 3`), where the root call (`TransactionTrace.calls[0]`)
//!   takes `TransactionTrace.begin_ordinal`: that version records 0 for
//!   every root call (`proto/ethereum.proto`, "Known Issues" of
//!   `Call.begin_ordinal`). The lake holds no block version, so the tables
//!   infer the case from `depth = 0 AND begin_ordinal = 0`; the oracle reads
//!   the version. Give a hand-made block a `ver`, as [`super::chain`] does.
//!
//! It also counts, per block, the candidates and the rejects by reason that
//! a `date` line of `fireparq derive core` reports ([`Counts`]), in the order
//! of design section 4.4: a candidate is counted once, under the first rule
//! it fails.

use std::collections::BTreeMap;

use firehose_protos::eth;
use serde_json::{json, Value};

use super::rows::Rows;

/// `keccak256("Transfer(address,address,uint256)")`.
pub const TRANSFER_TOPIC: [u8; 32] = [
    0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d, 0xaa,
    0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16, 0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23, 0xb3, 0xef,
];

/// The two derived tables, by name.
pub const ERC20: &str = "erc20_transfers";
pub const NATIVE: &str = "native_transfers";
pub const TABLES: [&str; 2] = [ERC20, NATIVE];

/// The columns of `erc20_transfers` in order, the partition column last.
pub const ERC20_COLUMNS: [&str; 15] = [
    "block_num",
    "block_id",
    "timestamp",
    "tx_hash",
    "tx_index",
    "log_index",
    "block_index",
    "ordinal",
    "contract_address",
    "from",
    "to",
    "amount",
    "tx_from",
    "tx_to",
    "date",
];

/// The columns of `native_transfers` in order, the partition column last.
pub const NATIVE_COLUMNS: [&str; 15] = [
    "block_num",
    "block_id",
    "timestamp",
    "tx_hash",
    "tx_index",
    "call_index",
    "depth",
    "ordinal",
    "call_type",
    "from",
    "to",
    "amount",
    "tx_from",
    "tx_to",
    "date",
];

/// The reject reasons of `erc20_transfers`, in rule order.
pub const ERC20_REJECTS: [&str; 6] = [
    "tx_status",
    "topics",
    "address_length",
    "topic_length",
    "padding",
    "data_length",
];

/// The reject reasons of `native_transfers`, in rule order.
pub const NATIVE_REJECTS: [&str; 2] = ["tx_status", "address_length"];

/// The key of each table: unique, and strictly increasing in row order.
pub fn key_of(table: &str) -> &'static [&'static str] {
    match table {
        ERC20 => &["block_num", "block_index"],
        NATIVE => &["block_num", "tx_index", "call_index"],
        other => panic!("no derived table `{other}`"),
    }
}

/// The columns of `table` in order, `date` last.
pub fn columns_of(table: &str) -> &'static [&'static str] {
    match table {
        ERC20 => &ERC20_COLUMNS,
        NATIVE => &NATIVE_COLUMNS,
        other => panic!("no derived table `{other}`"),
    }
}

/// `0x` and lowercase hex, written here and not by any encoder of the
/// workspace.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(2 + 2 * bytes.len());
    text.push_str("0x");
    for byte in bytes {
        write!(&mut text, "{byte:02x}").unwrap();
    }
    text
}

/// A big-endian unsigned integer as an exact decimal string (`"0"` for no
/// byte or zeros only), through `num_bigint`.
pub fn decimal(bytes: &[u8]) -> String {
    num_bigint::BigUint::from_bytes_be(bytes).to_string()
}

/// The block time in microseconds: `header.timestamp`, cut to the
/// millisecond.
pub fn block_micros(block: &eth::Block) -> i64 {
    let time = block
        .header
        .as_ref()
        .and_then(|header| header.timestamp.as_ref())
        .unwrap_or_else(|| panic!("block {} has no header time", block.number));
    time.seconds * 1_000_000 + i64::from(time.nanos / 1_000_000) * 1_000
}

/// The UTC day of the block time, `YYYY-MM-DD`: the `date` partition of
/// every row of the block.
pub fn block_date(block: &eth::Block) -> String {
    let seconds = block_micros(block).div_euclid(1_000_000);
    chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0)
        .unwrap_or_else(|| panic!("block {} has no valid time", block.number))
        .date_naive()
        .to_string()
}

/// What a `date` line of `fireparq derive core` counts over a range of
/// blocks: the driver rows that passed the pushed-down conditions
/// (`candidates`), the rows derived, and the candidates each rule rejected.
/// `candidates == rows + the sum of rejected`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub candidates: u64,
    pub rows: u64,
    /// Every reason of the table in rule order is a key, zero included.
    pub rejected: BTreeMap<String, u64>,
}

impl Counts {
    fn new(reasons: &[&str]) -> Self {
        Self {
            candidates: 0,
            rows: 0,
            rejected: reasons
                .iter()
                .map(|reason| ((*reason).to_owned(), 0))
                .collect(),
        }
    }

    fn add(&mut self, other: &Counts) {
        self.candidates += other.candidates;
        self.rows += other.rows;
        for (reason, count) in &other.rejected {
            *self.rejected.entry(reason.clone()).or_insert(0) += count;
        }
    }

    fn reject(&mut self, reason: &str) {
        *self
            .rejected
            .get_mut(reason)
            .expect("a reason of the table") += 1;
    }

    /// The rejects as the `rejected` field of a `date` line: an object with
    /// every reason, zeros included.
    pub fn rejected_json(&self) -> Value {
        json!(self.rejected)
    }

    /// The sum of the rejects.
    pub fn rejected_total(&self) -> u64 {
        self.rejected.values().sum()
    }
}

/// One block's expectation.
#[derive(Clone, Debug)]
struct Expected {
    number: u64,
    date: String,
    erc20: Vec<Vec<Value>>,
    native: Vec<Vec<Value>>,
    /// Counts over every transaction, and over the succeeded ones alone (a
    /// source built with `--exclude-failed-transactions`), per table.
    erc20_counts: [Counts; 2],
    native_counts: [Counts; 2],
}

/// The first rule a candidate log fails, in the order of design section 4.4.
fn erc20_reject(succeeded: bool, log: &eth::Log) -> Option<&'static str> {
    let zero_padded = |topic: &[u8]| topic[..12].iter().all(|byte| *byte == 0);
    if !succeeded {
        Some("tx_status")
    } else if log.topics.len() != 3 {
        Some("topics")
    } else if log.address.len() != 20 {
        Some("address_length")
    } else if log.topics[1].len() != 32 || log.topics[2].len() != 32 {
        Some("topic_length")
    } else if !zero_padded(&log.topics[1]) || !zero_padded(&log.topics[2]) {
        Some("padding")
    } else if log.data.len() != 32 {
        Some("data_length")
    } else {
        None
    }
}

fn expect(block: &eth::Block) -> Expected {
    let (timestamp, date) = (block_micros(block), block_date(block));
    let block_id = hex(&block.hash);
    let mut expected = Expected {
        number: block.number,
        date: date.clone(),
        erc20: Vec::new(),
        native: Vec::new(),
        erc20_counts: [Counts::new(&ERC20_REJECTS), Counts::new(&ERC20_REJECTS)],
        native_counts: [Counts::new(&NATIVE_REJECTS), Counts::new(&NATIVE_REJECTS)],
    };
    for tx in &block.transaction_traces {
        let succeeded = tx.status == eth::TransactionTraceStatus::Succeeded as i32;
        // Counts [0] are of a lake with every transaction, [1] of a lake
        // without the failed ones.
        let lakes = if succeeded { 0..2 } else { 0..1 };

        // Receipt logs only: the logs a call recorded are the same events.
        for log in tx.receipt.iter().flat_map(|receipt| &receipt.logs) {
            if log.topics.first().map(|topic| &topic[..]) != Some(&TRANSFER_TOPIC[..]) {
                continue;
            }
            let reject = erc20_reject(succeeded, log);
            for lake in lakes.clone() {
                let counts = &mut expected.erc20_counts[lake];
                counts.candidates += 1;
                match reject {
                    Some(reason) => counts.reject(reason),
                    None => counts.rows += 1,
                }
            }
            if reject.is_some() {
                continue;
            }
            expected.erc20.push(vec![
                json!(block.number),
                json!(block_id),
                json!(timestamp),
                json!(hex(&tx.hash)),
                json!(tx.index),
                json!(log.index),
                json!(log.block_index),
                json!(log.ordinal),
                json!(hex(&log.address)),
                json!(hex(&log.topics[1][12..])),
                json!(hex(&log.topics[2][12..])),
                json!(decimal(&log.data)),
                json!(hex(&tx.from)),
                json!(hex(&tx.to)),
                json!(date),
            ]);
        }

        for (position, call) in tx.calls.iter().enumerate() {
            let value = num_bigint::BigUint::from_bytes_be(
                call.value
                    .as_ref()
                    .map_or(&[][..], |value| value.bytes.as_ref()),
            );
            let call_type = match eth::CallType::try_from(call.call_type) {
                Ok(eth::CallType::Call) => "CALL",
                Ok(eth::CallType::Create) => "CREATE",
                _ => continue,
            };
            if value == num_bigint::BigUint::from(0u32)
                || call.status_failed
                || call.status_reverted
                || call.state_reverted
            {
                continue;
            }
            let reject = if !succeeded {
                Some("tx_status")
            } else if call.caller.len() != 20 || call.address.len() != 20 {
                Some("address_length")
            } else {
                None
            };
            for lake in lakes.clone() {
                let counts = &mut expected.native_counts[lake];
                counts.candidates += 1;
                match reject {
                    Some(reason) => counts.reject(reason),
                    None => counts.rows += 1,
                }
            }
            if reject.is_some() {
                continue;
            }
            // Firehose block version 3 records 0 for every root call.
            let ordinal = if block.ver == 3 && position == 0 {
                tx.begin_ordinal
            } else {
                call.begin_ordinal
            };
            expected.native.push(vec![
                json!(block.number),
                json!(block_id),
                json!(timestamp),
                json!(hex(&tx.hash)),
                json!(tx.index),
                json!(call.index),
                json!(call.depth),
                json!(ordinal),
                json!(call_type),
                json!(hex(&call.caller)),
                json!(hex(&call.address)),
                json!(value.to_string()),
                json!(hex(&tx.from)),
                json!(hex(&tx.to)),
                json!(date),
            ]);
        }
    }
    expected
}

/// What the derived tables must hold for a list of blocks.
#[derive(Clone, Debug)]
pub struct Oracle {
    blocks: Vec<Expected>,
}

impl Oracle {
    /// The expectation of `blocks`, in the order given (ascending numbers).
    pub fn new(blocks: &[eth::Block]) -> Self {
        let blocks: Vec<Expected> = blocks.iter().map(expect).collect();
        assert!(
            blocks
                .windows(2)
                .all(|pair| pair[0].number < pair[1].number),
            "the blocks are in ascending order"
        );
        Self { blocks }
    }

    /// The first and the last block.
    pub fn first(&self) -> u64 {
        self.blocks.first().expect("a block").number
    }

    pub fn last(&self) -> u64 {
        self.blocks.last().expect("a block").number
    }

    /// The dates of the blocks, ascending, each once.
    pub fn dates(&self) -> Vec<String> {
        let mut dates: Vec<String> = self.blocks.iter().map(|b| b.date.clone()).collect();
        dates.dedup();
        dates
    }

    /// The date of `block`.
    pub fn date_of(&self, block: u64) -> String {
        let found = self.blocks.iter().find(|expected| expected.number == block);
        found
            .unwrap_or_else(|| panic!("the oracle has no block {block}"))
            .date
            .clone()
    }

    /// The first and the last block of `date`, or none when no block is of
    /// that date.
    pub fn blocks_of(&self, date: &str) -> Option<(u64, u64)> {
        let mut numbers = self
            .blocks
            .iter()
            .filter(|expected| expected.date == date)
            .map(|expected| expected.number);
        let first = numbers.next()?;
        Some((first, numbers.next_back().unwrap_or(first)))
    }

    fn select(&self, table: &str, keep: impl Fn(&Expected) -> bool) -> Rows {
        let mut rows = Rows::new(columns_of(table));
        for expected in self.blocks.iter().filter(|expected| keep(expected)) {
            let of_block = match table {
                ERC20 => &expected.erc20,
                _ => &expected.native,
            };
            rows.rows.extend(of_block.iter().cloned());
        }
        rows
    }

    /// Every row `table` must hold, in the table's order: block order, then
    /// the order of the source's `logs` or `calls` rows.
    pub fn rows(&self, table: &str) -> Rows {
        self.select(table, |_| true)
    }

    /// The rows of the blocks `first` to `last`, both included.
    pub fn rows_in(&self, table: &str, first: u64, last: u64) -> Rows {
        self.select(table, |b| first <= b.number && b.number <= last)
    }

    /// The rows of `date`, of its blocks up to `head` (a table derived up to
    /// a head inside the date holds no later row).
    pub fn rows_of_date(&self, table: &str, date: &str, head: u64) -> Rows {
        self.select(table, |b| b.date == date && b.number <= head)
    }

    fn count(&self, table: &str, first: u64, last: u64, lake: usize) -> Counts {
        let mut counts = Counts::new(match table {
            ERC20 => &ERC20_REJECTS[..],
            NATIVE => &NATIVE_REJECTS[..],
            other => panic!("no derived table `{other}`"),
        });
        let blocks = self.blocks.iter();
        for expected in blocks.filter(|b| first <= b.number && b.number <= last) {
            counts.add(match table {
                ERC20 => &expected.erc20_counts[lake],
                _ => &expected.native_counts[lake],
            });
        }
        counts
    }

    /// The counts of a derivation of the blocks `first` to `last` from a
    /// lake that holds every transaction (the default of `fireparq build`).
    pub fn counts(&self, table: &str, first: u64, last: u64) -> Counts {
        self.count(table, first, last, 0)
    }

    /// The same from a lake built with `--exclude-failed-transactions`: the
    /// logs and calls of a transaction that did not succeed are not there to
    /// be candidates, so no candidate is rejected for `tx_status`. The rows
    /// are the same.
    pub fn counts_without_failed(&self, table: &str, first: u64, last: u64) -> Counts {
        self.count(table, first, last, 1)
    }
}

/// `rows` as a run under `FIREPARQ_DEBUG_DERIVE_DECODER=<table>:<n>:<rule>`
/// derives them (`derive/src/fault.rs`): `skip-zero-amount` drops the rows
/// whose `amount` is `"0"`, `skip-create` those whose `call_type` is
/// `CREATE`. What a rebuilt date must hold, from [`Oracle::rows`] and
/// friends.
pub fn under_debug_rule(rows: &Rows, rule: &str) -> Rows {
    let (column, dropped) = match rule {
        "skip-zero-amount" => ("amount", "0"),
        "skip-create" => ("call_type", "CREATE"),
        other => panic!("no debug decoder rule `{other}`"),
    };
    rows.filter(|row| row[column] != dropped)
}

/// How many rows of `rows` the debug `rule` drops: the `debug:<rule>`
/// counter a `date` line of such a run carries.
pub fn dropped_by_debug_rule(rows: &Rows, rule: &str) -> u64 {
    (rows.len() - under_debug_rule(rows, rule).len()) as u64
}
