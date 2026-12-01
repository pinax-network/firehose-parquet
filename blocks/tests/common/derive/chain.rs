//! A synthetic EVM chain as Firehose protobuf blocks, to serve to the real
//! `fireparq build` ([`super::roots::build`]) and to hand to the oracle
//! ([`super::oracle::Oracle`]).
//!
//! [`ProtoChain`] lays blocks over UTC days (start date, first block, blocks per
//! day). Every block is one of three kinds:
//!
//! - a **full** block (the default) is PR #720's synthetic block
//!   (`blocks/tests/evm_transfers.rs` on branch `codex/evm-transfer-tables`)
//!   made distinct: every address, hash and amount names its block,
//!   transaction and position, no transaction's sender is the caller of one
//!   of its calls, and no two rows of a table are alike. It holds, in this
//!   order, the transactions of [`tx`]: the catalogue (every shape the rules
//!   accept and reject, at the log positions of [`log`] and the call indexes
//!   of [`call`]), three transactions that did not succeed and keep their
//!   logs and calls unflagged, a creation transaction that endows its
//!   contract, and (unless the number is a multiple of 3) a plain one with
//!   `1 + number % 4` transfers. A value-carrying system call is no row of
//!   either table;
//! - a **quiet** block ([`ProtoChain::quiet`]) has transactions, logs and calls
//!   and derives no row: its candidates are all in a failed transaction;
//! - an **empty** block ([`ProtoChain::empty`]) has no transaction.
//!
//! An odd block is a Firehose **version 3** block: every root call is
//! recorded at `begin_ordinal` 0 while its transaction begins at a later
//! ordinal, and one inner call of the creation transaction is recorded at 0
//! as well (it keeps it). An even block is version 4, where a root call
//! begins one after its transaction.
//!
//! So a full block always holds what the debug decoder rules change
//! (`skip-zero-amount`: [`log::MINT_OF_ZERO`]; `skip-create`: the calls
//! [`call::CREATE`] and the creation's root), and every date of a chain
//! without quiet or empty blocks can tell an old rule from a new one.

use std::ops::RangeInclusive;

use chrono::NaiveDate;
use firehose_protos::eth;
use prost::bytes::Bytes;
use prost::Message;

use super::oracle::TRANSFER_TOPIC;

/// 2^256 - 1, the amount of [`log::MAX`] and of the catalogue's root call.
pub const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

/// The transactions of a full block, by `tx_index`.
pub mod tx {
    /// Succeeded: every shape of log and call, see [`super::log`] and
    /// [`super::call`].
    pub const CATALOGUE: u32 = 0;
    /// Failed, reverted, of unknown status: each has a well-formed transfer
    /// log, an ERC-721 shaped one and another event, and four calls (a root
    /// with value, a call a parent undid, a `CREATE` with value, a call from
    /// a 19-byte caller), none of them flagged failed or reverted. None of
    /// it is a row: each has 2 `erc20_transfers` candidates (the transfer
    /// and the ERC-721 log) and 3 `native_transfers` candidates (all but the
    /// undone call), all rejected for `tx_status`, the rule checked first.
    /// A lake built with `--exclude-failed-transactions` has none of them.
    pub const FAILED: u32 = 1;
    pub const REVERTED: u32 = 2;
    pub const UNKNOWN: u32 = 3;
    /// Succeeded, a contract creation: `to` is the created contract
    /// ([`super::created`]), the root call is a `CREATE` with value to it,
    /// two inner calls carry value on, and the contract emits one transfer.
    pub const CREATION: u32 = 4;
    /// Succeeded, absent when the block number is a multiple of 3: `1 +
    /// number % 4` transfers, a root call with value in an even block and
    /// without in an odd one, and an inner call with value.
    pub const PLAIN: u32 = 5;
}

/// The receipt logs of the catalogue transaction, by position. It is
/// transaction 0, so the position is also the log's `block_index`; its
/// `log_index` is twice the position (`Log.index` has gaps).
pub mod log {
    /// A transfer of 2^256 - 1. A row.
    pub const MAX: u32 = 0;
    /// A mint (from the zero address) of zero. A row, with amount `0`.
    pub const MINT_OF_ZERO: u32 = 1;
    /// A burn (to the zero address). A row.
    pub const BURN: u32 = 2;
    /// A transfer to the sender itself. A row.
    pub const TO_SELF: u32 = 3;
    /// A transfer of `2^128 + amount`. A row.
    pub const WIDE: u32 = 4;
    /// Another event (topic 0 is not the signature). No candidate.
    pub const OTHER_EVENT: u32 = 5;
    /// An ERC-721 transfer: four topics, no data. Rejected: `topics`.
    pub const ERC721: u32 = 6;
    /// Data of 31 bytes. Rejected: `data_length`.
    pub const SHORT_DATA: u32 = 7;
    /// Data of 33 bytes. Rejected: `data_length`.
    pub const LONG_DATA: u32 = 8;
    /// Topic 1 does not begin with 12 zero bytes. Rejected: `padding`.
    pub const UNPADDED_FROM: u32 = 9;
    /// Topic 2 is 20 bytes. Rejected: `topic_length`.
    pub const SHORT_TOPIC: u32 = 10;
    /// Two topics. Rejected: `topics`.
    pub const TWO_TOPICS: u32 = 11;
    /// A token address of 19 bytes. Rejected: `address_length`.
    pub const SHORT_CONTRACT: u32 = 12;
    /// Three topics and no data: NULL `data` in the lake. Rejected:
    /// `data_length`.
    pub const NO_DATA: u32 = 13;
    /// No topic at all, 32 bytes of data. No candidate.
    pub const NO_TOPICS: u32 = 14;
    /// The signature alone. Rejected: `topics`.
    pub const SIGNATURE_ALONE: u32 = 15;
    /// The last padding byte of topic 2 is set. Rejected: `padding`.
    pub const UNPADDED_TO: u32 = 16;
    /// Topic 1 is 33 bytes. Rejected: `topic_length`.
    pub const LONG_TOPIC: u32 = 17;
    /// A 19-byte token address and four topics. Rejected under the first
    /// rule it fails: `topics`.
    pub const SHORT_CONTRACT_FOUR_TOPICS: u32 = 18;
    /// A 19-byte token address and 31 bytes of data. Rejected under the
    /// first rule it fails: `address_length`.
    pub const SHORT_CONTRACT_SHORT_DATA: u32 = 19;
    /// How many receipt logs the catalogue transaction has.
    pub const COUNT: u32 = 20;
}

/// The calls of the catalogue transaction, by `call_index` (from 1, as in a
/// real block).
pub mod call {
    /// The root: a `CALL` of 2^256 - 1 at depth 0, the transaction's own
    /// value. A row, once.
    pub const ROOT: u32 = 1;
    /// A `CREATE` with value at depth 1. A row.
    pub const CREATE: u32 = 2;
    /// A `CALL` of 32 zero bytes. No candidate.
    pub const ZERO: u32 = 3;
    /// A `DELEGATE`, a `STATIC` and a `CALLCODE` with value. No candidates.
    pub const DELEGATE: u32 = 4;
    pub const STATIC: u32 = 5;
    pub const CALLCODE: u32 = 6;
    /// `CALL`s with value and `status_failed`, `status_reverted`,
    /// `state_reverted`. No candidates.
    pub const STATUS_FAILED: u32 = 7;
    pub const STATUS_REVERTED: u32 = 8;
    pub const STATE_REVERTED: u32 = 9;
    /// A `CALL` without a value. No candidate.
    pub const NO_VALUE: u32 = 10;
    /// A call of type `UNSPECIFIED` with value. No candidate.
    pub const UNSPECIFIED: u32 = 11;
    /// A `CREATE` of two zero bytes. No candidate.
    pub const CREATE_OF_ZERO: u32 = 12;
    /// A `CALL` whose value has a leading zero byte. A row.
    pub const LEADING_ZERO: u32 = 13;
    /// A `CALL` with value from a 19-byte caller. Rejected:
    /// `address_length`.
    pub const SHORT_CALLER: u32 = 14;
    /// A `CALL` with value to a 21-byte address. Rejected: `address_length`.
    pub const LONG_CALLEE: u32 = 15;
    /// A call of a type the protobuf does not know (9) with value. No
    /// candidate.
    pub const UNKNOWN_TYPE: u32 = 16;
    /// A `CALL` with value at depth 2. A row.
    pub const DEEP: u32 = 17;
    /// How many calls the catalogue transaction has.
    pub const COUNT: u32 = 17;
}

/// The kind of a block of a [`ProtoChain`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Full,
    Quiet,
    Empty,
}

/// 20 bytes that name what they are (`tag`), their block, their transaction
/// and a position in it.
fn account(tag: u8, block: u64, tx: u32, position: u32) -> Vec<u8> {
    let mut bytes = vec![tag];
    bytes.extend(block.to_be_bytes());
    bytes.extend(tx.to_be_bytes());
    bytes.extend(position.to_be_bytes());
    bytes.extend([0, 0, tag]);
    bytes
}

fn hex(bytes: &[u8]) -> String {
    super::oracle::hex(bytes)
}

/// The sender of transaction `tx` of `block` (`tx_from`), `0x` hex.
pub fn sender(block: u64, tx: u32) -> String {
    hex(&account(0xa0, block, tx, 0))
}

/// The recipient of transaction `tx` of `block` (`tx_to`), `0x` hex; of the
/// creation transaction it is [`created`].
pub fn recipient(block: u64, tx: u32) -> String {
    hex(&account(0xb0, block, tx, 0))
}

/// The contract the creation transaction of `block` created: its `to`, and
/// the `to` of its root `CREATE`.
pub fn created(block: u64) -> String {
    hex(&account(0xc0, block, tx::CREATION, 0))
}

/// The caller of call `call_index` of transaction `tx` (native `from`).
pub fn caller(block: u64, tx: u32, call_index: u32) -> String {
    hex(&account(0xca, block, tx, call_index))
}

/// The callee of call `call_index` of transaction `tx` (native `to`).
pub fn callee(block: u64, tx: u32, call_index: u32) -> String {
    hex(&account(0xce, block, tx, call_index))
}

/// The token that emitted the logs of transaction `tx`
/// (`contract_address`); the creation transaction's log is emitted by
/// [`created`].
pub fn token(block: u64, tx: u32) -> String {
    hex(&account(0x70, block, tx, 0))
}

/// The sender of the transfer at log position `position` of transaction
/// `tx` (ERC-20 `from`).
pub fn holder(block: u64, tx: u32, position: u32) -> String {
    hex(&account(0xf0, block, tx, position))
}

/// The recipient of the transfer at log position `position` of transaction
/// `tx` (ERC-20 `to`).
pub fn receiver(block: u64, tx: u32, position: u32) -> String {
    hex(&account(0xd0, block, tx, position))
}

/// The zero address, `from` of a mint and `to` of a burn.
pub fn zero_address() -> String {
    hex(&[0; 20])
}

/// The hash of transaction `tx` of `block`, `0x` hex.
pub fn tx_hash(block: u64, tx: u32) -> String {
    hex(&hash_of_tx(block, tx))
}

/// The hash of `block` (`block_id`), `0x` hex.
pub fn block_hash(block: u64) -> String {
    hex(&hash_of_block(block))
}

/// The amount of the transfer at log position `position` of transaction
/// `tx`, where the catalogue does not say otherwise: `1_000_000 block +
/// 10_000 tx + position + 1`.
pub fn amount(block: u64, tx: u32, position: u32) -> u64 {
    1_000_000 * block + 10_000 * u64::from(tx) + u64::from(position) + 1
}

/// The value of call `call_index` of transaction `tx`, where the catalogue
/// does not say otherwise: `1_000_000 block + 10_000 tx + 5_000 +
/// call_index`.
pub fn value(block: u64, tx: u32, call_index: u32) -> u64 {
    1_000_000 * block + 10_000 * u64::from(tx) + 5_000 + u64::from(call_index)
}

fn hash_of_tx(block: u64, tx: u32) -> Vec<u8> {
    let mut hash = vec![0x7a; 32];
    hash[1..9].copy_from_slice(&block.to_be_bytes());
    hash[9..13].copy_from_slice(&tx.to_be_bytes());
    hash
}

fn hash_of_block(block: u64) -> Vec<u8> {
    let mut hash = vec![0xb1; 32];
    hash[24..].copy_from_slice(&block.to_be_bytes());
    hash
}

/// `value` as one 32-byte ABI word.
fn word(value: u128) -> Vec<u8> {
    let mut word = vec![0; 16];
    word.extend(value.to_be_bytes());
    word
}

/// `value` as Firehose records a `BigInt`: big-endian, no leading zero.
fn big(value: u64) -> Option<eth::BigInt> {
    let bytes: Vec<u8> = value
        .to_be_bytes()
        .into_iter()
        .skip_while(|byte| *byte == 0)
        .collect();
    Some(eth::BigInt {
        bytes: bytes.into(),
    })
}

fn topic_of(address: &[u8]) -> Bytes {
    [vec![0; 12], address.to_vec()].concat().into()
}

/// A well-formed `Transfer`; its positions and ordinal are set when its
/// transaction is assembled.
fn transfer(token: Vec<u8>, from: Vec<u8>, to: Vec<u8>, data: Vec<u8>) -> eth::Log {
    eth::Log {
        address: token.into(),
        topics: vec![
            TRANSFER_TOPIC.to_vec().into(),
            topic_of(&from),
            topic_of(&to),
        ],
        data: data.into(),
        ..Default::default()
    }
}

/// A call one level below the root; its index and ordinal are set when its
/// transaction is assembled.
fn inner(kind: i32, caller: Vec<u8>, address: Vec<u8>, value: Option<eth::BigInt>) -> eth::Call {
    eth::Call {
        parent_index: 1,
        depth: 1,
        call_type: kind,
        caller: caller.into(),
        address: address.into(),
        value,
        ..Default::default()
    }
}

const CALL: i32 = eth::CallType::Call as i32;
const CREATE: i32 = eth::CallType::Create as i32;
const SUCCEEDED: i32 = eth::TransactionTraceStatus::Succeeded as i32;

/// Assembles the transactions of one block: it numbers calls and logs and
/// hands out the block's ordinals.
struct Assembly {
    block: u64,
    version: i32,
    ordinal: u64,
    block_index: u32,
}

impl Assembly {
    fn next(&mut self) -> u64 {
        self.ordinal += 1;
        self.ordinal
    }

    /// Transaction `index`, sent by [`sender`] to `to`. `calls[0]` becomes
    /// the root (index 1, depth 0, the transaction's value); the logs become
    /// the receipt's, and the root call records them too, with one more that
    /// no receipt has.
    fn transaction(
        &mut self,
        index: u32,
        status: i32,
        to: Vec<u8>,
        mut calls: Vec<eth::Call>,
        mut logs: Vec<eth::Log>,
    ) -> eth::TransactionTrace {
        let begin_ordinal = self.next();
        for (position, call) in calls.iter_mut().enumerate() {
            call.index = position as u32 + 1;
            if position == 0 {
                call.parent_index = 0;
                call.depth = 0;
            }
            // Version 3 records every root call at ordinal 0.
            call.begin_ordinal = if position == 0 && self.version == 3 {
                0
            } else {
                self.next()
            };
        }
        for (position, log) in logs.iter_mut().enumerate() {
            log.index = 2 * position as u32;
            log.block_index = self.block_index;
            log.ordinal = self.next();
            self.block_index += 1;
        }
        let value = calls[0].value.clone();
        // Receipt logs are the events; the copies a call records, and a log
        // only a call has, are no further rows.
        let mut recorded = logs.clone();
        recorded.push(transfer(
            account(0x70, self.block, index, 0),
            account(0xf0, self.block, index, 99),
            account(0xd0, self.block, index, 99),
            word(u128::from(amount(self.block, index, 99))),
        ));
        calls[0].logs = recorded;
        let end_ordinal = self.next();
        eth::TransactionTrace {
            index,
            hash: hash_of_tx(self.block, index).into(),
            from: account(0xa0, self.block, index, 0).into(),
            to: to.into(),
            value,
            status,
            begin_ordinal,
            end_ordinal,
            receipt: Some(eth::TransactionReceipt {
                logs,
                ..Default::default()
            }),
            calls,
            ..Default::default()
        }
    }

    fn catalogue(&mut self) -> eth::TransactionTrace {
        let (block, index) = (self.block, tx::CATALOGUE);
        let token = || account(0x70, block, index, 0);
        let holder = |position: u32| account(0xf0, block, index, position);
        let receiver = |position: u32| account(0xd0, block, index, position);
        let plain = |position: u32| {
            transfer(
                token(),
                holder(position),
                receiver(position),
                word(u128::from(amount(block, index, position))),
            )
        };
        let mut logs: Vec<eth::Log> = (0..log::COUNT).map(plain).collect();
        let at = |position: u32| position as usize;
        logs[at(log::MAX)].data = vec![0xff; 32].into();
        logs[at(log::MINT_OF_ZERO)].topics[1] = topic_of(&[0; 20]);
        logs[at(log::MINT_OF_ZERO)].data = vec![0; 32].into();
        logs[at(log::BURN)].topics[2] = topic_of(&[0; 20]);
        logs[at(log::TO_SELF)].topics[2] = topic_of(&holder(log::TO_SELF));
        // 2^128 and the amount: one bit above what sixteen bytes hold.
        let mut wide = word(u128::from(amount(block, index, log::WIDE)));
        wide[15] = 1;
        logs[at(log::WIDE)].data = wide.into();
        logs[at(log::OTHER_EVENT)].topics[0] = vec![0xee; 32].into();
        logs[at(log::ERC721)].topics.push(topic_of(&[0x33; 20]));
        logs[at(log::ERC721)].data = Bytes::new();
        logs[at(log::SHORT_DATA)].data = vec![0xff; 31].into();
        logs[at(log::LONG_DATA)].data = vec![0xff; 33].into();
        let mut unpadded = logs[at(log::UNPADDED_FROM)].topics[1].to_vec();
        unpadded[0] = 1;
        logs[at(log::UNPADDED_FROM)].topics[1] = unpadded.into();
        logs[at(log::SHORT_TOPIC)].topics[2] = receiver(log::SHORT_TOPIC).into();
        logs[at(log::TWO_TOPICS)].topics.pop();
        logs[at(log::SHORT_CONTRACT)].address = token()[..19].to_vec().into();
        logs[at(log::NO_DATA)].data = Bytes::new();
        logs[at(log::NO_TOPICS)].topics.clear();
        logs[at(log::SIGNATURE_ALONE)].topics.truncate(1);
        let mut unpadded = logs[at(log::UNPADDED_TO)].topics[2].to_vec();
        unpadded[11] = 1;
        logs[at(log::UNPADDED_TO)].topics[2] = unpadded.into();
        let mut long = logs[at(log::LONG_TOPIC)].topics[1].to_vec();
        long.insert(0, 0);
        logs[at(log::LONG_TOPIC)].topics[1] = long.into();
        let four = &mut logs[at(log::SHORT_CONTRACT_FOUR_TOPICS)];
        four.address = token()[..19].to_vec().into();
        four.topics.push(topic_of(&[0x33; 20]));
        let short = &mut logs[at(log::SHORT_CONTRACT_SHORT_DATA)];
        short.address = token()[..19].to_vec().into();
        short.data = vec![0xff; 31].into();

        let from = |call_index: u32| account(0xca, block, index, call_index);
        let to = |call_index: u32| account(0xce, block, index, call_index);
        let worth = |call_index: u32| big(value(block, index, call_index));
        let made = |call_index: u32, kind: i32| {
            inner(kind, from(call_index), to(call_index), worth(call_index))
        };
        let mut calls: Vec<eth::Call> = (1..=call::COUNT).map(|at| made(at, CALL)).collect();
        let at = |call_index: u32| call_index as usize - 1;
        calls[at(call::ROOT)].value = Some(eth::BigInt {
            bytes: vec![0xff; 32].into(),
        });
        calls[at(call::CREATE)].call_type = CREATE;
        calls[at(call::ZERO)].value = Some(eth::BigInt {
            bytes: vec![0; 32].into(),
        });
        calls[at(call::DELEGATE)].call_type = eth::CallType::Delegate as i32;
        calls[at(call::STATIC)].call_type = eth::CallType::Static as i32;
        calls[at(call::CALLCODE)].call_type = eth::CallType::Callcode as i32;
        calls[at(call::STATUS_FAILED)].status_failed = true;
        calls[at(call::STATUS_REVERTED)].status_reverted = true;
        // A child may have succeeded locally and be undone by its parent.
        calls[at(call::STATE_REVERTED)].state_reverted = true;
        calls[at(call::NO_VALUE)].value = None;
        calls[at(call::UNSPECIFIED)].call_type = eth::CallType::Unspecified as i32;
        calls[at(call::CREATE_OF_ZERO)].call_type = CREATE;
        calls[at(call::CREATE_OF_ZERO)].value = Some(eth::BigInt {
            bytes: vec![0, 0].into(),
        });
        let mut padded = vec![0];
        padded.extend(worth(call::LEADING_ZERO).unwrap().bytes);
        calls[at(call::LEADING_ZERO)].value = Some(eth::BigInt {
            bytes: padded.into(),
        });
        calls[at(call::SHORT_CALLER)].caller = from(call::SHORT_CALLER)[..19].to_vec().into();
        let mut long = to(call::LONG_CALLEE);
        long.push(0x15);
        calls[at(call::LONG_CALLEE)].address = long.into();
        calls[at(call::UNKNOWN_TYPE)].call_type = 9;
        calls[at(call::DEEP)].depth = 2;
        calls[at(call::DEEP)].parent_index = call::CREATE;

        let recipient = account(0xb0, block, index, 0);
        self.transaction(index, SUCCEEDED, recipient, calls, logs)
    }

    /// A transaction that did not succeed and whose logs and calls say
    /// nothing of it: only its status keeps them out of the tables.
    fn unsuccessful(&mut self, index: u32, status: i32) -> eth::TransactionTrace {
        let block = self.block;
        let plain = |position: u32| {
            transfer(
                account(0x70, block, index, 0),
                account(0xf0, block, index, position),
                account(0xd0, block, index, position),
                word(u128::from(amount(block, index, position))),
            )
        };
        let mut logs = vec![plain(0), plain(1), plain(2)];
        logs[1].topics.push(topic_of(&[0x33; 20]));
        logs[1].data = Bytes::new();
        logs[2].topics[0] = vec![0xee; 32].into();

        let made = |call_index: u32, kind: i32| {
            inner(
                kind,
                account(0xca, block, index, call_index),
                account(0xce, block, index, call_index),
                big(value(block, index, call_index)),
            )
        };
        let mut calls = vec![made(1, CALL), made(2, CALL), made(3, CREATE), made(4, CALL)];
        calls[1].state_reverted = true;
        calls[3].caller = account(0xca, block, index, 4)[..19].to_vec().into();
        let recipient = account(0xb0, block, index, 0);
        self.transaction(index, status, recipient, calls, logs)
    }

    fn creation(&mut self) -> eth::TransactionTrace {
        let (block, index) = (self.block, tx::CREATION);
        let contract = account(0xc0, block, index, 0);
        let worth = |call_index: u32| big(value(block, index, call_index));
        let calls = vec![
            inner(
                CREATE,
                account(0xca, block, index, 1),
                contract.clone(),
                worth(1),
            ),
            inner(
                CALL,
                contract.clone(),
                account(0xce, block, index, 2),
                worth(2),
            ),
            inner(
                CALL,
                contract.clone(),
                account(0xce, block, index, 3),
                worth(3),
            ),
        ];
        let logs = vec![transfer(
            contract.clone(),
            account(0xf0, block, index, 0),
            account(0xd0, block, index, 0),
            word(u128::from(amount(block, index, 0))),
        )];
        let mut trace = self.transaction(index, SUCCEEDED, contract, calls, logs);
        if self.version == 3 {
            // Not a root call: it keeps the ordinal it was recorded at.
            trace.calls[2].begin_ordinal = 0;
        }
        trace
    }

    fn plain(&mut self) -> eth::TransactionTrace {
        let (block, index) = (self.block, tx::PLAIN);
        let logs = (0..1 + (block % 4) as u32)
            .map(|position| {
                transfer(
                    account(0x70, block, index, 0),
                    account(0xf0, block, index, position),
                    account(0xd0, block, index, position),
                    word(u128::from(amount(block, index, position))),
                )
            })
            .collect();
        let made = |call_index: u32, worth: Option<eth::BigInt>| {
            inner(
                CALL,
                account(0xca, block, index, call_index),
                account(0xce, block, index, call_index),
                worth,
            )
        };
        let root = (block % 2 == 0)
            .then(|| big(value(block, index, 1)))
            .flatten();
        let calls = vec![made(1, root), made(2, big(value(block, index, 2)))];
        let recipient = account(0xb0, block, index, 0);
        self.transaction(index, SUCCEEDED, recipient, calls, logs)
    }

    /// The transactions of a quiet block: a succeeded one without a
    /// transfer or a value, and a failed one with both.
    fn quiet(&mut self) -> Vec<eth::TransactionTrace> {
        let block = self.block;
        let made = |index: u32, worth: Option<eth::BigInt>| {
            inner(
                CALL,
                account(0xca, block, index, 1),
                account(0xce, block, index, 1),
                worth,
            )
        };
        let event = |index: u32| {
            transfer(
                account(0x70, block, index, 0),
                account(0xf0, block, index, 0),
                account(0xd0, block, index, 0),
                word(u128::from(amount(block, index, 0))),
            )
        };
        let mut other = event(0);
        other.topics[0] = vec![0xee; 32].into();
        let failed = eth::TransactionTraceStatus::Failed as i32;
        vec![
            self.transaction(
                0,
                SUCCEEDED,
                account(0xb0, block, 0, 0),
                vec![made(0, None)],
                vec![other],
            ),
            self.transaction(
                1,
                failed,
                account(0xb0, block, 1, 0),
                vec![made(1, big(value(block, 1, 1)))],
                vec![event(1)],
            ),
        ]
    }
}

/// A synthetic chain: `blocks_per_day` blocks a UTC day from `start`, evenly
/// spaced on whole seconds, the first of them `first_block` at midnight.
#[derive(Clone, Debug)]
pub struct ProtoChain {
    pub start: NaiveDate,
    pub first_block: u64,
    pub blocks_per_day: u64,
    quiet: Vec<RangeInclusive<u64>>,
    empty: Vec<RangeInclusive<u64>>,
}

impl ProtoChain {
    /// A chain of full blocks whose block `first_block` is the first of
    /// `start` (`YYYY-MM-DD`).
    pub fn new(start: &str, first_block: u64, blocks_per_day: u64) -> Self {
        assert!(
            (1..=86_400).contains(&blocks_per_day),
            "a day has blocks, a whole second apart at least"
        );
        Self {
            start: NaiveDate::parse_from_str(start, "%Y-%m-%d")
                .unwrap_or_else(|error| panic!("{start}: {error}")),
            first_block,
            blocks_per_day,
            quiet: Vec::new(),
            empty: Vec::new(),
        }
    }

    /// The same chain, whose blocks `blocks` are quiet: they have rows in
    /// the lake and derive none (their candidates are in a failed
    /// transaction).
    pub fn quiet(mut self, blocks: RangeInclusive<u64>) -> Self {
        self.quiet.push(blocks);
        self
    }

    /// The same chain, whose blocks `blocks` have no transaction.
    pub fn empty(mut self, blocks: RangeInclusive<u64>) -> Self {
        self.empty.push(blocks);
        self
    }

    /// Day `n` of the chain, from 1, `YYYY-MM-DD`.
    pub fn day(&self, n: u64) -> String {
        assert!(n >= 1, "days count from 1");
        (self.start + chrono::Days::new(n - 1)).to_string()
    }

    /// The date `block` is in, `YYYY-MM-DD`.
    pub fn date_of(&self, block: u64) -> String {
        self.day((block - self.first_block) / self.blocks_per_day + 1)
    }

    /// The first block of day `n` (from 1).
    pub fn first_of(&self, n: u64) -> u64 {
        self.first_block + (n - 1) * self.blocks_per_day
    }

    /// The last block of day `n` (from 1).
    pub fn last_of(&self, n: u64) -> u64 {
        self.first_of(n) + self.blocks_per_day - 1
    }

    /// The time of `block`, in seconds since the epoch.
    pub fn seconds_of(&self, block: u64) -> i64 {
        let since = block - self.first_block;
        let day = self.start + chrono::Days::new(since / self.blocks_per_day);
        let midnight = day.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
        let slot = since % self.blocks_per_day;
        midnight + (slot * (86_400 / self.blocks_per_day)) as i64
    }

    /// The Firehose block version of `block`: 3 for an odd number, else 4.
    pub fn version_of(&self, block: u64) -> i32 {
        if block % 2 == 1 {
            3
        } else {
            4
        }
    }

    /// The kind of `block`.
    pub fn kind_of(&self, block: u64) -> Kind {
        let within = |ranges: &[RangeInclusive<u64>]| ranges.iter().any(|r| r.contains(&block));
        if within(&self.empty) {
            Kind::Empty
        } else if within(&self.quiet) {
            Kind::Quiet
        } else {
            Kind::Full
        }
    }

    /// Block `number`, as Firehose serves it at `EXTENDED` detail.
    pub fn block(&self, number: u64) -> eth::Block {
        assert!(number >= self.first_block, "a block of the chain");
        let version = self.version_of(number);
        let mut assembly = Assembly {
            block: number,
            version,
            ordinal: 0,
            block_index: 0,
        };
        let transactions = match self.kind_of(number) {
            Kind::Empty => Vec::new(),
            Kind::Quiet => assembly.quiet(),
            Kind::Full => {
                let mut transactions = vec![
                    assembly.catalogue(),
                    assembly.unsuccessful(tx::FAILED, eth::TransactionTraceStatus::Failed as i32),
                    assembly
                        .unsuccessful(tx::REVERTED, eth::TransactionTraceStatus::Reverted as i32),
                    assembly.unsuccessful(tx::UNKNOWN, eth::TransactionTraceStatus::Unknown as i32),
                    assembly.creation(),
                ];
                if !number.is_multiple_of(3) {
                    transactions.push(assembly.plain());
                }
                transactions
            }
        };
        // System calls are outside the transaction tables.
        let system_call = eth::Call {
            index: 1,
            call_type: CALL,
            caller: account(0x5c, number, 0, 0).into(),
            address: account(0x5d, number, 0, 0).into(),
            value: big(number),
            begin_ordinal: assembly.next(),
            ..Default::default()
        };
        eth::Block {
            number,
            hash: hash_of_block(number).into(),
            ver: version,
            detail_level: eth::block::DetailLevel::DetaillevelExtended as i32,
            header: Some(eth::BlockHeader {
                number,
                parent_hash: hash_of_block(number - 1).into(),
                hash: hash_of_block(number).into(),
                timestamp: Some(prost_types::Timestamp {
                    seconds: self.seconds_of(number),
                    nanos: 0,
                }),
                ..Default::default()
            }),
            transaction_traces: transactions,
            system_calls: vec![system_call],
            ..Default::default()
        }
    }

    /// The blocks `numbers`, in order.
    pub fn blocks(&self, numbers: RangeInclusive<u64>) -> Vec<eth::Block> {
        numbers.map(|number| self.block(number)).collect()
    }
}

/// `block` as the payload Firehose serves (`Any.value`).
pub fn payload(block: &eth::Block) -> Vec<u8> {
    block.encode_to_vec()
}

/// The retained mainnet block 26,049,575 (2026-09-24; 182 transactions), as
/// served: `blocks/tests/fixtures/evm-mainnet/block.pb`.
pub fn mainnet_26049575() -> Vec<u8> {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    std::fs::read(fixtures.join("evm-mainnet/block.pb")).unwrap()
}

/// The retained mainnet block 26,000,004 (2026-09-17; 397 transactions), as
/// served: `blocks/tests/fixtures/evm-mainnet-26000004/block.pb.zst`,
/// decompressed.
pub fn mainnet_26000004() -> Vec<u8> {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let compressed = std::fs::read(fixtures.join("evm-mainnet-26000004/block.pb.zst")).unwrap();
    zstd::decode_all(&compressed[..]).unwrap()
}

/// The block of a served payload.
pub fn decode(payload: &[u8]) -> eth::Block {
    eth::Block::decode(payload).expect("an Ethereum block")
}
