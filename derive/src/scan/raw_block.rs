//! Reassemble just the Extended fields consumed by the balance projectors.
//! This is deliberately not a wire round trip. For example an ERC-20 cut
//! bound needs the delivered block length, not the size of this projection.
//!
//! Each list uses its original position within its parent. The producer's
//! index and ordinal can repeat. Neither can substitute for the position.
//! Persistence is recomputed upstream; the flattened persisted flag may be
//! unknown and cannot model every native adjustment.

mod inputs;
mod row;
#[cfg(test)]
mod tests;

use deltalake_core::arrow::array::RecordBatch;
use firehose_protos::sf::ethereum::r#type::v2 as eth;
use tiny_keccak::{Hasher, Keccak};

use crate::source::EXTENDED;
pub(super) use inputs::{tables, tables_qualified, BLOCKS, QUALIFIED_BLOCKS};
use row::Row;

type Result<T> = std::result::Result<T, String>;

/// A narrowed Core replay cannot stand in for the evidence a qualified
/// decoder checks, even if both consume the same protobuf type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Projection {
    Native,
    Erc20,
    Qualified,
}

impl Projection {
    fn core(erc20: bool) -> Self {
        if erc20 {
            Self::Erc20
        } else {
            Self::Native
        }
    }
}

struct ExpectedTrace {
    // Keep the canonical text once per transaction. Decoding this hash for
    // every effect would allocate another 32 bytes for every storage row.
    hash: String,
    calls: usize,
    receipt_logs: usize,
}

pub(super) struct RawBlock {
    block: eth::Block,
    id: String,
    micros: i64,
    length: usize,
    expected_transactions: usize,
    traces: Vec<ExpectedTrace>,
    projection: Projection,
}

impl RawBlock {
    pub(super) fn new(batch: &RecordBatch, row: usize, native: bool, erc20: bool) -> Result<Self> {
        debug_assert!(native || erc20);
        Self::from_row(batch, row, Projection::core(erc20))
    }

    pub(super) fn new_qualified(batch: &RecordBatch, row: usize) -> Result<Self> {
        Self::from_row(batch, row, Projection::Qualified)
    }

    fn from_row(batch: &RecordBatch, row: usize, projection: Projection) -> Result<Self> {
        let r = Row(batch, row);
        let number: u64 = r.unsigned("block_num")?;
        let id = r.string("block_id")?;
        if r.string("detail_level")? != EXTENDED || r.int("detail_level_code")? != 0 {
            return Err("raw v2 balances require Extended blocks".into());
        }
        if r.unsigned::<u64>("number")? != number
            || r.string("hash")? != id
            || !r.flag("header_present")?
            || r.unsigned::<u64>("header_number")? != number
        {
            return Err("inconsistent raw v2 block identity".into());
        }
        let length = r.unsigned("payload_length")?;
        if length == 0 {
            return Err("missing delivered block length".into());
        }
        let mut header = eth::BlockHeader {
            number,
            parent_hash: r.bytes("parent_hash")?,
            state_root: r.bytes("state_root")?,
            // An absent genesis timestamp has two nulls. Preserve that
            // absence for Core's hash and time check. A partial pair is corrupt.
            timestamp: if number == 0
                && projection != Projection::Qualified
                && r.null("header_timestamp_seconds")?
                && r.null("header_timestamp_nanos")?
            {
                None
            } else {
                Some(prost_types::Timestamp {
                    seconds: r.long("header_timestamp_seconds")?,
                    nanos: r.int("header_timestamp_nanos")?,
                })
            },
            mix_hash: r.bytes("mix_hash")?,
            coinbase: r.bytes("coinbase")?,
            base_fee_per_gas: r.optional_amount("base_fee_per_gas")?,
            gas_used: r.unsigned("gas_used")?,
            ..Default::default()
        };
        if projection == Projection::Qualified {
            // Never synthesize this from block_id. Governance verifies the
            // producer's header independently of the outer block hash.
            if r.string("header_hash")? != id {
                return Err("raw v2 header hash mismatch".into());
            }
            header.hash = r.bytes("header_hash")?;
        }
        Ok(Self {
            block: eth::Block {
                number,
                hash: r.bytes("hash")?,
                ver: r.int("ver")?,
                header: Some(header),
                ..Default::default()
            },
            id: id.to_owned(),
            micros: r.time()?,
            length,
            expected_transactions: r.unsigned("num_transactions")?,
            traces: Vec::new(),
            projection,
        })
    }

    pub(super) fn push(&mut self, table: &str, batch: &RecordBatch, row: usize) -> Result<()> {
        let r = Row(batch, row);
        if r.unsigned::<u64>("block_num")? != self.block.number
            || r.unsigned::<u64>("block_number")? != self.block.number
            || r.string("block_id")? != self.id
            || r.time()? != self.micros
        {
            return Err(format!(
                "{table} identity mismatch at block {}",
                self.block.number
            ));
        }
        match table {
            "transactions" => self.transaction(&r),
            "system_calls" => {
                r.position("system_call_index", self.block.system_calls.len())?;
                let mut call = eth::Call {
                    index: r.unsigned("call_index")?,
                    state_reverted: r.flag("state_reverted")?,
                    ..Default::default()
                };
                if self.projection == Projection::Qualified {
                    call.address = r.bytes("address")?;
                    call.caller = r.bytes("caller")?;
                    call.begin_ordinal = r.unsigned("begin_ordinal")?;
                }
                self.block.system_calls.push(call);
                Ok(())
            }
            "system_call_logs" | "system_keccak_preimages" => {
                let call = self.system_call(&r, table)?;
                effect(table, &r, call, Projection::Qualified)
            }
            "system_balance_changes" | "system_storage_changes" | "system_code_changes" => {
                self.system_effect(table, &r)
            }
            _ => self.transaction_child(table, &r),
        }
    }

    fn transaction(&mut self, r: &Row<'_>) -> Result<()> {
        r.position("tx_position", self.block.transaction_traces.len())?;
        if self.traces.len() >= self.expected_transactions {
            return Err("extra transaction in raw v2 block".into());
        }
        let (receipt, receipt_logs) = if self.projection == Projection::Qualified {
            if !r.flag("receipt_present")? {
                return Err("missing raw v2 receipt".into());
            }
            (
                Some(eth::TransactionReceipt {
                    cumulative_gas_used: r.unsigned("cumulative_gas_used")?,
                    ..Default::default()
                }),
                r.unsigned("num_logs")?,
            )
        } else {
            (None, 0)
        };
        self.traces.push(ExpectedTrace {
            hash: r.string("hash")?.to_owned(),
            calls: r.unsigned("num_calls")?,
            receipt_logs,
        });
        self.block.transaction_traces.push(eth::TransactionTrace {
            index: r.unsigned("index")?,
            hash: r.bytes("hash")?,
            from: r.bytes("from")?,
            to: r.bytes("to")?,
            value: r.amount("value", "value_present")?,
            input: r.bytes("input")?,
            nonce: r.unsigned("nonce")?,
            gas_limit: r.unsigned("gas_limit")?,
            gas_used: r.unsigned("gas_used")?,
            gas_price: r.optional_amount("gas_price")?,
            r#type: r.int("type_code")?,
            status: r.int("status_code")?,
            begin_ordinal: r.unsigned("begin_ordinal")?,
            end_ordinal: r.unsigned("end_ordinal")?,
            receipt,
            ..Default::default()
        });
        Ok(())
    }

    fn transaction_child(&mut self, table: &str, r: &Row<'_>) -> Result<()> {
        let position: usize = r.unsigned("tx_position")?;
        let tx = self
            .block
            .transaction_traces
            .get_mut(position)
            .ok_or("missing transaction at tx_position")?;
        let trace = &self.traces[position];
        if r.unsigned::<u32>("tx_index")? != tx.index || r.string("tx_hash")? != trace.hash {
            return Err("inconsistent transaction identity".into());
        }
        match table {
            "logs" => {
                let receipt = tx.receipt.as_mut().ok_or("missing raw v2 receipt")?;
                r.position("receipt_log_position", receipt.logs.len())?;
                if receipt.logs.len() >= trace.receipt_logs {
                    return Err("extra log in raw v2 receipt".into());
                }
                receipt.logs.push(log(r, Projection::Qualified, true)?);
            }
            "set_code_authorizations" => {
                r.position("authorization_index", tx.set_code_authorizations.len())?;
                tx.set_code_authorizations.push(authorization(r)?);
            }
            "calls" => {
                r.position("call_position", tx.calls.len())?;
                if tx.calls.len() >= trace.calls {
                    return Err("extra call in raw v2 transaction".into());
                }
                let call = frame(r, self.projection)?;
                // A failed SetCode transaction with no recorded root begin
                // checks the candidate ordinal across every frame, even a
                // reverted child. Other traces must have empty lists.
                if !call.gas_changes.is_empty()
                    && (tx.r#type != eth::transaction_trace::Type::TrxTypeSetCode as i32
                        || tx.status == eth::TransactionTraceStatus::Succeeded as i32
                        || tx.calls.first().unwrap_or(&call).begin_ordinal != 0)
                {
                    return Err("unexpected set_code_gas_ordinals on raw v2 call".into());
                }
                tx.calls.push(call);
            }
            _ => {
                let call = tx
                    .calls
                    .get_mut(r.unsigned::<usize>("call_position")?)
                    .ok_or("missing parent call at call_position")?;
                check_frame(call, r, table)?;
                effect(table, r, call, self.projection)?;
            }
        }
        Ok(())
    }

    fn system_call(&mut self, r: &Row<'_>, table: &str) -> Result<&mut eth::Call> {
        let call = self
            .block
            .system_calls
            .get_mut(r.unsigned::<usize>("system_call_index")?)
            .ok_or("missing parent system call")?;
        check_frame(call, r, table)?;
        Ok(call)
    }

    fn system_effect(&mut self, table: &str, r: &Row<'_>) -> Result<()> {
        match r.string("scope")? {
            "BLOCK" if table != "system_storage_changes" => {
                if !r.null("system_call_index")?
                    || !r.null("call_index")?
                    || !r.null("state_reverted")?
                {
                    return Err("block change has a system frame".into());
                }
                if table == "system_balance_changes" {
                    r.position("change_position", self.block.balance_changes.len())?;
                    self.block.balance_changes.push(balance(r)?);
                } else {
                    r.position("change_position", self.block.code_changes.len())?;
                    self.block.code_changes.push(code(r)?);
                }
            }
            "SYSTEM_CALL" => {
                let projection = self.projection;
                effect(table, r, self.system_call(r, table)?, projection)?;
            }
            _ => return Err("invalid system change scope".into()),
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(eth::Block, usize)> {
        if self.block.transaction_traces.len() != self.expected_transactions {
            return Err("raw v2 transaction count mismatch".into());
        }
        let mut gas = 0u64;
        for (position, (tx, trace)) in self
            .block
            .transaction_traces
            .iter()
            .zip(self.traces)
            .enumerate()
        {
            if tx.calls.len() != trace.calls {
                return Err(format!(
                    "raw v2 call count mismatch for transaction {}",
                    tx.index
                ));
            }
            if self.projection == Projection::Qualified {
                // A filtered block can keep its original hash. A coherent
                // prefix still must account for all gas in the header.
                if tx.index as usize != position || tx.hash.len() != 32 || tx.gas_used == 0 {
                    return Err(format!(
                        "incomplete raw v2 transaction at position {position}"
                    ));
                }
                let receipt = tx.receipt.as_ref().ok_or("missing raw v2 receipt")?;
                if receipt.logs.len() != trace.receipt_logs {
                    return Err(format!(
                        "raw v2 receipt log count mismatch for transaction {position}"
                    ));
                }
                gas = gas.checked_add(tx.gas_used).ok_or("raw v2 gas overflow")?;
                if receipt.cumulative_gas_used != gas {
                    return Err(format!(
                        "inconsistent cumulative gas for transaction {position}"
                    ));
                }
            }
        }
        if self.projection == Projection::Qualified
            && self.block.header.as_ref().map(|h| h.gas_used) != Some(gas)
        {
            return Err("raw v2 transaction gas total disagrees with header".into());
        }
        Ok((self.block, self.length))
    }
}

fn check_frame(call: &eth::Call, r: &Row<'_>, table: &str) -> Result<()> {
    let matches = match table {
        "keccak_preimages" => true,
        "system_keccak_preimages" => r.unsigned::<u64>("begin_ordinal")? == call.begin_ordinal,
        _ => r.flag("state_reverted")? == call.state_reverted,
    };
    if r.unsigned::<u32>("call_index")? != call.index || !matches {
        return Err(format!("{table} identity disagrees with parent call"));
    }
    Ok(())
}

fn authorization(r: &Row<'_>) -> Result<eth::SetCodeAuthorization> {
    let authority = match (r.flag("authority_present")?, r.null("authority")?) {
        (false, true) => None,
        (false, false) => return Err("unexpected EIP-7702 authority".into()),
        (true, true) => Some(Default::default()),
        (true, false) => Some(r.bytes("authority")?),
    };
    Ok(eth::SetCodeAuthorization {
        discarded: r.flag("discarded")?,
        nonce: r.auth_nonce()?,
        authority,
        address: if r.null("address")? {
            Default::default()
        } else {
            r.bytes("address")?
        },
        ..Default::default()
    })
}

fn frame(r: &Row<'_>, projection: Projection) -> Result<eth::Call> {
    let mut call = eth::Call {
        index: r.unsigned("call_index")?,
        parent_index: r.unsigned("parent_index")?,
        depth: r.unsigned("depth")?,
        call_type: r.int("call_type_code")?,
        caller: r.bytes("caller")?,
        address: r.bytes("address")?,
        value: r.amount("value", "value_present")?,
        gas_limit: r.unsigned("gas_limit")?,
        input: r.bytes("input")?,
        state_reverted: r.flag("state_reverted")?,
        suicide: r.flag("suicide")?,
        gas_changes: r.set_code_gas_changes()?,
        begin_ordinal: r.unsigned("begin_ordinal")?,
        end_ordinal: r.unsigned("end_ordinal")?,
        ..Default::default()
    };
    if projection != Projection::Native {
        call.return_data = r.bytes("output")?;
        call.status_failed = r.flag("status_failed")?;
        call.status_reverted = r.flag("status_reverted")?;
        call.executed_code = r.flag("executed_code")?;
    }
    if projection == Projection::Qualified {
        call.address_delegates_to = match (
            r.flag("address_delegates_to_present")?,
            r.null("address_delegates_to")?,
        ) {
            (false, true) => None,
            (false, false) => return Err("unexpected EIP-7702 delegation".into()),
            (true, true) => Some(Default::default()),
            (true, false) => Some(r.bytes("address_delegates_to")?),
        };
    }
    Ok(call)
}

fn balance(r: &Row<'_>) -> Result<eth::BalanceChange> {
    Ok(eth::BalanceChange {
        address: r.bytes("address")?,
        old_value: r.amount("old_value", "old_value_present")?,
        new_value: r.amount("new_value", "new_value_present")?,
        reason: r.int("reason_code")?,
        ordinal: r.unsigned("ordinal")?,
    })
}

fn code(r: &Row<'_>) -> Result<eth::CodeChange> {
    Ok(eth::CodeChange {
        address: r.bytes("address")?,
        old_hash: r.bytes("old_hash")?,
        new_hash: r.bytes("new_hash")?,
        new_code: r.bytes("new_code")?,
        ordinal: r.unsigned("ordinal")?,
        ..Default::default()
    })
}

/// Receipt and call logs are independent sequences. Only the receipt
/// table encodes empty byte payloads as null.
fn log(r: &Row<'_>, projection: Projection, receipt: bool) -> Result<eth::Log> {
    let mut log = eth::Log {
        ordinal: r.unsigned("ordinal")?,
        ..Default::default()
    };
    if projection != Projection::Native {
        log.address = r.bytes("address")?;
        log.topics = r.topics()?;
        if !receipt || !r.null("data")? {
            log.data = r.bytes("data")?;
        }
    }
    if projection == Projection::Qualified {
        log.index = r.unsigned("log_index")?;
        log.block_index = r.unsigned("block_index")?;
    }
    Ok(log)
}

fn effect(table: &str, r: &Row<'_>, call: &mut eth::Call, projection: Projection) -> Result<()> {
    if matches!(table, "keccak_preimages" | "system_keccak_preimages") {
        return preimage(r, call);
    }
    if matches!(table, "call_logs" | "system_call_logs") {
        r.position("call_log_position", call.logs.len())?;
        call.logs.push(log(r, projection, false)?);
        return Ok(());
    }
    let ordinal = r.unsigned("ordinal")?;
    match table {
        "balance_changes" | "system_balance_changes" => {
            r.position("change_position", call.balance_changes.len())?;
            call.balance_changes.push(balance(r)?);
        }
        "nonce_changes" => {
            r.position("change_position", call.nonce_changes.len())?;
            call.nonce_changes.push(eth::NonceChange {
                address: r.bytes("address")?,
                old_value: r.unsigned("old_value")?,
                new_value: r.unsigned("new_value")?,
                ordinal,
            });
        }
        "account_creations" => {
            // The deprecated field still identifies failed 7702 effects.
            #[allow(deprecated)]
            let creations = &mut call.account_creations;
            r.position("change_position", creations.len())?;
            creations.push(eth::AccountCreation {
                account: r.bytes("account")?,
                ordinal,
            });
        }
        "code_changes" | "system_code_changes" => {
            r.position("change_position", call.code_changes.len())?;
            call.code_changes.push(code(r)?);
        }
        "storage_changes" | "system_storage_changes" => {
            r.position("change_position", call.storage_changes.len())?;
            let mut change = eth::StorageChange {
                ordinal,
                ..Default::default()
            };
            if projection != Projection::Native {
                change.address = r.bytes("address")?;
                change.key = r.bytes("key")?;
                change.old_value = r.bytes("old_value")?;
                change.new_value = r.bytes("new_value")?;
            }
            call.storage_changes.push(change);
        }
        _ => return Err(format!("unexpected raw balance input {table}")),
    }
    Ok(())
}

fn preimage(r: &Row<'_>, call: &mut eth::Call) -> Result<()> {
    let hash = r.bytes("hash")?;
    let bytes = r.bytes("preimage")?;
    let mut calculated = [0; 32];
    let mut hasher = Keccak::v256();
    hasher.update(&bytes);
    hasher.finalize(&mut calculated);
    if calculated[..] != hash[..] {
        return Err("raw Keccak digest mismatch".into());
    }
    // Firehose uses unprefixed hexadecimal map keys. Raw v2 canonicalizes
    // spelling, so reject any duplicate within the same frame.
    if call
        .keccak_preimages
        .insert(hex::encode(hash), hex::encode(bytes))
        .is_some()
    {
        return Err("duplicate raw Keccak digest in frame".into());
    }
    Ok(())
}
