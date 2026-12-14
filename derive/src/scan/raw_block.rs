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
pub(super) use inputs::{tables, BLOCKS};
use row::Row;

type Result<T> = std::result::Result<T, String>;

struct ExpectedTrace {
    // Keep the canonical text once per transaction. Decoding this hash for
    // every effect would allocate another 32 bytes for every storage row.
    hash: String,
    calls: usize,
}

pub(super) struct RawBlock {
    block: eth::Block,
    id: String,
    micros: i64,
    length: usize,
    expected_transactions: usize,
    traces: Vec<ExpectedTrace>,
    erc20: bool,
}

impl RawBlock {
    pub(super) fn new(batch: &RecordBatch, row: usize, native: bool, erc20: bool) -> Result<Self> {
        debug_assert!(native || erc20);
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
        let header = eth::BlockHeader {
            number,
            parent_hash: r.bytes("parent_hash")?,
            state_root: r.bytes("state_root")?,
            timestamp: Some(prost_types::Timestamp {
                seconds: r.long("header_timestamp_seconds")?,
                nanos: r.int("header_timestamp_nanos")?,
            }),
            mix_hash: r.bytes("mix_hash")?,
            coinbase: r.bytes("coinbase")?,
            base_fee_per_gas: r.optional_amount("base_fee_per_gas")?,
            gas_used: r.unsigned("gas_used")?,
            ..Default::default()
        };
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
            erc20,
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
                self.block.system_calls.push(eth::Call {
                    index: r.unsigned("call_index")?,
                    state_reverted: r.flag("state_reverted")?,
                    ..Default::default()
                });
                Ok(())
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
        self.traces.push(ExpectedTrace {
            hash: r.string("hash")?.to_owned(),
            calls: r.unsigned("num_calls")?,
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
            "set_code_authorizations" => {
                r.position("authorization_index", tx.set_code_authorizations.len())?;
                tx.set_code_authorizations.push(authorization(r)?);
            }
            "calls" => {
                r.position("call_position", tx.calls.len())?;
                if tx.calls.len() >= trace.calls {
                    return Err("extra call in raw v2 transaction".into());
                }
                tx.calls.push(frame(r, self.erc20)?);
            }
            _ => {
                let call = tx
                    .calls
                    .get_mut(r.unsigned::<usize>("call_position")?)
                    .ok_or("missing parent call at call_position")?;
                check_frame(call, r, table)?;
                effect(table, r, call, self.erc20)?;
            }
        }
        Ok(())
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
                let call = self
                    .block
                    .system_calls
                    .get_mut(r.unsigned::<usize>("system_call_index")?)
                    .ok_or("missing parent system call")?;
                check_frame(call, r, table)?;
                effect(table, r, call, self.erc20)?;
            }
            _ => return Err("invalid system change scope".into()),
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(eth::Block, usize)> {
        if self.block.transaction_traces.len() != self.expected_transactions {
            return Err("raw v2 transaction count mismatch".into());
        }
        for (tx, trace) in self.block.transaction_traces.iter().zip(self.traces) {
            if tx.calls.len() != trace.calls {
                return Err(format!(
                    "raw v2 call count mismatch for transaction {}",
                    tx.index
                ));
            }
        }
        Ok((self.block, self.length))
    }
}

fn check_frame(call: &eth::Call, r: &Row<'_>, table: &str) -> Result<()> {
    if r.unsigned::<u32>("call_index")? != call.index
        || (table != "keccak_preimages" && r.flag("state_reverted")? != call.state_reverted)
    {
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

fn frame(r: &Row<'_>, erc20: bool) -> Result<eth::Call> {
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
        begin_ordinal: r.unsigned("begin_ordinal")?,
        end_ordinal: r.unsigned("end_ordinal")?,
        ..Default::default()
    };
    if erc20 {
        call.return_data = r.bytes("output")?;
        call.status_failed = r.flag("status_failed")?;
        call.status_reverted = r.flag("status_reverted")?;
        call.executed_code = r.flag("executed_code")?;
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

fn effect(table: &str, r: &Row<'_>, call: &mut eth::Call, erc20: bool) -> Result<()> {
    if table == "keccak_preimages" {
        return preimage(r, call);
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
        "gas_changes" => {
            r.position("change_position", call.gas_changes.len())?;
            call.gas_changes.push(eth::GasChange {
                ordinal,
                ..Default::default()
            });
        }
        "code_changes" | "system_code_changes" => {
            r.position("change_position", call.code_changes.len())?;
            call.code_changes.push(code(r)?);
        }
        "call_logs" => {
            r.position("call_log_position", call.logs.len())?;
            let mut log = eth::Log {
                ordinal,
                ..Default::default()
            };
            if erc20 {
                log.address = r.bytes("address")?;
                log.topics = r.topics()?;
                log.data = r.bytes("data")?;
            }
            call.logs.push(log);
        }
        "storage_changes" | "system_storage_changes" => {
            r.position("change_position", call.storage_changes.len())?;
            let mut change = eth::StorageChange {
                ordinal,
                ..Default::default()
            };
            if erc20 {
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
