//! Replay material for the ERC20 projection pinned at 2e300918.
//!
//! This is a projection, never a replacement Extended block. The caller must
//! pass the ORIGINAL delivered length to run_sized and certify the output at
//! capture. Re-audit the fields, selectors and cut bounds with each pin change.

use std::collections::BTreeSet;

use firehose_protos::sf::ethereum::r#type::v2 as eth;
use prost::Message;
use tiny_keccak::{Hasher, Keccak};

mod shared;
pub(crate) use shared::RawPreimage;

pub(crate) struct Packed {
    pub(crate) producer_version: i64,
    pub(crate) frames: Vec<u8>,
    pub(crate) preimages: Vec<u8>,
}

const SUCCEEDED: i32 = eth::TransactionTraceStatus::Succeeded as i32;
const MAX_BYTES: usize = erc20_balances::BLOCK_ELEMENT_MEMORY_LIMIT;
const BALANCE_OF: [u8; 4] = [0x70, 0xa0, 0x82, 0x31];
const SCALED_BALANCE_OF: [u8; 4] = [0x1d, 0xa2, 0x4f, 0x3e];

fn decode(bytes: &[u8]) -> Result<eth::Block, String> {
    if bytes.is_empty() || bytes.len() > MAX_BYTES {
        return Err("invalid ERC20 input size".into());
    }
    let block = eth::Block::decode(bytes).map_err(|_| "invalid ERC20 block encoding")?;
    if block.detail_level != 0 || !(3..=5).contains(&block.ver) {
        return Err("unsupported Extended producer for ERC20".into());
    }
    if block.hash.len() != 32
        || !block.header.as_ref().is_some_and(|h| {
            h.number == block.number
                && h.parent_hash.len() == 32
                && h.state_root.len() == 32
                && h.timestamp.is_some()
        })
        || block
            .transaction_traces
            .iter()
            .any(|t| !(1..=3).contains(&t.status) || t.calls.is_empty())
    {
        return Err("incomplete ERC20 block".into());
    }
    Ok(block)
}

#[cfg(test)]
fn pack(bytes: &[u8]) -> Result<Packed, String> {
    pack_with_raw(bytes, None)
}

pub(crate) fn pack_with_raw(bytes: &[u8], raw: Option<&[RawPreimage]>) -> Result<Packed, String> {
    let mut block = decode(bytes)?;
    let mut preimages = match raw {
        Some(rows) => shared::capture(&block, rows)?.to_vec(),
        None => Vec::new(),
    };
    let mut frame = 0_u32;
    for tx in &mut block.transaction_traces {
        let reads = raw.is_none().then(|| read_holders(tx));
        let failed_auth = tx.status != SUCCEEDED
            && tx.r#type == eth::transaction_trace::Type::TrxTypeSetCode as i32;
        // infer::cut_possible tests the total lengths *within* a transaction.
        // Above a threshold keep that dimension intact for internal calls.
        let internal = || tx.calls.iter().filter(|c| c.depth > 0);
        let long_in =
            block.ver >= 5 && internal().map(|c| c.input.len()).sum::<usize>() > (25 << 20);
        let long_out =
            block.ver >= 5 && internal().map(|c| c.return_data.len()).sum::<usize>() > (25 << 19);
        for c in &mut tx.calls {
            let before = preimages.len();
            if let Some(reads) = reads.as_ref().filter(|_| tx.status == SUCCEEDED) {
                extract(frame, c, reads, &mut preimages)?;
            }
            // B-20 rejects even non-voting entries. If extraction discarded
            // them all, keep one original pair in the private frame. Pick a
            // stable witness regardless of protobuf map iteration order.
            if raw.is_none() && before == preimages.len() && needs_map_witness(c) {
                if let Some(key) = c.keccak_preimages.keys().min().cloned() {
                    c.keccak_preimages.retain(|k, _| k == &key);
                }
            } else {
                c.keccak_preimages.clear();
            }
            frame = frame.checked_add(1).ok_or("too many ERC20 calls")?;
            compact_call(c, failed_auth, long_in, long_out);
        }
        // BaseTime uses the second Optimism deposit. No other transaction
        // input, receipt copy of logs, signature or access list is needed.
        let base_time = tx.index == 1
            && tx.r#type == eth::transaction_trace::Type::TrxTypeOptimismDeposit as i32;
        *tx = eth::TransactionTrace {
            index: tx.index,
            r#type: tx.r#type,
            status: tx.status,
            from: std::mem::take(&mut tx.from),
            to: std::mem::take(&mut tx.to),
            gas_used: tx.gas_used,
            nonce: tx.nonce,
            begin_ordinal: tx.begin_ordinal,
            end_ordinal: tx.end_ordinal,
            input: if base_time {
                std::mem::take(&mut tx.input)
            } else {
                Default::default()
            },
            calls: std::mem::take(&mut tx.calls),
            set_code_authorizations: if failed_auth {
                std::mem::take(&mut tx.set_code_authorizations)
            } else {
                Vec::new()
            },
            ..Default::default()
        };
    }
    // System calls contribute persisted writes, never votes or keyed reads.
    for c in &mut block.system_calls {
        c.keccak_preimages.clear();
        compact_call(c, false, false, false);
    }
    ordinals(&mut block.balance_changes);
    removals(&mut block.code_changes);
    let h = block.header.ok_or("missing ERC20 header")?;
    block.header = Some(eth::BlockHeader {
        parent_hash: h.parent_hash,
        state_root: h.state_root,
        number: h.number,
        timestamp: h.timestamp,
        gas_used: h.gas_used,
        mix_hash: h.mix_hash,
        ..Default::default()
    });
    block.size = 0;
    block.uncles.clear();
    block.withdrawals.clear();
    Ok(Packed {
        producer_version: i64::from(block.ver),
        frames: block.encode_to_vec(),
        preimages,
    })
}

// Bor ordering compares storage and balance ordinals, including no-ops.
fn ordinals(changes: &mut [eth::BalanceChange]) {
    for c in changes {
        *c = eth::BalanceChange {
            ordinal: c.ordinal,
            ..Default::default()
        };
    }
}

// The only code effect inference uses outside failed authorizations is
// removal. Neither the old bytecode nor the body of new deployments is read.
fn removals(changes: &mut Vec<eth::CodeChange>) {
    changes.retain(|c| c.old_hash != c.new_hash && c.new_code.is_empty());
    for c in changes {
        c.old_code.clear();
    }
}

fn compact_call(c: &mut eth::Call, failed_auth: bool, long_in: bool, long_out: bool) {
    c.gas_consumed = 0;
    c.address_delegates_to = None;
    c.failure_reason.clear();
    ordinals(&mut c.balance_changes);
    // Failed SetCode persistence and its self-authorization retry inspect
    // every kind of record for a boundary ordinal, plus the delegation bytes.
    if !failed_auth {
        c.gas_changes.clear();
        c.nonce_changes.clear();
        #[allow(deprecated)]
        c.account_creations.clear();
        removals(&mut c.code_changes);
    }
    for log in &mut c.logs {
        log.index = 0;
        log.block_index = 0;
    }
    if c.depth == 0 || !long_in {
        // Keep one byte past each exact transfer ABI to distinguish trailing
        // data. Paired transfers and approvals always have writes.
        let cap = match c.input.get(..4) {
            Some([0xa9, 0x05, 0x9c, 0xbb] | [0x09, 0x5e, 0xa7, 0xb3])
                if !c.storage_changes.is_empty() =>
            {
                69
            }
            Some([0x23, 0xb8, 0x72, 0xdd]) if !c.storage_changes.is_empty() => 101,
            Some([0x40, 0xc1, 0x0f, 0x19] | [0x9d, 0xc2, 0x9f, 0xac]) => 68,
            Some(
                [0xf3, 0xbd, 0xc2, 0x28]
                | [0x2e, 0x1a, 0x7d, 0x4d]
                | [0xa0, 0x71, 0x2d, 0x68]
                | [0x42, 0x96, 0x6c, 0x68],
            ) => 36,
            Some(s) if s == BALANCE_OF || s == SCALED_BALANCE_OF => 37,
            _ => 4,
        };
        c.input.truncate(cap);
    }
    if (c.depth == 0 || !long_out) && c.return_data.len() != 32 {
        // Preserve empty vs malformed nonempty vs a complete word (including
        // a beacon lookup before a delegatecall).
        c.return_data.truncate(1);
    }
}

// Only infer::b20::vote checks map emptiness independently of a key.
fn needs_map_witness(c: &eth::Call) -> bool {
    !c.executed_code
        && !c.storage_changes.is_empty()
        && c.address.len() == 20
        && c.address[0] == 0xb2
        && c.address[1..11] == [0; 10]
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    let mut keccak = Keccak::v256();
    keccak.update(bytes);
    let mut key = [0; 32];
    keccak.finalize(&mut key);
    key
}

// A clean read can inspect its delegatecalls' maps, including read-only
// calls. Use a transaction-wide superset of its possible holders.
fn read_holders(tx: &eth::TransactionTrace) -> BTreeSet<[u8; 20]> {
    tx.calls
        .iter()
        .filter(|c| {
            !c.status_failed
                && c.return_data.len() == 32
                && c.input.len() >= 36
                && (c.input[..4] == BALANCE_OF || c.input[..4] == SCALED_BALANCE_OF)
                && c.input[4..16] == [0; 12]
        })
        .filter_map(|c| c.input[16..36].try_into().ok())
        .collect()
}

// One fixed-width frame position (transaction order, then call vector
// order), one length byte and the raw 32/64 bytes. No hash is stored. The
// high bit denotes a non-lowercase key: upstream scans such keys for reads
// but its direct storage lookup only matches lowercase. Sorting removes
// protobuf map iteration order. An empty column value means no evidence.
fn extract(
    frame: u32,
    c: &eth::Call,
    reads: &BTreeSet<[u8; 20]>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    if c.keccak_preimages.is_empty() {
        return Ok(());
    }
    let mut wanted = BTreeSet::new();
    for change in &c.storage_changes {
        let mut word = [0u8; 32];
        if let Some(start) = 32usize.checked_sub(change.key.len()) {
            word[start..].copy_from_slice(&change.key);
            wanted.insert(word);
        }
    }
    if wanted.is_empty() && reads.is_empty() {
        return Ok(());
    }
    // Any verified 64-byte preimage of a written key or of a mapping's
    // *base* can veto a vote, even without a padded address. Follow one
    // inner level for nested mappings and DS-token allowances.
    let mut nested = BTreeSet::new();
    let mut verified = Vec::new();
    for (key, value) in &c.keccak_preimages {
        if key.len() != 64 || !matches!(value.len(), 64 | 128) {
            continue;
        }
        let mut hash = [0; 32];
        let Ok(data) = ::hex::decode(value) else {
            continue;
        };
        if ::hex::decode_to_slice(key, &mut hash).is_err() || digest(&data) != hash {
            continue;
        }
        let scan_only = key.bytes().any(|b| b.is_ascii_uppercase());
        let write = !scan_only && wanted.contains(&hash);
        let read = if data.len() == 32 {
            // MiniMe checkpoints use keccak(length_key) + old_length.
            // The hash itself need not occur in the storage writes.
            let checkpoint = !scan_only && wanted.contains(data.as_slice());
            // Solady: holder || eight zeros || nonzero seed.
            if data[..20] == [0; 20] || data[20..28] != [0; 8] || data[28..] == [0; 4] {
                if checkpoint {
                    verified.push((scan_only, data, hash, true));
                }
                continue;
            }
            if write {
                let mut slot = [0; 32];
                slot[28..].copy_from_slice(&data[28..]);
                nested.insert(slot);
            }
            checkpoint || reads.contains(&data[..20])
        } else {
            let solidity = data[..12] == [0; 12];
            let vyper = data[..24] == [0; 24] && data[32..44] == [0; 12];
            if write && solidity {
                nested.insert(data[32..].try_into().map_err(|_| "invalid mapping slot")?);
            }
            if write && vyper {
                nested.insert(data[..32].try_into().map_err(|_| "invalid mapping slot")?);
            }
            (solidity && reads.contains(&data[12..32])) || (vyper && reads.contains(&data[44..]))
        };
        verified.push((scan_only, data, hash, write || read));
    }
    let mut records = BTreeSet::new();
    for (scan_only, data, hash, direct) in verified {
        if direct || (!scan_only && data.len() == 64 && nested.contains(&hash)) {
            let tag = data.len() as u8 | if scan_only { 0x80 } else { 0 };
            records.insert((tag, data));
        }
    }
    for (tag, data) in records {
        out.extend_from_slice(&frame.to_be_bytes());
        out.push(tag);
        out.extend_from_slice(&data);
    }
    Ok(())
}

#[cfg(test)]
fn unpack(version: i64, frames: &[u8], preimages: &[u8]) -> Result<Vec<u8>, String> {
    unpack_with_raw(version, frames, preimages, None)
}

pub(crate) fn unpack_with_raw(
    version: i64,
    frames: &[u8],
    preimages: &[u8],
    raw: Option<&[RawPreimage]>,
) -> Result<Vec<u8>, String> {
    let mut block = decode(frames)?;
    if version != i64::from(block.ver) || preimages.len() > MAX_BYTES {
        return Err("invalid ERC20 input version or size".into());
    }
    if block
        .transaction_traces
        .iter()
        .flat_map(|t| &t.calls)
        .any(|c| {
            !c.keccak_preimages.is_empty()
                && (raw.is_some() || c.keccak_preimages.len() != 1 || !needs_map_witness(c))
        })
        || block
            .system_calls
            .iter()
            .any(|c| !c.keccak_preimages.is_empty())
    {
        return Err("embedded ERC20 preimage map".into());
    }
    if let Some(rows) = raw {
        shared::restore(&mut block, rows, preimages)?;
    } else {
        restore_inline(&mut block, preimages)?;
    }
    if block.encoded_len() > MAX_BYTES {
        return Err("oversized ERC20 replay block".into());
    }
    Ok(block.encode_to_vec())
}

fn restore_inline(block: &mut eth::Block, preimages: &[u8]) -> Result<(), String> {
    // Walk both sorted streams once. A repeated call index in a later
    // transaction must never recover the earlier call's preimages.
    let mut calls = block
        .transaction_traces
        .iter_mut()
        .flat_map(|t| &mut t.calls)
        .enumerate()
        .peekable();
    let mut remaining = preimages;
    let mut last = None;
    while !remaining.is_empty() {
        let (prefix, rest) = remaining
            .split_at_checked(5)
            .ok_or("truncated ERC20 preimage header")?;
        let frame =
            u32::from_be_bytes(prefix[..4].try_into().map_err(|_| "invalid ERC20 frame")?) as usize;
        let tag = prefix[4];
        let size = usize::from(tag & 0x7f);
        if !matches!(size, 32 | 64) {
            return Err("invalid ERC20 preimage length".into());
        }
        let (data, next) = rest
            .split_at_checked(size)
            .ok_or("truncated ERC20 preimage")?;
        let order = (frame, tag, data);
        if last.is_some_and(|prior| prior >= order) {
            return Err("duplicate or unordered ERC20 preimages".into());
        }
        last = Some(order);
        remaining = next;
        while calls.peek().is_some_and(|(i, _)| *i < frame) {
            calls.next();
        }
        let (_, c) = calls.peek_mut().ok_or("missing ERC20 preimage frame")?;
        let hash = digest(data);
        let key = if tag & 0x80 == 0 {
            ::hex::encode(hash)
        } else {
            ::hex::encode_upper(hash)
        };
        if c.keccak_preimages
            .insert(key, ::hex::encode(data))
            .is_some()
        {
            return Err("duplicate ERC20 preimage key".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
