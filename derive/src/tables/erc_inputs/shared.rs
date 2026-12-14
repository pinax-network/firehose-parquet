//! A raw lake with Keccak tables owns the preimages. Bind the complete
//! transaction map to the private frames, irrespective of Parquet file order.
//! System calls never vote in the ERC-20 projection.
use super::{eth, MAX_BYTES};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub(crate) struct RawPreimage {
    pub tx_index: u32,
    pub call_index: u32,
    pub hash: String,
    pub preimage: String,
}

type Maps<'a> = BTreeMap<(u32, u32), BTreeMap<&'a str, &'a str>>;

fn index(rows: &[RawPreimage]) -> Result<(Maps<'_>, [u8; 32]), String> {
    let mut frames = Maps::new();
    let mut available = MAX_BYTES;
    for row in rows {
        let key = row
            .hash
            .strip_prefix("0x")
            .ok_or("invalid Keccak hash encoding")?;
        let data = row
            .preimage
            .strip_prefix("0x")
            .ok_or("invalid Keccak preimage encoding")?;
        available = available
            .checked_sub(key.len())
            .and_then(|n| n.checked_sub(data.len()))
            .ok_or("oversized Keccak map")?;
        if key.len() != 64
            || !data.len().is_multiple_of(2)
            || !key
                .bytes()
                .chain(data.bytes())
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("invalid Keccak pair".into());
        }
        if frames
            .entry((row.tx_index, row.call_index))
            .or_default()
            .insert(key, data)
            .is_some()
        {
            return Err("duplicate raw Keccak entry".into());
        }
    }
    let mut sha = Sha256::new();
    sha.update(b"fireparq.keccak_preimages.v1");
    for ((tx, call), map) in &frames {
        sha.update(tx.to_be_bytes());
        sha.update(call.to_be_bytes());
        sha.update((map.len() as u64).to_be_bytes());
        for (key, data) in map {
            sha.update(key.as_bytes());
            sha.update((data.len() as u64).to_be_bytes());
            sha.update(data.as_bytes());
        }
    }
    Ok((frames, sha.finalize().into()))
}

/// Compare every captured entry, including calls unrelated to transfers.
/// Reject noncanonical keys rather than accidentally changing lookup semantics.
pub(super) fn capture(block: &eth::Block, rows: &[RawPreimage]) -> Result<[u8; 32], String> {
    let (mut frames, digest) = index(rows)?;
    for tx in &block.transaction_traces {
        for c in &tx.calls {
            let raw = frames.remove(&(tx.index, c.index)).unwrap_or_default();
            if raw.len() != c.keccak_preimages.len()
                || raw.iter().any(|(k, v)| {
                    !c.keccak_preimages
                        .get(*k)
                        .is_some_and(|s| s.eq_ignore_ascii_case(v))
                })
            {
                return Err("raw Keccak map differs from Extended block".into());
            }
        }
    }
    if !frames.is_empty() {
        return Err("unknown raw Keccak frame".into());
    }
    Ok(digest)
}

pub(super) fn restore(
    block: &mut eth::Block,
    rows: &[RawPreimage],
    expected: &[u8],
) -> Result<(), String> {
    let (mut frames, digest) = index(rows)?;
    if expected != digest {
        return Err("raw Keccak digest mismatch".into());
    }
    for tx in &mut block.transaction_traces {
        for c in &mut tx.calls {
            if let Some(entries) = frames.remove(&(tx.index, c.index)) {
                c.keccak_preimages.extend(
                    entries
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), v.to_owned())),
                );
            }
        }
    }
    if !frames.is_empty() {
        return Err("unknown raw Keccak frame".into());
    }
    Ok(())
}
