//! Protocols from a pinned range of finalized Raw blocks. Only the native
//! projector can supply a creation. Never seed the registry from swaps.
use super::{RawBlock, Rows};
use anyhow::{ensure, Context, Result};
use dex_pools::{EvidencePosition, Pool, Protocol as Venue, Token, NATIVE_SOL_MINT};
use dex_swaps::{
    InstructionPosition, InvocationOutcome, ProjectedSwap, Protocol, Provenance, SwapKind,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn address(bytes: impl AsRef<[u8]>) -> String {
    bs58::encode(bytes).into_string()
}

// The two upstream enums have different numbers and spellings. Keep both
// matches exhaustive so a newly supported venue requires explicit review.
fn venue(protocol: Venue) -> &'static str {
    match protocol {
        Venue::PumpfunAmm => "pumpfun_amm",
        Venue::OrcaWhirlpool => "orca_whirlpool",
        Venue::RaydiumAmmV4 => "raydium_amm_v4",
        Venue::RaydiumClmm => "raydium_clmm",
        Venue::RaydiumCpmm => "raydium_cpmm",
        Venue::MeteoraAmm => "meteora_amm",
        Venue::MeteoraDlmm => "meteora_dlmm",
        Venue::MeteoraDaam => "meteora_daam",
        Venue::Bonkswap => "bonkswap",
        Venue::PumpfunBondingCurve => "pumpfun",
        Venue::Openbook => "openbook",
        Venue::Byreal => "byreal",
        Venue::Pancakeswap => "pancakeswap",
        Venue::RaydiumLaunchpad => "raydium_launchpad",
        Venue::Phoenix => "phoenix",
        Venue::Moonshot => "moonshot",
        Venue::Darklake => "darklake",
        Venue::Plasma => "plasma",
        Venue::Serum => "serum",
        Venue::SplTokenSwap => "spl_token_swap",
        Venue::Saros => "saros",
        Venue::Stabble => "stabble",
        Venue::Boop => "boop",
        Venue::Dumpfun => "dumpfun",
        Venue::Aldrin => "aldrin",
    }
}

fn swap_venue(protocol: Protocol) -> Result<&'static str> {
    Ok(match protocol {
        Protocol::Pumpfun => venue(Venue::PumpfunBondingCurve),
        Protocol::PumpfunAmm => venue(Venue::PumpfunAmm),
        Protocol::OrcaWhirlpool => venue(Venue::OrcaWhirlpool),
        Protocol::RaydiumAmmV4 => venue(Venue::RaydiumAmmV4),
        Protocol::RaydiumClmm => venue(Venue::RaydiumClmm),
        Protocol::RaydiumCpmm => venue(Venue::RaydiumCpmm),
        Protocol::RaydiumLaunchpad => venue(Venue::RaydiumLaunchpad),
        Protocol::MeteoraAmm => venue(Venue::MeteoraAmm),
        Protocol::MeteoraDlmm => venue(Venue::MeteoraDlmm),
        Protocol::MeteoraDaam => venue(Venue::MeteoraDaam),
        Protocol::Byreal => venue(Venue::Byreal),
        Protocol::Pancakeswap => venue(Venue::Pancakeswap),
        Protocol::Moonshot => venue(Venue::Moonshot),
        Protocol::Darklake => venue(Venue::Darklake),
        Protocol::SplTokenSwap => venue(Venue::SplTokenSwap),
        Protocol::Boop => venue(Venue::Boop),
        Protocol::Dumpfun => venue(Venue::Dumpfun),
        Protocol::JupiterV4 => "jupiter_v4",
        Protocol::JupiterV6 => "jupiter_v6",
        Protocol::OkxDex => "okx_dex",
        Protocol::Unspecified => anyhow::bail!("unspecified SVM swap venue"),
    })
}

fn version(protocol: &str) -> Option<&'static str> {
    match protocol {
        "raydium_amm_v4" | "jupiter_v4" => Some("4"),
        "jupiter_v6" => Some("6"),
        _ => None,
    }
}

struct Transaction<'a> {
    input: &'a RawBlock,
    compact: usize,
    index: u32,
    signature: &'a [u8],
    payer: &'a [u8],
}

impl<'a> Transaction<'a> {
    fn new(input: &'a RawBlock, compact: u32) -> Result<Self> {
        let compact = compact as usize;
        let index = *input
            .indices
            .get(compact)
            .context("missing original transaction index")?;
        let tx = input
            .block
            .transactions
            .get(compact)
            .context("missing Raw transaction")?;
        ensure!(
            tx.is_successful(),
            "SVM projected an unsuccessful transaction"
        );
        let signature = tx
            .transaction
            .signatures
            .first()
            .context("missing signature")?;
        let payer = tx
            .transaction
            .message
            .account_keys
            .first()
            .context("missing payer")?;
        Ok(Self {
            input,
            compact,
            index,
            signature,
            payer,
        })
    }

    fn raw_index(&self, p: InstructionPosition) -> Result<u32> {
        self.input
            .raw_indices
            .get(self.compact)
            .and_then(|indices| indices.get(&(p.instruction_index, p.inner_instruction_index)))
            .copied()
            .context("SVM instruction missing from Raw")
    }

    // Resolve a scale for this leg only. Never change the creation record
    // from a later transaction or assume pool order is swap direction.
    fn decimals(&self, token: &Token, mint: &str) -> (Option<u8>, &'static str) {
        const CONFLICT: (Option<u8>, &str) = (None, "conflict");
        if token.is_native {
            // The native projector validates normalized SOL and its scale.
            return (Some(9), "native_sol");
        }
        let mut scale = match token.decimals {
            Some(n) => (Some(n), "pool_creation"),
            None => (None, "unavailable"),
        };
        let Some(program) = token.token_program else {
            // A balance cannot establish the pool's token program.
            return scale;
        };
        if spl_transfers::TokenProgram::from_program_id(&program).is_none() {
            return CONFLICT;
        }
        if token.mint == NATIVE_SOL_MINT {
            if program != spl_transfers::TOKEN_PROGRAM_ID || token.decimals.is_some_and(|n| n != 9)
            {
                return CONFLICT;
            }
            scale = (Some(9), "wrapped_sol");
        }

        // A token account can be closed and reused. Require the exact mint,
        // its SPL program, and agreement across every observed pre/post row.
        let meta = &self.input.block.transactions[self.compact].meta;
        let expected = address(program);
        for balance in meta
            .pre_token_balances
            .iter()
            .chain(&meta.post_token_balances)
        {
            if balance.mint != mint || balance.program_id.is_empty() {
                continue;
            }
            if balance.program_id != expected {
                return CONFLICT;
            }
            let Some(ui) = balance
                .ui_token_amount
                .as_option()
                .filter(|v| !v.amount.is_empty())
            else {
                continue;
            };
            let Ok(n) = u8::try_from(ui.decimals) else {
                return CONFLICT;
            };
            if !ui.amount.bytes().all(|b| b.is_ascii_digit())
                || ui.amount.parse::<u64>().is_err()
                || scale.0.is_some_and(|known| known != n)
            {
                return CONFLICT;
            }
            if scale.0.is_none() {
                scale = (Some(n), "transaction_balance");
            }
        }
        scale
    }

    fn base(&self, protocol: &str, program: &[u8]) -> Value {
        json!({
            "block_num": self.input.block_num,
            "block_id": self.input.block.blockhash,
            "slot": self.input.block.slot,
            "timestamp": self.input.timestamp,
            "transaction_index": self.index,
            "signature": address(self.signature),
            "transaction_success": true,
            "protocol": protocol,
            "version": version(protocol),
            "program_id": address(program),
            "fee_payer": address(self.payer),
        })
    }
}

// Keep only sparse creation observations between passes. Store original
// transaction indices alongside the compact positions returned by SVM.
struct Observation {
    pool: Pool,
    index: u32,
}

impl Observation {
    fn position(&self) -> (u64, u32, InstructionPosition) {
        let c = &self.pool.creation;
        (c.slot, self.index, c.instruction)
    }

    fn same_identity(&self, other: &Self) -> bool {
        self.pool.protocol == other.pool.protocol
            && self.pool.program_id == other.pool.program_id
            && self.pool.tokens == other.pool.tokens
    }
}

#[derive(Default)]
pub(super) struct Registry {
    by_slot: BTreeMap<u64, Vec<Arc<Observation>>>,
    // None quarantines a conflicting address across the entire pinned range.
    first: BTreeMap<[u8; 32], Option<Arc<Observation>>>,
}

struct Match<'a> {
    creation: &'a Observation,
    input: &'a Token,
    output: &'a Token,
}

impl Registry {
    pub(super) fn observe(&mut self, input: &RawBlock) -> Result<()> {
        // The pinned dex-pools adapters check program IDs against the shared
        // IDLs, validate ordered token metadata and prove initializer ancestry.
        let projection = dex_pools::project(&input.block).context("project Solana pools")?;
        for pool in projection.pools {
            let tx = Transaction::new(input, pool.creation.transaction_index)?;
            ensure!(
                pool.creation.signature.as_slice() == tx.signature,
                "pool creation signature mismatch"
            );
            self.insert(Observation {
                pool,
                index: tx.index,
            });
        }
        Ok(())
    }

    fn insert(&mut self, observation: Observation) {
        let current = Arc::new(observation);
        let first = self
            .first
            .entry(current.pool.address)
            .or_insert_with(|| Some(current.clone()));
        if let Some(earlier) = first {
            if !current.same_identity(earlier) {
                *first = None;
            } else if current.position() < earlier.position() {
                *earlier = current.clone();
            }
        }
        self.by_slot
            .entry(current.pool.creation.slot)
            .or_default()
            .push(current);
    }

    pub(super) fn project(&self, input: &RawBlock) -> Result<Rows> {
        let mut rows = Rows::new();
        if let Some(observations) = self.by_slot.get(&input.block.slot) {
            for obs in observations {
                let tx = Transaction::new(input, obs.pool.creation.transaction_index)?;
                let accepted = self.first[&obs.pool.address]
                    .as_ref()
                    .is_some_and(|first| Arc::ptr_eq(first, obs));
                emit_pool(&mut rows, &tx, obs, accepted)?;
            }
        }
        for projected in dex_swaps::project(&input.block)
            .context("project Solana swaps")?
            .transactions
        {
            let tx = Transaction::new(input, projected.transaction_index)?;
            ensure!(
                projected.signature == tx.signature && projected.fee_payer == tx.payer,
                "swap identity mismatch"
            );
            self.emit_swaps(&mut rows, &tx, &projected.swaps)?;
        }
        Ok(rows)
    }

    fn qualify<'a>(
        &'a self,
        tx: &Transaction<'_>,
        event: &ProjectedSwap,
        protocol: &str,
    ) -> std::result::Result<Match<'a>, &'static str> {
        if event.kind != SwapKind::PoolExecution {
            return Err("route_or_other");
        }
        let Some(context) = event.verified_context else {
            return Err("unverified_context");
        };
        if event.invocation_outcome != InvocationOutcome::Succeeded
            || event.invocation.is_none()
            || event.execution_ordinal.is_none()
        {
            return Err("unverified_context");
        }
        let swap = &event.swap;
        if swap.input_amount == 0 || swap.output_amount == 0 {
            return Err("invalid_amount");
        }
        if swap.amm_pool.len() != 32 || swap.amm_pool == [0; 32] || swap.amm_pool == swap.program_id
        {
            return Err("missing_pool");
        }
        let Some(observation) = self.first.get(swap.amm_pool.as_slice()) else {
            return Err("no_creation_in_range");
        };
        let first = observation.as_deref().ok_or("conflicting_creation")?;
        let pool = &first.pool;
        if venue(pool.protocol) != protocol {
            return Err("wrong_protocol");
        }
        if swap.program_id != pool.program_id {
            return Err("wrong_program");
        }
        let c = &pool.creation;
        if c.slot == tx.input.block.slot {
            if c.blockhash != tx.input.block.blockhash {
                return Err("fork_mismatch");
            }
            if first.index == tx.index && c.signature.as_slice() != tx.signature {
                return Err("signature_mismatch");
            }
        }
        // An earlier CPI in the same outer call may still be on the stack.
        if (c.slot, first.index, c.instruction.instruction_index)
            >= (tx.input.block.slot, tx.index, context.instruction_index)
        {
            return Err("creation_not_proven_earlier");
        }
        if swap.input_mint == swap.output_mint {
            return Err("asset_mismatch");
        }
        let asset = |mint: &[u8]| {
            pool.tokens
                .iter()
                .find(|t| t.mint.as_slice() == mint)
                .ok_or("asset_mismatch")
        };
        Ok(Match {
            creation: first,
            input: asset(&swap.input_mint)?,
            output: asset(&swap.output_mint)?,
        })
    }

    fn emit_swaps(
        &self,
        rows: &mut Rows,
        tx: &Transaction<'_>,
        swaps: &[ProjectedSwap],
    ) -> Result<()> {
        let mut seen = BTreeSet::new();
        for event in swaps {
            let swap = &event.swap;
            let protocol = swap_venue(swap.protocol.as_known().context("unknown SVM swap venue")?)?;
            let (kind, index, offset, position, log) = match event.provenance {
                Provenance::Instruction {
                    position,
                    event_index,
                } => (
                    "instruction",
                    tx.raw_index(position)?,
                    event_index,
                    Some(position),
                    None,
                ),
                Provenance::Log {
                    log_index,
                    event_index,
                } => ("log", log_index, event_index, None, Some(log_index)),
            };
            ensure!(
                seen.insert((kind, index, offset)),
                "duplicate swap evidence in transaction {}",
                tx.index
            );
            let mut base = tx.base(protocol, &swap.program_id);
            base["evidence_kind"] = json!(kind);
            base["evidence_index"] = json!(index);
            base["event_index"] = json!(offset);
            base["log_index"] = json!(log);
            write_position(&mut base, "evidence", position);
            write_position(&mut base, "invocation", event.invocation);
            write_position(&mut base, "context", event.verified_context);
            write_position(&mut base, "route", event.aggregator_route);
            base["invocation_outcome"] = json!(match event.invocation_outcome {
                InvocationOutcome::Succeeded => "Succeeded",
                InvocationOutcome::Failed => "Failed",
                InvocationOutcome::Unknown => "Unknown",
            });
            base["execution_ordinal"] = json!(event.execution_ordinal);
            base["user"] = json!((!swap.user.is_empty()).then(|| address(&swap.user)));
            base["input_amount"] = json!(swap.input_amount);
            base["output_amount"] = json!(swap.output_amount);
            base["pool"] = json!((!swap.amm_pool.is_empty()).then(|| address(&swap.amm_pool)));

            let mut candidate = base.clone();
            candidate["kind"] = json!(match event.kind {
                SwapKind::PoolExecution => "PoolExecution",
                SwapKind::AggregatorSummary => "AggregatorSummary",
            });
            candidate["stack_height"] = json!(swap.stack_height);
            candidate["amm"] = json!(address(&swap.amm));
            let input_mint = address(&swap.input_mint);
            let output_mint = address(&swap.output_mint);
            candidate["input_mint"] = json!(input_mint);
            candidate["output_mint"] = json!(output_mint);
            candidate["verified_execution_context"] = json!(event.verified_context.is_some());
            let decision = self.qualify(tx, event, protocol);
            candidate["exclusion_reason"] = json!(decision.as_ref().err());
            if let Ok(leg) = decision {
                base["execution_type"] = json!("pool");
                for (side, token, mint) in [
                    ("input", leg.input, input_mint),
                    ("output", leg.output, output_mint),
                ] {
                    let (decimals, source) = tx.decimals(token, &mint);
                    base[format!("{side}_token")] = mint.into();
                    base[format!("{side}_is_native")] = token.is_native.into();
                    base[format!("{side}_decimals")] = decimals.into();
                    base[format!("{side}_decimals_source")] = source.into();
                }
                let c = &leg.creation.pool.creation;
                base["creation_slot"] = json!(c.slot);
                base["creation_tx_hash"] = json!(address(c.signature));
                rows.entry("swaps").or_default().push(base);
            }
            rows.entry("swap_candidates").or_default().push(candidate);
        }
        Ok(())
    }
}

fn write_position(row: &mut Value, prefix: &str, p: Option<InstructionPosition>) {
    row[format!("{prefix}_instruction_index")] = json!(p.map(|p| p.instruction_index));
    row[format!("{prefix}_inner_instruction_index")] =
        json!(p.and_then(|p| p.inner_instruction_index));
}

fn emit_pool(
    rows: &mut Rows,
    tx: &Transaction<'_>,
    obs: &Observation,
    accepted: bool,
) -> Result<()> {
    let pool = &obs.pool;
    let c = &pool.creation;
    ensure!(
        obs.index == tx.index
            && c.signature.as_slice() == tx.signature
            && c.blockhash == tx.input.block.blockhash,
        "pool source changed between passes"
    );
    let mut base = tx.base(venue(pool.protocol), &pool.program_id);
    base["pool"] = json!(address(pool.address));
    base["raw_instruction_index"] = json!(tx.raw_index(c.instruction)?);
    base["instruction_index"] = json!(c.instruction.instruction_index);
    base["inner_instruction_index"] = json!(c.instruction.inner_instruction_index);
    let mut assets = Vec::with_capacity(pool.tokens.len());
    for (index, token) in pool.tokens.iter().enumerate() {
        let mut row = base.clone();
        let mint = address(token.mint);
        row["asset_index"] = json!(index);
        row["mint"] = json!(mint);
        row["is_native"] = json!(token.is_native);
        row["vault"] = json!(token.vault.map(address));
        row["token_program"] = json!(token.token_program.map(address));
        row["decimals"] = json!(token.decimals);
        rows.entry("pool_assets").or_default().push(row);
        assets.push(mint);
    }
    let (kind, position, log) = match c.evidence {
        EvidencePosition::Initialization => ("initialization", None, None),
        EvidencePosition::Instruction(p) => ("instruction", Some(p), None),
        EvidencePosition::Log { log_index } => ("log", None, Some(log_index)),
    };
    base["assets"] = json!(assets);
    base["evidence_kind"] = json!(kind);
    write_position(&mut base, "evidence", position);
    base["log_index"] = json!(log);
    base["initiator"] = json!(c.initiator.map(address));
    if accepted {
        let mut row = base.clone();
        row["created_at"] = json!(tx.input.timestamp);
        row["creation_tx_hash"] = json!(address(c.signature));
        rows.entry("pools").or_default().push(row);
    }
    rows.entry("pool_creations").or_default().push(base);
    Ok(())
}

#[cfg(test)]
mod tests;
