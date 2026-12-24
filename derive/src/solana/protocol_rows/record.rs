//! The index stores the data needed to re-emit a creation without retaining
//! its entire Raw block. Only the native projector can supply a new record.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::solana) struct Record {
    pub(super) address: [u8; 32],
    #[serde(with = "ProtocolRepr")]
    pub(super) protocol: Venue,
    pub(super) program_id: [u8; 32],
    pub(super) tokens: Vec<Asset>,
    pub(super) slot: u64,
    pub(super) blockhash: String,
    pub(super) timestamp: Option<i64>,
    pub(super) date: String,
    pub(super) compact: u32,
    pub(super) index: u32,
    pub(super) signature: Vec<u8>,
    pub(super) payer: [u8; 32],
    pub(super) raw_index: u32,
    #[serde(with = "PositionRepr")]
    pub(super) instruction: InstructionPosition,
    #[serde(with = "EvidenceRepr")]
    pub(super) evidence: EvidencePosition,
    pub(super) initiator: Option<[u8; 32]>,
}

// Serialize typed fields directly, without depending on the numeric values
// of either upstream protocol enum or inferring missing token metadata.
#[derive(Serialize, Deserialize)]
#[serde(remote = "Venue")]
enum ProtocolRepr {
    PumpfunAmm,
    OrcaWhirlpool,
    RaydiumAmmV4,
    RaydiumClmm,
    RaydiumCpmm,
    MeteoraAmm,
    MeteoraDlmm,
    MeteoraDaam,
    Bonkswap,
    PumpfunBondingCurve,
    Openbook,
    Byreal,
    Pancakeswap,
    RaydiumLaunchpad,
    Phoenix,
    Moonshot,
    Darklake,
    Plasma,
    Serum,
    SplTokenSwap,
    Saros,
    Stabble,
    Boop,
    Dumpfun,
    Aldrin,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "InstructionPosition", deny_unknown_fields)]
struct PositionRepr {
    instruction_index: u32,
    inner_instruction_index: Option<u32>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "EvidencePosition", deny_unknown_fields)]
enum EvidenceRepr {
    Initialization,
    Instruction(#[serde(with = "PositionRepr")] InstructionPosition),
    Log { log_index: u32 },
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub(super) struct Asset(#[serde(with = "TokenRepr")] pub Token);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Token", deny_unknown_fields)]
struct TokenRepr {
    is_native: bool,
    mint: [u8; 32],
    vault: Option<[u8; 32]>,
    decimals: Option<u8>,
    token_program: Option<[u8; 32]>,
}

impl Record {
    pub(in crate::solana) fn project(input: &RawBlock) -> Result<Vec<Self>> {
        let projection = dex_pools::project(&input.block).context("project Solana pools")?;
        let mut records = projection
            .pools
            .into_iter()
            .map(|pool| {
                let c = pool.creation;
                let tx = Transaction::new(input, c.transaction_index)?;
                ensure!(
                    c.slot == input.block.slot
                        && c.blockhash == input.block.blockhash
                        && c.signature.as_slice() == tx.signature,
                    "pool creation identity mismatch"
                );
                Ok(Self {
                    address: pool.address,
                    protocol: pool.protocol,
                    program_id: pool.program_id,
                    tokens: pool.tokens.into_iter().map(Asset).collect(),
                    slot: c.slot,
                    blockhash: c.blockhash,
                    timestamp: input.timestamp,
                    date: input.date.clone(),
                    compact: c.transaction_index,
                    index: tx.index,
                    signature: c.signature.to_vec(),
                    payer: tx.payer.try_into()?,
                    raw_index: tx.raw_index(c.instruction)?,
                    instruction: c.instruction,
                    evidence: c.evidence,
                    initiator: c.initiator,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        records.sort_by_key(Self::position);
        Ok(records)
    }

    pub(in crate::solana) fn slot(&self) -> u64 {
        self.slot
    }

    pub(in crate::solana) fn address(&self) -> [u8; 32] {
        self.address
    }

    pub(in crate::solana) fn date(&self) -> &str {
        &self.date
    }

    pub(in crate::solana) fn blockhash(&self) -> &str {
        &self.blockhash
    }

    pub(super) fn position(&self) -> (u64, u32, u32, Option<u32>) {
        (
            self.slot,
            self.index,
            self.instruction.instruction_index,
            self.instruction.inner_instruction_index,
        )
    }

    pub(in crate::solana) fn same_identity(&self, other: &Self) -> bool {
        self.protocol == other.protocol
            && self.program_id == other.program_id
            && self.tokens == other.tokens
    }

    pub(in crate::solana) fn encode(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub(in crate::solana) fn decode(bytes: &[u8]) -> Result<Self> {
        let record: Self = serde_json::from_slice(bytes).context("reading pool observation")?;
        // Missing nullable fields are rejected, too. In particular, a dropped
        // inner index must never turn a CPI into a top-level instruction.
        ensure!(record.encode()? == bytes, "noncanonical pool observation");
        record.validate()?;
        Ok(record)
    }

    // Apply the same invariants before committing and on every read. A
    // creation that cannot be reloaded must never advance the checkpoint.
    pub(in crate::solana) fn validate(&self) -> Result<()> {
        ensure!(
            self.slot <= i64::MAX as u64
                && bs58::decode(&self.blockhash).onto(&mut [0; 32]).ok() == Some(32)
                && self.date.parse::<chrono::NaiveDate>()?.to_string() == self.date
                && self.compact <= self.index
                && self.signature.len() == 64
                && (self.instruction.inner_instruction_index.is_none() || self.initiator.is_none())
                && self.address != [0; 32]
                && self.address != self.program_id
                && (2..=32).contains(&self.tokens.len()),
            "invalid pool observation"
        );
        let mut mints = BTreeSet::new();
        let mut vaults = BTreeSet::new();
        for Asset(t) in &self.tokens {
            ensure!(
                t.mint != [0; 32]
                    && t.mint != self.address
                    && mints.insert(t.mint)
                    && t.vault.is_none_or(|v| v != [0; 32] && vaults.insert(v))
                    && t.token_program
                        .is_none_or(|p| spl_transfers::TokenProgram::from_program_id(&p).is_some())
                    && (!t.is_native
                        || (t.mint == NATIVE_SOL_MINT
                            && t.decimals == Some(9)
                            && t.token_program.is_none()
                            && t.vault.is_none())),
                "invalid indexed token"
            );
        }
        Ok(())
    }

    pub(in crate::solana) fn rows(&self, accepted: bool) -> Result<Rows> {
        let mut rows = Rows::new();
        emit_pool(&mut rows, self, accepted)?;
        Ok(rows)
    }
}
