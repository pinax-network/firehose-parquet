//! Offline qualification of protocol-specific balances. A manifest names an
//! exact chain of blocks and one model. Never advance a Core or DEX cursor
//! over a range outside that manifest, or merge debt with token balances.

mod delta;
mod rows;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{bail, ensure, Context, Result};
use firehose_parquet::job::{log::Logger, root::Root};
use proto::pb::evm::balance_state::v1::{EpochEventKind, Events};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};

use crate::{scan, source::Source, tables::balances::matches_time, Config};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    protocol: String,
    first_block: i64,
    parent_hash: String,
    block_hashes: Vec<String>,
    // Retain the exact bytes used by upstream's parameters_sha256.
    parameters: Option<Box<RawValue>>,
}

enum Model {
    Governance(aave_governance_balances::Config),
    Aave(aave_balance_state::Config),
    CompoundV2(compound_v2_balance_state::Config),
    CompoundV3(compound_v3_balance_state::Config),
}

impl Manifest {
    fn last(&self) -> i64 {
        self.first_block + self.block_hashes.len() as i64 - 1
    }

    fn chain(&self) -> &'static str {
        if self.protocol == "aave_v3" {
            "bsc"
        } else {
            "eth"
        }
    }

    fn validate(&self) -> Result<Model> {
        ensure!(
            self.first_block > 0
                && !self.block_hashes.is_empty()
                && self
                    .first_block
                    .checked_add(i64::try_from(self.block_hashes.len())?)
                    .is_some(),
            "invalid lending window"
        );
        let mut seen = BTreeSet::new();
        for hash in std::iter::once(&self.parent_hash).chain(&self.block_hashes) {
            let mut bytes = [0u8; 32];
            hex::decode_to_slice(
                hash.strip_prefix("0x").context("expected 0x block hash")?,
                &mut bytes,
            )?;
            ensure!(
                bytes != [0; 32]
                    && !hash.bytes().any(|b| b.is_ascii_uppercase())
                    && seen.insert(bytes),
                "zero, noncanonical or repeated block hash"
            );
        }
        // An embedded object keeps its internal formatting. A JSON string
        // also preserves surrounding whitespace, e.g. a file's final LF.
        let raw = self.parameters.as_deref().map(RawValue::get);
        let text: Option<String> = raw
            .filter(|s| s.starts_with('"'))
            .map(serde_json::from_str)
            .transpose()?;
        let params = || text.as_deref().or(raw).context("missing market parameters");
        Ok(match self.protocol.as_str() {
            "aave_governance" => {
                ensure!(
                    self.parameters.is_none(),
                    "governance takes only the pinned window"
                );
                let p = json!({"chain_id":1,"windows":[{"first_block":self.first_block,
                    "parent_hash":self.parent_hash,"block_hashes":self.block_hashes}]});
                Model::Governance(aave_governance_balances::parse(&p.to_string())?)
            }
            "aave_v3" => {
                let cfg = aave_balance_state::parse(params()?)?;
                ensure!(
                    cfg.chain_id == 56 && !cfg.markets.is_empty(),
                    "expected BSC aToken markets"
                );
                Model::Aave(cfg)
            }
            "compound_v2" => {
                let cfg = compound_v2_balance_state::parse(params()?)?;
                ensure!(
                    cfg.chain_id == 1 && !cfg.markets.is_empty(),
                    "expected Ethereum cToken markets"
                );
                Model::CompoundV2(cfg)
            }
            "compound_v3" => {
                let cfg = compound_v3_balance_state::parse(params()?)?;
                ensure!(
                    cfg.chain_id == 1 && !cfg.markets.is_empty(),
                    "expected Ethereum Comet markets"
                );
                Model::CompoundV3(cfg)
            }
            _ => bail!("unknown lending protocol"),
        })
    }

    fn check_identity(&self, number: i64, id: &str, parent: &str) -> Result<()> {
        let i = usize::try_from(
            number
                .checked_sub(self.first_block)
                .context("bad block number")?,
        )?;
        ensure!(
            self.block_hashes.get(i).is_some_and(|h| h == id),
            "unqualified block {number}"
        );
        let expected = if i == 0 {
            &self.parent_hash
        } else {
            &self.block_hashes[i - 1]
        };
        ensure!(parent == expected, "unqualified parent at block {number}");
        Ok(())
    }
}

pub(crate) struct Replay<'a> {
    manifest: &'a Manifest,
    model: Model,
    output: delta::Output<'a>,
}

type Close = (String, String, String, bool);

/// One observation per governance key. A conflicting Core observation is
/// evidence against publication, even when only some of the holders overlap.
fn reconcile(
    generic: Vec<proto::pb::evm::balances::v1::Balance>,
    packed: Vec<proto::pb::evm::balances::v1::Balance>,
) -> Result<Vec<Close>> {
    let mut amounts = BTreeMap::new();
    for row in generic {
        let key = (row.contract.context("missing token")?, row.address);
        ensure!(
            amounts.insert(key, row.amount).is_none(),
            "duplicate ERC-20 close"
        );
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::with_capacity(packed.len());
    for row in packed {
        let key = (row.contract.context("missing AAVE contract")?, row.address);
        ensure!(
            key.0.len() == 20 && key.1.len() == 20 && seen.insert(key.clone()),
            "invalid or duplicate governance close"
        );
        let prior = amounts.get(&key);
        ensure!(
            prior.is_none_or(|amount| *amount == row.amount),
            "AAVE close contradicts ERC-20"
        );
        result.push((
            format!("0x{}", hex::encode(key.0)),
            format!("0x{}", hex::encode(key.1)),
            row.amount,
            prior.is_some(),
        ));
    }
    Ok(result)
}

impl Replay<'_> {
    pub(crate) async fn project(
        &mut self,
        number: i64,
        micros: i64,
        payload: &[u8],
        length: usize,
    ) -> Result<()> {
        let block = erc20_balances::decode_block(payload).context("decoding raw v2 projection")?;
        let header = block.header.as_option().context("missing header")?;
        let id = format!("0x{}", hex::encode(&block.hash));
        self.manifest.check_identity(
            number,
            &id,
            &format!("0x{}", hex::encode(&header.parent_hash)),
        )?;
        ensure!(
            block.ver == 5
                && block.detail_level.to_i32() == 0
                && header.hash == block.hash
                && header.state_root.len() == 32
                && header.timestamp.as_option().is_some_and(|t| matches_time(
                    self.manifest.chain(),
                    t.seconds,
                    t.nanos,
                    &header.mix_hash,
                    micros
                )),
            "unqualified Extended block {number}"
        );

        let events = match &self.model {
            Model::Governance(cfg) => {
                let packed = aave_governance_balances::project(&block, cfg)?;
                let generic = erc20_balances::run_sized(&block, length)?;
                let closes = reconcile(generic.balances, packed.balances)?;
                return self
                    .output
                    .write(rows::governance(number, &id, micros, &closes)?)
                    .await;
            }
            Model::Aave(cfg) => aave_balance_state::project(&block, cfg)?,
            Model::CompoundV2(cfg) => compound_v2_balance_state::project(&block, cfg)?,
            Model::CompoundV3(cfg) => compound_v3_balance_state::project(&block, cfg)?,
        };
        check_events(&events)?;
        self.output
            .write(rows::lending(
                &self.manifest.protocol,
                number,
                &id,
                micros,
                &events,
            )?)
            .await
    }
}

fn check_events(events: &Events) -> Result<()> {
    // A stateless map can reaffirm a stale model after an invalidation.
    // Split the replay at that boundary and independently qualify its successor.
    ensure!(
        events
            .epochs
            .iter()
            .all(|e| e.kind == EpochEventKind::Bound || e.kind == EpochEventKind::Reaffirmed),
        "lending model invalidated, suspended or unknown"
    );
    ensure!(
        events.clocks.len() == 1,
        "expected one lending clock per block"
    );
    let clock = &events.clocks[0];
    ensure!(
        clock.epoch_count as usize == events.epochs.len()
            && clock.dependency_count as usize == events.dependencies.len()
            && clock.alias_count as usize == events.aliases.len()
            && clock.holder_basis_count as usize == events.holder_basis.len()
            && clock.global_state_count as usize == events.global_state.len(),
        "incomplete lending output"
    );
    Ok(())
}

async fn snapshot(
    config: &Config,
    manifest: &Manifest,
    model: Model,
    digest: &str,
) -> Result<serde_json::Value> {
    let Root::Local(path) = &config.output else {
        bail!("local output required")
    };
    let parent = path
        .parent()
        .context("output needs a parent")?
        .canonicalize()?;
    let target = parent.join(path.file_name().context("output needs a directory name")?);
    if let Root::Local(source) = &config.source {
        crate::apart(
            &Root::Local(target.clone()),
            &Root::Local(source.canonicalize()?),
        )?;
    }
    ensure!(!target.try_exists()?, "output already exists");
    let source = Source::qualified(config.source_store.clone());
    let pin = source.refresh().await?;
    ensure!(
        pin.chain == manifest.chain() || (pin.chain == "mainnet" && manifest.chain() == "eth"),
        "wrong source network for lending protocol"
    );
    ensure!(
        pin.first() <= manifest.first_block && manifest.last() <= pin.frontier(),
        "source does not cover qualification"
    );

    // Every version-zero log and its data live in a private staging root
    // until the entire window has passed. No existing root is ever resumed.
    let stage = tempfile::Builder::new()
        .prefix(".lending-")
        .tempdir_in(&parent)?;
    let mut replay = Replay {
        manifest,
        model,
        output: delta::Output::new(stage.path(), &pin, digest)?,
    };
    for date in &pin.dates {
        let first = date.first.max(manifest.first_block);
        let through = date.last.min(manifest.last());
        if first <= through {
            scan::balances::qualified(
                &source,
                scan::Step {
                    date: date.date,
                    after: first - 1,
                    through,
                },
                &mut replay,
            )
            .await?;
        }
    }
    let counts = replay.output.finish().await?;
    let summary = json!({"protocol": manifest.protocol,"chain":pin.chain, "first_block":manifest.first_block,
        "last_block":manifest.last(), "qualification_sha256":digest, "source_version":pin.version,
        "source_table_id":pin.table_id, "rows":counts});
    std::fs::write(
        stage.path().join("snapshot.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    ensure!(!target.try_exists()?, "output already exists");
    std::fs::rename(stage.path(), target)?;
    // The staging path no longer belongs to this run.
    let _ = stage.keep();
    Ok(summary)
}

pub(super) async fn execute(config: &Config, path: &Path, log: &Logger) -> i32 {
    let load = || -> Result<_> {
        let bytes = std::fs::read(path).context("reading qualification file")?;
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        let model = manifest.validate()?;
        Ok((manifest, model, hex::encode(Sha256::digest(bytes))))
    };
    let (manifest, model, digest) = match load() {
        Ok(m) => m,
        Err(e) => {
            log.emit("config_error", json!({"message":e.to_string()}));
            return 2;
        }
    };
    log.emit(
        "start",
        json!({"mode":"lending","protocol":manifest.protocol,"blocks":manifest.block_hashes.len()}),
    );
    match snapshot(config, &manifest, model, &digest).await {
        Ok(summary) => {
            log.emit("done", summary);
            0
        }
        Err(e) => {
            log.emit("failed", json!({"mode":"lending","message":e.to_string()}));
            1
        }
    }
}

#[cfg(test)]
mod tests;
