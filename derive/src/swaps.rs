//! A closed-day join of decoded Protocols tables. Pool discovery is the
//! only step that needs older events. Swap publication never reads RPC or
//! a live store and never runs a decoder over raw logs a second time.
mod delta;
mod inputs;
mod rows;
mod rules;

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use firehose_parquet::job::log::Logger;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::source::{parse_date, Pinned, Source};
use crate::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
enum Family {
    #[serde(rename = "uniswap_v2")]
    V2,
    #[serde(rename = "uniswap_v3")]
    V3,
    #[serde(rename = "uniswap_v4")]
    V4,
    #[serde(rename = "aerodrome")]
    Aerodrome,
}

impl Family {
    fn protocol(self) -> &'static str {
        match self {
            Self::V2 => "uniswap_v2",
            Self::V3 => "uniswap_v3",
            Self::V4 => "uniswap_v4",
            Self::Aerodrome => "aerodrome",
        }
    }
    fn project(self) -> &'static str {
        if self == Self::Aerodrome {
            "aerodrome"
        } else {
            "uniswap"
        }
    }
    fn version(self) -> &'static str {
        match self {
            Self::V2 => "2",
            Self::V3 => "3",
            Self::V4 => "4",
            Self::Aerodrome => "classic",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Creation,
    Swap,
}

#[derive(Debug, Clone, Default)]
struct Position {
    block: i64,
    index: i64,
    hash: String,
}

#[derive(Debug, Clone)]
struct Creation {
    family: Family,
    pos: Position,
    factory: String,
    pool: String,
    token0: String,
    token1: String,
    fee: i64,
    tick_spacing: i64,
    hooks: String,
}

#[derive(Debug, Clone)]
enum Amounts {
    Unsigned {
        in0: String,
        in1: String,
        out0: String,
        out1: String,
    },
    Signed {
        amount0: String,
        amount1: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deployment {
    protocol: Family,
    address: String,
    from_block: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    chain: String,
    factories: Vec<Deployment>,
}

type Factories = BTreeMap<String, i64>;
impl Manifest {
    fn approved(&self, pin: &Pinned, last: i64) -> Result<BTreeMap<Family, Factories>> {
        ensure!(
            self.chain == pin.chain && !self.factories.is_empty(),
            "expected factories for {}",
            pin.chain
        );
        let mut deployments = BTreeMap::<Family, Factories>::new();
        let mut seen = HashSet::new();
        for factory in &self.factories {
            rules::validate_address(&factory.address)?;
            ensure!(
                factory.address != "0x0000000000000000000000000000000000000000"
                    && seen.insert(&factory.address),
                "zero or duplicate deployment"
            );
            ensure!(
                (pin.first()..=last).contains(&factory.from_block),
                "factory start outside covered blocks"
            );
            deployments
                .entry(factory.protocol)
                .or_default()
                .insert(factory.address.clone(), factory.from_block);
        }
        Ok(deployments)
    }
}

/// Like the daily rollup, keep a nonnegative fingerprint in a Delta txn.
fn digest(parts: impl IntoIterator<Item = String>) -> i64 {
    let mut h = Sha256::new();
    for s in parts {
        h.update(s.as_bytes());
    }
    i64::from_le_bytes(h.finalize()[..8].try_into().expect("SHA256 prefix")) & i64::MAX
}

struct Plan {
    family: Family,
    start: i64,
    factories: Factories,
    creations: inputs::Input,
    swaps: inputs::Input,
}
fn fingerprint(plans: &[Plan], through: NaiveDate) -> i64 {
    digest(
        plans
            .iter()
            .flat_map(|p| [p.creations.digest(through), p.swaps.digest(through)]),
    )
}

struct Run<'a> {
    config: &'a Config,
    pin: &'a Pinned,
    date: NaiveDate,
    last: i64,
    policy: String,
    log: &'a Logger,
    id: &'a str,
}

impl Run<'_> {
    // A replay must also notice a missing or replaced registry, without
    // rereading all its data files or creating a replacement on the spot.
    async fn check_replay(&self, plans: &[Plan]) -> Result<()> {
        for plan in plans {
            let name = format!("{}_pools", plan.family.protocol());
            ensure!(
                delta::exists(self.config, &name).await?,
                "missing registry {name}"
            );
            let registry = delta::Output::open(
                self.config,
                self.pin,
                &name,
                &self.policy,
                &rows::columns(Kind::Creation),
            )
            .await?;
            let p = registry.progress.context("missing registry progress")?;
            // A failed subsequent day may already have advanced this registry.
            // The next append validates its digest over that longer window.
            ensure!(
                p.first == plan.start
                    && p.head >= self.last
                    && (p.head > self.last
                        || registry.digest == Some(digest([plan.creations.digest(self.date)]))),
                "{name}: inconsistent registry on replay"
            );
        }
        Ok(())
    }

    async fn registry(
        &self,
        plan: &Plan,
        stats: &mut rows::Counts,
        addresses: &mut HashSet<[u8; 20]>,
    ) -> Result<rows::Registry> {
        let family = plan.family;
        let name = format!("{}_pools", family.protocol());
        let mut output = delta::Output::open(
            self.config,
            self.pin,
            &name,
            &self.policy,
            &rows::columns(Kind::Creation),
        )
        .await?;
        let low = self
            .pin
            .dates
            .of_block(plan.start)
            .context("missing creation start")?
            .date;
        let mut registry = rows::Registry::new(&self.pin.chain);
        let since = if let Some(p) = output.progress {
            let through = self
                .pin
                .dates
                .of_block(p.head)
                .context("missing registry head")?
                .date;
            ensure!(
                p.first == plan.start
                    && through <= self.date
                    && output.digest == Some(digest([plan.creations.digest(through)])),
                "{name}: changed or regressed creation history, rebuild required"
            );
            output
                .load_pools(self.pin, |batch| {
                    registry.restore(batch, plan, p.head, addresses)
                })
                .await?;
            if through == self.date {
                return Ok(registry);
            }
            through.succ_opt().context("date overflow")?
        } else {
            low
        };

        plan.creations
            .scan(self.pin, since, async |batch| {
                let day = rows::date(&batch)?;
                let accepted =
                    registry.admit(&batch, plan, stats, addresses, output.schema.clone())?;
                output.write(day, accepted).await
            })
            .await?;
        output
            .publish(
                plan.start,
                low,
                self.last,
                digest([plan.creations.digest(self.date)]),
                self.id,
            )
            .await?;
        Ok(registry)
    }

    async fn derive(&self, deployments: BTreeMap<Family, Factories>) -> Result<()> {
        let columns = rows::columns(Kind::Swap);
        let open =
            || delta::Output::open(self.config, self.pin, "evm_swaps", &self.policy, &columns);
        let existing = if delta::exists(self.config, "evm_swaps").await? {
            Some(open().await?)
        } else {
            None
        };
        let range = self.pin.dates.get(self.date).context("missing date")?;
        let progress = existing.as_ref().and_then(|out| out.progress);
        let first = progress.map_or(range.first, |p| p.first);
        let low = progress.map_or(self.date, |p| p.low);
        ensure!(
            self.pin.dates.get(low).is_some_and(|r| r.first == first),
            "swap window changed"
        );
        let mut plans = Vec::new();
        // Check every sibling before advancing even the first pool table.
        for (family, factories) in deployments {
            let start = *factories.values().min().context("no factories")?;
            let creations = inputs::open(
                self.config,
                self.pin,
                family,
                start,
                self.date,
                Kind::Creation,
            )
            .await?;
            let swaps =
                inputs::open(self.config, self.pin, family, first, self.date, Kind::Swap).await?;
            self.log.emit(
                "inputs",
                json!({
                    "protocol": family, "chain": self.pin.chain, "policy": self.policy,
                    "blocks_version": self.pin.version, "creation_version": creations.version(),
                    "swap_version": swaps.version(), "creation_first": start,
                    "swap_first": first, "through": self.last,
                }),
            );
            plans.push(Plan {
                family,
                start,
                factories,
                creations,
                swaps,
            });
        }
        let mut output = match existing {
            Some(table) => table,
            None => {
                let table = open().await?;
                ensure!(
                    table.progress.is_none(),
                    "concurrent swap publication, retry"
                );
                table
            }
        };
        if let Some(p) = output.progress {
            let through = self
                .pin
                .dates
                .of_block(p.head)
                .context("missing swap head")?
                .date;
            ensure!(
                through <= self.date && output.digest == Some(fingerprint(&plans, through)),
                "changed or regressed swap inputs, rebuild required"
            );
            if through == self.date {
                self.check_replay(&plans).await?;
                self.log.emit(
                    "table",
                    json!({"table":"evm_swaps","state":"unchanged","date":self.date.to_string()}),
                );
                return Ok(());
            }
            ensure!(
                p.head.checked_add(1) == Some(range.first),
                "refusing a gap after {through}"
            );
        }
        let mut seen = HashSet::new();
        let mut addresses = HashSet::new();
        for plan in &plans {
            let mut counts = rows::Counts::default();
            let registry = self.registry(plan, &mut counts, &mut addresses).await?;
            plan.swaps
                .scan(self.pin, self.date, async |batch| {
                    let swaps = registry.trades(
                        &batch,
                        plan.family,
                        &mut counts,
                        &mut seen,
                        output.schema.clone(),
                    )?;
                    output.write(self.date, swaps).await
                })
                .await?;
            self.log
                .emit("family", json!({"protocol":plan.family,"counts":counts}));
        }
        output
            .publish(
                first,
                low,
                self.last,
                fingerprint(&plans, self.date),
                self.id,
            )
            .await?;
        self.log.emit("table", json!({
            "table": "evm_swaps", "state": "ok", "date": self.date.to_string(), "rows": seen.len()
        }));
        Ok(())
    }
}

pub(super) async fn execute(
    config: &Config,
    path: &Path,
    when: &str,
    log: &Logger,
    id: &str,
) -> i32 {
    log.emit("start", json!({"mode":"swaps","run_id":id,"date":when}));
    let result: Result<()> = async {
        let date = parse_date(when).context("expected --date YYYY-MM-DD")?;
        let manifest: Manifest =
            serde_json::from_slice(&std::fs::read(path).context("reading --factories")?)?;
        let pin = Source::evm_blocks(config.source_store.clone())
            .refresh()
            .await?;
        ensure!(
            pin.dates.is_closed(date),
            "expected a closed UTC date in the raw lake"
        );
        let last = pin.dates.get(date).context("missing day")?.last;
        let approved = manifest.approved(&pin, last)?;
        let policy = hex::encode(Sha256::digest(serde_json::to_vec(&approved)?));
        Run {
            config,
            pin: &pin,
            date,
            last,
            policy,
            log,
            id,
        }
        .derive(approved)
        .await
    }
    .await;
    let status = if let Err(e) = result {
        log.emit(
            "table",
            json!({"table":"evm_swaps","state":"failed","message":format!("{e:#}")}),
        );
        1
    } else {
        0
    };
    log.emit("done", json!({"mode":"swaps","run_id":id,"exit":status}));
    status
}
