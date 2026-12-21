//! A closed-day join of decoded Protocols tables. Pool discovery is the
//! only step that needs older events. Swap publication never reads RPC or
//! a live store and never runs a decoder over raw logs a second time.
mod curve;
mod delta;
mod inputs;
mod rows;
mod rules;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use firehose_parquet::job::log::Logger;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::source::{parse_date, Pinned, Source};
use crate::Config;

// Stable table names are scoped to each network's Protocols root.
const SWAPS: &str = "swaps";
const POOLS: &str = "pools";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Family {
    #[serde(rename = "uniswap_v1")]
    V1,
    #[serde(rename = "uniswap_v2")]
    V2,
    #[serde(rename = "dyorswap_v2")]
    DyorV2,
    #[serde(rename = "ring_v2")]
    RingV2,
    Dyorpump,
    #[serde(rename = "uniswap_v3")]
    V3,
    // Adjacent families with identical inputs share a single swap scan.
    KyberElastic,
    VelodromeSlipstream,
    AeroSlipstream,
    AerodromeSlipstream,
    SupernovaAlgebra,
    #[serde(rename = "pancakeswap_v3")]
    PancakeswapV3,
    #[serde(rename = "uniswap_v4")]
    V4,
    // These share the manager's execution key. Hook events supply amounts.
    Eulerswap,
    #[serde(rename = "erc4626_hook")]
    Erc4626Hook,
    Aerodrome,
    Velodrome,
    Goliath,
    Traderjoe,
    Balancer,
    Bancor,
    Cow,
    Curvefi,
    Dodo,
    Woofi,
    Algebra,
    Metric,
    CurveCryptoNg,
    BalancerV1,
    BalancerV2,
    Fluid,
    DodoV2,
    MaverickV2,
}

impl Family {
    fn slipstream(self) -> bool {
        matches!(
            self,
            Self::VelodromeSlipstream | Self::AeroSlipstream | Self::AerodromeSlipstream
        )
    }

    fn managed(self) -> bool {
        matches!(self, Self::V4 | Self::Eulerswap | Self::Erc4626Hook)
    }
    fn protocol(self) -> &'static str {
        match self {
            Self::V1 => "uniswap_v1",
            Self::V2 => "uniswap_v2",
            Self::DyorV2 => "dyorswap_v2",
            Self::RingV2 => "ring_v2",
            Self::Dyorpump => "dyorpump",
            Self::Velodrome => "velodrome",
            Self::Goliath => "goliath",
            Self::VelodromeSlipstream => "velodrome_slipstream",
            Self::AeroSlipstream => "aero_slipstream",
            Self::AerodromeSlipstream => "aerodrome_slipstream",
            Self::Eulerswap => "eulerswap",
            Self::Erc4626Hook => "erc4626_hook",
            Self::V3 => "uniswap_v3",
            Self::PancakeswapV3 => "pancakeswap_v3",
            Self::V4 => "uniswap_v4",
            Self::Aerodrome => "aerodrome",
            Self::KyberElastic => "kyber_elastic",
            Self::Traderjoe => "traderjoe",
            Self::Balancer => "balancer",
            Self::Bancor => "bancor",
            Self::Cow => "cow",
            Self::Curvefi => "curvefi",
            Self::Dodo => "dodo",
            Self::Woofi => "woofi",
            Self::SupernovaAlgebra => "supernova_algebra",
            Self::Algebra => "algebra",
            Self::Metric => "metric",
            Self::CurveCryptoNg => "curve_crypto_ng",
            Self::BalancerV1 => "balancer_v1",
            Self::BalancerV2 => "balancer_v2",
            Self::Fluid => "fluid",
            Self::DodoV2 => "dodo_v2",
            Self::MaverickV2 => "maverick_v2",
        }
    }
    fn project(self) -> &'static str {
        match self {
            Self::V1 | Self::V2 | Self::V3 | Self::V4 => "uniswap",
            Self::KyberElastic => "kyber",
            Self::DyorV2 => "dyorswap",
            Self::RingV2 => "ring",
            Self::PancakeswapV3 => "pancakeswap",
            Self::VelodromeSlipstream => "velodrome",
            Self::AeroSlipstream => "aero",
            Self::AerodromeSlipstream => "aerodrome",
            Self::Erc4626Hook => "erc4626",
            Self::SupernovaAlgebra => "supernova",
            Self::CurveCryptoNg => "curvefi",
            Self::BalancerV1 | Self::BalancerV2 => "balancer",
            Self::DodoV2 => "dodo",
            Self::MaverickV2 => "maverick",
            _ => self.protocol(),
        }
    }
    fn version(self) -> &'static str {
        match self {
            Self::V1 | Self::Eulerswap | Self::Dyorpump => "1",
            Self::DyorV2 | Self::RingV2 | Self::BalancerV2 | Self::DodoV2 | Self::MaverickV2 => "2",
            Self::BalancerV1 | Self::Fluid | Self::Metric => "1",
            Self::SupernovaAlgebra => "algebra",
            Self::Algebra => "integral",
            Self::CurveCryptoNg => "cryptoswap_ng",
            Self::VelodromeSlipstream | Self::AeroSlipstream | Self::AerodromeSlipstream => {
                "slipstream"
            }
            Self::Erc4626Hook => "hook",
            Self::V2 | Self::Dodo | Self::Woofi => "2",
            Self::V3 | Self::PancakeswapV3 | Self::Balancer => "3",
            Self::V4 => "4",
            Self::Aerodrome | Self::Velodrome => "classic",
            Self::KyberElastic => "elastic",
            Self::Traderjoe => "lb",
            Self::Bancor => "standard_pool_converter",
            Self::Cow => "gpv2",
            Self::Goliath => "propamm",
            Self::Curvefi => "pool",
        }
    }
    fn execution_type(self) -> &'static str {
        match self {
            Self::Cow => "order",
            Self::Dodo | Self::Goliath => "route",
            _ => "pool",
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

#[derive(Deserialize, Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Role {
    Vault,
    Factory,
    LegacyFactory,
    Dpp,
    Dvm,
    Dsp,
    Tricrypto,
    Twocrypto,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct Hook {
    protocol: Family,
    address: String,
    pool_id: String,
    from_block: i64,
    // Omit false so all existing policy fingerprints remain unchanged.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    direct: bool,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct Deployment {
    protocol: Family,
    address: String,
    from_block: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    role: Option<Role>,
    #[serde(default, alias = "coins", skip_serializing_if = "Option::is_none")]
    assets: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    hooks: Vec<Hook>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    custom_deployers: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    chain: String,
    release: Option<String>,
    factories: Vec<Deployment>,
}

type Factories = BTreeMap<String, Deployment>;
impl Manifest {
    fn approved(&self, pin: &Pinned) -> Result<BTreeMap<Family, Factories>> {
        // Pin the entire policy on the first day. A later activation must
        // already be in the raw lake, even if it is outside today's window.
        let last = pin.frontier();
        ensure!(
            self.chain == pin.chain && !self.factories.is_empty(),
            "expected factories for {}",
            pin.chain
        );
        if let Some(label) = &self.release {
            let component = |s: &str| s.parse::<u32>().is_ok_and(|n| n.to_string() == s);
            ensure!(
                label
                    .split_once('.')
                    .is_some_and(|(major, minor)| component(major) && component(minor)),
                "expected release in major.minor form, for example 2.1"
            );
        }
        let mut deployments = BTreeMap::<Family, Factories>::new();
        let mut seen = HashSet::new();
        let mut factories = self.factories.clone();
        for factory in &mut factories {
            factory
                .hooks
                .sort_unstable_by(|a, b| a.pool_id.cmp(&b.pool_id));
            rules::validate_address(&factory.address)?;
            ensure!(
                factory.address != "0x0000000000000000000000000000000000000000"
                    && seen.insert(&factory.address),
                "zero or duplicate deployment"
            );
            ensure!(
                factory.protocol.hook_event().is_none()
                    && (factory.hooks.is_empty() || factory.protocol == Family::V4),
                "hook pools must be declared on their V4 manager"
            );
            factory.custom_deployers.sort_unstable();
            ensure!(
                (factory.protocol == Family::SupernovaAlgebra)
                    != factory.custom_deployers.is_empty(),
                "only Supernova requires a custom deployer allowlist"
            );
            let mut previous = None;
            for address in &factory.custom_deployers {
                ensure!(
                    rules::bytes::<20>(address)? != [0; 20] && previous != Some(address),
                    "zero or duplicate custom deployer"
                );
                previous = Some(address);
            }
            let mut ids = HashSet::new();
            for hook in &factory.hooks {
                if hook.direct {
                    ensure!(
                        hook.protocol == Family::Eulerswap
                            && self
                                .factories
                                .iter()
                                .flat_map(|d| &d.hooks)
                                .filter(|h| h.address == hook.address)
                                .count()
                                == 1
                            && self.factories.iter().all(|d| d.address != hook.address),
                        "direct execution requires a unique Euler hook and pool"
                    );
                }
                ensure!(
                    hook.protocol.hook_event().is_some()
                        && rules::bytes::<20>(&hook.address)? != [0; 20]
                        && rules::bytes::<32>(&hook.pool_id)? != [0; 32]
                        && ids.insert(&hook.pool_id)
                        && (factory.from_block..=last).contains(&hook.from_block),
                    "invalid hook protocol, address, duplicate pool or activation"
                );
                // The same manager can initialize several reviewed pools.
                // A given PoolKey belongs to exactly one registry.
                deployments
                    .entry(hook.protocol)
                    .or_default()
                    .entry(factory.address.clone())
                    .or_insert_with(|| factory.clone());
            }
            // Direct emitters do not need any creation log before the swap window.
            ensure!(
                match factory.protocol {
                    Family::DodoV2 =>
                        matches!(factory.role, Some(Role::Dpp | Role::Dvm | Role::Dsp)),
                    Family::CurveCryptoNg =>
                        matches!(factory.role, Some(Role::Tricrypto | Role::Twocrypto)),
                    Family::Balancer => matches!(factory.role, None | Some(Role::Vault)),
                    Family::Bancor => matches!(
                        factory.role,
                        None | Some(Role::Factory | Role::LegacyFactory)
                    ),
                    _ => factory.role.is_none(),
                },
                "invalid deployment role for {}",
                factory.protocol.protocol()
            );
            let earliest = if factory.source().is_some() {
                pin.first()
            } else {
                0
            };
            ensure!(
                (earliest..=last).contains(&factory.from_block),
                "deployment start outside covered blocks"
            );
            if factory.protocol == Family::Curvefi || factory.assets.is_some() {
                ensure!(
                    matches!(
                        factory.protocol,
                        Family::Curvefi | Family::Bancor | Family::Woofi
                    ) && factory.role.is_none(),
                    "asset lists require a directly approved pool"
                );
                rules::validate_assets(factory.assets.as_deref().unwrap_or_default())?;
            }
            let group = deployments.entry(factory.protocol).or_default();
            ensure!(
                group
                    .values()
                    .next()
                    .is_none_or(|d| d.source().is_some() == factory.source().is_some()),
                "cannot mix direct emitters and registry sources in one family"
            );
            group.insert(factory.address.clone(), factory.clone());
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
    creations: Vec<Arc<inputs::Input>>,
    swaps: Vec<Arc<inputs::Input>>,
    hook_events: Option<Arc<inputs::Input>>,
}
impl Plan {
    fn registry_digest(&self, through: NaiveDate) -> i64 {
        let inputs = if self.creations.is_empty() {
            &self.swaps
        } else {
            &self.creations
        };
        digest(inputs.iter().map(|input| input.digest(through)))
    }
}

fn fingerprint(plans: &[Plan], through: NaiveDate) -> i64 {
    digest(plans.iter().flat_map(|p| {
        p.creations
            .iter()
            .chain(&p.swaps)
            .chain(&p.hook_events)
            .map(|input| input.digest(through))
    }))
}

struct Run<'a> {
    config: &'a Config,
    pin: &'a Pinned,
    date: NaiveDate,
    last: i64,
    policy: String,
    release: Option<String>,
    log: &'a Logger,
    id: &'a str,
}

impl Run<'_> {
    // Preflight all registry logs before appending any rows. A previous
    // publication guarantees that each registry already covers its head.
    async fn open_registry(
        &self,
        plan: &Plan,
        previous: Option<i64>,
        pool_head: Option<i64>,
    ) -> Result<delta::Output> {
        let name = format!("{}_pools", plan.family.protocol());
        if previous.is_some() || pool_head.is_some() {
            ensure!(
                delta::exists(self.config, &name).await?,
                "missing registry {name}"
            );
        }
        let registry = delta::Output::open(
            self.config,
            self.pin,
            &name,
            &self.policy,
            self.release.as_deref(),
            &rows::columns(Kind::Creation),
            plan.start,
        )
        .await?;
        if let Some(head) = previous {
            ensure!(
                registry.progress.is_some_and(|p| p.head >= head),
                "{name}: registry behind published swaps"
            );
        }
        if let Some(p) = registry.progress {
            // With no published swaps, a committed registry is evidence of
            // an interrupted first day. Do not move that start on retry.
            ensure!(
                previous.is_some() || p.head == self.last,
                "{name}: retry the original first swap date"
            );
            // A failed next day may have advanced the registry beyond a
            // replay. Its longer input window is checked on the next append.
            let valid = if p.head > self.last {
                previous == Some(self.last)
                    && self
                        .pin
                        .dates
                        .of_block(p.head)
                        .is_some_and(|r| self.last.checked_add(1) == Some(r.first))
            } else {
                let through = self
                    .pin
                    .dates
                    .of_block(p.head)
                    .context("missing registry head")?
                    .date;
                registry.digest == Some(plan.registry_digest(through))
            };
            ensure!(
                p.first == plan.start && valid,
                "{name}: changed or regressed pool history, rebuild required"
            );
        }
        Ok(registry)
    }

    async fn registry(
        &self,
        plan: &Plan,
        output: &mut delta::Output,
        stats: &mut rows::Counts,
        addresses: &mut HashSet<[u8; 20]>,
    ) -> Result<rows::Registry> {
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

        // Consider all signatures for one day together. An earlier converter
        // can be in the second table, and the first run can span years.
        let days: BTreeSet<_> = plan
            .creations
            .iter()
            .flat_map(|input| input.days(since))
            .collect();
        for day in days {
            for input in &plan.creations {
                input
                    .scan_day(self.pin, day, async |batch| {
                        if plan.family.creation().is_some() {
                            let accepted = registry.admit(
                                &batch,
                                plan,
                                stats,
                                addresses,
                                output.schema.clone(),
                            )?;
                            output.write(day, accepted).await
                        } else {
                            registry.register(
                                &batch,
                                plan,
                                input.name(),
                                stats,
                                output.schema.clone(),
                            )
                        }
                    })
                    .await?;
            }
            registry
                .flush(output, plan, addresses, day, self.last, stats)
                .await?;
        }
        Ok(registry)
    }

    async fn derive(&self, deployments: BTreeMap<Family, Factories>) -> Result<()> {
        let range = self.pin.dates.get(self.date).context("missing date")?;
        let columns = rows::columns(Kind::Swap);
        let open = || {
            delta::Output::open(
                self.config,
                self.pin,
                SWAPS,
                &self.policy,
                self.release.as_deref(),
                &columns,
                range.first,
            )
        };
        let existing = if delta::exists(self.config, SWAPS).await? {
            Some(open().await?)
        } else {
            // The swaps log is always created before any registry. Losing
            // it cannot be treated as permission to start a new history.
            ensure!(
                !delta::exists(self.config, POOLS).await?,
                "pools exists without swaps, restore the matching outputs"
            );
            for family in deployments.keys().filter(|f| f.execution_type() == "pool") {
                let name = format!("{}_pools", family.protocol());
                ensure!(
                    !delta::exists(self.config, &name).await?,
                    "{name} exists without swaps, restore the matching outputs"
                );
            }
            None
        };
        let progress = existing.as_ref().and_then(|out| out.progress);
        let first = progress.map_or(range.first, |p| p.first);
        let low = progress.map_or(self.date, |p| p.low);
        let first_day = self
            .pin
            .dates
            .get(low)
            .filter(|r| r.first == first)
            .context("swap window changed")?;
        // Pin inputs and advance empty registries for later deployments from
        // the original first day, even on retries. Preserve existing starts,
        // including mid-day activations. Admission still uses from_block.
        let history_start = |from| if from > first_day.last { first } else { from };
        // Pin each shared event snapshot once (including V2, V3 and V4)
        // and cover the earliest requested factory on that shared input.
        let mut starts = BTreeMap::<&str, i64>::new();
        for (family, factories) in &deployments {
            for factory in factories.values() {
                for name in factory.sources() {
                    starts
                        .entry(name)
                        .and_modify(|n| *n = (*n).min(factory.from_block))
                        .or_insert(factory.from_block);
                }
            }
            for name in family.trades().iter().copied().chain(family.hook_event()) {
                starts.insert(name, first);
            }
        }
        let mut pinned = BTreeMap::new();
        for (name, from) in starts {
            let from = history_start(from);
            pinned.insert(
                name,
                Arc::new(inputs::open(self.config, self.pin, name, from, self.date).await?),
            );
        }
        let mut plans = Vec::new();
        for (family, factories) in deployments {
            let sources: BTreeSet<_> = factories.values().flat_map(Deployment::sources).collect();
            let mut creations: Vec<_> = sources
                .into_iter()
                .map(|name| pinned[name].clone())
                .collect();
            if family == Family::BalancerV2 {
                // Join Vault events in dependency order independent of table spelling.
                creations.sort_by_key(|input| {
                    input.name() == crate::tables::protocols::balancer::V2_TOKENS_REGISTERED.table
                });
            }
            let mut start = self.pin.frontier();
            let mut coverage = Vec::new();
            for deployment in factories.values() {
                let mut add = |from: i64, mut entry: serde_json::Value| -> Result<()> {
                    start = start.min(from);
                    let block = first.max(from);
                    let date = self
                        .pin
                        .dates
                        .of_block(block)
                        .context("missing deployment start")?
                        .date;
                    entry["from_block"] = json!(from);
                    entry["first_swap_block"] = json!(block);
                    entry["first_swap_date"] = json!(date.to_string());
                    coverage.push(entry);
                    Ok(())
                };
                if family.hook_event().is_some() {
                    for hook in deployment.hooks.iter().filter(|h| h.protocol == family) {
                        add(
                            hook.from_block,
                            json!({
                                "manager":deployment.address,"address":hook.address,"pool_id":hook.pool_id,
                                "direct":hook.direct,
                            }),
                        )?;
                    }
                } else {
                    add(deployment.from_block, json!({"address":deployment.address}))?;
                }
            }
            ensure!(!coverage.is_empty(), "no deployments");
            start = if creations.is_empty() {
                first
            } else {
                history_start(start)
            };
            let swaps: Vec<_> = family
                .trades()
                .iter()
                .map(|&name| pinned[name].clone())
                .collect();
            let hook_events = family.hook_event().map(|name| pinned[name].clone());
            let snapshots: BTreeMap<_, _> = creations
                .iter()
                .chain(&swaps)
                .chain(&hook_events)
                .map(|input| (input.name(), input.version()))
                .collect();
            self.log.emit(
                "inputs",
                json!({
                    "protocol": family, "chain": self.pin.chain, "policy": self.policy,
                    "release": self.release, "deployments": coverage,
                    "blocks_version": self.pin.version, "snapshots": snapshots,
                    "creation_version": creations.first().map(|c|c.version()),
                    "swap_version": swaps.first().map(|s|s.version()), "creation_first": creations.first().map(|_|start),
                    "swap_first": first, "through": self.last,
                }),
            );
            plans.push(Plan {
                family,
                start,
                factories,
                creations,
                swaps,
                hook_events,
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
            ensure!(
                through == self.date || p.head.checked_add(1) == Some(range.first),
                "refusing a gap after {through}"
            );
        }
        let previous = output.progress.map(|p| p.head);
        if previous.is_some() {
            ensure!(
                delta::exists(self.config, POOLS).await?,
                "missing pools, restore the matching outputs or rebuild in a fresh Protocols root"
            );
        }
        let pool_start = plans
            .iter()
            .filter(|plan| plan.family.execution_type() == "pool")
            .map(|plan| plan.start)
            .fold(first, i64::min);
        let mut pools = delta::Output::open(
            self.config,
            self.pin,
            POOLS,
            &self.policy,
            self.release.as_deref(),
            &rows::columns(Kind::Creation),
            pool_start,
        )
        .await?;
        let pool_head = pools.progress.map(|p| p.head);
        let mut registries = Vec::with_capacity(plans.len());
        for plan in &plans {
            registries.push(if plan.family.execution_type() == "pool" {
                Some(self.open_registry(plan, previous, pool_head).await?)
            } else {
                None
            });
        }
        pools.check_pools(&registries, pool_start, previous, self.last)?;
        if previous == Some(self.last) || pool_head == Some(self.last) {
            self.log.emit(
                "table",
                json!({"table":POOLS,"state":"unchanged","date":self.date.to_string()}),
            );
        }
        if previous == Some(self.last) {
            self.log.emit(
                "table",
                json!({"table":SWAPS,"state":"unchanged","date":self.date.to_string()}),
            );
            return Ok(());
        }
        let mut seen = HashSet::new();
        let mut addresses = HashSet::new();
        let mut tables = registries.iter_mut();
        for group in plans.chunk_by(|a, b| a.family.trades() == b.family.trades()) {
            let mut active = Vec::new();
            for plan in group {
                let mut counts = rows::Counts::default();
                let table = tables.next().context("missing preflight")?;
                let mut registry = match table.as_mut() {
                    Some(output) => {
                        self.registry(plan, output, &mut counts, &mut addresses)
                            .await?
                    }
                    None => rows::Registry::new(&self.pin.chain),
                };
                if let Some(events) = &plan.hook_events {
                    events
                        .scan_day(self.pin, self.date, async |batch| {
                            registry.index_hook_legs(&batch, plan)
                        })
                        .await?;
                }
                // A retry may already have committed this registry. Its rows
                // remain available for joins but must not be written twice.
                let pending = table
                    .as_mut()
                    .filter(|t| t.progress.is_none_or(|p| p.head < self.last));
                active.push((plan, registry, counts, pending));
            }
            for input in &group[0].swaps {
                // Count each decoded log only once even if multiple adapters
                // share the signature. Per-family misses alone cannot tell
                // whether another venue recognized a given pool.
                let before = seen.len();
                let mut candidates = 0usize;
                input
                    .scan_day(self.pin, self.date, async |batch| {
                        candidates += batch.num_rows();
                        for (plan, registry, counts, pending) in &mut active {
                            let rows = registry.trades(
                                &batch,
                                plan,
                                input.name(),
                                counts,
                                &mut seen,
                                output.schema.clone(),
                            )?;
                            if plan.creations.is_empty() {
                                if let Some(table) = pending {
                                    registry.observe(&rows, plan, table.schema.clone())?;
                                }
                            }
                            output.write(self.date, rows).await?;
                        }
                        Ok(())
                    })
                    .await?;
                let accepted = seen.len() - before;
                ensure!(
                    accepted <= candidates,
                    "more accepted executions than input logs"
                );
                self.log.emit(
                    "coverage",
                    json!({
                        "table":input.name(),"candidates":candidates,"accepted":accepted,
                        "excluded":candidates-accepted,
                    }),
                );
            }
            for (plan, mut registry, mut counts, pending) in active {
                // Resolve potential direct executions only after seeing every
                // V4 anchor. Reuse the decoded rows captured in the hook scan.
                let direct = registry.take_direct();
                if !direct.is_empty() {
                    let table = plan.family.hook_event().context("missing Euler input")?;
                    let before = seen.len();
                    let candidates: usize = direct.iter().map(|batch| batch.num_rows()).sum();
                    for batch in direct {
                        let rows = registry.trades(
                            &batch,
                            plan,
                            table,
                            &mut counts,
                            &mut seen,
                            output.schema.clone(),
                        )?;
                        output.write(self.date, rows).await?;
                    }
                    let accepted = seen.len() - before;
                    self.log.emit(
                        "coverage",
                        json!({
                            "table": table, "mode":"direct", "candidates":candidates,
                            "accepted":accepted, "excluded":candidates-accepted
                        }),
                    );
                }
                if let Some(table) = pending {
                    if plan.creations.is_empty() {
                        registry
                            .flush(
                                table,
                                plan,
                                &mut addresses,
                                self.date,
                                self.last,
                                &mut counts,
                            )
                            .await?;
                    }
                    let start_day = self
                        .pin
                        .dates
                        .of_block(plan.start)
                        .context("missing pool start")?
                        .date;
                    table
                        .publish(
                            plan.start,
                            start_day,
                            self.last,
                            plan.registry_digest(self.date),
                            self.id,
                        )
                        .await?;
                }
                self.log
                    .emit("family", json!({"protocol":plan.family,"counts":counts}));
            }
        }
        if pool_head != Some(self.last) {
            let rows = pools.publish_pools(&registries, self.last, self.id).await?;
            self.log.emit(
                "table",
                json!({"table":POOLS,"state":"ok","date":self.date.to_string(),"rows":rows}),
            );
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
        self.log.emit(
            "table",
            json!({
                "table":SWAPS, "state": "ok", "date": self.date.to_string(), "rows": seen.len()
            }),
        );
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
        let approved = manifest.approved(&pin)?;
        let policy = hex::encode(Sha256::digest(serde_json::to_vec(&approved)?));
        Run {
            config,
            pin: &pin,
            date,
            last,
            policy,
            release: manifest.release,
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
            json!({"table":SWAPS,"state":"failed","message":format!("{e:#}")}),
        );
        1
    } else {
        0
    };
    log.emit("done", json!({"mode":"swaps","run_id":id,"exit":status}));
    status
}
