//! Project event provenance once per batch. Only the registries that
//! consume the current swap signature need to be in memory together.
mod ethereum;
mod hooks;
mod pools;
mod registrations;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use deltalake_core::arrow::{
    array::{
        ArrayRef, Int64Array, RecordBatch, StringArray, StringBuilder, TimestampMicrosecondArray,
        UInt32Array,
    },
    compute::take,
    datatypes::SchemaRef,
};
use serde::Serialize;

use super::{curve, rules, Amounts, Creation, Family, Kind, Plan, Position};
use crate::tables::protocols::{curve as curve_events, uniswap_v1};
use crate::tables::ColumnType;
use pools::PoolProjection;

#[derive(Default, Serialize)]
pub(super) struct Counts {
    unapproved: u64,
    invalid_creation: u64,
    new_pools: u64,
    duplicate_creation: u64,
    conflict: u64,
    unmatched: u64,
    unapproved_swap: u64,
    missing_tokens: u64,
    before_creation: u64,
    ambiguous: u64,
    accepted: u64,
}

const BASE: &[(&str, ColumnType)] = &[
    ("block_num", ColumnType::Long),
    ("block_id", ColumnType::String),
    ("timestamp", ColumnType::Timestamp),
    ("tx_hash", ColumnType::String),
    ("tx_index", ColumnType::Long),
    ("log_index", ColumnType::Long),
    ("block_index", ColumnType::Long),
    ("ordinal", ColumnType::Long),
    ("contract_address", ColumnType::String),
    ("tx_from", ColumnType::String),
    ("tx_to", ColumnType::String),
];
const COMMON: [&str; 6] = ["chain", "protocol", "project", "version", "factory", "pool"];
const CREATION: [&str; 7] = [
    "fee",
    "tick_spacing",
    "hooks",
    "evidence",
    "asset_source",
    "pool_creator",
    "owner",
];
const TRADE: [&str; 8] = [
    "sender",
    "user",
    "input_token",
    "input_amount",
    "output_token",
    "output_amount",
    "execution_type",
    "factory_role",
];

pub(super) fn columns(kind: Kind) -> Vec<(&'static str, ColumnType)> {
    let extra: &[&str] = match kind {
        Kind::Creation => &CREATION,
        Kind::Swap => &TRADE,
    };
    let mut columns: Vec<_> = BASE
        .iter()
        .copied()
        .chain(COMMON.iter().chain(extra).map(|&n| (n, ColumnType::String)))
        .collect();
    if kind == Kind::Creation {
        columns.extend(pools::DETAILS);
    }
    columns
}

struct Projection<const N: usize> {
    selected: Vec<u32>,
    fields: [StringBuilder; N],
}
impl<const N: usize> Projection<N> {
    fn new() -> Self {
        Self {
            selected: vec![],
            fields: std::array::from_fn(|_| StringBuilder::new()),
        }
    }
    fn push(&mut self, i: usize, fields: [&str; N]) {
        self.selected.push(i as u32);
        for (column, value) in self.fields.iter_mut().zip(fields) {
            column.append_value(value);
        }
    }
    fn arrays(mut self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let indices = UInt32Array::from(self.selected);
        let mut arrays = Vec::<ArrayRef>::with_capacity(BASE.len() + N);
        for &(name, _) in BASE {
            let source = batch
                .column_by_name(name)
                .with_context(|| format!("missing {name}"))?;
            arrays.push(take(source.as_ref(), &indices, None)?);
        }
        for v in &mut self.fields {
            arrays.push(Arc::new(v.finish()));
        }
        Ok(arrays)
    }
    fn finish(self, batch: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(schema, self.arrays(batch)?)?)
    }
}

struct Row<'a>(&'a RecordBatch, usize);

struct Direct<'a> {
    sender: &'a str,
    input_token: &'a str,
    input: &'a str,
    output_token: &'a str,
    output: &'a str,
}

impl<'a> Row<'a> {
    fn column<T: 'static>(&self, name: &str) -> Result<&'a T> {
        self.0
            .column_by_name(name)
            .and_then(|v| v.as_any().downcast_ref::<T>())
            .with_context(|| format!("missing or incompatible {name}"))
    }
    fn text(&self, name: &str) -> Result<&'a str> {
        Ok(self.column::<StringArray>(name)?.value(self.1))
    }
    fn long(&self, name: &str) -> Result<i64> {
        Ok(self.column::<Int64Array>(name)?.value(self.1))
    }
    fn position(&self) -> Result<Position> {
        Ok(Position {
            block: self.long("block_num")?,
            index: self.long("block_index")?,
            hash: self.text("block_id")?.into(),
        })
    }
    fn creation(&self, family: Family, persisted: bool) -> Result<Creation> {
        let (pool, t0, t1) = match (persisted, family) {
            (false, Family::Metric) => ("pool_address", "token0", "token1"),
            (false, Family::Fluid) => ("dex", "supply_token", "borrow_token"),
            (false, Family::MaverickV2) => ("pool_address", "token_a", "token_b"),
            (false, Family::V1) => ("exchange", "", "token"),
            (false, Family::Traderjoe) => ("lb_pair", "token_x", "token_y"),
            (false, f) if f.managed() => ("id", "currency0", "currency1"),
            (false, Family::V2 | Family::DyorV2 | Family::RingV2 | Family::Dyorpump) => {
                ("pair", "token0", "token1")
            }
            _ => ("pool", "token0", "token1"),
        };
        let param = |name: &str| -> Result<i64> {
            if !(family.managed()
                || matches!(
                    family,
                    Family::V3 | Family::PancakeswapV3 | Family::KyberElastic
                )
                || (family.slipstream() && name == "tick_spacing"))
            {
                return Ok(0);
            }
            if persisted {
                Ok(self.text(name)?.parse()?)
            } else {
                self.long(name)
            }
        };
        let (token0, token1) = if persisted {
            let [first, second] = self
                .assets()?
                .try_into()
                .map_err(|_| anyhow::anyhow!("expected two pool assets"))?;
            (first, second)
        } else {
            (
                if t0.is_empty() {
                    hex(&[0; 20])
                } else {
                    self.text(t0)?.into()
                },
                self.text(t1)?.into(),
            )
        };
        Ok(Creation {
            family,
            pos: self.position()?,
            factory: self.text("contract_address")?.into(),
            pool: self.text(pool)?.into(),
            token0,
            token1,
            fee: param("fee")?,
            tick_spacing: param("tick_spacing")?,
            hooks: if family.managed() {
                self.text("hooks")?.into()
            } else {
                String::new()
            },
        })
    }
    fn direct(&self, family: Family, assets: &'a [String]) -> Result<Option<Direct<'a>>> {
        let (sender, sold, input, bought, output) = match family {
            Family::BalancerV1 => (
                "caller",
                "token_in",
                "token_amount_in",
                "token_out",
                "token_amount_out",
            ),
            Family::DodoV2 => (
                "trader",
                "from_token",
                "from_amount",
                "to_token",
                "to_amount",
            ),
            Family::Balancer | Family::BalancerV2 => (
                "tx_from",
                "token_in",
                "amount_in",
                "token_out",
                "amount_out",
            ),
            Family::Bancor => (
                "trader",
                "source_token",
                "source_amount",
                "target_token",
                "target_amount",
            ),
            Family::Cow => (
                "owner",
                "sell_token",
                "sell_amount",
                "buy_token",
                "buy_amount",
            ),
            Family::Dodo => (
                "sender",
                "from_token",
                "from_amount",
                "to_token",
                "return_amount",
            ),
            Family::Goliath => ("sender", "token_in", "amount_in", "token_out", "amount_out"),
            Family::Woofi => ("from", "from_token", "from_amount", "to_token", "to_amount"),
            Family::Curvefi | Family::CurveCryptoNg => (
                "buyer",
                "sold_id",
                "tokens_sold",
                "bought_id",
                "tokens_bought",
            ),
            _ => anyhow::bail!("expected a direct emitter"),
        };
        let is_curve = matches!(family, Family::Curvefi | Family::CurveCryptoNg);
        let (input_token, output_token) = if is_curve {
            let Some(tokens) = curve::tokens(assets, self.text(sold)?, self.text(bought)?) else {
                return Ok(None);
            };
            tokens
        } else {
            (self.text(sold)?, self.text(bought)?)
        };
        rules::validate_address(input_token)?;
        rules::validate_address(output_token)?;
        if matches!(family, Family::BalancerV1 | Family::Goliath)
            && (rules::bytes::<20>(input_token)? == [0; 20]
                || rules::bytes::<20>(output_token)? == [0; 20])
        {
            return Ok(None);
        }
        if !is_curve
            && !assets.is_empty()
            && ![input_token, output_token]
                .iter()
                .all(|t| assets.iter().any(|a| a == *t))
        {
            return Ok(None);
        }
        Ok(Some(Direct {
            sender: self.text(sender)?,
            input_token,
            input: self.text(input)?,
            output_token,
            output: self.text(output)?,
        }))
    }
    fn amounts(&self, family: Family, table: &str) -> Result<Amounts> {
        Ok(match family {
            Family::Metric => rules::metric_deltas(self.text("amount_deltas")?)?,
            Family::Fluid | Family::MaverickV2 => self.directional_amounts(family)?,
            Family::V1 if table == uniswap_v1::TOKEN_PURCHASE.table => Amounts::Unsigned {
                in0: self.text("eth_sold")?.into(),
                out1: self.text("tokens_bought")?.into(),
                in1: "0".into(),
                out0: "0".into(),
            },
            Family::V1 => Amounts::Unsigned {
                in1: self.text("tokens_sold")?.into(),
                out0: self.text("eth_bought")?.into(),
                in0: "0".into(),
                out1: "0".into(),
            },
            Family::Traderjoe => {
                let (in0, in1) = rules::unpack(self.text("amounts_in")?)?;
                let (out0, out1) = rules::unpack(self.text("amounts_out")?)?;
                Amounts::Unsigned {
                    in0,
                    in1,
                    out0,
                    out1,
                }
            }
            Family::V2
            | Family::DyorV2
            | Family::RingV2
            | Family::Dyorpump
            | Family::Eulerswap
            | Family::Aerodrome
            | Family::Velodrome => Amounts::Unsigned {
                in0: self.text("amount0_in")?.into(),
                in1: self.text("amount1_in")?.into(),
                out0: self.text("amount0_out")?.into(),
                out1: self.text("amount1_out")?.into(),
            },
            Family::V3
            | Family::SupernovaAlgebra
            | Family::Algebra
            | Family::PancakeswapV3
            | Family::V4
            | Family::VelodromeSlipstream
            | Family::AeroSlipstream
            | Family::AerodromeSlipstream
            | Family::Erc4626Hook
            | Family::KyberElastic => Amounts::Signed {
                amount0: self.text("amount0")?.into(),
                amount1: self.text("amount1")?.into(),
            },
            _ => anyhow::bail!("expected a registered pool"),
        })
    }
}

type Address = [u8; 20];
#[derive(PartialEq, Eq, Hash)]
enum Key {
    Contract(Address),
    Managed(Address, [u8; 32]),
    Vault(Address, Address),
}

impl Key {
    fn of(family: Family, emitter: &str, pool: &str) -> Result<Self> {
        Ok(if family.managed() || family == Family::BalancerV2 {
            Self::Managed(rules::bytes(emitter)?, rules::bytes(pool)?)
        } else if family == Family::Balancer {
            Self::Vault(rules::bytes(emitter)?, rules::bytes(pool)?)
        } else {
            Self::Contract(rules::bytes(pool)?)
        })
    }
}

struct Pool {
    at: (i64, i64),
    hash: [u8; 32],
    factory: Address,
    tokens: [Address; 2],
    fee: i64,
    spacing: i64,
}

fn hex(address: &Address) -> String {
    format!("0x{}", hex::encode(address))
}

pub(super) struct Registry {
    chain: String,
    pools: HashMap<Key, Pool>,
    other: registrations::Pools,
    hook_legs: hooks::Legs,
}

enum Admission {
    New,
    Duplicate,
    Conflict,
}

impl Registry {
    pub(super) fn new(chain: &str) -> Self {
        Self {
            chain: chain.into(),
            pools: HashMap::new(),
            other: registrations::Pools::default(),
            hook_legs: hooks::Legs::default(),
        }
    }

    fn insert(&mut self, c: &Creation, addresses: &mut HashSet<Address>) -> Result<Admission> {
        let key = Key::of(c.family, &c.factory, &c.pool)?;
        let tokens = [rules::bytes(&c.token0)?, rules::bytes(&c.token1)?];
        let factory = rules::bytes(&c.factory)?;
        if let Some(old) = self.pools.get(&key) {
            return Ok(
                if old.tokens == tokens
                    && old.factory == factory
                    && old.fee == c.fee
                    && old.spacing == c.tick_spacing
                {
                    Admission::Duplicate
                } else {
                    Admission::Conflict
                },
            );
        }
        // Sharing one pool contract across different adapter families is a
        // configuration or evidence conflict. Never choose by family order.
        if let Key::Contract(address) = key {
            ensure!(
                addresses.insert(address),
                "pool contract claimed by multiple protocols"
            );
        }
        self.pools.insert(
            key,
            Pool {
                at: (c.pos.block, c.pos.index),
                hash: rules::bytes(&c.pos.hash)?,
                factory,
                tokens,
                fee: c.fee,
                spacing: c.tick_spacing,
            },
        );
        Ok(Admission::New)
    }

    pub(super) fn restore(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
        head: i64,
        addresses: &mut HashSet<Address>,
    ) -> Result<()> {
        let family = plan.family;
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            row.validate_provenance(plan, &self.chain, head)?;
            if family.creation().is_none() {
                self.other.restore(&row, plan, addresses)?;
                continue;
            }
            let c = row.creation(family, true)?;
            if family == Family::SupernovaAlgebra {
                let creator = row.text("pool_creator")?;
                ensure!(
                    plan.factories[&c.factory]
                        .custom_deployers
                        .iter()
                        .any(|a| a == creator),
                    "unapproved Algebra deployer"
                );
            }
            ensure!(
                row.text("factory")? == c.factory && row.text("asset_source")? == plan.evidence(),
                "invalid persisted pool provenance"
            );
            ensure!(plan.owns_pool(&c)?, "wrong registry for managed pool");
            rules::validate_creation(&c)?;
            ensure!(
                matches!(self.insert(&c, addresses)?, Admission::New),
                "duplicate persisted pool key"
            );
        }
        Ok(())
    }

    pub(super) fn admit(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
        stats: &mut Counts,
        addresses: &mut HashSet<Address>,
        schema: SchemaRef,
    ) -> Result<RecordBatch> {
        let f = plan.family;
        let mut out = PoolProjection::new(batch.num_rows());
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let block = row.long("block_num")?;
            if plan
                .factories
                .get(emitter)
                .is_none_or(|d| block < d.from_block)
            {
                stats.unapproved += 1;
                continue;
            }
            if f.hook_event().is_some() && !plan.handles(emitter, row.text("id")?) {
                continue;
            }
            let creator = if f == Family::SupernovaAlgebra {
                let deployer = row.text("deployer")?;
                if !plan.factories[emitter]
                    .custom_deployers
                    .iter()
                    .any(|a| a == deployer)
                {
                    stats.unapproved += 1;
                    continue;
                }
                deployer
            } else {
                ""
            };
            if f == Family::Metric && row.text("factory")? != emitter {
                stats.invalid_creation += 1;
                continue;
            }
            let c = row.creation(f, false)?;
            if !plan.owns_pool(&c)? {
                continue;
            }
            if rules::validate_creation(&c).is_err() {
                stats.invalid_creation += 1;
                continue;
            }
            match self.insert(&c, addresses)? {
                Admission::New => stats.new_pools += 1,
                Admission::Duplicate => {
                    stats.duplicate_creation += 1;
                    continue;
                }
                Admission::Conflict => {
                    stats.conflict += 1;
                    continue;
                }
            }
            let (fee, spacing) = if f.slipstream() {
                (String::new(), c.tick_spacing.to_string())
            } else if f.managed()
                || matches!(f, Family::V3 | Family::PancakeswapV3 | Family::KyberElastic)
            {
                (c.fee.to_string(), c.tick_spacing.to_string())
            } else {
                (String::new(), String::new())
            };
            out.push(
                i,
                [
                    &self.chain,
                    f.protocol(),
                    f.project(),
                    f.version(),
                    emitter,
                    &c.pool,
                    &fee,
                    &spacing,
                    &c.hooks,
                    plan.evidence(),
                    plan.evidence(),
                    creator,
                    "",
                ],
                &[c.token0, c.token1],
            );
        }
        out.finish(batch, schema, plan)
    }

    pub(super) fn trades(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
        table: &str,
        stats: &mut Counts,
        seen: &mut HashSet<(i64, i64)>,
        schema: SchemaRef,
    ) -> Result<RecordBatch> {
        let f = plan.family;
        let version = if table == curve_events::CRYPTOSWAP_TOKEN_EXCHANGE.table {
            "cryptoswap"
        } else {
            f.version()
        };
        let mut out = Projection::new();
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let at = (row.long("block_num")?, row.long("block_index")?);
            if f.creation().is_none() {
                let pool = match f {
                    Family::Balancer => row.text("pool")?,
                    Family::BalancerV2 => row.text("pool_id")?,
                    _ => emitter,
                };
                let (factory, role, assets) = if plan.creations.is_empty() {
                    let Some(d) = plan.factories.get(emitter).filter(|d| d.from_block <= at.0)
                    else {
                        stats.unapproved_swap += 1;
                        continue;
                    };
                    (emitter, "emitter", d.assets.as_deref().unwrap_or_default())
                } else {
                    let key = Key::of(f, emitter, pool)?;
                    let Some(entry) = self.other.registered(&key, at, &row, stats)? else {
                        continue;
                    };
                    let role = if f == Family::BalancerV2 {
                        "emitter"
                    } else {
                        "factory"
                    };
                    (entry.factory.as_str(), role, entry.assets.as_slice())
                };
                let Some(leg) = row.direct(f, assets)? else {
                    stats.missing_tokens += 1;
                    continue;
                };
                if !rules::directional(leg.input, leg.output)?
                    || leg.input_token == leg.output_token
                    || (f != Family::BalancerV2 && rules::bytes::<20>(pool)? == [0; 20])
                {
                    stats.ambiguous += 1;
                    continue;
                }
                ensure!(seen.insert(at), "duplicate swap log at {at:?}");
                let user = rules::user(f, row.text("tx_from")?, leg.sender);
                out.push(
                    i,
                    [
                        &self.chain,
                        f.protocol(),
                        f.project(),
                        version,
                        factory,
                        pool,
                        leg.sender,
                        user,
                        leg.input_token,
                        leg.input,
                        leg.output_token,
                        leg.output,
                        f.execution_type(),
                        role,
                    ],
                );
                stats.accepted += 1;
                continue;
            }
            let direct = f == Family::Eulerswap && f.hook_event() == Some(table);
            let (source, pool) = if direct {
                let Some(pair) = self.hook_legs.direct_key(plan, emitter, at) else {
                    stats.ambiguous += 1;
                    continue;
                };
                pair
            } else if f.managed() {
                (emitter, row.text("id")?)
            } else {
                (emitter, emitter)
            };
            if f.managed() && !plan.handles(source, pool) {
                continue;
            }
            let key = Key::of(f, source, pool)?;
            let Some(entry) = self.pools.get(&key) else {
                stats.unmatched += 1;
                continue;
            };
            if at.0 == entry.at.0 {
                ensure!(
                    entry.hash == rules::bytes(row.text("block_id")?)?,
                    "inconsistent block hashes"
                );
            }
            if at <= entry.at {
                stats.before_creation += 1;
                continue;
            }
            let leg = if f.hook_event().is_some() && !direct {
                self.hook_legs.match_anchor(&row, plan, emitter, pool, at)?
            } else {
                rules::normalize(f, &row.amounts(f, table)?)?
            };
            let Some((zero_in, input, output)) = leg else {
                stats.ambiguous += 1;
                continue;
            };
            ensure!(seen.insert(at), "duplicate swap log at {at:?}");
            let sender = row.text(match f {
                Family::V1 => "buyer",
                Family::Fluid => "tx_from",
                _ => "sender",
            })?;
            let user = rules::user(f, row.text("tx_from")?, sender);
            let token = usize::from(!zero_in);
            out.push(
                i,
                [
                    &self.chain,
                    f.protocol(),
                    f.project(),
                    f.version(),
                    &hex(&entry.factory),
                    pool,
                    sender,
                    user,
                    &hex(&entry.tokens[token]),
                    &input,
                    &hex(&entry.tokens[1 - token]),
                    &output,
                    f.execution_type(),
                    if f.managed() { "manager" } else { "factory" },
                ],
            );
            stats.accepted += 1;
        }
        out.finish(batch, schema)
    }
}
