//! Project event provenance once per batch. The in-memory join contains just
//! one family's pool keys, token pairs and first log positions at a time.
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

use super::{rules, Amounts, Creation, Family, Kind, Plan, Position};
use crate::{source::from_date32, tables::ColumnType};

#[derive(Default, Serialize)]
pub(super) struct Counts {
    unapproved: u64,
    invalid_creation: u64,
    new_pools: u64,
    duplicate_creation: u64,
    conflict: u64,
    unmatched: u64,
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
const CREATION: [&str; 5] = ["token0", "token1", "fee", "tick_spacing", "hooks"];
const TRADE: [&str; 6] = [
    "sender",
    "user",
    "input_token",
    "input_amount",
    "output_token",
    "output_amount",
];

pub(super) fn columns(kind: Kind) -> Vec<(&'static str, ColumnType)> {
    let extra: &[&str] = match kind {
        Kind::Creation => &CREATION,
        Kind::Swap => &TRADE,
    };
    BASE.iter()
        .copied()
        .chain(COMMON.iter().chain(extra).map(|&n| (n, ColumnType::String)))
        .collect()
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
    fn finish(mut self, batch: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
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
        Ok(RecordBatch::try_new(schema, arrays)?)
    }
}

struct Row<'a>(&'a RecordBatch, usize);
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
            (false, Family::V4) => ("id", "currency0", "currency1"),
            (false, Family::V2) => ("pair", "token0", "token1"),
            _ => ("pool", "token0", "token1"),
        };
        let param = |name: &str| -> Result<i64> {
            if !matches!(family, Family::V3 | Family::V4) {
                return Ok(0);
            }
            if persisted {
                Ok(self.text(name)?.parse()?)
            } else {
                self.long(name)
            }
        };
        Ok(Creation {
            family,
            pos: self.position()?,
            factory: self.text("contract_address")?.into(),
            pool: self.text(pool)?.into(),
            token0: self.text(t0)?.into(),
            token1: self.text(t1)?.into(),
            fee: param("fee")?,
            tick_spacing: param("tick_spacing")?,
            hooks: if family == Family::V4 {
                self.text("hooks")?.into()
            } else {
                String::new()
            },
        })
    }
    fn amounts(&self, family: Family) -> Result<Amounts> {
        Ok(match family {
            Family::V2 | Family::Aerodrome => Amounts::Unsigned {
                in0: self.text("amount0_in")?.into(),
                in1: self.text("amount1_in")?.into(),
                out0: self.text("amount0_out")?.into(),
                out1: self.text("amount1_out")?.into(),
            },
            Family::V3 | Family::V4 => Amounts::Signed {
                amount0: self.text("amount0")?.into(),
                amount1: self.text("amount1")?.into(),
            },
        })
    }
}

pub(super) fn date(batch: &RecordBatch) -> Result<NaiveDate> {
    ensure!(batch.num_rows() > 0, "empty event batch");
    let time = Row(batch, 0)
        .column::<TimestampMicrosecondArray>("timestamp")?
        .value(0);
    from_date32(time.div_euclid(86_400_000_000).try_into()?).context("invalid event day")
}

type Address = [u8; 20];
#[derive(PartialEq, Eq, Hash)]
enum Key {
    Contract(Address),
    Managed(Address, [u8; 32]),
}

impl Key {
    fn of(family: Family, emitter: &str, pool: &str) -> Result<Self> {
        Ok(if family == Family::V4 {
            Self::Managed(rules::bytes(emitter)?, rules::bytes(pool)?)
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
            let c = row.creation(family, true)?;
            ensure!(
                row.text("chain")? == self.chain
                    && row.text("protocol")? == family.protocol()
                    && row.text("project")? == family.project()
                    && row.text("version")? == family.version()
                    && row.text("factory")? == c.factory
                    && c.pos.index >= 0
                    && c.pos.block <= head
                    && plan
                        .factories
                        .get(&c.factory)
                        .is_some_and(|&from| from <= c.pos.block),
                "invalid persisted pool provenance"
            );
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
        let mut out = Projection::new();
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let block = row.long("block_num")?;
            if plan.factories.get(emitter).is_none_or(|&from| block < from) {
                stats.unapproved += 1;
                continue;
            }
            let c = row.creation(f, false)?;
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
            let (fee, spacing) = if matches!(f, Family::V3 | Family::V4) {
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
                    &c.token0,
                    &c.token1,
                    &fee,
                    &spacing,
                    &c.hooks,
                ],
            );
        }
        out.finish(batch, schema)
    }

    pub(super) fn trades(
        &self,
        batch: &RecordBatch,
        f: Family,
        stats: &mut Counts,
        seen: &mut HashSet<(i64, i64)>,
        schema: SchemaRef,
    ) -> Result<RecordBatch> {
        let mut out = Projection::new();
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let pool = if f == Family::V4 {
                row.text("id")?
            } else {
                emitter
            };
            let key = Key::of(f, emitter, pool)?;
            let Some(entry) = self.pools.get(&key) else {
                stats.unmatched += 1;
                continue;
            };
            let at = (row.long("block_num")?, row.long("block_index")?);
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
            let Some((zero_in, input, output)) = rules::normalize(f, &row.amounts(f)?)? else {
                stats.ambiguous += 1;
                continue;
            };
            ensure!(seen.insert(at), "duplicate swap log at {at:?}");
            let sender = row.text("sender")?;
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
                ],
            );
            stats.accepted += 1;
        }
        out.finish(batch, schema)
    }
}
