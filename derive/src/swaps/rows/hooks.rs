//! A manager execution requires the corresponding hook leg. A reviewed
//! direct Euler execution instead uses the pool log as its execution key.
use super::*;

impl Plan {
    fn direct_euler(&self, emitter: &str, block: i64) -> Option<(&str, &str)> {
        self.factories.values().find_map(|manager| {
            manager
                .hooks
                .iter()
                .find(|h| h.direct && h.address == emitter && block >= h.from_block)
                .map(|hook| (manager.address.as_str(), hook.pool_id.as_str()))
        })
    }

    /// Each V4 initialization belongs to exactly one family. The manager and
    /// pool ID are scoped together, and validate_creation recomputes the ID.
    pub(super) fn owns_pool(&self, creation: &Creation) -> Result<bool> {
        if !self.family.managed() {
            return Ok(true);
        }
        let manager = self
            .factories
            .get(&creation.factory)
            .context("unknown manager")?;
        let rule = manager.hooks.iter().find(|h| h.pool_id == creation.pool);
        if let Some(hook) = rule {
            ensure!(
                creation.hooks == hook.address && creation.pos.block >= hook.from_block,
                "hook address or activation contradicts V4 initialization"
            );
            return Ok(self.family == hook.protocol);
        }
        Ok(self.family == Family::V4)
    }

    // Filter before allocating a Creation or looking up an unrelated manager
    // swap. The V4 plan also validates the activation against early history.
    pub(super) fn handles(&self, manager: &str, pool: &str) -> bool {
        let rule = self
            .factories
            .get(manager)
            .and_then(|d| d.hooks.iter().find(|h| h.pool_id == pool));
        self.family == rule.map_or(Family::V4, |h| h.protocol)
    }
}

struct Leg {
    emitter: String,
    block_hash: String,
    tx_hash: String,
    sender: String,
    // Euler names the manager as recipient. ERC-4626 names the pool ID.
    target: String,
    amounts: Amounts,
}

#[derive(Default)]
pub(super) struct Legs {
    by_anchor: HashMap<(i64, i64), Leg>,
    direct: Vec<RecordBatch>,
    ambiguous: HashSet<(i64, i64)>,
}

impl Registry {
    pub(in crate::swaps) fn take_direct(&mut self) -> Vec<RecordBatch> {
        std::mem::take(&mut self.hook_legs.direct)
    }

    pub(in crate::swaps) fn index_hook_legs(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
    ) -> Result<()> {
        let family = plan.family;
        let table = family.hook_event().context("expected a hook input")?;
        let mut direct = Vec::new();
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let block = row.long("block_num")?;
            if !plan
                .factories
                .values()
                .flat_map(|m| &m.hooks)
                .any(|h| h.protocol == family && h.address == emitter && block >= h.from_block)
            {
                continue;
            }
            let leg = Leg {
                emitter: emitter.to_owned(),
                tx_hash: row.text("tx_hash")?.to_owned(),
                block_hash: row.text("block_id")?.to_owned(),
                sender: row.text("sender")?.to_owned(),
                target: row
                    .text(if family == Family::Eulerswap {
                        "to"
                    } else {
                        "pool_id"
                    })?
                    .to_owned(),
                amounts: row.amounts(family, table)?,
            };
            if family == Family::Eulerswap
                && plan.direct_euler(emitter, block).is_some()
                && !plan.factories.contains_key(&leg.target)
                && rules::bytes::<20>(&leg.target)? != [0; 20]
            {
                direct.push(i as u32);
            }
            let anchor = row
                .long("block_index")?
                .checked_add(1)
                .context("hook log index overflow")?;
            ensure!(
                self.hook_legs
                    .by_anchor
                    .insert((block, anchor), leg)
                    .is_none(),
                "duplicate hook log"
            );
        }
        if !direct.is_empty() {
            let indices = UInt32Array::from(direct);
            let columns = batch
                .columns()
                .iter()
                .map(|a| take(a.as_ref(), &indices, None))
                .collect::<Result<Vec<_>, _>>()?;
            self.hook_legs
                .direct
                .push(RecordBatch::try_new(batch.schema(), columns)?);
        }
        Ok(())
    }
}

impl Legs {
    pub(super) fn direct_key<'a>(
        &self,
        plan: &'a Plan,
        emitter: &str,
        at: (i64, i64),
    ) -> Option<(&'a str, &'a str)> {
        if self.ambiguous.contains(&at) {
            return None;
        }
        plan.direct_euler(emitter, at.0)
    }

    pub(super) fn match_anchor(
        &mut self,
        row: &Row<'_>,
        plan: &Plan,
        manager: &str,
        pool: &str,
        at: (i64, i64),
    ) -> Result<Option<(bool, String, String)>> {
        let Some(leg) = self.by_anchor.get(&at) else {
            return Ok(None);
        };
        let target = if plan.family == Family::Eulerswap {
            manager
        } else {
            pool
        };
        if row.text("amount0")? != "0"
            || row.text("amount1")? != "0"
            || leg.block_hash != row.text("block_id")?
            || leg.tx_hash != row.text("tx_hash")?
            || !plan.factories.get(manager).is_some_and(|m| {
                m.hooks.iter().any(|h| {
                    h.protocol == plan.family
                        && h.pool_id == pool
                        && h.address == leg.emitter
                        && at.0 >= h.from_block
                })
            })
        {
            return Ok(None);
        }
        // A non-manager recipient followed immediately by the same pool's
        // zero-delta anchor is ambiguous. Suppress both possible identities.
        if leg.target != target {
            if plan.family == Family::Eulerswap {
                self.ambiguous.insert((at.0, at.1 - 1));
            }
            return Ok(None);
        }
        if leg.sender != row.text("sender")? {
            return Ok(None);
        }
        rules::normalize(plan.family, &leg.amounts)
    }
}
