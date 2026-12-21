//! Multi-asset pools. A trusted registration can authorize trades. A first
//! observed trade documents a directly approved pool and grants no authority.
use super::*;
use crate::swaps::delta;
use crate::tables::protocols::{balancer, dodo};
use deltalake_core::arrow::{
    array::{Array, ListArray, StructArray},
    compute::concat_batches,
};

type At = (i64, i64);

pub(super) struct Entry {
    at: At,
    hash: [u8; 32],
    pub(super) factory: String,
    pub(super) assets: Vec<String>,
    owner: String,
    creator: String,
    fee: String,
}

struct Candidate {
    at: At,
    batch: RecordBatch,
    duplicates: u64,
}

#[derive(Default)]
pub(super) struct Pools {
    entries: HashMap<Key, Entry>,
    // In the Vault, a pool address can have multiple IDs. The ID includes
    // the address, specialization and nonce. Pin both registration events
    // to the same transaction before accepting the initial token set.
    vault: HashMap<Key, (At, String, String)>,
    // Curve and Bancor each read two signatures. Compare positions across
    // those scans before publishing. Copy just one projected row per new
    // key so no full event batch stays alive for a single candidate.
    pending: HashMap<Key, Candidate>,
}

fn asset_source(assets: &[String]) -> &'static str {
    if assets.is_empty() {
        "unknown"
    } else {
        "manifest"
    }
}

fn member<'a>(fields: &'a StructArray, name: &str) -> Result<&'a StringArray> {
    let column = fields
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .with_context(|| format!("missing {name}"))?;
    ensure!(column.null_count() == 0, "null {name}");
    Ok(column)
}

impl Row<'_> {
    fn token_config(&self) -> Result<Vec<String>> {
        let list = self.column::<ListArray>("token_config")?.value(self.1);
        let configs = list
            .as_any()
            .downcast_ref::<StructArray>()
            .context("invalid token config")?;
        ensure!(configs.null_count() == 0, "null token config");
        let tokens = member(configs, "token")?;
        Ok((0..tokens.len())
            .map(|i| tokens.value(i).to_owned())
            .collect())
    }

    fn at(&self) -> Result<At> {
        Ok((self.long("block_num")?, self.long("block_index")?))
    }
}

fn valid_identity(family: Family, pool: &str) -> Result<bool> {
    if family == Family::BalancerV2 {
        let id = rules::bytes::<32>(pool)?;
        Ok(id[..20] != [0; 20] && id[20] == 0 && id[21] <= 2)
    } else {
        Ok(rules::bytes::<20>(pool)? != [0; 20])
    }
}

/// Recheck the same constraints on persisted rows and on new logs. An
/// Ethereum Vault TWO_TOKEN pool cannot have an arbitrary third member.
fn valid_members(family: Family, pool: &str, assets: &[String]) -> Result<()> {
    rules::validate_assets(assets)?;
    ensure!(
        assets
            .iter()
            .all(|asset| asset != "0x0000000000000000000000000000000000000000"),
        "zero pool asset"
    );
    match family {
        Family::CurveCryptoNg => ensure!(matches!(assets.len(), 2 | 3), "wrong Curve asset count"),
        Family::DodoV2 => ensure!(assets.len() == 2, "wrong DODO asset count"),
        Family::BalancerV2 if rules::bytes::<32>(pool)?[21] == 2 => {
            ensure!(assets.len() == 2, "wrong two-token Vault count")
        }
        _ => (),
    }
    Ok(())
}

impl Pools {
    pub(super) fn restore(
        &mut self,
        row: &Row<'_>,
        plan: &Plan,
        addresses: &mut HashSet<Address>,
    ) -> Result<()> {
        let emitter = row.text("contract_address")?;
        let pool = row.text("pool")?;
        let factory = row.text("factory")?;
        let assets = row.assets()?;
        let source = row.text("asset_source")?;
        ensure!(
            valid_identity(plan.family, pool)? && rules::bytes::<20>(factory)? != [0; 20],
            "zero pool or factory"
        );
        if plan.creations.is_empty() {
            let deployment = plan.factories.get(emitter).context("unapproved emitter")?;
            ensure!(
                factory == emitter
                    && (plan.family == Family::Balancer || pool == emitter)
                    && assets == deployment.assets.as_deref().unwrap_or_default()
                    && source == asset_source(&assets),
                "invalid observed pool"
            );
        } else if matches!(
            plan.family,
            Family::CurveCryptoNg | Family::DodoV2 | Family::BalancerV2
        ) {
            ensure!(
                factory == emitter && source == plan.evidence(),
                "invalid pool source"
            );
            valid_members(plan.family, pool, &assets)?;
            if plan.family != Family::BalancerV2 {
                rules::validate_address(row.text("pool_creator")?)?;
            }
        } else if plan.family == Family::BalancerV1 {
            ensure!(
                factory == emitter && assets.is_empty() && source == "unknown",
                "invalid Balancer V1 registration"
            );
            rules::validate_address(row.text("pool_creator")?)?;
        } else if plan.family == Family::Balancer {
            ensure!(source == "registration", "invalid vault asset source");
            rules::validate_assets(&assets)?;
            rules::validate_address(row.text("pool_creator")?)?;
        } else {
            ensure!(
                factory == emitter && source == "unknown" && assets.is_empty(),
                "invalid converter"
            );
            rules::validate_address(row.text("owner")?)?;
        }
        let key = Key::of(plan.family, emitter, pool)?;
        if let Key::Contract(address) = key {
            ensure!(
                addresses.insert(address),
                "pool contract claimed by multiple protocols"
            );
        }
        let entry = Entry {
            at: row.at()?,
            hash: rules::bytes(row.text("block_id")?)?,
            factory: factory.into(),
            owner: row.text("owner")?.into(),
            creator: row.text("pool_creator")?.into(),
            fee: row.text("fee")?.into(),
            assets,
        };
        ensure!(
            self.entries.insert(key, entry).is_none(),
            "duplicate persisted pool key"
        );
        Ok(())
    }

    pub(super) fn registered(
        &self,
        key: &Key,
        at: At,
        row: &Row<'_>,
        stats: &mut Counts,
    ) -> Result<Option<&Entry>> {
        let Some(entry) = self.entries.get(key) else {
            stats.unmatched += 1;
            return Ok(None);
        };
        if at.0 == entry.at.0 {
            ensure!(
                entry.hash == rules::bytes(row.text("block_id")?)?,
                "inconsistent block hashes"
            );
        }
        if at <= entry.at {
            stats.before_creation += 1;
            return Ok(None);
        }
        Ok(Some(entry))
    }
}

impl Registry {
    pub(in crate::swaps) fn register(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
        table: &str,
        stats: &mut Counts,
        schema: SchemaRef,
    ) -> Result<()> {
        let f = plan.family;
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let at = row.at()?;
            let emitter = row.text("contract_address")?;
            if !plan
                .factories
                .get(emitter)
                .is_some_and(|d| d.from_block <= at.0 && d.sources().any(|name| name == table))
            {
                stats.unapproved += 1;
                continue;
            }
            if table == balancer::V2_POOL_REGISTERED.table {
                let pool = row.text("pool_id")?;
                let id = rules::bytes::<32>(pool)?;
                if !valid_identity(f, pool)?
                    || id[..20] != rules::bytes::<20>(row.text("pool_address")?)?
                    || i64::from(id[21]) != row.long("specialization")?
                {
                    stats.invalid_creation += 1;
                    continue;
                }
                let key = Key::of(f, emitter, pool)?;
                if self.other.entries.contains_key(&key) || self.other.vault.contains_key(&key) {
                    stats.conflict += 1;
                    continue;
                }
                self.other.vault.insert(
                    key,
                    (
                        at,
                        row.text("block_id")?.into(),
                        row.text("tx_hash")?.into(),
                    ),
                );
                continue;
            }
            let (pool, factory, assets, source, fee, creator, owner) = match f {
                Family::BalancerV2 => {
                    let pool = row.text("pool_id")?;
                    let key = Key::of(f, emitter, pool)?;
                    let Some((registered, block, tx)) = self.other.vault.get(&key) else {
                        stats.unmatched += 1;
                        continue;
                    };
                    let assets = row.address_list("tokens")?;
                    if registered.0 != at.0
                        || registered.1 >= at.1
                        || block != row.text("block_id")?
                        || tx != row.text("tx_hash")?
                        || assets.len() != row.address_list("asset_managers")?.len()
                        || valid_members(f, pool, &assets).is_err()
                    {
                        stats.invalid_creation += 1;
                        continue;
                    }
                    self.other.vault.remove(&key);
                    (pool, emitter, assets, "registration", "", "", "")
                }
                Family::BalancerV1 => (
                    row.text("pool")?,
                    emitter,
                    vec![],
                    "unknown",
                    "",
                    row.text("caller")?,
                    "",
                ),
                Family::CurveCryptoNg => (
                    row.text("pool")?,
                    emitter,
                    row.address_list("coins")?,
                    "creation",
                    "",
                    row.text("deployer")?,
                    "",
                ),
                Family::DodoV2 => {
                    let field = if table == dodo::NEW_DPP.table {
                        "dpp"
                    } else if table == dodo::NEW_DSP.table {
                        "dsp"
                    } else {
                        "dvm"
                    };
                    (
                        row.text(field)?,
                        emitter,
                        vec![
                            row.text("base_token")?.into(),
                            row.text("quote_token")?.into(),
                        ],
                        // NewDPP, NewDVM and NewDSP can also register an
                        // existing pool. The log does not prove its age.
                        "registration",
                        "",
                        row.text("creator")?,
                        "",
                    )
                }
                Family::Balancer => {
                    let assets = row.token_config()?;
                    if rules::validate_assets(&assets).is_err() {
                        stats.invalid_creation += 1;
                        continue;
                    }
                    let roles = row.column::<StructArray>("role_accounts")?;
                    let creator = member(roles, "pool_creator")?.value(i);
                    (
                        row.text("pool")?,
                        row.text("factory")?,
                        assets,
                        "registration",
                        row.text("swap_fee_percentage")?,
                        creator,
                        "",
                    )
                }
                Family::Bancor => (
                    row.text("converter")?,
                    emitter,
                    vec![],
                    "unknown",
                    "",
                    "",
                    row.text("owner")?,
                ),
                _ => anyhow::bail!("unexpected registration family"),
            };
            if !valid_identity(f, pool)?
                || rules::bytes::<20>(factory)? == [0; 20]
                || (matches!(f, Family::CurveCryptoNg | Family::DodoV2)
                    && valid_members(f, pool, &assets).is_err())
            {
                stats.invalid_creation += 1;
                continue;
            }
            let key = Key::of(f, emitter, pool)?;
            if let Some(entry) = self.other.entries.get(&key) {
                ensure!(entry.at < at, "registration precedes a persisted pool");
                if entry.factory == factory
                    && entry.assets == assets
                    && entry.owner == owner
                    && entry.creator == creator
                    && entry.fee == fee
                {
                    stats.duplicate_creation += 1;
                } else {
                    stats.conflict += 1;
                }
                continue;
            }
            if let Some(old) = self.other.pending.get_mut(&key) {
                ensure!(old.at != at, "duplicate registration position");
                let prior = Row(&old.batch, 0);
                if old.at < at {
                    if prior.text("factory")? == factory
                        && prior.assets()? == assets
                        && prior.text("owner")? == owner
                        && prior.text("pool_creator")? == creator
                        && prior.text("fee")? == fee
                    {
                        old.duplicates += 1;
                    } else {
                        stats.conflict += 1;
                    }
                    continue;
                }
                // A second registration signature can yield an earlier log.
                // Each factory has exactly one role, so all matching claims
                // from the losing factory now conflict with the winner.
                ensure!(prior.text("factory")? != factory, "unordered registrations");
                stats.conflict += 1 + old.duplicates;
            }
            let mut out = PoolProjection::new(1);
            out.push(
                i,
                [
                    &self.chain,
                    f.protocol(),
                    f.project(),
                    f.version(),
                    factory,
                    pool,
                    fee,
                    "",
                    "",
                    plan.evidence(),
                    source,
                    creator,
                    owner,
                ],
                &assets,
            );
            self.other.pending.insert(
                key,
                Candidate {
                    at,
                    batch: out.finish(batch, schema.clone(), plan)?,
                    duplicates: 0,
                },
            );
        }
        Ok(())
    }

    /// Only normalized, accepted trades reach this step. A later pair of
    /// tokens can never overwrite or expand the reviewed list.
    pub(in crate::swaps) fn observe(
        &mut self,
        batch: &RecordBatch,
        plan: &Plan,
        schema: SchemaRef,
    ) -> Result<()> {
        let f = plan.family;
        for i in 0..batch.num_rows() {
            let row = Row(batch, i);
            let emitter = row.text("contract_address")?;
            let pool = row.text("pool")?;
            let key = Key::of(f, emitter, pool)?;
            let at = row.at()?;
            if self.other.entries.contains_key(&key)
                || self.other.pending.get(&key).is_some_and(|old| old.at <= at)
            {
                continue;
            }
            let assets = plan.factories[emitter]
                .assets
                .as_deref()
                .unwrap_or_default();
            let mut out = PoolProjection::new(1);
            out.push(
                i,
                [
                    &self.chain,
                    f.protocol(),
                    f.project(),
                    row.text("version")?,
                    emitter,
                    pool,
                    "",
                    "",
                    "",
                    plan.evidence(),
                    asset_source(assets),
                    "",
                    "",
                ],
                assets,
            );
            self.other.pending.insert(
                key,
                Candidate {
                    at,
                    batch: out.finish(batch, schema.clone(), plan)?,
                    duplicates: 0,
                },
            );
        }
        Ok(())
    }

    pub(in crate::swaps) async fn flush(
        &mut self,
        output: &mut delta::Output,
        plan: &Plan,
        addresses: &mut HashSet<Address>,
        day: NaiveDate,
        head: i64,
        stats: &mut Counts,
    ) -> Result<()> {
        // Both Vault logs must occur in one transaction. No unpaired
        // registration can cross a UTC date or survive a restart.
        stats.invalid_creation += self.other.vault.len() as u64;
        self.other.vault.clear();
        let mut rows: Vec<_> = self
            .other
            .pending
            .drain()
            .map(|(_, candidate)| {
                stats.duplicate_creation += candidate.duplicates;
                (candidate.at, candidate.batch)
            })
            .collect();
        rows.sort_unstable_by_key(|(at, _)| *at);
        for chunk in rows.chunks(8192) {
            let batch = concat_batches(&output.schema, chunk.iter().map(|(_, b)| b))?;
            self.restore(&batch, plan, head, addresses)?;
            stats.new_pools += batch.num_rows() as u64;
            output.write(day, batch).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::testing::address;

    #[test]
    fn vault_identity_and_membership_are_strict() {
        let id = "0x3de27efa2f1aa663ae5d458857e731c129069f29000200000000000000000588";
        let f = Family::BalancerV2;
        assert!(valid_identity(f, id).unwrap());
        assert!(!valid_identity(f, &id.replace("290002", "290003")).unwrap());
        assert!(valid_identity(f, &address(1)).is_err());
        valid_members(f, id, &[address(1), address(2)]).unwrap();
        for bad in [
            vec![address(1), address(2), address(3)],
            vec![address(1), address(1)],
            vec![address(0), address(1)],
        ] {
            assert!(valid_members(f, id, &bad).is_err());
        }
    }
}
