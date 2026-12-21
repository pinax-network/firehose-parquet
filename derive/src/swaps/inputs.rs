//! A pinned Protocols event table is a sibling of the swap output.
//! Its progress covers days without events, its active files identify the
//! rows to read, and the raw lake supplies the boundaries of closed days.

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use deltalake_core::arrow::array::{Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use deltalake_core::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use fireparq_maintenance::compact::StoreReader;
use futures::TryStreamExt;
use object_store::path::Path;
use sha2::{Digest, Sha256};

use super::{Deployment, Family, Role};
use crate::source::{date32, DateRange, Pinned};
use crate::table::{FileIndex, FileKind, SourceIdentity, Table, TableFile, TIER_PROPERTY};
use crate::tables::protocols::{
    aerodrome, algebra, balancer, bancor, cow, curve, dodo, erc4626_hook, eulerswap, fluid,
    maverick_v2, metric, pancakeswap_v3, propamm, traderjoe, uniswap_v1, uniswap_v2, uniswap_v3,
    uniswap_v4, velodrome_slipstream, woofi,
};
use crate::{tables, Config};

impl Deployment {
    pub(super) fn sources(&self) -> impl Iterator<Item = &'static str> {
        self.source().into_iter().chain(
            (self.protocol == Family::BalancerV2).then_some(balancer::V2_TOKENS_REGISTERED.table),
        )
    }

    pub(super) fn source(&self) -> Option<&'static str> {
        match self.role {
            Some(Role::Vault) => Some(balancer::POOL_REGISTERED.table),
            Some(Role::Factory) => Some(bancor::NEW_CONVERTER.table),
            Some(Role::LegacyFactory) => Some(bancor::LEGACY_NEW_CONVERTER.table),
            Some(Role::Dpp) => Some(dodo::NEW_DPP.table),
            Some(Role::Dvm) => Some(dodo::NEW_DVM.table),
            Some(Role::Dsp) => Some(dodo::NEW_DSP.table),
            Some(Role::Tricrypto) => Some(curve::TRICRYPTO_POOL_DEPLOYED.table),
            Some(Role::Twocrypto) => Some(curve::TWOCRYPTO_POOL_DEPLOYED.table),
            None if self.protocol == Family::BalancerV1 => Some(balancer::V1_LOG_NEW_POOL.table),
            None if self.protocol == Family::BalancerV2 => Some(balancer::V2_POOL_REGISTERED.table),
            None => self.protocol.creation(),
        }
    }
}

impl Family {
    pub(super) fn hook_event(self) -> Option<&'static str> {
        match self {
            Self::Eulerswap => Some(eulerswap::SWAP.table),
            Self::Erc4626Hook => Some(erc4626_hook::HOOK_SWAP.table),
            _ => None,
        }
    }
    pub(super) fn creation(self) -> Option<&'static str> {
        Some(match self {
            Self::V1 => uniswap_v1::NEW_EXCHANGE.table,
            Self::V2 | Self::DyorV2 | Self::RingV2 | Self::Dyorpump => {
                uniswap_v2::PAIR_CREATED.table
            }
            Self::V3 | Self::KyberElastic | Self::PancakeswapV3 => uniswap_v3::POOL_CREATED.table,
            Self::VelodromeSlipstream | Self::AerodromeSlipstream | Self::AeroSlipstream => {
                velodrome_slipstream::POOL_CREATED.table
            }
            Self::V4 | Self::Eulerswap | Self::Erc4626Hook => uniswap_v4::INITIALIZE.table,
            Self::Aerodrome | Self::Velodrome => aerodrome::POOL_CREATED.table,
            Self::Traderjoe => traderjoe::LB_PAIR_CREATED.table,
            Self::Algebra => algebra::POOL.table,
            Self::SupernovaAlgebra => algebra::CUSTOM_POOL.table,
            Self::Metric => metric::POOL_CREATED.table,
            Self::Fluid => fluid::DEX_T1_DEPLOYED.table,
            Self::MaverickV2 => maverick_v2::POOL_CREATED.table,
            Self::DodoV2 | Self::BalancerV1 | Self::BalancerV2 | Self::CurveCryptoNg => {
                return None
            }
            Self::Balancer
            | Self::Bancor
            | Self::Cow
            | Self::Goliath
            | Self::Dodo
            | Self::Woofi
            | Self::Curvefi => return None,
        })
    }
    pub(super) fn trades(self) -> &'static [&'static str] {
        match self {
            Self::V1 => &[
                uniswap_v1::TOKEN_PURCHASE.table,
                uniswap_v1::ETH_PURCHASE.table,
            ],
            Self::V2 | Self::DyorV2 | Self::RingV2 | Self::Dyorpump => &[uniswap_v2::SWAP.table],
            Self::V3
            | Self::KyberElastic
            | Self::VelodromeSlipstream
            | Self::AerodromeSlipstream
            | Self::SupernovaAlgebra
            | Self::AeroSlipstream => &[uniswap_v3::SWAP.table],
            Self::Algebra => &[algebra::SWAP.table],
            Self::Metric => &[metric::SWAP.table],
            Self::CurveCryptoNg => &[curve::CRYPTOSWAP_NG_TOKEN_EXCHANGE.table],
            Self::BalancerV1 => &[balancer::V1_LOG_SWAP.table],
            Self::BalancerV2 => &[balancer::V2_SWAP.table],
            Self::DodoV2 => &[dodo::DODO_SWAP.table],
            Self::Fluid => &[fluid::SWAP.table],
            Self::MaverickV2 => &[maverick_v2::POOL_SWAP.table],
            Self::V4 | Self::Eulerswap | Self::Erc4626Hook => &[uniswap_v4::SWAP.table],
            Self::Aerodrome | Self::Velodrome => &[aerodrome::SWAP.table],
            Self::Traderjoe => &[traderjoe::SWAP.table],
            Self::Balancer => &[balancer::SWAP.table],
            Self::Bancor => &[bancor::CONVERSION.table],
            Self::Cow => &[cow::TRADE.table],
            Self::Goliath => &[propamm::SWAPPED.table],
            Self::Curvefi => &[
                curve::POOL_TOKEN_EXCHANGE.table,
                curve::CRYPTOSWAP_TOKEN_EXCHANGE.table,
            ],
            Self::Dodo => &[dodo::ORDER_HISTORY.table],
            Self::Woofi => &[woofi::WOO_SWAP.table],
            Self::PancakeswapV3 => &[pancakeswap_v3::SWAP.table],
        }
    }
}

pub(super) struct Input {
    table: Table,
    files: FileIndex,
    first: NaiveDate,
    last: NaiveDate,
    identity: Sha256,
}

/// Check the whole window against a single Delta snapshot before reading
/// any Parquet. A creation table must reach back to the first deployment.
pub(super) async fn open(
    config: &Config,
    pinned: &Pinned,
    name: &'static str,
    from: i64,
    date: NaiveDate,
) -> Result<Input> {
    let spec = tables::find(name).context("unknown Protocols event table")?;
    let dates = &pinned.dates;
    let start = dates
        .of_block(from)
        .with_context(|| format!("{name}: block {from} outside the lake"))?;
    let end = dates.get(date).context("swap date outside the lake")?;
    ensure!(
        dates.is_closed(date) && start.date <= date,
        "{name}: invalid or open range through {date}"
    );

    let input = config
        .output_root()
        .open(spec)
        .await?
        .with_context(|| format!("missing Protocols input {name}"))?;
    let meta = input.delta().snapshot()?.metadata();
    ensure!(
        meta.configuration().get(TIER_PROPERTY).map(String::as_str) == Some(spec.tier.label())
            && input.source()? == SourceIdentity::of(pinned),
        "{name}: input belongs to a different tier or lake"
    );
    let progress = input
        .progress()
        .await?
        .with_context(|| format!("{name}: missing input progress"))?;
    ensure!(
        progress.version == spec.decoder_version,
        "{name}: input decoder version mismatch"
    );
    // The low date can still be waiting for a refill. The head may have
    // advanced beyond the raw pin, but both must have crossed midnight.
    ensure!(
        dates
            .get(progress.low)
            .is_some_and(|low| low.first == progress.first)
            && progress.first <= from
            && progress.head > end.last,
        "{name}: incomplete input coverage from block {from} through {date} ({progress})"
    );

    let mut identity = Sha256::new();
    identity.update(serde_json::to_vec(&(
        name,
        meta.id(),
        spec.decoder_version,
        &pinned.chain,
        &pinned.block_type,
        &pinned.table_id,
        from,
    ))?);
    let files = input.files()?;
    for day in files.dates().filter(|d| (start.date..=date).contains(d)) {
        let range = dates
            .get(day)
            .with_context(|| format!("{name}: files on {day} without lake blocks"))?;
        let mut last_block = None;
        for file in files.of(day) {
            ensure!(
                file.kind == Some(FileKind::Whole),
                "{name}: unsealed input on {day}"
            );
            ensure!(
                file.decoder_version == Some(spec.decoder_version),
                "{name}: file decoder version mismatch on {day}"
            );
            let (lo, hi) = file
                .blocks()
                .context("missing Protocols file block bounds")?;
            ensure!(
                range.first <= lo
                    && lo <= hi
                    && hi <= range.last
                    && last_block.is_none_or(|b| b < lo),
                "{name}: overlapping or out-of-range file on {day}"
            );
            last_block = Some(hi);
            ensure!(
                file.size > 0 && file.records.is_some_and(|n| n > 0),
                "{name}: missing file statistics on {day}"
            );
        }
    }
    Ok(Input {
        table: input,
        files,
        first: start.date,
        last: date,
        identity,
    })
}

impl Input {
    pub(super) fn name(&self) -> &str {
        self.table.name()
    }
    pub(super) fn version(&self) -> u64 {
        self.table.version()
    }

    /// File paths are unique per write. Replacing an input date changes
    /// its digest even if all rewritten files have the same sizes. Ignore
    /// new heads, backfills outside the window and VACUUM-only commits.
    pub(super) fn digest(&self, through: NaiveDate) -> String {
        let window = self.first..=through.min(self.last);
        let mut digest = self.identity.clone();
        digest.update(date32(through).to_le_bytes());
        for day in self.files.dates().filter(|d| window.contains(d)) {
            for file in self.files.of(day) {
                digest.update(date32(day).to_le_bytes());
                digest.update(file.size.to_le_bytes());
                digest.update((file.path.len() as u64).to_le_bytes());
                digest.update(file.path.as_bytes());
            }
        }
        hex::encode(digest.finalize())
    }

    pub(super) fn days(&self, since: NaiveDate) -> impl Iterator<Item = NaiveDate> + '_ {
        let window = self.first.max(since)..=self.last;
        self.files.dates().filter(move |d| window.contains(d))
    }

    pub(super) async fn scan_day(
        &self,
        pinned: &Pinned,
        day: NaiveDate,
        mut push: impl AsyncFnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            self.table.source()? == SourceIdentity::of(pinned),
            "input belongs to a different lake"
        );
        if day < self.first || day > self.last {
            return Ok(());
        }
        let range = pinned
            .dates
            .get(day)
            .context("event date outside the lake")?;
        for file in self.files.of(day) {
            scan_file(&self.table, file, range, &mut push)
                .await
                .with_context(|| format!("reading {}/{}", self.table.name(), file.path))?;
        }
        Ok(())
    }
}

/// Protocols writers split files only between blocks. Validate each
/// file's exact bounds, row count, UTC date and strict log order.
async fn scan_file(
    input: &Table,
    file: &TableFile,
    range: &DateRange,
    push: &mut impl AsyncFnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    let reader = StoreReader::new(input.data_store(), Path::parse(&file.path)?, file.size);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    ensure!(
        builder.schema().fields() == input.spec().file_schema().fields(),
        "unexpected event file schema"
    );
    let mut batches = builder.with_batch_size(8192).build()?;
    let mut count = 0u64;
    let mut first = None;
    let mut previous = None;
    let day = i64::from(range.date32());
    while let Some(batch) = batches.try_next().await? {
        ensure!(
            batch.columns().iter().all(|c| c.null_count() == 0),
            "null event field"
        );
        let long = |name| {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                .with_context(|| format!("missing event column {name}"))
        };
        let blocks = long("block_num")?;
        let indices = long("block_index")?;
        let times = batch
            .column_by_name("timestamp")
            .and_then(|a| a.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .context("missing event timestamp")?;
        for i in 0..batch.num_rows() {
            let key = (blocks.value(i), indices.value(i));
            ensure!(
                times.value(i).div_euclid(86_400_000_000) == day
                    && (range.first..=range.last).contains(&key.0),
                "event outside its pinned date"
            );
            ensure!(
                key.1 >= 0 && previous.is_none_or(|p| p < key),
                "invalid or duplicate log position"
            );
            first.get_or_insert(key.0);
            previous = Some(key);
        }
        count += batch.num_rows() as u64;
        push(batch).await?;
    }
    ensure!(
        file.records == Some(count)
            && file.first_block == first
            && file.last_block == previous.map(|p| p.0),
        "event rows differ from Delta file statistics"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
