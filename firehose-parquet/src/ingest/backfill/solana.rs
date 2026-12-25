//! Sparse, finalized Solana ranges. Probe each cut before installing a plan.
//! The first timed block beyond a cut names the previous produced slot, so
//! the earlier lane can finish exactly there even after a run of skips.
use super::*;
use crate::cli::{validate_solana_ranges, SolanaRange};
use crate::grpc::{is_shutdown_error, CancellationToken, FirehoseClient};
use crate::ingest::state::{AnchorProvenance, BlockFamily, Digest};
use crate::traits::BlockIdentity;
use prost::Message;

pub(super) const VERSION: u32 = 2;
const MAX_SOLANA_LANES: u64 = 4096;

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SolanaPlan {
    // The frozen checkpoint stays in place while lanes own their journals.
    pub base: Option<Frozen>,
    pub lanes: Vec<Boundary>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Frozen {
    id: Digest,
    pub slot: u64,
    pub ordinal: u64,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Boundary {
    pub require_time: bool,
    pub first: u64,
    pub first_id: String,
    pub parent_slot: u64,
    pub parent_id: String,
    pub stop: u64,
    pub last_id: String,
}

impl SolanaPlan {
    pub fn validate(&self, plan: &BackfillPlan) -> Result<()> {
        validate_profile(&plan.descriptor)?;
        ensure!(
            plan.format_version == VERSION
                && plan.stop <= i64::MAX as u64
                && !self.lanes.is_empty()
                && self.lanes.len() as u64 <= MAX_SOLANA_LANES,
            "invalid sparse lane plan"
        );
        if let Some(base) = &self.base {
            ensure!(
                base.slot >= plan.descriptor.origin_start
                    && base.slot < plan.stop
                    && base.ordinal > 0,
                "invalid Solana resume checkpoint"
            );
        }
        let mut start = plan.start();
        let mut previous = None;
        for lane in &self.lanes {
            ensure!(
                lane.require_time == (start != plan.descriptor.origin_start)
                    && lane.first >= start
                    && lane.first < lane.stop
                    && (lane.parent_slot < lane.first
                        || (lane.parent_slot == 0 && lane.first == 0))
                    && (!lane.require_time || lane.parent_slot == start - 1)
                    && (lane.first != lane.stop - 1 || lane.first_id == lane.last_id)
                    && !lane.first_id.is_empty()
                    && !lane.last_id.is_empty(),
                "invalid produced Solana boundary"
            );
            if let Some(parent) = previous {
                ensure!(
                    parent == lane.parent_id.as_str(),
                    "Solana lane boundary hash mismatch"
                );
            }
            previous = Some(lane.last_id.as_str());
            start = lane.stop;
        }
        ensure!(
            self.base.is_some() || self.lanes[0].first == plan.descriptor.origin_start,
            "Solana origin must be a produced slot"
        );
        ensure!(
            start == plan.stop,
            "Solana boundaries do not end at the planned stop"
        );
        Ok(())
    }
}

fn validate_profile(d: &StreamDescriptor) -> Result<()> {
    ensure!(
        d.family == BlockFamily::Solana
            && d.chain == "solana-mainnet-beta"
            && d.routing_policy == RoutingPolicy::SolanaLastKnownV1
            && d.final_blocks_only
            && d.bytes_encoding == "base58"
            && !d.extended
            && !d.with_votes
            && d.include_failed_transactions
            && matches!(d.output, StorageIdentity::S3 { .. }),
        "slot lanes require finalized Solana mainnet Raw v1 on S3 with base58, \
         --without-votes and --include-failed-transactions"
    );
    Ok(())
}

// A missing boundary must fail before opening the plan. Never infer completion
// from a clean EOF, nor assume that a numeric target slot exists.
async fn probe(config: &Config, start: u64, stop: u64, timed: bool) -> Result<BlockIdentity> {
    let mut source = config.clone();
    source.start_block = Some(start);
    source.stop_block = Some(stop);
    let client = FirehoseClient::new(source)?;
    let cancel = CancellationToken::new();
    let mut found = None;
    let mut previous: Option<BlockIdentity> = None;
    let read = client.stream_blocks(None, &cancel, |payload, kind, _, id, step| {
        ensure!(
            kind.ends_with("/sf.solana.type.v1.Block") || kind == "sf.solana.type.v1.Block",
            "expected a Solana boundary payload"
        );
        let block = firehose_protos::solana::Block::decode(payload.as_slice())?;
        ensure!(
            block.slot == id.block_num
                && block.parent_slot == id.parent_num
                && block.blockhash == id.block_id
                && block.previous_blockhash == id.parent_id
                && block.block_time.map_or(0, |t| t.timestamp) == id.timestamp
                && crate::encode::decode_base58(&id.block_id).is_ok_and(|bytes| bytes.len() == 32),
            "Solana boundary metadata and payload must agree using base58"
        );
        ensure!(
            step == 3
                && (start..stop).contains(&id.block_num)
                && !id.block_id.is_empty()
                && (id.block_num == 0 || id.parent_num < id.block_num),
            "unexpected finalized Solana boundary near slot {start}"
        );
        if let Some(p) = previous.as_ref() {
            ensure!(
                id.parent_num == p.block_num && id.parent_id == p.block_id,
                "broken Solana boundary link"
            );
        } else {
            ensure!(
                id.parent_num < start || (start == 0 && id.block_num == 0),
                "unobserved Solana parent at boundary"
            );
        }
        if !timed || id.timestamp != 0 {
            found = Some(id);
            cancel.cancel();
        } else {
            previous = Some(id);
        }
        Ok(())
    });
    let exit = tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .context("Solana boundary probe timed out")?;
    if let Err(error) = exit {
        if !is_shutdown_error(&error) || found.is_none() {
            return Err(error);
        }
    }
    found.with_context(|| format!("missing produced Solana boundary near slot {start}"))
}

pub(super) async fn discover(
    config: &Config,
    descriptor: StreamDescriptor,
    stop: u64,
    width: u64,
    after: Option<u64>,
    authority: Option<&AuthorityState>,
) -> Result<BackfillPlan> {
    validate_profile(&descriptor)?;
    let base = match (after, authority) {
        (Some(slot), Some(state)) => {
            state.validate()?;
            let cp = &state.checkpoint;
            ensure!(
                state.descriptor == descriptor
                    && state.deferred.is_empty()
                    && cp
                        .event
                        .as_ref()
                        .is_some_and(|e| e.block_num == slot && e.fork_step == 3)
                    && cp
                        .completed_stop
                        .is_none_or(|s| s <= slot.saturating_add(1)),
                "Solana checkpoint or settings differ from the requested resume point"
            );
            Some(Frozen {
                id: cp.id.clone(),
                slot,
                ordinal: cp.ordinal,
            })
        }
        (None, None) => None,
        _ => bail!(
            "an existing root requires --solana-resume-after at the exact durable slot. \
             Omit it for a fresh root"
        ),
    };
    let start = base
        .as_ref()
        .map_or(descriptor.origin_start, |b| b.slot.saturating_add(1));
    ensure!(
        stop > start
            && stop <= i64::MAX as u64
            && width > 0
            && (stop - start).div_ceil(width) <= MAX_SOLANA_LANES,
        "invalid Solana slot range or more than {MAX_SOLANA_LANES} requested lanes"
    );
    let end = probe(config, stop - 1, stop, false).await?;
    ensure!(
        end.block_num == stop - 1,
        "Solana stop must follow a produced slot"
    );
    let mut first = probe(config, start, stop, false).await?;
    if let Some(previous) = authority.and_then(|s| s.checkpoint.event.as_ref()) {
        ensure!(
            first.parent_num == previous.block_num
                && first.parent_id == previous.block_id
                && first.timestamp != 0,
            "the next produced slot must extend the frozen head and carry a timestamp. \
             Check the parent and advance the ordinary writer to a suitable boundary"
        );
    } else {
        ensure!(
            first.block_num == start,
            "Solana origin must be a produced slot"
        );
    }
    let mut lanes = Vec::new();
    let mut target = start.saturating_add(width);
    while target < stop {
        if target > first.block_num {
            let next = probe(config, target, stop, true).await?;
            ensure!(
                next.parent_num >= first.block_num && !next.parent_id.is_empty(),
                "invalid Solana cut"
            );
            lanes.push(Boundary {
                require_time: base.is_some() || !lanes.is_empty(),
                first: first.block_num,
                first_id: first.block_id,
                parent_slot: first.parent_num,
                parent_id: first.parent_id,
                stop: next.parent_num + 1,
                last_id: next.parent_id.clone(),
            });
            first = next;
        }
        target = target.saturating_add(width);
    }
    ensure!(
        first.block_num != end.block_num || first.block_id == end.block_id,
        "inconsistent finalized boundary"
    );
    lanes.push(Boundary {
        require_time: base.is_some() || !lanes.is_empty(),
        first: first.block_num,
        first_id: first.block_id,
        parent_slot: first.parent_num,
        parent_id: first.parent_id,
        stop,
        last_id: end.block_id,
    });
    let plan = BackfillPlan {
        format_version: VERSION,
        descriptor,
        stop,
        lane_blocks: width,
        solana: Some(SolanaPlan { base, lanes }),
    };
    plan.validate()?;
    Ok(plan)
}

impl BackfillPlan {
    /// An existing checkpoint is not a seal when it is the pinned prefix.
    /// Any other state short of the requested stop is inconsistent.
    pub(crate) fn sealed(&self, authority: Option<&AuthorityState>) -> Result<bool> {
        let Some(sparse) = &self.solana else {
            return Ok(authority.is_some());
        };
        let Some(state) = authority else {
            ensure!(sparse.base.is_none(), "frozen Solana authority is missing");
            return Ok(false);
        };
        state.validate()?;
        if state
            .checkpoint
            .completed_stop
            .is_some_and(|s| s >= self.stop)
            && state
                .checkpoint
                .event
                .as_ref()
                .is_some_and(|e| e.block_num >= self.stop - 1)
        {
            // A sealed root may have been rebound to new storage.
            let expected = StreamDescriptor {
                output: state.descriptor.output.clone(),
                mirror: state.descriptor.mirror.clone(),
                ..self.descriptor.clone()
            };
            ensure!(
                state.descriptor == expected
                    && sparse.base.as_ref().is_none_or(
                        |b| b.id != state.checkpoint.id && b.ordinal < state.checkpoint.ordinal
                    ),
                "invalid sealed Solana authority"
            );
            return Ok(true);
        }
        ensure!(
            state.descriptor == self.descriptor
                && state.deferred.is_empty()
                && sparse
                    .base
                    .as_ref()
                    .is_some_and(|b| b.id == state.checkpoint.id
                        && b.ordinal == state.checkpoint.ordinal
                        && state
                            .checkpoint
                            .event
                            .as_ref()
                            .is_some_and(|e| e.block_num == b.slot
                                && e.block_id == sparse.lanes[0].parent_id)),
            "authority differs from the frozen Solana checkpoint"
        );
        Ok(false)
    }

    pub(crate) fn boundary(&self, stop: u64) -> Option<Boundary> {
        self.solana
            .as_ref()?
            .lanes
            .iter()
            .find(|b| b.stop == stop)
            .cloned()
    }
}

fn prefix_range(base: &AuthorityState) -> Result<SolanaRange> {
    let event = base
        .checkpoint
        .event
        .as_ref()
        .context("missing Solana prefix")?;
    Ok(SolanaRange {
        start: base.descriptor.origin_start,
        stop: event
            .block_num
            .checked_add(1)
            .context("invalid prefix slot")?,
        ordinal: base.checkpoint.ordinal,
        last_id: event.block_id.clone(),
        last_time: event.source_timestamp,
    })
}

pub(super) async fn check_prefix(path: &str, aws: &AwsConfig, base: &AuthorityState) -> Result<()> {
    validate_solana_ranges(&format!("{path}/blocks"), aws, &[prefix_range(base)?]).await
}

pub(super) async fn validate_and_join(
    plan: &BackfillPlan,
    path: &str,
    aws: &AwsConfig,
    prior: Option<&AuthorityState>,
    reports: &[LaneReport],
    count: u64,
    last: EventIdentity,
) -> Result<AuthorityState> {
    let mut ranges = Vec::with_capacity(reports.len() + 1);
    let mut ordinal = count;
    if let Some(base) = prior {
        ranges.push(prefix_range(base)?);
        ordinal = ordinal
            .checked_add(base.checkpoint.ordinal)
            .context("Solana ordinal exhausted")?;
    }
    for report in reports {
        let ev = report.last_event.as_ref().context("missing lane event")?;
        let boundary = plan.boundary(report.stop).context("missing planned cut")?;
        ensure!(
            ev.fork_step == 3 && ev.block_id == boundary.last_id && report.ordinal > 0,
            "wrong finalized Solana lane tail"
        );
        ranges.push(SolanaRange {
            start: report.start,
            stop: report.stop,
            ordinal: report.ordinal,
            last_id: ev.block_id.clone(),
            last_time: ev.source_timestamp,
        });
    }
    validate_solana_ranges(&format!("{path}/blocks"), aws, &ranges).await?;
    let tail = reports.last().context("missing final lane")?;
    let mut anchor = tail
        .routing
        .clone()
        .context("missing final lane time anchor")?;
    match anchor.provenance {
        AnchorProvenance::AcceptedPrefix => {
            ensure!(
                (tail.start..tail.stop).contains(&anchor.source_block_num)
                    && anchor.source_ordinal <= tail.ordinal
                    && anchor.source_ordinal > 0,
                "invalid lane time anchor"
            );
            // Source ordinals in lane state are local to that lane.
            anchor.source_ordinal += ordinal - tail.ordinal;
        }
        AnchorProvenance::SolanaGenesisFallback => ensure!(
            ordinal == tail.ordinal,
            "genesis fallback outside first lane"
        ),
        _ => bail!("invalid Solana lane time provenance"),
    }
    AuthorityState::solana_seal(
        plan.descriptor.clone(),
        prior,
        ordinal,
        last,
        anchor,
        plan.stop,
    )
}

pub(super) async fn check_progress(
    tables: &crate::delta::commit::DeltaTables,
    base: Option<&AuthorityState>,
) -> Result<()> {
    let ordinal = base.map_or(0, |s| s.checkpoint.ordinal);
    tables
        .check_progress(ordinal, None, LANE_READ_CONCURRENCY)
        .await?;
    if base.is_some() {
        ensure!(
            tables.txn_version("blocks").await? == Some(i64::try_from(ordinal)?),
            "blocks log and frozen Solana authority disagree"
        );
    }
    Ok(())
}
