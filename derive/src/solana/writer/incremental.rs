//! One bounded append from an ordinary or sealed contiguous Raw v1 root.
//! Protocols advances a rebuildable local index and replays the exact same
//! pinned block interval. Only the Delta commits publish progress.
mod journal;

use super::{create, identity, Output, Sink, Table, Tier};
use crate::{
    solana::{core_rows, index, input::Pin, snapshot::SVM, Job},
    table, Config, Settings,
};
use anyhow::{ensure, Context, Result};
use deltalake_core::{
    kernel::transaction::CommitBuilder,
    protocol::{DeltaOperation, SaveMode},
    DeltaTable,
};
use firehose_parquet::{
    delta::store::DeltaStore,
    ingest::ensure_backfill_sealed,
    job::{log::Logger, root::Root},
};
use journal::{Journal, Progress};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};

fn local_root(path: &Path) -> Result<Root> {
    let path = if path.try_exists()? {
        path.canonicalize()?
    } else {
        ensure!(
            path.symlink_metadata().is_err(),
            "refusing dangling symlink"
        );
        path.parent()
            .context("missing output parent")?
            .canonicalize()?
            .join(path.file_name().context("missing output name")?)
    };
    Ok(Root::Local(path))
}

fn check_paths(job: &Job, config: &Config) -> Result<()> {
    let mut local = Vec::new();
    for root in [&config.source, &config.output] {
        if let Root::Local(path) = root {
            local.push(local_root(path)?);
        }
    }
    if let Some(dir) = &job.pool_index {
        local.push(local_root(dir)?);
    }
    for (i, r) in local.iter().enumerate() {
        ensure!(
            local[..i].iter().all(|other| other.overlap(r).is_none()),
            "overlapping Raw, output or pool index"
        );
    }
    Ok(())
}

async fn open_pin(job: &Job, settings: &Settings, config: &Config) -> Result<Pin> {
    if config.source.is_s3() {
        ensure_backfill_sealed(&config.source.to_string(), &settings.aws).await?;
    }
    let pin = Pin::open(config, settings, job).await?;
    if config.source.is_s3() {
        // A new plan might have frozen a live root during the seven opens.
        ensure_backfill_sealed(&config.source.to_string(), &settings.aws).await?;
    }
    Ok(pin)
}

fn binding(pin: &Pin, config: &Config) -> Result<String> {
    let ids: BTreeMap<_, _> = pin.provenance["tables"]
        .as_object()
        .context("missing table pins")?
        .iter()
        .map(|(name, meta)| (name, &meta["id"]))
        .collect();
    let value = json!({
        "format":1, "tier":config.tier.label(),"svm":SVM,"output":config.output.to_string(),
        "source":pin.provenance["descriptor"], "first":pin.first,"tables":ids,
    });
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&value)?)))
}

fn summary(tier: Tier, progress: &Progress, processed: u64, pin: &Pin) -> Value {
    let versions: BTreeMap<_, _> = progress
        .tables
        .keys()
        .map(|name| (name, progress.version))
        .collect();
    let mut result = json!({
        "mode":"solana","tier":tier.label(),"chain":"solana-mainnet-beta","dataset_version":"v1",
        "incremental":true,"svm":SVM,"roots":1,"ancestry_gaps":0,
        "blocks":progress.blocks,"processed_blocks":processed,
        "last_slot":progress.last_slot,"last_hash":progress.last_hash,
        "more":progress.last_slot<pin.last,"rows":progress.rows,
        "versions":versions,"sources":[progress.source],
    });
    if let Some(counts) = progress.pool_index {
        result["pool_index"] = json!(counts);
    }
    result
}

pub(in crate::solana) async fn run(
    job: &Job,
    settings: &Settings,
    config: Config,
    log: &Logger,
) -> Result<Value> {
    check_paths(job, &config)?;
    let pin = open_pin(job, settings, &config).await?;
    let digest = binding(&pin, &config)?;
    // A writer that loses the first Delta CAS must not advance another
    // invocation's shared index beyond the already fixed recovery interval.
    // Lock before reading heads, and retain ownership through publication.
    let cache = if let Some(dir) = job.pool_index.as_deref() {
        if !dir.try_exists()? {
            // Only a first interval can safely start with a fresh cache.
            // Reopen below under the lock even on this initialization path.
            ensure!(
                Journal::open(&config, &digest).await?.previous.is_none(),
                "missing incremental pool index, rebuild to the published block count"
            );
        }
        Some((dir, index::lock(dir, false)?))
    } else {
        None
    };
    let mut journal = Journal::open(&config, &digest).await?;
    let previous = journal.previous.as_ref();
    let pending = journal.recovering.as_ref();
    for p in previous.into_iter().chain(pending) {
        index::check_pin(&p.source, p.last_slot, &pin).await?;
    }
    let start = previous.map_or(0, |p| p.blocks);
    let max = job.max_blocks.context("missing --max-blocks")?.get();
    let limit = pending.map_or(max, |p| p.blocks - start);
    ensure!(
        limit <= max,
        "resume pending interval with --max-blocks of at least {limit}"
    );
    log.emit(
        "pinned",
        json!({"roots":1,"first":pin.first,"last":pin.last,
        "committed_blocks":start,"recovering":pending.is_some(),"limit":limit}),
    );
    let mut reader = pin
        .reader_from(previous.map_or(pin.first, |p| p.last_slot))
        .await?;
    if let Some(p) = previous {
        let anchor = reader
            .next()
            .await?
            .context("missing Raw checkpoint block")?;
        ensure!(
            anchor.block_num == p.last_slot && anchor.block.blockhash == p.last_hash,
            "Raw checkpoint changed at slot {}",
            p.last_slot
        );
        if p.last_slot == pin.last {
            ensure!(
                reader.next().await?.is_none(),
                "unexpected blocks beyond Raw frontier"
            );
            if let Some((dir, _)) = &cache {
                let view = index::View::open(dir, std::slice::from_ref(&pin)).await?;
                view.check_frontier(p.blocks, p.last_slot, &p.last_hash)?;
                ensure!(
                    Some(view.counts()) == p.pool_index,
                    "pool index counts changed"
                );
            }
            return Ok(summary(config.tier, p, 0, &pin));
        }
    }
    let index = if let Some((target, guard)) = &cache {
        let view = index::View::incremental(
            target,
            &pin,
            job,
            log,
            start,
            start.saturating_add(limit),
            guard,
        )
        .await?;
        if let Some(p) = previous {
            view.verify(p.last_slot.try_into()?, &p.last_hash)?;
        }
        view.export_since(
            &mut journal.output,
            previous.and_then(|p| p.pool_index).unwrap_or_default(),
        )
        .await?;
        Some(view)
    } else {
        None
    };
    let mut processed = 0u64;
    let mut last = None;
    while processed < limit {
        let Some(input) = reader.next().await? else {
            break;
        };
        let rows = match &index {
            Some(view) => view.project(&input),
            None => core_rows::project(&input),
        }
        .with_context(|| format!("projecting slot {}", input.block_num))?;
        journal
            .output
            .write(&input.date, rows)
            .await
            .with_context(|| format!("writing slot {}", input.block_num))?;
        processed += 1;
        if processed.is_multiple_of(128) {
            log.emit(
                "progress",
                json!({"processed_blocks":processed,"slot":input.block_num}),
            );
        }
        last = Some((input.block_num, input.block.blockhash));
        if input.block_num == pin.last {
            ensure!(
                reader.next().await?.is_none(),
                "unexpected blocks beyond Raw frontier"
            );
            break;
        }
    }
    let (last_slot, last_hash) = last.context("missing next produced Raw block")?;
    let blocks = start
        .checked_add(processed)
        .context("block count overflow")?;
    if let Some(view) = &index {
        view.check_frontier(blocks, last_slot, &last_hash)?;
    }
    let next = Progress {
        version: previous.map_or(1, |p| p.version + 1),
        blocks,
        last_slot,
        last_hash,
        // A retry may pin a newer Raw head. The committed prefix has
        // already fixed the interval's original provenance.
        source: pending.map_or_else(|| pin.provenance.clone(), |p| p.source.clone()),
        rows: BTreeMap::new(),
        pool_index: index.as_ref().map(index::View::counts),
        tables: journal.tables.clone(),
    };
    if let Some((_, guard)) = &cache {
        guard.revalidate()?;
    }
    let progress = journal.publish(next).await?;
    Ok(summary(config.tier, &progress, processed, &pin))
}
