//! A complete, independently rebuildable tier. Both passes use the same Delta
//! Add actions. If VACUUM removes a pinned file, abandon the staged snapshot.
use super::{core_rows, index, input::Pin, protocol_rows::Registry, writer::Output, Job, Tier};
use crate::{Config, Env, Settings};
use anyhow::{bail, ensure, Context, Result};
use firehose_parquet::job::{log::Logger, root::Root};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

pub(super) const SVM: &str = "1a558ef242b0723cd68abe7dee53d67022325a94";

pub(super) fn publish(stage: &Path, target: &Path) -> Result<()> {
    // An empty directory can appear after the preflight check. A plain
    // POSIX rename would silently replace it.
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        renameat_with(CWD, stage, CWD, target, RenameFlags::NOREPLACE)
            .context("publishing new Solana snapshot")?;
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    {
        ensure!(
            !target.try_exists()? && target.symlink_metadata().is_err(),
            "output already exists"
        );
        Ok(std::fs::rename(stage, target)?)
    }
}

fn validate_ranges(pins: &mut [Pin]) -> Result<()> {
    pins.sort_by_key(|p| p.first);
    for pair in pins.windows(2) {
        ensure!(
            pair[0].last < pair[1].first,
            "Raw source ranges overlap at {}",
            pair[1].first
        );
    }
    Ok(())
}

async fn snapshot(
    job: &Job,
    settings: &Settings,
    config: Config,
    env: Env<'_>,
    log: &Logger,
) -> Result<Value> {
    let Root::Local(target) = &config.output else {
        bail!("expected a new local output directory")
    };
    let parent = target
        .parent()
        .context("missing output parent")?
        .canonicalize()?;
    let target = parent.join(target.file_name().context("missing output name")?);
    ensure!(
        job.build_index || (!target.try_exists()? && target.symlink_metadata().is_err()),
        "output already exists"
    );
    let output = Root::Local(target.clone());
    let cache = job
        .pool_index
        .as_ref()
        .map(|dir| dir.canonicalize().map(Root::Local))
        .transpose()?;
    if let Some(cache) = &cache {
        ensure!(
            cache.overlap(&output).is_none(),
            "pool index overlaps output"
        );
    }
    let mut configs = vec![config];
    let mut additional = job.additional.clone();
    if let Some(list) = &job.source_list {
        let text = std::fs::read_to_string(list).context("reading Solana source list")?;
        additional.extend(text.lines().filter(|s| !s.is_empty()).map(str::to_owned));
    }
    for root in additional {
        let mut s = settings.clone();
        s.source = Some(root);
        configs.push(s.check(env).map_err(|e| anyhow::anyhow!("{}", e.0))?);
    }
    for c in &configs {
        if let Root::Local(raw) = &c.source {
            let source = Root::Local(raw.canonicalize()?);
            ensure!(
                output.overlap(&source).is_none()
                    && cache.as_ref().is_none_or(|r| r.overlap(&source).is_none()),
                "overlapping input and output"
            );
        }
    }
    let tier = settings.tier;
    let mut pins = Vec::with_capacity(configs.len());
    for c in configs {
        pins.push(
            Pin::open(&c, settings, job)
                .await
                .with_context(|| format!("opening Raw root {}", c.source))?,
        );
    }
    validate_ranges(&mut pins)?;
    if job.build_index {
        return index::advance(&target, job, &pins, log).await;
    }
    let index = match &job.pool_index {
        Some(dir) => Some(index::View::open(dir, &pins).await?),
        None => None,
    };
    let pool_index = index.as_ref().map(index::View::summary).transpose()?;
    let sources: Vec<_> = pins.iter().map(|pin| &pin.provenance).collect();
    let identity = match &pool_index {
        Some(state) => serde_json::to_vec(&json!({"sources":sources,"pool_index":state}))?,
        None => serde_json::to_vec(&sources)?,
    };
    let digest = hex::encode(Sha256::digest(identity));
    log.emit(
        "pinned",
        json!({"roots":pins.len(),"sources_sha256":digest}),
    );
    let mut registry = Registry::default();
    if tier == Tier::Protocols && index.is_none() {
        let mut indexed = 0u64;
        for pin in &pins {
            let mut reader = pin.reader();
            while let Some(input) = reader.next().await? {
                registry
                    .observe(&input)
                    .with_context(|| format!("indexing pools at slot {}", input.block.slot))?;
                indexed += 1;
                if indexed.is_multiple_of(128) {
                    log.emit(
                        "indexing",
                        json!({"blocks":indexed,"slot":input.block.slot}),
                    );
                }
            }
        }
        log.emit("indexed", json!({"roots":pins.len()}));
    }
    let stage = tempfile::Builder::new()
        .prefix(".solana-")
        .tempdir_in(&parent)?;
    let mut output = Output::new(stage.path(), tier, &digest).await?;
    if let Some(index) = &index {
        index.export(&mut output).await?;
    }
    let mut blocks = 0u64;
    let mut previous = None;
    let mut gaps = 0;
    for pin in &pins {
        let mut reader = pin.reader();
        while let Some(input) = reader.next().await? {
            let block = &input.block;
            if let Some((slot, hash)) = previous.take() {
                if block.parent_slot == slot {
                    ensure!(
                        block.previous_blockhash == hash,
                        "contradictory parent for slot {}",
                        block.slot
                    );
                } else {
                    ensure!(
                        block.parent_slot > slot && block.parent_slot < block.slot,
                        "overlapping ancestry at {}",
                        block.slot
                    );
                    gaps += 1;
                }
            }
            previous = Some((block.slot, block.blockhash.clone()));
            let rows = match tier {
                Tier::Core => core_rows::project(&input),
                Tier::Protocols => match &index {
                    Some(index) => index.project(&input),
                    None => registry.project(&input),
                },
            }
            .with_context(|| format!("projecting slot {}", block.slot))?;
            output
                .write(&input.date, rows)
                .await
                .with_context(|| format!("writing slot {}", block.slot))?;
            blocks += 1;
            if blocks.is_multiple_of(128) {
                log.emit("progress", json!({"blocks":blocks,"slot":block.slot}));
            }
        }
    }
    let counts = output.finish().await?;
    let mut summary = json!({"mode":"solana","tier":tier.label(),"chain":"solana-mainnet-beta","dataset_version":"v1",
        "svm":SVM,"sources_sha256":digest,"roots":pins.len(),"blocks":blocks,"ancestry_gaps":gaps,"rows":counts});
    if let Some(state) = pool_index {
        summary["pool_index"] = state;
    }
    let mut manifest = summary.clone();
    manifest["sources"] = serde_json::to_value(sources)?;
    std::fs::write(
        stage.path().join("snapshot.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    publish(stage.path(), &target)?;
    let _ = stage.keep();
    Ok(summary)
}

#[test]
fn publishing_cannot_replace_an_empty_destination() {
    let parent = tempfile::tempdir().unwrap();
    let stage = tempfile::tempdir_in(parent.path()).unwrap();
    let target = tempfile::tempdir_in(parent.path()).unwrap();
    assert!(publish(stage.path(), target.path()).is_err());
    assert!(stage.path().is_dir() && target.path().is_dir());
}

pub(crate) async fn execute(
    job: &Job,
    settings: &Settings,
    config: Config,
    env: Env<'_>,
    log: &Logger,
) -> i32 {
    let label = if job.build_index {
        "pool-index"
    } else {
        config.tier.label()
    };
    log.emit("start", json!({"mode":"solana","tier":label}));
    let result = if job.incremental {
        super::writer::incremental::run(job, settings, config, log).await
    } else {
        snapshot(job, settings, config, env, log).await
    };
    match result {
        Ok(summary) => {
            log.emit("done", summary);
            0
        }
        Err(e) => {
            log.emit(
                "failed",
                json!({"mode":"solana","message":format!("{e:#}")}),
            );
            1
        }
    }
}
