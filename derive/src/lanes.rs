//! Historical Protocols windows. Workers only produce private Arrow streams.
//! The sole publisher derives commit preconditions from the current Delta
//! progress, never from a worker. Every date is a barrier across all tables.

mod stage;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context as _, Result};
use firehose_parquet::cli::derive::{LaneAction, LaneArgs};
use firehose_parquet::job::{log::Logger, root::Root};
use futures::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::commit::{self, Context, Outcome};
use crate::plan::{self, Verdict};
use crate::scan::Step;
use crate::source::{parse_date, InputSnapshot, Pinned, Source};
use crate::table::{Progress, Table};
use crate::tables::TableSpec;
use crate::Config;

const PLAN: &str = "plan.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    name: String,
    id: String,
    delta_version: u64,
    decoder_version: i64,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Day {
    date: String,
    first: i64,
    last: i64,
}

impl From<Step> for Day {
    fn from(step: Step) -> Self {
        Self {
            date: step.date.to_string(),
            first: step.after + 1,
            last: step.through,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    format: u32,
    requested: usize,
    source: String,
    output: String,
    chain: String,
    blocks_id: String,
    blocks_version: u64,
    inputs: BTreeMap<String, InputSnapshot>,
    targets: Vec<Target>,
    head: i64,
    low: String,
    first: i64,
    days: Vec<Day>,
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

// Resolve existing parents before checking containment. In particular,
// lexical `..` handling alone is unsafe with symlinks in a workspace path.
fn workspace(cfg: &Config, path: &Path) -> Result<PathBuf> {
    ensure!(path.is_absolute(), "workspace must be absolute");
    let root = path
        .parent()
        .context("missing workspace parent")?
        .canonicalize()?
        .join(path.file_name().context("missing workspace name")?);
    for other in [&cfg.source, &cfg.output] {
        if let Root::Local(p) = other {
            let actual = p.canonicalize()?;
            ensure!(
                !root.starts_with(&actual) && !actual.starts_with(&root),
                "workspace must be separate from raw and decoded data"
            );
        }
    }
    Ok(root)
}

async fn existing(cfg: &Config, spec: &TableSpec, pin: &Pinned) -> Result<(Table, Progress)> {
    let table = cfg
        .output_root()
        .open(spec)
        .await?
        .context("initialize every selected table with derive protocols first")?;
    let p = table
        .progress()
        .await?
        .context("missing initial Protocols head")?;
    let mismatch = table.source_mismatch(pin)?;
    ensure!(
        p.version == spec.decoder_version
            && matches!(
                plan::admit(
                    &pin.dates,
                    spec.decoder_version,
                    Some(p),
                    mismatch.as_ref(),
                    false
                ),
                Verdict::Admitted { adopt: None }
            )
            && plan::refill(&pin.dates, spec.decoder_version, Some(p)).is_none(),
        "{} needs ordinary catch-up or has a different source or decoder",
        spec.name
    );
    Ok((table, p))
}

fn table_id(table: &Table) -> Result<String> {
    Ok(table.delta().snapshot()?.metadata().id().to_owned())
}

impl Plan {
    async fn create(cfg: &Config, source: &Source, pin: &Pinned, count: usize) -> Result<Self> {
        ensure!(count > 0, "--dates must be positive");
        let mut targets = Vec::new();
        let mut anchor = None;
        for spec in &cfg.tables {
            let (table, p) = existing(cfg, spec, pin).await?;
            let a = *anchor.get_or_insert(p);
            ensure!(
                (p.head, p.low, p.first) == (a.head, a.low, a.first),
                "align table heads and history before planning"
            );
            targets.push(Target {
                name: spec.name.into(),
                id: table_id(&table)?,
                decoder_version: p.version,
                delta_version: table.version(),
            });
        }
        let p = anchor.context("no tables")?;
        let batch = plan::backfill(&pin.dates, p.version, Some(p), count, None).batch;
        ensure!(!batch.is_empty(), "no eligible closed dates");
        Ok(Self {
            format: 1,
            requested: count,
            source: cfg.source.to_string(),
            output: cfg.output.to_string(),
            blocks_id: pin.table_id.clone(),
            chain: pin.chain.clone(),
            blocks_version: pin.version,
            inputs: source.input_snapshots()?,
            targets,
            head: p.head,
            low: p.low.to_string(),
            first: p.first,
            days: batch.into_iter().map(|s| Day::from(s.read)).collect(),
        })
    }

    // The lake can grow at its head, but the exact planned closed block
    // ranges, the original low and every source identity must still agree.
    fn check(&self, cfg: &Config, source: &Source, pin: &Pinned) -> Result<Vec<Step>> {
        ensure!(
            self.format == 1
                && self.source == cfg.source.to_string()
                && self.output == cfg.output.to_string()
                && pin.chain == self.chain
                && pin.table_id == self.blocks_id
                && pin.version >= self.blocks_version
                && source.covers_inputs(&self.inputs)?,
            "plan source or destination changed"
        );
        ensure!(
            !self.days.is_empty()
                && !self.targets.is_empty()
                && self.targets.len() == cfg.tables.len()
                && self
                    .targets
                    .iter()
                    .zip(&cfg.tables)
                    .all(|(t, s)| t.name == s.name && t.decoder_version == s.decoder_version),
            "plan table selection or decoder changed"
        );
        let version = self.targets[0].decoder_version;
        let p = Progress {
            version,
            head: self.head,
            low: parse_date(&self.low).context("invalid anchor")?,
            first: self.first,
        };
        ensure!(
            pin.dates.of_block(p.head).is_some()
                && pin.dates.get(p.low).is_some_and(|d| d.first == p.first),
            "plan anchor changed"
        );
        let steps: Vec<_> = plan::backfill(&pin.dates, version, Some(p), self.days.len(), None)
            .batch
            .into_iter()
            .map(|s| s.read)
            .collect();
        ensure!(
            steps.len() == self.days.len()
                && steps
                    .iter()
                    .zip(&self.days)
                    .all(|(&s, d)| Day::from(s) == *d),
            "planned source dates changed"
        );
        Ok(steps)
    }

    // Only an exact prefix of the frozen window is resumable. A partial
    // publication can leave some tables one date ahead of their siblings.
    async fn resume(&self, cfg: &Config, pin: &Pinned) -> Result<Vec<(Table, Progress, usize)>> {
        let mut tables = Vec::new();
        for (t, spec) in self.targets.iter().zip(&cfg.tables) {
            let (table, p) = existing(cfg, spec, pin).await?;
            ensure!(
                table_id(&table)? == t.id && p.head == self.head,
                "destination identity or head changed for {}",
                t.name
            );
            let n = usize::try_from(
                table
                    .version()
                    .checked_sub(t.delta_version)
                    .context("destination version regressed")?,
            )?;
            ensure!(n <= self.days.len(), "destination advanced beyond plan");
            let (date, first) = if n == 0 {
                (&self.low, self.first)
            } else {
                (&self.days[n - 1].date, self.days[n - 1].first)
            };
            ensure!(
                Some(p.low) == parse_date(date) && p.first == first,
                "unexpected progress on {}",
                t.name
            );
            tables.push((table, p, n));
        }
        let min = tables.iter().map(|t| t.2).min().context("no tables")?;
        ensure!(
            tables.iter().all(|t| t.2 <= min + 1),
            "destination dates diverged"
        );
        Ok(tables)
    }
}

async fn publish(
    cfg: &Config,
    root: &Path,
    id: &str,
    pin: &Pinned,
    plan: &Plan,
    steps: &[Step],
    context: &Context,
) -> Result<usize> {
    let mut tables = plan.resume(cfg, pin).await?;
    let mut committed = 0;
    for (i, &step) in steps.iter().enumerate() {
        let pending = tables.iter_mut().filter(|t| t.2 == i);
        let work = pending.map(|(table, p, n)| async move {
            let next = plan::backfill(&pin.dates, table.spec().decoder_version, Some(*p), 1, None)
                .batch
                .pop()
                .context("missing next date")?;
            ensure!(next.read == step, "non-adjacent backfill");
            let files = stage::materialize(root, id, table, step, cfg.file_rows).await?;
            let landed = match commit::commit_pinned(context, table, &next.commit, &files).await {
                Ok(Outcome::Landed(landed)) => landed,
                Ok(Outcome::Conflict(conflict)) => {
                    bail!("{} {} commit conflict: {conflict}", table.name(), step.date)
                }
                Ok(Outcome::Unknown(unknown)) => {
                    bail!("{} {} uncertain commit: {unknown}", table.name(), step.date)
                }
                Err(error) => bail!("{} {} commit failed: {error}", table.name(), step.date),
            };
            *p = landed.progress.context("missing backfill progress")?;
            *n += 1;
            Ok::<_, anyhow::Error>(())
        });
        // Drain the entire date even when a table fails. Dropping an
        // in-flight commit leaves its outcome uncertain.
        let results = stream::iter(work)
            .buffer_unordered(cfg.commit_concurrency)
            .collect::<Vec<_>>()
            .await;
        committed += results.len();
        for result in results {
            result?;
        }
    }
    Ok(committed)
}

fn read_plan(root: &Path) -> Result<Vec<u8>> {
    let path = root.join(PLAN);
    ensure!(
        root.symlink_metadata()?.is_dir() && path.symlink_metadata()?.is_file(),
        "invalid workspace"
    );
    Ok(fs::read(path)?)
}

async fn run(cfg: &Config, args: &LaneArgs, log: &Logger, run_id: &str) -> Result<()> {
    let root = workspace(cfg, &args.workspace)?;
    let source = Source::new(cfg.source_store.clone(), &cfg.tables);
    let pin = source.refresh().await?;
    for spec in &cfg.tables {
        source.require(spec)?;
    }
    let path = root.join(PLAN);
    let (id, date) = match &args.action {
        LaneAction::Plan { dates } => {
            // Argo may retry after losing the completed planner's stdout.
            // Re-emit only the exact plan for this workflow's private path.
            let (plan, bytes) = if root.try_exists()? {
                let bytes = read_plan(&root)?;
                let plan: Plan = serde_json::from_slice(&bytes)?;
                ensure!(plan.requested == *dates, "different plan already exists");
                plan.check(cfg, &source, &pin)?;
                plan.resume(cfg, &pin).await?;
                (plan, bytes)
            } else {
                let plan = Plan::create(cfg, &source, &pin, *dates).await?;
                plan.check(cfg, &source, &pin)?;
                let bytes = serde_json::to_vec(&plan)?;
                // No interrupted write can strand a half-built plan.
                let parent = root.parent().context("invalid workspace")?;
                let mut builder = tempfile::Builder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    builder.permissions(fs::Permissions::from_mode(0o700));
                }
                let tmp = builder.prefix(".plan-").tempdir_in(parent)?;
                let mut file = File::create_new(tmp.path().join(PLAN))?;
                file.write_all(&bytes)?;
                file.sync_all()?;
                File::open(tmp.path())?.sync_all()?;
                fs::rename(tmp.path(), &root)?;
                File::open(parent)?.sync_all()?;
                (plan, bytes)
            };
            let dates: Vec<_> = plan.days.iter().map(|day| &day.date).collect();
            log.emit(
                "lane_plan",
                json!({"plan_id":digest(&bytes),"dates":dates,"tables":cfg.tables.len()}),
            );
            return Ok(());
        }
        LaneAction::Stage { plan_id, date } => (plan_id, Some(date)),
        LaneAction::Publish { plan_id } => (plan_id, None),
    };
    let bytes = read_plan(&root)?;
    ensure!(&digest(&bytes) == id, "plan digest mismatch");
    let plan: Plan = serde_json::from_slice(&bytes)?;
    let steps = plan.check(cfg, &source, &pin)?;
    let specs: Vec<_> = cfg.tables.iter().map(|s| **s).collect();
    if let Some(date) = date {
        let step = steps
            .into_iter()
            .find(|s| Some(s.date) == parse_date(date))
            .context("date outside plan")?;
        stage::stage(&root, id, &source, &pin, &specs, step).await?;
        log.emit(
            "lane_staged",
            json!({"plan_id":id,"date":date,"tables":specs.len()}),
        );
    } else {
        let lock = File::options().read(true).write(true).open(&path)?;
        lock.try_lock()
            .context("another publisher or unsupported file locking")?;
        // Validate every receipt before the first write. A publisher
        // recreates its own files and can retry without reusing an Add.
        for &step in &steps {
            stage::verify(&root, id, &specs, step)?;
        }
        let context = Context::new(run_id, &pin);
        let count = publish(cfg, &root, id, &pin, &plan, &steps, &context).await?;
        log.emit(
            "lane_published",
            json!({"plan_id":id,"dates":steps.len(),"tables":specs.len(),"commits":count}),
        );
    }
    Ok(())
}

pub(crate) async fn execute(cfg: &Config, args: &LaneArgs, log: &Logger, run_id: &str) -> i32 {
    match run(cfg, args, log, run_id).await {
        Ok(()) => 0,
        Err(error) => {
            log.emit("lane_error", json!({"message":error.to_string()}));
            1
        }
    }
}
