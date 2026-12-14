//! Account-sorted daily balance intervals in the Core root. The inputs are
//! already projected end-of-block amounts. No Firehose replay or RPC.

use crate::tables::ColumnType;

/// Version of the interval semantics, separate from the upstream decoder.
pub const VERSION: i64 = 1;

fn fields(erc20: bool) -> Vec<(&'static str, ColumnType)> {
    use ColumnType::{Date, Long, String, Timestamp};
    let mut fields = vec![("address", String)];
    if erc20 {
        fields.push(("contract_address", String));
    }
    fields.extend([
        ("amount", String),
        ("valid_from", Date),
        ("valid_to", Date),
        ("block_num", Long),
        ("timestamp", Timestamp),
    ]);
    fields
}

/// Non-null Delta columns in file order, shared with the schema reference.
pub fn columns(erc20: bool) -> Vec<(&'static str, &'static str)> {
    fields(erc20)
        .into_iter()
        .map(|(name, ty)| {
            let label = match ty {
                ColumnType::String => "string",
                ColumnType::Long => "long",
                ColumnType::Timestamp => "timestamp",
                ColumnType::Date => "date",
                _ => unreachable!("only primitive balance columns"),
            };
            (name, label)
        })
        .collect()
}

mod delta;
mod rows;
mod writer;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use firehose_parquet::job::log::Logger;
use serde_json::json;

use crate::source::{Pinned, Source};
use crate::table::{FileKind, SourceIdentity};
use crate::tables::{balances, TableSpec};
use crate::{Config, ConfigError, Runtime};

const ERC20: &str = "erc20_balances_daily";
const NATIVE: &str = "native_balances_daily";

fn name(spec: &TableSpec) -> &'static str {
    if spec.name == balances::ERC20.name {
        ERC20
    } else {
        NATIVE
    }
}

pub(super) fn inputs(names: Option<&[String]>) -> Result<Vec<&'static TableSpec>, ConfigError> {
    if let Some(unknown) = names
        .into_iter()
        .flatten()
        .find(|s| !matches!(s.as_str(), ERC20 | NATIVE))
    {
        return Err(ConfigError(format!(
            "unknown daily table {unknown}, expected {ERC20} or {NATIVE}"
        )));
    }
    Ok([&balances::ERC20, &balances::NATIVE]
        .into_iter()
        .filter(|spec| names.is_none_or(|list| list.iter().any(|s| s == name(spec))))
        .collect())
}

/// Days with known input coverage, inclusive. Never use the wall clock or
/// the last observed balance to infer that the chain crossed midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Coverage {
    from: NaiveDate,
    through: NaiveDate,
}

impl Coverage {
    // Prioritize new closed days, then extend backwards. Both directions
    // keep a single contiguous covered window even on a capped run.
    fn next(self, previous: Option<Self>) -> Option<NaiveDate> {
        if self.from > self.through {
            return None;
        }
        match previous {
            None => Some(self.through),
            Some(old) if old.through < self.through => old.through.succ_opt(),
            Some(old) if old.from > self.from => old.from.pred_opt(),
            _ => None,
        }
    }
}

struct Job<'a> {
    config: &'a Config,
    log: &'a Logger,
    pinned: &'a Pinned,
    id: &'a str,
    clock: &'a dyn firehose_parquet::job::clock::Clock,
    started: f64,
}

impl Job<'_> {
    async fn derive(&self, spec: &TableSpec) -> Result<()> {
        let table = name(spec);
        let Some(input) = self.config.output_root().open(spec).await? else {
            ensure!(
                !self.config.tables_named,
                "missing Core input {}",
                spec.name
            );
            self.log.emit(
                "table",
                json!({"table":table,"state":"skipped","input":spec.name}),
            );
            return Ok(());
        };
        ensure!(
            input.source()? == SourceIdentity::of(self.pinned),
            "input belongs to a different lake"
        );
        let mut output = delta::open(self.config, self.pinned, &input).await?;
        let files = input.files()?;
        let mut covered = delta::progress(&output, &files).await?;
        let Some(progress) = input.progress().await? else {
            ensure!(
                covered.is_none() && files.is_empty(),
                "missing input progress"
            );
            self.log.emit(
                "table",
                json!({"table":table, "state":"skipped","reason":"awaiting input"}),
            );
            return Ok(());
        };
        ensure!(
            progress.version == spec.decoder_version,
            "input decoder version mismatch"
        );
        let dates = &self.pinned.dates;
        let first = dates
            .get(progress.low)
            .context("input low date outside lake")?;
        ensure!(
            first.first == progress.first && progress.head >= progress.first,
            "input first block differs from lake, run derive core to finish refill"
        );
        let head = dates
            .of_block(progress.head.min(dates.frontier()))
            .context("input head outside lake")?;
        let window = Coverage {
            from: progress.low,
            through: head.date.pred_opt().context("invalid head date")?,
        };
        if let Some(old) = covered {
            ensure!(
                window.from <= old.from && old.through <= window.through,
                "input coverage regressed"
            );
        }
        let mut committed = 0u64;
        while let Some(date) = window.next(covered) {
            if self.config.max_dates.is_some_and(|cap| committed >= cap)
                || self
                    .config
                    .max_seconds
                    .is_some_and(|s| self.clock.monotonic() - self.started >= s as f64)
            {
                break;
            }
            // A just-closed input can still have incremental fragments until
            // derive core seals it. Wait for its stable file identities.
            if files.has_append(date) {
                self.log.emit(
                    "pending_seal",
                    json!({"table":table,"date":date.to_string()}),
                );
                break;
            }
            let inputs = files.of(date);
            ensure!(
                inputs.iter().all(|file| file.kind == Some(FileKind::Whole)
                    && file.decoder_version == Some(progress.version)),
                "unexpected input version or file kind"
            );
            let closes = rows::closes(&input, inputs, dates.get(date)).await?;
            let keys = closes.len();
            let backwards = covered.is_some_and(|old| date < old.from);
            let next = Coverage {
                from: covered.map_or(date, |old| old.from.min(date)),
                through: covered.map_or(date, |old| old.through.max(date)),
            };
            let actions = writer::merge(self.config, &output, table, closes, backwards).await?;
            let changed = actions.len();
            delta::publish(&mut output, actions, next, &files, self.id, input.version()).await?;
            covered = Some(next);
            committed += 1;
            self.log.emit(
                "date",
                json!({"table":table,"date":date.to_string(),"keys":keys,
                "file_actions":changed,"input_version":input.version(),"backfill":backwards}),
            );
        }
        self.log.emit("table", json!({"table":table,"state":"ok","dates_committed":committed,
            "from":covered.map(|p|p.from.to_string()),"through":covered.map(|p|p.through.to_string()),
            "input":spec.name,"input_version":input.version(),"input_head":progress.head,
            "next_date":window.next(covered).map(|d|d.to_string())}));
        Ok(())
    }
}

pub(super) async fn execute(config: &Config, rt: &Runtime<'_>, log: &Logger, started: f64) -> i32 {
    let id = crate::run_id("daily", rt.clock.now_micros());
    let tables: Vec<_> = config.tables.iter().map(|spec| name(spec)).collect();
    log.emit("start", json!({"mode":"daily","run_id":id,"tables":tables,
        "output":config.output.to_string(),"source":config.source.to_string(),"max_dates":config.max_dates,
        "max_seconds":config.max_seconds.unwrap_or(0),"file_rows":config.file_rows,"version":env!("CARGO_PKG_VERSION")}));
    let mut status = 0;
    match Source::open(config.source_store.clone(), &config.tables, false)
        .refresh()
        .await
    {
        Ok(pinned) => {
            let job = Job {
                config,
                log,
                pinned: &pinned,
                id: &id,
                clock: rt.clock.as_ref(),
                started,
            };
            for spec in &config.tables {
                if let Err(error) = job.derive(spec).await {
                    log.emit(
                        "table",
                        json!({"table":name(spec),"state":"failed","message":format!("{error:#}")}),
                    );
                    status = 1;
                }
            }
        }
        Err(error) => {
            log.emit("source_error", json!({"message":error.to_string()}));
            status = 1;
        }
    }
    log.emit(
        "done",
        json!({"mode":"daily","run_id":id,"exit":status,"seconds":rt.clock.monotonic()-started}),
    );
    status
}

#[cfg(test)]
mod tests;
