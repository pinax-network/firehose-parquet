//! Fault injection for the crash and rebuild tests (design §11): crash
//! points after each durable step of a run, and a decoder override, in debug
//! builds only.
//!
//! What a run must survive cannot be shown without making it happen: a
//! process that dies between two durable steps, and a release whose decoder
//! derives other rows than the one before. Both are asked for through the
//! environment, which a run reads once, before its first request
//! ([`Faults::read`]). Neither variable is a setting: they are not arguments
//! of the command and not in `.env.example`, and a release build never reads
//! them.
//!
//! **`FIREPARQ_DEBUG_FAULT=<point>:<table>`** aborts the process
//! (`std::process::abort`, no destructor and no flush, as a kill would) the
//! first time the run reaches `<point>` for `<table>`. The points, where
//! `<step>` is `start`, `append`, `whole`, `refill`, `seal` or `backfill`:
//!
//! - `crash-after-files-<step>`: the step's data files are written and
//!   closed, and its commit is not sent (for a `refill`: the low date's new
//!   files are there and its old files are still the active ones);
//! - `crash-after-commit-<step>`: the step's commit landed (after the
//!   `start` commit: `crash-after-commit-start`);
//! - `crash-before-seal`: the heads of the round are done, and the first
//!   seal of the table has not begun (between the append that closes a date
//!   and the date's seal);
//! - `crash-between-backfill`: a backfill date of a batch landed and the next
//!   date of the same batch, already derived, is not committed.
//!
//! **`FIREPARQ_DEBUG_DERIVE_DECODER=<table>:<version>:<rule>`** makes the run
//! behave as a later release would whose decoder of `<table>` has the
//! version `<version>` (above this release's) and one more rule, which drops
//! rows: `skip-zero-amount` (rows whose `amount` is `0`) or `skip-create`
//! (rows whose `call_type` is `CREATE`). A rule that changes rows is what
//! lets a test tell a date derived before the bump from one derived after
//! it; a version alone would change nothing a reader sees.
//!
//! A value that names no point, table or rule is refused before the run
//! starts: a test with a misspelt fault would otherwise pass without it.

use deltalake_core::arrow::array::{Array as _, BooleanArray, RecordBatch, StringArray};
use deltalake_core::arrow::buffer::BooleanBuffer;
use deltalake_core::arrow::compute::filter_record_batch;

use crate::scan::{Sink, SinkError};
use crate::tables::{ColumnType, TableSpec};
use crate::{ConfigError, Env};

/// The variable that names a crash point. `fireparq build` reads the same
/// name for its own points.
pub(crate) const FAULT_VARIABLE: &str = "FIREPARQ_DEBUG_FAULT";

/// The variable that overrides a table's decoder.
pub(crate) const DECODER_VARIABLE: &str = "FIREPARQ_DEBUG_DERIVE_DECODER";

/// The steps a crash point can name, as `commit::Step::kind` names them.
const STEPS: [&str; 6] = ["start", "append", "whole", "refill", "seal", "backfill"];

/// Where a run can be made to die.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Point<'a> {
    /// The files of a step of this kind are written, its commit is not sent.
    AfterFiles(&'a str),
    /// The commit of a step of this kind landed.
    AfterCommit(&'a str),
    /// Before the first seal of a table in a round.
    BeforeSeal,
    /// Between the commits of two backfill dates of one batch.
    BetweenBackfill,
}

impl Point<'_> {
    /// The point as `FIREPARQ_DEBUG_FAULT` names it.
    fn name(&self) -> String {
        match self {
            Point::AfterFiles(step) => format!("crash-after-files-{step}"),
            Point::AfterCommit(step) => format!("crash-after-commit-{step}"),
            Point::BeforeSeal => "crash-before-seal".to_owned(),
            Point::BetweenBackfill => "crash-between-backfill".to_owned(),
        }
    }
}

/// Every point a run has, by name.
fn points() -> Vec<String> {
    let mut points = Vec::new();
    for step in STEPS {
        points.push(Point::AfterFiles(step).name());
        points.push(Point::AfterCommit(step).name());
    }
    points.push(Point::BeforeSeal.name());
    points.push(Point::BetweenBackfill.name());
    points
}

/// A rule the decoder override adds: the rows it drops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rule {
    /// Drops the rows whose `amount` is `0`.
    SkipZeroAmount,
    /// Drops the rows whose `call_type` is `CREATE`.
    SkipCreate,
}

impl Rule {
    const ALL: [Rule; 2] = [Rule::SkipZeroAmount, Rule::SkipCreate];

    /// The rule as `FIREPARQ_DEBUG_DERIVE_DECODER` names it.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Rule::SkipZeroAmount => "skip-zero-amount",
            Rule::SkipCreate => "skip-create",
        }
    }

    /// The rule's name among a step's reject counts.
    pub(crate) const fn reject(self) -> &'static str {
        match self {
            Rule::SkipZeroAmount => "debug:skip-zero-amount",
            Rule::SkipCreate => "debug:skip-create",
        }
    }

    /// The column the rule reads and the value of the rows it drops.
    const fn drops(self) -> (&'static str, &'static str) {
        match self {
            Rule::SkipZeroAmount => ("amount", "0"),
            Rule::SkipCreate => ("call_type", "CREATE"),
        }
    }

    /// The rows of `rows` the rule keeps. A NULL is no match, so the row
    /// stays.
    fn keeps(self, rows: &RecordBatch) -> Result<BooleanArray, SinkError> {
        let (column, dropped) = self.drops();
        let values = rows
            .column_by_name(column)
            .and_then(|values| values.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                format!(
                    "the rule `{}` reads a string column `{column}`, which the rows lack",
                    self.name()
                )
            })?;
        let keeps = BooleanBuffer::collect_bool(values.len(), |row| {
            values.is_null(row) || values.value(row) != dropped
        });
        Ok(BooleanArray::new(keeps, None))
    }
}

/// A table's decoder as a later release would have it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Decoder {
    table: String,
    version: i64,
    rule: Rule,
}

/// The faults a run was asked for: none in a release build, and none unless
/// the environment names one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Faults {
    /// The crash point and the table it is for.
    crash: Option<(String, String)>,
    decoder: Option<Decoder>,
}

impl Faults {
    /// The faults `env` asks for, for a run that derives `tables`. Read
    /// once, before the run's first request; a release build reads nothing.
    ///
    /// A value that is not `<point>:<table>` or `<table>:<version>:<rule>`,
    /// or that names a point, table or rule the run does not have, a version
    /// that is not above the table's, or a rule that reads a column the table
    /// lacks, is a configuration error.
    pub(crate) fn read(env: Env<'_>, tables: &[&TableSpec]) -> Result<Self, ConfigError> {
        if !cfg!(debug_assertions) {
            return Ok(Self::default());
        }
        let set = |name: &str| env(name).filter(|value| !value.is_empty());
        let crash = set(FAULT_VARIABLE)
            .map(|value| crash_point(&value, tables))
            .transpose()?;
        let decoder = set(DECODER_VARIABLE)
            .map(|value| decoder(&value, tables))
            .transpose()?;
        Ok(Self { crash, decoder })
    }

    /// Whether the run was asked for a fault: what its `start` line shows.
    pub(crate) fn describe(&self) -> Option<serde_json::Value> {
        if self.crash.is_none() && self.decoder.is_none() {
            return None;
        }
        let crash = self
            .crash
            .as_ref()
            .map(|(point, table)| format!("{point}:{table}"));
        let decoder = self.decoder.as_ref().map(|decoder| {
            format!(
                "{}:{}:{}",
                decoder.table,
                decoder.version,
                decoder.rule.name()
            )
        });
        Some(serde_json::json!({"crash": crash, "decoder": decoder}))
    }

    /// The specification the run derives `spec`'s table by: `spec`, at the
    /// overridden decoder version when the override names the table.
    pub(crate) fn spec(&self, spec: &TableSpec) -> TableSpec {
        match &self.decoder {
            Some(decoder) if decoder.table == spec.name => TableSpec {
                decoder_version: decoder.version,
                ..*spec
            },
            _ => *spec,
        }
    }

    /// The rule the override adds to `table`'s decoder.
    pub(crate) fn rule(&self, table: &str) -> Option<Rule> {
        self.decoder
            .as_ref()
            .filter(|decoder| decoder.table == table)
            .map(|decoder| decoder.rule)
    }

    /// Whether the run is to die at `point` for `table`.
    fn fires(&self, point: Point<'_>, table: &str) -> bool {
        self.crash
            .as_ref()
            .is_some_and(|(at, of)| of == table && *at == point.name())
    }

    /// Dies here when the run was asked to: an abort, as a kill would end
    /// the process, with one line on stderr that says it was asked for.
    pub(crate) fn crash(&self, point: Point<'_>, table: &str) {
        if self.fires(point, table) {
            eprintln!("{FAULT_VARIABLE}: aborting at {}:{table}", point.name());
            std::process::abort();
        }
    }
}

/// The table of `name` among those the run derives.
fn table_of<'a>(
    name: &str,
    tables: &[&'a TableSpec],
    variable: &str,
) -> Result<&'a TableSpec, ConfigError> {
    tables
        .iter()
        .copied()
        .find(|table| table.name == name)
        .ok_or_else(|| {
            let derived: Vec<&str> = tables.iter().map(|table| table.name).collect();
            ConfigError(format!(
                "{variable} names the table `{name}`, which this run does not derive (it derives \
                 {})",
                derived.join(", ")
            ))
        })
}

/// `<point>:<table>`.
fn crash_point(value: &str, tables: &[&TableSpec]) -> Result<(String, String), ConfigError> {
    let known = points();
    let Some((point, table)) = value.split_once(':') else {
        return Err(ConfigError(format!(
            "{FAULT_VARIABLE} must be <point>:<table>, where <point> is one of {}",
            known.join(", ")
        )));
    };
    if !known.iter().any(|known| known == point) {
        return Err(ConfigError(format!(
            "{FAULT_VARIABLE} names the point `{point}`, which `fireparq derive` does not have: \
             its points are {}",
            known.join(", ")
        )));
    }
    table_of(table, tables, FAULT_VARIABLE)?;
    Ok((point.to_owned(), table.to_owned()))
}

/// `<table>:<version>:<rule>`.
fn decoder(value: &str, tables: &[&TableSpec]) -> Result<Decoder, ConfigError> {
    let rules: Vec<&str> = Rule::ALL.iter().map(|rule| rule.name()).collect();
    let shape = || {
        ConfigError(format!(
            "{DECODER_VARIABLE} must be <table>:<version>:<rule>, where <rule> is one of {}",
            rules.join(", ")
        ))
    };
    let mut parts = value.split(':');
    let (Some(table), Some(version), Some(rule), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(shape());
    };
    let spec = table_of(table, tables, DECODER_VARIABLE)?;
    let version: i64 = version.parse().map_err(|_| shape())?;
    if version <= spec.decoder_version {
        return Err(ConfigError(format!(
            "{DECODER_VARIABLE} gives `{table}` the decoder version {version}, which is not \
             above this release's {}: an override stands for a later release",
            spec.decoder_version
        )));
    }
    let rule = Rule::ALL
        .into_iter()
        .find(|known| known.name() == rule)
        .ok_or_else(shape)?;
    let (column, _) = rule.drops();
    if spec
        .column(column)
        .is_none_or(|column| column.ty != ColumnType::String)
    {
        return Err(ConfigError(format!(
            "{DECODER_VARIABLE}: the rule `{}` reads the column `{column}`, which `{table}` does \
             not have",
            rule.name()
        )));
    }
    Ok(Decoder {
        table: table.to_owned(),
        version,
        rule,
    })
}

/// A step's sink behind the rule of a decoder override: the rows the rule
/// drops never reach the files. Without a rule, the sink itself.
pub(crate) struct Ruled<S> {
    rule: Option<Rule>,
    sink: S,
    /// The rows dropped since the step's read began.
    dropped: u64,
}

impl<S> Ruled<S> {
    pub(crate) fn new(rule: Option<Rule>, sink: S) -> Self {
        Self {
            rule,
            sink,
            dropped: 0,
        }
    }

    /// The sink, and the rule with the rows it dropped.
    pub(crate) fn into_parts(self) -> (S, Option<(Rule, u64)>) {
        (self.sink, self.rule.map(|rule| (rule, self.dropped)))
    }
}

impl<S: Sink> Sink for Ruled<S> {
    async fn write(&mut self, rows: RecordBatch) -> Result<(), SinkError> {
        let Some(rule) = self.rule else {
            return self.sink.write(rows).await;
        };
        let kept = filter_record_batch(&rows, &rule.keeps(&rows)?)?;
        self.dropped += (rows.num_rows() - kept.num_rows()) as u64;
        // A sink is never given an empty batch.
        if kept.num_rows() == 0 {
            return Ok(());
        }
        self.sink.write(kept).await
    }

    async fn restart(&mut self) -> Result<(), SinkError> {
        self.dropped = 0;
        self.sink.restart().await
    }
}

#[cfg(test)]
mod tests;
