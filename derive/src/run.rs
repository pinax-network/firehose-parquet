//! A run (design §6, §7): rounds of work until nothing is left to do or the
//! time budget is spent, the lines it prints, and the exit status.
//!
//! [`execute`] starts where [`crate::run_with`] ends: the configuration is
//! checked, the stores are built, the `start` line is out and nothing has
//! been requested yet.
//!
//! A run is a loop of rounds, because the two things it serves pull apart: a
//! table's head should follow the source within minutes, and a backfill or a
//! rebuild after a decoder fix takes hours. So no round does more than one
//! batch of backfill per table, and every round starts over at the head. A
//! round:
//!
//! 1. pins the source ([`Source::refresh`]: `blocks` first), which fixes the
//!    frontier and the dates for everything the round does;
//! 2. admits each table ([`plan::admit`]): its source tables exist, the
//!    table is opened or created, and it is refused when a newer release
//!    wrote it, when its source is another lake, or when its head lies
//!    outside the pinned blocks. A table that holds nothing yet adopts a
//!    recreated `blocks` by itself, once a run: a table another run, reading
//!    another lake, adopted away from it since is refused (`source_changed`);
//! 3. brings every table's head to the frontier ([`plan::heads`]), before
//!    any refill, seal or backfill of any table;
//! 4. derives again the low date whose source blocks now start below the
//!    first block it was derived from ([`plan::refill`]), one date at a time;
//! 5. seals the closed dates that still hold incremental pieces
//!    ([`plan::seals`]);
//! 6. derives one batch of each table's backfill ([`plan::backfill`]): up to
//!    `--concurrency` dates at once, committed strictly newest first, so the
//!    table's region stays one range whatever fails.
//!
//! Tables whose next step reads the same blocks of the same source tables
//! share one read of them ([`scan::derive_all`]): the tables of the
//! protocols tier, which all read `logs` and move together, read a date
//! once where each would read it for itself. Within each of the steps 3 to
//! 6 the first table with work left leads, and the tables whose next step
//! reads what its does are read for with it; each then commits to its own
//! log, in the tables' order by default. Protocols backfills may overlap
//! those independent commits within one date. A table that shares no read,
//! as each core transfer table (one reads `logs`, the other `calls`), takes its steps
//! before the next table's. What the shared read itself finds wrong fails
//! the step for every table of it; rows one table cannot derive fail that
//! table's step alone.
//!
//! The run ends when a round committed nothing, when the time budget is
//! spent, or when no table is left to work on. The budget is asked before
//! each date is started, a head's as much as a refill's or a backfill's; a
//! date that was started is finished and committed. `--max-dates` caps a
//! table's refills and backfill dates together.
//!
//! What goes wrong stays with its table. A table that is refused, or whose
//! head or seal fails, takes no further part in the run and the others go
//! on. A refill or a backfill date that fails stops only that table's
//! backfill (`backfill_blocked`): the dates below the low date cannot commit
//! before it, and the head is never held back by it. A step whose
//! precondition no longer holds is a conflict: another run did the work, the
//! table's round ends, and the next round reads the table again.
//!
//! The lines (design §7), all sorted and redacted by the logger: `date` for
//! every commit; `conflict`, `inconsistency`, `refused`, `source_unsupported`,
//! `source_behind`, `source_changed`, `source_adopted`, `checkpoint_error`
//! and `date_error` as they happen; one `table` line per table at the end;
//! `done`.
//!
//! The exit status is 0 only if every table ended `ok` (its head at or past
//! the frontier the first round pinned), `skipped` (the default selection,
//! and the lake has no table to derive it from) or in a `conflict` (another
//! run is ahead). Anything else is 1: a refusal, a failure, a seal that was
//! not a pure rewrite, a blocked backfill, or a head the budget left short of
//! the first frontier. A table line that is not `ok`, `skipped` or `conflict`
//! says which. A spent budget or a `--max-dates` cap with backfill or a
//! refill left is still 0 (the `table` line's `backfill_remaining_dates` and
//! `refill_pending` say what is left): nothing is alerted on but the age of
//! the last successful run.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Datelike as _, NaiveDate, Timelike as _};
use firehose_parquet::job::clock::Clock;
use firehose_parquet::job::log::Logger;
use futures::stream::{self, StreamExt};
use serde_json::{json, Map, Value};

use crate::commit::{self, Checkpoint, Context, Outcome};
use crate::fault::{Faults, Point, Rule, Ruled};
use crate::plan::{self, Planned, Refusal, Verdict};
use crate::scan::{self, Derived, ScanError, BATCH_ROWS};
use crate::source::{Pinned, Source, SourceError, Unsupported};
use crate::table::{Output, Progress, SourceIdentity, Table, TableError};
use crate::tables::{TableSpec, Tier};
use crate::writer::{delete_files, FileWriter, Written};
use crate::{Config, Runtime};

/// How a table ended the run: the `state` of its `table` line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// Its head is at or past the frontier the first round pinned, and
    /// nothing went wrong.
    Ok,
    /// The lake has no table to derive it from, and it was not asked for by
    /// name.
    Skipped,
    /// Another run is ahead of this one.
    Conflict,
    /// The table or its source is not one this run may write or derive
    /// from. Running again does not clear it.
    Refused,
    /// Something failed, or the head did not reach the first frontier.
    Failed,
}

impl State {
    const fn label(self) -> &'static str {
        match self {
            State::Ok => "ok",
            State::Skipped => "skipped",
            State::Conflict => "conflict",
            State::Refused => "refused",
            State::Failed => "failed",
        }
    }

    /// Whether a run whose every table ended so exits 0.
    const fn succeeded(self) -> bool {
        matches!(self, State::Ok | State::Skipped | State::Conflict)
    }
}

/// One table of the run.
struct Work {
    /// The table's specification, at the decoder version the run derives it
    /// by.
    spec: TableSpec,
    /// The rule a debug decoder override adds.
    rule: Option<Rule>,
    /// The table's handle, once it was opened or created.
    table: Option<Table>,
    /// The table's progress as the run last read or wrote it.
    progress: Option<Progress>,
    /// Why the table takes no further part in the run.
    ended: Option<(State, String)>,
    /// Why the table's part in the round at hand is over: another run
    /// committed first. Forgotten when the next round starts.
    conflict: Option<String>,
    /// A reason to exit 1 that does not stop the table: a seal that was not
    /// a pure rewrite, a blocked backfill.
    flaw: Option<String>,
    /// The date the table's backfill stopped at, and why.
    backfill_blocked: Option<(NaiveDate, String)>,
    /// The commits of date steps the run made to the table.
    dates_committed: u64,
    /// The dates the run backfilled or refilled, which `--max-dates` caps.
    backfilled: u64,
    /// Whether the run adopted a source for the table. It does so once: a
    /// table it would adopt again was adopted away by another run, which
    /// reads another lake.
    adopted: bool,
}

impl Work {
    fn new(spec: TableSpec, rule: Option<Rule>) -> Self {
        Self {
            spec,
            rule,
            table: None,
            progress: None,
            ended: None,
            conflict: None,
            flaw: None,
            backfill_blocked: None,
            dates_committed: 0,
            backfilled: 0,
            adopted: false,
        }
    }

    /// Whether the table still takes part in the round at hand.
    fn active(&self) -> bool {
        self.ended.is_none() && self.conflict.is_none()
    }

    /// Takes the table out of the run.
    fn end(&mut self, state: State, reason: impl Into<String>) {
        if self.ended.is_none() {
            self.ended = Some((state, reason.into()));
        }
    }

    /// The table's handle. A table that is still active was opened when it
    /// was admitted.
    fn table(&mut self) -> &mut Table {
        self.table.as_mut().expect("an admitted table is open")
    }
}

/// What one step derived and wrote, not committed yet.
struct Computed {
    written: Written,
    derived: Derived,
    /// The rows a debug rule dropped.
    dropped: Option<(Rule, u64)>,
}

/// What a read left for one of its tables: its files, or why it has none.
/// An error of the read itself is every table's, so it is shared.
type Shared = Result<Computed, Arc<ScanError>>;

/// One table of a read: its specification, the rule a debug override adds,
/// and the writer of its files.
struct Share {
    spec: TableSpec,
    rule: Option<Rule>,
    writer: FileWriter,
}

/// A stage of a round whose steps are derived and committed one after the
/// other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Heads,
    Refill,
    Seals,
}

/// A table's part in one date of a backfill batch.
enum Slot {
    /// The table started no date below one whose writer could not be made.
    NotStarted,
    /// Its writer could not be made.
    Failed(Arc<ScanError>),
    /// It is read for: its place among the tables of the date's read.
    Reading(usize),
}

/// Poll at most `limit` independent table commits (or cleanups) at a time.
/// Never short-circuit on success or failure: all the tables of this date
/// must finish before any of them may commit the next older date.
async fn finish_date(
    commits: impl Iterator<Item = impl Future<Output = bool>>,
    limit: usize,
) -> bool {
    let mut pending = stream::iter(commits).buffer_unordered(limit);
    let mut worked = false;
    while let Some(landed) = pending.next().await {
        worked |= landed;
    }
    worked
}

/// Derives the blocks `read` of every table of `shares` in one read of the
/// source, each into its writer's files, and ends them. The result has one
/// entry per table, in their order. A table that failed has nothing left:
/// what was written of it is deleted.
///
/// It owns all it needs, so the dates of a backfill batch run as tasks of
/// their own while the run holds the tables.
async fn derive_date(
    source: Source,
    pinned: Arc<Pinned>,
    shares: Vec<Share>,
    read: scan::Step,
) -> Vec<Shared> {
    let specs: Vec<TableSpec> = shares.iter().map(|share| share.spec).collect();
    let mut sinks: Vec<Ruled<FileWriter>> = shares
        .into_iter()
        .map(|share| Ruled::new(share.rule, share.writer))
        .collect();
    let derived = scan::derive_all(&source, &pinned, &specs, read, BATCH_ROWS, &mut sinks).await;
    let mut computed = Vec::with_capacity(sinks.len());
    match derived {
        Ok(derived) => {
            for (derived, sink) in derived.into_iter().zip(sinks) {
                let (writer, dropped) = sink.into_parts();
                computed.push(match derived {
                    Ok(derived) => match writer.finish().await {
                        Ok(written) => Ok(Computed {
                            written,
                            derived,
                            dropped,
                        }),
                        Err(error) => Err(Arc::new(ScanError::Sink(Box::new(error)))),
                    },
                    Err(error) => {
                        writer.abort().await;
                        Err(Arc::new(error))
                    }
                });
            }
        }
        Err(error) => {
            let error = Arc::new(error);
            for sink in sinks {
                sink.into_parts().0.abort().await;
                computed.push(Err(Arc::clone(&error)));
            }
        }
    }
    computed
}

/// The tables, from `lead` on, whose next step of `plans` reads what
/// `lead`'s does: the same blocks of the same source tables. `lead` is the
/// first of them, and has a next step.
fn sharing<'a>(
    works: &[Work],
    lead: usize,
    next: impl Fn(usize) -> Option<&'a [Planned]>,
) -> Vec<usize> {
    let reads = |at: usize| -> Option<Vec<scan::Step>> {
        next(at).map(|steps| steps.iter().map(|step| step.read).collect())
    };
    let wanted = reads(lead);
    let (driver, lookup) = (works[lead].spec.driver, works[lead].spec.lookup);
    (lead..works.len())
        .filter(|&at| {
            let spec = &works[at].spec;
            reads(at) == wanted && spec.driver == driver && spec.lookup == lookup
        })
        .collect()
}

/// `micros` since the epoch as `YYYY-MM-DDTHH:MM:SSZ`, with the fraction of
/// a second only when there is one.
fn timestamp(micros: i64) -> Option<String> {
    let moment = DateTime::from_timestamp_micros(micros)?;
    let mut text = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        moment.year(),
        moment.month(),
        moment.day(),
        moment.hour(),
        moment.minute(),
        moment.second()
    );
    let fraction = micros.rem_euclid(1_000_000);
    if fraction != 0 {
        text.push_str(&format!(".{fraction:06}"));
    }
    text.push('Z');
    Some(text)
}

/// What a `source_unsupported` line says of a rule of the source contract
/// that is broken.
fn unsupported(table: Option<&str>, refusal: &Unsupported) -> Value {
    json!({
        "table": table,
        "source_table": refusal.table,
        "date": refusal.date.map(|date| date.to_string()),
        "rule": refusal.rule(),
        "files": refusal.files(),
        "cause": refusal.cause(),
        "message": refusal.to_string(),
    })
}

/// The run's state that is not one table's.
struct Run<'a> {
    config: &'a Config,
    clock: Arc<dyn Clock>,
    log: &'a Logger,
    faults: &'a Faults,
    source: Source,
    output: Output,
    /// The clock's reading when the run started.
    started: f64,
    /// A date was not started because the time budget was spent.
    budget_exhausted: bool,
}

impl Run<'_> {
    fn seconds_since(&self, began: f64) -> f64 {
        ((self.clock.monotonic() - began) * 1000.0).round() / 1000.0
    }

    /// Whether the time budget is spent, asked before a date is started.
    /// Once it is, the run starts no other date.
    fn out_of_time(&mut self) -> bool {
        let spent = self.config.max_seconds.is_some_and(|budget| {
            // A budget of more seconds than a float counts exactly is no
            // budget anyone waits for.
            self.clock.monotonic() - self.started >= budget as f64
        });
        self.budget_exhausted |= spent;
        spent
    }

    /// A table that cannot be opened, created or read: refused when it is
    /// not one this run may write, failed otherwise.
    fn table_error(&self, work: &mut Work, error: &TableError) {
        match error.refusal() {
            Some(refusal) => {
                self.log.emit(
                    "refused",
                    json!({
                        "table": work.spec.name,
                        "reason": refusal.rule(),
                        "message": error.to_string(),
                    }),
                );
                work.end(State::Refused, error.to_string());
            }
            None => work.end(State::Failed, error.to_string()),
        }
    }

    /// The source could not be pinned: it breaks its contract or cannot be
    /// read, and no table can be derived from it.
    fn source_failed(&self, error: &SourceError, works: &mut [Work]) {
        let state = match error.refusal() {
            Some(refusal) => {
                self.log
                    .emit("source_unsupported", unsupported(None, refusal));
                State::Refused
            }
            None => State::Failed,
        };
        for work in works {
            work.end(state, error.to_string());
        }
    }

    fn conflict(&self, work: &mut Work, step: Option<&Planned>, fields: Value, reason: String) {
        let mut line = match fields {
            Value::Object(fields) => fields,
            _ => Map::new(),
        };
        line.insert("table".into(), json!(work.spec.name));
        line.insert("reason".into(), json!(reason));
        if let Some(step) = step {
            line.insert("date".into(), json!(step.date().to_string()));
            line.insert("kind".into(), json!(step.kind()));
        }
        self.log.emit("conflict", Value::Object(line));
        work.conflict = Some(reason);
    }

    /// A table [`plan::admit`] keeps out of the round.
    fn refuse(&self, work: &mut Work, refusal: Refusal) {
        let table = work.spec.name;
        match refusal {
            Refusal::DecoderVersionAhead {
                table: version,
                release,
            } => {
                let message = format!(
                    "the table `{table}` was written at decoder version {version} and this \
                     release derives it at {release}: an older release must not write it. Run \
                     the release that wrote the table, or a later one"
                );
                self.log.emit(
                    "refused",
                    json!({
                        "table": table,
                        "reason": "decoder_version_ahead",
                        "table_version": version,
                        "release_version": release,
                        "message": message,
                    }),
                );
                work.end(State::Refused, message);
            }
            Refusal::OtherSource(mismatch) => {
                let message = format!("the table `{table}` is refused: {mismatch}");
                self.log.emit(
                    "refused",
                    json!({"table": table, "reason": "source", "message": message}),
                );
                work.end(State::Refused, message);
            }
            Refusal::SourceChanged {
                recorded,
                found,
                head,
            } => {
                let message = format!(
                    "the source's `blocks` table is another Delta table (id {found}) than the \
                     one `{table}` was derived from (id {recorded}): the lake was rebuilt, or \
                     `--source` names another lake of the same chain. `--adopt-source` accepts \
                     it when the new lake holds the table's head block {head}"
                );
                self.log.emit(
                    "source_changed",
                    json!({
                        "table": table,
                        "recorded": recorded,
                        "found": found,
                        "message": message,
                    }),
                );
                work.end(State::Refused, message);
            }
            Refusal::SourceBehind {
                head,
                first,
                frontier,
            } => {
                let message = format!(
                    "the head of `{table}` is block {head}, and the source holds blocks {first} \
                     to {frontier}: the source is behind the table, or is not the lake the \
                     table was derived from (a stale copy, a restored or rebuilt lake). Nothing \
                     was committed; give `--source` the lake the table was derived from"
                );
                self.log.emit(
                    "source_behind",
                    json!({
                        "table": table,
                        "head": head,
                        "first": first,
                        "frontier": frontier,
                        "message": message,
                    }),
                );
                work.end(State::Refused, message);
            }
            Refusal::StalePin {
                head,
                pinned,
                frontier,
            } => {
                let reason = format!(
                    "the head of `{table}` is block {head}, above the source frontier {pinned} \
                     this round pinned: another run, which read the source later, is ahead"
                );
                let fields = json!({"head": head, "pinned": pinned, "frontier": frontier});
                self.conflict(work, None, fields, reason);
            }
        }
    }

    /// Step 2 of a round for one table: whether the source can feed it, its
    /// handle, its progress, and the refusals in their order. Returns
    /// whether a commit landed (the adoption of a new source).
    async fn admit(&self, work: &mut Work, pinned: &Pinned, context: &Context) -> bool {
        let name = work.spec.name;
        match self.source.require(&work.spec) {
            Ok(()) => {}
            Err(SourceError::Missing { table }) if !self.config.tables_named => {
                work.end(
                    State::Skipped,
                    format!(
                        "the source has no `{table}` table, which `{name}` is derived from: the \
                         lake was built without it"
                    ),
                );
                return false;
            }
            Err(error) => {
                work.end(State::Failed, error.to_string());
                return false;
            }
        }
        let opened = match &mut work.table {
            Some(table) => table.refresh().await,
            None => {
                let found = match self.output.open(&work.spec).await {
                    Ok(Some(table)) => Ok(table),
                    Ok(None) => {
                        let source = SourceIdentity::of(pinned);
                        self.output.create(&work.spec, &source).await
                    }
                    Err(error) => Err(error),
                };
                found.map(|table| work.table = Some(table))
            }
        };
        if let Err(error) = opened {
            self.table_error(work, &error);
            return false;
        }
        let read = async {
            let table = work.table();
            let progress = table.progress().await?;
            Ok((progress, table.source_mismatch(pinned)?))
        };
        let (progress, mismatch) = match read.await {
            Ok(read) => read,
            Err(error) => {
                self.table_error(work, &error);
                return false;
            }
        };
        work.progress = progress;
        let release = work.spec.decoder_version;
        let adopt_source = self.config.adopt_source;
        match plan::admit(
            &pinned.dates,
            release,
            progress,
            mismatch.as_ref(),
            adopt_source,
        ) {
            Verdict::Admitted { adopt: None } => false,
            Verdict::Admitted {
                adopt: Some(adoption),
            } => self.adopt(work, context, &adoption).await,
            Verdict::PinAgain { head, .. } => {
                // Whether this round's pin is stale or the source is behind
                // shows only on a second pin.
                match self.source.refresh().await {
                    Ok(again) => {
                        let refusal = plan::above_frontier(head, &pinned.dates, &again.dates);
                        self.refuse(work, refusal);
                    }
                    Err(error) => work.end(State::Failed, error.to_string()),
                }
                false
            }
            Verdict::Refused(refusal) => {
                self.refuse(work, refusal);
                false
            }
        }
    }

    /// Records the source the run was told to adopt, or the source of a
    /// table that holds nothing yet (design §3.9).
    async fn adopt(&self, work: &mut Work, context: &Context, adoption: &plan::Adoption) -> bool {
        let name = work.spec.name;
        let plan::Adoption {
            recorded,
            source,
            unbound,
        } = adoption;
        let reason = if *unbound {
            "the table holds nothing yet: no commit derived anything into it, so it is bound to \
             no lake and takes the source's `blocks` table as its own"
        } else {
            "`--adopt-source` was given, and the new lake holds the table's head block"
        };
        // A second adoption in one run: another run adopted the table away
        // since, from another lake. Adopting it back would only start the
        // two over again.
        if work.adopted {
            let message = format!(
                "the table `{name}` records the source table id {recorded}, after this run \
                 adopted {source} for it: another run, reading another lake of the same chain, \
                 adopted it in between. Two runs derive into one output root from different \
                 lakes: give each its own `--output`"
            );
            self.log.emit(
                "source_changed",
                json!({
                    "table": name,
                    "recorded": recorded,
                    "found": source,
                    "message": message,
                }),
            );
            work.end(State::Refused, message);
            return false;
        }
        let planned = work.progress;
        match commit::adopt(context, work.table(), recorded, source, planned).await {
            Ok(Outcome::Landed(landed)) => {
                work.adopted = true;
                self.log.emit(
                    "source_adopted",
                    json!({
                        "table": name,
                        "recorded": recorded,
                        "source": source,
                        "reason": reason,
                        "delta_version": landed.version,
                    }),
                );
                self.checkpoint(name, landed.version, &landed.checkpoint);
                true
            }
            Ok(Outcome::Conflict(conflict)) => {
                let fields = json!({"attempts": conflict.attempts});
                self.conflict(work, None, fields, conflict.reason);
                false
            }
            Ok(Outcome::Unknown(unknown)) => {
                work.end(State::Failed, unknown.to_string());
                false
            }
            Err(error) => {
                work.end(State::Failed, error.to_string());
                false
            }
        }
    }

    fn checkpoint(&self, table: &str, version: u64, checkpoint: &Checkpoint) {
        if let Checkpoint::Failed(error) = checkpoint {
            self.log.emit(
                "checkpoint_error",
                json!({"table": table, "delta_version": version, "error": error}),
            );
        }
    }

    /// A date that could not be derived: `source_unsupported` when the
    /// source breaks its contract, `date_error` otherwise. Returns the
    /// reason.
    fn date_failed(&self, table: &str, step: &Planned, error: &ScanError, began: f64) -> String {
        let reason = error.to_string();
        match error.refusal() {
            Some(refusal) => {
                let mut line = unsupported(Some(table), refusal);
                // The date of the step, also when the rule is about the
                // whole table.
                line["date"] = json!(step.date().to_string());
                line["kind"] = json!(step.kind());
                self.log.emit("source_unsupported", line);
            }
            None => self.date_error(table, step, &reason, began),
        }
        reason
    }

    fn date_error(&self, table: &str, step: &Planned, error: &str, began: f64) {
        self.log.emit(
            "date_error",
            json!({
                "table": table,
                "date": step.date().to_string(),
                "kind": step.kind(),
                "error": error,
                "seconds": self.seconds_since(began),
            }),
        );
    }

    /// The writer of a step's files.
    fn writer(&self, work: &mut Work, step: &Planned) -> Result<FileWriter, ScanError> {
        let file_rows = self.config.file_rows;
        FileWriter::new(work.table(), step.date(), step.files_kind(), file_rows)
            .map_err(|error| ScanError::Sink(Box::new(error)))
    }

    /// Derives one step of each table of `members` in one read of the
    /// source, on the run's own task: `steps[n]` is the step of the table
    /// `members[n]`, and they all read the same blocks. One result per
    /// table, in their order. A table whose writer cannot be made has no
    /// part in the read.
    async fn compute(
        &self,
        works: &mut [Work],
        members: &[usize],
        steps: &[Planned],
        pinned: &Arc<Pinned>,
    ) -> Vec<Shared> {
        let mut results: Vec<Option<Shared>> = members.iter().map(|_| None).collect();
        let mut shares = Vec::new();
        let mut read_for = Vec::new();
        for (nth, (&at, step)) in members.iter().zip(steps).enumerate() {
            let work = &mut works[at];
            match self.writer(work, step) {
                Ok(writer) => {
                    shares.push(Share {
                        spec: work.spec,
                        rule: work.rule,
                        writer,
                    });
                    read_for.push(nth);
                }
                Err(error) => results[nth] = Some(Err(Arc::new(error))),
            }
        }
        if let Some(step) = steps.first().filter(|_| !shares.is_empty()) {
            let (source, pinned) = (self.source.clone(), Arc::clone(pinned));
            let derived = derive_date(source, pinned, shares, step.read).await;
            for (nth, derived) in read_for.into_iter().zip(derived) {
                results[nth] = Some(derived);
            }
        }
        results
            .into_iter()
            .map(|result| {
                result.unwrap_or_else(|| {
                    Err(Arc::new(ScanError::Internal(
                        "a table of a read has no result".to_owned(),
                    )))
                })
            })
            .collect()
    }

    /// A refill or a backfill date that could not be derived: the dates
    /// below the low date wait for it, and the run says why. The head goes
    /// on.
    fn block_backfill(&self, work: &mut Work, step: &Planned, error: &ScanError, began: f64) {
        let reason = self.date_failed(work.spec.name, step, error, began);
        work.flaw.get_or_insert(format!(
            "the backfill is blocked at {}: {reason}",
            step.date()
        ));
        work.backfill_blocked = Some((step.date(), reason));
    }

    /// Derives and commits the steps of one stage: `plans[n]` are the steps
    /// of `works[n]`, in the order it takes them. Returns whether a commit
    /// landed.
    ///
    /// The first table with a step left leads, and the tables whose next
    /// step reads the same blocks of the same source tables share its read,
    /// then commit one after the other. So a table that shares no read
    /// takes all its steps before the next table's. A table whose step
    /// failed or whose commit did not land takes no further step of the
    /// stage: its part in the round is over (a conflict), it is out of the
    /// run (a head or a seal), or its backfill is blocked (a refill).
    async fn steps(
        &mut self,
        stage: Stage,
        works: &mut [Work],
        mut plans: Vec<VecDeque<Planned>>,
        pinned: &Arc<Pinned>,
        context: &Context,
    ) -> bool {
        let mut worked = false;
        while let Some(lead) = plans.iter().position(|plan| !plan.is_empty()) {
            if self.out_of_time() {
                break;
            }
            let members = sharing(works, lead, |at| {
                plans[at].front().map(std::slice::from_ref)
            });
            let steps: Vec<Planned> = members
                .iter()
                .filter_map(|&at| plans[at].pop_front())
                .collect();
            if stage == Stage::Seals {
                for &at in &members {
                    self.faults.crash(Point::BeforeSeal, works[at].spec.name);
                }
            }
            let began = self.clock.monotonic();
            let computed = self.compute(works, &members, &steps, pinned).await;
            let read = self.clock.monotonic() - began;
            for (nth, ((at, step), computed)) in
                members.into_iter().zip(steps).zip(computed).enumerate()
            {
                let work = &mut works[at];
                // A table's time is the read's and its own commit's, not the
                // commits of the tables before it.
                let began = if nth == 0 {
                    began
                } else {
                    self.clock.monotonic() - read
                };
                let landed = match computed {
                    Ok(computed) => self.commit(work, context, &step, computed, began).await,
                    Err(error) if stage == Stage::Refill => {
                        self.block_backfill(work, &step, &error, began);
                        false
                    }
                    Err(error) => {
                        let reason = self.date_failed(work.spec.name, &step, &error, began);
                        work.end(State::Failed, reason);
                        false
                    }
                };
                if landed {
                    worked = true;
                    if stage == Stage::Refill {
                        work.backfilled += 1;
                    }
                } else {
                    plans[at].clear();
                }
            }
        }
        worked
    }

    /// Commits what a step wrote and reports it. Returns whether the commit
    /// landed.
    async fn commit(
        &self,
        work: &mut Work,
        context: &Context,
        step: &Planned,
        computed: Computed,
        began: f64,
    ) -> bool {
        let name = work.spec.name;
        let Computed {
            written,
            derived,
            dropped,
        } = computed;
        self.faults.crash(Point::AfterFiles(step.kind()), name);
        match commit::commit(context, work.table(), &step.commit, &written).await {
            Ok(Outcome::Landed(landed)) => {
                work.progress = landed.progress.or(work.progress);
                work.dates_committed += 1;
                let mut rejected: Map<String, Value> = derived
                    .counters
                    .rejected
                    .iter()
                    .map(|(reason, rows)| ((*reason).to_owned(), json!(rows)))
                    .collect();
                if let Some((rule, rows)) = dropped {
                    rejected.insert(rule.reject().to_owned(), json!(rows));
                }
                self.log.emit(
                    "date",
                    json!({
                        "table": name,
                        "date": step.date().to_string(),
                        "kind": step.kind(),
                        "rows": written.rows,
                        "files": written.files.len(),
                        "files_removed": landed.files_removed,
                        "rows_removed": landed.rows_removed,
                        "data_change": landed.data_change,
                        "blocks": [step.read.after + 1, step.read.through],
                        "candidates": derived.counters.candidates,
                        "rejected": rejected,
                        "delta_version": landed.version,
                        "attempts": landed.attempts,
                        "recovered": landed.recovered,
                        "reads": derived.attempts,
                        "seconds": self.seconds_since(began),
                    }),
                );
                if let Some(inconsistency) = &landed.inconsistency {
                    self.log.emit(
                        "inconsistency",
                        json!({
                            "table": name,
                            "date": inconsistency.date.to_string(),
                            "rows_removed": inconsistency.rows_removed,
                            "rows_written": inconsistency.rows_written,
                            "files_removed": inconsistency.files_removed,
                            "file": inconsistency.file,
                            "delta_version": landed.version,
                            "message": inconsistency.to_string(),
                        }),
                    );
                    work.flaw.get_or_insert(inconsistency.to_string());
                }
                self.checkpoint(name, landed.version, &landed.checkpoint);
                self.faults.crash(Point::AfterCommit(step.kind()), name);
                true
            }
            Ok(Outcome::Conflict(conflict)) => {
                let fields = json!({
                    "attempts": conflict.attempts,
                    "files_deleted": conflict.files_deleted,
                    "files_kept": conflict.files_kept,
                });
                self.conflict(work, Some(step), fields, conflict.reason);
                false
            }
            Ok(Outcome::Unknown(unknown)) => {
                let reason = unknown.to_string();
                self.date_error(name, step, &reason, began);
                work.end(State::Failed, reason);
                false
            }
            Err(error) => {
                let reason = error.to_string();
                self.date_error(name, step, &reason, began);
                work.end(State::Failed, reason);
                false
            }
        }
    }

    /// Step 3 of a round: every table's head, up to the pinned frontier.
    async fn heads(&mut self, works: &mut [Work], pinned: &Arc<Pinned>, context: &Context) -> bool {
        let plans = works
            .iter()
            .map(|work| {
                if !work.active() {
                    return VecDeque::new();
                }
                plan::heads(&pinned.dates, work.spec.decoder_version, work.progress).into()
            })
            .collect();
        self.steps(Stage::Heads, works, plans, pinned, context)
            .await
    }

    /// The cap `--max-dates` leaves of a table's refills and backfill dates
    /// in this run; none without a cap.
    fn allowance(&self, work: &Work) -> Option<u64> {
        self.config
            .max_dates
            .map(|cap| cap.saturating_sub(work.backfilled))
    }

    /// Step 4 of a round: the refill of each table's low date, when the
    /// source's blocks of it start below the first block it was derived
    /// from. It counts as a date of the backfill: against `--max-dates`,
    /// after the time budget is asked, and a refill whose date cannot be
    /// derived blocks the backfill below it (the head goes on).
    async fn refill(
        &mut self,
        works: &mut [Work],
        pinned: &Arc<Pinned>,
        context: &Context,
    ) -> bool {
        let plans = works
            .iter()
            .map(|work| {
                let due = work.active()
                    && work.backfill_blocked.is_none()
                    && self.allowance(work) != Some(0);
                let release = work.spec.decoder_version;
                due.then(|| plan::refill(&pinned.dates, release, work.progress))
                    .flatten()
                    .into_iter()
                    .collect()
            })
            .collect();
        self.steps(Stage::Refill, works, plans, pinned, context)
            .await
    }

    /// Step 5 of a round: every table's seals, newest first.
    async fn seals(&mut self, works: &mut [Work], pinned: &Arc<Pinned>, context: &Context) -> bool {
        let mut plans = Vec::with_capacity(works.len());
        for work in works.iter_mut() {
            if !work.active() {
                plans.push(VecDeque::new());
                continue;
            }
            let release = work.spec.decoder_version;
            plans.push(match work.table().files() {
                Ok(files) => plan::seals(&pinned.dates, release, work.progress, &files).into(),
                Err(error) => {
                    self.table_error(work, &error);
                    VecDeque::new()
                }
            });
        }
        self.steps(Stage::Seals, works, plans, pinned, context)
            .await
    }

    /// Step 6 of a round: one batch of every table's backfill, the dates
    /// derived at once and committed newest first. The tables whose batches
    /// read the same blocks, date for date, share the reads.
    async fn backfill(
        &mut self,
        works: &mut [Work],
        pinned: &Arc<Pinned>,
        context: &Context,
    ) -> bool {
        let mut batches: Vec<Vec<Planned>> = works
            .iter()
            .map(|work| {
                if !work.active() || work.backfill_blocked.is_some() {
                    return Vec::new();
                }
                plan::backfill(
                    &pinned.dates,
                    work.spec.decoder_version,
                    work.progress,
                    self.config.concurrency,
                    self.allowance(work),
                )
                .batch
            })
            .collect();
        let mut worked = false;
        while let Some(lead) = batches.iter().position(|batch| !batch.is_empty()) {
            let members = sharing(works, lead, |at| {
                Some(batches[at].as_slice()).filter(|batch| !batch.is_empty())
            });
            let batch: Vec<Vec<Planned>> = members
                .iter()
                .map(|&at| std::mem::take(&mut batches[at]))
                .collect();
            worked |= self
                .backfill_batch(works, &members, &batch, pinned, context)
                .await;
        }
        worked
    }

    /// One batch of the backfill of the tables `members`, which read the
    /// same blocks: `batch[n]` are the steps of the table `members[n]`,
    /// newest date first. Every date is read once for all of them.
    async fn backfill_batch(
        &mut self,
        works: &mut [Work],
        members: &[usize],
        batch: &[Vec<Planned>],
        pinned: &Arc<Pinned>,
        context: &Context,
    ) -> bool {
        // The reads are the first table's: every table's are the same.
        let Some(reads) = batch.first() else {
            return false;
        };

        // Every date of the batch at once. A table whose writer cannot be
        // made starts no date below that one.
        let mut starting = vec![true; members.len()];
        let mut started = Vec::new();
        for (date, lead) in reads.iter().enumerate() {
            if self.out_of_time() || !starting.contains(&true) {
                break;
            }
            let began = self.clock.monotonic();
            let mut slots = Vec::with_capacity(members.len());
            let mut shares = Vec::new();
            for (nth, &at) in members.iter().enumerate() {
                if !starting[nth] {
                    slots.push(Slot::NotStarted);
                    continue;
                }
                let work = &mut works[at];
                match self.writer(work, &batch[nth][date]) {
                    Ok(writer) => {
                        slots.push(Slot::Reading(shares.len()));
                        shares.push(Share {
                            spec: work.spec,
                            rule: work.rule,
                            writer,
                        });
                    }
                    Err(error) => {
                        slots.push(Slot::Failed(Arc::new(error)));
                        starting[nth] = false;
                    }
                }
            }
            let read_for = shares.len();
            let task = (read_for > 0).then(|| {
                let (source, pinned) = (self.source.clone(), Arc::clone(pinned));
                tokio::spawn(derive_date(source, pinned, shares, lead.read))
            });
            started.push((began, slots, read_for, task));
        }

        // Only tables with separate logs can commit concurrently. Once one
        // of a table's dates did not land, none below it may: what they
        // wrote is deleted.
        let limit = match self.config.tier {
            Tier::Protocols => self.config.commit_concurrency,
            Tier::Core => 1,
        };
        let of_table = |nth: usize| {
            started
                .iter()
                .filter(|(_, slots, _, _)| !matches!(slots[nth], Slot::NotStarted))
                .count()
        };
        let dates_started: Vec<usize> = (0..members.len()).map(of_table).collect();
        let mut stopped = vec![false; members.len()];
        let mut worked = false;
        for (date, (began, slots, read_for, task)) in started.into_iter().enumerate() {
            let mut computed: Vec<Option<Shared>> = match task {
                None => Vec::new(),
                Some(task) => match task.await {
                    Ok(computed) => computed.into_iter().map(Some).collect(),
                    Err(panic) => {
                        let error = Arc::new(ScanError::Internal(format!(
                            "the task that derived {} did not end: {panic}",
                            reads[date].date()
                        )));
                        (0..read_for)
                            .map(|_| Some(Err(Arc::clone(&error))))
                            .collect()
                    }
                },
            };
            // sharing() returns distinct indices in ascending order. Borrow
            // each table and its stop flag once, even if a sibling stalls.
            let mut tables = works.iter_mut().enumerate();
            let mut queue = Vec::with_capacity(slots.len());
            for (nth, (slot, stopped)) in slots.into_iter().zip(&mut stopped).enumerate() {
                let computed = match slot {
                    Slot::NotStarted => continue,
                    Slot::Failed(error) => Err(error),
                    Slot::Reading(place) => computed
                        .get_mut(place)
                        .and_then(Option::take)
                        .unwrap_or_else(|| {
                            Err(Arc::new(ScanError::Internal(
                                "a table of a read has no result".to_owned(),
                            )))
                        }),
                };
                let (_, work) = tables
                    .find(|(at, _)| *at == members[nth])
                    .expect("shared tables in registry order");
                let step = &batch[nth][date];
                let more = date + 1 < dates_started[nth];
                queue.push((work, stopped, step, computed, more));
            }
            let run = &*self;
            let commits =
                queue
                    .into_iter()
                    .map(|(work, stopped, step, computed, more)| async move {
                        if *stopped {
                            if let Ok(computed) = computed {
                                delete_files(&work.table().data_store(), &computed.written.files)
                                    .await;
                            }
                            return false;
                        }
                        match computed {
                            Ok(computed) => {
                                if run.commit(work, context, step, computed, began).await {
                                    work.backfilled += 1;
                                    if more {
                                        run.faults.crash(Point::BetweenBackfill, work.spec.name);
                                    }
                                    return true;
                                }
                            }
                            Err(error) => run.block_backfill(work, step, &error, began),
                        }
                        *stopped = true;
                        false
                    });
            worked |= finish_date(commits, limit).await;
        }
        worked
    }

    /// The time of `block`, which the pin holds, for a `table` line. None
    /// when it cannot be read: the line is a report, not a step.
    async fn block_time(&self, pinned: &Pinned, block: i64) -> Option<i64> {
        let date = pinned.dates.of_block(block)?.date;
        self.source.block_time(date, block).await.ok()
    }

    /// The `table` line of one table, and how it ended.
    async fn table_line(
        &self,
        work: &mut Work,
        pinned: Option<&Pinned>,
        first_frontier: Option<i64>,
        frontier_time: Option<i64>,
    ) -> State {
        let release = work.spec.decoder_version;
        let mut log_tail = None;
        if let Some(table) = &work.table {
            // What the handle sees now: after a conflict it is ahead of what
            // the run last planned from.
            if let Ok(progress) = table.progress().await {
                work.progress = progress;
            }
            log_tail = table.log_tail_commits().await;
        }
        let progress = work.progress;
        let reached = progress
            .zip(first_frontier)
            .is_some_and(|(progress, first)| progress.version == release && progress.head >= first);
        let (state, reason) = if let Some((state, reason)) = work.ended.take() {
            (state, Some(reason))
        } else if let Some(reason) = work.flaw.take() {
            (State::Failed, Some(reason))
        } else if let Some(reason) = work.conflict.take() {
            (State::Conflict, Some(reason))
        } else if !reached {
            let head = progress.map_or("none".to_owned(), |progress| progress.head.to_string());
            let first = first_frontier.unwrap_or_default();
            let why = if self.budget_exhausted {
                "the time budget (`--max-seconds`) was spent before the head reached it"
            } else {
                "the run ended before the head reached it"
            };
            (
                State::Failed,
                Some(format!(
                    "the head is at block {head} and the source frontier was {first} when the \
                     run started: {why}"
                )),
            )
        } else {
            (State::Ok, None)
        };

        let head = progress.map(|progress| progress.head);
        let head_time = match (pinned, head) {
            (Some(pinned), Some(head)) => self.block_time(pinned, head).await,
            _ => None,
        };
        let frontier = pinned.map(Pinned::frontier);
        let lag_blocks = frontier
            .zip(head)
            .map(|(frontier, head)| (frontier - head).max(0));
        let lag_seconds = frontier_time
            .zip(head_time)
            .map(|(frontier, head)| ((frontier - head).max(0) as f64) / 1_000_000.0);
        // Only a table at this release's version has a backfill to count, or
        // a refill to wait for.
        let current = pinned.zip(progress.filter(|progress| progress.version == release));
        let remaining =
            current.map(|(pinned, progress)| plan::backfill_remaining(&pinned.dates, progress.low));
        let refill_pending = current.map(|(pinned, progress)| {
            plan::refill(&pinned.dates, release, Some(progress)).is_some()
        });
        let blocked = work
            .backfill_blocked
            .as_ref()
            .map(|(date, reason)| json!({"date": date.to_string(), "reason": reason}));
        self.log.emit(
            "table",
            json!({
                "table": work.spec.name,
                "state": state.label(),
                "reason": reason,
                "version": progress.map(|progress| progress.version),
                "head": head,
                "head_timestamp": head_time.and_then(timestamp),
                "low": progress.map(|progress| progress.low.to_string()),
                "first": progress.map(|progress| progress.first),
                "refill_pending": refill_pending,
                "source_frontier": frontier,
                "source_frontier_timestamp": frontier_time.and_then(timestamp),
                "lag_blocks": lag_blocks,
                "lag_seconds": lag_seconds,
                "source_first_date": pinned.map(|pinned| pinned.dates.first_date().date.to_string()),
                "backfill_remaining_dates": remaining,
                "backfill_blocked": blocked,
                "dates_committed": work.dates_committed,
                "log_tail_commits": log_tail,
            }),
        );
        state
    }
}

/// Runs the job on a checked configuration; the exit status (0 or 1).
/// `started` is the clock's monotonic reading at the start of the run, and
/// `faults` what a debug build was asked to do to it.
pub(crate) async fn execute(
    config: &Config,
    rt: &Runtime<'_>,
    log: &Logger,
    run_id: &str,
    started: f64,
    faults: &Faults,
) -> i32 {
    let mut works: Vec<Work> = config
        .tables
        .iter()
        .map(|spec| Work::new(faults.spec(spec), faults.rule(spec.name)))
        .collect();
    let specs: Vec<&TableSpec> = works.iter().map(|work| &work.spec).collect();
    let mut source = Source::open(config.source_store.clone(), &specs, config.stream.is_none());
    source.stream = config.stream.clone();
    let mut run = Run {
        config,
        clock: Arc::clone(&rt.clock),
        log,
        faults,
        source,
        output: config.output_root(),
        started,
        budget_exhausted: false,
    };

    // The frontier the first round pinned, which every head is measured by,
    // and the pin of the last round, which the table lines report.
    let mut first_frontier = None;
    let mut last_pin: Option<Arc<Pinned>> = None;
    loop {
        let pinned = match run.source.refresh().await {
            Ok(pinned) => Arc::new(pinned),
            Err(error) => {
                run.source_failed(&error, &mut works);
                break;
            }
        };
        first_frontier.get_or_insert(pinned.frontier());
        let context = Context::new(run_id, &pinned);
        let mut worked = false;
        for work in works.iter_mut().filter(|work| work.ended.is_none()) {
            work.conflict = None;
            worked |= run.admit(work, &pinned, &context).await;
        }
        // Every head before any refill, seal or backfill of any table.
        worked |= run.heads(&mut works, &pinned, &context).await;
        // A refill before the seals: it takes the place of the low date's.
        worked |= run.refill(&mut works, &pinned, &context).await;
        worked |= run.seals(&mut works, &pinned, &context).await;
        worked |= run.backfill(&mut works, &pinned, &context).await;
        last_pin = Some(pinned);
        let left = works.iter().any(|work| work.ended.is_none());
        if !worked || run.budget_exhausted || !left {
            break;
        }
    }

    let pinned = last_pin.as_deref();
    let frontier_time = match pinned {
        Some(pinned) => run.block_time(pinned, pinned.frontier()).await,
        None => None,
    };
    let mut ended: Vec<(&'static str, State)> = Vec::new();
    for work in &mut works {
        let state = run
            .table_line(work, pinned, first_frontier, frontier_time)
            .await;
        ended.push((work.spec.name, state));
    }
    let tables = |state: State| -> Vec<&str> {
        ended
            .iter()
            .filter(|(_, ended)| *ended == state)
            .map(|(table, _)| *table)
            .collect()
    };
    let seconds = ((rt.clock.monotonic() - started) * 10.0).round() / 10.0;
    log.emit(
        "done",
        json!({
            "run_id": run_id,
            "failed": tables(State::Failed),
            "skipped": tables(State::Skipped),
            "conflicts": tables(State::Conflict),
            "refused": tables(State::Refused),
            "budget_exhausted": run.budget_exhausted,
            "seconds": seconds,
        }),
    );
    i32::from(ended.iter().any(|(_, state)| !state.succeeded()))
}

#[cfg(test)]
mod tests;
