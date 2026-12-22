//! The one commit function (design §5): every change to a derived table is
//! one conditional put of exactly the version after the snapshot its step
//! was checked against, carrying all four progress records and an id that
//! tells this attempt's commit from anyone else's.
//!
//! One function, because the rules that make a run safe beside another run
//! and beside the maintenance job hold only if no commit goes around them.
//! [`commit`] takes a [`Step`] (what the planner decided, with the progress
//! it decided it from) and what the step wrote ([`Written`]), and on every
//! attempt:
//!
//! 1. builds on the snapshot `S` the table's handle holds;
//! 2. checks the step's precondition on `S`. If it no longer holds, another
//!    run did the work or moved the table: the step is abandoned, its files
//!    are deleted and the outcome is a [`Conflict`];
//! 3. for a step that replaces a date, takes its removes from `S`: every
//!    active file of the date. The list is made again on every attempt and
//!    never carried over, because delta-rs accepts a remove of a file that
//!    is no longer active and the date would then hold its rows twice;
//! 4. asserts what must hold of any commit: no file is both removed and
//!    added, the decoder version and the head never go back, the low date
//!    only moves to an older date while the version stands, and at an
//!    unchanged low date the first block only moves down;
//! 5. carries all four `txn` records (`with_application_transactions`
//!    replaces the list, so every attempt of every step, an `adopt` and a
//!    commit without a file among them, writes the four the step leaves),
//!    and in `commitInfo` a fresh id for the attempt beside the run's
//!    provenance;
//! 6. sends one put of `_delta_log/<S.version + 1>.json`, created only if
//!    absent, through a client that never resends it;
//! 7. on success moves the handle to the snapshot the commit returned;
//! 8. on any error reads the log entry at `S.version + 1`, because an error
//!    does not say whether the put was applied. The attempt's own id there
//!    means it landed. Another writer's entry means it did not and never
//!    can: the handle is reloaded and the step starts over at 1, up to
//!    [`COMMIT_ATTEMPTS`] times (the usual winner is the maintenance job's
//!    `VACUUM START`). No entry means nobody can tell: the outcome is
//!    [`Unknown`], the table fails for this run and nothing is deleted;
//! 9. after a commit writes the checkpoint delta-rs's own hook would have
//!    written (the hooks are off, so that a commit is one put and nothing
//!    else). A checkpoint that fails is reported, not a failure: the commit
//!    stands.
//!
//! Derive deletes its own files in one place only, step 2: there the step is
//! given up for good and none of its attempts landed. After an unknown
//! outcome a file may be one the log names.
//!
//! The steps ([`Step`]), with what each requires of `S`, what it removes and
//! adds, and the records after it (`N` is this release's decoder version, `F`
//! the source frontier, `P` the first block the low date was derived from):
//!
//! - **`start`**: a new table, one without a head, or one of an older
//!   decoder version. Requires `V`, `H` and `P` as planned: none, or what a
//!   table below `N` holds (so that a run of an older release that moved the
//!   head meanwhile is a conflict, not a head that would go back). Removes
//!   the open date's files and adds the open date from its first block up
//!   to `F`, as `append` files. After it `V = N`, `H = F`, `L` is the open
//!   date and `P` its first block.
//! - **`append`**. Requires `V` and `H` as planned. Removes nothing and adds
//!   the rows of `(H, hi]` in the date of `H`, as `append` files. After it
//!   `H = hi`.
//! - **`whole`**: the head catching up over a date boundary. Requires `V`
//!   and `H` as planned, and a date above the date of `H`. Removes the date's
//!   files and adds the date up to `hi`: `whole` files when `hi` is the last
//!   block of a closed date, `append` files otherwise. After it `H = hi`.
//! - **`refill`**: the low date, whose source blocks now start below `P`.
//!   Requires `V`, `H`, `L` and `P` as planned. Removes every file of `L`
//!   and adds `L` from its new first block `p` up to its last block (a
//!   closed date below the date of `H`, as `whole` files) or up to `H` (the
//!   date of the head, as the files that date needs). After it `P = p`.
//! - **`seal`**. Requires `V` as planned, `H` at or past the date's last
//!   block, `L` at or before the date, and that the date still has an
//!   `append` file. Removes the date's files and adds the whole date, as
//!   `whole` files. The records stay as they are.
//! - **`backfill`**. Requires `V`, `L` and `P` as planned. Removes the
//!   date's files and adds the whole date, as `whole` files. After it `L` is
//!   the date and `P` its first block.
//! - **`adopt`**. Requires the recorded source id to be the old one still,
//!   and the progress as planned (none, for a table that held nothing: one
//!   another run derived rows into meanwhile is bound to the lake they came
//!   from). No file action, one `metaData` action. The records stay as they
//!   are.
//!
//! Every step but an `adopt` also requires the recorded source id to be the
//! id of the `blocks` table its round pinned: a step derived from one lake
//! never lands on a table another run bound to another lake meanwhile (two
//! deployments of other lakes on one output root, and a table that held
//! nothing).
//!
//! Every step changes data (`dataChange: true` on its removes and adds) but
//! the seal, which is a pure rewrite: it replaces the pieces a date grew by
//! with the same rows derived again as a whole, so its removes and adds say
//! `dataChange: false` and a reader that follows the log by that flag sees
//! nothing new. That claim is checked, not assumed: the rows written must be
//! as many as the removed files held, in total and, where a removed file's
//! block range touches no other's, for that range. A seal that fails the
//! check still commits, since the rows derived again are the right ones, but
//! as a data change, and the outcome carries an [`Inconsistency`].
//!
//! A step that derived no row still commits: the head and the low date must
//! move over a range without transfers, or every run would read it again.

use std::collections::HashSet;
use std::fmt;

use chrono::NaiveDate;
use deltalake_core::checkpoints::create_checkpoint;
use deltalake_core::kernel::transaction::{CommitBuilder, FinalizedCommit};
use deltalake_core::kernel::{Action, Remove};
use deltalake_core::logstore::LogStore;
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::table::config::TablePropertiesExt as _;
use deltalake_core::DeltaTableError;
use fireparq_maintenance::compact::ROW_ORDER_TAG;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::source::Pinned;
use crate::table::{
    has_append, one_attempt, rows_of, FileKind, Progress, Table, TableError, TableFile,
    DECODER_VERSION_TAG, KIND_TAG, SOURCE_TABLE_ID_PROPERTY,
};
use crate::tables::{TableSpec, PARTITION_COLUMN};
use crate::writer::{delete_files, Written};

/// Attempts of one step's commit, each on top of the commit that won the
/// attempt before: as many as the maintenance job gives a compaction.
pub const COMMIT_ATTEMPTS: u32 = 16;

/// `commitInfo` key: the id of the attempt that wrote the commit, a fresh
/// UUID per attempt. It is how an attempt finds its own commit in the log.
pub const COMMIT_KEY: &str = "fireparq.derive.commit";

/// `commitInfo` key: the run that wrote the commit.
pub const RUN_ID_KEY: &str = "fireparq.derive.run_id";

/// `commitInfo` key: the release that wrote the commit.
pub const RELEASE_KEY: &str = "fireparq.derive.version";

/// `commitInfo` key: the step the commit is ([`Step::kind`]).
pub const STEP_KEY: &str = "fireparq.derive.step";

/// `commitInfo` key: the decoder version of the release that wrote the
/// commit.
pub const DECODER_VERSION_KEY: &str = "fireparq.derive.decoder_version";

/// `commitInfo` key: the source frontier the run's round had pinned.
pub const SOURCE_FRONTIER_KEY: &str = "fireparq.derive.source_frontier";

/// `commitInfo` key: the Delta table id of the source's `blocks` table.
pub const SOURCE_TABLE_ID_KEY: &str = "fireparq.derive.source_table_id";

/// The release, recorded in every commit.
const RELEASE: &str = env!("CARGO_PKG_VERSION");

/// Where a test makes an attempt fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Point {
    /// Before the put: nothing is written.
    BeforeWrite,
    /// After the put was applied: the answer is lost.
    AfterWrite,
}

/// A test's decision, per attempt, to fail it at a point with a message.
#[cfg(test)]
pub(crate) type Fault = Box<dyn Fn(Point, u32) -> Option<String> + Send + Sync>;

/// What every commit of a round records beside its step: the run, and the
/// source as the round pinned it. Nothing reads it back; it is for whoever
/// reads a table's history.
pub struct Context {
    /// The run's id, as its `start` line gives it.
    pub run_id: String,
    /// The source frontier the round pinned.
    pub source_frontier: i64,
    /// The Delta table id of the source's `blocks` table.
    pub source_table_id: String,
    /// Fails an attempt of a test at a point.
    #[cfg(test)]
    pub(crate) fault: Option<Fault>,
}

impl Context {
    /// The context of the commits of the run `run_id` in a round that pinned
    /// `pinned`.
    pub fn new(run_id: &str, pinned: &Pinned) -> Self {
        Self {
            run_id: run_id.to_owned(),
            source_frontier: pinned.frontier(),
            source_table_id: pinned.table_id.clone(),
            #[cfg(test)]
            fault: None,
        }
    }

    /// The message a test fails `attempt` with at `point`. Nothing fails in
    /// a build that is not a test.
    fn injected(&self, point: Point, attempt: u32) -> Option<String> {
        #[cfg(test)]
        return self.fault.as_ref().and_then(|fault| fault(point, attempt));
        #[cfg(not(test))]
        {
            let _ = (point, attempt);
            None
        }
    }
}

/// One step of a round: what the planner decided to commit, with the
/// progress it decided it from. The commit function checks that progress
/// against the snapshot it commits on (see the module documentation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// The first commit of a table at this release's decoder version: a new
    /// table, one without a head, or one of an older version. It derives the
    /// open date up to the frontier and starts the region there.
    Start {
        /// `V` as planned: none, or a version below this release's.
        version: Option<i64>,
        /// `H` as planned: none, or the head of the older version's table.
        planned_head: Option<i64>,
        /// The first block of the low date as planned, beside `H`.
        planned_first: Option<i64>,
        /// The open date `d_F`.
        date: NaiveDate,
        /// The frontier `F`: the head after the commit.
        head: i64,
        /// The open date's first block, which the step derives from: the
        /// first block after the commit.
        from: i64,
    },
    /// The rows of `(head, through]`, appended to the date of the head.
    Append {
        version: i64,
        head: i64,
        /// The date of `head`, which `through` is in as well.
        date: NaiveDate,
        through: i64,
    },
    /// A date above the date of the head, derived from its first block up
    /// to `through`: the head catching up over a date boundary.
    Whole {
        version: i64,
        head: i64,
        /// The date of `head`.
        head_date: NaiveDate,
        date: NaiveDate,
        through: i64,
        /// `whole` when `through` is the last block of a closed date, else
        /// `append`.
        kind: FileKind,
    },
    /// A closed date of the region that still holds `append` files, derived
    /// again as a whole: a pure rewrite.
    Seal {
        version: i64,
        date: NaiveDate,
        /// The date's last block.
        last: i64,
    },
    /// The source date just below the low date, derived whole.
    Backfill {
        version: i64,
        low: NaiveDate,
        /// The first block of the low date, as planned.
        first: i64,
        date: NaiveDate,
        /// The date's first block: the first block after the commit.
        from: i64,
    },
    /// The low date derived again from the blocks its source holds now,
    /// which start below the first block it was derived from: the source
    /// gained blocks at its front.
    Refill {
        version: i64,
        head: i64,
        /// The low date, which the step replaces.
        low: NaiveDate,
        /// The first block of the low date, as planned.
        first: i64,
        /// The date's first block in the source now: the first block after
        /// the commit, below `first`.
        from: i64,
        /// The last block derived: the date's last block when it is closed
        /// and below the date of the head, else the head.
        through: i64,
        /// `whole` when `through` is the last block of a closed date, else
        /// `append`.
        kind: FileKind,
    },
    /// Records a new source for the table: the lake was rebuilt and the run
    /// was told to adopt it (design §3.9).
    Adopt {
        /// The source table id the table records, as planned.
        recorded: String,
        /// The id of the source's `blocks` table now.
        source: String,
        /// The table's progress, as planned: an adoption carries it
        /// unchanged, and one planned on a table that held nothing does not
        /// land once another run derived rows into it.
        planned: Option<Progress>,
    },
}

impl Step {
    /// The step's name: the `kind` of a `date` line and the commit's
    /// [`STEP_KEY`].
    pub const fn kind(&self) -> &'static str {
        match self {
            Step::Start { .. } => "start",
            Step::Append { .. } => "append",
            Step::Whole { .. } => "whole",
            Step::Seal { .. } => "seal",
            Step::Backfill { .. } => "backfill",
            Step::Refill { .. } => "refill",
            Step::Adopt { .. } => "adopt",
        }
    }

    /// The date the step writes; none for an `adopt`.
    pub const fn date(&self) -> Option<NaiveDate> {
        match self {
            Step::Start { date, .. }
            | Step::Append { date, .. }
            | Step::Whole { date, .. }
            | Step::Seal { date, .. }
            | Step::Backfill { date, .. }
            | Step::Refill { low: date, .. } => Some(*date),
            Step::Adopt { .. } => None,
        }
    }

    /// The date whose every active file the step removes: the date of any
    /// step but an `append` and an `adopt`.
    const fn replaced(&self) -> Option<NaiveDate> {
        match self {
            Step::Append { .. } | Step::Adopt { .. } => None,
            _ => self.date(),
        }
    }

    /// What the step's files are tagged as; none for a step without files.
    pub const fn files_kind(&self) -> Option<FileKind> {
        match self {
            Step::Start { .. } | Step::Append { .. } => Some(FileKind::Append),
            Step::Whole { kind, .. } | Step::Refill { kind, .. } => Some(*kind),
            Step::Seal { .. } | Step::Backfill { .. } => Some(FileKind::Whole),
            Step::Adopt { .. } => None,
        }
    }

    /// What is wrong with the step itself or with what it was given to
    /// commit, whatever the table holds: a defect of the planner or of the
    /// run, never a state of the table.
    fn check(&self, spec: &TableSpec, written: &Written) -> Result<(), String> {
        let release = spec.decoder_version;
        match self {
            Step::Start { version, .. } => {
                if let Some(version) = version.filter(|version| *version >= release) {
                    return Err(format!(
                        "a `start` is for a table below decoder version {release}, and the \
                         table is at {version}: the version must never go back"
                    ));
                }
            }
            Step::Append { version, .. }
            | Step::Whole { version, .. }
            | Step::Seal { version, .. }
            | Step::Backfill { version, .. }
            | Step::Refill { version, .. } => {
                if *version != release {
                    return Err(format!(
                        "a `{}` is for a table at this release's decoder version {release}, \
                         and the table is at {version}",
                        self.kind()
                    ));
                }
            }
            Step::Adopt { .. } => {}
        }
        if let Step::Refill { first, from, .. } = self {
            if from >= first {
                return Err(format!(
                    "a `refill` is for a low date whose source starts below the first block \
                     {first} it was derived from, not at {from}"
                ));
            }
        }
        if let Step::Whole {
            head_date, date, ..
        } = self
        {
            if date <= head_date {
                return Err(format!(
                    "a `whole` is for a date above the date of the head ({head_date}), not {date}"
                ));
            }
        }
        let Some((date, kind)) = self.date().zip(self.files_kind()) else {
            return if written.files.is_empty() {
                Ok(())
            } else {
                Err(format!("an `{}` commits no file", self.kind()))
            };
        };
        if (written.date, written.kind) != (date, kind) {
            return Err(format!(
                "the files are `{}` files of {}, and the `{}` commits `{kind}` files of {date}",
                written.kind,
                written.date,
                self.kind()
            ));
        }
        let mut rows = Some(0);
        for file in &written.files {
            let tag = |name: &str| {
                file.tags
                    .as_ref()
                    .and_then(|tags| tags.get(name).cloned().flatten())
            };
            let partition = file.partition_values.get(PARTITION_COLUMN).cloned();
            let stats: Option<Value> = file
                .stats
                .as_deref()
                .and_then(|stats| serde_json::from_str(stats).ok());
            let records = stats.and_then(|stats| stats.get("numRecords")?.as_u64());
            rows = rows.zip(records).map(|(rows, records)| rows + records);
            let wrong = if partition.flatten() != Some(date.to_string()) {
                Some(format!("is not in the partition of {date}"))
            } else if tag(KIND_TAG).as_deref() != Some(kind.label()) {
                Some(format!("is not tagged `{KIND_TAG} = {kind}`"))
            } else if tag(DECODER_VERSION_TAG) != Some(release.to_string()) {
                Some(format!("is not tagged `{DECODER_VERSION_TAG} = {release}`"))
            } else if tag(ROW_ORDER_TAG).is_some() {
                Some(format!(
                    "is tagged `{ROW_ORDER_TAG}`, which would let the maintenance job compact it"
                ))
            } else {
                None
            };
            if let Some(wrong) = wrong {
                return Err(format!("the file `{}` {wrong}", file.path));
            }
        }
        if rows != Some(written.rows) || written.blocks.rows() != written.rows {
            return Err(format!(
                "the step wrote {} rows, its files' statistics count {rows:?} and its blocks {}",
                written.rows,
                written.blocks.rows()
            ));
        }
        Ok(())
    }

    /// Why the step's precondition does not hold on a snapshot with the
    /// progress `before`, the files `files` in the step's date and the
    /// recorded source table id `source`, for a step derived from the source
    /// whose `blocks` table is `pinned`; nothing when it holds.
    fn conflict(
        &self,
        before: Option<Progress>,
        files: &[TableFile],
        source: &str,
        pinned: &str,
    ) -> Option<String> {
        let moved = |what: &str, planned: &dyn fmt::Display, found: &dyn fmt::Display| {
            format!(
                "the table's {what} is {found}, and the step was planned at {planned}: another \
                 run committed first"
            )
        };
        let none = "none";
        let show = |value: Option<i64>| value.map_or(none.to_owned(), |value| value.to_string());
        let version_of = |progress: Option<Progress>| progress.map(|progress| progress.version);
        let planned_version = match self {
            Step::Start { version, .. } => *version,
            Step::Append { version, .. }
            | Step::Whole { version, .. }
            | Step::Seal { version, .. }
            | Step::Backfill { version, .. }
            | Step::Refill { version, .. } => Some(*version),
            Step::Adopt {
                recorded, planned, ..
            } => {
                if source != recorded {
                    return Some(format!(
                        "the table records the source table id {source}, and the step was \
                         planned at {recorded}: another run adopted a source first"
                    ));
                }
                let show = |progress: &Option<Progress>| {
                    progress.map_or(none.to_owned(), |progress| progress.to_string())
                };
                return (before != *planned)
                    .then(|| moved("progress", &show(planned), &show(&before)));
            }
        };
        // A step derived from one lake never lands on a table bound to
        // another: another run, reading another lake, adopted it meanwhile.
        if source != pinned {
            return Some(format!(
                "the table records the source table id {source}, and the step was derived from \
                 {pinned}: another run adopted another lake first"
            ));
        }
        if version_of(before) != planned_version {
            return Some(moved(
                "decoder version",
                &show(planned_version),
                &show(version_of(before)),
            ));
        }
        if let Step::Start {
            planned_head,
            planned_first,
            ..
        } = self
        {
            // A run of an older release keeps `V` and moves the head: its
            // commit since the plan is another run's, not a head that would
            // go back.
            let head = before.map(|progress| progress.head);
            if head != *planned_head {
                return Some(moved("head", &show(*planned_head), &show(head)));
            }
            let first = before.map(|progress| progress.first);
            return (first != *planned_first)
                .then(|| moved("first block", &show(*planned_first), &show(first)));
        }
        // A step other than a `start` has a version, and so a progress.
        let progress = before?;
        let first_moved = |first: &i64| {
            (progress.first != *first).then(|| moved("first block", first, &progress.first))
        };
        match self {
            Step::Start { .. } | Step::Adopt { .. } => None,
            Step::Append { head, .. } | Step::Whole { head, .. } => {
                (progress.head != *head).then(|| moved("head", head, &progress.head))
            }
            Step::Backfill { low, first, .. } => {
                if progress.low != *low {
                    Some(moved("low date", low, &progress.low))
                } else {
                    first_moved(first)
                }
            }
            Step::Refill {
                head, low, first, ..
            } => {
                if progress.head != *head {
                    Some(moved("head", head, &progress.head))
                } else if progress.low != *low {
                    Some(moved("low date", low, &progress.low))
                } else {
                    first_moved(first)
                }
            }
            Step::Seal { date, last, .. } => {
                if progress.head < *last {
                    Some(format!(
                        "the table's head is {}, below the last block {last} of {date}: the \
                         date is not derived to its end",
                        progress.head
                    ))
                } else if progress.low > *date {
                    Some(format!(
                        "the table's low date is {}, above {date}: the date is outside the \
                         region",
                        progress.low
                    ))
                } else if !has_append(files) {
                    Some(format!(
                        "{date} holds no `append` file any more: another run sealed it"
                    ))
                } else {
                    None
                }
            }
        }
    }

    /// The progress after the step, on a snapshot with the progress
    /// `before`, in a release of decoder version `release`.
    fn after(&self, before: Option<Progress>, release: i64) -> Option<Progress> {
        match *self {
            Step::Start {
                date, head, from, ..
            } => Some(Progress {
                version: release,
                head,
                low: date,
                first: from,
            }),
            Step::Append { through, .. } | Step::Whole { through, .. } => {
                before.map(|progress| Progress {
                    head: through,
                    ..progress
                })
            }
            Step::Backfill { date, from, .. } => before.map(|progress| Progress {
                low: date,
                first: from,
                ..progress
            }),
            Step::Refill { from, .. } => before.map(|progress| Progress {
                first: from,
                ..progress
            }),
            Step::Seal { .. } | Step::Adopt { .. } => before,
        }
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.date() {
            Some(date) => write!(f, "`{}` of {date}", self.kind()),
            None => write!(f, "`{}`", self.kind()),
        }
    }
}

/// What must hold between the progress before a commit and after it: the
/// decoder version never goes back, the head never goes back, while the
/// version stands the low date only moves to an older date, and at an
/// unchanged low date the first block it was derived from only moves down.
/// A new version (a `start`) begins its region where it likes.
fn monotonic(before: Option<Progress>, after: Option<Progress>) -> Result<(), String> {
    let (Some(before), Some(after)) = (before, after) else {
        return match (before, after) {
            (Some(before), None) => Err(format!("the commit would drop the progress ({before})")),
            _ => Ok(()),
        };
    };
    if after.version < before.version {
        return Err(format!(
            "the decoder version would go back from {} to {}",
            before.version, after.version
        ));
    }
    if after.head < before.head {
        return Err(format!(
            "the head would go back from block {} to {}",
            before.head, after.head
        ));
    }
    if after.version == before.version && after.low > before.low {
        return Err(format!(
            "the low date would move up from {} to {} at an unchanged decoder version",
            before.low, after.low
        ));
    }
    if after.version == before.version && after.low == before.low && after.first > before.first {
        return Err(format!(
            "the first block of the low date {} would move up from {} to {}",
            before.low, before.first, after.first
        ));
    }
    Ok(())
}

/// A seal that was not the pure rewrite it claims to be: the rows derived
/// again are not as many as the removed files held.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inconsistency {
    pub date: NaiveDate,
    /// The rows of the removed files; none when the log lacks a file's row
    /// count.
    pub rows_removed: Option<u64>,
    /// The rows derived again.
    pub rows_written: u64,
    pub files_removed: usize,
    /// The first removed file whose own block range does not hold the rows
    /// it held, or whose log entry lacks its rows or its range; none when
    /// only the totals differ.
    pub file: Option<String>,
}

impl fmt::Display for Inconsistency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the seal of {} derived {} rows and the {} files it replaced held ",
            self.date, self.rows_written, self.files_removed
        )?;
        match self.rows_removed {
            Some(rows) => write!(f, "{rows}")?,
            None => write!(f, "an unknown number")?,
        }
        if let Some(file) = &self.file {
            write!(f, " (first difference: `{file}`)")?;
        }
        write!(
            f,
            ": the date was derived differently piece by piece than as a whole. The whole date \
             was committed as a data change; find out which run wrote the pieces"
        )
    }
}

/// Whether a seal's rows are not the rows of the files it removes: the
/// totals, and for every removed file whose block range is apart from every
/// other's, the rows of that range.
fn seal_mismatch(
    date: NaiveDate,
    removed: &[TableFile],
    written: &Written,
) -> Option<Inconsistency> {
    let rows_removed = rows_of(removed);
    let differs = |file: &TableFile| {
        let (Some((first, last)), Some(records)) = (file.blocks(), file.records) else {
            return true;
        };
        // A block two files share is counted in both ranges: such a file is
        // covered by the totals alone.
        let apart = removed.iter().all(|other| {
            other.path == file.path
                || other.blocks().is_none_or(|(other_first, other_last)| {
                    other_last < first || other_first > last
                })
        });
        apart && written.blocks.rows_in(first, last) != records
    };
    let file = removed
        .iter()
        .find(|file| differs(file))
        .map(|file| file.path.clone());
    (rows_removed != Some(written.rows) || file.is_some()).then_some(Inconsistency {
        date,
        rows_removed,
        rows_written: written.rows,
        files_removed: removed.len(),
        file,
    })
}

/// The checkpoint after a commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    /// The commit's version is not one delta-rs writes a checkpoint at.
    NotDue,
    /// Written, at the commit's version.
    Written,
    /// Due and not written: the commit stands, and the next checkpoint
    /// (derive's or the maintenance job's) covers it.
    Failed(String),
}

/// A commit that landed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Landed {
    /// The Delta version of the commit; the handle is at it.
    pub version: u64,
    /// The attempts it took: one more than the commits of other writers the
    /// step lost its version to.
    pub attempts: u32,
    /// The last attempt reported an error and its commit was found in the
    /// log: an answer that was lost.
    pub recovered: bool,
    /// The `dataChange` of the commit's removes and adds: false only for a
    /// seal whose rows are the rows it replaced.
    pub data_change: bool,
    /// The files the commit removed.
    pub files_removed: usize,
    /// Their rows; none when the log lacks one's row count.
    pub rows_removed: Option<u64>,
    /// The table's progress after the commit; none after an `adopt` of a
    /// table that was never committed to.
    pub progress: Option<Progress>,
    /// A seal whose rows were not the rows it replaced.
    pub inconsistency: Option<Inconsistency>,
    pub checkpoint: Checkpoint,
}

/// A step whose precondition no longer holds: another run committed first.
/// Nothing of the step landed and its files are deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Conflict {
    /// What of the precondition does not hold.
    pub reason: String,
    /// The attempts made before it was found: 1 when the handle already
    /// showed it.
    pub attempts: u32,
    /// The step's files that were deleted.
    pub files_deleted: usize,
    /// The step's files that stay: the store refused the delete (they are
    /// the full VACUUM's to reclaim), or the snapshot names the file.
    pub files_kept: usize,
}

/// A commit whose outcome nobody can tell: the attempt failed and the log
/// has no entry at its version (yet). The table fails for this run and the
/// step's files are kept: the put may still be applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unknown {
    /// The version the attempt was for.
    pub version: u64,
    pub attempts: u32,
    /// What the attempt, or the read of the log after it, reported.
    pub error: String,
}

/// How a step's commit ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It is in the log, and the handle is at its version.
    Landed(Landed),
    /// The step was abandoned: the table is where another run left it.
    Conflict(Conflict),
    /// It may or may not be in the log.
    Unknown(Unknown),
}

impl Outcome {
    /// The commit, when it landed.
    pub fn landed(&self) -> Option<&Landed> {
        match self {
            Outcome::Landed(landed) => Some(landed),
            _ => None,
        }
    }
}

/// Why a step could not be committed, when the reason is none of the three
/// outcomes. The table fails for this run and the step's files are kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitError {
    /// An assertion of the commit function failed before anything was
    /// written: a defect of the planner or of the run.
    Guard(String),
    /// Every attempt lost its version to another writer's commit while the
    /// step's precondition held: nothing landed.
    Exhausted { attempts: u32 },
    /// The table could not be read or reloaded. `landed` is the version the
    /// step's commit is known to be at, when it landed before that.
    Table {
        landed: Option<u64>,
        error: TableError,
    },
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CommitError::Guard(message) => write!(
                f,
                "the commit was refused before anything was written: {message} (a defect of \
                 fireparq derive)"
            ),
            CommitError::Exhausted { attempts } => write!(
                f,
                "the commit lost its version to another writer {attempts} times in a row and \
                 did not land: the table is being committed to faster than a run can follow. \
                 The next run does the step again"
            ),
            CommitError::Table {
                landed: None,
                error,
            } => write!(f, "{error}; nothing was committed"),
            CommitError::Table {
                landed: Some(version),
                error,
            } => write!(
                f,
                "{error}; the commit landed at version {version}, and the next run goes on \
                 from it"
            ),
        }
    }
}

impl std::error::Error for CommitError {}

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}. The step was given up and nothing of it landed ({} of its files deleted, {} \
             kept)",
            self.reason, self.files_deleted, self.files_kept
        )
    }
}

impl fmt::Display for Unknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the commit of version {} failed ({}) and the log has no entry at that version: \
             whether it landed is unknown. The table fails for this run, its files are kept, \
             and the next run reads the log",
            self.version, self.error
        )
    }
}

/// An error's kind and text, as the reference job reports one: the variant,
/// a transaction error's own.
fn describe(error: &DeltaTableError) -> String {
    let debug = match error {
        DeltaTableError::Transaction { source } => format!("{source:?}"),
        other => format!("{other:?}"),
    };
    let kind = debug
        .split(|c: char| !c.is_alphanumeric())
        .next()
        .unwrap_or_default();
    format!("{kind}: {error}")
}

/// What is at a version of the log, seen from one attempt.
enum Entry {
    /// The attempt's own commit.
    Ours,
    /// Another writer's commit.
    Theirs,
    /// Nothing.
    Absent,
}

/// Reads the log entry at `version` and says whose it is: the attempt's,
/// when a `commitInfo` in it carries the attempt's `id`.
async fn entry_at(log_store: &dyn LogStore, version: u64, id: &str) -> Result<Entry, String> {
    let entry = log_store
        .read_commit_entry(version)
        .await
        .map_err(|error| format!("reading the log entry of version {version}: {error}"))?;
    let Some(entry) = entry else {
        return Ok(Entry::Absent);
    };
    for line in entry.split(|byte| *byte == b'\n') {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let action: Value = serde_json::from_slice(line)
            .map_err(|error| format!("reading the log entry of version {version}: {error}"))?;
        let written_by = action
            .get("commitInfo")
            .and_then(|info| info.get(COMMIT_KEY))
            .and_then(Value::as_str);
        if written_by == Some(id) {
            return Ok(Entry::Ours);
        }
    }
    Ok(Entry::Theirs)
}

/// What one attempt commits, from the snapshot it commits on.
struct Attempt {
    actions: Vec<Action>,
    operation: DeltaOperation,
    after: Option<Progress>,
    data_change: bool,
    files_removed: usize,
    rows_removed: Option<u64>,
    inconsistency: Option<Inconsistency>,
}

/// Steps 3 and 4 of the module documentation: the attempt's actions, from
/// the snapshot's progress `before` and the files `removed` of the date the
/// step replaces, each with its `remove`.
fn attempt(
    table: &Table,
    step: &Step,
    written: &Written,
    before: Option<Progress>,
    removed: Vec<(TableFile, Remove)>,
) -> Result<Attempt, CommitError> {
    let guard = |message: String| CommitError::Guard(message);
    let after = step.after(before, table.spec().decoder_version);
    monotonic(before, after).map_err(guard)?;

    // A file that is in the table already must not be added again, and one
    // the commit removes least of all: of a remove and an add of one path in
    // one commit, readers keep whichever comes first.
    let active = table.active_paths().map_err(|error| CommitError::Table {
        landed: None,
        error,
    })?;
    let removed_paths: HashSet<&str> = removed.iter().map(|(file, _)| file.path.as_str()).collect();
    for file in &written.files {
        if removed_paths.contains(file.path.as_str()) {
            return Err(guard(format!(
                "`{}` would be both removed and added",
                file.path
            )));
        }
        if active.contains(&file.path) {
            return Err(guard(format!(
                "`{}` is a file of the table already",
                file.path
            )));
        }
    }

    let (files, removes): (Vec<TableFile>, Vec<Remove>) = removed.into_iter().unzip();
    let inconsistency = match step {
        Step::Seal { date, .. } => seal_mismatch(*date, &files, written),
        _ => None,
    };
    // Only a seal that is the pure rewrite it claims to be changes no data.
    let data_change = !matches!(step, Step::Seal { .. }) || inconsistency.is_some();

    let mut actions: Vec<Action> = Vec::new();
    for mut remove in removes {
        remove.data_change = data_change;
        actions.push(Action::Remove(remove));
    }
    for file in &written.files {
        let mut add = file.clone();
        // delta-rs's writer always says `true`.
        add.data_change = data_change;
        actions.push(Action::Add(add));
    }
    let operation = match step {
        Step::Adopt { source, .. } => {
            let metadata = table
                .metadata_with(SOURCE_TABLE_ID_PROPERTY, source)
                .map_err(|error| CommitError::Table {
                    landed: None,
                    error,
                })?;
            actions.push(Action::Metadata(metadata));
            DeltaOperation::SetTableProperties {
                properties: [(SOURCE_TABLE_ID_PROPERTY.to_owned(), source.clone())].into(),
            }
        }
        _ => match step.replaced() {
            Some(date) => DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by: None,
                predicate: Some(format!("{PARTITION_COLUMN} = '{date}'")),
            },
            None => DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        },
    };
    Ok(Attempt {
        actions,
        operation,
        after,
        data_change,
        files_removed: files.len(),
        rows_removed: rows_of(&files),
        inconsistency,
    })
}

/// Step 2 of the module documentation, once the precondition failed: deletes
/// the step's files, but never one the snapshot names. Returns how many were
/// deleted and how many stay.
async fn abandon(table: &Table, written: &Written) -> (usize, usize) {
    // Without the snapshot's files nothing can be told apart: all stay.
    let Ok(active) = table.active_paths() else {
        return (0, written.files.len());
    };
    let unnamed: Vec<_> = written
        .files
        .iter()
        .filter(|file| !active.contains(&file.path))
        .cloned()
        .collect();
    let deleted = delete_files(&table.data_store(), &unnamed).await;
    (deleted, written.files.len() - deleted)
}

/// Step 9 of the module documentation: the checkpoint delta-rs's hook writes
/// after version `version`, when `(version + 1)` is a multiple of the
/// table's `delta.checkpointInterval`. No log cleanup: that is the
/// maintenance job's.
async fn checkpoint(table: &Table, version: u64) -> Checkpoint {
    let interval = match table.delta().snapshot() {
        Ok(snapshot) => snapshot.table_config().checkpoint_interval().get(),
        Err(error) => return Checkpoint::Failed(describe(&error)),
    };
    if !(version + 1).is_multiple_of(interval) {
        return Checkpoint::NotDue;
    }
    match create_checkpoint(table.delta(), None).await {
        Ok(()) => Checkpoint::Written,
        Err(error) => Checkpoint::Failed(describe(&error)),
    }
}

/// Commits `step` to `table` with the files `written` for it, as the module
/// documentation describes, and says how it ended.
///
/// On [`Outcome::Landed`] the handle is at the commit's version. On
/// [`Outcome::Conflict`] the handle is at the version the precondition
/// failed on and the step's files are deleted. On [`Outcome::Unknown`] and
/// on an error nothing is deleted and the table is not to be written again
/// in this run: its handle may be behind a commit of its own.
pub async fn commit(
    context: &Context,
    table: &mut Table,
    step: &Step,
    written: &Written,
) -> Result<Outcome, CommitError> {
    commit_inner(context, table, step, written, true).await
}

/// A plan pins exact output versions. Even a competing head update that
/// leaves this date adjacent invalidates that plan. Still resolve an
/// ambiguous response against the attempted version before touching files.
pub(crate) async fn commit_pinned(
    context: &Context,
    table: &mut Table,
    step: &Step,
    written: &Written,
) -> Result<Outcome, CommitError> {
    commit_inner(context, table, step, written, false).await
}

async fn commit_inner(
    context: &Context,
    table: &mut Table,
    step: &Step,
    written: &Written,
    can_rebase: bool,
) -> Result<Outcome, CommitError> {
    step.check(table.spec(), written)
        .map_err(CommitError::Guard)?;
    let unread = |error: TableError| CommitError::Table {
        landed: None,
        error,
    };
    for attempts in 1..=COMMIT_ATTEMPTS {
        // 1. The snapshot the attempt is built on, and what it says.
        let base = table.version();
        let before = table.progress().await.map_err(unread)?;
        let removed = match step.replaced() {
            Some(date) => table.date_removes(date).map_err(unread)?,
            None => Vec::new(),
        };
        let recorded = table.source().map_err(unread)?.table_id;

        // 2. The precondition.
        let files: Vec<TableFile> = removed.iter().map(|(file, _)| file.clone()).collect();
        if let Some(reason) = step.conflict(before, &files, &recorded, &context.source_table_id) {
            let (files_deleted, files_kept) = abandon(table, written).await;
            return Ok(Outcome::Conflict(Conflict {
                reason,
                attempts,
                files_deleted,
                files_kept,
            }));
        }

        // 3, 4. The removes of this snapshot, and the assertions.
        let Attempt {
            actions,
            operation,
            after,
            data_change,
            files_removed,
            rows_removed,
            inconsistency,
        } = attempt(table, step, written, before, removed)?;

        // 5. All four records, as the step leaves them on this attempt's
        // snapshot, and the attempt's own id.
        let id = Uuid::new_v4().to_string();
        let transactions = after
            .map(|progress| progress.transactions())
            .unwrap_or_default();
        let properties = one_attempt()
            .with_application_transactions(transactions)
            .with_metadata([
                (COMMIT_KEY.to_owned(), json!(id)),
                (RUN_ID_KEY.to_owned(), json!(context.run_id)),
                (RELEASE_KEY.to_owned(), json!(RELEASE)),
                (STEP_KEY.to_owned(), json!(step.kind())),
                (
                    DECODER_VERSION_KEY.to_owned(),
                    json!(table.spec().decoder_version),
                ),
                (
                    SOURCE_FRONTIER_KEY.to_owned(),
                    json!(context.source_frontier),
                ),
                (
                    SOURCE_TABLE_ID_KEY.to_owned(),
                    json!(context.source_table_id),
                ),
            ]);

        // 6. One put of version `base + 1`, awaited whole.
        let log_store = table.delta().log_store();
        let put: Result<FinalizedCommit, String> = async {
            if let Some(message) = context.injected(Point::BeforeWrite, attempts) {
                return Err(message);
            }
            let snapshot = table.delta().snapshot().map_err(|error| describe(&error))?;
            let finalized = CommitBuilder::from(properties)
                .with_actions(actions)
                .build(Some(snapshot), log_store.clone(), operation)
                .await
                .map_err(|error| describe(&error))?;
            if let Some(message) = context.injected(Point::AfterWrite, attempts) {
                return Err(message);
            }
            Ok(finalized)
        }
        .await;

        let recovered = match put {
            // 7. The handle becomes the commit's own snapshot.
            Ok(finalized) => {
                let version = finalized.version();
                table.delta_mut().state = Some(finalized.snapshot);
                if version != base + 1 {
                    return Err(CommitError::Guard(format!(
                        "the commit built on version {base} landed at version {version}"
                    )));
                }
                false
            }
            // 8. Whatever the error says, the log decides.
            Err(error) => match entry_at(log_store.as_ref(), base + 1, &id).await {
                Ok(Entry::Ours) => {
                    table
                        .delta_mut()
                        .update_incremental(Some(base + 1))
                        .await
                        .map_err(|error| CommitError::Table {
                            landed: Some(base + 1),
                            error: TableError::failed(
                                table.name(),
                                "reloading it at its own commit",
                                error,
                            ),
                        })?;
                    true
                }
                Ok(Entry::Theirs) => {
                    table.refresh().await.map_err(unread)?;
                    if !can_rebase {
                        let (files_deleted, files_kept) = abandon(table, written).await;
                        return Ok(Outcome::Conflict(Conflict {
                            reason: "destination version changed during lane publication".into(),
                            attempts,
                            files_deleted,
                            files_kept,
                        }));
                    }
                    continue;
                }
                Ok(Entry::Absent) => {
                    return Ok(Outcome::Unknown(Unknown {
                        version: base + 1,
                        attempts,
                        error,
                    }))
                }
                Err(unreadable) => {
                    return Ok(Outcome::Unknown(Unknown {
                        version: base + 1,
                        attempts,
                        error: format!("{error}; {unreadable}"),
                    }))
                }
            },
        };

        // 9. The checkpoint the commit is due for.
        let version = base + 1;
        return Ok(Outcome::Landed(Landed {
            version,
            attempts,
            recovered,
            data_change,
            files_removed,
            rows_removed,
            progress: after,
            inconsistency,
            checkpoint: checkpoint(table, version).await,
        }));
    }
    Err(CommitError::Exhausted {
        attempts: COMMIT_ATTEMPTS,
    })
}

/// Records `source` as the id of the table's source in place of `recorded`
/// (design §3.9): a [`Step::Adopt`] through [`commit`], with no file.
///
/// It is for the caller to have checked that the new source holds the
/// table's head block; this only rewrites the property, in a commit that
/// carries the progress unchanged. `planned` is the progress the adoption
/// was planned at: another run's commit since then is a conflict.
pub async fn adopt(
    context: &Context,
    table: &mut Table,
    recorded: &str,
    source: &str,
    planned: Option<Progress>,
) -> Result<Outcome, CommitError> {
    let step = Step::Adopt {
        recorded: recorded.to_owned(),
        source: source.to_owned(),
        planned,
    };
    // No file is written for an adopt: the date and kind of nothing are
    // never read.
    let nothing = Written::nothing(NaiveDate::MIN, FileKind::Whole);
    commit(context, table, &step, &nothing).await
}

#[cfg(test)]
mod tests;
