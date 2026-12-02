//! What a round does (design §6), as pure functions from the source's date
//! map and a table's progress to steps: start, append, whole, refill, seal,
//! backfill. No I/O and no clock.
//!
//! The order of steps is where the guarantees come from, so it is kept apart
//! from everything that can fail and tested exhaustively:
//!
//! - a table is admitted to a round before anything is planned for it
//!   ([`admit`]). An older binary never writes a table of a newer decoder
//!   version, a table is never derived from another lake than its own, and
//!   its head `H` lies inside the blocks the round pinned, `first <= H <= F`.
//!   Without that last rule the date of the head would be undefined, and a
//!   source that is behind the table (a stale copy, a rebuilt lake, or simply
//!   a pin older than another run's commit) would move the head back and
//!   derive the blocks in between twice. A table that holds nothing yet (no
//!   head) is bound to no lake: a recreated `blocks` is adopted for it
//!   without `--adopt-source`;
//! - the head comes first ([`heads`]): the table's first commit at this
//!   release's decoder version (`start`), or the blocks since the head, one
//!   commit per date. A date that closed while the head was inside it first
//!   gets its tail appended, so that its seal is a pure rewrite;
//! - then the refill ([`refill`]): when the source's blocks of the low date
//!   now start below the first block the low date was derived from (the
//!   source gained blocks at its front: the lanes of a parallel backfill
//!   committed out of order, a lake rebuilt from an earlier block), the low
//!   date is derived again from its new first block. It takes the place of
//!   the low date's seal, whose rows could not be the ones it replaces, and
//!   the backfill below the low date waits for it;
//! - then the seals ([`seals`]): every closed date of the region that still
//!   holds an incremental piece is derived again as a whole, newest first,
//!   but the region's first date while the source lacks blocks the table
//!   derived of it (the source lost blocks at its front): its pieces hold
//!   the only rows of those blocks;
//! - then one batch of the backfill ([`backfill`]): the source dates just
//!   below the low date, newest first, so the region `[low, date(head)]`
//!   stays one contiguous range and a decoder fix reaches the most read dates
//!   first. The open date is never one of them.
//!
//! Each step carries the source blocks to derive ([`scan::Step`]) and the
//! commit that records them with the progress it was planned from
//! ([`commit::Step`]): the steps of one list follow from one another, each
//! planned at the progress the one before leaves, and the commit function
//! checks that progress against the table again.
//!
//! `N` is this release's decoder version of the table; `V`, `H`, `L` and `P`
//! (the first block of the low date's range) are the table's own records
//! ([`Progress`]); `F` is the frontier of the round's pin and `d_F` its open
//! date.

use chrono::NaiveDate;

use crate::commit;
use crate::scan;
use crate::source::{DateMap, DateRange};
use crate::table::{FileIndex, FileKind, Progress, SourceMismatch};

/// One step of a round: the source blocks to derive, and the commit that
/// records them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    /// The blocks the step derives, all in one date.
    pub read: scan::Step,
    /// What the step commits, with the progress it was planned from.
    pub commit: commit::Step,
}

impl Planned {
    /// The date the step writes.
    pub fn date(&self) -> NaiveDate {
        self.read.date
    }

    /// The step's name: `start`, `append`, `whole`, `refill`, `seal` or
    /// `backfill`.
    pub fn kind(&self) -> &'static str {
        self.commit.kind()
    }

    /// What the step's files are tagged as.
    pub fn files_kind(&self) -> FileKind {
        // Every step planned here writes files: only an `adopt` has none.
        self.commit.files_kind().unwrap_or(FileKind::Append)
    }
}

/// The whole of `date`, up to `through`.
fn from_first(date: &DateRange, through: i64) -> scan::Step {
    scan::Step {
        date: date.date,
        after: date.first - 1,
        through,
    }
}

/// A new source to record for a table: one the run was told to adopt, or
/// any for a table that holds nothing yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Adoption {
    /// The source table id the table records.
    pub recorded: String,
    /// The id of the source's `blocks` table now.
    pub source: String,
    /// The table has no progress: no commit derived anything into it, so it
    /// is bound to no lake and the run adopts the new one by itself, whether
    /// it was told to or not.
    pub unbound: bool,
}

/// Why a table takes no part in a round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// `V > N`: a newer release wrote the table. An older binary must not
    /// write it.
    DecoderVersionAhead { table: i64, release: i64 },
    /// The source is a lake of another chain or block family.
    OtherSource(SourceMismatch),
    /// The source's `blocks` table is another Delta table than the one the
    /// table, which has a head, was derived from, and the run was not told
    /// to adopt it.
    SourceChanged {
        recorded: String,
        found: String,
        /// The table's head: the block a lake to adopt must hold.
        head: i64,
    },
    /// The head is outside the blocks of the source: above its frontier also
    /// after a second pin, or below its first block. The source is not the
    /// lake the table was derived from, or is behind it.
    SourceBehind {
        head: i64,
        first: i64,
        frontier: i64,
    },
    /// The head is above the frontier the round pinned and not above the
    /// source's frontier now: another run, with a newer pin, is ahead of this
    /// one. A conflict, not a failure.
    StalePin {
        head: i64,
        /// The frontier the round pinned.
        pinned: i64,
        /// The frontier of the second pin.
        frontier: i64,
    },
}

impl Refusal {
    /// Whether the refusal is another run being ahead: the table's round
    /// ends, and nothing is wrong.
    pub fn is_conflict(&self) -> bool {
        matches!(self, Refusal::StalePin { .. })
    }
}

/// Whether a table takes part in a round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It does. With an adoption, the new source is recorded before
    /// anything else is committed.
    Admitted { adopt: Option<Adoption> },
    /// The head is above the frontier the round pinned. Whether the pin is
    /// stale or the source is behind shows only on a second pin: pin the
    /// source again and ask [`above_frontier`].
    PinAgain { head: i64, frontier: i64 },
    /// It does not.
    Refused(Refusal),
}

/// Whether a table with the progress `progress` takes part in a round that
/// pinned `pin`, in a release of decoder version `release`. `mismatch` is
/// how the pinned source differs from the one the table records
/// (`Table::source_mismatch`), and `adopt_source` whether the run may adopt a
/// recreated `blocks` table.
///
/// In this order, the first that applies: a table of a newer decoder version
/// is refused; then a table of another chain or block family, whatever it
/// holds; then a table whose `blocks` id differs, unless the run adopts the
/// new one, which it does when told to and, for a table without a head, by
/// itself; then a table whose head is not inside `[first, F]`. A table
/// without a head has nothing to compare.
pub fn admit(
    pin: &DateMap,
    release: i64,
    progress: Option<Progress>,
    mismatch: Option<&SourceMismatch>,
    adopt_source: bool,
) -> Verdict {
    if let Some(progress) = progress.filter(|progress| progress.version > release) {
        return Verdict::Refused(Refusal::DecoderVersionAhead {
            table: progress.version,
            release,
        });
    }
    let adopt = match (mismatch, progress) {
        (None, _) => None,
        (Some(SourceMismatch::TableId { recorded, found }), None) => Some(Adoption {
            recorded: recorded.clone(),
            source: found.clone(),
            unbound: true,
        }),
        (Some(SourceMismatch::TableId { recorded, found }), Some(_)) if adopt_source => {
            Some(Adoption {
                recorded: recorded.clone(),
                source: found.clone(),
                unbound: false,
            })
        }
        (Some(SourceMismatch::TableId { recorded, found }), Some(progress)) => {
            return Verdict::Refused(Refusal::SourceChanged {
                recorded: recorded.clone(),
                found: found.clone(),
                head: progress.head,
            })
        }
        (Some(other), _) => return Verdict::Refused(Refusal::OtherSource(other.clone())),
    };
    if let Some(Progress { head, .. }) = progress {
        let (first, frontier) = (pin.first(), pin.frontier());
        if head > frontier {
            return Verdict::PinAgain { head, frontier };
        }
        if head < first {
            return Verdict::Refused(Refusal::SourceBehind {
                head,
                first,
                frontier,
            });
        }
    }
    Verdict::Admitted { adopt }
}

/// What a head above the frontier the round pinned (`pin`) means, once the
/// source was pinned again (`again`): a stale pin when the source holds the
/// head now, a source that is behind the table otherwise. Either way the
/// table gets no commit of any kind in this round.
pub fn above_frontier(head: i64, pin: &DateMap, again: &DateMap) -> Refusal {
    if again.frontier() >= head {
        Refusal::StalePin {
            head,
            pinned: pin.frontier(),
            frontier: again.frontier(),
        }
    } else {
        Refusal::SourceBehind {
            head,
            first: again.first(),
            frontier: again.frontier(),
        }
    }
}

/// The head steps of an admitted table, in the order they commit:
///
/// - a table without a head, or of a decoder version below `release`: one
///   `start`, the open date up to the frontier;
/// - a head at the frontier: nothing;
/// - a head in the open date: one `append` of `(H, F]`;
/// - a head in a closed date: an `append` of the date's tail when the head is
///   not its last block, then every date above it as a `whole`, oldest first
///   and the open date last.
///
/// Nothing for a table [`admit`] would not admit.
pub fn heads(pin: &DateMap, release: i64, progress: Option<Progress>) -> Vec<Planned> {
    let open = pin.open();
    let frontier = pin.frontier();
    let progress = match progress {
        Some(progress) if progress.version == release => progress,
        Some(progress) if progress.version > release => return Vec::new(),
        below => {
            return vec![Planned {
                read: from_first(open, frontier),
                commit: commit::Step::Start {
                    version: below.map(|progress| progress.version),
                    planned_head: below.map(|progress| progress.head),
                    planned_first: below.map(|progress| progress.first),
                    date: open.date,
                    head: frontier,
                    from: open.first,
                },
            }]
        }
    };
    let Progress { version, head, .. } = progress;
    let Some(at) = pin.of_block(head) else {
        return Vec::new();
    };
    if head == frontier {
        return Vec::new();
    }
    let append = |through: i64| Planned {
        read: scan::Step {
            date: at.date,
            after: head,
            through,
        },
        commit: commit::Step::Append {
            version,
            head,
            date: at.date,
            through,
        },
    };
    if at.date == open.date {
        return vec![append(frontier)];
    }
    let mut steps = Vec::new();
    // The head as each step finds it: where the step before leaves it.
    let (mut head, mut head_date) = (head, at.date);
    if head < at.last {
        steps.push(append(at.last));
        head = at.last;
    }
    for date in pin.iter().filter(|date| date.date > at.date) {
        let kind = if date.date == open.date {
            FileKind::Append
        } else {
            FileKind::Whole
        };
        steps.push(Planned {
            read: from_first(date, date.last),
            commit: commit::Step::Whole {
                version,
                head,
                head_date,
                date: date.date,
                through: date.last,
                kind,
            },
        });
        (head, head_date) = (date.last, date.date);
    }
    steps
}

/// Whether the source's blocks of the low date start below the first block
/// the table derived it from: the source gained blocks at its front, and the
/// low date is short of them. A source that no longer holds the low date, or
/// holds fewer of its blocks, is no reason: nothing is derived again.
fn refill_due(pin: &DateMap, progress: Progress) -> bool {
    pin.get(progress.low)
        .is_some_and(|low| low.first < progress.first)
}

/// The refill of a table's low date, when it is due: the low date derived
/// again from its first block in the source, and the first block recorded
/// as that one. Nothing for a table that is not at this release's decoder
/// version, or whose low date is not short at its front.
///
/// A closed low date below the date of the head is derived to its last
/// block, as `whole` files. The low date that is the date of the head (the
/// open date, or a closed date the head is in) is derived up to the head, as
/// the files that date needs: `append` while it is open or the head is short
/// of its last block, `whole` otherwise. The low date's files are replaced
/// whatever their kind: a refill of a date that still holds `append` files
/// takes the place of its seal.
pub fn refill(pin: &DateMap, release: i64, progress: Option<Progress>) -> Option<Planned> {
    let progress = progress.filter(|progress| progress.version == release)?;
    if !refill_due(pin, progress) {
        return None;
    }
    let low = pin.get(progress.low)?;
    let at = pin.of_block(progress.head)?;
    let (through, kind) = if low.date < at.date {
        (low.last, FileKind::Whole)
    } else if low.date == at.date {
        let whole = pin.is_closed(low.date) && progress.head == low.last;
        let kind = if whole {
            FileKind::Whole
        } else {
            FileKind::Append
        };
        (progress.head, kind)
    } else {
        // A low date above the date of the head is no state a commit leaves.
        return None;
    };
    Some(Planned {
        read: from_first(low, through),
        commit: commit::Step::Refill {
            version: progress.version,
            head: progress.head,
            low: progress.low,
            first: progress.first,
            from: low.first,
            through,
            kind,
        },
    })
}

/// The date of the region the source holds fewer blocks of than the table
/// derived: the region's first date in the pin, when it starts above the
/// first block the low date was derived from. The source lost blocks at its
/// front (rule 3 leaves no hole, so only there): the blocks below the pin's
/// first one, or the whole low date. None while the source holds them.
fn short(pin: &DateMap, progress: Progress) -> Option<NaiveDate> {
    pin.iter()
        .find(|date| date.date >= progress.low)
        .filter(|date| date.first > progress.first)
        .map(|date| date.date)
}

/// The seals of a table whose files by date are `files`, newest first: every
/// closed date of the region that is derived to its end and still holds an
/// `append` file, but two:
///
/// - the low date while its refill is due (the refill replaces it, and a
///   seal's rows could not be the ones it removes);
/// - the region's first date in the pin while the source lacks blocks the
///   table derived of it ([`short`]): its pieces are the only rows of those
///   blocks, which a seal would remove without moving the first block. It is
///   sealed, as a pure rewrite, once the source holds them again.
///
/// Nothing for a table that is not at this release's decoder version.
pub fn seals(
    pin: &DateMap,
    release: i64,
    progress: Option<Progress>,
    files: &FileIndex,
) -> Vec<Planned> {
    let Some(progress) = progress.filter(|progress| progress.version == release) else {
        return Vec::new();
    };
    let refilled = refill_due(pin, progress).then_some(progress.low);
    let short = short(pin, progress);
    pin.iter()
        .rev()
        .filter(|date| {
            pin.is_closed(date.date)
                && date.date >= progress.low
                && date.last <= progress.head
                && files.has_append(date.date)
                && Some(date.date) != refilled
                && Some(date.date) != short
        })
        .map(|date| Planned {
            read: from_first(date, date.last),
            commit: commit::Step::Seal {
                version: progress.version,
                date: date.date,
                last: date.last,
            },
        })
        .collect()
}

/// One batch of a table's backfill.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backfill {
    /// The dates to derive at once, newest first: the order they commit in.
    pub batch: Vec<Planned>,
    /// The source dates below the low date before the batch, the batch's
    /// included. None left: the backfill is finished.
    pub remaining: usize,
}

/// The source dates a table with the low date `low` has yet to backfill,
/// newest first: every date of the source below it, never the open date.
fn below(pin: &DateMap, low: NaiveDate) -> impl Iterator<Item = &DateRange> {
    let open = pin.open().date;
    pin.iter()
        .rev()
        .filter(move |date| date.date < low && date.date < open)
}

/// The source dates a table with the low date `low` has yet to backfill: 0
/// when the low date is the source's first date, or older.
pub fn backfill_remaining(pin: &DateMap, low: NaiveDate) -> usize {
    below(pin, low).count()
}

/// The next batch of a table's backfill: up to `concurrency` source dates
/// just below the low date, newest first, each derived whole, and at most
/// `allowance` of them when the run caps the dates a table backfills (0:
/// none). Each is planned at the low date and first block the one before it
/// leaves. Nothing for a table that is not at this release's decoder
/// version, and nothing while the low date's refill is due: a date below the
/// low date must not commit before the low date is whole.
pub fn backfill(
    pin: &DateMap,
    release: i64,
    progress: Option<Progress>,
    concurrency: usize,
    allowance: Option<u64>,
) -> Backfill {
    let Some(progress) = progress.filter(|progress| progress.version == release) else {
        return Backfill {
            batch: Vec::new(),
            remaining: 0,
        };
    };
    let remaining = backfill_remaining(pin, progress.low);
    if refill_due(pin, progress) {
        return Backfill {
            batch: Vec::new(),
            remaining,
        };
    }
    let allowed = allowance.map_or(usize::MAX, |dates| {
        usize::try_from(dates).unwrap_or(usize::MAX)
    });
    let (mut low, mut first) = (progress.low, progress.first);
    let batch = below(pin, progress.low)
        .take(concurrency.min(allowed))
        .map(|date| {
            let planned = Planned {
                read: from_first(date, date.last),
                commit: commit::Step::Backfill {
                    version: progress.version,
                    low,
                    first,
                    date: date.date,
                    from: date.first,
                },
            };
            (low, first) = (date.date, date.first);
            planned
        })
        .collect();
    Backfill { batch, remaining }
}

#[cfg(test)]
mod tests;
