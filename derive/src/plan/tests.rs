//! Every branch of a round's plan (design §6), on a source of a hundred
//! blocks a day: September 20 holds blocks 100 to 199, September 21 blocks
//! 200 to 299, and so on up to the frontier, whose date is the open one.

use chrono::NaiveDate;

use super::*;
use crate::commit::Step;
use crate::source::{DateMap, DateRange};
use crate::table::TableFile;
use crate::testing::derived::{day, first_of, pinned};

/// This release's decoder version of the table.
const N: i64 = 3;

/// The source up to `frontier`.
fn source(frontier: i64) -> DateMap {
    pinned(frontier).dates
}

/// A table at this release's version with the head `head` and the low date
/// September `low`, derived from the date's first block in [`source`].
fn at(head: i64, low: u32) -> Option<Progress> {
    at_from(head, low, first_of(day(low)))
}

/// A table at this release's version whose low date September `low` was
/// derived from the block `first`.
fn at_from(head: i64, low: u32, first: i64) -> Option<Progress> {
    Some(Progress {
        version: N,
        head,
        low: day(low),
        first,
    })
}

fn read(date: u32, after: i64, through: i64) -> scan::Step {
    scan::Step {
        date: day(date),
        after,
        through,
    }
}

fn append(head: i64, date: u32, through: i64) -> Planned {
    Planned {
        read: read(date, head, through),
        commit: Step::Append {
            version: N,
            head,
            date: day(date),
            through,
        },
    }
}

/// The `whole` of September `date`, blocks `first` to `through`, planned at
/// the head `head` in September `head_date`.
fn whole(head: (i64, u32), date: u32, (first, through): (i64, i64), kind: FileKind) -> Planned {
    Planned {
        read: read(date, first - 1, through),
        commit: Step::Whole {
            version: N,
            head: head.0,
            head_date: day(head.1),
            date: day(date),
            through,
            kind,
        },
    }
}

/// A file of September `date` of `kind`, as a table's log describes it.
fn file(date: u32, name: &str, kind: Option<FileKind>) -> TableFile {
    TableFile {
        path: format!("date={}/{name}.parquet", day(date)),
        date: day(date),
        size: 1_000,
        records: Some(10),
        first_block: Some(0),
        last_block: Some(0),
        kind,
        decoder_version: Some(N),
    }
}

fn dates(steps: &[Planned]) -> Vec<NaiveDate> {
    steps.iter().map(Planned::date).collect()
}

/// No step.
fn nothing() -> Vec<Planned> {
    Vec::new()
}

fn admitted() -> Verdict {
    Verdict::Admitted { adopt: None }
}

fn other_id() -> SourceMismatch {
    SourceMismatch::TableId {
        recorded: "old-id".into(),
        found: "new-id".into(),
    }
}

#[test]
fn a_table_without_a_head_is_admitted_whatever_the_source_holds() {
    assert_eq!(admit(&source(150), N, None, None, false), admitted());
}

#[test]
fn a_head_inside_the_source_is_admitted_at_both_of_its_ends() {
    let pin = source(250);
    for head in [100, 199, 200, 250] {
        assert_eq!(
            admit(&pin, N, at(head, 20), None, false),
            admitted(),
            "{head}"
        );
    }
    // A table of an older decoder version is admitted too: it gets a start.
    let older = Some(Progress {
        version: N - 1,
        head: 150,
        low: day(20),
        first: first_of(day(20)),
    });
    assert_eq!(admit(&pin, N, older, None, false), admitted());
}

#[test]
fn a_table_of_a_newer_decoder_version_is_refused_before_anything_else() {
    let newer = Some(Progress {
        version: N + 1,
        head: 900,
        low: day(20),
        first: first_of(day(20)),
    });
    let ahead = Verdict::Refused(Refusal::DecoderVersionAhead {
        table: N + 1,
        release: N,
    });
    // Whatever else is wrong with it, and whatever the run was told.
    for (mismatch, adopt) in [
        (None, false),
        (Some(other_id()), false),
        (Some(other_id()), true),
    ] {
        assert_eq!(
            admit(&source(250), N, newer, mismatch.as_ref(), adopt),
            ahead
        );
    }
}

#[test]
fn a_table_of_another_chain_or_family_is_refused_also_when_told_to_adopt() {
    let chain = SourceMismatch::Chain {
        recorded: "eth-mainnet".into(),
        found: "base".into(),
    };
    let family = SourceMismatch::BlockType {
        recorded: "evm".into(),
        found: "solana".into(),
    };
    for mismatch in [chain, family] {
        for adopt in [false, true] {
            assert_eq!(
                admit(&source(250), N, at(150, 20), Some(&mismatch), adopt),
                Verdict::Refused(Refusal::OtherSource(mismatch.clone()))
            );
        }
    }
}

#[test]
fn a_recreated_source_is_refused_unless_the_run_adopts_it() {
    let pin = source(250);
    let changed = |head| {
        Verdict::Refused(Refusal::SourceChanged {
            recorded: "old-id".into(),
            found: "new-id".into(),
            head,
        })
    };
    assert_eq!(
        admit(&pin, N, at(150, 20), Some(&other_id()), false),
        changed(150)
    );
    // Before the head is looked at: the head means nothing in another lake.
    assert_eq!(
        admit(&pin, N, at(900, 20), Some(&other_id()), false),
        changed(900)
    );

    let adopted = |unbound| Verdict::Admitted {
        adopt: Some(Adoption {
            recorded: "old-id".into(),
            source: "new-id".into(),
            unbound,
        }),
    };
    assert_eq!(
        admit(&pin, N, at(150, 20), Some(&other_id()), true),
        adopted(false)
    );
}

#[test]
fn a_table_that_holds_nothing_adopts_a_recreated_source_by_itself() {
    // No commit derived anything into it (its first run refused the open
    // date, say): it is bound to no lake, has no block the new lake must
    // hold, and takes the new one whether the run was told to or not.
    let pin = source(250);
    let unbound = Verdict::Admitted {
        adopt: Some(Adoption {
            recorded: "old-id".into(),
            source: "new-id".into(),
            unbound: true,
        }),
    };
    for adopt_source in [false, true] {
        assert_eq!(
            admit(&pin, N, None, Some(&other_id()), adopt_source),
            unbound,
            "{adopt_source}"
        );
    }
    // Never a lake of another chain or block family.
    let chain = SourceMismatch::Chain {
        recorded: "eth-mainnet".into(),
        found: "base".into(),
    };
    assert_eq!(
        admit(&pin, N, None, Some(&chain), false),
        Verdict::Refused(Refusal::OtherSource(chain.clone()))
    );
}

#[test]
fn a_source_is_adopted_only_when_it_holds_the_head() {
    // The new lake starts at block 100 and ends at 250.
    let pin = source(250);
    assert_eq!(
        admit(&pin, N, at(99, 20), Some(&other_id()), true),
        Verdict::Refused(Refusal::SourceBehind {
            head: 99,
            first: 100,
            frontier: 250
        })
    );
    assert_eq!(
        admit(&pin, N, at(251, 20), Some(&other_id()), true),
        Verdict::PinAgain {
            head: 251,
            frontier: 250
        }
    );
}

#[test]
fn a_head_above_the_frontier_asks_for_a_second_pin() {
    let again = |head: i64, frontier: i64| Verdict::PinAgain { head, frontier };
    // In the open date.
    assert_eq!(
        admit(&source(220), N, at(250, 20), None, false),
        again(250, 220)
    );
    // The frontier is in an older date than the head.
    assert_eq!(
        admit(&source(150), N, at(250, 20), None, false),
        again(250, 150)
    );
    // A table of an older version is asked the same before its start: a
    // start would otherwise set the head back to the frontier.
    let older = Some(Progress {
        version: N - 1,
        head: 250,
        low: day(20),
        first: first_of(day(20)),
    });
    assert_eq!(admit(&source(220), N, older, None, false), again(250, 220));
}

#[test]
fn a_head_the_second_pin_holds_was_a_stale_pin() {
    let stale = |frontier: i64| Refusal::StalePin {
        head: 250,
        pinned: 220,
        frontier,
    };
    // The source reached the head exactly, or passed it.
    assert_eq!(above_frontier(250, &source(220), &source(250)), stale(250));
    assert_eq!(above_frontier(250, &source(220), &source(310)), stale(310));
    assert!(stale(250).is_conflict());
}

#[test]
fn a_head_above_the_second_pin_too_is_a_source_that_is_behind() {
    let behind = Refusal::SourceBehind {
        head: 250,
        first: 100,
        frontier: 249,
    };
    assert_eq!(above_frontier(250, &source(220), &source(249)), behind);
    assert!(!behind.is_conflict());
    // The frontier in an older date than the head.
    assert_eq!(
        above_frontier(250, &source(150), &source(150)),
        Refusal::SourceBehind {
            head: 250,
            first: 100,
            frontier: 150
        }
    );
}

#[test]
fn a_head_below_the_first_block_of_the_source_is_refused() {
    let behind = Verdict::Refused(Refusal::SourceBehind {
        head: 99,
        first: 100,
        frontier: 250,
    });
    assert_eq!(admit(&source(250), N, at(99, 20), None, false), behind);
    // Also for a table of an older version.
    let older = Some(Progress {
        version: N - 1,
        head: 99,
        low: day(20),
        first: first_of(day(20)),
    });
    assert_eq!(admit(&source(250), N, older, None, false), behind);
}

#[test]
fn a_table_without_a_head_starts_at_the_open_date() {
    let start = |below: Option<Progress>| {
        vec![Planned {
            read: read(21, 199, 250),
            commit: Step::Start {
                version: below.map(|progress| progress.version),
                planned_head: below.map(|progress| progress.head),
                planned_first: below.map(|progress| progress.first),
                date: day(21),
                head: 250,
                from: 200,
            },
        }]
    };
    assert_eq!(heads(&source(250), N, None), start(None));
    // So does a table of an older decoder version, wherever its head is,
    // planned at its head and first block as well as its version: a run of
    // the older release that moves them meanwhile is another run's commit.
    for head in [120, 250] {
        let older = Some(Progress {
            version: N - 1,
            head,
            low: day(20),
            first: 130,
        });
        assert_eq!(heads(&source(250), N, older), start(older));
    }
    let step = &heads(&source(250), N, None)[0];
    assert_eq!(
        (step.kind(), step.files_kind()),
        ("start", FileKind::Append)
    );
}

#[test]
fn a_source_of_one_date_starts_at_its_first_block() {
    assert_eq!(
        heads(&source(150), N, None),
        [Planned {
            read: read(20, 99, 150),
            commit: Step::Start {
                version: None,
                planned_head: None,
                planned_first: None,
                date: day(20),
                head: 150,
                from: 100,
            },
        }]
    );
}

#[test]
fn a_head_at_the_frontier_has_nothing_to_do() {
    // In the open date, and at the last block of a date that just closed
    // when the source holds nothing after it yet.
    assert_eq!(heads(&source(250), N, at(250, 20)), nothing());
    assert_eq!(heads(&source(199), N, at(199, 20)), nothing());
}

#[test]
fn a_head_in_the_open_date_appends_up_to_the_frontier() {
    assert_eq!(heads(&source(250), N, at(220, 20)), [append(220, 21, 250)]);
    assert_eq!(heads(&source(250), N, at(200, 20)), [append(200, 21, 250)]);
}

#[test]
fn a_date_that_closed_gets_its_tail_and_the_open_date_follows_whole() {
    let steps = heads(&source(250), N, at(150, 20));
    assert_eq!(
        steps,
        [
            append(150, 20, 199),
            whole((199, 20), 21, (200, 250), FileKind::Append),
        ]
    );
    assert_eq!(steps[1].kind(), "whole");
}

#[test]
fn a_date_that_closed_at_its_last_block_has_no_tail() {
    // The previous run stopped exactly at the day's last block.
    assert_eq!(
        heads(&source(250), N, at(199, 20)),
        [whole((199, 20), 21, (200, 250), FileKind::Append)]
    );
}

#[test]
fn an_outage_is_caught_up_one_date_at_a_time_oldest_first() {
    // The head stopped in September 20; the source is in September 23.
    assert_eq!(
        heads(&source(420), N, at(150, 20)),
        [
            append(150, 20, 199),
            whole((199, 20), 21, (200, 299), FileKind::Whole),
            whole((299, 21), 22, (300, 399), FileKind::Whole),
            whole((399, 22), 23, (400, 420), FileKind::Append),
        ]
    );
    // Without a tail, the same from the first date above the head.
    assert_eq!(
        dates(&heads(&source(420), N, at(199, 20))),
        [day(21), day(22), day(23)]
    );
}

#[test]
fn the_open_date_is_an_append_also_when_the_frontier_is_its_last_block() {
    // Nothing says the open date is complete: only a later date does.
    assert_eq!(
        heads(&source(299), N, at(199, 20)),
        [whole((199, 20), 21, (200, 299), FileKind::Append)]
    );
}

#[test]
fn nothing_is_planned_for_a_table_that_would_not_be_admitted() {
    let newer = Some(Progress {
        version: N + 1,
        head: 150,
        low: day(20),
        first: first_of(day(20)),
    });
    assert_eq!(heads(&source(250), N, newer), nothing());
    // A head above the frontier, in the same date and in a later one, and a
    // head below the first block.
    assert_eq!(heads(&source(220), N, at(250, 20)), nothing());
    assert_eq!(heads(&source(150), N, at(250, 20)), nothing());
    assert_eq!(heads(&source(250), N, at(99, 20)), nothing());
}

#[test]
fn seals_are_the_closed_dates_with_an_append_file_newest_first() {
    let pin = source(450);
    let files = FileIndex::new([
        // September 20: sealed.
        file(20, "a", Some(FileKind::Whole)),
        // September 21: a whole file and an incremental piece.
        file(21, "a", Some(FileKind::Whole)),
        file(21, "b", Some(FileKind::Append)),
        // September 22: incremental pieces only.
        file(22, "a", Some(FileKind::Append)),
        file(22, "b", Some(FileKind::Append)),
        // September 23, the open date.
        file(23, "a", Some(FileKind::Append)),
    ]);
    let seal = |date: u32, first: i64, last: i64| Planned {
        read: read(date, first - 1, last),
        commit: Step::Seal {
            version: N,
            date: day(date),
            last,
        },
    };
    let steps = seals(&pin, N, at(450, 20), &files);
    assert_eq!(steps, [seal(22, 300, 399), seal(21, 200, 299)]);
    assert_eq!(
        (steps[0].kind(), steps[0].files_kind()),
        ("seal", FileKind::Whole)
    );
}

#[test]
fn a_date_is_sealed_only_inside_the_region_and_derived_to_its_end() {
    let pin = source(450);
    let pieces = FileIndex::new((20..=23).map(|date| file(date, "a", Some(FileKind::Append))));
    // Below the low date a date holds an older version: not this run's to
    // seal.
    assert_eq!(
        dates(&seals(&pin, N, at(450, 22), &pieces)),
        [day(22)],
        "low at September 22"
    );
    // The head stopped inside September 21 (the budget ended the catch-up):
    // the date is closed in the source and not derived to its end.
    assert_eq!(
        dates(&seals(&pin, N, at(250, 20), &pieces)),
        [day(20)],
        "head inside September 21"
    );
    // At its last block it is.
    assert_eq!(
        dates(&seals(&pin, N, at(299, 20), &pieces)),
        [day(21), day(20)]
    );
}

#[test]
fn nothing_is_sealed_without_an_append_file_or_at_another_version() {
    let pin = source(450);
    let sealed = FileIndex::new([
        file(20, "a", Some(FileKind::Whole)),
        // A file without the tag is not an incremental piece of derive's.
        file(21, "a", None),
    ]);
    assert_eq!(seals(&pin, N, at(450, 20), &sealed), nothing());
    // A date without a file derived no row: nothing to seal.
    assert_eq!(
        seals(&pin, N, at(450, 20), &FileIndex::default()),
        nothing()
    );

    let pieces = FileIndex::new([file(20, "a", Some(FileKind::Append))]);
    assert_eq!(seals(&pin, N, None, &pieces), nothing());
    let older = Some(Progress {
        version: N - 1,
        head: 450,
        low: day(20),
        first: first_of(day(20)),
    });
    assert_eq!(seals(&pin, N, older, &pieces), nothing());
}

/// The backfill of September `date`, blocks `first` to `last`, planned at
/// the low date September `low` and the first block `low_first` of it.
fn backfilled_at(low: (u32, i64), date: u32, first: i64, last: i64) -> Planned {
    Planned {
        read: read(date, first - 1, last),
        commit: Step::Backfill {
            version: N,
            low: day(low.0),
            first: low.1,
            date: day(date),
            from: first,
        },
    }
}

/// The backfill of September `date` of [`source`], blocks `first` to
/// `last`, below the low date September `low`.
fn backfilled(low: u32, date: u32, first: i64, last: i64) -> Planned {
    backfilled_at((low, first_of(day(low))), date, first, last)
}

#[test]
fn a_backfill_batch_is_the_dates_just_below_low_newest_first() {
    let pin = source(450);
    let plan = backfill(&pin, N, at(450, 23), 2, None);
    // Each date is planned at the low date the one before it leaves.
    assert_eq!(
        plan.batch,
        [backfilled(23, 22, 300, 399), backfilled(22, 21, 200, 299)]
    );
    assert_eq!(plan.remaining, 3);
    assert_eq!(
        (plan.batch[0].kind(), plan.batch[0].files_kind()),
        ("backfill", FileKind::Whole)
    );

    // One date at a time.
    let plan = backfill(&pin, N, at(450, 22), 1, None);
    assert_eq!(plan.batch, [backfilled(22, 21, 200, 299)]);
    assert_eq!(plan.remaining, 2);

    // More at once than there are dates left.
    let plan = backfill(&pin, N, at(450, 21), 8, None);
    assert_eq!(plan.batch, [backfilled(21, 20, 100, 199)]);
    assert_eq!(plan.remaining, 1);
}

#[test]
fn the_backfill_is_finished_when_low_is_the_first_date_of_the_source() {
    let pin = source(450);
    let done = Backfill {
        batch: Vec::new(),
        remaining: 0,
    };
    assert_eq!(backfill(&pin, N, at(450, 20), 2, None), done);
    assert_eq!(backfill_remaining(&pin, day(20)), 0);
    // A low date older than the source's first: the source lost its oldest
    // dates, and nothing below is left to derive.
    assert_eq!(backfill(&pin, N, at(450, 15), 2, None), done);
    // A source of one date has nothing but its open date.
    assert_eq!(backfill(&source(150), N, at(150, 20), 2, None), done);
}

#[test]
fn the_backfill_never_takes_the_open_date() {
    // A low date above the open date is no state a run leaves; even then the
    // open date, which still grows, is not derived as a whole.
    let pin = source(450);
    let low_above = Some(Progress {
        version: N,
        head: 450,
        low: day(25),
        first: first_of(day(25)),
    });
    let plan = backfill(&pin, N, low_above, 8, None);
    assert_eq!(dates(&plan.batch), [day(22), day(21), day(20)]);
    assert_eq!(plan.remaining, 3);
    assert_eq!(backfill_remaining(&pin, day(25)), 3);
}

#[test]
fn max_dates_caps_a_batch_and_zero_backfills_nothing() {
    let pin = source(450);
    // `--max-dates 0`: head and seals only, with the backfill still to do.
    let none = backfill(&pin, N, at(450, 23), 2, Some(0));
    assert_eq!(none.batch, nothing());
    assert_eq!(none.remaining, 3);
    // One date left of the cap, two at once.
    let one = backfill(&pin, N, at(450, 23), 2, Some(1));
    assert_eq!(dates(&one.batch), [day(22)]);
    assert_eq!(one.remaining, 3);
    // A cap above what fits in a batch does not widen it.
    let two = backfill(&pin, N, at(450, 23), 2, Some(100));
    assert_eq!(dates(&two.batch), [day(22), day(21)]);
    assert_eq!(
        dates(&backfill(&pin, N, at(450, 23), 2, Some(u64::MAX)).batch).len(),
        2
    );
}

#[test]
fn nothing_is_backfilled_before_the_start_or_at_another_version() {
    let pin = source(450);
    let nothing = Backfill {
        batch: Vec::new(),
        remaining: 0,
    };
    assert_eq!(backfill(&pin, N, None, 2, None), nothing);
    for version in [N - 1, N + 1] {
        let other = Some(Progress {
            version,
            head: 450,
            low: day(23),
            first: first_of(day(23)),
        });
        assert_eq!(backfill(&pin, N, other, 2, None), nothing, "{version}");
    }
}

#[test]
fn the_backfill_follows_the_dates_of_the_source_not_the_calendar() {
    // A source without a block on September 21 and 22.
    let range = |date: u32, first: i64, last: i64| DateRange {
        date: day(date),
        first,
        last,
        files: 1,
    };
    let pin = DateMap::new(vec![
        range(20, 100, 199),
        range(23, 200, 299),
        range(24, 300, 350),
    ])
    .expect("a date map");
    let plan = backfill(&pin, N, at_from(350, 24, 300), 2, None);
    assert_eq!(
        plan.batch,
        [
            backfilled_at((24, 300), 23, 200, 299),
            backfilled_at((23, 200), 20, 100, 199)
        ]
    );
    // The head's catch-up walks the same dates.
    assert_eq!(
        heads(&pin, N, at(150, 20)),
        [
            append(150, 20, 199),
            whole((199, 20), 23, (200, 299), FileKind::Whole),
            whole((299, 23), 24, (300, 350), FileKind::Append),
        ]
    );
}

#[test]
fn the_steps_of_a_list_follow_from_one_another() {
    // What one step leaves is what the next was planned at: the commit
    // function checks each against the table.
    let steps = heads(&source(420), N, at(150, 20));
    let mut head = 150;
    for step in &steps {
        match &step.commit {
            Step::Append {
                head: planned,
                through,
                ..
            }
            | Step::Whole {
                head: planned,
                through,
                ..
            } => {
                assert_eq!(*planned, head, "{step:?}");
                assert_eq!(step.read.through, *through);
                head = *through;
            }
            other => panic!("not a head step: {other:?}"),
        }
    }
    assert_eq!(head, 420, "the last step ends at the frontier");
    // Every block from the head to the frontier is read once.
    let mut next = 151;
    for step in &steps {
        assert_eq!(step.read.after + 1, next, "{step:?}");
        next = step.read.through + 1;
    }
    assert_eq!(next, 421);
}

/// The refill of September 21, whose blocks start at 200 in [`source`],
/// recorded from the block `first`, derived up to `through` as `kind`.
fn refilled(head: i64, first: i64, through: i64, kind: FileKind) -> Planned {
    Planned {
        read: read(21, 199, through),
        commit: Step::Refill {
            version: N,
            head,
            low: day(21),
            first,
            from: 200,
            through,
            kind,
        },
    }
}

#[test]
fn a_refill_is_due_when_the_low_date_starts_below_the_block_it_was_derived_from() {
    // The open low date, derived from 230 while the source began there: it
    // is derived again from 200 up to the head, as `append` files.
    let step = refill(&source(250), N, at_from(250, 21, 230)).expect("a refill");
    assert_eq!(step, refilled(250, 230, 250, FileKind::Append));
    assert_eq!(
        (step.kind(), step.files_kind(), step.date()),
        ("refill", FileKind::Append, day(21))
    );
    // A closed low date below the date of the head: to its last block, as
    // `whole` files.
    assert_eq!(
        refill(&source(450), N, at_from(450, 21, 230)),
        Some(refilled(450, 230, 299, FileKind::Whole))
    );
    // A closed low date the head is inside of: up to the head, as `append`
    // files, which its seal makes whole once the head passed its end...
    assert_eq!(
        refill(&source(450), N, at_from(250, 21, 230)),
        Some(refilled(250, 230, 250, FileKind::Append))
    );
    // ... and to its last block as `whole` files when the head is there.
    assert_eq!(
        refill(&source(450), N, at_from(299, 21, 230)),
        Some(refilled(299, 230, 299, FileKind::Whole))
    );
    // The open date is never whole, even at a frontier on its last block.
    assert_eq!(
        refill(&source(299), N, at_from(299, 21, 230)),
        Some(refilled(299, 230, 299, FileKind::Append))
    );
}

/// The source up to `frontier`, from the block `first` on: a lake that lost
/// its blocks below `first`, or never had them. Its first date starts at
/// `first`, and it has no date below.
fn source_from(first: i64, frontier: i64) -> DateMap {
    let dates = source(frontier)
        .iter()
        .filter(|date| date.last >= first)
        .map(|date| DateRange {
            first: date.first.max(first),
            ..date.clone()
        })
        .collect();
    DateMap::new(dates).expect("a source with a block")
}

#[test]
fn no_refill_is_due_for_a_low_date_the_source_holds_no_more_of() {
    let pin = source(450);
    // The low date starts where it was derived from.
    assert_eq!(refill(&pin, N, at(450, 21)), None);
    // The source lost blocks at its front, or the low date altogether:
    // nothing is derived again, and the head's admission says the rest.
    assert_eq!(refill(&source_from(230, 450), N, at(450, 21)), None);
    assert_eq!(refill(&source_from(330, 450), N, at(450, 21)), None);
    assert_eq!(refill(&pin, N, at_from(450, 15, 50)), None);
    // No progress, another version, a head outside the pin, a low date
    // above the date of the head (no state a commit leaves).
    assert_eq!(refill(&pin, N, None), None);
    for version in [N - 1, N + 1] {
        let other = Some(Progress {
            version,
            head: 450,
            low: day(21),
            first: 230,
        });
        assert_eq!(refill(&pin, N, other), None, "{version}");
    }
    assert_eq!(refill(&pin, N, at_from(500, 21, 230)), None);
    assert_eq!(refill(&pin, N, at_from(250, 23, 430)), None);
}

#[test]
fn while_a_refill_is_due_the_low_date_is_not_sealed_and_nothing_is_backfilled() {
    let pin = source(450);
    let pieces = FileIndex::new((21..=23).map(|date| file(date, "a", Some(FileKind::Append))));
    // The refill takes the place of the low date's seal; the dates above are
    // sealed as ever.
    assert_eq!(
        dates(&seals(&pin, N, at_from(450, 21, 230), &pieces)),
        [day(22)]
    );
    assert_eq!(
        dates(&seals(&pin, N, at(450, 21), &pieces)),
        [day(22), day(21)]
    );
    // No date below the low date commits before it is whole: the backfill
    // waits, and still counts what it has left.
    let waiting = backfill(&pin, N, at_from(450, 22, 330), 2, None);
    assert_eq!(
        waiting,
        Backfill {
            batch: Vec::new(),
            remaining: 2
        }
    );
    // Once it is refilled, the backfill goes on from the date's first block.
    let plan = backfill(&pin, N, at(450, 22), 2, None);
    assert_eq!(
        plan.batch,
        [backfilled(22, 21, 200, 299), backfilled(21, 20, 100, 199)]
    );
}

/// The source lost blocks the table derived, at its front: they are in the
/// table's pieces only. No seal derives the date without them, and nothing
/// is derived below it, until the source holds them again.
#[test]
fn the_first_date_of_a_source_that_lost_blocks_at_its_front_is_not_sealed() {
    let pieces = FileIndex::new((21..=23).map(|date| file(date, "a", Some(FileKind::Append))));
    // September 21 was derived from block 200; September 24 is open.
    let table = at(550, 21);
    assert_eq!(
        dates(&seals(&source(550), N, table, &pieces)),
        [day(23), day(22), day(21)]
    );

    // The source starts at block 230 now: September 21 is short of 200 to
    // 229, which only its pieces hold.
    let lost_front = source_from(230, 550);
    assert_eq!(admit(&lost_front, N, table, None, false), admitted());
    assert_eq!(refill(&lost_front, N, table), None);
    assert_eq!(
        dates(&seals(&lost_front, N, table, &pieces)),
        [day(23), day(22)]
    );
    let nothing_below = Backfill {
        batch: Vec::new(),
        remaining: 0,
    };
    assert_eq!(backfill(&lost_front, N, table, 2, None), nothing_below);

    // The source lost all of September 21 and the first blocks of September
    // 22: September 22 is the region's first date in the source, and short.
    let lost_date = source_from(330, 550);
    assert_eq!(admit(&lost_date, N, table, None, false), admitted());
    assert_eq!(refill(&lost_date, N, table), None);
    assert_eq!(dates(&seals(&lost_date, N, table, &pieces)), [day(23)]);
    assert_eq!(backfill(&lost_date, N, table, 2, None), nothing_below);
    // Without September 21 the source cannot show that it holds all of
    // September 22: that date waits as well.
    let at_a_boundary = source_from(300, 550);
    assert_eq!(dates(&seals(&at_a_boundary, N, table, &pieces)), [day(23)]);

    // Once the source holds the blocks again, every date is sealed, the low
    // date from the block it was derived from.
    let sealed = seals(&source(550), N, table, &pieces);
    assert_eq!(dates(&sealed), [day(23), day(22), day(21)]);
    assert_eq!(sealed[2].read, read(21, 199, 299));
}

#[test]
fn each_date_of_a_backfill_batch_is_planned_at_the_first_block_the_one_before_leaves() {
    let plan = backfill(&source(450), N, at(450, 23), 3, None);
    let mut low = (day(23), 400);
    for step in &plan.batch {
        let Step::Backfill {
            low: planned,
            first,
            date,
            from,
            ..
        } = step.commit
        else {
            panic!("{step:?}");
        };
        assert_eq!((planned, first), low, "{step:?}");
        assert_eq!(from, step.read.after + 1);
        low = (date, from);
    }
    assert_eq!(low, (day(20), 100));
}
