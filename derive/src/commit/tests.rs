//! Tests of the commit function on tables on disk. Every step is committed
//! for real; what it wrote is read from the log entry and from the files of
//! the active `add`s. Another writer is a second handle of the table, or a
//! log entry written by hand at the point where a real writer would win the
//! version.
//!
//! The source of these tests holds a hundred blocks a day from block 100 on
//! September 20: September 21 is blocks 200 to 299.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use deltalake_core::arrow::array::RecordBatch;
use deltalake_core::arrow::compute::concat_batches;
use deltalake_core::checkpoints::cleanup_expired_logs_for;
use deltalake_core::kernel::Add;

use super::*;
use crate::table::FileIndex;
use crate::testing::derived::{
    actions_of, active, commit_json, commit_path, context, create, day, files_on_disk, first_of,
    foreign_commit, foreign_entry, kinds, log_listing, open, paths, pinned, progress, records,
    rows, table_rows, temp_root, values, write, write_files, N, SOURCE_ID, SPEC,
};
use crate::writer::BlockRows;

/// September 21 as a Delta `date` value.
const DAY_21: i64 = 20_717;

/// A context whose attempts `fault` decides to fail.
fn faulty(
    frontier: i64,
    fault: impl Fn(Point, u32) -> Option<String> + Send + Sync + 'static,
) -> Context {
    Context {
        fault: Some(Box::new(fault)),
        ..context(frontier)
    }
}

/// Commits `step`, which must land.
async fn land(context: &Context, table: &mut Table, step: &Step, written: &Written) -> Landed {
    match commit(context, table, step, written).await {
        Ok(Outcome::Landed(landed)) => landed,
        other => panic!("{step} did not land: {other:?}"),
    }
}

/// Commits `step`, which must be refused by an assertion.
async fn guard(context: &Context, table: &mut Table, step: &Step, written: &Written) -> String {
    match commit(context, table, step, written).await {
        Err(CommitError::Guard(message)) => message,
        other => panic!("{step} was not refused: {other:?}"),
    }
}

/// The progress of a table whose low date September `low` was derived from
/// its first block, as every step but a `refill` of this gapless source
/// leaves it.
fn progress_of(version: i64, head: i64, low: u32) -> Option<Progress> {
    progress_from(version, head, low, first_of(day(low)))
}

/// The progress of a table whose low date was derived from `first`.
fn progress_from(version: i64, head: i64, low: u32, first: i64) -> Option<Progress> {
    Some(Progress {
        version,
        head,
        low: day(low),
        first,
    })
}

/// The `start` of a table without progress at September 21, up to `head`.
fn start(head: i64) -> Step {
    Step::Start {
        version: None,
        planned_head: None,
        planned_first: None,
        date: day(21),
        head,
        from: 200,
    }
}

/// The `backfill` of September `date` below the low date September
/// `low`, each derived from its first block.
fn backfill(low: u32, date: u32) -> Step {
    Step::Backfill {
        version: N,
        low: day(low),
        first: first_of(day(low)),
        date: day(date),
        from: first_of(day(date)),
    }
}

/// A table started when the source's frontier was 220, in September 21:
/// version 1, the rows of blocks 200 to 220 in one `append` file.
async fn started(root: &Path) -> (Table, Written) {
    let mut table = create(root, &SPEC).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=220, 2, "a"),
    )
    .await;
    land(&context(220), &mut table, &start(220), &written).await;
    (table, written)
}

/// Appends the rows of `(head, through]` to September 21.
async fn append(table: &mut Table, head: i64, through: i64) -> Written {
    let written = write(
        table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, head + 1..=through, 2, "a"),
    )
    .await;
    let step = Step::Append {
        version: N,
        head,
        date: day(21),
        through,
    };
    land(&context(through), table, &step, &written).await;
    written
}

/// A table whose September 21 grew to its last block in three pieces:
/// version 3, head 299, 200 rows.
async fn grown(root: &Path) -> (Table, Vec<Written>) {
    let (mut table, first) = started(root).await;
    let second = append(&mut table, 220, 260).await;
    let third = append(&mut table, 260, 299).await;
    (table, vec![first, second, third])
}

fn seal() -> Step {
    Step::Seal {
        version: N,
        date: day(21),
        last: 299,
    }
}

/// The whole of September 21, as [`grown`] derived it piece by piece.
fn whole_day() -> RecordBatch {
    rows(&SPEC, 200..=299, 2, "a")
}

#[tokio::test]
async fn a_start_begins_the_region_at_the_open_date() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    let batch = rows(&SPEC, 200..=220, 2, "a");
    let written = write(&table, day(21), FileKind::Append, &batch).await;
    let landed = land(&context(220), &mut table, &start(220), &written).await;
    assert_eq!(
        landed,
        Landed {
            version: 1,
            attempts: 1,
            recovered: false,
            data_change: true,
            files_removed: 0,
            rows_removed: Some(0),
            progress: progress_of(N, 220, 21),
            inconsistency: None,
            checkpoint: Checkpoint::NotDue,
        }
    );
    // The handle is at its own commit, and says what a fresh one says.
    assert_eq!(table.version(), 1);
    assert_eq!(table.progress().await.unwrap(), progress_of(N, 220, 21));
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 220, 21));
    assert_eq!(active(&table), paths(&written));
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));

    // The commit as it is in the log.
    let entry = commit_json(&root, SPEC.name, 1);
    assert_eq!(
        kinds(&entry),
        ["commitInfo", "add", "txn", "txn", "txn", "txn"]
    );
    // The first block of the region is the open date's first block.
    assert_eq!(records(&root, SPEC.name, 1), (N, 220, DAY_21, 200));
    let add = actions_of(&entry, "add")[0];
    assert_eq!(add["dataChange"], json!(true));
    assert_eq!(add["partitionValues"], json!({"date": "2026-09-21"}));
    assert_eq!(
        add["tags"],
        json!({"fireparq.derive.decoderVersion": "1", "fireparq.derive.kind": "append"})
    );
    let info = actions_of(&entry, "commitInfo")[0];
    assert_eq!(info["operation"], json!("WRITE"));
    assert_eq!(
        info["operationParameters"],
        json!({"mode": "Overwrite", "predicate": "date = '2026-09-21'"})
    );
    assert_eq!(info["fireparq.derive.run_id"], json!("run-1"));
    assert_eq!(
        info["fireparq.derive.version"],
        json!(env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(info["fireparq.derive.step"], json!("start"));
    assert_eq!(info["fireparq.derive.decoder_version"], json!(N));
    assert_eq!(info["fireparq.derive.source_frontier"], json!(220));
    assert_eq!(info["fireparq.derive.source_table_id"], json!(SOURCE_ID));
    let id = info["fireparq.derive.commit"].as_str().expect("an id");
    assert!(Uuid::parse_str(id).is_ok(), "{id}");
}

#[tokio::test]
async fn an_append_adds_the_rows_of_a_block_range_and_moves_the_head() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let batch = rows(&SPEC, 221..=240, 2, "a");
    let written = write(&table, day(21), FileKind::Append, &batch).await;
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let landed = land(&context(240), &mut table, &step, &written).await;
    assert_eq!(
        (landed.version, landed.attempts, landed.files_removed),
        (2, 1, 0)
    );
    assert!(landed.data_change);
    assert_eq!(landed.progress, progress_of(N, 240, 21));

    let entry = commit_json(&root, SPEC.name, 2);
    assert_eq!(
        kinds(&entry),
        ["commitInfo", "add", "txn", "txn", "txn", "txn"]
    );
    assert_eq!(records(&root, SPEC.name, 2), (N, 240, DAY_21, 200));
    let info = actions_of(&entry, "commitInfo")[0];
    assert_eq!(info["operationParameters"]["mode"], json!("Append"));
    assert_eq!(info["fireparq.derive.step"], json!("append"));
    // Every attempt has an id of its own.
    let started = commit_json(&root, SPEC.name, 1);
    assert_ne!(
        info["fireparq.derive.commit"],
        actions_of(&started, "commitInfo")[0]["fireparq.derive.commit"]
    );

    // Both pieces are in the date, in block order, each row once.
    let mut both = paths(&first);
    both.extend(paths(&written));
    assert_eq!(active(&table), both);
    assert_eq!(
        table_rows(&root, &table)[&day(21)],
        values(&SPEC, &rows(&SPEC, 200..=240, 2, "a"))
    );
    assert!(table.files().unwrap().has_append(day(21)));
}

#[tokio::test]
async fn a_step_that_derives_no_row_still_commits_and_moves_the_records() {
    let (_dir, root) = temp_root();
    // A start without a row: the table has its progress and no file.
    let mut table = create(&root, &SPEC).await;
    let nothing = Written::nothing(day(21), FileKind::Append);
    let landed = land(&context(220), &mut table, &start(220), &nothing).await;
    assert_eq!(landed.version, 1);
    assert_eq!(
        kinds(&commit_json(&root, SPEC.name, 1)),
        ["commitInfo", "txn", "txn", "txn", "txn"]
    );
    assert!(table.files().unwrap().is_empty());

    // An append without a row: the version advances and the head moves.
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 250,
    };
    let landed = land(&context(250), &mut table, &step, &nothing).await;
    assert_eq!((landed.version, landed.attempts), (2, 1));
    assert_eq!(table.version(), 2);
    assert_eq!(
        kinds(&commit_json(&root, SPEC.name, 2)),
        ["commitInfo", "txn", "txn", "txn", "txn"]
    );
    assert_eq!(records(&root, SPEC.name, 2), (N, 250, DAY_21, 200));
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 250, 21));
    assert!(open(&root, &SPEC).await.files().unwrap().is_empty());
    assert!(files_on_disk(&root, SPEC.name).is_empty());
}

#[tokio::test]
async fn a_whole_date_above_the_head_is_committed_as_the_kind_the_step_gives() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    // September 22, closed and derived to its last block: `whole`.
    let batch = rows(&SPEC, 300..=399, 1, "a");
    let written = write(&table, day(22), FileKind::Whole, &batch).await;
    let step = Step::Whole {
        version: N,
        head: 220,
        head_date: day(21),
        date: day(22),
        through: 399,
        kind: FileKind::Whole,
    };
    let landed = land(&context(450), &mut table, &step, &written).await;
    assert_eq!(landed.progress, progress_of(N, 399, 21));
    assert_eq!(landed.rows_removed, Some(0));
    assert_eq!(records(&root, SPEC.name, 2), (N, 399, DAY_21, 200));
    let files = table.files().unwrap();
    assert!(!files.has_append(day(22)) && files.has_append(day(21)));
    assert_eq!(files.rows(day(22)), Some(100));

    // The open date after it, up to the frontier: `append`.
    let written = write(
        &table,
        day(23),
        FileKind::Append,
        &rows(&SPEC, 400..=450, 1, "a"),
    )
    .await;
    let step = Step::Whole {
        version: N,
        head: 399,
        head_date: day(22),
        date: day(23),
        through: 450,
        kind: FileKind::Append,
    };
    let landed = land(&context(450), &mut table, &step, &written).await;
    assert_eq!(landed.progress, progress_of(N, 450, 21));
    assert!(table.files().unwrap().has_append(day(23)));

    // Never the date of the head itself, or one below it.
    for date in [day(23), day(22)] {
        let step = Step::Whole {
            version: N,
            head: 450,
            head_date: day(23),
            date,
            through: 460,
            kind: FileKind::Append,
        };
        let nothing = Written::nothing(date, FileKind::Append);
        let refused = guard(&context(460), &mut table, &step, &nothing).await;
        assert!(
            refused.contains("a date above the date of the head (2026-09-23)"),
            "{refused}"
        );
    }
    assert_eq!(table.version(), 3);
}

/// Commits a file of September 20 that an older release derived, below the
/// low date of the table: no progress record moves.
async fn old_day(table: &mut Table, salt: &str) -> Add {
    let mut old = write(
        table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, salt),
    )
    .await;
    let add = old.files.remove(0);
    foreign_commit(table, vec![Action::Add(add.clone())], vec![]).await;
    add
}

#[tokio::test]
async fn a_backfill_replaces_the_date_below_the_low_date_and_moves_it_down() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let old = old_day(&mut table, "old").await;
    let batch = rows(&SPEC, 100..=199, 2, "new");
    let written = write(&table, day(20), FileKind::Whole, &batch).await;
    let step = backfill(21, 20);
    let landed = land(&context(220), &mut table, &step, &written).await;
    assert_eq!(
        (landed.version, landed.files_removed, landed.rows_removed),
        (3, 1, Some(100))
    );
    assert!(landed.data_change);
    assert_eq!(landed.progress, progress_from(N, 220, 20, 100));

    let entry = commit_json(&root, SPEC.name, 3);
    assert_eq!(
        kinds(&entry),
        ["commitInfo", "remove", "add", "txn", "txn", "txn", "txn"]
    );
    // The first block moves down with the low date, to its first block.
    assert_eq!(records(&root, SPEC.name, 3), (N, 220, DAY_21 - 1, 100));
    let remove = actions_of(&entry, "remove")[0];
    assert_eq!(remove["path"], json!(old.path));
    assert_eq!(remove["dataChange"], json!(true));
    assert!(remove["deletionTimestamp"].as_i64().unwrap() > 0);
    assert_eq!(actions_of(&entry, "add")[0]["dataChange"], json!(true));
    // The date holds the new rows, each once; the replaced file stays on
    // disk for the VACUUM.
    assert_eq!(table_rows(&root, &table)[&day(20)], values(&SPEC, &batch));
    assert!(files_on_disk(&root, SPEC.name).contains(&old.path));
}

#[tokio::test]
async fn a_foreign_commit_between_plan_and_commit_is_answered_by_a_reload() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    // Another writer commits through its own handle: no file, no record of
    // derive, like the `VACUUM START` of the maintenance job.
    let mut other = open(&root, &SPEC).await;
    foreign_commit(&mut other, vec![], vec![]).await;
    assert_eq!((table.version(), other.version()), (1, 2));

    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let landed = land(&context(240), &mut table, &step, &written).await;
    // The first attempt lost version 2; the second landed the same files on
    // top of it.
    assert_eq!((landed.version, landed.attempts), (3, 2));
    assert!(!landed.recovered);
    assert_eq!(table.version(), 3);
    let entry = commit_json(&root, SPEC.name, 3);
    assert_eq!(
        actions_of(&entry, "add")
            .iter()
            .map(|add| add["path"].as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>(),
        paths(&written)
    );
    let mut both = paths(&first);
    both.extend(paths(&written));
    assert_eq!(active(&open(&root, &SPEC).await), both);
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 240, 21));
    assert_eq!(log_listing(&root, SPEC.name).len(), 4);
}

#[tokio::test]
async fn the_removes_are_those_of_the_snapshot_committed_on_and_a_list_is_never_reused() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    // September 20 holds a file A of an older release.
    let a = old_day(&mut table, "old").await;
    assert_eq!(table.version(), 2);
    let batch = rows(&SPEC, 100..=199, 2, "new");
    let written = write(&table, day(20), FileKind::Whole, &batch).await;

    // Before the backfill commits, another writer replaces A with B (the
    // same rows in another file, no data change) at version 3.
    let mut other = open(&root, &SPEC).await;
    let mut b = write(
        &other,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, "old"),
    )
    .await;
    let mut b = b.files.remove(0);
    b.data_change = false;
    let mut actions: Vec<Action> = other
        .date_removes(day(20))
        .unwrap()
        .into_iter()
        .map(|(_, mut remove)| {
            remove.data_change = false;
            Action::Remove(remove)
        })
        .collect();
    actions.push(Action::Add(b.clone()));
    foreign_commit(&mut other, actions, vec![]).await;
    assert_eq!(active(&other).len(), 2);
    // The handle of the backfill still sees A.
    let stale: Vec<String> = table
        .date_files(day(20))
        .unwrap()
        .into_iter()
        .map(|file| file.path)
        .collect();
    assert_eq!(stale, std::slice::from_ref(&a.path));

    let landed = land(&context(220), &mut table, &backfill(21, 20), &written).await;
    assert_eq!((landed.version, landed.attempts), (4, 2));
    assert_eq!((landed.files_removed, landed.rows_removed), (1, Some(100)));

    // The commit that landed removes B, the file of the snapshot it was
    // built on, and not A, the file of the snapshot the first attempt saw.
    let entry = commit_json(&root, SPEC.name, 4);
    let removed: Vec<&str> = actions_of(&entry, "remove")
        .iter()
        .map(|remove| remove["path"].as_str().unwrap())
        .collect();
    assert_eq!(removed, [b.path.as_str()]);
    // So the date holds the new rows and nothing else: with the first
    // attempt's list, B would still be active and its rows there as well.
    let fresh = open(&root, &SPEC).await;
    let date: BTreeSet<String> = fresh
        .date_files(day(20))
        .unwrap()
        .into_iter()
        .map(|file| file.path)
        .collect();
    assert_eq!(date, paths(&written));
    assert_eq!(table_rows(&root, &fresh)[&day(20)], values(&SPEC, &batch));
    assert_eq!(fresh.files().unwrap().rows(day(20)), Some(200));
}

#[tokio::test]
async fn a_step_another_run_did_first_is_given_up_and_its_files_are_deleted() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    // Another run of derive, which pinned a later frontier, appends first.
    let mut other = open(&root, &SPEC).await;
    let others = append(&mut other, 220, 260).await;

    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let outcome = commit(&context(240), &mut table, &step, &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    // Found on the second attempt: the first one was built on the handle's
    // own snapshot, where the head was still 220.
    assert_eq!(
        (
            conflict.attempts,
            conflict.files_deleted,
            conflict.files_kept
        ),
        (2, 1, 0)
    );
    assert_eq!(
        conflict.reason,
        "the table's head is 260, and the step was planned at 220: another run committed first"
    );
    assert!(conflict.to_string().contains("1 of its files deleted"));

    // The step's file is gone, the other run's are there, and the table is
    // where the other run left it.
    let on_disk = files_on_disk(&root, SPEC.name);
    assert!(paths(&written).is_disjoint(&on_disk));
    let mut kept = paths(&first);
    kept.extend(paths(&others));
    assert_eq!(on_disk, kept);
    assert_eq!(table.version(), 2);
    assert_eq!(log_listing(&root, SPEC.name).len(), 3);
    assert_eq!(table.progress().await.unwrap(), progress_of(N, 260, 21));
    assert_eq!(
        table_rows(&root, &table)[&day(21)],
        values(&SPEC, &rows(&SPEC, 200..=260, 2, "a"))
    );

    // A step planned on what the handle already shows to be gone takes one
    // attempt and no put.
    let again = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    let outcome = commit(&context(240), &mut table, &step, &again)
        .await
        .unwrap();
    assert!(
        matches!(&outcome, Outcome::Conflict(conflict) if conflict.attempts == 1),
        "{outcome:?}"
    );
    assert_eq!(files_on_disk(&root, SPEC.name), kept);
    assert_eq!(log_listing(&root, SPEC.name).len(), 3);
}

#[tokio::test]
async fn a_start_is_given_up_when_another_run_started_the_table() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=220, 2, "mine"),
    )
    .await;
    // Another run, which pinned a later frontier, starts the table first.
    let mut other = open(&root, &SPEC).await;
    let theirs = write(
        &other,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=230, 2, "theirs"),
    )
    .await;
    land(&context(230), &mut other, &start(230), &theirs).await;

    let outcome = commit(&context(220), &mut table, &start(220), &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's decoder version is 1, and the step was planned at none: another run \
         committed first"
    );
    assert_eq!(files_on_disk(&root, SPEC.name), paths(&theirs));
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 230, 21));
}

#[tokio::test]
async fn an_answer_lost_after_the_put_is_settled_by_the_attempt_s_own_id_in_the_log() {
    let lost = || {
        faulty(299, |point, attempt| {
            (point == Point::AfterWrite && attempt == 1).then(|| "the answer was lost".to_owned())
        })
    };

    // An append.
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let landed = land(&lost(), &mut table, &step, &written).await;
    assert_eq!(
        (landed.version, landed.attempts, landed.recovered),
        (2, 1, true)
    );
    // Landed once: one entry, the handle at it, the files active and there.
    assert_eq!(log_listing(&root, SPEC.name).len(), 3);
    assert_eq!(table.version(), 2);
    assert_eq!(table.progress().await.unwrap(), progress_of(N, 240, 21));
    let mut both = paths(&first);
    both.extend(paths(&written));
    assert_eq!(active(&table), both);
    assert_eq!(files_on_disk(&root, SPEC.name), both);

    // A backfill.
    let batch = rows(&SPEC, 100..=199, 1, "a");
    let written = write(&table, day(20), FileKind::Whole, &batch).await;
    let landed = land(&lost(), &mut table, &backfill(21, 20), &written).await;
    assert_eq!((landed.version, landed.recovered), (3, true));
    assert_eq!(table.progress().await.unwrap(), progress_of(N, 240, 20));
    assert_eq!(table_rows(&root, &table)[&day(20)], values(&SPEC, &batch));

    // A seal, whose records are the ones the table already had: only the id
    // tells that it landed.
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    let written = write(&table, day(21), FileKind::Whole, &whole_day()).await;
    let landed = land(&lost(), &mut table, &seal(), &written).await;
    assert_eq!(
        (landed.version, landed.recovered, landed.data_change),
        (4, true, false)
    );
    assert_eq!(landed.files_removed, 3);
    assert_eq!(log_listing(&root, SPEC.name).len(), 5);
    assert_eq!(active(&table), paths(&written));
    assert_eq!(records(&root, SPEC.name, 4), (N, 299, DAY_21, 200));
    // Nothing was deleted: neither the new file nor the replaced ones.
    let mut all = paths(&written);
    for piece in &pieces {
        all.extend(paths(piece));
    }
    assert_eq!(files_on_disk(&root, SPEC.name), all);
}

#[tokio::test]
async fn an_error_with_no_entry_in_the_log_is_an_unknown_outcome_and_keeps_the_files() {
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    let written = write(&table, day(21), FileKind::Whole, &whole_day()).await;
    let listing = log_listing(&root, SPEC.name);
    let unanswered = faulty(299, |point, _| {
        (point == Point::BeforeWrite).then(|| "503 Slow Down".to_owned())
    });
    let outcome = commit(&unanswered, &mut table, &seal(), &written)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Outcome::Unknown(Unknown {
            version: 4,
            attempts: 1,
            error: "503 Slow Down".to_owned(),
        })
    );
    assert!(outcome.landed().is_none());
    let Outcome::Unknown(unknown) = &outcome else {
        unreachable!()
    };
    assert!(
        unknown.to_string().contains("whether it landed is unknown")
            && unknown.to_string().contains("its files are kept"),
        "{unknown}"
    );
    // Nothing was written to the log, nothing was deleted, and the handle
    // did not move.
    assert_eq!(log_listing(&root, SPEC.name), listing);
    assert_eq!(table.version(), 3);
    let on_disk = files_on_disk(&root, SPEC.name);
    assert!(paths(&written).is_subset(&on_disk));
    assert_eq!(on_disk.len(), pieces.len() + written.files.len());

    // The next run reads the log, finds the date unsealed and seals it.
    let mut next = open(&root, &SPEC).await;
    assert!(next.files().unwrap().has_append(day(21)));
    let again = write(&next, day(21), FileKind::Whole, &whole_day()).await;
    let landed = land(&context(299), &mut next, &seal(), &again).await;
    assert_eq!((landed.version, landed.data_change), (4, false));
    assert_eq!(active(&next), paths(&again));
}

#[tokio::test]
async fn an_error_on_a_version_another_writer_took_is_a_lost_attempt() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    // The put of the first attempt is answered with an error, and the log
    // has another writer's entry at its version: it did not land and never
    // can.
    let taken = root.clone();
    let lost = faulty(240, move |point, attempt| {
        (point == Point::BeforeWrite && attempt == 1).then(|| {
            foreign_entry(&taken, SPEC.name, 2);
            "412 Precondition Failed".to_owned()
        })
    });
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let landed = land(&lost, &mut table, &step, &written).await;
    assert_eq!(
        (landed.version, landed.attempts, landed.recovered),
        (3, 2, false)
    );
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 240, 21));
    assert_eq!(
        files_on_disk(&root, SPEC.name),
        active(&open(&root, &SPEC).await)
    );
}

#[tokio::test]
async fn pinned_publication_never_rebases_over_an_unrelated_commit() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let written = write(
        &table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 2, "a"),
    )
    .await;
    let taken = root.clone();
    let lost = faulty(220, move |point, attempt| {
        (point == Point::BeforeWrite && attempt == 1).then(|| {
            foreign_entry(&taken, SPEC.name, 2);
            "412 Precondition Failed".to_owned()
        })
    });
    let step = Step::Backfill {
        version: N,
        low: day(21),
        first: 200,
        date: day(20),
        from: 100,
    };
    let result = commit_pinned(&lost, &mut table, &step, &written)
        .await
        .unwrap();
    assert!(matches!(
        result,
        Outcome::Conflict(Conflict { attempts: 1, .. })
    ));
    assert_eq!(table.version(), 2);
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 220, 21));
    assert_eq!(
        files_on_disk(&root, SPEC.name),
        active(&open(&root, &SPEC).await)
    );
}

#[tokio::test]
async fn a_step_that_loses_its_version_sixteen_times_ends_without_a_commit() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=240, 2, "a"),
    )
    .await;
    // Another writer takes the version of every attempt, just before its
    // put.
    let (taken, attempts) = (root.clone(), Arc::new(AtomicU32::new(0)));
    let counted = attempts.clone();
    let crowded = faulty(240, move |point, attempt| {
        if point == Point::BeforeWrite {
            foreign_entry(&taken, SPEC.name, 1 + u64::from(attempt));
            counted.store(attempt, Ordering::SeqCst);
        }
        None
    });
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let failed = commit(&crowded, &mut table, &step, &written)
        .await
        .unwrap_err();
    assert_eq!(failed, CommitError::Exhausted { attempts: 16 });
    assert!(failed.to_string().contains("16 times in a row"), "{failed}");
    assert_eq!(attempts.load(Ordering::SeqCst), COMMIT_ATTEMPTS);
    // Sixteen entries of the other writer, none of derive, and the files
    // kept: only a step whose precondition failed deletes.
    assert_eq!(log_listing(&root, SPEC.name).len(), 2 + 16);
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 220, 21));
    assert_eq!(active(&open(&root, &SPEC).await), paths(&first));
    assert!(paths(&written).is_subset(&files_on_disk(&root, SPEC.name)));
}

#[tokio::test]
async fn a_commit_that_would_remove_and_add_one_file_is_refused() {
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    let listing = log_listing(&root, SPEC.name);
    // The "new" files of a seal are the very pieces it removes, tagged as a
    // whole date.
    let twice: Vec<i64> = (200..=299).flat_map(|block| [block, block]).collect();
    let mut written = Written {
        date: day(21),
        kind: FileKind::Whole,
        files: pieces
            .iter()
            .flat_map(|piece| piece.files.clone())
            .collect(),
        rows: 200,
        blocks: BlockRows::of(&twice),
    };
    for file in &mut written.files {
        let tags = file.tags.as_mut().unwrap();
        tags.insert(KIND_TAG.to_owned(), Some("whole".to_owned()));
    }
    let refused = guard(&context(299), &mut table, &seal(), &written).await;
    assert!(
        refused.ends_with("would be both removed and added"),
        "{refused}"
    );
    // Nothing was written and nothing deleted.
    assert_eq!(log_listing(&root, SPEC.name), listing);
    assert!(paths(&written).is_subset(&files_on_disk(&root, SPEC.name)));
    assert_eq!(table.version(), 3);
}

#[tokio::test]
async fn a_file_of_the_table_is_never_added_again() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let written = append(&mut table, 220, 240).await;
    // The same files once more, as an append to the head they made: a
    // commit sent twice.
    let step = Step::Append {
        version: N,
        head: 240,
        date: day(21),
        through: 240,
    };
    let refused = guard(&context(240), &mut table, &step, &written).await;
    assert!(
        refused.ends_with("is a file of the table already"),
        "{refused}"
    );
    assert_eq!(log_listing(&root, SPEC.name).len(), 3);
    let message = CommitError::Guard(refused).to_string();
    assert!(
        message.starts_with("the commit was refused before anything was written: "),
        "{message}"
    );
}

/// A release whose decoder of the table is one version on.
fn newer() -> TableSpec {
    TableSpec {
        decoder_version: N + 1,
        ..SPEC
    }
}

#[test]
fn the_records_only_move_one_way() {
    let at = |version, head, low| progress_of(version, head, low);
    // A table without progress takes any, and one with progress keeps it.
    assert_eq!(monotonic(None, at(1, 220, 21)), Ok(()));
    assert_eq!(monotonic(None, None), Ok(()));
    assert!(monotonic(at(1, 220, 21), None)
        .unwrap_err()
        .contains("drop the progress"));
    // Unchanged, as a seal leaves them.
    assert_eq!(monotonic(at(1, 220, 21), at(1, 220, 21)), Ok(()));
    // The head forward, the low date back.
    assert_eq!(monotonic(at(1, 220, 21), at(1, 221, 21)), Ok(()));
    assert_eq!(monotonic(at(1, 220, 21), at(1, 220, 20)), Ok(()));
    assert_eq!(
        monotonic(at(1, 220, 21), at(1, 219, 21)),
        Err("the head would go back from block 220 to 219".to_owned())
    );
    assert_eq!(
        monotonic(at(1, 220, 21), at(1, 220, 22)),
        Err(
            "the low date would move up from 2026-09-21 to 2026-09-22 at an unchanged decoder \
             version"
                .to_owned()
        )
    );
    // A newer version starts its region over: the low date may move up, the
    // head may not go back.
    assert_eq!(monotonic(at(1, 220, 20), at(2, 230, 21)), Ok(()));
    assert!(monotonic(at(1, 220, 20), at(2, 219, 21)).is_err());
    assert_eq!(
        monotonic(at(2, 220, 21), at(1, 230, 21)),
        Err("the decoder version would go back from 2 to 1".to_owned())
    );
}

#[test]
fn the_first_block_only_moves_down_while_the_low_date_stands() {
    let at = |version, head, low, first| progress_from(version, head, low, first);
    // At the same low date, down (a refill) or unchanged, never up.
    assert_eq!(monotonic(at(1, 220, 21, 230), at(1, 220, 21, 200)), Ok(()));
    assert_eq!(monotonic(at(1, 220, 21, 230), at(1, 240, 21, 230)), Ok(()));
    assert_eq!(
        monotonic(at(1, 220, 21, 200), at(1, 220, 21, 230)),
        Err("the first block of the low date 2026-09-21 would move up from 200 to 230".to_owned())
    );
    // A backfill moves the low date down and takes the new date's first
    // block, whatever the old one was.
    assert_eq!(monotonic(at(1, 220, 21, 200), at(1, 220, 20, 100)), Ok(()));
    assert_eq!(monotonic(at(1, 220, 21, 200), at(1, 220, 20, 150)), Ok(()));
    // A newer version starts its region where it likes.
    assert_eq!(monotonic(at(1, 220, 21, 200), at(2, 230, 21, 210)), Ok(()));
}

#[tokio::test]
async fn the_head_and_the_low_date_never_go_the_wrong_way() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let listing = log_listing(&root, SPEC.name);
    let nothing = |date| Written::nothing(date, FileKind::Append);

    // An append to below the head.
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 210,
    };
    assert_eq!(
        guard(&context(220), &mut table, &step, &nothing(day(21))).await,
        "the head would go back from block 220 to 210"
    );

    // A backfill of a date above the low date.
    let whole = Written::nothing(day(22), FileKind::Whole);
    assert_eq!(
        guard(&context(220), &mut table, &backfill(21, 22), &whole).await,
        "the low date would move up from 2026-09-21 to 2026-09-22 at an unchanged decoder \
         version"
    );

    // A refill whose first block is not below the one recorded.
    let step = Step::Refill {
        version: N,
        head: 220,
        low: day(21),
        first: 200,
        from: 200,
        through: 220,
        kind: FileKind::Append,
    };
    assert_eq!(
        guard(&context(220), &mut table, &step, &nothing(day(21))).await,
        "a `refill` is for a low date whose source starts below the first block 200 it was \
         derived from, not at 200"
    );
    // A backfill that would leave the low date's first block above the one
    // recorded, at the same low date: no step does it, and none may.
    let step = Step::Backfill {
        version: N,
        low: day(21),
        first: 200,
        date: day(21),
        from: 230,
    };
    let whole = Written::nothing(day(21), FileKind::Whole);
    assert_eq!(
        guard(&context(220), &mut table, &step, &whole).await,
        "the first block of the low date 2026-09-21 would move up from 200 to 230"
    );

    // A start of a newer release on a source that is behind the head, which
    // it planned at that head: no other run moved it, the source is behind.
    let mut upgraded = open(&root, &newer()).await;
    let step = Step::Start {
        version: Some(N),
        planned_head: Some(220),
        planned_first: Some(200),
        date: day(21),
        head: 210,
        from: 200,
    };
    assert_eq!(
        guard(&context(210), &mut upgraded, &step, &nothing(day(21))).await,
        "the head would go back from block 220 to 210"
    );
    assert_eq!(log_listing(&root, SPEC.name), listing);
}

#[tokio::test]
async fn a_newer_release_starts_its_region_over_and_an_older_one_never_writes() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    // The older release's region: September 20 and 21.
    let old_day_20 = write(
        &table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, "old"),
    )
    .await;
    land(&context(220), &mut table, &backfill(21, 20), &old_day_20).await;

    // The newer release starts at the open date: it replaces the date's
    // files and moves the low date up to it, and the first block with it.
    let mut upgraded = open(&root, &newer()).await;
    let batch = rows(&newer(), 200..=230, 2, "new");
    let written = write(&upgraded, day(21), FileKind::Append, &batch).await;
    let step = Step::Start {
        version: Some(N),
        planned_head: Some(220),
        planned_first: Some(100),
        date: day(21),
        head: 230,
        from: 200,
    };
    let landed = land(&context(230), &mut upgraded, &step, &written).await;
    assert_eq!((landed.files_removed, landed.rows_removed), (1, Some(42)));
    assert_eq!(landed.progress, progress_of(N + 1, 230, 21));
    assert_eq!(records(&root, SPEC.name, 3), (N + 1, 230, DAY_21, 200));
    let files = upgraded.files().unwrap();
    assert!(files
        .of(day(21))
        .iter()
        .all(|file| file.decoder_version == Some(N + 1)));
    assert_eq!(
        table_rows(&root, &upgraded)[&day(21)],
        values(&SPEC, &batch)
    );
    // The date below the new low date still holds the older version.
    assert_eq!(files.of(day(20))[0].decoder_version, Some(N));
    let info = commit_json(&root, SPEC.name, 3);
    assert_eq!(
        actions_of(&info, "commitInfo")[0]["fireparq.derive.decoder_version"],
        json!(N + 1)
    );

    // The older release, run again: whatever step it plans is refused
    // before anything is written.
    let listing = log_listing(&root, SPEC.name);
    let mut older = open(&root, &SPEC).await;
    let nothing = Written::nothing(day(21), FileKind::Append);
    let step = Step::Start {
        version: Some(N + 1),
        planned_head: Some(230),
        planned_first: Some(200),
        date: day(21),
        head: 240,
        from: 200,
    };
    assert_eq!(
        guard(&context(240), &mut older, &step, &nothing).await,
        "a `start` is for a table below decoder version 1, and the table is at 2: the version \
         must never go back"
    );
    let step = Step::Append {
        version: N + 1,
        head: 230,
        date: day(21),
        through: 240,
    };
    assert_eq!(
        guard(&context(240), &mut older, &step, &nothing).await,
        "a `append` is for a table at this release's decoder version 1, and the table is at 2"
    );
    // A step it planned as if the table were its own is a conflict.
    let step = Step::Append {
        version: N,
        head: 230,
        date: day(21),
        through: 240,
    };
    let outcome = commit(&context(240), &mut older, &step, &nothing)
        .await
        .unwrap();
    assert!(matches!(outcome, Outcome::Conflict(_)), "{outcome:?}");
    assert_eq!(log_listing(&root, SPEC.name), listing);
}

#[tokio::test]
async fn a_seal_whose_rows_are_the_rows_it_replaces_changes_no_data() {
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    let before = table_rows(&root, &table);
    // The whole date again, in two files.
    let written = write_files(&table, day(21), FileKind::Whole, 120, &[whole_day()]).await;
    assert_eq!(written.files.len(), 2);
    let landed = land(&context(350), &mut table, &seal(), &written).await;
    assert_eq!(
        landed,
        Landed {
            version: 4,
            attempts: 1,
            recovered: false,
            data_change: false,
            files_removed: 3,
            rows_removed: Some(200),
            progress: progress_of(N, 299, 21),
            inconsistency: None,
            checkpoint: Checkpoint::NotDue,
        }
    );

    let entry = commit_json(&root, SPEC.name, 4);
    assert_eq!(
        kinds(&entry),
        [
            "commitInfo",
            "remove",
            "remove",
            "remove",
            "add",
            "add",
            "txn",
            "txn",
            "txn",
            "txn"
        ]
    );
    let removed: BTreeSet<String> = actions_of(&entry, "remove")
        .iter()
        .map(|remove| {
            assert_eq!(remove["dataChange"], json!(false));
            assert!(remove["deletionTimestamp"].as_i64().unwrap() > 0);
            remove["path"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        removed,
        pieces.iter().flat_map(paths).collect::<BTreeSet<_>>()
    );
    for add in actions_of(&entry, "add") {
        assert_eq!(add["dataChange"], json!(false));
        assert_eq!(add["tags"]["fireparq.derive.kind"], json!("whole"));
    }
    // The records are carried, unchanged.
    assert_eq!(records(&root, SPEC.name, 4), (N, 299, DAY_21, 200));
    assert_eq!(
        actions_of(&entry, "commitInfo")[0]["fireparq.derive.step"],
        json!("seal")
    );

    // The same rows, in files none of which is a piece.
    assert_eq!(table_rows(&root, &table), before);
    assert!(!table.files().unwrap().has_append(day(21)));

    // Sealed: a second seal has nothing to do, and deletes what it wrote.
    let again = write(&table, day(21), FileKind::Whole, &whole_day()).await;
    let outcome = commit(&context(350), &mut table, &seal(), &again)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "2026-09-21 holds no `append` file any more: another run sealed it"
    );
    assert_eq!((conflict.attempts, conflict.files_deleted), (1, 1));
    assert!(paths(&again).is_disjoint(&files_on_disk(&root, SPEC.name)));
    assert_eq!(active(&table), paths(&written));
}

#[tokio::test]
async fn a_seal_is_for_a_date_derived_to_its_end_inside_the_region() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    append(&mut table, 220, 260).await;
    let conflict = |outcome: Outcome| match outcome {
        Outcome::Conflict(conflict) => conflict.reason,
        other => panic!("{other:?}"),
    };

    // The head is below the date's last block.
    let written = write(&table, day(21), FileKind::Whole, &whole_day()).await;
    let outcome = commit(&context(350), &mut table, &seal(), &written)
        .await
        .unwrap();
    assert_eq!(
        conflict(outcome),
        "the table's head is 260, below the last block 299 of 2026-09-21: the date is not \
         derived to its end"
    );

    // The date is below the low date.
    append(&mut table, 260, 299).await;
    let step = Step::Seal {
        version: N,
        date: day(20),
        last: 199,
    };
    let written = write(
        &table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, "a"),
    )
    .await;
    let outcome = commit(&context(350), &mut table, &step, &written)
        .await
        .unwrap();
    assert_eq!(
        conflict(outcome),
        "the table's low date is 2026-09-21, above 2026-09-20: the date is outside the region"
    );
    assert_eq!(table.version(), 3);
    assert_eq!(files_on_disk(&root, SPEC.name), active(&table));
}

#[tokio::test]
async fn a_seal_whose_rows_differ_commits_as_a_data_change_and_says_so() {
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    // Derived again, the date has half the rows.
    let batch = rows(&SPEC, 200..=299, 1, "a");
    let written = write(&table, day(21), FileKind::Whole, &batch).await;
    let landed = land(&context(350), &mut table, &seal(), &written).await;
    assert!(landed.data_change);
    let inconsistency = landed.inconsistency.clone().expect("an inconsistency");
    assert_eq!(
        inconsistency,
        Inconsistency {
            date: day(21),
            rows_removed: Some(200),
            rows_written: 100,
            files_removed: 3,
            file: Some(pieces[0].files[0].path.clone()),
        }
    );
    assert!(
        inconsistency.to_string().starts_with(
            "the seal of 2026-09-21 derived 100 rows and the 3 files it replaced held 200"
        ),
        "{inconsistency}"
    );
    assert_eq!((landed.files_removed, landed.rows_removed), (3, Some(200)));

    // Removes and adds say that data changed; the date is sealed all the
    // same, with the rows derived again.
    let entry = commit_json(&root, SPEC.name, 4);
    for kind in ["remove", "add"] {
        let actions = actions_of(&entry, kind);
        assert!(!actions.is_empty());
        for action in actions {
            assert_eq!(action["dataChange"], json!(true), "{kind}");
        }
    }
    assert_eq!(records(&root, SPEC.name, 4), (N, 299, DAY_21, 200));
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));
    assert!(!table.files().unwrap().has_append(day(21)));
}

#[tokio::test]
async fn a_seal_with_the_same_total_and_other_rows_in_a_piece_s_blocks_is_a_data_change() {
    let (_dir, root) = temp_root();
    let (mut table, pieces) = grown(&root).await;
    // 200 rows again, but block 220 (of the first piece) has none and block
    // 221 (of the second) has two more.
    let batch = concat_batches(
        &SPEC.file_schema(),
        [
            &rows(&SPEC, 200..=219, 2, "a"),
            &rows(&SPEC, 221..=221, 4, "a"),
            &rows(&SPEC, 222..=299, 2, "a"),
        ],
    )
    .unwrap();
    assert_eq!(batch.num_rows(), 200);
    let written = write(&table, day(21), FileKind::Whole, &batch).await;
    let landed = land(&context(350), &mut table, &seal(), &written).await;
    assert!(landed.data_change);
    assert_eq!(
        landed.inconsistency,
        Some(Inconsistency {
            date: day(21),
            rows_removed: Some(200),
            rows_written: 200,
            files_removed: 3,
            file: Some(pieces[0].files[0].path.clone()),
        })
    );
}

/// A removed file as a log would describe it.
fn piece(path: &str, blocks: Option<(i64, i64)>, records: Option<u64>) -> TableFile {
    TableFile {
        path: path.to_owned(),
        date: day(21),
        size: 1_000,
        records,
        first_block: blocks.map(|(first, _)| first),
        last_block: blocks.map(|(_, last)| last),
        kind: Some(FileKind::Append),
        decoder_version: Some(N),
    }
}

/// What a step wrote, as its counts: one row per entry of `blocks`.
fn counted(blocks: &[i64]) -> Written {
    Written {
        date: day(21),
        kind: FileKind::Whole,
        files: Vec::new(),
        rows: blocks.len() as u64,
        blocks: BlockRows::of(blocks),
    }
}

#[test]
fn a_seal_is_compared_piece_by_piece_where_the_pieces_are_apart() {
    let written = counted(&[200, 200, 201, 205, 205, 205]);
    // Pieces that are apart, each with the rows of its blocks.
    let apart = [
        piece("a", Some((200, 201)), Some(3)),
        piece("b", Some((205, 205)), Some(3)),
    ];
    assert_eq!(seal_mismatch(day(21), &apart, &written), None);
    // The same total, one row counted in the other piece.
    let shifted = [
        piece("a", Some((200, 201)), Some(2)),
        piece("b", Some((205, 205)), Some(4)),
    ];
    let mismatch = seal_mismatch(day(21), &shifted, &written).expect("a mismatch");
    assert_eq!(
        (mismatch.rows_removed, mismatch.rows_written, &mismatch.file),
        (Some(6), 6, &Some("a".to_owned()))
    );
    // Another total, every piece right for its own blocks: a row outside
    // every piece.
    let short = [piece("a", Some((200, 201)), Some(3))];
    let mismatch = seal_mismatch(day(21), &short, &written).expect("a mismatch");
    assert_eq!(
        (mismatch.rows_removed, mismatch.rows_written, &mismatch.file),
        (Some(3), 6, &None)
    );

    // Two pieces that share block 201: its rows are in both ranges, so only
    // the total is compared.
    let shared = [
        piece("a", Some((200, 201)), Some(2)),
        piece("b", Some((201, 205)), Some(4)),
    ];
    assert_eq!(seal_mismatch(day(21), &shared, &written), None);
    let shared = [
        piece("a", Some((200, 201)), Some(2)),
        piece("b", Some((201, 205)), Some(5)),
    ];
    assert!(seal_mismatch(day(21), &shared, &written).is_some());

    // A piece whose log entry lacks its rows or its blocks proves nothing.
    let unknown = [
        piece("a", Some((200, 201)), Some(3)),
        piece("b", Some((205, 205)), None),
    ];
    let mismatch = seal_mismatch(day(21), &unknown, &written).expect("a mismatch");
    assert_eq!(
        (mismatch.rows_removed, &mismatch.file),
        (None, &Some("b".to_owned()))
    );
    assert!(mismatch.to_string().contains("held an unknown number"));
    let unbounded = [piece("a", None, Some(6))];
    assert!(seal_mismatch(day(21), &unbounded, &written).is_some());

    // No piece and no row: nothing to compare, and nothing differs.
    assert_eq!(seal_mismatch(day(21), &[], &counted(&[])), None);
}

#[tokio::test]
async fn a_checkpoint_is_written_at_the_interval_and_keeps_the_records_and_the_tags() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    // Commits 2 to 98: the head moving over blocks without a row.
    let nothing = Written::nothing(day(21), FileKind::Append);
    for version in 2..=98_i64 {
        let step = Step::Append {
            version: N,
            head: 218 + version,
            date: day(21),
            through: 219 + version,
        };
        let landed = land(&context(400), &mut table, &step, &nothing).await;
        assert_eq!(landed.version, version as u64);
        assert_eq!(landed.checkpoint, Checkpoint::NotDue, "version {version}");
    }
    assert!(!log_listing(&root, SPEC.name)
        .iter()
        .any(|name| name.contains("checkpoint")));

    // Commit 99 is the hundredth of the table: delta-rs's rule asks for a
    // checkpoint after it.
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 318..=320, 2, "a"),
    )
    .await;
    let step = Step::Append {
        version: N,
        head: 317,
        date: day(21),
        through: 320,
    };
    let landed = land(&context(400), &mut table, &step, &written).await;
    assert_eq!(
        (landed.version, &landed.checkpoint),
        (99, &Checkpoint::Written)
    );
    let listing = log_listing(&root, SPEC.name);
    assert!(listing.contains("00000000000000000099.checkpoint.parquet"));
    assert!(listing.contains("_last_checkpoint"));

    // What a log cleanup past the retention leaves: the checkpoint and its
    // own commit. Everything a run reads is still there.
    let in_a_minute = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 60_000;
    let deleted =
        cleanup_expired_logs_for(99, table.delta().log_store().as_ref(), in_a_minute, None)
            .await
            .unwrap();
    assert_eq!(deleted, 99);
    assert_eq!(
        log_listing(&root, SPEC.name),
        [
            "00000000000000000099.checkpoint.parquet",
            "00000000000000000099.json",
            "_last_checkpoint"
        ]
        .map(str::to_owned)
        .into()
    );
    let mut fresh = open(&root, &SPEC).await;
    assert_eq!(fresh.version(), 99);
    assert_eq!(fresh.progress().await.unwrap(), progress_of(N, 320, 21));
    let files: FileIndex = fresh.files().unwrap();
    let tagged: Vec<Tagged> = files
        .of(day(21))
        .iter()
        .map(|file| {
            (
                file.path.clone(),
                file.kind,
                file.decoder_version,
                file.records,
            )
        })
        .collect();
    assert_eq!(
        tagged,
        [
            (
                first.files[0].path.clone(),
                Some(FileKind::Append),
                Some(N),
                Some(42)
            ),
            (
                written.files[0].path.clone(),
                Some(FileKind::Append),
                Some(N),
                Some(6)
            ),
        ]
    );

    // And the table goes on from it.
    let step = Step::Append {
        version: N,
        head: 320,
        date: day(21),
        through: 330,
    };
    let landed = land(&context(400), &mut fresh, &step, &nothing).await;
    assert_eq!(
        (landed.version, landed.checkpoint),
        (100, Checkpoint::NotDue)
    );
}

/// Sets the modification time of every log file of the versions `versions`
/// to `days` days ago: what a local store reports as the time of the put.
fn age_log(root: &Path, versions: std::ops::RangeInclusive<u64>, days: u64) {
    let then = std::time::SystemTime::now() - std::time::Duration::from_secs(days * 86_400);
    for version in versions {
        for suffix in ["json", "checkpoint.parquet"] {
            let path = root
                .join(SPEC.name)
                .join("_delta_log")
                .join(format!("{version:020}.{suffix}"));
            if path.exists() {
                let file = std::fs::File::options().write(true).open(&path).unwrap();
                file.set_modified(then).unwrap();
            }
        }
    }
}

/// A commit never cleans up the log (design §5: one put and nothing else):
/// the table's `delta.logRetentionDuration` is seven days, and delta-rs's
/// post-commit hook would delete every commit older than a checkpoint and
/// the retention, which only the maintenance job may do.
#[tokio::test]
async fn a_commit_never_deletes_a_log_entry_past_the_retention() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    append(&mut table, 220, 230).await;
    append(&mut table, 230, 240).await;
    // A checkpoint at version 3, and every entry up to it eight days old.
    create_checkpoint(table.delta(), None).await.unwrap();
    age_log(&root, 0..=3, 8);
    let before = log_listing(&root, SPEC.name);
    assert!(before.contains("00000000000000000003.checkpoint.parquet"));
    assert!(before.contains("00000000000000000000.json"));

    let landed = land(
        &context(250),
        &mut table,
        &Step::Append {
            version: N,
            head: 240,
            date: day(21),
            through: 250,
        },
        &Written::nothing(day(21), FileKind::Append),
    )
    .await;
    assert_eq!((landed.version, landed.checkpoint), (4, Checkpoint::NotDue));
    // Every entry is still there, and the new one beside them.
    let mut expected = before;
    expected.insert("00000000000000000004.json".to_owned());
    assert_eq!(log_listing(&root, SPEC.name), expected);
}

/// A table started on a source whose September 21 began at block 230: its
/// low date was derived from 230 up to `head`, in one `append` file.
async fn started_at_230(root: &Path, head: i64) -> (Table, Written) {
    let mut table = create(root, &SPEC).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 230..=head, 2, "a"),
    )
    .await;
    let step = Step::Start {
        version: None,
        planned_head: None,
        planned_first: None,
        date: day(21),
        head,
        from: 230,
    };
    land(&context(head), &mut table, &step, &written).await;
    (table, written)
}

/// The refill of September 21, recorded from block 230, from block 200.
fn refill(head: i64, through: i64, kind: FileKind) -> Step {
    Step::Refill {
        version: N,
        head,
        low: day(21),
        first: 230,
        from: 200,
        through,
        kind,
    }
}

#[tokio::test]
async fn a_refill_derives_the_low_date_again_from_the_source_s_new_first_block() {
    let (_dir, root) = temp_root();
    let (mut table, old) = started_at_230(&root, 250).await;
    assert_eq!(
        table.progress().await.unwrap(),
        progress_from(N, 250, 21, 230)
    );
    assert_eq!(records(&root, SPEC.name, 1), (N, 250, DAY_21, 230));

    // The source gained blocks 200 to 229 at its front: the open low date is
    // derived again from its new first block up to the head, as `append`.
    let batch = rows(&SPEC, 200..=250, 2, "a");
    let written = write(&table, day(21), FileKind::Append, &batch).await;
    let step = refill(250, 250, FileKind::Append);
    let landed = land(&context(250), &mut table, &step, &written).await;
    assert_eq!(
        (
            landed.version,
            landed.attempts,
            landed.files_removed,
            landed.rows_removed
        ),
        (2, 1, 1, Some(42))
    );
    assert!(landed.data_change);
    assert_eq!(landed.inconsistency, None);
    assert_eq!(landed.progress, progress_from(N, 250, 21, 200));

    let entry = commit_json(&root, SPEC.name, 2);
    assert_eq!(
        kinds(&entry),
        ["commitInfo", "remove", "add", "txn", "txn", "txn", "txn"]
    );
    // The first block moved down, and nothing else.
    assert_eq!(records(&root, SPEC.name, 2), (N, 250, DAY_21, 200));
    let remove = actions_of(&entry, "remove")[0];
    assert_eq!(remove["path"], json!(old.files[0].path));
    assert_eq!(remove["dataChange"], json!(true));
    let add = actions_of(&entry, "add")[0];
    assert_eq!(add["dataChange"], json!(true));
    assert_eq!(add["tags"]["fireparq.derive.kind"], json!("append"));
    let info = actions_of(&entry, "commitInfo")[0];
    assert_eq!(info["fireparq.derive.step"], json!("refill"));
    assert_eq!(
        info["operationParameters"],
        json!({"mode": "Overwrite", "predicate": "date = '2026-09-21'"})
    );
    // The date holds every block of the source's date up to the head, each
    // row once, and a fresh handle reads the new first block.
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));
    assert_eq!(active(&table), paths(&written));
    assert_eq!(
        Some(progress(&root, &SPEC).await),
        progress_from(N, 250, 21, 200)
    );

    // A second run that planned the same refill finds it done, and deletes
    // what it wrote.
    let again = write(&table, day(21), FileKind::Append, &batch).await;
    let outcome = commit(&context(250), &mut table, &step, &again)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's first block is 200, and the step was planned at 230: another run \
         committed first"
    );
    assert_eq!((conflict.attempts, conflict.files_deleted), (1, 1));
    assert!(paths(&again).is_disjoint(&files_on_disk(&root, SPEC.name)));
}

#[tokio::test]
async fn a_refill_of_a_closed_low_date_replaces_its_pieces_and_its_seal_is_then_done() {
    let (_dir, root) = temp_root();
    // September 21 from 230 to its end in two pieces, and September 22
    // whole: the low date closed, still in pieces, below the date of the
    // head.
    let (mut table, _) = started_at_230(&root, 250).await;
    append(&mut table, 250, 299).await;
    let whole_22 = write(
        &table,
        day(22),
        FileKind::Whole,
        &rows(&SPEC, 300..=399, 1, "a"),
    )
    .await;
    let step = Step::Whole {
        version: N,
        head: 299,
        head_date: day(21),
        date: day(22),
        through: 399,
        kind: FileKind::Whole,
    };
    land(&context(399), &mut table, &step, &whole_22).await;
    assert!(table.files().unwrap().has_append(day(21)));

    // The refill derives the whole date from block 200, as `whole` files,
    // in place of both pieces.
    let batch = rows(&SPEC, 200..=299, 2, "a");
    let written = write(&table, day(21), FileKind::Whole, &batch).await;
    let landed = land(
        &context(399),
        &mut table,
        &refill(399, 299, FileKind::Whole),
        &written,
    )
    .await;
    assert_eq!(
        (
            landed.files_removed,
            landed.rows_removed,
            landed.data_change
        ),
        (2, Some(140), true)
    );
    assert_eq!(landed.progress, progress_from(N, 399, 21, 200));
    assert_eq!(records(&root, SPEC.name, 4), (N, 399, DAY_21, 200));
    let files = table.files().unwrap();
    assert!(!files.has_append(day(21)));
    assert_eq!(files.rows(day(21)), Some(200));
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));
    // September 22 is untouched.
    assert_eq!(files.rows(day(22)), Some(100));

    // A seal of the date, planned by a run that pinned the source before it
    // grew, finds no piece to seal: it is a conflict, not a second rewrite.
    let stale = write(
        &table,
        day(21),
        FileKind::Whole,
        &rows(&SPEC, 230..=299, 2, "a"),
    )
    .await;
    let outcome = commit(&context(399), &mut table, &seal(), &stale)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "2026-09-21 holds no `append` file any more: another run sealed it"
    );
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));
}

#[tokio::test]
async fn a_refill_after_the_seal_of_the_old_range_still_replaces_the_date() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started_at_230(&root, 250).await;
    append(&mut table, 250, 299).await;
    let whole_22 = write(
        &table,
        day(22),
        FileKind::Whole,
        &rows(&SPEC, 300..=399, 1, "a"),
    )
    .await;
    let step = Step::Whole {
        version: N,
        head: 299,
        head_date: day(21),
        date: day(22),
        through: 399,
        kind: FileKind::Whole,
    };
    land(&context(399), &mut table, &step, &whole_22).await;
    // A run that pinned the source before it grew seals September 21 from
    // block 230: the records stay as they are.
    let sealed = write(
        &table,
        day(21),
        FileKind::Whole,
        &rows(&SPEC, 230..=299, 2, "a"),
    )
    .await;
    land(&context(399), &mut table, &seal(), &sealed).await;
    assert_eq!(
        table.progress().await.unwrap(),
        progress_from(N, 399, 21, 230)
    );

    // The refill planned before the seal still holds, and replaces it.
    let batch = rows(&SPEC, 200..=299, 2, "a");
    let written = write(&table, day(21), FileKind::Whole, &batch).await;
    let landed = land(
        &context(399),
        &mut table,
        &refill(399, 299, FileKind::Whole),
        &written,
    )
    .await;
    assert_eq!((landed.files_removed, landed.rows_removed), (1, Some(140)));
    assert_eq!(table_rows(&root, &table)[&day(21)], values(&SPEC, &batch));
    assert_eq!(active(&table).len(), 2);
}

#[tokio::test]
async fn a_refill_is_given_up_when_the_head_the_low_date_or_the_first_block_moved() {
    // The head: another run appended to the open low date.
    let (_dir, root) = temp_root();
    let (mut table, _) = started_at_230(&root, 250).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=250, 2, "a"),
    )
    .await;
    let mut other = open(&root, &SPEC).await;
    append(&mut other, 250, 260).await;
    let outcome = commit(
        &context(250),
        &mut table,
        &refill(250, 250, FileKind::Append),
        &written,
    )
    .await
    .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's head is 260, and the step was planned at 250: another run committed first"
    );
    assert_eq!(conflict.files_deleted, 1);
    assert_eq!(
        Some(progress(&root, &SPEC).await),
        progress_from(N, 260, 21, 230)
    );

    // The low date: another run (planning before the source grew, as no
    // backfill is planned while a refill is due) moved it down.
    let (_dir, root) = temp_root();
    let (mut table, _) = started_at_230(&root, 250).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=250, 2, "a"),
    )
    .await;
    let mut other = open(&root, &SPEC).await;
    let day_20 = write(
        &other,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, "a"),
    )
    .await;
    let step = Step::Backfill {
        version: N,
        low: day(21),
        first: 230,
        date: day(20),
        from: 100,
    };
    land(&context(250), &mut other, &step, &day_20).await;
    let outcome = commit(
        &context(250),
        &mut table,
        &refill(250, 250, FileKind::Append),
        &written,
    )
    .await
    .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's low date is 2026-09-20, and the step was planned at 2026-09-21: another \
         run committed first"
    );

    // The first block: a backfill planned at the low date's old first block
    // after another run refilled it.
    let (_dir, root) = temp_root();
    let (mut table, _) = started_at_230(&root, 250).await;
    let mut other = open(&root, &SPEC).await;
    let refilled = write(
        &other,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=250, 2, "a"),
    )
    .await;
    land(
        &context(250),
        &mut other,
        &refill(250, 250, FileKind::Append),
        &refilled,
    )
    .await;
    let day_20 = write(
        &table,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, 100..=199, 1, "a"),
    )
    .await;
    let outcome = commit(&context(250), &mut table, &step, &day_20)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's first block is 200, and the step was planned at 230: another run \
         committed first"
    );
    assert!(paths(&day_20).is_disjoint(&files_on_disk(&root, SPEC.name)));
}

/// A `start` of a newer decoder version, while a run of the older release
/// goes on beside it (a one-off run during a decoder bump): the older run's
/// append moved the head past the newer run's pin between its plan and its
/// commit. That is another run's commit, not a head that would go back.
#[tokio::test]
async fn a_start_racing_an_older_release_that_moved_the_head_is_a_conflict() {
    let (_dir, root) = temp_root();
    started(&root).await;
    // The newer release plans its start at the head 220 it read.
    let mut upgraded = open(&root, &newer()).await;
    let planned = upgraded.progress().await.unwrap().unwrap();
    let step = Step::Start {
        version: Some(planned.version),
        planned_head: Some(planned.head),
        planned_first: Some(planned.first),
        date: day(21),
        head: 230,
        from: 200,
    };
    let written = write(
        &upgraded,
        day(21),
        FileKind::Append,
        &rows(&newer(), 200..=230, 2, "new"),
    )
    .await;
    // Meanwhile the older release appends up to 240.
    let mut older = open(&root, &SPEC).await;
    let theirs = append(&mut older, 220, 240).await;

    let outcome = commit(&context(230), &mut upgraded, &step, &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's head is 240, and the step was planned at 220: another run committed first"
    );
    assert_eq!((conflict.files_deleted, conflict.files_kept), (1, 0));
    // Nothing of the start is left, and the older run's commit stands.
    let on_disk = files_on_disk(&root, SPEC.name);
    assert!(paths(&written).is_disjoint(&on_disk));
    assert!(paths(&theirs).is_subset(&on_disk));
    assert_eq!(Some(progress(&root, &SPEC).await), progress_of(N, 240, 21));
}

/// A file.s path, kind, decoder version and rows, as the log has them.
type Tagged = (String, Option<FileKind>, Option<i64>, Option<u64>);

/// Makes the table.s next commit `version` by moving the head over blocks
/// without a row.
async fn advance_to(table: &mut Table, version: u64) {
    let nothing = Written::nothing(day(21), FileKind::Append);
    while table.version() + 1 < version {
        let head = table.progress().await.unwrap().unwrap().head;
        let step = Step::Append {
            version: N,
            head,
            date: day(21),
            through: head + 1,
        };
        land(&context(900), table, &step, &nothing).await;
    }
}

#[tokio::test]
async fn a_checkpoint_that_fails_is_reported_and_the_commit_stands() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    advance_to(&mut table, 99).await;
    // Something is in the way of the checkpoint file.
    let blocked: PathBuf = root
        .join(SPEC.name)
        .join("_delta_log/00000000000000000099.checkpoint.parquet");
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("in-the-way"), b"").unwrap();

    let head = table.progress().await.unwrap().unwrap().head;
    let step = Step::Append {
        version: N,
        head,
        date: day(21),
        through: head + 1,
    };
    let nothing = Written::nothing(day(21), FileKind::Append);
    let landed = land(&context(900), &mut table, &step, &nothing).await;
    assert_eq!(landed.version, 99);
    assert!(
        matches!(&landed.checkpoint, Checkpoint::Failed(message) if !message.is_empty()),
        "{:?}",
        landed.checkpoint
    );
    // The commit is there, and the handle is at it.
    assert!(commit_path(&root, SPEC.name, 99).is_file());
    assert_eq!(table.version(), 99);
    assert_eq!(
        table.progress().await.unwrap(),
        progress_of(N, head + 1, 21)
    );
}

#[tokio::test]
async fn an_adopt_rewrites_the_source_table_id_and_nothing_else() {
    let (_dir, root) = temp_root();
    let (mut table, first) = started(&root).await;
    let rebuilt = "a-rebuilt-lake";
    let outcome = adopt(
        &context(220),
        &mut table,
        SOURCE_ID,
        rebuilt,
        progress_of(N, 220, 21),
    )
    .await
    .unwrap();
    let landed = outcome.landed().expect("a commit");
    assert_eq!((landed.version, landed.attempts), (2, 1));
    assert_eq!(landed.progress, progress_of(N, 220, 21));
    assert_eq!(table.source().unwrap().table_id, rebuilt);
    assert_eq!(open(&root, &SPEC).await.source().unwrap().table_id, rebuilt);
    assert_eq!(
        table.source_mismatch(&Pinned {
            table_id: rebuilt.to_owned(),
            ..pinned(220)
        }),
        Ok(None)
    );

    // One metaData action, the four records carried, no file touched.
    let entry = commit_json(&root, SPEC.name, 2);
    assert_eq!(
        kinds(&entry),
        ["commitInfo", "metaData", "txn", "txn", "txn", "txn"]
    );
    assert_eq!(records(&root, SPEC.name, 2), (N, 220, DAY_21, 200));
    let info = actions_of(&entry, "commitInfo")[0];
    assert_eq!(info["operation"], json!("SET TBLPROPERTIES"));
    assert_eq!(info["fireparq.derive.step"], json!("adopt"));
    assert_eq!(active(&table), paths(&first));

    // The metadata is the table's own but for the one property.
    let created = commit_json(&root, SPEC.name, 0);
    let mut before = actions_of(&created, "metaData")[0].clone();
    let mut after = actions_of(&entry, "metaData")[0].clone();
    let key = "fireparq.derive.sourceTableId";
    assert_eq!(before["configuration"][key], json!(SOURCE_ID));
    assert_eq!(after["configuration"][key], json!(rebuilt));
    for metadata in [&mut before, &mut after] {
        metadata["configuration"]
            .as_object_mut()
            .unwrap()
            .remove(key);
    }
    assert_eq!(before, after);

    // A second run that planned the same adopt finds it done.
    let outcome = adopt(
        &context(220),
        &mut table,
        SOURCE_ID,
        "yet-another-lake",
        progress_of(N, 220, 21),
    )
    .await
    .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        format!(
            "the table records the source table id {rebuilt}, and the step was planned at \
             {SOURCE_ID}: another run adopted a source first"
        )
    );
    assert_eq!(log_listing(&root, SPEC.name).len(), 3);
}

#[tokio::test]
async fn an_adopt_of_a_table_without_progress_carries_no_record_and_never_a_file() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    let outcome = adopt(&context(220), &mut table, SOURCE_ID, "a-rebuilt-lake", None)
        .await
        .unwrap();
    assert_eq!(outcome.landed().map(|landed| landed.progress), Some(None));
    assert_eq!(
        kinds(&commit_json(&root, SPEC.name, 1)),
        ["commitInfo", "metaData"]
    );
    assert_eq!(table.progress().await, Ok(None));

    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=201, 1, "a"),
    )
    .await;
    let step = Step::Adopt {
        recorded: "a-rebuilt-lake".to_owned(),
        source: "another".to_owned(),
        planned: None,
    };
    assert_eq!(
        guard(&context(220), &mut table, &step, &written).await,
        "an `adopt` commits no file"
    );
}

#[tokio::test]
async fn the_files_of_a_step_must_be_the_ones_the_step_commits() {
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let listing = log_listing(&root, SPEC.name);
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 240,
    };
    let batch = rows(&SPEC, 221..=240, 1, "a");

    // Files of another date, and of another kind.
    let other_date = write(&table, day(22), FileKind::Append, &batch).await;
    let refused = guard(&context(240), &mut table, &step, &other_date).await;
    assert_eq!(
        refused,
        "the files are `append` files of 2026-09-22, and the `append` commits `append` files \
         of 2026-09-21"
    );
    let other_kind = write(&table, day(21), FileKind::Whole, &batch).await;
    let refused = guard(&context(240), &mut table, &step, &other_kind).await;
    assert!(
        refused.starts_with("the files are `whole` files"),
        "{refused}"
    );

    // Files whose own log entry says otherwise than what they are given as.
    let good = write(&table, day(21), FileKind::Append, &batch).await;
    let path = good.files[0].path.clone();
    let changed = |change: &dyn Fn(&mut Add)| {
        let mut written = good.clone();
        change(&mut written.files[0]);
        written
    };
    let cases: Vec<(Written, String)> = vec![
        (
            changed(&|file| {
                file.partition_values = [("date".to_owned(), Some("2026-09-22".to_owned()))].into();
            }),
            format!("the file `{path}` is not in the partition of 2026-09-21"),
        ),
        (
            changed(&|file| {
                let tags = file.tags.as_mut().unwrap();
                tags.insert(KIND_TAG.to_owned(), Some("whole".to_owned()));
            }),
            format!("the file `{path}` is not tagged `fireparq.derive.kind = append`"),
        ),
        (
            changed(&|file| {
                let tags = file.tags.as_mut().unwrap();
                tags.insert(DECODER_VERSION_TAG.to_owned(), Some("7".to_owned()));
            }),
            format!("the file `{path}` is not tagged `fireparq.derive.decoderVersion = 1`"),
        ),
        (
            changed(&|file| file.tags = None),
            format!("the file `{path}` is not tagged `fireparq.derive.kind = append`"),
        ),
        (
            changed(&|file| {
                let tags = file.tags.as_mut().unwrap();
                tags.insert(ROW_ORDER_TAG.to_owned(), Some("writer".to_owned()));
            }),
            format!(
                "the file `{path}` is tagged `fireparq.rowOrder`, which would let the \
                 maintenance job compact it"
            ),
        ),
    ];
    for (written, expected) in cases {
        assert_eq!(
            guard(&context(240), &mut table, &step, &written).await,
            expected
        );
    }
    // Counts that are not the files'.
    let mut miscounted = good.clone();
    miscounted.rows += 1;
    let refused = guard(&context(240), &mut table, &step, &miscounted).await;
    assert!(refused.starts_with("the step wrote 21 rows"), "{refused}");

    assert_eq!(log_listing(&root, SPEC.name), listing);
    // The good files are still good.
    land(&context(240), &mut table, &step, &good).await;
}

#[test]
fn a_step_has_a_name_a_date_and_the_kind_of_its_files() {
    let steps = [
        (start(220), "start", Some(FileKind::Append)),
        (
            Step::Append {
                version: N,
                head: 220,
                date: day(21),
                through: 240,
            },
            "append",
            Some(FileKind::Append),
        ),
        (
            Step::Whole {
                version: N,
                head: 220,
                head_date: day(20),
                date: day(21),
                through: 240,
                kind: FileKind::Whole,
            },
            "whole",
            Some(FileKind::Whole),
        ),
        (seal(), "seal", Some(FileKind::Whole)),
        (backfill(22, 21), "backfill", Some(FileKind::Whole)),
        (
            Step::Refill {
                version: N,
                head: 220,
                low: day(21),
                first: 210,
                from: 200,
                through: 220,
                kind: FileKind::Append,
            },
            "refill",
            Some(FileKind::Append),
        ),
        (
            Step::Refill {
                version: N,
                head: 350,
                low: day(21),
                first: 210,
                from: 200,
                through: 299,
                kind: FileKind::Whole,
            },
            "refill",
            Some(FileKind::Whole),
        ),
    ];
    for (step, kind, files) in steps {
        assert_eq!(step.kind(), kind);
        assert_eq!(step.date(), Some(day(21)));
        assert_eq!(step.files_kind(), files);
        assert_eq!(step.to_string(), format!("`{kind}` of 2026-09-21"));
        // Every step but the append replaces its date.
        assert_eq!(step.replaced().is_some(), kind != "append", "{kind}");
    }
    let adopt = Step::Adopt {
        recorded: "a".to_owned(),
        source: "b".to_owned(),
        planned: None,
    };
    assert_eq!(
        (adopt.kind(), adopt.date(), adopt.files_kind()),
        ("adopt", None, None)
    );
    assert_eq!(adopt.replaced(), None);
    assert_eq!(adopt.to_string(), "`adopt`");
}

#[tokio::test]
async fn a_context_records_the_run_and_the_source_as_pinned() {
    let context = Context::new("core-20261008T120000Z-abc123", &pinned(345));
    assert_eq!(context.run_id, "core-20261008T120000Z-abc123");
    assert_eq!(context.source_frontier, 345);
    assert_eq!(context.source_table_id, SOURCE_ID);
    // Nothing fails by itself.
    assert_eq!(context.injected(Point::BeforeWrite, 1), None);
    assert_eq!(context.injected(Point::AfterWrite, 16), None);
}

#[tokio::test]
async fn a_commit_runs_on_a_task_of_its_own() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=220, 2, "a"),
    )
    .await;
    // A run commits from spawned tasks: the commit must be able to move
    // between threads while it waits.
    let task = tokio::spawn(async move {
        let landed = land(&context(220), &mut table, &start(220), &written).await;
        let planned = progress_of(N, 220, 21);
        let outcome = adopt(
            &context(220),
            &mut table,
            SOURCE_ID,
            "a-rebuilt-lake",
            planned,
        )
        .await;
        (
            landed.version,
            outcome.unwrap().landed().map(|landed| landed.version),
        )
    });
    assert_eq!(task.await.unwrap(), (1, Some(2)));
}

/// Why derive is the only program that rewrites its files (design D3): to
/// the maintenance job up to 1.8.0 a file of derive is neither a part of
/// `fireparq build` nor tagged as in the writer's order, so every bin it
/// plans for a date is a repair, and a table without a row-order key is
/// never repaired. A key for a derived table, or the tag on a derived file,
/// would let a compaction drop the files' tags and Bloom filters.
#[tokio::test]
async fn a_date_of_derive_is_nothing_the_maintenance_job_compacts() {
    use fireparq_maintenance::compact::{date_files, plan};
    use fireparq_maintenance::row_order::row_order_key;

    let (_dir, root) = temp_root();
    let (table, _) = grown(&root).await;
    let files = date_files(table.delta(), "2026-09-21").unwrap();
    assert_eq!(files.len(), 3);
    assert!(files.iter().all(|file| !file.ordered));
    let bins = plan(files, 256 * 1024 * 1024);
    assert!(!bins.is_empty() && bins.iter().all(|bin| bin.repair));
    for spec in crate::tables::core() {
        assert!(row_order_key(spec.name).is_none(), "{}", spec.name);
    }
}

/// A `start` of a newer decoder version, while an older-release run
/// backfilled the date below between its plan and its commit: the head is as
/// planned, the first block moved. A conflict, its files deleted, the older
/// run's commit stands.
#[tokio::test]
async fn a_start_racing_an_older_release_that_moved_the_first_block_is_a_conflict() {
    let (_dir, root) = temp_root();
    started(&root).await;
    let mut upgraded = open(&root, &newer()).await;
    let planned = upgraded.progress().await.unwrap().unwrap();
    assert_eq!((planned.head, planned.first), (220, 200));
    let step = Step::Start {
        version: Some(planned.version),
        planned_head: Some(planned.head),
        planned_first: Some(planned.first),
        date: day(21),
        head: 230,
        from: 200,
    };
    let written = write(
        &upgraded,
        day(21),
        FileKind::Append,
        &rows(&newer(), 200..=230, 2, "new"),
    )
    .await;
    // Meanwhile the older release backfills September 20; its head stays.
    let mut older = open(&root, &SPEC).await;
    let below = first_of(day(20));
    let theirs = write(
        &older,
        day(20),
        FileKind::Whole,
        &rows(&SPEC, below..=199, 1, "a"),
    )
    .await;
    land(&context(220), &mut older, &backfill(21, 20), &theirs).await;

    let outcome = commit(&context(230), &mut upgraded, &step, &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        format!(
            "the table's first block is {below}, and the step was planned at 200: another run \
             committed first"
        )
    );
    assert_eq!((conflict.files_deleted, conflict.files_kept), (1, 0));
    let on_disk = files_on_disk(&root, SPEC.name);
    assert!(paths(&written).is_disjoint(&on_disk));
    assert!(paths(&theirs).is_subset(&on_disk));
    assert_eq!(
        Some(progress(&root, &SPEC).await),
        progress_from(N, 220, 20, below)
    );
}

/// What a step derived from the lake of [`SOURCE_ID`] is told when another
/// run adopted the lake `recorded` first.
fn adopted_away(recorded: &str) -> String {
    format!(
        "the table records the source table id {recorded}, and the step was derived from \
         {SOURCE_ID}: another run adopted another lake first"
    )
}

/// Another run, reading another lake, adopts a table this run planned its
/// steps on: none of them lands under the other lake's id, whatever its
/// progress precondition says.
#[tokio::test]
async fn a_step_planned_on_another_lake_than_the_one_the_table_records_is_a_conflict() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    // The table holds nothing: the other run's adoption lands, and a start
    // finds the version, head and first block it was planned at.
    let mut theirs = open(&root, &SPEC).await;
    let adopted = adopt(&context(220), &mut theirs, SOURCE_ID, "lake-y", None)
        .await
        .unwrap();
    assert!(adopted.landed().is_some(), "{adopted:?}");
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=220, 2, "a"),
    )
    .await;
    let outcome = commit(&context(220), &mut table, &start(220), &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(conflict.reason, adopted_away("lake-y"));
    assert_eq!((conflict.files_deleted, conflict.files_kept), (1, 0));
    assert!(paths(&written).is_disjoint(&files_on_disk(&root, SPEC.name)));
    let found = open(&root, &SPEC).await;
    assert_eq!((found.version(), found.progress().await), (1, Ok(None)));
    assert_eq!(found.source().unwrap().table_id, "lake-y");

    // A table with progress: an append is refused the same way.
    let (_dir, root) = temp_root();
    let (mut table, _) = started(&root).await;
    let mut theirs = open(&root, &SPEC).await;
    let planned = progress_of(N, 220, 21);
    adopt(&context(220), &mut theirs, SOURCE_ID, "lake-y", planned)
        .await
        .unwrap();
    let written = write(
        &table,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 221..=230, 2, "a"),
    )
    .await;
    let step = Step::Append {
        version: N,
        head: 220,
        date: day(21),
        through: 230,
    };
    let outcome = commit(&context(230), &mut table, &step, &written)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(conflict.reason, adopted_away("lake-y"));
    assert_eq!(
        progress(&root, &SPEC).await,
        progress_of(N, 220, 21).unwrap()
    );
}

/// An adoption is planned at the progress it found: one planned while the
/// table held nothing does not land once another run derived rows into it,
/// whose lake they are.
#[tokio::test]
async fn an_adoption_planned_while_the_table_held_nothing_is_a_conflict_once_it_has_progress() {
    let (_dir, root) = temp_root();
    let mut planned = create(&root, &SPEC).await;
    let mut theirs = open(&root, &SPEC).await;
    let written = write(
        &theirs,
        day(21),
        FileKind::Append,
        &rows(&SPEC, 200..=220, 2, "a"),
    )
    .await;
    land(&context(220), &mut theirs, &start(220), &written).await;

    let outcome = adopt(&context(220), &mut planned, SOURCE_ID, "lake-y", None)
        .await
        .unwrap();
    let Outcome::Conflict(conflict) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        conflict.reason,
        "the table's progress is version 1, head 220, low 2026-09-21, first 200, and the step \
         was planned at none: another run committed first"
    );
    assert_eq!(conflict.attempts, 2);
    let found = open(&root, &SPEC).await;
    assert_eq!(found.version(), 1);
    assert_eq!(found.source().unwrap().table_id, SOURCE_ID);
    assert_eq!(records(&root, SPEC.name, 1), (N, 220, DAY_21, 200));
}
