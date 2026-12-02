//! What the two debug variables ask for and what is refused. The crash
//! itself ends the process, so it is the real binary's to show
//! (`blocks/tests/derive_cli.rs`); here it is shown where a run would die.

use std::collections::HashMap;

use super::*;
use crate::tables::testing::{calls, cells, logs, mixed_calls, mixed_logs, mixed_transactions};
use crate::tables::{erc20_transfers, native_transfers};
use crate::testing::Collected;

const ERC20: TableSpec = erc20_transfers::SPEC;
const NATIVE: TableSpec = native_transfers::SPEC;

fn read(env: &[(&str, &str)]) -> Result<Faults, String> {
    let env: HashMap<&str, &str> = env.iter().copied().collect();
    let lookup = |name: &str| env.get(name).map(|value| (*value).to_owned());
    Faults::read(&lookup, &[&ERC20, &NATIVE]).map_err(|error| error.0)
}

#[test]
fn a_run_without_the_variables_has_no_fault() {
    let faults = read(&[]).unwrap();
    assert_eq!(faults, Faults::default());
    assert_eq!(faults.describe(), None);
    assert_eq!(faults.spec(&ERC20), ERC20);
    assert_eq!(faults.rule(ERC20.name), None);
    assert!(!faults.fires(Point::BeforeSeal, ERC20.name));
    // An empty value is unset, as every setting's.
    let empty = read(&[(FAULT_VARIABLE, ""), (DECODER_VARIABLE, "")]).unwrap();
    assert_eq!(empty, Faults::default());
}

/// A release build never reads the variables: whatever they say, also
/// something a debug build would refuse, the run has no fault.
#[cfg(not(debug_assertions))]
#[test]
fn a_release_build_reads_neither_variable() {
    for value in ["crash-before-seal:erc20_transfers", "no point at all"] {
        let faults = read(&[(FAULT_VARIABLE, value)]).unwrap();
        assert_eq!(faults, Faults::default(), "{value}");
        assert!(!faults.fires(Point::BeforeSeal, ERC20.name));
    }
    for value in ["erc20_transfers:9:skip-zero-amount", "no decoder at all"] {
        let faults = read(&[(DECODER_VARIABLE, value)]).unwrap();
        assert_eq!(faults, Faults::default(), "{value}");
        assert_eq!(faults.spec(&ERC20), ERC20);
        assert_eq!(faults.rule(ERC20.name), None);
    }
}

#[cfg(debug_assertions)]
#[test]
fn a_crash_point_fires_for_its_table_and_step_alone() {
    let faults = read(&[(FAULT_VARIABLE, "crash-after-commit-append:native_transfers")]).unwrap();
    assert!(faults.fires(Point::AfterCommit("append"), NATIVE.name));
    assert!(!faults.fires(Point::AfterCommit("append"), ERC20.name));
    assert!(!faults.fires(Point::AfterCommit("start"), NATIVE.name));
    assert!(!faults.fires(Point::AfterFiles("append"), NATIVE.name));
    assert!(!faults.fires(Point::BeforeSeal, NATIVE.name));
    assert_eq!(
        faults.describe().unwrap()["crash"],
        "crash-after-commit-append:native_transfers"
    );
    // A crash point changes nothing a run derives.
    assert_eq!(faults.spec(&NATIVE), NATIVE);
    assert_eq!(faults.rule(NATIVE.name), None);
}

#[cfg(debug_assertions)]
#[test]
fn every_durable_step_of_a_run_has_a_point() {
    let named = [
        (Point::AfterFiles("start"), "crash-after-files-start"),
        (Point::AfterCommit("start"), "crash-after-commit-start"),
        (Point::AfterFiles("append"), "crash-after-files-append"),
        (Point::AfterCommit("append"), "crash-after-commit-append"),
        (Point::AfterFiles("whole"), "crash-after-files-whole"),
        (Point::AfterCommit("whole"), "crash-after-commit-whole"),
        (Point::AfterFiles("refill"), "crash-after-files-refill"),
        (Point::AfterCommit("refill"), "crash-after-commit-refill"),
        (Point::AfterFiles("seal"), "crash-after-files-seal"),
        (Point::AfterCommit("seal"), "crash-after-commit-seal"),
        (Point::AfterFiles("backfill"), "crash-after-files-backfill"),
        (
            Point::AfterCommit("backfill"),
            "crash-after-commit-backfill",
        ),
        (Point::BeforeSeal, "crash-before-seal"),
        (Point::BetweenBackfill, "crash-between-backfill"),
    ];
    assert_eq!(points().len(), named.len());
    for (point, name) in named {
        assert_eq!(point.name(), name);
        let value = format!("{name}:erc20_transfers");
        let faults = read(&[(FAULT_VARIABLE, value.as_str())]).unwrap();
        assert!(faults.fires(point, ERC20.name), "{name}");
        // Exactly that point.
        let others = named.iter().filter(|(other, _)| *other != point);
        for (other, _) in others {
            assert!(!faults.fires(*other, ERC20.name), "{name} at {other:?}");
        }
    }
}

#[cfg(debug_assertions)]
#[test]
fn a_crash_point_that_names_nothing_is_refused() {
    let refused = |value: &str| read(&[(FAULT_VARIABLE, value)]).unwrap_err();
    assert!(refused("crash-before-seal").starts_with(
        "FIREPARQ_DEBUG_FAULT must be <point>:<table>, where <point> is one of \
         crash-after-files-start, crash-after-commit-start,"
    ));
    // A point of `fireparq build`, which reads the same variable.
    assert!(refused("crash-after-publish:erc20_transfers").starts_with(
        "FIREPARQ_DEBUG_FAULT names the point `crash-after-publish`, which `fireparq derive` \
         does not have: its points are crash-after-files-start,"
    ));
    assert_eq!(
        refused("crash-before-seal:logs"),
        "FIREPARQ_DEBUG_FAULT names the table `logs`, which this run does not derive (it \
         derives erc20_transfers, native_transfers)"
    );
}

#[cfg(debug_assertions)]
#[test]
fn a_decoder_override_raises_one_tables_version_and_adds_a_rule() {
    let faults = read(&[(DECODER_VARIABLE, "erc20_transfers:7:skip-zero-amount")]).unwrap();
    assert_eq!(
        faults.spec(&ERC20),
        TableSpec {
            decoder_version: 7,
            ..ERC20
        }
    );
    assert_eq!(faults.rule(ERC20.name), Some(Rule::SkipZeroAmount));
    // The other table is this release's.
    assert_eq!(faults.spec(&NATIVE), NATIVE);
    assert_eq!(faults.rule(NATIVE.name), None);
    assert_eq!(
        faults.describe().unwrap(),
        serde_json::json!({"crash": null, "decoder": "erc20_transfers:7:skip-zero-amount"})
    );

    let native = read(&[(DECODER_VARIABLE, "native_transfers:2:skip-create")]).unwrap();
    assert_eq!(native.rule(NATIVE.name), Some(Rule::SkipCreate));
    assert_eq!(native.spec(&NATIVE).decoder_version, 2);
    // Both tables have an amount.
    let zero = read(&[(DECODER_VARIABLE, "native_transfers:2:skip-zero-amount")]).unwrap();
    assert_eq!(zero.rule(NATIVE.name), Some(Rule::SkipZeroAmount));
}

#[cfg(debug_assertions)]
#[test]
fn a_decoder_override_that_names_nothing_is_refused() {
    let refused = |value: &str| read(&[(DECODER_VARIABLE, value)]).unwrap_err();
    let shape = "FIREPARQ_DEBUG_DERIVE_DECODER must be <table>:<version>:<rule>, where <rule> is \
                 one of skip-zero-amount, skip-create";
    for value in [
        "erc20_transfers",
        "erc20_transfers:2",
        "erc20_transfers:2:skip-zero-amount:more",
        "erc20_transfers:two:skip-zero-amount",
        "erc20_transfers:2:skip-everything",
    ] {
        assert_eq!(refused(value), shape, "{value}");
    }
    assert_eq!(
        refused("logs:2:skip-zero-amount"),
        "FIREPARQ_DEBUG_DERIVE_DECODER names the table `logs`, which this run does not derive \
         (it derives erc20_transfers, native_transfers)"
    );
    // A version that is not above the release's would be no later release.
    for version in [ERC20.decoder_version, 0, -1] {
        assert_eq!(
            refused(&format!("erc20_transfers:{version}:skip-zero-amount")),
            format!(
                "FIREPARQ_DEBUG_DERIVE_DECODER gives `erc20_transfers` the decoder version \
                 {version}, which is not above this release's {}: an override stands for a \
                 later release",
                ERC20.decoder_version
            )
        );
    }
    assert_eq!(
        refused("erc20_transfers:2:skip-create"),
        "FIREPARQ_DEBUG_DERIVE_DECODER: the rule `skip-create` reads the column `call_type`, \
         which `erc20_transfers` does not have"
    );
}

/// The rows the rules derive from the mixed input of `spec`'s tests.
fn derived(spec: &TableSpec) -> RecordBatch {
    let driver = match spec.driver.name {
        "logs" => logs(&mixed_logs()),
        _ => calls(&mixed_calls()),
    };
    let (rows, _) = crate::tables::testing::derive(spec, &driver, &mixed_transactions()).unwrap();
    rows
}

#[tokio::test]
async fn a_rule_drops_its_rows_before_they_reach_the_sink() {
    for (spec, rule, column, dropped) in [
        (ERC20, Rule::SkipZeroAmount, "amount", "0"),
        (NATIVE, Rule::SkipCreate, "call_type", "CREATE"),
    ] {
        let rows = derived(&spec);
        let values = cells(&rows, column);
        let matching = values.iter().filter(|value| *value == dropped).count();
        assert!(
            matching > 0 && matching < values.len(),
            "{}: the input has rows the rule drops and rows it keeps",
            rule.name()
        );

        let mut sink = Ruled::new(Some(rule), Collected::default());
        sink.write(rows.clone()).await.unwrap();
        let (collected, counted) = sink.into_parts();
        assert_eq!(counted, Some((rule, matching as u64)));
        let kept = collected.rows(&spec);
        assert_eq!(kept.num_rows(), values.len() - matching);
        assert!(cells(&kept, column).iter().all(|value| value != dropped));
        // The rows that stay are in the order they came in.
        let expected: Vec<String> = cells(&rows, "block_num")
            .into_iter()
            .zip(&values)
            .filter(|(_, value)| *value != dropped)
            .map(|(block, _)| block)
            .collect();
        assert_eq!(cells(&kept, "block_num"), expected);
    }
}

#[tokio::test]
async fn a_batch_the_rule_empties_is_not_handed_on_and_a_restart_forgets_the_count() {
    let rows = derived(&ERC20);
    let zero: BooleanArray = cells(&rows, "amount")
        .iter()
        .map(|value| Some(value == "0"))
        .collect();
    let only_zero = filter_record_batch(&rows, &zero).unwrap();
    assert!(only_zero.num_rows() > 0);

    let mut sink = Ruled::new(Some(Rule::SkipZeroAmount), Collected::default());
    sink.write(only_zero.clone()).await.unwrap();
    // A sink is never given an empty batch.
    assert!(sink.sink.batches.is_empty());
    assert_eq!(sink.dropped, only_zero.num_rows() as u64);
    sink.restart().await.unwrap();
    assert_eq!((sink.dropped, sink.sink.restarts), (0, 1));
}

#[tokio::test]
async fn without_a_rule_the_sink_gets_every_row() {
    let rows = derived(&ERC20);
    let mut sink = Ruled::new(None, Collected::default());
    sink.write(rows.clone()).await.unwrap();
    let (collected, counted) = sink.into_parts();
    assert_eq!(counted, None);
    assert_eq!(collected.rows(&ERC20), rows);
}
