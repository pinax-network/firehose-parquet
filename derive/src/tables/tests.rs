//! The registry and what every table's specification must hold, the
//! conversions to Delta and Arrow, the pushed-down conditions, and the guard
//! that ties each decoder version to the table's shape and rows.

use std::collections::BTreeSet;

use deltalake_core::arrow::array::{Array, RecordBatch};
use deltalake_core::arrow::datatypes::{DataType as ArrowType, TimeUnit};
use deltalake_core::kernel::{DataType, StructField};
use sha2::{Digest, Sha256};

use super::testing::{
    calls, canonical, derive, logs, mixed_calls, mixed_event_logs, mixed_logs, mixed_transactions,
    with_null, Call,
};
use super::*;

/// The fixed input of `spec`'s table: rows of its driver.
fn fixed_input(spec: &TableSpec) -> RecordBatch {
    match spec.derivation {
        Derivation::Erc20Transfers => logs(&mixed_logs()),
        Derivation::NativeTransfers => calls(&mixed_calls()),
        Derivation::Event(event) => logs(&mixed_event_logs(event)),
        Derivation::Erc20Balances | Derivation::NativeBalances | Derivation::BalanceInputs => {
            unreachable!("read from protobuf")
        }
    }
}

#[test]
fn the_core_tier_has_transfers_and_balance_observations() {
    let tables: Vec<(&str, &str, &str, i64)> = core()
        .iter()
        .map(|table| {
            (
                table.name,
                table.family.label(),
                table.tier.label(),
                table.decoder_version,
            )
        })
        .collect();
    assert_eq!(
        tables,
        [
            ("erc20_transfers", "evm", "core", 1),
            ("native_transfers", "evm", "core", 1),
            ("erc20_balances", "evm", "core", 2),
            ("native_balances", "evm", "core", 1),
        ]
    );
    assert_eq!(core()[0], erc20_transfers::SPEC);
    assert_eq!(core()[1], native_transfers::SPEC);
}

/// A tier is one job's tables, and a table is found by its name whatever
/// its tier: no two tables share a name.
#[test]
fn a_tier_is_its_own_tables_and_every_table_is_found_by_name() {
    assert!(std::ptr::eq(tier(Tier::Core), core()));
    assert!(std::ptr::eq(tier(Tier::Protocols), protocols()));
    assert_eq!(Tier::Core.label(), "core");
    assert_eq!(Tier::Protocols.label(), "protocols");
    for job in [Tier::Core, Tier::Protocols] {
        assert!(!tier(job).is_empty());
        for spec in tier(job) {
            assert_eq!(spec.tier, job, "{}", spec.name);
            assert_eq!(spec.family, Family::Evm, "{}", spec.name);
            assert!(
                std::ptr::eq(find(spec.name).unwrap(), spec),
                "{}",
                spec.name
            );
        }
    }
    assert_eq!(all().count(), core().len() + protocols().len());
    let names: BTreeSet<&str> = all().map(|spec| spec.name).collect();
    assert_eq!(names.len(), all().count(), "a table name in two tiers");
    // The core tier first, in the registries' order.
    let order: Vec<&str> = all().map(|spec| spec.name).collect();
    assert_eq!(order[..2], ["erc20_transfers", "native_transfers"]);
    assert_eq!(order[core().len()], protocols()[0].name);
}

/// A name is a directory, a Delta property and a `--tables` item.
#[test]
fn table_names_are_unique_lowercase_identifiers_found_by_name() {
    let mut names: Vec<&str> = core().iter().map(|table| table.name).collect();
    for name in &names {
        assert!(
            !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
            "{name}"
        );
        assert_eq!(find(name).map(|table| table.name), Some(*name));
        assert!(std::ptr::eq(
            find(name).unwrap(),
            core().iter().find(|table| table.name == *name).unwrap()
        ));
    }
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), core().len());
    for unknown in [
        "",
        "logs",
        "transactions",
        "ERC20_TRANSFERS",
        "erc20_transfers ",
    ] {
        assert_eq!(find(unknown), None, "{unknown:?}");
    }
}

/// Design §4.3, column by column: name, type and source. Every column is NOT
/// NULL.
#[test]
fn the_tables_have_exactly_the_designed_columns_in_order() {
    let columns = |spec: &TableSpec| -> Vec<(&str, String, &str)> {
        spec.columns
            .iter()
            .map(|column| {
                assert!(!column.nullable, "{}.{}", spec.name, column.name);
                (column.name, column.ty.delta_name(), column.source)
            })
            .collect()
    };
    assert_eq!(
        columns(&erc20_transfers::SPEC),
        [
            ("block_num", "long", "logs.block_num"),
            ("block_id", "string", "logs.block_id"),
            ("timestamp", "timestamp", "logs.timestamp"),
            ("tx_hash", "string", "logs.tx_hash"),
            ("tx_index", "long", "logs.tx_index"),
            ("log_index", "long", "logs.log_index"),
            ("block_index", "long", "logs.block_index"),
            ("ordinal", "long", "logs.ordinal"),
            ("contract_address", "string", "logs.address"),
            ("from", "string", "logs.topic1"),
            ("to", "string", "logs.topic2"),
            ("amount", "string", "logs.data"),
            ("tx_from", "string", "transactions.from"),
            ("tx_to", "string", "transactions.to"),
        ]
        .map(|(name, ty, source)| (name, ty.to_owned(), source))
    );
    assert_eq!(erc20_transfers::SPEC.key, ["block_num", "block_index"]);
    assert_eq!(
        columns(&native_transfers::SPEC),
        [
            ("block_num", "long", "calls.block_num"),
            ("block_id", "string", "calls.block_id"),
            ("timestamp", "timestamp", "calls.timestamp"),
            ("tx_hash", "string", "calls.tx_hash"),
            ("tx_index", "long", "calls.tx_index"),
            ("call_index", "long", "calls.call_index"),
            ("depth", "long", "calls.depth"),
            ("ordinal", "long", "calls.begin_ordinal"),
            ("call_type", "string", "calls.call_type"),
            ("from", "string", "calls.caller"),
            ("to", "string", "calls.address"),
            ("amount", "string", "calls.value"),
            ("tx_from", "string", "transactions.from"),
            ("tx_to", "string", "transactions.to"),
        ]
        .map(|(name, ty, source)| (name, ty.to_owned(), source))
    );
    assert_eq!(
        native_transfers::SPEC.key,
        ["block_num", "tx_index", "call_index"]
    );
    assert_eq!(
        (PARTITION.name, PARTITION.ty, PARTITION.nullable),
        ("date", ColumnType::Date, false)
    );
}

/// What ties a specification together: nothing in it names a column that is
/// not there, and nothing the rules read is left out of a read.
#[test]
fn every_specification_is_consistent_with_itself() {
    for spec in all() {
        let table = spec.name;
        let names: Vec<&str> = spec.columns.iter().map(|column| column.name).collect();
        let unique: BTreeSet<&str> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len(), "{table}: a column twice");
        assert!(!names.contains(&PARTITION_COLUMN), "{table}: date is data");
        assert!(!spec.description.is_empty(), "{table}");
        assert!(spec.decoder_version >= 1, "{table}");
        for column in spec.columns {
            assert!(!column.description.is_empty(), "{table}.{}", column.name);
            assert_ne!(column.ty, ColumnType::Date, "{table}.{}", column.name);
            assert_eq!(spec.column(column.name), Some(column));
            // The source is a column the driver's or the lookup's read
            // projects.
            let (source, source_column) = column
                .source
                .split_once('.')
                .unwrap_or_else(|| panic!("{table}.{}: {}", column.name, column.source));
            if source == "Extended" {
                assert!(spec.needs_extended_stream());
                assert_eq!(source_column, column.name);
                assert!(matches!(
                    source_column,
                    "address" | "contract_address" | "amount"
                ));
                continue;
            }
            let read = spec
                .sources()
                .find(|read| read.name == source)
                .unwrap_or_else(|| panic!("{table}.{}: no source {source}", column.name));
            let read = read.column(source_column).unwrap_or_else(|| {
                panic!("{table}.{}: {} is not read", column.name, column.source)
            });
            // Copied or derived, a long stays a long and a time a time. An
            // event's parameter is the one exception: a number read out of
            // the hex text of a topic or of the data.
            let parameter = matches!(spec.derivation, Derivation::Event(event)
                if event.params.iter().any(|param| param.column == column.name));
            if column.ty != ColumnType::String && !parameter {
                assert_eq!(read.ty, column.ty, "{table}.{}", column.name);
            }
        }
        assert_eq!(spec.column("date"), None);
        assert_eq!(spec.column("no_such_column"), None);

        // The key identifies a row: its columns are data, never NULL.
        assert_eq!(spec.key[0], "block_num", "{table}");
        for key in spec.key {
            assert!(
                spec.column(key).is_some_and(|column| !column.nullable),
                "{table}: key column {key}"
            );
        }

        if spec.needs_extended_stream() {
            assert_eq!(spec.sources().collect::<Vec<_>>(), [&balances::BLOCKS]);
        } else {
            assert_eq!(
                spec.sources().collect::<Vec<_>>(),
                [&spec.driver, &spec.lookup]
            );
            assert_ne!(spec.driver.name, spec.lookup.name);
            assert_eq!(spec.lookup, TRANSACTIONS);
        }
        for source in spec.sources() {
            let read: Vec<&str> = source.columns.iter().map(|column| column.name).collect();
            let unique: BTreeSet<&str> = read.iter().copied().collect();
            assert_eq!(unique.len(), read.len(), "{}: a column twice", source.name);
            // A read is bounded and ordered by `block_num`, then by the
            // table's own key.
            let block_num = source.column("block_num").expect("block_num is read");
            assert_eq!(
                (block_num.ty, block_num.nullable),
                (ColumnType::Long, false)
            );
            assert_eq!(source.key.is_empty(), source.name == "blocks");
            for key in source.key {
                let column = source.column(key).expect("a key column is read");
                assert_eq!((column.ty, column.nullable), (ColumnType::Long, false));
            }
            for column in source.columns {
                assert_ne!(
                    column.ty,
                    ColumnType::Date,
                    "{}.{}",
                    source.name,
                    column.name
                );
            }
            assert_eq!(source.column("no_such_column"), None);
        }
        if spec.needs_extended_stream() {
            assert!(spec.pushdown.is_empty());
            assert!(spec.rejects.is_empty());
            assert!(spec.rules[0].starts_with("A candidate is an observation"));
            continue;
        }
        // The driver's rows find their transaction by `tx_index`.
        assert!(spec.driver.column("tx_index").is_some(), "{table}");
        assert_eq!(spec.lookup.key, ["index"]);

        // A pushed-down condition reads a projected column in its own type.
        assert!(!spec.pushdown.is_empty(), "{table}");
        for predicate in spec.pushdown {
            let column = spec
                .driver
                .column(predicate.column())
                .unwrap_or_else(|| panic!("{table}: {predicate} reads an unprojected column"));
            assert_eq!(column.ty, predicate.column_type(), "{table}: {predicate}");
        }

        // Every reject reason is one documented rule, in the same order, and
        // the first rule says what a candidate is.
        let documented: Vec<&str> = spec
            .rules
            .iter()
            .filter_map(|rule| {
                rule.strip_prefix('`')?
                    .split_once("`: ")
                    .map(|(reason, _)| reason)
            })
            .collect();
        assert_eq!(documented, spec.rejects, "{table}");
        assert!(spec.rules[0].starts_with("A candidate is a `"), "{table}");
        assert!(
            spec.rules[0].contains(&format!("`{}`", spec.driver.name)),
            "{table}"
        );
        assert_eq!(spec.rejects[0], "tx_status", "{table}");
        let counters = Counters::new(spec);
        assert_eq!((counters.candidates, counters.rows), (0, 0));
        assert_eq!(
            counters.rejected,
            spec.rejects
                .iter()
                .map(|reason| (*reason, 0))
                .collect::<Vec<_>>()
        );
        assert_eq!(counters.rejected("no_such_reason"), 0);

        assert_eq!(Decoder::new(spec).spec(), spec);
    }
}

/// A run derives dates in tasks of their own: a decoder moves into one, and
/// the specifications are shared by all.
#[test]
fn a_decoder_can_move_to_another_task() {
    fn sendable<T: Send>() {}
    fn shared<T: Send + Sync>() {}
    sendable::<Decoder>();
    sendable::<DecodeError>();
    shared::<Counters>();
    shared::<TableSpec>();
}

#[test]
fn the_transactions_are_read_by_block_and_index_with_what_the_rules_join() {
    let columns: Vec<(&str, ColumnType, bool)> = TRANSACTIONS
        .columns
        .iter()
        .map(|column| (column.name, column.ty, column.nullable))
        .collect();
    assert_eq!(TRANSACTIONS.name, "transactions");
    assert_eq!(
        columns,
        [
            ("block_num", ColumnType::Long, false),
            ("index", ColumnType::Long, false),
            ("from", ColumnType::String, false),
            ("to", ColumnType::String, false),
            ("status", ColumnType::String, false),
            ("begin_ordinal", ColumnType::Long, false),
        ]
    );
    assert_eq!(SUCCEEDED, "SUCCEEDED");
}

#[test]
fn a_column_type_is_one_delta_type_and_one_arrow_type() {
    let types = [
        (ColumnType::Long, "long", DataType::LONG, ArrowType::Int64),
        (
            ColumnType::String,
            "string",
            DataType::STRING,
            ArrowType::Utf8,
        ),
        (
            ColumnType::Boolean,
            "boolean",
            DataType::BOOLEAN,
            ArrowType::Boolean,
        ),
        (
            ColumnType::Timestamp,
            "timestamp",
            DataType::TIMESTAMP,
            ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
        (ColumnType::Date, "date", DataType::DATE, ArrowType::Date32),
    ];
    for (ty, name, delta, arrow) in types {
        assert_eq!(ty.delta_name(), name);
        assert_eq!(ty.delta(), delta);
        // The name is how the Delta protocol spells the type.
        assert_eq!(delta.to_string(), name);
        assert_eq!(ty.arrow(), arrow);
    }
}

/// The table is created with the data columns, then `date`; its files hold
/// the data columns only.
#[test]
fn the_delta_fields_end_with_the_partition_and_the_file_schema_omits_it() {
    for spec in core() {
        let fields = spec.delta_fields();
        assert_eq!(fields.len(), spec.columns.len() + 1, "{}", spec.name);
        for (field, column) in fields.iter().zip(spec.columns) {
            assert_eq!(field.name(), column.name);
            assert_eq!(field.data_type(), &column.ty.delta());
            assert_eq!(field.is_nullable(), column.nullable);
            // No description or other metadata: the schema is the shape.
            assert!(field.metadata().is_empty());
        }
        let partition = fields.last().unwrap();
        assert_eq!(
            (
                partition.name().as_str(),
                partition.data_type(),
                partition.is_nullable()
            ),
            ("date", &DataType::DATE, false)
        );

        let schema = spec.file_schema();
        assert_eq!(schema.fields().len(), spec.columns.len());
        assert!(schema.field_with_name("date").is_err());
        for (field, column) in schema.fields().iter().zip(spec.columns) {
            assert_eq!(field.name(), column.name);
            assert_eq!(field.data_type(), &column.ty.arrow());
            assert_eq!(field.is_nullable(), column.nullable);
        }
        assert_eq!(
            schema.field_with_name("timestamp").unwrap().data_type(),
            &ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }
}

/// A table's schema is compared by shape: name, Delta type and nullability
/// per column, in order, and nothing else.
#[test]
fn a_shape_is_name_type_and_nullability_in_order() {
    let spec = &erc20_transfers::SPEC;
    let shape = spec.shape();
    assert_eq!(shape.len(), spec.columns.len());
    assert_eq!(
        shape[0],
        ColumnShape {
            name: "block_num".into(),
            ty: "long".into(),
            nullable: false
        }
    );
    assert_eq!(shape[0].to_string(), "block_num long NOT NULL");
    assert_eq!(partition_shape().to_string(), "date date NOT NULL");

    // The table derive creates has the specification's shape.
    for spec in core() {
        let fields = spec.delta_fields();
        let mut expected = spec.shape();
        expected.push(partition_shape());
        assert_eq!(shape_of(&fields), expected, "{}", spec.name);
    }

    // Any difference in a column is a difference in the shape.
    let fields = spec.delta_fields();
    let changed = |change: &dyn Fn(&mut Vec<StructField>)| {
        let mut fields = fields.clone();
        change(&mut fields);
        shape_of(&fields[..fields.len() - 1])
    };
    assert_eq!(changed(&|_| {}), shape);
    // Columns by name, so that a column added in front moves none of these.
    let at = |name: &str| {
        spec.columns
            .iter()
            .position(|column| column.name == name)
            .unwrap_or_else(|| panic!("no column {name}"))
    };
    let (from, to, amount) = (at("from"), at("to"), at("amount"));
    let renamed =
        changed(&|fields| fields[to] = StructField::new("recipient", DataType::STRING, false));
    let retyped =
        changed(&|fields| fields[amount] = StructField::new("amount", DataType::LONG, false));
    let nullable =
        changed(&|fields| fields[amount] = StructField::new("amount", DataType::STRING, true));
    let swapped = changed(&|fields| fields.swap(from, to));
    let shorter = changed(&|fields| {
        fields.remove(at("tx_index"));
    });
    for other in [&renamed, &retyped, &nullable, &swapped, &shorter] {
        assert_ne!(*other, shape);
    }
    assert_eq!(nullable[amount].to_string(), "amount string");
    assert_eq!(renamed[to].to_string(), "recipient string NOT NULL");
    // Metadata, such as a description, is no part of it.
    let described = changed(&|fields| {
        fields[0] = StructField::new("block_num", DataType::LONG, false)
            .with_metadata([("comment", "Block number.")]);
    });
    assert_eq!(described, shape);
    // A type this crate does not write is spelled as the protocol spells it.
    let foreign = shape_of(&[
        StructField::new("value", DataType::decimal(38, 10).unwrap(), true),
        StructField::new("when", DataType::TIMESTAMP_NTZ, false),
    ]);
    assert_eq!(foreign[0].to_string(), "value decimal(38,10)");
    assert_eq!(foreign[1].to_string(), "when timestamp_ntz NOT NULL");
}

#[test]
fn nested_nullability_is_part_of_a_derived_table_shape() {
    let shape = |element_nullable, field_nullable| {
        let fields = [StructField::new("token", DataType::STRING, field_nullable)];
        let item = DataType::Struct(Box::new(StructType::try_new(fields).unwrap()));
        let ty = DataType::Array(Box::new(ArrayType::new(item, element_nullable)));
        shape_of(&[StructField::new("tokens", ty, false)])
    };
    let required = shape(false, false);
    assert_eq!(required[0].ty, "array<struct<token: string>>");
    assert_ne!(required, shape(true, false));
    assert_ne!(required, shape(false, true));
}

#[test]
fn a_condition_is_true_or_false_for_every_row_and_false_for_a_null() {
    let rows = [
        Call::new(1, "CALL", "1"),
        Call::new(2, "CREATE", "0"),
        Call::new(3, "DELEGATE", "10").reverts(true, false, false),
        Call::new(4, "STATIC", "").reverts(false, false, true),
        Call::new(5, "CALL", "7"),
    ];
    let batch = with_null(&calls(&rows), "call_type", 4);
    let batch = with_null(&batch, "value", 4);
    let batch = with_null(&batch, "status_failed", 4);
    let mask = |predicate: Predicate| -> Vec<bool> {
        let mask = predicate.evaluate(&batch).unwrap();
        assert_eq!(mask.null_count(), 0, "{predicate}");
        mask.iter().map(|value| value.unwrap()).collect()
    };
    let is = Predicate::Equals {
        column: "call_type",
        value: "CALL",
    };
    let one_of = Predicate::OneOf {
        column: "call_type",
        values: &["CALL", "CREATE"],
    };
    let differs = Predicate::Differs {
        column: "value",
        value: "0",
    };
    let is_false = Predicate::IsFalse {
        column: "status_failed",
    };
    assert_eq!(mask(is), [true, false, false, false, false]);
    assert_eq!(mask(one_of), [true, true, false, false, false]);
    // Text, not numbers: an empty value differs from `0`, a NULL does not.
    assert_eq!(mask(differs), [true, false, true, true, false]);
    assert_eq!(mask(is_false), [true, true, false, true, false]);

    assert_eq!(
        (
            is.column(),
            one_of.column(),
            differs.column(),
            is_false.column()
        ),
        ("call_type", "call_type", "value", "status_failed")
    );
    assert_eq!(is.column_type(), ColumnType::String);
    assert_eq!(one_of.column_type(), ColumnType::String);
    assert_eq!(differs.column_type(), ColumnType::String);
    assert_eq!(is_false.column_type(), ColumnType::Boolean);
    assert_eq!(is.to_string(), "call_type = 'CALL'");
    assert_eq!(one_of.to_string(), "call_type IN ('CALL', 'CREATE')");
    assert_eq!(differs.to_string(), "value <> '0'");
    assert_eq!(is_false.to_string(), "NOT status_failed");
}

/// A read must not filter by a column the file does not have in the
/// expected type: the condition says so instead of selecting nothing.
#[test]
fn a_condition_on_a_missing_or_retyped_column_is_an_error() {
    let batch = calls(&[Call::new(1, "CALL", "1")]);
    let missing = Predicate::Equals {
        column: "topic0",
        value: "0x",
    };
    assert_eq!(
        missing.evaluate(&batch).unwrap_err().to_string(),
        "Schema error: the batch has no column `topic0`"
    );
    let text_as_flag = Predicate::IsFalse { column: "value" };
    assert_eq!(
        text_as_flag.evaluate(&batch).unwrap_err().to_string(),
        "Schema error: column `value` is Utf8, not Boolean (Delta `boolean`)"
    );
    for flag_as_text in [
        Predicate::Equals {
            column: "state_reverted",
            value: "false",
        },
        Predicate::OneOf {
            column: "state_reverted",
            values: &["false"],
        },
        Predicate::Differs {
            column: "state_reverted",
            value: "true",
        },
    ] {
        assert_eq!(
            flag_as_text.evaluate(&batch).unwrap_err().to_string(),
            "Schema error: column `state_reverted` is Boolean, not Utf8 (Delta `string`)"
        );
    }
}

/// The pushdown is every condition at once, and it keeps exactly the rows
/// the rules count as candidates.
#[test]
fn the_pushdown_keeps_the_rows_that_pass_every_condition() {
    for spec in core().iter().filter(|spec| !spec.needs_extended_stream()) {
        let batch = fixed_input(spec);
        let mask = spec.pushdown_mask(&batch).unwrap();
        assert_eq!(mask.len(), batch.num_rows());
        assert_eq!(mask.null_count(), 0);
        for row in 0..batch.num_rows() {
            let every = spec
                .pushdown
                .iter()
                .all(|predicate| predicate.evaluate(&batch).unwrap().value(row));
            assert_eq!(mask.value(row), every, "{} row {row}", spec.name);
        }
        let (_, counters) = derive(spec, &batch, &mixed_transactions()).unwrap();
        assert_eq!(
            mask.true_count() as u64,
            counters.candidates,
            "{}",
            spec.name
        );
        assert!(
            mask.true_count() > 0 && mask.false_count() > 0,
            "{}",
            spec.name
        );
        assert_eq!(
            counters.candidates,
            counters.rows + counters.rejected_total(),
            "{}",
            spec.name
        );
    }
    let native = &native_transfers::SPEC;
    assert_eq!(
        native
            .pushdown
            .iter()
            .map(|predicate| predicate.to_string())
            .collect::<Vec<_>>(),
        [
            "value <> '0'",
            "call_type IN ('CALL', 'CREATE')",
            "NOT status_failed",
            "NOT status_reverted",
            "NOT state_reverted"
        ]
    );
    // A batch that lacks a compared column has no mask.
    let unprojected = testing::without(&fixed_input(native), "state_reverted");
    assert!(native.pushdown_mask(&unprojected).is_err());
}

// ---------------------------------------------------------------------------
// The decoder-version guard
// ---------------------------------------------------------------------------

/// A table's decoder version, with what the table was when the version was
/// set: its shape and the rows its rules derive from the fixed input
/// (`testing::mixed_logs`, `mixed_calls`, `mixed_transactions`).
struct Pin {
    table: &'static str,
    decoder_version: i64,
    /// SHA-256 of [`shape_text`].
    shape: &'static str,
    /// SHA-256 of the canonical text of the derived rows.
    rows: &'static str,
}

/// One pin per table. A run rebuilds a table's dates only when its decoder
/// version rises, so a change of what is derived must come with a higher
/// version: [`verdict`] says what to do when this no longer matches.
const PINS: [Pin; 4] = [
    Pin {
        table: "erc20_transfers",
        decoder_version: 1,
        shape: "d9e3f41a16f50a2d7c7bdf2bf4c5d2798c059762f1b05a569fd7a44359202ac2",
        rows: "7f0adf03779d7f395ef0f36e80eb56d3397a06643d9b552a9da13d99b5103beb",
    },
    Pin {
        table: "native_transfers",
        decoder_version: 1,
        shape: "8696b2020721cfb6be1eb6a55194d277ae924a5fd04d516e1b046b300ee6b6c1",
        rows: "8f3cd9df52b796c0fff4ab6ae954ce560c163092e15485f63c7e229a48e76b6b",
    },
    Pin {
        table: "erc20_balances",
        decoder_version: 2,
        shape: "d3c0051799edab57d783311e528fa9ac429122a6719e31245648d19350d82267",
        rows: "54c8408410c80eb6c14f20b69fd2216d3c6ff0d42e819ed32ff21fbd94318ec1",
    },
    Pin {
        table: "native_balances",
        decoder_version: 1,
        shape: "931606f8733c67da572f5a764c7ea03e424c7a8f44007a24f20b4f0792d0042c",
        rows: "c64e1bec023f68f579ea26682c57b214fb20d2f2c26af891f9c2354ee61ff22d",
    },
];

pub(super) fn sha256(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The text a shape is pinned by: a line per column of the table's schema,
/// the partition column last, as `name<TAB>type<TAB>null|not null`.
pub(super) fn shape_text(spec: &TableSpec) -> String {
    spec.shape()
        .into_iter()
        .chain([partition_shape()])
        .map(|column| {
            let null = if column.nullable { "null" } else { "not null" };
            format!("{}\t{}\t{null}\n", column.name, column.ty)
        })
        .collect()
}

/// The digests of `spec` as it is now: of its shape, and of the rows its
/// rules derive from the fixed input.
pub(super) fn digests(spec: &TableSpec) -> (String, String) {
    if spec.needs_extended_stream() {
        return (
            sha256(&shape_text(spec)),
            sha256(&canonical(&balances::pin_batch(spec))),
        );
    }
    let (rows, _) = derive(spec, &fixed_input(spec), &mixed_transactions())
        .expect("the fixed input is derived");
    (sha256(&shape_text(spec)), sha256(&canonical(&rows)))
}

/// The pin of a table at `decoder_version` with these digests, as the source
/// spells it: what a failure prints, ready to paste.
fn pin_text(table: &str, decoder_version: i64, shape: &str, rows: &str) -> String {
    format!(
        "    Pin {{\n        table: \"{table}\",\n        decoder_version: {decoder_version},\n        \
         shape: \"{shape}\",\n        rows: \"{rows}\",\n    }},"
    )
}

/// Whether `pin` still describes a table whose decoder version is
/// `decoder_version` and whose digests are `shape` and `rows`; if not, what
/// to do about it.
fn verdict(pin: &Pin, decoder_version: i64, shape: &str, rows: &str) -> Result<(), String> {
    let table = pin.table;
    let pinned = pin.decoder_version;
    let repin = |version: i64| {
        format!(
            "replace the pin of {table} in PINS (derive/src/tables/tests.rs) with:\n{}",
            pin_text(table, version, shape, rows)
        )
    };
    if decoder_version < pinned {
        return Err(format!(
            "{table}: the decoder version went down, from {pinned} to {decoder_version}. A \
             decoder version never goes down: tables written at version {pinned} exist, and a \
             binary refuses a table whose version is above its own. Restore `decoder_version` \
             in derive/src/tables/{table}.rs to at least {pinned}."
        ));
    }
    if decoder_version > pinned {
        return Err(format!(
            "{table}: the decoder version was raised from {pinned} to {decoder_version}, and the \
             pin is still of version {pinned}. Now {}",
            repin(decoder_version)
        ));
    }
    let mut changed = Vec::new();
    if shape != pin.shape {
        changed.push("the table's columns");
    }
    if rows != pin.rows {
        changed.push("the rows derived from the fixed input");
    }
    if changed.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{table}: {} changed, and the decoder version is still {pinned}. Files written at \
         version {pinned} hold the old result and no run rebuilds a table whose version did not \
         move, so a table would hold both: raise the decoder version of {table} \
         (`decoder_version` in derive/src/tables/{table}.rs) to {}, then {}\nOnly if the rules \
         and the columns are what they were and the fixed input of the tests is what changed \
         (derive/src/tables/testing.rs): keep version {pinned} and {}",
        changed.join(" and "),
        pinned + 1,
        repin(pinned + 1),
        repin(pinned),
    ))
}

/// The guard of design §12: a change to a table's columns or to the rows its
/// rules derive, without a higher decoder version, fails here.
#[test]
fn a_changed_shape_or_changed_rows_need_a_higher_decoder_version() {
    let pinned: Vec<&str> = PINS.iter().map(|pin| pin.table).collect();
    let tables: Vec<&str> = core().iter().map(|spec| spec.name).collect();
    assert_eq!(pinned, tables, "one pin per table, in the registry's order");
    let mut problems = Vec::new();
    for (spec, pin) in core().iter().zip(&PINS) {
        let (shape, rows) = digests(spec);
        if let Err(problem) = verdict(pin, spec.decoder_version, &shape, &rows) {
            problems.push(problem);
        }
    }
    assert!(problems.is_empty(), "\n{}", problems.join("\n\n"));
}

#[test]
fn the_guard_says_to_raise_the_decoder_version_and_how_to_pin_it() {
    let pin = Pin {
        table: "erc20_transfers",
        decoder_version: 3,
        shape: "aaaa",
        rows: "bbbb",
    };
    assert_eq!(verdict(&pin, 3, "aaaa", "bbbb"), Ok(()));

    // Changed rows, changed columns, or both, at the same version.
    for (shape, rows, what) in [
        (
            "aaaa",
            "cccc",
            "the rows derived from the fixed input changed",
        ),
        ("dddd", "bbbb", "the table's columns changed"),
        (
            "dddd",
            "cccc",
            "the table's columns and the rows derived from the fixed input changed",
        ),
    ] {
        let message = verdict(&pin, 3, shape, rows).unwrap_err();
        assert!(
            message.starts_with(&format!(
                "erc20_transfers: {what}, and the decoder version is still 3."
            )),
            "{message}"
        );
        assert!(
            message.contains(
                "raise the decoder version of erc20_transfers (`decoder_version` in \
                 derive/src/tables/erc20_transfers.rs) to 4, then replace the pin of \
                 erc20_transfers in PINS (derive/src/tables/tests.rs) with:"
            ),
            "{message}"
        );
        // The pin to paste: the next version with the new digests.
        assert!(
            message.contains(&format!(
                "    Pin {{\n        table: \"erc20_transfers\",\n        decoder_version: \
                 4,\n        shape: \"{shape}\",\n        rows: \"{rows}\",\n    }},"
            )),
            "{message}"
        );
    }

    // A raised version needs its pin, whether or not anything else changed.
    for (shape, rows) in [("aaaa", "bbbb"), ("dddd", "cccc")] {
        let message = verdict(&pin, 4, shape, rows).unwrap_err();
        assert!(
            message.starts_with(
                "erc20_transfers: the decoder version was raised from 3 to 4, and the pin is \
                 still of version 3. Now replace the pin of erc20_transfers in PINS"
            ),
            "{message}"
        );
        assert!(
            message.ends_with(&format!(
                "decoder_version: 4,\n        shape: \"{shape}\",\n        rows: \
                 \"{rows}\",\n    }},"
            )),
            "{message}"
        );
    }

    // A version never goes down.
    let message = verdict(&pin, 2, "aaaa", "bbbb").unwrap_err();
    assert!(
        message.starts_with("erc20_transfers: the decoder version went down, from 3 to 2."),
        "{message}"
    );
}

/// The digests move with what they pin: a column's name, type or
/// nullability, and any cell of any derived row.
#[test]
fn the_pinned_digests_cover_every_column_and_every_cell() {
    let spec = &native_transfers::SPEC;
    let (shape, rows) = digests(spec);
    assert_eq!(shape.len(), 64);
    assert_eq!(rows.len(), 64);
    assert_ne!(shape, rows);
    assert_eq!(
        digests(spec),
        (shape.clone(), rows.clone()),
        "deterministic"
    );

    let text = shape_text(spec);
    assert!(text.starts_with(
        "block_num\tlong\tnot null\nblock_id\tstring\tnot null\ntimestamp\ttimestamp\tnot null\n"
    ));
    assert!(text.ends_with("tx_to\tstring\tnot null\ndate\tdate\tnot null\n"));
    assert_eq!(text.lines().count(), spec.columns.len() + 1);

    // One call fewer, one value changed, one transaction's sender changed:
    // each changes the rows' digest.
    let transactions = mixed_transactions();
    let digest = |input: &[Call], transactions: &testing::Txs| {
        let (rows, _) = derive(spec, &calls(input), transactions).unwrap();
        sha256(&canonical(&rows))
    };
    let input = mixed_calls();
    assert_eq!(digest(&input, &transactions), rows);
    let mut fewer = input.clone();
    fewer.remove(0);
    assert_ne!(digest(&fewer, &transactions), rows);
    let mut revalued = input.clone();
    revalued[12].value = "2".to_owned();
    assert_ne!(digest(&revalued, &transactions), rows);
    let other_sender = testing::Txs::default()
        .with(
            100,
            0,
            &testing::address(0xa9),
            &testing::address(0xb0),
            "SUCCEEDED",
            7,
        )
        .with(
            100,
            1,
            &testing::address(0xa1),
            &testing::address(0xb1),
            "FAILED",
            2_000,
        )
        .with(
            100,
            2,
            &testing::address(0xa2),
            &testing::address(0xb2),
            "REVERTED",
            3_000,
        )
        .with(
            100,
            3,
            &testing::address(0xa3),
            &testing::address(0xb3),
            "UNKNOWN",
            4_000,
        )
        .with(
            101,
            0,
            &testing::address(0xa4),
            &testing::address(0xc4),
            "SUCCEEDED",
            5,
        )
        .with(
            101,
            1,
            &testing::address(0xa5),
            &testing::address(0xb5),
            "SUCCEEDED",
            40,
        );
    assert_ne!(digest(&input, &other_sender), rows);
    // The canonical text names the columns and holds every cell.
    let (derived, _) = derive(spec, &calls(&input), &transactions).unwrap();
    let text = canonical(&derived);
    assert_eq!(text.lines().count(), derived.num_rows() + 1);
    assert!(
        text.starts_with("block_num\tblock_id\ttimestamp\ttx_hash\ttx_index\tcall_index\tdepth\t")
    );
    assert_eq!(
        text.lines().nth(1).unwrap().split('\t').count(),
        spec.columns.len()
    );
}
