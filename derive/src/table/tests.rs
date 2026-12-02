//! Tests of a derived table on disk: what creating it writes, what opening
//! it refuses, and what its handle reads of its log. Tables that derive
//! would never write are made with delta-rs directly.

use std::collections::BTreeMap;
use std::path::Path;

use deltalake_core::kernel::{Action, DataType, MetadataValue, StructField};
use object_store::memory::InMemory;
use serde_json::json;

use super::*;
use crate::commit::{commit, Outcome, Step};
use crate::tables::{erc20_transfers, native_transfers};
use crate::testing::derived::{
    actions_of, commit_json, context, create, day, foreign_commit, log_listing, open, output,
    pinned, rows, temp_root, write, FIRST, N, SOURCE_ID, SPEC,
};

/// The properties a derived table of `spec` is created with.
fn properties_of(spec: &TableSpec) -> BTreeMap<String, String> {
    BTreeMap::from(
        [
            ("delta.checkpointInterval", "100"),
            ("delta.logRetentionDuration", "interval 7 days"),
            ("delta.deletedFileRetentionDuration", "interval 7 days"),
            ("delta.dataSkippingStatsColumns", "block_num,timestamp"),
            ("fireparq.derive.table", spec.name),
            ("fireparq.derive.tier", "core"),
            ("fireparq.derive.sourceChain", "eth-mainnet"),
            ("fireparq.derive.sourceBlockType", "evm"),
            ("fireparq.derive.sourceTableId", SOURCE_ID),
            ("fireparq.maintenance.optimize", "false"),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned())),
    )
}

/// A table another program made at the place of `name`: the given fields
/// and partition columns, and the given properties.
async fn foreign_table(
    root: &Path,
    name: &str,
    fields: Vec<StructField>,
    partitions: &[&str],
    properties: &BTreeMap<String, String>,
) -> DeltaTable {
    let log_store = output(root).log_store(name).unwrap();
    CreateBuilder::new()
        .with_log_store(log_store)
        .with_table_name(name)
        .with_columns(fields)
        .with_partition_columns(partitions.iter().copied())
        .with_save_mode(SaveMode::ErrorIfExists)
        .with_commit_properties(one_attempt())
        .with_raise_if_key_not_exists(false)
        .with_configuration(
            properties
                .iter()
                .map(|(key, value)| (key.clone(), Some(value.clone()))),
        )
        .await
        .unwrap()
}

/// What opening the table of `spec` below `root` is refused for.
async fn refusal(root: &Path, spec: &TableSpec) -> Refusal {
    match output(root).open(spec).await {
        Err(TableError::Refused { table, refusal }) => {
            assert_eq!(table, spec.name);
            refusal
        }
        Err(other) => panic!("not a refusal: {other}"),
        Ok(_) => panic!("the table was opened"),
    }
}

#[tokio::test]
async fn a_created_table_has_the_protocol_partition_columns_and_properties_of_the_design() {
    let (_dir, root) = temp_root();
    for spec in [erc20_transfers::SPEC, native_transfers::SPEC] {
        let table = create(&root, &spec).await;
        assert_eq!(table.version(), 0);
        assert_eq!(table.name(), spec.name);
        assert_eq!(table.progress().await, Ok(None));
        assert!(table.files().unwrap().is_empty());

        // Commit 0 as it is on disk: commitInfo, protocol, metaData.
        let first = commit_json(&root, spec.name, 0);
        assert_eq!(first.len(), 3);
        assert_eq!(
            actions_of(&first, "protocol"),
            [&json!({"minReaderVersion": 1, "minWriterVersion": 2})]
        );
        let metadata = actions_of(&first, "metaData")[0];
        assert_eq!(metadata["partitionColumns"], json!(["date"]));
        assert_eq!(metadata["name"], json!(spec.name));
        let configuration: BTreeMap<String, String> =
            serde_json::from_value(metadata["configuration"].clone()).unwrap();
        assert_eq!(configuration, properties_of(&spec));
        for absent in [
            "delta.appendOnly",
            "delta.setTransactionRetentionDuration",
            "delta.targetFileSize",
            "fireparq.descriptor",
        ] {
            assert!(!configuration.contains_key(absent), "{absent}");
        }
        // The data columns in the specification's order, then `date`.
        let schema: Value =
            serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
        let columns: Vec<(String, String, bool)> = schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| {
                (
                    field["name"].as_str().unwrap().to_owned(),
                    field["type"].as_str().unwrap().to_owned(),
                    field["nullable"].as_bool().unwrap(),
                )
            })
            .collect();
        let mut expected: Vec<(String, String, bool)> = spec
            .columns
            .iter()
            .map(|column| {
                (
                    column.name.to_owned(),
                    column.ty.delta_name().to_owned(),
                    column.nullable,
                )
            })
            .collect();
        expected.push(("date".to_owned(), "date".to_owned(), false));
        assert_eq!(columns, expected);
    }
}

#[tokio::test]
async fn a_table_without_a_log_opens_as_none_and_an_existing_one_is_validated() {
    let (_dir, root) = temp_root();
    assert!(output(&root).open(&SPEC).await.unwrap().is_none());
    // Nothing was created by looking.
    assert!(!root.join(SPEC.name).exists());
    create(&root, &SPEC).await;
    let table = output(&root).open(&SPEC).await.unwrap().expect("a table");
    assert_eq!(table.version(), 0);
    assert_eq!(table.spec(), &SPEC);
    assert_eq!(
        table.source(),
        Ok(SourceIdentity {
            chain: "eth-mainnet".to_owned(),
            block_type: "evm".to_owned(),
            table_id: SOURCE_ID.to_owned(),
        })
    );
    // The other table of the root is not there.
    assert!(output(&root)
        .open(&native_transfers::SPEC)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn creating_a_table_that_is_there_returns_the_table_that_is_there() {
    let (_dir, root) = temp_root();
    let mut first = create(&root, &SPEC).await;
    // The first run went on: the table is not at version 0 any more.
    let written = write(
        &first,
        day(20),
        FileKind::Append,
        &rows(&SPEC, 100..=101, 2, "a"),
    )
    .await;
    let step = Step::Start {
        version: None,
        planned_head: None,
        planned_first: None,
        date: day(20),
        head: 101,
        from: 100,
    };
    let outcome = commit(&context(101), &mut first, &step, &written)
        .await
        .unwrap();
    assert!(matches!(outcome, Outcome::Landed(_)), "{outcome:?}");

    // A second run that found no table a moment ago, with another source id
    // of its own: it gets the first run's table, not a new one.
    let other = SourceIdentity {
        table_id: "another-source".to_owned(),
        ..SourceIdentity::of(&pinned(FIRST))
    };
    let second = output(&root).create(&SPEC, &other).await.unwrap();
    assert_eq!(second.version(), 1);
    assert_eq!(second.source().unwrap().table_id, SOURCE_ID);
    assert_eq!(
        second.progress().await.unwrap(),
        Some(Progress {
            version: N,
            head: 101,
            low: day(20),
            first: 100,
        })
    );
    assert_eq!(
        log_listing(&root, SPEC.name).len(),
        2,
        "no commit was written by the second create"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_runs_that_create_a_table_at_once_both_get_the_one_table() {
    let (_dir, root) = temp_root();
    for round in 0..16 {
        // A table directory of its own per round: the same specification
        // under another root.
        let root = root.join(format!("round-{round}"));
        std::fs::create_dir(&root).unwrap();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for run in 0..2 {
            let (root, barrier) = (root.clone(), barrier.clone());
            tasks.push(tokio::spawn(async move {
                let source = SourceIdentity {
                    table_id: format!("source-of-run-{run}"),
                    ..SourceIdentity::of(&pinned(FIRST))
                };
                barrier.wait().await;
                output(&root).create(&SPEC, &source).await
            }));
        }
        let mut sources = Vec::new();
        for task in tasks {
            // Whichever way the race was lost, the loser has the winner's
            // table.
            let table = task
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("round {round}: {error}"));
            assert_eq!(table.version(), 0);
            sources.push(table.source().unwrap().table_id);
        }
        assert_eq!(sources[0], sources[1], "round {round}");
        assert_eq!(
            log_listing(&root, SPEC.name),
            ["00000000000000000000.json".to_owned()].into(),
            "round {round}: one commit 0"
        );
    }
}

#[tokio::test]
async fn a_create_that_finds_a_table_of_another_kind_is_refused() {
    let (_dir, root) = temp_root();
    let mut properties = properties_of(&SPEC);
    properties.insert("fireparq.descriptor".to_owned(), "d".repeat(64));
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &["date"],
        &properties,
    )
    .await;
    let refused = output(&root)
        .create(&SPEC, &SourceIdentity::of(&pinned(FIRST)))
        .await
        .err()
        .expect("a refusal");
    assert_eq!(refused.refusal(), Some(&Refusal::Descriptor));
    assert_eq!(log_listing(&root, SPEC.name).len(), 1);
}

#[tokio::test]
async fn a_table_of_fireparq_build_or_of_another_program_is_refused() {
    // A table with `fireparq.descriptor`, whatever else it says.
    let (_dir, root) = temp_root();
    let mut properties = properties_of(&SPEC);
    properties.insert("fireparq.descriptor".to_owned(), "d".repeat(64));
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &["date"],
        &properties,
    )
    .await;
    let refused = refusal(&root, &SPEC).await;
    assert_eq!(refused, Refusal::Descriptor);
    assert_eq!(refused.rule(), "descriptor");
    let message = TableError::refused(SPEC.name, refused).to_string();
    assert!(
        message.starts_with("the output's `erc20_transfers` table is refused: it has the")
            && message.contains("`fireparq build`")
            && message.contains("--output"),
        "{message}"
    );

    // A table without `fireparq.derive.table`.
    let (_dir, root) = temp_root();
    let mut properties = properties_of(&SPEC);
    properties.remove(TABLE_PROPERTY);
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &["date"],
        &properties,
    )
    .await;
    assert_eq!(refusal(&root, &SPEC).await, Refusal::NotDerived);
    // Also one with no property at all.
    let (_dir, root) = temp_root();
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &["date"],
        &BTreeMap::new(),
    )
    .await;
    assert_eq!(refusal(&root, &SPEC).await, Refusal::NotDerived);

    // A derived table under another table's name: a copied directory.
    let (_dir, root) = temp_root();
    let native = native_transfers::SPEC;
    foreign_table(
        &root,
        SPEC.name,
        native.delta_fields(),
        &["date"],
        &properties_of(&native),
    )
    .await;
    let refused = refusal(&root, &SPEC).await;
    assert_eq!(
        refused,
        Refusal::OtherTable {
            found: "native_transfers".to_owned()
        }
    );
    assert_eq!(refused.rule(), "other_table");
}

#[tokio::test]
async fn another_protocol_or_partitioning_is_refused() {
    // A column type that needs table features raises the protocol.
    let (_dir, root) = temp_root();
    let mut fields = SPEC.delta_fields();
    fields.insert(0, StructField::new("seen", DataType::TIMESTAMP_NTZ, true));
    foreign_table(&root, SPEC.name, fields, &["date"], &properties_of(&SPEC)).await;
    match refusal(&root, &SPEC).await {
        Refusal::Protocol {
            reader,
            writer,
            features,
        } => assert!(
            (reader, writer) != (1, 2) && features,
            "reader {reader}, writer {writer}, features {features}"
        ),
        other => panic!("{other:?}"),
    }

    // Not partitioned.
    let (_dir, root) = temp_root();
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &[],
        &properties_of(&SPEC),
    )
    .await;
    let refused = refusal(&root, &SPEC).await;
    assert_eq!(refused, Refusal::Partition { found: vec![] });
    assert_eq!(refused.rule(), "partition");

    // Partitioned by another column, and by two.
    for partitions in [vec!["block_num"], vec!["date", "block_num"]] {
        let (_dir, root) = temp_root();
        foreign_table(
            &root,
            SPEC.name,
            SPEC.delta_fields(),
            &partitions,
            &properties_of(&SPEC),
        )
        .await;
        assert_eq!(
            refusal(&root, &SPEC).await,
            Refusal::Partition {
                found: partitions.iter().map(|name| name.to_string()).collect()
            }
        );
    }
}

#[tokio::test]
async fn columns_of_another_shape_are_refused_and_both_shapes_are_shown() {
    type Change = Box<dyn Fn(&mut Vec<StructField>)>;
    fn named(fields: &[StructField], name: &str) -> usize {
        fields
            .iter()
            .position(|field| field.name() == name)
            .unwrap()
    }
    let changes: Vec<(&str, Change)> = vec![
        (
            "a column of another name",
            Box::new(|fields| {
                let at = named(fields, "amount");
                fields[at] = StructField::new("value", DataType::STRING, false);
            }),
        ),
        (
            "a column of another type",
            Box::new(|fields| {
                let at = named(fields, "amount");
                fields[at] = StructField::new("amount", DataType::LONG, false);
            }),
        ),
        (
            "a column that may be NULL",
            Box::new(|fields| {
                let at = named(fields, "amount");
                fields[at] = StructField::new("amount", DataType::STRING, true);
            }),
        ),
        (
            "two columns in another order",
            Box::new(|fields| {
                let (from, to) = (named(fields, "from"), named(fields, "to"));
                fields.swap(from, to);
            }),
        ),
        (
            "a column more",
            Box::new(|fields| {
                // A canonical column of the lake the tables do not carry.
                let at = fields.len() - 1;
                fields.insert(at, StructField::new("parent_id", DataType::STRING, true));
            }),
        ),
        (
            "a column less",
            Box::new(|fields| {
                let at = named(fields, "tx_to");
                fields.remove(at);
            }),
        ),
    ];
    for (what, change) in changes {
        let (_dir, root) = temp_root();
        let mut fields = SPEC.delta_fields();
        change(&mut fields);
        let found = shape_of(&fields[..fields.len() - 1]);
        foreign_table(&root, SPEC.name, fields, &["date"], &properties_of(&SPEC)).await;
        let refused = refusal(&root, &SPEC).await;
        assert_eq!(
            refused,
            Refusal::Shape {
                expected: SPEC.shape(),
                found: found.clone(),
            },
            "{what}"
        );
        assert_eq!(refused.rule(), "shape");
        // Both shapes, column by column.
        let message = refused.to_string();
        assert!(
            message.contains(&format!("The table has: {}.", shapes(&found)))
                && message.contains(&format!("This release derives: {}.", shapes(&SPEC.shape()))),
            "{what}: {message}"
        );
    }
    assert_eq!(
        shapes(&SPEC.shape()[..3]),
        "block_num long NOT NULL, block_id string NOT NULL, timestamp timestamp NOT NULL"
    );
}

#[tokio::test]
async fn the_partition_column_must_be_the_last_one_and_a_date() {
    // `date` first.
    let (_dir, root) = temp_root();
    let mut fields = SPEC.delta_fields();
    let date = fields.pop().unwrap();
    fields.insert(0, date);
    foreign_table(&root, SPEC.name, fields, &["date"], &properties_of(&SPEC)).await;
    let refused = refusal(&root, &SPEC).await;
    assert_eq!(
        refused,
        Refusal::PartitionColumn {
            found: shape_of(&SPEC.delta_fields()[SPEC.columns.len() - 1..SPEC.columns.len()]).pop()
        }
    );
    assert!(
        refused
            .to_string()
            .contains("must be the partition column `date date NOT NULL`; it is `tx_to string"),
        "{refused}"
    );

    // `date` as text.
    let (_dir, root) = temp_root();
    let mut fields = SPEC.delta_fields();
    fields.pop();
    fields.push(StructField::new("date", DataType::STRING, false));
    foreign_table(&root, SPEC.name, fields, &["date"], &properties_of(&SPEC)).await;
    assert!(matches!(
        refusal(&root, &SPEC).await,
        Refusal::PartitionColumn { found: Some(found) } if found.ty == "string"
    ));
}

#[tokio::test]
async fn field_metadata_and_other_properties_are_not_part_of_what_a_table_is() {
    let (_dir, root) = temp_root();
    let fields: Vec<StructField> = SPEC
        .delta_fields()
        .into_iter()
        .map(|field| {
            field.with_metadata([(
                "comment".to_owned(),
                MetadataValue::String("a description".to_owned()),
            )])
        })
        .collect();
    let mut properties = properties_of(&SPEC);
    properties.insert("delta.checkpointInterval".to_owned(), "10".to_owned());
    properties.insert("owner".to_owned(), "someone".to_owned());
    foreign_table(&root, SPEC.name, fields, &["date"], &properties).await;
    assert!(output(&root).open(&SPEC).await.unwrap().is_some());
}

#[tokio::test]
async fn the_progress_is_four_records_of_one_snapshot_or_none() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    assert_eq!(table.progress().await, Ok(None));

    // A commit of derive: all four.
    let progress = Progress {
        version: N,
        head: 150,
        low: day(20),
        first: 120,
    };
    assert_eq!(
        progress.transactions(),
        [
            Transaction::new("fireparq-derive:version", N),
            Transaction::new("fireparq-derive:head", 150),
            // 2026-09-20 is day 20,716 since 1970-01-01.
            Transaction::new("fireparq-derive:low", 20_716),
            Transaction::new("fireparq-derive:first", 120),
        ]
    );
    foreign_commit(&mut table, vec![], progress.transactions()).await;
    assert_eq!(table.progress().await, Ok(Some(progress)));
    assert_eq!(
        progress.to_string(),
        "version 1, head 150, low 2026-09-20, first 120"
    );

    // An older handle still reads what its own snapshot holds.
    let mut ahead = open(&root, &SPEC).await;
    let later = Progress {
        head: 180,
        ..progress
    };
    foreign_commit(&mut ahead, vec![], later.transactions()).await;
    assert_eq!(table.progress().await, Ok(Some(progress)));
    table.refresh().await.unwrap();
    assert_eq!(table.version(), 2);
    assert_eq!(table.progress().await, Ok(Some(later)));
}

#[tokio::test]
async fn a_table_with_some_of_the_records_or_a_low_that_is_no_date_is_refused() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    foreign_commit(&mut table, vec![], vec![Transaction::new(HEAD_APP, 150)]).await;
    let refused = table.progress().await.unwrap_err();
    assert_eq!(
        refused.refusal(),
        Some(&Refusal::Progress {
            version: None,
            head: Some(150),
            low: None,
            first: None,
        })
    );
    assert_eq!(refused.refusal().unwrap().rule(), "progress");
    assert!(
        refused
            .to_string()
            .contains("`fireparq-derive:head` is Some(150)"),
        "{refused}"
    );

    // The three records of a commit without the first block: one of a
    // build of derive before it was recorded, refused like any other.
    foreign_commit(
        &mut table,
        vec![],
        vec![
            Transaction::new(VERSION_APP, 1),
            Transaction::new(HEAD_APP, 150),
            Transaction::new(LOW_APP, 20_716),
        ],
    )
    .await;
    let refused = table.progress().await.unwrap_err();
    assert_eq!(
        refused.refusal(),
        Some(&Refusal::Progress {
            version: Some(1),
            head: Some(150),
            low: Some(20_716),
            first: None,
        })
    );
    assert!(
        refused
            .to_string()
            .contains("`fireparq-derive:first` is None, and every commit records all four"),
        "{refused}"
    );

    // All four, the low one beyond the calendar.
    foreign_commit(
        &mut table,
        vec![],
        vec![
            Transaction::new(VERSION_APP, 1),
            Transaction::new(HEAD_APP, 150),
            Transaction::new(LOW_APP, i64::from(i32::MAX) + 1),
            Transaction::new(FIRST_APP, 100),
        ],
    )
    .await;
    assert!(matches!(
        table.progress().await.unwrap_err().refusal(),
        Some(Refusal::Progress {
            version: Some(1),
            head: Some(150),
            low: Some(_),
            first: Some(100),
        })
    ));
}

#[tokio::test]
async fn the_source_of_a_run_is_compared_with_the_one_the_table_records() {
    let (_dir, root) = temp_root();
    let table = create(&root, &SPEC).await;
    let same = pinned(500);
    assert_eq!(table.source_mismatch(&same), Ok(None));

    let rebuilt = Pinned {
        table_id: "a-rebuilt-lake".to_owned(),
        ..same.clone()
    };
    let mismatch = table.source_mismatch(&rebuilt).unwrap().unwrap();
    assert_eq!(
        mismatch,
        SourceMismatch::TableId {
            recorded: SOURCE_ID.to_owned(),
            found: "a-rebuilt-lake".to_owned()
        }
    );
    assert!(mismatch.adoptable());
    assert!(
        mismatch.to_string().contains("--adopt-source"),
        "{mismatch}"
    );

    // Another chain or family is never adopted, whatever the id.
    let other_chain = Pinned {
        chain: "base".to_owned(),
        ..rebuilt.clone()
    };
    let mismatch = table.source_mismatch(&other_chain).unwrap().unwrap();
    assert_eq!(
        mismatch,
        SourceMismatch::Chain {
            recorded: "eth-mainnet".to_owned(),
            found: "base".to_owned()
        }
    );
    assert!(!mismatch.adoptable());
    let other_family = Pinned {
        block_type: "solana".to_owned(),
        ..rebuilt
    };
    let mismatch = table.source_mismatch(&other_family).unwrap().unwrap();
    assert_eq!(
        mismatch,
        SourceMismatch::BlockType {
            recorded: "evm".to_owned(),
            found: "solana".to_owned()
        }
    );
    assert!(!mismatch.adoptable());
}

#[tokio::test]
async fn a_table_without_a_source_property_is_refused_when_its_source_is_asked_for() {
    let (_dir, root) = temp_root();
    let mut properties = properties_of(&SPEC);
    properties.remove(SOURCE_TABLE_ID_PROPERTY);
    foreign_table(
        &root,
        SPEC.name,
        SPEC.delta_fields(),
        &["date"],
        &properties,
    )
    .await;
    let table = open(&root, &SPEC).await;
    assert_eq!(
        table.source().unwrap_err().refusal(),
        Some(&Refusal::Property {
            missing: "fireparq.derive.sourceTableId"
        })
    );
}

#[tokio::test]
async fn the_files_of_a_snapshot_are_listed_by_date_in_block_order_with_their_tags() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    // Two dates; the files of the first committed out of block order.
    let late = write(
        &table,
        day(20),
        FileKind::Append,
        &rows(&SPEC, 150..=159, 2, "a"),
    )
    .await;
    let early = write(
        &table,
        day(20),
        FileKind::Append,
        &rows(&SPEC, 100..=149, 1, "a"),
    )
    .await;
    let whole = write(
        &table,
        day(21),
        FileKind::Whole,
        &rows(&SPEC, 200..=299, 1, "a"),
    )
    .await;
    let mut actions: Vec<Action> = Vec::new();
    for written in [&late, &early, &whole] {
        actions.extend(written.files.iter().cloned().map(Action::Add));
    }
    // And a file of another writer in a third date: no tag, no statistics.
    let mut untagged = whole.files[0].clone();
    untagged.path = "date=2026-09-22/part-00000-foreign-c000.zstd.parquet".to_owned();
    untagged.partition_values = [("date".to_owned(), Some("2026-09-22".to_owned()))].into();
    untagged.tags = None;
    untagged.stats = None;
    actions.push(Action::Add(untagged.clone()));
    foreign_commit(&mut table, actions, vec![]).await;

    let files = table.files().unwrap();
    assert_eq!(files.len(), 4);
    assert_eq!(
        files.dates().collect::<Vec<_>>(),
        [day(20), day(21), day(22)]
    );
    let first = &files.of(day(20))[0];
    assert_eq!(
        first,
        &TableFile {
            path: early.files[0].path.clone(),
            date: day(20),
            size: u64::try_from(early.files[0].size).unwrap(),
            records: Some(50),
            first_block: Some(100),
            last_block: Some(149),
            kind: Some(FileKind::Append),
            decoder_version: Some(N),
        }
    );
    assert_eq!(first.blocks(), Some((100, 149)));
    assert_eq!(files.of(day(20))[1].path, late.files[0].path);
    assert_eq!(files.of(day(20))[1].blocks(), Some((150, 159)));
    assert_eq!(files.rows(day(20)), Some(70));
    assert!(files.has_append(day(20)));
    assert_eq!(table.date_files(day(20)).unwrap(), files.of(day(20)));

    assert_eq!(files.of(day(21)).len(), 1);
    assert_eq!(files.of(day(21))[0].kind, Some(FileKind::Whole));
    assert!(!files.has_append(day(21)));
    assert_eq!(files.rows(day(21)), Some(100));

    // The foreign file: listed, without what its log entry lacks.
    let foreign = &files.of(day(22))[0];
    assert_eq!(
        (foreign.kind, foreign.decoder_version, foreign.records),
        (None, None, None)
    );
    assert_eq!(foreign.blocks(), None);
    assert_eq!(files.rows(day(22)), None);
    assert!(!files.has_append(day(22)));

    // A date without a file.
    assert!(files.of(day(23)).is_empty());
    assert_eq!(files.rows(day(23)), Some(0));
    assert!(table.date_files(day(23)).unwrap().is_empty());

    // The removes of a date are of its files, in the same order.
    let removes = table.date_removes(day(20)).unwrap();
    assert_eq!(
        removes
            .iter()
            .map(|(file, remove)| (file.path.as_str(), remove.path.as_str()))
            .collect::<Vec<_>>(),
        [
            (early.files[0].path.as_str(), early.files[0].path.as_str()),
            (late.files[0].path.as_str(), late.files[0].path.as_str()),
        ]
    );
    assert!(removes.iter().all(|(_, remove)| remove.data_change
        && remove.deletion_timestamp.is_some()
        && remove.partition_values
            == Some([("date".to_owned(), Some("2026-09-20".to_owned()))].into())));
    assert_eq!(table.active_paths().unwrap().len(), 4);

    // The tags are read back from a fresh load as well.
    let fresh = open(&root, &SPEC).await;
    assert_eq!(fresh.files().unwrap(), files);
}

#[tokio::test]
async fn a_file_whose_partition_value_is_no_date_is_refused() {
    let (_dir, root) = temp_root();
    let mut table = create(&root, &SPEC).await;
    let mut written = write(
        &table,
        day(20),
        FileKind::Append,
        &rows(&SPEC, 100..=100, 1, "a"),
    )
    .await;
    written.files[0].partition_values = [("date".to_owned(), Some("2026-9-05".to_owned()))].into();
    let path = written.files[0].path.clone();
    foreign_commit(
        &mut table,
        vec![Action::Add(written.files.remove(0))],
        vec![],
    )
    .await;
    let refused = table.files().unwrap_err();
    assert_eq!(refused.refusal(), Some(&Refusal::File { path }));
    assert_eq!(refused.refusal().unwrap().rule(), "file");
}

#[test]
fn a_kind_is_its_tag_value() {
    assert_eq!(FileKind::Whole.label(), "whole");
    assert_eq!(FileKind::Append.to_string(), "append");
    assert_eq!(FileKind::parse("whole"), Some(FileKind::Whole));
    assert_eq!(FileKind::parse("append"), Some(FileKind::Append));
    assert_eq!(FileKind::parse("Whole"), None);
    assert_eq!(FileKind::parse(""), None);
}

#[test]
fn the_data_files_of_a_root_in_a_bucket_go_through_the_data_client_below_the_table() {
    let logs = DeltaStore::s3("lake-core", "eth/v1", std::sync::Arc::new(InMemory::new())).unwrap();
    let data: ObjectStoreRef = std::sync::Arc::new(InMemory::new());
    let own: ObjectStoreRef = std::sync::Arc::new(InMemory::new());
    let in_bucket = Output::new(logs.clone(), Some((data, "eth/v1".to_owned())));
    assert_eq!(
        in_bucket
            .data_store("erc20_transfers", own.clone())
            .to_string(),
        "PrefixObjectStore(eth/v1/erc20_transfers)"
    );
    // On disk, and wherever no data client is given: the table's own store.
    let on_disk = Output::new(logs, None);
    assert_eq!(
        on_disk.data_store("erc20_transfers", own).to_string(),
        "InMemory"
    );
}
