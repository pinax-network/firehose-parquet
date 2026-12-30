//! A v1 daily lite VACUUM can use the maintenance binary without giving it
//! v1 compaction or repair. The Raw fixtures retain their old position columns.
//! The Core daily tables are unpartitioned and only their writer may rewrite them.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, Add, DataType, StructField};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_core::DeltaTable;
use fireparq_maintenance::Lake;
use serde_json::{json, Value};

async fn commit(table: &mut DeltaTable, actions: Vec<Action>) {
    let operation = DeltaOperation::Write {
        mode: SaveMode::Append,
        partition_by: None,
        predicate: None,
    };
    CommitBuilder::default()
        .with_actions(actions)
        .build(
            Some(table.snapshot().unwrap()),
            table.log_store(),
            operation,
        )
        .await
        .unwrap();
    table.load().await.unwrap();
}

#[tokio::test]
async fn v1_lite_vacuum_only_deletes_expired_tombstones() {
    for name in [
        "gas_changes",
        "system_gas_changes",
        "logs",
        "erc20_balances_daily",
        "native_balances_daily",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::local(dir.path()).unwrap();
        let core = name.ends_with("_daily");
        let hours = if core { 144_i64 } else { 24 };
        let mut create = DeltaTable::new(lake.log_store(name).unwrap())
            .create()
            .with_raise_if_key_not_exists(false);
        let mut fields = vec![StructField::new("block_num", DataType::LONG, false)];
        let mut partitions = HashMap::new();
        let prefix = if core { "" } else { "date=2026-09-20/" };
        let path = dir.path().join(name).join(prefix);
        if core {
            fields.push(StructField::new("address", DataType::STRING, false));
            if name == "erc20_balances_daily" {
                fields.push(StructField::new(
                    "contract_address",
                    DataType::STRING,
                    false,
                ));
            }
            fields.push(StructField::new("valid_from", DataType::DATE, false));
            fields.push(StructField::new("valid_to", DataType::DATE, false));
            create = create.with_configuration([("fireparq.maintenance.optimize", Some("false"))]);
        } else {
            fields.push(StructField::new("date", DataType::DATE, false));
            if name != "system_gas_changes" {
                fields.push(StructField::new("tx_index", DataType::LONG, false));
            }
            if name == "logs" {
                fields.push(StructField::new("block_index", DataType::LONG, false));
            } else {
                fields.push(StructField::new(
                    "call_index",
                    DataType::LONG,
                    name == "system_gas_changes",
                ));
                fields.push(StructField::new("ordinal", DataType::LONG, false));
            }
            create = create
                .with_partition_columns(["date"])
                .with_configuration([("fireparq.blockType", Some("evm"))]);
            partitions.insert("date".to_string(), Some("2026-09-20".to_string()));
        }
        let mut table = create.with_columns(fields).await.unwrap();
        fs::create_dir_all(&path).unwrap();
        // Opaque bytes make an accidental read for compaction fail the job.
        let mut adds = Vec::new();
        for kind in ["active", "expired", "recent", "untracked"] {
            let file = format!("part-{kind}.parquet");
            fs::write(path.join(&file), b"rows").unwrap();
            if kind != "untracked" {
                adds.push(Action::Add(Add {
                    path: format!("{prefix}{file}"),
                    size: 4,
                    data_change: true,
                    partition_values: partitions.clone(),
                    ..Default::default()
                }));
            }
        }
        commit(&mut table, adds).await;
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let removes = table
            .snapshot()
            .unwrap()
            .log_data()
            .iter()
            .filter_map(|file| {
                let mut remove = file.remove_action(true);
                let age = if remove.path.ends_with("part-expired.parquet") {
                    hours + 1
                } else if remove.path.ends_with("part-recent.parquet") {
                    hours - 1
                } else {
                    return None;
                };
                remove.deletion_timestamp = Some(now - age * 3_600_000);
                Some(Action::Remove(remove))
            })
            .collect();
        commit(&mut table, removes).await;

        let env = BTreeMap::from([
            ("LAKE_ROOT", dir.path().display().to_string()),
            ("LAKE_TABLES", name.to_string()),
            ("OPTIMIZE", "0".to_string()),
            ("VACUUM_RETENTION_HOURS", hours.to_string()),
        ]);
        let lookup = |key: &str| env.get(key).cloned();
        let mut out = Vec::new();
        let status = fireparq_maintenance::run(&lookup, &mut out).await;
        let output = String::from_utf8(out).unwrap();
        assert_eq!(status, 0, "{name}: {output}");
        let report = output
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|event| event["event"] == "table")
            .unwrap();
        assert_eq!(report["table"], name);
        assert_eq!(report["vacuum"]["mode"], "lite");
        assert_eq!(report["vacuum"]["retention_hours"], hours);
        assert_eq!(report["vacuum"]["files_deleted"], 1);
        assert_eq!(report["open_date"], Value::Null);
        assert_eq!(report["dates_to_compact"], json!([]));
        assert_eq!(report["compacted"], json!([]));
        assert!(report["checkpoint_version"].is_number());
        assert!(!path.join("part-expired.parquet").exists());
        for kind in ["active", "recent", "untracked"] {
            assert_eq!(
                fs::read(path.join(format!("part-{kind}.parquet"))).unwrap(),
                b"rows"
            );
        }
        let after = lake.open(name).await.unwrap();
        let snapshot = after.snapshot().unwrap();
        let files: Vec<_> = snapshot
            .log_data()
            .iter()
            .map(|f| f.path().into_owned())
            .collect();
        assert_eq!(files, [format!("{prefix}part-active.parquet")]);
    }
}
