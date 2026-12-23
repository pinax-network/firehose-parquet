use std::collections::BTreeSet;
use std::sync::Arc;

use deltalake_core::arrow::array::{Decimal128Array, RecordBatch};
use deltalake_core::arrow::datatypes::DataType as ArrowType;
use deltalake_core::kernel::{ArrayType, DataType};
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::arrow::ArrowWriter;

use super::tables;
use crate::tables::Tier::{Core, Protocols};

#[test]
fn snapshot_records_the_locked_svm_revision() {
    // Raw table versions can stay identical across a decoder upgrade. The
    // snapshot must identify the code that actually admitted the pools.
    let revisions: BTreeSet<_> = include_str!("../../../Cargo.lock")
        .lines()
        .filter(|line| {
            line.starts_with("source = \"git+https://github.com/pinax-network/substreams-svm?")
        })
        .map(|line| line.rsplit_once('#').unwrap().1.trim_end_matches('"'))
        .collect();
    assert_eq!(revisions, BTreeSet::from([super::snapshot::SVM]));
}

#[test]
fn stable_solana_dependency_policy() {
    // https://rustsec.org/advisories/RUSTSEC-2026-0620.html
    // The exception in deny.toml applies only to this library and stable Rust.
    let lock = include_str!("../../../Cargo.lock");
    let versions: Vec<_> = lock
        .split("[[package]]")
        .filter_map(|entry| {
            entry
                .trim_start()
                .strip_prefix("name = \"curve25519-dalek\"\n")?
                .lines()
                .next()
        })
        .collect();
    assert_eq!(
        versions,
        ["version = \"4.1.3\""],
        "review the Solana advisory in deny.toml"
    );
    let channel = include_str!("../../../rust-toolchain.toml")
        .lines()
        .find_map(|line| line.strip_prefix("channel = "))
        .unwrap()
        .trim_matches('"');
    assert!(channel.split('.').all(|s| s.parse::<u32>().is_ok()));
    assert!(include_str!("../../../Dockerfile").contains(&format!("FROM rust:{channel}-")));
}

#[test]
fn solana_tiers_are_separate_from_the_evm_registry() {
    let actual: Vec<_> = tables().map(|t| (t.name, t.tier)).collect();
    assert_eq!(
        actual,
        [
            ("native_transfers", Core),
            ("spl_transfers", Core),
            ("native_balances", Core),
            ("spl_balances", Core),
            ("swap_candidates", Protocols),
            ("pool_creations", Protocols),
            ("pool_assets", Protocols),
            ("pools", Protocols),
            ("swaps", Protocols),
        ]
    );
    assert!(crate::tables::find("spl_transfers").is_none());
    assert!(crate::tables::find("swap_candidates").is_none());
    let evm = crate::tables::find("native_transfers")
        .unwrap()
        .file_schema();
    assert!(evm.field_with_name("tx_hash").is_ok());
    assert!(evm.field_with_name("signature").is_err());
}

#[test]
fn delta_and_parquet_agree_on_non_partition_fields_and_required_keys() {
    for table in tables() {
        let file = table.file_schema();
        let mut fields = table.delta_fields();
        let date = fields.pop().unwrap();
        assert_eq!(date.name(), "date");
        assert_eq!(date.data_type(), &DataType::DATE);
        assert!(!date.is_nullable());
        assert!(file.field_with_name("date").is_err());
        assert_eq!(file.fields().len(), table.columns.len());
        assert_eq!(fields.len(), table.columns.len());
        let mut names = BTreeSet::new();
        for ((delta, arrow), column) in fields.iter().zip(file.fields()).zip(&table.columns) {
            assert!(names.insert(column.name), "{}.{}", table.name, column.name);
            assert_eq!(delta.name(), column.name);
            assert_eq!(arrow.name(), column.name);
            assert_eq!(delta.data_type(), &column.ty.delta());
            assert_eq!(arrow.data_type(), &column.ty.arrow());
            assert_eq!(delta.is_nullable(), column.nullable);
            assert_eq!(arrow.is_nullable(), column.nullable);
        }
        assert!(!table.key.is_empty());
        for key in table.key {
            assert!(
                !file.field_with_name(key).unwrap().is_nullable(),
                "{}.{key}",
                table.name
            );
        }
    }
}

#[test]
fn pool_assets_are_ordered_non_null_strings_in_both_schemas() {
    for table in tables().filter(|t| matches!(t.name, "pool_creations" | "pools")) {
        let fields = table.delta_fields();
        let assets = fields.iter().find(|f| f.name() == "assets").unwrap();
        assert!(!assets.is_nullable());
        assert_eq!(
            assets.data_type(),
            &DataType::Array(Box::new(ArrayType::new(DataType::STRING, false)))
        );
        let schema = table.file_schema();
        let ArrowType::List(item) = schema.field_with_name("assets").unwrap().data_type() else {
            panic!("{} must keep every ordered mint", table.name);
        };
        assert_eq!(item.data_type(), &ArrowType::Utf8);
        assert!(!item.is_nullable());
    }
}

#[test]
fn accepted_swaps_keep_candidate_keys_and_require_verified_positions() {
    let candidates = tables().find(|t| t.name == "swap_candidates").unwrap();
    let swaps = tables().find(|t| t.name == "swaps").unwrap();
    assert_eq!(swaps.key, candidates.key);
    assert!(!swaps.key.contains(&"protocol"));
    assert!(!swaps.key.contains(&"execution_ordinal"));
    let raw = candidates.file_schema();
    let accepted = swaps.file_schema();
    for name in [
        "invocation_instruction_index",
        "context_instruction_index",
        "execution_ordinal",
    ] {
        assert!(raw.field_with_name(name).unwrap().is_nullable());
        assert!(!accepted.field_with_name(name).unwrap().is_nullable());
    }
    for name in ["input_amount", "output_amount"] {
        let amount = accepted.field_with_name(name).unwrap();
        assert_eq!(amount, raw.field_with_name(name).unwrap());
        assert_eq!(amount.data_type(), &ArrowType::Decimal128(20, 0));
        assert!(!amount.is_nullable());
    }
}

#[test]
fn parquet_preserves_unknown_zero_and_maximum_unsigned_balances() {
    let values = Decimal128Array::from(vec![None, Some(0), Some(i128::from(u64::MAX))])
        .with_precision_and_scale(20, 0)
        .unwrap();
    for table in tables().filter(|t| matches!(t.name, "native_balances" | "spl_balances")) {
        let schema = table.file_schema();
        let post = schema.index_of("post_amount").unwrap();
        let projected = Arc::new(schema.project(&[post]).unwrap());
        let batch = RecordBatch::try_new(projected, vec![Arc::new(values.clone())]).unwrap();
        let mut file = tempfile::tempfile().unwrap();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(reader.next().is_none());
    }
}
