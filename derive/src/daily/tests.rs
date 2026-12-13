//! Exercise disk Delta commits through the real run path. Inspect only
//! active data files through a fresh reader, including after replacements.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use deltalake_core::arrow::array::{
    ArrayRef, Date32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::kernel::Action;
use firehose_parquet::job::log::MemoryLog;

use super::*;
use crate::source::date32;
use crate::table::{Progress, Table};
use crate::testing::derived::{day, file_batch, foreign_commit, output, temp_root, write};
use crate::testing::{Chain, Lake};
use crate::{run_with, Settings};

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    chain: Chain,
    config: Settings,
    pin: Pinned,
}

impl Fixture {
    async fn new() -> Self {
        let (tmp, root) = temp_root();
        let lake = Lake::new(&root.join("lake"));
        let chain = Chain::new(day(20), 100, 10);
        lake.flush(&chain, 100..=170).await;
        let pin = Source::new(lake.store(), &[&balances::NATIVE])
            .refresh()
            .await
            .unwrap();
        let config = Settings {
            source: Some(lake.root().display().to_string()),
            output: Some(root.join("core").display().to_string()),
            daily: true,
            file_rows: 2,
            ..Settings::new()
        };
        Self {
            _tmp: tmp,
            root,
            chain,
            config,
            pin,
        }
    }

    fn core(&self) -> PathBuf {
        self.root.join("core")
    }

    async fn input(&self, spec: &TableSpec) -> Table {
        output(&self.core())
            .create(spec, &SourceIdentity::of(&self.pin))
            .await
            .unwrap()
    }

    async fn observe(&self, table: &mut Table, head: i64, observations: &[(i64, u8, u8, &str)]) {
        let spec = table.spec();
        let mut actions = Vec::new();
        for date in self.pin.dates.iter().map(|d| d.date) {
            let rows: Vec<_> = observations
                .iter()
                .filter(|r| self.chain.date_of(r.0) == date)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let address = |byte: u8| format!("0x{}", hex::encode([byte; 20]));
            let mut cols: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "block"))),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(
                        rows.iter().map(|r| self.chain.time_of(r.0)),
                    )
                    .with_timezone("UTC"),
                ),
            ];
            if name(spec) == ERC20 {
                cols.push(Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| address(r.2)),
                )));
            }
            cols.push(Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| address(r.1)),
            )));
            cols.push(Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.3),
            )));
            let batch = RecordBatch::try_new(spec.file_schema(), cols).unwrap();
            let written = write(table, date, FileKind::Whole, &batch).await;
            actions.extend(written.files.into_iter().map(Action::Add));
        }
        let progress = Progress {
            version: spec.decoder_version,
            low: day(20),
            first: 100,
            head,
        };
        foreign_commit(table, actions, progress.transactions()).await;
    }

    async fn run(&self, expected: i32) -> String {
        let log = MemoryLog::new();
        let status = run_with(
            self.config.clone(),
            Runtime::system(&|_| None),
            log.writer(),
        )
        .await;
        assert_eq!(status, expected, "{}", log.text());
        log.text()
    }

    async fn check(
        &self,
        table: &str,
        start: u32,
        end: u32,
    ) -> Vec<(u8, u8, String, i32, i32, i64)> {
        let mut delta = deltalake_core::DeltaTable::new(output_store(&self.core(), table));
        delta.load().await.unwrap();
        let snap = delta.snapshot().unwrap();
        assert!(snap.metadata().partition_columns().is_empty());
        for (k, d) in [("from", start), ("through", end)] {
            assert_eq!(
                snap.transaction_version(
                    delta.log_store().as_ref(),
                    &format!("fireparq-daily:{k}")
                )
                .await
                .unwrap(),
                Some(i64::from(date32(day(d))))
            );
        }
        let mut result = vec![];
        for file in snap.log_data().iter() {
            assert!(file.path().starts_with("part-"));
            let path = self.core().join(table).join(file.path().as_ref());
            let batch = file_batch(&path);
            assert_eq!(
                batch.schema().as_ref(),
                rows::schema(table == ERC20).as_ref()
            );
            let text = |n: &str, i| {
                batch
                    .column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(i)
            };
            let addr = |n: &str, i| rows::parse_address(text(n, i)).unwrap()[0];
            let date = |n: &str, i| {
                batch
                    .column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .unwrap()
                    .value(i)
            };
            let mut prev = None;
            for i in 0..batch.num_rows() {
                let key = (
                    addr("address", i),
                    if table == ERC20 {
                        addr("contract_address", i)
                    } else {
                        0
                    },
                    -date("valid_from", i),
                );
                assert!(prev.is_none_or(|p| p < key));
                prev = Some(key);
                let block = batch
                    .column_by_name("block_num")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(i);
                result.push((
                    key.0,
                    key.1,
                    text("amount", i).to_owned(),
                    -key.2,
                    date("valid_to", i),
                    block,
                ));
            }
        }
        result.sort_by_key(|r| (r.0, r.1, r.3));
        result
    }
}

fn output_store(root: &Path, name: &str) -> deltalake_core::logstore::LogStoreRef {
    firehose_parquet::delta::store::DeltaStore::local(root)
        .unwrap()
        .log_store(name)
        .unwrap()
}

#[tokio::test]
async fn independent_sources_backfill_rollover_and_exact_keys() {
    let mut f = Fixture::new().await;
    let mut token = f.input(&balances::ERC20).await;
    let mut native = f.input(&balances::NATIVE).await;
    let max = "115792089237316195423570985008687907853269984665640564039457584007913129639935";
    f.observe(
        &mut token,
        150,
        &[
            (100, 1, 1, "99"),
            (100, 1, 2, max),
            (101, 1, 1, "10"),
            (102, 3, 1, "5"),
            (110, 1, 1, "10"),
            (120, 1, 1, "0"),
            (125, 2, 1, "6"),
            (140, 1, 1, "2"),
            (150, 1, 1, "9"),
        ],
    )
    .await;
    f.observe(
        &mut native,
        130,
        &[(101, 1, 0, "0"), (125, 1, 0, "7"), (130, 1, 0, "8")],
    )
    .await;
    f.config.max_dates = Some(1);
    f.run(0).await;
    let d = |i| date32(day(i));
    let ongoing = rows::ONGOING;
    assert_eq!(
        crate::source::from_date32(ongoing).unwrap().to_string(),
        "9999-12-31"
    );
    assert_eq!(
        f.check(ERC20, 24, 24).await,
        [(1, 1, "2".into(), d(24), ongoing, 140)]
    );
    assert_eq!(
        f.check(NATIVE, 22, 22).await,
        [(1, 0, "7".into(), d(22), ongoing, 125)]
    );
    f.config.max_dates = None;
    f.run(0).await;
    let before = f.check(ERC20, 20, 24).await;
    assert_eq!(
        before,
        [
            (1, 1, "10".into(), d(20), d(22), 101),
            (1, 1, "0".into(), d(22), d(24), 120),
            (1, 1, "2".into(), d(24), ongoing, 140),
            (1, 2, max.into(), d(20), ongoing, 100),
            (2, 1, "6".into(), d(22), ongoing, 125),
            (3, 1, "5".into(), d(20), ongoing, 102),
        ]
    );
    assert_eq!(
        f.check(NATIVE, 20, 22).await,
        [
            (1, 0, "0".into(), d(20), d(22), 101),
            (1, 0, "7".into(), d(22), ongoing, 125),
        ]
    );
    // No work on replay, even beside an object never added to the log.
    std::fs::write(f.core().join(ERC20).join("part-stray.parquet"), "stray").unwrap();
    assert!(!f.run(0).await.contains("\"event\":\"date\""));
    assert_eq!(f.check(ERC20, 20, 24).await, before);
    // Force the next run to read the tags, statistics and transactions
    // through a checkpoint, then change a row in the ongoing range.
    let mut snapshot = deltalake_core::DeltaTable::new(output_store(&f.core(), ERC20));
    snapshot.load().await.unwrap();
    deltalake_core::checkpoints::create_checkpoint(&snapshot, None)
        .await
        .unwrap();
    f.observe(&mut token, 170, &[(160, 1, 1, "9")]).await;
    f.run(0).await;
    let after = f.check(ERC20, 20, 26).await;
    assert_eq!(after.len(), 7);
    assert_eq!(after[2], (1, 1, "2".into(), d(24), d(25), 140));
    assert_eq!(after[3], (1, 1, "9".into(), d(25), ongoing, 150));
    // A replaced input cannot silently invalidate a published snapshot.
    f.observe(&mut token, 170, &[(123, 1, 1, "99")]).await;
    assert!(f.run(1).await.contains("covered Core files changed"));
    assert_eq!(f.check(ERC20, 20, 26).await, after);
}

#[tokio::test]
async fn open_only_then_empty_closes_and_invalid_input() {
    let mut f = Fixture::new().await;
    let mut native = f.input(&balances::NATIVE).await;
    f.config.tables = Some(vec![NATIVE.into()]);
    f.observe(&mut native, 109, &[]).await;
    assert!(!f.run(0).await.contains("\"event\":\"date\""));
    f.observe(&mut native, 130, &[]).await;
    f.run(0).await;
    assert!(f.check(NATIVE, 20, 22).await.is_empty());
    f.observe(&mut native, 140, &[(131, 2, 0, "-1")]).await;
    assert!(f.run(1).await.contains("invalid uint256"));
    assert!(f.check(NATIVE, 20, 22).await.is_empty());
    f.config.tables = Some(vec!["native_balances".into()]);
    f.run(2).await;
    f.config.tables = Some(vec![ERC20.into()]);
    assert!(f.run(1).await.contains("missing Core input"));
}

#[tokio::test]
async fn duplicate_input_is_refused_without_blocking_the_other_table() {
    let f = Fixture::new().await;
    let mut token = f.input(&balances::ERC20).await;
    let mut native = f.input(&balances::NATIVE).await;
    f.observe(&mut token, 110, &[(100, 1, 1, "0"), (100, 1, 1, "2")])
        .await;
    f.observe(&mut native, 110, &[(101, 1, 0, "3")]).await;
    assert!(f.run(1).await.contains("duplicate or out-of-order"));
    assert_eq!(f.check(NATIVE, 20, 20).await.len(), 1);
    let mut delta = deltalake_core::DeltaTable::new(output_store(&f.core(), ERC20));
    delta.load().await.unwrap();
    assert_eq!(delta.snapshot().unwrap().log_data().num_files(), 0);
}

#[tokio::test]
async fn adding_one_high_address_balances_the_split_instead_of_shedding_one_row() {
    let mut f = Fixture::new().await;
    f.config.file_rows = 16;
    let mut native = f.input(&balances::NATIVE).await;
    let mut rows = vec![(101, 17, 0, "1")];
    rows.extend((1..=16).map(|address| (110, address, 0, "2")));
    f.observe(&mut native, 120, &rows).await;
    f.run(0).await;
    assert_eq!(f.check(NATIVE, 20, 21).await.len(), 17);
    let mut delta = deltalake_core::DeltaTable::new(output_store(&f.core(), NATIVE));
    delta.load().await.unwrap();
    let mut sizes: Vec<_> = delta
        .snapshot()
        .unwrap()
        .log_data()
        .iter()
        .map(|file| {
            let stats: serde_json::Value = serde_json::from_str(&file.stats().unwrap()).unwrap();
            stats["numRecords"].as_u64().unwrap()
        })
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [8, 9]);
}
