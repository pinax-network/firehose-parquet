use std::sync::Arc;

use deltalake_core::arrow::array::ArrayRef;
use deltalake_core::parquet::arrow::ArrowWriter;
use object_store::{memory::InMemory, ObjectStoreExt as _};

use super::*;
use crate::source::{FileOrder, SourceFile};
use crate::testing::date;

const HASH: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const A: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "0xBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

fn batch(numbers: Vec<i64>, columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let n = numbers.len();
    let fields: Vec<(&str, ArrayRef)> = vec![
        ("block_num", Arc::new(Int64Array::from(numbers.clone()))),
        ("block_number", Arc::new(Int64Array::from(numbers))),
        ("block_id", Arc::new(StringArray::from(vec![HASH; n]))),
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from_value(123, n).with_timezone("UTC")),
        ),
    ];
    RecordBatch::try_from_iter(fields.into_iter().chain(columns)).unwrap()
}

fn calls(reverted: Vec<bool>) -> RecordBatch {
    batch(
        vec![42; reverted.len()],
        vec![
            (
                "call_index",
                Arc::new(Int64Array::from_value(1, reverted.len())),
            ),
            ("state_reverted", Arc::new(BooleanArray::from(reverted))),
        ],
    )
}

fn changes(rows: &[(i64, i64, &str, &str, &str)], state: (&str, ArrayRef)) -> RecordBatch {
    batch(
        rows.iter().map(|r| r.0).collect(),
        vec![
            (
                "ordinal",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "address",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ),
            (
                "old_value",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ),
            (
                "new_value",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.4))),
            ),
            state,
        ],
    )
}

async fn cursor(table: SourceTable, batch: RecordBatch, size: usize) -> Cursor {
    let store = Arc::new(InMemory::new());
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    let mut file = SourceFile::described(
        "test.parquet",
        date("1970-01-01"),
        (41, 43),
        batch.num_rows() as u64,
        FileOrder::Tagged,
    );
    file.size = bytes.len() as u64;
    store.put(file.location(), bytes.into()).await.unwrap();
    Cursor {
        rows: Rows::new(store, table, Pushdown::none(), vec![file], (40, 43), size),
        pending: None,
    }
}

#[tokio::test]
async fn merged_execution_order_is_independent_of_frame_and_batch_boundaries() {
    let tx = changes(
        &[
            (42, 12, A, "9", "0"), // last, including an observed zero
            (42, 5, A, "2", "9"),
            (42, 17, B, "3", "1"), // reverted
            (42, 18, B, "3", "3"), // no-op
            (43, 1, A, "0", "7"),
        ],
        (
            "persisted",
            Arc::new(BooleanArray::from(vec![true, true, false, true, true])),
        ),
    );
    let system = changes(
        &[
            (42, 2, A, "1", "2"), // block-level
            (42, 3, B, "0", "3"), // from a system call
        ],
        (
            "call_index",
            Arc::new(Int64Array::from(vec![None, Some(1)])),
        ),
    );
    for size in [1, 32] {
        let mut native = Native {
            calls: cursor(TABLES[2], calls(vec![false, false]), size).await,
            system: cursor(TABLES[1], system.clone(), size).await,
            transactions: cursor(TABLES[0], tx.clone(), size).await,
            last: 40,
            through: 43,
        };
        assert!(native.block(41, HASH, 123).await.unwrap().is_empty());
        assert_eq!(
            native.block(42, HASH, 123).await.unwrap(),
            BTreeMap::from([(A.into(), "0".into()), (B.to_ascii_lowercase(), "3".into())])
        );
        assert_eq!(
            native.block(43, HASH, 123).await.unwrap(),
            BTreeMap::from([(A.into(), "7".into())])
        );
        native.finish().await.unwrap();
    }
}

#[test]
fn missing_or_ambiguous_system_references_fail_and_reverted_calls_do_not_contribute() {
    let change = changes(
        &[(42, 1, A, "0", "3")],
        ("call_index", Arc::new(Int64Array::from(vec![1]))),
    );
    let mut block = Block::new(42, HASH, 123);
    assert!(block.take(TABLES[1], &change, 0..1).is_err());
    block.take(TABLES[2], &calls(vec![true]), 0..1).unwrap();
    block.take(TABLES[1], &change, 0..1).unwrap();
    assert!(block.last.is_empty());
    block.take(TABLES[2], &calls(vec![false]), 0..1).unwrap();
    assert!(block.take(TABLES[1], &change, 0..1).is_err());
}

#[tokio::test]
async fn invalid_values_identity_and_block_regressions_are_refused() {
    let tx = |numbers: &[i64], ordinal, address: &str, amount: &str| {
        changes(
            &numbers
                .iter()
                .map(|&n| (n, ordinal, address, "0", amount))
                .collect::<Vec<_>>(),
            (
                "persisted",
                Arc::new(BooleanArray::from(vec![true; numbers.len()])),
            ),
        )
    };
    for input in [
        tx(&[42, 41], 1, A, "5"),
        tx(&[42, 42], 1, A, "5"),
        tx(&[42], 0, A, "5"),
        tx(&[42], 1, "0xaa", "5"),
        tx(&[42], 1, A, "01"),
        tx(
            &[42],
            1,
            A,
            "115792089237316195423570985008687907853269984665640564039457584007913129639936",
        ),
    ] {
        let mut stream = cursor(TABLES[0], input, 1).await;
        assert!(stream.read(&mut Block::new(42, HASH, 123)).await.is_err());
    }
    for mut block in [Block::new(42, "wrong", 123), Block::new(42, HASH, 124)] {
        assert!(block.take(TABLES[0], &tx(&[42], 1, A, "5"), 0..1).is_err());
    }
}
