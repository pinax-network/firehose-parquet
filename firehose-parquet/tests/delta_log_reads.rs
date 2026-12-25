//! Exercise the process-wide read budget in its own test binary. Use both
//! views delta-rs exposes (kernel bucket root and table-scoped store).
use std::sync::Arc;
use std::time::Duration;

use firehose_parquet::delta::store::DeltaStore;
use futures::{poll, stream, StreamExt, TryStreamExt};
use object_store_delta::memory::InMemory;
use object_store_delta::path::Path;
use object_store_delta::{ObjectStore, ObjectStoreExt, PutMode};

#[tokio::test]
async fn a_worker_shares_log_reads_across_tables_without_queueing_writes() {
    tokio::time::timeout(Duration::from_secs(10), exercise())
        .await
        .expect("a log read permit leaked");
}

async fn exercise() {
    let bucket = Arc::new(InMemory::new());
    let blocks = DeltaStore::s3("bucket", "nested/lake", bucket.clone())
        .unwrap()
        .log_store("blocks")
        .unwrap();
    let transactions = DeltaStore::s3("bucket", "nested/lake", bucket)
        .unwrap()
        .log_store("transactions")
        .unwrap();
    let root = blocks.root_object_store(None);
    let table = transactions.object_store(None);
    let json = Path::from("nested/lake/blocks/_delta_log/00000000000000000001.json");
    let checkpoint = Path::from("_delta_log/00000000000000000001.checkpoint.parquet");
    root.put(&json, "actions".into()).await.unwrap();
    table.put(&checkpoint, "checkpoint".into()).await.unwrap();

    // Simulate a prefetch queue holding unconsumed streaming responses.
    let mut held = Vec::new();
    for _ in 0..16 {
        held.push(root.get(&json).await.unwrap());
    }
    assert!(poll!(Box::pin(table.head(&checkpoint))).is_pending());
    assert!(poll!(Box::pin(table.get_ranges(&checkpoint, &[0..1, 3..5]))).is_pending());
    let mut queued = Box::pin(table.get_range(&checkpoint, 1..3));
    assert!(poll!(&mut queued).is_pending());

    // A blocked reader must not delay the writer, data path or a listing.
    let conflict = root
        .put_opts(&json, "other".into(), PutMode::Create.into())
        .await
        .unwrap_err();
    assert!(matches!(
        conflict,
        object_store_delta::Error::AlreadyExists { .. }
    ));
    let data = Path::from("date=2026-12-25/part_delta_log.parquet");
    table.put(&data, "part".into()).await.unwrap();
    assert_eq!(
        table.get(&data).await.unwrap().bytes().await.unwrap(),
        "part"
    );
    assert!(table.list(None).next().await.unwrap().is_ok());

    let mut stream = held.pop().unwrap().into_stream();
    assert_eq!(stream.next().await.unwrap().unwrap(), "actions");
    assert!(poll!(&mut queued).is_pending());
    assert!(stream.next().await.is_none());
    assert_eq!(queued.await.unwrap(), "he");

    // A retained HEAD result has no response body to wait for. A failed
    // request and an abandoned stream must also return the last slot.
    let _head = table
        .get_opts(
            &checkpoint,
            object_store_delta::GetOptions::new().with_head(true),
        )
        .await
        .unwrap();
    assert!(table.get(&Path::from("_delta_log/missing")).await.is_err());
    drop(table.get(&checkpoint).await.unwrap());
    assert_eq!(root.head(&json).await.unwrap().size, 7);
    // Queue both kernel-style scans before releasing the held responses.
    held.push(root.get(&json).await.unwrap());
    let mut left = Box::pin(replay(root.as_ref(), &json, b"actions"));
    let mut right = Box::pin(replay(table.as_ref(), &checkpoint, b"checkpoint"));
    assert!(poll!(&mut left).is_pending());
    assert!(poll!(&mut right).is_pending());
    drop(held);
    tokio::join!(left, right);

    // Also exhaust Tokio's cooperative task budget with immediately ready
    // responses. A yielded request must keep its place in the queue.
    replay(root.as_ref(), &json, b"actions").await;
}

async fn replay(store: &dyn ObjectStore, path: &Path, expected: &[u8]) {
    let mut reads = stream::iter(0..2_048)
        .map(|_| async { store.get(path).await.map(|r| r.into_stream()) })
        .buffered(1_000)
        .try_flatten();
    for _ in 0..2_048 {
        assert_eq!(reads.try_next().await.unwrap().unwrap().as_ref(), expected);
    }
    assert!(reads.try_next().await.unwrap().is_none());
}
