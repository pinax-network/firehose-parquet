//! Index real finalized Raw v1 roots, reopening the index in a new CLI
//! process for every update and projection. No upstream remains running.

use super::*;
use common::derive::roots::{ACCESS_KEY, SECRET_KEY};

pub(super) fn next_block(slot: u8, parent: u8) -> sol::Block {
    let mut b = block();
    b.slot = slot.into();
    b.parent_slot = parent.into();
    b.blockhash = encode_base58(&[slot; 32]);
    b.previous_blockhash = encode_base58(&[parent; 32]);
    b.block_time.as_mut().unwrap().timestamp += i64::from(slot) - 42;
    b.block_height.as_mut().unwrap().block_height = u64::from(slot) - 2;
    for (i, tx) in b.transactions.iter_mut().enumerate() {
        tx.transaction.as_mut().unwrap().signatures[0] = vec![slot + i as u8; 64].into();
    }
    b
}

pub(super) fn trade(slot: u8, parent: u8) -> sol::Block {
    let mut b = next_block(slot, parent);
    b.transactions.remove(3); // Keep the swap but remove initialization.
    b
}

async fn source(cwd: &Path, name: &str, b: sol::Block) -> Root {
    let root = Root::local(&cwd.join(name));
    build_range(cwd, &root, b.slot, vec![b]).await;
    root
}

fn private(bytes: &[u8]) {
    for key in [ACCESS_KEY, SECRET_KEY] {
        assert!(
            !bytes.windows(key.len()).any(|s| s == key.as_bytes()),
            "credential in output"
        );
    }
}

async fn update(cwd: &Path, raw: &Root, index: &Path, options: &[&str]) -> Output {
    let url = raw.url();
    let mut args = vec![
        "derive",
        "solana",
        "pool-index",
        "--source",
        &url,
        "--output",
        index.to_str().unwrap(),
    ];
    args.extend_from_slice(options);
    let output = run(cwd, raw, &args).await;
    private(&output.stdout);
    private(&output.stderr);
    output
}

fn progress(
    result: Output,
    new: u64,
    blocks: u64,
    last: u64,
    pools: u64,
    conflicts: u64,
    gaps: u64,
) {
    assert!(result.status.success(), "{result:?}");
    let text = String::from_utf8(result.stdout).unwrap();
    let lines = common::derive::run::json_lines(&text);
    let done = lines.last().expect("missing done event");
    assert_eq!(done["event"], "done");
    for (key, n) in [
        ("indexed_blocks", new),
        ("blocks", blocks),
        ("last_slot", last),
        ("pools", pools),
        ("conflicts", conflicts),
        ("gaps", gaps),
    ] {
        assert_eq!(done[key], n, "{key}: {done}");
    }
}

async fn project(cwd: &Path, raw: &Root, index: &Path, target: &Path) -> Output {
    let output = run(
        cwd,
        raw,
        &[
            "derive",
            "solana",
            "protocols",
            "--pool-index",
            index.to_str().unwrap(),
            "--source",
            &raw.url(),
            "--output",
            target.to_str().unwrap(),
        ],
    )
    .await;
    private(&output.stdout);
    private(&output.stderr);
    output
}

fn snapshot(result: Output, target: &Path) -> Value {
    assert!(result.status.success(), "{result:?}");
    let manifest = std::fs::read(target.join("snapshot.json")).unwrap();
    private(&manifest);
    serde_json::from_slice(&manifest).unwrap()
}

/// The parent test verifies every request since the Raw writer stopped.
pub(super) async fn check_s3(cwd: &Path, raw: &Root) {
    let index = cwd.join("pool-index");
    let out = cwd.join("indexed");
    progress(update(cwd, raw, &index, &[]).await, 1, 1, 42, 1, 0, 0);
    progress(update(cwd, raw, &index, &[]).await, 0, 1, 42, 1, 0, 0);
    let manifest = snapshot(project(cwd, raw, &index, &out).await, &out);
    assert_eq!(manifest["pool_index"]["blocks"], 1);
    assert_eq!(manifest["rows"]["swaps"], 0);
    for table in ["pool_creations", "pool_assets", "pools", "swap_candidates"] {
        assert_eq!(
            batch(&out, table).await,
            batch(&cwd.join("protocols"), table).await,
            "{table}"
        );
    }
    // Trigger the read-only path on error too. No new root may appear.
    let refused = cwd.join("refused");
    assert!(!project(cwd, raw, &cwd.join("absent-index"), &refused)
        .await
        .status
        .success());
    assert!(!refused.exists());
    assert!(!cwd.join("absent-index").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_inside_a_flush_and_follow_the_same_raw_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let raw = Root::local(&cwd.join("lake"));
    let index = cwd.join("index");
    let out = cwd.join("indexed");
    let mut votes = next_block(45, 42);
    votes.transactions.truncate(1);
    votes.rewards.clear();
    // A single Delta file crosses the bounded checkpoint. Slots 43 and
    // 44 were skipped. The produced slot 45 has no retained transactions.
    build_range(&cwd, &raw, 42, vec![block(), votes]).await;
    assert_eq!(batch(raw.dir(), "blocks").await.num_rows(), 2);
    let one = ["--max-blocks", "1"];
    let nested = raw.dir().join("must-stay-empty");
    assert!(!update(&cwd, &raw, &nested, &[]).await.status.success());
    assert!(!nested.exists());
    progress(update(&cwd, &raw, &index, &one).await, 1, 1, 42, 1, 0, 0);
    assert!(!project(&cwd, &raw, &index, &out).await.status.success());
    assert!(!out.exists());
    progress(update(&cwd, &raw, &index, &one).await, 1, 2, 45, 1, 0, 0);
    progress(update(&cwd, &raw, &index, &one).await, 0, 2, 45, 1, 0, 0);

    // Resume ingestion from its own authoritative cursor. The index must
    // refuse to project new trades until the new Raw frontier is indexed.
    build_range(&cwd, &raw, 42, vec![trade(46, 45)]).await;
    assert!(!project(&cwd, &raw, &index, &out).await.status.success());
    assert!(!out.exists());
    progress(update(&cwd, &raw, &index, &[]).await, 1, 3, 46, 1, 0, 0);
    progress(update(&cwd, &raw, &index, &[]).await, 0, 3, 46, 1, 0, 0);
    let manifest = snapshot(project(&cwd, &raw, &index, &out).await, &out);
    assert_eq!(manifest["pool_index"]["last_slot"], 46);
    assert_eq!(manifest["pool_index"]["blocks"], 3);
    assert_eq!(manifest["pool_index"]["gaps"], 0);
    assert_eq!(manifest["pool_index"]["conflicts"], 0);
    assert_eq!(
        manifest["rows"],
        json!({"pool_creations":1,"pool_assets":2,"pools":1,"swap_candidates":2,"swaps":0})
    );
    assert_eq!(
        int64(&batch(&out, "pools").await, "transaction_index").value(0),
        3
    );

    // Same path, same first and last slots, same hashes, new Delta IDs.
    // The old checkpoint cannot justify trusting the replacement root.
    std::fs::rename(raw.dir(), cwd.join("retired")).unwrap();
    build_range(&cwd, &raw, 42, vec![block(), trade(45, 42), trade(46, 45)]).await;
    assert!(!update(&cwd, &raw, &index, &[]).await.status.success());
    let out = cwd.join("replaced");
    assert!(!project(&cwd, &raw, &index, &out).await.status.success());
    assert!(!out.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn join_historical_creations_to_only_requested_trades_and_quarantine_late_conflicts() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let first = source(&cwd, "history", block()).await;
    let later = source(&cwd, "later", trade(45, 42)).await;
    let index = cwd.join("index");
    progress(update(&cwd, &first, &index, &[]).await, 1, 1, 42, 1, 0, 0);
    progress(update(&cwd, &later, &index, &[]).await, 1, 2, 45, 1, 0, 0);

    // Repeating all inputs in reverse order still identifies the same
    // sources. It must not count or project any creation twice.
    let list = cwd.join("history.sources");
    std::fs::write(&list, format!("{}\n", first.url())).unwrap();
    let options = ["--source-list", list.to_str().unwrap()];
    progress(
        update(&cwd, &later, &index, &options).await,
        0,
        2,
        45,
        1,
        0,
        0,
    );
    let nested = index.join("must-stay-empty");
    assert!(!project(&cwd, &later, &index, &nested)
        .await
        .status
        .success());
    assert!(!nested.exists());

    let out = cwd.join("joined");
    let manifest = snapshot(project(&cwd, &later, &index, &out).await, &out);
    assert_eq!(manifest["pool_index"]["blocks"], 2);
    assert_eq!(manifest["pool_index"]["pools"], 1);
    assert_eq!(
        manifest["rows"],
        json!({"pool_creations":1,"pool_assets":2,"pools":1,"swap_candidates":1,"swaps":0})
    );
    let candidate = batch(&out, "swap_candidates").await;
    assert_eq!(int64(&candidate, "slot").value(0), 45);
    assert_eq!(
        column::<StringArray>(&candidate, "exclusion_reason").value(0),
        "unverified_context"
    );
    let original = batch(&out, "pools").await;
    assert_eq!(int64(&original, "slot").value(0), 42);
    assert_eq!(
        column::<StringArray>(&original, "creation_tx_hash").value(0),
        encode_base58(&[4; 64])
    );

    let mut different = next_block(46, 45);
    different.transactions[3]
        .meta
        .as_mut()
        .unwrap()
        .post_token_balances[1] = balance(5, 32, 500);
    let conflict = source(&cwd, "conflict", different).await;
    progress(
        update(&cwd, &conflict, &index, &[]).await,
        1,
        3,
        46,
        0,
        1,
        0,
    );
    progress(
        update(&cwd, &conflict, &index, &[]).await,
        0,
        3,
        46,
        0,
        1,
        0,
    );
    let revised = cwd.join("revised");
    let manifest = snapshot(project(&cwd, &later, &index, &revised).await, &revised);
    assert_eq!(manifest["pool_index"]["conflicts"], 1);
    assert_eq!(manifest["pool_index"]["pools"], 0);
    assert_eq!(
        manifest["rows"],
        json!({"pool_creations":2,"pool_assets":4,"pools":0,"swap_candidates":1,"swaps":0})
    );
    assert_eq!(batch(&out, "pools").await, original);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_sparse_ranges_never_allow_overlap_or_a_contradictory_parent() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let first = source(&cwd, "history", block()).await;
    let missing = source(&cwd, "disconnected", trade(47, 46)).await;
    let overlap = source(&cwd, "overlap", trade(42, 41)).await;
    let mut b = trade(45, 42);
    b.previous_blockhash = encode_base58(&[111; 32]);
    let fork = source(&cwd, "fork", b).await;
    let strict = cwd.join("strict");
    let sparse = cwd.join("sparse");
    let gaps = ["--allow-gaps"];
    // A contradiction in an uncommitted batch must roll back its first
    // block and its pool together. The same first block remains ingestible.
    let disconnected = missing.url();
    let options = ["--additional-source", disconnected.as_str()];
    assert!(!update(&cwd, &first, &strict, &options)
        .await
        .status
        .success());
    progress(update(&cwd, &first, &strict, &[]).await, 1, 1, 42, 1, 0, 0);
    assert!(!update(&cwd, &missing, &strict, &[]).await.status.success());
    assert!(!update(&cwd, &missing, &strict, &gaps)
        .await
        .status
        .success());
    progress(update(&cwd, &first, &strict, &[]).await, 0, 1, 42, 1, 0, 0);
    progress(
        update(&cwd, &first, &sparse, &gaps).await,
        1,
        1,
        42,
        1,
        0,
        0,
    );
    for rejected in [&overlap, &fork] {
        assert!(!update(&cwd, rejected, &sparse, &gaps)
            .await
            .status
            .success());
    }
    progress(
        update(&cwd, &missing, &sparse, &gaps).await,
        1,
        2,
        47,
        1,
        0,
        1,
    );
    let out = cwd.join("sparse-result");
    let manifest = snapshot(project(&cwd, &missing, &sparse, &out).await, &out);
    assert_eq!(manifest["pool_index"]["gaps"], 1);
    assert_eq!(manifest["pool_index"]["last_slot"], 47);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_runs_publish_only_inside_their_lock_and_stop_before_the_next_root() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let first = source(&cwd, "history", block()).await;
    let later = source(&cwd, "later", trade(45, 42)).await;
    let parent = cwd.join("private");
    let index = parent.join("index");
    let owner =
        firehose_parquet::dataset_lock::LocalOwnership::acquire(std::slice::from_ref(&parent))
            .unwrap();
    assert!(!update(&cwd, &first, &index, &[]).await.status.success());
    assert!(!index.exists());
    drop(owner);

    // The next root has intact metadata but an unavailable active file.
    let table = "blocks";
    let read = delta_read(&open_local(later.dir(), table).await).await;
    let file = later.table_dir(table).join(&read.files[0].path);
    let held = cwd.join("unavailable");
    std::fs::rename(&file, &held).unwrap();
    let url = later.url();
    let options = ["--additional-source", &url, "--max-blocks", "1"];
    let first_run = update(&cwd, &first, &index, &options).await;
    let text = String::from_utf8_lossy(&first_run.stdout);
    assert_eq!(
        common::derive::run::json_lines(&text).last().unwrap()["more"],
        true,
        "{text}"
    );
    progress(first_run, 1, 1, 42, 1, 0, 0);
    assert!(!update(&cwd, &first, &index, &options)
        .await
        .status
        .success());
    std::fs::rename(held, file).unwrap();
    progress(
        update(&cwd, &first, &index, &options).await,
        1,
        2,
        45,
        1,
        0,
        0,
    );
    progress(
        update(&cwd, &first, &index, &options).await,
        0,
        2,
        45,
        1,
        0,
        0,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reject_invalid_option_combinations_before_creating_output() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let raw = source(&cwd, "lake", block()).await;
    let index = cwd.join("index");
    let url = raw.url();
    let output = index.to_str().unwrap();
    for (tier, options) in [
        ("pool-index", vec!["--max-blocks", "0"]),
        ("pool-index", vec!["--pool-index", "/absent"]),
        ("core", vec!["--pool-index", "/absent"]),
        ("protocols", vec!["--pool-index", "s3://example/index"]),
        ("protocols", vec!["--pool-index", "relative"]),
        ("protocols", vec!["--max-blocks", "1"]),
        ("protocols", vec!["--allow-gaps"]),
    ] {
        let mut args = vec![
            "derive", "solana", tier, "--source", &url, "--output", output,
        ];
        args.extend_from_slice(&options);
        let result = run(&cwd, &raw, &args).await;
        assert!(!result.status.success(), "{tier} {options:?}");
        assert!(!index.exists());
    }
}
