//! Each invocation is a new process. The only source left after build is Raw v1.
use super::*;
use common::derive::{run::json_lines, DerivedTable};

const PUMP: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";

// A Pump.fun create in the first interval and an actual execution in a
// later interval exercise the persistent index, including the pool join.
fn creation() -> sol::Block {
    let mut b = block();
    let mut data = vec![24, 30, 200, 40, 5, 28, 7, 119]; // global:create
    for text in ["Fixture", "FX", "https://example.invalid/fixture"] {
        data.extend((text.len() as u32).to_le_bytes());
        data.extend(text.as_bytes());
    }
    data.extend([28; 32]); // creator
    let mut accounts: Vec<_> = (21..34).map(|i| vec![i; 32]).collect();
    accounts[8] = vec![0; 32];
    accounts[9] = decode_base58(TOKEN).unwrap();
    b.transactions[3] = transaction(4, PUMP, accounts, (2..15).chain([1]).collect(), data);
    b
}

fn execution() -> sol::Block {
    let mut b = pool_index::trade(46, 45);
    // A verified BUY under the same curve (23), mint (21) and user (28).
    let mut accounts: Vec<_> = [25, 26, 21, 23, 24, 27, 28, 0, 29, 30, 33]
        .into_iter()
        .map(|i| vec![i; 32])
        .collect();
    accounts[8] = decode_base58(TOKEN).unwrap();
    let mut buy = vec![102, 6, 61, 18, 1, 218, 235, 234];
    buy.extend(1_000u64.to_le_bytes());
    buy.extend(350u64.to_le_bytes()); // maximum cost
    buy.push(1);
    let mut tx = transaction(80, PUMP, accounts, (2..13).chain([1]).collect(), buy);
    let mut event = vec![0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d]; // event CPI
    event.extend([189, 219, 127, 211, 78, 230, 97, 238]); // TradeEvent
    event.extend([21; 32]);
    event.extend(300u64.to_le_bytes()); // executed cost
    event.extend(1_000u64.to_le_bytes());
    event.push(1);
    event.extend([28; 32]);
    let meta = tx.meta.as_mut().unwrap();
    meta.inner_instructions.push(sol::InnerInstructions {
        index: 0,
        instructions: vec![sol::InnerInstruction {
            program_id_index: 1,
            accounts: vec![12].into(),
            data: event.into(),
            stack_height: Some(2),
        }],
    });
    meta.log_messages
        .insert(1, format!("Program {PUMP} invoke [2]"));
    meta.log_messages.push(format!("Program {PUMP} success"));
    b.transactions[3] = tx;
    b
}

fn empty() -> sol::Block {
    let mut b = pool_index::next_block(45, 42);
    b.transactions.truncate(1); // vote only
    b.rewards.clear();
    b
}

async fn append(cwd: &Path, raw: &Root, out: &Root, tier: &str, limit: &str) -> Output {
    let source = raw.url();
    let output = out.url();
    let index = cwd.join("pool-index");
    let mut args = vec![
        "derive",
        "solana",
        tier,
        "--incremental",
        "--source",
        &source,
        "--output",
        &output,
        "--max-blocks",
        limit,
    ];
    if tier == "protocols" {
        args.extend(["--pool-index", index.to_str().unwrap()]);
    }
    run(cwd, raw, &args).await
}

fn done(result: Output, processed: u64, blocks: u64, slot: u8, version: u64, more: bool) -> Value {
    assert!(result.status.success(), "{result:?}");
    let mut events = json_lines(std::str::from_utf8(&result.stdout).unwrap());
    let end = events.pop().unwrap();
    assert_eq!(end["event"], "done");
    assert_eq!(end["incremental"], true);
    assert_eq!(end["processed_blocks"], processed);
    assert_eq!(end["blocks"], blocks);
    assert_eq!(end["last_slot"], slot);
    assert_eq!(end["last_hash"], encode_base58(&[slot; 32]));
    assert_eq!(end["more"], more);
    assert_eq!(end["sources"][0]["tables"].as_object().unwrap().len(), 7);
    for v in end["versions"].as_object().unwrap().values() {
        assert_eq!(v, version);
    }
    end
}

// Read all active Delta files via the log. Compare every row and the
// complete schema, including tables with no rows in an interval.
async fn compare(cwd: &Path, raw: &Root, out: &Root, tier: &str, last: &Value) {
    let full = Root::local(&cwd.join(format!("{tier}-snapshot")));
    let snapshot = run(
        cwd,
        raw,
        &[
            "derive",
            "solana",
            tier,
            "--source",
            &raw.url(),
            "--output",
            &full.url(),
        ],
    )
    .await;
    assert!(snapshot.status.success(), "{snapshot:?}");
    let tables = delta_tables(full.dir());
    assert_eq!(tables.len(), last["versions"].as_object().unwrap().len());
    for name in tables {
        let incremental = DerivedTable::open(out, &name).await;
        let expected = DerivedTable::open(&full, &name).await;
        assert_eq!(incremental.version, last["versions"][&name]);
        assert_eq!(incremental.schema, expected.schema);
        let rows = incremental.rows().await;
        assert_eq!(rows, expected.rows().await, "{name}");
        assert_eq!(last["rows"][&name], rows.len());
        if name == "swaps" {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows.value(0, "block_num"), 46);
            assert_eq!(rows.value(0, "pool"), &encode_base58(&[23; 32]));
            assert_eq!(rows.value(0, "input_amount"), "300");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_inside_one_flush_across_skips_empty_block_and_new_raw_head() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let raw = Root::local(&cwd.join("raw"));
    build_range(&cwd, &raw, 42, vec![creation(), empty()]).await;
    assert_eq!(batch(raw.dir(), "blocks").await.num_rows(), 2);
    for tier in ["core", "protocols"] {
        let out = Root::local(&cwd.join(tier));
        let first = done(append(&cwd, &raw, &out, tier, "1").await, 1, 1, 42, 1, true);
        if tier == "protocols" {
            // A competing writer must be refused before it creates any
            // output or advances this cache, even with an independent root.
            let _held =
                firehose_parquet::dataset_lock::LocalOwnership::acquire_without_creation(&[
                    cwd.join("pool-index")
                ])
                .unwrap();
            let other = Root::local(&cwd.join("competing"));
            refused(
                append(&cwd, &raw, &other, tier, "2").await,
                "another mutation",
            );
            assert!(!other.dir().join("_fireparq/solana-v1.json").exists());
        }
        let empty = done(
            append(&cwd, &raw, &out, tier, "1").await,
            1,
            2,
            45,
            2,
            false,
        );
        assert_eq!(empty["rows"], first["rows"]);
        if tier == "protocols" {
            assert_eq!(
                empty["pool_index"],
                json!({"observations":1,"pools":1,"conflicts":0})
            );
            assert_eq!(empty["rows"]["swaps"], 0);
        }
    }
    build_range(&cwd, &raw, 42, vec![execution()]).await;
    for tier in ["core", "protocols"] {
        let out = Root::local(&cwd.join(tier));
        let head = done(
            append(&cwd, &raw, &out, tier, "5").await,
            1,
            3,
            46,
            3,
            false,
        );
        let idle = done(
            append(&cwd, &raw, &out, tier, "5").await,
            0,
            3,
            46,
            3,
            false,
        );
        assert_eq!(head["rows"], idle["rows"]);
        compare(&cwd, &raw, &out, tier, &idle).await;
    }

    // Even a caught-up writer must report cache loss. Leave the path
    // available for a bounded rebuild from the same Raw source.
    let cache = cwd.join("pool-index");
    let moved = cwd.join("moved-cache");
    std::fs::rename(&cache, &moved).unwrap();
    let protocols = Root::local(&cwd.join("protocols"));
    refused(
        append(&cwd, &raw, &protocols, "protocols", "5").await,
        "missing incremental pool index",
    );
    assert!(!cache.exists());
    std::fs::rename(moved, cache).unwrap();

    // Identical slots and hashes cannot authorize a replacement Raw lake.
    std::fs::rename(raw.dir(), cwd.join("retired")).unwrap();
    build_range(&cwd, &raw, 42, vec![creation(), empty(), execution()]).await;
    for tier in ["core", "protocols"] {
        let out = Root::local(&cwd.join(tier));
        refused(
            append(&cwd, &raw, &out, tier, "5").await,
            "Solana output binding mismatch",
        );
    }
}

// Fail the Delta log commit after earlier tables published progress.
// Retry that same interval even if Raw grew.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_partial_s3_commit_after_raw_advances() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let server = s3::Server::start(
        &cwd.join("tls"),
        "solana-v1-datasets",
        s3::Latency {
            base_ms: 0,
            slow_every: 0,
            slow_ms: 0,
        },
    )
    .await
    .unwrap();
    let bucket = Bucket::new(&server.bucket(), &server.endpoint, &server.ca_file);
    let raw = Root::s3(&bucket, "raw");
    build_range(&cwd, &raw, 42, vec![creation(), empty()]).await;

    let tiers = [
        ("core", "native_balances", "native_transfers"),
        ("protocols", "pool_assets", "swap_candidates"),
    ];
    let mark = server.log().len();
    for (tier, first, lagging) in tiers {
        let out = Root::s3(&bucket, tier);
        let key = out.key(&format!("{lagging}/_delta_log/{:020}.json", 1));
        server.inject("PUT", &key, s3::Fault::Status(403), 1);
        let failed = append(&cwd, &raw, &out, tier, "2").await;
        assert!(!failed.status.success(), "{failed:?}");
        assert!(server.log().iter().any(|r| r.key == key && r.status == 403));
        assert_eq!(DerivedTable::open(&out, first).await.version, 1);
        assert_eq!(DerivedTable::open(&out, lagging).await.version, 0);
    }
    check_raw_reads(&server.log()[mark..]);

    build_range(&cwd, &raw, 42, vec![execution()]).await;
    let before = server.objects("raw/");
    let mark = server.log().len();
    for (tier, first, _) in tiers {
        let out = Root::s3(&bucket, tier);
        let prefix = out.key(&format!("{first}/"));
        let committed = server.objects(&prefix);
        // A smaller limit cannot split the interrupted interval.
        refused(
            append(&cwd, &raw, &out, tier, "1").await,
            "resume pending interval with --max-blocks of at least 2",
        );
        done(append(&cwd, &raw, &out, tier, "5").await, 2, 2, 45, 1, true);
        assert_eq!(server.objects(&prefix), committed);
        let head = done(
            append(&cwd, &raw, &out, tier, "5").await,
            1,
            3,
            46,
            2,
            false,
        );
        let caught_up = server.objects(&out.key(""));
        let idle = done(
            append(&cwd, &raw, &out, tier, "5").await,
            0,
            3,
            46,
            2,
            false,
        );
        assert_eq!(server.objects(&out.key("")), caught_up);
        assert_eq!(idle["rows"], head["rows"]);
        compare(&cwd, &raw, &out, tier, &idle).await;
    }
    check_raw_reads(&server.log()[mark..]);
    assert_eq!(server.objects("raw/"), before);

    // A real open lane plan still has a valid Raw checkpoint. Deriving
    // must refuse even when that checkpoint matches the current output.
    ingest_range(
        &cwd,
        &raw,
        42,
        vec![pool_index::trade(47, 46)],
        &[
            "backfill",
            "open",
            "--solana-slot-lanes",
            "--lane-blocks",
            "4",
            "--solana-resume-after",
            "46",
        ],
    )
    .await;
    for completed in [false, true] {
        if completed {
            // All lane commits are now visible but the root is still frozen.
            build_range(&cwd, &raw, 47, vec![pool_index::trade(47, 46)]).await;
        }
        let opened = server.objects("");
        for (tier, _, _) in tiers {
            let out = Root::s3(&bucket, tier);
            refused(
                append(&cwd, &raw, &out, tier, "5").await,
                "Raw backfill is not sealed",
            );
        }
        assert_eq!(server.objects(""), opened);
    }
    let sealed = run(&cwd, &raw, &["backfill", "seal", &raw.url()]).await;
    assert!(sealed.status.success(), "{sealed:?}");
    for (tier, _, _) in tiers {
        let out = Root::s3(&bucket, tier);
        done(
            append(&cwd, &raw, &out, tier, "5").await,
            1,
            4,
            47,
            3,
            false,
        );
    }
}

fn check_raw_reads(log: &[s3::Entry]) {
    assert!(log
        .iter()
        .any(|r| r.key == "raw/.fireparq-ingest/backfill.json"));
    for request in log {
        let path = request.prefix.as_deref().unwrap_or(&request.key);
        if path.starts_with("raw/") {
            assert!(matches!(request.method.as_str(), "GET" | "HEAD"));
            assert!(
                path == "raw/.fireparq-ingest/backfill.json"
                    || path.contains("/_delta_log")
                    || s3::is_data_part(path),
                "{path}"
            );
        }
    }
}

fn refused(result: Output, reason: &str) {
    assert!(!result.status.success(), "{result:?}");
    assert!(
        String::from_utf8_lossy(&result.stdout).contains(reason)
            || String::from_utf8_lossy(&result.stderr).contains(reason),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_pool_conflict_stops_before_any_table_can_advance() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let raw = Root::local(&cwd.join("raw"));
    let out = Root::local(&cwd.join("protocols"));
    build(&cwd, &raw).await;
    let first = done(
        append(&cwd, &raw, &out, "protocols", "1").await,
        1,
        1,
        42,
        1,
        false,
    );
    assert_eq!(first["rows"]["pools"], 1);

    // Same SPL Token Swap pool, different mint on the second vault.
    let mut conflict = pool_index::next_block(45, 42);
    conflict.transactions[3]
        .meta
        .as_mut()
        .unwrap()
        .post_token_balances[1] = balance(5, 32, 500);
    build_range(&cwd, &raw, 42, vec![conflict]).await;
    for _ in 0..2 {
        refused(
            append(&cwd, &raw, &out, "protocols", "1").await,
            "late conflict",
        );
        for name in first["versions"].as_object().unwrap().keys() {
            assert_eq!(DerivedTable::open(&out, name).await.version, 1, "{name}");
        }
    }
}
