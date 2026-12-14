//! Exercise capture and offline replay through the real binary. The two
//! balance tables must match direct projection, including across a restart
//! when raw ingestion has advanced beyond the private input snapshot.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use common::derive::firehose::Firehose;
use common::derive::{
    assert_rows, build_payloads, chain, derive_core, derive_job, Build, DerivedTable, ProtoChain,
    Root, Run, Scratch,
};
use firehose_protos::eth;
use serde_json::json;

const INPUTS: &str = "balance_inputs";
const BOTH: &str = "native_balances,erc20_balances";
const FIRST: i64 = 26_049_575;
const DAY: &str = "2026-09-24";

async fn capture(dir: &Scratch, inputs: &Root, server: &Firehose) -> Run {
    derive_job(
        "inputs",
        dir.path(),
        &dir.lake(),
        inputs,
        &["--balances-endpoint", &server.endpoint, "--file-rows", "1"],
        &[],
    )
    .await
}

async fn replay(dir: &Scratch, inputs: &Root, tables: &str) -> Run {
    derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--balance-inputs", &inputs.url(), "--tables", tables],
        &[],
    )
    .await
}

/// Same-day successors of the retained block. One has no observations,
/// the other credits an account then returns to zero at the block level.
fn payloads() -> [Vec<u8>; 3] {
    let first = chain::mainnet_26049575();
    let next = FIRST as u64 + 1;
    let chain = ProtoChain::new(DAY, next, 2).empty(next..=next + 1);
    let successor = |number, parent| {
        let mut block = chain.block(number);
        block.ver = 5;
        let header = block.header.as_mut().unwrap();
        header.parent_hash = parent;
        header.state_root = vec![2; 32].into();
        header.timestamp.as_mut().unwrap().seconds = 1_790_280_203 + (number as i64 - FIRST) * 12;
        block
    };
    let empty = successor(next, chain::decode(&first).hash);
    let mut last = successor(next + 1, empty.hash.clone());
    let seven = Some(eth::BigInt {
        bytes: vec![7].into(),
    });
    let change = |ordinal, old_value, new_value| eth::BalanceChange {
        address: vec![0xa5; 20].into(),
        ordinal,
        reason: eth::balance_change::Reason::Transfer as i32,
        old_value,
        new_value,
    };
    last.balance_changes = vec![change(2, None, seven.clone()), change(3, seven, None)];
    [first, chain::payload(&empty), chain::payload(&last)]
}

#[tokio::test(flavor = "multi_thread")]
async fn capture_once_and_resume_both_tables_offline_with_exact_direct_replay_parity() {
    let dir = Scratch::new();
    let inputs = dir.root("inputs");
    let payloads = payloads();
    let how = Build::of_chain("mainnet");
    build_payloads(&dir.lake(), dir.path(), &payloads[..1], &how).await;
    let server = Firehose::start("mainnet", &payloads[..1]);
    let start = capture(&dir, &inputs, &server).await;
    start.assert_ok();
    assert_eq!(start.start()["mode"], "inputs");
    assert_eq!(server.requests(), 1);
    drop(server);

    // The raw lake now leads capture. Core must stop at the shared head.
    build_payloads(&dir.lake(), dir.path(), &payloads, &how).await;
    let first = replay(&dir, &inputs, BOTH).await;
    first.assert_ok();
    assert_eq!(first.start()["balance_inputs"], true);
    let line = first.table("native_balances");
    assert_eq!(line["balance_inputs_frontier"], FIRST);
    assert_eq!(line["source_frontier"], FIRST + 2);
    assert_eq!(line["lag_blocks"], 2);
    for (table, count) in [("native_balances", 250), ("erc20_balances", 276)] {
        let read = DerivedTable::open(&dir.core(), table).await;
        assert_eq!(read.progress.head, Some(FIRST));
        assert_eq!(read.records_of(DAY), count);
    }

    // Serve only the two new blocks. An idle capture issues no further RPC.
    let server = Firehose::start("mainnet", &payloads[1..]);
    capture(&dir, &inputs, &server).await.assert_ok();
    let idle = capture(&dir, &inputs, &server).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty(), "{idle:?}");
    assert_eq!(server.requests(), 1);
    drop(server);
    let saved = DerivedTable::open(&inputs, INPUTS).await;
    assert_eq!(saved.progress.head, Some(FIRST + 2));
    assert_eq!(
        common::delta_block_nums(
            &inputs.table_dir(INPUTS),
            &common::delta_read(saved.delta()).await
        ),
        vec![FIRST, FIRST + 1, FIRST + 2],
        "capture includes the block with no observations exactly once"
    );

    let direct = dir.root("direct");
    let server = Firehose::start("mainnet", &payloads);
    derive_core(
        dir.path(),
        &dir.lake(),
        &direct,
        &["--tables", BOTH, "--balances-endpoint", &server.endpoint],
        &[],
    )
    .await
    .assert_ok();
    assert_eq!(server.requests(), 1);
    drop(server);

    // No endpoint or credentials are available to these processes.
    for table in ["native_balances", "erc20_balances"] {
        replay(&dir, &inputs, table).await.assert_ok();
        let read = DerivedTable::open(&dir.core(), table).await;
        let expected = DerivedTable::open(&direct, table).await;
        assert_eq!(read.progress, expected.progress);
        assert_eq!(read.progress.head, Some(FIRST + 2));
        let rows = read.rows().await;
        assert_rows(&rows, &expected.rows().await, table);
        if table == "native_balances" {
            assert_eq!(rows.one(&[("block_num", json!(FIRST + 2))])["amount"], "0");
        }
    }
    let idle = replay(&dir, &inputs, BOTH).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty(), "{idle:?}");
    assert_eq!(
        DerivedTable::open(&inputs, INPUTS).await.version,
        saved.version
    );
    assert!(!DerivedTable::exists(&dir.core(), INPUTS).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn incomplete_capture_and_unrelated_lakes_cannot_publish_a_balance_date() {
    let dir = Scratch::new();
    let inputs = dir.root("inputs");
    let payloads = payloads();
    let how = Build::of_chain("mainnet");
    build_payloads(&dir.lake(), dir.path(), &payloads, &how).await;
    let server = Firehose::start("mainnet", &payloads[..2]);
    let failed = capture(&dir, &inputs, &server).await;
    assert_eq!(failed.status, Some(1), "{failed:?}");
    assert!(failed.of("date").is_empty(), "{failed:?}");
    let partial = DerivedTable::open(&inputs, INPUTS).await;
    assert!(partial.files.is_empty());
    assert!(partial.progress.is_empty());
    drop(server);

    let server = Firehose::start("mainnet", &payloads);
    capture(&dir, &inputs, &server).await.assert_ok();
    drop(server);
    // Even a second build with the same chain, heights and hashes has a
    // different blocks table identity. Replaying the other capture fails.
    let other = Scratch::new();
    build_payloads(&other.lake(), other.path(), &payloads, &how).await;
    let missing = other.root("missing");
    for (root, reason) in [
        (&missing, "missing balance_inputs"),
        (&inputs, "another source"),
    ] {
        let refused = replay(&other, root, BOTH).await;
        assert_eq!(refused.status, Some(1), "{refused:?}");
        assert!(refused.stdout.contains(reason), "{refused:?}");
        assert!(refused.of("date").is_empty(), "{refused:?}");
        for table in ["native_balances", "erc20_balances"] {
            assert!(!DerivedTable::exists(&other.core(), table).await);
        }
    }

    // The last file disappearing after capture cannot turn a three-block
    // date into a successful two-block commit in either public table.
    let saved = DerivedTable::open(&inputs, INPUTS).await;
    assert_eq!(saved.files.len(), 3);
    std::fs::remove_file(inputs.table_dir(INPUTS).join(&saved.files[2].path)).unwrap();
    let failed = replay(&dir, &inputs, BOTH).await;
    assert_eq!(failed.status, Some(1), "{failed:?}");
    assert!(failed.of("date").is_empty(), "{failed:?}");
    for table in ["native_balances", "erc20_balances"] {
        let read = DerivedTable::open(&dir.core(), table).await;
        assert!(read.files.is_empty());
        assert!(read.progress.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn utc_rollover_captures_only_the_new_day_and_leaves_prior_input_files_in_place() {
    let dir = Scratch::new();
    let inputs = dir.root("inputs");
    let mut payloads = payloads();
    let mut tomorrow = chain::decode(&payloads[2]);
    let header = tomorrow.header.as_mut().unwrap();
    header.timestamp.as_mut().unwrap().seconds += 86_400;
    payloads[2] = chain::payload(&tomorrow);
    let how = Build::of_chain("mainnet");
    build_payloads(&dir.lake(), dir.path(), &payloads[..2], &how).await;
    let server = Firehose::start("mainnet", &payloads[..2]);
    capture(&dir, &inputs, &server).await.assert_ok();
    drop(server);
    let before = DerivedTable::open(&inputs, INPUTS).await;
    assert_eq!(before.records_of(DAY), 2);

    // Once the previous date closes, its stream is no longer available.
    build_payloads(&dir.lake(), dir.path(), &payloads, &how).await;
    let server = Firehose::start("mainnet", &payloads[2..]);
    let run = capture(&dir, &inputs, &server).await;
    run.assert_ok();
    assert_eq!(server.requests(), 1);
    assert_eq!(run.dates(INPUTS).len(), 1, "{run:?}");
    assert_eq!(run.dates(INPUTS)[0]["date"], "2026-09-25");
    let after = DerivedTable::open(&inputs, INPUTS).await;
    assert_eq!(after.progress.head, Some(FIRST + 2));
    assert_eq!(after.records_of("2026-09-25"), 1);
    assert_eq!(after.files_of(DAY), before.files_of(DAY));
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_s3_replay_reads_a_separate_prefix_and_preserves_raw_objects() {
    use common::derive::Bucket;
    let dir = Scratch::new();
    let server = s3::Server::start(
        &dir.path().join("tls"),
        "derive",
        s3::Latency {
            base_ms: 0,
            slow_every: 0,
            slow_ms: 0,
        },
    )
    .await
    .unwrap();
    let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
    let lake = Root::s3(&bucket, "lake");
    let inputs = Root::s3(&bucket, "private/mainnet");
    let core = Root::s3(&bucket, "core");
    let blocks = [chain::mainnet_26049575()];
    build_payloads(&lake, dir.path(), &blocks, &Build::of_chain("mainnet")).await;
    let before = server.objects("lake/");
    let rpc = Firehose::start("mainnet", &blocks);
    derive_job(
        "inputs",
        dir.path(),
        &lake,
        &inputs,
        &["--balances-endpoint", &rpc.endpoint],
        &[],
    )
    .await
    .assert_ok();
    drop(rpc);
    let saved = server.objects("private/mainnet/balance_inputs/");
    assert!(!saved.is_empty());
    derive_core(
        dir.path(),
        &lake,
        &core,
        &["--balance-inputs", &inputs.url(), "--tables", BOTH],
        &[],
    )
    .await
    .assert_ok();
    for (table, count) in [("native_balances", 250), ("erc20_balances", 276)] {
        assert_eq!(
            DerivedTable::open(&core, table).await.records_of(DAY),
            count
        );
    }
    assert_eq!(server.objects("lake/"), before);
    assert_eq!(server.objects("private/mainnet/balance_inputs/"), saved);
    assert!(server.objects("core/balance_inputs/").is_empty());
}

/// Model a lake with the optional raw table independently of the version
/// of the build CLI in this workspace. Keep all the original call indexes.
#[tokio::test(flavor = "multi_thread")]
async fn public_preimages_are_pinned_for_token_capture_and_replay_only() {
    use std::sync::Arc;

    use deltalake_core::arrow::array::{
        ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use deltalake_core::kernel::{DataType, StructField};
    use firehose_parquet::delta::{
        create_table, DeltaIdentity, BLOCK_TYPE_PROPERTY, CHAIN_PROPERTY, DESCRIPTOR_PROPERTY,
    };
    use fireparq_derive::testing::{date, FileSpec, Lake};

    const TABLE: &str = "keccak_preimages";
    let dir = Scratch::new();
    let inputs = dir.root("private");
    let payloads = payloads();
    build_payloads(
        &dir.lake(),
        dir.path(),
        &payloads,
        &Build::of_chain("mainnet"),
    )
    .await;
    let lake = Lake::new(dir.lake().dir());
    let blocks = lake.open("blocks").await;
    let properties = blocks.snapshot().unwrap().metadata().configuration();
    let identity = DeltaIdentity {
        descriptor: properties[DESCRIPTOR_PROPERTY].clone(),
        chain: properties[CHAIN_PROPERTY].clone(),
        block_type: properties[BLOCK_TYPE_PROPERTY].clone(),
        lane: None,
    };
    let columns = [
        ("block_num", DataType::LONG),
        ("block_number", DataType::LONG),
        ("block_id", DataType::STRING),
        ("timestamp", DataType::TIMESTAMP),
        ("tx_index", DataType::LONG),
        ("call_index", DataType::LONG),
        ("hash", DataType::STRING),
        ("preimage", DataType::STRING),
        ("date", DataType::DATE),
    ];
    create_table(
        lake.store().log_store(TABLE).unwrap(),
        TABLE,
        columns
            .iter()
            .map(|(name, ty)| StructField::new(*name, ty.clone(), false))
            .collect(),
        &identity,
    )
    .await
    .unwrap();
    let block = chain::decode(&payloads[0]);
    let mut rows = Vec::new();
    for tx in &block.transaction_traces {
        for call in &tx.calls {
            for (key, value) in &call.keccak_preimages {
                rows.push((
                    i64::from(tx.index),
                    i64::from(call.index),
                    format!("0x{key}"),
                    format!("0x{value}"),
                ));
            }
        }
    }
    rows.sort_unstable();
    let n = rows.len();
    assert!(n > 1);
    let height = || Arc::new(Int64Array::from(vec![FIRST; n])) as ArrayRef;
    let hash = firehose_parquet::encode::encode_hex(&block.hash);
    let data = RecordBatch::try_from_iter([
        ("block_num", height()),
        ("block_number", height()),
        (
            "block_id",
            Arc::new(StringArray::from(vec![hash.as_str(); n])),
        ),
        (
            "timestamp",
            Arc::new(
                TimestampMicrosecondArray::from(vec![1_790_280_203_000_000; n])
                    .with_timezone("UTC"),
            ),
        ),
        (
            "tx_index",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
        ),
        (
            "call_index",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ),
        (
            "hash",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.2))),
        ),
        (
            "preimage",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.3))),
        ),
    ])
    .unwrap();
    let day = date(DAY);
    // A declared but empty table cannot fall back to private preimages.
    let server = Firehose::start("mainnet", &payloads);
    let refused = capture(&dir, &inputs, &server).await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
    assert!(refused.stdout.contains("raw Keccak"), "{refused:?}");
    assert!(refused.of("date").is_empty());
    lake.append(
        TABLE,
        vec![FileSpec::part(day, data.clone()).row_groups(23)],
    )
    .await;
    capture(&dir, &inputs, &server).await.assert_ok();
    drop(server);

    let good = dir.root("public");
    derive_core(
        dir.path(),
        &dir.lake(),
        &good,
        &[
            "--balance-inputs",
            &inputs.url(),
            "--tables",
            "erc20_balances",
        ],
        &[],
    )
    .await
    .assert_ok();
    assert_eq!(
        DerivedTable::open(&good, "erc20_balances")
            .await
            .records_of(DAY),
        276
    );

    // Even one missing entry breaks the digest on offline replay.
    lake.replace(TABLE, day, vec![FileSpec::part(day, data.slice(1, n - 1))])
        .await;
    let refused = replay(&dir, &inputs, "erc20_balances").await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
    assert!(refused.stdout.contains("raw Keccak"), "{refused:?}");
    assert!(refused.of("date").is_empty());

    // A negative call index must also fail before publishing any token date.
    // A native-only run reads neither the table nor its columns.
    let mut bad = data.columns().to_vec();
    bad[5] = Arc::new(Int64Array::from(vec![-1; n]));
    let bad = RecordBatch::try_new(data.schema(), bad).unwrap();
    lake.replace(TABLE, day, vec![FileSpec::part(day, bad)])
        .await;
    let refused = replay(&dir, &inputs, "erc20_balances").await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
    assert!(refused.stdout.contains(TABLE), "{refused:?}");
    assert!(refused.of("date").is_empty());
    replay(&dir, &inputs, "native_balances").await.assert_ok();
}
