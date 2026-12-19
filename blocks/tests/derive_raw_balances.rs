//! Exercise the raw v2 balance reader through the real build and derive
//! commands. Only the reference run gets a loopback Firehose endpoint.
//! Compare every output column, including the block identity, time and date.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use std::sync::Arc;

use common::derive::{
    assert_rows, build_payloads, chain, derive_core, firehose::Firehose, Bucket, Build,
    DerivedTable, ProtoChain, Root, Run, Scratch, U256_MAX,
};
use deltalake_core::arrow::array::{RecordBatch, StringArray};
use firehose_protos::eth;
use fireparq_derive::testing::{date, FileSpec, Lake};
use serde_json::json;
use sha2::{Digest, Sha256};

const BOTH: &str = "native_balances,erc20_balances";
const NATIVE: &str = "native_balances";
const ERC20: &str = "erc20_balances";
const FIRST: i64 = 26_049_575;
const DAY: &str = "2026-09-24";

/// A real block, an empty one, and a block with two system calls sharing
/// the same producer index. Only the first call persists. A later block
/// change brings its account back to zero, which must still be emitted.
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
    let max = || {
        Some(eth::BigInt {
            bytes: vec![0xff; 32].into(),
        })
    };
    let change = |address: u8, ordinal, old_value, new_value| eth::BalanceChange {
        address: vec![address; 20].into(),
        ordinal,
        reason: eth::balance_change::Reason::Transfer as i32,
        old_value,
        new_value,
    };
    last.system_calls[0].balance_changes = vec![change(0x11, 2, None, max())];
    last.system_calls.push(eth::Call {
        state_reverted: true,
        balance_changes: vec![change(0x22, 3, None, max())],
        ..last.system_calls[0].clone()
    });
    last.balance_changes = vec![change(0x11, 4, max(), None), change(0x33, 5, None, max())];
    [first, chain::payload(&empty), chain::payload(&last)]
}

async fn offline(dir: &Scratch, output: &Root, tables: &str) -> Run {
    derive_core(dir.path(), &dir.lake(), output, &["--tables", tables], &[]).await
}

async fn assert_refused(dir: &Scratch, table: &str) {
    let run = offline(dir, &dir.core(), table).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    assert!(run.of("date").is_empty(), "{run:?}");
    if DerivedTable::exists(&dir.core(), table).await {
        let output = DerivedTable::open(&dir.core(), table).await;
        assert!(output.files.is_empty());
        assert!(output.progress.is_empty());
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Genesis {
    chain: String,
    sha256: String,
    block_id: String,
    header_seconds: Option<i64>,
    lake_seconds: i64,
    day: String,
    native_rows: usize,
    first_native_amount: Option<String>,
    erc20_rows: usize,
}

#[tokio::test(flavor = "multi_thread")]
async fn genesis_alone_matches_both_replay_paths() {
    let fixtures =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/evm-genesis");
    let cases: Vec<Genesis> =
        serde_json::from_str(include_str!("fixtures/evm-genesis/expected.json")).unwrap();
    // Adding a capture without its expectations must fail the suite.
    let mut files: Vec<_> = std::fs::read_dir(&fixtures)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".pb.zst"))
        .collect();
    let mut expected: Vec<_> = cases
        .iter()
        .map(|c| format!("{}.pb.zst", c.chain))
        .collect();
    files.sort();
    expected.sort();
    assert!(!cases.is_empty());
    assert_eq!(files, expected);
    for case in cases {
        let path = fixtures.join(format!("{}.pb.zst", case.chain));
        let blocks = [zstd::decode_all(std::fs::File::open(&path).unwrap()).unwrap()];
        assert_eq!(
            hex::encode(Sha256::digest(&blocks[0])),
            case.sha256,
            "{path:?}"
        );
        assert_genesis(&case, &blocks).await;

        // Also exercise an absent Ethereum clock without changing the capture.
        if case.chain == "mainnet" {
            let mut missing = chain::decode(&blocks[0]);
            missing.header.as_mut().unwrap().timestamp = None;
            let absent = Genesis {
                header_seconds: None,
                ..case
            };
            assert_genesis(&absent, &[chain::payload(&missing)]).await;
        }
    }
}

async fn assert_genesis(case: &Genesis, blocks: &[Vec<u8>; 1]) {
    let dir = Scratch::new();
    let chain = &case.chain;
    let micros = case.lake_seconds * 1_000_000;
    // No second block to supply a lookahead timestamp.
    build_payloads(&dir.lake(), dir.path(), blocks, &Build::of_chain(chain)).await;
    let raw = DerivedTable::open(&dir.lake(), "blocks").await.rows().await;
    assert_eq!(raw.len(), 1, "{chain}");
    let block = raw.object(0);
    assert_eq!(block["block_num"], 0, "{chain}");
    assert_eq!(block["block_id"], case.block_id, "{chain}");
    assert_eq!(
        block["header_timestamp_seconds"],
        json!(case.header_seconds),
        "{chain}"
    );
    assert_eq!(
        block["header_timestamp_nanos"],
        json!(case.header_seconds.map(|_| 0)),
        "{chain}"
    );
    assert_eq!(block["timestamp"], micros, "{chain}");
    assert_eq!(block["date"], case.day, "{chain}");

    let server = Firehose::start(chain, blocks);
    let direct = dir.root("direct");
    derive_core(
        dir.path(),
        &dir.lake(),
        &direct,
        &["--tables", BOTH, "--balances-endpoint", &server.endpoint],
        &[],
    )
    .await
    .assert_ok();
    assert_eq!(server.requests(), 1, "{chain}");
    drop(server);
    let replay = offline(&dir, &dir.core(), BOTH).await;
    replay.assert_ok();
    for (table, count) in [(NATIVE, case.native_rows), (ERC20, case.erc20_rows)] {
        let context = format!("{chain} {table}");
        let actual = DerivedTable::open(&dir.core(), table).await;
        let expected = DerivedTable::open(&direct, table).await;
        assert_eq!(actual.progress, expected.progress, "{context}");
        let (_, head, low, first) = actual.progress.expect_all();
        assert_eq!((first, head, &low), (0, 0, &case.day), "{context}");
        assert_eq!(
            replay.table(table)["backfill_remaining_dates"],
            0,
            "{context}"
        );
        let rows = actual.rows().await;
        assert_rows(&rows, &expected.rows().await, &context);
        assert_eq!(rows.len(), count, "{context}");
        for i in 0..rows.len() {
            assert_eq!(rows.value(i, "block_num"), 0, "{context}");
            assert_eq!(rows.value(i, "block_id"), &case.block_id, "{context}");
            assert_eq!(rows.value(i, "timestamp"), micros, "{context}");
            assert_eq!(rows.value(i, "date"), &case.day, "{context}");
        }
        if table == NATIVE {
            let first = (!rows.is_empty()).then(|| rows.value(0, "amount").as_str().unwrap());
            assert_eq!(first, case.first_native_amount.as_deref(), "{context}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_replay_matches_extended_across_compaction_append_and_idle_resume() {
    let dir = Scratch::new();
    let blocks = payloads();
    let how = Build::of_chain("mainnet");
    build_payloads(&dir.lake(), dir.path(), &blocks[..1], &how).await;
    offline(&dir, &dir.core(), BOTH).await.assert_ok();
    for table in [NATIVE, ERC20] {
        let first = DerivedTable::open(&dir.core(), table).await;
        assert_eq!(first.progress.head, Some(FIRST));
        assert!(first.records_of(DAY) > 0, "{table}");
    }

    build_payloads(&dir.lake(), dir.path(), &blocks, &how).await;
    let server = Firehose::start("mainnet", &blocks);
    let direct = dir.root("direct");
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

    // A file can overlap already committed blocks. Other tables keep
    // different file boundaries and some lack rows for entire blocks.
    let lake = Lake::new(dir.lake().dir());
    for table in ["blocks", "system_calls"] {
        lake.compact(table, date(DAY)).await;
    }
    offline(&dir, &dir.core(), BOTH).await.assert_ok();
    let idle = offline(&dir, &dir.core(), BOTH).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty(), "{idle:?}");
    for table in [NATIVE, ERC20] {
        let actual = DerivedTable::open(&dir.core(), table).await;
        let expected = DerivedTable::open(&direct, table).await;
        assert_eq!(actual.progress, expected.progress);
        assert_eq!(actual.progress.head, Some(FIRST + 2));
        let rows = actual.rows().await;
        assert_rows(&rows, &expected.rows().await, table);
        if table == NATIVE {
            let last = rows.in_blocks(FIRST as u64 + 2, FIRST as u64 + 2);
            assert_eq!(last.column("amount"), vec![json!("0"), json!(U256_MAX)]);
        }
        // A fresh replay from the compacted lake reads just one projection.
        let single = dir.root(&format!("only-{table}"));
        offline(&dir, &single, table).await.assert_ok();
        let replay = DerivedTable::open(&single, table).await;
        assert_rows(&replay.rows().await, &rows, table);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zero_call_op_post_exec_refuses_the_same_block_without_committing_the_date() {
    let [first, empty, _] = payloads();
    // The first block emits both balances. An OP post-execution trace
    // without calls in its successor must not publish that partial date.
    let mut last = chain::decode(&empty);
    last.transaction_traces.push(eth::TransactionTrace {
        hash: vec![7; 32].into(),
        r#type: 125, // TRX_TYPE_OPTIMISM_POST_EXEC
        status: eth::TransactionTraceStatus::Succeeded as i32,
        ..Default::default()
    });
    assert_refused_like_firehose("base", first, last).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_gas_ordinal_can_veto_a_failed_set_code_boundary() {
    let [first, empty, _] = payloads();
    let mut last = chain::decode(&empty);
    last.ver = 3;
    let sender = vec![0xa; 20];
    let authority = vec![0xb; 20];
    // Missing root begin. The sender's nonce at 2 and the authorization's
    // nonce and code clear at 3 and 4 imply a candidate boundary of 5.
    last.transaction_traces.push(eth::TransactionTrace {
        hash: vec![7; 32].into(),
        from: sender.clone().into(),
        r#type: eth::transaction_trace::Type::TrxTypeSetCode as i32,
        status: eth::TransactionTraceStatus::Reverted as i32,
        begin_ordinal: 1,
        end_ordinal: 21,
        set_code_authorizations: vec![eth::SetCodeAuthorization {
            authority: Some(authority.clone().into()),
            nonce: 3,
            address: vec![0; 20].into(),
            ..Default::default()
        }],
        calls: vec![
            eth::Call {
                state_reverted: true,
                end_ordinal: 20,
                nonce_changes: vec![
                    eth::NonceChange {
                        address: sender.into(),
                        ordinal: 2,
                        old_value: 0,
                        new_value: 1,
                    },
                    eth::NonceChange {
                        address: authority.clone().into(),
                        ordinal: 3,
                        old_value: 3,
                        new_value: 4,
                    },
                ],
                code_changes: vec![eth::CodeChange {
                    address: authority.into(),
                    ordinal: 4,
                    old_hash: vec![1; 32].into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            eth::Call {
                index: 1,
                depth: 1,
                state_reverted: true,
                begin_ordinal: 8,
                end_ordinal: 12,
                gas_changes: vec![eth::GasChange {
                    ordinal: 9,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    });

    let dir = Scratch::new();
    build_payloads(
        &dir.lake(),
        dir.path(),
        &[first.clone(), chain::payload(&last)],
        &Build::of_chain("mainnet"),
    )
    .await;
    let tables = common::delta_tables(dir.lake().dir());
    assert!(!tables.iter().any(|s| s.ends_with("gas_changes")));
    offline(&dir, &dir.core(), BOTH).await.assert_ok();

    // Changing only a reverted child's gas ordinal occupies the inferred
    // boundary. Dropping that evidence would incorrectly publish the date.
    last.transaction_traces[0].calls[1].gas_changes[0].ordinal = 5;
    assert_refused_like_firehose("mainnet", first, last).await;
}

async fn assert_refused_like_firehose(network: &str, first: Vec<u8>, last: eth::Block) {
    let dir = Scratch::new();
    let blocks = [first, chain::payload(&last)];
    build_payloads(&dir.lake(), dir.path(), &blocks, &Build::of_chain(network)).await;
    let direct = dir.root("direct");
    let raw = dir.core();
    let server = Firehose::start(network, &blocks);
    // Run individually so a refusal by one projector cannot mask the other.
    for table in [NATIVE, ERC20] {
        let reference = derive_core(
            dir.path(),
            &dir.lake(),
            &direct,
            &["--tables", table, "--balances-endpoint", &server.endpoint],
            &[],
        )
        .await;
        let replay = offline(&dir, &raw, table).await;
        for (run, root) in [(reference, &direct), (replay, &raw)] {
            assert_eq!(run.status, Some(1), "{run:?}");
            assert!(run.of("date").is_empty(), "{run:?}");
            let failures = run.of("date_error");
            assert_eq!(failures.len(), 1, "{run:?}");
            assert_eq!(
                failures[0]["error"],
                format!(
                    "Extended block replay: {table} projection refused block {}",
                    last.number
                ),
                "{run:?}"
            );
            if DerivedTable::exists(root, table).await {
                let output = DerivedTable::open(root, table).await;
                assert!(output.files.is_empty());
                assert!(output.progress.is_empty());
            }
        }
    }
    assert_eq!(server.requests(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_set_code_evidence_is_never_read_as_an_empty_list() {
    let dir = Scratch::new();
    let lake = Lake::new(dir.lake().dir());
    let day = date(DAY);
    build_payloads(
        &dir.lake(),
        dir.path(),
        &[chain::mainnet_26049575()],
        &Build::of_chain("mainnet"),
    )
    .await;
    // Earlier raw v2 calls had no ordinal list. Refuse that layout even
    // on dates whose calls would all have empty lists after a rebuild.
    let mut calls = lake.rows("calls", day).await;
    calls.remove_column(calls.schema().index_of("set_code_gas_ordinals").unwrap());
    lake.replace("calls", day, vec![FileSpec::tagged(day, calls)])
        .await;
    for table in [NATIVE, ERC20] {
        assert_refused(&dir, table).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_from_a_different_block_cannot_publish_a_balance_date() {
    let dir = Scratch::new();
    let lake = Lake::new(dir.lake().dir());
    let day = date(DAY);
    build_payloads(
        &dir.lake(),
        dir.path(),
        &payloads(),
        &Build::of_chain("mainnet"),
    )
    .await;
    // Corrupt only the final block. Earlier observations must not advance
    // the watermark or become visible, even with the same block number.
    let table = "system_balance_changes";
    let data = lake.rows(table, day).await;
    let mut columns = data.columns().to_vec();
    let index = data.schema().index_of("block_id").unwrap();
    let ids = columns[index]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let wrong = format!("0x{}", "ee".repeat(32));
    columns[index] = Arc::new(StringArray::from_iter(ids.iter().enumerate().map(
        |(i, id)| {
            if i + 1 == data.num_rows() {
                Some(wrong.as_str())
            } else {
                id
            }
        },
    )));
    let corrupt = RecordBatch::try_new(data.schema(), columns).unwrap();
    lake.replace(table, day, vec![FileSpec::tagged(day, corrupt)])
        .await;
    assert_refused(&dir, NATIVE).await;
    lake.replace(table, day, vec![FileSpec::tagged(day, data)])
        .await;
    offline(&dir, &dir.core(), NATIVE).await.assert_ok();
    let output = DerivedTable::open(&dir.core(), NATIVE).await;
    assert_eq!(output.progress.head, Some(FIRST + 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn native_only_skips_preimages_and_missing_token_inputs_cannot_publish() {
    let dir = Scratch::new();
    let lake = Lake::new(dir.lake().dir());
    build_payloads(
        &dir.lake(),
        dir.path(),
        &[chain::mainnet_26049575()],
        &Build::of_chain("mainnet"),
    )
    .await;
    let files = lake.active("keccak_preimages").await;
    lake.delete("keccak_preimages", &files[0]);
    offline(&dir, &dir.core(), NATIVE).await.assert_ok();
    let native = DerivedTable::open(&dir.core(), NATIVE).await;
    assert_eq!(native.records_of(DAY), 250);
    assert_refused(&dir, ERC20).await;
    assert_eq!(
        DerivedTable::open(&dir.core(), NATIVE).await.version,
        native.version
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_s3_reads_block_level_code_removal_without_writing_any_inputs() {
    let dir = Scratch::new();
    let s3 = s3::Server::start(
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
    let bucket = Bucket::new("derive", &s3.endpoint, &s3.ca_file);
    let lake = Root::s3(&bucket, "lake");
    let core = Root::s3(&bucket, "core");
    // This contract supplies the first ERC-20 row in the original fixture.
    // Substreams suppresses a token if its code was removed in the block.
    // Replaying only transaction-scoped changes would leak its old balances.
    let token = "0x0000000000c5dc95539589fbd24be07c6c14eca4";
    let mut block = chain::decode(&chain::mainnet_26049575());
    block.code_changes.push(eth::CodeChange {
        address: hex::decode(&token[2..]).unwrap().into(),
        old_hash: vec![1; 32].into(),
        new_hash: vec![0; 32].into(),
        ordinal: 1_000_000,
        ..Default::default()
    });
    build_payloads(
        &lake,
        dir.path(),
        &[chain::payload(&block)],
        &Build::of_chain("mainnet"),
    )
    .await;
    let before = s3.objects("lake/");
    derive_core(dir.path(), &lake, &core, &["--tables", BOTH], &[])
        .await
        .assert_ok();
    for table in [NATIVE, ERC20] {
        let output = DerivedTable::open(&core, table).await;
        assert_eq!(output.progress.head, Some(FIRST));
        assert!(output.records_of(DAY) > 0);
        if table == ERC20 {
            assert!(!output
                .rows()
                .await
                .column("contract_address")
                .contains(&json!(token)));
        }
    }
    assert_eq!(s3.objects("lake/"), before);
    assert!(s3.objects("core/balance_inputs/").is_empty());
}

/// Synthetic, inactive market at a declared activation boundary. A failure in
/// the last block must leave neither the clock nor a valid-looking first date.
#[tokio::test(flavor = "multi_thread")]
async fn lending_is_a_single_isolated_hash_pinned_snapshot() {
    use common::derive::derive_job;
    let dir = Scratch::new();
    let chain = ProtoChain::new(DAY, 1000, 2).empty(1000..=1001);
    let mut blocks = Vec::new();
    for height in 1000..=1001 {
        let mut b = chain.block(height);
        b.ver = 5;
        b.header.as_mut().unwrap().state_root = vec![2; 32].into();
        b.system_calls.clear();
        blocks.push(b);
    }
    let input: Vec<_> = blocks.iter().map(chain::payload).collect();
    build_payloads(&dir.lake(), dir.path(), &input, &Build::of_chain("eth")).await;
    let mut manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../docs/examples/lending/ceth.json")).unwrap();
    let hex = |b: &[u8]| format!("0x{}", hex::encode(b));
    let parent = hex(&blocks[0].header.as_ref().unwrap().parent_hash);
    let hashes: Vec<_> = blocks.iter().map(|b| hex(&b.hash)).collect();
    manifest["first_block"] = json!(1000);
    manifest["parameters"]["markets"][0]["activation_block"] = json!(1000);
    manifest["parent_hash"] = json!(parent);
    manifest["block_hashes"] = json!([hashes[0], hex(&[9; 32])]);
    let path = dir.path().join("window.json");
    let lake = dir.lake();
    let out = dir.root("lending");
    let args = ["--qualification", path.to_str().unwrap()];
    let run = || derive_job("lending", dir.path(), &lake, &out, &args, &[]);
    std::fs::write(&path, manifest.to_string()).unwrap();
    let refused = run().await;
    assert_eq!(refused.status, Some(1), "{refused:?}");
    assert!(
        refused.of("failed")[0]["message"]
            .as_str()
            .unwrap()
            .contains("1001"),
        "{refused:?}"
    );
    assert!(!out.dir().exists());
    manifest["block_hashes"] = json!(hashes);
    std::fs::write(&path, manifest.to_string()).unwrap();
    let good = run().await;
    good.assert_ok();
    let counts = &good.of("done")[0]["rows"];
    assert_eq!(counts["lending_clocks"], 2);
    assert_eq!(counts["lending_holder_basis"], 0);
    assert_eq!(counts["lending_global_state"], 1);
    for table in counts.as_object().unwrap().keys() {
        assert!(DerivedTable::exists(&out, table).await);
    }
    assert_eq!(run().await.status, Some(1));
    assert!(!dir.core().dir().exists());
}
