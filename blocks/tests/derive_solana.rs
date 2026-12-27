//! Build a real seven-table Solana Raw lake on loopback, stop the upstream,
//! then exercise both derived snapshots and read only their active Delta files.

mod common;

#[path = "derive_solana/incremental.rs"]
mod incremental;

#[path = "derive_solana/pool_index.rs"]
mod pool_index;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use arrow::array::{
    Array, BooleanArray, Decimal128Array, Int32Array, ListArray, RecordBatch, StringArray,
};
use common::derive::{Bucket, Root};
use common::{delta_batches, delta_counts, delta_read, delta_tables, int64, open_local};
use firehose_parquet::encode::{decode_base58, encode_base58};
use firehose_protos::{firehose, solana as sol};
use prost::Message;
use serde_json::{json, Value};
use std::{path::Path, process::Output, time::Duration};
use tokio::process::Command;
use tonic::codegen::{http, BoxFuture, Service};

const CHAIN: &str = "solana-mainnet-beta";
const TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const SWAP: &str = "SwaPpA9LAaLfeLi3a68M4DjnLqgtticKg6CnyNwgAC8";
const TIME: i64 = 1_700_000_000;

fn transaction(
    tag: u8,
    program: &str,
    accounts: Vec<Vec<u8>>,
    order: Vec<u8>,
    data: Vec<u8>,
) -> sol::ConfirmedTransaction {
    let mut keys = vec![vec![240; 32], decode_base58(program).unwrap()];
    keys.extend(accounts);
    let mut post_balances = vec![100_000; keys.len()];
    post_balances[0] -= 5_000;
    sol::ConfirmedTransaction {
        meta: Some(sol::TransactionStatusMeta {
            fee: 5_000,
            pre_balances: vec![100_000; keys.len()],
            post_balances,
            log_messages: vec![
                format!("Program {program} invoke [1]"),
                format!("Program {program} success"),
            ],
            ..Default::default()
        }),
        transaction: Some(sol::Transaction {
            signatures: vec![vec![tag; 64].into()],
            message: Some(sol::Message {
                header: Some(sol::MessageHeader {
                    num_required_signatures: 1,
                    ..Default::default()
                }),
                account_keys: keys.into_iter().map(Into::into).collect(),
                recent_blockhash: vec![9; 32].into(),
                instructions: vec![sol::CompiledInstruction {
                    program_id_index: 1,
                    accounts: order.into(),
                    data: data.into(),
                }],
                ..Default::default()
            }),
        }),
    }
}

fn balance(account_index: u32, mint: u8, units: u64) -> sol::TokenBalance {
    sol::TokenBalance {
        account_index,
        mint: encode_base58(&[mint; 32]),
        owner: encode_base58(&[240; 32]),
        program_id: TOKEN.into(),
        ui_token_amount: Some(sol::UiTokenAmount {
            amount: units.to_string(),
            ..Default::default()
        }),
    }
}

fn block() -> sol::Block {
    // VoteInstruction::Vote, one slot, hash and no timestamp. Filtering this
    // row must not renumber the transactions that follow it.
    let mut data = 2u32.to_le_bytes().to_vec();
    data.extend(1u64.to_le_bytes());
    data.extend(41u64.to_le_bytes());
    data.extend([0; 33]);
    let vote = transaction(
        1,
        "Vote111111111111111111111111111111111111111",
        vec![],
        vec![0],
        data,
    );

    let mut transfer = 2u32.to_le_bytes().to_vec();
    transfer.extend(42u64.to_le_bytes());
    let native = |tag| {
        transaction(
            tag,
            "11111111111111111111111111111111",
            vec![vec![7; 32]],
            vec![0, 2],
            transfer.clone(),
        )
    };
    let mut paid = native(2);
    let meta = paid.meta.as_mut().unwrap();
    meta.post_balances = vec![94_958, 100_000, 100_042];
    let mut failed = native(3);
    let meta = failed.meta.as_mut().unwrap();
    meta.err = Some(sol::TransactionError {
        err: vec![1].into(),
    });
    meta.log_messages.clear();

    // Canonical SPL Token Swap initialize: eight fee parameters, constant
    // product curve and its padding. Only the vault snapshots reveal mints.
    let mut init = vec![0];
    for fee in [25u64, 10_000, 5, 10_000, 0, 1, 20, 100] {
        init.extend(fee.to_le_bytes());
    }
    init.extend([0; 33]);
    let mut accounts: Vec<_> = (10..17).map(|i| vec![i; 32]).collect();
    accounts.push(decode_base58(TOKEN).unwrap());
    let mut pool = transaction(4, SWAP, accounts, (2..10).collect(), init);
    pool.meta.as_mut().unwrap().post_token_balances =
        vec![balance(4, 30, 400), balance(5, 31, 500)];

    // The instruction names the same pool but carries a minimum output.
    // Without execution evidence this must remain an excluded candidate.
    let mut data = vec![1];
    data.extend(500u64.to_le_bytes());
    data.extend(450u64.to_le_bytes());
    let accounts = [10, 11, 17, 18, 12, 13, 19, 14, 15]
        .into_iter()
        .map(|i| vec![i; 32])
        .collect();
    let mut swap = transaction(5, SWAP, accounts, (2..11).collect(), data);
    swap.meta.as_mut().unwrap().pre_token_balances = vec![balance(5, 30, 900), balance(8, 31, 100)];

    let mut data = vec![3]; // SPL Token Transfer
    data.extend(9u64.to_le_bytes());
    let mut spl = transaction(
        6,
        TOKEN,
        vec![vec![18; 32], vec![19; 32]],
        vec![2, 3, 0],
        data,
    );
    let meta = spl.meta.as_mut().unwrap();
    meta.pre_token_balances = vec![balance(2, 30, 15), balance(3, 30, 0)];
    meta.post_token_balances = vec![balance(2, 30, 6), balance(3, 30, 9)];

    sol::Block {
        slot: 42,
        parent_slot: 41,
        blockhash: encode_base58(&[42; 32]),
        previous_blockhash: encode_base58(&[41; 32]),
        block_time: Some(sol::UnixTimestamp { timestamp: TIME }),
        block_height: Some(sol::BlockHeight { block_height: 40 }),
        transactions: vec![vote, paid, failed, pool, swap, spl],
        block_producer_time_nanos: Some(u64::MAX),
        rewards: [5, 6, 7, -17]
            .into_iter()
            .map(|reward_type| sol::Reward {
                pubkey: encode_base58(&[55; 32]),
                reward_type,
                ..Default::default()
            })
            .collect(),
    }
}

// The shared derive mock constructs Ethereum block metadata. Here the
// loopback endpoint serves finalized sf.solana.type.v1.Block fixtures.
#[derive(Clone)]
struct Info;
impl tonic::server::UnaryService<firehose::InfoRequest> for Info {
    type Response = firehose::InfoResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
    fn call(&mut self, _: tonic::Request<firehose::InfoRequest>) -> Self::Future {
        Box::pin(async {
            Ok(tonic::Response::new(firehose::InfoResponse {
                chain_name: CHAIN.into(),
                first_streamable_block_num: 42,
                ..Default::default()
            }))
        })
    }
}

#[derive(Clone)]
struct Stream(Vec<sol::Block>);

fn response(block: &sol::Block) -> firehose::Response {
    firehose::Response {
        step: 3,
        cursor: format!("final-{}", block.slot),
        metadata: Some(firehose::BlockMetadata {
            num: block.slot,
            parent_num: block.parent_slot,
            lib_num: block.slot,
            id: block.blockhash.clone(),
            parent_id: block.previous_blockhash.clone(),
            time: Some(prost_types::Timestamp {
                seconds: block.block_time.as_ref().unwrap().timestamp,
                nanos: 0,
            }),
            ..Default::default()
        }),
        block: Some(prost_types::Any {
            type_url: "type.googleapis.com/sf.solana.type.v1.Block".into(),
            value: block.encode_to_vec(),
        }),
    }
}

impl tonic::server::ServerStreamingService<firehose::Request> for Stream {
    type Response = firehose::Response;
    type ResponseStream =
        futures::stream::Iter<std::vec::IntoIter<Result<Self::Response, tonic::Status>>>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<firehose::Request>) -> Self::Future {
        let request = request.into_inner();
        assert!(request.final_blocks_only);
        let first = self.0.first().unwrap();
        if request.cursor.is_empty() {
            assert_eq!(request.start_block_num, first.slot as i64);
        } else {
            assert_eq!(request.cursor, format!("final-{}", first.parent_slot));
        }
        assert_eq!(request.stop_block_num, self.0.last().unwrap().slot);
        let responses = self.0.iter().map(|b| Ok(response(b))).collect::<Vec<_>>();
        Box::pin(async move { Ok(tonic::Response::new(futures::stream::iter(responses))) })
    }
}

macro_rules! service {
    ($ty:ty, $name:literal, $method:ident) => {
        impl tonic::server::NamedService for $ty {
            const NAME: &'static str = $name;
        }
        impl Service<http::Request<tonic::body::Body>> for $ty {
            type Response = http::Response<tonic::body::Body>;
            type Error = std::convert::Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;
            fn poll_ready(
                &mut self,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
                let service = self.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                    Ok(grpc.$method(service, request).await)
                })
            }
        }
    };
}
service!(Info, "sf.firehose.v2.EndpointInfo", unary);
service!(Stream, "sf.firehose.v2.Stream", server_streaming);

async fn run(cwd: &Path, raw: &Root, args: &[&str]) -> Output {
    tokio::time::timeout(
        Duration::from_secs(90),
        Command::new(env!("CARGO_BIN_EXE_fireparq"))
            .kill_on_drop(true)
            .current_dir(cwd)
            .env_clear()
            .envs(raw.env())
            .args(args)
            .output(),
    )
    .await
    .expect("fireparq timed out")
    .unwrap()
}

async fn build(cwd: &Path, raw: &Root) {
    build_range(cwd, raw, 42, vec![block()]).await;
}

async fn build_range(cwd: &Path, raw: &Root, origin: u64, blocks: Vec<sol::Block>) {
    ingest_range(cwd, raw, origin, blocks, &["build"]).await;
}

async fn ingest_range(
    cwd: &Path,
    raw: &Root,
    origin: u64,
    blocks: Vec<sol::Block>,
    command: &[&str],
) {
    let stop = blocks.last().unwrap().slot + 1;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(socket, _)| socket), listener))
    });
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(Info)
            .add_service(Stream(blocks))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let result = run(
        cwd,
        raw,
        &[
            command,
            &[
                "--endpoint",
                &endpoint,
                "--network",
                CHAIN,
                "--block-type",
                "solana",
                "--start-block",
                &origin.to_string(),
                "--stop-block",
                &stop.to_string(),
                "--without-votes",
                "--include-failed-transactions",
                "--final-blocks-only=true",
                "--output",
                &raw.url(),
            ],
        ]
        .concat(),
    )
    .await;
    server.abort();
    let _ = server.await;
    assert!(result.status.success(), "{result:?}");
}

async fn batch(root: &Path, table: &str) -> RecordBatch {
    let read = delta_read(&open_local(root, table).await).await;
    let batches = delta_batches(&root.join(table), &read);
    assert_eq!(batches.len(), 1, "{table}");
    assert_eq!(batches[0].0, "2023-11-14");
    batches.into_iter().next().unwrap().1
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

async fn derive_both(cwd: &Path, raw: &Root) {
    let core = cwd.join("core");
    let protocols = cwd.join("protocols");
    let mut digest = None;
    for (tier, output, expected) in [
        (
            "core",
            &core,
            json!({"native_balances":31,"spl_balances":6,"native_transfers":1,"spl_transfers":1}),
        ),
        (
            "protocols",
            &protocols,
            json!({"pool_creations":1,"pools":1,"pool_assets":2,"swap_candidates":1,"swaps":0}),
        ),
    ] {
        let result = run(
            cwd,
            raw,
            &[
                "derive",
                "solana",
                tier,
                "--source",
                &raw.url(),
                "--output",
                output.to_str().unwrap(),
            ],
        )
        .await;
        assert!(result.status.success(), "{result:?}");
        let manifest: Value =
            serde_json::from_slice(&std::fs::read(output.join("snapshot.json")).unwrap()).unwrap();
        assert_eq!(manifest["rows"], expected);
        assert_eq!(manifest["blocks"], 1);
        assert_eq!(
            manifest["sources"][0]["tables"].as_object().unwrap().len(),
            7
        );
        if let Some(previous) = digest.replace(manifest["sources_sha256"].clone()) {
            assert_eq!(previous, manifest["sources_sha256"]);
        }
        assert_eq!(
            json!(delta_counts(output, &delta_tables(output)).await),
            expected
        );
    }
    let transfers = batch(&core, "native_transfers").await;
    assert_eq!(int64(&transfers, "transaction_index").value(0), 1);
    assert!(column::<BooleanArray>(&transfers, "transfer_success").value(0));
    assert_eq!(column::<Decimal128Array>(&transfers, "amount").value(0), 42);
    let native = batch(&core, "native_balances").await;
    let i = (0..native.num_rows())
        .find(|&i| {
            int64(&native, "transaction_index").value(i) == 2
                && int64(&native, "account_index").value(i) == 0
        })
        .unwrap();
    assert!(!column::<BooleanArray>(&native, "transaction_success").value(i));
    assert_eq!(
        column::<Decimal128Array>(&native, "post_amount").value(i),
        95_000
    );
    let pools = batch(&protocols, "pools").await;
    assert_eq!(int64(&pools, "transaction_index").value(0), 3);
    // SPL Token Swap declares no signed creator in this layout.
    assert!(column::<StringArray>(&pools, "initiator").is_null(0));
    assert_eq!(
        column::<StringArray>(&pools, "fee_payer").value(0),
        encode_base58(&[240; 32])
    );
    let assets = column::<ListArray>(&pools, "assets").value(0);
    let mints = assets.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(mints.value(0), encode_base58(&[30; 32]));
    assert_eq!(mints.value(1), encode_base58(&[31; 32]));
    let candidate = batch(&protocols, "swap_candidates").await;
    assert_eq!(int64(&candidate, "transaction_index").value(0), 4);
    assert_eq!(
        column::<StringArray>(&candidate, "exclusion_reason").value(0),
        "unverified_context"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derive_both_solana_tiers_from_read_only_s3() {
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
    // Build at the original S3 location so descriptor validation exercises
    // the service, bucket and prefix binding. Firehose stops before derive.
    build(&cwd, &raw).await;
    let before = server.objects("");
    let mark = server.log().len();
    derive_both(&cwd, &raw).await;
    pool_index::check_s3(&cwd, &raw).await;
    let requests = server.log().split_off(mark);
    assert!(requests.iter().any(|r| s3::is_data_part(&r.key)));
    for request in requests {
        assert!(
            matches!(request.method.as_str(), "GET" | "HEAD"),
            "{request:?}"
        );
        let path = request.prefix.as_deref().unwrap_or(&request.key);
        assert!(
            path.starts_with("raw/") && (path.contains("/_delta_log") || s3::is_data_part(path)),
            "unexpected read outside Raw Delta logs and parts: {path}"
        );
    }
    assert_eq!(server.objects(""), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derive_both_solana_tiers_offline_and_refuse_overwrites() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let raw = Root::local(&cwd.join("raw"));
    let core = cwd.join("core");
    build(&cwd, &raw).await;
    assert_eq!(delta_tables(raw.dir()).len(), 7);
    assert!(!raw.dir().join("vote_transactions").exists());
    let blocks = batch(raw.dir(), "blocks").await;
    let nanos = column::<Decimal128Array>(&blocks, "block_producer_time_nanos");
    assert_eq!(nanos.value(0), i128::from(u64::MAX));
    let rewards = batch(raw.dir(), "rewards").await;
    let codes = column::<Int32Array>(&rewards, "reward_type_code");
    let labels = column::<StringArray>(&rewards, "reward_type");
    let mut observed = codes.iter().zip(labels.iter()).collect::<Vec<_>>();
    observed.sort_unstable();
    assert_eq!(
        observed,
        [
            (Some(-17), Some("UNKNOWN")),
            (Some(5), Some("DeactivatedStake")),
            (Some(6), Some("VATDebit")),
            (Some(7), Some("BlockRevenueSharing")),
        ]
    );
    derive_both(&cwd, &raw).await;
    let raw_path = raw.dir().to_str().unwrap();

    let rejected = cwd.join("rejected");
    let overlap = run(
        &cwd,
        &raw,
        &[
            "derive",
            "solana",
            "protocols",
            "--source",
            raw_path,
            "--additional-source",
            raw_path,
            "--output",
            rejected.to_str().unwrap(),
        ],
    )
    .await;
    assert!(!overlap.status.success());
    assert!(
        String::from_utf8_lossy(&overlap.stdout).contains("overlap"),
        "{overlap:?}"
    );
    assert!(!rejected.exists());
    let before = std::fs::read(core.join("snapshot.json")).unwrap();
    let occupied = run(
        &cwd,
        &raw,
        &[
            "derive",
            "solana",
            "protocols",
            "--source",
            raw_path,
            "--output",
            core.to_str().unwrap(),
        ],
    )
    .await;
    assert!(!occupied.status.success());
    assert_eq!(std::fs::read(core.join("snapshot.json")).unwrap(), before);
    assert!(!core.join("swaps").exists());
}
