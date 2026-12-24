//! Ordered Solana readers through the CLI, a sparse loopback Firehose and local Delta.

mod common;

use arrow::array::RecordBatch;
use common::{delta_batches, delta_read, int64, open_local};
use firehose_parquet::{
    durable_state::{ControlKey, CONTROL_DIRECTORY},
    encode::{encode_base58, encode_hex_no_prefix},
};
use firehose_protos::{firehose, solana as sol};
use prost::Message;
use serde_json::Value;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{process::Command, sync::Notify};
use tonic::codegen::{http, BoxFuture, Service};

const CHAIN: &str = "solana-mainnet-beta";
const JAN_1: i64 = 1_609_459_200;
// A completely empty [46,50) window, then missing times and a UTC date reversal.
const BLOCKS: [(u64, u64, Option<i64>); 6] = [
    (42, 41, Some(JAN_1)),
    (43, 42, None),
    (50, 43, None),
    (52, 50, Some(JAN_1 - 1)),
    (55, 52, None),
    (57, 55, Some(JAN_1 + 1)),
];

fn response(slot: u64, parent: u64, time: Option<i64>, broken: bool) -> firehose::Response {
    let id = [slot as u8; 32];
    let parent_id = [if broken && slot == 50 {
        99
    } else {
        parent as u8
    }; 32];
    let block = sol::Block {
        slot,
        parent_slot: parent,
        blockhash: encode_base58(&id),
        previous_blockhash: encode_base58(&parent_id),
        block_time: time.map(|timestamp| sol::UnixTimestamp { timestamp }),
        ..Default::default()
    };
    firehose::Response {
        step: firehose::ForkStep::StepFinal as i32,
        cursor: format!("final-{slot}"),
        metadata: Some(firehose::BlockMetadata {
            num: slot,
            parent_num: parent,
            id: encode_hex_no_prefix(&id),
            parent_id: encode_hex_no_prefix(&parent_id),
            lib_num: slot,
            time: time.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 }),
        }),
        block: Some(prost_types::Any {
            type_url: "type.googleapis.com/sf.solana.type.v1.Block".into(),
            value: block.encode_to_vec(),
        }),
    }
}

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

#[derive(Clone, Default)]
struct Stream {
    mode: Mode,
    requests: Arc<Mutex<Vec<firehose::Request>>>,
    second_started: Arc<Notify>,
}

impl tonic::server::ServerStreamingService<firehose::Request> for Stream {
    type Response = firehose::Response;
    type ResponseStream =
        futures::stream::Iter<std::vec::IntoIter<Result<Self::Response, tonic::Status>>>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<firehose::Request>) -> Self::Future {
        let req = request.into_inner();
        self.requests.lock().unwrap().push(req.clone());
        let stream = self.clone();
        Box::pin(async move {
            // Hold the first response until the empty range has been requested.
            // A serial implementation cannot satisfy this rendezvous.
            if req.start_block_num == 46 {
                stream.second_started.notify_one();
            } else if req.stop_block_num == 45 && req.cursor.is_empty() {
                tokio::time::timeout(Duration::from_secs(15), stream.second_started.notified())
                    .await
                    .map_err(|_| {
                        tonic::Status::failed_precondition("second reader never started")
                    })?;
            }
            let start = if req.cursor.is_empty() {
                req.start_block_num as u64
            } else {
                req.cursor
                    .strip_prefix("final-")
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    + 1
            };
            // Firehose's wire stop is inclusive, unlike the CLI stop.
            let mut rows = BLOCKS
                .into_iter()
                .filter(|(slot, _, _)| (start..=req.stop_block_num).contains(slot))
                .map(|(slot, parent, time)| {
                    Ok(response(
                        slot,
                        parent,
                        time,
                        matches!(stream.mode, Mode::ParallelBadParent),
                    ))
                })
                .collect::<Vec<_>>();
            // Both faults end [50,54) immediately after slot 50. Only an
            // explicit transport error should restart this interior request.
            if req.start_block_num == 50 && req.cursor.is_empty() {
                match stream.mode {
                    Mode::OmitSlot => rows.truncate(1),
                    Mode::Disconnect => {
                        rows[1] = Err(tonic::Status::unavailable("fixture disconnect"))
                    }
                    _ => {}
                }
            }
            Ok(tonic::Response::new(futures::stream::iter(rows)))
        })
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

#[derive(Clone, Copy, Default)]
enum Mode {
    #[default]
    Single,
    Parallel,
    Sixteen,
    ParallelBadParent,
    OmitSlot,
    Disconnect,
}

async fn build(root: &Path, stop: u64, mode: Mode) -> Result<Vec<firehose::Request>, String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(socket, _)| socket), listener))
    });
    let stream = Stream {
        mode,
        ..Default::default()
    };
    let requests = stream.requests.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(Info)
            .add_service(stream)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fireparq"));
    cmd.kill_on_drop(true)
        .current_dir(root.parent().unwrap())
        .env_clear()
        .args([
            "build",
            "--endpoint",
            &endpoint,
            "--network",
            CHAIN,
            "--block-type",
            "solana",
            "--start-block",
            "42",
            "--stop-block",
            &stop.to_string(),
            "--without-votes",
            "--include-failed-transactions",
            "--final-blocks-only=true",
            "--output",
        ])
        .arg(root);
    if matches!(mode, Mode::Sixteen) {
        cmd.args(["--solana-readers", "16", "--solana-reader-slots", "1"]);
    } else if !matches!(mode, Mode::Single) {
        cmd.args(["--solana-readers", "2", "--solana-reader-slots", "4"]);
    }
    let out = tokio::time::timeout(Duration::from_secs(90), cmd.output())
        .await
        .unwrap()
        .unwrap();
    server.abort();
    if !out.status.success() {
        return Err(format!("{out:?}"));
    }
    let calls = requests.lock().unwrap().clone();
    assert!(calls.iter().all(|req| req.final_blocks_only));
    Ok(calls)
}

fn checkpoint(root: &Path) -> Value {
    let path = root
        .join(CONTROL_DIRECTORY)
        .join(ControlKey::State.filename());
    let state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    state["payload"]["checkpoint"].clone()
}

async fn rows(root: &Path) -> Vec<(i64, String, RecordBatch)> {
    let snapshot = delta_read(&open_local(root, "blocks").await).await;
    assert_eq!(snapshot.txn, Some(BLOCKS.len() as i64));
    let mut rows = Vec::new();
    for (date, batch) in delta_batches(&root.join("blocks"), &snapshot) {
        for (i, slot) in int64(&batch, "slot").values().iter().enumerate() {
            rows.push((*slot, date.clone(), batch.slice(i, 1)));
        }
    }
    rows.sort_by_key(|row| row.0);
    rows
}

#[tokio::test]
async fn concurrent_sparse_reads_match_the_single_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let single = tmp.path().join("single");
    let parallel = tmp.path().join("parallel");
    build(&single, 58, Mode::Single).await.unwrap();
    let calls = build(&parallel, 58, Mode::Parallel).await.unwrap();
    for start in [42, 46, 50, 54] {
        assert!(
            calls.iter().any(|r| r.start_block_num == start
                && r.stop_block_num == start as u64 + 3
                && r.cursor.is_empty()),
            "{calls:?}"
        );
    }
    let actual = rows(&parallel).await;
    assert_eq!(actual, rows(&single).await);
    assert_eq!(actual.len(), BLOCKS.len());
    for ((slot, date, row), (expected, _, time)) in actual.iter().zip(BLOCKS) {
        assert_eq!(*slot, expected as i64);
        assert_eq!(int64(row, "block_time").iter().next().unwrap(), time);
        assert_eq!(
            date,
            if matches!(expected, 52 | 55) {
                "2020-12-31"
            } else {
                "2021-01-01"
            }
        );
    }
}

#[tokio::test]
async fn resume_rejects_a_wrong_parent_across_empty_slots_then_retries_once() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    build(&root, 44, Mode::Single).await.unwrap();
    let prefix = checkpoint(&root);
    assert_eq!(prefix["event"]["cursor"], "final-43");
    let error = build(&root, 58, Mode::ParallelBadParent).await.unwrap_err();
    assert!(
        error.contains("does not extend the accepted slot"),
        "{error}"
    );
    assert_eq!(checkpoint(&root), prefix);
    let calls = build(&root, 58, Mode::Parallel).await.unwrap();
    assert!(calls.iter().any(|req| req.cursor == "final-43"));
    let final_state = checkpoint(&root);
    assert_eq!(final_state["ordinal"], 6);
    assert_eq!(final_state["event"]["cursor"], "final-57");
    assert_eq!(final_state["completed_stop"], 58);
    let actual = rows(&root).await;
    assert_eq!(
        actual.iter().map(|row| row.0).collect::<Vec<_>>(),
        [42, 43, 50, 52, 55, 57]
    );
}

#[tokio::test]
async fn clean_interior_eof_cannot_hide_a_missing_parent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    let error = build(&root, 58, Mode::OmitSlot).await.unwrap_err();
    // Slot 55 points back to the withheld slot 52, not to slot 50.
    assert!(
        error.contains("slot 55 does not extend the accepted slot 50"),
        "{error}"
    );
    let prefix = checkpoint(&root);
    assert!(prefix["completed_stop"].is_null());
    assert!(prefix["ordinal"].as_u64().unwrap() <= 3);
}

#[tokio::test]
async fn interrupted_interior_range_retries_with_its_own_cursor() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    let calls = build(&root, 58, Mode::Disconnect).await.unwrap();
    let attempts: Vec<_> = calls
        .iter()
        .filter(|r| r.start_block_num == 50)
        .map(|r| (r.stop_block_num, r.cursor.as_str()))
        .collect();
    assert_eq!(attempts, [(53, ""), (53, "final-50")]);
    let actual = rows(&root).await;
    assert_eq!(
        actual.iter().map(|row| row.0).collect::<Vec<_>>(),
        [42, 43, 50, 52, 55, 57]
    );
    assert_eq!(checkpoint(&root)["completed_stop"], 58);
}

#[tokio::test]
async fn empty_final_range_cannot_prove_the_outer_stop() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    let error = build(&root, 59, Mode::Parallel).await.unwrap_err();
    assert!(error.contains("does not prove requested stop"), "{error}");
    let prefix = checkpoint(&root);
    assert_eq!(prefix["event"]["cursor"], "final-57");
    assert!(prefix["completed_stop"].is_null());
    // The observed final slot can close the range without fetching it again.
    let calls = build(&root, 58, Mode::Parallel).await.unwrap();
    assert!(calls.is_empty(), "{calls:?}");
    assert_eq!(checkpoint(&root)["completed_stop"], 58);
    assert_eq!(rows(&root).await.len(), BLOCKS.len());
}

#[tokio::test]
async fn conventional_writer_can_extend_a_parallel_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    build(&root, 53, Mode::Parallel).await.unwrap();
    assert_eq!(checkpoint(&root)["event"]["block_num"], 52);
    let calls = build(&root, 58, Mode::Single).await.unwrap();
    assert_eq!(calls[0].cursor, "final-52");
    assert_eq!(checkpoint(&root)["ordinal"], BLOCKS.len());
    assert_eq!(rows(&root).await.len(), BLOCKS.len());
}

#[tokio::test]
async fn sixteen_single_slot_requests_commit_only_produced_blocks() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("raw");
    let calls = build(&root, 58, Mode::Sixteen).await.unwrap();
    let mut ranges = calls
        .iter()
        .map(|r| (r.start_block_num, r.stop_block_num))
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    let expected = (42..58).map(|slot| (slot, slot as u64)).collect::<Vec<_>>();
    assert_eq!(ranges, expected);
    assert_eq!(checkpoint(&root)["ordinal"], BLOCKS.len());
    assert_eq!(checkpoint(&root)["completed_stop"], 58);
    assert_eq!(rows(&root).await.len(), BLOCKS.len());
}
