//! A loopback Firehose that serves the Ethereum blocks a test hands it, for
//! the real `fireparq build` ([`super::roots::build`]).
//!
//! It is the cursor-aware mock of `delta_tables.rs` and
//! `delta_maintenance.rs`, with two differences. The blocks are given, not
//! made up by the server: each response carries the payload unchanged and
//! takes its identity from the block itself (number, hash, parent hash and
//! header time), as a real endpoint's metadata agrees with its payload. And
//! it runs on a thread and runtime of its own, as [`super::super::info`]
//! does, so a test may block on a child process while the child streams.
//!
//! `EndpointInfo` answers with the chain name and the first block as the
//! first streamable one. `Stream` serves the blocks from the request's start
//! block, or after its cursor (`block-<number>`), up to its stop block, then
//! ends; a `final_blocks_only` request gets every block as final, any other
//! request gets them as new.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use firehose_protos::{eth, firehose};
use prost::Message;
use tonic::codegen::{http, BoxFuture, Service};

/// `0x`-less lowercase hex, as Firehose metadata writes a block id.
fn id(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The response that serves `payload`, an encoded `sf.ethereum.type.v2.Block`,
/// with the identity the block gives itself.
pub fn response(payload: &[u8], step: i32) -> firehose::Response {
    let block = eth::Block::decode(payload).expect("an Ethereum block");
    let header = block.header.as_ref().expect("a block header");
    firehose::Response {
        block: Some(prost_types::Any {
            type_url: "type.googleapis.com/sf.ethereum.type.v2.Block".into(),
            value: payload.to_vec(),
        }),
        step,
        cursor: format!("block-{}", block.number),
        metadata: Some(firehose::BlockMetadata {
            num: block.number,
            id: id(&block.hash),
            parent_num: block.number.saturating_sub(1),
            parent_id: id(&header.parent_hash),
            // A final block is its own last irreversible block.
            lib_num: if step == 3 {
                block.number
            } else {
                block.number.saturating_sub(1)
            },
            time: header.timestamp,
        }),
    }
}

#[derive(Clone)]
struct Info {
    chain: String,
    first: u64,
}

impl tonic::server::UnaryService<firehose::InfoRequest> for Info {
    type Response = firehose::InfoResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
    fn call(&mut self, _: tonic::Request<firehose::InfoRequest>) -> Self::Future {
        let (chain_name, first) = (self.chain.clone(), self.first);
        Box::pin(async move {
            Ok(tonic::Response::new(firehose::InfoResponse {
                chain_name,
                first_streamable_block_num: first,
                ..Default::default()
            }))
        })
    }
}

#[derive(Clone)]
struct Stream {
    /// `(number, payload)`, ascending and contiguous.
    blocks: Arc<Vec<(u64, Vec<u8>)>>,
    requests: Arc<AtomicUsize>,
}

impl tonic::server::ServerStreamingService<firehose::Request> for Stream {
    type Response = firehose::Response;
    type ResponseStream = std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<Self::Response, tonic::Status>> + Send>,
    >;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<firehose::Request>) -> Self::Future {
        let request = request.into_inner();
        self.requests.fetch_add(1, Ordering::SeqCst);
        let after = match request.cursor.as_str() {
            "" => None,
            cursor => Some(
                cursor
                    .strip_prefix("block-")
                    .and_then(|number| number.parse::<u64>().ok())
                    .unwrap_or_else(|| panic!("unexpected cursor {cursor}")),
            ),
        };
        let start = u64::try_from(request.start_block_num).unwrap_or(0);
        let step = if request.final_blocks_only { 3 } else { 1 };
        // The request's stop block is inclusive.
        let responses: Vec<_> = self
            .blocks
            .iter()
            .filter(|(number, _)| match after {
                Some(after) => *number > after,
                None => *number >= start,
            })
            .filter(|(number, _)| *number <= request.stop_block_num)
            .map(|(_, payload)| Ok(response(payload, step)))
            .collect();
        Box::pin(async move {
            Ok(tonic::Response::new(
                Box::pin(futures::stream::iter(responses)) as Self::ResponseStream,
            ))
        })
    }
}

macro_rules! service {
    ($type:ty, $name:literal, $method:ident) => {
        impl tonic::server::NamedService for $type {
            const NAME: &'static str = $name;
        }
        impl Service<http::Request<tonic::body::Body>> for $type {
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

/// A running loopback Firehose; it stops when dropped.
pub struct Firehose {
    /// `http://127.0.0.1:<port>`, for `fireparq build --endpoint`.
    pub endpoint: String,
    requests: Arc<AtomicUsize>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Firehose {
    /// Serves `payloads` (encoded Ethereum blocks, ascending and without a
    /// gap) as the chain `chain`, whose first streamable block is the first
    /// payload's.
    pub fn start(chain: &str, payloads: &[Vec<u8>]) -> Self {
        let first = eth::Block::decode(&payloads.first().expect("a block to serve")[..])
            .expect("an Ethereum block")
            .number;
        Self::start_at(chain, payloads, first)
    }

    /// [`Firehose::start`] with `first` (at most the first payload's number)
    /// as the first streamable block `EndpointInfo` reports: for a build that
    /// extends a lake started at `first` with only the payloads after its
    /// head (the build resumes after its cursor).
    pub fn start_at(chain: &str, payloads: &[Vec<u8>], first: u64) -> Self {
        let blocks: Vec<(u64, Vec<u8>)> = payloads
            .iter()
            .map(|payload| {
                let block = eth::Block::decode(&payload[..]).expect("an Ethereum block");
                (block.number, payload.clone())
            })
            .collect();
        assert!(!blocks.is_empty(), "a block to serve");
        assert!(
            blocks.windows(2).all(|pair| pair[0].0 + 1 == pair[1].0),
            "the blocks served are consecutive"
        );
        let info = Info {
            chain: chain.to_owned(),
            first: first.min(blocks[0].0),
        };
        let requests = Arc::new(AtomicUsize::new(0));
        let stream = Stream {
            blocks: Arc::new(blocks),
            requests: requests.clone(),
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let incoming = futures::stream::unfold(listener, |listener| async {
                    Some((listener.accept().await.map(|(socket, _)| socket), listener))
                });
                let served = tonic::transport::Server::builder()
                    .add_service(info)
                    .add_service(stream)
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = stopped.await;
                    })
                    .await;
                if let Err(error) = served {
                    eprintln!("the loopback Firehose stopped: {error}");
                }
            });
        });
        Self {
            endpoint,
            requests,
            stop: Some(stop),
        }
    }

    /// The `Blocks` requests received so far.
    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl Drop for Firehose {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}
