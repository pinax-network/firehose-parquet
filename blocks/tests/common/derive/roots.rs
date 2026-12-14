//! Where a lake or a derived root lives ([`Root`]: a local directory, or a
//! prefix of a bucket on the loopback S3 server), and a raw lake written
//! there by the real `fireparq build` from the blocks a test hands it
//! ([`build`]).
//!
//! The loopback S3 server is `blocks/examples/bench_live_flush/s3.rs`, which
//! a test file includes itself, as `delta_maintenance.rs` and
//! `hypercore_reference_s3.rs` do:
//!
//! ```text
//! #[path = "../examples/bench_live_flush/s3.rs"]
//! #[allow(dead_code)]
//! mod s3;
//! let latency = s3::Latency { base_ms: 0, slow_every: 0, slow_ms: 0 };
//! let server = s3::Server::start(&dir.path().join("tls"), "derive", latency).await.unwrap();
//! let bucket = Bucket::new("derive", &server.endpoint, &server.ca_file);
//! let (lake, core) = (Root::s3(&bucket, "lake"), Root::s3(&bucket, "core"));
//! build(&lake, dir.path(), &blocks, &Build::default()).await;
//! derive_core(dir.path(), &lake, &core, &[], &[]).await.assert_ok();
//! let rows = DerivedTable::open(&core, "erc20_transfers").await.rows().await;
//! ```
//!
//! (`derive_equivalence.rs` runs exactly this.) This module only needs the
//! server's endpoint and CA file, so it does not include the server, and a
//! test keeps `server.inject`, `server.log` and `server.objects` for itself;
//! [`Root::key`] gives the bucket key of a path below a root. The server
//! serves one bucket: source and output are two prefixes of it. A test on S3
//! uses a multi-thread runtime (`#[tokio::test(flavor = "multi_thread")]`):
//! the server runs on the test's runtime while the test waits for a child.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use firehose_parquet::delta::store::DeltaStore;
use firehose_protos::eth;

use super::chain::payload;
use super::firehose::Firehose;
use super::run::{fireparq, output_of};

/// The credentials every loopback test uses; the server checks none.
pub const ACCESS_KEY: &str = "loopback-access-key";
pub const SECRET_KEY: &str = "loopback-secret-key";
pub const REGION: &str = "us-east-1";

/// A bucket of the loopback S3 server.
#[derive(Clone, Debug)]
pub struct Bucket {
    pub name: String,
    /// The server's `endpoint` (`https://127.0.0.1:<port>`).
    pub endpoint: String,
    /// The server's `ca_file`, which a child trusts through `SSL_CERT_FILE`.
    pub ca_file: PathBuf,
}

impl Bucket {
    /// The bucket `name` of the server at `endpoint`, whose CA is `ca_file`.
    pub fn new(name: &str, endpoint: &str, ca_file: &Path) -> Self {
        Self {
            name: name.to_owned(),
            endpoint: endpoint.to_owned(),
            ca_file: ca_file.to_path_buf(),
        }
    }
}

/// A dataset root: a raw lake (`build --output`, `derive --source`) or a
/// derived root (`derive --output`).
#[derive(Clone, Debug)]
pub enum Root {
    /// An absolute, canonical local directory.
    Local(PathBuf),
    /// `s3://<bucket>/<prefix>` on the loopback server.
    S3 { bucket: Bucket, prefix: String },
}

impl Root {
    /// The local directory `path` (absolute; canonicalize a temp dir first:
    /// on macOS `/var` is a link).
    pub fn local(path: &Path) -> Self {
        assert!(path.is_absolute(), "a root is absolute: {path:?}");
        Root::Local(path.to_path_buf())
    }

    /// The prefix `prefix` of `bucket`.
    pub fn s3(bucket: &Bucket, prefix: &str) -> Self {
        Root::S3 {
            bucket: bucket.clone(),
            prefix: prefix.trim_matches('/').to_owned(),
        }
    }

    pub fn is_local(&self) -> bool {
        matches!(self, Root::Local(_))
    }

    /// The root as `--source`, `--output` and `LAKE_ROOT` take it: the
    /// directory, or `s3://<bucket>/<prefix>`.
    pub fn url(&self) -> String {
        match self {
            Root::Local(path) => path.to_str().expect("a UTF-8 path").to_owned(),
            Root::S3 { bucket, prefix } => format!("s3://{}/{prefix}", bucket.name),
        }
    }

    /// The root's local directory; panics for a bucket.
    pub fn dir(&self) -> &Path {
        match self {
            Root::Local(path) => path,
            Root::S3 { .. } => panic!("{} is not a local root", self.url()),
        }
    }

    /// The directory of `table` of a local root; panics for a bucket.
    pub fn table_dir(&self, table: &str) -> PathBuf {
        self.dir().join(table)
    }

    /// The key of `path` below the root in its bucket (`<prefix>/<path>`),
    /// as the loopback server's `log`, `inject` and `objects` name it;
    /// panics for a local root.
    pub fn key(&self, path: &str) -> String {
        match self {
            Root::Local(_) => panic!("{} is not in a bucket", self.url()),
            Root::S3 { prefix, .. } => format!("{prefix}/{path}"),
        }
    }

    /// What `fireparq build` and `fireparq derive` need in their
    /// environment to reach the root: nothing for a local one; for a bucket
    /// the keys, the region, `AWS_ENDPOINT_URL_S3` and `SSL_CERT_FILE`.
    pub fn env(&self) -> Vec<(&'static str, String)> {
        match self {
            Root::Local(_) => Vec::new(),
            Root::S3 { bucket, .. } => vec![
                ("AWS_ACCESS_KEY_ID", ACCESS_KEY.to_owned()),
                ("AWS_SECRET_ACCESS_KEY", SECRET_KEY.to_owned()),
                ("AWS_REGION", REGION.to_owned()),
                ("AWS_ENDPOINT_URL_S3", bucket.endpoint.clone()),
                ("SSL_CERT_FILE", bucket.ca_file.to_str().unwrap().to_owned()),
            ],
        }
    }

    /// The settings of `fireparq maintenance` on this root for `tables`:
    /// `LAKE_ROOT`, `LAKE_TABLES` and, for a bucket, `S3_ENDPOINT`, the keys,
    /// the region and `SSL_CERT_FILE`.
    pub fn maintenance_env(&self, tables: &[&str]) -> Vec<(&'static str, String)> {
        let mut env = vec![("LAKE_ROOT", self.url()), ("LAKE_TABLES", tables.join(","))];
        if let Root::S3 { bucket, .. } = self {
            env.extend([
                ("S3_ENDPOINT", bucket.endpoint.clone()),
                ("AWS_ACCESS_KEY_ID", ACCESS_KEY.to_owned()),
                ("AWS_SECRET_ACCESS_KEY", SECRET_KEY.to_owned()),
                ("AWS_REGION", REGION.to_owned()),
                ("SSL_CERT_FILE", bucket.ca_file.to_str().unwrap().to_owned()),
            ]);
        }
        env
    }

    /// The root's Delta tables in this process, the way a reader opens
    /// them: for a bucket, a delta-rs client of the loopback endpoint that
    /// trusts its CA. Never used to write.
    pub fn store(&self) -> DeltaStore {
        match self {
            Root::Local(path) => DeltaStore::local(path).unwrap(),
            Root::S3 { bucket, prefix } => {
                let ca = std::fs::read(&bucket.ca_file).unwrap();
                let mut client = object_store_delta::ClientOptions::new();
                for certificate in object_store_delta::Certificate::from_pem_bundle(&ca).unwrap() {
                    client = client.with_root_certificate(certificate);
                }
                let store = object_store_delta::aws::AmazonS3Builder::new()
                    .with_bucket_name(&bucket.name)
                    .with_region(REGION)
                    .with_access_key_id(ACCESS_KEY)
                    .with_secret_access_key(SECRET_KEY)
                    .with_endpoint(&bucket.endpoint)
                    .with_client_options(client)
                    .build()
                    .unwrap();
                DeltaStore::s3(&bucket.name, prefix, Arc::new(store)).unwrap()
            }
        }
    }
}

/// How a lake is built.
#[derive(Clone, Debug)]
pub struct Build {
    /// The chain name the Firehose reports: the lake's `fireparq.chain`.
    pub chain: String,
    /// `--flush-blocks`: 1 (the default here) writes one part and one commit
    /// per table per block; more puts several blocks in a part (a flush that
    /// spans midnight still writes one part per date).
    pub flush_blocks: u64,
    /// `--start-block`; none: the first block handed to the build. A lake is
    /// bound to the start of its first build, so a build that extends a lake
    /// with only its new blocks names the lake's first block here
    /// ([`Build::starting_at`]).
    pub start_block: Option<u64>,
    /// Further arguments of `fireparq build`, for example
    /// `--final-blocks-only=false`
    /// (a non-final lake, which `fireparq derive` refuses).
    pub args: Vec<String>,
}

impl Default for Build {
    fn default() -> Self {
        Self {
            chain: "derive-test".to_owned(),
            flush_blocks: 1,
            start_block: None,
            args: Vec::new(),
        }
    }
}

impl Build {
    /// The default build of another chain.
    pub fn of_chain(chain: &str) -> Self {
        Self {
            chain: chain.to_owned(),
            ..Self::default()
        }
    }

    /// The same build with `--flush-blocks blocks`.
    pub fn flushing_every(mut self, blocks: u64) -> Self {
        self.flush_blocks = blocks;
        self
    }

    /// The same build with `--start-block block`: to extend a lake whose
    /// first build started at `block` with only the blocks after its head.
    pub fn starting_at(mut self, block: u64) -> Self {
        self.start_block = Some(block);
        self
    }

    /// The same build with one more argument of `fireparq build`.
    pub fn arg(mut self, arg: &str) -> Self {
        self.args.push(arg.to_owned());
        self
    }
}

/// Writes or extends the raw lake at `root` with the real `fireparq build`,
/// which streams `payloads` (encoded Ethereum blocks, ascending, without a
/// gap) from a loopback Firehose: `--start-block` is the first block (or
/// [`Build::start_block`]), `--stop-block` one past the last. Panics, with
/// the build's output, unless the build exits 0.
///
/// The source grows by building again with the same options: either with
/// every block from the lake's first one again (the build resumes after its
/// own cursor, and the mock serves only what follows it), or with only the
/// new blocks and `how.starting_at(<the lake's first block>)`. A build whose
/// start differs from the lake's first one is refused by `fireparq build`.
///
/// `cwd` is the child's working directory: a scenario's own, so that no
/// `./.env` of the checkout is read.
pub async fn build_payloads(root: &Root, cwd: &Path, payloads: &[Vec<u8>], how: &Build) {
    let number = |payload: &Vec<u8>| super::chain::decode(payload).number;
    let first = number(payloads.first().expect("a block to build"));
    let start = how.start_block.unwrap_or(first);
    assert!(
        start <= first,
        "the build starts at or before its first block"
    );
    let server = Firehose::start_at(&how.chain, payloads, start);
    let stop = number(payloads.last().unwrap()) + 1;
    let (start, stop, flush) = (
        start.to_string(),
        stop.to_string(),
        how.flush_blocks.to_string(),
    );
    let url = root.url();
    let mut args = vec![
        "build",
        "--endpoint",
        &server.endpoint,
        "--block-type",
        "evm",
    ];
    args.extend(["--start-block", &start, "--stop-block", &stop]);
    args.extend(["--flush-blocks", &flush, "--stream-idle-timeout-secs", "0"]);
    args.extend(["--output", &url]);
    args.extend(how.args.iter().map(String::as_str));
    let output = output_of(fireparq(cwd, &args, &root.env()), "fireparq build").await;
    assert!(
        output.status.success(),
        "fireparq build {args:?} failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(server.requests() > 0, "the build streamed from the mock");
}

/// [`build_payloads`] for decoded blocks, for example those of a
/// [`super::chain::ProtoChain`].
pub async fn build(root: &Root, cwd: &Path, blocks: &[eth::Block], how: &Build) {
    let payloads: Vec<Vec<u8>> = blocks.iter().map(payload).collect();
    build_payloads(root, cwd, &payloads, how).await;
}

/// Simulate an invalid source date after a successful build. The writer rejects
/// non-Extended blocks, so exercise derive's independent check by replacing
/// only the target block's detail level in a tagged, ordered file.
pub async fn inject_base_detail(root: &Root, day: &str, number: i64) {
    use deltalake_core::arrow::array::{Int64Array, RecordBatch, StringArray};
    use fireparq_derive::testing::{date, FileSpec, Lake};

    let day = date(day);
    let lake = Lake::new(root.dir());
    let rows = lake.rows("blocks", day).await;
    let numbers = rows
        .column_by_name("block_num")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let index = rows.schema().index_of("detail_level").unwrap();
    let levels = rows
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(numbers.iter().filter(|n| *n == Some(number)).count(), 1);
    let mut columns = rows.columns().to_vec();
    columns[index] = Arc::new(StringArray::from_iter(numbers.iter().zip(levels).map(
        |(n, level)| {
            if n == Some(number) {
                Some("BASE")
            } else {
                level
            }
        },
    )));
    let changed = RecordBatch::try_new(rows.schema(), columns).unwrap();
    lake.replace("blocks", day, vec![FileSpec::tagged(day, changed)])
        .await;
}
