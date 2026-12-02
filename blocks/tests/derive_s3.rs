//! `fireparq derive core` with its roots in the loopback S3 server
//! (`examples/bench_live_flush/s3.rs`): the real binary with a cleared
//! environment, the raw lake written by the real `fireparq build` from a
//! synthetic chain (`common::derive::chain`), and every derived table read
//! back the way a reader reads it (`common::derive::read`) and compared row
//! for row, column for column, with the independent oracle
//! (`common::derive::oracle`), each key once and in the documented order,
//! with its four progress records (decoder version, head, low date and the
//! first block the low date was derived from).
//!
//! What only a store shows (design §10 and §12, "S3"):
//!
//! - the source and the output as two prefixes of one bucket, and as two
//!   buckets behind one endpoint;
//! - a commit `PUT` that the store applies and whose answer is lost, for an
//!   append to the open date, a backfill date, a seal and a refill (the low
//!   date derived again from a lower first block, after a rebuilt lake was
//!   adopted): the run finds its own commit id at the version
//!   (`recovered: true`), exits 0 and commits nothing twice;
//! - a seal whose commit `PUT` is answered 503 and not applied: the table
//!   fails (exit 1) and keeps its files, and the next run seals the date;
//! - a data file `PUT` that fails once is sent again and the file is whole;
//! - a commit that loses its version to another writer's (a foreign commit
//!   stored at the version as derive's `PUT` arrives): reload, the same file,
//!   the removes taken again, a commit at the next version;
//! - the request envelope of a first run, a run after the source grew and a
//!   run with nothing new (and of every faulted run), against "The S3 user"
//!   of `docs/derived-tables.md`, and the request count of the run with
//!   nothing new, printed (`--nocapture`) and bounded;
//! - credentials: never printed by a failing run; without keys an `s3://`
//!   source is read with unsigned requests, and an `s3://` output is refused
//!   before any request;
//! - a data file above the 5 MiB part size goes up as a multipart upload and
//!   arrives whole.
//!
//! The loopback server serves one bucket, does not log the `Authorization`
//! header and has no multipart upload. [`proxy`] is an HTTPS front of one or
//! more loopback servers for the scenarios that need more: it routes by
//! bucket, records whether each request was signed, runs a hook when a
//! chosen request arrives (before it is forwarded), and implements multipart
//! uploads itself (the assembled object is stored with one `PUT`).
//!
//! The commit function, the planner and the rounds are tested at the library
//! (`derive/src/commit.rs`, `derive/src/run/tests.rs`) on local tables with an
//! in-process error seam; here the faults are the store's own answers to the
//! real process.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;

use common::derive::oracle::{key_of, TRANSFER_TOPIC};
use common::derive::read::{actions_of, progress_of_commit, DerivedTable, ROW_ORDER_TAG};
use common::derive::roots::REGION;
use common::derive::{
    assert_rows, build, derive_core, derive_core_raw, Bucket, Build, Oracle, ProtoChain, Root,
    Rows, Run, Scratch, ERC20, NATIVE, TABLES,
};
use firehose_protos::eth;
use proxy::{Proxy, Seen};
use serde_json::{json, Value};

/// The bucket of the one-bucket scenarios.
const BUCKET: &str = "derive";

/// The chain's first block. Four blocks a day: day 1 (2026-09-20) holds
/// blocks 1,000 to 1,003, day 2 1,004 to 1,007, day 3 1,008 to 1,011 and
/// day 4 1,012 to 1,015.
const FIRST: u64 = 1_000;

/// The source tables `fireparq derive core` reads.
const SOURCE_TABLES: [&str; 4] = ["blocks", "transactions", "logs", "calls"];

/// How many times a run with nothing new may read one log entry of a
/// derived table: once in each of the two snapshot loads (its two listings
/// and two `_last_checkpoint` reads), and once per progress record each of
/// the two times the run reads the progress (`derive/src/run.rs`: the plan,
/// then the `table` line). delta-rs answers each record
/// (`transaction_version`) with a log replay of its own that starts at the
/// newest entry and stops at the first that holds the record, and every
/// derive commit holds all four, so the newest entry is read 2 + 2 * 4 = 10
/// times (in every run measured) and an older one up to as often, as a
/// replay reads ahead. With three records, before `fireparq-derive:first`,
/// the same count was 2 + 2 * 3 = 8.
const DERIVED_ENTRY_READS: usize = 2 + 2 * 4;

/// The requests a run with nothing new may make on the scenario of
/// [`between_two_prefixes_of_one_bucket_every_request_is_one_the_s3_user_needs`]
/// (two derived tables of seven log entries, four source tables of six).
/// The source's share is 72 in every run measured (two listings, one
/// `_last_checkpoint`, each entry twice, and twelve ranged reads of the
/// newest `blocks` file); a derived table's is two listings, two
/// `_last_checkpoint` reads and at most [`DERIVED_ENTRY_READS`] reads of
/// each of its seven entries: 2 * (4 + 10 * 7) = 148 at most, 220 in all.
/// Measured 131 to 201 over fifteen runs.
const IDLE_REQUESTS: usize = 72 + 2 * (4 + DERIVED_ENTRY_READS * 7);

fn chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", FIRST, 4)
}

/// The date of day `n` of [`chain`], from 1.
fn day(n: u64) -> String {
    chain().day(n)
}

/// A loopback S3 server serving `bucket`, its certificates in `dir/<tls>`.
async fn server(dir: &Scratch, tls: &str, bucket: &str) -> s3::Server {
    let latency = s3::Latency {
        base_ms: 0,
        slow_every: 0,
        slow_ms: 0,
    };
    s3::Server::start(&dir.path().join(tls), bucket, latency)
        .await
        .unwrap()
}

/// `(bucket, prefix)` of an S3 root.
fn place(root: &Root) -> (String, String) {
    match root {
        Root::S3 { bucket, prefix } => (bucket.name.clone(), prefix.clone()),
        Root::Local(path) => panic!("{path:?} is not in a bucket"),
    }
}

/// A scenario on one loopback S3 server: its directory, the server, the raw
/// lake at `s3://derive/lake` and the derived root at `s3://derive/core`.
struct OneBucket {
    dir: Scratch,
    server: Arc<s3::Server>,
    lake: Root,
    core: Root,
}

impl OneBucket {
    async fn start() -> Self {
        let dir = Scratch::new();
        let server = Arc::new(server(&dir, "tls", BUCKET).await);
        let bucket = Bucket::new(BUCKET, &server.endpoint, &server.ca_file);
        Self {
            lake: Root::s3(&bucket, "lake"),
            core: Root::s3(&bucket, "core"),
            server,
            dir,
        }
    }

    /// Writes the blocks `blocks` of [`chain`] into the lake with the real
    /// `fireparq build` (a part every four blocks): a first build, or one
    /// that grows the lake.
    async fn build(&self, blocks: RangeInclusive<u64>) {
        build_into(&self.lake, self.dir.path(), &chain().blocks(blocks)).await;
    }

    /// `fireparq derive core` from the lake into the derived root, straight
    /// to the server.
    async fn derive(&self, args: &[&str]) -> Run {
        derive_core(self.dir.path(), &self.lake, &self.core, args, &[]).await
    }

    /// The same roots reached through `proxy`.
    fn through(&self, proxy: &Proxy) -> (Root, Root) {
        let bucket = Bucket::new(BUCKET, &proxy.endpoint, &self.server.ca_file);
        (Root::s3(&bucket, "lake"), Root::s3(&bucket, "core"))
    }

    /// How many requests the server has answered so far.
    fn mark(&self) -> usize {
        self.server.log().len()
    }

    /// The requests answered since `mark`.
    fn since(&self, mark: usize) -> Vec<s3::Entry> {
        self.server.log().split_off(mark)
    }

    /// The key of `table`'s log entry `version`.
    fn commit_key(&self, table: &str, version: u64) -> String {
        commit_key(&self.core, table, version)
    }

    /// The versions of `table`'s log entries in the bucket, read without a
    /// request.
    fn versions(&self, table: &str) -> Vec<u64> {
        versions(&self.server, &self.core, table)
    }

    /// The log entry `version` of `table`, read without a request.
    fn entry(&self, table: &str, version: u64) -> Vec<Value> {
        entry(&self.server, &self.core, table, version)
            .unwrap_or_else(|| panic!("{table} has no log entry {version}"))
    }

    /// The `method` requests for exactly `key`, in the order answered.
    fn requests(&self, method: &str, key: &str) -> Vec<s3::Entry> {
        self.server
            .log()
            .into_iter()
            .filter(|entry| entry.method == method && entry.key == key)
            .collect()
    }
}

/// [`OneBucket::build`] into any root.
async fn build_into(lake: &Root, cwd: &Path, blocks: &[eth::Block]) {
    let how = Build::default().flushing_every(4).starting_at(FIRST);
    build(lake, cwd, blocks, &how).await;
}

fn commit_key(root: &Root, table: &str, version: u64) -> String {
    root.key(&format!("{table}/_delta_log/{version:020}.json"))
}

/// The exact object at `key`, read from the server's memory.
fn object(server: &s3::Server, key: &str) -> Option<bytes::Bytes> {
    server
        .objects(key)
        .into_iter()
        .find(|(found, _)| found == key)
        .map(|(_, bytes)| bytes)
}

fn versions(server: &s3::Server, root: &Root, table: &str) -> Vec<u64> {
    let log = root.key(&format!("{table}/_delta_log/"));
    server
        .objects(&log)
        .iter()
        .filter_map(|(key, _)| {
            let name = key.strip_prefix(&log)?.strip_suffix(".json")?;
            (name.len() == 20).then(|| name.parse().ok()).flatten()
        })
        .collect()
}

fn entry(server: &s3::Server, root: &Root, table: &str, version: u64) -> Option<Vec<Value>> {
    let bytes = object(server, &commit_key(root, table, version))?;
    Some(
        String::from_utf8(bytes.to_vec())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect(),
    )
}

/// The one `commitInfo` of a log entry.
fn commit_info(entry: &[Value]) -> &Value {
    let infos = actions_of(entry, "commitInfo");
    assert_eq!(infos.len(), 1, "{entry:?}");
    infos[0]
}

/// The data files of `table` below `date=<date>/` in the bucket.
fn data_objects(server: &s3::Server, root: &Root, table: &str, date: &str) -> Vec<String> {
    server
        .objects(&root.key(&format!("{table}/date={date}/")))
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}

/// Asserts what every successful run here leaves on its lines: exit 0, a
/// `done` line last, no refusal, conflict, failed date or inconsistency, and
/// both tables `ok`.
#[track_caller]
fn assert_clean(run: &Run) {
    run.assert_ok();
    for event in [
        "inconsistency",
        "conflict",
        "date_error",
        "refused",
        "source_unsupported",
        "checkpoint_error",
    ] {
        assert!(run.of(event).is_empty(), "{event}: {run:?}");
    }
    for table in TABLES {
        let line = run.table(table);
        assert_eq!(
            (&line["state"], &line["refill_pending"]),
            (&json!("ok"), &json!(false)),
            "{run:?}"
        );
    }
    assert_eq!(run.done()["failed"], json!([]), "{run:?}");
}

/// Asserts that `rows` of `table` are in its documented order, each key
/// once.
#[track_caller]
fn assert_in_key_order(rows: &Rows, table: &str) {
    let keys: Vec<Vec<u64>> = rows
        .keys(key_of(table))
        .into_iter()
        .map(|key| key.iter().map(|cell| cell.as_u64().unwrap()).collect())
        .collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{table}: key {:?} then {:?}: out of order or twice",
            pair[0],
            pair[1]
        );
    }
}

/// Asserts that `table` at `core` holds exactly the oracle's rows of
/// `blocks`, every column, in the documented order, each key once; that its
/// four progress records are decoder version 1, the last of `blocks`, the
/// date of the first and the first (`blocks` starts at the lake's first
/// block or at the first block of a date); that each date's `numRecords` add
/// up to its rows; that every active file carries its tags and never the
/// row-order tag; and, with `server`, that every active file is an object of
/// exactly the size its `add` records, a whole Parquet file.
async fn assert_table(
    server: Option<&s3::Server>,
    core: &Root,
    table: &str,
    blocks: &[eth::Block],
) {
    let oracle = Oracle::new(blocks);
    let head = blocks.last().unwrap().number;
    let low = oracle.date_of(blocks[0].number);
    let read = DerivedTable::open(core, table).await;
    assert_eq!(
        read.progress.expect_all(),
        (1, head as i64, low, blocks[0].number as i64),
        "{table}: {read:?}"
    );
    assert_eq!(read.dates(), oracle.dates(), "{table}");
    let rows = read.rows().await;
    assert_rows(&rows, &oracle.rows(table), table);
    assert_in_key_order(&rows, table);
    for date in read.dates() {
        assert_eq!(
            read.records_of(&date),
            rows.of_date(&date).len() as u64,
            "{table} {date}"
        );
    }
    for file in &read.files {
        assert_eq!(file.decoder_version, Some(1), "{file:?}");
        assert!(
            matches!(file.kind.as_deref(), Some("whole" | "append")),
            "{file:?}"
        );
        assert!(!file.tags.contains_key(ROW_ORDER_TAG), "{file:?}");
        assert!(
            file.name().starts_with("part-") && !file.name().starts_with("part-v1-"),
            "{file:?}"
        );
        if let Some(server) = server {
            let key = core.key(&format!("{table}/{}", file.path));
            let stored = object(server, &key).unwrap_or_else(|| panic!("no object {key}"));
            assert_eq!(stored.len() as u64, file.size, "{key}");
            assert!(
                stored.starts_with(b"PAR1") && stored.ends_with(b"PAR1"),
                "{key} is not a whole Parquet file"
            );
        }
    }
}

/// [`assert_table`] for both tables, and every date but the newest sealed:
/// only `whole` files.
async fn assert_derived(server: Option<&s3::Server>, core: &Root, blocks: &[eth::Block]) {
    let open = Oracle::new(blocks).date_of(blocks.last().unwrap().number);
    for table in TABLES {
        assert_table(server, core, table, blocks).await;
        let read = DerivedTable::open(core, table).await;
        for file in &read.files {
            if file.date != open {
                assert_eq!(file.kind.as_deref(), Some("whole"), "{table}: {file:?}");
            }
        }
    }
}

/// A request as the store or the proxy saw it, for [`assert_envelope`].
#[derive(Debug)]
struct Req {
    bucket: String,
    method: String,
    /// The object key; empty for a request on the bucket.
    key: String,
    /// The `prefix` of a ListObjectsV2.
    list: Option<String>,
    /// The query's parameter names.
    params: Vec<String>,
    if_none_match: Option<String>,
    if_match: Option<String>,
    /// An `x-amz-acl` or `x-amz-tagging` header.
    acl_or_tags: bool,
    status: u16,
}

impl Req {
    fn of_server(bucket: &str, entry: &s3::Entry) -> Self {
        Self {
            bucket: bucket.to_owned(),
            method: entry.method.clone(),
            key: entry.key.clone(),
            list: entry.prefix.clone(),
            params: params(&entry.query).into_keys().collect(),
            if_none_match: entry.if_none_match.clone(),
            if_match: entry.if_match.clone(),
            acl_or_tags: entry.acl.is_some() || entry.tagging.is_some(),
            status: entry.status,
        }
    }

    fn of_proxy(seen: &Seen) -> Self {
        let query = params(&seen.query);
        Self {
            bucket: seen.bucket.clone(),
            method: seen.method.clone(),
            key: seen.key.clone(),
            list: (seen.key.is_empty() && query.get("list-type").map(String::as_str) == Some("2"))
                .then(|| query.get("prefix").cloned().unwrap_or_default()),
            params: query.into_keys().collect(),
            if_none_match: seen.if_none_match.clone(),
            if_match: seen.if_match.clone(),
            acl_or_tags: seen.acl_or_tags,
            status: seen.status,
        }
    }
}

/// A query string's parameters, decoded.
fn params(query: &str) -> BTreeMap<String, String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (proxy::percent_decode(name), proxy::percent_decode(value))
        })
        .collect()
}

/// What a key below a table is, in the words of "The S3 user".
#[derive(Debug, PartialEq, Eq)]
enum Object {
    LastCheckpoint,
    /// `_delta_log/<20 digits>.json`.
    Commit,
    /// `_delta_log/<20 digits>.checkpoint[...].parquet`.
    Checkpoint,
    /// `date=YYYY-MM-DD/part-*.parquet`.
    Data,
    Other,
}

fn object_kind(rest: &str) -> Object {
    let digits = |text: &str| text.len() == 20 && text.bytes().all(|byte| byte.is_ascii_digit());
    if let Some(log) = rest.strip_prefix("_delta_log/") {
        if log == "_last_checkpoint" {
            return Object::LastCheckpoint;
        }
        if log.strip_suffix(".json").is_some_and(digits) {
            return Object::Commit;
        }
        if log
            .split_once(".checkpoint")
            .is_some_and(|(version, tail)| digits(version) && tail.ends_with(".parquet"))
        {
            return Object::Checkpoint;
        }
        return Object::Other;
    }
    let Some((date, name)) = rest.split_once('/') else {
        return Object::Other;
    };
    let is_date = date.strip_prefix("date=").is_some_and(|day| {
        chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_ok() && day.len() == 10
    });
    if is_date && name.starts_with("part-") && name.ends_with(".parquet") && !name.contains('/') {
        Object::Data
    } else {
        Object::Other
    }
}

/// Asserts that every request of `requests` is one "The S3 user" of
/// `docs/derived-tables.md` gives derive:
///
/// - on the source (`blocks`, `transactions`, `logs`, `calls`) only reads:
///   `LIST prefix=<T>/_delta_log/`, `GET <T>/_delta_log/_last_checkpoint`,
///   `GET` of log entries and checkpoint parts, ranged `GET` of data files;
///   never a `PUT`, `POST` or `DELETE`;
/// - on the output (`erc20_transfers`, `native_transfers`) the same reads;
///   `PUT <T>/date=…/part-*.parquet` (a multipart upload for a large file);
///   `PUT <T>/_delta_log/<v>.json` with `If-None-Match: *`;
///   `PUT <T>/_delta_log/<v>.checkpoint.parquet` and `_last_checkpoint`;
///   `DELETE` of data files;
/// - nothing outside the two roots, no request on a bucket but a listing,
///   no ACL or tagging header, and a conditional header (`If-None-Match`,
///   `If-Match`) on the commit `PUT`s only.
///
/// Returns how many requests went to each root: `(source, output)`.
#[track_caller]
fn assert_envelope(requests: &[Req], source: &Root, output: &Root) -> (usize, usize) {
    let roots = [
        (place(source), &SOURCE_TABLES[..]),
        (place(output), &TABLES[..]),
    ];
    let mut counts = [0, 0];
    for request in requests {
        assert!(!request.acl_or_tags, "{request:?}");
        // Which root and table it targets, and what is left of the key.
        let (path, listing) = match &request.list {
            Some(prefix) => (prefix.as_str(), true),
            None => (request.key.as_str(), false),
        };
        assert!(
            !path.is_empty(),
            "a request on the bucket that is no listing: {request:?}"
        );
        let target = roots
            .iter()
            .enumerate()
            .find_map(|(at, ((bucket, prefix), tables))| {
                let rest = path.strip_prefix(prefix.as_str())?.strip_prefix('/')?;
                let (table, rest) = rest.split_once('/')?;
                (*bucket == request.bucket && tables.contains(&table)).then_some((at, rest))
            });
        let Some((at, rest)) = target else {
            panic!("a request outside the tables of the two roots: {request:?}");
        };
        counts[at] += 1;
        let conditional = request.if_none_match.is_some() || request.if_match.is_some();
        if listing {
            assert_eq!(request.method, "GET", "{request:?}");
            assert_eq!(rest, "_delta_log/", "a listing of a log only: {request:?}");
            assert!(!conditional, "{request:?}");
            continue;
        }
        let kind = object_kind(rest);
        let multipart = request
            .params
            .iter()
            .any(|name| ["uploads", "uploadId", "partNumber"].contains(&name.as_str()));
        match (at, request.method.as_str()) {
            (_, "GET") => {
                assert!(
                    matches!(
                        kind,
                        Object::LastCheckpoint | Object::Commit | Object::Checkpoint | Object::Data
                    ),
                    "{request:?}"
                );
                if kind == Object::Data {
                    assert_eq!(
                        request.status, 206,
                        "a data file is read in ranges: {request:?}"
                    );
                }
                assert!(request.params.is_empty(), "{request:?}");
                assert!(!conditional, "{request:?}");
            }
            (0, method) => panic!("a {method} to the source: {request:?}"),
            (_, "PUT") if kind == Object::Commit => {
                assert_eq!(
                    (
                        request.if_none_match.as_deref(),
                        request.if_match.as_deref()
                    ),
                    (Some("*"), None),
                    "a commit is a conditional create: {request:?}"
                );
                assert!(request.params.is_empty(), "{request:?}");
            }
            (_, "PUT") => {
                assert!(
                    matches!(
                        kind,
                        Object::Data | Object::Checkpoint | Object::LastCheckpoint
                    ),
                    "{request:?}"
                );
                assert!(
                    request.params.is_empty() || (kind == Object::Data && multipart),
                    "{request:?}"
                );
                assert!(!conditional, "only a commit is conditional: {request:?}");
            }
            (_, "POST") => {
                assert_eq!(
                    kind,
                    Object::Data,
                    "a multipart upload of a data file: {request:?}"
                );
                assert!(multipart, "{request:?}");
                assert!(!conditional, "{request:?}");
            }
            (_, "DELETE") => {
                assert_eq!(kind, Object::Data, "{request:?}");
                assert!(!conditional, "{request:?}");
            }
            (_, method) => panic!("a {method} on the output: {request:?}"),
        }
    }
    (counts[0], counts[1])
}

/// The requests of a run on the one-bucket scenario, for [`assert_envelope`].
fn reqs(requests: &[s3::Entry]) -> Vec<Req> {
    requests
        .iter()
        .map(|entry| Req::of_server(BUCKET, entry))
        .collect()
}

/// How many requests of each kind per table: `"<root>/<table> <what>"`
/// with `<what>` one of `LIST`, `GET <kind>`, `PUT <kind>`, ...
fn breakdown(requests: &[s3::Entry]) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for entry in requests {
        let (path, what) = match &entry.prefix {
            Some(prefix) => (prefix.as_str(), "LIST".to_owned()),
            None => (entry.key.as_str(), String::new()),
        };
        let mut parts = path.splitn(3, '/');
        let root = parts.next().unwrap_or_default();
        let table = parts.next().unwrap_or_default();
        let what = if what.is_empty() {
            format!(
                "{} {:?}",
                entry.method,
                object_kind(parts.next().unwrap_or_default())
            )
        } else {
            what
        };
        *counts.entry(format!("{root}/{table} {what}")).or_default() += 1;
    }
    counts
}

/// Every object below `prefix`, with its bytes.
fn snapshot(server: &s3::Server, prefix: &str) -> Vec<(String, bytes::Bytes)> {
    server.objects(prefix)
}

#[tokio::test(flavor = "multi_thread")]
async fn between_two_prefixes_of_one_bucket_every_request_is_one_the_s3_user_needs() {
    let lake = OneBucket::start().await;
    lake.build(FIRST..=1_009).await;
    let all = chain().blocks(FIRST..=1_013);

    // A first run: the open day 3 up to its block 1,009, days 2 and 1 back.
    let before = snapshot(&lake.server, "lake/");
    let mark = lake.mark();
    let first = lake.derive(&[]).await;
    let requests = lake.since(mark);
    assert_clean(&first);
    assert_eq!(first.stderr, "", "nothing but JSON lines is printed");
    for table in TABLES {
        assert_eq!(
            first.steps(table),
            [
                ("start".to_owned(), day(3)),
                ("backfill".to_owned(), day(2)),
                ("backfill".to_owned(), day(1)),
            ]
        );
    }
    let (source, output) = assert_envelope(&reqs(&requests), &lake.lake, &lake.core);
    assert!(source > 0 && output > 0, "{source} {output}");
    assert_eq!(
        snapshot(&lake.server, "lake/"),
        before,
        "the source is untouched"
    );
    // Six data files and eight commits (a creation and three steps a table).
    let puts = |requests: &[s3::Entry], data: bool| {
        requests
            .iter()
            .filter(|entry| entry.method == "PUT" && entry.key.ends_with(".parquet") == data)
            .count()
    };
    assert_eq!((puts(&requests, true), puts(&requests, false)), (6, 8));
    println!("first run: {} requests", requests.len());
    assert_derived(Some(&lake.server), &lake.core, &all[..10]).await;

    // The source grows past midnight: the tail of day 3, day 4, the seal.
    lake.build(1_010..=1_013).await;
    let before = snapshot(&lake.server, "lake/");
    let mark = lake.mark();
    let second = lake.derive(&[]).await;
    let requests = lake.since(mark);
    assert_clean(&second);
    for table in TABLES {
        assert_eq!(
            second.steps(table),
            [
                ("append".to_owned(), day(3)),
                ("whole".to_owned(), day(4)),
                ("seal".to_owned(), day(3)),
            ]
        );
    }
    assert_envelope(&reqs(&requests), &lake.lake, &lake.core);
    assert_eq!(
        snapshot(&lake.server, "lake/"),
        before,
        "the source is untouched"
    );
    // No DELETE: the seal's replaced pieces stay for the VACUUM.
    assert!(requests.iter().all(|entry| entry.method != "DELETE"));
    assert_eq!((puts(&requests, true), puts(&requests, false)), (6, 6));
    println!("second run: {} requests", requests.len());
    assert_derived(Some(&lake.server), &lake.core, &all).await;

    // Nothing new: no write, no commit, and a bounded number of reads.
    let versions: Vec<Vec<u64>> = TABLES.iter().map(|table| lake.versions(table)).collect();
    let everything = snapshot(&lake.server, "");
    let mark = lake.mark();
    let idle = lake.derive(&[]).await;
    let requests = lake.since(mark);
    assert_clean(&idle);
    assert!(idle.of("date").is_empty(), "{idle:?}");
    for table in TABLES {
        let line = idle.table(table);
        assert_eq!(
            (
                &line["dates_committed"],
                &line["head"],
                &line["low"],
                &line["first"]
            ),
            (&json!(0), &json!(1_013), &json!(day(1)), &json!(FIRST)),
            "{line}"
        );
    }
    let (source, _) = assert_envelope(&reqs(&requests), &lake.lake, &lake.core);
    assert_eq!(source, 72, "the source's share: {:?}", breakdown(&requests));
    assert!(
        requests.iter().all(|entry| entry.method == "GET"),
        "a run with nothing new only reads"
    );
    assert_eq!(snapshot(&lake.server, ""), everything, "nothing changed");
    let now: Vec<Vec<u64>> = TABLES.iter().map(|table| lake.versions(table)).collect();
    assert_eq!(now, versions);
    println!(
        "idle run: {} requests: {:?}",
        requests.len(),
        breakdown(&requests)
    );
    // How often each log entry was read: a source entry at most twice (the
    // run opens each source table once and refreshes it for its one round),
    // a derived entry at most `DERIVED_ENTRY_READS` times.
    let mut reads: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in &requests {
        let rest = entry.key.split_once('/').map_or("", |(_, rest)| rest);
        if object_kind(rest.split_once('/').map_or("", |(_, rest)| rest)) == Object::Commit {
            *reads.entry(entry.key.as_str()).or_default() += 1;
        }
    }
    println!("idle run: log entry reads: {reads:?}");
    for (key, count) in &reads {
        let most = if key.starts_with("lake/") {
            2
        } else {
            DERIVED_ENTRY_READS
        };
        assert!(*count <= most, "{key} read {count} times (at most {most})");
    }
    // The newest entry of each derived table is read exactly that often:
    // one replay per record, each found in the newest entry.
    for table in TABLES {
        let newest = lake.commit_key(table, 6);
        assert_eq!(
            reads.get(newest.as_str()).copied(),
            Some(DERIVED_ENTRY_READS),
            "{newest}: {reads:?}"
        );
    }
    for table in SOURCE_TABLES.iter().chain(&TABLES) {
        let root = if TABLES.contains(table) {
            "core"
        } else {
            "lake"
        };
        let listings = breakdown(&requests)
            .get(&format!("{root}/{table} LIST"))
            .copied();
        assert!(listings.unwrap_or(0) <= 2, "{table}: {listings:?} listings");
    }
    assert!(
        requests.len() <= IDLE_REQUESTS,
        "a run with nothing new made {} requests (at most {IDLE_REQUESTS})",
        requests.len()
    );
    assert_derived(Some(&lake.server), &lake.core, &all).await;
}

/// Which erc20 commit of the scenario below loses its answer or fails.
#[derive(Clone, Copy, Debug)]
enum Hit {
    /// The append of blocks 1,010 and 1,011 to the open day 3, at version 4.
    Append,
    /// The backfill of day 2, at version 2.
    Backfill,
    /// The seal of day 3, at version 4.
    Seal,
    /// The refill of day 2 from block 1,004, at version 5, after the lake
    /// that started at block 1,006 was rebuilt from block 1,000 and adopted
    /// (version 4).
    Refill,
}

/// The first block of the lake [`Hit::Refill`] derives first: block 1,006,
/// inside day 2 (1,004 to 1,007).
const REBUILT_FROM: u64 = 1_006;

impl Hit {
    fn kind(self) -> &'static str {
        match self {
            Hit::Append => "append",
            Hit::Backfill => "backfill",
            Hit::Seal => "seal",
            Hit::Refill => "refill",
        }
    }

    /// The date and erc20 version of the commit.
    fn at(self) -> (String, u64) {
        match self {
            Hit::Append => (day(3), 4),
            Hit::Backfill => (day(2), 2),
            Hit::Seal => (day(3), 4),
            Hit::Refill => (day(2), 5),
        }
    }

    /// How many erc20 log entries there are before the run.
    fn entries_before(self) -> u64 {
        match self {
            Hit::Append | Hit::Refill => 4,
            Hit::Backfill | Hit::Seal => 2,
        }
    }

    /// The arguments of the run that meets the fault.
    fn args(self) -> &'static [&'static str] {
        match self {
            Hit::Refill => &["--adopt-source"],
            Hit::Append | Hit::Backfill | Hit::Seal => &[],
        }
    }
}

/// Brings the one-bucket scenario to the run whose erc20 commit `hit` meets
/// `fault`, runs it and returns the scenario and the run. Before it:
///
/// - `Append`: blocks 1,000 to 1,009 derived whole (versions 1 to 3), then
///   the source grows to 1,011: the run appends to day 3;
/// - `Backfill`: blocks 1,000 to 1,011, the first run with `--max-dates 0`
///   (version 1): the run backfills day 2 (version 2), then day 1;
/// - `Seal`: blocks 1,000 to 1,009 with `--max-dates 0`, then the source
///   grows to 1,013: the run appends to day 3 (2), derives day 4 (3), seals
///   day 3 (4) and backfills days 2 and 1;
/// - `Refill`: a lake of blocks 1,006 to 1,013 derived (the open day 4 at 1,
///   day 3 at 2, day 2 from block 1,006 at 3: the `first` record 1,006),
///   then every object of the lake deleted and the lake built again from
///   block 1,000 to 1,013, a new `blocks` table: the run, told
///   `--adopt-source`, adopts it (4), derives day 2 again from block 1,004
///   (5) and backfills day 1 (6).
///
/// Every request of the run is asserted to be inside the envelope of "The
/// S3 user" ([`assert_envelope`]).
async fn hit(hit: Hit, fault: s3::Fault) -> (OneBucket, Run) {
    let lake = OneBucket::start().await;
    match hit {
        Hit::Append => {
            lake.build(FIRST..=1_009).await;
            assert_clean(&lake.derive(&[]).await);
            lake.build(1_010..=1_011).await;
        }
        Hit::Backfill => {
            lake.build(FIRST..=1_011).await;
            assert_clean(&lake.derive(&["--max-dates", "0"]).await);
        }
        Hit::Seal => {
            lake.build(FIRST..=1_009).await;
            assert_clean(&lake.derive(&["--max-dates", "0"]).await);
            lake.build(1_010..=1_013).await;
        }
        Hit::Refill => {
            let blocks = chain().blocks(REBUILT_FROM..=1_013);
            let how = Build::default().flushing_every(4);
            build(&lake.lake, lake.dir.path(), &blocks, &how).await;
            let first = lake.derive(&[]).await;
            assert_clean(&first);
            for table in TABLES {
                assert_eq!(
                    first.steps(table),
                    [
                        ("start".to_owned(), day(4)),
                        ("backfill".to_owned(), day(3)),
                        ("backfill".to_owned(), day(2)),
                    ],
                    "{first:?}"
                );
                assert_eq!(
                    first.date_line(table, "backfill", &day(2))["blocks"],
                    json!([REBUILT_FROM, 1_007])
                );
            }
            assert_derived(Some(&lake.server), &lake.core, &blocks).await;
            let id = DerivedTable::open(&lake.lake, "blocks").await.table_id;
            let wiped = lake.server.objects(&lake.lake.key(""));
            assert!(!wiped.is_empty());
            for (key, _) in wiped {
                assert!(lake.server.remove(&key), "{key}");
            }
            lake.build(FIRST..=1_013).await;
            let rebuilt = DerivedTable::open(&lake.lake, "blocks").await.table_id;
            assert_ne!(rebuilt, id, "the rebuilt lake is another `blocks` table");
        }
    }
    let (_, version) = hit.at();
    let before = hit.entries_before();
    assert_eq!(lake.versions(ERC20), (0..before).collect::<Vec<_>>());
    lake.server
        .inject("PUT", &lake.commit_key(ERC20, version), fault, 1);
    let mark = lake.mark();
    let run = lake.derive(hit.args()).await;
    assert_envelope(&reqs(&lake.since(mark)), &lake.lake, &lake.core);
    (lake, run)
}

/// The blocks the scenario of [`hit`] ends with.
fn hit_blocks(hit: Hit) -> Vec<eth::Block> {
    match hit {
        Hit::Append | Hit::Backfill => chain().blocks(FIRST..=1_011),
        Hit::Seal | Hit::Refill => chain().blocks(FIRST..=1_013),
    }
}

/// A commit the store applied whose answer was lost (the connection dropped
/// after the write): the run reads the entry at the version, finds its own
/// commit id, goes on from it and exits 0. The commit was sent once, the
/// entry holds the step once, nothing after it repeats it, and a run after
/// it has nothing to do.
async fn a_lost_answer_is_recognised(hit_at: Hit) {
    let (lake, run) = hit(hit_at, s3::Fault::ApplyThenReset).await;
    let (date, version) = hit_at.at();
    let kind = hit_at.kind();
    assert_clean(&run);
    let line = run.date_line(ERC20, kind, &date);
    assert_eq!(
        (
            &line["recovered"],
            &line["attempts"],
            &line["delta_version"]
        ),
        (&json!(true), &json!(1), &json!(version)),
        "{line}"
    );
    // Every other commit of the run was answered.
    for other in run.of("date") {
        if !(other["table"] == ERC20 && other["kind"] == kind && other["date"] == date.as_str()) {
            assert_eq!(other["recovered"], false, "{other}");
        }
    }
    // Sent once, met the fault, never resent.
    let key = lake.commit_key(ERC20, version);
    let puts = lake.requests("PUT", &key);
    assert_eq!(puts.len(), 1, "{puts:?}");
    assert_eq!(puts[0].fault, Some(s3::Fault::ApplyThenReset));
    assert_eq!(puts[0].if_none_match.as_deref(), Some("*"));

    // The entry is this run's commit of the step, and each step of the run
    // is in the log once.
    let run_id = run.start()["run_id"].clone();
    let info = commit_info(&lake.entry(ERC20, version)).clone();
    assert_eq!(info["fireparq.derive.step"], kind, "{info}");
    assert_eq!(info["fireparq.derive.run_id"], run_id, "{info}");
    let committed: Vec<String> = lake
        .versions(ERC20)
        .into_iter()
        .map(|v| commit_info(&lake.entry(ERC20, v)).clone())
        .filter(|info| info["fireparq.derive.run_id"] == run_id)
        .map(|info| info["fireparq.derive.step"].as_str().unwrap().to_owned())
        .collect();
    let mut steps: Vec<String> = run.steps(ERC20).into_iter().map(|(kind, _)| kind).collect();
    if let Hit::Refill = hit_at {
        // The adoption is a commit of its own, before the steps, with a
        // `source_adopted` line and no `date` line.
        steps.insert(0, "adopt".to_owned());
    }
    assert_eq!(committed, steps, "one commit per step");
    let delta_versions: Vec<u64> = run
        .dates(ERC20)
        .iter()
        .map(|line| line["delta_version"].as_u64().unwrap())
        .collect();
    let last = *delta_versions.last().unwrap();
    assert_eq!(lake.versions(ERC20), (0..=last).collect::<Vec<_>>());
    if let Hit::Seal = hit_at {
        assert_eq!(line["data_change"], false, "{line}");
        assert_eq!(line["files_removed"], 2, "{line}");
        assert_eq!(line["rows"], line["rows_removed"], "{line}");
        let entry = lake.entry(ERC20, version);
        for action in actions_of(&entry, "remove")
            .into_iter()
            .chain(actions_of(&entry, "add"))
        {
            assert_eq!(action["dataChange"], false, "{action}");
        }
    }
    if let Hit::Refill = hit_at {
        assert_refilled(&lake, &run, version).await;
    }

    let blocks = hit_blocks(hit_at);
    assert_derived(Some(&lake.server), &lake.core, &blocks).await;
    let again = lake.derive(&[]).await;
    assert_clean(&again);
    assert!(again.of("date").is_empty(), "{again:?}");
    assert_eq!(lake.versions(ERC20), (0..=last).collect::<Vec<_>>());
    assert_derived(Some(&lake.server), &lake.core, &blocks).await;
}

/// What the run of [`Hit::Refill`] did in each table, `version` being its
/// refill's: the adoption of the rebuilt lake at the version before it (the
/// new `blocks` id recorded, the four records kept), then the refill of day
/// 2 from block 1,004 (its `date` line, its commit: day 2's one file from
/// block 1,006 replaced by one `whole` file, `dataChange: true`, the `first`
/// record 1,004), then the backfill of day 1.
async fn assert_refilled(lake: &OneBucket, run: &Run, version: u64) {
    const SOURCE_ID: &str = "fireparq.derive.sourceTableId";
    let source = DerivedTable::open(&lake.lake, "blocks").await.table_id;
    let rows = |blocks: RangeInclusive<u64>, table: &str| {
        Oracle::new(&chain().blocks(blocks)).rows(table).len()
    };
    for table in TABLES {
        let before = DerivedTable::at(&lake.core, table, version - 2).await;
        let recorded = before.property(SOURCE_ID).unwrap().to_owned();
        assert_ne!(recorded, source);
        let adopted: Vec<&Value> = run
            .of("source_adopted")
            .into_iter()
            .filter(|line| line["table"] == table)
            .collect();
        assert_eq!(adopted.len(), 1, "{run:?}");
        assert_eq!(
            (
                &adopted[0]["recorded"],
                &adopted[0]["source"],
                &adopted[0]["reason"],
                &adopted[0]["delta_version"]
            ),
            (
                &json!(recorded),
                &json!(source),
                &json!("`--adopt-source` was given, and the new lake holds the table's head block"),
                &json!(version - 1)
            ),
            "{run:?}"
        );
        let adoption = lake.entry(table, version - 1);
        assert_eq!(commit_info(&adoption)["fireparq.derive.step"], "adopt");
        let metadata = actions_of(&adoption, "metaData");
        assert_eq!(metadata.len(), 1, "{adoption:?}");
        assert_eq!(metadata[0]["configuration"][SOURCE_ID], source.as_str());
        assert!(actions_of(&adoption, "add").is_empty(), "{adoption:?}");
        let kept = progress_of_commit(&adoption, "the adoption").unwrap();
        assert_eq!(
            kept.expect_all(),
            (1, 1_013, day(2), REBUILT_FROM as i64),
            "{adoption:?}"
        );

        assert_eq!(
            run.steps(table),
            [
                ("refill".to_owned(), day(2)),
                ("backfill".to_owned(), day(1))
            ],
            "{run:?}"
        );
        let line = run.date_line(table, "refill", &day(2));
        assert_eq!(
            (
                &line["blocks"],
                &line["delta_version"],
                &line["data_change"],
                &line["files"],
                &line["files_removed"],
                &line["rows"],
                &line["rows_removed"]
            ),
            (
                &json!([1_004, 1_007]),
                &json!(version),
                &json!(true),
                &json!(1),
                &json!(1),
                &json!(rows(1_004..=1_007, table)),
                &json!(rows(REBUILT_FROM..=1_007, table))
            ),
            "{line}"
        );
        let replaced: Vec<String> = before
            .files_of(&day(2))
            .iter()
            .map(|file| file.path.clone())
            .collect();
        assert_eq!(replaced.len(), 1, "{before:?}");
        let entry = lake.entry(table, version);
        let info = commit_info(&entry);
        assert_eq!(
            (
                &info["fireparq.derive.step"],
                &info["operation"],
                &info["operationParameters"]["mode"]
            ),
            (&json!("refill"), &json!("WRITE"), &json!("Overwrite")),
            "{info}"
        );
        let removed: Vec<&Value> = actions_of(&entry, "remove");
        assert_eq!(
            removed
                .iter()
                .map(|remove| remove["path"].as_str().unwrap())
                .collect::<Vec<_>>(),
            replaced,
            "{entry:?}"
        );
        let added = actions_of(&entry, "add");
        assert_eq!(added.len(), 1, "{entry:?}");
        assert_eq!(added[0]["tags"]["fireparq.derive.kind"], "whole");
        for action in removed.into_iter().chain(added) {
            assert_eq!(action["dataChange"], true, "{action}");
        }
        let records = progress_of_commit(&entry, "the refill").unwrap();
        assert_eq!(records.expect_all(), (1, 1_013, day(2), 1_004));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_to_an_applied_append_is_recognised_as_its_own_commit() {
    a_lost_answer_is_recognised(Hit::Append).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_to_an_applied_backfill_is_recognised_as_its_own_commit() {
    a_lost_answer_is_recognised(Hit::Backfill).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_to_an_applied_seal_is_recognised_as_its_own_commit() {
    a_lost_answer_is_recognised(Hit::Seal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_to_an_applied_refill_is_recognised_as_its_own_commit() {
    a_lost_answer_is_recognised(Hit::Refill).await;
}

/// A seal whose commit `PUT` the store answers 503 without applying it: the
/// entry at the version is absent, so the outcome is unknown. The table fails
/// for the run (a `date_error`, its `table` line `failed`, exit 1) and goes
/// no further, its files are kept, and the other table finishes. The next run
/// seals the date and backfills what was left, with no duplicate and no
/// missing row; the orphan stays for the VACUUM.
#[tokio::test(flavor = "multi_thread")]
async fn a_seal_whose_commit_put_fails_unapplied_fails_the_table_and_the_next_run_seals() {
    let (lake, run) = hit(Hit::Seal, s3::Fault::Status(503)).await;
    let (sealed, version) = Hit::Seal.at();
    assert_eq!(run.status, Some(1), "{run:?}");
    assert_eq!(run.stderr, "", "nothing but JSON lines is printed");
    assert_eq!(run.lines.last().unwrap()["event"], "done", "{run:?}");
    assert_eq!(run.done()["failed"], json!([ERC20]), "{run:?}");
    for event in ["conflict", "inconsistency", "refused", "source_unsupported"] {
        assert!(run.of(event).is_empty(), "{event}: {run:?}");
    }
    // The head steps landed; the seal did not, and nothing came after it.
    assert_eq!(
        run.steps(ERC20),
        [("append".to_owned(), day(3)), ("whole".to_owned(), day(4))],
        "{run:?}"
    );
    let errors = run.of("date_error");
    assert_eq!(errors.len(), 1, "{run:?}");
    let error = errors[0];
    assert_eq!(
        (&error["table"], &error["date"], &error["kind"]),
        (&json!(ERC20), &json!(sealed), &json!("seal")),
        "{error}"
    );
    let text = error["error"].as_str().unwrap();
    assert!(
        text.contains(&format!("the commit of version {version} failed"))
            && text.contains("whether it landed is unknown")
            && text.contains("its files are kept"),
        "{text}"
    );
    let table = run.table(ERC20);
    assert_eq!(table["state"], "failed", "{table}");
    assert_eq!(table["reason"], error["error"], "{table}");
    assert_eq!(
        (
            &table["head"],
            &table["low"],
            &table["first"],
            &table["refill_pending"],
            &table["backfill_remaining_dates"]
        ),
        (
            &json!(1_013),
            &json!(day(3)),
            &json!(1_008),
            &json!(false),
            &json!(2)
        ),
        "{table}"
    );
    // The other table's seal and backfill went on.
    assert_eq!(run.table(NATIVE)["state"], "ok");
    assert_eq!(
        run.steps(NATIVE),
        [
            ("append".to_owned(), day(3)),
            ("whole".to_owned(), day(4)),
            ("seal".to_owned(), day(3)),
            ("backfill".to_owned(), day(2)),
            ("backfill".to_owned(), day(1)),
        ]
    );
    // One PUT, refused, never resent; no entry at the version.
    let key = lake.commit_key(ERC20, version);
    let puts = lake.requests("PUT", &key);
    assert_eq!(
        puts.iter().map(|put| put.status).collect::<Vec<_>>(),
        [503],
        "{puts:?}"
    );
    assert_eq!(lake.versions(ERC20), [0, 1, 2, 3]);
    // Its files are kept: day 3's two pieces and the seal's file, which no
    // commit names.
    let read = DerivedTable::open(&lake.core, ERC20).await;
    let active: Vec<String> = read
        .files_of(&sealed)
        .iter()
        .map(|file| lake.core.key(&format!("{ERC20}/{}", file.path)))
        .collect();
    assert_eq!(active.len(), 2, "{read:?}");
    let stored = data_objects(&lake.server, &lake.core, ERC20, &sealed);
    assert_eq!(stored.len(), 3, "{stored:?}");
    let orphans: Vec<&String> = stored.iter().filter(|key| !active.contains(key)).collect();
    assert_eq!(orphans.len(), 1, "{stored:?}");
    let orphan = orphans[0].clone();
    // What the table holds is right as far as it goes: days 3 and 4.
    assert_table(
        Some(&lake.server),
        &lake.core,
        ERC20,
        &chain().blocks(1_008..=1_013),
    )
    .await;

    // The next run seals day 3 and backfills days 2 and 1.
    let next = lake.derive(&[]).await;
    assert_clean(&next);
    assert_eq!(
        next.steps(ERC20),
        [
            ("seal".to_owned(), day(3)),
            ("backfill".to_owned(), day(2)),
            ("backfill".to_owned(), day(1)),
        ],
        "{next:?}"
    );
    assert!(next.steps(NATIVE).is_empty(), "{next:?}");
    let seal = next.date_line(ERC20, "seal", &sealed);
    assert_eq!(
        (
            &seal["delta_version"],
            &seal["data_change"],
            &seal["files_removed"]
        ),
        (&json!(version), &json!(false), &json!(2)),
        "{seal}"
    );
    assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
    let blocks = chain().blocks(FIRST..=1_013);
    assert_derived(Some(&lake.server), &lake.core, &blocks).await;
    // The orphan is still there, named by no add: the weekly full VACUUM's.
    assert!(object(&lake.server, &orphan).is_some());
    let read = DerivedTable::open(&lake.core, ERC20).await;
    assert!(read
        .files
        .iter()
        .all(|file| lake.core.key(&format!("{ERC20}/{}", file.path)) != orphan));
}

/// A data file's `PUT` answered 503 once is sent again under the same name
/// (data files go through the retrying client), and the file the log names
/// is whole. The commit after it is sent once.
#[tokio::test(flavor = "multi_thread")]
async fn a_data_file_put_that_fails_once_is_sent_again_and_the_file_is_whole() {
    let lake = OneBucket::start().await;
    lake.build(FIRST..=1_009).await;
    let prefix = lake.core.key(&format!("{ERC20}/date="));
    lake.server
        .inject_prefix("PUT", &prefix, s3::Fault::Status(503), 1);
    let run = lake.derive(&[]).await;
    assert_clean(&run);
    for line in run.of("date") {
        assert_eq!(
            (&line["attempts"], &line["recovered"]),
            (&json!(1), &json!(false)),
            "{line}"
        );
    }
    let puts: Vec<(String, u16)> = lake
        .server
        .log()
        .into_iter()
        .filter(|entry| entry.method == "PUT" && entry.key.starts_with(&prefix))
        .map(|entry| (entry.key, entry.status))
        .collect();
    // Three files (days 3, 2, 1), the first one sent twice.
    assert_eq!(puts.len(), 4, "{puts:?}");
    assert_eq!((puts[0].1, puts[1].1), (503, 200), "{puts:?}");
    assert_eq!(puts[0].0, puts[1].0, "the same name: {puts:?}");
    assert!(
        puts[0].0.starts_with(&format!("{prefix}{}/", day(3))),
        "{puts:?}"
    );
    let read = DerivedTable::open(&lake.core, ERC20).await;
    let retried = read
        .files
        .iter()
        .find(|file| lake.core.key(&format!("{ERC20}/{}", file.path)) == puts[0].0)
        .unwrap_or_else(|| panic!("the resent file is no active file: {read:?}"));
    let (rows, footer) = read.read_file(retried).await;
    assert_eq!(rows.len() as u64, retried.records.unwrap());
    assert_eq!(footer["firehose-parquet.derive.table"], ERC20, "{footer:?}");
    // Each commit went once.
    for version in 0..=3 {
        assert_eq!(
            lake.requests("PUT", &lake.commit_key(ERC20, version)).len(),
            1
        );
    }
    assert_derived(
        Some(&lake.server),
        &lake.core,
        &chain().blocks(FIRST..=1_009),
    )
    .await;
}

/// A log entry as delta-rs writes one for the maintenance job's `VACUUM
/// START`: a `commitInfo` alone, no progress record.
fn vacuum_start() -> Vec<u8> {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let info = json!({"commitInfo": {
        "timestamp": millis,
        "operation": "VACUUM START",
        "operationParameters": {
            "retentionCheckEnabled": true,
            "specifiedRetentionMillis": "604800000",
            "defaultRetentionMillis": "604800000"
        },
        "operationMetrics": {"numFilesToDelete": 0, "sizeOfDataToDelete": 0},
        "clientVersion": "delta-rs.1.0.0"
    }});
    format!("{info}\n").into_bytes()
}

/// Another writer's commit (the maintenance job's `VACUUM START`) takes the
/// version of a seal between its plan and its `PUT`: the proxy stores it at
/// the version as the seal's `PUT` arrives. The `PUT` is refused (412), the
/// entry is another writer's, so the run reloads, takes the date's removes
/// again from the new snapshot, keeps the file it wrote and commits at the
/// next version: one `date` line, `attempts: 2`, no conflict, exit 0.
#[tokio::test(flavor = "multi_thread")]
async fn a_seal_that_loses_its_version_to_another_writer_commits_at_the_next_one() {
    let lake = OneBucket::start().await;
    let proxy = Proxy::start(
        &lake.dir.path().join("tls"),
        &[(BUCKET, &lake.server.endpoint, &lake.server.ca_file)],
    )
    .await;
    lake.build(FIRST..=1_009).await;
    assert_clean(&lake.derive(&["--max-dates", "0"]).await);
    lake.build(1_010..=1_013).await;

    // Versions 2 and 3 are the append to day 3 and day 4; the seal plans 4.
    let taken = lake.commit_key(ERC20, 4);
    let foreign = vacuum_start();
    {
        let (server, key, bytes) = (lake.server.clone(), taken.clone(), foreign.clone());
        proxy.before("PUT", BUCKET, &taken, move || {
            server.put(&key, bytes.into());
        });
    }
    let mark = lake.mark();
    let (source, output) = lake.through(&proxy);
    let run = derive_core(
        lake.dir.path(),
        &source,
        &output,
        &["--max-dates", "0"],
        &[],
    )
    .await;
    let requests = lake.since(mark);
    assert_clean(&run);
    assert_eq!(
        proxy.hooks_left(),
        0,
        "the seal's PUT came through the proxy"
    );
    let seal = run.date_line(ERC20, "seal", &day(3));
    assert_eq!(
        (
            &seal["delta_version"],
            &seal["attempts"],
            &seal["recovered"],
            &seal["data_change"],
            &seal["files_removed"],
            &seal["files"]
        ),
        (
            &json!(5),
            &json!(2),
            &json!(false),
            &json!(false),
            &json!(2),
            &json!(1)
        ),
        "{seal}"
    );
    assert_eq!(seal["rows"], seal["rows_removed"], "{seal}");
    assert_eq!(run.date_line(NATIVE, "seal", &day(3))["attempts"], 1);

    // Version 4 was refused once, never resent; version 5 holds the seal.
    let statuses = |key: &str| {
        requests
            .iter()
            .filter(|entry| entry.method == "PUT" && entry.key == key)
            .map(|entry| entry.status)
            .collect::<Vec<u16>>()
    };
    assert_eq!(statuses(&taken), [412]);
    assert_eq!(statuses(&lake.commit_key(ERC20, 5)), [200]);
    assert!(statuses(&lake.commit_key(ERC20, 6)).is_empty());
    let stored = object(&lake.server, &taken).unwrap();
    assert_eq!(stored.to_vec(), foreign, "the other writer's entry stands");

    // The seal's file was written once, before the first attempt; its
    // removes were read again from version 4 and are day 3's two pieces.
    let pieces: Vec<String> = DerivedTable::at(&lake.core, ERC20, 3)
        .await
        .files_of(&day(3))
        .iter()
        .map(|file| file.path.clone())
        .collect();
    assert_eq!(pieces.len(), 2, "{pieces:?}");
    let entry = lake.entry(ERC20, 5);
    assert_eq!(commit_info(&entry)["fireparq.derive.step"], "seal");
    let mut removed: Vec<String> = actions_of(&entry, "remove")
        .iter()
        .map(|remove| remove["path"].as_str().unwrap().to_owned())
        .collect();
    removed.sort();
    let mut expected = pieces.clone();
    expected.sort();
    assert_eq!(removed, expected);
    let added = actions_of(&entry, "add");
    assert_eq!(added.len(), 1, "{entry:?}");
    let sealed_key = lake
        .core
        .key(&format!("{ERC20}/{}", added[0]["path"].as_str().unwrap()));
    assert_eq!(statuses(&sealed_key), [200], "written once");
    let txns: BTreeMap<String, Value> = actions_of(&entry, "txn")
        .iter()
        .map(|txn| {
            (
                txn["appId"].as_str().unwrap().to_owned(),
                txn["version"].clone(),
            )
        })
        .collect();
    let low = common::derive::read::days_of_date(&day(3));
    assert_eq!(
        txns,
        BTreeMap::from([
            ("fireparq-derive:first".to_owned(), json!(1_008)),
            ("fireparq-derive:head".to_owned(), json!(1_013)),
            ("fireparq-derive:low".to_owned(), json!(low)),
            ("fireparq-derive:version".to_owned(), json!(1)),
        ])
    );
    // Through the proxy, every request was signed and inside the envelope.
    let seen = proxy.seen();
    assert!(seen.iter().all(|seen| seen.signed), "{seen:?}");
    let seen: Vec<Req> = seen.iter().map(Req::of_proxy).collect();
    assert_envelope(&seen, &lake.lake, &lake.core);
    assert_derived(
        Some(&lake.server),
        &lake.core,
        &chain().blocks(1_008..=1_013),
    )
    .await;
}

/// Two buckets behind one endpoint (the proxy routes by bucket): the lake in
/// `lakes`, the derived tables in `derived`, both at the prefix `eth`. Derive
/// only reads the first, and writes only its own tables in the second.
#[tokio::test(flavor = "multi_thread")]
async fn the_source_and_the_output_in_two_buckets_behind_one_endpoint() {
    let dir = Scratch::new();
    let lakes = server(&dir, "tls-lakes", "lakes").await;
    let derived = server(&dir, "tls-derived", "derived").await;
    let proxy = Proxy::start(
        &dir.path().join("tls-lakes"),
        &[
            ("lakes", &lakes.endpoint, &lakes.ca_file),
            ("derived", &derived.endpoint, &derived.ca_file),
        ],
    )
    .await;
    let direct = |server: &s3::Server, name: &str| {
        Root::s3(&Bucket::new(name, &server.endpoint, &server.ca_file), "eth")
    };
    let proxied = |name: &str| Root::s3(&Bucket::new(name, &proxy.endpoint, &lakes.ca_file), "eth");
    let blocks = chain().blocks(FIRST..=1_013);
    build_into(&direct(&lakes, "lakes"), dir.path(), &blocks[..10]).await;

    let (source, output) = (proxied("lakes"), proxied("derived"));
    // Runs derive through the proxy; asserts that the lake bucket was only
    // read and is byte for byte what it was, and that every request the
    // derived bucket answered was below `eth/`.
    let derive = |args: &'static [&'static str]| {
        let (source, output) = (source.clone(), output.clone());
        let (lakes, derived, cwd) = (&lakes, &derived, dir.path());
        async move {
            let before = lakes.objects("");
            let (lakes_mark, derived_mark) = (lakes.log().len(), derived.log().len());
            let run = derive_core(cwd, &source, &output, args, &[]).await;
            let read: Vec<s3::Entry> = lakes.log().split_off(lakes_mark);
            assert!(!read.is_empty());
            assert!(read.iter().all(|entry| entry.method == "GET"), "{read:?}");
            assert_eq!(lakes.objects(""), before, "the lake bucket is untouched");
            let written: Vec<s3::Entry> = derived.log().split_off(derived_mark);
            assert!(written.iter().any(|entry| entry.method == "PUT"));
            for entry in &written {
                let path = entry.prefix.as_deref().unwrap_or(&entry.key);
                assert!(path.starts_with("eth/"), "{entry:?}");
            }
            run
        }
    };
    let first = derive(&[]).await;
    assert_clean(&first);
    assert_eq!(first.start()["source"], "s3://lakes/eth");
    assert_eq!(first.start()["output"], "s3://derived/eth");
    assert_derived(Some(&derived), &direct(&derived, "derived"), &blocks[..10]).await;
    build_into(&direct(&lakes, "lakes"), dir.path(), &blocks[10..]).await;
    let second = derive(&[]).await;
    assert_clean(&second);
    for table in TABLES {
        assert_eq!(
            second.steps(table),
            [
                ("append".to_owned(), day(3)),
                ("whole".to_owned(), day(4)),
                ("seal".to_owned(), day(3)),
            ]
        );
    }

    // Through the proxy: every request signed, inside the envelope, the
    // lake bucket only read.
    let seen = proxy.seen();
    assert!(seen.iter().all(|seen| seen.signed), "{seen:?}");
    let reqs: Vec<Req> = seen.iter().map(Req::of_proxy).collect();
    let (from_lakes, to_derived) = assert_envelope(&reqs, &source, &output);
    assert!(from_lakes > 0 && to_derived > 0);
    // The derived tables are in the derived bucket only.
    assert!(derived.objects("").iter().all(|(key, _)| TABLES
        .iter()
        .any(|table| key.starts_with(&format!("eth/{table}/")))));
    assert!(lakes
        .objects("")
        .iter()
        .all(|(key, _)| !key.contains(ERC20) && !key.contains(NATIVE)));
    assert_derived(Some(&derived), &direct(&derived, "derived"), &blocks).await;
}

/// The access key id, secret and session token of the credential test: each
/// distinctive, so that a match in the output is theirs.
const KEY_ID: &str = "DERIVES3KEYID7Q4Z";
const SECRET: &str = "derive-s3-secret-9f2c1e7a55d0";
const TOKEN: &str = "derive-s3-session-token-c3b1f00d";

/// A run that fails on a store error prints neither credential: not in the
/// `date_error` that carries the store's error, not in a source failure, not
/// on stderr.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_fails_on_the_store_prints_no_credential() {
    let lake = OneBucket::start().await;
    lake.build(FIRST..=1_009).await;
    let keys = [
        ("AWS_ACCESS_KEY_ID", KEY_ID),
        ("AWS_SECRET_ACCESS_KEY", SECRET),
        ("AWS_SESSION_TOKEN", TOKEN),
    ];
    let assert_secret = |run: &Run| {
        for text in [&run.stdout, &run.stderr] {
            for secret in [KEY_ID, SECRET, TOKEN] {
                assert!(!text.contains(secret), "{secret} printed: {run:?}");
            }
        }
    };

    // A commit the store refuses with a 500.
    lake.server
        .inject("PUT", &lake.commit_key(ERC20, 1), s3::Fault::Status(500), 1);
    let run = derive_core(lake.dir.path(), &lake.lake, &lake.core, &[], &keys).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    let errors = run.of("date_error");
    assert_eq!(errors.len(), 1, "{run:?}");
    assert_eq!(
        (&errors[0]["table"], &errors[0]["kind"], &errors[0]["date"]),
        (&json!(ERC20), &json!("start"), &json!(day(3))),
        "{run:?}"
    );
    let error = errors[0]["error"].as_str().unwrap();
    assert!(
        error.contains("the commit of version 1 failed") && error.contains("500"),
        "{error}"
    );
    assert_eq!(run.done()["failed"], json!([ERC20]), "{run:?}");
    assert_eq!(run.table(NATIVE)["state"], "ok", "{run:?}");
    assert_secret(&run);

    // The source's `blocks` log cannot be listed (403).
    lake.server.inject_list(
        &lake.lake.key("blocks/_delta_log/"),
        s3::Fault::Status(403),
        100,
    );
    let run = derive_core(lake.dir.path(), &lake.lake, &lake.core, &[], &keys).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    assert_eq!(run.done()["failed"], json!(TABLES), "{run:?}");
    for table in TABLES {
        let line = run.table(table);
        assert_eq!(line["state"], "failed", "{line}");
        let reason = line["reason"].as_str().unwrap();
        assert!(
            reason.starts_with("the source's `blocks` table: listing its log failed")
                && reason.contains("403"),
            "{reason}"
        );
    }
    assert!(run.of("date").is_empty(), "{run:?}");
    assert_secret(&run);
    // The start line shows the roots and never a key.
    assert_eq!(
        (&run.start()["source"], &run.start()["output"]),
        (&json!("s3://derive/lake"), &json!("s3://derive/core"))
    );
}

/// Without keys an `s3://` source beside a local output is read with
/// unsigned requests: no request carries an `Authorization` header, and the
/// derived tables are whole. An `s3://` output without both keys is refused
/// (exit 2, one `config_error`) before any request.
#[tokio::test(flavor = "multi_thread")]
async fn without_keys_the_source_is_read_unsigned_and_an_s3_output_is_refused() {
    let lake = OneBucket::start().await;
    let proxy = Proxy::start(
        &lake.dir.path().join("tls"),
        &[(BUCKET, &lake.server.endpoint, &lake.server.ca_file)],
    )
    .await;
    lake.build(FIRST..=1_009).await;
    let (source, output) = lake.through(&proxy);
    let ca = lake.server.ca_file.to_str().unwrap().to_owned();
    let unsigned = [
        ("AWS_ENDPOINT_URL_S3", proxy.endpoint.as_str()),
        ("AWS_REGION", REGION),
        ("SSL_CERT_FILE", ca.as_str()),
    ];
    let local = lake.dir.root("core");
    let (from, to) = (source.url(), local.url());
    let run = derive_core_raw(
        lake.dir.path(),
        &["--source", &from, "--output", &to],
        &unsigned,
    )
    .await;
    assert_clean(&run);
    let seen = proxy.seen();
    assert!(!seen.is_empty());
    assert!(
        seen.iter().all(|seen| !seen.signed),
        "a signed request: {:?}",
        seen.iter().find(|seen| seen.signed)
    );
    assert!(seen.iter().all(|seen| seen.method == "GET"), "{seen:?}");
    let reqs: Vec<Req> = seen.iter().map(Req::of_proxy).collect();
    for request in &reqs {
        let path = request.list.as_deref().unwrap_or(&request.key);
        assert!(path.starts_with("lake/"), "{request:?}");
    }
    assert_derived(None, &local, &chain().blocks(FIRST..=1_009)).await;

    // An S3 output: both keys are required, and nothing is requested.
    let mark = lake.mark();
    let seen_before = proxy.seen().len();
    let (to, half) = (output.url(), [("AWS_ACCESS_KEY_ID", KEY_ID)]);
    for keys in [&[][..], &half[..]] {
        let mut env = unsigned.to_vec();
        env.extend(keys);
        let run =
            derive_core_raw(lake.dir.path(), &["--source", &from, "--output", &to], &env).await;
        assert_eq!(run.status, Some(2), "{run:?}");
        assert_eq!(run.lines.len(), 1, "{run:?}");
        assert_eq!(run.lines[0]["event"], "config_error", "{run:?}");
        assert_eq!(
            run.lines[0]["message"],
            "--output or DERIVE_OUTPUT is an s3:// root this job writes: set \
             AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY",
            "{run:?}"
        );
        assert!(!run.stdout.contains(KEY_ID) && !run.stderr.contains(KEY_ID));
    }
    assert_eq!(proxy.seen().len(), seen_before, "no request");
    assert_eq!(lake.mark(), mark, "no request");
}

/// A small deterministic generator (splitmix64) of the wide chain's bytes.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn bytes(&mut self, count: usize) -> Vec<u8> {
        (0..count).map(|_| self.next() as u8).collect()
    }
}

/// `block` with `transfers` more well-formed ERC-20 transfers at the end of
/// its last transaction's receipt, each of its own random token, sender,
/// recipient and 256-bit amount: rows that hardly compress.
fn widen(mut block: eth::Block, transfers: u32) -> eth::Block {
    let logs = || {
        block
            .transaction_traces
            .iter()
            .flat_map(|trace| trace.receipt.iter().flat_map(|receipt| &receipt.logs))
    };
    let block_index = logs().map(|log| log.block_index).max().unwrap_or(0);
    let ordinal = logs().map(|log| log.ordinal).max().unwrap_or(0);
    let mut random = Random(block.number);
    let trace = block.transaction_traces.last_mut().unwrap();
    assert_eq!(
        trace.status,
        eth::TransactionTraceStatus::Succeeded as i32,
        "the last transaction succeeded"
    );
    let receipt = trace.receipt.as_mut().unwrap();
    let index = receipt
        .logs
        .iter()
        .map(|log| log.index + 1)
        .max()
        .unwrap_or(0);
    let topic = |address: Vec<u8>| -> bytes::Bytes { [vec![0; 12], address].concat().into() };
    for k in 0..transfers {
        receipt.logs.push(eth::Log {
            address: random.bytes(20).into(),
            topics: vec![
                TRANSFER_TOPIC.to_vec().into(),
                topic(random.bytes(20)),
                topic(random.bytes(20)),
            ],
            data: random.bytes(32).into(),
            index: index + k,
            block_index: block_index + 1 + k,
            ordinal: ordinal + 1 + u64::from(k),
        });
    }
    block
}

/// The part size of delta-rs's uploads (`DELTARS_UPLOAD_PART_SIZE` cannot go
/// below it): a file above it is a multipart upload.
const PART_SIZE: u64 = 5 * 1024 * 1024;

/// An `erc20_transfers` file above the part size goes up as a multipart
/// upload (create, two parts or more, complete) and arrives whole: the
/// stored object is the size its `add` records, and its rows are the
/// oracle's.
#[tokio::test(flavor = "multi_thread")]
async fn a_data_file_above_the_part_size_is_a_multipart_upload_and_arrives_whole() {
    let lake = OneBucket::start().await;
    let proxy = Proxy::start(
        &lake.dir.path().join("tls"),
        &[(BUCKET, &lake.server.endpoint, &lake.server.ca_file)],
    )
    .await;
    // Sixteen blocks of one day, 4,000 random transfers each.
    let wide = ProtoChain::new("2026-09-20", FIRST, 100);
    let blocks: Vec<eth::Block> = wide
        .blocks(FIRST..=FIRST + 15)
        .into_iter()
        .map(|block| widen(block, 4_000))
        .collect();
    let how = Build::default().flushing_every(16);
    build(&lake.lake, lake.dir.path(), &blocks, &how).await;
    let (source, output) = lake.through(&proxy);
    let run = derive_core(lake.dir.path(), &source, &output, &[], &[]).await;
    assert_clean(&run);
    assert_eq!(run.steps(ERC20), [("start".to_owned(), wide.day(1))]);

    let read = DerivedTable::open(&lake.core, ERC20).await;
    assert_eq!(read.files.len(), 1, "{read:?}");
    let file = &read.files[0];
    assert!(file.size > PART_SIZE, "{} bytes", file.size);
    let key = lake.core.key(&format!("{ERC20}/{}", file.path));
    let seen = proxy.seen();
    let of_file: Vec<&Seen> = seen.iter().filter(|seen| seen.key == key).collect();
    let calls: Vec<String> = of_file
        .iter()
        .map(|seen| {
            let mut names: Vec<String> = params(&seen.query).into_keys().collect();
            names.sort();
            format!("{} {}", seen.method, names.join("&"))
        })
        .collect();
    let parts = calls
        .iter()
        .filter(|call| *call == "PUT partNumber&uploadId")
        .count();
    assert!(parts >= 2, "{calls:?}");
    assert_eq!(
        calls
            .iter()
            .filter(|call| *call != "PUT partNumber&uploadId")
            .collect::<Vec<_>>(),
        ["POST uploads", "POST uploadId"],
        "{calls:?}"
    );
    assert!(of_file.iter().all(|seen| seen.status == 200), "{of_file:?}");
    // The other table's small file is one PUT.
    let native = DerivedTable::open(&lake.core, NATIVE).await;
    let native_key = lake.core.key(&format!("{NATIVE}/{}", native.files[0].path));
    let native_calls: Vec<String> = seen
        .iter()
        .filter(|seen| seen.key == native_key)
        .map(|seen| format!("{} {}", seen.method, seen.query))
        .collect();
    assert_eq!(native_calls, ["PUT "], "{native_calls:?}");
    let reqs: Vec<Req> = seen.iter().map(Req::of_proxy).collect();
    assert_envelope(&reqs, &lake.lake, &lake.core);
    // Every added transfer is a row.
    assert_eq!(
        Oracle::new(&blocks).rows(ERC20).len(),
        Oracle::new(&wide.blocks(FIRST..=FIRST + 15))
            .rows(ERC20)
            .len()
            + 16 * 4_000
    );
    assert_derived(Some(&lake.server), &lake.core, &blocks).await;
}

/// An HTTPS front of loopback S3 servers ([`super::s3`]) for the scenarios
/// the server alone cannot play: two buckets behind one endpoint (it routes
/// by bucket), whether a request was signed (it records the `Authorization`
/// header's presence), a request that meets another writer's commit (a hook
/// runs as a chosen request arrives, before it is forwarded), and multipart
/// uploads (it keeps the parts and stores the assembled object with one
/// `PUT`). It serves the first backend's own certificate, so a child that
/// trusts that server's CA trusts it. Every other request is forwarded as it
/// came, on a connection of its own; a backend that drops the connection
/// (an injected fault) makes the proxy drop the child's.
mod proxy {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::header::{HeaderMap, HeaderName, HeaderValue};
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};

    /// One request from the child, as the proxy saw it.
    #[derive(Clone, Debug)]
    pub struct Seen {
        pub method: String,
        pub bucket: String,
        /// The object key, decoded; empty for a request on the bucket.
        pub key: String,
        /// The raw query string.
        pub query: String,
        /// It carried an `Authorization` header.
        pub signed: bool,
        pub if_none_match: Option<String>,
        pub if_match: Option<String>,
        pub acl_or_tags: bool,
        /// The status answered; 599 when the connection was dropped.
        pub status: u16,
    }

    type Hook = (String, String, String, Box<dyn FnOnce() + Send>);

    struct Upload {
        parts: BTreeMap<u32, Bytes>,
    }

    struct State {
        backends: BTreeMap<String, SocketAddr>,
        connector: tokio_rustls::TlsConnector,
        seen: Mutex<Vec<Seen>>,
        uploads: Mutex<BTreeMap<String, Upload>>,
        hooks: Mutex<Vec<Hook>>,
        uploaded: AtomicU64,
    }

    pub struct Proxy {
        pub endpoint: String,
        state: Arc<State>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for Proxy {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// `%XX` sequences of a path or query decoded.
    pub fn percent_decode(text: &str) -> String {
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Some(value) = std::str::from_utf8(&bytes[i + 1..i + 3])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                {
                    out.push(value);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    impl Proxy {
        /// A proxy of `backends` (`(bucket, endpoint, ca_file)`) on a port of
        /// its own, serving the certificate a loopback server wrote to
        /// `certificates` (`leaf.pem`, `leaf.key`).
        pub async fn start(certificates: &Path, backends: &[(&str, &str, &Path)]) -> Self {
            let provider = || Arc::new(rustls::crypto::ring::default_provider());
            let chain = CertificateDer::pem_file_iter(certificates.join("leaf.pem"))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let key = PrivateKeyDer::from_pem_file(certificates.join("leaf.key")).unwrap();
            let mut server = rustls::ServerConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(chain, key)
                .unwrap();
            server.alpn_protocols = vec![b"http/1.1".to_vec()];
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));

            let mut roots = rustls::RootCertStore::empty();
            let mut addresses = BTreeMap::new();
            for (bucket, endpoint, ca) in backends {
                for certificate in CertificateDer::pem_file_iter(ca).unwrap() {
                    roots.add(certificate.unwrap()).unwrap();
                }
                let address = endpoint.strip_prefix("https://").unwrap().parse().unwrap();
                addresses.insert((*bucket).to_owned(), address);
            }
            let mut client = rustls::ClientConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            client.alpn_protocols = vec![b"http/1.1".to_vec()];

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("https://{}", listener.local_addr().unwrap());
            let state = Arc::new(State {
                backends: addresses,
                connector: tokio_rustls::TlsConnector::from(Arc::new(client)),
                seen: Mutex::new(Vec::new()),
                uploads: Mutex::new(BTreeMap::new()),
                hooks: Mutex::new(Vec::new()),
                uploaded: AtomicU64::new(0),
            });
            let served = state.clone();
            let task = tokio::spawn(async move {
                loop {
                    let Ok((socket, _)) = listener.accept().await else {
                        continue;
                    };
                    let _ = socket.set_nodelay(true);
                    let (acceptor, state) = (acceptor.clone(), served.clone());
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(socket).await else {
                            return;
                        };
                        let service = hyper::service::service_fn(move |request| {
                            let state = state.clone();
                            async move {
                                handle(&state, request).await.ok_or_else(|| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::ConnectionReset,
                                        "the backend dropped the connection",
                                    )
                                })
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .keep_alive(true)
                            .serve_connection(TokioIo::new(tls), service)
                            .await;
                    });
                }
            });
            Self {
                endpoint,
                state,
                task,
            }
        }

        /// Runs `hook` once, when the first `method` request for `key` of
        /// `bucket` arrives, before it is forwarded.
        pub fn before(
            &self,
            method: &str,
            bucket: &str,
            key: &str,
            hook: impl FnOnce() + Send + 'static,
        ) {
            self.state.hooks.lock().unwrap().push((
                method.to_owned(),
                bucket.to_owned(),
                key.to_owned(),
                Box::new(hook),
            ));
        }

        /// The hooks that have not run yet.
        pub fn hooks_left(&self) -> usize {
            self.state.hooks.lock().unwrap().len()
        }

        /// Every request from a child so far, in the order answered.
        pub fn seen(&self) -> Vec<Seen> {
            self.state.seen.lock().unwrap().clone()
        }
    }

    type Answer = (StatusCode, HeaderMap, Bytes);

    fn xml(status: StatusCode, body: String) -> Answer {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/xml"));
        (status, headers, Bytes::from(body))
    }

    /// Serves one request; `None` drops the connection without an answer.
    async fn handle(state: &State, request: Request<Incoming>) -> Option<Response<Full<Bytes>>> {
        let (parts, body) = request.into_parts();
        let body = body
            .collect()
            .await
            .map(|body| body.to_bytes())
            .unwrap_or_default();
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or_default().to_owned();
        let decoded = percent_decode(&path);
        let trimmed = decoded.trim_start_matches('/');
        let (bucket, key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
        let (bucket, key) = (bucket.to_owned(), key.to_owned());
        let header = |name: &str| {
            parts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let params: BTreeMap<String, String> = super::params(&query);
        let method = parts.method.clone();

        let hook = {
            let mut hooks = state.hooks.lock().unwrap();
            hooks
                .iter()
                .position(|(m, b, k, _)| *m == method.as_str() && *b == bucket && *k == key)
                .map(|at| hooks.remove(at))
        };
        if let Some((_, _, _, hook)) = hook {
            hook();
        }

        let answer: Option<Answer> = if !state.backends.contains_key(&bucket) {
            Some(xml(
                StatusCode::NOT_FOUND,
                "<Error><Code>NoSuchBucket</Code></Error>".into(),
            ))
        } else if method == Method::POST && !key.is_empty() && params.contains_key("uploads") {
            let id = format!("upload-{}", state.uploaded.fetch_add(1, Ordering::SeqCst));
            state.uploads.lock().unwrap().insert(
                id.clone(),
                Upload {
                    parts: BTreeMap::new(),
                },
            );
            Some(xml(
                StatusCode::OK,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                ),
            ))
        } else if method == Method::PUT && params.contains_key("uploadId") {
            let number: u32 = params["partNumber"].parse().unwrap();
            let mut uploads = state.uploads.lock().unwrap();
            match uploads.get_mut(&params["uploadId"]) {
                Some(upload) => {
                    upload.parts.insert(number, body.clone());
                    let mut headers = HeaderMap::new();
                    let etag = format!("\"part-{number}-{}\"", body.len());
                    headers.insert("etag", HeaderValue::from_str(&etag).unwrap());
                    Some((StatusCode::OK, headers, Bytes::new()))
                }
                None => Some(xml(
                    StatusCode::NOT_FOUND,
                    "<Error><Code>NoSuchUpload</Code></Error>".into(),
                )),
            }
        } else if method == Method::POST && params.contains_key("uploadId") {
            let upload = state.uploads.lock().unwrap().remove(&params["uploadId"]);
            match upload {
                Some(upload) => {
                    let whole: Vec<u8> = upload
                        .parts
                        .into_values()
                        .flat_map(|part| part.to_vec())
                        .collect();
                    let mut headers = HeaderMap::new();
                    if let Some(host) = parts.headers.get("host") {
                        headers.insert("host", host.clone());
                    }
                    if let Some(condition) = parts.headers.get("if-none-match") {
                        headers.insert("if-none-match", condition.clone());
                    }
                    headers.insert("content-length", HeaderValue::from(whole.len()));
                    let stored = forward(
                        state,
                        &bucket,
                        Method::PUT,
                        &path,
                        &headers,
                        Bytes::from(whole),
                    )
                    .await;
                    stored.map(|(status, headers, body)| {
                        if !status.is_success() {
                            return (status, headers, body);
                        }
                        let etag = headers
                            .get("etag")
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("\"\"")
                            .to_owned();
                        let mut answer = xml(
                            StatusCode::OK,
                            format!(
                                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>{etag}</ETag></CompleteMultipartUploadResult>"
                            ),
                        );
                        if let Some(version) = headers.get("x-amz-version-id") {
                            answer.1.insert("x-amz-version-id", version.clone());
                        }
                        answer
                    })
                }
                None => Some(xml(
                    StatusCode::NOT_FOUND,
                    "<Error><Code>NoSuchUpload</Code></Error>".into(),
                )),
            }
        } else if method == Method::DELETE && params.contains_key("uploadId") {
            state.uploads.lock().unwrap().remove(&params["uploadId"]);
            Some((StatusCode::NO_CONTENT, HeaderMap::new(), Bytes::new()))
        } else {
            let target = match parts.uri.path_and_query() {
                Some(target) => target.as_str().to_owned(),
                None => path.clone(),
            };
            forward(
                state,
                &bucket,
                method.clone(),
                &target,
                &parts.headers,
                body,
            )
            .await
        };

        state.seen.lock().unwrap().push(Seen {
            method: method.as_str().to_owned(),
            bucket,
            key,
            query,
            signed: parts.headers.contains_key("authorization"),
            if_none_match: header("if-none-match"),
            if_match: header("if-match"),
            acl_or_tags: header("x-amz-acl").is_some() || header("x-amz-tagging").is_some(),
            status: answer
                .as_ref()
                .map_or(599, |(status, _, _)| status.as_u16()),
        });
        let (status, headers, body) = answer?;
        let mut response = Response::builder().status(status);
        for (name, value) in &headers {
            if !is_hop_by_hop(name) {
                response = response.header(name, value);
            }
        }
        if !headers.contains_key("content-length") {
            response = response.header("content-length", body.len());
        }
        Some(response.body(Full::new(body)).unwrap())
    }

    fn is_hop_by_hop(name: &HeaderName) -> bool {
        ["connection", "keep-alive", "transfer-encoding"].contains(&name.as_str())
    }

    /// `method target` with `headers` and `body` to the backend of `bucket`,
    /// on a new connection; none when the backend dropped it.
    async fn forward(
        state: &State,
        bucket: &str,
        method: Method,
        target: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Option<Answer> {
        let address = state.backends[bucket];
        let tcp = tokio::net::TcpStream::connect(address).await.ok()?;
        let _ = tcp.set_nodelay(true);
        let name = ServerName::try_from("127.0.0.1").unwrap();
        let tls = state.connector.connect(name, tcp).await.ok()?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
            .await
            .ok()?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut request = Request::builder().method(method).uri(target);
        for (name, value) in headers {
            if !is_hop_by_hop(name) {
                request = request.header(name, value);
            }
        }
        let response = sender
            .send_request(request.body(Full::new(body)).unwrap())
            .await
            .ok()?;
        let (parts, body) = response.into_parts();
        let body = body.collect().await.ok()?.to_bytes();
        Some((parts.status, parts.headers, body))
    }
}
