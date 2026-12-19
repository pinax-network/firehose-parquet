//! `fireparq derive core` derives exactly what an independent oracle derives
//! from the protobuf (design §12, Equivalence and Rules).
//!
//! Every lake here is written by the real `fireparq build` from protobuf
//! blocks served by a loopback Firehose (`common::derive::roots::build`), and
//! every derived table is read the way a reader reads it, through a delta-rs
//! snapshot and the Parquet files its log names
//! (`common::derive::read::DerivedTable`). The oracle
//! (`common::derive::oracle::Oracle`) is PR #720's `transfer_expectations`
//! ported to the derived tables: prost-decoded blocks in, every column out,
//! amounts through `num_bigint`, nothing of `fireparq_derive`.
//!
//! - the two retained mainnet blocks, 26,049,575 and 26,000,004, each in its
//!   own lake: every row and column, the counts of #720 (190 + 1,909 ERC-20
//!   and 115 + 801 native rows) and the first row of each table pinned;
//! - a shared final-only Firehose stream for the two balance projections,
//!   idle reruns and refusals partway through a date;
//! - the synthetic chain of `common::derive::chain`: every accept and reject
//!   case of the rules with its values asserted, by name the version-3 root
//!   ordinal, the creation transaction, the NULL-data transfer and the
//!   zero-topic log; the `candidates` and `rejected` counts of every `date`
//!   line; the same rows from a lake built with
//!   `--exclude-failed-transactions`;
//! - the same synthetic chain with both roots in a bucket of the loopback S3
//!   server.

mod common;

#[path = "../examples/bench_live_flush/s3.rs"]
#[allow(dead_code)]
mod s3;

use common::derive::chain::{self, call, log, tx};
use common::derive::firehose::Firehose;
use common::derive::read::DerivedTable;
use common::derive::{
    assert_rows, build, build_payloads, derive_core, Bucket, Build, Counts, Oracle, ProtoChain,
    Root, Rows, Run, Scratch, ERC20, NATIVE, TABLES, U256_MAX,
};
use firehose_protos::eth;
use serde_json::{json, Value};

/// The synthetic chain of the rules tests: three days of four blocks from
/// block 1,000 (2026-09-20 to 2026-09-22), block 1,005 quiet (rows in the
/// lake, none derived) and block 1,010 empty (no transaction).
fn rules_chain() -> ProtoChain {
    ProtoChain::new("2026-09-20", 1_000, 4)
        .quiet(1_005..=1_005)
        .empty(1_010..=1_010)
}

const RULES_FIRST: u64 = 1_000;
const RULES_LAST: u64 = 1_011;

/// The hashes of the two retained mainnet blocks, `0x` and the
/// `identity.block_id` of their fixtures' `metadata.json`: what the lake's
/// `block_id` holds and every derived row of the block copies.
const MAINNET_26049575_ID: &str =
    "0x75711ef3918c8a730afb8bdeea4e29643637709de2fdaa7d38b5ed5b20d78749";
const MAINNET_26000004_ID: &str =
    "0xe50fb9eabec550c5fcc558314a67421d05ad5bcc838bc064c015bc6893947735";

/// Asserts what every successful run here leaves: exit 0, nothing but JSON
/// lines, no refusal, conflict, failed date or inconsistency, and both tables
/// `ok`.
fn assert_clean(run: &Run) {
    run.assert_ok();
    assert_eq!(run.stderr, "", "nothing but JSON lines is printed");
    for event in ["inconsistency", "conflict", "date_error", "refused"] {
        assert!(run.of(event).is_empty(), "{run:?}");
    }
    for table in TABLES {
        assert_eq!(run.table(table)["state"], "ok", "{run:?}");
    }
}

/// Builds `payloads` into the lake of `dir` with `how`, derives it into the
/// derived root, and returns the run, which must be clean.
async fn build_and_derive(dir: &Scratch, payloads: &[Vec<u8>], how: &Build) -> Run {
    build_payloads(&dir.lake(), dir.path(), payloads, how).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    run
}

/// Asserts that every `date` line of `run` counts the candidates and the
/// rejects `counts` gives for the line's blocks, and that its `rows` are the
/// candidates less the rejects.
fn assert_date_counts(run: &Run, counts: impl Fn(&str, u64, u64) -> Counts) {
    for table in TABLES {
        let lines = run.dates(table);
        assert!(!lines.is_empty(), "{table}: {run:?}");
        for line in lines {
            let (lo, hi) = (
                line["blocks"][0].as_u64().unwrap(),
                line["blocks"][1].as_u64().unwrap(),
            );
            let expected = counts(table, lo, hi);
            assert_eq!(line["candidates"], json!(expected.candidates), "{line}");
            assert_eq!(line["rejected"], expected.rejected_json(), "{line}");
            assert_eq!(line["rows"], json!(expected.rows), "{line}");
        }
    }
}

/// One retained mainnet block through `build` and `derive`, compared row for
/// row and column for column with the oracle; returns the derived rows of
/// both tables. Every row's `block_id` is `id`, the block's hash.
async fn mainnet(payload: Vec<u8>, id: &str, erc20: usize, native: usize) -> [Rows; 2] {
    let dir = Scratch::new();
    let block = chain::decode(&payload);
    assert_eq!(common::derive::oracle::hex(&block.hash), id);
    let oracle = Oracle::new(std::slice::from_ref(&block));
    let run = build_and_derive(&dir, &[payload], &Build::of_chain("mainnet")).await;
    let date = oracle.date_of(block.number);
    let mut derived = Vec::new();
    for (table, count) in [(ERC20, erc20), (NATIVE, native)] {
        // #720's counts, re-derived by the oracle from the protobuf.
        assert_eq!(
            oracle.rows(table).len(),
            count,
            "{table}: the oracle's count"
        );
        let read = DerivedTable::open(&dir.core(), table).await;
        // One block: the head, and the first block the date was derived from.
        assert_eq!(
            read.progress.expect_all(),
            (1, block.number as i64, date.clone(), block.number as i64),
            "{table}"
        );
        assert_eq!(read.dates(), std::slice::from_ref(&date), "{table}");
        let rows = read.rows().await;
        assert_rows(&rows, &oracle.rows(table), table);
        assert_eq!(rows.column("block_id"), vec![json!(id); count], "{table}");
        assert_eq!(read.records_of(&date), count as u64, "{table}");
        assert_eq!(run.steps(table), [("start".to_owned(), date.clone())]);
        derived.push(rows);
    }
    assert_date_counts(&run, |table, lo, hi| oracle.counts(table, lo, hi));
    let native_rows = derived.pop().unwrap();
    [derived.pop().unwrap(), native_rows]
}

#[tokio::test(flavor = "multi_thread")]
async fn mainnet_block_26049575_derives_what_the_oracle_derives() {
    let [erc20, native] = mainnet(chain::mainnet_26049575(), MAINNET_26049575_ID, 190, 115).await;
    // #720's pinned values: transaction 0's USDT transfer of 399,700,000,
    // and call 1 of transaction 2, 267,080,795,608,303 wei.
    assert_eq!(
        erc20.object(0),
        json!({
            "block_num": 26_049_575,
            "block_id": MAINNET_26049575_ID,
            "timestamp": 1_790_280_203_000_000_i64,
            "tx_hash": "0xeb47dfba77175bff19d6a2a75f0970702400a637f83d6beece8f8e1dc7d09973",
            "tx_index": 0,
            "log_index": 0,
            "block_index": 0,
            "ordinal": 14,
            "contract_address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "from": "0x4b0b76ef0ce8755073b3eabcafcd50505b2160a0",
            "to": "0x1b5f9af4445d13bcf9b289b6fb6f1fef076a1223",
            "amount": "399700000",
            "tx_from": "0x4b0b76ef0ce8755073b3eabcafcd50505b2160a0",
            "tx_to": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "date": "2026-09-24"
        })
    );
    assert_eq!(
        native.object(0),
        json!({
            "block_num": 26_049_575,
            "block_id": MAINNET_26049575_ID,
            "timestamp": 1_790_280_203_000_000_i64,
            "tx_hash": "0x91e6da17017b0896e5c546aceb2e46e0014fa30f2f3d7e15778650a5b9ff58b1",
            "tx_index": 2,
            "call_index": 1,
            "depth": 0,
            "ordinal": 35,
            "call_type": "CALL",
            "from": "0x0abbc482fbd91dbf413e3d6cc5622e03552ac13a",
            "to": "0x1c0985d297545850275d9ff1913fe9a88825de5e",
            "amount": "267080795608303",
            "tx_from": "0x0abbc482fbd91dbf413e3d6cc5622e03552ac13a",
            "tx_to": "0x1c0985d297545850275d9ff1913fe9a88825de5e",
            "date": "2026-09-24"
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mainnet_block_26000004_derives_what_the_oracle_derives() {
    let [erc20, native] = mainnet(chain::mainnet_26000004(), MAINNET_26000004_ID, 1_909, 801).await;
    // #720's pinned values: transaction 11's CRV transfer, and call 7 of
    // transaction 0, 0.0891 ether one level down.
    assert_eq!(
        erc20.object(0),
        json!({
            "block_num": 26_000_004,
            "block_id": MAINNET_26000004_ID,
            "timestamp": 1_789_681_811_000_000_i64,
            "tx_hash": "0x88c5c964666e22d6ad90880ae21e924a85561a62686dd9e9255e4c4ad5c205f9",
            "tx_index": 11,
            "log_index": 0,
            "block_index": 46,
            "ordinal": 482,
            "contract_address": "0xd533a949740bb3306d119cc777fa900ba034cd52",
            "from": "0x51c72848c68a965f66fa7a88855f9f7784502a7f",
            "to": "0x4ebdf703948ddcea3b11f675b4d1fba9d2414a14",
            "amount": "3253195078445409763328",
            "tx_from": "0x50581cc596f1aa7169eaa6c04f963d4755ef63f1",
            "tx_to": "0x51c72848c68a965f66fa7a88855f9f7784502a7f",
            "date": "2026-09-17"
        })
    );
    assert_eq!(
        native.object(0),
        json!({
            "block_num": 26_000_004,
            "block_id": MAINNET_26000004_ID,
            "timestamp": 1_789_681_811_000_000_i64,
            "tx_hash": "0x270d3d0922f351e5f1c5307243c54916c4ebcfb2a3d205f64a4bec80dbcaaf37",
            "tx_index": 0,
            "call_index": 7,
            "depth": 1,
            "ordinal": 32,
            "call_type": "CALL",
            "from": "0x958c41181182e76f221331b2755b77d9e1426a98",
            "to": "0xd5a9c4a92dde274e126f82b215fccb511147cd8e",
            "amount": "89100000000000000",
            "tx_from": "0xd5a9c4a92dde274e126f82b215fccb511147cd8e",
            "tx_to": "0x958c41181182e76f221331b2755b77d9e1426a98",
            "date": "2026-09-17"
        })
    );
}

const BALANCES: [&str; 2] = ["erc20_balances", "native_balances"];

async fn balances(dir: &Scratch, server: &Firehose, tables: &str) -> Run {
    derive_core(
        dir.path(),
        &dir.lake(),
        &dir.core(),
        &["--tables", tables, "--balances-endpoint", &server.endpoint],
        &[],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ethereum_genesis_replays_against_the_lookahead_clock() {
    for timestamp in [None, Some(prost_types::Timestamp::default())] {
        let dir = Scratch::new();
        let hash: prost::bytes::Bytes = vec![
            0xd4, 0xe5, 0x67, 0x40, 0xf8, 0x76, 0xae, 0xf8, 0xc0, 0x10, 0xb8, 0x6a, 0x40, 0xd5,
            0xf5, 0x67, 0x45, 0xa1, 0x18, 0xd0, 0x90, 0x6a, 0x34, 0xe6, 0x9a, 0xec, 0x8c, 0x0d,
            0xb1, 0xcb, 0x8f, 0xa3,
        ]
        .into();
        let genesis = eth::Block {
            ver: 3,
            hash: hash.clone(),
            header: Some(eth::BlockHeader {
                hash: hash.clone(),
                parent_hash: vec![0; 32].into(),
                state_root: vec![1; 32].into(),
                timestamp,
                ..Default::default()
            }),
            balance_changes: vec![eth::BalanceChange {
                reason: eth::balance_change::Reason::GenesisBalance as i32,
                address: vec![2; 20].into(),
                new_value: Some(eth::BigInt {
                    bytes: vec![7].into(),
                }),
                ordinal: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        // A 1.x build gets the canonical timestamp by looking ahead to block 1.
        let mut next = ProtoChain::new("2015-07-30", 1, 1).empty(1..=1).block(1);
        next.ver = 3;
        let header = next.header.as_mut().unwrap();
        header.parent_hash = hash;
        header.state_root = vec![3; 32].into();
        header.timestamp.as_mut().unwrap().seconds = 1_438_269_988;
        let blocks = [chain::payload(&genesis), chain::payload(&next)];
        build_payloads(
            &dir.lake(),
            dir.path(),
            &blocks,
            &Build::of_chain("mainnet"),
        )
        .await;
        let server = Firehose::start("mainnet", &blocks);
        let tables = BALANCES.join(",");
        balances(&dir, &server, &tables).await.assert_ok();
        for table in BALANCES {
            let output = DerivedTable::open(&dir.core(), table).await;
            assert_eq!(output.progress.first, Some(0));
            assert_eq!(output.progress.head, Some(1));
        }
        assert!(balances(&dir, &server, &tables).await.of("date").is_empty());
        assert_eq!(server.requests(), 1);
        let native = DerivedTable::open(&dir.core(), "native_balances").await;
        let rows = native.rows_of("2015-07-30").await.in_blocks(0, 0);
        assert_eq!(
            rows.column("timestamp"),
            vec![json!(1_438_269_988_000_000_i64)]
        );
        assert_eq!(rows.column("amount"), vec![json!("7")]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn balances_share_one_final_stream_alongside_transfers_and_skip_an_idle_rerun() {
    let dir = Scratch::new();
    let payloads = [chain::mainnet_26049575()];
    build_payloads(
        &dir.lake(),
        dir.path(),
        &payloads,
        &Build::of_chain("mainnet"),
    )
    .await;
    // The loopback Firehose marks blocks final only on a final-only request.
    let server = Firehose::start("mainnet", &payloads);
    let run = balances(
        &dir,
        &server,
        "erc20_transfers,native_transfers,erc20_balances,native_balances",
    )
    .await;
    assert_clean(&run);
    assert_eq!(server.requests(), 1, "one stream for both projections");
    let date = "2026-09-24";
    let mut versions = Vec::new();
    for (table, count) in [
        (ERC20, 190),
        (NATIVE, 115),
        ("erc20_balances", 276),
        ("native_balances", 250),
    ] {
        assert_eq!(run.table(table)["state"], "ok", "{run:?}");
        let read = DerivedTable::open(&dir.core(), table).await;
        versions.push((table, read.version));
        assert_eq!(
            read.progress.expect_all(),
            (1, 26_049_575, date.to_owned(), 26_049_575)
        );
        assert_eq!(read.records_of(date), count);
        if !BALANCES.contains(&table) {
            continue;
        }
        let line = run.date_line(table, "start", date);
        assert_eq!(line["rows"], count);
        assert_eq!(line["candidates"], count);
        let rows = read.rows().await;
        assert_eq!(rows.len() as u64, count);
        assert_eq!(
            rows.column("block_id"),
            vec![json!(MAINNET_26049575_ID); rows.len()]
        );
        let expected = if table == "erc20_balances" {
            json!({
                "block_num": 26_049_575,
                "block_id": MAINNET_26049575_ID,
                "timestamp": 1_790_280_203_000_000_i64,
                "contract_address": "0x0000000000c5dc95539589fbd24be07c6c14eca4",
                "address": "0x000000000004444c5dc75cb358380d2e3de08a90",
                "amount": "160641058541782819533210305",
                "date": date
            })
        } else {
            json!({
                "block_num": 26_049_575,
                "block_id": MAINNET_26049575_ID,
                "timestamp": 1_790_280_203_000_000_i64,
                "address": "0x0000000000000068f116a894984e2db1123eb395",
                "amount": "0",
                "date": date
            })
        };
        assert_eq!(rows.object(0), expected);
    }

    let idle = balances(&dir, &server, &BALANCES.join(",")).await;
    idle.assert_ok();
    assert!(idle.of("date").is_empty(), "{idle:?}");
    assert_eq!(server.requests(), 1, "no RPC on an idle run");
    for (table, version) in versions {
        assert_eq!(
            DerivedTable::open(&dir.core(), table).await.version,
            version
        );
    }
}

/// Close the retained mainnet day with a synthetic successor after UTC
/// midnight. The daily command needs neither the stream nor its credentials.
#[tokio::test(flavor = "multi_thread")]
async fn daily_reads_core_without_replay_and_duckdb_reads_both_intervals() {
    let dir = Scratch::new();
    let first = chain::mainnet_26049575();
    let mut next = ProtoChain::new("2026-09-25", 26_049_576, 1)
        .empty(26_049_576..=26_049_576)
        .block(26_049_576);
    let header = next.header.as_mut().unwrap();
    header.parent_hash = chain::decode(&first).hash;
    header.state_root = vec![2; 32].into();
    let payloads = [first, chain::payload(&next)];
    build_payloads(
        &dir.lake(),
        dir.path(),
        &payloads,
        &Build::of_chain("mainnet"),
    )
    .await;
    let server = Firehose::start("mainnet", &payloads);
    balances(&dir, &server, &BALANCES.join(","))
        .await
        .assert_ok();
    drop(server);
    for pass in 0..2 {
        let run =
            common::derive::derive_job("daily", dir.path(), &dir.lake(), &dir.core(), &[], &[])
                .await;
        run.assert_ok();
        assert_eq!(run.start()["mode"], "daily");
        assert_eq!(
            run.of("date").len(),
            if pass == 0 { 2 } else { 0 },
            "{run:?}"
        );
        for table in ["erc20_balances_daily", "native_balances_daily"] {
            assert_eq!(run.table(table)["through"], "2026-09-24");
        }
    }
    if let Some(duckdb) = common::DuckDb::open(dir.path()) {
        for (table, count) in [("erc20_balances", 276), ("native_balances", 250)] {
            let columns = if table == "erc20_balances" {
                "address, contract_address"
            } else {
                "address"
            };
            let values=duckdb.query(&format!(
                "SELECT 'daily' AS q, count(*) AS n FROM delta_scan('core/{table}_daily')
                 WHERE valid_from = DATE '2026-09-24' AND valid_to = DATE '9999-12-31';
                 SELECT 'missing' AS q, count(*) AS n FROM (
                    SELECT {columns}, amount, block_num, timestamp FROM delta_scan('core/{table}')
                    WHERE date = DATE '2026-09-24'
                    EXCEPT ALL
                    SELECT {columns}, amount, block_num, timestamp FROM delta_scan('core/{table}_daily')
                 );"
            ));
            assert_eq!(common::number(&values["daily"][0]["n"]), count);
            assert_eq!(common::number(&values["missing"][0]["n"]), 0);
        }
    }
}

/// Creating a table can precede a failed first date. Neither its files nor
/// its head can become visible until the entire date has been projected.
async fn no_balance_commit(dir: &Scratch, table: &str) {
    if DerivedTable::exists(&dir.core(), table).await {
        let read = DerivedTable::open(&dir.core(), table).await;
        assert!(read.files.is_empty(), "{read:?}");
        assert_eq!(read.progress.head, None, "{read:?}");
        assert_eq!(read.progress.low, None, "{read:?}");
        assert_eq!(read.progress.first, None, "{read:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn balances_refuse_a_different_or_incomplete_stream_without_publishing_a_partial_date() {
    let dir = Scratch::new();
    let first = chain::mainnet_26049575();
    let mut next = ProtoChain::new("2026-09-24", 26_049_576, 1)
        .empty(26_049_576..=26_049_576)
        .block(26_049_576);
    // The next block is a synthetic successor on the same date. Producer
    // version 6 is outside the ERC-20 projection's supported range.
    next.ver = 6;
    let header = next.header.as_mut().unwrap();
    header.parent_hash = chain::decode(&first).hash;
    header.state_root = vec![2; 32].into();
    header.timestamp.as_mut().unwrap().seconds = 1_790_280_215;
    let valid = [first, chain::payload(&next)];
    build_payloads(&dir.lake(), dir.path(), &valid, &Build::of_chain("mainnet")).await;

    let mut wrong_hash = next.clone();
    wrong_hash.hash = vec![0x55; 32].into();
    wrong_hash.header.as_mut().unwrap().hash = wrong_hash.hash.clone();
    let mut wrong_time = next;
    wrong_time
        .header
        .as_mut()
        .unwrap()
        .timestamp
        .as_mut()
        .unwrap()
        .seconds += 1;
    let different = [valid[0].clone(), chain::payload(&wrong_hash)];
    let later = [valid[0].clone(), chain::payload(&wrong_time)];
    let tables = BALANCES.join(",");
    for (case, payloads) in [
        ("wrong hash", &different[..]),
        ("wrong time", &later[..]),
        ("missing first block", &valid[1..]),
        ("missing last block", &valid[..1]),
    ] {
        let server = Firehose::start("mainnet", payloads);
        let run = balances(&dir, &server, &tables).await;
        assert_eq!(run.status, Some(1), "{case}: {run:?}");
        assert!(server.requests() > 0, "{case}: {run:?}");
        assert!(run.of("date").is_empty(), "{case}: {run:?}");
        for table in BALANCES {
            assert_eq!(run.table(table)["state"], "failed", "{case}: {run:?}");
            no_balance_commit(&dir, table).await;
        }
    }

    // Both blocks now match. A table-specific refusal still leaves the
    // other projection free to commit the complete range.
    let server = Firehose::start("mainnet", &valid);
    let run = balances(&dir, &server, &tables).await;
    assert_eq!(run.status, Some(1), "{run:?}");
    assert_eq!(server.requests(), 1);
    assert_eq!(run.done()["failed"], json!(["erc20_balances"]), "{run:?}");
    no_balance_commit(&dir, "erc20_balances").await;
    let native = DerivedTable::open(&dir.core(), "native_balances").await;
    assert_eq!(native.progress.head, Some(26_049_576));
    assert_eq!(native.progress.first, Some(26_049_575));
    assert!(!native.files.is_empty());
}

/// The oracle's own counts of one full, one quiet and one empty block,
/// worked out by hand from the catalogue of `common::derive::chain`: the
/// oracle is pinned, so a derive and an oracle wrong the same way cannot
/// agree unseen.
#[test]
fn the_oracle_counts_the_rules_blocks_as_worked_out_by_hand() {
    let chain = rules_chain();
    let oracle = Oracle::new(&chain.blocks(RULES_FIRST..=RULES_LAST));
    let counts = |table: &str, block: u64| {
        let counts = oracle.counts(table, block, block);
        (counts.candidates, counts.rows, counts.rejected_json())
    };
    // Block 1,000, full: the catalogue's 18 transfer candidates (5 rows; 4
    // topics, 2 address_length, 2 topic_length, 2 padding and 3 data_length
    // rejects, the NULL-data log among them; the other event and the
    // zero-topic log are no candidates), 2 candidates in each of the 3
    // unsuccessful transactions, the creation's transfer and 1 + 1000 % 4
    // plain transfer.
    assert_eq!(
        counts(ERC20, 1_000),
        (
            26,
            7,
            json!({"tx_status": 6, "topics": 4, "address_length": 2, "topic_length": 2,
                   "padding": 2, "data_length": 3})
        )
    );
    // Its calls: the catalogue's 6 candidates (root, CREATE, leading zero,
    // depth 2; a 19-byte caller and a 21-byte callee rejected), 3 in each
    // unsuccessful transaction, the creation's 3 and, in an even block, the
    // plain transaction's root and inner call.
    assert_eq!(
        counts(NATIVE, 1_000),
        (20, 9, json!({"tx_status": 9, "address_length": 2}))
    );
    // Block 1,001 (odd: no value on the plain root; 1 + 1001 % 4 = 2
    // transfers).
    assert_eq!(counts(ERC20, 1_001).1, 8);
    assert_eq!(counts(NATIVE, 1_001).1, 8);
    // Block 1,002 has no plain transaction (a multiple of 3).
    assert_eq!(counts(ERC20, 1_002).1, 6);
    assert_eq!(counts(NATIVE, 1_002).1, 7);
    // Quiet: one candidate of each table, in its failed transaction.
    assert_eq!(
        counts(ERC20, 1_005),
        (
            1,
            0,
            json!({"tx_status": 1, "topics": 0, "address_length": 0, "topic_length": 0,
                   "padding": 0, "data_length": 0})
        )
    );
    assert_eq!(
        counts(NATIVE, 1_005),
        (1, 0, json!({"tx_status": 1, "address_length": 0}))
    );
    // Empty: nothing.
    assert_eq!(counts(ERC20, 1_010).0, 0);
    assert_eq!(counts(NATIVE, 1_010).0, 0);
    // A lake without the unsuccessful transactions has none of their
    // candidates, and the same rows.
    let without = oracle.counts_without_failed(ERC20, 1_000, 1_000);
    assert_eq!((without.candidates, without.rows), (20, 7));
    assert_eq!(without.rejected["tx_status"], 0);
    let without = oracle.counts_without_failed(NATIVE, 1_005, 1_005);
    assert_eq!((without.candidates, without.rows), (0, 0));
}

/// The transaction `index` of `block`.
fn trace(block: &eth::Block, index: u32) -> &eth::TransactionTrace {
    block
        .transaction_traces
        .iter()
        .find(|trace| trace.index == index)
        .unwrap_or_else(|| panic!("block {} has no transaction {index}", block.number))
}

/// The `erc20_transfers` row of the catalogue log `position` of `block`, as
/// the chain's naming functions and the protobuf's ordinal say it must be,
/// with `from`, `to` and `amount` given.
fn catalogue_transfer(
    chain: &ProtoChain,
    block: &eth::Block,
    position: u32,
    from: String,
    to: String,
    amount: &str,
) -> Value {
    let b = block.number;
    let log = &trace(block, tx::CATALOGUE).receipt.as_ref().unwrap().logs[position as usize];
    json!({
        "block_num": b,
        "block_id": chain::block_hash(b),
        "timestamp": chain.seconds_of(b) * 1_000_000,
        "tx_hash": chain::tx_hash(b, tx::CATALOGUE),
        "tx_index": tx::CATALOGUE,
        "log_index": 2 * position,
        "block_index": position,
        "ordinal": log.ordinal,
        "contract_address": chain::token(b, tx::CATALOGUE),
        "from": from,
        "to": to,
        "amount": amount,
        "tx_from": chain::sender(b, tx::CATALOGUE),
        "tx_to": chain::recipient(b, tx::CATALOGUE),
        "date": chain.date_of(b)
    })
}

/// The `native_transfers` row of call `call_index` of transaction `index` of
/// `block`, with the fields a case changes given in `with`.
fn call_row(
    chain: &ProtoChain,
    block: &eth::Block,
    index: u32,
    call_index: u32,
    with: Value,
) -> Value {
    let b = block.number;
    let call = &trace(block, index).calls[call_index as usize - 1];
    let mut row = json!({
        "block_num": b,
        "block_id": chain::block_hash(b),
        "timestamp": chain.seconds_of(b) * 1_000_000,
        "tx_hash": chain::tx_hash(b, index),
        "tx_index": index,
        "call_index": call_index,
        "depth": call.depth,
        "ordinal": call.begin_ordinal,
        "call_type": "CALL",
        "from": chain::caller(b, index, call_index),
        "to": chain::callee(b, index, call_index),
        "amount": chain::value(b, index, call_index).to_string(),
        "tx_from": chain::sender(b, index),
        "tx_to": chain::recipient(b, index),
        "date": chain.date_of(b)
    });
    for (key, value) in with.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

/// The one row of `rows` at `key`.
fn row_at(rows: &Rows, key: &[(&str, u64)]) -> Value {
    let key: Vec<(&str, Value)> = key.iter().map(|(k, v)| (*k, json!(v))).collect();
    rows.one(&key)
}

/// The rules chain through `build` with `how`, then `derive`: the derived
/// rows equal the oracle's, every value of the rule cases is the one the
/// chain says, and the `date` lines count what the oracle counts.
async fn rules(how: Build) -> (Scratch, Run) {
    let chain = rules_chain();
    let blocks = chain.blocks(RULES_FIRST..=RULES_LAST);
    let oracle = Oracle::new(&blocks);
    let dir = Scratch::new();
    build(&dir.lake(), dir.path(), &blocks, &how).await;
    let run = derive_core(dir.path(), &dir.lake(), &dir.core(), &[], &[]).await;
    assert_clean(&run);
    for table in TABLES {
        assert_eq!(
            run.steps(table),
            [
                ("start".to_owned(), chain.day(3)),
                ("backfill".to_owned(), chain.day(2)),
                ("backfill".to_owned(), chain.day(1)),
            ],
            "{run:?}"
        );
    }
    if how.exclude_failed_transactions {
        assert_date_counts(&run, |t, lo, hi| oracle.counts_without_failed(t, lo, hi));
    } else {
        assert_date_counts(&run, |t, lo, hi| oracle.counts(t, lo, hi));
    }

    let erc20 = DerivedTable::open(&dir.core(), ERC20).await;
    let native = DerivedTable::open(&dir.core(), NATIVE).await;
    for read in [&erc20, &native] {
        assert_eq!(
            read.progress.expect_all(),
            (1, RULES_LAST as i64, chain.day(1), RULES_FIRST as i64),
            "{}",
            read.name
        );
        assert_eq!(read.dates(), [chain.day(1), chain.day(2), chain.day(3)]);
    }
    let (erc20, native) = (erc20.rows().await, native.rows().await);
    assert_rows(&erc20, &oracle.rows(ERC20), ERC20);
    assert_rows(&native, &oracle.rows(NATIVE), NATIVE);

    // No transfer is mistaken for another: every (from, to) pair is its own,
    // and no row's sender is the transaction's.
    for (rows, table) in [(&erc20, ERC20), (&native, NATIVE)] {
        let mut pairs = rows.keys(&["from", "to"]);
        let all = pairs.len();
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        pairs.dedup();
        assert_eq!(pairs.len(), all, "{table}: a (from, to) pair twice");
        for row in rows.objects() {
            assert_ne!(row["from"], row["tx_from"], "{table}: {row}");
        }
    }

    // Values, case by case, in an even (version 4) and an odd (version 3)
    // full block.
    let zero = chain::zero_address();
    for b in [1_000, 1_001] {
        let block = &blocks[(b - RULES_FIRST) as usize];
        let at = |position: u32| {
            row_at(
                &erc20,
                &[("block_num", b), ("block_index", position.into())],
            )
        };
        let holder = |position| chain::holder(b, tx::CATALOGUE, position);
        let receiver = |position| chain::receiver(b, tx::CATALOGUE, position);
        let amount = |position| chain::amount(b, tx::CATALOGUE, position).to_string();
        assert_eq!(
            at(log::MAX),
            catalogue_transfer(
                &chain,
                block,
                log::MAX,
                holder(log::MAX),
                receiver(log::MAX),
                U256_MAX
            )
        );
        assert_eq!(
            at(log::MINT_OF_ZERO),
            catalogue_transfer(
                &chain,
                block,
                log::MINT_OF_ZERO,
                zero.clone(),
                receiver(log::MINT_OF_ZERO),
                "0"
            )
        );
        assert_eq!(
            at(log::BURN),
            catalogue_transfer(
                &chain,
                block,
                log::BURN,
                holder(log::BURN),
                zero.clone(),
                &amount(log::BURN)
            )
        );
        assert_eq!(
            at(log::TO_SELF),
            catalogue_transfer(
                &chain,
                block,
                log::TO_SELF,
                holder(log::TO_SELF),
                holder(log::TO_SELF),
                &amount(log::TO_SELF)
            )
        );
        let wide = (num_bigint::BigUint::from(1u8) << 128u32)
            + num_bigint::BigUint::from(chain::amount(b, tx::CATALOGUE, log::WIDE));
        assert_eq!(
            at(log::WIDE),
            catalogue_transfer(
                &chain,
                block,
                log::WIDE,
                holder(log::WIDE),
                receiver(log::WIDE),
                &wide.to_string()
            )
        );
        // The catalogue's rows are those five; its 13 malformed candidates,
        // its other event and its zero-topic log are none.
        let catalogue =
            erc20.filter(|row| row["block_num"] == b && row["tx_index"] == tx::CATALOGUE);
        assert_eq!(
            catalogue.column("block_index"),
            [
                log::MAX,
                log::MINT_OF_ZERO,
                log::BURN,
                log::TO_SELF,
                log::WIDE
            ]
            .map(|p| json!(p))
        );
        // No row of a transaction that did not succeed.
        for index in [tx::FAILED, tx::REVERTED, tx::UNKNOWN] {
            let found =
                |rows: &Rows| rows.find(&[("block_num", json!(b)), ("tx_index", json!(index))]);
            assert!(
                found(&erc20).is_empty() && found(&native).is_empty(),
                "{b} {index}"
            );
        }

        // Calls: the root once (its value is the transaction's too), the
        // CREATE at depth 1, the value with a leading zero byte, the call at
        // depth 2; nothing else of the catalogue.
        let call_at = |index: u32, call_index: u32| {
            row_at(
                &native,
                &[
                    ("block_num", b),
                    ("tx_index", index.into()),
                    ("call_index", call_index.into()),
                ],
            )
        };
        let calls = native.filter(|row| row["block_num"] == b && row["tx_index"] == tx::CATALOGUE);
        assert_eq!(
            calls.column("call_index"),
            [call::ROOT, call::CREATE, call::LEADING_ZERO, call::DEEP].map(|c| json!(c))
        );
        let root = trace(block, tx::CATALOGUE);
        let version_3 = block.ver == 3;
        assert_eq!(version_3, b % 2 == 1, "an odd block is a version 3 block");
        // Version 3 records a root call at ordinal 0: the row takes the
        // transaction's begin ordinal. Version 4 records its own.
        let root_ordinal = if version_3 {
            assert_eq!(root.calls[0].begin_ordinal, 0);
            root.begin_ordinal
        } else {
            assert_ne!(root.calls[0].begin_ordinal, 0);
            root.calls[0].begin_ordinal
        };
        assert_eq!(
            call_at(tx::CATALOGUE, call::ROOT),
            call_row(
                &chain,
                block,
                tx::CATALOGUE,
                call::ROOT,
                json!({"amount": U256_MAX, "ordinal": root_ordinal})
            )
        );
        assert_eq!(
            call_at(tx::CATALOGUE, call::CREATE),
            call_row(
                &chain,
                block,
                tx::CATALOGUE,
                call::CREATE,
                json!({"call_type": "CREATE", "depth": 1})
            )
        );
        assert_eq!(
            call_at(tx::CATALOGUE, call::LEADING_ZERO),
            call_row(&chain, block, tx::CATALOGUE, call::LEADING_ZERO, json!({}))
        );
        assert_eq!(
            call_at(tx::CATALOGUE, call::DEEP),
            call_row(
                &chain,
                block,
                tx::CATALOGUE,
                call::DEEP,
                json!({"depth": 2})
            )
        );

        // The creation transaction: `tx_to` is the created contract, the
        // root is a CREATE with value to it, and the contract passes value
        // on and emits a transfer. In version 3 its root takes the
        // transaction's ordinal, and an inner call recorded at 0 keeps 0.
        let creation = trace(block, tx::CREATION);
        let created = chain::created(b);
        let creation_root = if version_3 {
            creation.begin_ordinal
        } else {
            creation.calls[0].begin_ordinal
        };
        assert_eq!(
            call_at(tx::CREATION, 1),
            call_row(
                &chain,
                block,
                tx::CREATION,
                1,
                json!({"call_type": "CREATE", "to": created, "tx_to": created, "ordinal": creation_root})
            )
        );
        for call_index in [2, 3] {
            let inner = call_at(tx::CREATION, call_index);
            assert_eq!(
                inner,
                call_row(
                    &chain,
                    block,
                    tx::CREATION,
                    call_index,
                    json!({"from": created, "tx_to": created})
                )
            );
            if version_3 && call_index == 3 {
                assert_eq!(inner["ordinal"], 0, "an inner call keeps its ordinal 0");
            }
        }
        let transfer = erc20.one(&[("block_num", json!(b)), ("tx_index", json!(tx::CREATION))]);
        assert_eq!(
            (
                &transfer["contract_address"],
                &transfer["tx_to"],
                &transfer["amount"]
            ),
            (
                &json!(created),
                &json!(created),
                &json!(chain::amount(b, tx::CREATION, 0).to_string())
            )
        );
    }

    // The lake holds the shapes the rules must reject: the NULL-data
    // transfer and the zero-topic log are rows of `logs`, the version-3 root
    // is recorded at ordinal 0 in `calls`.
    let logs = DerivedTable::open(&dir.lake(), "logs").await.rows().await;
    let raw_log = |b: u64, position: u32| {
        logs.one(&[
            ("block_num", json!(b)),
            ("tx_index", json!(tx::CATALOGUE)),
            ("log_index", json!(2 * position)),
        ])
    };
    let no_data = raw_log(1_001, log::NO_DATA);
    assert_eq!(no_data["data"], Value::Null, "{no_data}");
    assert!(
        no_data["topic2"].is_string() && no_data["topic3"].is_null(),
        "{no_data}"
    );
    let no_topics = raw_log(1_001, log::NO_TOPICS);
    assert_eq!(no_topics["topic0"], Value::Null, "{no_topics}");
    assert!(no_topics["data"].is_string(), "{no_topics}");
    for (b, position) in [(1_001, log::NO_DATA), (1_001, log::NO_TOPICS)] {
        let found = erc20.find(&[("block_num", json!(b)), ("block_index", json!(position))]);
        assert!(found.is_empty(), "{found:?}");
    }
    let raw_calls = DerivedTable::open(&dir.lake(), "calls").await.rows().await;
    let raw_root = raw_calls.one(&[
        ("block_num", json!(1_001)),
        ("tx_index", json!(tx::CATALOGUE)),
        ("call_index", json!(call::ROOT)),
    ]);
    assert_eq!(
        (&raw_root["depth"], &raw_root["begin_ordinal"]),
        (&json!(0), &json!(0))
    );

    // Every derived row's `block_id` is its own source row's, as the lake
    // holds it, and the hash of its block.
    for (derived, source, key) in [
        (&erc20, &logs, &["block_num", "block_index"][..]),
        (
            &native,
            &raw_calls,
            &["block_num", "tx_index", "call_index"][..],
        ),
    ] {
        assert!(!derived.is_empty());
        for row in derived.objects() {
            let at: Vec<(&str, Value)> = key
                .iter()
                .map(|column| (*column, row[*column].clone()))
                .collect();
            assert_eq!(row["block_id"], source.one(&at)["block_id"], "{row}");
            let block = row["block_num"].as_u64().unwrap();
            assert_eq!(row["block_id"], json!(chain::block_hash(block)), "{row}");
        }
    }
    (dir, run)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rules_derive_every_case_of_the_synthetic_chain_with_its_values() {
    let (dir, _) = rules(Build::default()).await;
    // The lake holds the unsuccessful transactions whose rows the rules
    // reject for `tx_status`.
    let transactions = DerivedTable::open(&dir.lake(), "transactions")
        .await
        .rows()
        .await;
    let failed = transactions.one(&[("block_num", json!(1_000)), ("index", json!(tx::FAILED))]);
    assert_eq!(failed["status"], "FAILED", "{failed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lake_without_failed_transactions_derives_the_same_rows() {
    let (dir, _) = rules(Build::default().excluding_failed()).await;
    let transactions = DerivedTable::open(&dir.lake(), "transactions")
        .await
        .rows()
        .await;
    assert!(
        transactions
            .column("status")
            .iter()
            .all(|status| status == "SUCCEEDED"),
        "the lake holds no unsuccessful transaction"
    );
}

/// The same chain with the lake and the derived root as two prefixes of a
/// bucket of the loopback S3 server: the build, the derive and the reader
/// all go through it.
#[tokio::test(flavor = "multi_thread")]
async fn the_rules_derive_the_same_rows_between_two_prefixes_of_a_bucket() {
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
    let (lake, core) = (Root::s3(&bucket, "lake"), Root::s3(&bucket, "core"));
    let chain = rules_chain();
    let blocks = chain.blocks(RULES_FIRST..=RULES_LAST);
    let oracle = Oracle::new(&blocks);
    build(
        &lake,
        dir.path(),
        &blocks,
        &Build::default().flushing_every(4),
    )
    .await;
    let run = derive_core(dir.path(), &lake, &core, &[], &[]).await;
    assert_clean(&run);
    assert_date_counts(&run, |t, lo, hi| oracle.counts(t, lo, hi));
    for table in TABLES {
        let read = DerivedTable::open(&core, table).await;
        assert_eq!(
            read.progress.expect_all(),
            (1, RULES_LAST as i64, chain.day(1), RULES_FIRST as i64)
        );
        assert_rows(&read.rows().await, &oracle.rows(table), table);
        assert!(!read.files.is_empty());
        for file in &read.files {
            assert!(!server
                .objects(&core.key(&format!("{table}/{}", file.path)))
                .is_empty());
        }
    }
    // Nothing of derive's was written below the lake's prefix.
    let below_lake = server.objects("lake/");
    assert!(
        below_lake
            .iter()
            .all(|(key, _)| !key.contains("erc20_transfers") && !key.contains("native_transfers")),
        "{:?}",
        below_lake.iter().map(|(key, _)| key).collect::<Vec<_>>()
    );
}
