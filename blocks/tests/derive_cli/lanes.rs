//! Real processes sharing only the lake, Protocols root and scratch directory.

use std::fs;
use std::path::PathBuf;

use super::{
    common, d, derive_job, json, uniswap_v2, uniswap_v3, with_swaps_and_syncs, DerivedTable, Root,
    Run, SmallLake, Value, FIRST,
};

// The fixture emits both Sync and V3 Swap. V2 Swap must advance with no files.
const TABLES: [&str; 3] = [
    uniswap_v2::SWAP.table,
    uniswap_v2::SYNC.table,
    uniswap_v3::SWAP.table,
];

fn workspace(lake: &SmallLake) -> PathBuf {
    lake.root.join("lanes")
}

async fn protocols(lake: &SmallLake, output: &Root, extra: &[&str]) -> Run {
    let tables = TABLES.join(",");
    let mut args = vec!["--tables", &tables];
    args.extend_from_slice(extra);
    derive_job("protocols", &lake.root, &lake.source(), output, &args, &[]).await
}

async fn lanes(lake: &SmallLake, action: &[&str]) -> Run {
    let workspace = workspace(lake);
    let tables = TABLES.join(",");
    let mut args = vec![
        "--tables",
        &tables,
        "--workspace",
        workspace.to_str().unwrap(),
    ];
    args.extend_from_slice(action);
    derive_job(
        "protocol-lanes",
        &lake.root,
        &lake.source(),
        &lake.output(),
        &args,
        &[],
    )
    .await
}

fn success<'a>(run: &'a Run, event: &str) -> &'a Value {
    assert_eq!(run.status, Some(0), "{run:?}");
    let lines = run.of(event);
    assert_eq!(lines.len(), 1, "expected one {event}: {run:?}");
    lines[0]
}

fn refused(run: &Run) {
    assert!(matches!(run.status, Some(1 | 2)), "{run:?}");
    assert!(run.of("lane_published").is_empty(), "{run:?}");
}

async fn plan() -> (SmallLake, String) {
    let lake = SmallLake::new();
    lake.flush_with(FIRST, 145, with_swaps_and_syncs).await;
    let head = protocols(&lake, &lake.output(), &["--max-dates", "0"]).await;
    head.assert_ok();
    for table in TABLES {
        assert_eq!(head.steps(table), [("start".to_owned(), d(3).to_string())]);
    }
    assert!(!workspace(&lake).exists());
    let run = lanes(&lake, &["plan", "--dates", "2"]).await;
    let plan = success(&run, "lane_plan");
    assert_eq!(plan["dates"], json!([d(2).to_string(), d(1).to_string()]));
    let id = plan["plan_id"].as_str().unwrap();
    assert!(!id.is_empty());
    (lake, id.to_owned())
}

async fn stage(lake: &SmallLake, id: &str, day: u64) -> Run {
    lanes(
        lake,
        &["stage", "--plan-id", id, "--date", &d(day).to_string()],
    )
    .await
}

async fn publish(lake: &SmallLake, id: &str) -> Run {
    lanes(lake, &["publish", "--plan-id", id]).await
}

#[tokio::test]
async fn a_workspace_cannot_alias_a_root_or_change_its_selected_tables() {
    let (lake, id) = plan().await;
    let tables = TABLES.join(",");
    let mut invalid = vec![
        lake.lake().join("scratch"),
        lake.core().join("scratch"),
        PathBuf::from("relative"),
    ];
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            workspace(&lake).metadata().unwrap().permissions().mode() & 0o077,
            0
        );
        let alias = lake.root.join("alias");
        std::os::unix::fs::symlink(lake.lake(), &alias).unwrap();
        invalid.push(alias.join("scratch"));
        let other = lake.root.join("other");
        std::os::unix::fs::symlink(workspace(&lake), &other).unwrap();
        invalid.push(other);
    }
    for path in invalid {
        let run = derive_job(
            "protocol-lanes",
            &lake.root,
            &lake.source(),
            &lake.output(),
            &[
                "--tables",
                &tables,
                "--workspace",
                path.to_str().unwrap(),
                "plan",
                "--dates",
                "2",
            ],
            &[],
        )
        .await;
        refused(&run);
        assert!(run.of("lane_plan").is_empty());
    }
    assert!(!lake.lake().join("scratch").exists());
    assert!(!lake.core().join("scratch").exists());
    let run = derive_job(
        "protocol-lanes",
        &lake.root,
        &lake.source(),
        &lake.output(),
        &[
            "--tables",
            TABLES[0],
            "--workspace",
            workspace(&lake).to_str().unwrap(),
            "stage",
            "--plan-id",
            &id,
            "--date",
            &d(1).to_string(),
        ],
        &[],
    )
    .await;
    refused(&run);
    assert!(!workspace(&lake).join(d(1).to_string()).exists());
}

#[tokio::test]
async fn out_of_order_stages_publish_in_order_and_replay_without_duplicate_commits() {
    let (lake, id) = plan().await;
    let logs = || TABLES.map(|name| common::delta_log(&lake.core().join(name)));
    let initial = logs();
    let wrong = if id.starts_with('0') { "f" } else { "0" }.repeat(id.len());
    let retried = lanes(&lake, &["plan", "--dates", "2"]).await;
    assert_eq!(success(&retried, "lane_plan")["plan_id"], id);
    refused(&lanes(&lake, &["plan", "--dates", "1"]).await);
    refused(&stage(&lake, &wrong, 1).await);
    refused(&stage(&lake, &id, 3).await);
    success(&stage(&lake, &id, 1).await, "lane_staged");
    refused(&publish(&lake, &id).await);
    assert_eq!(logs(), initial);

    success(&stage(&lake, &id, 1).await, "lane_staged");
    success(&stage(&lake, &id, 2).await, "lane_staged");
    refused(&publish(&lake, &wrong).await);
    assert_eq!(logs(), initial);

    // Corrupt the *older* date. Both failures must be found before even the
    // first table of the fully valid, newer date advances.
    let old = workspace(&lake).join(d(1).to_string());
    let receipt = old.join("receipt.json");
    let original = fs::read(&receipt).unwrap();
    fs::copy(
        workspace(&lake).join(d(2).to_string()).join("receipt.json"),
        &receipt,
    )
    .unwrap();
    refused(&publish(&lake, &id).await);
    assert_eq!(logs(), initial);
    fs::write(receipt, original).unwrap();

    let data = old.join(format!("{}.arrow", uniswap_v3::SWAP.table));
    let original = fs::read(&data).unwrap();
    let mut corrupt = original.clone();
    corrupt[original.len() / 2] ^= 1;
    fs::write(&data, corrupt).unwrap();
    refused(&publish(&lake, &id).await);
    assert_eq!(logs(), initial);
    fs::write(data, original).unwrap();

    let first = publish(&lake, &id).await;
    assert_eq!(success(&first, "lane_published")["commits"], 6);
    let published = logs();
    let serial = Root::local(&lake.root.join("serial"));
    protocols(&lake, &serial, &[]).await.assert_ok();
    for (index, name) in TABLES.into_iter().enumerate() {
        let actual = DerivedTable::open(&lake.output(), name).await;
        let expected = DerivedTable::open(&serial, name).await;
        assert_eq!(published[index].len(), initial[index].len() + 2);
        let newer = DerivedTable::at(&lake.output(), name, actual.version - 1).await;
        assert_eq!(newer.progress.expect_all(), (1, 145, d(2).to_string(), 120));
        assert_eq!(
            actual.progress.expect_all(),
            (1, 145, d(1).to_string(), 100)
        );
        assert_eq!(actual.files.is_empty(), name == uniswap_v2::SWAP.table);
        assert_eq!(actual.rows().await, expected.rows().await, "{name}");
    }
    let replay = publish(&lake, &id).await;
    assert_eq!(success(&replay, "lane_published")["commits"], 0);
    let resumed = protocols(&lake, &lake.output(), &[]).await;
    resumed.assert_ok();
    assert!(resumed.of("date").is_empty(), "{resumed:?}");
    assert_eq!(logs(), published);
}

#[tokio::test]
async fn an_interrupted_date_resumes_only_missing_commits_with_one_publisher() {
    let (lake, id) = plan().await;
    for day in [1, 2] {
        success(&stage(&lake, &id, day).await, "lane_staged");
    }
    // Reproduce a crash after the first sibling's commit using the ordinary
    // writer. It uses the same source and commits exactly the planned prefix.
    let sync = uniswap_v2::SYNC.table;
    let partial = derive_job(
        "protocols",
        &lake.root,
        &lake.source(),
        &lake.output(),
        &["--tables", sync, "--max-dates", "1"],
        &[],
    )
    .await;
    partial.assert_ok();
    assert_eq!(
        partial.steps(sync),
        [("backfill".to_owned(), d(2).to_string())]
    );
    let logs = || TABLES.map(|name| common::delta_log(&lake.core().join(name)));
    let before = logs();
    let lock = fs::File::open(workspace(&lake).join("plan.json")).unwrap();
    lock.try_lock().unwrap();
    refused(&publish(&lake, &id).await);
    assert_eq!(logs(), before);
    drop(lock);

    let resumed = lanes(
        &lake,
        &["--commit-concurrency", "2", "publish", "--plan-id", &id],
    )
    .await;
    assert_eq!(success(&resumed, "lane_published")["commits"], 5);
    let after = logs();
    for (index, name) in TABLES.into_iter().enumerate() {
        for (version, actions) in &before[index] {
            assert_eq!(&after[index][version], actions, "{name} at {version}");
        }
        let added = if name == sync { 1 } else { 2 };
        assert_eq!(after[index].len(), before[index].len() + added);
        let table = DerivedTable::open(&lake.output(), name).await;
        assert_eq!(
            table.progress.expect_all(),
            (1, 145, d(1).to_string(), FIRST)
        );
    }
}

#[tokio::test]
async fn concurrent_stages_tolerate_a_newer_raw_head_and_hand_off_to_the_regular_job() {
    let (lake, id) = plan().await;
    lake.flush_with(146, 149, with_swaps_and_syncs).await;
    let (older, newer) = tokio::join!(stage(&lake, &id, 1), stage(&lake, &id, 2));
    success(&older, "lane_staged");
    success(&newer, "lane_staged");
    success(&publish(&lake, &id).await, "lane_published");
    let resumed = protocols(&lake, &lake.output(), &[]).await;
    resumed.assert_ok();
    for name in TABLES {
        assert_eq!(
            resumed.steps(name),
            [("append".to_owned(), d(3).to_string())]
        );
        assert_eq!(resumed.dates(name)[0]["blocks"], json!([146, 149]));
    }
}

#[tokio::test]
async fn an_older_logs_snapshot_cannot_stage_a_date_even_if_blocks_are_current() {
    let (lake, id) = plan().await;
    let logs = lake.lake().join("logs");
    let version = *common::delta_log(&logs).keys().max().unwrap();
    assert!(version > 0);
    fs::rename(
        logs.join("_delta_log").join(format!("{version:020}.json")),
        lake.root.join("hidden-log"),
    )
    .unwrap();
    let run = stage(&lake, &id, 1).await;
    refused(&run);
    assert!(
        run.stdout.contains("plan source or destination changed"),
        "{run:?}"
    );
    assert!(!workspace(&lake).join(d(1).to_string()).exists());
}

#[tokio::test]
async fn staged_dates_cannot_be_published_after_the_raw_table_is_recreated() {
    let (lake, id) = plan().await;
    for day in [1, 2] {
        success(&stage(&lake, &id, day).await, "lane_staged");
    }
    let logs = || TABLES.map(|name| common::delta_log(&lake.core().join(name)));
    let initial = logs();
    fs::rename(lake.lake(), lake.root.join("previous")).unwrap();
    lake.flush_with(FIRST, 145, with_swaps_and_syncs).await;
    refused(&publish(&lake, &id).await);
    assert_eq!(logs(), initial);
}

#[tokio::test]
async fn the_whole_protocols_inventory_matches_the_serial_oracle() {
    let lake = SmallLake::new();
    lake.flush_with(FIRST, 145, with_swaps_and_syncs).await;
    let output = Root::local(&lake.root.join("protocols"));
    let source = lake.source();
    let names = super::tables::protocols()
        .iter()
        .map(|t| t.name)
        .collect::<Vec<_>>();
    let inventory = names.join(",");
    let workspace = workspace(&lake);
    let dir = workspace.to_str().unwrap();
    let started = derive_job(
        "protocols",
        &lake.root,
        &source,
        &output,
        &["--tables", &inventory, "--max-dates", "0"],
        &[],
    )
    .await;
    started.assert_ok();
    let args = [
        "--tables",
        &inventory,
        "--workspace",
        dir,
        "plan",
        "--dates",
        "7",
    ];
    let plan = derive_job("protocol-lanes", &lake.root, &source, &output, &args, &[]).await;
    let report = success(&plan, "lane_plan");
    let id = report["plan_id"].as_str().unwrap();
    assert_eq!(report["dates"], json!([d(2).to_string(), d(1).to_string()]));
    let (a, b) = (d(1).to_string(), d(2).to_string());
    let args = |date| {
        [
            "--tables",
            &inventory,
            "--workspace",
            dir,
            "stage",
            "--plan-id",
            id,
            "--date",
            date,
        ]
    };
    let older = args(a.as_str());
    let newer = args(b.as_str());
    let (first, second) = tokio::join!(
        derive_job("protocol-lanes", &lake.root, &source, &output, &older, &[]),
        derive_job("protocol-lanes", &lake.root, &source, &output, &newer, &[]),
    );
    for result in [first, second] {
        assert_eq!(success(&result, "lane_staged")["tables"], names.len());
    }
    let args = [
        "--tables",
        &inventory,
        "--workspace",
        dir,
        "--commit-concurrency",
        "4",
        "publish",
        "--plan-id",
        id,
    ];
    let published = derive_job("protocol-lanes", &lake.root, &source, &output, &args, &[]).await;
    assert_eq!(
        success(&published, "lane_published")["commits"],
        names.len() * 2
    );
    let filled = super::assert_protocols(&lake, 145).await;
    assert_eq!(filled, [uniswap_v2::SYNC.table, uniswap_v3::SWAP.table]);
    let handoff = derive_job("protocols", &lake.root, &source, &output, &[], &[]).await;
    handoff.assert_ok();
    assert!(handoff.of("date").is_empty());
    for name in names {
        assert_eq!(handoff.table(name)["backfill_remaining_dates"], 0);
    }
}
