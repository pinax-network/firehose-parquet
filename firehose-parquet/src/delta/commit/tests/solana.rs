//! Single-owner S3 append proofs. Use the same two-table fixture, changing
//! only the family on the descriptor that selects the optimization.
use super::*;

fn solana(seed: char) -> DeltaIdentity {
    DeltaIdentity {
        block_type: "solana".into(),
        ..identity(seed)
    }
}

async fn s3() -> Lake {
    Lake::all()
        .await
        .into_iter()
        .find(|(_, lake)| matches!(lake, Lake::S3(..)))
        .unwrap()
        .1
}

async fn writer(lake: &Lake, identity: DeltaIdentity, create: bool) -> DeltaTables {
    DeltaTables::open(lake.store(), identity, &columns(), create, 2)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consecutive_appends_avoid_snapshot_replay_and_reopen_exactly() {
    let mut counts = Vec::new();
    for id in [identity('a'), solana('a')] {
        let lake = s3().await;
        let Lake::S3(server, _) = &lake else {
            unreachable!()
        };
        let mut handle = writer(&lake, id.clone(), true).await;
        let before = server.reads();
        for ordinal in 1..=3 {
            let commits = transaction(&lake, &mut handle, 'a', ordinal).await;
            assert_eq!(commits.last().unwrap().table, LAST_TABLE);
            for commit in commits {
                assert_eq!(commit.version, ordinal);
                assert_eq!(commit.tail_commits, ordinal + 1);
                assert_eq!(commit.retries, 0);
                assert_eq!(handle.version(&commit.table).unwrap(), ordinal);
            }
        }
        counts.push(server.reads() - before);
        assert_eq!(handle.txn_version("blocks").await.unwrap(), Some(3));
        let reopened = writer(&lake, id, false).await;
        for name in TABLES {
            assert_eq!(active(&reopened.tables[name].table).0, 30);
            assert_eq!(reopened.version(name).unwrap(), 3);
            assert_eq!(reopened.txn_version(name).await.unwrap(), Some(3));
        }
    }
    assert!(
        counts[1] < counts[0],
        "S3 reads for ordinary and optimized appends: {counts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn intervening_appends_must_pass_the_full_conflict_check() {
    let lake = s3().await;
    let mut ours = writer(&lake, solana('b'), true).await;
    transaction(&lake, &mut ours, 'b', 1).await;
    transaction(&lake, &mut ours, 'b', 2).await;
    let (external, _) = part(&lake, "blocks", 'z', 3).await;
    foreign_append(&lake, "blocks", "someone-else", 3, external).await;
    let commits = transaction(&lake, &mut ours, 'b', 3).await;
    assert_eq!(commits.last().unwrap().version, 4);
    assert_eq!(ours.txn_version("blocks").await.unwrap(), Some(3));
    transaction(&lake, &mut ours, 'b', 4).await;
    let Lake::S3(server, _) = &lake else {
        unreachable!()
    };
    // Another copy wins *after* tip discovery. Conditional create loses,
    // and delta-rs must see the same application id in version 6.
    server.preempt("blocks/_delta_log/00000000000000000006.json");
    let (part, _) = part(&lake, "blocks", 'b', 5).await;
    let failure = ours
        .commit_parts(vec![part], 5, HashMap::new(), 1, &CommitHooks::NONE)
        .await
        .unwrap_err();
    assert_eq!(server.lost_puts(), 1);
    assert!(!failure.unresolved);
    assert!(is_same_app_conflict(&failure.error), "{failure}");
    let reopened = writer(&lake, solana('b'), false).await;
    assert_eq!(reopened.version("blocks").unwrap(), 6);
    assert_eq!(reopened.txn_version("blocks").await.unwrap(), Some(5));
    assert_eq!(active(&reopened.tables["blocks"].table).0, 60);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_metadata_change_cannot_be_skipped() {
    let lake = s3().await;
    let mut ours = writer(&lake, solana('c'), true).await;
    transaction(&lake, &mut ours, 'c', 1).await;
    let mut rebound = DeltaRebind::open(lake.store(), solana('c'), solana('d'), TABLES)
        .await
        .unwrap();
    rebound.commit(1, &HashMap::new()).await.unwrap();
    let (part, _) = part(&lake, "blocks", 'c', 2).await;
    let failure = ours
        .commit_parts(vec![part], 2, HashMap::new(), 1, &CommitHooks::NONE)
        .await
        .unwrap_err();
    assert!(!failure.unresolved);
    let reopened = writer(&lake, solana('d'), false).await;
    assert_eq!(reopened.version("blocks").unwrap(), 2);
    assert_eq!(active(&reopened.tables["blocks"].table).0, 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ambiguous_append_stops_before_blocks_and_recovers_from_txn() {
    let lake = s3().await;
    let Lake::S3(server, _) = &lake else {
        unreachable!()
    };
    let mut ours = writer(&lake, solana('e'), true).await;
    let pending = committed_pending();
    server.lose_put_responses("transactions/_delta_log/00000000000000000001.json");
    let failure = ours
        .commit(&pending, 2, &CommitHooks::NONE)
        .await
        .unwrap_err();
    assert!(failure.unresolved);
    assert_eq!(server.lost_puts(), 0);
    let mut recovery = writer(&lake, solana('e'), false).await;
    let missing = recovery.check_progress(0, Some(&pending), 2).await.unwrap();
    assert_eq!(missing, ["blocks"]);
    recovery
        .roll_forward(&pending, &missing, 2, &CommitHooks::NONE)
        .await
        .unwrap();
    let reopened = writer(&lake, solana('e'), false).await;
    for name in TABLES {
        assert_eq!(reopened.version(name).unwrap(), 1);
        assert_eq!(reopened.txn_version(name).await.unwrap(), Some(2));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_tip_cannot_be_extended_from_the_cached_version() {
    let lake = Lake::Memory(Arc::new(InMemory::new()));
    let mut ours = writer(&lake, solana('f'), true).await;
    transaction(&lake, &mut ours, 'f', 1).await;
    // Lose the most recent JSON with no checkpoint. A stale in-memory tip
    // must not be sufficient for creating the next commit.
    lake.root_store()
        .delete(&lake.key("blocks", "_delta_log/00000000000000000001.json"))
        .await
        .unwrap();
    let (part, _) = part(&lake, "blocks", 'f', 2).await;
    let failed = ours
        .commit_parts(vec![part], 2, HashMap::new(), 1, &CommitHooks::NONE)
        .await
        .unwrap_err();
    assert!(!failed.unresolved);
    assert!(matches!(
        lake.root_store()
            .head(&lake.key("blocks", "_delta_log/00000000000000000002.json"))
            .await,
        Err(object_store_delta::Error::NotFound { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_lane_tables_always_refresh_the_snapshot() {
    let lake = s3().await;
    let mut ours = writer(&lake, solana('g').for_lane(10, 20).unwrap(), true).await;
    transaction(&lake, &mut ours, 'g', 1).await;
    for name in TABLES {
        assert!(ours.tables[name].appended.is_none());
        assert_eq!(active(&ours.tables[name].table).0, 10);
    }
}
