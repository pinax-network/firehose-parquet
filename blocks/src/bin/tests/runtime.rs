//! Flush triggers, buffers and shutdown signals of a running ingestion.

use super::*;

#[cfg(unix)]
#[tokio::test]
async fn shutdown_signal_child_fixture() {
    if std::env::var("FIREPARQ_SHUTDOWN_TEST_CHILD").as_deref() != Ok("1") {
        return;
    }
    let shutdown = CancellationToken::new();
    let cursor_shutdown = Arc::new(AtomicBool::new(false));
    spawn_ingestion_shutdown_handler(shutdown.clone(), Arc::clone(&cursor_shutdown));
    println!("signal-handlers-ready");
    shutdown.cancelled().await;
    assert!(cursor_shutdown.load(Ordering::SeqCst));
    println!("first-signal-cancelled-both-waits");
    // Model a current operation still finishing after the first signal.
    std::future::pending::<()>().await;
}

#[cfg(unix)]
#[tokio::test]
async fn test_second_shutdown_signal_force_exits_after_first_cancellation() {
    use tokio::io::AsyncBufReadExt;
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .kill_on_drop(true)
        .env_clear()
        .env("FIREPARQ_SHUTDOWN_TEST_CHILD", "1")
        .args([
            "--exact",
            "tests::runtime::shutdown_signal_child_fixture",
            "--nocapture",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .spawn()
        .unwrap();
    let pid = child.id().unwrap().to_string();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    for (marker, signal) in [
        ("signal-handlers-ready", "-TERM"),
        ("first-signal-cancelled-both-waits", "-INT"),
    ] {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let line = lines
                    .next_line()
                    .await
                    .unwrap()
                    .expect("child stopped before signal marker");
                if line.contains(marker) {
                    break;
                }
            }
        })
        .await
        .expect("signal handler child must reach the marker");
        assert!(tokio::process::Command::new("/bin/kill")
            .args([signal, &pid])
            .status()
            .await
            .unwrap()
            .success());
    }
    let status = tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .expect("second signal must force exit promptly")
        .unwrap();
    assert_eq!(status.code(), Some(130));
}

#[test]
fn test_stream_exit_only_materializes_buffers_after_completed_stream() {
    assert_eq!(StreamExit::from_result(&Ok(())), StreamExit::Completed);
    assert_eq!(
        StreamExit::from_result(&Err(ShutdownRequested.into())),
        StreamExit::Shutdown
    );
    assert_eq!(
        StreamExit::from_result(&Err(anyhow!("storage path contains __shutdown__"))),
        StreamExit::Failed,
    );
    assert_eq!(
        StreamExit::from_result(&Err(anyhow!("uploading to S3: logs/part.parquet"))),
        StreamExit::Failed
    );

    assert!(StreamExit::Completed.materializes_buffers());
    assert!(!StreamExit::Shutdown.materializes_buffers());
    assert!(!StreamExit::Failed.materializes_buffers());
}

#[test]
fn mapper_memory_metrics_reset_after_flush() {
    let mut mapper = EvmBlockMapper::new(true, false, EncodeBytes::Hex, true);
    let (_, metrics) = metrics::init();
    assert_eq!(
        update_mapper_buffer_metrics(&metrics, &mut mapper),
        MapperBufferEstimate::default()
    );
    let block = firehose_protos::eth::Block {
        number: 42,
        ..Default::default()
    };
    mapper
        .map_block(
            &prost::Message::encode_to_vec(&block),
            &BlockIdentity {
                block_num: 42,
                timestamp: 1_700_000_000,
                ..Default::default()
            },
            StreamEvent::default(),
        )
        .unwrap();
    let buffered = update_mapper_buffer_metrics(&metrics, &mut mapper);
    assert!(buffered.total_bytes > 0);
    assert!(buffered.total_bytes >= buffered.largest_table_bytes);
    assert_eq!(
        metrics.mapper_buffer_estimated_bytes.get(),
        buffered.total_bytes as i64
    );
    mapper.flush().unwrap();
    assert_eq!(
        update_mapper_buffer_metrics(&metrics, &mut mapper),
        MapperBufferEstimate::default()
    );
    assert_eq!(metrics.mapper_buffer_rows.get(), 0);
    assert_eq!(metrics.mapper_largest_table_estimated_bytes.get(), 0);
    assert_eq!(metrics.mapper_buffer_estimated_bytes.get(), 0);
}

#[test]
fn test_next_mapper_flush_trigger_prefers_blocks_when_configured_limit_is_reached() {
    let trigger = next_mapper_flush_trigger(
        Some(10),
        10,
        Some(3),
        3,
        Some(60),
        Duration::ZERO,
        StreamPace::CaughtUp,
        &FlushSizing::new(1_000_000, u64::MAX).unwrap(),
        MapperBufferEstimate {
            largest_table_bytes: 128,
            total_bytes: 128,
        },
    );

    assert_eq!(trigger, Some(MapperFlushTrigger::Blocks));
}

#[test]
fn test_next_mapper_flush_trigger_ignores_blocks_when_flag_is_omitted() {
    let trigger = next_mapper_flush_trigger(
        None,
        0,
        None,
        3,
        None,
        Duration::ZERO,
        StreamPace::CaughtUp,
        &FlushSizing::new(1_000_000, u64::MAX).unwrap(),
        MapperBufferEstimate {
            largest_table_bytes: 128,
            total_bytes: 128,
        },
    );

    assert_eq!(trigger, None);
}

#[test]
fn test_next_mapper_flush_trigger_flush_bytes_zero_is_disabled() {
    // `--flush-bytes 0` used to flush after every block (`estimated >= 0`).
    for estimated_bytes in [0, 128, u64::MAX - 1] {
        let trigger = next_mapper_flush_trigger(
            None,
            0,
            None,
            1,
            None,
            Duration::ZERO,
            StreamPace::CaughtUp,
            &FlushSizing::new(0, u64::MAX).unwrap(),
            MapperBufferEstimate {
                largest_table_bytes: estimated_bytes,
                total_bytes: estimated_bytes,
            },
        );
        assert_eq!(trigger, None);
    }

    // Other triggers still apply.
    let trigger = next_mapper_flush_trigger(
        None,
        0,
        Some(1),
        1,
        None,
        Duration::ZERO,
        StreamPace::CaughtUp,
        &FlushSizing::new(0, u64::MAX).unwrap(),
        MapperBufferEstimate {
            largest_table_bytes: 128,
            total_bytes: 128,
        },
    );
    assert_eq!(trigger, Some(MapperFlushTrigger::Blocks));
}

#[test]
fn test_next_mapper_flush_trigger_zero_rows_and_interval_are_disabled() {
    // `rows >= 0` and `elapsed >= 0` used to flush after every block.
    let long_ago = Duration::from_secs(3_600);
    let caught_up = StreamPace::CaughtUp;
    for max_table_rows in [0, 1, usize::MAX] {
        let trigger = next_mapper_flush_trigger(
            Some(0),
            max_table_rows,
            None,
            1,
            Some(0),
            long_ago,
            caught_up,
            &FlushSizing::new(0, u64::MAX).unwrap(),
            MapperBufferEstimate {
                largest_table_bytes: 128,
                total_bytes: 128,
            },
        );
        assert_eq!(trigger, None, "max_table_rows={max_table_rows}");
    }

    // Positive limits still fire.
    let estimate = MapperBufferEstimate {
        largest_table_bytes: 128,
        total_bytes: 128,
    };
    let sizing = FlushSizing::new(0, u64::MAX).unwrap();
    assert_eq!(
        next_mapper_flush_trigger(
            Some(1),
            1,
            None,
            1,
            None,
            long_ago,
            caught_up,
            &sizing,
            estimate
        ),
        Some(MapperFlushTrigger::Rows)
    );
    assert_eq!(
        next_mapper_flush_trigger(
            None,
            1,
            None,
            1,
            Some(1),
            long_ago,
            caught_up,
            &sizing,
            estimate
        ),
        Some(MapperFlushTrigger::Interval)
    );
    assert_eq!(
        next_mapper_flush_trigger(
            None,
            1,
            None,
            1,
            Some(60),
            Duration::ZERO,
            caught_up,
            &sizing,
            estimate
        ),
        None
    );
}

/// #659: the interval applies only while caught up; every other trigger
/// keeps working while the stream catches up.
#[test]
fn test_next_mapper_flush_trigger_suspends_only_the_interval_while_catching_up() {
    let small = MapperBufferEstimate {
        largest_table_bytes: 128,
        total_bytes: 128,
    };
    let sizing = FlushSizing::new(1_000_000, 1_000_000_000).unwrap();
    let trigger = |rows, blocks, interval, age: u64, pace, estimate| {
        next_mapper_flush_trigger(
            rows,
            10,
            blocks,
            10,
            interval,
            Duration::from_secs(age),
            pace,
            &sizing,
            estimate,
        )
    };
    let (catching_up, caught_up) = (StreamPace::CatchingUp, StreamPace::CaughtUp);
    // The window is an hour older than the one-second interval.
    assert_eq!(
        trigger(None, None, Some(1), 3_600, caught_up, small),
        Some(MapperFlushTrigger::Interval)
    );
    assert_eq!(
        trigger(None, None, Some(1), 3_600, catching_up, small),
        None
    );
    // The interval boundary is inclusive at the head.
    assert_eq!(
        trigger(None, None, Some(60), 60, caught_up, small),
        Some(MapperFlushTrigger::Interval)
    );
    assert_eq!(trigger(None, None, Some(60), 59, caught_up, small), None);
    // Size, memory, rows and blocks still flush while catching up.
    let target = MapperBufferEstimate {
        largest_table_bytes: 1_000_000,
        total_bytes: 1_000_000,
    };
    let memory = MapperBufferEstimate {
        largest_table_bytes: 1,
        total_bytes: 1_000_000_000,
    };
    assert_eq!(
        trigger(None, None, Some(1), 3_600, catching_up, target),
        Some(MapperFlushTrigger::Bytes)
    );
    assert_eq!(
        trigger(None, None, Some(1), 3_600, catching_up, memory),
        Some(MapperFlushTrigger::Memory)
    );
    assert_eq!(
        trigger(Some(10), None, Some(1), 3_600, catching_up, small),
        Some(MapperFlushTrigger::Rows)
    );
    assert_eq!(
        trigger(None, Some(10), Some(1), 3_600, catching_up, small),
        Some(MapperFlushTrigger::Blocks)
    );
}

#[test]
fn test_should_emit_progress_log_every_hundred_blocks() {
    assert!(!should_emit_progress_log(0));
    assert!(!should_emit_progress_log(99));
    assert!(should_emit_progress_log(100));
    assert!(!should_emit_progress_log(101));
    assert!(should_emit_progress_log(200));
}
