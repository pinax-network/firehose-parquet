//! The cursor: where it is stored, its credentials, and loading it.

use super::*;

fn make_temp_output_dir() -> PathBuf {
    // SystemTime has microsecond resolution on macOS, so tests starting in
    // the same microsecond got the same path; the counter keeps them apart.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "fireparq-partition-boundary-test-{}-{}-{}",
        std::process::id(),
        unique,
        sequence
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn test_effective_s3_cursor_requires_complete_credentials() {
    let cursor = "s3://state/worker.parquet".to_string();
    for (key, secret) in [(None, None), (Some("key"), None), (None, Some("secret"))] {
        let config = Config {
            output: "./local".into(),
            cursor_path: Some(cursor.clone()),
            aws_access_key_id: key.map(str::to_string),
            aws_secret_access_key: secret.map(str::to_string),
            ..Default::default()
        };
        let error = resolve_cursor_location(&config).unwrap_err();
        assert!(error
            .to_string()
            .contains("refusing to fall back silently to metadata providers"));
    }
}

#[test]
fn test_effective_cursor_rejects_bucket_bound_endpoint_mismatch() {
    let config = Config {
        output: "s3://data/mainnet".into(),
        cursor_path: Some("s3://state/c.parquet".into()),
        aws_access_key_id: Some("test-key".into()),
        aws_secret_access_key: Some("test-secret".into()),
        aws_endpoint_url: Some("https://data.s3.us-east-1.amazonaws.com".into()),
        ..Default::default()
    };
    let error = validate_cursor_storage(&config).unwrap_err();
    assert!(error.to_string().contains("requested bucket is `state`"));
}

#[test]
fn test_resolve_cursor_location_builds_store_for_cursor_bucket() {
    for (output, cursor, bucket, key) in [
        (
            "s3://data/mainnet",
            firehose_parquet::artifacts::DEFAULT_CURSOR_MIRROR,
            "data",
            "mainnet/_fireparq/cursor.parquet",
        ),
        (
            "s3://data",
            firehose_parquet::artifacts::DEFAULT_CURSOR_MIRROR,
            "data",
            "_fireparq/cursor.parquet",
        ),
        (
            "s3://data/mainnet",
            "cursor.parquet",
            "data",
            "mainnet/cursor.parquet",
        ),
        (
            "s3://data/mainnet",
            "workers/a.parquet",
            "data",
            "mainnet/workers/a.parquet",
        ),
        ("s3://data/mainnet", "s3://x/c.parquet", "x", "c.parquet"),
        ("s3://data/mainnet", "s3://y/c.parquet", "y", "c.parquet"),
        ("./output/mainnet", "s3://x/c.parquet", "x", "c.parquet"),
    ] {
        let config = Config {
            output: output.into(),
            cursor_path: Some(cursor.into()),
            s3_bucket: Some("data".into()),
            aws_access_key_id: Some("test-key".into()),
            aws_secret_access_key: Some("test-secret".into()),
            aws_region: Some("us-east-1".into()),
            ..Config::default()
        };
        match resolve_cursor_location(&config).unwrap().unwrap() {
            CursorLocation::S3 {
                client,
                key: actual_key,
            } => {
                assert_eq!(client.to_string(), format!("AmazonS3({bucket})"));
                assert_eq!(actual_key, key);
            }
            other => panic!("expected S3 cursor, got {other:?}"),
        }
    }
}

#[test]
fn test_resolve_cursor_location_rejects_conflicting_output_bucket() {
    let config = Config {
        output: "s3://data/mainnet".into(),
        cursor_path: Some("s3://independent/cursor.parquet".into()),
        s3_bucket: Some("wrong-bucket".into()),
        ..Config::default()
    };
    let error = resolve_cursor_location(&config).unwrap_err();
    assert!(error
        .to_string()
        .contains("S3 output bucket `data` disagrees"));
}

/// The default mirror follows the resolved dataset root: `--output` as
/// given, or with `{chain}` expanded.
#[test]
fn test_resolve_cursor_location_places_default_local_cursor_under_the_dataset_root() {
    for (output, cursor) in [
        ("./output", "./output/_fireparq/cursor.parquet"),
        (
            "./output/{chain}",
            "./output/mainnet/_fireparq/cursor.parquet",
        ),
    ] {
        let config = Config {
            output: resolve_output(Path::new(output), &endpoint_info_named("mainnet")).unwrap(),
            cursor_path: Some(firehose_parquet::artifacts::DEFAULT_CURSOR_MIRROR.to_string()),
            s3_bucket: Some("my-bucket".to_string()),
            aws_access_key_id: Some("AKID123".to_string()),
            aws_secret_access_key: Some("secret456".to_string()),
            aws_region: Some("auto".to_string()),
            aws_endpoint_url: Some("https://storage.example.com".to_string()),
            ..Config::default()
        };

        let cursor_location = resolve_cursor_location(&config).expect("cursor location");
        match cursor_location {
            Some(CursorLocation::Local(path)) => {
                assert_eq!(path, std::path::PathBuf::from(cursor));
            }
            other => panic!("expected local cursor location, got {other:?}"),
        }
    }
}

#[test]
fn test_load_existing_cursor_fails_on_corrupt_cursor_unless_overridden() {
    let dir = make_temp_output_dir();
    let cursor_path = dir.join("cursor.parquet");
    let location = CursorLocation::Local(cursor_path.clone());

    // No cursor yet: start fresh.
    assert!(load_existing_cursor(Some(&location), false)
        .unwrap()
        .is_none());
    assert!(load_existing_cursor(None, false).unwrap().is_none());

    // A truncated cursor is a hard error that points at the remediation.
    firehose_parquet::cursor::save_cursor_parquet(
        &cursor_path,
        &CursorState {
            cursor: "cursor-at-block-200".to_string(),
            last_block_num: 200,
            ..CursorState::default()
        },
    )
    .unwrap();
    let bytes = std::fs::read(&cursor_path).unwrap();
    std::fs::write(&cursor_path, &bytes[..bytes.len() / 2]).unwrap();
    let error = load_existing_cursor(Some(&location), false).unwrap_err();
    let rendered = format!("{error:#}");
    assert!(rendered.contains("--cursor-override"), "{rendered}");
    assert!(rendered.contains("for this dry run only"), "{rendered}");
    assert!(
        rendered.contains(&cursor_path.display().to_string()),
        "{rendered}"
    );

    // --cursor-override explicitly ignores the unreadable cursor.
    assert!(load_existing_cursor(Some(&location), true)
        .unwrap()
        .is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}
