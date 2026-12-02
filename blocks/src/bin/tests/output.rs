//! Resolving `--output` to the dataset root.

use super::*;

/// The dataset root is `--output` byte for byte, for local paths and S3
/// URIs alike (only S3 trailing `/` separators are dropped): no
/// `<chain_name>` directory is appended.
#[test]
fn test_resolve_output_uses_the_output_exactly_as_given() {
    let ei = endpoint_info_named("mainnet");
    for base in [
        ".",
        "./output",
        "./output/",
        "/data/output",
        "s3://eth-v1-datasets",
        "s3://bucket/v1",
    ] {
        let resolved = resolve_output(&PathBuf::from(base), &ei).unwrap();
        assert_eq!(resolved.to_str(), Some(base), "{base}");
        assert_eq!(resolved, PathBuf::from(base), "{base}");
    }
    for (base, expected) in [
        ("s3://eth-v1-datasets/", "s3://eth-v1-datasets"),
        ("s3://bucket/v1/", "s3://bucket/v1"),
    ] {
        let resolved = resolve_output(&PathBuf::from(base), &ei).unwrap();
        assert_eq!(resolved.to_str(), Some(expected), "{base}");
    }
}

/// `{chain}` is the opt-in way to name a directory after the endpoint's
/// canonical chain name; v0.7.x's `<output>/<chain_name>` layout is
/// `<output>/{chain}`.
#[test]
fn test_resolve_output_expands_the_chain_placeholder() {
    let ei = endpoint_info_named("mainnet");
    for (base, expected) in [
        ("./{chain}", "./mainnet"),
        ("./output/{chain}", "./output/mainnet"),
        ("/data/{chain}/raw", "/data/mainnet/raw"),
        ("s3://datasets/{chain}", "s3://datasets/mainnet"),
        (
            "s3://datasets/v1/{chain}/raw",
            "s3://datasets/v1/mainnet/raw",
        ),
        ("s3://datasets/{chain}/", "s3://datasets/mainnet"),
    ] {
        let resolved = resolve_output(&PathBuf::from(base), &ei).unwrap();
        assert_eq!(resolved.to_str(), Some(expected), "{base}");
    }
    let error = resolve_output(&PathBuf::from("s3://{chain}/raw"), &ei)
        .unwrap_err()
        .to_string();
    assert!(error.contains("S3 bucket name"), "{error}");
}

#[test]
fn test_resolve_output_without_endpoint_info() {
    for base in [".", "./output/{chain}"] {
        let error = resolve_output(&PathBuf::from(base), &None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("nonempty chain_name"), "{error}");
    }
}

/// EndpointInfo with a nonempty chain name stays mandatory even when
/// `--output` does not use `{chain}`: the name is still recorded in file
/// metadata and in the protected dataset identity.
#[test]
fn test_resolve_output_empty_chain_name() {
    for base in [".", "./output/{chain}", "s3://bucket"] {
        for chain_name in ["", "   "] {
            let error = resolve_output(&PathBuf::from(base), &endpoint_info_named(chain_name))
                .unwrap_err()
                .to_string();
            assert!(error.contains("nonempty chain_name"), "{error}");
        }
    }
}
