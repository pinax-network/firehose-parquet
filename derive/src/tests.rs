//! The job's contract at the library: [`run_with`] over a fake clock, with
//! the environment a closure and the output a buffer. Every configuration
//! refusal is exit status 2 with exactly one `config_error` line, and nothing
//! was requested: no directory was created, and an S3 endpoint that listens
//! on the loopback saw no connection. The binary's own contract (clap, the
//! process environment) is tested in `blocks`.

use std::collections::HashMap;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;

use firehose_parquet::job::clock::FakeClock;
use firehose_parquet::job::log::MemoryLog;
use object_store::memory::InMemory;
use serde_json::Value;

use super::*;

/// What a run printed and returned.
struct Ran {
    status: i32,
    text: String,
    events: Vec<Value>,
}

impl Ran {
    fn first(&self) -> &Value {
        &self.events[0]
    }

    fn last(&self) -> &Value {
        self.events.last().unwrap()
    }
}

/// An S3 endpoint nobody may talk to: a loopback listener that never
/// answers and counts the connections made to it.
struct Endpoint {
    listener: TcpListener,
}

impl Endpoint {
    fn listen() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        Self { listener }
    }

    fn url(&self) -> String {
        format!(
            "https://127.0.0.1:{}",
            self.listener.local_addr().unwrap().port()
        )
    }

    /// The connections made since the last call.
    ///
    /// A connection can reach `accept` a moment after its `connect` returned
    /// (seen on macOS), so counting what can be accepted right now may miss
    /// one. This makes a connection of its own and accepts up to it: the
    /// listener hands connections out in the order they arrived, so every
    /// one made before the call is counted.
    fn connections(&self) -> usize {
        let marker = TcpStream::connect(self.listener.local_addr().unwrap()).unwrap();
        let marker = marker.local_addr().unwrap();
        let mut others = 0;
        loop {
            let (_, peer) = self.listener.accept().unwrap();
            if peer == marker {
                return others;
            }
            others += 1;
        }
    }
}

/// Two empty sibling directories, a source and an output, and an endpoint.
struct Job {
    _dir: tempfile::TempDir,
    root: PathBuf,
    clock: Arc<FakeClock>,
    endpoint: Endpoint,
}

impl Job {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        Self {
            _dir: dir,
            root,
            clock: Arc::new(FakeClock::new()),
            endpoint: Endpoint::listen(),
        }
    }

    fn path(&self, name: &str) -> String {
        self.root.join(name).display().to_string()
    }

    /// Local roots that pass every check, with the defaults.
    fn local(&self) -> Settings {
        roots(&self.path("lake"), &self.path("core"))
    }

    /// Two buckets through this job's endpoint, with both keys.
    fn s3(&self) -> Settings {
        Settings {
            aws: self.aws(Some("AKIAIDIDIDIDIDIDIDID"), Some("a-secret-access-key")),
            ..roots("s3://lake", "s3://lake-core")
        }
    }

    fn aws(&self, key: Option<&str>, secret: Option<&str>) -> AwsConfig {
        AwsConfig {
            aws_access_key_id: key.map(str::to_owned),
            aws_secret_access_key: secret.map(str::to_owned),
            aws_endpoint_url: Some(self.endpoint.url()),
            ..Settings::new().aws
        }
    }

    async fn invoke(&self, settings: Settings, env: &[(&str, &str)]) -> Ran {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        let lookup = move |name: &str| env.get(name).cloned();
        let output = MemoryLog::new();
        let runtime = Runtime {
            clock: self.clock.clone(),
            env: &lookup,
        };
        let status = run_with(settings, runtime, output.writer()).await;
        Ran {
            status,
            text: output.text(),
            events: output.events(),
        }
    }

    /// The run was refused with `message`, and nothing was touched.
    async fn refuses(&self, settings: Settings, env: &[(&str, &str)], message: &str) -> Ran {
        let ran = self.invoke(settings, env).await;
        assert_eq!(ran.status, 2, "{}", ran.text);
        assert_eq!(ran.events.len(), 1, "{}", ran.text);
        assert_eq!(
            ran.last(),
            &json!({"event": "config_error", "message": message}),
            "{}",
            ran.text
        );
        self.assert_nothing_requested();
        ran
    }

    /// What a run touched since the last call: connections to the endpoint,
    /// and whatever exists below the root. `None`: nothing.
    fn requested(&self) -> Option<String> {
        let connections = self.endpoint.connections();
        let entries: Vec<_> = std::fs::read_dir(&self.root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        (connections != 0 || !entries.is_empty()).then(|| {
            format!("{connections} connections to the endpoint; below the root: {entries:?}")
        })
    }

    fn assert_nothing_requested(&self) {
        assert_eq!(self.requested(), None);
    }
}

fn roots(source: &str, output: &str) -> Settings {
    Settings {
        source: Some(source.to_owned()),
        output: Some(output.to_owned()),
        ..Settings::new()
    }
}

fn env_of(env: &[(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
    let env: HashMap<&str, &str> = env.iter().copied().collect();
    move |name: &str| env.get(name).map(|value| (*value).to_owned())
}

fn check(settings: &Settings) -> Result<Config, String> {
    settings.check(&|_| None).map_err(|error| error.0)
}

/// The S3 client of a root in a bucket, as it describes itself.
fn client(store: &DeltaStore) -> String {
    match store {
        DeltaStore::Remote { store, .. } => format!("{store:?}"),
        DeltaStore::Local { .. } => panic!("a local root has no S3 client"),
    }
}

fn refusal(settings: &Settings) -> String {
    match check(settings) {
        Ok(_) => panic!("the settings were accepted"),
        Err(message) => message,
    }
}

/// The detector these tests rely on does detect: a connection to the
/// endpoint, or a directory below the root, is a request.
#[test]
fn the_fixture_notices_a_request() {
    let job = Job::new();
    assert_eq!(job.requested(), None);
    let address = job.endpoint.listener.local_addr().unwrap();
    let _connection = std::net::TcpStream::connect(address).unwrap();
    assert_eq!(
        job.requested().as_deref(),
        Some("1 connections to the endpoint; below the root: []")
    );
    assert_eq!(job.requested(), None);
    std::fs::create_dir(job.root.join("core")).unwrap();
    assert_eq!(
        job.requested().as_deref(),
        Some("0 connections to the endpoint; below the root: [\"core\"]")
    );
}

const SOURCE_FORMS: &str =
    "--source or DERIVE_SOURCE must be s3://<bucket>[/<prefix>] or an absolute local directory";
const OUTPUT_FORMS: &str =
    "--output or DERIVE_OUTPUT must be s3://<bucket>[/<prefix>] or an absolute local directory";

#[tokio::test]
async fn both_roots_are_required() {
    let job = Job::new();
    let source = "--source or DERIVE_SOURCE is required";
    let output = "--output or DERIVE_OUTPUT is required";
    job.refuses(Settings::new(), &[], source).await;
    let lake = job.path("lake");
    for missing in [None, Some(String::new())] {
        let settings = Settings {
            source: missing.clone(),
            ..job.local()
        };
        job.refuses(settings, &[], source).await;
        let settings = Settings {
            output: missing,
            ..roots(&lake, "")
        };
        job.refuses(settings, &[], output).await;
    }
}

#[tokio::test]
async fn a_root_is_a_bucket_or_an_absolute_directory() {
    let job = Job::new();
    let core = job.path("core");
    let lake = job.path("lake");
    for relative in ["lake", "./lake", "../lake", "S3://lake", "gs://lake"] {
        job.refuses(roots(relative, &core), &[], SOURCE_FORMS).await;
        job.refuses(roots(&lake, relative), &[], OUTPUT_FORMS).await;
    }
    job.refuses(
        roots("s3://", &core),
        &[],
        "--source or DERIVE_SOURCE: an s3:// root needs a bucket: s3://<bucket>[/<prefix>]",
    )
    .await;
    // No `{chain}` as in `build --output`: the root is the root as given.
    job.refuses(
        roots(&lake, "s3://datasets/{chain}"),
        &[],
        "--output or DERIVE_OUTPUT must be the root in full: `{chain}` and other templates are \
         not expanded",
    )
    .await;
    job.refuses(
        roots(&lake, "s3://lake-core/a/../b"),
        &[],
        "--output or DERIVE_OUTPUT: an s3:// prefix cannot have an empty, `.` or `..` segment",
    )
    .await;
}

/// The line break that ends a Secret or a ConfigMap made from a file, in a
/// root: refused before the `start` line, before any request, whatever the
/// root's form and whichever of the two it is. A bucket's name holds only
/// what a URL's host does, and a refusal names the bucket.
#[tokio::test]
async fn a_root_with_a_control_character_or_a_bucket_a_url_cannot_name_is_refused() {
    let job = Job::new();
    let core = job.path("core");
    let lake = job.path("lake");
    let control = |setting: &str, text: &str, control: char| {
        format!(
            "{setting} is {text:?}, which holds the control character {control:?}: a root never \
             does, and a line break at the end of a value is part of it"
        )
    };
    assert_eq!(
        control("--source or DERIVE_SOURCE", "s3://lake\n", '\n'),
        "--source or DERIVE_SOURCE is \"s3://lake\\n\", which holds the control character \
         '\\n': a root never does, and a line break at the end of a value is part of it"
    );
    // An s3:// source beside a local output, read unsigned.
    for (text, found) in [
        ("s3://lake\n", '\n'),
        ("s3://lake\r\n", '\r'),
        ("s3://lake/\n", '\n'),
        ("s3://lake/raw\n", '\n'),
        ("s3://lake\t/raw", '\t'),
    ] {
        let settings = Settings {
            aws: job.aws(None, None),
            ..roots(text, &core)
        };
        let message = control("--source or DERIVE_SOURCE", text, found);
        job.refuses(settings, &[], &message).await;
    }
    // An s3:// output, with both keys.
    let settings = Settings {
        aws: job.s3().aws,
        ..roots("s3://lake", "s3://lake-core\n")
    };
    let message = control("--output or DERIVE_OUTPUT", "s3://lake-core\n", '\n');
    job.refuses(settings, &[], &message).await;
    // A directory: none is created.
    let text = format!("{core}\n");
    let message = control("--output or DERIVE_OUTPUT", &text, '\n');
    job.refuses(roots(&lake, &text), &[], &message).await;

    let bucket = |setting: &str, bucket: &str, other: char| {
        format!(
            "{setting}: the bucket {bucket:?} holds {other:?}: a bucket's name is letters, \
             digits and `-._~!$&'()*+,;=`, the characters a URL's host holds as they are"
        )
    };
    // Not a prefix: the bucket is what cannot be named.
    for (text, name, other) in [
        ("s3://lake lake", "lake lake", ' '),
        ("s3://lake /raw", "lake ", ' '),
        ("s3://lake%20core", "lake%20core", '%'),
        ("s3://lake:9000", "lake:9000", ':'),
    ] {
        let settings = Settings {
            aws: job.aws(None, None),
            ..roots(text, &core)
        };
        let message = bucket("--source or DERIVE_SOURCE", name, other);
        job.refuses(settings, &[], &message).await;
    }
    let settings = Settings {
        aws: job.s3().aws,
        ..roots("s3://lake", "s3://lake core/v1")
    };
    let message = bucket("--output or DERIVE_OUTPUT", "lake core", ' ');
    job.refuses(settings, &[], &message).await;
}

/// The bucket's own message is the store's too, should a bucket that
/// [`Root::parse`] accepts still fail as the host of the root's URL; a
/// prefix the store cannot address is named as the prefix.
#[test]
fn the_store_names_the_bucket_or_the_prefix_it_cannot_address() {
    let client = || -> ObjectStoreRef { Arc::new(InMemory::new()) };
    let refused = |bucket: &str, prefix: &str| match s3_store(bucket, prefix, client(), SOURCE) {
        Ok(store) => panic!("{bucket} {prefix}: accepted as {store:?}"),
        Err(error) => error.0,
    };
    for name in ["lake lake", "lake<core>", "lake|core", "lake^"] {
        for prefix in ["", "raw", ".fireparq-ingest"] {
            assert_eq!(
                refused(name, prefix),
                format!(
                    "--source or DERIVE_SOURCE: the bucket {name:?} cannot be the host of an \
                     s3:// URL"
                ),
                "{name:?} {prefix}"
            );
        }
    }
    for prefix in [".fireparq-ingest", "raw/.fireparq-ingest", "a\\b", "a?b"] {
        assert_eq!(
            refused("lake", prefix),
            "--source or DERIVE_SOURCE: the s3:// prefix is not a path fireparq can address (a \
             `\\`, `?` or `#`, a segment over 255 bytes, or a control name such as \
             .fireparq-ingest)",
            "{prefix}"
        );
    }
    let store = s3_store("Lake_v1-datasets", "eth/raw", client(), SOURCE).unwrap();
    assert_eq!(
        store.table_url("blocks").unwrap().to_string(),
        "s3://Lake_v1-datasets/eth/raw/blocks/"
    );
}

/// A key, the token or the region with whitespace or a control character
/// (a Secret made from a file ends with a line break) is refused, not
/// trimmed, before the `start` line and before any request; the line names
/// the variable and never the value.
#[tokio::test]
async fn a_credential_or_the_region_with_whitespace_or_a_control_character_is_refused() {
    let job = Job::new();
    let core = job.path("core");
    let message = |name: &str| {
        format!(
            "{name} holds whitespace or a control character, such as the line break that ends a \
             Secret made from a file: the value is used as it is, never trimmed"
        )
    };
    const KEY: &str = "AKIAIDIDIDIDIDIDIDID";
    const SECRET: &str = "a-secret-access-key";
    const TOKEN: &str = "a-session-token-value";
    const REGION: &str = "us-east-1";
    let spoils: [fn(&str) -> String; 7] = [
        |value: &str| format!("{value}\n"),
        |value: &str| format!("{value}\r\n"),
        |value: &str| format!(" {value}"),
        |value: &str| format!("{value}\t"),
        |value: &str| format!("{}\u{a0}{}", &value[..4], &value[4..]),
        |value: &str| format!("{}\u{1}{}", &value[..4], &value[4..]),
        |value: &str| format!("{} {}", &value[..4], &value[4..]),
    ];
    for spoil in spoils {
        for (name, which) in [
            ("AWS_ACCESS_KEY_ID", 0),
            ("AWS_SECRET_ACCESS_KEY", 1),
            ("AWS_SESSION_TOKEN", 2),
            ("AWS_REGION", 3),
        ] {
            let mut values = [KEY, SECRET, TOKEN, REGION].map(str::to_owned);
            values[which] = spoil(&values[which]);
            let [key, secret, token, region] = values;
            let aws = AwsConfig {
                aws_session_token: Some(token),
                aws_region: Some(region),
                ..job.aws(Some(&key), Some(&secret))
            };
            // Whichever root is in a bucket.
            for settings in [
                Settings {
                    aws: aws.clone(),
                    ..roots("s3://lake", "s3://lake-core")
                },
                Settings {
                    aws: aws.clone(),
                    ..roots("s3://lake", &core)
                },
            ] {
                let ran = job.refuses(settings, &[], &message(name)).await;
                for value in [KEY, SECRET, TOKEN] {
                    assert!(!ran.text.contains(value), "{}", ran.text);
                }
            }
        }
    }
    // An unsigned read sends the region too: in the host of AWS's endpoint.
    let settings = Settings {
        aws: AwsConfig {
            aws_region: Some("us-east-1\n".into()),
            ..job.aws(None, None)
        },
        ..roots("s3://lake", &core)
    };
    job.refuses(settings, &[], &message("AWS_REGION")).await;
    // What is fine stays fine: an empty value is unset, and a value without
    // whitespace or a control character is used as it is.
    let fine = Settings {
        aws: AwsConfig {
            aws_session_token: Some(String::new()),
            aws_region: Some("eu-central-1".into()),
            ..job.aws(Some(KEY), Some("a/secret+with=marks"))
        },
        ..roots("s3://lake", "s3://lake-core")
    };
    assert!(check(&fine).is_ok());
    job.assert_nothing_requested();
}

#[tokio::test]
async fn the_output_root_is_never_the_source_root_inside_it_or_above_it() {
    let job = Job::new();
    let message = |lies: &str| {
        format!(
            "the output root (--output or DERIVE_OUTPUT) {lies} the source root (--source or \
             DERIVE_SOURCE): derived tables need a root of their own, apart from the raw lake"
        )
    };
    let lake = job.path("lake");
    for (source, output, lies) in [
        (lake.clone(), lake.clone(), "is"),
        // Lexically, after normalization.
        (lake.clone(), format!("{lake}/"), "is"),
        (lake.clone(), format!("{lake}/x/.."), "is"),
        (format!("{lake}/./"), job.path("core/../lake"), "is"),
        (lake.clone(), format!("{lake}/core"), "is inside"),
        (lake.clone(), format!("{lake}/a/b/core"), "is inside"),
        (format!("{lake}/eth"), lake.clone(), "is above"),
        (lake.clone(), "/".to_owned(), "is above"),
        ("s3://lake".into(), "s3://lake".into(), "is"),
        ("s3://lake/eth".into(), "s3://lake/eth/".into(), "is"),
        ("s3://lake".into(), "s3://lake/core".into(), "is inside"),
        (
            "s3://lake/eth".into(),
            "s3://lake/eth/core".into(),
            "is inside",
        ),
        ("s3://lake/eth".into(), "s3://lake".into(), "is above"),
    ] {
        let settings = Settings {
            aws: job.s3().aws,
            ..roots(&source, &output)
        };
        job.refuses(settings, &[], &message(lies)).await;
    }
}

#[test]
fn roots_that_only_share_a_spelling_or_a_name_are_apart() {
    let aws = Settings {
        aws: AwsConfig {
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            aws_secret_access_key: Some("a-secret-access-key".into()),
            ..Settings::new().aws
        },
        ..Settings::new()
    };
    for (source, output) in [
        ("/lake/eth", "/lake/eth-core"),
        ("/lake/eth-core", "/lake/eth"),
        ("/lake/eth/raw", "/lake/eth/core"),
        ("s3://eth", "s3://eth-core"),
        ("s3://lake/eth", "s3://lake/eth-core"),
        ("s3://lake/eth/raw", "s3://lake/eth/core"),
        // A bucket is never a directory.
        ("s3://lake/eth", "/lake/eth"),
        ("/lake/eth", "s3://lake/eth"),
    ] {
        let settings = Settings {
            source: Some(source.into()),
            output: Some(output.into()),
            ..aws.clone()
        };
        let config = check(&settings).unwrap_or_else(|error| panic!("{source} {output}: {error}"));
        assert_eq!(config.source.to_string(), source);
        assert_eq!(config.output.to_string(), output);
    }
}

#[tokio::test]
async fn an_s3_output_needs_both_keys() {
    let job = Job::new();
    let keys = "--output or DERIVE_OUTPUT is an s3:// root this job writes: set \
                AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY";
    let lake = job.path("lake");
    for (key, secret) in [
        (None, None),
        (Some("AKIAIDIDIDIDIDIDIDID"), None),
        (None, Some("a-secret-access-key")),
        // Empty keys are missing keys.
        (Some(""), Some("")),
        (Some("AKIAIDIDIDIDIDIDIDID"), Some("")),
    ] {
        // Whether the source is in a bucket too or on disk.
        for source in ["s3://lake", lake.as_str()] {
            let settings = Settings {
                aws: job.aws(key, secret),
                ..roots(source, "s3://lake-core")
            };
            let ran = job.refuses(settings, &[], keys).await;
            assert!(!ran.text.contains("a-secret-access-key"), "{}", ran.text);
        }
    }
}

#[tokio::test]
async fn an_s3_source_beside_a_local_output_is_read_with_both_keys_or_unsigned() {
    let job = Job::new();
    let half = "--source or DERIVE_SOURCE is an s3:// root: set both AWS_ACCESS_KEY_ID and \
                AWS_SECRET_ACCESS_KEY, or neither to read it with unsigned requests";
    let core = job.path("core");
    for (key, secret) in [
        (Some("AKIAIDIDIDIDIDIDIDID"), None),
        (None, Some("a-secret-access-key")),
        (Some("AKIAIDIDIDIDIDIDIDID"), Some("")),
        (Some(""), Some("a-secret-access-key")),
    ] {
        let settings = Settings {
            aws: job.aws(key, secret),
            ..roots("s3://lake", &core)
        };
        job.refuses(settings, &[], half).await;
    }
    // No key at all is a public lake, and both keys are a private one.
    for (key, secret) in [
        (None, None),
        (Some(""), Some("")),
        (Some("AKIAIDIDIDIDIDIDIDID"), Some("a-secret-access-key")),
    ] {
        let settings = Settings {
            aws: job.aws(key, secret),
            ..roots("s3://lake", &core)
        };
        let unsigned = key.is_none_or(str::is_empty);
        let config = check(&settings).unwrap_or_else(|error| panic!("{key:?}: {error}"));
        let source = client(&config.source_store);
        assert_eq!(
            source.contains("skip_signature: true"),
            unsigned,
            "{key:?}: {source}"
        );
    }
}

#[tokio::test]
async fn an_s3_root_refuses_unsafe_settings() {
    let job = Job::new();
    let core = job.path("core");
    // The guards hold whichever of the two roots is in a bucket.
    let both = job.s3();
    let source_only = Settings {
        aws: job.aws(None, None),
        ..roots("s3://lake", &core)
    };
    for settings in [&both, &source_only] {
        for value in ["1", "true", "TRUE"] {
            job.refuses(
                settings.clone(),
                &[("AWS_S3_ALLOW_UNSAFE_RENAME", value)],
                "AWS_S3_ALLOW_UNSAFE_RENAME is refused: commits must be conditional puts",
            )
            .await;
        }
        let stale = "S3_ENDPOINT and AWS_ENDPOINT_URL are not read by fireparq derive; set \
                     AWS_ENDPOINT_URL_S3 (same value)";
        for name in ["S3_ENDPOINT", "AWS_ENDPOINT_URL"] {
            job.refuses(
                settings.clone(),
                &[(name, "https://s3.amazonaws.com")],
                stale,
            )
            .await;
        }
        let plain = Settings {
            aws: AwsConfig {
                aws_endpoint_url: Some("http://datasets-rgw.example".into()),
                ..settings.aws.clone()
            },
            ..settings.clone()
        };
        job.refuses(plain, &[], "AWS_ENDPOINT_URL_S3 must be an https:// URL")
            .await;
    }
    // A variable that says the same, or says no, is not refused.
    let endpoint = job.endpoint.url();
    for env in [
        [("AWS_S3_ALLOW_UNSAFE_RENAME", "false")],
        [("AWS_S3_ALLOW_UNSAFE_RENAME", "")],
        [("S3_ENDPOINT", endpoint.as_str())],
        [("AWS_ENDPOINT_URL", endpoint.as_str())],
        [("S3_ENDPOINT", "")],
    ] {
        let env: HashMap<&str, &str> = env.into_iter().collect();
        let lookup = |name: &str| env.get(name).map(|value| (*value).to_owned());
        assert!(both.check(&lookup).is_ok(), "{env:?}");
    }
}

/// Two directories ask nothing of S3: a developer's stale variables do not
/// stop a local run.
#[test]
fn local_roots_are_not_asked_the_s3_questions() {
    let settings = Settings {
        aws: AwsConfig {
            aws_endpoint_url: Some("http://plain.example".into()),
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            ..Settings::new().aws
        },
        ..roots("/lake/eth", "/lake/eth-core")
    };
    let env = env_of(&[
        ("AWS_S3_ALLOW_UNSAFE_RENAME", "true"),
        ("S3_ENDPOINT", "https://s3.amazonaws.com"),
    ]);
    assert!(settings.check(&env).is_ok());
}

#[tokio::test]
async fn an_unknown_table_is_refused() {
    let job = Job::new();
    let named = |tables: &[&str]| Settings {
        tables: Some(tables.iter().map(|name| (*name).to_owned()).collect()),
        ..job.local()
    };
    let unknown = |name: &str| {
        format!(
            "--tables or DERIVE_TABLES names no table of `fireparq derive core`: {name} (it \
             derives erc20_transfers, native_transfers, erc20_balances, native_balances)"
        )
    };
    job.refuses(named(&["transfers"]), &[], &unknown("transfers"))
        .await;
    job.refuses(
        named(&["erc20_transfers", "logs", "blocks"]),
        &[],
        &unknown("logs"),
    )
    .await;
    // A name is exact.
    job.refuses(
        named(&["ERC20_transfers"]),
        &[],
        &unknown("ERC20_transfers"),
    )
    .await;
}

/// A job is its tier: the protocols job selects among the events' tables,
/// and a table of the other tier is no table of the job, which says where
/// it is derived.
#[tokio::test]
async fn a_job_selects_among_the_tables_of_its_own_tier() {
    assert_eq!(Settings::new().tier, Tier::Core);
    let protocols = |tables: Option<&[&str]>| Settings {
        tier: Tier::Protocols,
        tables: tables.map(|names| names.iter().map(|name| (*name).to_owned()).collect()),
        ..roots("/lake/eth", "/lake/eth-protocols")
    };
    let registered: Vec<&str> = tables::protocols().iter().map(|table| table.name).collect();
    // Without names: every table of the tier, in the registry's order.
    let config = check(&protocols(None)).unwrap();
    let names: Vec<&str> = config.tables.iter().map(|table| table.name).collect();
    assert_eq!(config.tier, Tier::Protocols);
    assert_eq!((names, config.tables_named), (registered.clone(), false));
    let config = check(&protocols(Some(&[
        "uniswap_v3_pool_evt_swap",
        "uniswap_v2_pair_evt_swap",
        "uniswap_v3_pool_evt_swap",
    ])))
    .unwrap();
    let names: Vec<&str> = config.tables.iter().map(|table| table.name).collect();
    assert_eq!(
        (names, config.tables_named),
        (
            vec!["uniswap_v2_pair_evt_swap", "uniswap_v3_pool_evt_swap"],
            true
        )
    );
    assert_eq!(
        check(&roots("/lake/eth", "/lake/eth-core")).unwrap().tier,
        Tier::Core
    );

    let job = Job::new();
    let named = |tier: Tier, table: &str| Settings {
        tier,
        tables: Some(vec![table.to_owned()]),
        ..job.local()
    };
    let derives = registered.join(", ");
    job.refuses(
        named(Tier::Protocols, "erc20_transfers"),
        &[],
        &format!(
            "--tables or DERIVE_TABLES names no table of `fireparq derive protocols`: \
             erc20_transfers (it derives {derives}); `fireparq derive core` derives it, into a \
             root of its own"
        ),
    )
    .await;
    job.refuses(
        named(Tier::Core, "uniswap_v3_pool_evt_swap"),
        &[],
        "--tables or DERIVE_TABLES names no table of `fireparq derive core`: \
         uniswap_v3_pool_evt_swap (it derives erc20_transfers, native_transfers, erc20_balances, native_balances); `fireparq \
         derive protocols` derives it, into a root of its own",
    )
    .await;
    // A table of no job.
    job.refuses(
        named(Tier::Protocols, "uniswap_v3_pool_evt_swaps"),
        &[],
        &format!(
            "--tables or DERIVE_TABLES names no table of `fireparq derive protocols`: \
             uniswap_v3_pool_evt_swaps (it derives {derives})"
        ),
    )
    .await;
}

#[test]
fn direct_balance_replay_requires_an_endpoint_and_keeps_pinax_credentials_scoped() {
    let mut settings = roots("/lake/eth", "/lake/eth-core");
    settings.tables = Some(vec!["native_balances".into()]);
    assert!(refusal(&settings).contains("--balances-endpoint"));
    for bad in [
        "file:///tmp/test",
        "https://user:secret@example.org",
        "https://x/?secret",
        "http://",
    ] {
        settings.balances_endpoint = Some(bad.into());
        let error = refusal(&settings);
        assert!(error.contains("--balances-endpoint"));
        assert!(!error.contains("secret"));
    }
    let env = env_of(&[("SUBSTREAMS_API_KEY", "example-key")]);
    settings.balances_endpoint = Some("http://127.0.0.1:1234".into());
    let one = settings.check(&env).unwrap();
    assert_eq!(one.tables, [&tables::balances::NATIVE]);
    assert!(one.stream.unwrap().api_key.is_none());
    settings.tables = None;
    for network in ["eth", "base", "bsc", "unichain"] {
        settings.balances_endpoint = Some(format!("https://{network}.firehose.pinax.network:443"));
        let all = settings.check(&env).unwrap();
        assert_eq!(all.tables, tables::core().iter().collect::<Vec<_>>());
        assert_eq!(
            all.stream.unwrap().api_key.as_deref(),
            Some("example-key"),
            "{network}"
        );
    }
    settings.tier = Tier::Protocols;
    assert!(settings.check(&env).unwrap().stream.is_none());
}

#[test]
fn inputs_writer_requires_replay_and_limits_blocks_per_file() {
    let mut settings = Settings {
        tier: Tier::Inputs,
        ..roots("/lake/eth", "/private/inputs")
    };
    assert!(refusal(&settings).contains("--balances-endpoint"));
    settings.balances_endpoint = Some("http://127.0.0.1:1234".into());
    let config = check(&settings).unwrap();
    assert_eq!(config.tables, [&tables::tier(Tier::Inputs)[0]]);
    assert!(config.stream.is_some());
    assert!(config.balance_inputs.is_none());
    assert_eq!(config.file_rows, 256);
    settings.adopt_source = true;
    assert!(refusal(&settings).contains("--adopt-source"));
    settings.adopt_source = false;
    settings.file_rows = 32;
    assert_eq!(check(&settings).unwrap().file_rows, 32);
    settings.file_rows = 0;
    assert!(refusal(&settings).contains("--file-rows"));
}

#[test]
fn saved_inputs_feed_only_explicit_core_balance_tables_without_replay() {
    let mut settings = Settings {
        balance_inputs: Some("/private/inputs".into()),
        ..roots("/lake/eth", "/lake/eth-core")
    };
    for tables in [
        None,
        Some(vec!["native_transfers".into()]),
        Some(vec!["native_balances".into(), "erc20_transfers".into()]),
    ] {
        settings.tables = tables;
        assert!(refusal(&settings).contains("--tables"));
    }
    settings.tables = Some(vec!["native_balances".into(), "erc20_balances".into()]);
    let config = check(&settings).unwrap();
    assert_eq!(
        config.tables,
        [&tables::balances::ERC20, &tables::balances::NATIVE]
    );
    assert!(config.stream.is_none());
    assert_eq!(config.file_rows, FILE_ROWS);
    assert!(matches!(
        config.balance_inputs,
        Some(DeltaStore::Local { root }) if root == std::path::Path::new("/private/inputs")
    ));
    settings.balances_endpoint = Some("https://extended.example".into());
    assert!(refusal(&settings).contains("--balances-endpoint"));
    settings.balances_endpoint = None;
    for (tier, daily) in [
        (Tier::Core, true),
        (Tier::Protocols, false),
        (Tier::Inputs, false),
    ] {
        settings.tier = tier;
        settings.daily = daily;
        assert!(refusal(&settings).contains("--balance-inputs"));
    }
}

#[test]
fn private_inputs_must_be_separate_from_the_lake_and_core() {
    for (source, output, invalid) in [
        (
            "/lake/eth",
            "/core/eth",
            [
                "/lake/eth",
                "/lake/eth/inputs",
                "/lake",
                "/core/eth",
                "/core/eth/in",
                "/core",
            ],
        ),
        (
            "s3://raw/eth",
            "s3://core/eth",
            [
                "s3://raw/eth",
                "s3://raw/eth/in",
                "s3://raw",
                "s3://core/eth",
                "s3://core/eth/in",
                "s3://core",
            ],
        ),
    ] {
        for inputs in invalid {
            let settings = Settings {
                tables: Some(vec!["native_balances".into()]),
                balance_inputs: Some(inputs.into()),
                ..roots(source, output)
            };
            assert!(refusal(&settings).contains("overlap"), "{inputs}");
        }
    }
}

#[tokio::test]
async fn private_inputs_on_s3_require_credentials_even_for_local_output() {
    let job = Job::new();
    let mut settings = Settings {
        balance_inputs: Some("s3://private/eth/inputs".into()),
        tables: Some(vec!["native_balances".into()]),
        ..job.local()
    };
    for (key, secret) in [(None, None), (Some("key"), None), (None, Some("secret"))] {
        settings.aws = job.aws(key, secret);
        job.refuses(
            settings.clone(),
            &[],
            "--balance-inputs or DERIVE_BALANCE_INPUTS is a private s3:// root: set \
             AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY",
        )
        .await;
    }
    settings.aws = job.s3().aws;
    let config = check(&settings).unwrap();
    let store = config.balance_inputs.unwrap();
    assert!(!client(&store).contains("skip_signature: true"));
    assert_eq!(
        store.table_url("test").unwrap().as_str(),
        "s3://private/eth/inputs/test/"
    );
    job.assert_nothing_requested();
}

#[test]
fn tables_are_selected_in_the_registrys_order_each_once() {
    let job_tables = |tables: Option<&[&str]>| {
        let settings = Settings {
            tables: tables.map(|names| names.iter().map(|name| (*name).to_owned()).collect()),
            ..roots("/lake/eth", "/lake/eth-core")
        };
        let config = check(&settings).unwrap();
        let names: Vec<&str> = config.tables.iter().map(|table| table.name).collect();
        (names, config.tables_named)
    };
    let both = vec!["erc20_transfers", "native_transfers"];
    // Without names, or with an empty list: every table, and a table the
    // source cannot feed is skipped, not failed.
    assert_eq!(job_tables(None), (both.clone(), false));
    assert_eq!(job_tables(Some(&[])), (both.clone(), false));
    assert_eq!(
        job_tables(Some(&["native_transfers", "erc20_transfers"])),
        (both.clone(), true)
    );
    assert_eq!(
        job_tables(Some(&["native_transfers"])),
        (vec!["native_transfers"], true)
    );
    assert_eq!(
        job_tables(Some(&[
            "erc20_transfers",
            "erc20_transfers",
            "erc20_transfers"
        ])),
        (vec!["erc20_transfers"], true)
    );
}

#[tokio::test]
async fn zero_concurrency_or_file_rows_is_refused() {
    let job = Job::new();
    let settings = Settings {
        concurrency: 0,
        ..job.local()
    };
    job.refuses(
        settings,
        &[],
        "--concurrency or DERIVE_CONCURRENCY must be at least 1",
    )
    .await;
    let settings = Settings {
        file_rows: 0,
        ..job.local()
    };
    job.refuses(
        settings,
        &[],
        "--file-rows or DERIVE_FILE_ROWS must be at least 1",
    )
    .await;
}

#[tokio::test]
async fn a_client_that_cannot_be_built_is_a_configuration_error() {
    let job = Job::new();
    let core = job.path("core");
    // One endpoint serves both roots: a bucket's own host serves only it.
    let bound = |source: &str, output: &str| Settings {
        aws: AwsConfig {
            aws_endpoint_url: Some("https://lake.s3.us-east-1.amazonaws.com".into()),
            ..job.s3().aws
        },
        ..roots(source, output)
    };
    let ran = job.invoke(bound("s3://lake", "s3://lake-core"), &[]).await;
    assert_eq!(ran.status, 2, "{}", ran.text);
    assert_eq!(ran.events.len(), 1, "{}", ran.text);
    assert_eq!(ran.last()["event"], "config_error");
    let message = ran.last()["message"].as_str().unwrap();
    assert!(
        message.starts_with("the S3 client of --output or DERIVE_OUTPUT cannot be built: ")
            && message.contains("is bound to bucket `lake`"),
        "{message}"
    );
    let ran = job.invoke(bound("s3://other", &core), &[]).await;
    assert_eq!(ran.status, 2, "{}", ran.text);
    let message = ran.last()["message"].as_str().unwrap();
    assert!(
        message.starts_with("the S3 client of --source or DERIVE_SOURCE cannot be built: "),
        "{message}"
    );
    // A prefix the stores refuse to address: the raw lake's control state.
    let ran = job
        .invoke(
            Settings {
                aws: job.s3().aws,
                ..roots("s3://lake", "s3://lake-core/.fireparq-ingest")
            },
            &[],
        )
        .await;
    assert_eq!(ran.status, 2, "{}", ran.text);
    assert_eq!(
        ran.last()["message"],
        "--output or DERIVE_OUTPUT: the s3:// prefix is not a path fireparq can address (a `\\`, \
         `?` or `#`, a segment over 255 bytes, or a control name such as .fireparq-ingest)"
    );
    job.assert_nothing_requested();
}

/// The first mistake in the documented order is the one reported.
#[test]
fn the_checks_run_in_a_fixed_order() {
    let everything_wrong = Settings {
        source: Some("lake\n".into()),
        output: Some("core".into()),
        tables: Some(vec!["nothing".into()]),
        concurrency: 0,
        file_rows: 0,
        aws: AwsConfig {
            aws_region: Some("us-east-1\n".into()),
            ..Settings::new().aws
        },
        ..Settings::new()
    };
    assert!(refusal(&everything_wrong).starts_with("--source or DERIVE_SOURCE is \"lake\\n\""));
    let everything_wrong = Settings {
        source: Some("lake".into()),
        ..everything_wrong
    };
    assert_eq!(refusal(&everything_wrong), SOURCE_FORMS);
    let settings = Settings {
        source: Some("s3://lake".into()),
        ..everything_wrong
    };
    assert_eq!(refusal(&settings), OUTPUT_FORMS);
    let settings = Settings {
        output: Some("s3://lake/core".into()),
        ..settings
    };
    assert!(refusal(&settings).starts_with("the output root"));
    let settings = Settings {
        output: Some("s3://lake-core".into()),
        ..settings
    };
    assert!(refusal(&settings).starts_with("--output or DERIVE_OUTPUT is an s3:// root"));
    let settings = Settings {
        aws: AwsConfig {
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            aws_secret_access_key: Some("a-secret-access-key\n".into()),
            ..Settings::new().aws
        },
        ..settings
    };
    assert!(refusal(&settings).starts_with("AWS_SECRET_ACCESS_KEY holds whitespace"));
    let settings = Settings {
        aws: AwsConfig {
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            aws_secret_access_key: Some("a-secret-access-key".into()),
            ..Settings::new().aws
        },
        ..settings
    };
    assert!(refusal(&settings).starts_with("--tables or DERIVE_TABLES"));
    let settings = Settings {
        tables: None,
        ..settings
    };
    assert!(refusal(&settings).starts_with("--concurrency or DERIVE_CONCURRENCY"));
    let settings = Settings {
        concurrency: 1,
        ..settings
    };
    assert!(refusal(&settings).starts_with("--file-rows or DERIVE_FILE_ROWS"));
    let settings = Settings {
        file_rows: 1,
        ..settings
    };
    assert!(check(&settings).is_ok());
}

#[test]
fn empty_values_are_unset() {
    let settings = Settings {
        source: Some(String::new()),
        output: Some(String::new()),
        tables: Some(Vec::new()),
        aws: AwsConfig {
            aws_access_key_id: Some(String::new()),
            aws_secret_access_key: Some("a-secret-access-key".into()),
            aws_session_token: Some(String::new()),
            aws_region: Some(String::new()),
            aws_endpoint_url: Some(String::new()),
        },
        ..Settings::new()
    }
    .normalized();
    assert_eq!(settings.source, None);
    assert_eq!(settings.output, None);
    assert_eq!(settings.tables, None);
    assert_eq!(settings.aws.aws_access_key_id, None);
    assert_eq!(settings.aws.aws_session_token, None);
    assert_eq!(settings.aws.aws_region, None);
    assert_eq!(settings.aws.aws_endpoint_url, None);
    assert_eq!(settings.secrets(), ["a-secret-access-key"]);
}

#[test]
fn the_defaults_are_the_command_lines() {
    let settings = Settings::default();
    assert_eq!(
        (settings.source, settings.output, settings.tables),
        (None, None, None)
    );
    assert_eq!(
        (settings.max_seconds, settings.max_dates),
        (MAX_SECONDS, None)
    );
    assert_eq!(
        (settings.concurrency, settings.file_rows),
        (CONCURRENCY as usize, FILE_ROWS)
    );
    assert!(!settings.adopt_source);
    assert_eq!((MAX_SECONDS, CONCURRENCY, FILE_ROWS), (600, 2, 4_000_000));
}

#[test]
fn a_checked_configuration_carries_the_settings_in_effect() {
    let settings = Settings {
        max_seconds: 0,
        max_dates: Some(0),
        concurrency: 8,
        file_rows: 1000,
        adopt_source: true,
        ..roots("/lake/x/../eth/", "/lake/eth-core/.")
    };
    let config = check(&settings).unwrap();
    assert_eq!(config.source, Root::Local("/lake/eth".into()));
    assert_eq!(config.output, Root::Local("/lake/eth-core".into()));
    // No time limit is not a limit of zero seconds; a cap of zero dates is
    // a cap.
    assert_eq!(config.max_seconds, None);
    assert_eq!(config.max_dates, Some(0));
    assert_eq!((config.concurrency, config.file_rows), (8, 1000));
    assert!(config.adopt_source);
    let config = check(&roots("/lake/eth", "/lake/eth-core")).unwrap();
    assert_eq!(config.max_seconds, Some(600));
    assert_eq!(config.max_dates, None);
    assert!(!config.adopt_source);
}

#[test]
fn the_stores_are_where_the_roots_are() {
    let table = |store: &DeltaStore| store.table_url("erc20_transfers").unwrap().to_string();
    let local = check(&roots("/lake/eth", "/lake/eth-core")).unwrap();
    assert_eq!(
        table(&local.source_store),
        "file:///lake/eth/erc20_transfers/"
    );
    assert_eq!(
        table(&local.output_store),
        "file:///lake/eth-core/erc20_transfers/"
    );
    let s3 = Settings {
        aws: AwsConfig {
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            aws_secret_access_key: Some("a-secret-access-key".into()),
            aws_endpoint_url: Some("https://datasets-rgw.example".into()),
            ..Settings::new().aws
        },
        ..roots("s3://lake/eth/", "s3://lake-core/eth/v1")
    };
    let s3 = check(&s3).unwrap();
    assert_eq!(table(&s3.source_store), "s3://lake/eth/erc20_transfers/");
    assert_eq!(
        table(&s3.output_store),
        "s3://lake-core/eth/v1/erc20_transfers/"
    );
    // The source is read with retries and never written; a commit to the
    // output is sent once; the output's data files are retried.
    let retries = |client: String| {
        let (_, rest) = client.split_once("max_retries: ").expect("a retry setting");
        rest.split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap()
            .to_owned()
    };
    let (source, log) = (client(&s3.source_store), client(&s3.output_store));
    assert_eq!(retries(log), "0");
    assert_eq!(
        retries(source),
        object_store::RetryConfig::default().max_retries.to_string()
    );
    let own: ObjectStoreRef = Arc::new(InMemory::new());
    let data = s3.data_store("erc20_transfers", own.clone());
    assert_eq!(
        data.to_string(),
        "PrefixObjectStore(eth/v1/erc20_transfers)"
    );
    assert!(format!("{data:?}").contains("max_retries: 3"), "{data:?}");
    // On disk a table's files go through the table's own store.
    assert_eq!(
        local.data_store("erc20_transfers", own).to_string(),
        "InMemory"
    );
    // At a bucket's root the table is the whole prefix.
    let bucket_root = Settings {
        aws: AwsConfig {
            aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
            aws_secret_access_key: Some("a-secret-access-key".into()),
            ..Settings::new().aws
        },
        ..roots("s3://lake", "s3://lake-core")
    };
    let data = check(&bucket_root)
        .unwrap()
        .data_store("native_transfers", Arc::new(InMemory::new()));
    assert_eq!(data.to_string(), "PrefixObjectStore(native_transfers)");
}

/// The key prefix delta-rs reads a table's log under: the path of the
/// table's URL, percent-decoded (`Path::from_url_path`, as its log store
/// takes it).
fn log_key(store: &DeltaStore, table: &str) -> String {
    let url = store.table_url(table).unwrap();
    object_store::path::Path::from_url_path(url.path())
        .unwrap()
        .to_string()
}

/// For every prefix the checks accept, a table's data files and its log
/// are under one key prefix: what the run writes is what a reader of the log
/// finds.
#[test]
fn an_accepted_output_prefix_puts_the_data_files_and_the_log_under_one_key() {
    for prefix in [
        "raw",
        "my lake",
        "raw:9000",
        "a'b",
        "a+b",
        "a=b&c",
        "a@b",
        "(eth);v1!$,",
        "eth/v1.core-2_x",
    ] {
        let settings = Settings {
            aws: AwsConfig {
                aws_access_key_id: Some("AKIAIDIDIDIDIDIDIDID".into()),
                aws_secret_access_key: Some("a-secret-access-key".into()),
                aws_endpoint_url: Some("https://datasets-rgw.example".into()),
                ..Settings::new().aws
            },
            ..roots("s3://lake-raw/eth", &format!("s3://lake/{prefix}"))
        };
        let config = check(&settings).unwrap_or_else(|error| panic!("{prefix:?}: {error}"));
        for table in ["erc20_transfers", "native_transfers"] {
            let data = config
                .data_store(table, Arc::new(InMemory::new()))
                .to_string();
            assert_eq!(
                data,
                format!(
                    "PrefixObjectStore({})",
                    log_key(&config.output_store, table)
                ),
                "{prefix:?}"
            );
            assert_eq!(
                log_key(&config.output_store, table),
                format!("{prefix}/{table}")
            );
        }
    }
}

/// A prefix whose data files and log would be under two keys, or that a URL
/// reads as another prefix, and a bucket a URL drops: refused before the
/// `start` line and before any request.
#[tokio::test]
async fn a_prefix_or_a_bucket_a_url_reads_otherwise_is_refused_before_any_request() {
    let job = Job::new();
    let marks = "an s3:// prefix is letters, digits, spaces and `!$&'()+,-.:;=@_`, the \
                 characters an object key and the root's URL both hold as they are";
    for (output, prefix, other) in [
        ("s3://lake/~derived/core", "~derived/core", '~'),
        ("s3://lake/raw%41", "raw%41", '%'),
        ("s3://lake/raw/%2e%2e/core", "raw/%2e%2e/core", '%'),
        ("s3://lake/caf\u{e9}", "caf\u{e9}", '\u{e9}'),
        ("s3://lake/raw\u{a0}x", "raw\u{a0}x", '\u{a0}'),
    ] {
        let settings = Settings {
            aws: job.s3().aws,
            ..roots("s3://lake/eth", output)
        };
        let message = format!(
            "--output or DERIVE_OUTPUT: the s3:// prefix {prefix:?} holds {other:?}: {marks}"
        );
        job.refuses(settings, &[], &message).await;
    }
    // `s3://lake/rawA` and `s3://lake/raw%41` would be one root.
    let settings = Settings {
        aws: job.s3().aws,
        ..roots("s3://lake/rawA", "s3://lake/raw%41")
    };
    let message =
        format!("--output or DERIVE_OUTPUT: the s3:// prefix \"raw%41\" holds '%': {marks}");
    job.refuses(settings, &[], &message).await;
    // An s3:// source beside a local output is checked the same way.
    let settings = Settings {
        aws: job.aws(None, None),
        ..roots("s3://lake/raw~x", &job.path("core"))
    };
    let message =
        format!("--source or DERIVE_SOURCE: the s3:// prefix \"raw~x\" holds '~': {marks}");
    job.refuses(settings, &[], &message).await;
    for (output, bucket) in [("s3://../lake/core", ".."), ("s3://./lake/core", ".")] {
        let settings = Settings {
            aws: job.s3().aws,
            ..roots("s3://lake", output)
        };
        let message = format!(
            "--output or DERIVE_OUTPUT: the bucket {bucket:?} is a dot segment, which a URL \
             drops: the requests would go to another bucket"
        );
        job.refuses(settings, &[], &message).await;
    }
}

#[test]
fn a_run_id_is_the_mode_the_utc_second_and_six_hex_digits() {
    // 2026-10-08T12:00:00Z plus 3 723 s.
    let id = run_id("core", 1_791_460_800_000_000 + 3_723_000_000);
    let (prefix, random) = id.rsplit_once('-').unwrap();
    assert_eq!(prefix, "core-20261008T130203Z");
    assert!(
        random.len() == 6
            && random
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "{id}"
    );
    assert_ne!(id, run_id("core", 1_791_460_800_000_000 + 3_723_000_000));
    // A time no calendar holds is the epoch, not a panic.
    assert!(run_id("core", i64::MAX).starts_with("core-19700101T000000Z-"));
    assert!(run_id("core", -1_000_000).starts_with("core-19691231T235959Z-"));
}

/// The valid path: `start`, then the run. Here the source root holds no
/// lake, so the run fails every table, says why, and has created nothing:
/// neither a table in the output root nor a directory in the source's.
/// Whole runs on a lake are in `run/tests.rs`.
#[tokio::test]
async fn a_checked_run_starts_and_fails_on_a_source_without_a_lake() {
    let job = Job::new();
    let settings = Settings {
        source: Some(format!("{}/x/../lake/", job.root.display())),
        tables: Some(vec!["native_transfers".into()]),
        max_dates: Some(3),
        ..job.local()
    };
    job.clock.advance(5.0);
    let ran = job.invoke(settings, &[]).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let start = ran.first();
    let run_id = start["run_id"].as_str().unwrap().to_owned();
    assert!(run_id.starts_with("core-20261008T120005Z-"), "{run_id}");
    assert_eq!(
        start,
        &json!({
            "event": "start",
            "version": env!("CARGO_PKG_VERSION"),
            "run_id": run_id,
            "mode": "core",
            // The roots as normalized.
            "source": job.path("lake"),
            "output": job.path("core"),
            "tables": ["native_transfers"],
            "tables_named": true,
            "decoder_versions": {"native_transfers": 1},
            "max_seconds": 600,
            "max_dates": 3,
            "concurrency": 2,
            "file_rows": 4_000_000,
            "adopt_source": false,
            "deltalake": deltalake_core::crate_version(),
        })
    );
    assert_eq!(ran.events.len(), 3, "{}", ran.text);
    let table = &ran.events[1];
    assert_eq!(table["event"], "table", "{table}");
    assert_eq!(table["table"], "native_transfers", "{table}");
    assert_eq!(table["state"], "failed", "{table}");
    assert_eq!(
        table["reason"],
        "the source has no `blocks` table: there is no Delta log at `<source>/blocks`"
    );
    // Nothing is known of a table that was never opened.
    for unknown in ["version", "head", "low", "source_frontier", "lag_blocks"] {
        assert_eq!(table[unknown], Value::Null, "{unknown}: {table}");
    }
    assert_eq!(table["dates_committed"], 0, "{table}");
    assert_eq!(
        ran.last(),
        &json!({
            "event": "done",
            "run_id": run_id,
            "failed": ["native_transfers"],
            "skipped": [],
            "conflicts": [],
            "refused": [],
            "budget_exhausted": false,
            // The five seconds the clock was moved before the run are not
            // the run's.
            "seconds": 0.0,
        })
    );
    job.assert_nothing_requested();
}

/// The source is a local directory without a lake, so the run ends at its
/// first read and never reaches the bucket of the output, whose endpoint
/// would not answer.
#[tokio::test]
async fn the_start_line_shows_the_defaults_and_never_a_credential() {
    let job = Job::new();
    let settings = Settings {
        aws: AwsConfig {
            aws_session_token: Some("a-session-token".into()),
            ..job.s3().aws
        },
        max_seconds: 0,
        source: Some(job.path("lake")),
        ..job.s3()
    };
    let ran = job.invoke(settings, &[]).await;
    assert_eq!(ran.status, 1, "{}", ran.text);
    let start = ran.first();
    assert_eq!(start["event"], "start", "{}", ran.text);
    assert_eq!(start["source"], json!(job.path("lake")));
    assert_eq!(start["output"], "s3://lake-core");
    assert_eq!(
        start["tables"],
        json!(["erc20_transfers", "native_transfers"])
    );
    assert_eq!(start["tables_named"], json!(false));
    assert_eq!(
        start["decoder_versions"],
        json!({"erc20_transfers": 1, "native_transfers": 1})
    );
    // No time limit is shown as it is set; no date cap is null.
    assert_eq!(start["max_seconds"], json!(0));
    assert_eq!(start["max_dates"], Value::Null);
    for secret in [
        "AKIAIDIDIDIDIDIDIDID",
        "a-secret-access-key",
        "a-session-token",
    ] {
        assert!(!ran.text.contains(secret), "{}", ran.text);
    }
    // Keys are sorted: the first is not `event`, whatever was inserted last.
    assert!(
        ran.text
            .starts_with("{\"adopt_source\":false,\"concurrency\":2,"),
        "{}",
        ran.text
    );
}

/// A credential in an error text of another crate is the logger's to hide.
#[tokio::test]
async fn a_configuration_error_never_shows_a_credential() {
    let job = Job::new();
    // The key id is echoed nowhere by this crate; a table name is.
    let settings = Settings {
        tables: Some(vec!["a-secret-access-key".into()]),
        ..job.s3()
    };
    let ran = job.invoke(settings, &[]).await;
    assert_eq!(ran.status, 2, "{}", ran.text);
    assert!(!ran.text.contains("a-secret-access-key"), "{}", ran.text);
    assert!(
        ran.last()["message"]
            .as_str()
            .unwrap()
            .contains("names no table of `fireparq derive core`: ***"),
        "{}",
        ran.text
    );
}
