//! Where a job's tables live, and what an `s3://` root asks of the settings.
//!
//! A root is `s3://<bucket>[/<prefix>]` or an absolute local directory, given
//! in full: a scheduled job has no working directory worth resolving a
//! relative path against, and no `S3_BUCKET` shorthand or `{chain}` template,
//! so that the root in a manifest is the root the job writes. Roots are
//! normalized and compared lexically, without asking the file system or the
//! bucket: [`Root::overlap`] is how a job with two roots (one it reads, one
//! it writes) refuses to write into, onto or around the one it reads, before
//! its first request. Symlinks are not resolved. A root's own refusals show
//! the root or its bucket, escaped, since a stray line break is invisible
//! otherwise: a root is no secret.
//!
//! [`S3Guards`] are the settings an `s3://` root refuses: the ones that would
//! make a commit something other than one conditional put to the endpoint the
//! operator meant. Every message names settings, never their values, and
//! names them as the job's caller passed them in, so that a job with a
//! `--source` and an `--output` says which one it means.

use std::fmt;
use std::path::{Component, Path, PathBuf};

use crate::job::{ConfigError, Env};
use crate::s3::AwsConfig;

/// Where tables live.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Root {
    /// An absolute directory, `.` and `..` collapsed lexically (symlinks are
    /// not resolved), without a trailing `/`. It need not exist yet.
    Local(PathBuf),
    /// `s3://<bucket>[/<prefix>]`; the prefix has no leading or trailing `/`
    /// and is empty for the bucket root.
    S3 { bucket: String, prefix: String },
}

/// How one root lies relative to another ([`Root::overlap`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overlap {
    /// The same root.
    Equal,
    /// Below the other root.
    Inside,
    /// The other root is below this one.
    Above,
}

impl Root {
    /// `text` as a root: `s3://<bucket>[/<prefix>]`, or an absolute local
    /// directory. Trailing `/`s are dropped. `setting` is how the messages
    /// name the option, for example `--output or DERIVE_OUTPUT`.
    ///
    /// A relative path is refused rather than resolved: `S3://bucket` or
    /// `s3:/bucket` would otherwise become a directory of the pod. So is an
    /// `s3://` prefix with an empty, `.` or `..` segment, which S3 would take
    /// literally and a lexical comparison could not. So is a `{` or `}`: no
    /// template is expanded here, and `build`'s `{chain}` would become a
    /// prefix of that name.
    ///
    /// So is a control character anywhere, such as the line break that ends
    /// a Secret or a ConfigMap made from a file: it is part of the value, and
    /// a URL parser drops a line break or a tab where object_store encodes
    /// it, so the root's URL and its object keys would differ. And so is a
    /// bucket that holds a character a URL's host cannot hold as it is
    /// (`host_char`): object_store puts the bucket into its URLs unencoded,
    /// and a request it cannot build is a panic, not an error. AWS's own
    /// naming rules (lowercase, 3 to 63 characters) are not enforced: RGW
    /// allows more. A bucket `.` or `..` is refused too: a path-style URL
    /// (`<endpoint>/<bucket>/<key>`) drops it, and the key's first segment
    /// would become the bucket.
    ///
    /// And so is a prefix that holds anything but ASCII letters, digits,
    /// spaces, `/` and `KEY_MARKS` (`key_char`): object_store percent-encodes
    /// the rest in a data file's key, and delta-rs reads the log under the
    /// root's URL, which keeps them (a `~`, a non-ASCII letter) or decodes
    /// them (a `%2e`): the files would not be where the log says, and two
    /// spellings of one prefix would pass as two roots.
    pub fn parse(text: &str, setting: &str) -> Result<Root, ConfigError> {
        if text.is_empty() {
            return Err(ConfigError(format!("{setting} is required")));
        }
        if text.contains(['{', '}']) {
            return Err(ConfigError(format!(
                "{setting} must be the root in full: `{{chain}}` and other templates are not \
                 expanded"
            )));
        }
        if let Some(control) = text.chars().find(|c| c.is_control()) {
            return Err(ConfigError(format!(
                "{setting} is {text:?}, which holds the control character {control:?}: a root \
                 never does, and a line break at the end of a value is part of it"
            )));
        }
        if let Some(rest) = text.strip_prefix("s3://") {
            let rest = rest.trim_end_matches('/');
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                return Err(ConfigError(format!(
                    "{setting}: an s3:// root needs a bucket: s3://<bucket>[/<prefix>]"
                )));
            }
            if let Some(other) = bucket.chars().find(|c| !host_char(*c)) {
                return Err(ConfigError(format!(
                    "{setting}: the bucket {bucket:?} holds {other:?}: a bucket's name is \
                     letters, digits and `{HOST_MARKS}`, the characters a URL's host holds as \
                     they are"
                )));
            }
            if matches!(bucket, "." | "..") {
                return Err(ConfigError(format!(
                    "{setting}: the bucket {bucket:?} is a dot segment, which a URL drops: the \
                     requests would go to another bucket"
                )));
            }
            if !prefix.is_empty()
                && prefix
                    .split('/')
                    .any(|segment| matches!(segment, "" | "." | ".."))
            {
                return Err(ConfigError(format!(
                    "{setting}: an s3:// prefix cannot have an empty, `.` or `..` segment"
                )));
            }
            if let Some(other) = prefix.chars().find(|c| *c != '/' && !key_char(*c)) {
                return Err(ConfigError(format!(
                    "{setting}: the s3:// prefix {prefix:?} holds {other:?}: an s3:// prefix is \
                     letters, digits, spaces and `{KEY_MARKS}`, the characters an object key \
                     and the root's URL both hold as they are"
                )));
            }
            return Ok(Root::S3 {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
            });
        }
        let path = Path::new(text);
        if !path.is_absolute() {
            return Err(ConfigError(format!(
                "{setting} must be s3://<bucket>[/<prefix>] or an absolute local directory"
            )));
        }
        Ok(Root::Local(lexical(path)))
    }

    /// Whether the root is in a bucket.
    pub fn is_s3(&self) -> bool {
        matches!(self, Root::S3 { .. })
    }

    /// How this root lies relative to `other`: equal to it, inside it or
    /// above it; `None` when neither holds the other (two buckets, a bucket
    /// and a directory, two sibling directories). The comparison is by whole
    /// path segments of the normalized roots, so `/lake/eth-core` is not
    /// inside `/lake/eth`.
    pub fn overlap(&self, other: &Root) -> Option<Overlap> {
        match (self, other) {
            (Root::Local(this), Root::Local(that)) => {
                let this: Vec<Component<'_>> = this.components().collect();
                let that: Vec<Component<'_>> = that.components().collect();
                overlap(&this, &that)
            }
            (
                Root::S3 { bucket, prefix },
                Root::S3 {
                    bucket: other_bucket,
                    prefix: other_prefix,
                },
            ) if bucket == other_bucket => overlap(&segments(prefix), &segments(other_prefix)),
            _ => None,
        }
    }
}

impl fmt::Display for Root {
    /// The root as a `start` line shows it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Root::Local(path) => write!(f, "{}", path.display()),
            Root::S3 { bucket, prefix } if prefix.is_empty() => write!(f, "s3://{bucket}"),
            Root::S3 { bucket, prefix } => write!(f, "s3://{bucket}/{prefix}"),
        }
    }
}

/// The characters other than ASCII letters and digits that a bucket's name
/// may hold: RFC 3986's unreserved marks and sub-delimiters, which a URL's
/// host holds as they are.
const HOST_MARKS: &str = "-._~!$&'()*+,;=";

/// Whether a bucket's name may hold `c`: an ASCII letter or digit, or one of
/// [`HOST_MARKS`]. Whitespace, a control character, a `%` (no name is
/// percent-decoded), `@`, `:`, `?`, `#` and non-ASCII letters may not.
fn host_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || HOST_MARKS.contains(c)
}

/// The marks an `s3://` prefix may hold beside ASCII letters, digits, spaces
/// and its `/`s: the printable ASCII that object_store keeps as it is in a
/// key's segment (`PathPart`), which the root's URL keeps too.
const KEY_MARKS: &str = "!$&'()+,-.:;=@_";

/// Whether a prefix's segment may hold `c`: an ASCII letter, digit or space,
/// or one of [`KEY_MARKS`]. object_store percent-encodes every other
/// character in a data file's key (a `%`, `~`, `*`, `[`, `|`, a non-ASCII
/// letter...), while delta-rs takes the log's key from the root's URL, which
/// keeps them or decodes a `%`: the files and the log would be under two
/// prefixes. A `\`, `?` or `#` the URL cannot hold at all.
fn key_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == ' ' || KEY_MARKS.contains(c)
}

/// `path` with `.` and `..` collapsed, without looking at the file system
/// (`..` at the root stays at the root).
fn lexical(path: &Path) -> PathBuf {
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normal.pop();
            }
            other => normal.push(other.as_os_str()),
        }
    }
    normal
}

/// The segments of an `s3://` prefix; none for the bucket root.
fn segments(prefix: &str) -> Vec<&str> {
    prefix
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect()
}

/// How the path `this` lies relative to the path `that`, by whole segments.
fn overlap<T: PartialEq>(this: &[T], that: &[T]) -> Option<Overlap> {
    if this == that {
        Some(Overlap::Equal)
    } else if this.starts_with(that) {
        Some(Overlap::Inside)
    } else if that.starts_with(this) {
        Some(Overlap::Above)
    } else {
        None
    }
}

/// The credentials an `s3://` root needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Credentials {
    /// A root the job writes: both keys. Without them object_store would ask
    /// instance metadata, which the cluster does not have: a long timeout
    /// instead of an error.
    Required,
    /// A root the job only reads: both keys, or neither, in which case its
    /// requests go out unsigned (a public bucket). Half a pair is refused: it
    /// would be the same long timeout, or a key silently not used.
    Optional,
}

/// The settings an `s3://` root refuses, checked before any request.
#[derive(Clone, Copy, Debug)]
pub struct S3Guards<'a> {
    /// The job as the messages name it, for example `fireparq derive`.
    pub command: &'a str,
    /// The root's setting as the messages name it, for example
    /// `--output or DERIVE_OUTPUT`.
    pub root: &'a str,
    /// What the root needs of the credentials.
    pub credentials: Credentials,
}

impl S3Guards<'_> {
    /// Refuses, in this order: `AWS_S3_ALLOW_UNSAFE_RENAME` set to anything
    /// delta-rs reads as true; an `S3_ENDPOINT` or `AWS_ENDPOINT_URL` that
    /// differs from the endpoint the job uses; an endpoint that is not https;
    /// credentials the root cannot work with. `env` is read only for the
    /// first two. An empty value is unset.
    pub fn check(&self, aws: &AwsConfig, env: Env<'_>) -> Result<(), ConfigError> {
        let var = |name: &str| env(name).filter(|value| !value.is_empty());
        // delta-rs's own truthy words (`str_is_truthy`): the setting is its.
        if var("AWS_S3_ALLOW_UNSAFE_RENAME").is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes" | "y"
            )
        }) {
            return Err(ConfigError(
                "AWS_S3_ALLOW_UNSAFE_RENAME is refused: commits must be conditional puts".into(),
            ));
        }
        let endpoint = aws
            .aws_endpoint_url
            .as_ref()
            .filter(|value| !value.is_empty());
        // A stale ConfigMap would otherwise send the cluster's keys to AWS.
        if ["S3_ENDPOINT", "AWS_ENDPOINT_URL"]
            .into_iter()
            .any(|name| var(name).is_some_and(|value| Some(&value) != endpoint))
        {
            return Err(ConfigError(format!(
                "S3_ENDPOINT and AWS_ENDPOINT_URL are not read by {}; set AWS_ENDPOINT_URL_S3 \
                 (same value)",
                self.command
            )));
        }
        if endpoint.is_some_and(|endpoint| !endpoint.to_ascii_lowercase().starts_with("https://")) {
            return Err(ConfigError(
                "AWS_ENDPOINT_URL_S3 must be an https:// URL".into(),
            ));
        }
        let given =
            |value: &Option<String>| value.as_deref().is_some_and(|value| !value.is_empty());
        let keys = (
            given(&aws.aws_access_key_id),
            given(&aws.aws_secret_access_key),
        );
        match (self.credentials, keys) {
            (_, (true, true)) | (Credentials::Optional, (false, false)) => Ok(()),
            (Credentials::Required, _) => Err(ConfigError(format!(
                "{} is an s3:// root this job writes: set AWS_ACCESS_KEY_ID and \
                 AWS_SECRET_ACCESS_KEY",
                self.root
            ))),
            (Credentials::Optional, _) => Err(ConfigError(format!(
                "{} is an s3:// root: set both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or \
                 neither to read it with unsigned requests",
                self.root
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const SETTING: &str = "--output or DERIVE_OUTPUT";

    fn root(text: &str) -> Root {
        Root::parse(text, SETTING).unwrap_or_else(|error| panic!("{text}: {error}"))
    }

    fn refusal(text: &str) -> String {
        match Root::parse(text, SETTING) {
            Ok(root) => panic!("{text} was accepted as {root}"),
            Err(error) => error.0,
        }
    }

    #[test]
    fn local_roots_are_absolute_and_normalized_lexically() {
        assert_eq!(
            root("/lake/x/../y/./z/"),
            Root::Local(PathBuf::from("/lake/y/z"))
        );
        assert_eq!(root("/lake/x/../y/./z/").to_string(), "/lake/y/z");
        // Nothing is above the file system's root, and the root is a root.
        assert_eq!(root("/../lake"), Root::Local(PathBuf::from("/lake")));
        assert_eq!(root("/"), Root::Local(PathBuf::from("/")));
        // No file system is asked: the directory need not exist.
        assert_eq!(
            root("/no/such/directory/anywhere"),
            Root::Local(PathBuf::from("/no/such/directory/anywhere"))
        );
    }

    #[test]
    fn a_relative_path_or_another_scheme_is_refused_not_resolved() {
        let forms = "--output or DERIVE_OUTPUT must be s3://<bucket>[/<prefix>] or an absolute \
                     local directory";
        for text in [
            "output",
            "./output",
            "../output",
            "S3://bucket",
            "s3:/bucket",
            "gs://bucket",
            "https://bucket.example",
            " /lake",
        ] {
            assert_eq!(refusal(text), forms, "{text}");
        }
        assert_eq!(refusal(""), "--output or DERIVE_OUTPUT is required");
    }

    #[test]
    fn s3_roots_have_a_bucket_and_a_literal_prefix() {
        assert_eq!(
            root("s3://ethereum-mainnet/"),
            Root::S3 {
                bucket: "ethereum-mainnet".into(),
                prefix: String::new()
            }
        );
        assert_eq!(
            root("s3://bucket/a/b//"),
            Root::S3 {
                bucket: "bucket".into(),
                prefix: "a/b".into()
            }
        );
        assert_eq!(root("s3://bucket/a/b/").to_string(), "s3://bucket/a/b");
        assert_eq!(
            root("s3://ethereum-mainnet").to_string(),
            "s3://ethereum-mainnet"
        );
        assert!(root("s3://bucket").is_s3());
        assert!(!root("/lake").is_s3());
        let bucket = "--output or DERIVE_OUTPUT: an s3:// root needs a bucket: \
                      s3://<bucket>[/<prefix>]";
        for text in ["s3://", "s3:///", "s3:///prefix"] {
            assert_eq!(refusal(text), bucket, "{text}");
        }
        let segment = "--output or DERIVE_OUTPUT: an s3:// prefix cannot have an empty, `.` or \
                       `..` segment";
        for text in [
            "s3://bucket//a",
            "s3://bucket/a//b",
            "s3://bucket/a/../b",
            "s3://bucket/./a",
            "s3://bucket/..",
        ] {
            assert_eq!(refusal(text), segment, "{text}");
        }
    }

    /// `build --output` expands `{chain}`; a job's root is the root as given.
    #[test]
    fn a_template_is_refused_not_taken_literally() {
        let full = "--output or DERIVE_OUTPUT must be the root in full: `{chain}` and other \
                    templates are not expanded";
        for text in [
            "s3://datasets/{chain}",
            "s3://{chain}",
            "/lake/{chain}/core",
            "/lake/{{chain}}",
            "/lake/core}",
        ] {
            assert_eq!(refusal(text), full, "{text}");
        }
    }

    /// A line break or a tab at the end of a Secret made from a file, or
    /// anywhere: whatever form the root has, and wherever in it.
    #[test]
    fn a_control_character_anywhere_in_a_root_is_refused() {
        for (text, control) in [
            ("s3://eth\n", "'\\n'"),
            ("s3://eth\r\n", "'\\r'"),
            ("s3://eth/\n", "'\\n'"),
            ("s3://eth\n/raw", "'\\n'"),
            ("s3://eth/raw\n", "'\\n'"),
            ("s3://eth/a\tb", "'\\t'"),
            ("s3://eth/raw\u{7f}", "'\\u{7f}'"),
            ("s3://eth/raw\u{85}", "'\\u{85}'"),
            ("/lake/core\n", "'\\n'"),
            ("/lake/\u{0}core", "'\\0'"),
        ] {
            assert_eq!(
                refusal(text),
                format!(
                    "--output or DERIVE_OUTPUT is {text:?}, which holds the control character \
                     {control}: a root never does, and a line break at the end of a value is \
                     part of it"
                ),
                "{text:?}"
            );
        }
        // A space is not a control character: a directory or a prefix may
        // hold one.
        assert_eq!(root("/lake/my core"), Root::Local("/lake/my core".into()));
        assert_eq!(
            root("s3://eth/my lake"),
            Root::S3 {
                bucket: "eth".into(),
                prefix: "my lake".into()
            }
        );
    }

    /// object_store builds its URLs with the bucket as it is, and panics on
    /// one it cannot build; a bucket's name holds only what a URL's host
    /// may. AWS's stricter rules are RGW's to apply, or not.
    #[test]
    fn a_bucket_holds_only_what_a_urls_host_may_hold() {
        let names = "a bucket's name is letters, digits and `-._~!$&'()*+,;=`, the characters a \
                     URL's host holds as they are";
        for (text, bucket, other) in [
            ("s3://eth lake", "eth lake", "' '"),
            ("s3://eth lake/raw", "eth lake", "' '"),
            ("s3://eth /raw", "eth ", "' '"),
            ("s3:// eth", " eth", "' '"),
            ("s3://eth\u{a0}", "eth\u{a0}", "'\\u{a0}'"),
            ("s3://eth%2Dcore", "eth%2Dcore", "'%'"),
            ("s3://user@eth", "user@eth", "'@'"),
            ("s3://eth:9000/raw", "eth:9000", "':'"),
            ("s3://eth?x", "eth?x", "'?'"),
            ("s3://eth#x", "eth#x", "'#'"),
            ("s3://[::1]", "[::1]", "'['"),
            ("s3://eth\\core", "eth\\core", "'\\\\'"),
            ("s3://eth\"", "eth\"", "'\"'"),
            ("s3://é", "é", "'é'"),
            ("s3://eth|core", "eth|core", "'|'"),
            ("s3://eth<core>", "eth<core>", "'<'"),
            ("s3://eth^", "eth^", "'^'"),
            ("s3://eth`", "eth`", "'`'"),
        ] {
            assert_eq!(
                refusal(text),
                format!("--output or DERIVE_OUTPUT: the bucket {bucket:?} holds {other}: {names}"),
                "{text}"
            );
        }
        // What RGW's relaxed names and AWS's legacy ones allow, and every
        // other mark a host holds, is a bucket.
        for bucket in [
            "Eth_Mainnet",
            "eth.v1-datasets",
            "-eth-",
            "a",
            "eth~core",
            "eth!$&'()*+,;=",
        ] {
            assert_eq!(
                root(&format!("s3://{bucket}/raw")),
                Root::S3 {
                    bucket: bucket.into(),
                    prefix: "raw".into()
                },
                "{bucket}"
            );
        }
        let long = "b".repeat(300);
        assert!(root(&format!("s3://{long}")).is_s3());
    }

    /// object_store percent-encodes these characters in a data file's key,
    /// and delta-rs takes a table's log from the root's URL, which keeps
    /// them, or decodes a `%`: the files and the log would be under two
    /// prefixes. A `%` also hides a prefix from the comparison of roots.
    #[test]
    fn a_prefix_holds_only_what_an_object_key_and_a_url_both_hold_as_they_are() {
        let marks = "an s3:// prefix is letters, digits, spaces and `!$&'()+,-.:;=@_`, the \
                     characters an object key and the root's URL both hold as they are";
        for (text, prefix, other) in [
            ("s3://eth/raw~x", "raw~x", "'~'"),
            ("s3://eth/raw%41", "raw%41", "'%'"),
            ("s3://eth/raw/%2e%2e/core", "raw/%2e%2e/core", "'%'"),
            ("s3://eth/a[b]", "a[b]", "'['"),
            ("s3://eth/raw*", "raw*", "'*'"),
            ("s3://eth/raw|x", "raw|x", "'|'"),
            ("s3://eth/raw^", "raw^", "'^'"),
            ("s3://eth/raw\"", "raw\"", "'\"'"),
            ("s3://eth/a`b", "a`b", "'`'"),
            ("s3://eth/a<b>", "a<b>", "'<'"),
            ("s3://eth/a\\b", "a\\b", "'\\\\'"),
            ("s3://eth/a?b", "a?b", "'?'"),
            ("s3://eth/a#b", "a#b", "'#'"),
            ("s3://eth/caf\u{e9}", "caf\u{e9}", "'\u{e9}'"),
            ("s3://eth/raw\u{a0}x", "raw\u{a0}x", "'\\u{a0}'"),
            ("s3://eth/raw\u{2028}", "raw\u{2028}", "'\\u{2028}'"),
            ("s3://eth/\u{feff}raw", "\u{feff}raw", "'\\u{feff}'"),
            ("s3://eth/core/v1~2/", "core/v1~2", "'~'"),
        ] {
            assert_eq!(
                refusal(text),
                format!(
                    "--output or DERIVE_OUTPUT: the s3:// prefix {prefix:?} holds {other}: {marks}"
                ),
                "{text}"
            );
        }
        for prefix in [
            "raw",
            "my lake",
            "raw:9000",
            "a'b",
            "a+b",
            "a=b&c",
            "a@b",
            "(eth);v1!$,",
            "eth_v1.core-2",
            "a/b/c",
        ] {
            assert_eq!(
                root(&format!("s3://eth/{prefix}")),
                Root::S3 {
                    bucket: "eth".into(),
                    prefix: prefix.into()
                },
                "{prefix}"
            );
        }
    }

    /// object_store addresses a bucket as `<endpoint>/<bucket>`, and a URL
    /// drops a `.` or `..` segment: `s3://../eth/core` would write to bucket
    /// `eth`, under `core`.
    #[test]
    fn a_bucket_that_is_a_dot_segment_is_refused() {
        for (text, bucket) in [
            ("s3://../eth/core", ".."),
            ("s3://./eth/core", "."),
            ("s3://..", ".."),
            ("s3://./", "."),
        ] {
            assert_eq!(
                refusal(text),
                format!(
                    "--output or DERIVE_OUTPUT: the bucket {bucket:?} is a dot segment, which a \
                     URL drops: the requests would go to another bucket"
                ),
                "{text}"
            );
        }
        for bucket in ["...", ".eth", "eth.", "e.t.h"] {
            assert!(root(&format!("s3://{bucket}/raw")).is_s3(), "{bucket}");
        }
    }

    #[test]
    fn messages_name_the_setting_that_was_passed_in() {
        let error = Root::parse("lake", "--source or DERIVE_SOURCE").unwrap_err();
        assert!(error.0.starts_with("--source or DERIVE_SOURCE must be"));
        let error = Root::parse("", "--source or DERIVE_SOURCE").unwrap_err();
        assert_eq!(error.0, "--source or DERIVE_SOURCE is required");
    }

    #[test]
    fn a_root_is_equal_to_inside_or_above_another_by_whole_segments() {
        use Overlap::{Above, Equal, Inside};
        for (this, that, expected) in [
            // Local directories, after normalization.
            ("/lake/eth", "/lake/eth", Some(Equal)),
            ("/lake/eth/", "/lake/x/../eth/.", Some(Equal)),
            ("/lake/eth/core", "/lake/eth", Some(Inside)),
            ("/lake/eth/a/b/c", "/lake/eth", Some(Inside)),
            ("/lake", "/lake/eth", Some(Above)),
            ("/", "/lake/eth", Some(Above)),
            ("/lake/eth/core/..", "/lake/eth", Some(Equal)),
            // A shared spelling is not a shared directory.
            ("/lake/eth-core", "/lake/eth", None),
            ("/lake/eth", "/lake/eth-core", None),
            ("/lake/eth", "/lake/bsc", None),
            ("/lake/eth/core", "/lake/bsc/core", None),
            // Buckets and prefixes.
            ("s3://eth", "s3://eth", Some(Equal)),
            ("s3://eth/", "s3://eth", Some(Equal)),
            ("s3://lake/eth/", "s3://lake/eth", Some(Equal)),
            ("s3://lake/eth/core", "s3://lake/eth", Some(Inside)),
            ("s3://lake/eth", "s3://lake", Some(Inside)),
            ("s3://lake", "s3://lake/eth", Some(Above)),
            ("s3://lake/eth", "s3://lake/eth/core/v1", Some(Above)),
            ("s3://lake/eth-core", "s3://lake/eth", None),
            ("s3://lake/eth", "s3://lake/eth-core", None),
            ("s3://lake/eth", "s3://lake/bsc", None),
            ("s3://eth", "s3://eth-core", None),
            ("s3://eth-core/eth", "s3://eth", None),
            // A bucket is never a directory.
            ("s3://lake/eth", "/lake/eth", None),
            ("/lake/eth", "s3://lake/eth", None),
            ("/", "s3://lake", None),
        ] {
            assert_eq!(
                root(this).overlap(&root(that)),
                expected,
                "{this} relative to {that}"
            );
        }
    }

    #[test]
    fn overlap_is_symmetric() {
        use Overlap::{Above, Equal, Inside};
        let roots = [
            "/",
            "/lake",
            "/lake/eth",
            "/lake/eth-core",
            "/lake/eth/core",
            "s3://lake",
            "s3://lake/eth",
            "s3://lake/eth/core",
            "s3://lake/eth-core",
            "s3://other",
        ];
        for this in roots {
            for that in roots {
                let mirrored = match root(that).overlap(&root(this)) {
                    Some(Inside) => Some(Above),
                    Some(Above) => Some(Inside),
                    same => same,
                };
                assert_eq!(root(this).overlap(&root(that)), mirrored, "{this} {that}");
                assert_eq!(
                    root(this).overlap(&root(that)) == Some(Equal),
                    this == that,
                    "{this} {that}"
                );
            }
        }
    }

    fn aws(key: Option<&str>, secret: Option<&str>, endpoint: Option<&str>) -> AwsConfig {
        AwsConfig {
            aws_access_key_id: key.map(str::to_owned),
            aws_secret_access_key: secret.map(str::to_owned),
            aws_session_token: None,
            aws_region: None,
            aws_endpoint_url: endpoint.map(str::to_owned),
        }
    }

    fn check(guards: &S3Guards<'_>, aws: &AwsConfig, env: &[(&str, &str)]) -> Result<(), String> {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        let lookup = move |name: &str| env.get(name).cloned();
        guards.check(aws, &lookup).map_err(|error| error.0)
    }

    const WRITTEN: S3Guards<'static> = S3Guards {
        command: "fireparq derive",
        root: "--output or DERIVE_OUTPUT",
        credentials: Credentials::Required,
    };

    const READ: S3Guards<'static> = S3Guards {
        command: "fireparq derive",
        root: "--source or DERIVE_SOURCE",
        credentials: Credentials::Optional,
    };

    const ENDPOINT: &str = "https://datasets-rgw.example";

    #[test]
    fn s3_roots_refuse_unsafe_settings() {
        let keys = aws(Some("id"), Some("secret"), Some(ENDPOINT));
        assert_eq!(check(&WRITTEN, &keys, &[]), Ok(()));
        assert_eq!(
            check(&WRITTEN, &aws(Some("id"), Some("secret"), None), &[]),
            Ok(())
        );
        for value in ["1", "true", "TRUE", "on", "Yes", "y", " true "] {
            for guards in [&WRITTEN, &READ] {
                assert_eq!(
                    check(guards, &keys, &[("AWS_S3_ALLOW_UNSAFE_RENAME", value)]),
                    Err(
                        "AWS_S3_ALLOW_UNSAFE_RENAME is refused: commits must be conditional puts"
                            .into()
                    )
                );
            }
        }
        for value in ["false", "0", "no", "off", ""] {
            assert_eq!(
                check(&WRITTEN, &keys, &[("AWS_S3_ALLOW_UNSAFE_RENAME", value)]),
                Ok(())
            );
        }
        for endpoint in ["http://datasets-rgw.example", "datasets-rgw.example"] {
            for guards in [&WRITTEN, &READ] {
                assert_eq!(
                    check(
                        guards,
                        &aws(Some("id"), Some("secret"), Some(endpoint)),
                        &[]
                    ),
                    Err("AWS_ENDPOINT_URL_S3 must be an https:// URL".into())
                );
            }
        }
        assert_eq!(
            check(
                &WRITTEN,
                &aws(
                    Some("id"),
                    Some("secret"),
                    Some("HTTPS://datasets-rgw.example")
                ),
                &[]
            ),
            Ok(())
        );
    }

    #[test]
    fn a_stale_endpoint_variable_is_refused_only_when_it_differs() {
        let keys = aws(Some("id"), Some("secret"), Some(ENDPOINT));
        let stale = "S3_ENDPOINT and AWS_ENDPOINT_URL are not read by fireparq derive; set \
                     AWS_ENDPOINT_URL_S3 (same value)";
        assert_eq!(check(&WRITTEN, &keys, &[("S3_ENDPOINT", ENDPOINT)]), Ok(()));
        assert_eq!(
            check(&WRITTEN, &keys, &[("AWS_ENDPOINT_URL", ENDPOINT)]),
            Ok(())
        );
        assert_eq!(check(&WRITTEN, &keys, &[("S3_ENDPOINT", "")]), Ok(()));
        assert_eq!(
            check(
                &WRITTEN,
                &keys,
                &[("S3_ENDPOINT", "https://s3.amazonaws.com")]
            ),
            Err(stale.into())
        );
        assert_eq!(
            check(
                &READ,
                &keys,
                &[("AWS_ENDPOINT_URL", "https://other.example")]
            ),
            Err(stale.into())
        );
        // Without AWS_ENDPOINT_URL_S3 the requests would go to AWS: any value
        // of the variables this job does not read is stale. An empty endpoint
        // is no endpoint.
        for endpoint in [None, Some("")] {
            assert_eq!(
                check(
                    &WRITTEN,
                    &aws(Some("id"), Some("secret"), endpoint),
                    &[("S3_ENDPOINT", ENDPOINT)]
                ),
                Err(stale.into())
            );
        }
        let other = S3Guards {
            command: "fireparq hypercore-reference",
            ..WRITTEN
        };
        assert_eq!(
            check(
                &other,
                &keys,
                &[("S3_ENDPOINT", "https://s3.amazonaws.com")]
            ),
            Err(
                "S3_ENDPOINT and AWS_ENDPOINT_URL are not read by fireparq hypercore-reference; \
                 set AWS_ENDPOINT_URL_S3 (same value)"
                    .into()
            )
        );
    }

    #[test]
    fn a_written_root_needs_both_keys() {
        let needed = "--output or DERIVE_OUTPUT is an s3:// root this job writes: set \
                      AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY";
        for (key, secret) in [
            (None, None),
            (Some("id"), None),
            (None, Some("secret")),
            // Empty keys are missing keys.
            (Some(""), Some("")),
            (Some("id"), Some("")),
            (Some(""), Some("secret")),
        ] {
            assert_eq!(
                check(&WRITTEN, &aws(key, secret, Some(ENDPOINT)), &[]),
                Err(needed.into()),
                "{key:?} {secret:?}"
            );
        }
        assert_eq!(
            check(&WRITTEN, &aws(Some("id"), Some("secret"), None), &[]),
            Ok(())
        );
    }

    #[test]
    fn a_read_root_takes_both_keys_or_none() {
        let half = "--source or DERIVE_SOURCE is an s3:// root: set both AWS_ACCESS_KEY_ID and \
                    AWS_SECRET_ACCESS_KEY, or neither to read it with unsigned requests";
        for (key, secret) in [
            (None, None),
            (Some(""), Some("")),
            (Some("id"), Some("secret")),
        ] {
            assert_eq!(
                check(&READ, &aws(key, secret, Some(ENDPOINT)), &[]),
                Ok(()),
                "{key:?} {secret:?}"
            );
        }
        for (key, secret) in [
            (Some("id"), None),
            (None, Some("secret")),
            (Some("id"), Some("")),
            (Some(""), Some("secret")),
        ] {
            assert_eq!(
                check(&READ, &aws(key, secret, Some(ENDPOINT)), &[]),
                Err(half.into()),
                "{key:?} {secret:?}"
            );
        }
    }

    /// The order of the reference job's guards: a run with several mistakes
    /// reports the most dangerous one.
    #[test]
    fn the_guards_are_checked_in_a_fixed_order() {
        let everything_wrong = aws(None, None, Some("http://plain.example"));
        let first = check(
            &WRITTEN,
            &everything_wrong,
            &[
                ("AWS_S3_ALLOW_UNSAFE_RENAME", "true"),
                ("S3_ENDPOINT", "https://stale.example"),
            ],
        )
        .unwrap_err();
        assert!(first.starts_with("AWS_S3_ALLOW_UNSAFE_RENAME"), "{first}");
        let second = check(
            &WRITTEN,
            &everything_wrong,
            &[("S3_ENDPOINT", "https://stale.example")],
        )
        .unwrap_err();
        assert!(second.starts_with("S3_ENDPOINT and"), "{second}");
        let third = check(&WRITTEN, &everything_wrong, &[]).unwrap_err();
        assert!(third.starts_with("AWS_ENDPOINT_URL_S3 must"), "{third}");
        let fourth = check(&WRITTEN, &aws(None, None, Some(ENDPOINT)), &[]).unwrap_err();
        assert!(
            fourth.starts_with("--output or DERIVE_OUTPUT is"),
            "{fourth}"
        );
    }
}
