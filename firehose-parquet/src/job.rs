//! What fireparq's scheduled jobs share, apart from the Delta and S3 code.
//!
//! A job is a subcommand a CronJob runs to completion: `fireparq derive`
//! today (`fireparq hypercore-reference` keeps its own copies of these pieces
//! for now). They all keep one contract, so that one alert rule and one
//! `kubectl logs | tail -1` habit serve them all:
//!
//! - the output is one JSON object per line on stdout, with sorted keys and
//!   no credential in it ([`log`]);
//! - the exit status is 0 (done), 1 (something failed) or 2 (a configuration
//!   error, reported as one `config_error` line before the first request);
//! - a root is `s3://<bucket>[/<prefix>]` or an absolute local directory,
//!   compared lexically, and an `s3://` root refuses the settings that would
//!   make its commits unsafe ([`root`]);
//! - time is read through a seam, so tests decide what the clock says
//!   ([`clock`]).
//!
//! The clap arguments of a job stay in `crate::cli`, beside `Commands`; the
//! job itself is its own crate, which depends on this one.

pub mod clock;
pub mod log;
pub mod root;

/// Reads a setting from the environment: the process's in the binary, a
/// closure over a map in tests. `None` is an unset variable.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// A setting that makes a job unsafe or impossible: exit status 2, before any
/// request. The message names settings, never their values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}
