//! The real binary, `fireparq` of this build, run with a cleared
//! environment: `fireparq derive core` to its end ([`derive_core`]) or as a
//! child a test kills or waits for ([`spawn_derive_core`]), another job of
//! `derive` to its end ([`derive_job`]), and `fireparq maintenance` on a
//! root ([`maintenance`]).
//!
//! The debug variables are environment pairs like any other:
//! `("FIREPARQ_DEBUG_FAULT", "crash-after-commit-seal:erc20_transfers")`,
//! `("FIREPARQ_DEBUG_DERIVE_DECODER", "erc20_transfers:2:skip-zero-amount")`
//! (`derive/src/fault.rs`; a debug build reads them, a release build does
//! not: guard such a test with `#[cfg(debug_assertions)]`).

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fireparq_derive::tables::TableSpec;
use serde_json::Value;

use super::super::{maintenance_bin, maintenance_job, JobRun};
use super::roots::Root;

/// How long a child may run before the test gives up on it.
pub const TIMEOUT: Duration = Duration::from_secs(180);

/// A table named by its name or by its `TableSpec`: `"erc20_transfers"`,
/// `&erc20_transfers::SPEC`.
pub trait TableName {
    fn table_name(&self) -> &str;
}

impl TableName for &str {
    fn table_name(&self) -> &str {
        self
    }
}

impl TableName for &String {
    fn table_name(&self) -> &str {
        self
    }
}

impl TableName for &TableSpec {
    fn table_name(&self) -> &str {
        self.name
    }
}

/// `fireparq <args>` in `cwd` with a cleared environment and exactly `env`.
/// The working directory should be the scenario's own (a temp dir): the
/// binary reads `./.env`.
pub fn fireparq<K: AsRef<OsStr>, V: AsRef<OsStr>>(
    cwd: &Path,
    args: &[&str],
    env: &[(K, V)],
) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_fireparq"));
    command.args(args).current_dir(cwd).env_clear();
    for (key, value) in env {
        command.env(key, value);
    }
    command
}

/// Runs `command` to its end without blocking the runtime, and gives up
/// after [`TIMEOUT`].
pub async fn output_of(command: Command, what: &str) -> Output {
    let mut command = tokio::process::Command::from(command);
    command.kill_on_drop(true);
    tokio::time::timeout(TIMEOUT, command.output())
        .await
        .unwrap_or_else(|_| panic!("{what} timed out"))
        .unwrap_or_else(|error| panic!("{what}: {error}"))
}

/// The JSON lines of a job's standard output; anything else on it fails the
/// test.
pub fn json_lines(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .collect()
}

/// One finished run of `fireparq derive core`.
pub struct Run {
    /// The exit status; none when a signal ended the process (an abort at a
    /// debug fault, a kill).
    pub status: Option<i32>,
    /// Standard output, parsed: it is JSON lines and nothing else.
    pub lines: Vec<Value>,
    pub stdout: String,
    pub stderr: String,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "exit {:?}: {} {}", self.status, self.stdout, self.stderr)
    }
}

impl Run {
    /// A run from what its process left: the status (none for a signal),
    /// stdout and stderr.
    pub fn new(status: Option<i32>, stdout: String, stderr: String) -> Self {
        Self {
            status,
            lines: json_lines(&stdout),
            stdout,
            stderr,
        }
    }

    /// The lines of `event` (`start`, `date`, `table`, `done`, `conflict`,
    /// `refused`, `inconsistency`, ...), in order.
    pub fn of(&self, event: &str) -> Vec<&Value> {
        self.lines
            .iter()
            .filter(|line| line["event"] == event)
            .collect()
    }

    /// The `start` line; panics when there is none.
    pub fn start(&self) -> &Value {
        self.of("start")
            .first()
            .copied()
            .unwrap_or_else(|| panic!("no start line: {self:?}"))
    }

    /// The `date` lines of `table`, one per commit, in order.
    pub fn dates(&self, table: impl TableName) -> Vec<&Value> {
        self.of("date")
            .into_iter()
            .filter(|line| line["table"] == table.table_name())
            .collect()
    }

    /// The `date` lines of `table` as `(kind, date)`.
    pub fn steps(&self, table: impl TableName) -> Vec<(String, String)> {
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        self.dates(table)
            .into_iter()
            .map(|line| (text(&line["kind"]), text(&line["date"])))
            .collect()
    }

    /// The one `date` line of `table` with `kind` and `date`; panics when
    /// there is none or more than one.
    pub fn date_line(&self, table: impl TableName, kind: &str, date: &str) -> &Value {
        let found: Vec<&Value> = self
            .dates(table)
            .into_iter()
            .filter(|line| line["kind"] == kind && line["date"] == date)
            .collect();
        assert_eq!(found.len(), 1, "one `{kind}` line of {date}: {self:?}");
        found[0]
    }

    /// The `table` line of `table`; panics when there is none.
    pub fn table(&self, table: impl TableName) -> &Value {
        let name = table.table_name();
        self.of("table")
            .into_iter()
            .find(|line| line["table"] == name)
            .unwrap_or_else(|| panic!("no table line of {name}: {self:?}"))
    }

    /// The `done` line; panics when there is none.
    pub fn done(&self) -> &Value {
        self.of("done")
            .pop()
            .unwrap_or_else(|| panic!("no done line: {self:?}"))
    }

    /// Asserts that the run ended by itself with exit status 0 and a `done`
    /// line as its last.
    #[track_caller]
    pub fn assert_ok(&self) {
        assert_eq!(self.status, Some(0), "{self:?}");
        assert_eq!(self.lines.last().unwrap()["event"], "done", "{self:?}");
    }

    /// Asserts that the process died at the debug fault `fault`
    /// (`<point>:<table>`): not exit 0, the abort message on stderr, no
    /// `done` line.
    #[track_caller]
    pub fn assert_died_at(&self, fault: &str) {
        assert!(
            self.status.is_none_or(|status| status != 0),
            "{fault}: {self:?}"
        );
        let aborted = format!("FIREPARQ_DEBUG_FAULT: aborting at {fault}");
        assert!(self.stderr.contains(&aborted), "{fault}: {self:?}");
        assert!(self.of("done").is_empty(), "{fault}: {self:?}");
    }
}

/// The arguments of `fireparq derive core` from `source` into `output`, then
/// `args`.
fn derive_args<'a>(source: &'a str, output: &'a str, args: &[&'a str]) -> Vec<&'a str> {
    job_args("core", source, output, args)
}

/// The arguments of `fireparq derive <job>` from `source` into `output`,
/// then `args`.
fn job_args<'a>(job: &'a str, source: &'a str, output: &'a str, args: &[&'a str]) -> Vec<&'a str> {
    let mut all = vec!["derive", job, "--source", source, "--output", output];
    all.extend(args);
    all
}

/// The environment both roots need (the output's if it is a bucket, else
/// the source's: one endpoint and one pair of keys serves both), then
/// `env`.
fn derive_env(source: &Root, output: &Root, env: &[(&str, &str)]) -> Vec<(String, String)> {
    let reach = if output.is_local() { source } else { output };
    let mut all: Vec<(String, String)> = reach
        .env()
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect();
    all.extend(
        env.iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
    );
    all
}

/// `fireparq derive core --source <source> --output <output> <args>` to its
/// end, in `cwd`, with a cleared environment, what the roots need to be
/// reached (keys, region, endpoint and CA of a bucket) and exactly `env`
/// (settings as `DERIVE_*` and the debug variables go there). It does not
/// block the runtime, so a loopback S3 server on the test's runtime keeps
/// answering.
pub async fn derive_core(
    cwd: &Path,
    source: &Root,
    output: &Root,
    args: &[&str],
    env: &[(&str, &str)],
) -> Run {
    let (from, to) = (source.url(), output.url());
    let command = fireparq(
        cwd,
        &derive_args(&from, &to, args),
        &derive_env(source, output, env),
    );
    let output = output_of(command, "fireparq derive core").await;
    Run::new(
        output.status.code(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// `fireparq derive <job> --source <source> --output <output> <args>` to its
/// end, as [`derive_core`] runs the `core` job: `protocols`, or a job there
/// is not.
pub async fn derive_job(
    job: &str,
    cwd: &Path,
    source: &Root,
    output: &Root,
    args: &[&str],
    env: &[(&str, &str)],
) -> Run {
    let (from, to) = (source.url(), output.url());
    let command = fireparq(
        cwd,
        &job_args(job, &from, &to, args),
        &derive_env(source, output, env),
    );
    let output = output_of(command, "fireparq derive").await;
    Run::new(
        output.status.code(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// `fireparq derive core <args>` to its end, in `cwd`, with exactly `env`
/// and nothing added: for a run without roots, with a malformed one, or
/// `--help` (whose stdout is no JSON: read [`Run::stdout`]; `lines` is then
/// empty).
pub async fn derive_core_raw(cwd: &Path, args: &[&str], env: &[(&str, &str)]) -> Run {
    let mut all = vec!["derive", "core"];
    all.extend(args);
    let output = output_of(fireparq(cwd, &all, env), "fireparq derive core").await;
    let stdout = String::from_utf8(output.stdout).unwrap();
    let help = all.iter().any(|arg| *arg == "--help" || *arg == "-h");
    Run {
        status: output.status.code(),
        lines: if help {
            Vec::new()
        } else {
            json_lines(&stdout)
        },
        stdout,
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// A running `fireparq derive core`: a child process a test can watch, kill
/// (`kill -9`) or wait for. Its output goes to two files in its working
/// directory, so a full pipe never blocks it and the lines it printed before
/// it was killed are kept. Dropping it kills the child.
pub struct Running {
    child: std::process::Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

/// Starts `fireparq derive core --source <source> --output <output> <args>`
/// in `cwd` as a child, with the environment [`derive_core`] gives it, and
/// returns at once.
pub fn spawn_derive_core(
    cwd: &Path,
    source: &Root,
    output: &Root,
    args: &[&str],
    env: &[(&str, &str)],
) -> Running {
    static SPAWNED: AtomicUsize = AtomicUsize::new(0);
    let nth = SPAWNED.fetch_add(1, Ordering::SeqCst);
    let stdout = cwd.join(format!("derive-{}-{nth}.stdout", std::process::id()));
    let stderr = stdout.with_extension("stderr");
    let (from, to) = (source.url(), output.url());
    let mut command = fireparq(
        cwd,
        &derive_args(&from, &to, args),
        &derive_env(source, output, env),
    );
    command
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap());
    Running {
        child: command.spawn().unwrap(),
        stdout,
        stderr,
    }
}

impl Running {
    /// The child's process id.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// The complete lines the child has printed so far, parsed.
    pub fn lines(&self) -> Vec<Value> {
        let printed = std::fs::read_to_string(&self.stdout).unwrap_or_default();
        // The last line may still be being written.
        let complete = printed.rfind('\n').map_or("", |end| &printed[..end]);
        json_lines(complete)
    }

    /// Waits until the child has printed a line `found` says yes to, and
    /// returns it; none when the child ended, or `timeout` passed, without
    /// one. It does not block the runtime.
    pub async fn wait_for(
        &mut self,
        timeout: Duration,
        found: impl Fn(&Value) -> bool,
    ) -> Option<Value> {
        let started = Instant::now();
        loop {
            let ended = self.child.try_wait().unwrap().is_some();
            if let Some(line) = self.lines().into_iter().find(|line| found(line)) {
                return Some(line);
            }
            if ended || started.elapsed() > timeout {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Whether the child is still running.
    pub fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    /// Kills the child at once (`SIGKILL`: no handler runs, nothing is
    /// flushed or released) and returns what it had printed; its `status` is
    /// none. A child that had already ended is returned as it ended.
    pub async fn kill(mut self) -> Run {
        let _ = self.child.kill();
        self.wait_inner().await
    }

    /// Waits for the child to end by itself ([`TIMEOUT`] at most, then it is
    /// killed and the test fails) and returns its run.
    pub async fn wait(mut self) -> Run {
        self.wait_inner().await
    }

    async fn wait_inner(&mut self) -> Run {
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > TIMEOUT {
                let _ = self.child.kill();
                panic!("fireparq derive core timed out");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        Run::new(
            status.code(),
            std::fs::read_to_string(&self.stdout).unwrap(),
            std::fs::read_to_string(&self.stderr).unwrap(),
        )
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // A child a failed test left behind must not outlive it.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// `fireparq maintenance` on `root` for `tables`, with `settings` beside the
/// root, the tables and what a bucket needs (`common::maintenance_job` of
/// the binary under test: cleared environment, parsed lines). For a derived
/// root the documented settings are `[("OPTIMIZE", "0")]`.
pub async fn maintenance(root: &Root, tables: &[&str], settings: &[(&str, &str)]) -> JobRun {
    let mut env = root.maintenance_env(tables);
    env.extend(
        settings
            .iter()
            .map(|(key, value)| (*key, (*value).to_owned())),
    );
    maintenance_job(&maintenance_bin(), &env).await
}
