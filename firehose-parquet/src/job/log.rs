//! A job's output: one JSON object per line, each with an `event`.
//!
//! Keys are sorted here, whatever map serde_json was built with: a dependency
//! that enabled `preserve_order` once changed the key order of every line and
//! record the binary wrote (#698), so no line relies on the map. Each line is
//! flushed, and a closed stdout never stops the job. Every secret the job was
//! given is replaced by `***` in every string value but the `event` name:
//! messages are built from the job's own words, table names and versions and
//! should never carry a credential, and this is the backstop for the error
//! texts of other crates. A value shorter than [`MIN_SECRET_CHARS`] is not
//! replaced: it would rewrite the job's own words (a one-letter secret turned
//! `done` into `d***ne`), and a secret that short hides nothing.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Map, Value};

/// The shortest secret replaced: no generated credential or API key is
/// shorter (AWS and RGW key ids have 20 characters, MinIO's secret keys at
/// least 8).
pub const MIN_SECRET_CHARS: usize = 8;

/// Writes the JSON lines; clones share the output.
#[derive(Clone)]
pub struct Logger {
    inner: Arc<Inner>,
}

struct Inner {
    out: Mutex<Box<dyn Write + Send>>,
    /// At least [`MIN_SECRET_CHARS`] long, longest first: a secret inside
    /// another never leaves part of the longer one.
    secrets: Vec<String>,
}

impl Logger {
    /// A logger writing to `out` that replaces each of `secrets` by `***`;
    /// those shorter than [`MIN_SECRET_CHARS`] are ignored.
    pub fn new(out: Box<dyn Write + Send>, secrets: Vec<String>) -> Logger {
        let mut secrets: Vec<String> = secrets
            .into_iter()
            .filter(|secret| secret.chars().count() >= MIN_SECRET_CHARS)
            .collect();
        secrets.sort_by_key(|secret| Reverse(secret.len()));
        secrets.dedup();
        Logger {
            inner: Arc::new(Inner {
                out: Mutex::new(out),
                secrets,
            }),
        }
    }

    /// Writes one line: `fields` (a JSON object), redacted, and `event`, one
    /// of the job's own names, as it is.
    pub fn emit(&self, event: &str, fields: Value) {
        let mut fields = match self.redact_value(fields) {
            Value::Object(fields) => fields,
            _ => Map::new(),
        };
        fields.insert("event".into(), Value::String(event.into()));
        let line = sorted(Value::Object(fields));
        let mut out = self
            .inner
            .out
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A closed stdout must not stop the job.
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }

    /// `text` with every secret replaced by `***`.
    pub fn redact(&self, text: &str) -> String {
        let mut text = text.to_owned();
        for secret in &self.inner.secrets {
            if text.contains(secret.as_str()) {
                text = text.replace(secret.as_str(), "***");
            }
        }
        text
    }

    fn redact_value(&self, value: Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.redact(&text)),
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|item| self.redact_value(item))
                    .collect(),
            ),
            Value::Object(entries) => Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, self.redact_value(value)))
                    .collect(),
            ),
            other => other,
        }
    }
}

/// `value` with every object's keys in sorted order, at any depth, whatever
/// map serde_json was built with.
pub fn sorted(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let entries: BTreeMap<String, Value> = map
                .into_iter()
                .map(|(key, value)| (key, sorted(value)))
                .collect();
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(values) => Value::Array(values.into_iter().map(sorted).collect()),
        other => other,
    }
}

/// A [`Logger`] into memory, for tests: what a job printed, as text and as
/// parsed lines.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone)]
pub struct MemoryLog {
    buffer: Arc<Mutex<Vec<u8>>>,
    logger: Logger,
}

#[cfg(any(test, feature = "test-support"))]
struct Shared(Arc<Mutex<Vec<u8>>>);

#[cfg(any(test, feature = "test-support"))]
impl Write for Shared {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl MemoryLog {
    pub fn new() -> Self {
        Self::with_secrets(Vec::new())
    }

    /// A log that redacts `secrets`, as a job's does.
    pub fn with_secrets(secrets: Vec<String>) -> Self {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let logger = Logger::new(Box::new(Shared(Arc::clone(&buffer))), secrets);
        Self { buffer, logger }
    }

    pub fn logger(&self) -> Logger {
        self.logger.clone()
    }

    /// A writer into this log's buffer: the `out` of a job run in process.
    /// What the job writes through it is redacted by the job's own logger,
    /// not by this one's.
    pub fn writer(&self) -> Box<dyn Write + Send> {
        Box::new(Shared(Arc::clone(&self.buffer)))
    }

    /// Everything written.
    pub fn text(&self) -> String {
        let bytes = self
            .buffer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        String::from_utf8(bytes).expect("JSON lines are UTF-8")
    }

    /// Every line, parsed.
    pub fn events(&self) -> Vec<Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON line"))
            .collect()
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Default for MemoryLog {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn lines_are_sorted_objects_with_an_event() {
        let log = MemoryLog::new();
        log.logger()
            .emit("date", json!({"table": "erc20_transfers", "attempts": 1}));
        log.logger().emit(
            "done",
            json!({"summary": {"b": 1, "a": [{"d": 2, "c": 3}]}}),
        );
        assert_eq!(
            log.text(),
            "{\"attempts\":1,\"event\":\"date\",\"table\":\"erc20_transfers\"}\n\
             {\"event\":\"done\",\"summary\":{\"a\":[{\"c\":3,\"d\":2}],\"b\":1}}\n"
        );
        assert_eq!(log.events()[1]["event"], "done");
    }

    /// The order must not come from serde_json's map: with `preserve_order`
    /// (which this build must never enable, #698) an object keeps insertion
    /// order, and `sorted` is what still sorts it.
    #[test]
    fn keys_are_sorted_whatever_order_they_were_inserted_in() {
        let mut inner = Map::new();
        inner.insert("z".into(), json!(1));
        inner.insert("a".into(), json!(2));
        let mut outer = Map::new();
        outer.insert("y".into(), Value::Object(inner));
        outer.insert("b".into(), json!([{"q": 1, "p": 2}]));
        let line = sorted(Value::Object(outer)).to_string();
        assert_eq!(line, r#"{"b":[{"p":2,"q":1}],"y":{"a":2,"z":1}}"#);
        // Scalars and arrays of scalars pass through.
        assert_eq!(sorted(json!([3, "x", null])), json!([3, "x", null]));
    }

    #[test]
    fn a_line_that_is_not_an_object_is_only_its_event() {
        let log = MemoryLog::new();
        log.logger().emit("start", json!("not an object"));
        assert_eq!(log.text(), "{\"event\":\"start\"}\n");
    }

    #[test]
    fn credentials_are_redacted() {
        let log = MemoryLog::with_secrets(vec![
            "".into(),
            "sekrit-key-with-a-tail".into(),
            "sekrit-key".into(),
            "sekrit-key".into(),
        ]);
        log.logger().emit(
            "date_error",
            json!({
                "message": "PUT failed for sekrit-key-with-a-tail and sekrit-key",
                "failed": ["x sekrit-key", {"deep": "sekrit-key"}],
                "n": 1,
            }),
        );
        let text = log.text();
        for leaked in ["sekrit", "with-a-tail"] {
            assert!(!text.contains(leaked), "{text}");
        }
        let event = &log.events()[0];
        // The longer secret is replaced first: nothing of it is left behind.
        assert_eq!(event["message"], "PUT failed for *** and ***");
        assert_eq!(event["failed"][0], "x ***");
        assert_eq!(event["failed"][1]["deep"], "***");
        assert_eq!(event["n"], 1);
        // An empty secret replaces nothing.
        assert_eq!(log.logger().redact("abc"), "abc");
    }

    #[test]
    fn short_secrets_and_event_names_are_kept() {
        // A one-letter secret, and a key id that is a word of the job's own:
        // neither may rewrite an event or a table name.
        let log = MemoryLog::with_secrets(vec!["o".into(), "conflict".into()]);
        log.logger().emit(
            "conflict",
            json!({"table": "erc20_transfers", "message": "conflict at version 4"}),
        );
        log.logger().emit("done", json!({"mode": "core"}));
        assert_eq!(
            log.events(),
            [
                json!({"event": "conflict", "table": "erc20_transfers", "message": "*** at version 4"}),
                json!({"event": "done", "mode": "core"}),
            ]
        );
        assert_eq!(log.logger().redact("core"), "core");
    }

    #[test]
    fn a_closed_output_never_stops_the_job() {
        struct Closed;
        impl Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
        }
        Logger::new(Box::new(Closed), vec![]).emit("start", json!({}));
    }

    #[test]
    fn a_jobs_own_writer_lands_in_the_memory_log() {
        let log = MemoryLog::new();
        let job = Logger::new(log.writer(), vec!["a-long-secret".into()]);
        job.emit("start", json!({"key": "a-long-secret"}));
        assert_eq!(log.events(), [json!({"event": "start", "key": "***"})]);
    }
}
