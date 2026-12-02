//! Rows as values a test can pin, filter and compare: what a derived table
//! holds ([`super::read`]) and what the oracle expects ([`super::oracle`])
//! meet in one shape, [`Rows`], and [`assert_rows`] says where two of them
//! first differ.
//!
//! A cell is a `serde_json::Value`: a `long` is a number, a `timestamp` is
//! its microseconds since the epoch as a number, a `string` is a string, a
//! `date` is `"YYYY-MM-DD"`, a NULL is `null`.

use serde_json::{Map, Value};

/// The rows of one table: its column names in order and, per row, a cell per
/// column.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl Rows {
    /// No row yet, of `columns`.
    pub fn new(columns: &[&str]) -> Self {
        Self {
            columns: columns.iter().map(|column| (*column).to_owned()).collect(),
            rows: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Adds a row, a cell per column.
    pub fn push(&mut self, row: Vec<Value>) {
        assert_eq!(row.len(), self.columns.len(), "a cell per column: {row:?}");
        self.rows.push(row);
    }

    /// Adds the rows of `other`, which has the same columns, after these.
    pub fn extend(&mut self, other: &Rows) {
        assert_eq!(self.columns, other.columns, "the same columns");
        self.rows.extend(other.rows.iter().cloned());
    }

    /// The position of `column`; panics when there is none.
    pub fn index(&self, column: &str) -> usize {
        self.columns
            .iter()
            .position(|name| name == column)
            .unwrap_or_else(|| panic!("no column `{column}` in {:?}", self.columns))
    }

    /// The cell of `column` in row `row`.
    pub fn value(&self, row: usize, column: &str) -> &Value {
        &self.rows[row][self.index(column)]
    }

    /// Every cell of `column`, in row order.
    pub fn column(&self, column: &str) -> Vec<Value> {
        let at = self.index(column);
        self.rows.iter().map(|row| row[at].clone()).collect()
    }

    /// Row `row` as a JSON object, `{column: cell}`: what a test compares
    /// with a `json!({..})` literal.
    pub fn object(&self, row: usize) -> Value {
        let cells = self
            .columns
            .iter()
            .cloned()
            .zip(self.rows[row].iter().cloned());
        Value::Object(cells.collect::<Map<String, Value>>())
    }

    /// Every row as a JSON object.
    pub fn objects(&self) -> Vec<Value> {
        (0..self.len()).map(|row| self.object(row)).collect()
    }

    /// The rows `keep` says yes to (it is given the row as a JSON object),
    /// in the same order.
    pub fn filter(&self, keep: impl Fn(&Value) -> bool) -> Rows {
        let rows = (0..self.len())
            .filter(|row| keep(&self.object(*row)))
            .map(|row| self.rows[row].clone())
            .collect();
        Rows {
            columns: self.columns.clone(),
            rows,
        }
    }

    /// The rows of the blocks `first` to `last`, both included.
    pub fn in_blocks(&self, first: u64, last: u64) -> Rows {
        let at = self.index("block_num");
        let rows = self.rows.iter().filter(|row| {
            let block = row[at].as_u64().expect("block_num is a number");
            first <= block && block <= last
        });
        Rows {
            columns: self.columns.clone(),
            rows: rows.cloned().collect(),
        }
    }

    /// The rows whose `date` is `date` (`YYYY-MM-DD`).
    pub fn of_date(&self, date: &str) -> Rows {
        let at = self.index("date");
        let rows = self.rows.iter().filter(|row| row[at] == date);
        Rows {
            columns: self.columns.clone(),
            rows: rows.cloned().collect(),
        }
    }

    /// The rows, as JSON objects, whose cells equal every `(column, value)`
    /// of `key`.
    pub fn find(&self, key: &[(&str, Value)]) -> Vec<Value> {
        let key: Vec<(usize, &Value)> = key
            .iter()
            .map(|(column, value)| (self.index(column), value))
            .collect();
        (0..self.len())
            .filter(|row| {
                key.iter()
                    .all(|(at, value)| &self.rows[*row][*at] == *value)
            })
            .map(|row| self.object(row))
            .collect()
    }

    /// The one row whose cells equal `key`; panics when there is none or
    /// more than one.
    pub fn one(&self, key: &[(&str, Value)]) -> Value {
        let mut found = self.find(key);
        assert_eq!(found.len(), 1, "one row with {key:?}, found {found:?}");
        found.remove(0)
    }

    /// Per row, its cells of `columns`: a table's key, to check that it is
    /// unique and in order.
    pub fn keys(&self, columns: &[&str]) -> Vec<Vec<Value>> {
        let at: Vec<usize> = columns.iter().map(|column| self.index(column)).collect();
        self.rows
            .iter()
            .map(|row| at.iter().map(|at| row[*at].clone()).collect())
            .collect()
    }
}

/// How `derived` first differs from `expected`, or `Ok` when they have the
/// same columns in the same order and the same rows in the same order.
///
/// The message names the first differing row and column and prints both
/// rows; for a row too many or too few it prints the first row one side has
/// and the other lacks.
pub fn compare_rows(derived: &Rows, expected: &Rows) -> Result<(), String> {
    if derived.columns != expected.columns {
        return Err(format!(
            "the columns differ:\n  derived:  {:?}\n  expected: {:?}",
            derived.columns, expected.columns
        ));
    }
    for (at, (found, wanted)) in derived.rows.iter().zip(&expected.rows).enumerate() {
        if let Some(column) = (0..found.len()).find(|column| found[*column] != wanted[*column]) {
            return Err(format!(
                "row {at}, column `{}`: derived {}, expected {}\n  derived row:  {}\n  expected \
                 row: {}\n  ({} derived rows, {} expected)",
                derived.columns[column],
                found[column],
                wanted[column],
                derived.object(at),
                expected.object(at),
                derived.len(),
                expected.len()
            ));
        }
    }
    let shared = derived.len().min(expected.len());
    if derived.len() > shared {
        return Err(format!(
            "{} derived rows, {} expected; the first row too many is row {shared}: {}",
            derived.len(),
            expected.len(),
            derived.object(shared)
        ));
    }
    if expected.len() > shared {
        return Err(format!(
            "{} derived rows, {} expected; the first row missing is row {shared}: {}",
            derived.len(),
            expected.len(),
            expected.object(shared)
        ));
    }
    Ok(())
}

/// Asserts that `derived` equals `expected`, row for row and column for
/// column, in order; the failure names the first differing row and column
/// ([`compare_rows`]) after `context`.
#[track_caller]
pub fn assert_rows(derived: &Rows, expected: &Rows, context: &str) {
    if let Err(difference) = compare_rows(derived, expected) {
        panic!("{context}: {difference}");
    }
}
