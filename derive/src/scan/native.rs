//! Native candidates from the flattened Extended lake. Frame traversal is
//! not execution order. Merge by ordinal within each block before applying
//! the capture's corrections for producer-specific projection rules.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

use deltalake_core::arrow::array::{
    Array, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};

use super::{Pushdown, Rows, ScanError, Source, Step};
use crate::tables::{hex::Hex, ColumnType, SourceColumn, SourceTable};

const NUMBER: SourceColumn = SourceColumn::required("block_num", ColumnType::Long);
const HEIGHT: SourceColumn = SourceColumn::required("block_number", ColumnType::Long);
const ID: SourceColumn = SourceColumn::required("block_id", ColumnType::String);
const TIME: SourceColumn = SourceColumn::required("timestamp", ColumnType::Timestamp);
const ORDINAL: SourceColumn = SourceColumn::required("ordinal", ColumnType::Long);
const ADDRESS: SourceColumn = SourceColumn::required("address", ColumnType::String);
const OLD: SourceColumn = SourceColumn::required("old_value", ColumnType::String);
const NEW: SourceColumn = SourceColumn::required("new_value", ColumnType::String);

pub(crate) const TABLES: [SourceTable; 3] = [
    SourceTable {
        name: "balance_changes",
        columns: &[
            NUMBER,
            HEIGHT,
            ID,
            TIME,
            ORDINAL,
            ADDRESS,
            OLD,
            NEW,
            SourceColumn::required("persisted", ColumnType::Boolean),
        ],
        key: &[],
    },
    SourceTable {
        name: "system_balance_changes",
        columns: &[
            NUMBER,
            HEIGHT,
            ID,
            TIME,
            ORDINAL,
            ADDRESS,
            OLD,
            NEW,
            SourceColumn::nullable("call_index", ColumnType::Long),
        ],
        key: &[],
    },
    SourceTable {
        name: "system_calls",
        columns: &[
            NUMBER,
            HEIGHT,
            ID,
            TIME,
            SourceColumn::required("call_index", ColumnType::Long),
            SourceColumn::required("state_reverted", ColumnType::Boolean),
        ],
        key: &[],
    },
];

/// Only block order is guaranteed here. Even system call indexes can
/// restart within a block when there are multiple system operations.
pub(super) fn unordered(table: &str) -> bool {
    TABLES.iter().any(|t| t.name == table)
}

pub(super) struct Native {
    calls: Cursor,
    system: Cursor,
    transactions: Cursor,
    last: i64,
    through: i64,
}

impl Native {
    pub(super) fn new(source: &Source, step: Step, batch_rows: usize) -> Result<Self, ScanError> {
        let cursor = |table| Cursor::new(source, table, step, batch_rows);
        let [transactions, system, calls] = TABLES;
        Ok(Self {
            calls: cursor(calls)?,
            system: cursor(system)?,
            transactions: cursor(transactions)?,
            last: step.after,
            through: step.through,
        })
    }

    pub(super) async fn block(
        &mut self,
        number: i64,
        id: &str,
        micros: i64,
    ) -> Result<BTreeMap<String, String>, ScanError> {
        if self.last.checked_add(1) != Some(number)
            || number > self.through
            || !Hex::parse(id).is_ok_and(|hash| hash.len() == 32)
        {
            return Err(ScanError::Extended(format!(
                "invalid native block {number}"
            )));
        }
        let mut block = Block::new(number, id, micros);
        self.calls.read(&mut block).await?;
        self.system.read(&mut block).await?;
        self.transactions.read(&mut block).await?;
        self.last = number;
        Ok(block.balances())
    }

    pub(super) async fn finish(&mut self) -> Result<(), ScanError> {
        if self.last != self.through {
            return Err(ScanError::Extended("incomplete native block range".into()));
        }
        for cursor in [&mut self.calls, &mut self.system, &mut self.transactions] {
            cursor.finish().await?;
        }
        Ok(())
    }
}

/// Each input holds at most one batch. A block can span several batches,
/// or have no rows at all in any of the three streams.
pub(super) struct Cursor {
    rows: Rows,
    pending: Option<(RecordBatch, usize)>,
}

impl Cursor {
    pub(super) fn new(
        source: &Source,
        table: SourceTable,
        step: Step,
        batch_rows: usize,
    ) -> Result<Self, ScanError> {
        Ok(Self {
            rows: Rows::new(
                source.object_store(table.name)?,
                table,
                Pushdown::none(),
                source.date_files(table.name, step.date)?,
                (step.after, step.through),
                batch_rows,
            ),
            pending: None,
        })
    }

    pub(super) async fn finish(&mut self) -> Result<(), ScanError> {
        if self.pending.is_some() || self.rows.next().await?.is_some() {
            return Err(ScanError::Extended(format!(
                "unmatched rows in {}",
                self.rows.table.name
            )));
        }
        Ok(())
    }

    async fn read(&mut self, block: &mut Block<'_>) -> Result<(), ScanError> {
        let table = self.rows.table;
        self.read_rows(block.number, |batch, range| block.take(table, batch, range))
            .await
    }

    pub(super) async fn read_rows(
        &mut self,
        number: i64,
        mut take: impl FnMut(&RecordBatch, Range<usize>) -> Result<(), ScanError>,
    ) -> Result<(), ScanError> {
        let table = self.rows.table;
        loop {
            if self.pending.is_none() {
                let Some(batch) = self.rows.next().await? else {
                    return Ok(());
                };
                for col in table.columns {
                    if !col.nullable
                        && batch
                            .column_by_name(col.name)
                            .is_none_or(|a| a.null_count() > 0)
                    {
                        return Err(ScanError::Extended(format!(
                            "missing or null {}.{}",
                            table.name, col.name
                        )));
                    }
                }
                self.pending = Some((batch, 0));
            }
            let (batch, start) = self.pending.as_mut().expect("loaded a batch");
            let numbers = column::<Int64Array>(batch, NUMBER.name)?;
            // Rows has already checked that block_num never goes backwards.
            if numbers.value(*start) < number {
                return Err(ScanError::Extended(format!(
                    "{} at block {number}: unmatched earlier block",
                    table.name
                )));
            }
            let end = *start + numbers.values()[*start..].partition_point(|n| *n == number);
            if end > *start {
                take(batch, *start..end)?;
                *start = end;
            }
            if end < batch.num_rows() {
                return Ok(());
            }
            self.pending = None;
        }
    }
}

pub(super) fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a T, ScanError> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref())
        .ok_or_else(|| ScanError::Internal(format!("missing balance projection field {name}")))
}

fn amount(text: &str) -> bool {
    const MAX: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";
    !text.is_empty()
        && (text.len() < MAX.len() || (text.len() == MAX.len() && text <= MAX))
        && (text == "0" || !text.starts_with('0'))
        && text.bytes().all(|b| b.is_ascii_digit())
}

type Account = [u8; 20];

enum Persistence<'a> {
    Transactions(&'a BooleanArray),
    System(&'a Int64Array),
}

struct Block<'a> {
    number: i64,
    id: &'a str,
    micros: i64,
    // Some(persisted) if all calls at this index agree, None if ambiguous.
    calls: HashMap<u32, Option<bool>>,
    seen: HashSet<(Account, i64)>,
    last: HashMap<Account, (i64, String)>,
}

impl<'a> Block<'a> {
    fn new(number: i64, id: &'a str, micros: i64) -> Self {
        Self {
            number,
            id,
            micros,
            calls: HashMap::new(),
            seen: HashSet::new(),
            last: HashMap::new(),
        }
    }

    fn invalid(&self, table: SourceTable, reason: &str) -> ScanError {
        ScanError::Extended(format!("{} at block {}: {reason}", table.name, self.number))
    }

    fn index(&self, table: SourceTable, index: i64) -> Result<u32, ScanError> {
        u32::try_from(index).map_err(|_| self.invalid(table, "invalid call index"))
    }

    fn take(
        &mut self,
        table: SourceTable,
        batch: &RecordBatch,
        range: Range<usize>,
    ) -> Result<(), ScanError> {
        let heights = column::<Int64Array>(batch, HEIGHT.name)?;
        let hashes = column::<StringArray>(batch, ID.name)?;
        let times = column::<TimestampMicrosecondArray>(batch, TIME.name)?;
        if range.clone().any(|i| {
            heights.value(i) != self.number
                || hashes.value(i) != self.id
                || times.value(i) != self.micros
        }) {
            return Err(self.invalid(table, "block identity mismatch"));
        }

        if table.name == "system_calls" {
            let indexes = column::<Int64Array>(batch, "call_index")?;
            let reverted = column::<BooleanArray>(batch, "state_reverted")?;
            for i in range {
                let index = self.index(table, indexes.value(i))?;
                let kept = Some(!reverted.value(i));
                let agrees = self.calls.entry(index).or_insert(kept);
                if *agrees != kept {
                    *agrees = None;
                }
            }
            return Ok(());
        }

        let addresses = column::<StringArray>(batch, ADDRESS.name)?;
        let ordinals = column::<Int64Array>(batch, ORDINAL.name)?;
        let old = column::<StringArray>(batch, OLD.name)?;
        let new = column::<StringArray>(batch, NEW.name)?;
        let persistence = if table.name == "balance_changes" {
            Persistence::Transactions(column(batch, "persisted")?)
        } else {
            Persistence::System(column(batch, "call_index")?)
        };
        for i in range {
            let kept =
                match persistence {
                    Persistence::Transactions(flags) => flags.value(i),
                    Persistence::System(indexes) if indexes.is_null(i) => true,
                    Persistence::System(indexes) => {
                        let index = self.index(table, indexes.value(i))?;
                        self.calls.get(&index).copied().flatten().ok_or_else(|| {
                            self.invalid(table, "missing or ambiguous system call")
                        })?
                    }
                };
            let address = Hex::parse(addresses.value(i))
                .ok()
                .and_then(|hex| hex.bytes::<20>())
                .ok_or_else(|| self.invalid(table, "invalid address"))?;
            let ordinal = ordinals.value(i);
            if ordinal < 0 || !amount(old.value(i)) || !amount(new.value(i)) {
                return Err(self.invalid(table, "invalid ordinal or amount"));
            }
            if !kept || old.value(i) == new.value(i) {
                continue;
            }
            if ordinal == 0 || !self.seen.insert((address, ordinal)) {
                return Err(self.invalid(table, "missing or duplicate execution ordinal"));
            }
            let (latest, balance) = self.last.entry(address).or_default();
            if ordinal > *latest {
                *latest = ordinal;
                new.value(i).clone_into(balance);
            }
        }
        Ok(())
    }

    fn balances(self) -> BTreeMap<String, String> {
        self.last
            .into_iter()
            .map(|(account, (_, value))| (format!("0x{}", hex::encode(account)), value))
            .collect()
    }
}

#[cfg(test)]
mod tests;
