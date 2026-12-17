//! Reading one date of the source (design §8): projected, filtered streams
//! of a date's files in block order, the transaction lookup that follows the
//! driver table, and the order assertions made while reading.
//!
//! A date of `logs` or `calls` is far larger than memory, so nothing here
//! holds a date: the driver table is streamed, and the transactions it joins
//! are streamed beside it, one window of blocks at a time.
//!
//! Nothing here knows a table. [`derive()`] takes a [`TableSpec`] and reads
//! what it says: the driver's columns, with its pushed-down conditions
//! evaluated inside the Parquet reader so that the wide columns of the rows
//! they drop are never decoded, and the lookup's columns. The rows go
//! through the spec's rules ([`Decoder`]) and leave, in the source's order,
//! through a [`Sink`].
//!
//! A read is bounded three times, each bound inclusive of the blocks it
//! might need: files by the block range of their log entry, row groups by
//! their `block_num` statistics (a group without statistics is read), and
//! rows by a filter on `block_num`. Every bound is at most the source
//! frontier, which is what makes a table that was refreshed after `blocks`
//! complete for the read.
//!
//! Two things are checked on the way, because a Parquet read reports
//! neither:
//!
//! - **the columns** (design §3.5): a projection of a name the file lacks
//!   selects nothing and says nothing, so every column read or filtered by
//!   is looked up in the file's schema, with its type, before a mask is
//!   built. The batches' columns are then taken by name: they come in the
//!   file's order, not the order asked for.
//! - **the order** (design §3.8): `block_num` never goes back and the
//!   table's in-block key strictly ascends, across batches, row groups and
//!   files. The file statistics say which files hold a block, not that a
//!   block is in the date once; this is what catches a block that is there
//!   twice, at no extra read. The first row out of order fails the date and
//!   names its file.
//!
//! The transactions are a second stream over the same date, read in step
//! with the driver: the window holds the transactions of the blocks of the
//! driver batch at hand, a block's transactions leave it only once the
//! driver has moved past the block, and the rows of a transactions batch that
//! lie beyond the driver batch wait for the next one. A driver row whose
//! transaction never comes is an error of the rules, not a row without one.
//!
//! The driver's order is asserted on the rows the pushdown left, which are
//! the only ones a row is derived from; the transactions' on every row read.
//!
//! Tables that read the same blocks of the same source tables share one
//! read ([`derive_all`]): the driver is read once with the conditions of
//! all of them (a row is read when it is a candidate of at least one),
//! the transactions once. Event tables share an index of matching row
//! numbers in each batch. Each table's rules still check their conditions.
//! What the read finds wrong (a file gone, a column, the order)
//! is wrong for every table of it; what a table's rules or its sink refuse
//! fails that table alone, and the others are read to the end.

pub(crate) mod balances;
mod raw_block;

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::Future;

use chrono::NaiveDate;
use deltalake_core::arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
use deltalake_core::arrow::buffer::BooleanBuffer;
use deltalake_core::arrow::compute::{and, or};
use deltalake_core::arrow::datatypes::Schema;
use deltalake_core::arrow::error::ArrowError;
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::arrow_reader::{ArrowPredicate, ArrowPredicateFn, RowFilter};
use deltalake_core::parquet::arrow::async_reader::{
    ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder,
};
use deltalake_core::parquet::arrow::ProjectionMask;
use deltalake_core::parquet::errors::ParquetError;
use deltalake_core::parquet::file::metadata::ParquetMetaData;
use deltalake_core::parquet::file::statistics::Statistics;
use deltalake_core::parquet::schema::types::SchemaDescriptor;
use fireparq_maintenance::compact::StoreReader;
use futures::StreamExt as _;

use crate::source::{
    Pinned, Position, Problem, Source, SourceError, SourceFile, Unsupported, BLOCKS, BLOCK_NUM,
};
use crate::tables::{
    ColumnType, Counters, DecodeError, Decoder, Derivation, Predicate, RowRef, SourceTable,
    TableSpec, Transactions, Tx,
};

/// Rows per batch read, and the derived rows buffered before they are handed
/// to the sink: what a run uses. Tests read a few rows at a time.
pub const BATCH_ROWS: usize = 8192;

/// A column a read projects or filters by, and the type the file must hold
/// it in.
type Wanted = (&'static str, ColumnType);

/// The conditions a read applies inside the Parquet reader: one list per
/// table the read serves, each list a table's pushed-down conditions. A row
/// is read when it satisfies every condition of at least one list, so with
/// one list the read is the table's own, and with several it is the union
/// of their candidates. Without a list every row is read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Pushdown {
    lists: Vec<&'static [Predicate]>,
}

impl Pushdown {
    /// No condition: every row.
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// The rows that at least one of `lists` takes: each list once, and no
    /// condition at all when one of them is empty, which takes every row.
    pub(crate) fn any(lists: impl IntoIterator<Item = &'static [Predicate]>) -> Self {
        let mut kept: Vec<&'static [Predicate]> = Vec::new();
        for list in lists {
            if list.is_empty() {
                return Self::none();
            }
            if !kept.contains(&list) {
                kept.push(list);
            }
        }
        Self { lists: kept }
    }

    /// Every column a condition reads, with its type; a column once for
    /// each condition on it.
    fn columns(&self) -> impl Iterator<Item = Wanted> + '_ {
        self.lists
            .iter()
            .flat_map(|list| list.iter())
            .map(|predicate| (predicate.column(), predicate.column_type()))
    }

    /// The filters of a read of a file with `schema`, in the order they are
    /// applied.
    ///
    /// One table's conditions are a filter each: every one drops most rows
    /// for the price of one narrow column, and the next is evaluated on what
    /// is left. Several tables' are one filter over the columns they read
    /// between them, true where any table's conditions all hold.
    fn filters(&self, schema: &SchemaDescriptor) -> Vec<Box<dyn ArrowPredicate>> {
        let mut filters: Vec<Box<dyn ArrowPredicate>> = Vec::new();
        match self.lists.as_slice() {
            [] => {}
            [list] => {
                for &predicate in *list {
                    filters.push(Box::new(ArrowPredicateFn::new(
                        ProjectionMask::columns(schema, [predicate.column()]),
                        move |batch: RecordBatch| predicate.evaluate(&batch),
                    )));
                }
            }
            lists => {
                let mut columns: Vec<&'static str> = Vec::new();
                for (column, _) in self.columns() {
                    if !columns.contains(&column) {
                        columns.push(column);
                    }
                }
                let mask = ProjectionMask::columns(schema, columns);
                if let Some((column, values)) = self.one_of() {
                    filters.push(Box::new(ArrowPredicateFn::new(
                        mask,
                        move |batch: RecordBatch| {
                            let text = text_of(&batch, column)?;
                            let rows = BooleanBuffer::collect_bool(batch.num_rows(), |row| {
                                text.is_valid(row) && values.contains(text.value(row))
                            });
                            Ok(BooleanArray::new(rows, None))
                        },
                    )));
                } else {
                    let lists = lists.to_vec();
                    filters.push(Box::new(ArrowPredicateFn::new(
                        mask,
                        move |batch: RecordBatch| any_list(&lists, &batch),
                    )));
                }
            }
        }
        filters
    }

    /// The column and the values, when every list is one condition and each
    /// is "this one `string` column equals a value": the events of one tier,
    /// each its own `topic0`. One lookup per row then answers for every
    /// table, however many share the read.
    fn one_of(&self) -> Option<(&'static str, HashSet<&'static str>)> {
        let mut found: Option<&'static str> = None;
        let mut values = HashSet::new();
        for list in &self.lists {
            let [Predicate::Equals { column, value }] = **list else {
                return None;
            };
            if *found.get_or_insert(column) != column {
                return None;
            }
            values.insert(value);
        }
        found.map(|column| (column, values))
    }
}

/// The rows of `batch` that satisfy every condition of at least one of
/// `lists`, none of which is empty.
fn any_list(
    lists: &[&'static [Predicate]],
    batch: &RecordBatch,
) -> Result<BooleanArray, ArrowError> {
    let mut any: Option<BooleanArray> = None;
    for list in lists {
        let mut all: Option<BooleanArray> = None;
        for predicate in *list {
            let holds = predicate.evaluate(batch)?;
            all = Some(match all {
                Some(all) => and(&all, &holds)?,
                None => holds,
            });
        }
        let Some(all) = all else { continue };
        any = Some(match any {
            Some(any) => or(&any, &all)?,
            None => all,
        });
    }
    Ok(any.unwrap_or_else(|| BooleanArray::from(vec![false; batch.num_rows()])))
}

/// The `string` column `name` of a filter's batch.
fn text_of<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, ArrowError> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            ArrowError::SchemaError(format!("the filter's batch has no string column `{name}`"))
        })
}

/// The rows of one source table in a block range of one date, in the
/// source's order: the date's files one after the other, each projected,
/// pruned and filtered.
pub(crate) struct Rows {
    store: ObjectStoreRef,
    table: SourceTable,
    pushdown: Pushdown,
    /// The files that can hold a block of the range, in block order; those
    /// not opened yet.
    files: std::vec::IntoIter<SourceFile>,
    /// The range `(after, through]`.
    after: i64,
    through: i64,
    batch_rows: usize,
    open: Option<(SourceFile, ParquetRecordBatchStream<StoreReader>)>,
    /// The file of the batch returned last.
    file: String,
    order: Order,
}

impl Rows {
    /// The rows of `table` in the blocks `(after, through]` of one date,
    /// whose files are `files` in block order ([`Source::date_files`]).
    /// `pushdown` is applied in the read, before the block range. Nothing is
    /// requested until the first [`Rows::next`].
    pub(crate) fn new(
        store: ObjectStoreRef,
        table: SourceTable,
        pushdown: Pushdown,
        mut files: Vec<SourceFile>,
        (after, through): (i64, i64),
        batch_rows: usize,
    ) -> Self {
        files.retain(|file| file.overlaps(after, through));
        Self {
            store,
            table,
            pushdown,
            files: files.into_iter(),
            after,
            through,
            batch_rows: batch_rows.max(1),
            open: None,
            file: String::new(),
            order: Order::new(table.name, table.key),
        }
    }

    /// The next batch, never empty: at most `batch_rows` rows that passed
    /// the pushdown and lie in the range, with the table's columns (to be
    /// taken by name). None at the end, and from then on.
    pub(crate) async fn next(&mut self) -> Result<Option<RecordBatch>, SourceError> {
        loop {
            let Some((file, stream)) = &mut self.open else {
                let Some(file) = self.files.next() else {
                    return Ok(None);
                };
                if let Some(stream) = self.open_file(&file).await? {
                    self.open = Some((file, stream));
                }
                continue;
            };
            match stream.next().await {
                None => self.open = None,
                Some(Err(error)) => return Err(read_error(self.table.name, &file.path, &error)),
                Some(Ok(batch)) if batch.num_rows() == 0 => {}
                Some(Ok(batch)) => {
                    self.order.check(file, &batch)?;
                    self.file.clone_from(&file.path);
                    return Ok(Some(batch));
                }
            }
        }
    }

    /// The file the batch returned last came from, as the log names it.
    pub(crate) fn file(&self) -> &str {
        &self.file
    }

    /// The columns of a batch: the table's, with `block_num` and the
    /// in-block key, which the order is asserted on.
    fn projected(&self) -> Vec<Wanted> {
        let mut columns: Vec<Wanted> = self
            .table
            .columns
            .iter()
            .map(|column| (column.name, column.ty))
            .collect();
        for name in std::iter::once(BLOCK_NUM).chain(self.table.key.iter().copied()) {
            if !columns.iter().any(|(column, _)| *column == name) {
                columns.push((name, ColumnType::Long));
            }
        }
        columns
    }

    /// The stream of `file`'s rows in the range; none when its row groups'
    /// statistics show it has no block of it.
    async fn open_file(
        &mut self,
        file: &SourceFile,
    ) -> Result<Option<ParquetRecordBatchStream<StoreReader>>, SourceError> {
        let table = self.table.name;
        let read = |error: ParquetError| read_error(table, &file.path, &error);
        let reader = StoreReader::new(self.store.clone(), file.location().clone(), file.size);
        let builder = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(read)?;

        // Before any mask: a mask of a name the file lacks selects nothing.
        let projected = self.projected();
        let filtered: Vec<Wanted> = self.pushdown.columns().collect();
        for (column, ty) in projected.iter().copied().chain(filtered) {
            check_column(builder.schema(), column, ty).map_err(|found| {
                let problem = Problem::Column {
                    file: file.path.clone(),
                    column: column.to_owned(),
                    expected: ty.arrow().to_string(),
                    found,
                };
                SourceError::unsupported(table, Some(file.date), problem)
            })?;
        }

        let groups = row_groups(builder.metadata(), self.after, self.through);
        if groups.is_empty() {
            return Ok(None);
        }
        let schema = builder.parquet_schema();
        // The tables' conditions first: they drop most rows for the price
        // of a narrow column. Then the range, on the rows that are left.
        let mut filters = self.pushdown.filters(schema);
        let (after, through) = (self.after, self.through);
        filters.push(Box::new(ArrowPredicateFn::new(
            ProjectionMask::columns(schema, [BLOCK_NUM]),
            move |batch: RecordBatch| in_range(&batch, after, through),
        )));
        let projection = ProjectionMask::columns(schema, projected.iter().map(|(name, _)| *name));
        builder
            .with_batch_size(self.batch_rows)
            .with_projection(projection)
            .with_row_groups(groups)
            .with_row_filter(RowFilter::new(filters))
            .build()
            .map(Some)
            .map_err(read)
    }
}

/// A failed read of a data file: the file is gone, or anything else.
fn read_error(table: &str, file: &str, error: &ParquetError) -> SourceError {
    let gone = matches!(error, ParquetError::External(source)
        if matches!(source.downcast_ref::<object_store::Error>(),
                    Some(object_store::Error::NotFound { .. })));
    if gone {
        SourceError::Gone {
            table: table.to_owned(),
            file: file.to_owned(),
        }
    } else {
        SourceError::failed(table, format!("reading `{file}`"), error)
    }
}

/// Design §3.5: the file holds `column` at its top level, as the Arrow type
/// of `ty`. The error is the type found; none when the column is not there.
fn check_column(schema: &Schema, column: &str, ty: ColumnType) -> Result<(), Option<String>> {
    let field = schema.field_with_name(column).map_err(|_| None)?;
    // The raw Arrow writer and Delta compactor can name a list's child
    // differently. Each projected value is still checked when decoded.
    if let deltalake_core::arrow::datatypes::DataType::List(item) = field.data_type() {
        if (ty == ColumnType::Strings && item.data_type() == &ColumnType::String.arrow())
            || (ty == ColumnType::Longs
                && item.data_type() == &ColumnType::Long.arrow()
                && !item.is_nullable())
        {
            return Ok(());
        }
    }
    if field.data_type() == &ty.arrow() {
        Ok(())
    } else {
        Err(Some(field.data_type().to_string()))
    }
}

/// The row groups that can hold a block of `(after, through]`, by their
/// `block_num` statistics. A group without them is read.
fn row_groups(metadata: &ParquetMetaData, after: i64, through: i64) -> Vec<usize> {
    let schema = metadata.file_metadata().schema_descr();
    let column =
        (0..schema.num_columns()).find(|&at| schema.column(at).path().parts() == [BLOCK_NUM]);
    let blocks = |group: usize| -> Option<(i64, i64)> {
        match metadata.row_group(group).column(column?).statistics()? {
            Statistics::Int64(values) => Some((*values.min_opt()?, *values.max_opt()?)),
            _ => None,
        }
    };
    (0..metadata.num_row_groups())
        .filter(|&group| blocks(group).is_none_or(|(first, last)| last > after && first <= through))
        .collect()
}

/// The rows whose block is in `(after, through]`: true or false for every
/// row, false for a NULL.
fn in_range(batch: &RecordBatch, after: i64, through: i64) -> Result<BooleanArray, ArrowError> {
    let blocks = batch
        .column_by_name(BLOCK_NUM)
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| ArrowError::SchemaError(format!("no int64 `{BLOCK_NUM}` to filter by")))?;
    let mask = BooleanBuffer::collect_bool(blocks.len(), |row| {
        blocks.is_valid(row) && blocks.value(row) > after && blocks.value(row) <= through
    });
    Ok(BooleanArray::new(mask, None))
}

/// The assertion of design §3.8 over one stream: every row strictly after
/// the row before it, by block and then by the table's in-block key.
struct Order {
    /// Raw v2 has repeated rows per block and nullable parent positions.
    /// Its assembler checks the nested keys when it attaches each child.
    nested: bool,
    /// The table read, for the errors.
    table: &'static str,
    key: &'static [&'static str],
    /// The row read last: whether there is one, its block, its key and its
    /// file.
    started: bool,
    block: i64,
    values: Vec<i64>,
    file: String,
}

impl Order {
    fn new(table: &'static str, key: &'static [&'static str]) -> Self {
        Self {
            nested: false,
            table,
            key,
            started: false,
            block: i64::MIN,
            values: vec![i64::MIN; key.len()],
            file: String::new(),
        }
    }

    /// Checks the rows of `batch`, the next of the stream, read from `file`.
    fn check(&mut self, file: &SourceFile, batch: &RecordBatch) -> Result<(), SourceError> {
        let table = self.table;
        let refused = |problem: Problem| SourceError::unsupported(table, Some(file.date), problem);
        let long = |name: &'static str| -> Result<&[i64], SourceError> {
            let null = || {
                refused(Problem::NullKey {
                    file: file.path.clone(),
                    column: name.to_owned(),
                })
            };
            // A checked column of the read: what is not there counts as NULL.
            let column = batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(null)?;
            if column.null_count() > 0 {
                return Err(null());
            }
            Ok(column.values())
        };
        let blocks = long(BLOCK_NUM)?;
        let keys: Vec<&[i64]> = self
            .key
            .iter()
            .copied()
            .map(long)
            .collect::<Result<_, _>>()?;
        for (row, &block) in blocks.iter().enumerate() {
            let after = block > self.block
                || (block == self.block && self.nested)
                || (block == self.block
                    && keys
                        .iter()
                        .zip(&self.values)
                        .map(|(column, last)| column[row].cmp(last))
                        .find(|order| order.is_ne())
                        == Some(Ordering::Greater));
            if self.started && !after {
                let position = |block: i64, values: Vec<i64>| Position {
                    block,
                    key: self.key.iter().copied().zip(values).collect(),
                };
                return Err(refused(Problem::Order {
                    file: file.path.clone(),
                    previous_file: (row == 0 && self.file != file.path).then(|| self.file.clone()),
                    previous: position(self.block, self.values.clone()),
                    row: position(block, keys.iter().map(|column| column[row]).collect()),
                }));
            }
            self.started = true;
            self.block = block;
            for (last, column) in self.values.iter_mut().zip(&keys) {
                *last = column[row];
            }
        }
        if self.file != file.path {
            self.file.clone_from(&file.path);
        }
        Ok(())
    }
}

/// A transaction held in the window.
struct Held {
    from: String,
    to: String,
    status: String,
    begin_ordinal: i64,
}

/// The transactions of the blocks the driver is at, by `(block_num, index)`.
#[derive(Default)]
struct Window {
    held: BTreeMap<(i64, i64), Held>,
}

impl Window {
    /// Holds a transaction. A key held already is refused: the source has
    /// the transaction twice, and which of the two a row belongs to is
    /// unknown.
    fn insert(&mut self, block: i64, index: i64, transaction: Held) -> Result<(), (i64, i64)> {
        match self.held.insert((block, index), transaction) {
            None => Ok(()),
            Some(_) => Err((block, index)),
        }
    }

    /// Drops the transactions of every block below `block`: the driver has
    /// moved past them.
    fn evict_below(&mut self, block: i64) {
        self.held = self.held.split_off(&(block, i64::MIN));
    }
}

impl Transactions for Window {
    fn get(&self, block_num: i64, index: i64) -> Option<Tx<'_>> {
        self.held.get(&(block_num, index)).map(|held| Tx {
            from: &held.from,
            to: &held.to,
            status: &held.status,
            begin_ordinal: held.begin_ordinal,
        })
    }
}

/// The columns of a transaction a [`Tx`] is made of, besides the key.
const TX_FROM: &str = "from";
const TX_TO: &str = "to";
const TX_STATUS: &str = "status";
const TX_BEGIN_ORDINAL: &str = "begin_ordinal";

/// The transaction lookup of design §8: a stream over the date's
/// transactions, advanced in step with the driver.
struct Lookup {
    rows: Rows,
    table: SourceTable,
    /// The date read, for the errors.
    date: NaiveDate,
    /// The column that, with `block_num`, identifies a transaction.
    index: &'static str,
    window: Window,
    /// A transactions batch whose rows from the given one on lie beyond the
    /// driver batch they were read for: carried over to the next.
    carried: Option<(RecordBatch, usize)>,
}

impl Lookup {
    fn new(rows: Rows, table: SourceTable, date: NaiveDate) -> Result<Self, ScanError> {
        let [index] = table.key else {
            return Err(ScanError::Internal(format!(
                "the lookup table `{}` must have a key of one column, the transaction's index: \
                 it has {:?}",
                table.name, table.key
            )));
        };
        Ok(Self {
            rows,
            table,
            date,
            index,
            window: Window::default(),
            carried: None,
        })
    }

    /// Makes the window hold the transactions of `blocks`, the blocks of the
    /// next driver batch in ascending order, each once.
    ///
    /// The transactions of blocks below the first are dropped: the driver
    /// never goes back, and its last block may go on in the next batch, so
    /// that one stays. Transactions are then read up to the last block; of
    /// those, the ones of a block the batch has no row of are passed over.
    /// The read stops at the first row beyond the last block, and that row
    /// and the rest of its batch wait.
    async fn advance(&mut self, blocks: &[i64]) -> Result<(), ScanError> {
        let (Some(&first), Some(&last)) = (blocks.first(), blocks.last()) else {
            return Ok(());
        };
        self.window.evict_below(first);
        let mut wanted = 0;
        loop {
            let (batch, start) = match self.carried.take() {
                Some(carried) => carried,
                None => match self.rows.next().await? {
                    Some(batch) => (batch, 0),
                    // No more transactions: a row that needs one fails.
                    None => return Ok(()),
                },
            };
            let columns = self.columns(&batch)?;
            for row in start..batch.num_rows() {
                let block = columns.block.value(row);
                if block > last {
                    self.carried = Some((batch.clone(), row));
                    return Ok(());
                }
                while blocks.get(wanted).is_some_and(|wanted| *wanted < block) {
                    wanted += 1;
                }
                if blocks.get(wanted) != Some(&block) {
                    continue;
                }
                let index = columns.index.value(row);
                let held = self.held(&columns, row, block, index)?;
                self.window.insert(block, index, held).map_err(|_| {
                    let problem = Problem::Order {
                        file: self.rows.file().to_owned(),
                        previous_file: None,
                        previous: self.position(block, index),
                        row: self.position(block, index),
                    };
                    SourceError::unsupported(self.table.name, Some(self.date), problem)
                })?;
            }
        }
    }

    fn position(&self, block: i64, index: i64) -> Position {
        Position {
            block,
            key: vec![(self.index, index)],
        }
    }

    /// The transaction at `row`, none of whose columns may be NULL.
    fn held(
        &self,
        columns: &TxColumns<'_>,
        row: usize,
        block: i64,
        index: i64,
    ) -> Result<Held, ScanError> {
        let null = |column: &'static str| {
            ScanError::Decode(DecodeError::Null {
                row: RowRef {
                    table: self.table.name,
                    block_num: Some(block),
                    key: vec![(self.index, Some(index))],
                },
                column,
            })
        };
        let text = |column: &StringArray, name: &'static str| {
            column
                .is_valid(row)
                .then(|| column.value(row).to_owned())
                .ok_or_else(|| null(name))
        };
        Ok(Held {
            from: text(columns.from, TX_FROM)?,
            to: text(columns.to, TX_TO)?,
            status: text(columns.status, TX_STATUS)?,
            begin_ordinal: columns
                .begin_ordinal
                .is_valid(row)
                .then(|| columns.begin_ordinal.value(row))
                .ok_or_else(|| null(TX_BEGIN_ORDINAL))?,
        })
    }

    /// The columns of a transactions batch, by name.
    fn columns<'a>(&self, batch: &'a RecordBatch) -> Result<TxColumns<'a>, ScanError> {
        fn column<'a, T: Array + 'static>(
            table: &SourceTable,
            batch: &'a RecordBatch,
            name: &str,
        ) -> Result<&'a T, ScanError> {
            batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<T>())
                .ok_or_else(|| {
                    ScanError::Internal(format!(
                        "the lookup table `{}` must read a column `{name}` of the type a \
                         transaction has it in",
                        table.name
                    ))
                })
        }
        Ok(TxColumns {
            block: column(&self.table, batch, BLOCK_NUM)?,
            index: column(&self.table, batch, self.index)?,
            from: column(&self.table, batch, TX_FROM)?,
            to: column(&self.table, batch, TX_TO)?,
            status: column(&self.table, batch, TX_STATUS)?,
            begin_ordinal: column(&self.table, batch, TX_BEGIN_ORDINAL)?,
        })
    }
}

/// A transactions batch, typed. `block` and `index` have no NULL: the
/// stream's order was asserted on them.
struct TxColumns<'a> {
    block: &'a Int64Array,
    index: &'a Int64Array,
    from: &'a StringArray,
    to: &'a StringArray,
    status: &'a StringArray,
    begin_ordinal: &'a Int64Array,
}

/// Why a sink refused rows: the writer's own error.
pub type SinkError = Box<dyn std::error::Error + Send + Sync>;

/// Where the rows derived by one step go: the writer of the table's data
/// files.
pub trait Sink: Send {
    /// Takes the step's next rows: a batch of the table's file schema
    /// (`TableSpec::file_schema`), never empty. Batches come in the source's
    /// order, so `block_num` never goes back from one row to the next,
    /// within a batch or across batches. A batch may end inside a block.
    fn write(&mut self, rows: RecordBatch) -> impl Future<Output = Result<(), SinkError>> + Send;

    /// Forgets every row taken so far, and whatever was written of them: the
    /// step is read again from its first block, after a source file was
    /// found gone. Called at most once per step.
    fn restart(&mut self) -> impl Future<Output = Result<(), SinkError>> + Send;
}

/// What one step reads: the source blocks `(after, through]`, all of them in
/// `date`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Step {
    /// The source date the blocks are in.
    pub date: NaiveDate,
    /// The block before the first one read.
    pub after: i64,
    /// The last block read; at most the source frontier.
    pub through: i64,
}

/// What a step derived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Derived {
    /// What the rules made of the driver's rows: the candidates, the rows
    /// handed to the sink, and the rejects by rule.
    pub counters: Counters,
    /// The times the step was read: 2 when a source file was gone, the
    /// tables were refreshed and the second read succeeded.
    pub attempts: u32,
}

/// Why a step failed. Nothing of it is to be committed.
#[derive(Debug)]
pub enum ScanError {
    /// The source: it breaks its contract ([`SourceError::Unsupported`]),
    /// lost a file twice ([`SourceError::Gone`]), lacks a table or could not
    /// be read.
    Source(SourceError),
    /// Rows the rules cannot derive: a row without its transaction, a value
    /// that is not hex, a NULL in a NOT NULL column.
    Decode(DecodeError),
    /// An Extended stream ended early, disagreed with the lake, or its
    /// projection refused the block. Nothing in the step may be committed.
    Extended(String),
    /// The sink refused rows.
    Sink(SinkError),
    /// A defect of this program: a step outside its date, a specification
    /// the read cannot serve, a batch that could not be built.
    Internal(String),
}

impl ScanError {
    /// The rule of the source contract the step broke, when that is why it
    /// failed: what a `source_unsupported` line reports, and what does not
    /// clear by running again. Any other error is a failure of the step.
    pub fn refusal(&self) -> Option<&Unsupported> {
        match self {
            ScanError::Source(error) => error.refusal(),
            _ => None,
        }
    }
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScanError::Source(error) => error.fmt(f),
            ScanError::Decode(error) => error.fmt(f),
            ScanError::Extended(reason) => write!(f, "Extended block replay: {reason}"),
            ScanError::Sink(error) => write!(f, "writing the derived rows failed: {error}"),
            ScanError::Internal(message) => write!(f, "{message} (a defect of fireparq derive)"),
        }
    }
}

impl std::error::Error for ScanError {}

impl From<SourceError> for ScanError {
    fn from(error: SourceError) -> Self {
        ScanError::Source(error)
    }
}

impl From<DecodeError> for ScanError {
    fn from(error: DecodeError) -> Self {
        ScanError::Decode(error)
    }
}

/// Derives the rows of `spec` from the source blocks of `step` and hands
/// them to `sink`, in the source's order, at least `batch_rows` at a time
/// but for the last ([`BATCH_ROWS`] in a run).
///
/// `pinned` is the round's pin: the step must lie within one of its dates,
/// which bounds every read by the frontier. Before a row is read, the date's
/// files of the driver and of the lookup are proven to be in the writer's
/// order (design §3.7, from the log alone), then the blocks of the step to be
/// `EXTENDED` (§3.10).
///
/// A source file found gone is answered once (design §3.11): the tables the
/// step reads are refreshed, the sink restarts, and the step is read again
/// from the files that replaced the old ones. A file gone on that second read
/// fails the step, as a source deleted or moved ([`SourceError::Deleted`])
/// when the table's Delta log is gone too.
///
/// On an error the sink holds part of the step: its owner discards it.
///
/// It is [`derive_all`] for one table.
pub async fn derive<S: Sink>(
    source: &Source,
    pinned: &Pinned,
    spec: &TableSpec,
    step: Step,
    batch_rows: usize,
    sink: &mut S,
) -> Result<Derived, ScanError> {
    let specs = std::slice::from_ref(spec);
    let sinks = std::slice::from_mut(sink);
    let mut derived = derive_all(source, pinned, specs, step, batch_rows, sinks).await?;
    derived.pop().unwrap_or_else(|| {
        Err(ScanError::Internal(
            "a read of one table has no result".to_owned(),
        ))
    })
}

/// Derives the rows of every table of `specs` from one read of the source
/// blocks of `step`, and hands those of table `n` to `sinks[n]`, as
/// [`derive`] does for one table. The tables read the same driver table and
/// the same lookup table, and there is a sink for each.
///
/// The driver is read once, with the conditions of all the tables, and the
/// transactions once. The result has one entry per table, in their order:
///
/// - an error of the read is every table's, and the call's: a source that
///   breaks its contract, a file gone twice, a failed request. The order of
///   the driver's rows is asserted on the rows read, those of all the
///   tables, so a row out of order fails the tables it is no candidate of
///   too. A file found gone is answered once for all of them: the source
///   tables are refreshed, every sink restarts, and the step is read again
///   for every table;
/// - what only one table's rows meet is that table's entry, and the others
///   are read to the end: rows its rules cannot derive
///   ([`ScanError::Decode`]) or that its sink refuses
///   ([`ScanError::Sink`]). Once every table has failed so, nothing more is
///   read.
///
/// A table's sink holds part of the step whenever its entry, or the call, is
/// an error: its owner discards it.
pub async fn derive_all<S: Sink>(
    source: &Source,
    pinned: &Pinned,
    specs: &[TableSpec],
    step: Step,
    batch_rows: usize,
    sinks: &mut [S],
) -> Result<Vec<Result<Derived, ScanError>>, ScanError> {
    within(pinned, step)?;
    let (driver, lookup) = shared(specs, sinks.len())?;
    let mut failed: Vec<Option<ScanError>> = specs.iter().map(|_| None).collect();
    let chain = pinned.chain.as_str();
    let first = read(source, chain, specs, step, batch_rows, sinks, &mut failed).await;
    let attempts = match first {
        Err(ScanError::Source(SourceError::Gone { .. })) => 2,
        Err(error) => return Err(error),
        Ok(counters) => return Ok(results(counters, failed, 1)),
    };
    // Every table the step reads, not only the one whose file was missed
    // first: a compaction rewrites a date in all of them, and the VACUUM
    // after it deletes the old files of all of them.
    source.refresh_table(BLOCKS.name).await?;
    if specs[0].needs_extended_stream() {
        if source.stream.is_none() {
            for table in balances::children(specs) {
                source.refresh_table(table.name).await?;
            }
        }
    } else {
        for table in [driver.name, lookup.name] {
            source.refresh_table(table).await?;
        }
    }
    // Every table again, also one whose rows failed before the file was
    // missed: the files it is read from now are other files.
    for (sink, failed) in sinks.iter_mut().zip(&mut failed) {
        *failed = sink.restart().await.err().map(ScanError::Sink);
    }
    match read(source, chain, specs, step, batch_rows, sinks, &mut failed).await {
        Ok(counters) => Ok(results(counters, failed, attempts)),
        // Gone twice: a VACUUM again, or the source itself is gone. Only
        // the table's log tells; a listing that fails says nothing more.
        Err(ScanError::Source(SourceError::Gone { table, file })) => {
            let error = if let Ok(false) = source.has_log(&table).await {
                SourceError::Deleted { table, file }
            } else {
                SourceError::Gone { table, file }
            };
            Err(ScanError::Source(error))
        }
        Err(error) => Err(error),
    }
}

/// The driver and the lookup table that the tables of one read share.
fn shared(specs: &[TableSpec], sinks: usize) -> Result<(SourceTable, SourceTable), ScanError> {
    let refused = |why: String| Err(ScanError::Internal(format!("a shared read {why}")));
    let Some(first) = specs.first() else {
        return refused("serves no table".to_owned());
    };
    if specs.len() != sinks {
        return refused(format!("of {} tables has {sinks} sinks", specs.len()));
    }
    for spec in specs {
        if spec.driver != first.driver || spec.lookup != first.lookup {
            return refused(format!(
                "cannot serve `{}` with `{}`: they read other tables or other columns",
                spec.name, first.name
            ));
        }
    }
    Ok((first.driver, first.lookup))
}

/// One entry per table: what it derived, or why it failed.
fn results(
    counters: Vec<Counters>,
    failed: Vec<Option<ScanError>>,
    attempts: u32,
) -> Vec<Result<Derived, ScanError>> {
    counters
        .into_iter()
        .zip(failed)
        .map(|(counters, failed)| match failed {
            Some(error) => Err(error),
            None => Ok(Derived { counters, attempts }),
        })
        .collect()
}

/// The step holds a block, and all of its blocks are in its date.
fn within(pinned: &Pinned, step: Step) -> Result<(), ScanError> {
    let Step {
        date,
        after,
        through,
    } = step;
    let refused = |why: String| -> Result<(), ScanError> {
        Err(ScanError::Internal(format!(
            "the step ({after}, {through}] of {date} cannot be read: {why}"
        )))
    };
    let Some(range) = pinned.dates.get(date) else {
        return refused("the pinned source has no such date".to_owned());
    };
    if after >= through {
        return refused("it holds no block".to_owned());
    }
    if after < range.first - 1 || through > range.last {
        return refused(format!(
            "the date holds blocks {} to {}",
            range.first, range.last
        ));
    }
    Ok(())
}

/// One read of a step for the tables of `specs`, from the source's handles
/// as they are. A table that has an entry in `failed` is not read for, and
/// a table whose rows fail gets one; the counters of such a table are those
/// of the rows it was given until then.
async fn read<S: Sink>(
    source: &Source,
    chain: &str,
    specs: &[TableSpec],
    step: Step,
    batch_rows: usize,
    sinks: &mut [S],
    failed: &mut [Option<ScanError>],
) -> Result<Vec<Counters>, ScanError> {
    let batch_rows = batch_rows.max(1);
    let range = (step.after, step.through);
    let (driver, lookup) = shared(specs, sinks.len())?;
    if failed.iter().all(Option::is_some) {
        return Ok(specs.iter().map(Counters::new).collect());
    }
    // The files of both tables first: what the log alone refuses costs no
    // read.
    let rows = |table: SourceTable, pushdown: Pushdown| {
        let store = source.object_store(table.name)?;
        let files = source.date_files(table.name, step.date)?;
        Ok::<_, SourceError>(Rows::new(store, table, pushdown, files, range, batch_rows))
    };
    let conditions = Pushdown::any(
        specs
            .iter()
            .zip(failed.iter())
            .filter(|(_, failed)| failed.is_none())
            .map(|(spec, _)| spec.pushdown),
    );
    if specs[0].needs_extended_stream() {
        let (driver, inputs) = if source.stream.is_none() {
            let mut inputs = Vec::new();
            for table in balances::children(specs) {
                let mut child = rows(table, Pushdown::none())?;
                child.order.nested = true;
                inputs.push(child);
            }
            (raw_block::BLOCKS, inputs)
        } else {
            (driver, Vec::new())
        };
        let lake = rows(driver, conditions)?;
        return balances::read(source, chain, specs, step, (lake, inputs), sinks, failed).await;
    }
    let mut driver = rows(driver, conditions)?;
    let mut lookup = Lookup::new(rows(lookup, Pushdown::none())?, lookup, step.date)?;
    source
        .require_extended_in(step.date, step.after, step.through, batch_rows)
        .await?;
    let mut decoders: Vec<Decoder> = specs.iter().map(Decoder::new).collect();
    let mut events = EventRows::new(specs);
    let mut blocks = Vec::new();
    while failed.iter().any(Option::is_none) {
        let Some(batch) = driver.next().await? else {
            break;
        };
        distinct_blocks(&batch, &mut blocks);
        lookup.advance(&blocks).await?;
        events.index(&batch);
        for ((decoder, sink), failed) in decoders.iter_mut().zip(sinks.iter_mut()).zip(&mut *failed)
        {
            if failed.is_some() {
                continue;
            }
            let fed = async {
                match events.rows(decoder.spec()) {
                    Some([]) => return Ok(()),
                    Some(rows) => decoder.decode_event_rows(&batch, &lookup.window, rows)?,
                    None => decoder.decode(&batch, &lookup.window)?,
                }
                if decoder.buffered() >= batch_rows {
                    flush(decoder, sink).await?;
                }
                Ok::<_, ScanError>(())
            };
            *failed = fed.await.err();
        }
    }
    for ((decoder, sink), failed) in decoders.iter_mut().zip(sinks.iter_mut()).zip(&mut *failed) {
        if failed.is_none() {
            *failed = flush(decoder, sink).await.err();
        }
    }
    Ok(decoders
        .iter()
        .map(|decoder| decoder.counters().clone())
        .collect())
}

/// Partition the candidate row numbers once per batch. In a shared scan of
/// 80 event tables a matching log should cost one lookup, not 80 passes
/// over its signature. No Arrow columns are copied or reordered.
struct EventRows {
    by_topic: HashMap<&'static str, Vec<usize>>,
    indexed: bool,
}

impl EventRows {
    fn new(specs: &[TableSpec]) -> Self {
        let by_topic = specs
            .iter()
            .filter_map(|spec| match spec.derivation {
                Derivation::Event(event) => Some((event.topic0, Vec::new())),
                _ => None,
            })
            .collect();
        Self {
            by_topic,
            indexed: false,
        }
    }

    fn index(&mut self, batch: &RecordBatch) {
        self.indexed = false;
        if self.by_topic.len() < 2 {
            return;
        }
        // Let the decoder report a missing or mistyped column as usual.
        let Ok(topics) = text_of(batch, "topic0") else {
            return;
        };
        for rows in self.by_topic.values_mut() {
            rows.clear();
        }
        for (row, topic) in topics.iter().enumerate() {
            if let Some(rows) = topic.and_then(|topic| self.by_topic.get_mut(topic)) {
                rows.push(row);
            }
        }
        self.indexed = true;
    }

    fn rows(&self, spec: &TableSpec) -> Option<&[usize]> {
        match spec.derivation {
            Derivation::Event(event) if self.indexed => {
                self.by_topic.get(event.topic0).map(Vec::as_slice)
            }
            _ => None,
        }
    }
}

/// Hands the decoder's buffered rows to the sink, if there are any.
async fn flush<S: Sink>(decoder: &mut Decoder, sink: &mut S) -> Result<(), ScanError> {
    if decoder.buffered() == 0 {
        return Ok(());
    }
    let rows = decoder.finish().map_err(|error| {
        ScanError::Internal(format!(
            "the rows of {} do not make a batch of its file schema: {error}",
            decoder.spec().name
        ))
    })?;
    sink.write(rows).await.map_err(ScanError::Sink)
}

/// The blocks of a driver batch, ascending and each once. The batch is in
/// block order, which its stream asserted.
fn distinct_blocks(batch: &RecordBatch, blocks: &mut Vec<i64>) {
    blocks.clear();
    let Some(column) = batch
        .column_by_name(BLOCK_NUM)
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
    else {
        return;
    };
    blocks.extend_from_slice(column.values());
    blocks.dedup();
}

#[cfg(test)]
mod tests;
