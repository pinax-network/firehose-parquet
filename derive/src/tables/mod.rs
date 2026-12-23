//! The derived tables: one [`TableSpec`] per table, the single source of
//! truth for everything that is a fact about the table and not about a run.
//!
//! A spec says what the table is (its name, tier, block family, key and
//! columns), what it is derived from (the source table that drives it, the
//! columns read of it, what is pushed down into that read, and the
//! transactions joined to it) and by which rules, at which decoder version.
//! It is plain data without an Arrow or Delta type in it, so everything that
//! needs those facts takes them from here and cannot disagree with the rest:
//! creating the Delta table and validating one that exists
//! ([`TableSpec::delta_fields`], [`TableSpec::shape`]), the schema of its
//! data files ([`TableSpec::file_schema`]), the read of its source
//! ([`TableSpec::driver`], [`TableSpec::pushdown`], [`TableSpec::lookup`]),
//! and the schema references `docs/schemas/evm-core.md` and
//! `evm-protocols.md`, which `blocks` renders from [`core()`] and
//! [`protocols()`].
//!
//! A decoder version is the contract between a table's files and the code
//! that derived them: a date holds rows of exactly one version, a binary
//! never writes below the version a table already has, and raising the
//! version is what rebuilds a table. So the version lives beside the rules it
//! names, in the table's own module, and a test (`tests.rs`) pins each
//! version to its table's shape and to the rows derived from a fixed input:
//! changing either without raising the version fails, and says so.
//!
//! The rules themselves are code, run through a [`Decoder`]: one module per
//! table of the core tier ([`erc20_transfers`], [`native_transfers`]), and
//! one module for every table of the protocols tier ([`event`]), whose tables
//! are events written as data ([`protocols`]). They are complete without the
//! pushdown: given every row of the driver table they derive the same rows
//! as when the read has filtered it first, which is what lets a test prove
//! that the pushdown drops nothing.

pub mod abi;
pub mod balances;
mod decode;
pub mod erc20_transfers;
pub mod event;
pub mod hex;
pub mod native_transfers;
pub mod protocols;
pub mod uint256;

#[cfg(any(test, feature = "test-support"))]
pub mod testing;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use deltalake_core::arrow::array::{Array, BooleanArray, RecordBatch, StringArray};
use deltalake_core::arrow::buffer::BooleanBuffer;
use deltalake_core::arrow::compute::and;
use deltalake_core::arrow::datatypes::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use deltalake_core::arrow::error::ArrowError;
use deltalake_core::kernel::{ArrayType, DataType, StructField, StructType};

pub use decode::{Counters, DecodeError, Decoder, RowRef, Transactions, Tx};

/// A column's type: a Delta type, and the one Arrow type delta-rs reads and
/// writes it as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    /// Raw EVM enumerations, including the producer's numeric codes.
    Integer,
    /// A raw unsigned 64-bit nonce, stored losslessly by the EVM writer.
    Decimal20,
    /// Raw EVM log topics in frame order.
    Strings,
    /// Ordered identifiers with no missing elements.
    NonNullStrings,
    /// Raw EVM SetCode gas ordinals with no null elements.
    Longs,
    /// `long`: a 64-bit signed integer.
    Long,
    /// `string`. EVM byte values are `0x` and lowercase hex ([`hex`]).
    String,
    /// `boolean`.
    Boolean,
    /// ABI arrays have non-null elements, and structs have non-null fields.
    Array(&'static abi::AbiType),
    Struct(abi::Fields),
    /// `timestamp`: microseconds, UTC.
    Timestamp,
    /// `date`: the partition column's type.
    Date,
}

impl ColumnType {
    /// The type's name in the Delta protocol, as a table's schema spells it.
    pub fn delta_name(self) -> String {
        self.delta().to_string()
    }

    /// The Delta type.
    pub fn delta(self) -> DataType {
        match self {
            ColumnType::Long => DataType::LONG,
            ColumnType::Integer => DataType::INTEGER,
            ColumnType::Decimal20 => DataType::decimal(20, 0).expect("decimal(20,0)"),
            ColumnType::Strings => {
                DataType::Array(Box::new(ArrayType::new(DataType::STRING, true)))
            }
            ColumnType::NonNullStrings => {
                DataType::Array(Box::new(ArrayType::new(DataType::STRING, false)))
            }
            ColumnType::Longs => DataType::Array(Box::new(ArrayType::new(DataType::LONG, false))),
            ColumnType::String => DataType::STRING,
            ColumnType::Boolean => DataType::BOOLEAN,
            ColumnType::Array(item) => {
                DataType::Array(Box::new(ArrayType::new(item.column().delta(), false)))
            }
            ColumnType::Struct(fields) => DataType::Struct(Box::new(
                StructType::try_new(
                    fields
                        .iter()
                        .map(|(name, ty)| StructField::new(*name, ty.column().delta(), false))
                        .collect::<Vec<_>>(),
                )
                .expect("unique ABI field names"),
            )),
            ColumnType::Timestamp => DataType::TIMESTAMP,
            ColumnType::Date => DataType::DATE,
        }
    }

    /// The Arrow type of the column in a data file, as `fireparq build`
    /// writes it and as delta-rs maps the Delta type.
    pub fn arrow(self) -> ArrowType {
        match self {
            ColumnType::Long => ArrowType::Int64,
            ColumnType::Integer => ArrowType::Int32,
            ColumnType::Decimal20 => ArrowType::Decimal128(20, 0),
            ColumnType::Strings => {
                ArrowType::List(Arc::new(Field::new("element", ArrowType::Utf8, true)))
            }
            ColumnType::NonNullStrings => {
                ArrowType::List(Arc::new(Field::new("element", ArrowType::Utf8, false)))
            }
            ColumnType::Longs => {
                ArrowType::List(Arc::new(Field::new("element", ArrowType::Int64, false)))
            }
            ColumnType::String => ArrowType::Utf8,
            ColumnType::Boolean => ArrowType::Boolean,
            ColumnType::Array(item) => ArrowType::List(Arc::new(Field::new(
                "element",
                item.column().arrow(),
                false,
            ))),
            ColumnType::Struct(fields) => ArrowType::Struct(
                fields
                    .iter()
                    .map(|(name, ty)| Field::new(*name, ty.column().arrow(), false))
                    .collect(),
            ),
            ColumnType::Timestamp => {
                ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            ColumnType::Date => ArrowType::Date32,
        }
    }
}

/// The tier a table belongs to: what one `fireparq derive <tier>` job
/// derives, and the table's `fireparq.derive.tier` property.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    /// Tables that need nothing but the raw lake and fixed rules.
    Core,
    /// One table per event of a protocol's contracts, each parameter a
    /// column (#762): fixed rules too, and no state.
    Protocols,
}

impl Tier {
    /// The job's name on the command line and the property's value.
    pub const fn label(self) -> &'static str {
        match self {
            Tier::Core => "core",
            Tier::Protocols => "protocols",
        }
    }
}

/// The block family of the lake a table is derived from: the lake's
/// `fireparq.blockType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    /// `--block-type evm`.
    Evm,
}

impl Family {
    /// The family as `fireparq build --block-type` and the lake's
    /// `fireparq.blockType` property name it.
    pub const fn label(self) -> &'static str {
        match self {
            Family::Evm => "evm",
        }
    }
}

/// One data column of a derived table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: &'static str,
    pub ty: ColumnType,
    pub nullable: bool,
    /// How a value is written, where the type does not say: `hex` for bytes
    /// held as text, the Solidity type of a number (`uint160`, `int24`).
    /// Empty when the type says it all, and for the core tier's columns,
    /// whose descriptions say it. For the schema reference only: no part of
    /// the table's shape.
    pub form: &'static str,
    /// The source field, as `<table>.<column>` or `Extended.<field>` for a
    /// field of an upstream balance projection.
    pub source: &'static str,
    /// What the column holds, for the schema reference.
    pub description: &'static str,
}

/// The columns that have a Bloom filter in whatever derived table holds
/// them as text: the same names `fireparq build` gives one in the raw
/// tables. [`TableSpec::bloom_columns`] is a table's own list.
pub const BLOOM_COLUMNS: [&str; 4] = ["tx_hash", "contract_address", "from", "to"];

/// File columns followed by the Delta partition. A block without a timestamp
/// still keeps the routing day assigned by its Raw writer.
pub(crate) fn delta_fields(columns: &[Column]) -> Vec<StructField> {
    columns
        .iter()
        .chain(std::iter::once(&PARTITION))
        .map(|column| StructField::new(column.name, column.ty.delta(), column.nullable))
        .collect()
}

pub(crate) fn file_schema(columns: &[Column]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(column.name, column.ty.arrow(), column.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// The name of every derived table's partition column.
pub const PARTITION_COLUMN: &str = "date";

/// The partition column of every derived table: the UTC day of the source
/// row, which is the source row's own partition. It is the last field of the
/// table's schema and no column of its data files.
pub const PARTITION: Column = Column {
    name: PARTITION_COLUMN,
    ty: ColumnType::Date,
    nullable: false,
    form: "",
    source: "the source row's `date` partition",
    description: "Partition column: the UTC date of the block time, the `date` partition of the \
                  source row. Stored in the Delta log (`partitionValues.date`) and the \
                  `date=YYYY-MM-DD` directory, not in the data files.",
};

/// A column of a source table, as a derivation reads it. A read checks that
/// the file holds it in exactly this type before it projects or filters by
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceColumn {
    pub name: &'static str,
    pub ty: ColumnType,
    /// Whether the raw lake declares it nullable. A NULL in a column that is
    /// not fails the date.
    pub nullable: bool,
}

impl SourceColumn {
    /// A column the raw lake declares NOT NULL.
    pub const fn required(name: &'static str, ty: ColumnType) -> Self {
        Self {
            name,
            ty,
            nullable: false,
        }
    }

    /// A column that may be NULL.
    pub const fn nullable(name: &'static str, ty: ColumnType) -> Self {
        Self {
            name,
            ty,
            nullable: true,
        }
    }
}

/// A table of the raw lake, and what a derivation reads of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceTable {
    /// The table's name: its directory below the source root.
    pub name: &'static str,
    /// The columns read, and so the read's projection.
    pub columns: &'static [SourceColumn],
    /// The logical key a derivation requires to increase strictly within
    /// each block. Raw maintenance separately preserves source array order.
    pub key: &'static [&'static str],
}

impl SourceTable {
    /// The read column named `name`.
    pub fn column(&self, name: &str) -> Option<&'static SourceColumn> {
        self.columns.iter().find(|column| column.name == name)
    }
}

/// The transactions of the raw lake as both tables join them: every derived
/// row carries its transaction's sender and recipient, exists only if the
/// transaction succeeded, and (for a root call of a version-3 block) takes
/// its ordinal from it. The join is `(block_num, index)`.
pub const TRANSACTIONS: SourceTable = SourceTable {
    name: "transactions",
    columns: &[
        SourceColumn::required("block_num", ColumnType::Long),
        SourceColumn::required("index", ColumnType::Long),
        SourceColumn::required("from", ColumnType::String),
        SourceColumn::required("to", ColumnType::String),
        SourceColumn::required("status", ColumnType::String),
        SourceColumn::required("begin_ordinal", ColumnType::Long),
    ],
    key: &["index"],
};

/// The status of a transaction whose effects were kept
/// (`TransactionTraceStatus.SUCCEEDED`). Rows are derived from no other.
pub const SUCCEEDED: &str = "SUCCEEDED";

/// One condition a read of the driver table applies before the rules see a
/// row: a comparison of one column with constants, cheap to evaluate and
/// selective. A NULL satisfies none of them.
///
/// It is data so that the read (`scan.rs`) knows no table, and so that a
/// later scan can serve several tables with the OR of their conditions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Predicate {
    /// A `string` column equal to `value`.
    Equals {
        column: &'static str,
        value: &'static str,
    },
    /// A `string` column equal to one of `values`.
    OneOf {
        column: &'static str,
        values: &'static [&'static str],
    },
    /// A `string` column different from `value`, compared as text.
    Differs {
        column: &'static str,
        value: &'static str,
    },
    /// A `boolean` column that is false.
    IsFalse { column: &'static str },
}

impl Predicate {
    /// The column the condition reads.
    pub const fn column(&self) -> &'static str {
        match *self {
            Predicate::Equals { column, .. }
            | Predicate::OneOf { column, .. }
            | Predicate::Differs { column, .. }
            | Predicate::IsFalse { column } => column,
        }
    }

    /// The type the condition reads its column as.
    pub const fn column_type(&self) -> ColumnType {
        match self {
            Predicate::Equals { .. } | Predicate::OneOf { .. } | Predicate::Differs { .. } => {
                ColumnType::String
            }
            Predicate::IsFalse { .. } => ColumnType::Boolean,
        }
    }

    /// The rows of `batch` that satisfy the condition: true or false for
    /// every row, false for a NULL. The column is taken by name.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray, ArrowError> {
        let rows = batch.num_rows();
        let mask = match *self {
            Predicate::Equals { column, value } => {
                let text = text_column(batch, column)?;
                BooleanBuffer::collect_bool(rows, |row| {
                    text.is_valid(row) && text.value(row) == value
                })
            }
            Predicate::OneOf { column, values } => {
                let text = text_column(batch, column)?;
                BooleanBuffer::collect_bool(rows, |row| {
                    text.is_valid(row) && values.contains(&text.value(row))
                })
            }
            Predicate::Differs { column, value } => {
                let text = text_column(batch, column)?;
                BooleanBuffer::collect_bool(rows, |row| {
                    text.is_valid(row) && text.value(row) != value
                })
            }
            Predicate::IsFalse { column } => {
                let flags = typed_column::<BooleanArray>(batch, column, ColumnType::Boolean)?;
                BooleanBuffer::collect_bool(rows, |row| flags.is_valid(row) && !flags.value(row))
            }
        };
        Ok(BooleanArray::new(mask, None))
    }
}

impl fmt::Display for Predicate {
    /// The condition as SQL, for the schema reference and the messages.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Predicate::Equals { column, value } => write!(f, "{column} = '{value}'"),
            Predicate::OneOf { column, values } => {
                let values: Vec<String> = values.iter().map(|value| format!("'{value}'")).collect();
                write!(f, "{column} IN ({})", values.join(", "))
            }
            Predicate::Differs { column, value } => write!(f, "{column} <> '{value}'"),
            Predicate::IsFalse { column } => write!(f, "NOT {column}"),
        }
    }
}

/// The column `name` of `batch` as a `T`, which must be the array type of
/// `ty`.
fn typed_column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    ty: ColumnType,
) -> Result<&'a T, ArrowError> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| ArrowError::SchemaError(format!("the batch has no column `{name}`")))?;
    array
        .as_any()
        .downcast_ref::<T>()
        .filter(|_| array.data_type() == &ty.arrow())
        .ok_or_else(|| {
            ArrowError::SchemaError(format!(
                "column `{name}` is {}, not {} (Delta `{}`)",
                array.data_type(),
                ty.arrow(),
                ty.delta_name()
            ))
        })
}

fn text_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, ArrowError> {
    typed_column(batch, name, ColumnType::String)
}

/// The code that derives a table's rows: which rules a [`Decoder`] runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Derivation {
    /// [`erc20_transfers`].
    Erc20Transfers,
    /// [`native_transfers`].
    NativeTransfers,
    /// End-of-block observations from the original Extended block.
    Erc20Balances,
    NativeBalances,
    /// [`event`]: the logs of one event, whose table this is.
    Event(&'static event::Event),
}

/// One derived table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableSpec {
    /// The table's name: its directory below the output root, its
    /// `fireparq.derive.table` property and its name in `--tables`.
    pub name: &'static str,
    /// The job that derives it.
    pub tier: Tier,
    /// The block family of the lake it is derived from.
    pub family: Family,
    /// The version of the rules that derive it; raised whenever the rows
    /// derived from the same source, or the table's columns, would differ.
    pub decoder_version: i64,
    /// What a row is, for the schema reference.
    pub description: &'static str,
    /// The columns that identify a row: unique in the table.
    pub key: &'static [&'static str],
    /// The data columns in order, which is the order of the table's schema
    /// and of its data files. The [`PARTITION`] column follows them in the
    /// schema and is in no file.
    pub columns: &'static [Column],
    /// The lake table that drives the scan. A block can produce multiple
    /// balance observations. A log or call produces at most one row.
    pub driver: SourceTable,
    /// What a read of the driver applies before the rules: a row that fails
    /// one of these is not a candidate. The rules apply the same conditions
    /// themselves, so the pushdown changes what is read, never what is
    /// derived.
    pub pushdown: &'static [Predicate],
    /// The transactions joined by `(block_num, tx_index)`. For balance
    /// projections the driver alone supplies the lake inputs.
    pub lookup: SourceTable,
    /// The rules in words, for the schema reference. A rule that rejects a
    /// candidate starts with its reason in backticks.
    pub rules: &'static [&'static str],
    /// The reasons a candidate is rejected for, in the order the rules are
    /// applied: the keys of a run's `rejected` counts.
    pub rejects: &'static [&'static str],
    /// The code behind the rules.
    pub derivation: Derivation,
}

impl TableSpec {
    /// Balance projections consume Extended traces, from raw v2 or a stream.
    pub fn needs_extended_stream(&self) -> bool {
        matches!(
            self.derivation,
            Derivation::Erc20Balances | Derivation::NativeBalances
        )
    }

    /// The data column named `name`.
    pub fn column(&self, name: &str) -> Option<&'static Column> {
        self.columns.iter().find(|column| column.name == name)
    }

    /// The columns a reader looks a row up by, each with a Bloom filter in
    /// every row group of the table's data files, in the table's order:
    /// those of [`BLOOM_COLUMNS`] the table holds as text, and in an event's
    /// table every `address` and `bytes32` parameter too (a pool's id, a
    /// token, a sender), which is what its rows are asked for by.
    ///
    /// They are no part of the table's shape or of its rows: a change here
    /// changes the files written from then on, and needs no decoder version.
    pub fn bloom_columns(&self) -> Vec<&'static str> {
        let looked_up = |column: &Column| match self.derivation {
            Derivation::Event(event) => event.params.iter().any(|param| {
                param.column == column.name
                    && matches!(param.ty, abi::AbiType::Address | abi::AbiType::Bytes32)
            }),
            Derivation::Erc20Transfers | Derivation::NativeTransfers => false,
            Derivation::Erc20Balances | Derivation::NativeBalances => column.name == "address",
        };
        self.columns
            .iter()
            .filter(|column| column.ty == ColumnType::String)
            .filter(|column| BLOOM_COLUMNS.contains(&column.name) || looked_up(column))
            .map(|column| column.name)
            .collect()
    }

    /// The source tables a run needs to derive the table: the driver, then
    /// the lookup.
    pub fn sources(&self) -> impl Iterator<Item = &SourceTable> {
        std::iter::once(&self.driver).chain((!self.needs_extended_stream()).then_some(&self.lookup))
    }

    /// The fields of the Delta table: the data columns, then the partition
    /// column.
    pub fn delta_fields(&self) -> Vec<StructField> {
        delta_fields(self.columns)
    }

    /// The Arrow schema of the table's data files: the data columns, without
    /// the partition column.
    pub fn file_schema(&self) -> SchemaRef {
        file_schema(self.columns)
    }

    /// The shape of the data columns: what an existing table's schema is
    /// compared with, and what the decoder version is pinned to.
    pub fn shape(&self) -> Vec<ColumnShape> {
        self.columns
            .iter()
            .map(|column| ColumnShape {
                name: column.name.to_owned(),
                ty: shape_type(&column.ty.delta()),
                nullable: column.nullable,
            })
            .collect()
    }

    /// The rows of a driver batch that pass every pushed-down condition: what
    /// the read keeps. The columns are taken by name.
    pub fn pushdown_mask(&self, batch: &RecordBatch) -> Result<BooleanArray, ArrowError> {
        let mut mask = BooleanArray::new(BooleanBuffer::new_set(batch.num_rows()), None);
        for predicate in self.pushdown {
            mask = and(&mask, &predicate.evaluate(batch)?)?;
        }
        Ok(mask)
    }
}

/// The shape of one column: its name, its Delta type's name and whether it
/// may be NULL. Two schemas are the same table when their shapes are equal,
/// column by column in order; field metadata and descriptions are not part
/// of it, so editing a description never makes a binary refuse its own
/// tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnShape {
    pub name: String,
    /// `long`, `string`, `timestamp`, `date`, or how the Delta protocol
    /// spells any other type.
    pub ty: String,
    pub nullable: bool,
}

impl fmt::Display for ColumnShape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let null = if self.nullable { "" } else { " NOT NULL" };
        write!(f, "{} {}{null}", self.name, self.ty)
    }
}

/// Delta's display omits nested nullability. A nullable array element or
/// struct field would otherwise pass the shape check on an existing root.
fn shape_type(ty: &DataType) -> String {
    let nested = |ty: &DataType, nullable| {
        let name = shape_type(ty);
        if nullable {
            format!("{name}?")
        } else {
            name
        }
    };
    match ty {
        DataType::Array(array) => format!(
            "array<{}>",
            nested(array.element_type(), array.contains_null())
        ),
        DataType::Struct(record) => {
            let fields = record
                .fields()
                .map(|field| {
                    format!(
                        "{}: {}",
                        field.name(),
                        nested(field.data_type(), field.is_nullable())
                    )
                })
                .collect::<Vec<_>>();
            format!("struct<{}>", fields.join(", "))
        }
        _ => ty.to_string(),
    }
}

/// The shape of a Delta schema's fields, in order: an existing table's, to
/// compare with [`TableSpec::shape`] (its data columns) and with
/// [`partition_shape`] (its partition column).
pub fn shape_of<'a>(fields: impl IntoIterator<Item = &'a StructField>) -> Vec<ColumnShape> {
    fields
        .into_iter()
        .map(|field| ColumnShape {
            name: field.name().clone(),
            ty: shape_type(field.data_type()),
            nullable: field.is_nullable(),
        })
        .collect()
}

/// The shape of the partition column, `date date NOT NULL`.
pub fn partition_shape() -> ColumnShape {
    ColumnShape {
        name: PARTITION.name.to_owned(),
        ty: PARTITION.ty.delta_name(),
        nullable: PARTITION.nullable,
    }
}

static CORE: [TableSpec; 4] = [
    erc20_transfers::SPEC,
    native_transfers::SPEC,
    balances::ERC20,
    balances::NATIVE,
];

/// The EVM core tier (`fireparq derive core`), in the order a run handles
/// its tables.
pub fn core() -> &'static [TableSpec] {
    &CORE
}

/// The EVM protocols tier, in the order of its events
/// ([`protocols::events`]).
pub fn protocols() -> &'static [TableSpec] {
    protocols::tables()
}

/// The tables of `tier`, in the order a run handles them.
pub fn tier(tier: Tier) -> &'static [TableSpec] {
    match tier {
        Tier::Core => core(),
        Tier::Protocols => protocols(),
    }
}

/// Every derived table: the core tier, then the protocols tier.
pub fn all() -> impl Iterator<Item = &'static TableSpec> {
    core().iter().chain(protocols())
}

/// The derived table named `name`, of whatever tier.
pub fn find(name: &str) -> Option<&'static TableSpec> {
    all().find(|table| table.name == name)
}
