use anyhow::{ensure, Context, Result};
use arrow::array::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int32Builder, Int64Builder, ListBuilder, StringBuilder, TimestampMillisecondBuilder,
    UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, TimeUnit};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Arc;

use crate::encode::{bytes_data_type, BytesColumn, EncodeBytes, EncodedBytes};

// ---------------------------------------------------------------------------
// Arrow builder memory estimation helpers
// ---------------------------------------------------------------------------

/// Estimate memory usage of a `UInt64Builder`.
pub fn est_u64(b: &UInt64Builder) -> usize {
    b.len() * 8
}

/// Estimate memory usage of a `UInt32Builder`.
pub fn est_u32(b: &UInt32Builder) -> usize {
    b.len() * 4
}

/// Estimate memory usage of an `Int64Builder`.
pub fn est_i64(b: &Int64Builder) -> usize {
    b.len() * 8
}

/// Estimate memory usage of a `TimestampMillisecondBuilder`.
pub fn est_ts_ms(b: &TimestampMillisecondBuilder) -> usize {
    b.len() * 8
}

/// Estimate memory usage of an `Int32Builder`.
pub fn est_i32(b: &Int32Builder) -> usize {
    b.len() * 4
}

/// Estimate memory usage of a `Date32Builder`.
pub fn est_date32(b: &Date32Builder) -> usize {
    b.len() * 4
}

/// Estimate memory usage of a `Float64Builder`.
pub fn est_f64(b: &Float64Builder) -> usize {
    b.len() * 8
}

/// Estimate memory usage of a `BooleanBuilder`.
pub fn est_bool(b: &BooleanBuilder) -> usize {
    (b.len() + 7) / 8
}

/// Estimate memory usage of a `Decimal128Builder` (16 bytes per value).
pub fn est_decimal128(b: &Decimal128Builder) -> usize {
    b.len() * 16
}

/// Estimate memory usage of a `StringBuilder` (offsets + values).
pub fn est_str(b: &StringBuilder) -> usize {
    b.values_slice().len() + (b.len() + 1) * 4
}

/// Estimate memory usage of an `Option<StringBuilder>`.
pub fn est_opt_str(b: &Option<StringBuilder>) -> usize {
    b.as_ref().map_or(0, est_str)
}

/// Estimate memory usage of a `BinaryBuilder` (offsets + values).
pub fn est_bin(b: &BinaryBuilder) -> usize {
    b.values_slice().len() + (b.len() + 1) * 4
}

/// Estimate memory usage of a `ListBuilder<StringBuilder>` (offsets + inner).
pub fn est_list_str(b: &mut ListBuilder<StringBuilder>) -> usize {
    (b.len() + 1) * 4 + est_str(b.values())
}

/// Estimate memory usage of a `ListBuilder<UInt64Builder>` (offsets + inner).
pub fn est_list_u64(b: &mut ListBuilder<UInt64Builder>) -> usize {
    (b.len() + 1) * 4 + est_u64(b.values())
}

/// Estimate memory usage of a `ListBuilder<BinaryBuilder>` (offsets + inner).
pub fn est_list_bin(b: &mut ListBuilder<BinaryBuilder>) -> usize {
    (b.len() + 1) * 4 + est_bin(b.values())
}

/// Canonical block identity from Firehose BlockMetadata.
/// Added to every output table for chain-agnostic identification.
#[derive(Debug, Clone, Default)]
pub struct BlockIdentity {
    pub block_num: u64,
    pub block_id: String,
    pub parent_num: u64,
    pub parent_id: String,
    pub lib_num: u64,
    /// Block time in whole unix seconds. Drives partition routing, the `date`
    /// column and the cursor's `last_timestamp`.
    pub timestamp: i64,
    /// Sub-second part of the block time in nanoseconds, as carried by the
    /// Firehose metadata `time` (0 when absent). Only the canonical
    /// `timestamp` column uses it, via [`BlockIdentity::timestamp_millis`].
    pub timestamp_nanos: i32,
    /// Fork step: None when final_blocks_only=true, Some("NEW"/"UNDO"/"FINAL") otherwise.
    pub fork_step: Option<String>,
}

impl BlockIdentity {
    /// Apply only after recording the original Firehose metadata for recovery.
    pub fn apply_evm_genesis_timestamp(&mut self) -> Result<()> {
        if self.timestamp == 0 {
            if let Some(seconds) = evm_genesis_timestamp(self.block_num, &self.block_id) {
                ensure!(
                    self.timestamp_nanos == 0,
                    "invalid fractional epoch timestamp for Ethereum genesis"
                );
                self.timestamp = seconds;
            }
        }
        Ok(())
    }

    /// Block time in unix milliseconds, for the canonical `timestamp` column.
    pub fn timestamp_millis(&self) -> Result<i64> {
        timestamp_millis(self.timestamp, self.timestamp_nanos)
    }
}

/// Ethereum mainnet's genesis has no clock. Match the original lake's
/// first timestamped block (block 1, 2015-07-30 15:26:28 UTC) even when
/// decoding block 0 alone. Identify the chain by hash, not endpoint alias.
pub fn evm_genesis_timestamp(number: u64, id: &str) -> Option<i64> {
    const ETHEREUM: &str = "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3";
    (number == 0
        && id
            .strip_prefix("0x")
            .unwrap_or(id)
            .eq_ignore_ascii_case(ETHEREUM))
    .then_some(1_438_269_988)
}

/// Validate unix seconds against the calendar range used by partition paths.
/// Negative timestamps are valid; out-of-range values are never mapped to epoch.
pub fn checked_timestamp(seconds: i64) -> Result<time::OffsetDateTime> {
    time::OffsetDateTime::from_unix_timestamp(seconds)
        .with_context(|| format!("invalid unix timestamp {seconds}"))
}

/// Combine unix seconds and a valid protobuf sub-second nanos part into unix
/// milliseconds. Reject malformed timestamps instead of clamping or saturating.
pub fn timestamp_millis(seconds: i64, nanos: i32) -> Result<i64> {
    checked_timestamp(seconds)?;
    ensure!(
        (0..1_000_000_000).contains(&nanos),
        "invalid timestamp nanos {nanos}: expected 0..1_000_000_000"
    );
    seconds
        .checked_mul(1_000)
        .and_then(|millis| millis.checked_add(i64::from(nanos / 1_000_000)))
        .context("timestamp exceeds Arrow millisecond range")
}

/// Arrow type of the canonical `timestamp` column and other block-time columns:
/// `Timestamp(Millisecond, UTC)`, written to Parquet as
/// `TIMESTAMP(MILLIS, isAdjustedToUTC=true)`. (Arrow `Timestamp(Second)` has no
/// Parquet logical type and reads back as a plain INT64 outside Arrow.)
pub fn timestamp_millis_utc_type() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC")))
}

/// Arrow type of the same columns in the Delta data files (#643):
/// `Timestamp(Microsecond, UTC)`, written as `TIMESTAMP(MICROS,
/// isAdjustedToUTC=true)`, the unit of a Delta `timestamp` column. The values
/// are the mapper's milliseconds × 1,000
/// ([`crate::delta::types`]).
pub fn timestamp_micros_utc_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

/// Convert a block timestamp expressed as UTC unix seconds into Arrow `Date32`
/// days since epoch.
pub fn date32_from_timestamp_seconds(timestamp_seconds: i64) -> Result<i32> {
    checked_timestamp(timestamp_seconds)?;
    timestamp_seconds
        .div_euclid(86_400)
        .try_into()
        .context("timestamp exceeds Arrow Date32 range")
}

/// Returns the 7 canonical identity fields to prepend to every schema.
/// Uses the given encoding to determine the data type of block_id/parent_id.
/// Pass `nullable_timestamps = true` for chains (e.g. Solana) where
/// `timestamp` and `date` may be null.
pub fn canonical_fields_with_encoding(encoding: &EncodeBytes) -> Vec<Field> {
    canonical_fields_with_encoding_nullable(encoding, false)
}

/// Returns the 7 canonical identity fields with nullable `timestamp` and `date`.
/// Use for Solana tables where `block_time` may be absent.
pub fn canonical_fields_with_nullable_timestamps(encoding: &EncodeBytes) -> Vec<Field> {
    canonical_fields_with_encoding_nullable(encoding, true)
}

fn canonical_fields_with_encoding_nullable(
    encoding: &EncodeBytes,
    nullable_timestamps: bool,
) -> Vec<Field> {
    let id_type = bytes_data_type(encoding);
    vec![
        Field::new("block_num", DataType::UInt64, false),
        Field::new("block_id", id_type.clone(), false),
        Field::new("parent_num", DataType::UInt64, false),
        Field::new("parent_id", id_type, false),
        Field::new("lib_num", DataType::UInt64, false),
        Field::new(
            "timestamp",
            timestamp_millis_utc_type(),
            nullable_timestamps,
        ),
        Field::new("date", DataType::Date32, nullable_timestamps),
    ]
}

/// Returns the 7 canonical identity fields (Utf8 block_id/parent_id).
/// Use `canonical_fields_with_encoding` when encoding matters.
pub fn canonical_fields() -> Vec<Field> {
    canonical_fields_with_encoding(&EncodeBytes::Hex)
}

/// Decode a hex block ID string to raw bytes.
pub fn decode_id_bytes(id: &str) -> Vec<u8> {
    let hex_str = id.strip_prefix("0x").unwrap_or(id);
    hex::decode(hex_str).unwrap_or_else(|_| id.as_bytes().to_vec())
}

/// The canonical identity columns of one block, with `block_id`/`parent_id`
/// already encoded and the `date` already derived.
///
/// Mappers prepare it once per block (see [`CanonicalBuilder::prepare`]) and
/// append it to every row of every table, instead of decoding and re-encoding the
/// ids on each row.
#[derive(Debug, Clone)]
pub struct PreparedIdentity {
    block_num: u64,
    parent_num: u64,
    lib_num: u64,
    /// Unix milliseconds; `None` writes a null `timestamp` and `date`.
    timestamp_millis: Option<i64>,
    date: Option<i32>,
    block_id: EncodedBytes,
    parent_id: EncodedBytes,
}

impl PreparedIdentity {
    /// Prepare `identity` with its Firehose metadata ids (hex strings, decoded by
    /// [`decode_id_bytes`]), encoded with `encoding`.
    pub fn new(identity: &BlockIdentity, encoding: &EncodeBytes) -> Result<Self> {
        Self::with_ids(
            identity,
            &decode_id_bytes(&identity.block_id),
            &decode_id_bytes(&identity.parent_id),
            encoding,
        )
    }

    /// Prepare `identity` with raw block and parent ids taken from the block
    /// itself, encoded with `encoding`.
    pub fn with_ids(
        identity: &BlockIdentity,
        block_id: &[u8],
        parent_id: &[u8],
        encoding: &EncodeBytes,
    ) -> Result<Self> {
        Ok(Self {
            block_num: identity.block_num,
            parent_num: identity.parent_num,
            lib_num: identity.lib_num,
            timestamp_millis: Some(identity.timestamp_millis()?),
            date: Some(date32_from_timestamp_seconds(identity.timestamp)?),
            block_id: EncodedBytes::new(block_id, encoding),
            parent_id: EncodedBytes::new(parent_id, encoding),
        })
    }

    /// Prepare `identity` with text block and parent ids, for chains whose
    /// Firehose block id is not a hash (HyperCore's is the decimal block
    /// number, SEC's the decimal window number). The text is written verbatim
    /// under every text encoding, never hex-decoded or re-encoded; under
    /// [`EncodeBytes::Binary`] the column holds its UTF-8 (ASCII) bytes.
    pub fn with_text_ids(
        identity: &BlockIdentity,
        block_id: &str,
        parent_id: &str,
        encoding: &EncodeBytes,
    ) -> Result<Self> {
        let text = |id: &str| match encoding {
            EncodeBytes::Binary => EncodedBytes::Binary(id.as_bytes().to_vec()),
            other => EncodedBytes::String(id.to_owned(), other.clone()),
        };
        Ok(Self {
            block_num: identity.block_num,
            parent_num: identity.parent_num,
            lib_num: identity.lib_num,
            timestamp_millis: Some(identity.timestamp_millis()?),
            date: Some(date32_from_timestamp_seconds(identity.timestamp)?),
            block_id: text(block_id),
            parent_id: text(parent_id),
        })
    }

    /// Replace the block time with an optional time in whole unix seconds. `None`
    /// (e.g. a Solana block without `block_time`) writes null `timestamp` and
    /// `date` values.
    pub fn with_timestamp_seconds(mut self, timestamp_seconds: Option<i64>) -> Result<Self> {
        self.timestamp_millis = timestamp_seconds
            .map(|seconds| timestamp_millis(seconds, 0))
            .transpose()?;
        self.date = timestamp_seconds
            .map(date32_from_timestamp_seconds)
            .transpose()?;
        Ok(self)
    }
}

/// Builder for canonical identity columns. Embed in each table builder.
pub struct CanonicalBuilder {
    pub block_num: UInt64Builder,
    block_id: BytesColumn,
    pub parent_num: UInt64Builder,
    parent_id: BytesColumn,
    pub lib_num: UInt64Builder,
    pub timestamp: TimestampMillisecondBuilder,
    pub date: Date32Builder,
}

impl CanonicalBuilder {
    pub fn new() -> Self {
        Self::with_encoding(&EncodeBytes::Hex)
    }

    /// Create a builder that encodes block_id/parent_id with the given strategy.
    pub fn with_encoding(encoding: &EncodeBytes) -> Self {
        Self {
            block_num: UInt64Builder::new(),
            block_id: BytesColumn::new(encoding),
            parent_num: UInt64Builder::new(),
            parent_id: BytesColumn::new(encoding),
            lib_num: UInt64Builder::new(),
            timestamp: TimestampMillisecondBuilder::new().with_timezone("UTC"),
            date: Date32Builder::new(),
        }
    }

    /// Prepare `identity`, with its Firehose metadata ids, in this builder's
    /// encoding. Every table of a mapper shares the canonical encoding, so the
    /// result can be appended to all of them.
    pub fn prepare(&self, identity: &BlockIdentity) -> Result<PreparedIdentity> {
        PreparedIdentity::new(identity, &self.block_id.encoding())
    }

    /// Prepare `identity` with raw block and parent ids taken from the block
    /// itself, in this builder's encoding.
    pub fn prepare_with_ids(
        &self,
        identity: &BlockIdentity,
        block_id: &[u8],
        parent_id: &[u8],
    ) -> Result<PreparedIdentity> {
        PreparedIdentity::with_ids(identity, block_id, parent_id, &self.block_id.encoding())
    }

    /// Prepare `identity` with text block and parent ids (see
    /// [`PreparedIdentity::with_text_ids`]), in this builder's encoding.
    pub fn prepare_with_text_ids(
        &self,
        identity: &BlockIdentity,
        block_id: &str,
        parent_id: &str,
    ) -> Result<PreparedIdentity> {
        PreparedIdentity::with_text_ids(identity, block_id, parent_id, &self.block_id.encoding())
    }

    /// Append one row.
    ///
    /// # Panics
    /// If `id` was prepared with a different encoding than this builder's.
    pub fn append(&mut self, id: &PreparedIdentity) {
        self.block_num.append_value(id.block_num);
        self.parent_num.append_value(id.parent_num);
        self.lib_num.append_value(id.lib_num);
        self.timestamp.append_option(id.timestamp_millis);
        self.date.append_option(id.date);
        self.block_id.append_encoded(&id.block_id);
        self.parent_id.append_encoded(&id.parent_id);
    }

    /// Finish all columns. The builders are re-created with the capacity the
    /// finished batch used, so the next batch of similar size does not regrow them.
    pub fn finish(&mut self) -> Vec<Arc<dyn arrow::array::Array>> {
        let rows = self.len();
        let columns: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(self.block_num.finish()),
            self.block_id.finish(),
            Arc::new(self.parent_num.finish()),
            self.parent_id.finish(),
            Arc::new(self.lib_num.finish()),
            Arc::new(self.timestamp.finish()),
            Arc::new(self.date.finish()),
        ];
        self.block_num = UInt64Builder::with_capacity(rows);
        self.parent_num = UInt64Builder::with_capacity(rows);
        self.lib_num = UInt64Builder::with_capacity(rows);
        self.timestamp = TimestampMillisecondBuilder::with_capacity(rows).with_timezone("UTC");
        self.date = Date32Builder::with_capacity(rows);
        columns
    }

    pub fn len(&self) -> usize {
        self.block_num.len()
    }

    /// Estimate in-memory byte usage of all canonical columns.
    pub fn estimated_bytes(&self) -> usize {
        est_u64(&self.block_num)
            + self.block_id.estimated_bytes()
            + est_u64(&self.parent_num)
            + self.parent_id.estimated_bytes()
            + est_u64(&self.lib_num)
            + est_ts_ms(&self.timestamp)
            + est_date32(&self.date)
    }
}

/// Convert a Firehose ForkStep integer to a human-readable string.
pub fn fork_step_name(step: i32) -> Option<&'static str> {
    match step {
        1 => Some("NEW"),
        2 => Some("UNDO"),
        3 => Some("FINAL"),
        _ => None,
    }
}

/// Name of the non-final `fork_step` column.
pub const FORK_STEP_COLUMN: &str = "fork_step";

/// Name of the non-final `stream_ordinal` column, which always directly
/// follows `fork_step`.
pub const STREAM_ORDINAL_COLUMN: &str = "stream_ordinal";

/// The stream event that produced a mapped block: its Firehose fork step and
/// its accepted-event ordinal.
///
/// Mappers write both, as the `fork_step` and `stream_ordinal` columns of every
/// row of every table, only when fork-step columns are included (non-final
/// streams, `--final-blocks-only=false`). Final-only schemas carry neither.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamEvent<'a> {
    /// `NEW`, `UNDO` or `FINAL`; `None` (an unrecognized step) is written as
    /// `UNKNOWN`.
    pub fork_step: Option<&'a str>,
    /// The protected ingestion session's accepted-event ordinal of the envelope
    /// (`AcceptedFrontier::receive`): strictly increasing in delivery order,
    /// continued from the durable checkpoint across reconnects and restarts,
    /// and identical for every row the envelope produces in every table.
    /// Dry runs, which write nothing, use 0.
    pub stream_ordinal: u64,
}

impl<'a> StreamEvent<'a> {
    pub const fn new(fork_step: Option<&'a str>, stream_ordinal: u64) -> Self {
        Self {
            fork_step,
            stream_ordinal,
        }
    }
}

/// Returns the fork_step field definition.
pub fn fork_step_field() -> Field {
    Field::new(FORK_STEP_COLUMN, DataType::Utf8, false)
}

/// Returns the stream_ordinal field definition. `UInt64`, like every block
/// number column, and never null.
pub fn stream_ordinal_field() -> Field {
    Field::new(STREAM_ORDINAL_COLUMN, DataType::UInt64, false)
}

/// Builder for the non-final event columns, `fork_step` and `stream_ordinal`.
pub struct ForkStepBuilder {
    fork_step: StringBuilder,
    stream_ordinal: UInt64Builder,
}

impl Default for ForkStepBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ForkStepBuilder {
    pub fn new() -> Self {
        Self {
            fork_step: StringBuilder::new(),
            stream_ordinal: UInt64Builder::new(),
        }
    }

    /// Append one row. A missing step is written as `UNKNOWN`.
    pub fn append(&mut self, event: StreamEvent<'_>) {
        self.fork_step
            .append_value(event.fork_step.unwrap_or("UNKNOWN"));
        self.stream_ordinal.append_value(event.stream_ordinal);
    }

    /// Push the finished `fork_step` and `stream_ordinal` columns, in that order.
    pub fn finish_into(&mut self, columns: &mut Vec<Arc<dyn arrow::array::Array>>) {
        columns.push(Arc::new(self.fork_step.finish()));
        columns.push(Arc::new(self.stream_ordinal.finish()));
    }

    pub fn len(&self) -> usize {
        self.fork_step.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Estimate in-memory byte usage of both columns.
    pub fn estimated_bytes(&self) -> usize {
        est_str(&self.fork_step) + est_u64(&self.stream_ordinal)
    }
}

/// Append the `fork_step` and `stream_ordinal` fields to a table schema when
/// fork steps are included (non-final streams). They follow each table's
/// original columns; columns added later may be pushed after them, so they are
/// not always last, but `stream_ordinal` always directly follows `fork_step`.
pub fn push_fork_step_field(fields: &mut Vec<Field>, include: bool) {
    if include {
        fields.push(fork_step_field());
        fields.push(stream_ordinal_field());
    }
}

/// Optional non-final event column builder: present only when fork steps are included.
pub fn fork_step_builder(include: bool) -> Option<ForkStepBuilder> {
    include.then(ForkStepBuilder::new)
}

/// Append one row to the optional `fork_step` and `stream_ordinal` columns.
/// A missing step is written as `UNKNOWN`.
pub fn append_fork_step(builder: &mut Option<ForkStepBuilder>, event: StreamEvent<'_>) {
    if let Some(builder) = builder {
        builder.append(event);
    }
}

/// Finish the optional `fork_step` and `stream_ordinal` columns after the
/// table's other columns.
pub fn finish_fork_step(
    builder: &mut Option<ForkStepBuilder>,
    columns: &mut Vec<Arc<dyn arrow::array::Array>>,
) {
    if let Some(builder) = builder {
        builder.finish_into(columns);
    }
}

/// Estimate memory usage of the optional non-final event columns.
pub fn est_fork_step(builder: &Option<ForkStepBuilder>) -> usize {
    builder.as_ref().map_or(0, ForkStepBuilder::estimated_bytes)
}

/// Arrow type of enum-backed label columns: dictionary-encoded `Utf8`
/// (`Dictionary(Int32, Utf8)`), per the Parquet enum convention in
/// `docs/repo-navigation.md`.
pub fn enum_data_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

/// Buffer estimate for an enum dictionary column with `len` rows. Largest-table
/// tracking only needs a cheap relative estimate: the dictionary of protobuf
/// labels is small and fixed, so the per-row `Int32` keys dominate.
pub fn estimated_dictionary_index_bytes(len: usize) -> usize {
    len * std::mem::size_of::<i32>()
}

/// A protobuf enum label without its generated prefix (for example
/// `TRX_TYPE_`), or the label unchanged when it has no such prefix.
pub fn strip_enum_prefix(name: &'static str, prefix: &str) -> &'static str {
    name.strip_prefix(prefix).unwrap_or(name)
}

/// Trait for mapping raw protobuf block bytes into Arrow RecordBatches.
pub trait BlockMapper {
    /// Map raw protobuf bytes (from Any.value) into internal builders.
    /// Returns the number of transactions mapped for the block. `fork_step`
    /// is the stream event that delivered it; its step and ordinal are written
    /// to every row only when the mapper includes fork-step columns.
    fn map_block(
        &mut self,
        block_bytes: &[u8],
        identity: &BlockIdentity,
        fork_step: StreamEvent<'_>,
    ) -> anyhow::Result<u64>;

    /// Map an owned protobuf buffer. Chain implementations can retain shared byte
    /// slices during decoding; the default preserves external mapper compatibility.
    fn map_block_bytes(
        &mut self,
        block_bytes: bytes::Bytes,
        identity: &BlockIdentity,
        fork_step: StreamEvent<'_>,
    ) -> anyhow::Result<u64> {
        self.map_block(block_bytes.as_ref(), identity, fork_step)
    }

    /// Flush all buffered data into RecordBatches.
    fn flush(&mut self) -> anyhow::Result<HashMap<String, RecordBatch>>;

    /// Get current max rows across all tables.
    fn max_table_rows(&self) -> usize;

    /// Get total rows across all tables (sum).
    fn total_rows(&self) -> usize;

    /// Current logical buffer estimates per table. These count populated values,
    /// not allocator capacity, decoder memory or Parquet encoding workspace.
    fn table_estimates(&mut self) -> Vec<(&str, usize)>;

    /// Return the largest per-table estimate for compressed file-size prediction.
    fn largest_table(&mut self) -> (&str, usize) {
        self.table_estimates()
            .into_iter()
            .max_by_key(|&(_, bytes)| bytes)
            .unwrap_or(("", 0))
    }

    /// Estimate the in-memory byte usage of the largest single table.
    fn estimated_bytes(&mut self) -> usize {
        self.largest_table().1
    }

    /// Get table names.
    fn table_names(&self) -> Vec<&str>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, Date32Array, TimestampMillisecondArray, UInt64Array};
    use arrow::record_batch::RecordBatch;
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{LogicalType, TimeUnit as ParquetTimeUnit};

    #[test]
    fn only_untimed_ethereum_genesis_gets_the_lake_clock() {
        let id = "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3";
        let mut block = BlockIdentity {
            block_id: id.to_uppercase(),
            ..Default::default()
        };
        block.apply_evm_genesis_timestamp().unwrap();
        assert_eq!(block.timestamp, 1_438_269_988);
        block.timestamp = 17;
        block.apply_evm_genesis_timestamp().unwrap();
        assert_eq!(block.timestamp, 17);
        block.timestamp = 0;
        block.timestamp_nanos = 1;
        assert!(block.apply_evm_genesis_timestamp().is_err());
        assert_eq!((block.timestamp, block.timestamp_nanos), (0, 1));
        assert_eq!(evm_genesis_timestamp(1, id), None);
        assert_eq!(evm_genesis_timestamp(0, &"a".repeat(64)), None);
    }

    /// Write one canonical-identity batch to an in-memory Parquet file.
    fn canonical_parquet_bytes(timestamp_millis: i64) -> Bytes {
        let schema = Arc::new(arrow::datatypes::Schema::new(
            canonical_fields_with_nullable_timestamps(&EncodeBytes::Binary),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt64Array::from(vec![42_u64])),
                Arc::new(BinaryArray::from(vec![b"block-id".as_slice()])),
                Arc::new(UInt64Array::from(vec![41_u64])),
                Arc::new(BinaryArray::from(vec![b"parent-id".as_slice()])),
                Arc::new(UInt64Array::from(vec![40_u64])),
                Arc::new(
                    TimestampMillisecondArray::from(vec![timestamp_millis]).with_timezone("UTC"),
                ),
                Arc::new(Date32Array::from(vec![date32_from_timestamp_seconds(
                    timestamp_millis.div_euclid(1_000),
                )
                .unwrap()])),
            ],
        )
        .expect("record batch should build");

        let mut parquet_bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_bytes, Arc::clone(&schema), None).expect("writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");
        Bytes::from(parquet_bytes)
    }

    #[test]
    fn test_timestamp_millis_combines_seconds_and_nanos() {
        assert_eq!(
            timestamp_millis(1_700_000_000, 0).unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            timestamp_millis(1_700_000_000, 500_000_000).unwrap(),
            1_700_000_000_500
        );
        assert_eq!(
            timestamp_millis(1_700_000_000, 999_999_999).unwrap(),
            1_700_000_000_999
        );
        assert!(timestamp_millis(1_700_000_000, -1).is_err());
        assert!(timestamp_millis(1_700_000_000, 2_000_000_000).is_err());
    }

    #[test]
    fn test_date32_from_timestamp_seconds_uses_utc_days() {
        assert_eq!(date32_from_timestamp_seconds(0).unwrap(), 0);
        assert_eq!(date32_from_timestamp_seconds(86_399).unwrap(), 0);
        assert_eq!(date32_from_timestamp_seconds(86_400).unwrap(), 1);
        assert_eq!(date32_from_timestamp_seconds(-1).unwrap(), -1);
    }

    #[test]
    fn timestamp_conversion_accepts_calendar_endpoints_and_rejects_the_next_second() {
        // Calendar range provided by time without its large-dates feature.
        for seconds in [-377_705_116_800_i64, 253_402_300_799] {
            assert_eq!(
                timestamp_millis(seconds, 999_999_999).unwrap(),
                seconds * 1000 + 999
            );
            assert_eq!(
                i64::from(date32_from_timestamp_seconds(seconds).unwrap()),
                seconds.div_euclid(86_400)
            );
        }
        for seconds in [-377_705_116_801_i64, 253_402_300_800] {
            assert!(timestamp_millis(seconds, 0).is_err());
            assert!(date32_from_timestamp_seconds(seconds).is_err());
        }
    }

    #[test]
    fn invalid_times_fail_before_canonical_builder_mutation() {
        let mut builder = CanonicalBuilder::new();
        let valid = builder
            .prepare(&BlockIdentity {
                timestamp: -1,
                timestamp_nanos: 500_000_000,
                ..Default::default()
            })
            .unwrap();
        builder.append(&valid);
        for timestamp in [i64::MIN, i64::MAX, 1_700_000_000_000] {
            assert!(date32_from_timestamp_seconds(timestamp).is_err());
            assert!(timestamp_millis(timestamp, 0).is_err());
            assert!(builder
                .prepare(&BlockIdentity {
                    timestamp,
                    ..Default::default()
                })
                .is_err());
            assert!(valid
                .clone()
                .with_timestamp_seconds(Some(timestamp))
                .is_err());
        }
        for timestamp_nanos in [-1, 1_000_000_000, i32::MAX] {
            assert!(builder
                .prepare(&BlockIdentity {
                    timestamp_nanos,
                    ..Default::default()
                })
                .is_err());
        }
        let columns = builder.finish();
        assert_eq!(columns[0].len(), 1);
        assert_eq!(
            columns[5]
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(0),
            -500
        );
        assert_eq!(
            columns[6]
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(0),
            -1
        );
    }

    #[test]
    fn shared_fork_step_helpers_keep_the_per_mapper_contract() {
        let mut fields = vec![Field::new("block_num", DataType::UInt64, false)];
        push_fork_step_field(&mut fields, false);
        assert_eq!(fields.len(), 1);
        push_fork_step_field(&mut fields, true);
        assert_eq!(fields[1..], [fork_step_field(), stream_ordinal_field()]);
        assert_eq!(
            (fields[2].name().as_str(), fields[2].data_type()),
            (STREAM_ORDINAL_COLUMN, &DataType::UInt64)
        );
        assert!(!fields[2].is_nullable());

        let mut absent = fork_step_builder(false);
        assert!(absent.is_none());
        append_fork_step(&mut absent, StreamEvent::new(Some("NEW"), 1));
        let mut columns = Vec::new();
        finish_fork_step(&mut absent, &mut columns);
        assert!(columns.is_empty());
        assert_eq!(est_fork_step(&absent), 0);

        let mut present = fork_step_builder(true);
        append_fork_step(&mut present, StreamEvent::new(Some("UNDO"), 7));
        append_fork_step(&mut present, StreamEvent::new(None, 9));
        assert_eq!(est_fork_step(&present), "UNDOUNKNOWN".len() + 3 * 4 + 2 * 8);
        finish_fork_step(&mut present, &mut columns);
        let values = columns[0]
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("fork_step is Utf8");
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some("UNDO"), Some("UNKNOWN")]
        );
        let ordinals = columns[1]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("stream_ordinal is UInt64");
        assert_eq!(ordinals.values(), &[7, 9]);
        assert_eq!(arrow::array::Array::null_count(ordinals), 0);
        // The builder is reusable after finish, like the per-mapper copies.
        append_fork_step(&mut present, StreamEvent::new(Some("FINAL"), 10));
        assert_eq!(present.as_ref().map(ForkStepBuilder::len), Some(1));
    }

    #[test]
    fn shared_enum_helpers_keep_the_per_mapper_contract() {
        assert_eq!(
            enum_data_type(),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(estimated_dictionary_index_bytes(0), 0);
        assert_eq!(estimated_dictionary_index_bytes(3), 12);
        assert_eq!(strip_enum_prefix("TRX_TYPE_LEGACY", "TRX_TYPE_"), "LEGACY");
        assert_eq!(strip_enum_prefix("LEGACY", "TRX_TYPE_"), "LEGACY");
    }

    #[test]
    fn test_canonical_fields_include_date32() {
        let fields = canonical_fields();
        let date_field = fields
            .iter()
            .find(|field| field.name() == "date")
            .expect("date field should be present");

        assert_eq!(date_field.data_type(), &DataType::Date32);
        assert!(!date_field.is_nullable());
    }

    #[test]
    fn test_canonical_builder_derives_date_column_from_timestamp() {
        let mut builder = CanonicalBuilder::new();
        let identity = builder
            .prepare(&BlockIdentity {
                block_num: 42,
                block_id: "aa".to_string(),
                parent_num: 41,
                parent_id: "bb".to_string(),
                lib_num: 40,
                timestamp: 1_700_000_000,
                timestamp_nanos: 0,
                fork_step: None,
            })
            .unwrap();
        builder.append(&identity);

        let columns = builder.finish();
        let date_array = columns[6]
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date column should be Date32");

        assert_eq!(
            date_array.value(0),
            date32_from_timestamp_seconds(1_700_000_000).unwrap()
        );
    }

    #[test]
    fn test_canonical_fields_with_nullable_timestamps_are_nullable() {
        let fields = canonical_fields_with_nullable_timestamps(&EncodeBytes::Hex);
        let ts_field = fields.iter().find(|f| f.name() == "timestamp").unwrap();
        let date_field = fields.iter().find(|f| f.name() == "date").unwrap();
        assert!(ts_field.is_nullable());
        assert!(date_field.is_nullable());
    }

    #[test]
    fn test_prepared_identity_without_timestamp_writes_null_timestamp_and_date() {
        use arrow::array::Array;
        let mut builder = CanonicalBuilder::new();
        let identity = builder
            .prepare(&BlockIdentity {
                block_num: 100,
                block_id: "cc".to_string(),
                parent_num: 99,
                parent_id: "dd".to_string(),
                lib_num: 98,
                timestamp: 0,
                timestamp_nanos: 0,
                fork_step: None,
            })
            .unwrap()
            .with_timestamp_seconds(None)
            .unwrap();
        builder.append(&identity);

        let columns = builder.finish();
        let ts_array = columns[5]
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column should be TimestampMillisecondArray");
        let date_array = columns[6]
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date column should be Date32");

        assert!(ts_array.is_null(0), "timestamp should be null");
        assert!(date_array.is_null(0), "date should be null");
    }

    #[test]
    fn test_prepared_identity_with_timestamp_seconds_writes_millis() {
        let mut builder = CanonicalBuilder::new();
        let identity = builder
            .prepare(&BlockIdentity {
                timestamp: 1,
                timestamp_nanos: 500_000_000,
                ..BlockIdentity::default()
            })
            .unwrap()
            .with_timestamp_seconds(Some(1_700_000_000))
            .unwrap();
        builder.append(&identity);

        let columns = builder.finish();
        let ts_array = columns[5]
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column should be TimestampMillisecondArray");
        let date_array = columns[6]
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date column should be Date32");
        assert_eq!(ts_array.value(0), 1_700_000_000_000);
        assert_eq!(
            date_array.value(0),
            date32_from_timestamp_seconds(1_700_000_000).unwrap()
        );
    }

    #[test]
    fn test_nullable_canonical_timestamp_and_date_stay_optional_in_parquet() {
        let parquet_bytes = canonical_parquet_bytes(1_700_000_000_000);

        let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes).expect("reader");
        let roundtrip_schema = builder.schema();
        let parquet_schema = builder.parquet_schema().root_schema();

        let timestamp_field = roundtrip_schema
            .field_with_name("timestamp")
            .expect("timestamp field should exist after roundtrip");
        let date_field = roundtrip_schema
            .field_with_name("date")
            .expect("date field should exist after roundtrip");
        assert!(timestamp_field.is_nullable());
        assert!(date_field.is_nullable());

        let parquet_timestamp = parquet_schema
            .get_fields()
            .iter()
            .find(|field| field.name() == "timestamp")
            .expect("timestamp field should exist in parquet schema");
        let parquet_date = parquet_schema
            .get_fields()
            .iter()
            .find(|field| field.name() == "date")
            .expect("date field should exist in parquet schema");
        assert!(
            parquet_timestamp.is_optional(),
            "parquet timestamp field should stay optional even without null values"
        );
        assert!(
            parquet_date.is_optional(),
            "parquet date field should stay optional even without null values"
        );
    }

    #[test]
    fn test_canonical_builder_keeps_sub_second_precision_and_second_based_date() {
        // 2023-11-14T23:59:59.500Z: the timestamp keeps the 500 ms, the date
        // stays on the UTC day of the whole second.
        let mut builder = CanonicalBuilder::new();
        let identity = builder
            .prepare(&BlockIdentity {
                timestamp: 1_700_006_399,
                timestamp_nanos: 500_000_000,
                ..BlockIdentity::default()
            })
            .unwrap();
        builder.append(&identity);

        let columns = builder.finish();
        let timestamps = columns[5]
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column should be TimestampMillisecondArray");
        let dates = columns[6]
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date column should be Date32");
        assert_eq!(timestamps.value(0), 1_700_006_399_500);
        assert_eq!(
            dates.value(0),
            date32_from_timestamp_seconds(1_700_006_399).unwrap()
        );
    }

    #[test]
    fn test_canonical_timestamp_has_parquet_timestamp_millis_utc_logical_type() {
        let parquet_bytes = canonical_parquet_bytes(1_700_000_000_500);

        // What non-Arrow readers (DuckDB, Spark, Trino, ClickHouse) see.
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(parquet_bytes.clone()).expect("reader");
        let descr = builder.parquet_schema();
        let column = (0..descr.num_columns())
            .map(|i| descr.column(i))
            .find(|column| column.name() == "timestamp")
            .expect("timestamp column in parquet schema");
        assert_eq!(
            column.logical_type_ref(),
            Some(&LogicalType::timestamp(true, ParquetTimeUnit::MILLIS))
        );

        // The Arrow type is recoverable from the Parquet type alone, without the
        // embedded Arrow schema.
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(parquet_bytes, options)
            .expect("reader without arrow metadata");
        let field = builder
            .schema()
            .field_with_name("timestamp")
            .expect("timestamp field")
            .clone();
        assert_eq!(field.data_type(), &timestamp_millis_utc_type());

        let batch = builder.build().unwrap().next().unwrap().unwrap();
        let values = batch
            .column_by_name("timestamp")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column should be TimestampMillisecondArray");
        assert_eq!(values.value(0), 1_700_000_000_500);
    }

    /// The per-row path used before prepared identities: decode the metadata
    /// ids on every row and let each `BytesColumn` encode them again.
    fn legacy_append_ids(
        block_ids: &mut BytesColumn,
        parent_ids: &mut BytesColumn,
        id: &BlockIdentity,
    ) {
        block_ids.append_value(&decode_id_bytes(&id.block_id));
        parent_ids.append_value(&decode_id_bytes(&id.parent_id));
    }

    fn all_encodings() -> [EncodeBytes; 4] {
        [
            EncodeBytes::Binary,
            EncodeBytes::Hex,
            EncodeBytes::HexNoPrefix,
            EncodeBytes::Base58,
        ]
    }

    #[test]
    fn test_prepared_identity_ids_match_the_per_row_decode_and_encode_path() {
        let identities = [
            // 0x-prefixed hex (EVM-style metadata), plain hex (Antelope-style),
            // a non-hex id (kept as its UTF-8 bytes), a 21-byte id, and empty ids.
            (
                "0x".to_string() + &"ab".repeat(32),
                "0x".to_string() + &"cd".repeat(32),
            ),
            ("12".repeat(32), "34".repeat(32)),
            (
                "firehose-envelope-id".to_string(),
                "not hex either".to_string(),
            ),
            (
                "41".to_string() + &"aa".repeat(20),
                "41".to_string() + &"bb".repeat(20),
            ),
            (String::new(), String::new()),
        ];

        for encoding in all_encodings() {
            let mut builder = CanonicalBuilder::with_encoding(&encoding);
            let mut block_ids = BytesColumn::new(&encoding);
            let mut parent_ids = BytesColumn::new(&encoding);
            for (block_id, parent_id) in &identities {
                let identity = BlockIdentity {
                    block_id: block_id.clone(),
                    parent_id: parent_id.clone(),
                    ..BlockIdentity::default()
                };
                let prepared = builder.prepare(&identity).unwrap();
                for _ in 0..3 {
                    builder.append(&prepared);
                    legacy_append_ids(&mut block_ids, &mut parent_ids, &identity);
                }
            }

            let columns = builder.finish();
            assert_eq!(
                columns[1].to_data(),
                block_ids.finish().to_data(),
                "block_id with {encoding:?}"
            );
            assert_eq!(
                columns[3].to_data(),
                parent_ids.finish().to_data(),
                "parent_id with {encoding:?}"
            );
        }
    }

    #[test]
    fn test_prepare_with_ids_matches_hex_round_trip_of_raw_ids() {
        // The per-chain helpers used to hex-encode raw ids into BlockIdentity and
        // decode them again on every row.
        let raw_ids: [&[u8]; 3] = [&[0xab; 32], &[0x01, 0x02, 0x03], &[]];
        for encoding in all_encodings() {
            let mut builder = CanonicalBuilder::with_encoding(&encoding);
            let mut block_ids = BytesColumn::new(&encoding);
            let mut parent_ids = BytesColumn::new(&encoding);
            for raw in raw_ids {
                let identity = BlockIdentity {
                    block_id: crate::encode::encode_hex(raw),
                    parent_id: crate::encode::encode_hex_no_prefix(raw),
                    ..BlockIdentity::default()
                };
                let prepared = builder
                    .prepare_with_ids(&BlockIdentity::default(), raw, raw)
                    .unwrap();
                builder.append(&prepared);
                legacy_append_ids(&mut block_ids, &mut parent_ids, &identity);
            }

            let columns = builder.finish();
            assert_eq!(
                columns[1].to_data(),
                block_ids.finish().to_data(),
                "{encoding:?}"
            );
            assert_eq!(
                columns[3].to_data(),
                parent_ids.finish().to_data(),
                "{encoding:?}"
            );
        }
    }

    /// Text ids (HyperCore's decimal block numbers) are written verbatim under
    /// every text encoding, never hex-decoded or re-encoded, and as their ASCII
    /// bytes under `Binary`; the odd-length `846000000` and the even-length,
    /// valid-hex `1174085339` behave alike.
    #[test]
    fn test_prepare_with_text_ids_writes_the_text_verbatim() {
        use arrow::array::{Array, StringArray};
        let identity = BlockIdentity {
            block_num: 1_174_085_339,
            parent_num: 1_174_085_338,
            lib_num: 1_174_085_338,
            timestamp: 1_791_307_636,
            timestamp_nanos: 123_456_789,
            ..BlockIdentity::default()
        };
        for (block_id, parent_id) in [("1174085339", "1174085338"), ("846000000", "845999999")] {
            for encoding in all_encodings() {
                let mut builder = CanonicalBuilder::with_encoding(&encoding);
                let prepared = builder
                    .prepare_with_text_ids(&identity, block_id, parent_id)
                    .unwrap();
                builder.append(&prepared);
                let columns = builder.finish();
                for (column, expected) in [(&columns[1], block_id), (&columns[3], parent_id)] {
                    match encoding {
                        EncodeBytes::Binary => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<BinaryArray>()
                                .unwrap()
                                .value(0),
                            expected.as_bytes(),
                            "{encoding:?}"
                        ),
                        _ => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(0),
                            expected,
                            "{encoding:?}"
                        ),
                    }
                    assert_eq!(column.null_count(), 0);
                }
                assert_eq!(
                    columns[5]
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(0),
                    1_791_307_636_123
                );
            }
        }
        // Malformed identity times are refused like every other path.
        assert!(PreparedIdentity::with_text_ids(
            &BlockIdentity {
                timestamp_nanos: 1_000_000_000,
                ..identity.clone()
            },
            "1",
            "0",
            &EncodeBytes::Hex
        )
        .is_err());
    }

    #[test]
    fn test_est_decimal128_counts_sixteen_bytes_per_value() {
        let mut builder = Decimal128Builder::new()
            .with_precision_and_scale(38, 10)
            .unwrap();
        assert_eq!(est_decimal128(&builder), 0);
        builder.append_value(1);
        builder.append_null();
        assert_eq!(est_decimal128(&builder), 32);
    }

    #[test]
    fn test_prepare_with_text_ids_writes_text_ids_verbatim() {
        use arrow::array::{Array, StringArray};
        let identity = BlockIdentity {
            block_num: 2_984_687,
            block_id: "2984687".to_string(),
            parent_num: 2_984_686,
            parent_id: "2984686".to_string(),
            lib_num: 2_984_686,
            timestamp: 1_790_812_200,
            timestamp_nanos: 0,
            fork_step: None,
        };
        for encoding in all_encodings() {
            let mut builder = CanonicalBuilder::with_encoding(&encoding);
            let prepared = builder
                .prepare_with_text_ids(&identity, &identity.block_id, &identity.parent_id)
                .unwrap();
            builder.append(&prepared);
            let columns = builder.finish();
            match encoding {
                EncodeBytes::Binary => {
                    let ids = columns[1].as_any().downcast_ref::<BinaryArray>().unwrap();
                    let parents = columns[3].as_any().downcast_ref::<BinaryArray>().unwrap();
                    assert_eq!(ids.value(0), b"2984687");
                    assert_eq!(parents.value(0), b"2984686");
                }
                _ => {
                    let ids = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
                    let parents = columns[3].as_any().downcast_ref::<StringArray>().unwrap();
                    assert_eq!(ids.value(0), "2984687", "{encoding:?}");
                    assert_eq!(parents.value(0), "2984686", "{encoding:?}");
                }
            }
            let dates = columns[6].as_any().downcast_ref::<Date32Array>().unwrap();
            assert_eq!(dates.value(0), 20_726);
            assert_eq!(columns[0].len(), 1);
        }

        // Invalid identity times fail exactly like the other prepare paths.
        let bad_seconds = BlockIdentity {
            timestamp: i64::MAX,
            ..identity.clone()
        };
        assert!(CanonicalBuilder::new()
            .prepare_with_text_ids(&bad_seconds, "1", "0")
            .is_err());
        let bad_nanos = BlockIdentity {
            timestamp_nanos: 1_000_000_000,
            ..identity
        };
        assert!(CanonicalBuilder::new()
            .prepare_with_text_ids(&bad_nanos, "1", "0")
            .is_err());
    }

    #[test]
    #[should_panic(expected = "does not match the column encoding")]
    fn test_append_rejects_identity_prepared_with_another_encoding() {
        let identity =
            PreparedIdentity::new(&BlockIdentity::default(), &EncodeBytes::Base58).unwrap();
        CanonicalBuilder::with_encoding(&EncodeBytes::Hex).append(&identity);
    }

    /// Per-row cost of the canonical identity columns, legacy path vs prepared.
    /// `cargo test --release -p firehose-parquet --lib bench_canonical_identity -- --ignored --nocapture`
    #[test]
    #[ignore = "benchmark"]
    fn bench_canonical_identity_per_row() {
        use std::hint::black_box;
        use std::time::Instant;

        const ROWS: usize = 1_000_000;
        let identity = BlockIdentity {
            block_num: 300_000_000,
            block_id: "0x".to_string() + &"ab".repeat(32),
            parent_num: 299_999_999,
            parent_id: "0x".to_string() + &"cd".repeat(32),
            lib_num: 299_999_968,
            timestamp: 1_700_000_000,
            timestamp_nanos: 500_000_000,
            fork_step: None,
        };

        for encoding in [EncodeBytes::Binary, EncodeBytes::Hex, EncodeBytes::Base58] {
            // Legacy: what `CanonicalBuilder::append(&BlockIdentity)` did per row.
            let mut block_num = UInt64Builder::with_capacity(ROWS);
            let mut parent_num = UInt64Builder::with_capacity(ROWS);
            let mut lib_num = UInt64Builder::with_capacity(ROWS);
            let mut timestamp = TimestampMillisecondBuilder::with_capacity(ROWS);
            let mut date = Date32Builder::with_capacity(ROWS);
            let mut block_ids = BytesColumn::new(&encoding);
            let mut parent_ids = BytesColumn::new(&encoding);
            let start = Instant::now();
            for _ in 0..ROWS {
                let id = black_box(&identity);
                block_num.append_value(id.block_num);
                parent_num.append_value(id.parent_num);
                lib_num.append_value(id.lib_num);
                timestamp.append_value(id.timestamp_millis().unwrap());
                date.append_value(date32_from_timestamp_seconds(id.timestamp).unwrap());
                legacy_append_ids(&mut block_ids, &mut parent_ids, id);
            }
            let legacy = start.elapsed();
            black_box((block_ids.finish(), parent_ids.finish()));

            let mut builder = CanonicalBuilder::with_encoding(&encoding);
            let start = Instant::now();
            let prepared = builder.prepare(black_box(&identity)).unwrap();
            for _ in 0..ROWS {
                builder.append(black_box(&prepared));
            }
            let fast = start.elapsed();
            black_box(builder.finish());

            println!(
                "{encoding:?}: legacy {:.0} ns/row, prepared {:.1} ns/row ({:.0}x)",
                legacy.as_nanos() as f64 / ROWS as f64,
                fast.as_nanos() as f64 / ROWS as f64,
                legacy.as_secs_f64() / fast.as_secs_f64()
            );
        }
    }
}
