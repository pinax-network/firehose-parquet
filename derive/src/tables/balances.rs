//! End-of-block balance observations from the original Extended protobuf.
//!
//! The lake's `blocks` row binds the input to the exact block and time.
//! The pinned upstream projections resolve persistence and inference from
//! the complete traces, including data absent from the lake's flat tables.

use std::sync::Arc;

use deltalake_core::arrow::array::{
    ArrayRef, Int64Array, RecordBatch, StringArray, StringBuilder, TimestampMicrosecondArray,
};
use firehose_parquet::traits::timestamp_millis;

use super::{Column, ColumnType, Derivation, Family, SourceColumn, SourceTable, TableSpec, Tier};

/// One row per block. The projection needs no transaction lookup.
pub(crate) const BLOCKS: SourceTable = SourceTable {
    name: "blocks",
    columns: &[
        SourceColumn::required("block_num", ColumnType::Long),
        SourceColumn::required("block_id", ColumnType::String),
        SourceColumn::required("timestamp", ColumnType::Timestamp),
        SourceColumn::required("detail_level", ColumnType::String),
    ],
    key: &[],
};

const fn column(
    name: &'static str,
    ty: ColumnType,
    source: &'static str,
    description: &'static str,
) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        form: "",
        source,
        description,
    }
}

const NUMBER: Column = column(
    "block_num",
    ColumnType::Long,
    "blocks.block_num",
    "Block number.",
);
const ID: Column = column(
    "block_id",
    ColumnType::String,
    "blocks.block_id",
    "Hash of the block, as `0x` and 64 lowercase hex digits.",
);
const TIME: Column = column(
    "timestamp",
    ColumnType::Timestamp,
    "blocks.timestamp",
    "Block time in UTC, in whole milliseconds stored as microseconds.",
);
const ADDRESS: Column = column(
    "address",
    ColumnType::String,
    "Extended.address",
    "Account whose balance was observed, as `0x` and 40 lowercase hex digits.",
);
const AMOUNT: Column = column(
    "amount",
    ColumnType::String,
    "Extended.amount",
    "Balance after the block in the asset's smallest unit, as an unsigned decimal integer.",
);

/// End-of-block ERC-20 balances inferred from persisted storage.
pub const ERC20: TableSpec = TableSpec {
    name: "erc20_balances",
    tier: Tier::Core,
    family: Family::Evm,
    decoder_version: 1,
    description: "End-of-block ERC-20 balances inferred by `erc20-balances` from Extended blocks. \
                  One observation per token and account the projection can resolve.",
    key: &["block_num", "contract_address", "address"],
    columns: &[
        NUMBER,
        ID,
        TIME,
        column(
            "contract_address",
            ColumnType::String,
            "Extended.contract_address",
            "ERC-20 token contract, as `0x` and 40 lowercase hex digits.",
        ),
        ADDRESS,
        AMOUNT,
    ],
    driver: BLOCKS,
    pushdown: &[],
    lookup: BLOCKS,
    rules: &[
        "A candidate is an observation emitted by `erc20-balances` for the Extended block \
         matching the `blocks` row.",
        "Transfer events guide the search for persisted storage changes. The projection omits \
         ambiguous contracts. An absent row does not imply a zero balance.",
        "Keep observed zeros. Within a block, rows are ordered by contract, then account.",
    ],
    rejects: &[],
    derivation: Derivation::Erc20Balances,
};

/// End-of-block native balances for accounts with persisted changes.
pub const NATIVE: TableSpec = TableSpec {
    name: "native_balances",
    tier: Tier::Core,
    family: Family::Evm,
    decoder_version: 1,
    description: "End-of-block native asset balances from `native-balances` on Extended blocks. \
                  One observation per account with a persisted balance change.",
    key: &["block_num", "address"],
    columns: &[NUMBER, ID, TIME, ADDRESS, AMOUNT],
    driver: BLOCKS,
    pushdown: &[],
    lookup: BLOCKS,
    rules: &[
        "A candidate is an observation emitted by `native-balances` for the Extended block \
         matching the `blocks` row.",
        "Resolve persisted changes across the whole block, including block-level changes. \
         Keep the final balance even when it returns to the opening balance or reaches zero.",
        "Within a block, rows are ordered by account.",
    ],
    rejects: &[],
    derivation: Derivation::NativeBalances,
};

/// The stream metadata already matches the lake at full millisecond precision.
/// Older BSC streams use whole seconds in both places even for a nonzero mix
/// hash. Newer ones expose the Lorentz millisecond remainder in metadata,
/// while the payload still carries whole seconds and a big-endian mix hash.
fn matches_time(chain: &str, seconds: i64, nanos: i32, mix_hash: &[u8], micros: i64) -> bool {
    let Some(time) = timestamp_millis(seconds, nanos)
        .ok()
        .and_then(|ms| ms.checked_mul(1_000))
    else {
        return false;
    };
    if time == micros {
        return true;
    }
    if chain != "bsc" || nanos != 0 || mix_hash.len() != 32 || mix_hash[..30] != [0; 30] {
        return false;
    }
    let millis = u16::from_be_bytes([mix_hash[30], mix_hash[31]]);
    millis < 1_000 && time.checked_add(i64::from(millis) * 1_000) == Some(micros)
}

/// Decode once, then run just the projections requested, in caller order.
/// A mismatch with the lake invalidates the whole input. A refusal under
/// one projection's rules belongs only to that table.
pub(crate) fn project(
    bytes: &[u8],
    chain: &str,
    number: i64,
    id: &str,
    micros: i64,
    specs: &[TableSpec],
) -> Result<Vec<Result<RecordBatch, String>>, String> {
    let block = erc20_balances::decode_block(bytes)
        .map_err(|_| format!("cannot decode Extended block {number}"))?;
    // sf.ethereum.type.v2.Block.DetailLevel.DETAILLEVEL_EXTENDED = 0.
    if block.detail_level.to_i32() != 0 {
        return Err(format!("block {number} is not Extended"));
    }
    let header = block
        .header
        .as_option()
        .ok_or_else(|| format!("missing header for block {number}"))?;
    if u64::try_from(number) != Ok(block.number)
        || header.number != block.number
        || header.parent_hash.len() != 32
        || header.state_root.len() != 32
        || block.hash.len() != 32
        || id != format!("0x{}", ::hex::encode(&block.hash))
    {
        return Err(format!(
            "Extended block identity mismatch at block {number}"
        ));
    }
    if !header
        .timestamp
        .as_option()
        .is_some_and(|ts| matches_time(chain, ts.seconds, ts.nanos, &header.mix_hash, micros))
    {
        return Err(format!(
            "Extended block timestamp mismatch at block {number}"
        ));
    }

    Ok(specs
        .iter()
        .map(|spec| {
            let refused = || format!("{} projection refused block {number}", spec.name);
            match spec.derivation {
                Derivation::Erc20Balances => {
                    // The delivered length bounds upstream's detection of truncated call data.
                    let events =
                        erc20_balances::run_sized(&block, bytes.len()).map_err(|_| refused())?;
                    let rows = events
                        .balances
                        .into_iter()
                        .map(|row| (row.contract, row.address, row.amount));
                    batch(spec, number, id, micros, rows)
                }
                Derivation::NativeBalances => {
                    let events = native_balances::project(&block).map_err(|_| refused())?;
                    let rows = events
                        .balances
                        .into_iter()
                        .map(|row| (None, row.address, row.amount));
                    batch(spec, number, id, micros, rows)
                }
                _ => Err(format!("{} is not a balance table", spec.name)),
            }
        })
        .collect())
}

/// Both projections return rows in key order, with exact decimal strings.
fn batch(
    spec: &TableSpec,
    number: i64,
    id: &str,
    micros: i64,
    rows: impl ExactSizeIterator<Item = (Option<Vec<u8>>, Vec<u8>, String)>,
) -> Result<RecordBatch, String> {
    let len = rows.len();
    let addresses = || StringBuilder::with_capacity(len, len * 42);
    let mut contract = (spec.derivation == Derivation::Erc20Balances).then(addresses);
    let mut account = addresses();
    let mut amount = StringBuilder::new();
    let invalid = || format!("invalid {} address at block {number}", spec.name);
    for (token, address, value) in rows {
        if let Some(builder) = &mut contract {
            append_address(builder, token.as_deref().ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
        }
        append_address(&mut account, &address).map_err(|_| invalid())?;
        amount.append_value(value);
    }

    let mut columns: Vec<(&str, ArrayRef)> = vec![
        ("block_num", Arc::new(Int64Array::from_value(number, len))),
        (
            "block_id",
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(id, len))),
        ),
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from_value(micros, len).with_timezone("UTC")),
        ),
        ("address", Arc::new(account.finish())),
        ("amount", Arc::new(amount.finish())),
    ];
    if let Some(mut builder) = contract {
        columns.push(("contract_address", Arc::new(builder.finish())));
    }
    super::decode::batch(spec, &spec.file_schema(), columns)
        .map_err(|_| format!("cannot build {} batch at block {number}", spec.name))
}

/// Encode a 20-byte address without allocating a string per row.
fn append_address(builder: &mut StringBuilder, address: &[u8]) -> Result<(), ()> {
    let mut text = [0u8; 42];
    text[..2].copy_from_slice(b"0x");
    ::hex::encode_to_slice(address, &mut text[2..]).map_err(|_| ())?;
    builder.append_value(std::str::from_utf8(&text).map_err(|_| ())?);
    Ok(())
}

#[cfg(test)]
pub(super) fn pin_batch(spec: &TableSpec) -> RecordBatch {
    tests::mainnet_batch(spec)
}

#[cfg(test)]
mod tests;
