//! Read one projected balance date or one account range from a pinned
//! snapshot. Only the final observation per key survives a source scan.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use deltalake_core::arrow::array::{
    Array, ArrayRef, Date32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use deltalake_core::arrow::datatypes::{Field, Schema, SchemaRef};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use fireparq_maintenance::compact::StoreReader;
use futures::TryStreamExt;
use object_store::path::Path;

use super::{fields, name, ERC20};
use crate::source::{date32, DateRange};
use crate::table::{Table, TableFile};
use crate::tables::hex::Hex;

/// 9999-12-31, exclusive. Valid queries must also respect published coverage.
pub(super) const ONGOING: i32 = 2_932_896;
const MAX_AMOUNT: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

pub(super) type Address = [u8; 20];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    pub address: Address,
    pub contract: Option<Address>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Interval {
    pub amount: Box<str>,
    pub from: i32,
    pub to: i32,
    pub block: i64,
    pub micros: i64,
}

pub(super) type Closes = BTreeMap<Key, Interval>;
pub(super) type Edges = BTreeMap<Key, Vec<Interval>>;

pub(super) fn parse_address(s: &str) -> Result<Address> {
    ensure!(
        !s.bytes().any(|b| b.is_ascii_uppercase()),
        "noncanonical address"
    );
    Hex::parse(s)?.bytes().context("expected 20-byte address")
}

fn field<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let col = batch
        .column_by_name(name)
        .with_context(|| format!("missing {name}"))?;
    ensure!(col.null_count() == 0, "null in {name}");
    col.as_any()
        .downcast_ref()
        .with_context(|| format!("unexpected {name} type"))
}

async fn scan(
    store: ObjectStoreRef,
    path: &str,
    size: u64,
    erc20: bool,
    source: Option<&DateRange>,
    mut push: impl FnMut(Key, Interval) -> Result<()>,
) -> Result<u64> {
    let reader = StoreReader::new(store, Path::parse(path)?, size);
    let mut batches = ParquetRecordBatchStreamBuilder::new(reader)
        .await?
        .with_batch_size(8192)
        .build()?;
    let mut count = 0;
    while let Some(batch) = batches.try_next().await? {
        let addresses = field::<StringArray>(&batch, "address")?;
        let contracts = erc20
            .then(|| field::<StringArray>(&batch, "contract_address"))
            .transpose()?;
        let amounts = field::<StringArray>(&batch, "amount")?;
        let blocks = field::<Int64Array>(&batch, "block_num")?;
        let times = field::<TimestampMicrosecondArray>(&batch, "timestamp")?;
        let bounds = if source.is_none() {
            Some((
                field::<Date32Array>(&batch, "valid_from")?,
                field::<Date32Array>(&batch, "valid_to")?,
            ))
        } else {
            None
        };
        for i in 0..batch.num_rows() {
            let key = Key {
                address: parse_address(addresses.value(i))?,
                contract: contracts.map(|c| parse_address(c.value(i))).transpose()?,
            };
            let amount = amounts.value(i);
            ensure!(
                !amount.is_empty()
                    && amount.bytes().all(|b| b.is_ascii_digit())
                    && (amount == "0" || !amount.starts_with('0'))
                    && (amount.len() < MAX_AMOUNT.len()
                        || (amount.len() == MAX_AMOUNT.len() && amount <= MAX_AMOUNT)),
                "invalid uint256 amount"
            );
            let block = blocks.value(i);
            let micros = times.value(i);
            let from = i32::try_from(micros.div_euclid(86_400_000_000))?;
            let to = if let Some(range) = source {
                ensure!(
                    from == date32(range.date) && (range.first..=range.last).contains(&block),
                    "balance observation outside its pinned date"
                );
                ONGOING
            } else {
                let (starts, ends) = bounds.context("missing interval dates")?;
                ensure!(
                    from == starts.value(i) && from < ends.value(i) && ends.value(i) <= ONGOING,
                    "unexpected interval bounds"
                );
                ends.value(i)
            };
            push(
                key,
                Interval {
                    amount: amount.into(),
                    block,
                    micros,
                    from,
                    to,
                },
            )?;
            count += 1;
        }
    }
    Ok(count)
}

pub(super) async fn closes(
    input: &Table,
    files: &[TableFile],
    range: Option<&DateRange>,
) -> Result<Closes> {
    let mut result = Closes::new();
    for file in files {
        let range = range.context("source file on date without blocks")?;
        let rows = scan(
            input.data_store(),
            &file.path,
            file.size,
            name(input.spec()) == ERC20,
            Some(range),
            |key, row| {
                if let Some(last) = result.get(&key) {
                    ensure!(
                        last.block < row.block,
                        "duplicate or out-of-order balance for the same key"
                    );
                }
                result.insert(key, row);
                Ok(())
            },
        )
        .await?;
        ensure!(
            file.records == Some(rows),
            "unexpected source row count in {}",
            file.path
        );
    }
    Ok(result)
}

pub(super) async fn edges(
    store: ObjectStoreRef,
    path: &str,
    size: u64,
    erc20: bool,
    expected: u64,
) -> Result<Edges> {
    let mut rows = Edges::new();
    let count = scan(store, path, size, erc20, None, |key, row| {
        let pair = rows.entry(key).or_default();
        match pair.as_slice() {
            [] => ensure!(row.to == ONGOING, "expected the ongoing interval first"),
            [newest] => ensure!(row.to <= newest.from, "overlapping boundary intervals"),
            _ => anyhow::bail!("too many boundary intervals for one key"),
        }
        pair.push(row);
        Ok(())
    })
    .await?;
    ensure!(count == expected, "unexpected interval row count in {path}");
    Ok(rows)
}

pub(super) fn schema(erc20: bool) -> SchemaRef {
    Arc::new(Schema::new(
        fields(erc20)
            .into_iter()
            .map(|(n, t)| Field::new(n, t.arrow(), false))
            .collect::<Vec<_>>(),
    ))
}

pub(super) fn batch(schema: SchemaRef, rows: &[(Key, Interval)]) -> Result<RecordBatch> {
    let text = |bytes: Address| format!("0x{}", hex::encode(bytes));
    let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(k, _)| text(k.address)),
    ))];
    if schema.column_with_name("contract_address").is_some() {
        columns.push(Arc::new(StringArray::from_iter_values(
            rows.iter()
                .map(|(k, _)| text(k.contract.expect("ERC-20 key"))),
        )));
    }
    columns.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(_, v)| v.amount.as_ref()),
    )));
    columns.push(Arc::new(Date32Array::from_iter_values(
        rows.iter().map(|(_, v)| v.from),
    )));
    columns.push(Arc::new(Date32Array::from_iter_values(
        rows.iter().map(|(_, v)| v.to),
    )));
    columns.push(Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|(_, v)| v.block),
    )));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|(_, v)| v.micros))
            .with_timezone("UTC"),
    ));
    Ok(RecordBatch::try_new(schema, columns)?)
}
