//! Join the optional public preimage stream on the same pinned lake blocks.
//! An empty block in this stream is distinct from a lake without the table.
use deltalake_core::arrow::array::{Int64Array, StringArray, TimestampMicrosecondArray};

use super::native::{column, Cursor};
use super::{Derivation, ScanError, Source, Step, TableSpec};
use crate::tables::{
    erc_inputs::RawPreimage, inputs::Block, ColumnType, SourceColumn, SourceTable,
};

pub(crate) const TABLE: SourceTable = SourceTable {
    name: "keccak_preimages",
    columns: &[
        SourceColumn::required("block_num", ColumnType::Long),
        SourceColumn::required("block_number", ColumnType::Long),
        SourceColumn::required("block_id", ColumnType::String),
        SourceColumn::required("timestamp", ColumnType::Timestamp),
        SourceColumn::required("tx_index", ColumnType::Long),
        SourceColumn::required("call_index", ColumnType::Long),
        SourceColumn::required("hash", ColumnType::String),
        SourceColumn::required("preimage", ColumnType::String),
    ],
    key: &[],
};

pub(crate) fn needed(spec: &TableSpec, replay: bool) -> bool {
    spec.derivation == Derivation::BalanceInputs
        || (replay && spec.derivation == Derivation::Erc20Balances)
}

pub(super) struct Reader(Cursor);

impl Reader {
    pub(super) fn new(source: &Source, step: Step, batch_rows: usize) -> Result<Self, ScanError> {
        Cursor::new(source, TABLE, step, batch_rows).map(Self)
    }

    pub(super) async fn block(&mut self, block: Block<'_>) -> Result<Vec<RawPreimage>, ScanError> {
        let mut out = Vec::new();
        let mut available = erc20_balances::BLOCK_ELEMENT_MEMORY_LIMIT;
        let invalid = || {
            ScanError::Extended(format!(
                "invalid keccak_preimages row at block {}",
                block.number
            ))
        };
        self.0
            .read_rows(block.number, |batch, rows| {
                let heights = column::<Int64Array>(batch, "block_number")?;
                let ids = column::<StringArray>(batch, "block_id")?;
                let times = column::<TimestampMicrosecondArray>(batch, "timestamp")?;
                let transactions = column::<Int64Array>(batch, "tx_index")?;
                let calls = column::<Int64Array>(batch, "call_index")?;
                let hashes = column::<StringArray>(batch, "hash")?;
                let preimages = column::<StringArray>(batch, "preimage")?;
                for i in rows {
                    let hash = hashes.value(i);
                    let preimage = preimages.value(i);
                    if heights.value(i) != block.number
                        || ids.value(i) != block.id
                        || times.value(i) != block.micros
                        || hash.len() != 66
                        || preimage.len() < 2
                    {
                        return Err(invalid());
                    }
                    // Bound copies before assembling a block across batches.
                    // The shared map validates canonical hex and frame identity.
                    available = available
                        .checked_sub(hash.len() - 2)
                        .and_then(|n| n.checked_sub(preimage.len() - 2))
                        .ok_or_else(invalid)?;
                    out.push(RawPreimage {
                        tx_index: transactions.value(i).try_into().map_err(|_| invalid())?,
                        call_index: calls.value(i).try_into().map_err(|_| invalid())?,
                        hash: hash.to_owned(),
                        preimage: preimage.to_owned(),
                    });
                }
                Ok(())
            })
            .await?;
        Ok(out)
    }

    pub(super) async fn finish(&mut self) -> Result<(), ScanError> {
        self.0.finish().await
    }
}
