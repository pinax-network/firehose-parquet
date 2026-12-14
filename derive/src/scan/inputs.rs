//! Merge exactly one certified input with each block of the pinned lake.
//! Native runs never open the large ERC-20 column chunks.

use std::collections::BTreeMap;

use deltalake_core::arrow::array::{
    Array, BinaryArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};

use super::{Pushdown, Rows, ScanError, Step};
use crate::source::SourceFile;
use crate::table::Table;
use crate::tables::inputs::{Block, SPEC};
use crate::tables::{Derivation, SourceColumn, SourceTable, TableSpec};

const fn column(i: usize) -> SourceColumn {
    let c = SPEC.columns[i];
    SourceColumn::required(c.name, c.ty)
}

const ID: [SourceColumn; 3] = [column(0), column(1), column(2)];
const NATIVE: [SourceColumn; 2] = [column(3), column(4)];
const ERC20: [SourceColumn; 5] = [column(5), column(6), column(7), column(8), column(9)];

pub(super) struct Inputs {
    rows: Rows,
    batch: Option<RecordBatch>,
    offset: usize,
}

impl Inputs {
    pub(super) fn new(table: &Table, specs: &[TableSpec], step: Step) -> Result<Self, ScanError> {
        let native = specs
            .iter()
            .any(|s| s.derivation == Derivation::NativeBalances);
        let erc20 = specs
            .iter()
            .any(|s| s.derivation == Derivation::Erc20Balances);
        let columns: &'static [SourceColumn] = match (native, erc20) {
            (true, false) => &[ID[0], ID[1], ID[2], NATIVE[0], NATIVE[1]],
            (false, true) => &[
                ID[0], ID[1], ID[2], ERC20[0], ERC20[1], ERC20[2], ERC20[3], ERC20[4],
            ],
            (true, true) => &[
                ID[0], ID[1], ID[2], NATIVE[0], NATIVE[1], ERC20[0], ERC20[1], ERC20[2], ERC20[3],
                ERC20[4],
            ],
            _ => return Err(ScanError::Internal("no balance table selected".into())),
        };
        let files = table
            .date_files(step.date)
            .map_err(|e| ScanError::Extended(format!("cannot list balance inputs: {e}")))?
            .into_iter()
            .map(SourceFile::input)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            rows: Rows::new(
                table.data_store(),
                SourceTable {
                    name: SPEC.name,
                    columns,
                    key: &[],
                },
                Pushdown::none(),
                files,
                (step.after, step.through),
                8,
            ),
            batch: None,
            offset: 0,
        })
    }

    async fn advance(&mut self) -> Result<bool, ScanError> {
        if self
            .batch
            .as_ref()
            .is_none_or(|b| self.offset == b.num_rows())
        {
            self.offset = 0;
            // A missing private file invalidates this snapshot. A raw-lake
            // VACUUM retry cannot refresh a different root.
            self.batch = self.rows.next().await.map_err(|error| {
                ScanError::Extended(format!("cannot read balance inputs: {error}"))
            })?;
        }
        Ok(self.batch.is_some())
    }

    pub(super) async fn project(
        &mut self,
        block: Block<'_>,
        mut raw: Option<BTreeMap<String, String>>,
        keccak: Option<&[crate::tables::erc_inputs::RawPreimage]>,
        specs: &[TableSpec],
    ) -> Result<Vec<Result<RecordBatch, String>>, ScanError> {
        let mismatch = || {
            ScanError::Extended(format!(
                "missing or mismatched balance input at block {}",
                block.number
            ))
        };
        if !self.advance().await? {
            return Err(mismatch());
        }
        let batch = self.batch.as_ref().unwrap();
        let i = self.offset;
        self.offset += 1;
        // Rows checked the projected columns and types when opening the file.
        let column = |name| batch.column_by_name(name).unwrap().as_any();
        let long = |name| column(name).downcast_ref::<Int64Array>().unwrap().value(i);
        let blob = |name| column(name).downcast_ref::<BinaryArray>().unwrap().value(i);
        if batch.columns().iter().any(|c| c.is_null(i))
            || long("block_num") != block.number
            || column("block_id")
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(i)
                != block.id
            || column("timestamp")
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(i)
                != block.micros
        {
            return Err(mismatch());
        }
        Ok(specs
            .iter()
            .map(|s| match s.derivation {
                Derivation::NativeBalances => block.native(
                    raw.take().expect("native reduction"),
                    blob("native_corrections"),
                    blob("native_digest"),
                ),
                Derivation::Erc20Balances => block.erc20(
                    long("producer_version"),
                    long("encoded_length"),
                    blob("erc20_frames"),
                    blob("keccak_preimages"),
                    blob("erc20_digest"),
                    keccak,
                ),
                _ => Err("invalid balance input selection".into()),
            })
            .collect())
    }

    pub(super) async fn finish(&mut self) -> Result<(), ScanError> {
        if self.advance().await? {
            return Err(ScanError::Extended("extra balance input rows".into()));
        }
        Ok(())
    }
}
