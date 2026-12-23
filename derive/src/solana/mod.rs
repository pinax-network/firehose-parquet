//! Proposed Solana v1 table layouts. Keep them separate from the executable
//! EVM registry until the SVM replay and writer are available.

mod core;
mod protocols;
#[cfg(test)]
mod tests;

use crate::tables::{self, Column, ColumnType, Tier};
use deltalake_core::arrow::datatypes::SchemaRef;
use deltalake_core::kernel::StructField;

/// A finalized Solana table. Data columns exclude the Delta date partition.
pub struct Table {
    pub name: &'static str,
    pub tier: Tier,
    pub grain: &'static str,
    pub key: &'static [&'static str],
    pub rules: &'static [&'static str],
    pub columns: Vec<Column>,
}

impl Table {
    pub fn delta_fields(&self) -> Vec<StructField> {
        tables::delta_fields(&self.columns)
    }

    pub fn file_schema(&self) -> SchemaRef {
        tables::file_schema(&self.columns)
    }
}

/// Schema inventory only. This does not register derive jobs or decoders.
pub fn tables() -> impl Iterator<Item = Table> {
    core::tables().into_iter().chain(protocols::tables())
}

fn required(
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

fn optional(
    name: &'static str,
    ty: ColumnType,
    source: &'static str,
    description: &'static str,
) -> Column {
    Column {
        nullable: true,
        ..required(name, ty, source, description)
    }
}

fn transaction() -> Vec<Column> {
    use ColumnType::*;
    vec![
        required(
            "block_num",
            Long,
            "transactions.block_num",
            "Firehose block number.",
        ),
        required(
            "block_id",
            String,
            "transactions.block_id",
            "Finalized block hash.",
        ),
        required(
            "slot",
            Long,
            "transactions.slot",
            "Solana slot. Skipped slots have no block.",
        ),
        optional(
            "timestamp",
            Timestamp,
            "transactions.timestamp",
            "Block time in UTC when supplied.",
        ),
        required(
            "transaction_index",
            Long,
            "transactions.transaction_index",
            "Original transaction position before any filtering.",
        ),
        required(
            "signature",
            String,
            "transactions.signature",
            "First transaction signature.",
        ),
        required(
            "transaction_success",
            Boolean,
            "transactions.success",
            "Outcome of the transaction as a whole. An inner instruction can still fail.",
        ),
    ]
}
