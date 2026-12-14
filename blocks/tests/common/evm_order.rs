use std::sync::Arc;

use arrow::{
    array::ArrayRef,
    compute::is_not_null,
    record_batch::RecordBatch,
    row::{RowConverter, SortField},
};
use fireparq_maintenance::row_order::{row_order_for_schema, KeyPart, EVM_TABLES};

/// The maintenance repair key must reproduce the exact source order, including
/// nullable system call positions and binary or hex Keccak hashes.
pub fn assert_strict_order(name: &str, batch: &RecordBatch) {
    assert!(EVM_TABLES.contains(&name), "{name}");
    let key =
        row_order_for_schema(name, Some("evm"), |col| batch.column_by_name(col).is_some()).unwrap();
    let mut columns = vec![batch.column_by_name("block_num").unwrap().clone()];
    for part in key {
        let col = match part {
            KeyPart::Column(name) => batch.column_by_name(name).unwrap().clone(),
            KeyPart::IsSet(name) => {
                let values = batch.column_by_name(name).unwrap();
                Arc::new(is_not_null(values.as_ref()).unwrap()) as ArrayRef
            }
        };
        columns.push(col);
    }
    let order = RowConverter::new(
        columns
            .iter()
            .map(|a| SortField::new(a.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let rows = order.convert_columns(&columns).unwrap();
    for i in 1..batch.num_rows() {
        assert!(rows.row(i - 1) < rows.row(i), "{name} row {i}");
    }
}
