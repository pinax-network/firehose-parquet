//! Account-sorted daily balance intervals in the Core root. The inputs are
//! already projected end-of-block amounts. No Firehose replay or RPC.

use crate::tables::ColumnType;

/// Version of the interval semantics, separate from the upstream decoder.
pub const VERSION: i64 = 1;

fn fields(erc20: bool) -> Vec<(&'static str, ColumnType)> {
    use ColumnType::{Date, Long, String, Timestamp};
    let mut fields = vec![("address", String)];
    if erc20 {
        fields.push(("contract_address", String));
    }
    fields.extend([
        ("amount", String),
        ("valid_from", Date),
        ("valid_to", Date),
        ("block_num", Long),
        ("timestamp", Timestamp),
    ]);
    fields
}

/// Non-null Delta columns in file order, shared with the schema reference.
pub fn columns(erc20: bool) -> Vec<(&'static str, &'static str)> {
    fields(erc20)
        .into_iter()
        .map(|(name, ty)| {
            let label = match ty {
                ColumnType::String => "string",
                ColumnType::Long => "long",
                ColumnType::Timestamp => "timestamp",
                ColumnType::Date => "date",
                _ => unreachable!("only primitive balance columns"),
            };
            (name, label)
        })
        .collect()
}
