//! One Arrow column per scalar in the pinned evm.balance_state.v1 events.
//! Exact decimal text preserves signed principal, 256-bit values and full
//! unsigned ordinals. An empty string and an observed zero remain distinct.

use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use deltalake_core::arrow::array::{
    ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use proto::pb::evm::balance_state::v1::Events;

type Batch = (&'static str, RecordBatch);

struct Block<'a> {
    protocol: &'a str,
    block_num: i64,
    block_id: &'a str,
    micros: i64,
}

impl Block<'_> {
    fn batch(
        &self,
        name: &'static str,
        len: usize,
        fields: impl IntoIterator<Item = (&'static str, ArrayRef)>,
    ) -> Result<Batch> {
        let repeated = |value: &str| StringArray::from_iter_values(std::iter::repeat_n(value, len));
        let identity: [(&str, ArrayRef); 4] = [
            (
                "block_num",
                Arc::new(Int64Array::from_value(self.block_num, len)),
            ),
            ("block_id", Arc::new(repeated(self.block_id))),
            (
                "timestamp",
                Arc::new(
                    TimestampMicrosecondArray::from_value(self.micros, len).with_timezone("UTC"),
                ),
            ),
            ("protocol", Arc::new(repeated(self.protocol))),
        ];
        // Every column is built without nulls, even on a zero-row block.
        let batch = RecordBatch::try_from_iter(identity.into_iter().chain(fields)).context(name)?;
        Ok((name, batch))
    }
}

fn hex_text(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

// Each declaration below is both the schema and the projection. Use the
// field's own name unless the Parquet contract explicitly renames it.
// Tuple positions on the governance path always have an explicit name.
macro_rules! project {
    ($block:ident, $name:literal, $rows:expr, $($field:tt: $kind:ident $(as $alias:literal)?),+ $(,)?) => {{
        let rows = &$rows;
        let fields = [$((
            project!(@name $field $($alias)?),
            Arc::new(project!(@array rows $field $kind)) as ArrayRef,
        )),+];
        $block.batch($name, rows.len(), fields)
    }};
    (@name $field:tt) => { stringify!($field) };
    (@name $field:tt $alias:literal) => { $alias };
    (@array $rows:ident $field:tt text) => {
        StringArray::from_iter_values($rows.iter().map(|row| row.$field.as_str()))
    };
    (@array $rows:ident $field:tt bytes) => {
        StringArray::from_iter_values($rows.iter().map(|row| hex_text(&row.$field)))
    };
    (@array $rows:ident $field:tt decimal) => {
        StringArray::from_iter_values($rows.iter().map(|row| row.$field.to_string()))
    };
    (@array $rows:ident $field:tt symbol) => {{
        // EnumValue's Display uses the full protobuf name for known values.
        ensure!($rows.iter().all(|row| row.$field.is_known()),
            "unknown lending enum in {}", stringify!($field));
        StringArray::from_iter_values($rows.iter().map(|row| row.$field.to_string()))
    }};
    (@array $rows:ident $field:tt number) => {
        Int64Array::from_iter_values($rows.iter().map(|row| i64::from(row.$field)))
    };
    (@array $rows:ident $field:tt checked) => {
        Int64Array::from($rows.iter().map(|row| i64::try_from(row.$field))
            .collect::<Result<Vec<_>, _>>()
            .context(concat!(stringify!($field), " exceeds signed 64-bit range"))?)
    };
    (@array $rows:ident $field:tt flag) => {
        $rows.iter().map(|row| row.$field).collect::<BooleanArray>()
    };
}

pub(super) fn lending(
    protocol: &str,
    block_num: i64,
    block_id: &str,
    micros: i64,
    events: &Events,
) -> Result<Vec<Batch>> {
    let meta = Block {
        protocol,
        block_num,
        block_id,
        micros,
    };
    // The common block identity replaces the clock's number and hash.
    for clock in &events.clocks {
        ensure!(
            i64::try_from(clock.number)? == block_num
                && hex_text(&clock.hash) == block_id
                && i64::try_from(clock.timestamp)? == micros.div_euclid(1_000_000),
            "lending clock does not match block {block_num}"
        );
    }
    Ok(vec![
        project!(meta, "lending_clocks", events.clocks,
            chain_id: checked,
            parent_hash: bytes,
            timestamp: checked as "timestamp_seconds",
            state_root: bytes,
            producer_version: number,
            spec_revision: number,
            package: text,
            package_version: text,
            parameters_sha256: text,
            epoch_count: number,
            dependency_count: number,
            alias_count: number,
            holder_basis_count: number,
            global_state_count: number,
        )?,
        project!(meta, "lending_epochs", events.epochs,
            chain_id: checked,
            market: bytes,
            epoch: number,
            kind: symbol,
            family: symbol,
            model_id: text,
            source_pin: text,
            implementation_revision: text,
            basis_kind: symbol,
            basis_scale: text,
            balance_rounding: symbol,
            basis_bit_offset: number,
            basis_bit_width: number,
            basis_signed: flag,
            market_code_hash: bytes,
            implementation: bytes,
            implementation_code_hash: bytes,
            implementation_slot: bytes,
            activation_block: checked,
            activation_ordinal: decimal,
            balance_asset: bytes,
            balance_decimals: number,
            basis_carryover: flag,
            global_carryover: flag,
            reason: symbol,
            scope: symbol,
            ordinal: decimal,
            transaction_index: number,
            transaction_hash: bytes,
            call_index: number,
            evidence_contract: bytes,
            evidence_slot: bytes,
            evidence_previous_word: bytes,
            evidence_word: bytes,
            evidence_code_hash: bytes,
        )?,
        project!(meta, "lending_dependencies", events.dependencies,
            chain_id: checked,
            market: bytes,
            epoch: number,
            kind: symbol,
            role: symbol,
            contract: bytes,
            parent: bytes,
            depth: number,
            binding: symbol,
            code_hash: bytes,
            pointer_contract: bytes,
            pointer_slot: bytes,
            pointer_value: bytes,
            activation_block: checked,
            source_pin: text,
        )?,
        project!(meta, "lending_aliases", events.aliases,
            chain_id: checked,
            kind: symbol,
            event_kind: symbol,
            asset: bytes,
            alias_of: bytes,
            asset_scale: text,
            alias_of_scale: text,
            asset_rounding: symbol,
            log_emitter: bytes,
            activation_block: checked,
            source_pin: text,
        )?,
        project!(meta, "lending_holder_basis", events.holder_basis,
            chain_id: checked,
            market: bytes,
            holder: bytes as "address",
            epoch: number,
            basis_kind: symbol,
            value: text,
            previous_value: text,
            observation: symbol,
            boundary: symbol,
            scope: symbol,
            ordinal: decimal,
            first_ordinal: decimal,
            change_count: number,
            transaction_index: number,
            transaction_hash: bytes,
            call_index: number,
            storage_contract: bytes,
            storage_slot: bytes,
            raw_previous_word: bytes,
            raw_word: bytes,
            bit_offset: number,
            bit_width: number,
            signed: flag,
        )?,
        project!(meta, "lending_global_state", events.global_state,
            chain_id: checked,
            market: bytes,
            epoch: number,
            field: symbol,
            key: bytes,
            value: text,
            previous_value: text,
            scale: text,
            observation: symbol,
            boundary: symbol,
            scope: symbol,
            ordinal: decimal,
            first_ordinal: decimal,
            change_count: number,
            transaction_index: number,
            transaction_hash: bytes,
            call_index: number,
            log_index: number,
            storage_contract: bytes,
            storage_slot: bytes,
            raw_previous_word: bytes,
            raw_word: bytes,
            bit_offset: number,
            bit_width: number,
            signed: flag,
        )?,
    ])
}

pub(super) fn governance(
    block_num: i64,
    block_id: &str,
    micros: i64,
    rows: &[(String, String, String, bool)],
) -> Result<Vec<Batch>> {
    let meta = Block {
        protocol: "aave_governance",
        block_num,
        block_id,
        micros,
    };
    Ok(vec![project!(meta, "aave_governance_balances", rows,
        0: text as "contract_address",
        1: text as "address",
        2: text as "amount",
        3: flag as "also_in_erc20",
    )?])
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltalake_core::arrow::datatypes::{DataType, TimeUnit};
    use proto::pb::evm::balance_state::v1::{
        AssetAlias, BasisKind, BlockClock, Dependency, GlobalState, HolderBasis, ModelEpoch,
        StateField,
    };

    fn text<'a>(batch: &'a RecordBatch, name: &str) -> &'a str {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    }

    fn empty() -> Vec<Batch> {
        let mut all = lending("compound_v3", 7, "0xab", 3_000_123, &Events::default()).unwrap();
        all.extend(governance(7, "0xab", 3_000_123, &[]).unwrap());
        all
    }

    #[test]
    fn documented_columns_are_the_empty_and_populated_schemas() {
        let docs = include_str!("../../../docs/lending-schemas.md");
        let events = Events {
            clocks: vec![BlockClock {
                number: 7,
                hash: vec![0xab],
                timestamp: 3,
                ..Default::default()
            }],
            epochs: vec![ModelEpoch::default()],
            dependencies: vec![Dependency::default()],
            aliases: vec![AssetAlias::default()],
            holder_basis: vec![HolderBasis::default()],
            global_state: vec![GlobalState::default()],
            ..Default::default()
        };
        let mut populated = lending("compound_v3", 7, "0xab", 3_000_123, &events).unwrap();
        populated.extend(
            governance(
                7,
                "0xab",
                3_000_123,
                &[("0x10".into(), "0x11".into(), "0".into(), true)],
            )
            .unwrap(),
        );
        let empty = empty();
        assert_eq!(empty.len(), 7);
        assert_eq!(empty.len(), populated.len());
        for ((name, zero), (other, one)) in empty.into_iter().zip(populated) {
            assert_eq!(name, other);
            assert_eq!(zero.num_rows(), 0);
            assert_eq!(one.num_rows(), 1);
            assert_eq!(one.schema(), zero.schema());
            assert_eq!(text(&one, "block_id"), "0xab");
            let common = docs
                .split_once("## Common columns")
                .unwrap()
                .1
                .split("\n## ")
                .next()
                .unwrap();
            let heading = format!("## `{name}`");
            let specific = docs
                .split_once(&heading)
                .unwrap()
                .1
                .split("\n## ")
                .next()
                .unwrap();
            let mut rows = common
                .lines()
                .chain(specific.lines())
                .filter(|line| line.starts_with("| `"));
            for field in one.schema().fields() {
                let ty = match field.data_type() {
                    DataType::Int64 => "BIGINT",
                    DataType::Utf8 => "VARCHAR",
                    DataType::Boolean => "BOOLEAN",
                    DataType::Timestamp(TimeUnit::Microsecond, Some(tz))
                        if tz.as_ref() == "UTC" =>
                    {
                        "TIMESTAMPTZ"
                    }
                    other => panic!("unexpected type {other:?}"),
                };
                assert!(!field.is_nullable());
                let expected = format!("| `{}` | {ty} |", field.name());
                assert!(
                    rows.next().unwrap().starts_with(&expected),
                    "{name} {expected}"
                );
            }
            assert!(rows.next().is_none(), "undocumented schema drift in {name}");
            if name == "aave_governance_balances" {
                assert_eq!(text(&one, "contract_address"), "0x10");
                assert_eq!(text(&one, "address"), "0x11");
                assert_eq!(text(&one, "amount"), "0");
                assert!(one
                    .column_by_name("also_in_erc20")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(0));
            }
        }
    }

    #[test]
    fn preserves_debt_full_ordinals_and_missing_values() {
        let events = Events {
            holder_basis: vec![HolderBasis {
                holder: vec![0x00, 0x0a, 0xff],
                basis_kind: BasisKind::SignedPrincipal.into(),
                value: "-10141204801825835211973625643008".into(),
                signed: true,
                ordinal: u64::MAX,
                first_ordinal: u64::MAX - 1,
                ..Default::default()
            }],
            global_state: vec![GlobalState {
                field: StateField::AaveLiquidityIndex.into(),
                value: "0".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let batches = lending("compound_v3", 7, "0xab", 3_000_123, &events).unwrap();
        let holder = &batches[4].1;
        assert_eq!(text(holder, "address"), "0x000aff");
        assert_eq!(text(holder, "basis_kind"), "BASIS_KIND_SIGNED_PRINCIPAL");
        assert_eq!(text(holder, "value"), "-10141204801825835211973625643008");
        assert_eq!(text(holder, "previous_value"), "");
        assert_eq!(text(holder, "ordinal"), "18446744073709551615");
        assert_eq!(text(holder, "first_ordinal"), "18446744073709551614");
        let global = &batches[5].1;
        assert_eq!(text(global, "field"), "STATE_FIELD_AAVE_LIQUIDITY_INDEX");
        assert_eq!(text(global, "key"), "0x");
        assert_eq!(text(global, "value"), "0");
    }

    #[test]
    fn rejects_unrepresentable_heights_unknown_enums_and_conflicting_clocks() {
        let mut events = Events::default();
        events.dependencies.push(Dependency {
            activation_block: u64::MAX,
            ..Default::default()
        });
        assert!(lending("aave_v3", 7, "0xab", 0, &events).is_err());
        events.dependencies.clear();
        events.holder_basis.push(HolderBasis {
            basis_kind: 999_i32.into(),
            ..Default::default()
        });
        assert!(lending("aave_v3", 7, "0xab", 0, &events).is_err());
        events.holder_basis.clear();
        events.clocks.push(BlockClock {
            number: 7,
            hash: vec![0xab],
            timestamp: 2,
            ..Default::default()
        });
        assert!(lending("aave_v3", 8, "0xab", 2_000_000, &events).is_err());
        assert!(lending("aave_v3", 7, "0xcd", 2_000_000, &events).is_err());
        assert!(lending("aave_v3", 7, "0xab", 3_000_000, &events).is_err());
    }
}
