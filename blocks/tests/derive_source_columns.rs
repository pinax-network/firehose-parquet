//! The files `fireparq build` writes hold every column `fireparq derive`
//! reads, in the Arrow type its read requires.
//!
//! Derive checks each column it projects or filters by against the file's
//! schema before it reads, and refuses the date on any other type (design
//! §3.5). Its expectations are Delta types turned into the Arrow types
//! delta-rs reads them as; the files are written by another Arrow and
//! Parquet major, from the mapper's own types. The schema reference pins the
//! Delta types of both sides (`schema_docs`); this pins what a read actually
//! sees: a retained mainnet block is mapped and encoded as a build does, and
//! the file is opened with delta-rs's Parquet, as derive opens it.
use blocks::{
    chain::ChainKind,
    evm::{mapper::EvmBlockMapper, schema::OptInTables},
};
use firehose_parquet::{
    config::{BlockMetadata, Compression},
    encode::EncodeBytes,
    traits::{BlockIdentity, BlockMapper, StreamEvent},
    writer::{encode_parquet, ParquetFileMetadata},
};
use fireparq_derive::source::{BLOCKS, BLOCK_TIMES};
use fireparq_derive::tables;
use prost::bytes::Bytes;
use serde_json::Value;

#[test]
fn a_part_of_build_holds_the_columns_derive_reads_in_the_types_it_requires() {
    check_columns(OptInTables::ALL);
}

#[test]
fn raw_v2_keeps_the_receipt_and_call_columns_used_by_core_and_protocols() {
    check_columns(OptInTables::V2);
}

fn check_columns(inventory: OptInTables) {
    let block: &'static [u8] = include_bytes!("fixtures/evm-mainnet/block.pb");
    let metadata: Value =
        serde_json::from_str(include_str!("fixtures/evm-mainnet/metadata.json")).unwrap();
    let id = &metadata["identity"];
    let identity = BlockIdentity {
        block_num: id["block_num"].as_u64().unwrap(),
        block_id: id["block_id"].as_str().unwrap().into(),
        parent_num: id["parent_num"].as_u64().unwrap(),
        parent_id: id["parent_id"].as_str().unwrap().into(),
        lib_num: id["lib_num"].as_u64().unwrap(),
        timestamp: id["timestamp"].as_i64().unwrap(),
        timestamp_nanos: id["timestamp_nanos"].as_i64().unwrap().try_into().unwrap(),
        fork_step: None,
    };
    // An extended, final-only EVM lake: what derive requires of its source.
    let mut mapper =
        EvmBlockMapper::new(true, false, EncodeBytes::Hex, true).with_opt_in_tables(inventory);
    mapper
        .map_block_bytes(
            Bytes::from_static(block),
            &identity,
            StreamEvent::new(None, 1),
        )
        .unwrap();
    let flush = BlockMetadata {
        min_block_number: identity.block_num,
        max_block_number: identity.block_num,
        min_timestamp: Some(identity.timestamp),
        max_timestamp: Some(identity.timestamp),
    };
    let files = ChainKind::Evm
        .profile()
        .delta_types()
        .data_batches(mapper.flush().unwrap(), &flush)
        .unwrap();

    // Every source table of every derived table, and `blocks` as the source
    // contract reads it.
    let mut read = vec![BLOCKS, BLOCK_TIMES];
    for spec in tables::core() {
        read.extend(spec.sources().copied());
    }
    // Every DEX decoder must use the same receipt-log and transaction
    // projections as Core. In particular it cannot read reverted frame logs.
    for spec in tables::protocols() {
        for source in spec.sources() {
            assert!(matches!(source.name, "logs" | "transactions"));
            assert!(read.contains(source), "{}", spec.name);
        }
    }
    let mut checked = 0;
    for table in read {
        let rows = &files[table.name];
        assert!(rows.num_rows() > 0, "{}", table.name);
        let part = encode_parquet(rows, Compression::Zstd, &ParquetFileMetadata::new()).unwrap();
        let reader =
            deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                Bytes::from(part),
            )
            .unwrap();
        let columns = table.columns.iter().map(|column| (column.name, column.ty));
        // The order of a table's rows is asserted on these, as `long`.
        let keys = (table.key.iter().copied()).map(|key| (key, tables::ColumnType::Long));
        for (name, ty) in columns.chain(keys) {
            let field = reader
                .schema()
                .field_with_name(name)
                .unwrap_or_else(|_| panic!("a part of `{}` has no column `{name}`", table.name));
            assert_eq!(
                field.data_type(),
                &ty.arrow(),
                "`{}.{name}` as a part of build holds it",
                table.name
            );
            checked += 1;
        }
    }
    // blocks 2 + 2, logs 14 + 1 and transactions 6 + 1, calls 15 + 2 and
    // transactions again, plus four blocks columns per balance table.
    assert_eq!(checked, 50 + 4 * 2);
}
