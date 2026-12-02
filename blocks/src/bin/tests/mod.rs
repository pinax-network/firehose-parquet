//! Unit tests of the `fireparq` binary, one file per area of `main.rs`.
//!
//! They test private items of the binary, so they are a child module of it
//! rather than integration tests under `blocks/tests/`, which see only a
//! crate's public API.

use super::*;
use blocks::evm::mapper::EvmBlockMapper;
use clap::CommandFactory;
use firehose_parquet::cursor::CursorLocation;
use firehose_parquet::date_partition::DatePartition;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

mod block_types;
mod chain_features;
mod cli;
mod cursor;
mod file_metadata;
mod output;
mod runtime;
mod start_stop;
mod timestamps;

fn endpoint_info_named(chain_name: &str) -> Option<EndpointInfo> {
    Some(EndpointInfo {
        chain_name: chain_name.to_string(),
        chain_name_aliases: vec![],
        first_streamable_block_num: 0,
        first_streamable_block_id: String::new(),
        block_id_encoding: 0,
        block_features: vec![],
    })
}
