//! The protocols tier (#762): the events of DEX protocols, one table each.
//!
//! The events are those `pinax-network/substreams-evm-dex` decodes, with the
//! parameters of the ABIs it decodes them by (`substreams-abis`). The first
//! are the Uniswap family, V1 to V4. An event is data ([`Event`]): this
//! module only lists them, and [`super::event`] makes each one's table and
//! derives its rows.
//!
//! What is deliberately not here:
//!
//! - an event with a parameter that is not one ABI word (an array, a string,
//!   a struct): [`super::abi`] reads words only;
//! - a protocol's administration: ownership, controllers, implementation
//!   changes, pauses, the fee tiers a factory allows. Many of those
//!   signatures are not particular to a protocol
//!   (`OwnerChanged(address,address)`), and a table exists wherever its
//!   signature was emitted once. The exception is a setting that changes
//!   what a trade pays and that no trade's event carries: Uniswap V3's
//!   `SetFeeProtocol` and V4's `ProtocolFeeUpdated` are tables;
//! - anything a row cannot say alone: pools with their tokens, prices,
//!   swaps normalized across protocols. Those need state, and are other
//!   tables.
//!
//! A table belongs to the protocol whose ABI declares its event, and holds
//! that event from every contract that emits it: a fork's pools are rows of
//! the protocol's tables. So no two tables may share a signature
//! (`topic0`); a signature two protocols declare is one table, under the
//! name of the first.
//!
//! Adding an event is adding it to [`EVENTS`]: a new table, and nothing
//! that changes a table that exists. Changing an event's parameters, their
//! types or their columns is a new table too (#762, "One root for every
//! protocol"); a fix of the rules that leaves the columns alone raises the
//! table's decoder version.

pub mod uniswap_v1;
pub mod uniswap_v2;
pub mod uniswap_v3;
pub mod uniswap_v4;

#[cfg(test)]
mod tests;

use std::sync::LazyLock;

use super::event::{self, Event};
use super::TableSpec;

/// Every event of the tier, in the order a run handles their tables: by
/// protocol, a pool's events before its factory's.
static EVENTS: [&Event; 25] = [
    &uniswap_v1::TOKEN_PURCHASE,
    &uniswap_v1::ETH_PURCHASE,
    &uniswap_v1::ADD_LIQUIDITY,
    &uniswap_v1::REMOVE_LIQUIDITY,
    &uniswap_v1::NEW_EXCHANGE,
    &uniswap_v2::SWAP,
    &uniswap_v2::MINT,
    &uniswap_v2::BURN,
    &uniswap_v2::SYNC,
    &uniswap_v2::PAIR_CREATED,
    &uniswap_v3::SWAP,
    &uniswap_v3::INITIALIZE,
    &uniswap_v3::MINT,
    &uniswap_v3::COLLECT,
    &uniswap_v3::BURN,
    &uniswap_v3::FLASH,
    &uniswap_v3::INCREASE_OBSERVATION_CARDINALITY_NEXT,
    &uniswap_v3::COLLECT_PROTOCOL,
    &uniswap_v3::SET_FEE_PROTOCOL,
    &uniswap_v3::POOL_CREATED,
    &uniswap_v4::SWAP,
    &uniswap_v4::INITIALIZE,
    &uniswap_v4::MODIFY_LIQUIDITY,
    &uniswap_v4::DONATE,
    &uniswap_v4::PROTOCOL_FEE_UPDATED,
];

/// One specification per event, made once.
static TABLES: LazyLock<Vec<TableSpec>> =
    LazyLock::new(|| EVENTS.iter().map(|event| event::spec(event)).collect());

/// The tier's events.
pub fn events() -> &'static [&'static Event] {
    &EVENTS
}

/// The tier's tables, one per event of [`events`], in its order.
pub fn tables() -> &'static [TableSpec] {
    &TABLES
}
