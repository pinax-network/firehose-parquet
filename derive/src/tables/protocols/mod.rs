//! The protocols tier (#762): the events of DEX protocols, one table each.
//!
//! The first 80 EVM events follow `pinax-network/substreams-evm-dex` at
//! `d8c3634` and its pinned `substreams-abis` v2.0.0 at `6d4dd57`. Later
//! additions cite the contract interfaces in their modules. The 22 layouts
//! after v2.5 match the [shared Ethereum bindings](https://github.com/pinax-network/substreams-abis/tree/b2eba7ef2f4f18a22f7b1aa39269f0ba1a66db50/abi/dex).
//! This module lists each [`Event`]. [`super::event`] builds its table
//! specification and derives the rows.
//!
//! The tier leaves out three groups.
//!
//! - Tron-only events (SunPump and JustSwap's `TrxPurchase`).
//! - The admin events listed in #762, such as ownership changes, pauses
//!   and parameter setters. Many contracts emit the same signatures.
//!   Uniswap V3's `SetFeeProtocol` and V4's `ProtocolFeeUpdated` stay in
//!   the tier because the swap event omits the protocol's share.
//! - Pool registries, prices and swaps normalized across protocols. These
//!   need state beyond a single event.
//!
//! A table holds the event from every contract that emits it, including
//! forks. Each signature (`topic0`) belongs to one table, named for the
//! first protocol to declare it.
//!
//! Adding an event to [`EVENTS`] adds a table and leaves existing tables
//! alone. Changing an event's parameters, types or columns also needs a
//! new table (#762, "One root for every protocol"). A fix to the rules
//! that preserves the columns raises the table's decoder version.

pub mod aerodrome;
pub mod algebra;
pub mod balancer;
pub mod bancor;
pub mod cow;
pub mod curve;
pub mod dodo;
pub mod erc4626_hook;
pub mod eulerswap;
pub mod fluid;
pub mod kyber_elastic;
pub mod maverick_v2;
pub mod metric;
pub mod pancakeswap_v3;
pub mod propamm;
pub mod traderjoe;
pub mod uniswap_v1;
pub mod uniswap_v2;
pub mod uniswap_v3;
pub mod uniswap_v4;
pub mod velodrome_slipstream;
pub mod woofi;

#[cfg(test)]
mod tests;

use std::sync::LazyLock;

use super::event::{self, Event};
use super::TableSpec;

/// Every event of the tier in run order, grouped by protocol and contract.
static EVENTS: [&Event; 106] = [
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
    &aerodrome::SWAP,
    &aerodrome::SYNC,
    &aerodrome::BURN,
    &aerodrome::FEES,
    &aerodrome::CLAIM,
    &aerodrome::POOL_CREATED,
    &balancer::SWAP,
    &balancer::LIQUIDITY_ADDED,
    &balancer::LIQUIDITY_REMOVED,
    &balancer::POOL_INITIALIZED,
    &balancer::POOL_REGISTERED,
    &bancor::ACTIVATION,
    &bancor::CONVERSION,
    &bancor::LIQUIDITY_ADDED,
    &bancor::LIQUIDITY_REMOVED,
    &bancor::TOKEN_RATE_UPDATE,
    &bancor::CONVERTER_ANCHOR_ADDED,
    &bancor::CONVERTER_ANCHOR_REMOVED,
    &bancor::CONVERTIBLE_TOKEN_ADDED,
    &bancor::CONVERTIBLE_TOKEN_REMOVED,
    &bancor::LIQUIDITY_POOL_ADDED,
    &bancor::LIQUIDITY_POOL_REMOVED,
    &bancor::SMART_TOKEN_ADDED,
    &bancor::SMART_TOKEN_REMOVED,
    &bancor::NEW_CONVERTER,
    &bancor::LEGACY_NEW_CONVERTER,
    &cow::INTERACTION,
    &cow::ORDER_INVALIDATED,
    &cow::PRE_SIGNATURE,
    &cow::SETTLEMENT,
    &cow::TRADE,
    &curve::POOL_TOKEN_EXCHANGE,
    &curve::POOL_ADD_LIQUIDITY,
    &curve::POOL_REMOVE_LIQUIDITY,
    &curve::POOL_REMOVE_LIQUIDITY_ONE,
    &curve::POOL_REMOVE_LIQUIDITY_IMBALANCE,
    &curve::FACTORY_PLAIN_POOL_DEPLOYED,
    &curve::FACTORY_META_POOL_DEPLOYED,
    &curve::FACTORY_BASE_POOL_ADDED,
    &curve::FACTORY_LIQUIDITY_GAUGE_DEPLOYED,
    &curve::CRYPTOSWAP_TOKEN_EXCHANGE,
    &curve::CRYPTOSWAP_ADD_LIQUIDITY,
    &curve::CRYPTOSWAP_REMOVE_LIQUIDITY,
    &curve::CRYPTOSWAP_REMOVE_LIQUIDITY_ONE,
    &curve::CRYPTOSWAP_CLAIM_ADMIN_FEE,
    &curve::CRYPTOSWAP_FACTORY_CRYPTO_POOL_DEPLOYED,
    &curve::CRYPTOSWAP_FACTORY_LIQUIDITY_GAUGE_DEPLOYED,
    &dodo::ORDER_HISTORY,
    &kyber_elastic::BURN_R_TOKENS,
    &traderjoe::SWAP,
    &traderjoe::DEPOSITED_TO_BINS,
    &traderjoe::WITHDRAWN_FROM_BINS,
    &traderjoe::COMPOSITION_FEES,
    &traderjoe::LB_PAIR_CREATED,
    &woofi::WOO_SWAP,
    // DYORSwap shares both V2 signatures. Slipstream shares V3's Swap.
    &velodrome_slipstream::POOL_CREATED,
    &eulerswap::SWAP,
    &erc4626_hook::HOOK_SWAP,
    &pancakeswap_v3::SWAP,
    // Keep the v2.5 inventory above in order. Algebra pools that use the
    // seven-field Swap still go to the original V3 table.
    &algebra::POOL,
    &algebra::CUSTOM_POOL,
    &algebra::SWAP,
    &balancer::V1_LOG_NEW_POOL,
    &balancer::V1_LOG_SWAP,
    &balancer::V2_POOL_REGISTERED,
    &balancer::V2_TOKENS_REGISTERED,
    &balancer::V2_SWAP,
    &curve::TRICRYPTO_POOL_DEPLOYED,
    &curve::TWOCRYPTO_POOL_DEPLOYED,
    &curve::CRYPTOSWAP_NG_TOKEN_EXCHANGE,
    &dodo::NEW_DPP,
    &dodo::NEW_DSP,
    &dodo::NEW_DVM,
    &dodo::DODO_SWAP,
    &fluid::DEX_T1_DEPLOYED,
    &fluid::SWAP,
    &maverick_v2::POOL_CREATED,
    &maverick_v2::POOL_SWAP,
    &metric::POOL_CREATED,
    &metric::SWAP,
    &propamm::SWAPPED,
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
