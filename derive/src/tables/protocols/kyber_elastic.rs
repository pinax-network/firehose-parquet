//! Kyber Elastic. Its other events in substreams-evm-dex share signatures
//! and indexed layouts with Uniswap V3. `Swap`, `Mint`, `Burn`, `Flash` and
//! `Initialize` go to `uniswap_v3_pool_evt_*` and `PoolCreated` to
//! `uniswap_v3_factory_evt_pool_created`.

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, indexed, Event};

/// `BurnRTokens` of `Pool`.
pub const BURN_R_TOKENS: Event = Event {
    table: "kyber_elastic_pool_evt_burn_r_tokens",
    protocol: "Kyber Elastic",
    contract: "Pool",
    name: "BurnRTokens",
    topic0: "0x324487c99a1f7f0e3127499a548452d3a198e78ccd07add913cb93d59f0f039b",
    decoder_version: 1,
    description: "Reinvestment tokens burned to redeem the two pool tokens.",
    params: &[
        indexed(
            "owner",
            "owner",
            Address,
            "The owner of the reinvestment tokens.",
        ),
        data(
            "qty",
            "qty",
            Uint(256),
            "Reinvestment tokens burned, in raw units.",
        ),
        data(
            "qty0",
            "qty0",
            Uint(256),
            "Token0 amount reported for the burn, in raw units.",
        ),
        data(
            "qty1",
            "qty1",
            Uint(256),
            "Token1 amount reported for the burn, in raw units.",
        ),
    ],
};
