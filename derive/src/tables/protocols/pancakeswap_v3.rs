//! [PancakeSwap V3 pool interface](https://github.com/pancakeswap/pancake-v3-contracts/blob/main/projects/v3-core/contracts/interfaces/pool/IPancakeV3PoolEvents.sol).
//! The two protocol fee words distinguish this event from Uniswap V3.

use crate::tables::abi::AbiType::{Address, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// Swap deltas are signed pool balance changes. Fees are separate metadata.
pub const SWAP: Event = Event {
    table: "pancakeswap_v3_pool_evt_swap",
    protocol: "PancakeSwap V3",
    contract: "Pool",
    name: "Swap",
    topic0: "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83",
    decoder_version: 1,
    description: "A swap through a pool. Join the emitter to the approved factory's PoolCreated in \
                  `uniswap_v3_factory_evt_pool_created`. The two protocol fees are already accounted \
                  for in the swap amounts.",
    params: &[
        indexed("sender", "sender", Address, "The pool's caller."),
        indexed("recipient", "recipient", Address, "The recipient of the swap output."),
        data("amount0","amount0",Int(256),"Signed change in token0 balance. Positive is input."),
        data("amount1","amount1",Int(256),"Signed change in token1 balance. Positive is input."),
        data("sqrtPriceX96","sqrt_price_x96",Uint(160),"The square root of the pool price after the swap, scaled by 2^96."),
        data("liquidity","liquidity",Uint(128),"The pool's in-range liquidity after the swap."),
        data("tick","tick",Int(24),"The tick after the swap."),
        data("protocolFeesToken0","protocol_fees_token0",Uint(128),"Protocol fee in raw units of token0."),
        data("protocolFeesToken1","protocol_fees_token1",Uint(128),"Protocol fee in raw units of token1."),
    ],
};
