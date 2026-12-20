//! [EulerSwap v1 events](https://github.com/euler-xyz/euler-swap/blob/eulerswap-1.0/src/Events.sol).

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` emitted by an EulerSwap pool.
pub const SWAP: Event = Event {
    table: "eulerswap_pool_evt_swap",
    protocol: "EulerSwap",
    contract: "Pool",
    name: "Swap",
    topic0: "0x4813b0ad1586a6c47f088a07b488c1eadc58e7e7a9c3f1a71b3f33c5379133aa",
    decoder_version: 1,
    description: "A direct swap or a swap through the pool's Uniswap V4 hook. The pool \
                  reports inputs after fees and its new reserves.",
    params: &[
        indexed(
            "sender",
            "sender",
            Address,
            "The swap initiator, or the router for a hook swap.",
        ),
        data(
            "amount0In",
            "amount0_in",
            Uint(256),
            "Asset0 received after fees, in raw units.",
        ),
        data(
            "amount1In",
            "amount1_in",
            Uint(256),
            "Asset1 received after fees, in raw units.",
        ),
        data(
            "amount0Out",
            "amount0_out",
            Uint(256),
            "Asset0 paid out, in raw units.",
        ),
        data(
            "amount1Out",
            "amount1_out",
            Uint(256),
            "Asset1 paid out, in raw units.",
        ),
        data(
            "reserve0",
            "reserve0",
            Uint(112),
            "The new reserve of asset0, in raw units.",
        ),
        data(
            "reserve1",
            "reserve1",
            Uint(112),
            "The new reserve of asset1, in raw units.",
        ),
        indexed(
            "to",
            "to",
            Address,
            "The recipient, or the PoolManager for a hook swap.",
        ),
    ],
};
