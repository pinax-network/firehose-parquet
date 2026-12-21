//! [Algebra factory](https://github.com/cryptoalgebra/Algebra/blob/master/src/core/contracts/interfaces/IAlgebraFactory.sol)
//! and [pool](https://github.com/cryptoalgebra/Algebra/blob/master/src/core/contracts/interfaces/pool/IAlgebraPoolEvents.sol).
//! Older pools emit the existing seven-field Uniswap V3 swap layout.

use crate::tables::abi::AbiType::{Address, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Pool` of the factory.
pub const POOL: Event = Event {
    table: "algebra_factory_evt_pool",
    protocol: "Algebra",
    contract: "Factory",
    name: "Pool",
    topic0: "0x91ccaa7a278130b65168c3a0c8d3bcae84cf5e43704342bd3ec0b59e59c036db",
    decoder_version: 1,
    description: "The factory created a pool for an ordered token pair.",
    params: &[
        indexed("token0", "token0", Address, "The pool's first token."),
        indexed("token1", "token1", Address, "The pool's second token."),
        data("pool", "pool", Address, "The deployed pool."),
    ],
};

/// `CustomPool` includes the custom deployer in the pool key.
pub const CUSTOM_POOL: Event = Event {
    table: "algebra_factory_evt_custom_pool",
    protocol: "Algebra",
    contract: "Factory",
    name: "CustomPool",
    topic0: "0x8a5f030f5fc13b04a1e4ef7c47177e3d76b0e80e1d9be9843db37caa5b7b9b8f",
    decoder_version: 1,
    description: "The factory created a pool through a custom deployer.",
    params: &[
        indexed(
            "deployer",
            "deployer",
            Address,
            "The custom deployer contract.",
        ),
        indexed("token0", "token0", Address, "The pool's first token."),
        indexed("token1", "token1", Address, "The pool's second token."),
        data("pool", "pool", Address, "The deployed pool."),
    ],
};

/// `Swap` with both override and plugin fees.
pub const SWAP: Event = Event {
    table: "algebra_pool_evt_swap",
    protocol: "Algebra",
    contract: "Pool",
    name: "Swap",
    topic0: "0x121cb44ee54098b1a04743c487e7460d8dd429b27f88b1f4d4767396e1a59f79",
    decoder_version: 1,
    description: "The pool's signed token deltas, post-swap state and fees.",
    params: &[
        indexed("sender", "sender", Address, "The caller of the pool."),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The recipient of the output.",
        ),
        data(
            "amount0",
            "amount0",
            Int(256),
            "Change in the pool's token0 balance, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Int(256),
            "Change in the pool's token1 balance, in raw units.",
        ),
        data(
            "price",
            "price",
            Uint(160),
            "The square root of the price after the swap, in Q64.96.",
        ),
        data(
            "liquidity",
            "liquidity",
            Uint(128),
            "Active liquidity after the swap.",
        ),
        data("tick", "tick", Int(24), "The tick after the swap."),
        data("overrideFee", "override_fee", Uint(24), "The fee override."),
        data(
            "pluginFee",
            "plugin_fee",
            Uint(24),
            "The fee for the plugin.",
        ),
    ],
};
