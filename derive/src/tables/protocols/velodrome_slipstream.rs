//! [Slipstream factory](https://github.com/velodrome-finance/slipstream/blob/main/contracts/core/interfaces/ICLFactory.sol).
//! The pools use the existing Uniswap V3 `Swap` signature.

use crate::tables::abi::AbiType::{Address, Int};
use crate::tables::event::{data, indexed, Event};

/// `PoolCreated` identifies pools by token pair and tick spacing.
pub const POOL_CREATED: Event = Event {
    table: "velodrome_slipstream_factory_evt_pool_created",
    protocol: "Velodrome Slipstream",
    contract: "Factory",
    name: "PoolCreated",
    topic0: "0xab0d57f0df537bb25e80245ef7748fa62353808c54d6e528a9dd20887aed9ac2",
    decoder_version: 1,
    description: "The factory created a concentrated liquidity pool. Use the factory's \
                  `contract_address` for attribution and join `pool` to the emitting contract \
                  in `uniswap_v3_pool_evt_swap`. The event omits the swap fee.",
    params: &[
        indexed("token0", "token0", Address, "The pool's first token."),
        indexed("token1", "token1", Address, "The pool's second token."),
        indexed(
            "tickSpacing",
            "tick_spacing",
            Int(24),
            "The spacing between usable ticks.",
        ),
        data(
            "pool",
            "pool",
            Address,
            "The pool deployed by this factory.",
        ),
    ],
};
