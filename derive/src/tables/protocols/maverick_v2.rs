//! Maverick V2 factory and pool events. The swap request is a static tuple.

use crate::tables::abi::AbiType::{Address, Bool, Int, Tuple, Uint};
use crate::tables::event::{data, Event};

/// [`PoolCreated` of `Factory`](https://github.com/maverickprotocol/maverick-v2-examples/blob/68e4d2fe5b03a62738d47c39e241c78c072ec605/solidity/src/interfaces/IMaverickV2Factory.sol#L35-L47).
pub const POOL_CREATED: Event = Event {
    table: "maverick_v2_factory_evt_pool_created",
    protocol: "Maverick V2",
    contract: "Factory",
    name: "PoolCreated",
    topic0: "0x848331e408557f4b7eb6561ca1c18a3ac43004fbe64b8b5bce613855cfdf22d2",
    decoder_version: 1,
    description: "The factory deployed a pool for tokens A and B.",
    params: &[
        data("poolAddress", "pool_address", Address, "The pool contract."),
        data(
            "protocolFeeRatio",
            "protocol_fee_ratio",
            Uint(8),
            "The protocol fee ratio.",
        ),
        data(
            "feeAIn",
            "fee_a_in",
            Uint(256),
            "The fee when the input is token A.",
        ),
        data(
            "feeBIn",
            "fee_b_in",
            Uint(256),
            "The fee when the input is token B.",
        ),
        data(
            "tickSpacing",
            "tick_spacing",
            Uint(256),
            "The spacing between ticks.",
        ),
        data("lookback", "lookback", Uint(256), "The lookback interval."),
        data(
            "activeTick",
            "active_tick",
            Int(32),
            "The initial active tick.",
        ),
        data("tokenA", "token_a", Address, "The pool's token A."),
        data("tokenB", "token_b", Address, "The pool's token B."),
        data(
            "kinds",
            "kinds",
            Uint(8),
            "The bin kinds allowed by the pool.",
        ),
        data("accessor", "accessor", Address, "The pool's accessor."),
    ],
};

/// [`PoolSwap` of `Pool`](https://github.com/maverickprotocol/maverick-v2-examples/blob/68e4d2fe5b03a62738d47c39e241c78c072ec605/solidity/src/interfaces/IMaverickV2Pool.sol#L30).
pub const POOL_SWAP: Event = Event {
    table: "maverick_v2_pool_evt_pool_swap",
    protocol: "Maverick V2",
    contract: "Pool",
    name: "PoolSwap",
    topic0: "0x103ed084e94a44c8f5f6ba8e3011507c41063177e29949083c439777d8d63f60",
    decoder_version: 1,
    description: "A swap with a request tuple and the actual input and output amounts.",
    params: &[
        data("sender", "sender", Address, "The caller of the pool."),
        data(
            "recipient",
            "recipient",
            Address,
            "The recipient of the output.",
        ),
        data(
            "params",
            "params",
            Tuple(&[
                ("amount", Uint(256)),
                ("token_a_in", Bool),
                ("exact_output", Bool),
                ("tick_limit", Int(32)),
            ]),
            "The requested amount, direction, exact output flag and tick limit.",
        ),
        data(
            "amountIn",
            "amount_in",
            Uint(256),
            "Input tokens, in raw units.",
        ),
        data(
            "amountOut",
            "amount_out",
            Uint(256),
            "Output tokens, in raw units.",
        ),
    ],
};
