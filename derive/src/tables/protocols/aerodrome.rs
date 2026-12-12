//! Aerodrome pools and their factory. A pool's `Mint` shares the signature and
//! indexed parameters of Uniswap V2's `Mint`. Both go to
//! `uniswap_v2_pair_evt_mint`.

use crate::tables::abi::AbiType::{Address, Bool, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` of `Pool`.
pub const SWAP: Event = Event {
    table: "aerodrome_pool_evt_swap",
    protocol: "Aerodrome",
    contract: "Pool",
    name: "Swap",
    topic0: "0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b",
    decoder_version: 1,
    description: "A swap through the pool. The factory's `PoolCreated` event identifies the two \
                  tokens and the pool's curve.",
    params: &[
        indexed("sender", "sender", Address, "The pool's caller."),
        indexed("to", "to", Address, "The recipient of the output."),
        data(
            "amount0In",
            "amount0_in",
            Uint(256),
            "Token0 received by the pool, in raw units.",
        ),
        data(
            "amount1In",
            "amount1_in",
            Uint(256),
            "Token1 received by the pool, in raw units.",
        ),
        data(
            "amount0Out",
            "amount0_out",
            Uint(256),
            "Token0 paid by the pool, in raw units.",
        ),
        data(
            "amount1Out",
            "amount1_out",
            Uint(256),
            "Token1 paid by the pool, in raw units.",
        ),
    ],
};

/// `Sync` of `Pool`.
pub const SYNC: Event = Event {
    table: "aerodrome_pool_evt_sync",
    protocol: "Aerodrome",
    contract: "Pool",
    name: "Sync",
    topic0: "0xcf2aa50876cdfbb541206f89af0ee78d44a2abf8d328e37fa4917f982149848a",
    decoder_version: 1,
    description: "The reserves after a pool update. Each reserve occupies a full 256-bit word.",
    params: &[
        data(
            "reserve0",
            "reserve0",
            Uint(256),
            "The pool's token0 reserve, in raw units.",
        ),
        data(
            "reserve1",
            "reserve1",
            Uint(256),
            "The pool's token1 reserve, in raw units.",
        ),
    ],
};

/// `Burn` of `Pool`.
pub const BURN: Event = Event {
    table: "aerodrome_pool_evt_burn",
    protocol: "Aerodrome",
    contract: "Pool",
    name: "Burn",
    topic0: "0x5d624aa9c148153ab3446c1b154f660ee7701e549fe9b62dab7171b1c80e6fa2",
    decoder_version: 1,
    description: "Liquidity withdrawn from the pool by burning pool tokens.",
    params: &[
        indexed("sender", "sender", Address, "The pool's caller."),
        indexed(
            "to",
            "to",
            Address,
            "The recipient of the withdrawn tokens.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 withdrawn, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 withdrawn, in raw units.",
        ),
    ],
};

/// `Fees` of `Pool`.
pub const FEES: Event = Event {
    table: "aerodrome_pool_evt_fees",
    protocol: "Aerodrome",
    contract: "Pool",
    name: "Fees",
    topic0: "0x112c256902bf554b6ed882d2936687aaeb4225e8cd5b51303c90ca6cf43a8602",
    decoder_version: 1,
    description: "Fees accrued on a swap. A later `Claim` records fees paid out.",
    params: &[
        indexed("sender", "sender", Address, "The caller of the pool."),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Fees in token0, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Fees in token1, in raw units.",
        ),
    ],
};

/// `Claim` of `Pool`.
pub const CLAIM: Event = Event {
    table: "aerodrome_pool_evt_claim",
    protocol: "Aerodrome",
    contract: "Pool",
    name: "Claim",
    topic0: "0x865ca08d59f5cb456e85cd2f7ef63664ea4f73327414e9d8152c4158b0e94645",
    decoder_version: 1,
    description: "Accrued fees paid to a recipient.",
    params: &[
        indexed("sender", "sender", Address, "The caller claiming the fees."),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The recipient of the fees.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 claimed, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 claimed, in raw units.",
        ),
    ],
};

/// `PoolCreated` of `PoolFactory`.
pub const POOL_CREATED: Event = Event {
    table: "aerodrome_pool_factory_evt_pool_created",
    protocol: "Aerodrome",
    contract: "PoolFactory",
    name: "PoolCreated",
    topic0: "0x2128d88d14c80cb081c1252a5acff7a264671bf199ce226b53788fb26065005e",
    decoder_version: 1,
    description: "The factory's deployment of a stable or volatile pool. A token pair may have \
                  both kinds.",
    params: &[
        indexed("token0", "token0", Address, "The pool's first token."),
        indexed("token1", "token1", Address, "The pool's second token."),
        indexed(
            "stable",
            "stable",
            Bool,
            "True for a stable pool, false for a volatile pool.",
        ),
        data("pool", "pool", Address, "The deployed pool."),
        data(
            "",
            "pool_count",
            Uint(256),
            "The number of pools the factory has created, including this one.",
        ),
    ],
};
