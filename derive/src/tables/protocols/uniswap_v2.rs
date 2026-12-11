//! Uniswap V2: a pair per two tokens, and the factory that deploys them.
//! Most constant-product exchanges are forks of it and emit these events.

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` of a pair.
pub const SWAP: Event = Event {
    table: "uniswap_v2_pair_evt_swap",
    protocol: "Uniswap V2",
    contract: "Pair",
    name: "Swap",
    topic0: "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
    decoder_version: 1,
    description: "A swap through the pair. Which token is token0 is in the factory's \
                  `PairCreated` row whose `pair` is this row's `contract_address`.",
    params: &[
        indexed(
            "sender",
            "sender",
            Address,
            "The pair's caller, usually a router.",
        ),
        data(
            "amount0In",
            "amount0_in",
            Uint(256),
            "Token0 the pair received, in raw units.",
        ),
        data(
            "amount1In",
            "amount1_in",
            Uint(256),
            "Token1 the pair received, in raw units.",
        ),
        data(
            "amount0Out",
            "amount0_out",
            Uint(256),
            "Token0 the pair paid out, in raw units.",
        ),
        data(
            "amount1Out",
            "amount1_out",
            Uint(256),
            "Token1 the pair paid out, in raw units.",
        ),
        indexed("to", "to", Address, "The address the pair paid."),
    ],
};

/// `Mint` of a pair.
pub const MINT: Event = Event {
    table: "uniswap_v2_pair_evt_mint",
    protocol: "Uniswap V2",
    contract: "Pair",
    name: "Mint",
    topic0: "0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f",
    decoder_version: 1,
    description: "Liquidity added to the pair. The liquidity tokens minted for it are an \
                  ERC-20 `Transfer` of the pair from the zero address, in the same transaction.",
    params: &[
        indexed(
            "sender",
            "sender",
            Address,
            "The pair's caller, usually a router.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 added, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 added, in raw units.",
        ),
    ],
};

/// `Burn` of a pair.
pub const BURN: Event = Event {
    table: "uniswap_v2_pair_evt_burn",
    protocol: "Uniswap V2",
    contract: "Pair",
    name: "Burn",
    topic0: "0xdccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496",
    decoder_version: 1,
    description: "Liquidity removed from the pair.",
    params: &[
        indexed(
            "sender",
            "sender",
            Address,
            "The pair's caller, usually a router.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 removed, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 removed, in raw units.",
        ),
        indexed("to", "to", Address, "The address the pair paid."),
    ],
};

/// `Sync` of a pair.
pub const SYNC: Event = Event {
    table: "uniswap_v2_pair_evt_sync",
    protocol: "Uniswap V2",
    contract: "Pair",
    name: "Sync",
    topic0: "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1",
    decoder_version: 1,
    description: "The pair's reserves after a swap, a mint, a burn or a `sync`: one row each \
                  time they are written.",
    params: &[
        data(
            "reserve0",
            "reserve0",
            Uint(112),
            "The pair's reserve of token0 after the change, in raw units.",
        ),
        data(
            "reserve1",
            "reserve1",
            Uint(112),
            "The pair's reserve of token1 after the change, in raw units.",
        ),
    ],
};

/// `PairCreated` of the factory.
pub const PAIR_CREATED: Event = Event {
    table: "uniswap_v2_factory_evt_pair_created",
    protocol: "Uniswap V2",
    contract: "Factory",
    name: "PairCreated",
    topic0: "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9",
    decoder_version: 1,
    description: "The deployment of a pair. `contract_address` is the factory, which tells one \
                  fork's pairs from another's.",
    params: &[
        indexed(
            "token0",
            "token0",
            Address,
            "The pair's token0: of its two tokens, the one with the lower address.",
        ),
        indexed("token1", "token1", Address, "The pair's token1."),
        data("pair", "pair", Address, "The pair deployed."),
        data(
            "",
            "pair_count",
            Uint(256),
            "In Uniswap V2's factory, the number of pairs it has created, this one included.",
        ),
    ],
};
