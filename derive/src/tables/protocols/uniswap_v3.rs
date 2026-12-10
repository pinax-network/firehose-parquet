//! Uniswap V3: a pool per two tokens and fee, with liquidity in tick ranges,
//! and the factory that deploys them.
//!
//! A tick is signed. `substreams-evm-dex` writes a negative one as 0
//! (#762); these tables hold the tick the event holds.

use crate::tables::abi::AbiType::{Address, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` of a pool.
pub const SWAP: Event = Event {
    table: "uniswap_v3_pool_evt_swap",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Swap",
    topic0: "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",
    decoder_version: 1,
    description: "A swap through the pool. Its tokens and fee are in the factory's \
                  `PoolCreated` row whose `pool` is this row's `contract_address`.",
    params: &[
        indexed(
            "sender",
            "sender",
            Address,
            "The pool's caller, usually a router.",
        ),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The address the pool paid.",
        ),
        data(
            "amount0",
            "amount0",
            Int(256),
            "The change of the pool's token0 balance, in raw units: positive when the pool \
             received token0, negative when it paid it out.",
        ),
        data(
            "amount1",
            "amount1",
            Int(256),
            "The change of the pool's token1 balance, in raw units: positive when the pool \
             received token1, negative when it paid it out.",
        ),
        data(
            "sqrtPriceX96",
            "sqrt_price_x96",
            Uint(160),
            "The pool's price after the swap: the square root of token1 per token0 in raw \
             units, times 2^96.",
        ),
        data(
            "liquidity",
            "liquidity",
            Uint(128),
            "The pool's liquidity in range after the swap.",
        ),
        data(
            "tick",
            "tick",
            Int(24),
            "The pool's tick after the swap: the logarithm of its price to the base 1.0001, \
             rounded down.",
        ),
    ],
};

/// `Initialize` of a pool.
pub const INITIALIZE: Event = Event {
    table: "uniswap_v3_pool_evt_initialize",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Initialize",
    topic0: "0x98636036cb66a9c19a37435efc1e90142190214e8abeb821bdba3f2990dd4c95",
    decoder_version: 1,
    description: "The pool's first price, set once before any liquidity is added.",
    params: &[
        data(
            "sqrtPriceX96",
            "sqrt_price_x96",
            Uint(160),
            "The pool's first price: the square root of token1 per token0 in raw units, times \
             2^96.",
        ),
        data("tick", "tick", Int(24), "The pool's first tick."),
    ],
};

/// `Mint` of a pool.
pub const MINT: Event = Event {
    table: "uniswap_v3_pool_evt_mint",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Mint",
    topic0: "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde",
    decoder_version: 1,
    description: "Liquidity added to a position: an owner and a tick range.",
    params: &[
        data(
            "sender",
            "sender",
            Address,
            "The pool's caller, usually the position manager.",
        ),
        indexed(
            "owner",
            "owner",
            Address,
            "The owner of the position: the position manager's address for a position it holds \
             as an NFT.",
        ),
        indexed(
            "tickLower",
            "tick_lower",
            Int(24),
            "The lower tick of the position.",
        ),
        indexed(
            "tickUpper",
            "tick_upper",
            Int(24),
            "The upper tick of the position.",
        ),
        data("amount", "amount", Uint(128), "The liquidity added."),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 paid for it, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 paid for it, in raw units.",
        ),
    ],
};

/// `Collect` of a pool.
pub const COLLECT: Event = Event {
    table: "uniswap_v3_pool_evt_collect",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Collect",
    topic0: "0x70935338e69775456a85ddef226c395fb668b63fa0115f5f20610b388e6ca9c0",
    decoder_version: 1,
    description: "Tokens paid out of a position: the fees it earned and what a `Burn` freed.",
    params: &[
        indexed("owner", "owner", Address, "The owner of the position."),
        data(
            "recipient",
            "recipient",
            Address,
            "The address the pool paid.",
        ),
        indexed(
            "tickLower",
            "tick_lower",
            Int(24),
            "The lower tick of the position.",
        ),
        indexed(
            "tickUpper",
            "tick_upper",
            Int(24),
            "The upper tick of the position.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(128),
            "Token0 paid out, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(128),
            "Token1 paid out, in raw units.",
        ),
    ],
};

/// `Burn` of a pool.
pub const BURN: Event = Event {
    table: "uniswap_v3_pool_evt_burn",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Burn",
    topic0: "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c",
    decoder_version: 1,
    description: "Liquidity removed from a position. The tokens stay in the pool until a \
                  `Collect` pays them out.",
    params: &[
        indexed("owner", "owner", Address, "The owner of the position."),
        indexed(
            "tickLower",
            "tick_lower",
            Int(24),
            "The lower tick of the position.",
        ),
        indexed(
            "tickUpper",
            "tick_upper",
            Int(24),
            "The upper tick of the position.",
        ),
        data("amount", "amount", Uint(128), "The liquidity removed."),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 it freed, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 it freed, in raw units.",
        ),
    ],
};

/// `Flash` of a pool.
pub const FLASH: Event = Event {
    table: "uniswap_v3_pool_evt_flash",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "Flash",
    topic0: "0xbdbdb71d7860376ba52b25a5028beea23581364a40522f6bcfb86bb1f2dca633",
    decoder_version: 1,
    description: "A flash loan: tokens lent and repaid with a fee within one call.",
    params: &[
        indexed("sender", "sender", Address, "The pool's caller."),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The address the pool lent to.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Token0 lent, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Token1 lent, in raw units.",
        ),
        data(
            "paid0",
            "paid0",
            Uint(256),
            "Token0 paid for the loan, in raw units: the fee, or more.",
        ),
        data(
            "paid1",
            "paid1",
            Uint(256),
            "Token1 paid for the loan, in raw units: the fee, or more.",
        ),
    ],
};

/// `IncreaseObservationCardinalityNext` of a pool.
pub const INCREASE_OBSERVATION_CARDINALITY_NEXT: Event = Event {
    table: "uniswap_v3_pool_evt_increase_observation_cardinality_next",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "IncreaseObservationCardinalityNext",
    topic0: "0xac49e518f90a358f652e4400164f05a5d8f7e35e7747279bc3a93dbf584e125a",
    decoder_version: 1,
    description: "A raise of the number of price observations the pool's oracle will keep.",
    params: &[
        data(
            "observationCardinalityNextOld",
            "observation_cardinality_next_old",
            Uint(16),
            "The number of observations before.",
        ),
        data(
            "observationCardinalityNextNew",
            "observation_cardinality_next_new",
            Uint(16),
            "The number of observations after.",
        ),
    ],
};

/// `CollectProtocol` of a pool.
pub const COLLECT_PROTOCOL: Event = Event {
    table: "uniswap_v3_pool_evt_collect_protocol",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "CollectProtocol",
    topic0: "0x596b573906218d3411850b26a6b437d6c4522fdb43d2d2386263f86d50b8b151",
    decoder_version: 1,
    description: "Protocol fees paid out of the pool to the factory's owner or its recipient.",
    params: &[
        indexed("sender", "sender", Address, "The pool's caller."),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The address the pool paid.",
        ),
        data(
            "amount0",
            "amount0",
            Uint(128),
            "Token0 paid out, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(128),
            "Token1 paid out, in raw units.",
        ),
    ],
};

/// `SetFeeProtocol` of a pool.
pub const SET_FEE_PROTOCOL: Event = Event {
    table: "uniswap_v3_pool_evt_set_fee_protocol",
    protocol: "Uniswap V3",
    contract: "Pool",
    name: "SetFeeProtocol",
    topic0: "0x973d8d92bb299f4af6ce49b52a8adb85ae46b9f214c4c4fc06ac77401237b133",
    decoder_version: 1,
    description: "A change of the share of the pool's swap fees that goes to the protocol, set \
                  by the factory's owner. In Uniswap V3's pool a share is a divisor: 0 for no \
                  protocol fee, or 4 to 10 for one part in that many of the fees paid in that \
                  token. No swap event carries it: the share in force at a swap is that of the \
                  pool's last row here before it, and none before the first.",
    params: &[
        data(
            "feeProtocol0Old",
            "fee_protocol0_old",
            Uint(8),
            "The protocol's share of the fees paid in token0, before.",
        ),
        data(
            "feeProtocol1Old",
            "fee_protocol1_old",
            Uint(8),
            "The protocol's share of the fees paid in token1, before.",
        ),
        data(
            "feeProtocol0New",
            "fee_protocol0_new",
            Uint(8),
            "The protocol's share of the fees paid in token0, after.",
        ),
        data(
            "feeProtocol1New",
            "fee_protocol1_new",
            Uint(8),
            "The protocol's share of the fees paid in token1, after.",
        ),
    ],
};

/// `PoolCreated` of the factory.
pub const POOL_CREATED: Event = Event {
    table: "uniswap_v3_factory_evt_pool_created",
    protocol: "Uniswap V3",
    contract: "Factory",
    name: "PoolCreated",
    topic0: "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118",
    decoder_version: 1,
    description: "The deployment of a pool. `contract_address` is the factory, which tells one \
                  fork's pools from another's.",
    params: &[
        indexed(
            "token0",
            "token0",
            Address,
            "The pool's token0: of its two tokens, the one with the lower address.",
        ),
        indexed("token1", "token1", Address, "The pool's token1."),
        indexed(
            "fee",
            "fee",
            Uint(24),
            "The pool's swap fee, in hundredths of a basis point: 3000 is 0.3%.",
        ),
        data(
            "tickSpacing",
            "tick_spacing",
            Int(24),
            "The spacing of the ticks a position of the pool may start or end at.",
        ),
        data("pool", "pool", Address, "The pool deployed."),
    ],
};
