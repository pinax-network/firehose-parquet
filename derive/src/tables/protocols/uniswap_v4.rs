//! Uniswap V4: every pool lives in one contract, the PoolManager, and is
//! named by an id, the hash of its key (two currencies, fee, tick spacing
//! and hooks contract). So `contract_address` is the PoolManager in every
//! row, and `id` is what a pool's rows share.

use crate::tables::abi::AbiType::{Address, Bytes32, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// What every `id` says.
const ID: &str = "The pool: the hash of its key, as the PoolManager's `Initialize` row with the \
                  same `id` spells it out.";

/// `Swap` of the PoolManager.
pub const SWAP: Event = Event {
    table: "uniswap_v4_pool_manager_evt_swap",
    protocol: "Uniswap V4",
    contract: "PoolManager",
    name: "Swap",
    topic0: "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f",
    decoder_version: 1,
    description: "A swap through a pool of the PoolManager.",
    params: &[
        indexed("id", "id", Bytes32, ID),
        indexed(
            "sender",
            "sender",
            Address,
            "The PoolManager's caller, usually a router.",
        ),
        data(
            "amount0",
            "amount0",
            Int(128),
            "The swap's signed amount of currency0, in raw units, as the PoolManager emits it. \
             Its sign is one side of the swap and that of `amount1` the other.",
        ),
        data(
            "amount1",
            "amount1",
            Int(128),
            "The swap's signed amount of currency1, in raw units, as the PoolManager emits it.",
        ),
        data(
            "sqrtPriceX96",
            "sqrt_price_x96",
            Uint(160),
            "The pool's price after the swap: the square root of currency1 per currency0 in \
             raw units, times 2^96.",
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
        data(
            "fee",
            "fee",
            Uint(24),
            "The whole fee the swap paid, in hundredths of a basis point: 3000 is 0.3%. It \
             joins the pool's protocol fee for the swap's direction, taken first, and the \
             liquidity providers' fee on what is left: `protocol + lp - protocol * lp / \
             1000000`. Where the pool has no protocol fee it is the liquidity providers' fee.",
        ),
    ],
};

/// `Initialize` of the PoolManager.
pub const INITIALIZE: Event = Event {
    table: "uniswap_v4_pool_manager_evt_initialize",
    protocol: "Uniswap V4",
    contract: "PoolManager",
    name: "Initialize",
    topic0: "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438",
    decoder_version: 1,
    description: "The creation of a pool: its key and its first price.",
    params: &[
        indexed(
            "id",
            "id",
            Bytes32,
            "The pool: the hash of its key, which is `currency0`, `currency1`, `fee`, \
             `tick_spacing` and `hooks`.",
        ),
        indexed(
            "currency0",
            "currency0",
            Address,
            "The pool's currency0: of its two currencies, the one with the lower address. The \
             zero address is the chain's native currency.",
        ),
        indexed("currency1", "currency1", Address, "The pool's currency1."),
        data(
            "fee",
            "fee",
            Uint(24),
            "The pool's swap fee, in hundredths of a basis point, or 8388608 (`0x800000`) for \
             a fee its hooks set per swap.",
        ),
        data(
            "tickSpacing",
            "tick_spacing",
            Int(24),
            "The spacing of the ticks a position of the pool may start or end at.",
        ),
        data(
            "hooks",
            "hooks",
            Address,
            "The pool's hooks contract; the zero address for none.",
        ),
        data(
            "sqrtPriceX96",
            "sqrt_price_x96",
            Uint(160),
            "The pool's first price: the square root of currency1 per currency0 in raw units, \
             times 2^96.",
        ),
        data("tick", "tick", Int(24), "The pool's first tick."),
    ],
};

/// `ModifyLiquidity` of the PoolManager.
pub const MODIFY_LIQUIDITY: Event = Event {
    table: "uniswap_v4_pool_manager_evt_modify_liquidity",
    protocol: "Uniswap V4",
    contract: "PoolManager",
    name: "ModifyLiquidity",
    topic0: "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec",
    decoder_version: 1,
    description: "Liquidity added to or removed from a position of a pool.",
    params: &[
        indexed("id", "id", Bytes32, ID),
        indexed(
            "sender",
            "sender",
            Address,
            "The PoolManager's caller, usually the position manager: the owner of the position.",
        ),
        data(
            "tickLower",
            "tick_lower",
            Int(24),
            "The lower tick of the position.",
        ),
        data(
            "tickUpper",
            "tick_upper",
            Int(24),
            "The upper tick of the position.",
        ),
        data(
            "liquidityDelta",
            "liquidity_delta",
            Int(256),
            "The liquidity added, or removed when negative.",
        ),
        data(
            "salt",
            "salt",
            Bytes32,
            "What tells apart the positions of one owner in one tick range: for the position \
             manager, the position's token id.",
        ),
    ],
};

/// `Donate` of the PoolManager.
pub const DONATE: Event = Event {
    table: "uniswap_v4_pool_manager_evt_donate",
    protocol: "Uniswap V4",
    contract: "PoolManager",
    name: "Donate",
    topic0: "0x29ef05caaff9404b7cb6d1c0e9bbae9eaa7ab2541feba1a9c4248594c08156cb",
    decoder_version: 1,
    description: "Tokens given to the liquidity in range of a pool, as fees are.",
    params: &[
        indexed("id", "id", Bytes32, ID),
        indexed("sender", "sender", Address, "The PoolManager's caller."),
        data(
            "amount0",
            "amount0",
            Uint(256),
            "Currency0 given, in raw units.",
        ),
        data(
            "amount1",
            "amount1",
            Uint(256),
            "Currency1 given, in raw units.",
        ),
    ],
};

/// `ProtocolFeeUpdated` of the PoolManager.
pub const PROTOCOL_FEE_UPDATED: Event = Event {
    table: "uniswap_v4_pool_manager_evt_protocol_fee_updated",
    protocol: "Uniswap V4",
    contract: "PoolManager",
    name: "ProtocolFeeUpdated",
    topic0: "0xe9c42593e71f84403b84352cd168d693e2c9fcd1fdbcc3feb21d92b43e6696f9",
    decoder_version: 1,
    description: "A change of a pool's protocol fee, set by the PoolManager's protocol fee \
                  controller. A `Swap` row's `fee` is the swap's whole fee, the protocol's part \
                  included, and does not say how much of it is the protocol's: that part is \
                  the protocol fee of the pool's last row here before the swap, for the swap's \
                  direction, and none before the first.",
    params: &[
        indexed("id", "id", Bytes32, ID),
        data(
            "protocolFee",
            "protocol_fee",
            Uint(24),
            "The pool's protocol fee after the change, as the PoolManager emits it. In Uniswap \
             V4 it is two 12-bit fees in one number, each in hundredths of a basis point: the \
             low 12 bits for swaps of currency0 for currency1, the high 12 bits for swaps the \
             other way.",
        ),
    ],
};
