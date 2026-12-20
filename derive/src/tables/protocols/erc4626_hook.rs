//! [IHookEvents](https://github.com/OpenZeppelin/uniswap-hooks/blob/master/src/interfaces/IHookEvents.sol).
//! The ERC-4626 asset-to-asset hook implements this shared interface.

use crate::tables::abi::AbiType::{Address, Bytes32, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// `HookSwap` emitted by a Uniswap V4 hook.
pub const HOOK_SWAP: Event = Event {
    table: "erc4626_hook_evt_hook_swap",
    protocol: "ERC4626",
    contract: "Hook",
    name: "HookSwap",
    topic0: "0x365f10e9e7ce45d7acfd986c42e0b666f8af282e440e6dafc78c1f2b2f786760",
    decoder_version: 1,
    description: "The hook executed a swap outside the default pool math. Other hooks can \
                  emit this signature. Verify the emitter and pool against the PoolManager's \
                  `Initialize` event before attributing a trade.",
    params: &[
        indexed("poolId", "pool_id", Bytes32, "The Uniswap V4 pool ID."),
        indexed(
            "sender",
            "sender",
            Address,
            "The caller that initiated the swap.",
        ),
        data(
            "amount0",
            "amount0",
            Int(128),
            "Currency0 in raw units, positive for input and negative for output.",
        ),
        data(
            "amount1",
            "amount1",
            Int(128),
            "Currency1 in raw units, positive for input and negative for output.",
        ),
        data(
            "hookLPfeeAmount0",
            "hook_lp_fee_amount0",
            Uint(128),
            "Liquidity provider fee in raw units of currency0.",
        ),
        data(
            "hookLPfeeAmount1",
            "hook_lp_fee_amount1",
            Uint(128),
            "Liquidity provider fee in raw units of currency1.",
        ),
    ],
};
