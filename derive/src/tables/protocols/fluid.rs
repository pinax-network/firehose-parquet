//! Fluid DEX swaps. The pair must be resolved independently of the swap.

use crate::tables::abi::AbiType::{Address, Bool, Uint};
use crate::tables::event::{data, indexed, Event};

/// [`Swap` of the DEX](https://etherscan.io/address/0x836951eb21f3df98273517b7249dceff270d34bf#code).
pub const SWAP: Event = Event {
    table: "fluid_dex_evt_swap",
    protocol: "Fluid",
    contract: "DEX",
    name: "Swap",
    topic0: "0xdc004dbca4ef9c966218431ee5d9133d337ad018dd5b5c5493722803f75c64f7",
    decoder_version: 1,
    description: "A swap with direction relative to the pool's token order.",
    params: &[
        data(
            "swap0to1",
            "swap0to1",
            Bool,
            "True when the input is token0 and the output is token1.",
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
        data("to", "to", Address, "The recipient of the output."),
    ],
};

/// [`DexT1Deployed` of `Factory`](https://github.com/Instadapp/fluid-contracts-public/blob/404d73f91e6806f881f8dabeb30494f93f9e99b7/contracts/protocols/dex/factory/deploymentLogics/poolT1Logic.sol#L140).
pub const DEX_T1_DEPLOYED: Event = Event {
    table: "fluid_factory_evt_dex_t1_deployed",
    protocol: "Fluid",
    contract: "Factory",
    name: "DexT1Deployed",
    topic0: "0x3fecd5f7aca6136a20a999e7d11ff5dcea4bd675cb125f93ccd7d53f98ec57e4",
    decoder_version: 1,
    description: "A type 1 DEX deployment with token0 and token1 in the supply and borrow fields.",
    params: &[
        indexed("dex", "dex", Address, "The deployed DEX."),
        data("dexId", "dex_id", Uint(256), "The DEX identifier."),
        indexed(
            "supplyToken",
            "supply_token",
            Address,
            "The first token of the pair (token0).",
        ),
        indexed(
            "borrowToken",
            "borrow_token",
            Address,
            "The second token of the pair (token1).",
        ),
    ],
};
