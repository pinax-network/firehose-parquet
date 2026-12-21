//! DODO V2's route proxy and pools.

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, Event};

/// `OrderHistory` of `RouteProxy`.
pub const ORDER_HISTORY: Event = Event {
    table: "dodo_v2_route_proxy_evt_order_history",
    protocol: "DODO V2",
    contract: "RouteProxy",
    name: "OrderHistory",
    topic0: "0x92ceb067a9883c85aba061e46b9edf505a0d6e81927c4b966ebed543a5221787",
    decoder_version: 1,
    description: "A routed order reported by the proxy. The amounts cover the route as a whole.",
    params: &[
        data("fromToken", "from_token", Address, "The input token."),
        data("toToken", "to_token", Address, "The output token."),
        data(
            "sender",
            "sender",
            Address,
            "The sender reported by the proxy.",
        ),
        data(
            "fromAmount",
            "from_amount",
            Uint(256),
            "Input tokens, in raw units.",
        ),
        data(
            "returnAmount",
            "return_amount",
            Uint(256),
            "Output tokens returned, in raw units.",
        ),
    ],
};

/// [DODO V2 pool](https://github.com/DODOEX/contractV2/blob/main/contracts/DODOVendingMachine/impl/DVMTrader.sol).
pub const DODO_SWAP: Event = Event {
    table: "dodo_v2_pool_evt_dodo_swap",
    protocol: "DODO V2",
    contract: "Pool",
    name: "DODOSwap",
    topic0: "0xc2c0245e056d5fb095f04cd6373bc770802ebd1e6c918eb78fdef843cdb37b0f",
    decoder_version: 1,
    description: "One pool execution. A route may also emit a separate proxy order.",
    params: &[
        data("fromToken", "from_token", Address, "The input token."),
        data("toToken", "to_token", Address, "The output token."),
        data(
            "fromAmount",
            "from_amount",
            Uint(256),
            "Input tokens, in raw units.",
        ),
        data(
            "toAmount",
            "to_amount",
            Uint(256),
            "Output tokens, in raw units.",
        ),
        data(
            "trader",
            "trader",
            Address,
            "The trader reported by the pool.",
        ),
        data(
            "receiver",
            "receiver",
            Address,
            "The recipient of the output.",
        ),
    ],
};

/// [`NewDPP` of `DPPFactory`](https://etherscan.io/address/0x5336ede8f971339f6c0e304c66ba16f1296a2fbe#code).
pub const NEW_DPP: Event = Event {
    table: "dodo_v2_dpp_factory_evt_new_dpp",
    protocol: "DODO V2",
    contract: "DPPFactory",
    name: "NewDPP",
    topic0: "0x8494fe594cd5087021d4b11758a2bbc7be28a430e94f2b268d668e5991ed3b8a",
    decoder_version: 1,
    description: "The factory registered a DODO Private Pool.",
    params: &[
        data("baseToken", "base_token", Address, "The base token."),
        data("quoteToken", "quote_token", Address, "The quote token."),
        data(
            "creator",
            "creator",
            Address,
            "The creator reported by the factory.",
        ),
        data("dpp", "dpp", Address, "The private pool."),
    ],
};

/// [`NewDSP` of `DSPFactory`](https://etherscan.io/address/0x6fddb76c93299d985f4d3fc7ac468f9a168577a4#code).
pub const NEW_DSP: Event = Event {
    table: "dodo_v2_dsp_factory_evt_new_dsp",
    protocol: "DODO V2",
    contract: "DSPFactory",
    name: "NewDSP",
    topic0: "0xbc1083a2c1c5ef31e13fb436953d22b47880cf7db279c2c5666b16083afd6b9d",
    decoder_version: 1,
    description: "The factory registered a DODO Stable Pool.",
    params: &[
        data("baseToken", "base_token", Address, "The base token."),
        data("quoteToken", "quote_token", Address, "The quote token."),
        data(
            "creator",
            "creator",
            Address,
            "The creator reported by the factory.",
        ),
        data("DSP", "dsp", Address, "The stable pool."),
    ],
};

/// [`NewDVM` of `DVMFactory`](https://etherscan.io/address/0x72d220ce168c4f361dd4dee5d826a01ad8598f6c#code).
pub const NEW_DVM: Event = Event {
    table: "dodo_v2_dvm_factory_evt_new_dvm",
    protocol: "DODO V2",
    contract: "DVMFactory",
    name: "NewDVM",
    topic0: "0xaf5c5f12a80fc937520df6fcaed66262a4cc775e0f3fceaf7a7cfe476d9a751d",
    decoder_version: 1,
    description: "The factory registered a DODO Vending Machine.",
    params: &[
        data("baseToken", "base_token", Address, "The base token."),
        data("quoteToken", "quote_token", Address, "The quote token."),
        data(
            "creator",
            "creator",
            Address,
            "The creator reported by the factory.",
        ),
        data("dvm", "dvm", Address, "The vending machine."),
    ],
};
