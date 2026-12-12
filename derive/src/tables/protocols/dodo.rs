//! DODO V2's route proxy.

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
