//! WOOFi's WooPPV2 pool.

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, indexed, Event};

/// `WooSwap` of `WooPPV2`.
pub const WOO_SWAP: Event = Event {
    table: "woofi_woo_pp_v2_evt_woo_swap",
    protocol: "WOOFi",
    contract: "WooPPV2",
    name: "WooSwap",
    topic0: "0x0e8e403c2d36126272b08c75823e988381d9dc47f2f0a9a080d95f891d95c469",
    decoder_version: 1,
    description: "A swap through a WOOFi pool, with the rebate address and the volume and fee \
                  reported by the pool.",
    params: &[
        indexed("fromToken", "from_token", Address, "The input token."),
        indexed("toToken", "to_token", Address, "The output token."),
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
        data("from", "from", Address, "The sender reported by the pool."),
        indexed("to", "to", Address, "The recipient of the output."),
        data("rebateTo", "rebate_to", Address, "The rebate recipient."),
        data(
            "swapVol",
            "swap_vol",
            Uint(256),
            "The swap volume reported by the pool.",
        ),
        data(
            "swapFee",
            "swap_fee",
            Uint(256),
            "The swap fee reported by the pool.",
        ),
    ],
};
