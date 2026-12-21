//! IPropAMM as implemented by [Goliath on Ethereum](https://etherscan.io/address/0x4367985a63063fc970b009c6e599e9225181f551#code).
//! An event carries execution amounts, but no immutable vault identifier.
use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{data, indexed, Event};

pub const SWAPPED: Event = Event {
    table: "propamm_i_prop_amm_evt_swapped",
    protocol: "PropAMM",
    contract: "IPropAMM",
    name: "Swapped",
    topic0: "0x1eeaa4acf3c225a4033105c2647625dbb298dec93b14e16253c4231e26c02b1d",
    decoder_version: 1,
    description: "An execution through a PropAMM venue. The emitter can route a pair to a different vault over time.",
    params: &[
        indexed("sender", "sender", Address, "Caller of the venue."),
        indexed("tokenIn", "token_in", Address, "Token supplied."),
        indexed("tokenOut", "token_out", Address, "Token received."),
        data("amountIn", "amount_in", Uint(256), "Input in raw token units."),
        data("amountOut", "amount_out", Uint(256), "Output in raw token units."),
        data("recipient", "recipient", Address, "Recipient of the output."),
    ],
};
