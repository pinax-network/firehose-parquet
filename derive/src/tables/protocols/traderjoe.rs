//! Trader Joe's Liquidity Book pairs and factory. Keep packed token
//! amounts in the order the contract emitted them.

use crate::tables::abi::AbiType::{Address, Array, Bytes32, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` of `LBPair`.
pub const SWAP: Event = Event {
    table: "traderjoe_lb_pair_evt_swap",
    protocol: "Trader Joe",
    contract: "LBPair",
    name: "Swap",
    topic0: "0xad7d6f97abf51ce18e17a38f4d70e975be9c0708474987bb3e26ad21bd93ca70",
    decoder_version: 1,
    description: "One bin's part of a swap. Amounts and fees retain both token amounts packed in \
                  the original 32-byte words.",
    params: &[
        indexed("sender", "sender", Address, "The pair's caller."),
        indexed("to", "to", Address, "The recipient of the output."),
        data("id", "id", Uint(24), "The bin identifier."),
        data(
            "amountsIn",
            "amounts_in",
            Bytes32,
            "The packed input amounts.",
        ),
        data(
            "amountsOut",
            "amounts_out",
            Bytes32,
            "The packed output amounts.",
        ),
        data(
            "volatilityAccumulator",
            "volatility_accumulator",
            Uint(24),
            "The volatility accumulator reported for the bin.",
        ),
        data("totalFees", "total_fees", Bytes32, "The packed total fees."),
        data(
            "protocolFees",
            "protocol_fees",
            Bytes32,
            "The packed protocol fees.",
        ),
    ],
};

/// `DepositedToBins` of `LBPair`.
pub const DEPOSITED_TO_BINS: Event = Event {
    table: "traderjoe_lb_pair_evt_deposited_to_bins",
    protocol: "Trader Joe",
    contract: "LBPair",
    name: "DepositedToBins",
    topic0: "0x87f1f9dcf5e8089a3e00811b6a008d8f30293a3da878cb1fe8c90ca376402f8a",
    decoder_version: 1,
    description: "Liquidity deposited into bins. Each bin identifier pairs with the packed \
                  amounts at the same array index.",
    params: &[
        indexed("sender", "sender", Address, "The pair's caller."),
        indexed(
            "to",
            "to",
            Address,
            "The recipient of the liquidity shares.",
        ),
        data(
            "ids",
            "ids",
            Array(&Uint(256)),
            "The bin identifiers in event order.",
        ),
        data(
            "amounts",
            "amounts",
            Array(&Bytes32),
            "Packed token amounts deposited per bin.",
        ),
    ],
};

/// `WithdrawnFromBins` of `LBPair`.
pub const WITHDRAWN_FROM_BINS: Event = Event {
    table: "traderjoe_lb_pair_evt_withdrawn_from_bins",
    protocol: "Trader Joe",
    contract: "LBPair",
    name: "WithdrawnFromBins",
    topic0: "0xa32e146844d6144a22e94c586715a1317d58a8aa3581ec33d040113ddcb24350",
    decoder_version: 1,
    description: "Liquidity withdrawn from bins. Each bin identifier pairs with the packed \
                  amounts at the same array index.",
    params: &[
        indexed("sender", "sender", Address, "The pair's caller."),
        indexed(
            "to",
            "to",
            Address,
            "The recipient of the withdrawn tokens.",
        ),
        data(
            "ids",
            "ids",
            Array(&Uint(256)),
            "The bin identifiers in event order.",
        ),
        data(
            "amounts",
            "amounts",
            Array(&Bytes32),
            "Packed token amounts withdrawn per bin.",
        ),
    ],
};

/// `CompositionFees` of `LBPair`.
pub const COMPOSITION_FEES: Event = Event {
    table: "traderjoe_lb_pair_evt_composition_fees",
    protocol: "Trader Joe",
    contract: "LBPair",
    name: "CompositionFees",
    topic0: "0x3f0b46725027bb418b2005f4683538eccdbcdf1de2b8649a29dbd9c507d16ff4",
    decoder_version: 1,
    description: "Composition fees charged on a deposit to a bin.",
    params: &[
        indexed("sender", "sender", Address, "The pair's caller."),
        data("id", "id", Uint(24), "The bin identifier."),
        data(
            "totalFees",
            "total_fees",
            Bytes32,
            "The packed total composition fees.",
        ),
        data(
            "protocolFees",
            "protocol_fees",
            Bytes32,
            "The packed protocol fees.",
        ),
    ],
};

/// `LBPairCreated` of `LBFactory`.
pub const LB_PAIR_CREATED: Event = Event {
    table: "traderjoe_lb_factory_evt_lb_pair_created",
    protocol: "Trader Joe",
    contract: "LBFactory",
    name: "LBPairCreated",
    topic0: "0x2c8d104b27c6b7f4492017a6f5cf3803043688934ebcaa6a03540beeaf976aff",
    decoder_version: 1,
    description: "A new Liquidity Book pair for a token pair and bin step.",
    params: &[
        indexed("tokenX", "token_x", Address, "The pair's X token."),
        indexed("tokenY", "token_y", Address, "The pair's Y token."),
        indexed(
            "binStep",
            "bin_step",
            Uint(256),
            "The spacing of the pair's bins, in basis points.",
        ),
        data(
            "LBPair",
            "lb_pair",
            Address,
            "The deployed Liquidity Book pair.",
        ),
        data(
            "pid",
            "pid",
            Uint(256),
            "The pair identifier reported by the factory.",
        ),
    ],
};
