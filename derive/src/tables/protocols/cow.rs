//! CoW Protocol's settlement contract. Keep the complete order identifier
//! for joins between a trade, an invalidation and a pre-signature.

use crate::tables::abi::AbiType::{Address, Bool, Bytes, Bytes4, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Interaction` of `GPv2Settlement`.
pub const INTERACTION: Event = Event {
    table: "cow_gpv2_settlement_evt_interaction",
    protocol: "CoW",
    contract: "GPv2Settlement",
    name: "Interaction",
    topic0: "0xed99827efb37016f2275f98c4bcf71c7551c75d59e9b450f79fa32e60be672c2",
    decoder_version: 1,
    description: "An external call made by the settlement contract.",
    params: &[
        indexed("target", "target", Address, "The account called."),
        data(
            "value",
            "value",
            Uint(256),
            "Native currency sent with the call, in wei.",
        ),
        data(
            "selector",
            "selector",
            Bytes4,
            "The call's four-byte selector.",
        ),
    ],
};

/// `OrderInvalidated` of `GPv2Settlement`.
pub const ORDER_INVALIDATED: Event = Event {
    table: "cow_gpv2_settlement_evt_order_invalidated",
    protocol: "CoW",
    contract: "GPv2Settlement",
    name: "OrderInvalidated",
    topic0: "0x875b6cb035bbd4ac6500fabc6d1e4ca5bdc58a3e2b424ccb5c24cdbebeb009a9",
    decoder_version: 1,
    description: "An owner invalidated an order on chain.",
    params: &[
        indexed("owner", "owner", Address, "The owner of the order."),
        data(
            "orderUid",
            "order_uid",
            Bytes,
            "The order identifier, in full.",
        ),
    ],
};

/// `PreSignature` of `GPv2Settlement`.
pub const PRE_SIGNATURE: Event = Event {
    table: "cow_gpv2_settlement_evt_pre_signature",
    protocol: "CoW",
    contract: "GPv2Settlement",
    name: "PreSignature",
    topic0: "0x01bf7c8b0ca55deecbea89d7e58295b7ffbf685fd0d96801034ba8c6ffe1c68d",
    decoder_version: 1,
    description: "The owner set or revoked an on-chain pre-signature for an order.",
    params: &[
        indexed("owner", "owner", Address, "The owner of the order."),
        data(
            "orderUid",
            "order_uid",
            Bytes,
            "The order identifier, in full.",
        ),
        data(
            "signed",
            "signed",
            Bool,
            "True when signed, false when revoked.",
        ),
    ],
};

/// `Settlement` of `GPv2Settlement`.
pub const SETTLEMENT: Event = Event {
    table: "cow_gpv2_settlement_evt_settlement",
    protocol: "CoW",
    contract: "GPv2Settlement",
    name: "Settlement",
    topic0: "0x40338ce1a7c49204f0099533b1e9a7ee0a3d261f84974ab7af36105b8c4e9db4",
    decoder_version: 1,
    description: "A settlement executed by a solver. The same transaction can include several \
                  `Trade` events.",
    params: &[indexed(
        "solver",
        "solver",
        Address,
        "The solver that executed the settlement.",
    )],
};

/// `Trade` of `GPv2Settlement`.
pub const TRADE: Event = Event {
    table: "cow_gpv2_settlement_evt_trade",
    protocol: "CoW",
    contract: "GPv2Settlement",
    name: "Trade",
    topic0: "0xa07a543ab8a018198e99ca0184c93fe9050a79400a0a723441f84de1d972cc17",
    decoder_version: 1,
    description: "One order execution within a settlement. An order may be filled in more than \
                  one trade.",
    params: &[
        indexed("owner", "owner", Address, "The owner of the order."),
        data("sellToken", "sell_token", Address, "The token sold."),
        data("buyToken", "buy_token", Address, "The token bought."),
        data(
            "sellAmount",
            "sell_amount",
            Uint(256),
            "The amount sold, in raw units.",
        ),
        data(
            "buyAmount",
            "buy_amount",
            Uint(256),
            "The amount bought, in raw units.",
        ),
        data(
            "feeAmount",
            "fee_amount",
            Uint(256),
            "The fee in raw units of the sell token.",
        ),
        data(
            "orderUid",
            "order_uid",
            Bytes,
            "The order identifier, in full.",
        ),
    ],
};
