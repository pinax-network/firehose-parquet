//! Bancor standard pool converters, the registry and the two generations
//! of converter factory. The two `NewConverter` signatures differ.

use crate::tables::abi::AbiType::{Address, Bool, Int, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Activation` of `StandardPoolConverter`.
pub const ACTIVATION: Event = Event {
    table: "bancor_standard_pool_converter_evt_activation",
    protocol: "Bancor",
    contract: "StandardPoolConverter",
    name: "Activation",
    topic0: "0x6b08c2e2c9969e55a647a764db9b554d64dc42f1a704da11a6d5b129ad163f2c",
    decoder_version: 1,
    description: "A converter activated or deactivated for its anchor.",
    params: &[
        indexed(
            "converterType",
            "converter_type",
            Uint(16),
            "The converter's numeric type.",
        ),
        indexed("anchor", "anchor", Address, "The converter's anchor token."),
        indexed(
            "activated",
            "activated",
            Bool,
            "True on activation, false on deactivation.",
        ),
    ],
};

/// `Conversion` of `StandardPoolConverter`.
pub const CONVERSION: Event = Event {
    table: "bancor_standard_pool_converter_evt_conversion",
    protocol: "Bancor",
    contract: "StandardPoolConverter",
    name: "Conversion",
    topic0: "0x276856b36cbc45526a0ba64f44611557a2a8b68662c5388e9fe6d72e86e1c8cb",
    decoder_version: 1,
    description: "A conversion between two tokens. The event carries a signed fee.",
    params: &[
        indexed("sourceToken", "source_token", Address, "The token sold."),
        indexed("targetToken", "target_token", Address, "The token bought."),
        indexed(
            "trader",
            "trader",
            Address,
            "The trader reported by the converter.",
        ),
        data(
            "sourceAmount",
            "source_amount",
            Uint(256),
            "Source tokens sold, in raw units.",
        ),
        data(
            "targetAmount",
            "target_amount",
            Uint(256),
            "Target tokens bought, in raw units.",
        ),
        data(
            "conversionFee",
            "conversion_fee",
            Int(256),
            "The signed conversion fee reported by the converter.",
        ),
    ],
};

/// `LiquidityAdded` of `StandardPoolConverter`.
pub const LIQUIDITY_ADDED: Event = Event {
    table: "bancor_standard_pool_converter_evt_liquidity_added",
    protocol: "Bancor",
    contract: "StandardPoolConverter",
    name: "LiquidityAdded",
    topic0: "0x4a1a2a6176e9646d9e3157f7c2ab3c499f18337c0b0828cfb28e0a61de4a11f7",
    decoder_version: 1,
    description: "A deposit into one reserve of the pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        indexed(
            "reserveToken",
            "reserve_token",
            Address,
            "The reserve token deposited.",
        ),
        data(
            "amount",
            "amount",
            Uint(256),
            "Reserve tokens deposited, in raw units.",
        ),
        data(
            "newBalance",
            "new_balance",
            Uint(256),
            "The reserve balance after the deposit.",
        ),
        data(
            "newSupply",
            "new_supply",
            Uint(256),
            "The pool token supply after the deposit.",
        ),
    ],
};

/// `LiquidityRemoved` of `StandardPoolConverter`.
pub const LIQUIDITY_REMOVED: Event = Event {
    table: "bancor_standard_pool_converter_evt_liquidity_removed",
    protocol: "Bancor",
    contract: "StandardPoolConverter",
    name: "LiquidityRemoved",
    topic0: "0xbc7d19d505c7ec4db83f3b51f19fb98c4c8a99922e7839d1ee608dfbee29501b",
    decoder_version: 1,
    description: "A withdrawal from one reserve of the pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        indexed(
            "reserveToken",
            "reserve_token",
            Address,
            "The reserve token withdrawn.",
        ),
        data(
            "amount",
            "amount",
            Uint(256),
            "Reserve tokens withdrawn, in raw units.",
        ),
        data(
            "newBalance",
            "new_balance",
            Uint(256),
            "The reserve balance after the withdrawal.",
        ),
        data(
            "newSupply",
            "new_supply",
            Uint(256),
            "The pool token supply after the withdrawal.",
        ),
    ],
};

/// `TokenRateUpdate` of `StandardPoolConverter`.
pub const TOKEN_RATE_UPDATE: Event = Event {
    table: "bancor_standard_pool_converter_evt_token_rate_update",
    protocol: "Bancor",
    contract: "StandardPoolConverter",
    name: "TokenRateUpdate",
    topic0: "0x77f29993cf2c084e726f7e802da0719d6a0ade3e204badc7a3ffd57ecb768c24",
    decoder_version: 1,
    description: "The converter's updated rate between two tokens, as an exact fraction.",
    params: &[
        indexed(
            "token1",
            "token1",
            Address,
            "The first token of the rate pair.",
        ),
        indexed(
            "token2",
            "token2",
            Address,
            "The second token of the rate pair.",
        ),
        data("rateN", "rate_n", Uint(256), "The numerator of the rate."),
        data("rateD", "rate_d", Uint(256), "The denominator of the rate."),
    ],
};

/// `ConverterAnchorAdded` of `ConverterRegistry`.
pub const CONVERTER_ANCHOR_ADDED: Event = Event {
    table: "bancor_converter_registry_evt_converter_anchor_added",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "ConverterAnchorAdded",
    topic0: "0xc0a6d303d67b7ed9fa0abae1c48878df32acc0e7ca4334c7dad2bceeee5956fd",
    decoder_version: 1,
    description: "A converter anchor added to the registry.",
    params: &[indexed("anchor", "anchor", Address, "The anchor added.")],
};

/// `ConverterAnchorRemoved` of `ConverterRegistry`.
pub const CONVERTER_ANCHOR_REMOVED: Event = Event {
    table: "bancor_converter_registry_evt_converter_anchor_removed",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "ConverterAnchorRemoved",
    topic0: "0xbfdf1baaa7e4871111360083540f067050014f651c9e4610a2a4a4bdf8bfab5d",
    decoder_version: 1,
    description: "A converter anchor removed from the registry.",
    params: &[indexed("anchor", "anchor", Address, "The anchor removed.")],
};

/// `ConvertibleTokenAdded` of `ConverterRegistry`.
pub const CONVERTIBLE_TOKEN_ADDED: Event = Event {
    table: "bancor_converter_registry_evt_convertible_token_added",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "ConvertibleTokenAdded",
    topic0: "0xf2e7cf6d6ed3f77039511409a43d4fa5108f09ab71d72b014380364c910233a5",
    decoder_version: 1,
    description: "A token registered as convertible through a smart token.",
    params: &[
        indexed(
            "convertibleToken",
            "convertible_token",
            Address,
            "The convertible token.",
        ),
        indexed(
            "smartToken",
            "smart_token",
            Address,
            "The associated smart token.",
        ),
    ],
};

/// `ConvertibleTokenRemoved` of `ConverterRegistry`.
pub const CONVERTIBLE_TOKEN_REMOVED: Event = Event {
    table: "bancor_converter_registry_evt_convertible_token_removed",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "ConvertibleTokenRemoved",
    topic0: "0x9430ad6ff45d6c3e126c7711bf0036bd9bc6b202fa19628abd88e59cf43ced43",
    decoder_version: 1,
    description: "A token removed from the registry for one smart token.",
    params: &[
        indexed(
            "convertibleToken",
            "convertible_token",
            Address,
            "The convertible token.",
        ),
        indexed(
            "smartToken",
            "smart_token",
            Address,
            "The associated smart token.",
        ),
    ],
};

/// `LiquidityPoolAdded` of `ConverterRegistry`.
pub const LIQUIDITY_POOL_ADDED: Event = Event {
    table: "bancor_converter_registry_evt_liquidity_pool_added",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "LiquidityPoolAdded",
    topic0: "0xb893f883ef734b712208a877459424ee509832c57e0461fb1ac99ed4d42f2d89",
    decoder_version: 1,
    description: "A liquidity pool added to the registry.",
    params: &[indexed(
        "liquidityPool",
        "liquidity_pool",
        Address,
        "The pool added.",
    )],
};

/// `LiquidityPoolRemoved` of `ConverterRegistry`.
pub const LIQUIDITY_POOL_REMOVED: Event = Event {
    table: "bancor_converter_registry_evt_liquidity_pool_removed",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "LiquidityPoolRemoved",
    topic0: "0x59c3fbcae88f30e9b0e35c132a7f68c53231dffa4722f197c7ecb0ee013eee60",
    decoder_version: 1,
    description: "A liquidity pool removed from the registry.",
    params: &[indexed(
        "liquidityPool",
        "liquidity_pool",
        Address,
        "The pool removed.",
    )],
};

/// `SmartTokenAdded` of `ConverterRegistry`.
pub const SMART_TOKEN_ADDED: Event = Event {
    table: "bancor_converter_registry_evt_smart_token_added",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "SmartTokenAdded",
    topic0: "0x88881feecdf61136ac4bdb1f681f2f3746a82910263d21ffea94750d2a78c0ab",
    decoder_version: 1,
    description: "A smart token added to the registry.",
    params: &[indexed(
        "smartToken",
        "smart_token",
        Address,
        "The smart token added.",
    )],
};

/// `SmartTokenRemoved` of `ConverterRegistry`.
pub const SMART_TOKEN_REMOVED: Event = Event {
    table: "bancor_converter_registry_evt_smart_token_removed",
    protocol: "Bancor",
    contract: "ConverterRegistry",
    name: "SmartTokenRemoved",
    topic0: "0x2aff63790c7da80d1c50ede92d23bc841c384837735c92c184331f3d7b91e5bf",
    decoder_version: 1,
    description: "A smart token removed from the registry.",
    params: &[indexed(
        "smartToken",
        "smart_token",
        Address,
        "The smart token removed.",
    )],
};

/// `NewConverter` of `ConverterFactory`.
pub const NEW_CONVERTER: Event = Event {
    table: "bancor_converter_factory_evt_new_converter",
    protocol: "Bancor",
    contract: "ConverterFactory",
    name: "NewConverter",
    topic0: "0xbb340bcea68d239ac719bc5cf8c9a1716df04ad3babb8d1e562aa44d19fea3a3",
    decoder_version: 1,
    description: "A converter created by the factory, with its type.",
    params: &[
        indexed(
            "converterType",
            "converter_type",
            Uint(16),
            "The converter's numeric type.",
        ),
        indexed("converter", "converter", Address, "The new converter."),
        indexed("owner", "owner", Address, "The owner of the converter."),
    ],
};

/// `NewConverter` of `BancorConverterFactory`.
pub const LEGACY_NEW_CONVERTER: Event = Event {
    table: "bancor_bancor_converter_factory_evt_new_converter",
    protocol: "Bancor",
    contract: "BancorConverterFactory",
    name: "NewConverter",
    topic0: "0xb54eb8f70476910bea510b4ca1ece1fdb11eeb345b0d46221dd40ba86e649533",
    decoder_version: 1,
    description: "A converter created by the legacy factory. This event carries no converter \
                  type.",
    params: &[
        indexed("converter", "converter", Address, "The new converter."),
        indexed("owner", "owner", Address, "The owner of the converter."),
    ],
};
