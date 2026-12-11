//! Uniswap V1: an exchange per token, trading it against ETH, and the
//! factory that deploys them. The contracts are Vyper, so the parameters
//! are in snake_case, and every one of them is indexed: the logs have no
//! data.

use crate::tables::abi::AbiType::{Address, Uint};
use crate::tables::event::{indexed, Event};

/// `TokenPurchase` of an exchange: ETH sold for the token.
pub const TOKEN_PURCHASE: Event = Event {
    table: "uniswap_v1_exchange_evt_token_purchase",
    protocol: "Uniswap V1",
    contract: "Exchange",
    name: "TokenPurchase",
    topic0: "0xcd60aa75dea3072fbc07ae6d7d856b5dc5f4eee88854f5b4abf7b680ef8bc50f",
    decoder_version: 1,
    description: "A swap of ETH for the exchange's token.",
    params: &[
        indexed(
            "buyer",
            "buyer",
            Address,
            "The exchange's caller, which paid the ETH. The tokens may go to another address, \
             which the event does not name.",
        ),
        indexed("eth_sold", "eth_sold", Uint(256), "ETH paid, in wei."),
        indexed(
            "tokens_bought",
            "tokens_bought",
            Uint(256),
            "Tokens bought, in the token's raw units.",
        ),
    ],
};

/// `EthPurchase` of an exchange: the token sold for ETH.
pub const ETH_PURCHASE: Event = Event {
    table: "uniswap_v1_exchange_evt_eth_purchase",
    protocol: "Uniswap V1",
    contract: "Exchange",
    name: "EthPurchase",
    topic0: "0x7f4091b46c33e918a0f3aa42307641d17bb67029427a5369e54b353984238705",
    decoder_version: 1,
    description: "A swap of the exchange's token for ETH. A trade of one token for another is \
                  this event on the first token's exchange and a `TokenPurchase` on the second's.",
    params: &[
        indexed(
            "buyer",
            "buyer",
            Address,
            "The exchange's caller, which paid the tokens. The ETH may go to another address, \
             which the event does not name.",
        ),
        indexed(
            "tokens_sold",
            "tokens_sold",
            Uint(256),
            "Tokens paid, in the token's raw units.",
        ),
        indexed("eth_bought", "eth_bought", Uint(256), "ETH bought, in wei."),
    ],
};

/// `AddLiquidity` of an exchange.
pub const ADD_LIQUIDITY: Event = Event {
    table: "uniswap_v1_exchange_evt_add_liquidity",
    protocol: "Uniswap V1",
    contract: "Exchange",
    name: "AddLiquidity",
    topic0: "0x06239653922ac7bea6aa2b19dc486b9361821d37712eb796adfd38d81de278ca",
    decoder_version: 1,
    description: "A deposit of ETH and the token into the exchange's reserves.",
    params: &[
        indexed(
            "provider",
            "provider",
            Address,
            "The account that deposited.",
        ),
        indexed(
            "eth_amount",
            "eth_amount",
            Uint(256),
            "ETH deposited, in wei.",
        ),
        indexed(
            "token_amount",
            "token_amount",
            Uint(256),
            "Tokens deposited, in the token's raw units.",
        ),
    ],
};

/// `RemoveLiquidity` of an exchange.
pub const REMOVE_LIQUIDITY: Event = Event {
    table: "uniswap_v1_exchange_evt_remove_liquidity",
    protocol: "Uniswap V1",
    contract: "Exchange",
    name: "RemoveLiquidity",
    topic0: "0x0fbf06c058b90cb038a618f8c2acbf6145f8b3570fd1fa56abb8f0f3f05b36e8",
    decoder_version: 1,
    description: "A withdrawal of ETH and the token from the exchange's reserves.",
    params: &[
        indexed(
            "provider",
            "provider",
            Address,
            "The account that withdrew.",
        ),
        indexed(
            "eth_amount",
            "eth_amount",
            Uint(256),
            "ETH withdrawn, in wei.",
        ),
        indexed(
            "token_amount",
            "token_amount",
            Uint(256),
            "Tokens withdrawn, in the token's raw units.",
        ),
    ],
};

/// `NewExchange` of the factory.
pub const NEW_EXCHANGE: Event = Event {
    table: "uniswap_v1_factory_evt_new_exchange",
    protocol: "Uniswap V1",
    contract: "Factory",
    name: "NewExchange",
    topic0: "0x9d42cb017eb05bd8944ab536a8b35bc68085931dd5f4356489801453923953f9",
    decoder_version: 1,
    description: "The deployment of a token's exchange. `contract_address` is the factory.",
    params: &[
        indexed(
            "token",
            "token",
            Address,
            "The token the exchange trades against ETH.",
        ),
        indexed("exchange", "exchange", Address, "The exchange deployed."),
    ],
};
