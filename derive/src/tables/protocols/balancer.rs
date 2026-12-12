//! Balancer V3 vault events. The pool is a parameter of every event, and
//! `contract_address` is the vault. The tuple fields of `PoolRegistered`
//! follow the vault ABI in order.

use crate::tables::abi::AbiType::{Address, Array, Bool, Tuple, Uint};
use crate::tables::event::{data, indexed, Event};

/// `Swap` of `Vault`.
pub const SWAP: Event = Event {
    table: "balancer_v3_vault_evt_swap",
    protocol: "Balancer V3",
    contract: "Vault",
    name: "Swap",
    topic0: "0x0874b2d545cb271cdbda4e093020c452328b24af12382ed62c4d00f5c26709db",
    decoder_version: 1,
    description: "A swap in one pool. The vault emits the log and identifies the pool in `pool`.",
    params: &[
        indexed("pool", "pool", Address, "The pool that priced the swap."),
        indexed("tokenIn", "token_in", Address, "The input token."),
        indexed("tokenOut", "token_out", Address, "The output token."),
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
        data(
            "swapFeePercentage",
            "swap_fee_percentage",
            Uint(256),
            "The swap fee percentage as a fixed-point integer.",
        ),
        data(
            "swapFeeAmount",
            "swap_fee_amount",
            Uint(256),
            "The swap fee in raw units of the input token.",
        ),
    ],
};

/// `LiquidityAdded` of `Vault`.
pub const LIQUIDITY_ADDED: Event = Event {
    table: "balancer_v3_vault_evt_liquidity_added",
    protocol: "Balancer V3",
    contract: "Vault",
    name: "LiquidityAdded",
    topic0: "0xa26a52d8d53702bba7f137907b8e1f99ff87f6d450144270ca25e72481cca871",
    decoder_version: 1,
    description: "A deposit into a pool. The amount and fee arrays follow the pool's token \
                  order.",
    params: &[
        indexed("pool", "pool", Address, "The pool receiving liquidity."),
        indexed(
            "liquidityProvider",
            "liquidity_provider",
            Address,
            "The liquidity provider reported by the vault.",
        ),
        indexed(
            "kind",
            "kind",
            Uint(8),
            "The numeric `AddLiquidityKind` value.",
        ),
        data(
            "totalSupply",
            "total_supply",
            Uint(256),
            "Pool token supply after the deposit.",
        ),
        data(
            "amountsAddedRaw",
            "amounts_added_raw",
            Array(&Uint(256)),
            "Amounts added, in each token's raw units.",
        ),
        data(
            "swapFeeAmountsRaw",
            "swap_fee_amounts_raw",
            Array(&Uint(256)),
            "Swap fees for the deposit, in each token's raw units.",
        ),
    ],
};

/// `LiquidityRemoved` of `Vault`.
pub const LIQUIDITY_REMOVED: Event = Event {
    table: "balancer_v3_vault_evt_liquidity_removed",
    protocol: "Balancer V3",
    contract: "Vault",
    name: "LiquidityRemoved",
    topic0: "0xfbe5b0d79fb94f1e81c0a92bf86ae9d3a19e9d1bf6202c0d3e75120f65d5d8a5",
    decoder_version: 1,
    description: "A withdrawal from a pool. The amount and fee arrays follow the pool's token \
                  order.",
    params: &[
        indexed("pool", "pool", Address, "The pool supplying liquidity."),
        indexed(
            "liquidityProvider",
            "liquidity_provider",
            Address,
            "The liquidity provider reported by the vault.",
        ),
        indexed(
            "kind",
            "kind",
            Uint(8),
            "The numeric `RemoveLiquidityKind` value.",
        ),
        data(
            "totalSupply",
            "total_supply",
            Uint(256),
            "Pool token supply after the withdrawal.",
        ),
        data(
            "amountsRemovedRaw",
            "amounts_removed_raw",
            Array(&Uint(256)),
            "Amounts removed, in each token's raw units.",
        ),
        data(
            "swapFeeAmountsRaw",
            "swap_fee_amounts_raw",
            Array(&Uint(256)),
            "Swap fees for the withdrawal, in each token's raw units.",
        ),
    ],
};

/// `PoolInitialized` of `Vault`.
pub const POOL_INITIALIZED: Event = Event {
    table: "balancer_v3_vault_evt_pool_initialized",
    protocol: "Balancer V3",
    contract: "Vault",
    name: "PoolInitialized",
    topic0: "0xcad8c9d32507393b6508ca4a888b81979919b477510585bde8488f153072d6f3",
    decoder_version: 1,
    description: "The first liquidity supplied to a registered pool.",
    params: &[indexed(
        "pool",
        "pool",
        Address,
        "The pool initialized in the vault.",
    )],
};

/// `PoolRegistered` of `Vault`.
pub const POOL_REGISTERED: Event = Event {
    table: "balancer_v3_vault_evt_pool_registered",
    protocol: "Balancer V3",
    contract: "Vault",
    name: "PoolRegistered",
    topic0: "0xbc1561eeab9f40962e2fb827a7ff9c7cdb47a9d7c84caeefa4ed90e043842dad",
    decoder_version: 1,
    description: "A pool registered with the vault. The order of `token_config` gives the token \
                  order of the pool's liquidity events.",
    params: &[
        indexed("pool", "pool", Address, "The pool registered in the vault."),
        indexed(
            "factory",
            "factory",
            Address,
            "The factory that registered the pool.",
        ),
        data(
            "tokenConfig",
            "token_config",
            Array(&Tuple(&[
                ("token", Address),
                ("token_type", Uint(8)),
                ("rate_provider", Address),
                ("pays_yield_fees", Bool),
            ])),
            "Each token's address, type, rate provider and yield fee flag, in pool order.",
        ),
        data(
            "swapFeePercentage",
            "swap_fee_percentage",
            Uint(256),
            "The initial swap fee percentage as a fixed-point integer.",
        ),
        data(
            "pauseWindowEndTime",
            "pause_window_end_time",
            Uint(32),
            "The end of the pool's pause window, in Unix seconds.",
        ),
        data(
            "roleAccounts",
            "role_accounts",
            Tuple(&[
                ("pause_manager", Address),
                ("swap_fee_manager", Address),
                ("pool_creator", Address),
            ]),
            "Accounts for pause management, fee management and the pool creator.",
        ),
        data(
            "hooksConfig",
            "hooks_config",
            Tuple(&[
                ("enable_hook_adjusted_amounts", Bool),
                ("should_call_before_initialize", Bool),
                ("should_call_after_initialize", Bool),
                ("should_call_compute_dynamic_swap_fee", Bool),
                ("should_call_before_swap", Bool),
                ("should_call_after_swap", Bool),
                ("should_call_before_add_liquidity", Bool),
                ("should_call_after_add_liquidity", Bool),
                ("should_call_before_remove_liquidity", Bool),
                ("should_call_after_remove_liquidity", Bool),
                ("hooks_contract", Address),
            ]),
            "The hook flags and the hooks contract registered for the pool.",
        ),
        data(
            "liquidityManagement",
            "liquidity_management",
            Tuple(&[
                ("disable_unbalanced_liquidity", Bool),
                ("enable_add_liquidity_custom", Bool),
                ("enable_remove_liquidity_custom", Bool),
                ("enable_donation", Bool),
            ]),
            "Flags for unbalanced liquidity, custom additions and removals, and donations.",
        ),
    ],
};
