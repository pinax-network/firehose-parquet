//! Balancer pools and vaults. V1 emits swaps at the pool. V2 and V3
//! emit them at the vault and identify pools differently.

use crate::tables::abi::AbiType::{Address, Array, Bool, Bytes32, Tuple, Uint};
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

/// [V1 `LOG_SWAP`](https://github.com/balancer/balancer-core/blob/master/contracts/BPool.sol).
pub const V1_LOG_SWAP: Event = Event {
    table: "balancer_v1_b_pool_evt_log_swap",
    protocol: "Balancer V1",
    contract: "BPool",
    name: "LOG_SWAP",
    topic0: "0x908fb5ee8f16c6bc9bc3690973819f32a4d4b10188134543c88706e0e1d43378",
    decoder_version: 1,
    description: "One swap emitted by the pool.",
    params: &[
        indexed("caller", "caller", Address, "The caller of the pool."),
        indexed("tokenIn", "token_in", Address, "The input token."),
        indexed("tokenOut", "token_out", Address, "The output token."),
        data(
            "tokenAmountIn",
            "token_amount_in",
            Uint(256),
            "Input tokens, in raw units.",
        ),
        data(
            "tokenAmountOut",
            "token_amount_out",
            Uint(256),
            "Output tokens, in raw units.",
        ),
    ],
};

/// [V2 vault](https://github.com/balancer/balancer-v2-monorepo/blob/master/pkg/interfaces/contracts/vault/IVault.sol).
pub const V2_SWAP: Event = Event {
    table: "balancer_v2_vault_evt_swap",
    protocol: "Balancer V2",
    contract: "Vault",
    name: "Swap",
    topic0: "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b",
    decoder_version: 1,
    description: "A single pool execution in the vault, including each leg of a batch swap.",
    params: &[
        indexed(
            "poolId",
            "pool_id",
            Bytes32,
            "The full pool identifier in this vault.",
        ),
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
    ],
};

/// [`LOG_NEW_POOL` of `BFactory`](https://etherscan.io/address/0x9424b1412450d0f8fc2255faf6046b98213b76bd#code).
pub const V1_LOG_NEW_POOL: Event = Event {
    table: "balancer_v1_b_factory_evt_log_new_pool",
    protocol: "Balancer V1",
    contract: "BFactory",
    name: "LOG_NEW_POOL",
    topic0: "0x8ccec77b0cb63ac2cafd0f5de8cdfadab91ce656d262240ba8a6343bccc5f945",
    decoder_version: 1,
    description: "A pool created by the V1 factory. Token bindings come later.",
    params: &[
        indexed("caller", "caller", Address, "The caller of the factory."),
        indexed("pool", "pool", Address, "The deployed pool."),
    ],
};

/// [`PoolRegistered` of `Vault`](https://etherscan.io/address/0xba12222222228d8ba445958a75a0704d566bf2c8#code).
pub const V2_POOL_REGISTERED: Event = Event {
    table: "balancer_v2_vault_evt_pool_registered",
    protocol: "Balancer V2",
    contract: "Vault",
    name: "PoolRegistered",
    topic0: "0x3c13bc30b8e878c53fd2a36b679409c073afd75950be43d8858768e956fbc20e",
    decoder_version: 1,
    description: "The vault assigned an identifier to a V2 pool.",
    params: &[
        indexed(
            "poolId",
            "pool_id",
            Bytes32,
            "The full pool identifier in this vault.",
        ),
        indexed("poolAddress", "pool_address", Address, "The pool contract."),
        data(
            "specialization",
            "specialization",
            Uint(8),
            "The pool specialization selected at registration.",
        ),
    ],
};

/// [`TokensRegistered` of `Vault`](https://etherscan.io/address/0xba12222222228d8ba445958a75a0704d566bf2c8#code).
pub const V2_TOKENS_REGISTERED: Event = Event {
    table: "balancer_v2_vault_evt_tokens_registered",
    protocol: "Balancer V2",
    contract: "Vault",
    name: "TokensRegistered",
    topic0: "0xf5847d3f2197b16cdcd2098ec95d0905cd1abdaf415f07bb7cef2bba8ac5dec4",
    decoder_version: 1,
    description: "The vault registered a set of tokens for the pool. Token membership can change.",
    params: &[
        indexed(
            "poolId",
            "pool_id",
            Bytes32,
            "The full pool identifier in this vault.",
        ),
        data(
            "tokens",
            "tokens",
            Array(&Address),
            "The registered tokens in this event's order.",
        ),
        data(
            "assetManagers",
            "asset_managers",
            Array(&Address),
            "The asset manager for each token in the same order.",
        ),
    ],
};
