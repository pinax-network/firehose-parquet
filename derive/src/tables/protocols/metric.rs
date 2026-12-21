//! Metric pool deployments and terminal swaps. The individual bin updates
//! carry intermediate amounts and have no table here.

use crate::tables::abi::AbiType::{Address, Array, Int, Tuple, Uint};
use crate::tables::event::{data, indexed, Event};

/// [`PoolCreated` of `Factory`](https://etherscan.io/address/0x2a53833cc95548cf52c7b159110e22d3a9018f32#code).
pub const POOL_CREATED: Event = Event {
    table: "metric_factory_evt_pool_created",
    protocol: "Metric",
    contract: "Factory",
    name: "PoolCreated",
    topic0: "0x4b36a0ddce54edb36597ee7d496df06c53fe875aba9d7257534a38d5177899aa",
    decoder_version: 1,
    description: "A new pool, its token pair, bins and extensions.",
    params: &[
        indexed("poolAddress", "pool_address", Address, "The pool contract."),
        indexed("token0", "token0", Address, "The pool's first token."),
        indexed("token1", "token1", Address, "The pool's second token."),
        data("poolIdx", "pool_idx", Uint(256), "The pool index."),
        data(
            "factory",
            "factory",
            Address,
            "The factory reported in the event.",
        ),
        data("admin", "admin", Address, "The pool administrator."),
        data(
            "priceProvider",
            "price_provider",
            Address,
            "The price provider.",
        ),
        data(
            "extensions",
            "extensions",
            Array(&Address),
            "The pool extensions in deployment order.",
        ),
        data(
            "extensionOrders",
            "extension_orders",
            Tuple(&[
                ("before_add_liquidity", Uint(256)),
                ("after_add_liquidity", Uint(256)),
                ("before_remove_liquidity", Uint(256)),
                ("after_remove_liquidity", Uint(256)),
                ("before_swap", Uint(256)),
                ("after_swap", Uint(256)),
            ]),
            "The extension order before and after liquidity additions, removals and swaps.",
        ),
        data(
            "priceProviderTimelock",
            "price_provider_timelock",
            Uint(256),
            "The timelock for changing the price provider.",
        ),
        data(
            "initialScaledAmount0PerE18Shares",
            "initial_scaled_amount0_per_e18_shares",
            Uint(256),
            "The initial scaled token0 amount per 10^18 shares.",
        ),
        data(
            "initialScaledAmount1PerE18Shares",
            "initial_scaled_amount1_per_e18_shares",
            Uint(256),
            "The initial scaled token1 amount per 10^18 shares.",
        ),
        data(
            "minimalOperationalLiquidity",
            "minimal_operational_liquidity",
            Uint(256),
            "The minimum liquidity for operation.",
        ),
        data(
            "spreadProtocolFeeE6",
            "spread_protocol_fee_e6",
            Uint(24),
            "The protocol spread fee scaled by 10^6.",
        ),
        data(
            "protocolNotionalFeeE8",
            "protocol_notional_fee_e8",
            Uint(24),
            "The protocol notional fee scaled by 10^8.",
        ),
        data(
            "adminSpreadFeeE6",
            "admin_spread_fee_e6",
            Uint(24),
            "The administrator spread fee scaled by 10^6.",
        ),
        data(
            "adminNotionalFeeE8",
            "admin_notional_fee_e8",
            Uint(24),
            "The administrator notional fee scaled by 10^8.",
        ),
        data(
            "adminFeeDestination",
            "admin_fee_destination",
            Address,
            "The recipient of administrator fees.",
        ),
        data(
            "curBinDistFromProvidedPriceE6",
            "cur_bin_dist_from_provided_price_e6",
            Int(24),
            "The initial bin distance from the supplied price scaled by 10^6.",
        ),
        data(
            "nonNegativeBinDataArray",
            "non_negative_bin_data_array",
            Array(&Uint(256)),
            "Packed data for nonnegative bins.",
        ),
        data(
            "negativeBinDataArray",
            "negative_bin_data_array",
            Array(&Uint(256)),
            "Packed data for negative bins.",
        ),
    ],
};

/// [`Swap` of `Pool`](https://github.com/Metricxyz/pool-contracts/blob/ddf8ae0cdb2ad0041c3ff3aebc200cf488d5b0d3/contracts/interfaces/IMetricOmmPool/IMetricOmmPoolActions.sol#L46-L66).
pub const SWAP: Event = Event {
    table: "metric_pool_evt_swap",
    protocol: "Metric",
    contract: "Pool",
    name: "Swap",
    topic0: "0x9734819749a91fc3be03ea83205f924ee08479bd3f0da48efc91d94d050cac1e",
    decoder_version: 1,
    description: "The final pool deltas for a swap. Multiple bin updates may precede this event.",
    params: &[
        indexed("sender", "sender", Address, "The caller of the pool."),
        indexed(
            "recipient",
            "recipient",
            Address,
            "The recipient of the output.",
        ),
        data("details", "details", Uint(256), "Packed swap details."),
        data(
            "amountDeltas",
            "amount_deltas",
            Uint(256),
            "Signed 128-bit deltas, token0 above token1.",
        ),
        data(
            "platformFees",
            "platform_fees",
            Uint(256),
            "Packed platform fees.",
        ),
    ],
};
