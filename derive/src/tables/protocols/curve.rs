//! Curve StableSwap and CryptoSwap pools and their factories. A fixed
//! array's length is part of the event signature. The liquidity events
//! with three amounts match only that shape of pool.

use crate::tables::abi::AbiType::{Address, Array, Bytes32, FixedArray, Int, Uint, Utf8};
use crate::tables::event::{data, indexed, Event};

/// `TokenExchange` of `Pool`.
pub const POOL_TOKEN_EXCHANGE: Event = Event {
    table: "curve_pool_evt_token_exchange",
    protocol: "Curve",
    contract: "Pool",
    name: "TokenExchange",
    topic0: "0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140",
    decoder_version: 1,
    description: "A swap identified by signed coin indices in a StableSwap pool.",
    params: &[
        indexed("buyer", "buyer", Address, "The account exchanging coins."),
        data(
            "sold_id",
            "sold_id",
            Int(128),
            "The index of the coin sold.",
        ),
        data(
            "tokens_sold",
            "tokens_sold",
            Uint(256),
            "Coins sold, in raw units.",
        ),
        data(
            "bought_id",
            "bought_id",
            Int(128),
            "The index of the coin bought.",
        ),
        data(
            "tokens_bought",
            "tokens_bought",
            Uint(256),
            "Coins bought, in raw units.",
        ),
    ],
};

/// `AddLiquidity` of `Pool`.
pub const POOL_ADD_LIQUIDITY: Event = Event {
    table: "curve_pool_evt_add_liquidity",
    protocol: "Curve",
    contract: "Pool",
    name: "AddLiquidity",
    topic0: "0x423f6495a08fc652425cf4ed0d1f9e37e571d9b9529b1c1c23cce780b2e7df0d",
    decoder_version: 1,
    description: "Liquidity added to a three-coin StableSwap pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amounts",
            "token_amounts",
            FixedArray(&Uint(256), 3),
            "Amounts deposited in pool order, in each coin's raw units.",
        ),
        data(
            "fees",
            "fees",
            FixedArray(&Uint(256), 3),
            "Fees in pool order, in each coin's raw units.",
        ),
        data(
            "invariant",
            "invariant",
            Uint(256),
            "The invariant reported for the deposit.",
        ),
        data(
            "token_supply",
            "token_supply",
            Uint(256),
            "The pool token supply after the deposit.",
        ),
    ],
};

/// `RemoveLiquidity` of `Pool`.
pub const POOL_REMOVE_LIQUIDITY: Event = Event {
    table: "curve_pool_evt_remove_liquidity",
    protocol: "Curve",
    contract: "Pool",
    name: "RemoveLiquidity",
    topic0: "0xa49d4cf02656aebf8c771f5a8585638a2a15ee6c97cf7205d4208ed7c1df252d",
    decoder_version: 1,
    description: "Liquidity removed proportionally from a three-coin StableSwap pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amounts",
            "token_amounts",
            FixedArray(&Uint(256), 3),
            "Amounts withdrawn in pool order, in each coin's raw units.",
        ),
        data(
            "fees",
            "fees",
            FixedArray(&Uint(256), 3),
            "Fees in pool order, in each coin's raw units.",
        ),
        data(
            "token_supply",
            "token_supply",
            Uint(256),
            "The pool token supply after the withdrawal.",
        ),
    ],
};

/// `RemoveLiquidityOne` of `Pool`.
pub const POOL_REMOVE_LIQUIDITY_ONE: Event = Event {
    table: "curve_pool_evt_remove_liquidity_one",
    protocol: "Curve",
    contract: "Pool",
    name: "RemoveLiquidityOne",
    topic0: "0x9e96dd3b997a2a257eec4df9bb6eaf626e206df5f543bd963682d143300be310",
    decoder_version: 1,
    description: "A withdrawal in one coin. This event omits the coin's index.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amount",
            "token_amount",
            Uint(256),
            "Pool tokens burned, in raw units.",
        ),
        data(
            "coin_amount",
            "coin_amount",
            Uint(256),
            "The amount of the coin withdrawn, in raw units.",
        ),
    ],
};

/// `RemoveLiquidityImbalance` of `Pool`.
pub const POOL_REMOVE_LIQUIDITY_IMBALANCE: Event = Event {
    table: "curve_pool_evt_remove_liquidity_imbalance",
    protocol: "Curve",
    contract: "Pool",
    name: "RemoveLiquidityImbalance",
    topic0: "0x173599dbf9c6ca6f7c3b590df07ae98a45d74ff54065505141e7de6c46a624c2",
    decoder_version: 1,
    description: "An imbalanced withdrawal from a three-coin StableSwap pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amounts",
            "token_amounts",
            FixedArray(&Uint(256), 3),
            "Amounts withdrawn in pool order, in each coin's raw units.",
        ),
        data(
            "fees",
            "fees",
            FixedArray(&Uint(256), 3),
            "Fees in pool order, in each coin's raw units.",
        ),
        data(
            "invariant",
            "invariant",
            Uint(256),
            "The invariant reported for the withdrawal.",
        ),
        data(
            "token_supply",
            "token_supply",
            Uint(256),
            "The pool token supply after the withdrawal.",
        ),
    ],
};

/// `PlainPoolDeployed` of `Factory`.
pub const FACTORY_PLAIN_POOL_DEPLOYED: Event = Event {
    table: "curve_factory_evt_plain_pool_deployed",
    protocol: "Curve",
    contract: "Factory",
    name: "PlainPoolDeployed",
    topic0: "0xd1d60d4611e4091bb2e5f699eeb79136c21ac2305ad609f3de569afc3471eecc",
    decoder_version: 1,
    description: "A plain pool deployed by the factory. The event records the parameters without \
                  the pool address.",
    params: &[
        data(
            "coins",
            "coins",
            Array(&Address),
            "The coins in pool order.",
        ),
        data("A", "a", Uint(256), "The amplification coefficient."),
        data("fee", "fee", Uint(256), "The pool's fee parameter."),
        data(
            "deployer",
            "deployer",
            Address,
            "The deployer reported by the factory.",
        ),
    ],
};

/// `MetaPoolDeployed` of `Factory`.
pub const FACTORY_META_POOL_DEPLOYED: Event = Event {
    table: "curve_factory_evt_meta_pool_deployed",
    protocol: "Curve",
    contract: "Factory",
    name: "MetaPoolDeployed",
    topic0: "0x01f31cd2abdeb4e5e10ba500f2db0f937d9e8c735ab04681925441b4ea37eda5",
    decoder_version: 1,
    description: "A metapool deployed over a base pool.",
    params: &[
        data(
            "coin",
            "coin",
            Address,
            "The coin paired with the base pool token.",
        ),
        data(
            "base_pool",
            "base_pool",
            Address,
            "The underlying base pool.",
        ),
        data("A", "a", Uint(256), "The amplification coefficient."),
        data("fee", "fee", Uint(256), "The metapool's fee parameter."),
        data(
            "deployer",
            "deployer",
            Address,
            "The deployer reported by the factory.",
        ),
    ],
};

/// `BasePoolAdded` of `Factory`.
pub const FACTORY_BASE_POOL_ADDED: Event = Event {
    table: "curve_factory_evt_base_pool_added",
    protocol: "Curve",
    contract: "Factory",
    name: "BasePoolAdded",
    topic0: "0xcc6afdfec79da6be08142ecee25cf14b665961e25d30d8eba45959be9547635f",
    decoder_version: 1,
    description: "The factory added a base pool for metapools.",
    params: &[data(
        "base_pool",
        "base_pool",
        Address,
        "The base pool added.",
    )],
};

/// `LiquidityGaugeDeployed` of `Factory`.
pub const FACTORY_LIQUIDITY_GAUGE_DEPLOYED: Event = Event {
    table: "curve_factory_evt_liquidity_gauge_deployed",
    protocol: "Curve",
    contract: "Factory",
    name: "LiquidityGaugeDeployed",
    topic0: "0x656bb34c20491970a8c163f3bd62ead82022b379c3924960ec60f6dbfc5aab3b",
    decoder_version: 1,
    description: "A liquidity gauge deployed for a pool.",
    params: &[
        data(
            "pool",
            "pool",
            Address,
            "The pool associated with the gauge.",
        ),
        data("gauge", "gauge", Address, "The deployed gauge."),
    ],
};

/// `TokenExchange` of `CryptoSwap`.
pub const CRYPTOSWAP_TOKEN_EXCHANGE: Event = Event {
    table: "curve_cryptoswap_evt_token_exchange",
    protocol: "Curve",
    contract: "CryptoSwap",
    name: "TokenExchange",
    topic0: "0xb2e76ae99761dc136e598d4a629bb347eccb9532a5f8bbd72e18467c3c34cc98",
    decoder_version: 1,
    description: "A swap identified by unsigned coin indices in a CryptoSwap pool.",
    params: &[
        indexed("buyer", "buyer", Address, "The account exchanging coins."),
        data(
            "sold_id",
            "sold_id",
            Uint(256),
            "The index of the coin sold.",
        ),
        data(
            "tokens_sold",
            "tokens_sold",
            Uint(256),
            "Coins sold, in raw units.",
        ),
        data(
            "bought_id",
            "bought_id",
            Uint(256),
            "The index of the coin bought.",
        ),
        data(
            "tokens_bought",
            "tokens_bought",
            Uint(256),
            "Coins bought, in raw units.",
        ),
    ],
};

/// `AddLiquidity` of `CryptoSwap`.
pub const CRYPTOSWAP_ADD_LIQUIDITY: Event = Event {
    table: "curve_cryptoswap_evt_add_liquidity",
    protocol: "Curve",
    contract: "CryptoSwap",
    name: "AddLiquidity",
    topic0: "0x96b486485420b963edd3fdec0b0195730035600feb7de6f544383d7950fa97ee",
    decoder_version: 1,
    description: "Liquidity added to a three-coin CryptoSwap pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amounts",
            "token_amounts",
            FixedArray(&Uint(256), 3),
            "Amounts deposited in pool order, in each coin's raw units.",
        ),
        data("fee", "fee", Uint(256), "The fee reported for the deposit."),
        data(
            "token_supply",
            "token_supply",
            Uint(256),
            "The pool token supply after the deposit.",
        ),
    ],
};

/// `RemoveLiquidity` of `CryptoSwap`.
pub const CRYPTOSWAP_REMOVE_LIQUIDITY: Event = Event {
    table: "curve_cryptoswap_evt_remove_liquidity",
    protocol: "Curve",
    contract: "CryptoSwap",
    name: "RemoveLiquidity",
    topic0: "0xd6cc314a0b1e3b2579f8e64248e82434072e8271290eef8ad0886709304195f5",
    decoder_version: 1,
    description: "Liquidity removed from a three-coin CryptoSwap pool.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amounts",
            "token_amounts",
            FixedArray(&Uint(256), 3),
            "Amounts withdrawn in pool order, in each coin's raw units.",
        ),
        data(
            "token_supply",
            "token_supply",
            Uint(256),
            "The pool token supply after the withdrawal.",
        ),
    ],
};

/// `RemoveLiquidityOne` of `CryptoSwap`.
pub const CRYPTOSWAP_REMOVE_LIQUIDITY_ONE: Event = Event {
    table: "curve_cryptoswap_evt_remove_liquidity_one",
    protocol: "Curve",
    contract: "CryptoSwap",
    name: "RemoveLiquidityOne",
    topic0: "0x5ad056f2e28a8cec232015406b843668c1e36cda598127ec3b8c59b8c72773a0",
    decoder_version: 1,
    description: "A withdrawal in one coin, identified by its index.",
    params: &[
        indexed("provider", "provider", Address, "The liquidity provider."),
        data(
            "token_amount",
            "token_amount",
            Uint(256),
            "Pool tokens burned, in raw units.",
        ),
        data(
            "coin_index",
            "coin_index",
            Uint(256),
            "The index of the coin withdrawn.",
        ),
        data(
            "coin_amount",
            "coin_amount",
            Uint(256),
            "The amount of the coin withdrawn, in raw units.",
        ),
    ],
};

/// `ClaimAdminFee` of `CryptoSwap`.
pub const CRYPTOSWAP_CLAIM_ADMIN_FEE: Event = Event {
    table: "curve_cryptoswap_evt_claim_admin_fee",
    protocol: "Curve",
    contract: "CryptoSwap",
    name: "ClaimAdminFee",
    topic0: "0x6059a38198b1dc42b3791087d1ff0fbd72b3179553c25f678cd246f52ffaaf59",
    decoder_version: 1,
    description: "Admin fees claimed in pool tokens.",
    params: &[
        indexed("admin", "admin", Address, "The recipient of the fees."),
        data(
            "tokens",
            "tokens",
            Uint(256),
            "Pool tokens claimed, in raw units.",
        ),
    ],
};

/// `CryptoPoolDeployed` of `CryptoSwapFactory`.
pub const CRYPTOSWAP_FACTORY_CRYPTO_POOL_DEPLOYED: Event = Event {
    table: "curve_cryptoswap_factory_evt_crypto_pool_deployed",
    protocol: "Curve",
    contract: "CryptoSwapFactory",
    name: "CryptoPoolDeployed",
    topic0: "0x0394cb40d7dbe28dad1d4ee890bdd35bbb0d89e17924a80a542535e83d54ba14",
    decoder_version: 1,
    description: "A two-coin CryptoSwap pool deployment. Its initial parameters are the integers \
                  in the factory event.",
    params: &[
        data("token", "token", Address, "The pool token."),
        data(
            "coins",
            "coins",
            FixedArray(&Address, 2),
            "The two coins in pool order.",
        ),
        data("A", "a", Uint(256), "The amplification coefficient."),
        data("gamma", "gamma", Uint(256), "The curvature parameter."),
        data(
            "mid_fee",
            "mid_fee",
            Uint(256),
            "The fee parameter near balance.",
        ),
        data(
            "out_fee",
            "out_fee",
            Uint(256),
            "The fee parameter away from balance.",
        ),
        data(
            "allowed_extra_profit",
            "allowed_extra_profit",
            Uint(256),
            "The extra profit threshold for price adjustments.",
        ),
        data(
            "fee_gamma",
            "fee_gamma",
            Uint(256),
            "The parameter controlling the fee curve.",
        ),
        data(
            "adjustment_step",
            "adjustment_step",
            Uint(256),
            "The price adjustment step.",
        ),
        data(
            "admin_fee",
            "admin_fee",
            Uint(256),
            "The admin fee parameter.",
        ),
        data(
            "ma_half_time",
            "ma_half_time",
            Uint(256),
            "The moving average half-life parameter.",
        ),
        data(
            "initial_price",
            "initial_price",
            Uint(256),
            "The initial price reported by the factory.",
        ),
        data(
            "deployer",
            "deployer",
            Address,
            "The deployer reported by the factory.",
        ),
    ],
};

/// `LiquidityGaugeDeployed` of `CryptoSwapFactory`.
pub const CRYPTOSWAP_FACTORY_LIQUIDITY_GAUGE_DEPLOYED: Event = Event {
    table: "curve_cryptoswap_factory_evt_liquidity_gauge_deployed",
    protocol: "Curve",
    contract: "CryptoSwapFactory",
    name: "LiquidityGaugeDeployed",
    topic0: "0x1d6247eae69b5feb96b30be78552f35de45f61fdb6d6d7e1b08aae159b6226af",
    decoder_version: 1,
    description: "A gauge deployed for a CryptoSwap pool and its pool token.",
    params: &[
        data(
            "pool",
            "pool",
            Address,
            "The pool associated with the gauge.",
        ),
        data("token", "token", Address, "The pool token."),
        data("gauge", "gauge", Address, "The deployed gauge."),
    ],
};

/// [Tricrypto NG](https://github.com/curvefi/tricrypto-ng/blob/main/contracts/main/CurveTricryptoOptimizedWETH.vy).
pub const CRYPTOSWAP_NG_TOKEN_EXCHANGE: Event = Event {
    table: "curve_cryptoswap_ng_evt_token_exchange",
    protocol: "Curve",
    contract: "CryptoSwapNG",
    name: "TokenExchange",
    topic0: "0x143f1f8e861fbdeddd5b46e844b7d3ac7b86a122f36e8c463859ee6811b1f29c",
    decoder_version: 1,
    description: "A CryptoSwap exchange with unsigned indices, a fee and an extra price field.",
    params: &[
        indexed("buyer", "buyer", Address, "The account exchanging coins."),
        data(
            "sold_id",
            "sold_id",
            Uint(256),
            "The index of the coin sold.",
        ),
        data(
            "tokens_sold",
            "tokens_sold",
            Uint(256),
            "Coins sold, in raw units.",
        ),
        data(
            "bought_id",
            "bought_id",
            Uint(256),
            "The index of the coin bought.",
        ),
        data(
            "tokens_bought",
            "tokens_bought",
            Uint(256),
            "Coins bought, in raw units.",
        ),
        data("fee", "fee", Uint(256), "The fee reported by the pool."),
        data(
            "packed_price_scale",
            "packed_price_scale",
            Uint(256),
            "The final price word. Some deployments call this field `price_oracle`.",
        ),
    ],
};

/// [`TricryptoPoolDeployed` of `TricryptoFactory`](https://etherscan.io/address/0x0c0e5f2ff0ff18a3be9b835635039256dc4b4963#code).
pub const TRICRYPTO_POOL_DEPLOYED: Event = Event {
    table: "curve_tricrypto_factory_evt_tricrypto_pool_deployed",
    protocol: "Curve",
    contract: "TricryptoFactory",
    name: "TricryptoPoolDeployed",
    topic0: "0xa307f5d0802489baddec443058a63ce115756de9020e2b07d3e2cd2f21269e2a",
    decoder_version: 1,
    description: "A Tricrypto pool deployed by the factory, with three coins in index order.",
    params: &[
        data("pool", "pool", Address, "The deployed pool."),
        data("name", "name", Utf8, "The pool name."),
        data("symbol", "symbol", Utf8, "The pool symbol."),
        data("weth", "weth", Address, "The wrapped native coin."),
        data(
            "coins",
            "coins",
            FixedArray(&Address, 3),
            "The coins in pool index order.",
        ),
        data("math", "math", Address, "The math implementation."),
        data("salt", "salt", Bytes32, "The deployment salt."),
        data(
            "packed_precisions",
            "packed_precisions",
            Uint(256),
            "Packed precision factors for the coins.",
        ),
        data(
            "packed_A_gamma",
            "packed_a_gamma",
            Uint(256),
            "The packed amplification and curvature parameters.",
        ),
        data(
            "packed_fee_params",
            "packed_fee_params",
            Uint(256),
            "Packed fee parameters.",
        ),
        data(
            "packed_rebalancing_params",
            "packed_rebalancing_params",
            Uint(256),
            "Packed rebalancing parameters.",
        ),
        data(
            "packed_prices",
            "packed_prices",
            Uint(256),
            "Packed initial prices.",
        ),
        data(
            "deployer",
            "deployer",
            Address,
            "The deployer reported by the factory.",
        ),
    ],
};

/// [`TwocryptoPoolDeployed` of `TwocryptoFactory`](https://etherscan.io/address/0x98ee851a00abee0d95d08cf4ca2bdce32aeaaf7f#code).
pub const TWOCRYPTO_POOL_DEPLOYED: Event = Event {
    table: "curve_twocrypto_factory_evt_twocrypto_pool_deployed",
    protocol: "Curve",
    contract: "TwocryptoFactory",
    name: "TwocryptoPoolDeployed",
    topic0: "0x8152a3037e3dc54154ad0d2cadb1cf7e1d1b9e2b625faa3dfb4fe03d609102ca",
    decoder_version: 1,
    description: "A Twocrypto pool deployed by the factory, with two coins in index order.",
    params: &[
        data("pool", "pool", Address, "The deployed pool."),
        data("name", "name", Utf8, "The pool name."),
        data("symbol", "symbol", Utf8, "The pool symbol."),
        data(
            "coins",
            "coins",
            FixedArray(&Address, 2),
            "The coins in pool index order.",
        ),
        data("math", "math", Address, "The math implementation."),
        data("salt", "salt", Bytes32, "The deployment salt."),
        data(
            "precisions",
            "precisions",
            FixedArray(&Uint(256), 2),
            "Precision factors in coin order.",
        ),
        data(
            "packed_A_gamma",
            "packed_a_gamma",
            Uint(256),
            "The packed amplification and curvature parameters.",
        ),
        data(
            "packed_fee_params",
            "packed_fee_params",
            Uint(256),
            "Packed fee parameters.",
        ),
        data(
            "packed_rebalancing_params",
            "packed_rebalancing_params",
            Uint(256),
            "Packed rebalancing parameters.",
        ),
        data(
            "packed_prices",
            "packed_prices",
            Uint(256),
            "Packed initial prices.",
        ),
        data(
            "deployer",
            "deployer",
            Address,
            "The deployer reported by the factory.",
        ),
    ],
};
