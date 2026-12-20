//! The registry of the protocols tier: which events it holds, that each is
//! spelled as its ABI spells it, and the guard that ties each table's
//! decoder version to its shape and rows.

use std::collections::BTreeSet;

use tiny_keccak::{Hasher, Keccak};

use super::*;
use crate::tables::abi::AbiType;
use crate::tables::testing::{derive, logs, mixed_event_logs, mixed_transactions};
use crate::tables::tests::digests;
use crate::tables::{find, protocols, ColumnType, Derivation, Family, Tier};

/// Every table of the tier with its event as the contract declares it,
/// spelled a second time and compared with the ABI files used by
/// `substreams-evm-dex` (`abi/dex/` of `substreams-abis` v2.0.0), or
/// the linked Solidity interfaces for Slipstream, EulerSwap, HookSwap and PancakeSwap.
/// They agree in every type, order, `indexed` and name except for the
/// unnamed factory counts in Uniswap V2 and Aerodrome.
/// Tuple types use canonical signature syntax, without field names.
const DECLARED: [(&str, &str); 84] = [
    (
        "uniswap_v1_exchange_evt_token_purchase",
        "TokenPurchase(address indexed buyer, uint256 indexed eth_sold, uint256 indexed \
         tokens_bought)",
    ),
    (
        "uniswap_v1_exchange_evt_eth_purchase",
        "EthPurchase(address indexed buyer, uint256 indexed tokens_sold, uint256 indexed \
         eth_bought)",
    ),
    (
        "uniswap_v1_exchange_evt_add_liquidity",
        "AddLiquidity(address indexed provider, uint256 indexed eth_amount, uint256 indexed \
         token_amount)",
    ),
    (
        "uniswap_v1_exchange_evt_remove_liquidity",
        "RemoveLiquidity(address indexed provider, uint256 indexed eth_amount, uint256 indexed \
         token_amount)",
    ),
    (
        "uniswap_v1_factory_evt_new_exchange",
        "NewExchange(address indexed token, address indexed exchange)",
    ),
    (
        "uniswap_v2_pair_evt_swap",
        "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, \
         uint256 amount1Out, address indexed to)",
    ),
    (
        "uniswap_v2_pair_evt_mint",
        "Mint(address indexed sender, uint256 amount0, uint256 amount1)",
    ),
    (
        "uniswap_v2_pair_evt_burn",
        "Burn(address indexed sender, uint256 amount0, uint256 amount1, address indexed to)",
    ),
    (
        "uniswap_v2_pair_evt_sync",
        "Sync(uint112 reserve0, uint112 reserve1)",
    ),
    (
        "uniswap_v2_factory_evt_pair_created",
        "PairCreated(address indexed token0, address indexed token1, address pair, uint256)",
    ),
    (
        "uniswap_v3_pool_evt_swap",
        "Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, \
         uint160 sqrtPriceX96, uint128 liquidity, int24 tick)",
    ),
    (
        "uniswap_v3_pool_evt_initialize",
        "Initialize(uint160 sqrtPriceX96, int24 tick)",
    ),
    (
        "uniswap_v3_pool_evt_mint",
        "Mint(address sender, address indexed owner, int24 indexed tickLower, int24 indexed \
         tickUpper, uint128 amount, uint256 amount0, uint256 amount1)",
    ),
    (
        "uniswap_v3_pool_evt_collect",
        "Collect(address indexed owner, address recipient, int24 indexed tickLower, int24 indexed \
         tickUpper, uint128 amount0, uint128 amount1)",
    ),
    (
        "uniswap_v3_pool_evt_burn",
        "Burn(address indexed owner, int24 indexed tickLower, int24 indexed tickUpper, uint128 \
         amount, uint256 amount0, uint256 amount1)",
    ),
    (
        "uniswap_v3_pool_evt_flash",
        "Flash(address indexed sender, address indexed recipient, uint256 amount0, uint256 \
         amount1, uint256 paid0, uint256 paid1)",
    ),
    (
        "uniswap_v3_pool_evt_increase_observation_cardinality_next",
        "IncreaseObservationCardinalityNext(uint16 observationCardinalityNextOld, uint16 \
         observationCardinalityNextNew)",
    ),
    (
        "uniswap_v3_pool_evt_collect_protocol",
        "CollectProtocol(address indexed sender, address indexed recipient, uint128 amount0, \
         uint128 amount1)",
    ),
    (
        "uniswap_v3_pool_evt_set_fee_protocol",
        "SetFeeProtocol(uint8 feeProtocol0Old, uint8 feeProtocol1Old, uint8 feeProtocol0New, \
         uint8 feeProtocol1New)",
    ),
    (
        "uniswap_v3_factory_evt_pool_created",
        "PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 \
         tickSpacing, address pool)",
    ),
    (
        "uniswap_v4_pool_manager_evt_swap",
        "Swap(bytes32 indexed id, address indexed sender, int128 amount0, int128 amount1, uint160 \
         sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee)",
    ),
    (
        "uniswap_v4_pool_manager_evt_initialize",
        "Initialize(bytes32 indexed id, address indexed currency0, address indexed currency1, \
         uint24 fee, int24 tickSpacing, address hooks, uint160 sqrtPriceX96, int24 tick)",
    ),
    (
        "uniswap_v4_pool_manager_evt_modify_liquidity",
        "ModifyLiquidity(bytes32 indexed id, address indexed sender, int24 tickLower, int24 \
         tickUpper, int256 liquidityDelta, bytes32 salt)",
    ),
    (
        "uniswap_v4_pool_manager_evt_donate",
        "Donate(bytes32 indexed id, address indexed sender, uint256 amount0, uint256 amount1)",
    ),
    (
        "uniswap_v4_pool_manager_evt_protocol_fee_updated",
        "ProtocolFeeUpdated(bytes32 indexed id, uint24 protocolFee)",
    ),
    (
        "aerodrome_pool_evt_swap",
        "Swap(address indexed sender, address indexed to, uint256 amount0In, uint256 amount1In, \
         uint256 amount0Out, uint256 amount1Out)",
    ),
    (
        "aerodrome_pool_evt_sync",
        "Sync(uint256 reserve0, uint256 reserve1)",
    ),
    (
        "aerodrome_pool_evt_burn",
        "Burn(address indexed sender, address indexed to, uint256 amount0, uint256 amount1)",
    ),
    (
        "aerodrome_pool_evt_fees",
        "Fees(address indexed sender, uint256 amount0, uint256 amount1)",
    ),
    (
        "aerodrome_pool_evt_claim",
        "Claim(address indexed sender, address indexed recipient, uint256 amount0, uint256 \
         amount1)",
    ),
    (
        "aerodrome_pool_factory_evt_pool_created",
        "PoolCreated(address indexed token0, address indexed token1, bool indexed stable, \
         address pool, uint256)",
    ),
    (
        "balancer_v3_vault_evt_swap",
        "Swap(address indexed pool, address indexed tokenIn, address indexed tokenOut, uint256 \
         amountIn, uint256 amountOut, uint256 swapFeePercentage, uint256 swapFeeAmount)",
    ),
    (
        "balancer_v3_vault_evt_liquidity_added",
        "LiquidityAdded(address indexed pool, address indexed liquidityProvider, uint8 indexed \
         kind, uint256 totalSupply, uint256[] amountsAddedRaw, uint256[] swapFeeAmountsRaw)",
    ),
    (
        "balancer_v3_vault_evt_liquidity_removed",
        "LiquidityRemoved(address indexed pool, address indexed liquidityProvider, uint8 \
         indexed kind, uint256 totalSupply, uint256[] amountsRemovedRaw, uint256[] \
         swapFeeAmountsRaw)",
    ),
    (
        "balancer_v3_vault_evt_pool_initialized",
        "PoolInitialized(address indexed pool)",
    ),
    (
        "balancer_v3_vault_evt_pool_registered",
        "PoolRegistered(address indexed pool, address indexed factory, \
         (address,uint8,address,bool)[] tokenConfig, uint256 swapFeePercentage, uint32 \
         pauseWindowEndTime, (address,address,address) roleAccounts, \
         (bool,bool,bool,bool,bool,bool,bool,bool,bool,bool,address) hooksConfig, \
         (bool,bool,bool,bool) liquidityManagement)",
    ),
    (
        "bancor_standard_pool_converter_evt_activation",
        "Activation(uint16 indexed converterType, address indexed anchor, bool indexed \
         activated)",
    ),
    (
        "bancor_standard_pool_converter_evt_conversion",
        "Conversion(address indexed sourceToken, address indexed targetToken, address indexed \
         trader, uint256 sourceAmount, uint256 targetAmount, int256 conversionFee)",
    ),
    (
        "bancor_standard_pool_converter_evt_liquidity_added",
        "LiquidityAdded(address indexed provider, address indexed reserveToken, uint256 amount, \
         uint256 newBalance, uint256 newSupply)",
    ),
    (
        "bancor_standard_pool_converter_evt_liquidity_removed",
        "LiquidityRemoved(address indexed provider, address indexed reserveToken, uint256 \
         amount, uint256 newBalance, uint256 newSupply)",
    ),
    (
        "bancor_standard_pool_converter_evt_token_rate_update",
        "TokenRateUpdate(address indexed token1, address indexed token2, uint256 rateN, uint256 \
         rateD)",
    ),
    (
        "bancor_converter_registry_evt_converter_anchor_added",
        "ConverterAnchorAdded(address indexed anchor)",
    ),
    (
        "bancor_converter_registry_evt_converter_anchor_removed",
        "ConverterAnchorRemoved(address indexed anchor)",
    ),
    (
        "bancor_converter_registry_evt_convertible_token_added",
        "ConvertibleTokenAdded(address indexed convertibleToken, address indexed smartToken)",
    ),
    (
        "bancor_converter_registry_evt_convertible_token_removed",
        "ConvertibleTokenRemoved(address indexed convertibleToken, address indexed smartToken)",
    ),
    (
        "bancor_converter_registry_evt_liquidity_pool_added",
        "LiquidityPoolAdded(address indexed liquidityPool)",
    ),
    (
        "bancor_converter_registry_evt_liquidity_pool_removed",
        "LiquidityPoolRemoved(address indexed liquidityPool)",
    ),
    (
        "bancor_converter_registry_evt_smart_token_added",
        "SmartTokenAdded(address indexed smartToken)",
    ),
    (
        "bancor_converter_registry_evt_smart_token_removed",
        "SmartTokenRemoved(address indexed smartToken)",
    ),
    (
        "bancor_converter_factory_evt_new_converter",
        "NewConverter(uint16 indexed converterType, address indexed converter, address indexed \
         owner)",
    ),
    (
        "bancor_bancor_converter_factory_evt_new_converter",
        "NewConverter(address indexed converter, address indexed owner)",
    ),
    (
        "cow_gpv2_settlement_evt_interaction",
        "Interaction(address indexed target, uint256 value, bytes4 selector)",
    ),
    (
        "cow_gpv2_settlement_evt_order_invalidated",
        "OrderInvalidated(address indexed owner, bytes orderUid)",
    ),
    (
        "cow_gpv2_settlement_evt_pre_signature",
        "PreSignature(address indexed owner, bytes orderUid, bool signed)",
    ),
    (
        "cow_gpv2_settlement_evt_settlement",
        "Settlement(address indexed solver)",
    ),
    (
        "cow_gpv2_settlement_evt_trade",
        "Trade(address indexed owner, address sellToken, address buyToken, uint256 sellAmount, \
         uint256 buyAmount, uint256 feeAmount, bytes orderUid)",
    ),
    (
        "curve_pool_evt_token_exchange",
        "TokenExchange(address indexed buyer, int128 sold_id, uint256 tokens_sold, int128 \
         bought_id, uint256 tokens_bought)",
    ),
    (
        "curve_pool_evt_add_liquidity",
        "AddLiquidity(address indexed provider, uint256[3] token_amounts, uint256[3] fees, \
         uint256 invariant, uint256 token_supply)",
    ),
    (
        "curve_pool_evt_remove_liquidity",
        "RemoveLiquidity(address indexed provider, uint256[3] token_amounts, uint256[3] fees, \
         uint256 token_supply)",
    ),
    (
        "curve_pool_evt_remove_liquidity_one",
        "RemoveLiquidityOne(address indexed provider, uint256 token_amount, uint256 \
         coin_amount)",
    ),
    (
        "curve_pool_evt_remove_liquidity_imbalance",
        "RemoveLiquidityImbalance(address indexed provider, uint256[3] token_amounts, \
         uint256[3] fees, uint256 invariant, uint256 token_supply)",
    ),
    (
        "curve_factory_evt_plain_pool_deployed",
        "PlainPoolDeployed(address[] coins, uint256 A, uint256 fee, address deployer)",
    ),
    (
        "curve_factory_evt_meta_pool_deployed",
        "MetaPoolDeployed(address coin, address base_pool, uint256 A, uint256 fee, address \
         deployer)",
    ),
    (
        "curve_factory_evt_base_pool_added",
        "BasePoolAdded(address base_pool)",
    ),
    (
        "curve_factory_evt_liquidity_gauge_deployed",
        "LiquidityGaugeDeployed(address pool, address gauge)",
    ),
    (
        "curve_cryptoswap_evt_token_exchange",
        "TokenExchange(address indexed buyer, uint256 sold_id, uint256 tokens_sold, uint256 \
         bought_id, uint256 tokens_bought)",
    ),
    (
        "curve_cryptoswap_evt_add_liquidity",
        "AddLiquidity(address indexed provider, uint256[3] token_amounts, uint256 fee, uint256 \
         token_supply)",
    ),
    (
        "curve_cryptoswap_evt_remove_liquidity",
        "RemoveLiquidity(address indexed provider, uint256[3] token_amounts, uint256 \
         token_supply)",
    ),
    (
        "curve_cryptoswap_evt_remove_liquidity_one",
        "RemoveLiquidityOne(address indexed provider, uint256 token_amount, uint256 coin_index, \
         uint256 coin_amount)",
    ),
    (
        "curve_cryptoswap_evt_claim_admin_fee",
        "ClaimAdminFee(address indexed admin, uint256 tokens)",
    ),
    (
        "curve_cryptoswap_factory_evt_crypto_pool_deployed",
        "CryptoPoolDeployed(address token, address[2] coins, uint256 A, uint256 gamma, uint256 \
         mid_fee, uint256 out_fee, uint256 allowed_extra_profit, uint256 fee_gamma, uint256 \
         adjustment_step, uint256 admin_fee, uint256 ma_half_time, uint256 initial_price, \
         address deployer)",
    ),
    (
        "curve_cryptoswap_factory_evt_liquidity_gauge_deployed",
        "LiquidityGaugeDeployed(address pool, address token, address gauge)",
    ),
    (
        "dodo_v2_route_proxy_evt_order_history",
        "OrderHistory(address fromToken, address toToken, address sender, uint256 fromAmount, \
         uint256 returnAmount)",
    ),
    (
        "kyber_elastic_pool_evt_burn_r_tokens",
        "BurnRTokens(address indexed owner, uint256 qty, uint256 qty0, uint256 qty1)",
    ),
    (
        "traderjoe_lb_pair_evt_swap",
        "Swap(address indexed sender, address indexed to, uint24 id, bytes32 amountsIn, bytes32 \
         amountsOut, uint24 volatilityAccumulator, bytes32 totalFees, bytes32 protocolFees)",
    ),
    (
        "traderjoe_lb_pair_evt_deposited_to_bins",
        "DepositedToBins(address indexed sender, address indexed to, uint256[] ids, bytes32[] \
         amounts)",
    ),
    (
        "traderjoe_lb_pair_evt_withdrawn_from_bins",
        "WithdrawnFromBins(address indexed sender, address indexed to, uint256[] ids, bytes32[] \
         amounts)",
    ),
    (
        "traderjoe_lb_pair_evt_composition_fees",
        "CompositionFees(address indexed sender, uint24 id, bytes32 totalFees, bytes32 \
         protocolFees)",
    ),
    (
        "traderjoe_lb_factory_evt_lb_pair_created",
        "LBPairCreated(address indexed tokenX, address indexed tokenY, uint256 indexed binStep, \
         address LBPair, uint256 pid)",
    ),
    (
        "woofi_woo_pp_v2_evt_woo_swap",
        "WooSwap(address indexed fromToken, address indexed toToken, uint256 fromAmount, \
         uint256 toAmount, address from, address indexed to, address rebateTo, uint256 swapVol, \
         uint256 swapFee)",
    ),
    (
        "velodrome_slipstream_factory_evt_pool_created",
        "PoolCreated(address indexed token0, address indexed token1, int24 indexed tickSpacing, \
         address pool)",
    ),
    (
        "eulerswap_pool_evt_swap",
        "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, \
         uint256 amount1Out, uint112 reserve0, uint112 reserve1, address indexed to)",
    ),
    (
        "erc4626_hook_evt_hook_swap",
        "HookSwap(bytes32 indexed poolId, address indexed sender, int128 amount0, int128 amount1, \
         uint128 hookLPfeeAmount0, uint128 hookLPfeeAmount1)",
    ),
    (
        "pancakeswap_v3_pool_evt_swap",
        "Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, \
         uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint128 protocolFeesToken0, uint128 protocolFeesToken1)",
    ),
];

/// `0x` and the lowercase hex of `keccak256(text)`.
fn keccak256(text: &str) -> String {
    let mut hasher = Keccak::v256();
    hasher.update(text.as_bytes());
    let mut digest = [0u8; 32];
    hasher.finalize(&mut digest);
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("0x{hex}")
}

/// `sqrtPriceX96` as `sqrt_price_x96`, `Uniswap V3` as `uniswap_v3`: a `_`
/// before each capital that follows a lowercase letter or a digit and in
/// place of each space, then lowercase.
fn snake_case(name: &str) -> String {
    // Protocol brands, ABI acronyms and the spelling from #762.
    match name {
        "CoW" => return "cow".into(),
        "CryptoSwap" => return "cryptoswap".into(),
        "CryptoSwapFactory" => return "cryptoswap_factory".into(),
        "PancakeSwap V3" => return "pancakeswap_v3".into(),
        "EulerSwap" => return "eulerswap".into(),
        "hookLPfeeAmount0" => return "hook_lp_fee_amount0".into(),
        "hookLPfeeAmount1" => return "hook_lp_fee_amount1".into(),
        "Trader Joe" => return "traderjoe".into(),
        "BurnRTokens" => return "burn_r_tokens".into(),
        "LBPair" => return "lb_pair".into(),
        "LBPairCreated" => return "lb_pair_created".into(),
        "LBFactory" => return "lb_factory".into(),
        "WooPPV2" => return "woo_pp_v2".into(),
        "WOOFi" => return "woofi".into(),
        _ => {}
    }
    let mut snake = String::new();
    let mut previous = ' ';
    for c in name.chars() {
        if c == ' ' {
            snake.push('_');
        } else {
            if c.is_ascii_uppercase()
                && (previous.is_ascii_lowercase() || previous.is_ascii_digit())
            {
                snake.push('_');
            }
            snake.push(c.to_ascii_lowercase());
        }
        previous = c;
    }
    snake
}

#[test]
fn the_hash_of_the_tests_is_keccak256() {
    assert_eq!(
        keccak256(""),
        "0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    );
    assert_eq!(
        keccak256("Transfer(address,address,uint256)"),
        crate::tables::erc20_transfers::TRANSFER_TOPIC
    );
    assert_eq!(snake_case("sqrtPriceX96"), "sqrt_price_x96");
    assert_eq!(snake_case("amount0In"), "amount0_in");
    assert_eq!(snake_case("eth_sold"), "eth_sold");
    assert_eq!(snake_case("Uniswap V3"), "uniswap_v3");
    assert_eq!(snake_case("PoolManager"), "pool_manager");
}

#[test]
fn the_tier_has_one_table_per_event_as_its_abi_declares_it() {
    let listed: Vec<(&str, String)> = events()
        .iter()
        .map(|event| (event.table, event.declaration()))
        .collect();
    let declared: Vec<(&str, String)> = DECLARED
        .iter()
        .map(|(table, declaration)| (*table, (*declaration).to_owned()))
        .collect();
    assert_eq!(listed, declared);

    // One table per event, in the events' order, each made from its event.
    assert_eq!(tables().len(), events().len());
    assert!(std::ptr::eq(protocols(), tables()));
    for (spec, event) in tables().iter().zip(events()) {
        assert_eq!(spec.name, event.table);
        assert_eq!(spec.derivation, Derivation::Event(event));
        assert_eq!((spec.tier, spec.family), (Tier::Protocols, Family::Evm));
        assert_eq!(spec.decoder_version, event.decoder_version);
        assert!(std::ptr::eq(find(event.table).unwrap(), spec));
    }
}

/// The constant a run compares `topic0` with is the hash of the signature
/// the event's own parameters spell.
#[test]
fn a_topic0_is_the_keccak256_of_its_event_s_signature() {
    for event in events() {
        assert_eq!(
            event.topic0,
            keccak256(&event.signature()),
            "{}: {}",
            event.table,
            event.signature()
        );
    }
    // The best known of them, as block explorers show them.
    for (event, topic0) in [
        (
            &uniswap_v2::SWAP,
            "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
        ),
        (
            &uniswap_v2::SYNC,
            "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1",
        ),
        (
            &uniswap_v3::SWAP,
            "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",
        ),
        (
            &uniswap_v3::POOL_CREATED,
            "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118",
        ),
    ] {
        assert_eq!(event.topic0, topic0, "{}", event.table);
    }
}

/// A table holds its event from every emitter, so two tables of one
/// signature would hold the same rows.
#[test]
fn no_two_tables_share_a_signature_or_a_name() {
    let topics: BTreeSet<&str> = events().iter().map(|event| event.topic0).collect();
    assert_eq!(topics.len(), events().len(), "a signature twice");
    let names: BTreeSet<&str> = events().iter().map(|event| event.table).collect();
    assert_eq!(names.len(), events().len(), "a table twice");
}

/// Dune's pattern for a decoded event, `<contract>_evt_<event>`, under the
/// protocol, since a network has one namespace for every protocol.
#[test]
fn a_table_is_named_protocol_contract_evt_event_in_snake_case() {
    for event in events() {
        let name = format!(
            "{}_{}_evt_{}",
            snake_case(event.protocol),
            snake_case(event.contract),
            snake_case(event.name)
        );
        assert_eq!(event.table, name);
        // A directory, a Delta property, a `--tables` item, an Iceberg
        // table: lowercase letters, digits and `_`, starting with a letter.
        assert!(event.table.starts_with(|c: char| c.is_ascii_lowercase()));
        assert!(event
            .table
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'));
    }
}

#[test]
fn a_parameter_s_column_is_its_name_in_snake_case() {
    let mut unnamed = Vec::new();
    for event in events() {
        for param in event.params {
            if param.name.is_empty() {
                unnamed.push((event.table, param.column));
                continue;
            }
            assert_eq!(
                param.column,
                snake_case(param.name),
                "{}: {}",
                event.table,
                param.name
            );
        }
    }
    // Both unnamed factory counts have names of their own.
    assert_eq!(
        unnamed,
        [
            ("uniswap_v2_factory_evt_pair_created", "pair_count"),
            ("aerodrome_pool_factory_evt_pool_created", "pool_count")
        ]
    );
}

#[test]
fn every_event_is_one_the_rules_can_read() {
    for event in events() {
        let table = event.table;
        assert!(event.decoder_version >= 1, "{table}");
        assert!(event.indexed() <= 3, "{table}");
        assert!(event.description.ends_with('.'), "{table}");
        assert!(
            !event.protocol.is_empty() && !event.contract.is_empty(),
            "{table}"
        );
        assert!(
            event.name.starts_with(|c: char| c.is_ascii_uppercase())
                && event.name.chars().all(|c| c.is_ascii_alphanumeric()),
            "{table}"
        );
        assert_eq!(event.topic0.len(), 66, "{table}");
        assert!(
            event.topic0.starts_with("0x")
                && event.topic0[2..]
                    .chars()
                    .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "{table}: a topic0 is 0x and lowercase hex, as the lake writes it"
        );
        for param in event.params {
            assert!(param.ty.exists(), "{table}.{}", param.column);
            assert!(param.description.ends_with('.'), "{table}.{}", param.column);
        }
        // A parameter's column has its type's column type, and its word is
        // a topic when it is indexed.
        let spec = find(table).unwrap();
        let mut topic = 0;
        for param in event.params {
            let column = spec.column(param.column).unwrap();
            assert_eq!(column.ty, param.ty.column(), "{table}.{}", param.column);
            assert!(!column.nullable, "{table}.{}", param.column);
            if param.indexed {
                topic += 1;
                assert_eq!(column.source, format!("logs.topic{topic}"));
            } else {
                assert_eq!(column.source, "logs.data");
            }
            let form = match param.ty {
                AbiType::Address | AbiType::Bytes32 | AbiType::Bytes4 | AbiType::Bytes => {
                    "hex".to_owned()
                }
                AbiType::Array(item) | AbiType::FixedArray(item, _) => item.form(),
                AbiType::Tuple(_) | AbiType::Bool => String::new(),
                other => other.name(),
            };
            assert_eq!(column.form, form, "{table}.{}", param.column);
            if column.ty == ColumnType::Long {
                assert!(matches!(param.ty, AbiType::Uint(_) | AbiType::Int(_)));
            }
        }
        // The log's nine columns, the parameters, the transaction's two.
        assert_eq!(spec.columns.len(), 9 + event.params.len() + 2, "{table}");
        assert_eq!(spec.columns[8].name, "contract_address", "{table}");
        let last: Vec<&str> = spec.columns[spec.columns.len() - 2..]
            .iter()
            .map(|column| column.name)
            .collect();
        assert_eq!(last, ["tx_from", "tx_to"], "{table}");
    }
}

/// The fixed input the decoder versions are pinned to holds, for every
/// table, eight rows and a candidate for each side of each rule.
#[test]
fn the_fixed_input_of_every_table_has_a_candidate_for_each_rule() {
    for (spec, event) in tables().iter().zip(events()) {
        let table = spec.name;
        let rows = mixed_event_logs(event);
        let (derived, counters) = derive(spec, &logs(&rows), &mixed_transactions())
            .unwrap_or_else(|error| panic!("{table}: {error}"));
        let indexed = event.indexed() as u64;
        let unindexed = event.params.len() as u64 - indexed;
        let padded = event
            .params
            .iter()
            .filter(|param| {
                param.ty.scalar()
                    && !matches!(
                        param.ty,
                        AbiType::Bytes32 | AbiType::Uint(256) | AbiType::Int(256)
                    )
            })
            .count() as u64;
        assert_eq!(derived.num_rows(), 8, "{table}");
        assert_eq!(counters.rows, 8, "{table}");
        // All but another event's log and the log without topics.
        assert_eq!(counters.candidates, rows.len() as u64 - 2, "{table}");
        assert_eq!(
            counters.candidates,
            counters.rows + counters.rejected_total(),
            "{table}"
        );
        let expected = [
            ("tx_status", 3),
            ("topics", u64::from(indexed < 3) + u64::from(indexed > 0)),
            ("address_length", 2),
            ("topic_length", if indexed > 0 { 2 } else { 0 }),
            ("data_length", if unindexed > 0 { 3 } else { 1 }),
            ("encoding", 2 * padded),
        ];
        assert_eq!(counters.rejected, expected, "{table}");
    }
}

/// A table's decoder version, with the digests of its shape and of the rows
/// its rules derive from its fixed input (`testing::mixed_event_logs`,
/// `mixed_transactions`) when the version was set.
const PINS: [(&str, i64, &str, &str); 84] = [
    (
        "uniswap_v1_exchange_evt_token_purchase",
        1,
        "0ab616ad0a5d41ff99dc4896f1bd0e1f2fae27dc584f37ece970f8c1901f22a3",
        "651509b7a6bbdf8434736545a6dbac281801a6545cb5aaa3c623eb76485c9308",
    ),
    (
        "uniswap_v1_exchange_evt_eth_purchase",
        1,
        "3f1fb0035ded1c62cbcd64c7ba970a7074cb594b8794ea4ff6d5b0aa5dfb89cf",
        "b23e6d1d063ffe516ae902a87cc627e221873faa04ef25acdb0639eaf2bfe25d",
    ),
    (
        "uniswap_v1_exchange_evt_add_liquidity",
        1,
        "d4c28d0ebf7789c1c245aec6481f7cfec04f81216caa228973773ab1828bfaa3",
        "b49c48b841da2e8b6ac43c3817c1c0fc415501a05aa2f154db608cd72b05bf62",
    ),
    (
        "uniswap_v1_exchange_evt_remove_liquidity",
        1,
        "d4c28d0ebf7789c1c245aec6481f7cfec04f81216caa228973773ab1828bfaa3",
        "b49c48b841da2e8b6ac43c3817c1c0fc415501a05aa2f154db608cd72b05bf62",
    ),
    (
        "uniswap_v1_factory_evt_new_exchange",
        1,
        "08872de8783086de630ed436df293e54c2005f36147417618ca03c978356be04",
        "7d36de6084da431310418e1a28e1cf131783d1a6c2236449c62bd7b8a8566247",
    ),
    (
        "uniswap_v2_pair_evt_swap",
        1,
        "853beb95c167f148b58ce484c052fcc11a67780db69a759ea431a9f13b188147",
        "f60ae41e0a5acd88e1b8a489c2aea10f33017128c2980374ddfb4d74fae586de",
    ),
    (
        "uniswap_v2_pair_evt_mint",
        1,
        "46a3e43ffeb743a3a67f11db666fe6e73728f76bf4b802c11bf3332bd621a924",
        "afb020a4ff3e58abfd9a418bb253a5c92982683a678408eff0e663e3c409ea61",
    ),
    (
        "uniswap_v2_pair_evt_burn",
        1,
        "334635253300936cfdb8b35d093788f361a66e55de5a788ff8e1bcc1301fab76",
        "f0abf294500e644f0ed252be1a551ceecbf30d0446ff7f6049ccca15c23a8a13",
    ),
    (
        "uniswap_v2_pair_evt_sync",
        1,
        "86fc5ebd61326c56aaa6440ba4d323b17ffc0729c48fc02b9352e22db243b85e",
        "c7d79235c38b6290140cddeba628e0a811cf51123253a7f004da573bb3abc34a",
    ),
    (
        "uniswap_v2_factory_evt_pair_created",
        1,
        "712c3b9b60794f47507b86eb15b07f72c7169cafe0a3e44ace06aa6e73ed8e98",
        "474c5f85731034512e7c50148f96adef01641f89b3202a2188b6127dab0f0511",
    ),
    (
        "uniswap_v3_pool_evt_swap",
        1,
        "ad4cd46c821d4f3b48abc908bef0edcfc92704e628b8e10a3d0e8f435e2b1e35",
        "4bfe5709d8fd0c88bce7ab96074752e91d1b7cced2a801a38fa8ade79a0687c5",
    ),
    (
        "uniswap_v3_pool_evt_initialize",
        1,
        "fedbe2531bb42e7db845a63fa15c7262ddde7979aa8737cb72c33b5cc3e44dc9",
        "7790c3fac2df3776193ac688fbb7e2396d8803491e705b1c0f3e333a19a46f58",
    ),
    (
        "uniswap_v3_pool_evt_mint",
        1,
        "fbfc03c6d38a91f265d197521acaed6217d84393b3d9a1f167fcbc87453fc245",
        "f49d55594a6327a2602bbf40423225ecf78aaa9010021af4fb6e9ad233d398f5",
    ),
    (
        "uniswap_v3_pool_evt_collect",
        1,
        "9aa10007f4e9082ae0703e6f80b4f6ced8672b1660b246ee27445862fcb81c42",
        "77cf4c05d74cdea8a75522c63094b68e8516bccf1dbbf237b1aef959b238c5e3",
    ),
    (
        "uniswap_v3_pool_evt_burn",
        1,
        "0ca7889a77936f2efb3f3a6682a910ae47237101c3104b25f29351bd86cc4836",
        "007663fdb446cecb02ea9e28a4212a609e9b67c38093899f3f231285e7947b10",
    ),
    (
        "uniswap_v3_pool_evt_flash",
        1,
        "f0fe755a42975fcbd0214c62ec7c3de8b8583ba29874ca47c904b948d209e39b",
        "2f52e1008e7f1a9ed06942017fcfe63e633147cd8b1e8e803dd93c2432bc4651",
    ),
    (
        "uniswap_v3_pool_evt_increase_observation_cardinality_next",
        1,
        "a358d43c09c1c32829de156db73ad10cc79fb1248be3c1566168f9e31b5e696d",
        "41d5c0944f618b1ac3d1485a79e9cc5bbc6e8aafd06be4df7c100fa15c84a4db",
    ),
    (
        "uniswap_v3_pool_evt_collect_protocol",
        1,
        "558422c8a7bfbc583b2e5a3e0817f6b1f7ab8aa719c526fdaac5333998c58018",
        "c81981253206f175ec38867f917a64643b80376de39155f0b8bf669f7749cf0b",
    ),
    (
        "uniswap_v3_pool_evt_set_fee_protocol",
        1,
        "d28eda6ce0c130d0357e7236236812e1eddb16cb8980c0b270fda06cfcba6c09",
        "87238d005ae18e7eb596d4f53afde7366eeca9463c222032447b3f1991f46106",
    ),
    (
        "uniswap_v3_factory_evt_pool_created",
        1,
        "bdc0761e4701d2c630a3917da6d559bb9af07be9c972bcb7dc262d0845dd9717",
        "b563066b8b0f066df7de4f14c04ea68bd3c01d7a49c15f9d43f306bc24aa2e6c",
    ),
    (
        "uniswap_v4_pool_manager_evt_swap",
        1,
        "d6dd1ed2f7c001d04d99bea39c5fb63179b2d106061aed55c599f64f60ea62bc",
        "9005bf901a813e210bdbd62aafd6b548dec3772b66d78d3467d63f1945652051",
    ),
    (
        "uniswap_v4_pool_manager_evt_initialize",
        1,
        "1e392bcc664c2099158b388edb66183656962c0c37f29b26d39211c798a6afca",
        "d8bfaccdd3dfd5e19579cd3326327ffe09634de0e17d01aed7c85f7684ef2105",
    ),
    (
        "uniswap_v4_pool_manager_evt_modify_liquidity",
        1,
        "b302d69381d4ec59825f0b62bbc3cb14365756db54c536ff870ac45455303c3d",
        "e1f9df7befad6124e6bace9cbae14c2f36db8b41cf5a5a6995e7976f9a1020b8",
    ),
    (
        "uniswap_v4_pool_manager_evt_donate",
        1,
        "0e3040997035925231778dc3f1a4984feeb3bb26c5ad572849319de8436614b0",
        "bb45a45c417d26d95228191717ed122c91999137b21557b21c5c9a44fa26db53",
    ),
    (
        "uniswap_v4_pool_manager_evt_protocol_fee_updated",
        1,
        "09ab7cc4eef1da44da59c0209032fd52c2a9e8c911a636e24cee6e5674357437",
        "5919d01f683bf783278ba45bf66edda2397c1b7e3188b3f0e2823bd2226c805e",
    ),
    (
        "aerodrome_pool_evt_swap",
        1,
        "e676ad5ffe9f5f9a779cbc37465a1ef7c2e665f8b007fefe208197e8f694c22d",
        "3946f9c409eaec6fd6133fdaa5f09649484f4789344833f4baf8bdd39829291e",
    ),
    (
        "aerodrome_pool_evt_sync",
        1,
        "86fc5ebd61326c56aaa6440ba4d323b17ffc0729c48fc02b9352e22db243b85e",
        "1765a044541e63af101c77b30890683461d912ce1372647a00178d385bdc5310",
    ),
    (
        "aerodrome_pool_evt_burn",
        1,
        "a7b6d7eb6d76377f3ec858314507e76a7c78764b85ad24792940d977a3cebee5",
        "96cee678d8de2f698e3b0099b74a816f2c95241b74d517fb943540ccb92a2133",
    ),
    (
        "aerodrome_pool_evt_fees",
        1,
        "46a3e43ffeb743a3a67f11db666fe6e73728f76bf4b802c11bf3332bd621a924",
        "afb020a4ff3e58abfd9a418bb253a5c92982683a678408eff0e663e3c409ea61",
    ),
    (
        "aerodrome_pool_evt_claim",
        1,
        "558422c8a7bfbc583b2e5a3e0817f6b1f7ab8aa719c526fdaac5333998c58018",
        "0be1157b940dd11bf3b45f8bf875fc75f0c99f1e3990d0fd046dd6db1a5fd0ac",
    ),
    (
        "aerodrome_pool_factory_evt_pool_created",
        1,
        "975f07672f264e39a04a045326391501229e5b22944b63e209ec7220eae308b2",
        "13a659901f6da282dc064fb0d445cc44205c4d1f8595c190b6565b839550aab3",
    ),
    (
        "balancer_v3_vault_evt_swap",
        1,
        "c9909e4af2e1438e4d7b697229f2732165a2dd9d7f5f1a027351f1f162daaeab",
        "bb12a84b67acba45d63ab1eeee76c7de36b2e81c5e747d0558e90ec2217ae077",
    ),
    (
        "balancer_v3_vault_evt_liquidity_added",
        1,
        "96e5dab9ebc0e89dc134b42db24941700638301cbfb6ebbcf88a590f7c8ecff2",
        "0fc2942a4f069b67d3039c8bf03f2d1c377d03723e5e73236bf42df87b5ff3df",
    ),
    (
        "balancer_v3_vault_evt_liquidity_removed",
        1,
        "5b42da07d7c8b3df294cff024f4bcb94a9a8943d6a325236bc57d2698ac75f75",
        "f546f67e4c1fab08827bff3d675ce69fe88936b2cdbcb27ac9284c49a59243a5",
    ),
    (
        "balancer_v3_vault_evt_pool_initialized",
        1,
        "bb7a5ae3e7bff0ec19d68ee570765319ba03efc6640dda7c615a9019f893165c",
        "cb221fc9bad2521e2cf1344e1d5b4408b4c49856bbb58179f80e99de7011e4a5",
    ),
    (
        "balancer_v3_vault_evt_pool_registered",
        1,
        "86bf76e15d1cd0c7eb689f8f85f880f28cd60c49ecc058f239a896f96503e300",
        "047f3a1cdc480de5e1f2a5c6b023ca27d1d48a0aa6d577d2aebe3561efca9a0f",
    ),
    (
        "bancor_standard_pool_converter_evt_activation",
        1,
        "272827a4108d4452e759fd65ea2e01d2702c11b0c43a9fb60ddd7f9c790f4f52",
        "3eedea757628529b1f7c3aab7494f9ac98e3608ba5e54ce3a4ecaf251315f303",
    ),
    (
        "bancor_standard_pool_converter_evt_conversion",
        1,
        "44deaf20c7b54fa1588b30382271edaed501645a3b2bc0518eb089d92af2c5f2",
        "00f48a34cb4dd0347d535dea7737952282935d233580447b53dfc24100864097",
    ),
    (
        "bancor_standard_pool_converter_evt_liquidity_added",
        1,
        "bc2660b4f10baf0a822c3710962abedaa5d9d22fc8d3da5f168ec807508491be",
        "7daa0dd1244a280fcf1ec52eae7b8a6446cc1a5ab1047a14a2bd14a4b27c5701",
    ),
    (
        "bancor_standard_pool_converter_evt_liquidity_removed",
        1,
        "bc2660b4f10baf0a822c3710962abedaa5d9d22fc8d3da5f168ec807508491be",
        "7daa0dd1244a280fcf1ec52eae7b8a6446cc1a5ab1047a14a2bd14a4b27c5701",
    ),
    (
        "bancor_standard_pool_converter_evt_token_rate_update",
        1,
        "9631d32a0fe642ffe23f1eb7a31f407a904fcac009fac028938e446d47e14e34",
        "3e832fdedcdac5708324c5236930c6ca44f803c62733f6141f1e416e04d5b9a2",
    ),
    (
        "bancor_converter_registry_evt_converter_anchor_added",
        1,
        "add7a73cc7de2b99f3cf9dd8ecd887c900ef4042944eb3f96351eeb4459d4161",
        "dca6953f37104d12117921a9e5768dc9afba4e8aaeb8b300d416a1b26e0caab8",
    ),
    (
        "bancor_converter_registry_evt_converter_anchor_removed",
        1,
        "add7a73cc7de2b99f3cf9dd8ecd887c900ef4042944eb3f96351eeb4459d4161",
        "dca6953f37104d12117921a9e5768dc9afba4e8aaeb8b300d416a1b26e0caab8",
    ),
    (
        "bancor_converter_registry_evt_convertible_token_added",
        1,
        "4716ac331012cb82146a656e35b4bb1ed52b1690c97803c4761fcdb1dda2812d",
        "913f8871d1f11660d4b1355f719dc8f72dc75ae0439ed48c42cfdfae9321a0a0",
    ),
    (
        "bancor_converter_registry_evt_convertible_token_removed",
        1,
        "4716ac331012cb82146a656e35b4bb1ed52b1690c97803c4761fcdb1dda2812d",
        "913f8871d1f11660d4b1355f719dc8f72dc75ae0439ed48c42cfdfae9321a0a0",
    ),
    (
        "bancor_converter_registry_evt_liquidity_pool_added",
        1,
        "6e0b219ede1a4070342162c9e352f0a01f87d6bc6cfd5c7c253897e37bcbfd38",
        "5c77782b839d480e0b160e629f2d8ea8d8da23f672b92a3ee3c41e37df907add",
    ),
    (
        "bancor_converter_registry_evt_liquidity_pool_removed",
        1,
        "6e0b219ede1a4070342162c9e352f0a01f87d6bc6cfd5c7c253897e37bcbfd38",
        "5c77782b839d480e0b160e629f2d8ea8d8da23f672b92a3ee3c41e37df907add",
    ),
    (
        "bancor_converter_registry_evt_smart_token_added",
        1,
        "e567650718ca0ffc38e492ac396152b63094a844337e630e4c7e04869cd7c4e3",
        "ef3999c79149a58b025c8b204344e35f6ffc4876a1c79652cc36f6ae4df75116",
    ),
    (
        "bancor_converter_registry_evt_smart_token_removed",
        1,
        "e567650718ca0ffc38e492ac396152b63094a844337e630e4c7e04869cd7c4e3",
        "ef3999c79149a58b025c8b204344e35f6ffc4876a1c79652cc36f6ae4df75116",
    ),
    (
        "bancor_converter_factory_evt_new_converter",
        1,
        "3d46125ffa33e19f3ae8df4ef0d185e4d8e73d0744b09bb60889975824218dab",
        "decfba6794cb686dc748894a3b86d788957b18f78cd2c6281c1f60b6f776d6b6",
    ),
    (
        "bancor_bancor_converter_factory_evt_new_converter",
        1,
        "67db2e5c0162824ad35812cd4c76d171ad3bfc465668b82b972d61e3353c090a",
        "ec9df530732ce46e2a62152dece8ad7c5dcf60161d8268d39b0b9b9edc737f14",
    ),
    (
        "cow_gpv2_settlement_evt_interaction",
        1,
        "1d39f0f011bc9e8379d9b902c7cc0b50df49ba36cc4529acff9112f32089d698",
        "6677bf4542323d536b3610ddd30693bb26f520dbe30f5238b4506db55bbcf87e",
    ),
    (
        "cow_gpv2_settlement_evt_order_invalidated",
        1,
        "73d71d423840e79a275fd8955009f585691feea7e09a7cc0fb80f351a8b751d2",
        "f6663be8a6ff41c73dc5cb7992e3cf465bc32bede437ad5c7dea319f4aeff7d6",
    ),
    (
        "cow_gpv2_settlement_evt_pre_signature",
        1,
        "47f82e044b0fe9af3c39671e26c70cb5e785998df3e2430effc3b0b1bedaa17c",
        "4aff2ab6b13703d58eac06c139948082e9bf9995a8b3958d86cb5d91af04707d",
    ),
    (
        "cow_gpv2_settlement_evt_settlement",
        1,
        "9e8ac6c704f757e5e2241ad5a3ba8e568e85cad6bce6516453ed2f434160933c",
        "6095de7519846b8a2b9428483239b9b25ecb17ac06af59d94cf02a3bed075372",
    ),
    (
        "cow_gpv2_settlement_evt_trade",
        1,
        "f2564a19d3a73887e0f3c5b7172dfb7b9f6c4ce3face43b7f0ea2c671e4bbf53",
        "7b54240052a7a1c931caaa35d00bd4184c1febeed39e1d7b021cfba70c635267",
    ),
    (
        "curve_pool_evt_token_exchange",
        1,
        "fc4c4a312e375c2faca3e4f629fc7db1cbbac3233e2d95c9c2ddf6bdb02e7952",
        "eda4f3dd4b9d979bb7403e10f7fc1afe9c54ee88dde2b6fa3ba1d5ceb37ba9ed",
    ),
    (
        "curve_pool_evt_add_liquidity",
        1,
        "d3754367faa9d8462cf50284dca11330d5ea1a68e89c4ff2e11c980b7002f3d1",
        "1ef16c078137cef5f7feab2c29e2a646be6d7790531671d560290f168db01ee9",
    ),
    (
        "curve_pool_evt_remove_liquidity",
        1,
        "cb5ba20983e3b82f7ef48cf2ae5d25aee2f367e7b8131b9cefbf2501170acadb",
        "5ca2c2240646db98e786a7e9a29ce2ec7c1b49149e841b585da3f1d3d765d2aa",
    ),
    (
        "curve_pool_evt_remove_liquidity_one",
        1,
        "c9bfb175ddd16512cad3ff250814ba8fcac141512aeba03c5ea7a111cca4abcb",
        "8bd95524ed83afd0843a6e6b9aae16a9ad60d5874e6818b259b7bd9e316f5d87",
    ),
    (
        "curve_pool_evt_remove_liquidity_imbalance",
        1,
        "d3754367faa9d8462cf50284dca11330d5ea1a68e89c4ff2e11c980b7002f3d1",
        "1ef16c078137cef5f7feab2c29e2a646be6d7790531671d560290f168db01ee9",
    ),
    (
        "curve_factory_evt_plain_pool_deployed",
        1,
        "f28afabdcd5d6d3d42c64a87cdee6b87a301fb4d75d51aee1fea31a9f490821f",
        "ec318346acf71bf56130ce0fae86ef00fbf037fb1c159713db5cd85cc3f4a018",
    ),
    (
        "curve_factory_evt_meta_pool_deployed",
        1,
        "6551c93f6cd28f110b435fb57d4038e3789a88e5b429955427de89c203924724",
        "3af0ed08702fe9060e1f8b8ec0ad0e8f34eb7007b5cc35499a52600365b9b03f",
    ),
    (
        "curve_factory_evt_base_pool_added",
        1,
        "606a5afd2edb52a51b0ca94062404db63a93014fead11106e8dfafd9b94843de",
        "50ac6a10df96836edb2be60c590ad6ba417cee55696f4c6cff19226a1ca7e14e",
    ),
    (
        "curve_factory_evt_liquidity_gauge_deployed",
        1,
        "5c3c77c0f2b8ddca48ba82135ac7c9eb4ad2f4282383dd06cd5285ecec0d5e80",
        "ff41a3d4b255122e20747bd695256d57620b1e23391f8217379b2f109bf2a267",
    ),
    (
        "curve_cryptoswap_evt_token_exchange",
        1,
        "fc4c4a312e375c2faca3e4f629fc7db1cbbac3233e2d95c9c2ddf6bdb02e7952",
        "312d5a68eab4ae79ca7325a6c9185a248994185e3684cc7111621a7a728707e2",
    ),
    (
        "curve_cryptoswap_evt_add_liquidity",
        1,
        "b2ee9e46f7c1861076e15dc7220448d229ef3281d6275ea90eec00cff3bed647",
        "a2e6c7dec1ce4f0ac03d2e7f862e00aa64f621c0d01368cf07d83909c9bd687b",
    ),
    (
        "curve_cryptoswap_evt_remove_liquidity",
        1,
        "5b1317ba48de6d4a20b25c4b96423540b6835fd50a27fcd425f5b64dfd7ce2c9",
        "87b4adfa44deb731ece3c0ccf5a3ce7546fa89684571ab13d2753386bb980f5a",
    ),
    (
        "curve_cryptoswap_evt_remove_liquidity_one",
        1,
        "795368f3430bfdf59136acfa7d9c9dabaaa061563b8ed21c03a1e7f91f6acfa6",
        "a4a5afd56067a9c4585a00f599e9ab68827695158245d3dc0b766ee03497979d",
    ),
    (
        "curve_cryptoswap_evt_claim_admin_fee",
        1,
        "b4ea01990e5bc52893e29846b084eea64d41c2da3d47240613d517bf4b4685de",
        "4794ff9ea8e22b21bf82f0d2873d79c69fd4e7e9c1e181f2fd3410e57b5170c7",
    ),
    (
        "curve_cryptoswap_factory_evt_crypto_pool_deployed",
        1,
        "15b0805330d60c4296e9e6dd27dc0f7ea667ed9b1582d68406e62740ee6d4bea",
        "02bdba590e0c21402d038372d85890957c546c13a865cf19697723ff5638ce4e",
    ),
    (
        "curve_cryptoswap_factory_evt_liquidity_gauge_deployed",
        1,
        "b09f6f1aeacde5b2d2172ff3f6996c2e041776f9f24dcf7ec2ba100eb4e71093",
        "4b761f0ce9075cf0fce55462ac3d9ebdce62e404061423d6aad48a156c22a646",
    ),
    (
        "dodo_v2_route_proxy_evt_order_history",
        1,
        "49120e341bf850cb5586469463b6686c3f62e18d0c0ebbf5fc8a714df4f689e1",
        "f646ac99cc9763f9a5cbe952ab44801914d1f00b636afb45c801315453bb6352",
    ),
    (
        "kyber_elastic_pool_evt_burn_r_tokens",
        1,
        "279f3dc28c580de711c76fa66f693ae74cef1bbadccdd2a66042cc5ac2abd880",
        "85a5942986ee4aa33212f947b58cdd602cd1a4ca0e1a8f946029c9fd47d6a3bd",
    ),
    (
        "traderjoe_lb_pair_evt_swap",
        1,
        "1f9c9565a3bd0b76ac9882250931276dac79b8ed6ac143b7ebcbb0e44e56e4b2",
        "c9bfa8fb97d2ca5c951c04e26b4849980b813a48c8f5475e39de06210784ac72",
    ),
    (
        "traderjoe_lb_pair_evt_deposited_to_bins",
        1,
        "09664427d665df93f864d3820602cdddd8e61c8ce514a365f474d04cd36b897f",
        "cc5c5ba2e04ffd20af75c71ddc53bab83e316f753eca959c290b76312f754085",
    ),
    (
        "traderjoe_lb_pair_evt_withdrawn_from_bins",
        1,
        "09664427d665df93f864d3820602cdddd8e61c8ce514a365f474d04cd36b897f",
        "cc5c5ba2e04ffd20af75c71ddc53bab83e316f753eca959c290b76312f754085",
    ),
    (
        "traderjoe_lb_pair_evt_composition_fees",
        1,
        "343272441ddc463f145dad2dc7118ea600a7623d476be366d7a9468baedbc63f",
        "cfdd87480418942135df788442cd3d055bddb383f0af35f456bd359bfb39e9cc",
    ),
    (
        "traderjoe_lb_factory_evt_lb_pair_created",
        1,
        "39bcb75429bc653d32037b702e50c2cf9521724b347d0fb3f8a8905e4ca38f34",
        "700e73f343c75333f8444ba1ac72cd23dcd3b61b7b639ea641f93cc5222fea23",
    ),
    (
        "woofi_woo_pp_v2_evt_woo_swap",
        1,
        "b7f4fa10e228db0d3d0005527b476abfa688a3137f0984741642a0e1b5746ec2",
        "4273cc6b1d5d59fb53b2c14987c71baa2ded4ca97e7e0651973be7ee35ab5e8d",
    ),
    (
        "velodrome_slipstream_factory_evt_pool_created",
        1,
        "a85a2f62387418e5717c804581ec415cc4833590aa6329f27a55ee67ccaeb133",
        "80b717c812dbf79a165cb3a03775d16c9e1881917f5e07c37741d622c639b211",
    ),
    (
        "eulerswap_pool_evt_swap",
        1,
        "9e629ce7fc1c8efa4660fc9c3f166ab28af82825b5c6a055423f11dad010e3b3",
        "42e3804a6dec520a9dabbbefa4a6e361c43245993f37afc13e4dfe3b2f153ef8",
    ),
    (
        "erc4626_hook_evt_hook_swap",
        1,
        "4666f337786204a17477eaecf3e67d57b839c3fe7c12d437bb90fa18197941cf",
        "6797fcbde88ad67758028fbfddb8ebcf8320475a426991e0f466d2b2b93a4b7c",
    ),
    (
        "pancakeswap_v3_pool_evt_swap",
        1,
        "2a3d59725ab896d7c2b504a77c15bc19f28b98414e8f7b6801e9893131574aa3",
        "a9ba6869b2d7de2ab0650cb3a55ce9f54130f0595409c602bc30e21ba9c02716",
    ),
];

/// The guard of the core tier's tables (`tables/tests.rs`), for these: a
/// change to a table's columns or to the rows its rules derive, without a
/// higher decoder version, fails here.
///
/// A table whose columns change is a new table under a new name (#762), so
/// a changed shape is a mistake unless the table was never derived
/// anywhere.
#[test]
fn a_changed_shape_or_changed_rows_need_a_higher_decoder_version() {
    let pinned: Vec<&str> = PINS.iter().map(|(table, ..)| *table).collect();
    let registered: Vec<&str> = tables().iter().map(|spec| spec.name).collect();
    let mut problems = Vec::new();
    let mut pins = String::new();
    for spec in tables() {
        let (shape, rows) = digests(spec);
        pins.push_str(&format!(
            "    (\n        \"{}\",\n        {},\n        \"{shape}\",\n        \"{rows}\",\n    ),\n",
            spec.name, spec.decoder_version
        ));
        let Some((table, version, pinned_shape, pinned_rows)) =
            PINS.iter().find(|(table, ..)| *table == spec.name)
        else {
            problems.push(format!("{}: no pin", spec.name));
            continue;
        };
        if spec.decoder_version < *version {
            problems.push(format!(
                "{table}: the decoder version went down, from {version} to {}. A decoder version \
                 never goes down: a binary refuses a table whose version is above its own.",
                spec.decoder_version
            ));
        } else if spec.decoder_version > *version {
            problems.push(format!(
                "{table}: the decoder version was raised from {version} to {}: replace its pin.",
                spec.decoder_version
            ));
        } else if shape != *pinned_shape {
            problems.push(format!(
                "{table}: the table's columns changed. A table whose columns change is a new \
                 table under a new name (#762): only for a table that was never derived anywhere, \
                 replace its pin."
            ));
        } else if rows != *pinned_rows {
            problems.push(format!(
                "{table}: the rows derived from the fixed input changed, and the decoder version \
                 is still {version}. Files written at version {version} hold the old result and \
                 no run rebuilds a table whose version did not move: raise the event's \
                 `decoder_version` to {}, then replace its pin. Only if the rules are what they \
                 were and the fixed input is what changed (derive/src/tables/testing.rs): keep \
                 the version and replace its pin.",
                version + 1
            ));
        }
    }
    if pinned != registered && problems.is_empty() {
        problems.push("PINS holds one pin per table, in the registry's order".to_owned());
    }
    assert!(
        problems.is_empty(),
        "\n{}\n\nPINS (derive/src/tables/protocols/tests.rs) as the tables are now:\n{pins}",
        problems.join("\n")
    );
}
