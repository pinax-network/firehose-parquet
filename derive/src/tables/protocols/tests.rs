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
/// spelled a second time and compared, declaration by declaration, with the
/// ABI files `substreams-evm-dex` decodes by (`abi/dex/uniswap/` of
/// `substreams-abis` v2.0.0). They agree in every type, order, `indexed` and
/// name but one: that copy names the last parameter of `PairCreated`
/// `extra_data`, which the factory's source leaves unnamed.
const DECLARED: [(&str, &str); 25] = [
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
fn the_tier_is_the_uniswap_family_one_table_per_event_as_its_abi_declares_it() {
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
    // The one parameter an ABI leaves unnamed has a name of its own.
    assert_eq!(
        unnamed,
        [("uniswap_v2_factory_evt_pair_created", "pair_count")]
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
                AbiType::Address | AbiType::Bytes32 => "hex".to_owned(),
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
                !matches!(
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
const PINS: [(&str, i64, &str, &str); 25] = [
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
