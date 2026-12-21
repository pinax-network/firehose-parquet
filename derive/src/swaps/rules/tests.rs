use num_bigint::BigUint;

use super::*;
use Family::{Aerodrome, V2, V3, V4};

const ZERO: &str = "0x0000000000000000000000000000000000000000";
const USDC: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";

fn creation(family: Family) -> Creation {
    Creation {
        family,
        pos: Default::default(),
        factory: "0x000000000004444c5dc75cb358380d2e3de08a90".into(),
        pool: "0x21c67e77068de97969ba93d4aab21826d33ca12bb9f565d8496e8fda8a82ca27".into(),
        token0: ZERO.into(),
        token1: USDC.into(),
        fee: 500,
        tick_spacing: 10,
        hooks: ZERO.into(),
    }
}

#[test]
fn addresses_have_one_text_key() {
    for bad in [
        "",
        &USDC[2..],
        &USDC[..41],
        &USDC.to_uppercase(),
        &USDC.replace('a', "A"),
        &USDC.replace('a', "z"),
        &format!("{USDC}00"),
    ] {
        assert!(validate_address(bad).is_err(), "{bad}");
    }
    assert!(validate_address(USDC).is_ok());
}

#[test]
fn contract_pools_require_nonzero_distinct_ordered_tokens() {
    for family in [V2, V3, Aerodrome] {
        let mut c = creation(family);
        c.pool = "0x0000000000000000000000000000000000000002".into();
        assert!(validate_creation(&c).is_err());
        c.token0 = "0x0000000000000000000000000000000000000001".into();
        validate_creation(&c).unwrap();
        std::mem::swap(&mut c.token0, &mut c.token1);
        assert!(validate_creation(&c).is_err());
        c.token1.clone_from(&c.token0);
        assert!(validate_creation(&c).is_err());
    }
}

#[test]
fn v4_checks_all_five_words_of_the_pool_key() {
    // Independent vectors: cast abi-encode 'f(address,address,uint24,int24,address)'
    // with the values below, then cast keccak on the result.
    let mut c = creation(V4);
    validate_creation(&c).unwrap();
    c.fee = 0x800000;
    c.tick_spacing = 30;
    c.hooks = "0x0000000000000000000000000000000000000080".into();
    c.pool = "0xe71a3f5701d03d4fc9ecda73bab887123ccadec2794938f3fc3e6a1fb1797039".into();
    validate_creation(&c).unwrap();
    for bad in [
        Creation {
            token0: c.hooks.clone(),
            ..c.clone()
        },
        Creation {
            token1: c.hooks.clone(),
            ..c.clone()
        },
        Creation {
            tick_spacing: 31,
            ..c.clone()
        },
        Creation {
            fee: 500,
            ..c.clone()
        },
        Creation {
            hooks: ZERO.into(),
            ..c.clone()
        },
        Creation {
            factory: ZERO.into(),
            ..c.clone()
        },
        Creation {
            pool: USDC.into(),
            ..c.clone()
        },
    ] {
        assert!(validate_creation(&bad).is_err());
    }
}

#[test]
fn a_matching_id_cannot_override_pool_manager_bounds() {
    // ABI-encodable PoolKeys with matching hashes but invalid fee or spacing.
    for (fee, tick_spacing, id) in [
        (
            0x800001,
            30,
            "0x80b64ea72109431c6bcc204246d8fe88c9675ae4e0a0ebeb9264651d49389fab",
        ),
        (
            500,
            32768,
            "0xb32ffad83bad92b3630aa89bf19b4fe6127d7154845869ee7af4278601c03193",
        ),
        (
            500,
            0,
            "0xba650729a327dad07a1fc880c71a3d7b1d2da7f9b0d74c04927c73906bcb3a7d",
        ),
    ] {
        let candidate = Creation {
            fee,
            tick_spacing,
            pool: id.into(),
            ..creation(V4)
        };
        assert!(validate_creation(&candidate).is_err());
    }
}

fn unsigned(in0: &str, in1: &str, out0: &str, out1: &str) -> Amounts {
    Amounts::Unsigned {
        in0: in0.into(),
        in1: in1.into(),
        out0: out0.into(),
        out1: out1.into(),
    }
}

fn deltas(a0: &str, a1: &str) -> Amounts {
    Amounts::Signed {
        amount0: a0.into(),
        amount1: a1.into(),
    }
}

#[test]
fn exactly_one_input_and_an_opposite_output() {
    for family in [V2, Aerodrome] {
        for mask in 0u8..16 {
            let [a, b, c, d] = [1u8, 2, 4, 8].map(|bit| if mask & bit == 0 { "0" } else { "5" });
            let expected = match mask {
                9 => Some((true, "5".into(), "5".into())),
                6 => Some((false, "5".into(), "5".into())),
                _ => None,
            };
            assert_eq!(normalize(family, &unsigned(a, b, c, d)).unwrap(), expected);
        }
        assert_eq!(
            normalize(family, &unsigned("0", "17", "42", "0")).unwrap(),
            Some((false, "17".into(), "42".into()))
        );
    }
}

#[test]
fn v3_and_v4_have_opposite_sign_conventions() {
    for (family, inputs) in [(V3, ["17", "-42"]), (V4, ["-17", "42"])] {
        let [a, b] = inputs;
        for (a0, a1, zero_in) in [(a, b, true), (b, a, false)] {
            assert_eq!(
                normalize(family, &deltas(a0, a1)).unwrap(),
                Some((zero_in, "17".into(), "42".into()))
            );
        }
        for (a0, a1) in [("0", a), (a, "0"), (a, a), (b, b)] {
            assert_eq!(normalize(family, &deltas(a0, a1)).unwrap(), None);
        }
    }
}

#[test]
fn keep_exact_extremes_and_reject_values_one_unit_outside() {
    let limit = BigUint::from(1u8) << 256usize;
    let max = (&limit - 1u8).to_string();
    assert_eq!(
        normalize(V2, &unsigned(&max, "0", "0", "1")).unwrap(),
        Some((true, max, "1".into()))
    );
    assert!(normalize(V2, &unsigned(&limit.to_string(), "0", "0", "1")).is_err());
    for (family, bits) in [(V3, 255usize), (V4, 127)] {
        let limit = BigUint::from(1u8) << bits;
        let max = (&limit - 1u8).to_string();
        let min = format!("-{limit}");
        let (zero_in, input, output) = normalize(family, &deltas(&max, &min)).unwrap().unwrap();
        assert_eq!(zero_in, family == V3);
        let pair = if zero_in {
            (input, output)
        } else {
            (output, input)
        };
        assert_eq!(pair, (max, limit.to_string()));
        assert!(normalize(family, &deltas(&limit.to_string(), "-1")).is_err());
        assert!(normalize(family, &deltas("1", &format!("-{}", limit + 1u8))).is_err());
    }
}

#[test]
fn malformed_values_are_errors_even_on_ambiguous_rows() {
    for invalid in [
        "", "+1", "-0", "-01", "--2", "0x1", "00", "01", "1 ", "1.0", "١",
    ] {
        assert!(normalize(V2, &unsigned("0", "0", "0", invalid)).is_err());
        assert!(normalize(V3, &deltas("0", invalid)).is_err());
    }
    assert!(normalize(Aerodrome, &unsigned("-1", "0", "0", "2")).is_err());
    assert!(normalize(V2, &deltas("1", "-1")).is_err());
    assert!(normalize(V4, &unsigned("1", "0", "0", "1")).is_err());
}

#[test]
fn actor_matches_the_family_convention() {
    for family in [V2, V3, V4] {
        assert_eq!(user(family, "origin", "sender"), "origin");
    }
    assert_eq!(user(Aerodrome, "origin", "sender"), "sender");
}

#[test]
fn concentrated_pool_activation_requires_canonical_factory_settings() {
    for family in [
        Family::VelodromeSlipstream,
        Family::AerodromeSlipstream,
        Family::AeroSlipstream,
        Family::PancakeswapV3,
    ] {
        let mut c = creation(family);
        c.pool = "0x0000000000000000000000000000000000000001".into();
        c.token0 = "0x0000000000000000000000000000000000000002".into();
        for (spacing, ok) in [
            (-1, false),
            (0, false),
            (1, true),
            (16_383, true),
            (16_384, false),
        ] {
            c.tick_spacing = spacing;
            assert_eq!(validate_creation(&c).is_ok(), ok);
        }
        if family == Family::PancakeswapV3 {
            c.tick_spacing = 10;
            for (fee, ok) in [(-1, false), (0, true), (999_999, true), (1_000_000, false)] {
                c.fee = fee;
                assert_eq!(validate_creation(&c).is_ok(), ok);
            }
        }
    }
}

#[test]
fn metric_preserves_factory_order_and_requires_opposite_nonzero_deltas() {
    // WETH/USDC, deployment at 26,573,409 index 69. Sorting by address
    // would reverse the meaning of the two deltas at 26,660,691 index 355.
    let mut c = creation(Family::Metric);
    c.factory = "0x2a53833cc95548cf52c7b159110e22d3a9018f32".into();
    c.pool = "0x15a7de913d61a6f4f3a805eb5ffab2763b5aa62e".into();
    c.token0 = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2".into();
    validate_creation(&c).unwrap();
    let decode = |high: i128, low: i128| {
        let word = BigUint::from_bytes_be(&[high.to_be_bytes(), low.to_be_bytes()].concat());
        normalize(Family::Metric, &metric_deltas(&word.to_string()).unwrap()).unwrap()
    };
    assert_eq!(
        decode(-67315478370888325, 102143489),
        Some((false, "102143489".into(), "67315478370888325".into()))
    );
    assert_eq!(
        decode(1, i128::MIN),
        Some((true, "1".into(), i128::MIN.unsigned_abs().to_string()))
    );
    for (a, b) in [(0, 1), (1, 0), (1, 1), (-1, -1)] {
        assert_eq!(decode(a, b), None);
    }
    assert!(metric_deltas(&format!("{U256_MAX}0")).is_err());
    c.token0.clone_from(&c.token1);
    assert!(validate_creation(&c).is_err());
}

#[test]
fn dyorpump_must_register_the_token_itself_as_the_pool() {
    let mut c = creation(Family::Dyorpump);
    c.token0 = "0x4200000000000000000000000000000000000006".into();
    c.pool = "0x0000000000000000000000000000000000000001".into();
    assert!(validate_creation(&c).is_err());
    for token in [c.token0.clone(), c.token1.clone()] {
        c.pool = token;
        validate_creation(&c).unwrap();
    }
}
