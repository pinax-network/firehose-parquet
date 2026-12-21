//! Validation and direction for one decoded pool event at a time.

use anyhow::{bail, ensure, Context, Result};
use tiny_keccak::{Hasher, Keccak};

use super::{Amounts, Creation, Family};
use crate::tables::hex::Hex;

#[cfg(test)]
mod tests;

// The manifest compares hex keys as strings. Require the decoder's spelling.
pub(super) fn bytes<const N: usize>(value: &str) -> Result<[u8; N]> {
    ensure!(
        value.len() == 2 + 2 * N && !value.bytes().any(|b| b.is_ascii_uppercase()),
        "expected a canonical {N}-byte lowercase hex value"
    );
    Hex::parse(value)?.bytes().context("invalid byte length")
}

pub(super) fn validate_address(value: &str) -> Result<()> {
    bytes::<20>(value).map(|_| ())
}

pub(super) fn validate_assets(assets: &[String]) -> Result<()> {
    ensure!(assets.len() >= 2, "a pool requires at least two assets");
    let mut seen = std::collections::HashSet::new();
    for asset in assets {
        validate_address(asset)?;
        ensure!(seen.insert(asset), "duplicate pool asset");
    }
    Ok(())
}

pub(super) fn validate_creation(c: &Creation) -> Result<()> {
    ensure!(
        bytes::<20>(&c.factory)? != [0; 20],
        "zero factory or manager"
    );
    let token0 = bytes::<20>(&c.token0)?;
    let token1 = bytes::<20>(&c.token1)?;
    if matches!(
        c.family,
        Family::Traderjoe | Family::Fluid | Family::MaverickV2 | Family::Metric
    ) {
        // The deployment defines token order, independent of the numeric addresses.
        ensure!(token0 != token1 && token1 != [0; 20], "invalid pair tokens");
    } else {
        ensure!(
            token0 < token1,
            "expected distinct tokens in ascending order"
        );
    }
    if c.family == Family::Dyorpump {
        ensure!(
            c.pool == c.token0 || c.pool == c.token1,
            "expected a DyorPump launch token as the pool"
        );
    }
    if c.family == Family::PancakeswapV3 {
        ensure!(
            (0..1_000_000).contains(&c.fee) && (1..16_384).contains(&c.tick_spacing),
            "invalid PancakeSwap V3 fee or tick spacing"
        );
    }
    if c.family.slipstream() {
        ensure!(
            (1..16_384).contains(&c.tick_spacing),
            "invalid Slipstream tick spacing"
        );
    }
    if !c.family.managed() {
        ensure!(
            (token0 == [0; 20]) == (c.family == Family::V1),
            "invalid native currency position"
        );
        ensure!(bytes::<20>(&c.pool)? != [0; 20], "zero pool");
        return Ok(());
    }

    // PoolManager accepts static fees in millionths or the dynamic-fee flag.
    // A zero currency0 is the native asset. The ID is the hash of five ABI
    // words, including the configured fee, not the fee observed at swap time.
    ensure!(
        (0..=1_000_000).contains(&c.fee) || c.fee == 0x800000,
        "invalid V4 fee"
    );
    ensure!(
        (1..=32_767).contains(&c.tick_spacing),
        "invalid V4 tick spacing"
    );
    let mut key = [[0u8; 32]; 5];
    key[0][12..].copy_from_slice(&token0);
    key[1][12..].copy_from_slice(&token1);
    key[2][24..].copy_from_slice(&c.fee.to_be_bytes());
    key[3][24..].copy_from_slice(&c.tick_spacing.to_be_bytes());
    key[4][12..].copy_from_slice(&bytes::<20>(&c.hooks)?);
    let mut hash = Keccak::v256();
    hash.update(key.as_flattened());
    let mut id = [0; 32];
    hash.finalize(&mut id);
    ensure!(
        bytes::<32>(&c.pool)? == id,
        "V4 pool ID does not match PoolKey"
    );
    Ok(())
}

// Compare canonical decimal magnitudes by length and then lexicographically.
// This also handles the absolute value of a signed minimum without overflow.
const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";
const I256_MAX: &str =
    "57896044618658097711785492504343953926634992332820282019728792003956564819967";
const I256_MIN_ABS: &str =
    "57896044618658097711785492504343953926634992332820282019728792003956564819968";
const I128_MAX: &str = "170141183460469231731687303715884105727";
const I128_MIN_ABS: &str = "170141183460469231731687303715884105728";

fn check_digits(text: &str, max: &str) -> Result<()> {
    ensure!(
        !text.is_empty()
            && (text.len(), text) <= (max.len(), max)
            && (text == "0" || !text.starts_with('0'))
            && text.bytes().all(|b| b.is_ascii_digit()),
        "invalid or out-of-range raw swap amount"
    );
    Ok(())
}

pub(super) fn directional(input: &str, output: &str) -> Result<bool> {
    check_digits(input, U256_MAX)?;
    check_digits(output, U256_MAX)?;
    Ok(input != "0" && output != "0")
}

/// Metric reports the signed pool balance deltas in the second word.
/// The high half is token0. Only this terminal event represents a trade.
pub(super) fn metric_deltas(packed: &str) -> Result<Amounts> {
    check_digits(packed, U256_MAX)?;
    let raw = packed.parse::<num_bigint::BigUint>()?.to_bytes_be();
    let mut word = [0; 32];
    word[32 - raw.len()..].copy_from_slice(&raw);
    Ok(Amounts::Signed {
        amount0: i128::from_be_bytes(word[..16].try_into()?).to_string(),
        amount1: i128::from_be_bytes(word[16..].try_into()?).to_string(),
    })
}

/// Liquidity Book packs X in the low half and Y in the high half.
/// The decoded bytes32 hex string is big endian.
pub(super) fn unpack(packed: &str) -> Result<(String, String)> {
    let data = bytes::<32>(packed)?;
    let (high, low) = data.split_at(16);
    Ok((
        u128::from_be_bytes(low.try_into()?).to_string(),
        u128::from_be_bytes(high.try_into()?).to_string(),
    ))
}

fn signed<'a>(text: &'a str, max: &str, min_abs: &str) -> Result<(bool, &'a str)> {
    if let Some(digits) = text.strip_prefix('-') {
        check_digits(digits, min_abs)?;
        ensure!(digits != "0", "negative zero in raw swap amount");
        Ok((true, digits))
    } else {
        check_digits(text, max)?;
        Ok((false, text))
    }
}

/// Return (token0 is input, raw input, raw output). A well-formed log with
/// no unique input and opposite output is not a directional swap.
pub(super) fn normalize(family: Family, a: &Amounts) -> Result<Option<(bool, String, String)>> {
    match (family, a) {
        (
            Family::V1
            | Family::V2
            | Family::DyorV2
            | Family::RingV2
            | Family::Dyorpump
            | Family::Eulerswap
            | Family::Aerodrome
            | Family::Velodrome
            | Family::Traderjoe
            | Family::Fluid
            | Family::MaverickV2,
            Amounts::Unsigned {
                in0,
                in1,
                out0,
                out1,
            },
        ) => {
            for amount in [in0, in1, out0, out1] {
                check_digits(amount, U256_MAX)?;
            }
            Ok(match (in0 != "0", in1 != "0", out0 != "0", out1 != "0") {
                (true, false, false, true) => Some((true, in0.clone(), out1.clone())),
                (false, true, true, false) => Some((false, in1.clone(), out0.clone())),
                _ => None,
            })
        }
        (
            Family::V3
            | Family::Metric
            | Family::SupernovaAlgebra
            | Family::Algebra
            | Family::PancakeswapV3
            | Family::VelodromeSlipstream
            | Family::AeroSlipstream
            | Family::AerodromeSlipstream
            | Family::KyberElastic
            | Family::V4
            | Family::Erc4626Hook,
            Amounts::Signed { amount0, amount1 },
        ) => {
            // V3 and Kyber report pool balance changes. V4 reports the swapper's
            // delta before afterSwap hooks, so its input is negative.
            let (max, min_abs) = if family.managed() {
                (I128_MAX, I128_MIN_ABS)
            } else {
                (I256_MAX, I256_MIN_ABS)
            };
            let (negative0, a0) = signed(amount0, max, min_abs)?;
            let (negative1, a1) = signed(amount1, max, min_abs)?;
            Ok(if a0 == "0" || a1 == "0" || negative0 == negative1 {
                None
            } else if negative0 == (family == Family::V4) {
                Some((true, a0.to_owned(), a1.to_owned()))
            } else {
                Some((false, a1.to_owned(), a0.to_owned()))
            })
        }
        _ => bail!("swap amounts do not match the event family"),
    }
}

/// Match dex.swaps.v1's user convention. Either address may be a router.
pub(super) fn user<'a>(family: Family, tx_from: &'a str, sender: &'a str) -> &'a str {
    match family {
        Family::V1
        | Family::V2
        | Family::V3
        | Family::PancakeswapV3
        | Family::V4
        | Family::Balancer
        | Family::DyorV2
        | Family::RingV2
        | Family::Dyorpump
        | Family::VelodromeSlipstream
        | Family::AeroSlipstream
        | Family::AerodromeSlipstream
        | Family::Eulerswap
        | Family::Metric
        | Family::SupernovaAlgebra
        | Family::Algebra
        | Family::CurveCryptoNg
        | Family::BalancerV1
        | Family::BalancerV2
        | Family::DodoV2
        | Family::Fluid
        | Family::MaverickV2
        | Family::Erc4626Hook => tx_from,
        _ => sender,
    }
}
