//! Both CurveFi TokenExchange signatures index the emitting pool's coins.
//! Only the reviewed list gives those indices a meaning. Preserve its order.

use std::collections::HashSet;

use anyhow::{ensure, Result};

use super::rules::validate_address;

pub(super) fn validate(coins: &[String]) -> Result<()> {
    ensure!(coins.len() >= 2, "CurveFi requires at least two coins");
    let mut seen = HashSet::new();
    for coin in coins {
        validate_address(coin)?;
        ensure!(seen.insert(coin), "duplicate CurveFi coin");
    }
    Ok(())
}

pub(super) fn tokens<'a>(
    coins: &'a [String],
    sold: &str,
    bought: &str,
) -> Option<(&'a str, &'a str)> {
    // StableSwap uses int128 and CryptoSwap uses uint256. The decoder
    // supplies decimal strings. Never truncate an index to fit the machine.
    let coin = |id: &str| {
        if id.starts_with('+') || (id.starts_with('0') && id != "0") {
            return None;
        }
        coins.get(id.parse::<usize>().ok()?).map(String::as_str)
    };
    let input = coin(sold)?;
    let output = coin(bought)?;
    (input != output).then_some((input, output))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::testing::address;

    #[test]
    fn require_distinct_canonical_coins_in_pool_order() {
        let coins = [address(0xff), address(0), address(0x11)];
        validate(&coins).unwrap();
        assert_eq!(
            tokens(&coins, "2", "1"),
            Some((coins[2].as_str(), coins[1].as_str()))
        );
        assert!(validate(&[]).is_err());
        assert!(validate(&coins[..1]).is_err());
        assert!(validate(&[address(0), address(1), address(0)]).is_err());
        assert!(validate(&[address(1), "0x02".into()]).is_err());
        assert!(validate(&[address(1), address(0xaa).replace('a', "A")]).is_err());
    }

    #[test]
    fn require_two_different_indices_inside_the_pool() {
        let coins = [address(0), address(1)];
        for id in [
            "",
            "-1",
            "1",
            "2",
            "01",
            "+0",
            " 0",
            "0x0",
            "18446744073709551616",
        ] {
            assert_eq!(tokens(&coins, id, "1"), None, "sold_id {id}");
            assert_eq!(tokens(&coins, "1", id), None, "bought_id {id}");
        }
        assert_eq!(tokens(&[], "0", "1"), None);
    }
}
