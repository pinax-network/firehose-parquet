//! Raw v2 persistence rules, revision 1. A verdict describes an observation,
//! including no-ops. It never controls whether the observation is written.
//!
//! Based on TransactionTrace.status in proto/ethereum.proto and the rules in
//! pinax-network/substreams-evm-balances at 2e30091 (common/persist and
//! native/balances). Where a balance reducer would reject insufficient
//! evidence, the raw table retains the row with a null verdict.

use super::proto::eth::{
    self, balance_change::Reason, transaction_trace::Type, TransactionTraceStatus,
};
use std::{collections::HashSet, ptr};

/// Precompute the exceptional effects once per transaction. Records are
/// identified by reference into the original frame, never by tracer index or
/// ordinal alone. Both can repeat.
pub(super) struct Persistence<'a>(Rule<'a>);

enum Rule<'a> {
    Frame,
    Failed(Failed<'a>),
    Unknown,
}

struct Failed<'a> {
    tx: &'a eth::TransactionTrace,
    root: &'a eth::Call,
    sender_nonce: Option<&'a eth::NonceChange>,
    authorities: HashSet<&'a [u8]>,
    execution_begin: Option<u64>,
    mint: Option<&'a eth::BalanceChange>,
}

impl<'a> Persistence<'a> {
    pub(super) fn new(tx: &'a eth::TransactionTrace) -> Self {
        use TransactionTraceStatus::{Failed as Failure, Reverted, Succeeded};
        let status = TransactionTraceStatus::try_from(tx.status);
        let kind = Type::try_from(tx.r#type);
        Self(match (status, kind, tx.calls.first()) {
            // Account abstraction commits the completed phases even if a
            // subsequent phase fails. The producer marks the undone frames.
            (Ok(Succeeded), _, _)
            | (Ok(Failure | Reverted), Ok(Type::TrxTypeAccountAbstraction), _) => Rule::Frame,
            (Ok(Failure | Reverted), Ok(_), Some(root)) => Rule::Failed(Failed::new(tx, root)),
            _ => Rule::Unknown,
        })
    }

    fn classify(
        &self,
        call: &eth::Call,
        failed_root: impl FnOnce(&Failed<'_>) -> Option<bool>,
    ) -> Option<bool> {
        match &self.0 {
            Rule::Frame => Some(!call.state_reverted),
            Rule::Failed(failed) if ptr::eq(call, failed.root) => failed_root(failed),
            Rule::Failed(_) => Some(false),
            Rule::Unknown => None,
        }
    }

    pub(super) fn storage(&self, call: &eth::Call) -> Option<bool> {
        self.classify(call, |_| Some(false))
    }

    pub(super) fn balance(&self, call: &eth::Call, change: &eth::BalanceChange) -> Option<bool> {
        self.classify(call, |failed| {
            match Reason::try_from(change.reason).ok()? {
                Reason::GasBuy | Reason::GasRefund | Reason::RewardTransactionFee => Some(true),
                Reason::RewardBlobFee if failed.tx.r#type == Type::TrxTypeBlob as i32 => Some(true),
                Reason::IncreaseMint if failed.mint.is_some_and(|mint| ptr::eq(mint, change)) => {
                    Some(true)
                }
                // A transfer or burn *outside* execution could settle a fee.
                Reason::Transfer
                | Reason::TouchAccount
                | Reason::SuicideRefund
                | Reason::CallBalanceOverride
                | Reason::SuicideWithdraw
                | Reason::Burn
                    if failed.in_execution(change.ordinal) =>
                {
                    Some(false)
                }
                _ => None,
            }
        })
    }

    pub(super) fn nonce(&self, call: &eth::Call, change: &eth::NonceChange) -> Option<bool> {
        self.classify(call, |failed| {
            if failed.sender_nonce.is_none() && is_sender_increment(failed.tx, change) {
                // Two candidates at the same first ordinal. Do not pick the
                // first array element or confuse it with self-authorization.
                return None;
            }
            if failed
                .sender_nonce
                .is_some_and(|sender| ptr::eq(sender, change))
            {
                return Some(true);
            }
            failed.authorization(&change.address, change.ordinal)
        })
    }

    pub(super) fn code(&self, call: &eth::Call, change: &eth::CodeChange) -> Option<bool> {
        self.classify(call, |failed| {
            failed.authorization(&change.address, change.ordinal)
        })
    }

    pub(super) fn creation(&self, call: &eth::Call, change: &eth::AccountCreation) -> Option<bool> {
        self.classify(call, |failed| {
            if failed.authorities.contains(change.account.as_ref()) {
                return failed.authorization(&change.account, change.ordinal);
            }
            // Some historical tracers also emit fee-pool creation outside
            // execution. A reverted frame alone cannot classify that record.
            failed.in_execution(change.ordinal).then_some(false)
        })
    }
}

fn is_sender_increment(tx: &eth::TransactionTrace, change: &eth::NonceChange) -> bool {
    change.ordinal > 0
        && !tx.from.is_empty()
        && change.address == tx.from
        && change.old_value == tx.nonce
        && tx.nonce.checked_add(1) == Some(change.new_value)
}

impl<'a> Failed<'a> {
    fn new(tx: &'a eth::TransactionTrace, root: &'a eth::Call) -> Self {
        let candidates = root
            .nonce_changes
            .iter()
            .filter(|n| is_sender_increment(tx, n));
        let sender_nonce = candidates
            .clone()
            .min_by_key(|n| n.ordinal)
            .filter(|first| {
                !candidates
                    .into_iter()
                    .any(|other| !ptr::eq(other, *first) && other.ordinal == first.ordinal)
            });
        let mut authorities = HashSet::new();
        if tx.r#type == Type::TrxTypeSetCode as i32 {
            authorities.extend(
                tx.set_code_authorizations
                    .iter()
                    .filter(|a| !a.discarded)
                    .filter_map(|a| a.authority.as_deref())
                    .filter(|a| !a.is_empty()),
            );
        }
        let execution_begin = match root.begin_ordinal {
            0 if authorities.is_empty() => None,
            0 => sender_nonce.and_then(|sender| recovered_begin(tx, root, sender, &authorities)),
            begin => Some(begin),
        };
        Self {
            tx,
            root,
            sender_nonce,
            authorities,
            execution_begin,
            mint: deposit_mint(tx, root),
        }
    }

    fn authorization(&self, address: &[u8], ordinal: u64) -> Option<bool> {
        if ordinal == 0 || !self.authorities.contains(address) {
            return Some(false);
        }
        Some(ordinal < self.execution_begin?)
    }

    fn in_execution(&self, ordinal: u64) -> bool {
        // Ordinal zero is also used for reverted execution records.
        (ordinal == 0 || ordinal >= self.root.begin_ordinal)
            && (ordinal <= self.root.end_ordinal
                || (self.root.end_ordinal == 0 && self.tx.end_ordinal == 0))
    }
}

/// Only a unique, positive, pre-execution credit of the sender of an OP
/// deposit is known to survive failure. The subsequent transfer is reverted.
fn deposit_mint<'a>(
    tx: &eth::TransactionTrace,
    root: &'a eth::Call,
) -> Option<&'a eth::BalanceChange> {
    if tx.r#type != Type::TrxTypeOptimismDeposit as i32 || root.depth != 0 {
        return None;
    }
    fn amount(value: &Option<eth::BigInt>) -> Option<[u8; 32]> {
        let bytes = value.as_ref().map_or(&[][..], |v| &v.bytes);
        let mut word = [0u8; 32];
        word[32usize.checked_sub(bytes.len())?..].copy_from_slice(bytes);
        Some(word)
    }
    let mut mints = root
        .balance_changes
        .iter()
        .filter(|c| c.reason == Reason::IncreaseMint as i32);
    let mint = mints.next()?;
    let mut before = root
        .balance_changes
        .iter()
        .filter(|c| tx.begin_ordinal < c.ordinal && c.ordinal < root.begin_ordinal);
    (mints.next().is_none()
        && mint.address == tx.from
        && ptr::eq(before.next()?, mint)
        && before.next().is_none()
        && amount(&mint.new_value)? > amount(&mint.old_value)?)
    .then_some(mint)
}

/// Some v3 producers mark the root begin as zero. Infer its missing ordinal
/// only for the exact contiguous EIP-7702 prefix, with a vacant boundary.
/// Walk the sorted lists once, including repeated authorities and code clears.
#[allow(deprecated)] // Account creations occur on v3 traces.
fn recovered_begin(
    tx: &eth::TransactionTrace,
    root: &eth::Call,
    sender: &eth::NonceChange,
    authorities: &HashSet<&[u8]>,
) -> Option<u64> {
    let mut next = sender.ordinal.checked_add(1)?;
    let mut nonces: Vec<_> = root
        .nonce_changes
        .iter()
        .filter(|c| {
            c.ordinal > 0 && !ptr::eq(*c, sender) && authorities.contains(c.address.as_ref())
        })
        .collect();
    let mut codes: Vec<_> = root
        .code_changes
        .iter()
        .filter(|c| c.ordinal > 0 && authorities.contains(c.address.as_ref()))
        .collect();
    let mut creations: Vec<_> = root
        .account_creations
        .iter()
        .filter(|c| c.ordinal >= next)
        .collect();
    nonces.sort_unstable_by_key(|c| c.ordinal);
    codes.sort_unstable_by_key(|c| c.ordinal);
    creations.sort_unstable_by_key(|c| c.ordinal);
    let mut nonces = nonces.into_iter();
    let mut codes = codes.into_iter();
    let mut creations = creations.into_iter().peekable();
    for auth in tx
        .set_code_authorizations
        .iter()
        .filter(|auth| !auth.discarded)
    {
        let Some(authority) = auth.authority.as_deref().filter(|a| !a.is_empty()) else {
            continue;
        };
        if creations.peek().is_some_and(|c| c.ordinal == next) {
            while let Some(creation) = creations.next_if(|c| c.ordinal == next) {
                if auth.nonce != 0 || creation.account != authority {
                    return None;
                }
            }
            next = next.checked_add(1)?;
        }
        let nonce = nonces.next()?;
        let code = codes.next()?;
        if nonce.ordinal != next
            || nonce.address != authority
            || nonce.old_value != auth.nonce
            || nonce.new_value != auth.nonce.checked_add(1)?
            || code.ordinal != next.checked_add(1)?
            || code.address != authority
            || auth.address.len() != 20
        {
            return None;
        }
        let matches_delegation = if auth.address.iter().all(|&b| b == 0) {
            code.new_code.is_empty()
        } else {
            code.new_code.strip_prefix(&[0xef, 0x01, 0x00]) == Some(auth.address.as_ref())
        };
        if !matches_delegation {
            return None;
        }
        next = next.checked_add(2)?;
    }
    if nonces.next().is_some_and(|c| c.ordinal < next)
        || codes.next().is_some_and(|c| c.ordinal < next)
        || creations.next().is_some_and(|c| c.ordinal < next)
        || next >= root.end_ordinal
        || next == tx.begin_ordinal
        || next == tx.end_ordinal
    {
        return None;
    }
    let occupied = tx.calls.iter().any(|c| {
        c.begin_ordinal == next
            || c.end_ordinal == next
            || c.logs.iter().any(|v| v.ordinal == next)
            || c.storage_changes.iter().any(|v| v.ordinal == next)
            || c.nonce_changes.iter().any(|v| v.ordinal == next)
            || c.code_changes.iter().any(|v| v.ordinal == next)
            || c.balance_changes.iter().any(|v| v.ordinal == next)
            || c.gas_changes.iter().any(|v| v.ordinal == next)
            || c.account_creations.iter().any(|v| v.ordinal == next)
    });
    (!occupied).then_some(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(kind: Type, root: eth::Call) -> eth::TransactionTrace {
        eth::TransactionTrace {
            status: TransactionTraceStatus::Reverted as i32,
            from: vec![0xa; 20].into(),
            nonce: 7,
            r#type: kind as i32,
            calls: vec![eth::Call {
                state_reverted: true,
                ..root
            }],
            ..Default::default()
        }
    }

    fn balance(reason: Reason, ordinal: u64) -> eth::BalanceChange {
        eth::BalanceChange {
            reason: reason as i32,
            address: vec![0xa; 20].into(),
            new_value: Some(eth::BigInt {
                bytes: vec![1].into(),
            }),
            ordinal,
            ..Default::default()
        }
    }

    #[test]
    fn failed_blob_fee_persists_only_in_root_of_blob_transaction() {
        // BSC 42,357,369 transaction 122. The pool's next opening balance
        // at ordinal 7,583 includes this 131,072 wei credit.
        let fee = eth::BalanceChange {
            old_value: Some(eth::BigInt {
                bytes: 0x50aa6186030a6au64.to_be_bytes().to_vec().into(),
            }),
            new_value: Some(eth::BigInt {
                bytes: 0x50aa6186050a6au64.to_be_bytes().to_vec().into(),
            }),
            ..balance(Reason::RewardBlobFee, 7575)
        };
        let root = eth::Call {
            balance_changes: vec![
                balance(Reason::GasBuy, 7568),
                balance(Reason::GasRefund, 7573),
                balance(Reason::RewardTransactionFee, 7574),
                fee,
            ],
            ..Default::default()
        };
        let mut tx = failed(Type::TrxTypeBlob, root);
        tx.calls.push(tx.calls[0].clone());
        let root = &tx.calls[0];
        let rules = Persistence::new(&tx);
        assert!(root
            .balance_changes
            .iter()
            .all(|c| rules.balance(root, c) == Some(true)));
        let child = &tx.calls[1];
        assert_eq!(rules.balance(child, &child.balance_changes[3]), Some(false));
        tx.r#type = Type::TrxTypeLegacy as i32;
        assert_eq!(
            Persistence::new(&tx).balance(&tx.calls[0], &tx.calls[0].balance_changes[3]),
            None
        );
    }

    #[test]
    fn only_known_deposit_mint_shape_survives_failure() {
        let mut tx = failed(
            Type::TrxTypeOptimismDeposit,
            eth::Call {
                begin_ordinal: 3,
                end_ordinal: 9,
                balance_changes: vec![
                    balance(Reason::IncreaseMint, 2),
                    balance(Reason::Transfer, 4),
                    balance(Reason::Transfer, 10),
                ],
                ..Default::default()
            },
        );
        tx.begin_ordinal = 1;
        let verdicts = |tx: &eth::TransactionTrace| {
            let rules = Persistence::new(tx);
            let root = &tx.calls[0];
            root.balance_changes
                .iter()
                .map(|c| rules.balance(root, c))
                .collect::<Vec<_>>()
        };
        assert_eq!(verdicts(&tx), [Some(true), Some(false), None]);
        tx.calls[0].balance_changes[0].address = vec![0xb; 20].into();
        assert_eq!(verdicts(&tx)[0], None);
        tx.calls[0].balance_changes[0].address = tx.from.clone();
        tx.calls[0]
            .balance_changes
            .push(balance(Reason::IncreaseMint, 2));
        assert_eq!(verdicts(&tx)[0], None);
        tx.calls[0].balance_changes.pop();
        tx.calls[0].balance_changes[0].new_value = None;
        assert_eq!(verdicts(&tx)[0], None);
    }

    fn nonce(account: u8, ordinal: u64, old_value: u64) -> eth::NonceChange {
        eth::NonceChange {
            address: vec![account; 20].into(),
            ordinal,
            old_value,
            new_value: old_value + 1,
        }
    }

    fn authorization(account: u8, nonce: u64) -> eth::SetCodeAuthorization {
        eth::SetCodeAuthorization {
            authority: Some(vec![account; 20].into()),
            nonce,
            address: vec![0; 20].into(),
            ..Default::default()
        }
    }

    fn code(account: u8, ordinal: u64) -> eth::CodeChange {
        eth::CodeChange {
            address: vec![account; 20].into(),
            ordinal,
            old_hash: vec![1; 32].into(),
            ..Default::default()
        }
    }

    #[test]
    fn duplicate_sender_increment_has_no_proven_owner() {
        let tx = failed(
            Type::TrxTypeLegacy,
            eth::Call {
                nonce_changes: vec![nonce(0xa, 2, 7), nonce(0xa, 2, 7)],
                ..Default::default()
            },
        );
        let root = &tx.calls[0];
        let rules = Persistence::new(&tx);
        for n in &root.nonce_changes {
            assert_eq!(rules.nonce(root, n), None);
        }
    }

    #[test]
    fn sender_and_authorizations_exclude_ordinal_zero_and_reverted_execution() {
        let mut tx = failed(
            Type::TrxTypeSetCode,
            eth::Call {
                begin_ordinal: 10,
                end_ordinal: 30,
                nonce_changes: vec![
                    nonce(0xb, 0, 0),
                    nonce(0xc, 1, 0),
                    nonce(0xa, 0, 8),
                    nonce(0xa, 2, 7),
                    nonce(0xa, 3, 8),
                    nonce(0xb, 5, 3),
                    nonce(0xb, 7, 4),
                    nonce(0xc, 9, 0),
                    nonce(0xa, 20, 9),
                    nonce(0xb, 0, 5),
                ],
                code_changes: vec![
                    code(0xa, 4),
                    code(0xb, 6),
                    code(0xb, 8),
                    code(0xc, 9),
                    code(0xa, 21),
                    code(0xb, 0),
                ],
                ..Default::default()
            },
        );
        tx.set_code_authorizations = vec![
            authorization(0xa, 8),
            authorization(0xb, 3),
            authorization(0xb, 4),
            eth::SetCodeAuthorization {
                discarded: true,
                ..authorization(0xc, 0)
            },
        ];
        let root = &tx.calls[0];
        let rules = Persistence::new(&tx);
        let nonces: Vec<_> = root
            .nonce_changes
            .iter()
            .filter(|c| rules.nonce(root, c).unwrap())
            .map(|c| c.ordinal)
            .collect();
        let codes: Vec<_> = root
            .code_changes
            .iter()
            .filter(|c| rules.code(root, c).unwrap())
            .map(|c| c.ordinal)
            .collect();
        assert_eq!(nonces, [2, 3, 5, 7]);
        assert_eq!(codes, [4, 6, 8]);
        assert_eq!(rules.storage(root), Some(false));
    }

    #[test]
    #[allow(deprecated)] // Account creation is part of the legacy prefix.
    fn legacy_setcode_requires_an_unoccupied_boundary() {
        let mut tx = failed(
            Type::TrxTypeSetCode,
            eth::Call {
                end_ordinal: 19,
                account_creations: vec![eth::AccountCreation {
                    account: vec![0xb; 20].into(),
                    ordinal: 3,
                }],
                nonce_changes: vec![nonce(0xa, 2, 7), nonce(0xb, 4, 0), nonce(0xb, 7, 1)],
                code_changes: vec![code(0xb, 5)],
                ..Default::default()
            },
        );
        tx.set_code_authorizations = vec![authorization(0xb, 0)];
        let root = &tx.calls[0];
        let rules = Persistence::new(&tx);
        assert_eq!(rules.creation(root, &root.account_creations[0]), Some(true));
        assert_eq!(rules.nonce(root, &root.nonce_changes[1]), Some(true));
        assert_eq!(rules.nonce(root, &root.nonce_changes[2]), Some(false));
        assert_eq!(rules.code(root, &root.code_changes[0]), Some(true));

        tx.calls[0].logs.push(eth::Log {
            ordinal: 6,
            ..Default::default()
        });
        let root = &tx.calls[0];
        let rules = Persistence::new(&tx);
        assert_eq!(rules.nonce(root, &root.nonce_changes[0]), Some(true));
        assert_eq!(rules.nonce(root, &root.nonce_changes[1]), None);
        assert_eq!(rules.code(root, &root.code_changes[0]), None);
    }

    #[test]
    fn failed_aa_keeps_committed_phases_and_unknowns_are_not_defaulted() {
        let mut tx = failed(Type::TrxTypeAccountAbstraction, eth::Call::default());
        tx.status = TransactionTraceStatus::Failed as i32;
        tx.calls[0].state_reverted = false;
        tx.calls.push(eth::Call::default());
        tx.calls.push(eth::Call {
            state_reverted: true,
            ..Default::default()
        });
        let verdicts = |tx: &eth::TransactionTrace| {
            let rules = Persistence::new(tx);
            tx.calls
                .iter()
                .map(|c| rules.storage(c))
                .collect::<Vec<_>>()
        };
        assert_eq!(verdicts(&tx), [Some(true), Some(true), Some(false)]);
        tx.r#type = 9999;
        assert_eq!(verdicts(&tx), [None, None, None]);
        tx.status = 9999;
        assert_eq!(verdicts(&tx), [None, None, None]);
    }
}
