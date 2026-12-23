//! Core projections over one reconstructed, finalized Raw v1 block.
//! SVM positions index the compact block. Restore the Raw positions at the
//! output boundary, including any gaps left by standalone votes.
use super::{RawBlock, Rows};
use anyhow::{ensure, Context, Result};
use common::invocation::{prove, InstructionPosition, InvocationOutcome};
use dex_pools::solana::{base58::encode, pb::sf::solana::r#type::v1 as sol};
use serde_json::{json, Value};
use solana_program::pubkey::Pubkey;
use spl_transfers::{AccountBasis, AccountIdentity, Coverage, OperationKind};
use std::collections::BTreeMap;
use svm_proto::pb::solana::native::token::v1::instruction::Instruction;

spl_transfers::block_view_buffa!(fn view, sol);

const ATA_PROGRAM: Pubkey = solana_program::pubkey!("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");

pub(super) fn project(input: &RawBlock) -> Result<Rows> {
    let block = &input.block;
    ensure!(
        input.indices.len() == block.transactions.len()
            && input.raw_indices.len() == block.transactions.len(),
        "incomplete Raw position mapping"
    );
    // Validate the whole block before calling the invocation walker. Trace
    // only transactions with transfers and share the trace across both programs.
    let native = native_token::project(block).context("project System Program instructions")?;
    let mut traces = BTreeMap::new();
    let mut outcome = |index: u32, instruction_index, inner_instruction_index| {
        let trace = traces
            .entry(index)
            .or_insert_with(|| prove(&block.transactions[index as usize]))
            .as_ref()?;
        match trace
            .evidence
            .get(&InstructionPosition {
                instruction_index,
                inner_instruction_index,
            })?
            .outcome
        {
            InvocationOutcome::Succeeded => Some(true),
            InvocationOutcome::Failed => Some(false),
            InvocationOutcome::Unknown => None,
        }
    };
    let spl = spl_transfers::project_with_accounts(
        &view(block)?,
        Coverage {
            mint_burn: false,
            ..Coverage::ALL
        },
        |index, pos| outcome(index, pos.instruction_index, pos.inner_instruction_index),
    )
    .context("project SPL transfers")?;

    let mut native_balances = Vec::new();
    let mut spl_balances = Vec::new();
    let mut transactions = Vec::with_capacity(block.transactions.len());
    for (i, tx) in block.transactions.iter().enumerate() {
        let base = json!({
            "block_num":input.block_num, "block_id":block.blockhash, "slot":block.slot,
            "timestamp":input.timestamp, "transaction_index":input.indices[i],
            "signature":encode(&tx.transaction.signatures[0]),
            "transaction_success":tx.is_successful()
        });
        balances(tx, &base, &mut native_balances, &mut spl_balances)
            .with_context(|| format!("balance observations in transaction {}", input.indices[i]))?;
        transactions.push(base);
    }

    let transfer = |index: u32, outer, inner| -> Result<Value> {
        let i = index as usize;
        let mut row = transactions[i].clone();
        let raw = input.raw_indices[i]
            .get(&(outer, inner))
            .context("missing Raw instruction position for transfer")?;
        row["raw_instruction_index"] = (*raw).into();
        row["instruction_index"] = outer.into();
        row["inner_instruction_index"] = inner.into();
        Ok(row)
    };
    let mut native_transfers = Vec::with_capacity(native.operations.len());
    for op in native.operations {
        let (outer, inner) = (op.instruction_index, op.inner_instruction_index);
        let mut row = transfer(op.transaction_index, outer, inner)?;
        let (kind, source, destination, amount) = match op
            .instruction
            .instruction
            .context("missing System Program instruction")?
        {
            Instruction::Transfer(x) => ("Transfer", x.source, x.destination, x.lamports),
            Instruction::TransferWithSeed(x) => {
                ("TransferWithSeed", x.source, x.destination, x.lamports)
            }
            Instruction::CreateAccount(x) => ("CreateAccount", x.source, x.new_account, x.lamports),
            Instruction::CreateAccountWithSeed(x) => {
                ("CreateAccountWithSeed", x.source, x.new_account, x.lamports)
            }
            Instruction::WithdrawNonceAccount(x) => (
                "WithdrawNonceAccount",
                x.nonce_account,
                x.destination,
                x.lamports,
            ),
        };
        // The System projector flattens missing height to zero. Copy the
        // nullable height from the original inner instruction instead.
        let height = inner.and_then(|i| {
            op.transaction
                .meta
                .inner_instructions
                .iter()
                .find(|group| group.index == outer)?
                .instructions
                .get(i as usize)?
                .stack_height
        });
        row["stack_height"] = height.into();
        row["program_id"] = encode(op.instruction.program_id).into();
        row["kind"] = kind.into();
        row["transfer_success"] = outcome(op.transaction_index, outer, inner).into();
        row["source_account"] = encode(source).into();
        row["destination_account"] = encode(destination).into();
        row["amount"] = amount.into();
        native_transfers.push(row);
    }
    let mut spl_transfers = Vec::with_capacity(spl.operations.len());
    for resolved in spl.operations {
        let op = resolved.operation;
        let kind = match op.kind {
            OperationKind::Transfer => "Transfer",
            OperationKind::TransferChecked => "TransferChecked",
            _ => anyhow::bail!("unexpected non-transfer SPL operation"),
        };
        let mut row = transfer(
            op.transaction_index,
            op.instruction_index,
            op.inner_instruction_index,
        )?;
        let program = op.program.program_id();
        row["stack_height"] = op.stack_height.into();
        row["program_id"] = encode(program).into();
        row["kind"] = kind.into();
        row["transfer_success"] = resolved.succeeded.into();
        row["authority"] = encode(op.authority).into();
        row["amount"] = op.amount.into();
        row["mint"] = op.mint.map(encode).into();
        row["decimals"] = op.decimals.into();
        endpoint(
            &mut row,
            "source",
            &program,
            op.source.context("missing transfer source")?,
            resolved.source,
        );
        endpoint(
            &mut row,
            "destination",
            &program,
            op.destination.context("missing transfer destination")?,
            resolved.destination,
        );
        spl_transfers.push(row);
    }
    Ok(Rows::from([
        ("native_balances", native_balances),
        ("spl_balances", spl_balances),
        ("native_transfers", native_transfers),
        ("spl_transfers", spl_transfers),
    ]))
}

fn endpoint(
    row: &mut Value,
    side: &str,
    program: &[u8; 32],
    account: [u8; 32],
    identity: Option<AccountIdentity>,
) {
    let ata = identity.and_then(|id| {
        Pubkey::try_find_program_address(&[&id.owner, program, &id.mint], &ATA_PROGRAM)
            .map(|(address, _)| address.to_bytes() == account)
    });
    let basis = identity.map(|id| match id.basis {
        AccountBasis::Snapshot => "snapshot",
        AccountBasis::Initialization { .. } => "initialize_account",
    });
    row[format!("{side}_account")] = encode(account).into();
    row[format!("{side}_mint")] = identity.map(|id| encode(id.mint)).into();
    row[format!("{side}_owner")] = identity.map(|id| encode(id.owner)).into();
    row[format!("{side}_ata")] = ata.into();
    row[format!("{side}_basis")] = basis.into();
}

fn balances(
    tx: &sol::ConfirmedTransaction,
    base: &Value,
    native: &mut Vec<Value>,
    spl: &mut Vec<Value>,
) -> Result<()> {
    let meta = &tx.meta;
    // The SDK orders static then loaded writable then loaded readonly keys.
    // Check even failed transactions, which the transfer validators skip.
    let keys = tx.resolved_accounts();
    let account = |i: usize| -> Result<Value> {
        let key = keys.get(i).context("balance account index out of bounds")?;
        ensure!(key.len() == 32, "invalid balance account address");
        let mut row = base.clone();
        row["account_index"] = i.into();
        row["account"] = encode(key).into();
        Ok(row)
    };
    for i in 0..meta.pre_balances.len().max(meta.post_balances.len()) {
        let mut row = account(i)?;
        row["pre_amount"] = meta.pre_balances.get(i).copied().into();
        row["post_amount"] = meta.post_balances.get(i).copied().into();
        native.push(row);
    }
    // An account can change mint during this transaction. Pair observations
    // by (index, mint), separately recording each side's metadata.
    let mut by_key = BTreeMap::new();
    for (side, observations) in [&meta.pre_token_balances, &meta.post_token_balances]
        .into_iter()
        .enumerate()
    {
        for token in observations {
            ensure!(!token.mint.is_empty(), "missing token balance mint");
            let pair = by_key
                .entry((token.account_index, &token.mint))
                .or_insert([None; 2]);
            ensure!(
                pair[side].replace(token).is_none(),
                "duplicate token balance observation"
            );
        }
    }
    for ((index, mint), pair) in by_key {
        let mut row = account(index as usize)?;
        row["mint"] = mint.as_str().into();
        for (side, obs) in ["pre", "post"].into_iter().zip(pair) {
            let owner = obs.map(|v| v.owner.as_str()).filter(|s| !s.is_empty());
            let program = obs.map(|v| v.program_id.as_str()).filter(|s| !s.is_empty());
            let amount = obs
                .and_then(|v| v.ui_token_amount.as_option())
                .filter(|v| !v.amount.is_empty());
            let units = amount
                .map(|v| -> Result<u64> {
                    ensure!(
                        v.amount.bytes().all(|b| b.is_ascii_digit()),
                        "invalid SPL base units"
                    );
                    v.amount.parse().context("SPL base units overflow u64")
                })
                .transpose()?;
            row[format!("{side}_owner")] = owner.into();
            row[format!("{side}_program_id")] = program.into();
            row[format!("{side}_amount")] = units.into();
            row[format!("{side}_decimals")] = amount.map(|v| v.decimals).into();
        }
        spl.push(row);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use spl_transfers::TOKEN_2022_PROGRAM_ID as TOKEN;

    fn input(
        keys: Vec<Vec<u8>>,
        instruction: sol::CompiledInstruction,
        meta: sol::TransactionStatusMeta,
    ) -> RawBlock {
        let message = sol::Message {
            header: sol::MessageHeader {
                num_required_signatures: 1,
                ..Default::default()
            }
            .into(),
            account_keys: keys,
            instructions: vec![instruction],
            ..Default::default()
        };
        let tx = sol::ConfirmedTransaction {
            transaction: sol::Transaction {
                signatures: vec![vec![7; 64]],
                message: message.into(),
            }
            .into(),
            meta: meta.into(),
        };
        RawBlock {
            block: sol::Block {
                slot: 101,
                parent_slot: 99,
                blockhash: encode([5; 32]),
                previous_blockhash: encode([4; 32]),
                transactions: vec![tx],
                ..Default::default()
            },
            indices: vec![17],
            raw_indices: vec![BTreeMap::from([((0, None), 0)])],
            block_num: 101,
            timestamp: None,
            date: "2026-12-19".into(),
        }
    }

    fn balance(index: u32, mint: u8, units: &str) -> sol::TokenBalance {
        sol::TokenBalance {
            account_index: index,
            mint: encode([mint; 32]),
            program_id: encode(TOKEN),
            owner: encode([8; 32]),
            ui_token_amount: sol::UiTokenAmount {
                amount: units.into(),
                decimals: 6,
                ..Default::default()
            }
            .into(),
        }
    }

    #[test]
    fn failed_transactions_preserve_loaded_accounts_and_both_sides_of_a_mint_change() {
        let meta = sol::TransactionStatusMeta {
            err: sol::TransactionError { err: vec![1] }.into(),
            loaded_writable_addresses: vec![vec![2; 32]],
            loaded_readonly_addresses: vec![vec![3; 32]],
            pre_balances: vec![9, 0, u64::MAX, 42],
            post_balances: vec![4, 0, 0],
            pre_token_balances: vec![balance(2, 4, "0")],
            post_token_balances: vec![balance(2, 5, &u64::MAX.to_string())],
            ..Default::default()
        };
        let tx = input(
            vec![vec![1; 32], TOKEN.to_vec()],
            sol::CompiledInstruction {
                program_id_index: 1,
                accounts: vec![2, 3, 0],
                data: vec![3; 9],
            },
            meta,
        );
        let rows = project(&tx).unwrap();
        assert!(rows["spl_transfers"].is_empty());
        let native = &rows["native_balances"];
        assert_eq!(native.len(), 4);
        assert_eq!(native[0]["transaction_success"], false);
        assert_eq!(native[0]["transaction_index"], 17);
        assert_eq!(native[2]["pre_amount"], u64::MAX);
        assert_eq!(native[2]["post_amount"], 0);
        assert_eq!(native[2]["account"], encode([2; 32]));
        assert_eq!(native[3]["account"], encode([3; 32]));
        assert!(native[3]["post_amount"].is_null());
        let spl = &rows["spl_balances"];
        assert_eq!(spl.len(), 2);
        let pre = spl.iter().find(|r| r["mint"] == encode([4; 32])).unwrap();
        let post = spl.iter().find(|r| r["mint"] == encode([5; 32])).unwrap();
        assert_eq!(pre["pre_amount"], 0);
        assert!(pre["post_amount"].is_null());
        assert!(post["pre_owner"].is_null());
        assert_eq!(post["post_amount"], u64::MAX);
        assert_eq!(post["post_decimals"], 6);
    }

    #[test]
    fn reject_duplicate_or_invalid_balances_and_preserve_unknowns() {
        let mut tx = input(
            vec![vec![1; 32]],
            sol::CompiledInstruction::default(),
            sol::TransactionStatusMeta::default(),
        );
        for invalid in ["+1", "18446744073709551616", "1.0"] {
            tx.block.transactions[0]
                .meta
                .as_option_mut()
                .unwrap()
                .pre_token_balances = vec![balance(0, 5, invalid)];
            assert!(project(&tx).is_err());
        }
        tx.block.transactions[0]
            .meta
            .as_option_mut()
            .unwrap()
            .pre_token_balances = vec![balance(0, 5, "1"); 2];
        assert!(project(&tx).is_err());
        tx.block.transactions[0]
            .meta
            .as_option_mut()
            .unwrap()
            .pre_token_balances = vec![balance(0, 5, "")];
        let rows = project(&tx).unwrap();
        let row = &rows["spl_balances"][0];
        assert!(row["pre_amount"].is_null() && row["pre_decimals"].is_null());
        tx.block.transactions[0]
            .meta
            .as_option_mut()
            .unwrap()
            .pre_balances = vec![1, 2];
        assert!(project(&tx).is_err());
    }

    #[test]
    fn transfer_checked_needs_invocation_proof_for_token_2022_ownership() {
        let program = encode(TOKEN);
        let ata = Pubkey::find_program_address(&[&[8; 32], &TOKEN, &[4; 32]], &ATA_PROGRAM).0;
        let mut tx = input(
            vec![
                vec![7; 32],
                ata.to_bytes().to_vec(),
                vec![4; 32],
                vec![3; 32],
                TOKEN.to_vec(),
            ],
            sol::CompiledInstruction {
                program_id_index: 4,
                accounts: vec![1, 2, 3, 0],
                data: vec![12, 0, 0, 0, 0, 0, 0, 0, 0, 6],
            },
            sol::TransactionStatusMeta {
                pre_token_balances: vec![balance(1, 4, "10"), balance(3, 4, "0")],
                log_messages: vec![
                    format!("Program {program} invoke [1]"),
                    format!("Program {program} success"),
                ],
                ..Default::default()
            },
        );
        let rows = project(&tx).unwrap();
        let row = &rows["spl_transfers"][0];
        assert_eq!(row["transfer_success"], true);
        assert_eq!(row["amount"], 0);
        assert_eq!(row["kind"], "TransferChecked");
        assert_eq!(row["authority"], encode([7; 32]));
        assert_eq!(row["source_owner"], encode([8; 32]));
        assert_eq!(row["source_ata"], true);
        assert_eq!(row["destination_ata"], false);
        assert_eq!(row["source_basis"], "snapshot");
        tx.block.transactions[0]
            .meta
            .as_option_mut()
            .unwrap()
            .log_messages
            .push("Log truncated".into());
        let rows = project(&tx).unwrap();
        let row = &rows["spl_transfers"][0];
        assert!(row["transfer_success"].is_null());
        assert!(row["source_ata"].is_null() && row["destination_owner"].is_null());
        assert_eq!(row["mint"], encode([4; 32]));
    }

    #[test]
    fn caught_inner_system_failure_is_a_candidate_only() {
        let outer = encode([9; 32]);
        let system = encode([0; 32]);
        let mut tx = input(
            vec![vec![9; 32], vec![0; 32], vec![1; 32], vec![2; 32]],
            sol::CompiledInstruction::default(),
            sol::TransactionStatusMeta {
                inner_instructions: vec![sol::InnerInstructions {
                    index: 0,
                    instructions: vec![sol::InnerInstruction {
                        program_id_index: 1,
                        accounts: vec![2, 3],
                        data: vec![2, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0],
                        stack_height: Some(2),
                    }],
                }],
                log_messages: vec![
                    format!("Program {outer} invoke [1]"),
                    format!("Program {system} invoke [2]"),
                    format!("Program {system} failed: insufficient funds"),
                    format!("Program {outer} success"),
                ],
                ..Default::default()
            },
        );
        tx.raw_indices[0].insert((0, Some(0)), 1);
        let rows = project(&tx).unwrap();
        let row = &rows["native_transfers"][0];
        assert_eq!(row["amount"], 42);
        assert_eq!(row["transfer_success"], false);
        assert_eq!(row["transaction_success"], true);
        assert_eq!(row["raw_instruction_index"], 1);
        assert_eq!(row["inner_instruction_index"], 0);
        assert_eq!(row["stack_height"], 2);
    }
}
