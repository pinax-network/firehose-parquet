use super::*;
use dex_pools::{solana::pb::sf::solana::r#type::v1 as pb, Creation};

fn pos(index: u32, inner: Option<u32>) -> InstructionPosition {
    InstructionPosition {
        instruction_index: index,
        inner_instruction_index: inner,
    }
}

fn input() -> RawBlock {
    let tx = pb::ConfirmedTransaction {
        transaction: pb::Transaction {
            signatures: vec![vec![1; 64]],
            message: pb::Message {
                account_keys: vec![vec![2; 32]],
                header: pb::MessageHeader {
                    num_required_signatures: 1,
                    ..Default::default()
                }
                .into(),
                recent_blockhash: vec![8; 32],
                ..Default::default()
            }
            .into(),
        }
        .into(),
        meta: pb::TransactionStatusMeta::default().into(),
    };
    RawBlock {
        block: pb::Block {
            slot: 123,
            previous_blockhash: address([2; 32]),
            blockhash: address([3; 32]),
            transactions: vec![tx],
            ..Default::default()
        },
        indices: vec![11],
        raw_indices: vec![BTreeMap::from([((0, Some(1)), 3), ((1, Some(0)), 4)])],
        block_num: 123,
        timestamp: Some(1234567890),
        date: "1970-01-01".to_string(),
    }
}

fn observation(slot: u64) -> Observation {
    let token = |mint, native| Token {
        mint,
        is_native: native,
        decimals: native.then_some(9),
        vault: None,
        token_program: None,
    };
    Observation {
        pool: Pool {
            address: [4; 32],
            program_id: [5; 32],
            protocol: Venue::PumpfunBondingCurve,
            tokens: vec![token([6; 32], false), token(NATIVE_SOL_MINT, true)],
            creation: Creation {
                slot,
                blockhash: address([3; 32]),
                transaction_index: 0,
                signature: [1; 64],
                instruction: pos(0, Some(1)),
                evidence: EvidencePosition::Log { log_index: 3 },
                initiator: None,
            },
        },
        index: 11,
    }
}

fn trade() -> ProjectedSwap {
    ProjectedSwap {
        swap: dex_swaps::Swap {
            protocol: Protocol::Pumpfun.into(),
            program_id: vec![5; 32],
            amm_pool: vec![4; 32],
            input_mint: NATIVE_SOL_MINT.to_vec(),
            output_mint: vec![6; 32],
            input_amount: u64::MAX,
            output_amount: 2,
            ..Default::default()
        },
        kind: SwapKind::PoolExecution,
        provenance: Provenance::Instruction {
            position: pos(1, Some(0)),
            event_index: 0,
        },
        invocation_outcome: InvocationOutcome::Succeeded,
        invocation: Some(pos(1, Some(0))),
        verified_context: Some(pos(1, None)),
        aggregator_route: None,
        execution_ordinal: Some(0),
    }
}

#[test]
fn projects_all_five_tables_with_raw_keys_and_ordered_assets() {
    let raw = input();
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut registry = Registry::default();
    registry.insert(observation(123));
    let mut rows = registry.project(&raw).unwrap();
    let mut summary = trade();
    summary.kind = SwapKind::AggregatorSummary;
    summary.provenance = Provenance::Log {
        log_index: 4,
        event_index: 0,
    };
    summary.swap.protocol = Protocol::JupiterV6.into();
    summary.swap.amm_pool.clear();
    registry
        .emit_swaps(&mut rows, &tx, &[trade(), summary])
        .unwrap();
    assert_eq!(rows["swaps"].len(), 1);
    assert_eq!(rows["swap_candidates"].len(), 2);
    let swap = &rows["swaps"][0];
    let pool = &rows["pools"][0];
    assert_eq!(
        pool["assets"],
        json!([address([6; 32]), address(NATIVE_SOL_MINT)])
    );
    assert_eq!(rows["pool_assets"][1]["mint"], pool["assets"][1]);
    assert_eq!(pool["raw_instruction_index"], 3);
    assert!(pool["initiator"].is_null());
    assert_eq!(swap["transaction_index"], 11);
    assert_eq!(swap["evidence_index"], 4);
    assert_eq!(swap["context_instruction_index"], 1);
    assert_eq!(swap["creation_tx_hash"], pool["creation_tx_hash"]);
    assert_eq!(swap["input_amount"], u64::MAX);
    assert_eq!(swap["input_is_native"], true);
    assert_eq!(swap["output_is_native"], false);
    let candidates = &rows["swap_candidates"];
    assert!(candidates[0]["exclusion_reason"].is_null());
    assert_eq!(candidates[1]["exclusion_reason"], "route_or_other");
    assert!(candidates[1]["pool"].is_null());
    assert!(candidates[1]["evidence_instruction_index"].is_null());
    assert_eq!(candidates[1]["log_index"], 4);
    for table in super::super::protocols::tables() {
        for row in &rows[table.name] {
            assert_eq!(
                row.as_object().unwrap().len(),
                table.columns.len(),
                "{}",
                table.name
            );
            for column in &table.columns {
                let value = row
                    .get(column.name)
                    .unwrap_or_else(|| panic!("missing {}.{}", table.name, column.name));
                assert!(
                    column.nullable || !value.is_null(),
                    "{}.{}",
                    table.name,
                    column.name
                );
            }
        }
    }
}

#[test]
fn first_observation_by_chain_order_and_conflicts_across_dates() {
    let raw = input();
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut registry = Registry::default();
    let trade = trade();
    registry.insert(observation(123));
    registry.insert(observation(121));
    registry.insert(observation(122));
    let matched = registry.qualify(&tx, &trade, "pumpfun").unwrap();
    assert_eq!(matched.creation.pool.creation.slot, 121);
    let mut changed = observation(124);
    changed.pool.tokens.reverse();
    registry.insert(changed);
    registry.insert(observation(120));
    assert_eq!(
        registry.qualify(&tx, &trade, "pumpfun").err(),
        Some("conflicting_creation")
    );
    let rows = registry.project(&raw).unwrap();
    assert_eq!(rows["pool_creations"].len(), 1);
    assert!(!rows.contains_key("pools"));
}

#[test]
fn same_outer_instruction_never_proves_prior_completion() {
    let raw = input();
    let mut tx = Transaction::new(&raw, 0).unwrap();
    let mut registry = Registry::default();
    let mut event = trade();
    event.verified_context = Some(pos(0, Some(2)));
    registry.insert(observation(123));
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("creation_not_proven_earlier")
    );
    tx.signature = &[8; 64];
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("signature_mismatch")
    );
    tx.index = 12;
    assert!(registry.qualify(&tx, &event, "pumpfun").is_ok());
    tx.index = 10;
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("creation_not_proven_earlier")
    );
}

#[test]
fn only_verified_positive_venue_legs_match() {
    let raw = input();
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut registry = Registry::default();
    let mut event = trade();
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("no_creation_in_range")
    );
    registry.insert(observation(122));
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun_amm").err(),
        Some("wrong_protocol")
    );
    event.swap.input_mint = event.swap.output_mint.clone();
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("asset_mismatch")
    );
    event.swap.program_id = vec![99; 32];
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("wrong_program")
    );
    event.swap.amm_pool.clear();
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("missing_pool")
    );
    event.swap.input_amount = 0;
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("invalid_amount")
    );
    event.invocation_outcome = InvocationOutcome::Failed;
    assert_eq!(
        registry.qualify(&tx, &event, "pumpfun").err(),
        Some("unverified_context")
    );
}

#[test]
fn duplicate_evidence_across_protocols_fails_closed() {
    let raw = input();
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut duplicate = trade();
    duplicate.swap.protocol = Protocol::PumpfunAmm.into();
    let error = Registry::default()
        .emit_swaps(&mut Rows::new(), &tx, &[trade(), duplicate])
        .unwrap_err();
    assert!(error.to_string().contains("duplicate swap evidence"));
}

#[test]
fn raw_initializer_requires_an_actual_committed_invocation() {
    // A synthetic Raydium AMM v4 Initialize with a zero nonce and open time.
    // The exact same account list and bytes appear in both inputs.
    let program = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8";
    let token = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
    let mut raw = input();
    let message = raw.block.transactions[0]
        .transaction
        .as_option_mut()
        .unwrap()
        .message
        .as_option_mut()
        .unwrap();
    message
        .account_keys
        .push(bs58::decode(program).into_vec().unwrap());
    message
        .account_keys
        .push(bs58::decode(token).into_vec().unwrap());
    message.account_keys.extend((3u8..20).map(|i| vec![i; 32]));
    message.instructions.push(pb::CompiledInstruction {
        program_id_index: 1,
        accounts: (2..20).collect(),
        data: vec![0; 10],
    });
    raw.raw_indices[0] = BTreeMap::from([((0, None), 0)]);
    raw.block.transactions[0]
        .meta
        .as_option_mut()
        .unwrap()
        .log_messages = vec![format!("Program {program} invoke [1]")];
    let mut registry = Registry::default();
    registry.observe(&raw).unwrap();
    assert!(registry.first.is_empty());
    raw.block.transactions[0]
        .meta
        .as_option_mut()
        .unwrap()
        .log_messages
        .push(format!("Program {program} success"));
    registry.observe(&raw).unwrap();
    let rows = registry.project(&raw).unwrap();
    let pool = &rows["pools"][0];
    assert_eq!(pool["protocol"], "raydium_amm_v4");
    assert_eq!(pool["program_id"], program);
    assert_eq!(pool["pool"], address([5; 32]));
    assert_eq!(pool["assets"], json!([address([9; 32]), address([10; 32])]));
    assert_eq!(pool["transaction_index"], 11);
    assert!(pool["initiator"].is_null());

    // Preserve the same account roles and a separate sponsor. Make the
    // initializer's user wallet a required signer in the message.
    let transaction = raw.block.transactions[0]
        .transaction
        .as_option_mut()
        .unwrap();
    transaction.signatures.push(vec![8; 64]);
    let msg = transaction.message.as_option_mut().unwrap();
    msg.account_keys.swap(1, 19);
    msg.header.as_option_mut().unwrap().num_required_signatures = 2;
    msg.instructions[0].program_id_index = 19;
    msg.instructions[0].accounts[17] = 1;
    let mut registry = Registry::default();
    registry.observe(&raw).unwrap();
    let rows = registry.project(&raw).unwrap();
    for table in ["pool_creations", "pools"] {
        assert_eq!(rows[table][0]["initiator"], address([19; 32]));
        assert_eq!(rows[table][0]["fee_payer"], address([2; 32]));
    }
}

fn balance(mint: [u8; 32], program: [u8; 32], decimals: u32) -> pb::TokenBalance {
    pb::TokenBalance {
        mint: address(mint),
        program_id: address(program),
        ui_token_amount: pb::UiTokenAmount {
            amount: "0".into(),
            decimals,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

#[test]
fn swap_scale_follows_mint_direction_without_rewriting_the_pool() {
    let mut raw = input();
    let program = spl_transfers::TOKEN_2022_PROGRAM_ID;
    let meta = raw.block.transactions[0].meta.as_option_mut().unwrap();
    meta.pre_token_balances = vec![balance([6; 32], program, 0)];
    meta.post_token_balances = meta.pre_token_balances.clone();
    let mut first = observation(123);
    first.pool.tokens[0].token_program = Some(program);
    let mut registry = Registry::default();
    registry.insert(first);
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut rows = registry.project(&raw).unwrap();
    let mut reversed = trade();
    reversed.provenance = Provenance::Log {
        log_index: 0,
        event_index: 0,
    };
    std::mem::swap(
        &mut reversed.swap.input_mint,
        &mut reversed.swap.output_mint,
    );
    registry
        .emit_swaps(&mut rows, &tx, &[trade(), reversed])
        .unwrap();
    assert!(rows["pool_assets"][0]["decimals"].is_null());
    for (side, leg) in [("input", 1), ("output", 0)] {
        let row = &rows["swaps"][leg];
        assert_eq!(row[format!("{side}_decimals")], 0);
        assert_eq!(
            row[format!("{side}_decimals_source")],
            "transaction_balance"
        );
        assert_eq!(row[format!("{side}_token")], address([6; 32]));
    }
    for (side, leg) in [("input", 0), ("output", 1)] {
        let row = &rows["swaps"][leg];
        assert_eq!(row[format!("{side}_decimals")], 9);
        assert_eq!(row[format!("{side}_decimals_source")], "native_sol");
    }
}

#[test]
fn conflicting_amounts_or_programs_never_fill_swap_decimals() {
    let program = spl_transfers::TOKEN_PROGRAM_ID;
    let mint = [6; 32];
    let matching = balance(mint, program, 6);
    let mut malformed = matching.clone();
    malformed.ui_token_amount.as_option_mut().unwrap().amount = "1.0".into();
    for bad in [
        balance(mint, program, 9),
        balance(mint, program, 256),
        balance(mint, spl_transfers::TOKEN_2022_PROGRAM_ID, 6),
        malformed,
    ] {
        let mut raw = input();
        let meta = raw.block.transactions[0].meta.as_option_mut().unwrap();
        meta.pre_token_balances = vec![matching.clone()];
        meta.post_token_balances = vec![bad];
        let mut first = observation(122);
        first.pool.tokens[0].token_program = Some(program);
        let mut registry = Registry::default();
        registry.insert(first);
        let mut rows = Rows::new();
        registry
            .emit_swaps(&mut rows, &Transaction::new(&raw, 0).unwrap(), &[trade()])
            .unwrap();
        assert_eq!(rows["swaps"][0]["output_amount"], 2);
        assert!(rows["swaps"][0]["output_decimals"].is_null());
        assert_eq!(rows["swaps"][0]["output_decimals_source"], "conflict");
        assert!(rows["swap_candidates"][0]["exclusion_reason"].is_null());
    }
}

#[test]
fn only_canonical_wrapped_sol_has_a_fixed_spl_scale() {
    let program = spl_transfers::TOKEN_PROGRAM_ID;
    let mut raw = input();
    let absent = pb::TokenBalance {
        mint: address([6; 32]),
        program_id: address(program),
        ..Default::default()
    };
    let meta = raw.block.transactions[0].meta.as_option_mut().unwrap();
    meta.pre_token_balances = vec![absent, balance([7; 32], program, 8)];
    let tx = Transaction::new(&raw, 0).unwrap();
    let mut asset = observation(122).pool.tokens[0].clone();
    let get = |t: &Token| tx.decimals(t, &address(t.mint));
    asset.token_program = Some(program);
    assert_eq!(get(&asset), (None, "unavailable"));
    asset.decimals = Some(6);
    assert_eq!(get(&asset), (Some(6), "pool_creation"));
    asset.mint = [7; 32];
    assert_eq!(get(&asset), (None, "conflict"));
    asset.token_program = None;
    asset.decimals = None;
    assert_eq!(get(&asset), (None, "unavailable"));
    asset.mint = NATIVE_SOL_MINT;
    assert_eq!(get(&asset), (None, "unavailable"));
    asset.token_program = Some(program);
    assert_eq!(get(&asset), (Some(9), "wrapped_sol"));
    asset.token_program = Some(spl_transfers::TOKEN_2022_PROGRAM_ID);
    assert_eq!(get(&asset), (None, "conflict"));
}
