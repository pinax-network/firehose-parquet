//! Join a finalized Raw v1 slot into the native SVM view. The transaction
//! vector is dense, but the source indices used for derived keys can be sparse.
//! Position checks happen here, before an invocation can be attributed.

use std::collections::{BTreeMap, HashMap};

use anyhow::{bail, ensure, Context, Result};
use buffa::Message;
use dex_pools::solana::pb::sf::solana::r#type::v1 as pb;
use firehose_protos::solana::RewardType as RawRewardType;
use serde::Deserialize;
use serde_json::Value;

use super::RawBlock;

type Positions = BTreeMap<(u32, Option<u32>), u32>;
type Addresses<'a> = HashMap<&'a str, [u8; 32]>;

/// Require physical presence even for nullable columns. In particular, a
/// pre-v1 schema without version or inline config must never look like legacy.
fn field<'a, T: Deserialize<'a>>(row: &'a Value, name: &str) -> Result<T> {
    let input = row
        .get(name)
        .with_context(|| format!("missing Solana Raw field {name}"))?;
    T::deserialize(input).with_context(|| format!("invalid Solana Raw field {name}"))
}

fn decode<const N: usize>(s: &str) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    ensure!(
        (N..=2 * N).contains(&s.len()) && bs58::decode(s).onto(&mut bytes).ok() == Some(N),
        "invalid base58 width, expected {N} bytes"
    );
    Ok(bytes)
}

fn keys<'a>(cache: &mut Addresses<'a>, input: Vec<&'a str>) -> Result<Vec<Vec<u8>>> {
    input
        .into_iter()
        .map(|key| {
            if let Some(bytes) = cache.get(key) {
                return Ok(bytes.to_vec());
            }
            let bytes = decode::<32>(key)?;
            cache.insert(key, bytes);
            Ok(bytes.to_vec())
        })
        .collect()
}

fn ordered<'a>(mut rows: Vec<&'a Value>, name: &str) -> Result<Vec<&'a Value>> {
    rows.sort_unstable_by_key(|r| r[name].as_u64());
    for (i, row) in rows.iter().enumerate() {
        ensure!(
            field::<usize>(row, name)? == i,
            "gap or duplicate in {name}"
        );
    }
    Ok(rows)
}

#[derive(Default)]
struct Group<'a> {
    messages: Vec<&'a Value>,
    lookups: Vec<&'a Value>,
    instructions: Vec<&'a Value>,
    pre: Vec<&'a Value>,
    post: Vec<&'a Value>,
    rewards: Vec<pb::Reward>,
}

fn reward(r: &Value) -> Result<pb::Reward> {
    // Raw and the native SVM adapter may know different sets of enum variants.
    // Validate the display label against the mapper's proto. Buffa retains the
    // original wire number even for variants the adapter cannot name yet.
    let code: i32 = field(r, "reward_type_code")?;
    let label = field::<&str>(r, "reward_type")?;
    // The first v1 writer knew 0..=7. Later proto updates must still read
    // UNKNOWN for other numbers preserved by that writer.
    let earlier_unknown = label == "UNKNOWN" && !(0..=7).contains(&code);
    ensure!(
        earlier_unknown
            || RawRewardType::try_from(code).is_ok_and(|kind| kind.as_str_name() == label),
        "Raw reward type disagrees with code {code}"
    );
    Ok(pb::Reward {
        pubkey: field(r, "pubkey")?,
        lamports: field(r, "lamports")?,
        post_balance: field(r, "post_balance")?,
        reward_type: code.into(),
        commission: field::<Option<String>>(r, "commission")?.unwrap_or_default(),
        ..Default::default()
    })
}

fn balances(rows: Vec<&Value>, key_count: usize) -> Result<Vec<pb::TokenBalance>> {
    ordered(rows, "balance_index")?
        .into_iter()
        .map(|r| {
            let account_index = field::<u32>(r, "account_index")?;
            ensure!(
                (account_index as usize) < key_count,
                "unresolved token balance index"
            );
            let amount: String = field(r, "amount")?;
            let decimals: u32 = field(r, "decimals")?;
            let ui_amount_string: String = field(r, "ui_amount_string")?;
            let ui = match field(r, "ui_amount")? {
                Some(ui_amount) => Some(pb::UiTokenAmount {
                    ui_amount,
                    amount,
                    decimals,
                    ui_amount_string,
                    ..Default::default()
                }),
                None => {
                    ensure!(
                        amount.is_empty() && decimals == 0 && ui_amount_string.is_empty(),
                        "inconsistent absent token amount"
                    );
                    None
                }
            };
            Ok(pb::TokenBalance {
                account_index,
                mint: field(r, "mint")?,
                owner: field(r, "owner")?,
                program_id: field(r, "program_id")?,
                ui_token_amount: ui.into(),
                ..Default::default()
            })
        })
        .collect()
}

// Raw numbers all outer instructions first, followed by CPI groups in source
// order. Do not treat this storage index as execution order.
fn instructions(
    rows: Vec<&Value>,
    message: &mut pb::Message,
    meta: &mut pb::TransactionStatusMeta,
    key_count: usize,
) -> Result<Positions> {
    let mut positions = Positions::new();
    for r in ordered(rows, "instruction_index")? {
        let raw = field(r, "instruction_index")?;
        let program_id_index: u32 = field(r, "program_id_index")?;
        let accounts: Vec<u8> = field(r, "accounts")?;
        let data = field(r, "data")?;
        let parent: Option<u32> = field(r, "parent_instruction_index")?;
        let inner: Option<u32> = field(r, "inner_instruction_index")?;
        let stack_height: Option<u32> = field(r, "stack_height")?;
        ensure!(
            parent == field::<Option<u32>>(r, "inner_index")?,
            "inconsistent CPI parent"
        );
        ensure!(
            (program_id_index as usize) < key_count
                && accounts.iter().all(|&i| (i as usize) < key_count),
            "instruction references unresolved account"
        );
        if !field::<bool>(r, "is_inner")? {
            ensure!(
                meta.inner_instructions.is_empty()
                    && parent.is_none()
                    && inner.is_none()
                    && stack_height.is_none(),
                "invalid outer instruction position"
            );
            positions.insert((raw, None), raw);
            message.instructions.push(pb::CompiledInstruction {
                program_id_index,
                accounts,
                data,
                ..Default::default()
            });
            continue;
        }
        let index = parent.context("missing CPI parent")?;
        ensure!(
            (index as usize) < message.instructions.len(),
            "CPI parent out of bounds"
        );
        if meta.inner_instructions.last().map(|g| g.index) != Some(index) {
            ensure!(
                !positions.contains_key(&(index, Some(0))),
                "duplicate CPI group"
            );
            meta.inner_instructions.push(pb::InnerInstructions {
                index,
                ..Default::default()
            });
        }
        let group = meta
            .inner_instructions
            .last_mut()
            .context("missing CPI group")?;
        ensure!(
            inner == Some(u32::try_from(group.instructions.len())?),
            "gap or duplicate in CPI position"
        );
        positions.insert((index, inner), raw);
        group.instructions.push(pb::InnerInstruction {
            program_id_index,
            accounts,
            data,
            stack_height,
            ..Default::default()
        });
    }
    Ok(positions)
}

fn transaction<'a>(
    tx: &'a Value,
    group: Group<'a>,
    cache: &mut Addresses<'a>,
) -> Result<(pb::ConfirmedTransaction, Positions)> {
    let [m] = group.messages.as_slice() else {
        bail!("missing or duplicate Solana message");
    };
    ensure!(
        field::<u32>(m, "message_index")? == 0,
        "invalid message index"
    );
    let mut signatures = vec![decode::<64>(field(tx, "signature")?)?.to_vec()];
    signatures.extend(field::<Vec<Vec<u8>>>(tx, "extra_signatures")?);
    let header = pb::MessageHeader {
        num_required_signatures: field(m, "num_required_signatures")?,
        num_readonly_signed_accounts: field(m, "num_readonly_signed_accounts")?,
        num_readonly_unsigned_accounts: field(m, "num_readonly_unsigned_accounts")?,
        ..Default::default()
    };
    let account_keys = keys(cache, field(m, "account_keys")?)?;
    let n = signatures.len();
    ensure!(
        n == field::<usize>(tx, "num_signatures")?
            && n == header.num_required_signatures as usize
            && n <= account_keys.len()
            && signatures.iter().all(|s| s.len() == 64),
        "invalid signatures or header"
    );
    ensure!(
        (header.num_readonly_signed_accounts as usize) <= n
            && (header.num_readonly_unsigned_accounts as usize) <= account_keys.len() - n,
        "invalid readonly account counts"
    );

    let versioned = field(m, "versioned")?;
    let version = field::<Option<u32>>(m, "version")?;
    let config = field::<Option<Vec<u8>>>(m, "transaction_config")?;
    ensure!(
        version.is_none() || (versioned && matches!(version, Some(0 | 1))),
        "unsupported Solana message version"
    );
    ensure!(
        config.is_none() || version == Some(1),
        "inline config outside v1"
    );
    ensure!(
        group.lookups.is_empty() || (versioned && version != Some(1)),
        "lookups outside versioned v0"
    );
    let mut message = pb::Message {
        header: header.into(),
        account_keys,
        recent_blockhash: decode::<32>(field(m, "recent_blockhash")?)?.to_vec(),
        versioned,
        version,
        transaction_config: config
            .as_deref()
            .map(pb::TransactionConfig::decode_from_slice)
            .transpose()?
            .into(),
        ..Default::default()
    };
    let mut requested = (0, 0);
    for r in ordered(group.lookups, "lookup_index")? {
        let lookup = pb::MessageAddressTableLookup {
            account_key: decode::<32>(field(r, "account_key")?)?.to_vec(),
            writable_indexes: field(r, "writable_indexes")?,
            readonly_indexes: field(r, "readonly_indexes")?,
            ..Default::default()
        };
        requested.0 += lookup.writable_indexes.len();
        requested.1 += lookup.readonly_indexes.len();
        message.address_table_lookups.push(lookup);
    }
    let loaded_writable_addresses = keys(
        cache,
        field::<Option<Vec<&str>>>(m, "loaded_writable_addresses")?.unwrap_or_default(),
    )?;
    let loaded_readonly_addresses = keys(
        cache,
        field::<Option<Vec<&str>>>(m, "loaded_readonly_addresses")?.unwrap_or_default(),
    )?;
    let success = field::<bool>(tx, "success")?;
    let err = field::<Option<Vec<u8>>>(tx, "err")?;
    ensure!(
        success == err.is_none() && !err.as_ref().is_some_and(Vec::is_empty),
        "inconsistent transaction outcome"
    );
    let loaded = (
        loaded_writable_addresses.len(),
        loaded_readonly_addresses.len(),
    );
    // Failed transactions still contribute balance observations. A partial
    // writable list would shift the resolved indices of read-only addresses.
    ensure!(loaded == requested, "lookup address count mismatch");
    let key_count = message.account_keys.len() + loaded.0 + loaded.1;
    ensure!(key_count <= 256, "too many resolved keys");
    let returned = match (
        field::<Option<&str>>(tx, "return_data_program_id")?,
        field::<Option<Vec<u8>>>(tx, "return_data")?,
    ) {
        (None, None) => None,
        (Some(program), Some(data)) => Some(pb::ReturnData {
            program_id: decode::<32>(program)?.to_vec(),
            data,
            ..Default::default()
        }),
        _ => bail!("incomplete return data"),
    };
    let mut meta = pb::TransactionStatusMeta {
        err: err
            .map(|err| pb::TransactionError {
                err,
                ..Default::default()
            })
            .into(),
        fee: field(tx, "fee")?,
        pre_balances: field(tx, "pre_balances")?,
        post_balances: field(tx, "post_balances")?,
        log_messages: field(tx, "log_messages")?,
        pre_token_balances: balances(group.pre, key_count)?,
        post_token_balances: balances(group.post, key_count)?,
        rewards: group.rewards,
        loaded_writable_addresses,
        loaded_readonly_addresses,
        return_data: returned.into(),
        compute_units_consumed: field(tx, "compute_units_consumed")?,
        cost_units: field(tx, "cost_units")?,
        ..Default::default()
    };
    ensure!(
        meta.pre_balances.len().max(meta.post_balances.len()) <= key_count,
        "unresolved balance index"
    );
    let positions = instructions(group.instructions, &mut message, &mut meta, key_count)?;
    let transaction = pb::Transaction {
        signatures,
        message: message.into(),
        ..Default::default()
    };
    Ok((
        pb::ConfirmedTransaction {
            transaction: transaction.into(),
            meta: meta.into(),
            ..Default::default()
        },
        positions,
    ))
}

pub(super) fn reconstruct(rows: &BTreeMap<String, Vec<Value>>, date: &str) -> Result<RawBlock> {
    let [h] = rows.get("blocks").context("missing Raw block")?.as_slice() else {
        bail!("expected exactly one Raw block at a slot");
    };
    // Producer nanoseconds are Raw-only until the SVM block model supports
    // tag 21. Validate the nullable value without substituting it for block
    // time or changing the partition date supplied by the Delta log.
    let _producer_time_nanos: Option<u64> = field(h, "block_producer_time_nanos")?;
    let seconds = field::<Option<i64>>(h, "block_time")?;
    let timestamp = seconds
        .map(|s| s.checked_mul(1_000_000).context("block timestamp overflow"))
        .transpose()?;
    ensure!(
        timestamp == field::<Option<i64>>(h, "timestamp")?,
        "Raw block timestamp mismatch"
    );
    let mut block = pb::Block {
        blockhash: field(h, "blockhash")?,
        previous_blockhash: field(h, "previous_blockhash")?,
        slot: field(h, "slot")?,
        parent_slot: field(h, "parent_slot")?,
        block_time: seconds
            .map(|timestamp| pb::UnixTimestamp {
                timestamp,
                ..Default::default()
            })
            .into(),
        block_height: field::<Option<u64>>(h, "block_height")?
            .map(|block_height| pb::BlockHeight {
                block_height,
                ..Default::default()
            })
            .into(),
        ..Default::default()
    };
    decode::<32>(&block.blockhash)?;
    decode::<32>(&block.previous_blockhash)?;
    ensure!(
        block.blockhash == field::<&str>(h, "block_id")?
            && block.previous_blockhash == field::<&str>(h, "parent_id")?,
        "Raw block id mismatch"
    );
    let total = field::<u32>(h, "num_transactions")?;
    ensure!(total <= 100_000, "too many source transactions");
    let mut groups = BTreeMap::new();
    for tx in rows.get("transactions").into_iter().flatten() {
        let index = field::<u32>(tx, "transaction_index")?;
        ensure!(
            index < total && groups.insert(index, (tx, Group::default())).is_none(),
            "invalid or duplicate transaction index {index}"
        );
    }
    for (name, table) in rows {
        let mut ordered_rows: Vec<_> = table.iter().collect();
        if name == "rewards" {
            ordered_rows = ordered(ordered_rows, "reward_index")?;
        }
        for row in ordered_rows {
            for column in [
                "slot",
                "block_num",
                "block_id",
                "parent_id",
                "parent_num",
                "lib_num",
                "timestamp",
            ] {
                ensure!(
                    row.get(column).is_some() && row[column] == h[column],
                    "inconsistent {column} in {name}"
                );
            }
            if matches!(name.as_str(), "blocks" | "transactions") {
                continue;
            }
            if name == "rewards" && row["source"] == "block" {
                ensure!(
                    field::<Option<u32>>(row, "transaction_index")?.is_none()
                        && field::<Option<bool>>(row, "transaction_success")?.is_none(),
                    "transaction data on block reward"
                );
                block.rewards.push(reward(row)?);
                continue;
            }
            let index = field::<u32>(row, "transaction_index")?;
            let (tx, group) = groups
                .get_mut(&index)
                .with_context(|| format!("orphan {name} at transaction {index}"))?;
            ensure!(
                field::<bool>(row, "transaction_success")? == field::<bool>(tx, "success")?,
                "outcome mismatch in {name} at transaction {index}"
            );
            match name.as_str() {
                "messages" => group.messages.push(row),
                "instructions" => group.instructions.push(row),
                "account_lookups" => group.lookups.push(row),
                "token_balances" if row["balance_type"] == "pre" => group.pre.push(row),
                "token_balances" if row["balance_type"] == "post" => group.post.push(row),
                "rewards" if row["source"] == "transaction" => group.rewards.push(reward(row)?),
                _ => bail!("unexpected Raw row in {name}"),
            }
        }
    }
    ensure!(
        block.rewards.len() == field::<usize>(h, "num_rewards")?,
        "incorrect block reward count"
    );
    let mut indices = Vec::with_capacity(groups.len());
    let mut raw_indices = Vec::with_capacity(groups.len());
    let mut cache = Addresses::new();
    for (index, (tx, group)) in groups {
        let (confirmed, positions) = transaction(tx, group, &mut cache)
            .with_context(|| format!("slot {} transaction {index}", block.slot))?;
        block.transactions.push(confirmed);
        indices.push(index);
        raw_indices.push(positions);
    }
    Ok(RawBlock {
        block,
        indices,
        raw_indices,
        block_num: field(h, "block_num")?,
        timestamp,
        date: date.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn slot() -> BTreeMap<String, Vec<Value>> {
        let id = "1".repeat(32);
        let mut rows: BTreeMap<String, Vec<Value>> = BTreeMap::from([
            (
                "blocks".into(),
                vec![json!({
                    "parent_slot":6, "blockhash":id, "previous_blockhash":id, "block_time":null,
                    "block_height":4,"block_producer_time_nanos":null,"num_transactions":8,"num_rewards":1
                })],
            ),
            (
                "transactions".into(),
                vec![json!({
                    "signature":"1".repeat(64),"extra_signatures":[vec![9;64]],"num_signatures":2,
                    "success":true,"err":null,"fee":1,"pre_balances":[u64::MAX,0],"post_balances":[0,1],
                    "log_messages":[],"compute_units_consumed":null,"cost_units":null,
                    "return_data_program_id":null,"return_data":null
                })],
            ),
            (
                "messages".into(),
                vec![json!({
                    "message_index":0,"versioned":true,"version":1,"transaction_config":[],
                    "num_required_signatures":2,"num_readonly_signed_accounts":1,"num_readonly_unsigned_accounts":0,
                    "account_keys":[id,id],"recent_blockhash":id,"loaded_writable_addresses":null,"loaded_readonly_addresses":null
                })],
            ),
            (
                "instructions".into(),
                vec![
                    json!({"instruction_index":1, "program_id_index":1,"accounts":[0],"data":[2],"is_inner":true,
                    "inner_index":0,"parent_instruction_index":0,"inner_instruction_index":0,"stack_height":2}),
                    json!({"instruction_index":0,"program_id_index":0,"accounts":[0,1],"data":[1],"is_inner":false,
                    "inner_index":null,"parent_instruction_index":null,"inner_instruction_index":null,"stack_height":null}),
                ],
            ),
            (
                "rewards".into(),
                vec![json!({
                    "reward_index":0,"pubkey":id,"lamports":1,"post_balance":u64::MAX,"reward_type":"Fee","reward_type_code":1,"commission":null,
                    "source":"block","transaction_index":null,"transaction_success":null
                })],
            ),
        ]);
        for (name, table) in &mut rows {
            for row in table {
                row.as_object_mut().unwrap().extend(
                    json!({
                        "slot":7,"block_id":id,"block_num":7,"parent_id":id,
                        "parent_num":6,"lib_num":7,"timestamp":null
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                );
                if !matches!(name.as_str(), "blocks" | "rewards") {
                    row["transaction_index"] = json!(5);
                    if name != "transactions" {
                        row["transaction_success"] = json!(true);
                    }
                }
            }
        }
        rows
    }

    #[test]
    fn sparse_original_positions_and_present_empty_config() {
        let output = reconstruct(&slot(), "2026-12-20").unwrap();
        assert_eq!(output.indices, [5]);
        assert_eq!(output.date, "2026-12-20");
        assert_eq!(output.timestamp, None);
        assert_eq!(output.block.rewards[0].post_balance, u64::MAX);
        let tx = &output.block.transactions[0];
        assert_eq!(tx.transaction.signatures[1], vec![9; 64]);
        assert_eq!(tx.transaction.message.version, Some(1));
        assert!(tx.transaction.message.transaction_config.is_set());
        assert_eq!(tx.transaction.message.instructions[0].data, [1]);
        assert_eq!(tx.meta.inner_instructions[0].instructions[0].data, [2]);
        assert_eq!(output.raw_indices[0][&(0, Some(0))], 1);
        assert_eq!(tx.meta.pre_balances, [u64::MAX, 0]);
    }

    #[test]
    fn failed_transactions_keep_fee_observations_and_original_position() {
        let mut input = slot();
        let failed = &mut input.get_mut("transactions").unwrap()[0];
        failed["err"] = json!([1]);
        failed["success"] = json!(false);
        for name in ["messages", "instructions"] {
            for row in input.get_mut(name).unwrap() {
                row["transaction_success"] = json!(false);
            }
        }
        let output = reconstruct(&input, "2026-12-20").unwrap();
        let tx = &output.block.transactions[0];
        assert_eq!(output.indices, [5]);
        assert!(tx.meta.err.is_set());
        assert_eq!(tx.meta.fee, 1);
        assert_eq!(tx.meta.pre_balances[0], u64::MAX);
        input.get_mut("transactions").unwrap()[0]["log_messages"] = Value::Null;
        assert!(reconstruct(&input, "2026-12-20").is_err());
    }

    #[test]
    fn v0_lookup_positions_survive_table_reordering() {
        let mut input = slot();
        let m = &mut input.get_mut("messages").unwrap()[0];
        m["version"] = json!(0);
        m["transaction_config"] = Value::Null;
        m["loaded_writable_addresses"] = json!([bs58::encode([3; 32]).into_string()]);
        m["loaded_readonly_addresses"] = json!([bs58::encode([4; 32]).into_string()]);
        let mut lookup = m.clone();
        lookup["account_key"] = m["recent_blockhash"].clone();
        lookup["lookup_index"] = json!(1);
        lookup["writable_indexes"] = json!([]);
        lookup["readonly_indexes"] = json!([1]);
        let mut first = lookup.clone();
        first["lookup_index"] = json!(0);
        first["writable_indexes"] = json!([4]);
        first["readonly_indexes"] = json!([]);
        input.insert("account_lookups".into(), vec![lookup, first]);
        input.get_mut("instructions").unwrap()[0]["accounts"] = json!([2, 3, 2]);
        let output = reconstruct(&input, "2026-12-20").unwrap();
        let tx = &output.block.transactions[0];
        assert_eq!(tx.transaction.message.version, Some(0));
        assert!(!tx.transaction.message.transaction_config.is_set());
        assert_eq!(
            tx.transaction.message.address_table_lookups[0].writable_indexes,
            [4]
        );
        assert_eq!(tx.meta.loaded_writable_addresses[0], [3; 32]);
        assert_eq!(tx.meta.loaded_readonly_addresses[0], [4; 32]);
        assert_eq!(
            tx.meta.inner_instructions[0].instructions[0].accounts,
            [2, 3, 2]
        );
    }

    #[test]
    fn replay_preserves_reward_codes_even_beyond_the_svm_enum() {
        for (code, label) in [
            (0, "Unspecified"),
            (5, "DeactivatedStake"),
            (6, "VATDebit"),
            (7, "BlockRevenueSharing"),
            (8, "UNKNOWN"),
            (i32::MAX, "UNKNOWN"),
            (i32::MIN, "UNKNOWN"),
        ] {
            let mut input = slot();
            let rewards = input.get_mut("rewards").unwrap();
            rewards[0]["reward_type"] = json!(label);
            rewards[0]["reward_type_code"] = json!(code);
            let mut tx_reward = rewards[0].clone();
            tx_reward["source"] = json!("transaction");
            tx_reward["transaction_index"] = json!(5);
            tx_reward["transaction_success"] = json!(true);
            rewards[0]["reward_index"] = json!(1);
            rewards.push(tx_reward);
            let replay = reconstruct(&input, "2026-12-20").unwrap();
            let block = replay.block;
            assert_eq!(block.rewards[0].reward_type.to_i32(), code);
            assert_eq!(
                block.transactions[0].meta.rewards[0].reward_type.to_i32(),
                code
            );
        }
    }

    #[test]
    fn producer_time_never_fills_missing_block_time_or_changes_the_date() {
        for nanos in [None, Some(0), Some(u64::MAX)] {
            let mut input = slot();
            input.get_mut("blocks").unwrap()[0]["block_producer_time_nanos"] = json!(nanos);
            let replay = reconstruct(&input, "2026-12-20").unwrap();
            assert_eq!(replay.date, "2026-12-20");
            assert_eq!(replay.timestamp, None);
            assert!(!replay.block.block_time.is_set());
        }
    }

    #[test]
    fn missing_raw_columns_cannot_silently_replay_as_null_or_unspecified() {
        for (name, column) in [
            ("blocks", "block_producer_time_nanos"),
            ("rewards", "reward_type_code"),
        ] {
            let mut input = slot();
            input.get_mut(name).unwrap()[0]
                .as_object_mut()
                .unwrap()
                .remove(column);
            assert!(reconstruct(&input, "2026-12-20").is_err());
        }
    }

    #[test]
    fn header_checks_apply_even_when_every_child_agrees() {
        let mut input = slot();
        input.get_mut("blocks").unwrap()[0]["block_time"] = json!(123);
        assert!(reconstruct(&input, "1970-01-01").is_err());
        for row in input.values_mut().flatten() {
            row["timestamp"] = json!(123_000_000);
        }
        assert!(reconstruct(&input, "1970-01-01").is_ok());
        for row in input.values_mut().flatten() {
            row["parent_id"] = json!(bs58::encode([7; 32]).into_string());
        }
        assert!(reconstruct(&input, "1970-01-01").is_err());
    }

    #[test]
    fn malformed_rows_cannot_supply_invocation_evidence() {
        for (table, column, value) in [
            ("blocks", "block_time", json!(i64::MAX)),
            ("blocks", "block_producer_time_nanos", json!(-1)),
            ("rewards", "reward_type", json!("corrupt")),
            ("rewards", "reward_type", json!("UNKNOWN")),
            ("rewards", "reward_type_code", json!(5)),
            ("rewards", "reward_type_code", json!(i64::MAX)),
            ("rewards", "reward_type_code", Value::Null),
            ("messages", "block_id", json!("other")),
            ("messages", "transaction_index", json!(3)),
            ("transactions", "extra_signatures", json!([])),
            ("transactions", "pre_balances", json!([1, 2, 3])),
            ("messages", "version", json!(0)),
            (
                "messages",
                "loaded_readonly_addresses",
                json!(["1".repeat(32)]),
            ),
            ("instructions", "transaction_success", json!(false)),
            ("instructions", "instruction_index", json!(0)),
            ("instructions", "parent_instruction_index", json!(3)),
            ("instructions", "inner_instruction_index", json!(1)),
            ("instructions", "accounts", json!([256])),
            ("rewards", "reward_index", json!(1)),
        ] {
            let mut input = slot();
            input.get_mut(table).unwrap()[0][column] = value;
            assert!(
                reconstruct(&input, "2026-12-20").is_err(),
                "{table}.{column}"
            );
        }
        let mut input = slot();
        input.get_mut("messages").unwrap()[0]
            .as_object_mut()
            .unwrap()
            .remove("transaction_config");
        assert!(reconstruct(&input, "2026-12-20").is_err());
    }
}
