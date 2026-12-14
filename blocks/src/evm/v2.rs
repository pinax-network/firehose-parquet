//! Additive v2 columns share the v1 payload builders. Those builders can
//! still flush exactly their original schemas for an existing lake. In v2
//! both passes visit *all* source arrays in order. Arrow checks their row
//! counts at the flush boundary, before any files can be staged.
use super::{
    columns::columns,
    frame_logs::{FrameLogs, ReceiptColumns},
    headers::Headers,
    persistence::Persistence,
    proto::eth,
};
use anyhow::Result;
use arrow::{
    array::{ArrayRef, BooleanBuilder, Int32Builder, StringBuilder, UInt32Builder},
    datatypes::{Field, Schema},
    record_batch::RecordBatch,
};
use firehose_parquet::{
    encode::EncodeBytes,
    traits::{PreparedIdentity, StreamEvent},
};
use std::{collections::HashMap, sync::Arc};

columns! {
    TxPosition { tx_position: UInt32Builder => false }
}
columns! {
    TxFrame {
        tx_position: UInt32Builder => false,
        call_position: UInt32Builder => false,
    }
}
columns! {
    SystemFrame { system_call_index: UInt32Builder => false }
}
columns! {
    Authorization {
        tx_position: UInt32Builder => false,
        authority_present: BooleanBuilder => false,
    }
}
columns! {
    CallFields {
        call_type_code: Int32Builder => false,
        value_present: BooleanBuilder => false,
        address_delegates_to_present: BooleanBuilder => false,
        input_truncated: BooleanBuilder => false,
        return_data_truncated: BooleanBuilder => false,
    }
}
columns! {
    TxChange {
        tx_position: UInt32Builder => false,
        call_position: UInt32Builder => false,
        change_position: UInt32Builder => false,
        persisted: BooleanBuilder => true,
    }
}
columns! {
    SystemChange {
        scope: StringBuilder => false,
        system_call_index: UInt32Builder => true,
        change_position: UInt32Builder => false,
        state_reverted: BooleanBuilder => true,
        persisted: BooleanBuilder => true,
    }
}
columns! {
    BalanceFields {
        old_value_present: BooleanBuilder => false,
        new_value_present: BooleanBuilder => false,
        reason_code: Int32Builder => false,
    }
}
columns! {
    GasFields { reason_code: Int32Builder => false }
}

impl CallFields {
    fn append(&mut self, call: &eth::Call) {
        self.call_type_code.append_value(call.call_type);
        self.value_present.append_value(call.value.is_some());
        self.address_delegates_to_present
            .append_value(call.address_delegates_to.is_some());
        self.input_truncated.append_value(call.input_truncated);
        self.return_data_truncated
            .append_value(call.return_data_truncated);
    }
}

impl BalanceFields {
    fn append(&mut self, bc: &eth::BalanceChange) {
        self.old_value_present.append_value(bc.old_value.is_some());
        self.new_value_present.append_value(bc.new_value.is_some());
        self.reason_code.append_value(bc.reason);
    }
}

impl TxFrame {
    fn append(&mut self, tx: u32, call: u32) {
        self.tx_position.append_value(tx);
        self.call_position.append_value(call);
    }
}

impl TxChange {
    fn append(&mut self, tx: u32, call: u32, pos: usize, persisted: Option<bool>) {
        self.tx_position.append_value(tx);
        self.call_position.append_value(call);
        self.change_position.append_value(pos as u32);
        self.persisted.append_option(persisted);
    }
}

impl SystemChange {
    fn append(&mut self, frame: Option<(u32, bool)>, pos: usize, gas: bool) {
        self.scope.append_value(if frame.is_some() {
            "SYSTEM_CALL"
        } else {
            "BLOCK"
        });
        self.system_call_index.append_option(frame.map(|(i, _)| i));
        self.change_position.append_value(pos as u32);
        self.state_reverted
            .append_option(frame.map(|(_, reverted)| reverted));
        // A gas observation isn't a persistent state mutation.
        self.persisted
            .append_option((!gas).then(|| !frame.is_some_and(|(_, reverted)| reverted)));
    }
}

pub(super) struct V2 {
    headers: Headers,
    logs: ReceiptColumns,
    receipt_tx: TxPosition,
    access: TxPosition,
    auth: Authorization,
    calls: TxFrame,
    call_fields: CallFields,
    preimages: TxFrame,
    call_logs: FrameLogs,
    balances: TxChange,
    balance_fields: BalanceFields,
    storage: TxChange,
    code: TxChange,
    nonce: TxChange,
    gas: TxChange,
    gas_fields: GasFields,
    creations: TxChange,
    system: SystemFrame,
    system_fields: CallFields,
    system_logs: FrameLogs,
    system_balances: SystemChange,
    system_balance_fields: BalanceFields,
    system_storage: SystemChange,
    system_code: SystemChange,
    system_nonce: SystemChange,
    system_gas: SystemChange,
    system_gas_fields: GasFields,
    system_creations: SystemChange,
}

impl V2 {
    pub(super) fn new(fork: bool, enc: &EncodeBytes) -> Self {
        Self {
            headers: Headers::new(fork, enc),
            logs: ReceiptColumns::new(enc),
            receipt_tx: TxPosition::new(enc),
            access: TxPosition::new(enc),
            auth: Authorization::new(enc),
            calls: TxFrame::new(enc),
            call_fields: CallFields::new(enc),
            preimages: TxFrame::new(enc),
            call_logs: FrameLogs::new(false, fork, enc),
            balances: TxChange::new(enc),
            balance_fields: BalanceFields::new(enc),
            storage: TxChange::new(enc),
            code: TxChange::new(enc),
            nonce: TxChange::new(enc),
            gas: TxChange::new(enc),
            gas_fields: GasFields::new(enc),
            creations: TxChange::new(enc),
            system: SystemFrame::new(enc),
            system_fields: CallFields::new(enc),
            system_logs: FrameLogs::new(true, fork, enc),
            system_balances: SystemChange::new(enc),
            system_balance_fields: BalanceFields::new(enc),
            system_storage: SystemChange::new(enc),
            system_code: SystemChange::new(enc),
            system_nonce: SystemChange::new(enc),
            system_gas: SystemChange::new(enc),
            system_gas_fields: GasFields::new(enc),
            system_creations: SystemChange::new(enc),
        }
    }

    pub(super) fn append(
        &mut self,
        block: &eth::Block,
        payload_len: usize,
        id: &PreparedIdentity,
        event: StreamEvent<'_>,
    ) {
        self.headers.append(block, payload_len, id, event);
        for (i, tx) in block.transaction_traces.iter().enumerate() {
            let t = i as u32;
            for _ in &tx.access_list {
                self.access.tx_position.append_value(t);
            }
            for auth in &tx.set_code_authorizations {
                self.auth.tx_position.append_value(t);
                self.auth
                    .authority_present
                    .append_value(auth.authority.is_some());
            }
            self.logs.append(tx);
            if let Some(receipt) = &tx.receipt {
                self.receipt_tx
                    .tx_position
                    .append_value_n(t, receipt.logs.len());
            }
            let persistence = Persistence::new(tx);
            for (j, call) in tx.calls.iter().enumerate() {
                let c = j as u32;
                self.calls.append(t, c);
                self.call_fields.append(call);
                self.call_logs
                    .append(block.number, Some((t, tx)), c, call, id, event);
                for _ in 0..call.keccak_preimages.len() {
                    self.preimages.append(t, c);
                }
                for (k, change) in call.balance_changes.iter().enumerate() {
                    self.balances
                        .append(t, c, k, persistence.balance(call, change));
                    self.balance_fields.append(change);
                }
                for (k, change) in call.code_changes.iter().enumerate() {
                    self.code.append(t, c, k, persistence.code(call, change));
                }
                for k in 0..call.storage_changes.len() {
                    self.storage.append(t, c, k, persistence.storage(call));
                }
                for (k, change) in call.nonce_changes.iter().enumerate() {
                    self.nonce.append(t, c, k, persistence.nonce(call, change));
                }
                for (k, change) in call.gas_changes.iter().enumerate() {
                    self.gas.append(t, c, k, None);
                    self.gas_fields.reason_code.append_value(change.reason);
                }
                #[allow(deprecated)]
                for (k, change) in call.account_creations.iter().enumerate() {
                    self.creations
                        .append(t, c, k, persistence.creation(call, change));
                }
            }
        }

        for (k, change) in block.balance_changes.iter().enumerate() {
            self.system_balances.append(None, k, false);
            self.system_balance_fields.append(change);
        }
        for k in 0..block.code_changes.len() {
            self.system_code.append(None, k, false);
        }
        for (j, call) in block.system_calls.iter().enumerate() {
            let c = j as u32;
            self.system.system_call_index.append_value(c);
            self.system_fields.append(call);
            self.system_logs
                .append(block.number, None, c, call, id, event);
            let frame = Some((c, call.state_reverted));
            for (k, change) in call.balance_changes.iter().enumerate() {
                self.system_balances.append(frame, k, false);
                self.system_balance_fields.append(change);
            }
            for k in 0..call.code_changes.len() {
                self.system_code.append(frame, k, false);
            }
            for k in 0..call.storage_changes.len() {
                self.system_storage.append(frame, k, false);
            }
            for k in 0..call.nonce_changes.len() {
                self.system_nonce.append(frame, k, false);
            }
            for (k, change) in call.gas_changes.iter().enumerate() {
                self.system_gas.append(frame, k, true);
                self.system_gas_fields
                    .reason_code
                    .append_value(change.reason);
            }
            #[allow(deprecated)]
            for k in 0..call.account_creations.len() {
                self.system_creations.append(frame, k, false);
            }
        }
    }

    pub(super) fn total_rows(&self) -> usize {
        self.headers.max_table_rows() + self.call_logs.len() + self.system_logs.len()
    }

    pub(super) fn max_table_rows(&self) -> usize {
        self.headers
            .max_table_rows()
            .max(self.call_logs.len())
            .max(self.system_logs.len())
    }

    pub(super) fn estimate(&mut self, tables: &mut Vec<(&'static str, usize)>) {
        for (table, bytes) in tables.iter_mut() {
            *bytes += self.extra(table, None);
        }
        tables.extend([
            ("uncles", self.headers.estimated_bytes("uncles")),
            ("call_logs", self.call_logs.estimated_bytes()),
            ("system_call_logs", self.system_logs.estimated_bytes()),
        ]);
    }

    // One dispatch for both sizing and finishing the additional columns.
    fn extra(&mut self, table: &str, mut output: Option<&mut Extra>) -> usize {
        macro_rules! columns_for {
            ($($name:ident),+) => {{
                if let Some(out) = output.as_mut() {
                    $(
                        out.fields.extend(self.$name.fields());
                        out.arrays.extend(self.$name.finish());
                    )+
                    0
                } else {
                    0 $(+ self.$name.estimated_bytes())+
                }
            }}
        }
        match table {
            "blocks" | "transactions" | "withdrawals" => {
                if let Some(out) = output {
                    out.fields = self.headers.fields(table);
                    out.arrays = self.headers.finish(table);
                    0
                } else {
                    self.headers.estimated_bytes(table)
                }
            }
            "access_lists" => columns_for!(access),
            "set_code_authorizations" => columns_for!(auth),
            "logs" => columns_for!(receipt_tx, logs),
            "calls" => columns_for!(calls, call_fields),
            "keccak_preimages" => columns_for!(preimages),
            "balance_changes" => columns_for!(balances, balance_fields),
            "code_changes" => columns_for!(code),
            "storage_changes" => columns_for!(storage),
            "nonce_changes" => columns_for!(nonce),
            "gas_changes" => columns_for!(gas, gas_fields),
            "account_creations" => columns_for!(creations),
            "system_calls" => columns_for!(system, system_fields),
            "system_balance_changes" => columns_for!(system_balances, system_balance_fields),
            "system_code_changes" => columns_for!(system_code),
            "system_storage_changes" => columns_for!(system_storage),
            "system_nonce_changes" => columns_for!(system_nonce),
            "system_gas_changes" => columns_for!(system_gas, system_gas_fields),
            "system_account_creations" => columns_for!(system_creations),
            // Already keyed by the zero-based system call position.
            "system_keccak_preimages" => 0,
            _ => unreachable!("unknown EVM table {table}"),
        }
    }

    pub(super) fn flush(&mut self, tables: &mut HashMap<String, RecordBatch>) -> Result<()> {
        for (name, batch) in tables.iter_mut() {
            let mut extra = Extra::default();
            self.extra(name, Some(&mut extra));
            if extra.fields.is_empty() {
                continue;
            }
            let mut fields = batch.schema().fields().to_vec();
            let mut arrays = batch.columns().to_vec();
            for (field, array) in extra.fields.into_iter().zip(extra.arrays) {
                // v1 has a non-null verdict on transaction changes. v2 must
                // replace both the verdict and its nullability, in place.
                if field.name() == "persisted" {
                    if let Ok(i) = batch.schema().index_of("persisted") {
                        fields[i] = Arc::new(field);
                        arrays[i] = array;
                        continue;
                    }
                }
                fields.push(Arc::new(field));
                arrays.push(array);
            }
            *batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        }
        tables.insert("uncles".into(), self.headers.flush_uncles()?);
        tables.insert("call_logs".into(), self.call_logs.finish()?);
        tables.insert("system_call_logs".into(), self.system_logs.finish()?);
        Ok(())
    }
}

#[derive(Default)]
struct Extra {
    fields: Vec<Field>,
    arrays: Vec<ArrayRef>,
}
