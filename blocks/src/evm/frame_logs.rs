//! The receipt and each frame have independent log lists. Keep both in their
//! original order, even when the same log occurs in more than one list.
use super::{columns::columns, proto::eth};
use anyhow::Result;
use arrow::{
    array::{BooleanBuilder, UInt32Builder, UInt64Builder},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use firehose_parquet::{
    encode::{bytes_data_type, BytesColumn, BytesListColumn, EncodeBytes},
    traits::{
        append_fork_step, canonical_fields_with_encoding, est_fork_step, est_u32, finish_fork_step,
        fork_step_builder, push_fork_step_field, CanonicalBuilder, ForkStepBuilder,
        PreparedIdentity, StreamEvent,
    },
};
use std::{collections::HashMap, sync::Arc};

columns! {
    LogFields {
        call_index: UInt32Builder => false,
        call_log_position: UInt32Builder => false,
        log_index: UInt32Builder => false,
        block_index: UInt32Builder => false,
        address: BytesColumn => false,
        topics: BytesListColumn => false,
        data: BytesColumn => false,
        ordinal: UInt64Builder => false,
        state_reverted: BooleanBuilder => false,
        status_failed: BooleanBuilder => false,
        status_reverted: BooleanBuilder => false,
    }
}

pub(super) struct FrameLogs {
    schema: Arc<Schema>,
    canonical: CanonicalBuilder,
    block_number: UInt64Builder,
    transaction: Option<(BytesColumn, UInt32Builder, UInt32Builder)>,
    position: UInt32Builder,
    log: LogFields,
    fork: Option<ForkStepBuilder>,
}

impl FrameLogs {
    pub(super) fn new(system: bool, fork: bool, enc: &EncodeBytes) -> Self {
        let log = LogFields::new(enc);
        let mut fields = canonical_fields_with_encoding(enc);
        fields.push(Field::new("block_number", DataType::UInt64, false));
        if system {
            fields.push(Field::new("system_call_index", DataType::UInt32, false));
        } else {
            fields.push(Field::new("tx_hash", bytes_data_type(enc), false));
            fields.push(Field::new("tx_index", DataType::UInt32, false));
            fields.push(Field::new("tx_position", DataType::UInt32, false));
            fields.push(Field::new("call_position", DataType::UInt32, false));
        }
        fields.extend(log.fields());
        push_fork_step_field(&mut fields, fork);
        Self {
            schema: Arc::new(Schema::new(fields)),
            canonical: CanonicalBuilder::with_encoding(enc),
            block_number: UInt64Builder::new(),
            transaction: (!system).then(|| {
                (
                    BytesColumn::new(enc),
                    UInt32Builder::new(),
                    UInt32Builder::new(),
                )
            }),
            position: UInt32Builder::new(),
            log,
            fork: fork_step_builder(fork),
        }
    }

    pub(super) fn append(
        &mut self,
        number: u64,
        tx: Option<(u32, &eth::TransactionTrace)>,
        position: u32,
        call: &eth::Call,
        identity: &PreparedIdentity,
        event: StreamEvent<'_>,
    ) {
        for (i, log) in call.logs.iter().enumerate() {
            self.canonical.append(identity);
            self.block_number.append_value(number);
            if let Some((hash, index, pos)) = &mut self.transaction {
                let (i, tx) = tx.expect("transaction frame");
                hash.append_value(&tx.hash);
                index.append_value(tx.index);
                pos.append_value(i);
            }
            self.position.append_value(position);
            let f = &mut self.log;
            f.call_index.append_value(call.index);
            f.call_log_position.append_value(i as u32);
            f.log_index.append_value(log.index);
            f.block_index.append_value(log.block_index);
            f.address.append_value(&log.address);
            for topic in &log.topics {
                f.topics.append_value(topic);
            }
            f.topics.append(true);
            f.data.append_value(&log.data);
            f.ordinal.append_value(log.ordinal);
            f.state_reverted.append_value(call.state_reverted);
            f.status_failed.append_value(call.status_failed);
            f.status_reverted.append_value(call.status_reverted);
            append_fork_step(&mut self.fork, event);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.canonical.len()
    }

    pub(super) fn estimated_bytes(&mut self) -> usize {
        self.canonical.estimated_bytes()
            + self.transaction.as_ref().map_or(0, |(hash, index, pos)| {
                hash.estimated_bytes() + est_u32(index) + est_u32(pos)
            })
            + firehose_parquet::traits::est_u64(&self.block_number)
            + est_u32(&self.position)
            + self.log.estimated_bytes()
            + est_fork_step(&self.fork)
    }

    pub(super) fn finish(&mut self) -> Result<RecordBatch> {
        let mut columns = self.canonical.finish();
        columns.push(Arc::new(self.block_number.finish()));
        if let Some((hash, index, pos)) = &mut self.transaction {
            columns.push(hash.finish());
            columns.push(Arc::new(index.finish()));
            columns.push(Arc::new(pos.finish()));
        }
        columns.push(Arc::new(self.position.finish()));
        columns.extend(self.log.finish());
        finish_fork_step(&mut self.fork, &mut columns);
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

columns! {
    ReceiptColumns {
        receipt_log_position: UInt32Builder => false,
        call_position: UInt32Builder => true,
        call_log_position: UInt32Builder => true,
        topics: BytesListColumn => false,
    }
}

impl ReceiptColumns {
    /// Only resolve one-to-one matches. A zero or repeated ordinal, a
    /// reverted frame, or unequal indexes/payload all leave the link null.
    pub(super) fn append(&mut self, tx: &eth::TransactionTrace) {
        let Some(receipt) = &tx.receipt else { return };
        if receipt.logs.is_empty() {
            return;
        }
        let mut owners = HashMap::new();
        for (p, call) in tx
            .calls
            .iter()
            .enumerate()
            .filter(|(_, c)| !c.state_reverted)
        {
            for (q, log) in call.logs.iter().enumerate().filter(|(_, l)| l.ordinal != 0) {
                owners
                    .entry(log.ordinal)
                    .and_modify(|owner| *owner = None)
                    .or_insert(Some((p as u32, q as u32, log)));
            }
        }
        let mut seen = std::collections::HashSet::new();
        for log in &receipt.logs {
            if !seen.insert(log.ordinal) {
                owners.remove(&log.ordinal);
            }
        }
        for (i, log) in receipt.logs.iter().enumerate() {
            let owner = owners
                .remove(&log.ordinal)
                .flatten()
                .filter(|(_, _, other)| log == *other);
            self.receipt_log_position.append_value(i as u32);
            self.call_position.append_option(owner.map(|o| o.0));
            self.call_log_position.append_option(owner.map(|o| o.1));
            for topic in &log.topics {
                self.topics.append_value(topic);
            }
            self.topics.append(true);
        }
    }
}
