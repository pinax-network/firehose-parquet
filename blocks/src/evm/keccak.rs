//! Keccak maps describe execution, including reverted frames. These are raw
//! tracer observations, independent of the persistence rules for state changes.

use super::{proto::eth, schema};
use anyhow::{ensure, Context, Result};
use arrow::array::{ArrayRef, UInt32Builder, UInt64Builder};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use firehose_parquet::encode::{BytesColumn, EncodeBytes};
use firehose_parquet::traits::{
    append_fork_step, est_fork_step, est_u32, est_u64, finish_fork_step, fork_step_builder,
    CanonicalBuilder, ForkStepBuilder, PreparedIdentity, StreamEvent,
};
use std::{collections::HashMap, sync::Arc};
use tiny_keccak::{Hasher, Keccak};

type Entry = ([u8; 32], Vec<u8>);

fn unprefixed(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

/// Sort on the decoded digest. The wire map can contain spelling aliases
/// (case or prefix) that would otherwise collide in the table's row key.
fn decode(call: &eth::Call, verify: bool) -> Result<Vec<Entry>> {
    let mut entries = Vec::with_capacity(call.keccak_preimages.len());
    for (hash, preimage) in &call.keccak_preimages {
        let mut digest = [0; 32];
        hex::decode_to_slice(unprefixed(hash), &mut digest)
            .context("expected a 32-byte Keccak hash")?;
        let bytes = hex::decode(unprefixed(preimage)).context("invalid Keccak preimage hex")?;
        if verify {
            let mut calculated = [0; 32];
            let mut hasher = Keccak::v256();
            hasher.update(&bytes);
            hasher.finalize(&mut calculated);
            ensure!(
                calculated == digest,
                "Keccak digest does not match preimage"
            );
        }
        entries.push((digest, bytes));
    }
    entries.sort_unstable_by_key(|e| e.0);
    ensure!(
        !entries.windows(2).any(|pair| pair[0].0 == pair[1].0),
        "duplicate Keccak hash after hex normalization"
    );
    Ok(entries)
}

/// The two tables share their identity, indices, payload and fork columns.
/// Each has one more column, tx_hash or begin_ordinal, respectively.
pub(super) struct KeccakPreimages {
    transaction: Table,
    tx_hash: BytesColumn,
    system: Table,
    begin_ordinal: UInt64Builder,
}

impl KeccakPreimages {
    pub(super) fn new(fork: bool, enc: &EncodeBytes) -> Self {
        Self {
            transaction: Table::new(schema::keccak_preimages_schema(fork, enc), fork, enc),
            tx_hash: BytesColumn::new(enc),
            system: Table::new(schema::system_keccak_preimages_schema(fork, enc), fork, enc),
            begin_ordinal: UInt64Builder::new(),
        }
    }

    pub(super) fn append_block(
        &mut self,
        block: &eth::Block,
        identity: &PreparedIdentity,
        event: StreamEvent<'_>,
        verify: bool,
        include: impl Fn(&eth::TransactionTrace) -> bool,
    ) -> Result<()> {
        // Decode both scopes before mutating either builder. An invalid map
        // cannot leave a partial block in a later flush.
        let number = block.number;
        let mut transactions = Vec::new();
        let mut system = Vec::new();
        for tx in &block.transaction_traces {
            if !include(tx) {
                continue;
            }
            for call in &tx.calls {
                if !call.keccak_preimages.is_empty() {
                    let entries = decode(call, verify).with_context(|| {
                        format!(
                            "keccak_preimages block {number}, tx {}, call {}",
                            tx.index, call.index
                        )
                    })?;
                    transactions.push((tx, call.index, entries));
                }
            }
        }
        // call.index is local to the system call's trace and may repeat.
        for (position, call) in block.system_calls.iter().enumerate() {
            if !call.keccak_preimages.is_empty() {
                let entries = decode(call, verify).with_context(|| {
                    format!("system_keccak_preimages block {number}, system call {position}")
                })?;
                system.push((u32::try_from(position)?, call, entries));
            }
        }

        for (tx, call_index, entries) in transactions {
            for entry in entries {
                self.tx_hash.append_value(&tx.hash);
                self.transaction
                    .append(number, tx.index, call_index, entry, identity, event);
            }
        }
        for (position, call, entries) in system {
            for entry in entries {
                self.begin_ordinal.append_value(call.begin_ordinal);
                self.system
                    .append(number, position, call.index, entry, identity, event);
            }
        }
        Ok(())
    }

    pub(super) fn max_table_rows(&self) -> usize {
        self.transaction
            .canonical
            .len()
            .max(self.system.canonical.len())
    }

    pub(super) fn total_rows(&self) -> usize {
        self.transaction.canonical.len() + self.system.canonical.len()
    }

    pub(super) fn transaction_bytes(&self) -> usize {
        self.transaction.estimated_bytes() + self.tx_hash.estimated_bytes()
    }

    pub(super) fn system_bytes(&self) -> usize {
        self.system.estimated_bytes() + est_u64(&self.begin_ordinal)
    }

    pub(super) fn flush(&mut self, batches: &mut HashMap<String, RecordBatch>) -> Result<()> {
        let tx_hash = self.tx_hash.finish();
        let begin_ordinal = Arc::new(self.begin_ordinal.finish());
        batches.insert(
            "keccak_preimages".into(),
            self.transaction
                .finish(|index, call| [tx_hash, index, call])?,
        );
        batches.insert(
            "system_keccak_preimages".into(),
            self.system
                .finish(|index, call| [index, call, begin_ordinal])?,
        );
        Ok(())
    }
}

struct Table {
    schema: Arc<Schema>,
    canonical: CanonicalBuilder,
    block_number: UInt64Builder,
    index: UInt32Builder,
    call_index: UInt32Builder,
    hash: BytesColumn,
    preimage: BytesColumn,
    fork_step: Option<ForkStepBuilder>,
}

impl Table {
    fn new(schema: Schema, fork: bool, enc: &EncodeBytes) -> Self {
        Self {
            schema: Arc::new(schema),
            canonical: CanonicalBuilder::with_encoding(enc),
            block_number: UInt64Builder::new(),
            index: UInt32Builder::new(),
            call_index: UInt32Builder::new(),
            hash: BytesColumn::new(enc),
            preimage: BytesColumn::new(enc),
            fork_step: fork_step_builder(fork),
        }
    }

    fn append(
        &mut self,
        number: u64,
        index: u32,
        call_index: u32,
        (hash, preimage): Entry,
        identity: &PreparedIdentity,
        event: StreamEvent<'_>,
    ) {
        self.canonical.append(identity);
        self.block_number.append_value(number);
        self.index.append_value(index);
        self.call_index.append_value(call_index);
        self.hash.append_value(&hash);
        self.preimage.append_value(&preimage);
        append_fork_step(&mut self.fork_step, event);
    }

    fn estimated_bytes(&self) -> usize {
        self.canonical.estimated_bytes()
            + est_u64(&self.block_number)
            + est_u32(&self.index)
            + est_u32(&self.call_index)
            + self.hash.estimated_bytes()
            + self.preimage.estimated_bytes()
            + est_fork_step(&self.fork_step)
    }

    fn finish(
        &mut self,
        context: impl FnOnce(ArrayRef, ArrayRef) -> [ArrayRef; 3],
    ) -> Result<RecordBatch> {
        let mut columns = self.canonical.finish();
        columns.push(Arc::new(self.block_number.finish()));
        columns.extend(context(
            Arc::new(self.index.finish()),
            Arc::new(self.call_index.finish()),
        ));
        columns.push(self.hash.finish());
        columns.push(self.preimage.finish());
        finish_fork_step(&mut self.fork_step, &mut columns);
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}
