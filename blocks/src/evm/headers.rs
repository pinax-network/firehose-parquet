//! Header, transaction and withdrawal evidence added by raw EVM v2.
//! The canonical columns on an uncle identify its *including* block.
//! Its own number, hash and timestamp belong to the supplied uncle header.

use super::{columns::columns, decimal, proto::eth};
use arrow::array::{
    ArrayRef, BooleanBuilder, Int32Builder, Int64Builder, StringBuilder, UInt32Builder,
    UInt64Builder,
};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use firehose_parquet::encode::{BytesColumn, EncodeBytes};
use firehose_parquet::traits::{
    append_fork_step, canonical_fields_with_encoding, est_fork_step, finish_fork_step,
    fork_step_builder, push_fork_step_field, CanonicalBuilder, ForkStepBuilder, PreparedIdentity,
    StreamEvent,
};
use prost::Message;
use std::sync::Arc;

columns! {
    Blocks {
        ver: Int32Builder => false,
        detail_level_code: Int32Builder => false,
        num_uncles: UInt32Builder => false,
        payload_length: UInt64Builder => false,
        header_present: BooleanBuilder => false,
        header_number: UInt64Builder => true,
        header_hash: BytesColumn => true,
        header_timestamp_seconds: Int64Builder => true,
        header_timestamp_nanos: Int32Builder => true,
    }
}

// Both block and uncle headers can carry these fields. A present zero total
// difficulty or empty optional byte string must remain distinct from NULL.
columns! {
    HeaderExtensions {
        total_difficulty: StringBuilder => true,
        slot_number: UInt64Builder => true,
        block_access_list_hash: BytesColumn => true,
        block_access_list_rlp: BytesColumn => true,
        tx_dependency: BytesColumn => true,
        morph_next_l1_msg_index: UInt64Builder => true,
    }
}

columns! {
    Transactions {
        tx_position: UInt32Builder => false,
        type_code: Int32Builder => false,
        status_code: Int32Builder => false,
        value_present: BooleanBuilder => false,
        public_key: BytesColumn => false,
        receipt_present: BooleanBuilder => false,
        receipt_state_root: BytesColumn => true,
        num_calls: UInt32Builder => false,
        num_logs: UInt32Builder => true,
        account_abstraction_trx_input: BytesColumn => true,
        account_abstraction_trx_output: BytesColumn => true,
        payer: BytesColumn => true,
        num_call_phases: UInt32Builder => true,
        committed_phases: UInt64Builder => true,
        morph_trx_input: BytesColumn => true,
        morph_l1_message_trx_input: BytesColumn => true,
        morph_trx_output: BytesColumn => true,
    }
}

columns! {
    Withdrawals {
        withdrawal_position: UInt32Builder => false,
    }
}

columns! {
    Uncles {
        block_number: UInt64Builder => false,
        uncle_position: UInt32Builder => false,
        number: UInt64Builder => false,
        hash: BytesColumn => false,
        timestamp_seconds: Int64Builder => true,
        timestamp_nanos: Int32Builder => true,
        parent_hash: BytesColumn => false,
        uncle_hash: BytesColumn => false,
        coinbase: BytesColumn => false,
        state_root: BytesColumn => false,
        transactions_root: BytesColumn => false,
        receipt_root: BytesColumn => false,
        logs_bloom: BytesColumn => false,
        difficulty: StringBuilder => true,
        gas_limit: UInt64Builder => false,
        gas_used: UInt64Builder => false,
        extra_data: BytesColumn => false,
        mix_hash: BytesColumn => false,
        nonce: UInt64Builder => false,
        base_fee_per_gas: StringBuilder => true,
        withdrawals_root: BytesColumn => false,
        blob_gas_used: UInt64Builder => true,
        excess_blob_gas: UInt64Builder => true,
        parent_beacon_root: BytesColumn => true,
        requests_hash: BytesColumn => true,
    }
}

fn optional_bytes(column: &mut BytesColumn, bytes: Option<&[u8]>) {
    match bytes {
        Some(value) => column.append_value(value),
        None => column.append_null(),
    }
}

fn optional_decimal(column: &mut StringBuilder, value: Option<&eth::BigInt>) {
    match value {
        Some(value) => decimal::append_decimal(column, &value.bytes),
        None => column.append_null(),
    }
}

/// Preserve typed extensions, including repeated entries, empty phases and
/// oneofs, as protobuf messages. These are re-encoded known fields. The
/// delivered byte length is taken before decoding the original block.
fn message(column: &mut BytesColumn, value: Option<&impl Message>) {
    match value {
        Some(value) => column.append_value(&value.encode_to_vec()),
        None => column.append_null(),
    }
}

impl HeaderExtensions {
    #[allow(deprecated)] // Older versions still carry total_difficulty.
    fn append(&mut self, header: Option<&eth::BlockHeader>) {
        optional_decimal(
            &mut self.total_difficulty,
            header.and_then(|h| h.total_difficulty.as_ref()),
        );
        self.slot_number
            .append_option(header.and_then(|h| h.slot_number));
        optional_bytes(
            &mut self.block_access_list_hash,
            header.and_then(|h| h.block_access_list_hash.as_deref()),
        );
        optional_bytes(
            &mut self.block_access_list_rlp,
            header.and_then(|h| h.block_access_list_rlp.as_deref()),
        );
        message(
            &mut self.tx_dependency,
            header.and_then(|h| h.tx_dependency.as_ref()),
        );
        self.morph_next_l1_msg_index
            .append_option(header.and_then(|h| h.morph_next_l1_msg_index));
    }
}

impl Transactions {
    fn append(&mut self, position: u32, tx: &eth::TransactionTrace) {
        let receipt = tx.receipt.as_ref();
        self.tx_position.append_value(position);
        self.type_code.append_value(tx.r#type);
        self.status_code.append_value(tx.status);
        self.value_present.append_value(tx.value.is_some());
        self.public_key.append_value(&tx.public_key);
        self.receipt_present.append_value(receipt.is_some());
        optional_bytes(
            &mut self.receipt_state_root,
            receipt.map(|r| r.state_root.as_ref()),
        );
        self.num_calls.append_value(tx.calls.len() as u32);
        self.num_logs
            .append_option(receipt.map(|r| r.logs.len() as u32));

        let input = tx.account_abstraction_trx_input.as_ref();
        let output = receipt.and_then(|r| r.account_abstraction_trx_output.as_ref());
        message(&mut self.account_abstraction_trx_input, input);
        message(&mut self.account_abstraction_trx_output, output);
        optional_bytes(&mut self.payer, input.map(|i| i.payer.as_ref()));
        self.num_call_phases
            .append_option(input.map(|i| i.call_phases.len() as u32));
        self.committed_phases
            .append_option(output.map(|o| o.committed_phases));
        message(&mut self.morph_trx_input, tx.morph_trx_input.as_ref());
        message(
            &mut self.morph_l1_message_trx_input,
            tx.morph_l1_message_trx_input.as_ref(),
        );
        message(
            &mut self.morph_trx_output,
            receipt.and_then(|r| r.morph_trx_output.as_ref()),
        );
    }
}

impl Uncles {
    fn append(&mut self, block_number: u64, position: u32, header: &eth::BlockHeader) {
        self.block_number.append_value(block_number);
        self.uncle_position.append_value(position);
        self.number.append_value(header.number);
        self.hash.append_value(&header.hash);
        let timestamp = header.timestamp.as_ref();
        self.timestamp_seconds
            .append_option(timestamp.map(|t| t.seconds));
        self.timestamp_nanos
            .append_option(timestamp.map(|t| t.nanos));
        self.parent_hash.append_value(&header.parent_hash);
        self.uncle_hash.append_value(&header.uncle_hash);
        self.coinbase.append_value(&header.coinbase);
        self.state_root.append_value(&header.state_root);
        self.transactions_root
            .append_value(&header.transactions_root);
        self.receipt_root.append_value(&header.receipt_root);
        self.logs_bloom.append_value(&header.logs_bloom);
        optional_decimal(&mut self.difficulty, header.difficulty.as_ref());
        self.gas_limit.append_value(header.gas_limit);
        self.gas_used.append_value(header.gas_used);
        self.extra_data.append_value(&header.extra_data);
        self.mix_hash.append_value(&header.mix_hash);
        self.nonce.append_value(header.nonce);
        optional_decimal(&mut self.base_fee_per_gas, header.base_fee_per_gas.as_ref());
        self.withdrawals_root.append_value(&header.withdrawals_root);
        self.blob_gas_used.append_option(header.blob_gas_used);
        self.excess_blob_gas.append_option(header.excess_blob_gas);
        optional_bytes(
            &mut self.parent_beacon_root,
            header.parent_beacon_root.as_deref(),
        );
        optional_bytes(&mut self.requests_hash, header.requests_hash.as_deref());
    }
}

pub(super) struct Headers {
    blocks: Blocks,
    extensions: HeaderExtensions,
    transactions: Transactions,
    withdrawals: Withdrawals,
    uncles: Uncles,
    uncle_extensions: HeaderExtensions,
    uncle_schema: Arc<Schema>,
    canonical: CanonicalBuilder,
    fork_step: Option<ForkStepBuilder>,
}

impl Headers {
    pub(super) fn new(fork: bool, encoding: &EncodeBytes) -> Self {
        let uncles = Uncles::new(encoding);
        let uncle_extensions = HeaderExtensions::new(encoding);
        let mut fields = canonical_fields_with_encoding(encoding);
        fields.extend(uncles.fields());
        fields.extend(uncle_extensions.fields());
        push_fork_step_field(&mut fields, fork);
        Self {
            blocks: Blocks::new(encoding),
            extensions: HeaderExtensions::new(encoding),
            transactions: Transactions::new(encoding),
            withdrawals: Withdrawals::new(encoding),
            uncles,
            uncle_extensions,
            uncle_schema: Arc::new(Schema::new(fields)),
            canonical: CanonicalBuilder::with_encoding(encoding),
            fork_step: fork_step_builder(fork),
        }
    }

    pub(super) fn append(
        &mut self,
        block: &eth::Block,
        payload_len: usize,
        identity: &PreparedIdentity,
        event: StreamEvent<'_>,
    ) {
        let header = block.header.as_ref();
        let timestamp = header.and_then(|h| h.timestamp.as_ref());
        let b = &mut self.blocks;
        b.ver.append_value(block.ver);
        b.detail_level_code.append_value(block.detail_level);
        b.num_uncles.append_value(block.uncles.len() as u32);
        b.payload_length.append_value(payload_len as u64);
        b.header_present.append_value(header.is_some());
        b.header_number.append_option(header.map(|h| h.number));
        optional_bytes(&mut b.header_hash, header.map(|h| h.hash.as_ref()));
        b.header_timestamp_seconds
            .append_option(timestamp.map(|t| t.seconds));
        b.header_timestamp_nanos
            .append_option(timestamp.map(|t| t.nanos));
        self.extensions.append(header);

        for (position, tx) in block.transaction_traces.iter().enumerate() {
            self.transactions.append(position as u32, tx);
        }
        for position in 0..block.withdrawals.len() {
            self.withdrawals
                .withdrawal_position
                .append_value(position as u32);
        }
        for (position, uncle) in block.uncles.iter().enumerate() {
            self.canonical.append(identity);
            self.uncles.append(block.number, position as u32, uncle);
            self.uncle_extensions.append(Some(uncle));
            append_fork_step(&mut self.fork_step, event);
        }
    }

    pub(super) fn flush_uncles(&mut self) -> anyhow::Result<RecordBatch> {
        let mut arrays = self.canonical.finish();
        arrays.extend(self.uncles.finish());
        arrays.extend(self.uncle_extensions.finish());
        finish_fork_step(&mut self.fork_step, &mut arrays);
        Ok(RecordBatch::try_new(self.uncle_schema.clone(), arrays)?)
    }

    // The mapper already counts block, transaction and withdrawal rows.
    pub(super) fn max_table_rows(&self) -> usize {
        self.canonical.len()
    }

    pub(super) fn estimated_bytes(&mut self, table: &str) -> usize {
        match table {
            "blocks" => self.blocks.estimated_bytes() + self.extensions.estimated_bytes(),
            "transactions" => self.transactions.estimated_bytes(),
            "withdrawals" => self.withdrawals.estimated_bytes(),
            "uncles" => {
                self.canonical.estimated_bytes()
                    + self.uncles.estimated_bytes()
                    + self.uncle_extensions.estimated_bytes()
                    + est_fork_step(&self.fork_step)
            }
            _ => 0,
        }
    }

    pub(super) fn fields(&self, table: &str) -> Vec<Field> {
        match table {
            "blocks" => {
                let mut fields = self.blocks.fields();
                fields.extend(self.extensions.fields());
                fields
            }
            "transactions" => self.transactions.fields(),
            "withdrawals" => self.withdrawals.fields(),
            _ => Vec::new(),
        }
    }

    pub(super) fn finish(&mut self, table: &str) -> Vec<ArrayRef> {
        match table {
            "blocks" => {
                let mut arrays = self.blocks.finish();
                arrays.extend(self.extensions.finish());
                arrays
            }
            "transactions" => self.transactions.finish(),
            "withdrawals" => self.withdrawals.finish(),
            _ => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Int32Type, Int64Type, UInt32Type, UInt64Type};
    use firehose_parquet::traits::BlockIdentity;

    fn extras(headers: &mut Headers, table: &str) -> RecordBatch {
        let fields = headers.fields(table);
        RecordBatch::try_new(Arc::new(Schema::new(fields)), headers.finish(table)).unwrap()
    }

    #[test]
    #[allow(deprecated)]
    fn including_block_and_uncle_headers_have_independent_identities() {
        let encoding = EncodeBytes::Hex;
        let id = PreparedIdentity::new(
            &BlockIdentity {
                block_num: 100,
                block_id: "ab".into(),
                timestamp: 1234,
                ..Default::default()
            },
            &encoding,
        )
        .unwrap();
        let block = eth::Block {
            ver: 3,
            number: 100,
            size: 999,
            header: Some(eth::BlockHeader {
                number: 100,
                hash: vec![0xab].into(),
                timestamp: Some(prost_types::Timestamp {
                    seconds: 1233,
                    nanos: 999_000_001,
                }),
                total_difficulty: Some(eth::BigInt::default()),
                block_access_list_rlp: Some(vec![0xc0].into()),
                ..Default::default()
            }),
            uncles: vec![
                eth::BlockHeader {
                    number: 98,
                    hash: vec![0x11].into(),
                    nonce: u64::MAX,
                    timestamp: Some(prost_types::Timestamp {
                        seconds: 998,
                        nanos: 17,
                    }),
                    total_difficulty: Some(eth::BigInt {
                        bytes: vec![1, 0].into(),
                    }),
                    parent_beacon_root: Some(Default::default()),
                    ..Default::default()
                },
                eth::BlockHeader {
                    number: 99,
                    hash: vec![0x22].into(),
                    ..Default::default()
                },
            ],
            withdrawals: vec![eth::Withdrawal::default(), eth::Withdrawal::default()],
            ..Default::default()
        };
        let mut headers = Headers::new(true, &encoding);
        let empty_bytes = headers.estimated_bytes("uncles");
        let event = StreamEvent::new(Some("UNDO"), 25);
        headers.append(&block, 217, &id, event);
        headers.append(&eth::Block::default(), 0, &id, event);
        assert!(headers.estimated_bytes("uncles") > empty_bytes);
        assert_eq!(headers.max_table_rows(), 2);
        let uncles = headers.flush_uncles().unwrap();
        assert_eq!(headers.max_table_rows(), 0);
        assert_eq!(headers.estimated_bytes("uncles"), empty_bytes);
        assert_eq!(headers.flush_uncles().unwrap().num_rows(), 0);
        assert_eq!(uncles.schema(), headers.uncle_schema);
        let u = |name| uncles.column_by_name(name).unwrap();
        assert_eq!(
            u("block_num").as_primitive::<UInt64Type>().values(),
            &[100, 100]
        );
        assert_eq!(u("block_id").as_string::<i32>().value(1), "0xab");
        assert_eq!(u("number").as_primitive::<UInt64Type>().values(), &[98, 99]);
        assert_eq!(u("hash").as_string::<i32>().value(1), "0x22");
        assert_eq!(
            u("uncle_position").as_primitive::<UInt32Type>().values(),
            &[0, 1]
        );
        assert_eq!(
            u("timestamp_seconds").as_primitive::<Int64Type>().value(0),
            998
        );
        assert_eq!(
            u("timestamp_nanos").as_primitive::<Int32Type>().value(0),
            17
        );
        assert!(u("timestamp_nanos").is_null(1));
        assert_eq!(u("nonce").as_primitive::<UInt64Type>().value(0), u64::MAX);
        assert_eq!(u("total_difficulty").as_string::<i32>().value(0), "256");
        assert!(u("total_difficulty").is_null(1));
        assert_eq!(u("parent_beacon_root").as_string::<i32>().value(0), "0x");
        assert!(u("parent_beacon_root").is_null(1));
        assert_eq!(
            u("stream_ordinal").as_primitive::<UInt64Type>().value(1),
            25
        );

        let blocks = extras(&mut headers, "blocks");
        let b = |name| blocks.column_by_name(name).unwrap();
        assert_eq!(b("ver").as_primitive::<Int32Type>().value(0), 3);
        assert_eq!(
            b("num_uncles").as_primitive::<UInt32Type>().values(),
            &[2, 0]
        );
        assert_eq!(
            b("payload_length").as_primitive::<UInt64Type>().value(0),
            217
        );
        assert_eq!(
            b("header_timestamp_nanos")
                .as_primitive::<Int32Type>()
                .value(0),
            999_000_001
        );
        assert_eq!(
            b("block_access_list_rlp").as_string::<i32>().value(0),
            "0xc0"
        );
        assert_eq!(b("total_difficulty").as_string::<i32>().value(0), "0");
        assert!(b("total_difficulty").is_null(1));
        assert!(!b("header_present").as_boolean().value(1));
        assert!(b("header_hash").is_null(1));
        let withdrawals = extras(&mut headers, "withdrawals");
        assert_eq!(
            withdrawals.column(0).as_primitive::<UInt32Type>().values(),
            &[0, 1]
        );
    }

    #[test]
    fn transaction_extensions_preserve_phase_links_and_distinguish_missing_receipts() {
        let input = eth::AccountAbstractionTrxInput {
            payer: vec![0x17; 20].into(),
            call_phases: vec![
                eth::AccountAbstractionCallPhase {
                    calls: vec![eth::AccountAbstractionCallInput {
                        call_index: 2,
                        ..Default::default()
                    }],
                },
                eth::AccountAbstractionCallPhase::default(),
            ],
            ..Default::default()
        };
        let tx = eth::TransactionTrace {
            r#type: 121,
            status: 2,
            index: 7,
            public_key: vec![0x31; 64].into(),
            account_abstraction_trx_input: Some(input.clone()),
            receipt: Some(eth::TransactionReceipt {
                state_root: vec![0x42; 32].into(),
                account_abstraction_trx_output: Some(eth::AccountAbstractionTrxOutput {
                    committed_phases: 1,
                }),
                ..Default::default()
            }),
            calls: vec![
                eth::Call::default(),
                eth::Call {
                    logs: vec![eth::Log::default()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let unknown = eth::TransactionTrace {
            r#type: 999,
            status: -1,
            value: Some(eth::BigInt::default()),
            ..Default::default()
        };
        let mut headers = Headers::new(false, &EncodeBytes::Binary);
        headers.transactions.append(0, &tx);
        headers.transactions.append(1, &unknown);
        let txs = extras(&mut headers, "transactions");
        let t = |name| txs.column_by_name(name).unwrap();
        assert_eq!(
            t("tx_position").as_primitive::<UInt32Type>().values(),
            &[0, 1]
        );
        assert_eq!(
            t("type_code").as_primitive::<Int32Type>().values(),
            &[121, 999]
        );
        assert_eq!(
            t("status_code").as_primitive::<Int32Type>().values(),
            &[2, -1]
        );
        assert!(!t("value_present").as_boolean().value(0));
        assert!(t("value_present").as_boolean().value(1));
        assert_eq!(t("num_calls").as_primitive::<UInt32Type>().value(0), 2);
        assert_eq!(t("num_logs").as_primitive::<UInt32Type>().value(0), 0);
        assert!(t("num_logs").is_null(1));
        assert!(t("receipt_state_root").is_null(1));
        assert_eq!(
            t("receipt_state_root").as_binary::<i32>().value(0),
            &[0x42; 32]
        );
        assert_eq!(t("public_key").as_binary::<i32>().value(0), &[0x31; 64]);
        assert_eq!(
            t("num_call_phases").as_primitive::<UInt32Type>().value(0),
            2
        );
        assert_eq!(
            t("committed_phases").as_primitive::<UInt64Type>().value(0),
            1
        );
        assert_eq!(t("payer").as_binary::<i32>().value(0), &[0x17; 20]);
        let encoded = t("account_abstraction_trx_input").as_binary::<i32>();
        assert_eq!(
            eth::AccountAbstractionTrxInput::decode(encoded.value(0)).unwrap(),
            input
        );
        assert!(encoded.is_null(1));
    }
}
