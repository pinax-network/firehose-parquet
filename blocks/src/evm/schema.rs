use arrow::datatypes::{DataType, Field, Schema};
use firehose_parquet::encode::{bytes_data_type, BytesListColumn, EncodeBytes};
use firehose_parquet::ingest::{
    EvmOptInGroup, EVM_ACCOUNT_CREATION_TABLES, EVM_GAS_CHANGE_TABLES, EVM_KECCAK_PREIMAGE_TABLES,
    EVM_RAW_V2_ADDITIONS, EVM_SYSTEM_NONCE_CHANGE_TABLES,
};
use firehose_parquet::traits::{
    canonical_fields_with_encoding, enum_data_type, push_fork_step_field,
};

// ==========================================================================
// Standard tables (BASE detail level)
// ==========================================================================

pub fn blocks_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("number", DataType::UInt64, false),
        Field::new("hash", bd.clone(), false),
        Field::new("parent_hash", bd.clone(), false),
        Field::new("gas_used", DataType::UInt64, false),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("base_fee_per_gas", DataType::Utf8, true),
        Field::new("coinbase", bd.clone(), false),
        Field::new("size", DataType::UInt64, false),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("state_root", bd.clone(), false),
        Field::new("transactions_root", bd.clone(), false),
        Field::new("receipt_root", bd.clone(), false),
        Field::new("difficulty", DataType::Utf8, true),
        Field::new("mix_hash", bd.clone(), false),
        Field::new("extra_data", bd.clone(), false),
        Field::new("num_transactions", DataType::UInt32, false),
        Field::new("detail_level", enum_data_type(), false),
        Field::new("uncle_hash", bd.clone(), false),
        Field::new("logs_bloom", bd.clone(), false),
        Field::new("withdrawals_root", bd.clone(), true),
        Field::new("blob_gas_used", DataType::UInt64, true),
        Field::new("excess_blob_gas", DataType::UInt64, true),
        Field::new("parent_beacon_root", bd.clone(), true),
        Field::new("requests_hash", bd, true),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn transactions_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("index", DataType::UInt32, false),
        Field::new("hash", bd.clone(), false),
        Field::new("from", bd.clone(), false),
        Field::new("to", bd.clone(), false),
        Field::new("value", DataType::Utf8, false),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("gas_used", DataType::UInt64, false),
        Field::new("gas_price", DataType::Utf8, true),
        Field::new("type", enum_data_type(), false),
        Field::new("status", enum_data_type(), false),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("input", bd.clone(), false),
        Field::new("max_fee_per_gas", DataType::Utf8, true),
        Field::new("max_priority_fee_per_gas", DataType::Utf8, true),
        Field::new("cumulative_gas_used", DataType::UInt64, true),
        Field::new("v", bd.clone(), false),
        Field::new("r", bd.clone(), false),
        Field::new("s", bd.clone(), false),
        Field::new("return_data", bd.clone(), false),
        Field::new("logs_bloom", bd, true),
        Field::new("blob_gas", DataType::UInt64, true),
        Field::new("blob_gas_fee_cap", DataType::Utf8, true),
        Field::new("blob_hashes", BytesListColumn::data_type(encoding), false),
        Field::new("blob_gas_used", DataType::UInt64, true),
        Field::new("blob_gas_price", DataType::Utf8, true),
        Field::new("begin_ordinal", DataType::UInt64, false),
        Field::new("end_ordinal", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn logs_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        // Firehose transaction-relative Log.index (guaranteed at EXTENDED detail).
        Field::new("log_index", DataType::UInt32, false),
        // Firehose receipt Log.blockIndex, corresponding to JSON-RPC logIndex.
        Field::new("block_index", DataType::UInt32, false),
        Field::new("address", bd.clone(), false),
        Field::new("topic0", bd.clone(), true),
        Field::new("topic1", bd.clone(), true),
        Field::new("topic2", bd.clone(), true),
        Field::new("topic3", bd.clone(), true),
        Field::new("data", bd, true),
        Field::new("ordinal", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn withdrawals_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("index", DataType::UInt64, false),
        Field::new("validator_index", DataType::UInt64, false),
        Field::new("address", bd, false),
        Field::new("amount_gwei", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn access_lists_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("access_index", DataType::UInt32, false),
        Field::new("address", bd, false),
        Field::new("storage_keys", BytesListColumn::data_type(encoding), false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn set_code_authorizations_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("authorization_index", DataType::UInt32, false),
        Field::new("chain_id", DataType::Utf8, false),
        Field::new("address", bd.clone(), true),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("v", DataType::UInt32, false),
        Field::new("r", bd.clone(), false),
        Field::new("s", bd.clone(), false),
        Field::new("authority", bd, true),
        Field::new("discarded", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

// ==========================================================================
// Extended tables (EXTENDED detail level only)
// ==========================================================================

pub fn calls_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("parent_index", DataType::UInt32, false),
        Field::new("depth", DataType::UInt32, false),
        Field::new("call_type", enum_data_type(), false),
        Field::new("caller", bd.clone(), false),
        Field::new("address", bd.clone(), false),
        Field::new("value", DataType::Utf8, false),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("gas_consumed", DataType::UInt64, false),
        Field::new("input", bd.clone(), false),
        Field::new("output", bd.clone(), false),
        Field::new("status_failed", DataType::Boolean, false),
        Field::new("status_reverted", DataType::Boolean, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("executed_code", DataType::Boolean, false),
        Field::new("suicide", DataType::Boolean, false),
        Field::new("failure_reason", DataType::Utf8, true),
        Field::new("address_delegates_to", bd, true),
        Field::new("begin_ordinal", DataType::UInt64, false),
        Field::new("end_ordinal", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn balance_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd, false),
        Field::new("old_value", DataType::Utf8, false),
        Field::new("new_value", DataType::Utf8, false),
        Field::new("reason", enum_data_type(), false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("persisted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn code_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd.clone(), false),
        Field::new("old_hash", bd.clone(), false),
        Field::new("new_hash", bd.clone(), false),
        Field::new("old_code", bd.clone(), false),
        Field::new("new_code", bd, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("persisted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn storage_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd.clone(), false),
        Field::new("key", bd.clone(), false),
        Field::new("old_value", bd.clone(), false),
        Field::new("new_value", bd, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("persisted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn nonce_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd, false),
        Field::new("old_value", DataType::UInt64, false),
        Field::new("new_value", DataType::UInt64, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("persisted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn gas_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("old_value", DataType::UInt64, false),
        Field::new("new_value", DataType::UInt64, false),
        Field::new("reason", enum_data_type(), false),
        Field::new("state_reverted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn account_creations_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("account", bd, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("persisted", DataType::Boolean, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

// ==========================================================================
// System tables (block-level events without tx_hash)
// ==========================================================================

pub fn system_calls_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("parent_index", DataType::UInt32, false),
        Field::new("depth", DataType::UInt32, false),
        Field::new("call_type", enum_data_type(), false),
        Field::new("caller", bd.clone(), false),
        Field::new("address", bd.clone(), false),
        Field::new("value", DataType::Utf8, false),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("gas_consumed", DataType::UInt64, false),
        Field::new("input", bd.clone(), false),
        Field::new("output", bd.clone(), false),
        Field::new("status_failed", DataType::Boolean, false),
        Field::new("status_reverted", DataType::Boolean, false),
        Field::new("state_reverted", DataType::Boolean, false),
        Field::new("executed_code", DataType::Boolean, false),
        Field::new("suicide", DataType::Boolean, false),
        Field::new("failure_reason", DataType::Utf8, true),
        Field::new("address_delegates_to", bd, true),
        Field::new("begin_ordinal", DataType::UInt64, false),
        Field::new("end_ordinal", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_balance_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd, false),
        Field::new("old_value", DataType::Utf8, false),
        Field::new("new_value", DataType::Utf8, false),
        Field::new("reason", enum_data_type(), false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_code_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd.clone(), false),
        Field::new("old_hash", bd.clone(), false),
        Field::new("new_hash", bd.clone(), false),
        Field::new("old_code", bd.clone(), false),
        Field::new("new_code", bd, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_storage_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd.clone(), false),
        Field::new("key", bd.clone(), false),
        Field::new("old_value", bd.clone(), false),
        Field::new("new_value", bd, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_nonce_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("address", bd, false),
        Field::new("old_value", DataType::UInt64, false),
        Field::new("new_value", DataType::UInt64, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_gas_changes_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("old_value", DataType::UInt64, false),
        Field::new("new_value", DataType::UInt64, false),
        Field::new("reason", enum_data_type(), false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_account_creations_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("call_index", DataType::UInt32, true),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("account", bd, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn keccak_preimages_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend([
        Field::new("block_number", DataType::UInt64, false),
        Field::new("tx_hash", bd.clone(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("hash", bd.clone(), false),
        Field::new("preimage", bd, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

pub fn system_keccak_preimages_schema(include_fork_step: bool, encoding: &EncodeBytes) -> Schema {
    let bd = bytes_data_type(encoding);
    let mut fields = canonical_fields_with_encoding(encoding);
    fields.extend([
        Field::new("block_number", DataType::UInt64, false),
        Field::new("system_call_index", DataType::UInt32, false),
        Field::new("call_index", DataType::UInt32, false),
        Field::new("begin_ordinal", DataType::UInt64, false),
        Field::new("hash", bd.clone(), false),
        Field::new("preimage", bd, false),
    ]);
    push_fork_step_field(&mut fields, include_fork_step);
    Schema::new(fields)
}

/// Standard table names (available at BASE detail level).
pub const BASE_TABLE_NAMES: [&str; 6] = [
    "blocks",
    "transactions",
    "logs",
    "withdrawals",
    "access_lists",
    "set_code_authorizations",
];

/// Which opt-in groups of extended tables a mapper declares
/// ([`firehose_parquet::ingest::EVM_OPT_IN_TABLES`]): `--with-gas-changes`,
/// `--with-account-creations`, `--with-system-nonce-changes` and
/// `--with-keccak-preimages`. The default selects none.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OptInTables {
    /// `gas_changes` and `system_gas_changes`.
    pub gas_changes: bool,
    /// `account_creations` and `system_account_creations`.
    pub account_creations: bool,
    /// `system_nonce_changes`.
    pub system_nonce_changes: bool,
    /// `keccak_preimages` and `system_keccak_preimages`.
    pub keccak_preimages: bool,
    /// Use the complete v2 schemas and retain every frame's execution evidence.
    /// Selected as a single inventory with [`Self::V2`].
    pub raw_v2: bool,
}

impl OptInTables {
    /// The inventory of extended output by v1.6.0 or earlier.
    pub const LEGACY: Self = Self {
        gas_changes: true,
        account_creations: true,
        system_nonce_changes: true,
        keccak_preimages: false,
        raw_v2: false,
    };

    /// Every group, for the complete [`EXTENDED_TABLE_NAMES`] inventory.
    pub const ALL: Self = Self {
        keccak_preimages: true,
        ..Self::LEGACY
    };

    /// Raw v2 is a dataset version, independent of the v1 table group flags.
    pub const V2: Self = Self {
        raw_v2: true,
        ..Self::ALL
    };

    /// Each group with whether it is selected, in the order of
    /// [`firehose_parquet::ingest::EVM_OPT_IN_TABLES`].
    pub fn groups(self) -> [(EvmOptInGroup, bool); 4] {
        [
            (EVM_GAS_CHANGE_TABLES, self.gas_changes),
            (EVM_ACCOUNT_CREATION_TABLES, self.account_creations),
            (EVM_SYSTEM_NONCE_CHANGE_TABLES, self.system_nonce_changes),
            (EVM_KECCAK_PREIMAGE_TABLES, self.keccak_preimages),
        ]
    }

    /// Whether an extended mapper declares `table` for this dataset version.
    pub fn declares(self, table: &str) -> bool {
        if self.raw_v2 {
            return V2_TABLE_NAMES.contains(&table);
        }
        EXTENDED_TABLE_NAMES.contains(&table)
            && self
                .groups()
                .iter()
                .all(|(group, selected)| *selected || !group.tables.contains(&table))
    }
}

/// Extended table names (available at EXTENDED detail level), every
/// [`OptInTables`] group included.
pub const EXTENDED_TABLE_NAMES: [&str; 22] = [
    "blocks",
    "transactions",
    "logs",
    "withdrawals",
    "access_lists",
    "set_code_authorizations",
    "calls",
    "balance_changes",
    "code_changes",
    "storage_changes",
    "nonce_changes",
    "gas_changes",
    "account_creations",
    "keccak_preimages",
    "system_calls",
    "system_balance_changes",
    "system_code_changes",
    "system_storage_changes",
    "system_nonce_changes",
    "system_gas_changes",
    "system_account_creations",
    "system_keccak_preimages",
];

/// The v2 mapper keeps the v1 table order and adds three execution tables.
pub const V2_TABLE_NAMES: [&str; EXTENDED_TABLE_NAMES.len() + EVM_RAW_V2_ADDITIONS.len()] = {
    let mut tables = [""; EXTENDED_TABLE_NAMES.len() + EVM_RAW_V2_ADDITIONS.len()];
    let mut i = 0;
    while i < EXTENDED_TABLE_NAMES.len() {
        tables[i] = EXTENDED_TABLE_NAMES[i];
        i += 1;
    }
    while i < tables.len() {
        tables[i] = EVM_RAW_V2_ADDITIONS[i - EXTENDED_TABLE_NAMES.len()];
        i += 1;
    }
    tables
};
