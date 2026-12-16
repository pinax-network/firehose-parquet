# Lending and AAVE governance schemas

The six `lending_*` tables preserve the [Substreams balance-state events](https://github.com/pinax-network/substreams-evm-balances/blob/93db9eb6a4a748e37b6bb520d384cd50b52e4d75/proto/v1/balance_state.proto). They supply inputs for historical valuation. A holder without an observed basis has an unknown position. Join positions and model inputs within a network by `protocol`, `chain_id`, `market` and `epoch`. Use the evaluation block’s clock and the model’s rounding rules.

All columns are required. Byte fields use lowercase `0x` hex, including `0x` for empty bytes. Enum columns use full protobuf names. An empty decimal field means the value was absent. The string `0` is an observed zero. Execution ordinals use unsigned decimal text to preserve all 64 bits. Cast to `DECIMAL(20,0)` for numeric sorting.

## Common columns

These four columns appear first in all seven tables.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `block_num` | BIGINT | Canonical EVM block height. |
| `block_id` | VARCHAR | Block hash, including the `0x` prefix. |
| `timestamp` | TIMESTAMPTZ | Block time in UTC with microsecond precision. |
| `protocol` | VARCHAR | Decoder producing the row. Keep this dimension when joining clocks and state. |

## `lending_clocks`

One row per processed block and lending protocol, including inactive blocks. The block identity is in the common columns. Compare the five counts with rows in the matching tables before evaluating a block.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `parent_hash` | VARCHAR | Hash of the previous block. |
| `timestamp_seconds` | BIGINT | Integer seconds from the upstream clock, used for accrual. |
| `state_root` | VARCHAR | State root committed by the header. |
| `producer_version` | BIGINT | Extended block producer version (`Block.ver`). |
| `spec_revision` | BIGINT | Revision of the upstream emission rules. |
| `package` | VARCHAR | Upstream package name. |
| `package_version` | VARCHAR | Upstream package version. |
| `parameters_sha256` | VARCHAR | SHA-256 of the exact parameter string as unprefixed hexadecimal. |
| `epoch_count` | BIGINT | Number of epoch rows in this block. |
| `dependency_count` | BIGINT | Number of dependency rows in this block. |
| `alias_count` | BIGINT | Number of alias rows in this block. |
| `holder_basis_count` | BIGINT | Number of holder rows in this block. |
| `global_state_count` | BIGINT | Number of global rows in this block. |

## `lending_epochs`

Lifecycle events establish or end a market model. Reaffirming a binding cannot restore continuity after invalidation or suspension. Start again from a verified checkpoint or fresh observations.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `market` | VARCHAR | Address of the market or interest-bearing token. |
| `epoch` | BIGINT | Market-specific binding sequence number. |
| `kind` | VARCHAR | Lifecycle event for the binding. |
| `family` | VARCHAR | Model family, such as Compound V3 Comet. |
| `model_id` | VARCHAR | Formula and rounding implementation identifier. |
| `source_pin` | VARCHAR | Source revision or reference used to establish the binding. |
| `implementation_revision` | VARCHAR | Revision reported by the contract when available. |
| `basis_kind` | VARCHAR | Units held by an account, such as shares or signed principal. |
| `basis_scale` | VARCHAR | Fixed-point denominator applied to the holder basis, if any. |
| `balance_rounding` | VARCHAR | Rounding rule for conversion to the observable balance. |
| `basis_bit_offset` | BIGINT | First bit of the basis within the stored word. |
| `basis_bit_width` | BIGINT | Number of bits in the basis. |
| `basis_signed` | BOOLEAN | Whether to interpret those bits as a signed integer. |
| `market_code_hash` | VARCHAR | Pinned market runtime hash, when supplied. |
| `implementation` | VARCHAR | Implementation address for a proxy market. |
| `implementation_code_hash` | VARCHAR | Pinned implementation runtime hash, when supplied. |
| `implementation_slot` | VARCHAR | Storage slot identifying the implementation. |
| `activation_block` | BIGINT | First block where this binding applies. |
| `activation_ordinal` | VARCHAR | First execution ordinal covered within the activation block. |
| `balance_asset` | VARCHAR | Asset in which the evaluated balance is denominated. |
| `balance_decimals` | BIGINT | Decimal places of the evaluated asset. |
| `basis_carryover` | BOOLEAN | Whether retained holder words are layout-compatible across a continuous transition. |
| `global_carryover` | BOOLEAN | Whether retained global inputs are compatible across a continuous transition. |
| `reason` | VARCHAR | Why the model was invalidated or suspended, if applicable. |
| `scope` | VARCHAR | Origin of the evidence, such as a transaction, block, system call or epoch. |
| `ordinal` | VARCHAR | Execution ordinal of the boundary or last observed write. |
| `transaction_index` | BIGINT | Position of the source transaction when applicable. |
| `transaction_hash` | VARCHAR | Transaction hash for transaction-scoped evidence. |
| `call_index` | BIGINT | Call position in the source trace or system call list. |
| `evidence_contract` | VARCHAR | Contract with a code or storage change affecting the binding. |
| `evidence_slot` | VARCHAR | Storage slot that changed, when applicable. |
| `evidence_previous_word` | VARCHAR | Value of the evidence slot before the change. |
| `evidence_word` | VARCHAR | Value of the evidence slot after the change. |
| `evidence_code_hash` | VARCHAR | New runtime hash on a code change. |

## `lending_dependencies`

Each row identifies one dependency of a market model. Follow `parent` to reconstruct indirect dependencies.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `market` | VARCHAR | Address of the market or interest-bearing token. |
| `epoch` | BIGINT | Market-specific binding sequence number. |
| `kind` | VARCHAR | Lifecycle event for the binding. |
| `role` | VARCHAR | Purpose of the dependency, such as the market’s interest rate model. |
| `contract` | VARCHAR | Address of this dependency. |
| `parent` | VARCHAR | Upstream dependency address, or `0x` for a direct market dependency. |
| `depth` | BIGINT | Distance from the market, beginning at one. |
| `binding` | VARCHAR | How the dependency identity was established. |
| `code_hash` | VARCHAR | Pinned dependency runtime hash, when supplied. |
| `pointer_contract` | VARCHAR | Contract holding the pointer. |
| `pointer_slot` | VARCHAR | Storage slot of the pointer. |
| `pointer_value` | VARCHAR | Expected pointer word. |
| `activation_block` | BIGINT | First block where this binding applies. |
| `source_pin` | VARCHAR | Source revision or reference used to establish the binding. |

## `lending_aliases`

Aliases expose the same economic balance at a different precision. Count it once. A projection without aliases still has this schema.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `kind` | VARCHAR | Relationship between primary and alias balances. |
| `event_kind` | VARCHAR | Event binding or reaffirming this alias. |
| `asset` | VARCHAR | Address exposing the alias balance. |
| `alias_of` | VARCHAR | Primary asset address, or `0x` for a native asset. |
| `asset_scale` | VARCHAR | Power of ten corresponding to the alias precision. |
| `alias_of_scale` | VARCHAR | Power of ten corresponding to the primary asset precision. |
| `asset_rounding` | VARCHAR | Rounding rule when converting primary units to the alias precision. |
| `log_emitter` | VARCHAR | Address emitting transfer logs for this asset, if applicable. |
| `activation_block` | BIGINT | First block where this binding applies. |
| `source_pin` | VARCHAR | Source revision or reference used to establish the binding. |

## `lending_holder_basis`

Each row describes a holder whose basis received a persisted write, even if the closing value equals the opening value. Aave uses scaled units, Compound V2 uses shares and Compound V3 uses signed principal. Negative principal records borrowing. Interest can change the evaluated amount without a new holder row.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `market` | VARCHAR | Address of the market or interest-bearing token. |
| `address` | VARCHAR | Holder address. |
| `epoch` | BIGINT | Market-specific binding sequence number. |
| `basis_kind` | VARCHAR | Units held by an account, such as shares or signed principal. |
| `value` | VARCHAR | Exact decimal value at the indicated boundary. |
| `previous_value` | VARCHAR | Value before the first included write, if observed. |
| `observation` | VARCHAR | How the value was obtained, such as a persisted write or a qualified constant. |
| `boundary` | VARCHAR | Whether the row is a single change, an end-of-block value or a declaration. |
| `scope` | VARCHAR | Origin of the evidence, such as a transaction, block, system call or epoch. |
| `ordinal` | VARCHAR | Execution ordinal of the boundary or last observed write. |
| `first_ordinal` | VARCHAR | Execution ordinal of the first included write or declaration. |
| `change_count` | BIGINT | Number of writes reduced into this row. |
| `transaction_index` | BIGINT | Position of the source transaction when applicable. |
| `transaction_hash` | VARCHAR | Transaction hash for transaction-scoped evidence. |
| `call_index` | BIGINT | Call position in the source trace or system call list. |
| `storage_contract` | VARCHAR | Contract whose storage or code establishes the value. |
| `storage_slot` | VARCHAR | Storage slot containing the observed field. |
| `raw_previous_word` | VARCHAR | Complete storage word before the first included write. |
| `raw_word` | VARCHAR | Complete storage word after the last included write. |
| `bit_offset` | BIGINT | First bit of the decoded field. |
| `bit_width` | BIGINT | Number of bits decoded from the word. |
| `signed` | BOOLEAN | Whether those bits use a signed two’s-complement representation. |

## `lending_global_state`

Each row describes one field. Within a valid epoch track the latest eligible observation per `(market, field, key)`. Recompute derived values at the evaluation block. An update to one field says nothing about any other field.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `chain_id` | BIGINT | Chain ID configured for this projection. |
| `market` | VARCHAR | Address of the market or interest-bearing token. |
| `epoch` | BIGINT | Market-specific binding sequence number. |
| `field` | VARCHAR | Protocol-specific field name, such as `STATE_FIELD_AAVE_LIQUIDITY_INDEX`. |
| `key` | VARCHAR | Mapping key, or `0x` for a scalar field. |
| `value` | VARCHAR | Exact decimal value at the indicated boundary. |
| `previous_value` | VARCHAR | Value before the first included write, if observed. |
| `scale` | VARCHAR | Fixed-point denominator of the value. |
| `observation` | VARCHAR | How the value was obtained, such as a persisted write or a qualified constant. |
| `boundary` | VARCHAR | Whether the row is a single change, an end-of-block value or a declaration. |
| `scope` | VARCHAR | Origin of the evidence, such as a transaction, block, system call or epoch. |
| `ordinal` | VARCHAR | Execution ordinal of the boundary or last observed write. |
| `first_ordinal` | VARCHAR | Execution ordinal of the first included write or declaration. |
| `change_count` | BIGINT | Number of writes reduced into this row. |
| `transaction_index` | BIGINT | Position of the source transaction when applicable. |
| `transaction_hash` | VARCHAR | Transaction hash for transaction-scoped evidence. |
| `call_index` | BIGINT | Call position in the source trace or system call list. |
| `log_index` | BIGINT | Position of the source log when the observation comes from a log. |
| `storage_contract` | VARCHAR | Contract whose storage or code establishes the value. |
| `storage_slot` | VARCHAR | Storage slot containing the observed field. |
| `raw_previous_word` | VARCHAR | Complete storage word before the first included write. |
| `raw_word` | VARCHAR | Complete storage word after the last included write. |
| `bit_offset` | BIGINT | First bit of the decoded field. |
| `bit_width` | BIGINT | Number of bits decoded from the word. |
| `signed` | BOOLEAN | Whether those bits use a signed two’s-complement representation. |

## `aave_governance_balances`

The `aave_governance` decoder emits a separate Ethereum AAVE closing amount. When supplementing `erc20_balances` from the same input and decoder revision, use only rows with `also_in_erc20 = false` to avoid counting a close twice.

| Column | SQL type | Meaning |
| --- | --- | --- |
| `contract_address` | VARCHAR | Ethereum AAVE governance token proxy address. |
| `address` | VARCHAR | Holder address. |
| `amount` | VARCHAR | Exact end-of-block token amount in base units as decimal text, including zero. |
| `also_in_erc20` | BOOLEAN | True when the generic ERC-20 decoder also emitted this exact close. |
