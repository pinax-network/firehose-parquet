# Failed transaction filtering

[Raw EVM v2](evm-v2.md) includes failed and reverted transactions and
every observed change. Use `persisted IS TRUE` for durable state effects.
An unknown verdict does not establish whether a change took effect.

| Flag | EVM | Solana, Antelope, Cosmos, NEAR |
|---|---|---|
| *(none)* | All execution | Failed transactions excluded |
| `--exclude-failed-transactions` | Rejected | Failed transactions excluded |
| `--include-failed-transactions` | Deprecated, no effect | Failed transactions included |

On chains with optional filtering, exclusion takes precedence and removes
the transaction and all its child rows. NEAR receipts are always written
([details](near.md#failed-receipts)). Bitcoin, Beacon, SEC and HyperCore have
no failed transactions.

## Failure conditions and outcome columns

| Chain | Failed when | Outcome columns |
|---|---|---|
| **EVM** | `status != SUCCEEDED` | `transactions.status`; `state_reverted` and `persisted` on state changes ([details](evm.md#persistent-state-changes-of-failed-transactions)) |
| **Solana** | `meta.err` has non-empty bytes | `transactions.success`; `transaction_success` on child tables ([details](solana.md#transaction-outcome-context)) |
| **Antelope** | the trace carries an exception, or its receipt status is not `EXECUTED`, `SOFTFAIL` or `DELAYED` (so `HARDFAIL`, `EXPIRED` and statuses without an execution fail) | `transactions.transaction_success`; `transaction_status` and `transaction_success` on `actions` and `db_ops` ([details](antelope.md#deferred-transactions-and-onerror)) |
| **NEAR** | the transaction's own outcome is `Failure` (an inclusion failure) | `transactions.status`. `receipt_status` on `receipt_actions` and `execution_logs` is the receipt's own outcome ([details](near.md#failed-receipts)) |
| **Cosmos** | `code != 0` in `TxResult`. A transaction without a `TxResult` is kept, with a null `code` | `transactions.code` ([details](cosmos.md)) |
| **Bitcoin** | *(not applicable: Bitcoin has no failed transactions)* | — |
| **Beacon** | *(not applicable: consensus blocks have no transaction outcomes)* | — |
| **SEC** | *(not applicable: the blocks carry EDGAR filings, not transactions)* | — |
| **HyperCore** | *(not applicable: the blocks carry fills and ledger events, not transactions with outcomes)* | — |

A failed transaction still pays fees on EVM, Solana and Cosmos. The outcome columns describe the parent transaction or receipt; they do not assert that an individual instruction, contract or action ran.
