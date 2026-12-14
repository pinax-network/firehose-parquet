//! Strict transaction identity and durable protocol records.

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const FORMAT_VERSION: u32 = 1;
/// Semantic mapper epoch. `v3` (#643): every part is a Delta data file. Its
/// columns have Delta types (checked `long`, the chain's `decimal(20,0)`
/// columns, `short`, `string` for enums, microsecond `timestamp`), and `date`
/// is the partition column only, never a column of the file; a Solana row
/// without a block time gets the routing day as its `date` instead of null.
/// `v2` (#652) wrote the mapper's Arrow types with a `date` column, and `v1`
/// another layout (`year=/month=/day=/`, and other `--partition` modes), so
/// both are refused.
pub const MAPPER_EPOCH: &str = "fireparq-mapping-v3";
pub const SOLANA_GENESIS_ROUTING_SECONDS: i64 = 1_584_368_940;
/// EVM extended tables that `build` declares only with their flag.
/// The stream's table inventory records each selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EvmOptInGroup {
    /// The `build` flag that selects the tables.
    pub flag: &'static str,
    /// The flag's environment variable.
    pub env: &'static str,
    pub tables: &'static [&'static str],
}

/// `gas_changes` and `system_gas_changes` (`--with-gas-changes`): block
/// version 5 of the EVM Firehose tracer records no gas changes.
pub const EVM_GAS_CHANGE_TABLES: EvmOptInGroup = EvmOptInGroup {
    flag: "--with-gas-changes",
    env: "WITH_GAS_CHANGES",
    tables: &["gas_changes", "system_gas_changes"],
};
/// `account_creations` and `system_account_creations`
/// (`--with-account-creations`): block version 4 and later record no account
/// creations, and `Call.account_creations` is deprecated.
pub const EVM_ACCOUNT_CREATION_TABLES: EvmOptInGroup = EvmOptInGroup {
    flag: "--with-account-creations",
    env: "WITH_ACCOUNT_CREATIONS",
    tables: &["account_creations", "system_account_creations"],
};
/// `system_nonce_changes` (`--with-system-nonce-changes`): system calls run
/// from the system address without changing a nonce.
pub const EVM_SYSTEM_NONCE_CHANGE_TABLES: EvmOptInGroup = EvmOptInGroup {
    flag: "--with-system-nonce-changes",
    env: "WITH_SYSTEM_NONCE_CHANGES",
    tables: &["system_nonce_changes"],
};
/// Call-scoped Keccak preimages supplied by the tracer.
pub const EVM_KECCAK_PREIMAGE_TABLES: EvmOptInGroup = EvmOptInGroup {
    flag: "--with-keccak-preimages",
    env: "WITH_KECCAK_PREIMAGES",
    tables: &["keccak_preimages", "system_keccak_preimages"],
};
/// Every opt-in group of EVM extended tables, in refusal order.
pub const EVM_OPT_IN_TABLES: [EvmOptInGroup; 4] = [
    EVM_GAS_CHANGE_TABLES,
    EVM_ACCOUNT_CREATION_TABLES,
    EVM_SYSTEM_NONCE_CHANGE_TABLES,
    EVM_KECCAK_PREIMAGE_TABLES,
];
/// These tables distinguish raw EVM v2. Its other tables also change schema,
/// so this is not another independent v1 opt-in group.
pub const EVM_RAW_V2_ADDITIONS: [&str; 3] = ["uncles", "call_logs", "system_call_logs"];

const MAX_CURSOR_BYTES: usize = 64 * 1024;
const MAX_TABLES: usize = 256;
/// Flushes a backfill lane may hold before it commits them to the Delta logs
/// ([`AuthorityState::deferred`]). It bounds the lane's state record and how
/// long a published part stays out of every log.
pub const MAX_DEFERRED_TRANSACTIONS: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Digest(String);

impl Digest {
    pub fn parse(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            bail!("transaction digest must be 64 lowercase hexadecimal bytes");
        }
        Ok(Self(value))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn hash(domain: &str, value: &impl Serialize) -> Result<Self> {
        let value = serde_json::to_value(value).context("serializing transaction identity")?;
        let mut hasher = Sha256::new();
        hasher.update(b"fireparq-transaction-v1\0");
        hasher.update((domain.len() as u64).to_be_bytes());
        hasher.update(domain.as_bytes());
        hasher.update(canonical_json(&value)?);
        Ok(Self(hex::encode(hasher.finalize())))
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(|_| serde::de::Error::custom("invalid transaction digest"))
    }
}

/// Explicit recursive ordering does not depend on serde_json's map feature flags.
pub fn canonical_json(value: &serde_json::Value) -> Result<Vec<u8>> {
    fn append(value: &serde_json::Value, bytes: &mut Vec<u8>) -> Result<()> {
        match value {
            serde_json::Value::Object(map) => {
                bytes.push(b'{');
                let mut keys: Vec<_> = map.keys().collect();
                keys.sort();
                for (index, key) in keys.iter().enumerate() {
                    if index != 0 {
                        bytes.push(b',');
                    }
                    bytes.extend(serde_json::to_vec(key)?);
                    bytes.push(b':');
                    append(&map[*key], bytes)?;
                }
                bytes.push(b'}');
            }
            serde_json::Value::Array(values) => {
                bytes.push(b'[');
                for (index, value) in values.iter().enumerate() {
                    if index != 0 {
                        bytes.push(b',');
                    }
                    append(value, bytes)?;
                }
                bytes.push(b']');
            }
            _ => bytes.extend(serde_json::to_vec(value)?),
        }
        Ok(())
    }
    let mut bytes = Vec::new();
    append(value, &mut bytes)?;
    Ok(bytes)
}

/// Cursors may be serialized only into private control/mirror records.
#[derive(Clone, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct OpaqueCursor(String);
impl OpaqueCursor {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty() || value.len() > MAX_CURSOR_BYTES {
            bail!("accepted event requires a nonempty bounded cursor");
        }
        Ok(Self(value))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl std::fmt::Debug for OpaqueCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpaqueCursor([redacted])")
    }
}
impl<'de> Deserialize<'de> for OpaqueCursor {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Self::new(String::deserialize(deserializer)?)
            .map_err(|_| serde::de::Error::custom("invalid accepted cursor"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockFamily {
    Evm,
    Bitcoin,
    Solana,
    Near,
    Antelope,
    Cosmos,
    /// Retired with Tron support (#747). Kept only so that a stored Tron
    /// descriptor still decodes and [`StreamDescriptor::validate`] refuses it
    /// by name; no mapper produces it.
    Tron,
    Beacon,
    Sec,
    Hypercore,
}

/// The recorded output layout. Every table is partitioned by
/// `date=YYYY-MM-DD` ([`crate::date_partition`]); [`MAPPER_EPOCH`] fixes what
/// that directory name means.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PartitionPolicy {
    Date,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingPolicy {
    GenesisLookaheadV1,
    SolanaLastKnownV1,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageIdentity {
    Local {
        canonical_root: String,
    },
    S3 {
        service: Digest,
        bucket: String,
        prefix: String,
    },
}
impl StorageIdentity {
    pub(super) fn validate(&self) -> Result<()> {
        match self {
            Self::Local { canonical_root } => validate_absolute_path(canonical_root),
            Self::S3 { bucket, prefix, .. } => {
                validate_identifier(bucket)?;
                validate_relative_path(prefix, true)
            }
        }
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MirrorBinding {
    Disabled,
    Local {
        absolute_path: String,
    },
    S3 {
        service: Digest,
        bucket: String,
        key: String,
    },
}
impl MirrorBinding {
    pub(super) fn validate(&self) -> Result<()> {
        match self {
            Self::Disabled => Ok(()),
            Self::Local { absolute_path } => validate_absolute_path(absolute_path),
            Self::S3 { bucket, key, .. } => {
                validate_identifier(bucket)?;
                validate_relative_path(key, false)
            }
        }
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamDescriptor {
    pub format_version: u32,
    pub chain: String,
    pub family: BlockFamily,
    pub bytes_encoding: String,
    pub mapper_epoch: String,
    pub partition: PartitionPolicy,
    pub origin_start: u64,
    pub final_blocks_only: bool,
    pub extended: bool,
    pub with_votes: bool,
    pub include_failed_transactions: bool,
    pub routing_policy: RoutingPolicy,
    pub output: StorageIdentity,
    pub mirror: MirrorBinding,
    pub tables: BTreeMap<String, Digest>,
}
impl StreamDescriptor {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != FORMAT_VERSION {
            bail!("unsupported ingestion format or semantic mapper epoch");
        }
        if self.family == BlockFamily::Tron || self.bytes_encoding == "tron_base58" {
            bail!(
                "this dataset was written from Tron, which fireparq no longer supports \
                 (#747): it cannot resume, backfill, recover or rebind it. Its Delta \
                 tables stay readable by any Delta reader"
            );
        }
        if self.mapper_epoch != MAPPER_EPOCH {
            bail!(
                "this protected dataset was created with semantic mapper epoch `{}`; this \
                 fireparq writes `{MAPPER_EPOCH}`, where every part is a Delta data file with \
                 Delta column types and `date` only as the partition of \
                 <table>/date=YYYY-MM-DD/ (#643). It cannot append to or maintain it: build \
                 into a new, empty output root",
                self.mapper_epoch.chars().take(64).collect::<String>()
            );
        }
        validate_identifier(&self.chain)?;
        if !matches!(
            self.bytes_encoding.as_str(),
            "binary" | "hex" | "hex_no_prefix" | "base58"
        ) {
            bail!("unsupported semantic byte encoding");
        }
        self.output.validate()?;
        self.mirror.validate()?;
        if self.tables.is_empty() || self.tables.len() > MAX_TABLES {
            bail!("invalid declared table inventory size");
        }
        for table in self.tables.keys() {
            validate_table(table)?;
        }
        Ok(())
    }
    pub fn id(&self) -> Result<Digest> {
        self.validate()?;
        Digest::hash("stream", self)
    }
    /// The stream of one parallel backfill lane of this dataset
    /// ([`super::backfill`]): the same semantics and output, starting at the
    /// lane's first block and without a cursor mirror.
    pub(crate) fn backfill_lane(&self, start: u64) -> Self {
        Self {
            origin_start: start,
            mirror: MirrorBinding::Disabled,
            ..self.clone()
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventIdentity {
    pub cursor: OpaqueCursor,
    pub block_num: u64,
    pub block_id: String,
    pub fork_step: i32,
    /// Actual validated source time, before any routing synthesis. Missing
    /// nullable-chain times remain None even when a synthetic anchor is used.
    pub source_timestamp: Option<i64>,
}
impl EventIdentity {
    pub fn validate(&self) -> Result<()> {
        if self.block_id.is_empty()
            || self.block_id.len() > 4096
            || !(0..=3).contains(&self.fork_step)
        {
            bail!("accepted event has an invalid block identity or fork step");
        }
        if let Some(seconds) = self.source_timestamp {
            crate::traits::checked_timestamp(seconds)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnchorProvenance {
    AcceptedPrefix,
    Lookahead,
    /// Versioned existing Solana mapper fallback, not an observed input event.
    SolanaGenesisFallback,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimestampAnchor {
    pub source_ordinal: u64,
    pub source_block_num: u64,
    pub source_block_id: String,
    pub seconds: i64,
    pub provenance: AnchorProvenance,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingCheckpoint {
    pub policy: RoutingPolicy,
    pub anchor: Option<TimestampAnchor>,
}
impl RoutingCheckpoint {
    pub fn validate(&self, ordinal: u64) -> Result<()> {
        if let Some(anchor) = &self.anchor {
            crate::traits::checked_timestamp(anchor.seconds)?;
            if anchor.provenance == AnchorProvenance::SolanaGenesisFallback {
                if self.policy != RoutingPolicy::SolanaLastKnownV1
                    || anchor.source_ordinal != 0
                    || anchor.source_block_num != 0
                    || !anchor.source_block_id.is_empty()
                    || anchor.seconds != SOLANA_GENESIS_ROUTING_SECONDS
                {
                    bail!("invalid versioned Solana routing fallback provenance");
                }
                return Ok(());
            }
            if anchor.source_ordinal == 0
                || anchor.source_block_id.is_empty()
                || anchor.source_block_id.len() > 4096
            {
                bail!("invalid routing anchor provenance");
            }
            if anchor.provenance == AnchorProvenance::AcceptedPrefix
                && anchor.source_ordinal > ordinal
            {
                bail!("routing anchor claims an event beyond the accepted prefix");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub id: Digest,
    pub previous: Option<Digest>,
    pub ordinal: u64,
    pub event: Option<EventIdentity>,
    pub routing: RoutingCheckpoint,
    pub completed_stop: Option<u64>,
}
impl Checkpoint {
    fn identity(&self, stream: &Digest) -> Result<Digest> {
        Digest::hash(
            "checkpoint",
            &(
                stream,
                &self.previous,
                self.ordinal,
                &self.event,
                &self.routing,
                self.completed_stop,
            ),
        )
    }
    pub fn validate(&self, descriptor: &StreamDescriptor) -> Result<()> {
        if (self.ordinal == 0) != self.event.is_none() {
            bail!("checkpoint ordinal and accepted event disagree");
        }
        if (self.ordinal > 0 && self.previous.is_none())
            || (self.ordinal == 0
                && (self.routing.anchor.is_some()
                    || self.previous.is_some()
                    || self.completed_stop.is_some()))
        {
            bail!("checkpoint lacks a predecessor or gives an empty prefix a routing anchor");
        }
        if self.routing.policy != descriptor.routing_policy {
            bail!("checkpoint routing policy differs from its stream");
        }
        self.routing.validate(self.ordinal)?;
        if let Some(event) = &self.event {
            event.validate()?;
        }
        if self
            .completed_stop
            .is_some_and(|stop| stop <= descriptor.origin_start)
        {
            bail!("invalid completed request bound");
        }
        if self.id != self.identity(&descriptor.id()?)? {
            bail!("checkpoint identity mismatch");
        }
        Ok(())
    }
    fn initial(descriptor: &StreamDescriptor) -> Result<Self> {
        let stream = descriptor.id()?;
        let mut checkpoint = Self {
            id: stream.clone(),
            previous: None,
            ordinal: 0,
            event: None,
            routing: RoutingCheckpoint {
                policy: descriptor.routing_policy,
                anchor: None,
            },
            completed_stop: None,
        };
        checkpoint.id = checkpoint.identity(&stream)?;
        Ok(checkpoint)
    }
    fn advance(&self, descriptor: &StreamDescriptor, prefix: &AcceptedPrefix) -> Result<Self> {
        self.validate(descriptor)?;
        prefix.validate()?;
        if prefix.first_ordinal
            != self
                .ordinal
                .checked_add(1)
                .context("accepted ordinal exhausted")?
        {
            bail!("transaction does not begin immediately after authority");
        }
        let mut next = Self {
            id: self.id.clone(),
            previous: Some(self.id.clone()),
            ordinal: prefix.last_ordinal,
            event: Some(prefix.last_event.clone()),
            routing: prefix.routing.clone(),
            completed_stop: self.completed_stop,
        };
        next.id = next.identity(&descriptor.id()?)?;
        next.validate(descriptor)?;
        Ok(next)
    }

    pub fn complete_request(&self, descriptor: &StreamDescriptor, stop: u64) -> Result<Self> {
        self.validate(descriptor)?;
        if stop <= descriptor.origin_start {
            bail!("completed stop must follow the stream's original start");
        }
        if self.completed_stop.is_some_and(|previous| stop <= previous) {
            bail!("completion must extend the previous completed bound; repeat detection is a separate no-op check");
        }
        let event=self.event.as_ref().context("no accepted boundary event proves completion; choose a range with an observed final requested block")?;
        if event.block_num < stop - 1 {
            bail!("accepted block {} does not prove requested stop {}; the durable prefix is retained, but sparse/empty EOF cannot establish completion; use a bound ending at an observed block",event.block_num,stop);
        }
        let mut next = self.clone();
        next.previous = Some(self.id.clone());
        next.completed_stop = Some(stop);
        next.id = next.identity(&descriptor.id()?)?;
        next.validate(descriptor)?;
        Ok(next)
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityState {
    pub descriptor: StreamDescriptor,
    pub checkpoint: Checkpoint,
    /// Accepted transactions whose parts are published and verified but not
    /// yet in the Delta logs, oldest first (#728). Only a backfill lane holds
    /// any: it commits them together, one commit per table, instead of one per
    /// flush. They are part of this record so that accepting a transaction
    /// and owing its Delta commits is one write.
    ///
    /// The field is absent while empty, so an ordinary dataset's record is
    /// unchanged, and a release that predates it refuses a record that holds
    /// some instead of dropping them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred: Vec<DeferredTransaction>,
}
impl AuthorityState {
    pub fn initial(descriptor: StreamDescriptor) -> Result<Self> {
        let checkpoint = Checkpoint::initial(&descriptor)?;
        Ok(Self {
            descriptor,
            checkpoint,
            deferred: Vec::new(),
        })
    }
    pub fn validate(&self) -> Result<()> {
        self.descriptor.validate()?;
        self.checkpoint.validate(&self.descriptor)?;
        self.validate_deferred()
    }
    fn validate_deferred(&self) -> Result<()> {
        ensure!(
            self.deferred.len() <= MAX_DEFERRED_TRANSACTIONS,
            "authority holds more deferred transactions than a lane may"
        );
        let mut previous = 0_u64;
        for transaction in &self.deferred {
            ensure!(
                transaction.first_ordinal > previous
                    && transaction.last_ordinal >= transaction.first_ordinal
                    && transaction.last_ordinal <= self.checkpoint.ordinal,
                "deferred transactions are not ordered accepted windows"
            );
            previous = transaction.last_ordinal;
            transaction.validate(&self.descriptor)?;
        }
        Ok(())
    }
    /// The authority of a dataset sealed from a complete parallel backfill
    /// ([`super::backfill`]): everything from the stream's start up to `stop`
    /// is accepted and complete, ending at the last lane's final `event`,
    /// whose cursor the live writer resumes from. `ordinal` is the lanes'
    /// accepted events in total; no table holds a `txn` of this stream yet,
    /// so the next transaction's ordinal is above every lane's.
    pub(crate) fn sealed(
        descriptor: StreamDescriptor,
        ordinal: u64,
        event: EventIdentity,
        stop: u64,
    ) -> Result<Self> {
        let stream = descriptor.id()?;
        let initial = Checkpoint::initial(&descriptor)?;
        let mut accepted = Checkpoint {
            id: initial.id.clone(),
            previous: Some(initial.id),
            ordinal,
            event: Some(event),
            routing: RoutingCheckpoint {
                policy: descriptor.routing_policy,
                anchor: None,
            },
            completed_stop: None,
        };
        accepted.id = accepted.identity(&stream)?;
        accepted.validate(&descriptor)?;
        let state = Self {
            checkpoint: accepted.complete_request(&descriptor, stop)?,
            descriptor,
            deferred: Vec::new(),
        };
        state.validate()?;
        Ok(state)
    }
    /// This authority bound to `descriptor`: the same stream at another
    /// output root, after the dataset was copied there (`fireparq recovery
    /// rebind`, [`super::rebind`]). Only the descriptor's `output` and
    /// `mirror` may differ. The head checkpoint keeps its ordinal, event,
    /// routing and completion, follows the current head (`previous`), and is
    /// identified under the new stream. An authority that has accepted
    /// nothing is not rebound: the new root is built from scratch instead.
    pub(crate) fn rebound(&self, descriptor: StreamDescriptor) -> Result<Self> {
        self.validate()?;
        ensure!(
            self.deferred.is_empty(),
            "a lane's authority that owes Delta commits is not rebound"
        );
        ensure!(
            self.checkpoint.ordinal > 0,
            "an authority that has accepted nothing is not rebound"
        );
        let unchanged = StreamDescriptor {
            output: self.descriptor.output.clone(),
            mirror: self.descriptor.mirror.clone(),
            ..descriptor.clone()
        };
        ensure!(
            unchanged == self.descriptor,
            "a rebound stream may change only its output and cursor mirror locations"
        );
        ensure!(
            descriptor.output != self.descriptor.output,
            "a rebound stream changes its output root"
        );
        let mut checkpoint = Checkpoint {
            previous: Some(self.checkpoint.id.clone()),
            ..self.checkpoint.clone()
        };
        checkpoint.id = checkpoint.identity(&descriptor.id()?)?;
        let state = Self {
            descriptor,
            checkpoint,
            deferred: Vec::new(),
        };
        state.validate()?;
        Ok(state)
    }
    /// Authority after `pending`, whose parts are in the Delta logs.
    pub fn install(&self, pending: &PendingTransaction) -> Result<Self> {
        self.validate_predecessor(pending)?;
        if pending.phase != TransactionPhase::Committed {
            bail!("authority cannot advance before all-table commit");
        }
        Ok(Self {
            descriptor: self.descriptor.clone(),
            checkpoint: pending.target.clone(),
            deferred: self.deferred.clone(),
        })
    }
    /// Authority after `pending`, whose parts are published and verified but
    /// not in the Delta logs yet: they join [`Self::deferred`].
    pub fn install_deferred(&self, pending: &PendingTransaction) -> Result<Self> {
        let mut next = self.install(pending)?;
        if let Some(transaction) = DeferredTransaction::of(pending)? {
            ensure!(
                next.deferred.len() < MAX_DEFERRED_TRANSACTIONS,
                "a lane cannot defer more transactions before committing them to the Delta logs"
            );
            next.deferred.push(transaction);
        }
        next.validate()?;
        Ok(next)
    }
    /// Authority once every deferred transaction is in the Delta logs.
    pub fn settled(&self) -> Self {
        Self {
            descriptor: self.descriptor.clone(),
            checkpoint: self.checkpoint.clone(),
            deferred: Vec::new(),
        }
    }
    pub fn validate_predecessor(&self, pending: &PendingTransaction) -> Result<()> {
        self.validate()?;
        pending.validate(&self.descriptor)?;
        if pending.predecessor != self.checkpoint.id {
            bail!("authority differs from the pending predecessor");
        }
        if pending.prefix.first_ordinal
            != self
                .checkpoint
                .ordinal
                .checked_add(1)
                .context("accepted ordinal exhausted")?
            || pending.target.completed_stop != self.checkpoint.completed_stop
        {
            bail!("pending transaction skips accepted ordinals or changes request completion");
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedPrefix {
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub events_sha256: Digest,
    pub last_event: EventIdentity,
    pub routing: RoutingCheckpoint,
}
impl AcceptedPrefix {
    pub fn validate(&self) -> Result<()> {
        if self.first_ordinal == 0 || self.last_ordinal < self.first_ordinal {
            bail!("invalid contiguous accepted prefix");
        }
        self.last_event.validate()?;
        self.routing.validate(self.last_ordinal)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionPhase {
    Writing,
    Committed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TablePlan {
    pub table: String,
    pub rows: u64,
    pub schema_sha256: Digest,
    pub partition: String,
}

/// A part's frozen receipt: its exact bytes, and what its Delta `add` needs
/// (#643 L3), so a commit or a roll-forward builds the `add` from the journal
/// alone, never by reading the file.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartReceipt {
    pub byte_size: u64,
    pub sha256: Digest,
    /// The `add.stats` JSON, computed from the encoded batch
    /// ([`crate::delta::stats::stats_json`]).
    pub stats: String,
    /// The `add.modificationTime`: milliseconds since the Unix epoch when the
    /// receipt was made. Recorded so every commit of the part is identical.
    pub modification_time: i64,
}

#[cfg(test)]
impl PartReceipt {
    /// A receipt of `byte_size` bytes with `sha256` for a part of `rows` rows,
    /// with minimal valid Delta statistics.
    pub(crate) fn for_test(byte_size: u64, sha256: Digest, rows: u64) -> Self {
        Self {
            byte_size,
            sha256,
            stats: format!(
                r#"{{"numRecords":{rows},"minValues":{{}},"maxValues":{{}},"nullCount":{{}}}}"#
            ),
            modification_time: 1_700_000_000_000,
        }
    }
}

/// One part of a [`DeferredTransaction`]: what its Delta `add` and its
/// verification need. Its path is derived, as a pending transaction's is.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredPart {
    pub table: String,
    /// The part's `date=YYYY-MM-DD` directory.
    pub partition: String,
    pub entry_index: u32,
    pub row_count: u64,
    pub receipt: PartReceipt,
}

/// An accepted transaction whose parts are not in the Delta logs yet
/// ([`AuthorityState::deferred`]).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeferredTransaction {
    pub id: Digest,
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub parts: Vec<DeferredPart>,
}
impl DeferredTransaction {
    /// The record of a Committed transaction, or `None` when it has no part.
    fn of(pending: &PendingTransaction) -> Result<Option<Self>> {
        ensure!(
            pending.phase == TransactionPhase::Committed,
            "only a Committed transaction can be deferred"
        );
        if pending.parts.is_empty() {
            return Ok(None);
        }
        let parts = pending
            .parts
            .iter()
            .map(|part| {
                let plan = pending
                    .tables
                    .iter()
                    .find(|plan| plan.table == part.table)
                    .context("a committed part has no table plan")?;
                Ok(DeferredPart {
                    table: part.table.clone(),
                    partition: plan.partition.clone(),
                    entry_index: part.entry_index,
                    row_count: part.row_count,
                    receipt: part
                        .receipt
                        .clone()
                        .context("a committed part has no receipt")?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self {
            id: pending.id.clone(),
            first_ordinal: pending.prefix.first_ordinal,
            last_ordinal: pending.prefix.last_ordinal,
            parts,
        }))
    }
    fn validate(&self, descriptor: &StreamDescriptor) -> Result<()> {
        ensure!(!self.parts.is_empty(), "a deferred transaction has no part");
        let mut previous = None;
        for part in &self.parts {
            let position = descriptor
                .tables
                .keys()
                .position(|table| *table == part.table)
                .context("a deferred part belongs to no table of the stream")?;
            ensure!(
                u32::try_from(position).ok() == Some(part.entry_index)
                    && previous < Some(part.entry_index),
                "deferred parts are not the stream's tables in order"
            );
            previous = Some(part.entry_index);
            crate::date_partition::DatePartition::parse(&part.partition)
                .context("a deferred part's partition is not a date=YYYY-MM-DD directory")?;
            ensure!(
                part.row_count > 0
                    && part.receipt.byte_size > 0
                    && part.receipt.modification_time > 0,
                "a deferred part has an invalid receipt"
            );
            crate::delta::stats::check_stats(&part.receipt.stats, part.row_count)
                .context("a deferred part has invalid Delta statistics")?;
        }
        Ok(())
    }
    /// The parts as a pending transaction plans them, with their receipts:
    /// the same deterministic paths, under the stream `descriptor`.
    pub fn planned_parts(&self, descriptor: &StreamDescriptor) -> Result<Vec<PlannedPart>> {
        let stream = descriptor.id()?;
        self.parts
            .iter()
            .map(|part| {
                let (final_relative_path, temporary_relative_path) = part_paths(
                    &stream,
                    &self.id,
                    self.first_ordinal,
                    self.last_ordinal,
                    &part.table,
                    &part.partition,
                    part.entry_index,
                )?;
                Ok(PlannedPart {
                    table: part.table.clone(),
                    final_relative_path,
                    temporary_relative_path,
                    schema_sha256: descriptor
                        .tables
                        .get(&part.table)
                        .context("a deferred part belongs to no table of the stream")?
                        .clone(),
                    entry_index: part.entry_index,
                    row_count: part.row_count,
                    receipt: Some(part.receipt.clone()),
                })
            })
            .collect()
    }
}

/// The final and temporary paths of the part of `table` at `index` of the
/// transaction `id`, relative to the dataset root.
fn part_paths(
    stream: &Digest,
    id: &Digest,
    first_ordinal: u64,
    last_ordinal: u64,
    table: &str,
    partition: &str,
    index: u32,
) -> Result<(String, String)> {
    let directory = if partition.is_empty() {
        table.to_string()
    } else {
        format!("{table}/{partition}")
    };
    let final_name = format!(
        "part-v1-{}-{first_ordinal}-{last_ordinal}-{}-{index}.parquet",
        stream.as_str(),
        id.as_str()
    );
    let temporary = format!(".fireparq-txn-{}-{index}.tmp", id.as_str());
    if final_name.len() > 255 {
        bail!("deterministic part filename exceeds filesystem component limit");
    }
    Ok((
        format!("{directory}/{final_name}"),
        format!("{directory}/{temporary}"),
    ))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlannedPart {
    pub table: String,
    pub final_relative_path: String,
    pub temporary_relative_path: String,
    pub schema_sha256: Digest,
    pub entry_index: u32,
    pub row_count: u64,
    pub receipt: Option<PartReceipt>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartCompression {
    None,
    Snappy,
    Gzip,
    Zstd,
    ZstdWithLevel(i32),
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingTransaction {
    pub format_version: u32,
    pub id: Digest,
    pub stream_id: Digest,
    pub predecessor: Digest,
    pub phase: TransactionPhase,
    pub prefix: AcceptedPrefix,
    pub target: Checkpoint,
    pub tables: Vec<TablePlan>,
    pub compression: PartCompression,
    pub parts: Vec<PlannedPart>,
}
impl PendingTransaction {
    pub fn prepare(
        authority: &AuthorityState,
        prefix: AcceptedPrefix,
        mut tables: Vec<TablePlan>,
        compression: PartCompression,
    ) -> Result<Self> {
        authority.validate()?;
        prefix.validate()?;
        tables.sort_by(|a, b| a.table.cmp(&b.table));
        let stream_id = authority.descriptor.id()?;
        let predecessor = authority.checkpoint.id.clone();
        let target = authority
            .checkpoint
            .advance(&authority.descriptor, &prefix)?;
        let id = Self::identity(
            &stream_id,
            &predecessor,
            &prefix,
            &target,
            &tables,
            compression,
        )?;
        let parts = Self::derive_parts(&id, &stream_id, &prefix, &tables)?;
        let pending = Self {
            format_version: FORMAT_VERSION,
            id,
            stream_id,
            predecessor,
            phase: TransactionPhase::Writing,
            prefix,
            target,
            tables,
            compression,
            parts,
        };
        pending.validate(&authority.descriptor)?;
        Ok(pending)
    }
    fn identity(
        stream: &Digest,
        predecessor: &Digest,
        prefix: &AcceptedPrefix,
        target: &Checkpoint,
        tables: &[TablePlan],
        compression: PartCompression,
    ) -> Result<Digest> {
        Digest::hash(
            "pending",
            &(stream, predecessor, prefix, &target.id, tables, compression),
        )
    }
    fn derive_parts(
        id: &Digest,
        stream: &Digest,
        prefix: &AcceptedPrefix,
        tables: &[TablePlan],
    ) -> Result<Vec<PlannedPart>> {
        let mut parts = Vec::new();
        for (index, table) in tables.iter().enumerate() {
            if table.rows == 0 {
                continue;
            }
            let entry_index = u32::try_from(index)?;
            let (final_relative_path, temporary_relative_path) = part_paths(
                stream,
                id,
                prefix.first_ordinal,
                prefix.last_ordinal,
                &table.table,
                &table.partition,
                entry_index,
            )?;
            parts.push(PlannedPart {
                table: table.table.clone(),
                final_relative_path,
                temporary_relative_path,
                schema_sha256: table.schema_sha256.clone(),
                entry_index,
                row_count: table.rows,
                receipt: None,
            });
        }
        Ok(parts)
    }
    pub fn validate(&self, descriptor: &StreamDescriptor) -> Result<()> {
        descriptor.validate()?;
        if let PartCompression::ZstdWithLevel(level) = self.compression {
            ensure!(level != 0 && level != 3, "noncanonical explicit zstd level");
            parquet::basic::ZstdLevel::try_new(level).context("invalid pending zstd level")?;
        }
        self.prefix.validate()?;
        self.target.validate(descriptor)?;
        if self.format_version != FORMAT_VERSION
            || self.stream_id != descriptor.id()?
            || self.target.previous.as_ref() != Some(&self.predecessor)
            || self.target.ordinal != self.prefix.last_ordinal
            || self.target.event.as_ref() != Some(&self.prefix.last_event)
            || self.target.routing != self.prefix.routing
        {
            bail!("pending transaction identity or target frontier is inconsistent");
        }
        if self.tables.len() != descriptor.tables.len() || self.tables.len() > MAX_TABLES {
            bail!("pending table inventory is incomplete");
        }
        let mut seen = BTreeSet::new();
        for (index, table) in self.tables.iter().enumerate() {
            validate_table(&table.table)?;
            validate_relative_path(&table.partition, true)?;
            // Recovery republishes at the recorded path, so it must be the
            // stream's layout: one `date=YYYY-MM-DD` directory per table part.
            match (table.rows, table.partition.is_empty()) {
                (0, true) => {}
                (0, false) => bail!("pending table without rows records a partition"),
                (_, _) => {
                    crate::date_partition::DatePartition::parse(&table.partition)
                        .context("pending table partition is not a date=YYYY-MM-DD directory")?;
                }
            }
            if index > 0 && self.tables[index - 1].table >= table.table {
                bail!("pending table inventory is not uniquely sorted");
            }
            if descriptor.tables.get(&table.table) != Some(&table.schema_sha256)
                || !seen.insert(&table.table)
            {
                bail!("pending table schema differs from stream inventory");
            }
        }
        if self.id
            != Self::identity(
                &self.stream_id,
                &self.predecessor,
                &self.prefix,
                &self.target,
                &self.tables,
                self.compression,
            )?
        {
            bail!("pending transaction digest mismatch");
        }
        let expected = Self::derive_parts(&self.id, &self.stream_id, &self.prefix, &self.tables)?;
        if expected.len() != self.parts.len() {
            bail!("pending part inventory is incomplete");
        }
        for (expected, actual) in expected.iter().zip(&self.parts) {
            let mut without_receipt = actual.clone();
            without_receipt.receipt = None;
            if &without_receipt != expected {
                bail!("pending final or temporary path differs from its deterministic plan");
            }
            if let Some(receipt) = &actual.receipt {
                if receipt.byte_size == 0 {
                    bail!("pending part receipt has an invalid byte size");
                }
                if receipt.modification_time <= 0 {
                    bail!("pending part receipt has an invalid modification time");
                }
                crate::delta::stats::check_stats(&receipt.stats, actual.row_count)
                    .context("pending part receipt has invalid Delta statistics")?;
            }
            if self.phase == TransactionPhase::Committed && actual.receipt.is_none() {
                bail!("committed transaction lacks a complete part receipt");
            }
        }
        Ok(())
    }
    pub fn with_receipt(
        &self,
        entry_index: u32,
        receipt: PartReceipt,
        descriptor: &StreamDescriptor,
    ) -> Result<Self> {
        self.validate(descriptor)?;
        if self.phase != TransactionPhase::Writing {
            bail!("cannot change a committed transaction receipt");
        }
        let mut next = self.clone();
        let part = next
            .parts
            .iter_mut()
            .find(|part| part.entry_index == entry_index)
            .context("unknown planned part entry")?;
        if part
            .receipt
            .as_ref()
            .is_some_and(|previous| previous != &receipt)
        {
            bail!("cannot replace a frozen receipt with different bytes");
        }
        part.receipt = Some(receipt);
        next.validate(descriptor)?;
        Ok(next)
    }
    /// Controller calls only after every receipt was independently verified in storage.
    pub fn committed_after_verification(&self, descriptor: &StreamDescriptor) -> Result<Self> {
        self.validate(descriptor)?;
        let mut next = self.clone();
        next.phase = TransactionPhase::Committed;
        next.validate(descriptor)?;
        Ok(next)
    }
}

fn validate_identifier(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 255
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        || matches!(value, "." | "..")
    {
        bail!("invalid bounded storage or chain identifier");
    }
    Ok(())
}
fn validate_table(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        bail!("invalid table identifier");
    }
    Ok(())
}
fn validate_absolute_path(value: &str) -> Result<()> {
    let path = std::path::Path::new(value);
    if value.len() > 4096
        || !path.is_absolute()
        || path.components().any(|c| {
            matches!(
                c,
                std::path::Component::ParentDir | std::path::Component::CurDir
            )
        })
        || crate::artifacts::is_control_path(value)
    {
        bail!("invalid absolute storage identity");
    }
    Ok(())
}
pub fn validate_relative_path(value: &str, empty_allowed: bool) -> Result<()> {
    if value.is_empty() && empty_allowed {
        return Ok(());
    }
    if value.is_empty()
        || value.len() > 4096
        || value.contains(['\\', '?', '#', '\0'])
        || value
            .split('/')
            .any(|part| part.is_empty() || matches!(part, "." | "..") || part.len() > 255)
        || crate::artifacts::is_control_path(value)
    {
        bail!("invalid relative transaction path");
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
