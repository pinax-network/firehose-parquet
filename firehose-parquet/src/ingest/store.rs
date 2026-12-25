//! Typed two-slot state access. Physical part verification and rollback belong
//! to the controller; this layer enforces legal, versioned record transitions.

use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::path::Path;

use super::backfill::BackfillPlan;
use super::state::{AuthorityState, PartReceipt, PendingTransaction, TransactionPhase};
use crate::dataset_lock::LocalOwnership;
use crate::dataset_lock_s3::S3Ownership;
use crate::durable_state::{ControlKey, ControlVersion, LocalStateStore};
use crate::durable_state_s3::{S3ControlVersion, S3StateStore};

#[derive(Clone, Debug, Eq, PartialEq)]
enum Version {
    Local(ControlVersion),
    S3(S3ControlVersion),
}

// Payload-bearing values deliberately have no Debug implementation.
pub struct Versioned<T> {
    version: Version,
    pub payload: T,
}

impl<T: Clone> Versioned<T> {
    /// The same record at the same version.
    pub(super) fn clone_versioned(&self) -> Self {
        Self {
            version: self.version.clone(),
            payload: self.payload.clone(),
        }
    }
}

pub struct JournalSnapshot {
    pub authority: Option<Versioned<AuthorityState>>,
    pub pending: Option<Versioned<PendingTransaction>>,
}

pub enum TransactionStateStore<'a> {
    Local(LocalStateStore<'a>),
    S3(S3StateStore<'a>),
}

impl<'a> TransactionStateStore<'a> {
    pub fn local(root: &Path, owner: &'a LocalOwnership) -> Result<Self> {
        Ok(Self::Local(LocalStateStore::new(root, owner)?))
    }
    /// Under a backfill lane's owner these are the lane's own records.
    pub fn s3(prefix: &str, owner: &'a S3Ownership) -> Result<Self> {
        Ok(Self::S3(S3StateStore::new(owner, prefix)?))
    }
    /// The dataset root's own records whoever the owner is; read-only under
    /// a backfill lane's owner.
    pub fn s3_dataset_root(prefix: &str, owner: &'a S3Ownership) -> Result<Self> {
        Ok(Self::S3(S3StateStore::dataset_root(owner, prefix)?))
    }

    /// The plan of the dataset's parallel backfill, if one was opened.
    pub async fn backfill_plan(&self) -> Result<Option<BackfillPlan>> {
        let plan = self.read::<BackfillPlan>(ControlKey::Backfill).await?;
        match plan {
            Some(plan) => {
                plan.payload.validate()?;
                Ok(Some(plan.payload))
            }
            None => Ok(None),
        }
    }

    /// Opens a parallel backfill. Caller must first prove the destination is
    /// eligible for initialization, exactly as for [`Self::initialize`].
    pub async fn create_backfill_plan(&self, plan: &BackfillPlan) -> Result<()> {
        plan.validate()?;
        let observed = self.load().await?;
        if observed.pending.is_some()
            || plan.sealed(observed.authority.as_ref().map(|s| &s.payload))?
        {
            bail!("ingestion state already exists; a backfill cannot be opened over it");
        }
        self.create(ControlKey::Backfill, plan).await?;
        Ok(())
    }

    /// Publish a verified sparse seal exactly once. A frozen prefix stays
    /// authoritative until its version is conditionally replaced here.
    pub(super) async fn install_solana_seal(
        &self,
        plan: &BackfillPlan,
        next: AuthorityState,
    ) -> Result<()> {
        next.validate()?;
        let observed = self.load().await?;
        let current = observed.authority.as_ref().map(|s| &s.payload);
        if plan.descriptor != next.descriptor
            || next.checkpoint.completed_stop != Some(plan.stop)
            || next.checkpoint.event.as_ref().map(|e| e.block_num) != Some(plan.stop - 1)
            || observed.pending.is_some()
            || plan.sealed(current)?
            || self.backfill_plan().await?.as_ref() != Some(plan)
        {
            bail!("Solana plan or frozen authority changed before sealing")
        }
        if let Some(old) = observed.authority {
            if next.checkpoint.previous.as_ref() != Some(&old.payload.checkpoint.id)
                || next.checkpoint.ordinal <= old.payload.checkpoint.ordinal
            {
                bail!("Solana seal does not extend the frozen prefix");
            }
            self.replace(ControlKey::State, &old.version, &next).await?;
        } else {
            self.install_sealed(next).await?;
        }
        Ok(())
    }

    /// Seals a parallel backfill: the dataset's first authority, already
    /// complete up to the plan's stop. Caller must have verified every lane.
    pub async fn install_sealed(
        &self,
        authority: AuthorityState,
    ) -> Result<Versioned<AuthorityState>> {
        authority.validate()?;
        if authority.checkpoint.completed_stop.is_none() || authority.checkpoint.ordinal == 0 {
            bail!("a sealed authority must hold a completed, non-empty range");
        }
        let observed = self.load().await?;
        if observed.authority.is_some() || observed.pending.is_some() {
            bail!("ingestion state already exists; sealing cannot replace it");
        }
        let version = self.create(ControlKey::State, &authority).await?;
        Ok(Versioned {
            version,
            payload: authority,
        })
    }

    pub async fn load(&self) -> Result<JournalSnapshot> {
        let authority = self.read::<AuthorityState>(ControlKey::State).await?;
        let pending = self.read::<PendingTransaction>(ControlKey::Pending).await?;
        if let Self::Local(store) = self {
            // Do not infer durable absence merely from a previous failed unlink
            // being visible in the current process. Re-establish both slots
            // before their recovery relationship authorizes any new mutation.
            fn local_version(version: &Version) -> &ControlVersion {
                match version {
                    Version::Local(version) => version,
                    Version::S3(_) => unreachable!("local store returns local version"),
                }
            }
            store.stabilize(
                ControlKey::State,
                authority
                    .as_ref()
                    .map(|document| local_version(&document.version)),
            )?;
            store.stabilize(
                ControlKey::Pending,
                pending
                    .as_ref()
                    .map(|document| local_version(&document.version)),
            )?;
        }
        if let Some(authority) = &authority {
            authority.payload.validate()?;
            if let Some(pending) = &pending {
                validate_pair(&authority.payload, &pending.payload)?;
            }
        } else if pending.is_some() {
            bail!("ingestion journal exists without an authoritative stream descriptor");
        }
        Ok(JournalSnapshot { authority, pending })
    }

    /// Caller must first prove the destination is eligible for initialization;
    /// absence of these slots alone is never permission to adopt legacy data.
    pub async fn initialize(&self, authority: AuthorityState) -> Result<Versioned<AuthorityState>> {
        authority.validate()?;
        if authority.checkpoint.ordinal != 0
            || authority.checkpoint.previous.is_some()
            || authority.checkpoint.completed_stop.is_some()
        {
            bail!("initial authority must be an empty, uncompleted checkpoint");
        }
        let observed = self.load().await?;
        if observed.authority.is_some() || observed.pending.is_some() {
            bail!("ingestion state already exists; initialization cannot replace it");
        }
        let version = self.create(ControlKey::State, &authority).await?;
        Ok(Versioned {
            version,
            payload: authority,
        })
    }

    pub async fn begin(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: PendingTransaction,
    ) -> Result<Versioned<PendingTransaction>> {
        self.require(ControlKey::State, &authority.version).await?;
        authority.payload.validate_predecessor(&pending)?;
        if pending.phase != TransactionPhase::Writing
            || pending.parts.iter().any(|p| p.receipt.is_some())
        {
            bail!("new pending transaction must start Writing without receipts");
        }
        let version = self.create(ControlKey::Pending, &pending).await?;
        Ok(Versioned {
            version,
            payload: pending,
        })
    }

    #[cfg(test)]
    pub async fn record_receipt(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
        entry_index: u32,
        receipt: PartReceipt,
    ) -> Result<Versioned<PendingTransaction>> {
        self.record_receipts(authority, pending, vec![(entry_index, receipt)])
            .await
    }

    /// Persist several exact receipts in one versioned replacement. None of
    /// these parts may publish before this returns; each receipt is validated
    /// exactly as by [`Self::record_receipt`].
    pub async fn record_receipts(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
        receipts: Vec<(u32, PartReceipt)>,
    ) -> Result<Versioned<PendingTransaction>> {
        if receipts.is_empty() {
            bail!("a receipt transition must record at least one receipt");
        }
        self.require(ControlKey::State, &authority.version).await?;
        authority.payload.validate_predecessor(&pending.payload)?;
        let mut next = pending.payload.clone();
        for (entry_index, receipt) in receipts {
            next = next.with_receipt(entry_index, receipt, &authority.payload.descriptor)?;
        }
        let version = self
            .replace(ControlKey::Pending, &pending.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// The controller must have verified every final part before calling this.
    pub async fn mark_committed(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
    ) -> Result<Versioned<PendingTransaction>> {
        self.require(ControlKey::State, &authority.version).await?;
        authority.payload.validate_predecessor(&pending.payload)?;
        if pending.payload.phase != TransactionPhase::Writing {
            bail!("pending transaction was already marked committed");
        }
        let next = pending
            .payload
            .committed_after_verification(&authority.payload.descriptor)?;
        let version = self
            .replace(ControlKey::Pending, &pending.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    pub async fn advance(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
    ) -> Result<Versioned<AuthorityState>> {
        self.require(ControlKey::Pending, &pending.version).await?;
        let next = authority.payload.install(&pending.payload)?;
        let version = self
            .replace(ControlKey::State, &authority.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// [`Self::advance`] for a backfill lane: authority accepts the Committed
    /// transaction and records its parts as owed to the Delta logs
    /// ([`AuthorityState::deferred`]), in the same write.
    pub async fn advance_deferred(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
    ) -> Result<Versioned<AuthorityState>> {
        self.require(ControlKey::Pending, &pending.version).await?;
        let next = authority.payload.install_deferred(&pending.payload)?;
        let version = self
            .replace(ControlKey::State, &authority.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// The controller calls this once every deferred transaction of
    /// `authority` is in the Delta logs: nothing is owed any more.
    pub async fn settle_deferred(
        &self,
        authority: &Versioned<AuthorityState>,
    ) -> Result<Versioned<AuthorityState>> {
        let observed = self.load().await?;
        if observed.pending.is_some() {
            bail!("cannot settle deferred Delta commits while an ingestion journal remains");
        }
        if observed.authority.as_ref().map(|state| &state.version) != Some(&authority.version) {
            bail!("authority changed before its deferred Delta commits were settled");
        }
        let next = authority.payload.settled();
        let version = self
            .replace(ControlKey::State, &authority.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// Only the uniquely permitted controller calls this after proving clean
    /// stream completion and an exact fully acknowledged boundary. There are
    /// no data mutations in this transition, so the one authority CAS is enough.
    pub async fn complete_request(
        &self,
        authority: &Versioned<AuthorityState>,
        stop: u64,
    ) -> Result<Versioned<AuthorityState>> {
        let observed = self.load().await?;
        if observed.pending.is_some() {
            bail!("cannot complete a request while an ingestion journal remains");
        }
        if observed.authority.as_ref().map(|state| &state.version) != Some(&authority.version) {
            bail!("authority changed before request completion");
        }
        if !authority.payload.deferred.is_empty() {
            bail!("cannot complete a request whose parts are not all in the Delta logs");
        }
        let checkpoint = authority
            .payload
            .checkpoint
            .complete_request(&authority.payload.descriptor, stop)?;
        let next = AuthorityState {
            descriptor: authority.payload.descriptor.clone(),
            checkpoint,
            deferred: Vec::new(),
        };
        let version = self
            .replace(ControlKey::State, &authority.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// Binds `authority` to a new output root (`fireparq recovery rebind`):
    /// one CAS of the state record to `next`, from
    /// [`AuthorityState::rebound`]. No journal may remain, and authority must
    /// not have changed since the caller read it.
    pub async fn rebind(
        &self,
        authority: &Versioned<AuthorityState>,
        next: AuthorityState,
    ) -> Result<Versioned<AuthorityState>> {
        let observed = self.load().await?;
        if observed.pending.is_some() {
            bail!("cannot rebind a dataset while an ingestion journal remains");
        }
        if observed.authority.as_ref().map(|state| &state.version) != Some(&authority.version) {
            bail!("authority changed before the rebind");
        }
        next.validate()?;
        if next.checkpoint.previous.as_ref() != Some(&authority.payload.checkpoint.id)
            || next.checkpoint.ordinal != authority.payload.checkpoint.ordinal
        {
            bail!("a rebound authority must follow the current head at the same ordinal");
        }
        let version = self
            .replace(ControlKey::State, &authority.version, &next)
            .await?;
        Ok(Versioned {
            version,
            payload: next,
        })
    }

    /// Only after verified rollback (Writing) or verified roll-forward + mirror
    /// reconciliation (Committed). Version checks cannot prove physical cleanup.
    pub async fn clear(
        &self,
        authority: &Versioned<AuthorityState>,
        pending: &Versioned<PendingTransaction>,
    ) -> Result<()> {
        self.require(ControlKey::State, &authority.version).await?;
        validate_pair(&authority.payload, &pending.payload)?;
        match pending.payload.phase {
            TransactionPhase::Writing => {
                authority.payload.validate_predecessor(&pending.payload)?
            }
            TransactionPhase::Committed
                if authority.payload.checkpoint != pending.payload.target =>
            {
                bail!("cannot clear a committed journal before authority roll-forward");
            }
            TransactionPhase::Committed => {}
        }
        match (self, &pending.version) {
            (Self::Local(store), Version::Local(version)) => {
                store.remove(ControlKey::Pending, version)
            }
            (Self::S3(store), Version::S3(version)) => {
                store.remove(ControlKey::Pending, version).await
            }
            _ => bail!("control version belongs to a different backend"),
        }
    }

    async fn read<T: DeserializeOwned>(&self, key: ControlKey) -> Result<Option<Versioned<T>>> {
        Ok(match self {
            Self::Local(store) => store.load(key)?.map(|d| Versioned {
                version: Version::Local(d.version),
                payload: d.payload,
            }),
            Self::S3(store) => store.load(key).await?.map(|d| Versioned {
                version: Version::S3(d.version),
                payload: d.payload,
            }),
        })
    }
    async fn require(&self, key: ControlKey, expected: &Version) -> Result<()> {
        let current = self
            .read::<serde_json::Value>(key)
            .await?
            .context("required ingestion control record is missing")?;
        if current.version != *expected {
            bail!("ingestion control record changed; refusing a stale transaction transition");
        }
        Ok(())
    }
    async fn create<T: Serialize>(&self, key: ControlKey, payload: &T) -> Result<Version> {
        Ok(match self {
            Self::Local(store) => Version::Local(store.create(key, payload)?),
            Self::S3(store) => Version::S3(store.create(key, payload).await?),
        })
    }
    async fn replace<T: Serialize>(
        &self,
        key: ControlKey,
        expected: &Version,
        payload: &T,
    ) -> Result<Version> {
        match (self, expected) {
            (Self::Local(store), Version::Local(version)) => {
                Ok(Version::Local(store.replace(key, version, payload)?))
            }
            (Self::S3(store), Version::S3(version)) => {
                Ok(Version::S3(store.replace(key, version, payload).await?))
            }
            _ => bail!("control version belongs to a different backend"),
        }
    }
}

fn validate_pair(authority: &AuthorityState, pending: &PendingTransaction) -> Result<()> {
    pending.validate(&authority.descriptor)?;
    if authority.checkpoint.id == pending.predecessor {
        authority.validate_predecessor(pending)?;
    } else if pending.phase != TransactionPhase::Committed || authority.checkpoint != pending.target
    {
        bail!("pending journal and authority do not form a recoverable transition");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
