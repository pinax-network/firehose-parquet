//! Single-writer, rebuildable local index. One redb commit covers the claims,
//! their address decisions, the source bindings and the finalized frontier.
//! A sparse pilot has a different on-disk contract from a continuous scan.
use super::{
    input::Pin,
    output::Output,
    protocol_rows::{Record, Registry},
    snapshot::{publish, SVM},
    Job, RawBlock, Rows,
};
use anyhow::{ensure, Context, Result};
use firehose_parquet::{dataset_lock::LocalOwnership, job::log::Logger};
use redb::{
    Database, ReadOnlyDatabase, ReadOnlyTable, ReadTransaction, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, TableDefinition,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

const FILE: &str = "pools.redb";
const FORMAT: &str = "fireparq-solana-mainnet-beta-raw-v1-pools/1";
const BATCH: usize = 128;
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("checkpoint");
const SOURCES: TableDefinition<i64, &[u8]> = TableDefinition::new("sources");
const BLOCKS: TableDefinition<u64, &str> = TableDefinition::new("blocks");
// Ordinals start at one. Zero in FIRST is a permanent conflict tombstone.
const CLAIMS: TableDefinition<u64, &[u8]> = TableDefinition::new("claims");
const FIRST: TableDefinition<&[u8], u64> = TableDefinition::new("first");

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    format: String,
    svm: String,
    allow_gaps: bool,
    blocks: u64,
    last_slot: Option<u64>,
    last_hash: String,
    incomplete: Option<i64>,
    gaps: u64,
    observations: u64,
    pools: u64,
    conflicts: u64,
    generation: String,
}

impl State {
    fn empty(allow_gaps: bool) -> Self {
        Self {
            format: FORMAT.into(),
            svm: SVM.into(),
            allow_gaps,
            blocks: 0,
            last_slot: None,
            last_hash: String::new(),
            incomplete: None,
            gaps: 0,
            observations: 0,
            pools: 0,
            conflicts: 0,
            generation: String::new(),
        }
    }

    fn load(tx: &ReadTransaction) -> Result<Self> {
        let meta = tx.open_table(META)?;
        let bytes = meta
            .get("state")?
            .context("missing pool index checkpoint")?;
        let state: Self = serde_json::from_slice(bytes.value())?;
        let blocks = tx.open_table(BLOCKS)?;
        ensure!(
            state.format == FORMAT && state.svm == SVM,
            "incompatible pool index format or SVM revision, rebuild from Raw"
        );
        ensure!(
            blocks.len()? == state.blocks
                && tx.open_table(CLAIMS)?.len()? == state.observations
                && tx.open_table(FIRST)?.len()? == state.pools + state.conflicts
                && (state.allow_gaps || state.gaps == 0),
            "inconsistent pool index counts"
        );
        let last = blocks.last()?;
        ensure!(
            last.as_ref().map(|(s, _)| s.value()) == state.last_slot
                && last.as_ref().map(|(_, h)| h.value()).unwrap_or_default() == state.last_hash,
            "inconsistent pool index frontier"
        );
        Ok(state)
    }

    fn advance(&mut self, b: &Addition<'_>) -> Result<()> {
        if let Some(last) = self.last_slot {
            ensure!(
                b.slot > last,
                "cannot insert history behind slot {last}, rebuild in order"
            );
            if b.parent == last {
                ensure!(
                    b.parent_hash == self.last_hash,
                    "contradictory parent at slot {}",
                    b.slot
                );
            } else {
                ensure!(
                    self.allow_gaps && b.parent > last && b.parent < b.slot,
                    "disconnected Raw ancestry at slot {}",
                    b.slot
                );
                self.gaps += 1;
            }
        }
        self.blocks += 1;
        self.last_slot = Some(b.slot);
        self.last_hash.clone_from(&b.hash);
        self.incomplete = (b.slot != b.pin.last as u64).then_some(b.pin.first);
        Ok(())
    }
}

fn initialize(target: &Path, allow_gaps: bool) -> Result<()> {
    let parent = target.parent().context("missing index parent")?;
    let guard = LocalOwnership::acquire_without_creation(&[target.to_owned()])?;
    let stage = tempfile::Builder::new()
        .prefix(".pool-index-")
        .tempdir_in(parent)?;
    {
        let db = Database::create(stage.path().join(FILE))?;
        let tx = db.begin_write()?;
        tx.open_table(SOURCES)?;
        tx.open_table(BLOCKS)?;
        tx.open_table(CLAIMS)?;
        tx.open_table(FIRST)?;
        let bytes = serde_json::to_vec(&State::empty(allow_gaps))?;
        tx.open_table(META)?.insert("state", bytes.as_slice())?;
        tx.commit()?;
    }
    fs::File::open(stage.path())?.sync_all()?;
    guard.revalidate()?;
    publish(stage.path(), target)?;
    fs::File::open(parent)?.sync_all()?;
    let _ = stage.keep();
    Ok(())
}

fn check_directory(target: &Path) -> Result<()> {
    ensure!(
        target.symlink_metadata()?.is_dir(),
        "expected a local pool index directory"
    );
    let file = target.join(FILE);
    let meta = file.symlink_metadata()?;
    ensure!(
        meta.is_file() && meta.len() > 0 && fs::read_dir(target)?.count() == 1,
        "expected a dedicated pool index directory"
    );
    #[cfg(unix)]
    ensure!(
        std::os::unix::fs::MetadataExt::nlink(&meta) == 1,
        "index has aliases"
    );
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Binding {
    pin: Value,
    through: i64,
}

impl Binding {
    async fn check(&self, pin: &Pin) -> Result<()> {
        check_pin(&self.pin, self.through, pin).await
    }
}

pub(super) async fn check_pin(prior: &Value, through: i64, pin: &Pin) -> Result<()> {
    ensure!(
        prior["descriptor"] == pin.provenance["descriptor"]
            && prior["first"] == pin.first
            && prior["last"]
                .as_i64()
                .is_some_and(|last| last <= pin.last && last >= through)
            && through >= pin.first,
        "Raw source changed or rewound at {}",
        pin.first
    );
    pin.check_versions(prior, through).await
}

struct Addition<'a> {
    pin: &'a Pin,
    slot: u64,
    hash: String,
    parent: u64,
    parent_hash: String,
    claims: Vec<Record>,
}

impl<'a> Addition<'a> {
    fn new(pin: &'a Pin, input: &RawBlock) -> Result<Self> {
        let block = &input.block;
        Ok(Self {
            pin,
            slot: block.slot,
            hash: block.blockhash.clone(),
            parent: block.parent_slot,
            parent_hash: block.previous_blockhash.clone(),
            claims: Record::project(input)?,
        })
    }
}

fn commit(
    db: &Database,
    guard: &LocalOwnership,
    state: &mut State,
    batch: &[Addition<'_>],
) -> Result<()> {
    guard.revalidate()?;
    let tx = db.begin_write()?;
    {
        let mut sources = tx.open_table(SOURCES)?;
        let mut blocks = tx.open_table(BLOCKS)?;
        let mut observations = tx.open_table(CLAIMS)?;
        let mut first = tx.open_table(FIRST)?;
        for (i, b) in batch.iter().enumerate() {
            state.advance(b)?;
            let mut digest = Sha256::new();
            digest.update(serde_json::to_vec(&(
                &state.generation,
                &b.pin.provenance,
                b.slot,
                &b.hash,
            ))?);
            ensure!(
                blocks.insert(b.slot, b.hash.as_str())?.is_none(),
                "duplicate indexed slot"
            );
            for claim in &b.claims {
                ensure!(
                    claim.slot() == b.slot && claim.blockhash() == b.hash,
                    "creation block mismatch"
                );
                claim.validate()?;
                let bytes = claim.encode()?;
                digest.update((bytes.len() as u64).to_le_bytes());
                digest.update(&bytes);
                state.observations += 1;
                let id = state.observations;
                ensure!(
                    observations.insert(id, bytes.as_slice())?.is_none(),
                    "duplicate observation"
                );
                let address = claim.address();
                let key = address.as_slice();
                let known = first.get(key)?.map(|v| v.value());
                match known {
                    None => {
                        first.insert(key, id)?;
                        state.pools += 1;
                    }
                    Some(0) => {}
                    Some(prev) => {
                        let earlier = observations.get(prev)?.context("missing earlier claim")?;
                        let earlier = Record::decode(earlier.value())?;
                        ensure!(earlier.address() == address, "wrong first claim");
                        if !claim.same_identity(&earlier) {
                            first.insert(key, 0)?;
                            state.pools -= 1;
                            state.conflicts += 1;
                        }
                    }
                }
            }
            state.generation = hex::encode(digest.finalize());
            if batch
                .get(i + 1)
                .is_none_or(|next| next.pin.first != b.pin.first)
            {
                let binding = Binding {
                    pin: b.pin.provenance.clone(),
                    through: b.slot.try_into()?,
                };
                let bytes = serde_json::to_vec(&binding)?;
                sources.insert(b.pin.first, bytes.as_slice())?;
            }
        }
        let checkpoint = serde_json::to_vec(state)?;
        tx.open_table(META)?
            .insert("state", checkpoint.as_slice())?;
    }
    guard.revalidate()?;
    tx.commit()?;
    Ok(())
}

struct Work<'a> {
    pin: &'a Pin,
    anchor: Option<(i64, String)>,
}

// Only the current tail may advance. A new root can continue it, but it
// cannot skip the unfinished suffix of a bounded invocation.
async fn plan<'a>(tx: &ReadTransaction, state: &State, pins: &'a [Pin]) -> Result<Vec<Work<'a>>> {
    let sources = tx.open_table(SOURCES)?;
    let blocks = tx.open_table(BLOCKS)?;
    let mut work = Vec::new();
    let mut pending = state.incomplete;
    for pin in pins {
        let anchor = if let Some(value) = sources.get(pin.first)? {
            let saved: Binding = serde_json::from_slice(value.value())?;
            saved.check(pin).await?;
            if saved.through == pin.last && saved.pin == pin.provenance {
                continue;
            }
            if saved.through < pin.last {
                ensure!(
                    state.last_slot == Some(saved.through.try_into()?),
                    "older Raw range grew behind frontier"
                );
            }
            let hash = blocks
                .get(u64::try_from(saved.through)?)?
                .context("missing saved boundary")?;
            Some((saved.through, hash.value().to_owned()))
        } else {
            ensure!(
                state.last_slot.is_none_or(|slot| pin.first as u64 > slot),
                "overlapping or out-of-order Raw history, rebuild in chronological order"
            );
            None
        };
        if let Some(first) =
            pending.filter(|_| anchor.as_ref().is_none_or(|(slot, _)| *slot < pin.last))
        {
            ensure!(
                pin.first == first,
                "resume unfinished source starting at {first} first"
            );
            pending = None;
        }
        work.push(Work { pin, anchor });
    }
    Ok(work)
}

pub(super) async fn advance(target: &Path, job: &Job, pins: &[Pin], log: &Logger) -> Result<Value> {
    let guard = lock(target, job.allow_gaps)?;
    advance_within(target, job, pins, log, None, &guard).await
}

pub(super) fn lock(target: &Path, allow_gaps: bool) -> Result<LocalOwnership> {
    if !target.try_exists()? {
        initialize(target, allow_gaps)?;
    }
    let guard = LocalOwnership::acquire_without_creation(&[target.to_owned()])?;
    check_directory(target)?;
    Ok(guard)
}

// An incremental invocation has a cumulative ceiling. A previous attempt
// may already have indexed some or all of this interval before it failed.
async fn advance_within(
    target: &Path,
    job: &Job,
    pins: &[Pin],
    log: &Logger,
    bounds: Option<(u64, u64)>,
    guard: &LocalOwnership,
) -> Result<Value> {
    guard.revalidate()?;
    let db = Database::open(target.join(FILE))?;
    let (mut state, work) = {
        let tx = db.begin_read()?;
        let state = State::load(&tx)?;
        ensure!(
            state.allow_gaps == job.allow_gaps,
            "cannot change pool index gap policy"
        );
        if let Some((start, end)) = bounds {
            ensure!((start..=end).contains(&state.blocks),
                "pool index outside this interval, check --max-blocks or rebuild to the published block count");
            let sources = tx.open_table(SOURCES)?;
            ensure!(
                sources.len()? == u64::from(state.blocks != 0)
                    && (state.blocks == 0 || sources.get(pins[0].first)?.is_some()),
                "expected a dedicated incremental pool index"
            );
        }
        let work = plan(&tx, &state, pins).await?;
        (state, work)
    };
    let before = state.blocks;
    let limit = match bounds {
        Some((_, end)) => end - before,
        None => job.max_blocks.map_or(u64::MAX, |n| n.get()),
    };
    let mut batch = Vec::with_capacity(BATCH);
    let mut more = false;
    'sources: for Work { pin, anchor } in work {
        // Do not open the next root's data files after reaching the limit.
        if state.blocks - before + batch.len() as u64 == limit {
            more = true;
            break;
        }
        let mut reader = pin
            .reader_from(anchor.as_ref().map_or(pin.first, |a| a.0))
            .await?;
        if let Some((slot, hash)) = anchor {
            let boundary = reader
                .next()
                .await?
                .context("missing Raw checkpoint block")?;
            ensure!(
                boundary.block_num == slot && boundary.block.blockhash == hash,
                "Raw checkpoint hash changed at slot {slot}"
            );
        }
        loop {
            if state.blocks - before + batch.len() as u64 == limit {
                more = true;
                break 'sources;
            }
            let Some(input) = reader.next().await? else {
                break;
            };
            let last = input.block_num == pin.last;
            if last {
                // Validate the end of all streams before acknowledging this root.
                ensure!(
                    reader.next().await?.is_none(),
                    "unexpected blocks beyond Raw frontier"
                );
            }
            batch.push(
                Addition::new(pin, &input)
                    .with_context(|| format!("indexing slot {}", input.block_num))?,
            );
            if batch.len() == BATCH {
                commit(&db, guard, &mut state, &batch)?;
                batch.clear();
                log.emit(
                    "checkpoint",
                    json!({
                        "blocks": state.blocks,
                        "last_slot": state.last_slot,
                        "pools": state.pools,
                        "conflicts": state.conflicts,
                    }),
                );
            }
            if last {
                break;
            }
        }
    }
    if !batch.is_empty() {
        commit(&db, guard, &mut state, &batch)?;
    }
    guard.revalidate()?;
    let mut result = serde_json::to_value(&state)?;
    result["mode"] = json!("solana");
    result["tier"] = json!("pool-index");
    result["indexed_blocks"] = json!(state.blocks - before);
    result["more"] = json!(more || state.incomplete.is_some());
    Ok(result)
}

/// A single immutable transaction backs every lookup and the entire exported
/// registry. The swap projector still checks creation order and mint identity.
pub(super) struct View {
    state: State,
    blocks: ReadOnlyTable<u64, &'static str>,
    claims: ReadOnlyTable<u64, &'static [u8]>,
    first: ReadOnlyTable<&'static [u8], u64>,
    _db: ReadOnlyDatabase,
}

/// Only these counts affect the next registry export. A cache rebuilt
/// from a newer compacted pin may have a different local generation.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Counts {
    observations: u64,
    pools: u64,
    conflicts: u64,
}

impl Counts {
    pub fn check_rows(&self, rows: &std::collections::BTreeMap<String, u64>) -> Result<()> {
        ensure!(
            rows.get("pools") == Some(&self.pools)
                && rows.get("pool_creations") == Some(&self.observations),
            "pool index and published registry counts differ"
        );
        Ok(())
    }
}

impl View {
    pub async fn open(target: &Path, pins: &[Pin]) -> Result<Self> {
        Self::open_at(target, pins, None).await
    }

    pub async fn incremental(
        target: &Path,
        pin: &Pin,
        job: &Job,
        log: &Logger,
        start: u64,
        end: u64,
        guard: &LocalOwnership,
    ) -> Result<Self> {
        let pins = std::slice::from_ref(pin);
        advance_within(target, job, pins, log, Some((start, end)), guard).await?;
        Self::open_at(target, pins, Some((start, end))).await
    }

    async fn open_at(target: &Path, pins: &[Pin], bounds: Option<(u64, u64)>) -> Result<Self> {
        check_directory(target)?;
        let db = ReadOnlyDatabase::open(target.join(FILE))?;
        let tx = db.begin_read()?;
        let state = State::load(&tx)?;
        ensure!(
            bounds.is_some() || state.incomplete.is_none(),
            "unfinished pool index, resume the current Raw source first"
        );
        let sources = tx.open_table(SOURCES)?;
        if let Some((start, end)) = bounds {
            ensure!(
                !state.allow_gaps && sources.len()? == 1 && (start..=end).contains(&state.blocks),
                "unexpected incremental pool index frontier"
            );
        }
        for pin in pins {
            let bytes = sources
                .get(pin.first)?
                .context("Raw source absent from pool index")?;
            let saved: Binding = serde_json::from_slice(bytes.value())?;
            saved.check(pin).await?;
            ensure!(
                if bounds.is_some() {
                    Some(u64::try_from(saved.through)?) == state.last_slot
                } else {
                    saved.through == pin.last
                },
                "pool index behind Raw, advance it first"
            );
        }
        Ok(Self {
            state,
            blocks: tx.open_table(BLOCKS)?,
            claims: tx.open_table(CLAIMS)?,
            first: tx.open_table(FIRST)?,
            _db: db,
        })
    }

    pub fn summary(&self) -> Result<Value> {
        Ok(serde_json::to_value(&self.state)?)
    }

    pub fn counts(&self) -> Counts {
        Counts {
            observations: self.state.observations,
            pools: self.state.pools,
            conflicts: self.state.conflicts,
        }
    }

    pub fn check_frontier(&self, blocks: u64, slot: i64, hash: &str) -> Result<()> {
        ensure!(
            self.state.blocks == blocks
                && self.state.last_slot == Some(slot.try_into()?)
                && self.state.last_hash == hash,
            "pool index does not end at this output frontier"
        );
        Ok(())
    }

    pub fn verify(&self, slot: u64, hash: &str) -> Result<()> {
        ensure!(
            self.blocks.get(slot)?.is_some_and(|h| h.value() == hash),
            "block absent from pool index or hash mismatch at {slot}"
        );
        Ok(())
    }

    pub fn project(&self, input: &RawBlock) -> Result<Rows> {
        self.verify(input.block.slot, &input.block.blockhash)?;
        Registry::project_indexed(input, |address| {
            let Some(id) = self.first.get(address.as_slice())? else {
                return Ok(None);
            };
            if id.value() == 0 {
                return Ok(Some(None));
            }
            let bytes = self
                .claims
                .get(id.value())?
                .context("missing first creation")?;
            let record = Record::decode(bytes.value())?;
            ensure!(record.address() == *address, "wrong pool index address");
            Ok(Some(Some(record)))
        })
    }

    pub async fn export(&self, output: &mut Output) -> Result<()> {
        self.export_since(output, Counts::default()).await
    }

    pub async fn export_since(&self, output: &mut Output, previous: Counts) -> Result<()> {
        ensure!(
            previous.observations <= self.state.observations
                && previous.conflicts <= self.state.conflicts,
            "pool index rewound"
        );
        let mut accepted = previous.pools;
        let start = previous
            .observations
            .checked_add(1)
            .context("pool ordinal overflow")?;
        for entry in self.claims.range(start..)? {
            let (id, bytes) = entry?;
            let record = Record::decode(bytes.value())?;
            self.verify(record.slot(), record.blockhash())?;
            let first = self
                .first
                .get(record.address().as_slice())?
                .context("missing pool index decision")?;
            let winner = first.value() == id.value();
            accepted += u64::from(winner);
            output.write(record.date(), record.rows(winner)?).await?;
        }
        ensure!(
            accepted == self.state.pools,
            // Winners can disappear only when a new claim contradicts a
            // published identity. Never silently leave that pool or its
            // already published swaps in an append-only output.
            "canonical pool count changed by a late conflict, rebuild Protocols from Raw"
        );
        Ok(())
    }
}
