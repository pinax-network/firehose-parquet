//! Each table advances one version per interval, including empty intervals.
//! The first conditional Delta commit fixes the interval and all row counts.
//! The last table publishes it. Never infer a boundary from data file names.
use super::*;
use deltalake_core::kernel::{Action, Transaction};
use firehose_parquet::delta::{
    commit::sync_commit, open_table, MIN_READER_VERSION, MIN_WRITER_VERSION,
};
use futures::TryStreamExt;
use object_store::{
    local::LocalFileSystem, prefix::PrefixStore, ObjectStore, ObjectStoreExt, PutMode,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const CHECKPOINT: &str = "fireparqSolana";
const TXN: &str = "fireparq-solana:slot";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    pub version: u64,
    pub blocks: u64,
    pub last_slot: i64,
    pub last_hash: String,
    pub source: Value,
    pub rows: BTreeMap<String, u64>,
    pub pool_index: Option<index::Counts>,
    pub tables: BTreeMap<String, String>,
}

pub(super) struct Journal {
    store: DeltaStore,
    pub output: Output,
    pub tables: BTreeMap<String, String>,
    pub previous: Option<Progress>,
    pub recovering: Option<Progress>,
}

// Reserve one output root for exactly this tier, source and decoder. A
// simultaneous first run cannot initialize a different tier in the same
// empty root. There is deliberately no mutable sidecar or cursor.
async fn bind(store: &DeltaStore, digest: &str) -> Result<()> {
    let root: Arc<dyn ObjectStore> = match store {
        DeltaStore::Local { root } => {
            std::fs::create_dir_all(root)?;
            ensure!(
                !root.join("_fireparq").is_symlink(),
                "output control directory must not be a symlink"
            );
            Arc::new(LocalFileSystem::new_with_prefix(root)?)
        }
        DeltaStore::Remote { store, prefix, .. } => {
            Arc::new(PrefixStore::new(store.clone(), prefix.as_str()))
        }
    };
    let key = object_store::path::Path::from("_fireparq/solana-v1.json");
    let expected = serde_json::to_vec(&json!({"binding":digest}))?;
    match root.get(&key).await {
        Ok(object) => ensure!(
            object.meta.size == expected.len() as u64 && object.bytes().await? == expected,
            "Solana output binding mismatch, use a fresh tier root"
        ),
        Err(object_store::Error::NotFound { .. }) => {
            ensure!(
                root.list(None).try_next().await?.is_none(),
                "incremental Solana output must start in a new or empty root"
            );
            root.put_opts(&key, expected.into(), PutMode::Create.into())
                .await?;
        }
        Err(e) => return Err(e.into()),
    }
    if let DeltaStore::Local { root } = store {
        let control = root.join("_fireparq");
        sync_paths(vec![
            control.join("solana-v1.json"),
            control,
            root.clone(),
            root.parent().context("missing output parent")?.to_owned(),
        ])
        .await?;
    }
    Ok(())
}

async fn sync_paths(paths: Vec<std::path::PathBuf>) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        for path in paths {
            std::fs::File::open(path)?.sync_all()?;
        }
        Ok::<_, std::io::Error>(())
    })
    .await?
    .context("syncing local Solana output")
}

async fn read_head(table: &DeltaTable, spec: &Table, digest: &str) -> Result<Option<Progress>> {
    let name = spec.name;
    let snap = table.snapshot()?;
    let meta = snap.metadata();
    let protocol = snap.protocol();
    ensure!(
        protocol.min_reader_version() == MIN_READER_VERSION
            && protocol.min_writer_version() == MIN_WRITER_VERSION
            && protocol.reader_features().is_none()
            && protocol.writer_features().is_none()
            && meta.partition_columns() == ["date"]
            && snap.schema().fields().eq(spec.delta_fields().iter())
            && identity(spec, digest, true).all(|(k, v)| meta
                .configuration()
                .get(k)
                .map(String::as_str)
                == Some(v)),
        "{name}: incompatible incremental Solana table"
    );
    let version = snap.version();
    if version == 0 {
        ensure!(
            snap.log_data().num_files() == 0,
            "{name}: nonempty initial version"
        );
        return Ok(None);
    }
    let entry = table
        .log_store()
        .read_commit_entry(version)
        .await?
        .with_context(|| format!("{name}: missing Delta commit {version}"))?;
    let mut head: Option<Progress> = None;
    let mut txn = None;
    for line in entry.split(|b| *b == b'\n').filter(|s| !s.is_empty()) {
        let action: Value = serde_json::from_slice(line)?;
        if let Some(value) = action.get("commitInfo") {
            ensure!(head.is_none(), "{name}: repeated commit info");
            head = Some(serde_json::from_value(
                value
                    .get(CHECKPOINT)
                    .context("missing Solana checkpoint")?
                    .clone(),
            )?);
        } else if let Some(value) = action.get("txn") {
            ensure!(
                txn.is_none() && value["appId"] == TXN,
                "{name}: foreign transaction"
            );
            txn = Some(
                value["version"]
                    .as_i64()
                    .context("missing transaction slot")?,
            );
        } else {
            ensure!(
                action.get("add").is_some(),
                "{name}: unexpected non-append action"
            );
        }
    }
    let head = head.context("missing incremental Solana commit info")?;
    let active = snap
        .log_data()
        .iter()
        .try_fold(0u64, |sum, file| -> Result<u64> {
            ensure!(
                file.deletion_vector_descriptor().is_none(),
                "{name}: unexpected deletion vector"
            );
            let count = file.num_records().context("missing output file count")?;
            sum.checked_add(count as u64)
                .context("output count overflow")
        })?;
    ensure!(
        head.version == version
            && txn == Some(head.last_slot)
            && head.blocks >= version
            && !head.last_hash.is_empty()
            && head.rows.get(name) == Some(&active)
            && head.rows.keys().eq(head.tables.keys())
            && head.pool_index.is_some() == (spec.tier == Tier::Protocols),
        "{name}: inconsistent incremental Solana checkpoint"
    );
    if let Some(counts) = head.pool_index {
        counts.check_rows(&head.rows)?;
    }
    Ok(Some(head))
}

// Legal heads are identical or an advanced prefix followed by the
// preceding version. Reject a mixed read (including a concurrent writer
// overtaking the opener) before attempting any conditional commit.
fn reconcile(mut heads: Vec<Option<Progress>>) -> Result<(Option<Progress>, Option<Progress>)> {
    let previous = heads.pop().context("empty incremental inventory")?;
    let mut recovering = None;
    let mut lagging = false;
    for head in heads {
        if head == previous {
            lagging = true;
            continue;
        }
        let next = head.context("missing incremental output table")?;
        ensure!(
            !lagging
                && next.version == previous.as_ref().map_or(1, |p| p.version + 1)
                && previous
                    .as_ref()
                    .is_none_or(|p| next.last_slot > p.last_slot && next.blocks > p.blocks)
                && recovering.as_ref().is_none_or(|p| p == &next),
            "inconsistent incremental Solana table frontiers, retry with a single writer"
        );
        recovering = Some(next);
    }
    Ok((previous, recovering))
}

impl Journal {
    pub async fn open(config: &Config, digest: &str) -> Result<Self> {
        let store = &config.output_store;
        bind(store, digest).await?;
        let mut specs: Vec<_> = crate::solana::tables()
            .filter(|s| s.tier == config.tier)
            .collect();
        specs.sort_by_key(|s| s.name);
        let mut existing = BTreeMap::new();
        let mut published = false;
        for spec in &specs {
            let log = store.log_store(spec.name)?;
            if !store.lacks_local_log(spec.name)? && log.is_delta_table_location().await? {
                let table = open_table(log).await?;
                let head = read_head(&table, spec, digest).await?;
                published |= head.is_some();
                existing.insert(spec.name, (table, head));
            }
        }
        ensure!(
            !published || existing.len() == specs.len(),
            "missing published incremental Solana table"
        );
        let mut sinks = BTreeMap::new();
        let mut tables = BTreeMap::new();
        let mut heads = Vec::new();
        for spec in specs {
            let name = spec.name;
            let (table, head) = match existing.remove(name) {
                Some(pair) => pair,
                None => (create(store, &spec, digest, true).await?, None),
            };
            // A previous writer may have stopped after the commit but
            // before syncing it. Make that head durable before following it.
            let version = table.snapshot()?.version();
            sync_commit(store, name, version, version == 0).await?;
            tables.insert(
                name.to_owned(),
                table.snapshot()?.metadata().id().to_owned(),
            );
            heads.push(head);
            sinks.insert(
                name,
                Sink {
                    spec,
                    data: config.data_store(name, table.object_store()),
                    table,
                    open: None,
                    files: Vec::new(),
                    count: 0,
                    committed: false,
                },
            );
        }
        let (previous, recovering) = reconcile(heads)?;
        for p in previous.iter().chain(&recovering) {
            ensure!(
                p.tables == tables,
                "incremental output table identity changed"
            );
        }
        for sink in sinks.values_mut() {
            sink.committed = recovering
                .as_ref()
                .is_some_and(|p| sink.table.version() == Some(p.version));
        }
        Ok(Self {
            store: store.clone(),
            output: Output(sinks),
            tables,
            previous,
            recovering,
        })
    }

    pub async fn publish(mut self, mut next: Progress) -> Result<Progress> {
        // Finish and validate every file before exposing even the first commit.
        for (name, sink) in &mut self.output.0 {
            sink.close().await?;
            if !sink.committed {
                sink.check_count()?;
                if let DeltaStore::Local { root } = &self.store {
                    let dir = root.join(name);
                    let mut files = Vec::new();
                    let mut partitions = std::collections::BTreeSet::new();
                    for action in &sink.files {
                        if let Action::Add(add) = action {
                            let file = dir.join(&add.path);
                            partitions
                                .insert(file.parent().context("missing partition")?.to_owned());
                            files.push(file);
                        }
                    }
                    if !files.is_empty() {
                        files.extend(partitions);
                        files.push(dir);
                        sync_paths(files).await?;
                    }
                }
            }
            let old = self.previous.as_ref().map_or(0, |p| p.rows[*name]);
            next.rows.insert(
                (*name).to_owned(),
                old.checked_add(sink.count).context("row count overflow")?,
            );
        }
        if let Some(counts) = next.pool_index {
            counts.check_rows(&next.rows)?;
        }
        if let Some(flight) = self.recovering {
            ensure!(
                flight == next,
                "pending incremental Solana interval changed, refusing to publish"
            );
        }
        let value = serde_json::to_value(&next)?;
        for (name, sink) in self.output.0 {
            if sink.committed {
                continue;
            }
            let props = table::one_attempt()
                .with_application_transactions(vec![Transaction::new(TXN, next.last_slot)])
                .with_metadata([(CHECKPOINT.to_owned(), value.clone())]);
            let op = DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: Some(vec!["date".into()]),
                predicate: None,
            };
            let result = CommitBuilder::from(props)
                .with_actions(sink.files)
                .build(Some(sink.table.snapshot()?), sink.table.log_store(), op)
                .await
                .with_context(|| format!("publishing {name} at slot {}", next.last_slot))?;
            ensure!(
                result.version() == next.version,
                "unexpected incremental version for {name}"
            );
            sync_commit(&self.store, name, next.version, false).await?;
        }
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(version: u64) -> Progress {
        Progress {
            version,
            blocks: version * 3,
            last_slot: version as i64 * 5,
            last_hash: format!("hash-{version}"),
            source: json!({}),
            rows: BTreeMap::new(),
            pool_index: None,
            tables: BTreeMap::new(),
        }
    }

    #[test]
    fn only_one_identical_advanced_prefix_can_be_recovered() {
        let p = |n| Some(progress(n));
        for (heads, expected) in [
            (vec![None, None], (None, None)),
            (vec![p(1), None], (None, p(1))),
            (vec![p(1), p(1)], (p(1), None)),
            (vec![p(4), p(4), p(3), p(3)], (p(3), p(4))),
        ] {
            assert_eq!(reconcile(heads).unwrap(), expected);
        }
        let mut other = progress(2);
        other.last_hash = "other".into();
        for heads in [
            vec![None, p(1)],
            vec![p(2), None],
            vec![p(1), p(2), p(1)],
            vec![p(2), Some(other), p(1)],
            vec![p(3), p(1)],
        ] {
            assert!(reconcile(heads).is_err());
        }
    }

    #[tokio::test]
    async fn empty_table_commits_fence_stale_writers_and_bind_the_root() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let settings = Settings {
            source: Some(dir.path().join("raw").display().to_string()),
            output: Some(dir.path().join("core").display().to_string()),
            ..Default::default()
        };
        let config = settings
            .check(&|_| None)
            .map_err(|e| anyhow::anyhow!("{}", e.0))?;
        let writer = Journal::open(&config, "source").await?;
        let stale = Journal::open(&config, "source").await?;
        let mut next = progress(1);
        next.tables = writer.tables.clone();
        let published = writer.publish(next).await?;
        assert_eq!(published.rows.len(), 4);
        assert!(published.rows.values().all(|n| *n == 0));
        let mut competing = progress(1);
        competing.tables = stale.tables.clone();
        competing.last_hash = "competing".into();
        assert!(stale.publish(competing).await.is_err());
        let reopened = Journal::open(&config, "source").await?;
        assert_eq!(reopened.previous, Some(published));
        assert_eq!(reopened.recovering, None);
        assert!(Journal::open(&config, "replacement").await.is_err());
        Ok(())
    }
}
