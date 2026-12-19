//! Materialize the accepted registries as one independently readable Delta
//! table. Keep only file metadata in memory across protocol groups.
use super::{manifest, Output};
use crate::swaps::digest;
use crate::table;

use std::collections::BTreeMap;

use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;

// A failed next day may already have appended to some registries. Compare
// the prefix covered by pools, including the identities of empty registries.
// The manifest order comes from the same BTreeMap of families on every run.
fn registry_digest(sources: &[Option<Output>], through: i64) -> Result<i64> {
    let mut parts = vec![through.to_string()];
    for source in sources.iter().flatten() {
        ensure!(
            source.progress.is_some_and(|p| p.head >= through),
            "registry behind pools, restore the matching outputs"
        );
        let meta = source.delta.snapshot()?.metadata();
        let name = meta
            .configuration()
            .get(table::TABLE_PROPERTY)
            .context("missing registry name")?;
        parts.push(serde_json::to_string(&(
            name,
            meta.id(),
            source.start,
            manifest(&source.files, through),
        ))?);
    }
    Ok(digest(parts))
}

fn counts<'a>(sources: impl Iterator<Item = &'a Output>, through: i64) -> BTreeMap<NaiveDate, u64> {
    let mut days = BTreeMap::new();
    for file in sources.flat_map(|source| source.files.values()) {
        if file.last <= through {
            *days.entry(file.date).or_default() += file.rows;
        }
    }
    days
}

impl Output {
    pub(in crate::swaps) fn check_pools(
        &self,
        sources: &[Option<Output>],
        first: i64,
        previous: Option<i64>,
        target: i64,
    ) -> Result<()> {
        ensure!(
            self.start == first,
            "pools: changed start, rebuild required"
        );
        let Some(progress) = self.progress else {
            ensure!(previous.is_none(), "pools: missing published coverage");
            return Ok(());
        };
        // Replaying yesterday while recovering today's interrupted write
        // must leave today's committed pools alone.
        let head = progress.head;
        let ahead = previous == Some(target)
            && self
                .dates
                .of_block(head)
                .is_some_and(|r| target.checked_add(1) == Some(r.first));
        ensure!(
            Some(head) == previous || head == target || ahead,
            "pools: coverage inconsistent with swaps, restore the matching outputs"
        );
        ensure!(
            self.digest == Some(registry_digest(sources, head)?)
                && counts(std::iter::once(self), head) == counts(sources.iter().flatten(), head),
            "pools: changed registry history, rebuild required"
        );
        Ok(())
    }

    // Read committed files, including those committed by a previous attempt.
    // Only the first publication needs history before today's swap window.
    pub(in crate::swaps) async fn publish_pools(
        &mut self,
        sources: &[Option<Output>],
        head: i64,
        run_id: &str,
    ) -> Result<u64> {
        let digest = registry_digest(sources, head)?;
        let mut pending = Vec::new();
        for (family, source) in sources.iter().flatten().enumerate() {
            for (path, file) in &source.files {
                if self.progress.is_none_or(|p| file.first > p.head) && file.last <= head {
                    pending.push((file.date, family, path, source, file));
                }
            }
        }
        // One partition writer at a time, even when many families overlap.
        pending.sort_unstable_by_key(|&(date, family, path, _, _)| (date, family, path));
        let mut rows = 0;
        for (date, _, path, source, file) in pending {
            source
                .read_file(path, file, async |batch| self.write(date, batch).await)
                .await?;
            rows += file.rows;
        }
        ensure!(rows == self.written, "pools: registry count mismatch");
        let low = self
            .dates
            .of_block(self.start)
            .context("missing pools start")?
            .date;
        self.publish(self.start, low, head, digest, run_id).await?;
        Ok(rows)
    }
}
