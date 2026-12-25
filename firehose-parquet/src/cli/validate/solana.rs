//! A Solana seal proves the produced chain, including its frozen prefix.
//! Slot order and UTC partition order can disagree, even at a lane boundary.

use super::{table_store, AwsConfig, MAX_BLOCK_RUNS, RANGE_READ_CONCURRENCY};
use crate::{date_partition::DatePartition, ingest::SOLANA_GENESIS_ROUTING_SECONDS};
use anyhow::{ensure, Context, Result};
use arrow::array::{Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use futures::{StreamExt, TryStreamExt};
use object_store_delta::ObjectStoreExt;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use std::collections::BTreeMap;

/// A released lane (or an existing prefix). Ordinals count produced blocks.
pub(crate) struct SolanaRange {
    pub start: u64,
    pub stop: u64,
    pub ordinal: u64,
    pub last_id: String,
    pub last_time: Option<i64>,
}

struct Block {
    slot: u64,
    id: String,
    parent: u64,
    parent_id: String,
    time: Option<i64>,
    day: DatePartition,
}

struct Chain<'a> {
    ranges: &'a [SolanaRange],
    count: u64,
    previous: Option<(u64, String)>,
    anchor: DatePartition,
    overlap: BTreeMap<u64, Block>,
}

impl<'a> Chain<'a> {
    fn new(ranges: &'a [SolanaRange]) -> Result<Self> {
        ensure!(!ranges.is_empty(), "missing Solana ranges");
        for range in ranges {
            ensure!(
                range.stop > range.start && (1..=range.stop - range.start).contains(&range.ordinal),
                "invalid Solana range or produced block count at {}",
                range.start
            );
        }
        ensure!(
            ranges.windows(2).all(|w| w[0].stop == w[1].start),
            "Solana ranges do not tile the requested slots"
        );
        Ok(Self {
            ranges,
            count: 0,
            previous: None,
            anchor: DatePartition::from_timestamp(SOLANA_GENESIS_ROUTING_SECONDS)?,
            overlap: BTreeMap::new(),
        })
    }

    // Files arrive by minimum slot. Everything below the next minimum can
    // be checked now, merged with the tail of any earlier overlapping file.
    fn push(&mut self, block: Block, next: Option<u64>) -> Result<()> {
        if next.is_some_and(|bound| block.slot >= bound) {
            ensure!(
                self.overlap.len() < MAX_BLOCK_RUNS,
                "too many overlapping Solana rows at seal"
            );
            ensure!(
                self.overlap.insert(block.slot, block).is_none(),
                "duplicate Solana slot"
            );
            return Ok(());
        }
        while self
            .overlap
            .first_key_value()
            .is_some_and(|(&slot, _)| slot < block.slot)
        {
            let (_, earlier) = self.overlap.pop_first().unwrap();
            self.accept(earlier)?;
        }
        self.accept(block)
    }

    fn accept(&mut self, block: Block) -> Result<()> {
        let range = self
            .ranges
            .first()
            .context("blocks beyond the Solana plan")?;
        let slot = block.slot;
        ensure!(
            (range.start..range.stop).contains(&slot),
            "slot {slot} outside the expected Solana range {}..{}",
            range.start,
            range.stop
        );
        if let Some((previous, hash)) = &self.previous {
            ensure!(
                slot > *previous && block.parent == *previous && block.parent_id == *hash,
                "Solana slot {slot} does not extend the preceding slot {previous} and hash"
            );
            ensure!(
                self.count != 0 || block.time.is_some(),
                "Solana lane at {} starts without a source time",
                range.start
            );
        } else {
            ensure!(
                slot == range.start && (block.parent < slot || (slot == 0 && block.parent == 0)),
                "invalid first Solana slot or parent at {slot}"
            );
        }
        if let Some(seconds) = block.time {
            self.anchor = DatePartition::from_timestamp(seconds)?;
        }
        ensure!(
            block.day == self.anchor,
            "wrong Solana date partition at slot {slot}"
        );
        self.count += 1;
        if slot == range.stop - 1 {
            ensure!(
                self.count == range.ordinal
                    && block.id == range.last_id
                    && block.time == range.last_time,
                "Solana block count or final identity differs from checkpoint at slot {slot}"
            );
            self.ranges = &self.ranges[1..];
            self.count = 0;
        }
        self.previous = Some((slot, block.id));
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        while let Some((_, block)) = self.overlap.pop_first() {
            self.accept(block)?;
        }
        ensure!(self.ranges.is_empty(), "incomplete Solana range at seal");
        Ok(())
    }
}

struct File {
    location: object_store_delta::path::Path,
    first: u64,
    last: u64,
    rows: u64,
    day: DatePartition,
}

/// Read both representations. The checkpoint uses the Firehose identity and
/// downstream replay also relies on the original Solana fields.
fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref::<T>())
        .with_context(|| format!("missing or invalid Solana column {name}"))
}

fn decode(
    batch: &RecordBatch,
    day: DatePartition,
    mut accept: impl FnMut(Block) -> Result<()>,
) -> Result<()> {
    let slot = column::<Int64Array>(batch, "slot")?;
    let num = column::<Int64Array>(batch, "block_num")?;
    let parent = column::<Int64Array>(batch, "parent_slot")?;
    let parent_num = column::<Int64Array>(batch, "parent_num")?;
    let id = column::<StringArray>(batch, "block_id")?;
    let hash = column::<StringArray>(batch, "blockhash")?;
    let parent_id = column::<StringArray>(batch, "parent_id")?;
    let previous = column::<StringArray>(batch, "previous_blockhash")?;
    let time = column::<Int64Array>(batch, "block_time")?;
    let timestamp = column::<TimestampMicrosecondArray>(batch, "timestamp")?;
    ensure!(
        slot.null_count() == 0
            && parent.null_count() == 0
            && id.null_count() == 0
            && parent_id.null_count() == 0
            && slot == num
            && parent == parent_num
            && id == hash
            && parent_id == previous,
        "inconsistent Solana slot or hash columns"
    );
    for i in 0..batch.num_rows() {
        let slot = u64::try_from(slot.value(i))?;
        let seconds = time.is_valid(i).then(|| time.value(i));
        let micros = timestamp.is_valid(i).then(|| timestamp.value(i));
        ensure!(
            match (seconds, micros) {
                (None, None) => true,
                (Some(s), Some(us)) => s.checked_mul(1_000_000) == Some(us),
                _ => false,
            },
            "inconsistent Solana timestamp at slot {slot}"
        );
        ensure!(
            !id.value(i).is_empty() && !parent_id.value(i).is_empty(),
            "missing Solana hash at slot {slot}"
        );
        accept(Block {
            slot,
            id: id.value(i).to_owned(),
            parent: u64::try_from(parent.value(i))?,
            parent_id: parent_id.value(i).to_owned(),
            time: seconds,
            day,
        })?;
    }
    Ok(())
}

/// Check add statistics against the actual rows before relying on their bounds.
fn read(
    file: &File,
    bytes: bytes::Bytes,
    mut accept: impl FnMut(Block) -> Result<()>,
) -> Result<()> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let roots = [
        "slot",
        "block_num",
        "block_id",
        "blockhash",
        "parent_slot",
        "parent_num",
        "parent_id",
        "previous_blockhash",
        "block_time",
        "timestamp",
    ]
    .map(|name| builder.schema().index_of(name))
    .into_iter()
    .collect::<Result<Vec<_>, _>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let mut previous = None;
    let mut count = 0;
    for batch in builder.with_projection(mask).build()? {
        decode(&batch?, file.day, |block| {
            ensure!(
                previous.map_or(block.slot == file.first, |n| block.slot > n),
                "Solana file starts at a different slot or has unordered rows"
            );
            previous = Some(block.slot);
            count += 1;
            accept(block)
        })?;
    }
    ensure!(
        previous == Some(file.last) && count == file.rows,
        "incorrect Solana file bounds or row count"
    );
    Ok(())
}

/// Process files by lowest slot, independent of commit and partition order.
/// A compaction of one date may straddle another date after a UTC reversal.
/// Hold only rows that can overlap a subsequent file, never an entire date.
pub(crate) async fn validate_solana_ranges(
    path: &str,
    aws: &AwsConfig,
    ranges: &[SolanaRange],
) -> Result<()> {
    let mut chain = Chain::new(ranges)?;
    let (store, table, _) = table_store(path, Some(aws))?;
    ensure!(table == "blocks", "expected the Solana blocks table");
    let delta = crate::delta::open_table(store.log_store(&table)?).await?;
    let mut files = Vec::new();
    for add in delta.snapshot()?.log_data().iter() {
        ensure!(
            add.deletion_vector_descriptor().is_none(),
            "unexpected Solana deletion vector"
        );
        let day = add
            .partition_values_map()
            .remove("date")
            .flatten()
            .context("missing Solana date")?;
        let stats: serde_json::Value =
            serde_json::from_str(&add.stats().context("missing Solana add stats")?)?;
        files.push(File {
            location: add.object_store_path(),
            day: DatePartition::parse(&format!("date={day}"))?,
            first: stats["minValues"]["block_num"]
                .as_u64()
                .context("missing first Solana slot")?,
            last: stats["maxValues"]["block_num"]
                .as_u64()
                .context("missing last Solana slot")?,
            rows: stats["numRecords"]
                .as_u64()
                .context("missing Solana row count")?,
        });
    }
    files.sort_unstable_by_key(|f| f.first);
    let data = delta.object_store();
    let mut reads = futures::stream::iter(files.iter().enumerate())
        .map(|(i, file)| {
            let data = &data;
            async move {
                let result = data
                    .get(&file.location)
                    .await
                    .with_context(|| format!("reading {}", file.location))?;
                Ok::<_, anyhow::Error>((i, result))
            }
        })
        .buffered(RANGE_READ_CONCURRENCY);
    while let Some((i, result)) = reads.try_next().await? {
        let file = &files[i];
        let next = files.get(i + 1).map(|f| f.first);
        read(file, result.bytes().await?, |block| chain.push(block, next))
            .with_context(|| format!("validating Solana file {}", file.location))?;
    }
    chain.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIDNIGHT: i64 = 1_609_459_200;

    fn block(slot: u64, parent: u64, time: Option<i64>) -> Block {
        Block {
            slot,
            id: format!("id{slot}"),
            parent,
            parent_id: format!("id{parent}"),
            time,
            day: DatePartition::from_timestamp(time.unwrap_or(MIDNIGHT)).unwrap(),
        }
    }

    fn ranges() -> [SolanaRange; 2] {
        [
            SolanaRange {
                start: 42,
                stop: 44,
                ordinal: 2,
                last_id: "id43".into(),
                last_time: None,
            },
            SolanaRange {
                start: 44,
                stop: 55,
                ordinal: 3,
                last_id: "id54".into(),
                last_time: None,
            },
        ]
    }

    fn rows() -> [Block; 5] {
        [
            block(42, 40, Some(MIDNIGHT)),
            block(43, 42, None),
            block(50, 43, Some(MIDNIGHT - 1)),
            block(53, 50, Some(MIDNIGHT + 1)),
            block(54, 53, None),
        ]
    }

    fn verify(ranges: &[SolanaRange], blocks: impl IntoIterator<Item = Block>) -> Result<()> {
        let mut chain = Chain::new(ranges)?;
        for b in blocks {
            chain.push(b, None)?;
        }
        chain.finish()
    }

    #[test]
    fn midnight_reversal_with_skipped_slots_and_overlapping_compactions() {
        let ranges = ranges();
        let mut chain = Chain::new(&ranges).unwrap();
        let [a, b, c, d, e] = rows();
        // The Jan 1 file surrounds the earlier date. Slot 50 proves the
        // gap after prefix slot 43 and must be checked before 53.
        for row in [a, b, d, e] {
            chain.push(row, Some(50)).unwrap();
        }
        chain.push(c, None).unwrap();
        chain.finish().unwrap();
        verify(&ranges, rows()).unwrap();
    }

    #[test]
    fn rejects_broken_ancestry_bad_partition_and_unanchored_lane() {
        for bad in [
            block(50, 48, Some(MIDNIGHT - 1)),
            Block {
                parent_id: "wrong".into(),
                ..block(50, 43, Some(MIDNIGHT - 1))
            },
            Block {
                day: DatePartition::from_timestamp(MIDNIGHT).unwrap(),
                ..block(50, 43, Some(MIDNIGHT - 1))
            },
            block(50, 43, None),
            block(43, 43, Some(MIDNIGHT)),
        ] {
            let mut blocks = rows();
            blocks[2] = bad;
            assert!(verify(&ranges(), blocks).is_err());
        }
        let mut blocks = rows();
        blocks[4].day = DatePartition::from_timestamp(MIDNIGHT - 1).unwrap();
        assert!(verify(&ranges(), blocks).is_err());
    }

    #[test]
    fn requires_matching_tail_count_origin_and_complete_coverage() {
        let mut plan = ranges();
        plan[0].ordinal = 1;
        assert!(verify(&plan, rows()).is_err());
        let mut plan = ranges();
        plan[1].last_id = "wrong".into();
        assert!(verify(&plan, rows()).is_err());
        let mut plan = ranges();
        plan[1].last_time = Some(MIDNIGHT);
        assert!(verify(&plan, rows()).is_err());
        let mut plan = ranges();
        plan[0].start -= 1;
        assert!(verify(&plan, rows()).is_err());
        assert!(verify(&ranges(), rows().into_iter().take(4)).is_err());
        assert!(verify(&ranges(), rows().into_iter().chain([block(55, 54, None)])).is_err());
    }

    #[test]
    fn untimed_genesis_uses_only_the_fixed_routing_day() {
        let plan = [SolanaRange {
            start: 0,
            stop: 1,
            ordinal: 1,
            last_id: "id0".into(),
            last_time: None,
        }];
        assert!(verify(&plan, [block(0, 0, None)]).is_err());
        let fallback = DatePartition::from_timestamp(SOLANA_GENESIS_ROUTING_SECONDS).unwrap();
        verify(
            &plan,
            [Block {
                day: fallback,
                ..block(0, 0, None)
            }],
        )
        .unwrap();
    }
}
