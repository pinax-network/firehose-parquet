//! Keep only the two ends of each key's history mutable. The newest
//! interval may close tomorrow. The oldest may extend backwards when the
//! upstream backfill supplies another day. Once an interval is between
//! those two, neither kind of work can change it.

use std::collections::HashMap;

use anyhow::{ensure, Context, Result};
use deltalake_core::datafile::writer::{PartitionWriter, PartitionWriterConfig};
use deltalake_core::kernel::{Action, Remove};
use deltalake_core::logstore::ObjectStoreRef;
use deltalake_core::parquet::basic::{Compression, ZstdLevel};
use deltalake_core::parquet::file::metadata::{KeyValue, SortingColumn};
use deltalake_core::parquet::file::properties::{BloomFilterPosition, WriterProperties};
use deltalake_core::parquet::schema::types::ColumnPath;
use deltalake_core::table::config::TablePropertiesExt;
use deltalake_core::DeltaTable;
use serde_json::Value;

use super::rows::{self, Address, Closes, Edges, Interval, Key};
use super::{delta, ERC20, VERSION};
use crate::table::{DECODER_VERSION_TAG, KIND_TAG};
use crate::writer::{BLOOM_FPP, DECODER_VERSION_KEY, ROW_GROUP_ROWS, TABLE_KEY};
use crate::Config;

const BOUNDARY: &str = "boundary";
const HISTORY: &str = "history";
// Read and rewrite at most one old boundary file at a time. A single
// address always stays together even if it exceeds the target.
const MAX_ROWS: usize = 4 * ROW_GROUP_ROWS;

struct Range {
    low: Address,
    high: Address,
    count: u64,
    size: u64,
    remove: Remove,
}

fn ranges(delta: &DeltaTable) -> Result<Vec<Range>> {
    let mut ranges = Vec::new();
    for file in delta.snapshot()?.log_data().iter() {
        #[allow(deprecated)]
        let tags = file.add_action().tags.context("missing daily tags")?;
        let kind = tags.get(KIND_TAG).and_then(Option::as_deref);
        ensure!(
            tags.get(DECODER_VERSION_TAG)
                .and_then(Option::as_deref)
                .and_then(|s| s.parse::<i64>().ok())
                == Some(VERSION),
            "unexpected daily version"
        );
        if kind == Some(HISTORY) {
            continue;
        }
        ensure!(kind == Some(BOUNDARY), "unexpected interval file kind");
        let stats: Value = serde_json::from_str(&file.stats().context("missing daily stats")?)?;
        let bound = |what: &str| {
            rows::parse_address(
                stats[what]["address"]
                    .as_str()
                    .context("missing address bounds")?,
            )
        };
        let low = bound("minValues")?;
        let high = bound("maxValues")?;
        ensure!(low <= high, "inverted address bounds");
        ranges.push(Range {
            low,
            high,
            count: stats["numRecords"].as_u64().context("missing count")?,
            size: u64::try_from(file.size())?,
            remove: file.remove_action(true),
        });
    }
    ranges.sort_by_key(|r| r.low);
    ensure!(
        ranges.windows(2).all(|w| w[0].high < w[1].low),
        "overlapping daily address ranges"
    );
    Ok(ranges)
}

fn properties(table: &str) -> WriterProperties {
    let erc20 = table == ERC20;
    let order = if erc20 { vec![0, 1, 3] } else { vec![0, 2] };
    let sorting = order
        .iter()
        .map(|&i| SortingColumn {
            column_idx: i,
            descending: i >= 2,
            nulls_first: false,
        })
        .collect();
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).expect("ZSTD 3")))
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_sorting_columns(Some(sorting))
        .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
        .set_key_value_metadata(Some(vec![
            KeyValue::new(TABLE_KEY.to_owned(), table.to_owned()),
            KeyValue::new(DECODER_VERSION_KEY.to_owned(), VERSION.to_string()),
        ]));
    for col in ["address", "contract_address"]
        .into_iter()
        .take(if erc20 { 2 } else { 1 })
    {
        let path = ColumnPath::new(vec![col.to_owned()]);
        props = props
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path.clone(), BLOOM_FPP)
            .set_column_bloom_filter_max_ndv(path, ROW_GROUP_ROWS as u64);
    }
    props.build()
}

struct Writer<'a> {
    delta: &'a DeltaTable,
    table: &'static str,
    store: ObjectStoreRef,
    target: usize,
    actions: Vec<Action>,
}

impl Writer<'_> {
    async fn write(&mut self, kind: &str, rows: &[(Key, Interval)]) -> Result<()> {
        let mut start = 0;
        while start < rows.len() {
            // Leave room on both sides of a split. A full range that
            // grows by one key must not shed a tiny file every day.
            let left = rows.len() - start;
            let parts = left.div_ceil(self.target);
            let mut end = start + left.div_ceil(parts);
            while end < rows.len() && rows[end].0.address == rows[end - 1].0.address {
                end += 1;
            }
            self.file(kind, &rows[start..end]).await?;
            start = end;
        }
        Ok(())
    }

    async fn file(&mut self, kind: &str, rows: &[(Key, Interval)]) -> Result<()> {
        let erc20 = self.table == ERC20;
        let schema = rows::schema(erc20);
        let config = PartitionWriterConfig::try_new(
            schema.clone(),
            Default::default(),
            Some(properties(self.table)),
            None,
            None,
            None,
            None,
        )?;
        let stats = delta::stats(erc20).split(',').map(str::to_owned).collect();
        let mut writer = PartitionWriter::try_with_config(
            self.store.clone(),
            config,
            self.delta.snapshot()?.table_config().num_indexed_cols(),
            Some(stats),
        )?;
        for batch in rows.chunks(8192) {
            writer.write(&rows::batch(schema.clone(), batch)?).await?;
        }
        let mut files = writer.close().await?;
        ensure!(files.len() == 1, "one daily file expected");
        let mut add = files.pop().context("missing written file")?;
        let mut stats: Value =
            serde_json::from_str(add.stats.as_deref().context("missing file stats")?)?;
        ensure!(
            stats["numRecords"].as_u64() == Some(rows.len() as u64),
            "file row count mismatch"
        );
        // Delta writers may truncate string statistics. These are exact
        // account boundaries and are also used to locate the next merge.
        for (bound, address) in [
            ("minValues", rows[0].0.address),
            ("maxValues", rows[rows.len() - 1].0.address),
        ] {
            stats[bound]["address"] = Value::String(format!("0x{}", hex::encode(address)));
        }
        add.stats = Some(stats.to_string());
        add.tags = Some(HashMap::from([
            (KIND_TAG.to_owned(), Some(kind.to_owned())),
            (DECODER_VERSION_TAG.to_owned(), Some(VERSION.to_string())),
        ]));
        self.actions.push(Action::Add(add));
        Ok(())
    }
}

// A key holds [ongoing] or [ongoing, oldest]. Hand the interval displaced
// from the middle to the immutable history writer. An equal older close
// moves the origin (including block and timestamp) back to that observation.
fn apply(
    pair: &mut Vec<Interval>,
    mut close: Interval,
    backwards: bool,
) -> Result<(bool, Option<Interval>)> {
    if pair.is_empty() {
        pair.push(close);
        return Ok((true, None));
    }
    if backwards {
        let first = pair.last_mut().context("missing first interval")?;
        ensure!(
            close.from < first.from,
            "backfill crossed existing coverage"
        );
        if close.amount == first.amount {
            close.to = first.to;
            *first = close;
        } else {
            close.to = first.from;
            pair.push(close);
        }
    } else {
        let latest = &mut pair[0];
        ensure!(
            close.from > latest.from,
            "new close crossed existing coverage"
        );
        if close.amount == latest.amount {
            return Ok((false, None));
        }
        latest.to = close.from;
        pair.insert(0, close);
    }
    Ok((true, (pair.len() == 3).then(|| pair.remove(1))))
}

pub(super) async fn merge(
    config: &Config,
    delta: &DeltaTable,
    table: &'static str,
    closes: Closes,
    backwards: bool,
) -> Result<Vec<Action>> {
    if closes.is_empty() {
        return Ok(vec![]);
    }
    let mut writer = Writer {
        delta,
        table,
        store: config.data_store(table, delta.object_store()),
        target: config.file_rows.min(MAX_ROWS as u64) as usize,
        actions: Vec::new(),
    };
    let mut updates = closes.into_iter().peekable();
    let mut history = Vec::new();
    // Insert gaps into the next range. Extend the final range for new
    // high addresses instead of making a fresh file for every new high.
    let mut ranges = ranges(delta)?.into_iter();
    while updates.peek().is_some() {
        let range = ranges.next();
        let last = ranges.len() == 0;
        let mut edges = Edges::new();
        if let Some(old) = &range {
            if !last && updates.peek().is_some_and(|(k, _)| k.address > old.high) {
                continue;
            }
            edges = rows::edges(
                writer.store.clone(),
                &old.remove.path,
                old.size,
                table == ERC20,
                old.count,
            )
            .await?;
            ensure!(
                edges.keys().next().is_some_and(|k| k.address == old.low)
                    && edges
                        .keys()
                        .next_back()
                        .is_some_and(|k| k.address == old.high),
                "incorrect boundary statistics"
            );
        }
        let mut changed = false;
        while let Some((key, close)) =
            updates.next_if(|(k, _)| last || range.as_ref().is_some_and(|r| k.address <= r.high))
        {
            let (modified, interior) = apply(edges.entry(key).or_default(), close, backwards)?;
            changed |= modified;
            if let Some(row) = interior {
                if history.len() >= writer.target
                    && history
                        .last()
                        .is_some_and(|(last, _): &(Key, Interval)| last.address != key.address)
                {
                    writer.write(HISTORY, &history).await?;
                    history.clear();
                }
                history.push((key, row));
            }
            // At the end of the old range the remaining keys are all
            // new. Bound staging memory on initial load and tail growth.
            if last
                && edges.len() >= writer.target
                && updates.len() >= writer.target
                && range.as_ref().is_none_or(|r| key.address >= r.high)
                && updates.peek().is_none_or(|(k, _)| k.address != key.address)
            {
                break;
            }
        }
        if changed {
            if let Some(old) = range {
                writer.actions.push(Action::Remove(old.remove));
            }
            write_edges(&mut writer, edges).await?;
        }
    }
    writer.write(HISTORY, &history).await?;
    Ok(writer.actions)
}

async fn write_edges(writer: &mut Writer<'_>, edges: Edges) -> Result<()> {
    let rows: Vec<_> = edges
        .into_iter()
        .flat_map(|(key, pair)| pair.into_iter().map(move |v| (key, v)))
        .collect();
    writer.write(BOUNDARY, &rows).await
}
