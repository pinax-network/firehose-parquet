//! Read a final Extended stream or reconstruct the required traces from raw v2.
//! Both projections share this read, but either can refuse a block without
//! committing a partial date or preventing the other projection's commit.

use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use firehose_parquet::auth::resolve_with;
use firehose_parquet::config::Config;
use firehose_parquet::grpc::{CancellationToken, FirehoseClient, StreamHandler};
use firehose_parquet::traits::BlockIdentity;
use futures::channel::mpsc;
use futures::{SinkExt, StreamExt};

use prost::Message;

use super::{
    raw_block, Counters, Derivation, Rows, ScanError, Sink, Source, SourceTable, Step, TableSpec,
};
use crate::source::{Problem, SourceError, EXTENDED};
use crate::tables::balances::{project, project_sized};
use crate::{ConfigError, Env};

pub(crate) fn configuration(endpoint: &str, env: Env<'_>) -> Result<Arc<Config>, ConfigError> {
    let invalid = || ConfigError("invalid --balances-endpoint Firehose URL".into());
    let authority = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .ok_or_else(invalid)?;
    if authority.trim_end_matches('/').is_empty()
        || authority
            .trim_end_matches('/')
            .contains(['/', '?', '#', '@'])
        || endpoint.chars().any(char::is_whitespace)
    {
        return Err(invalid());
    }
    let credentials = resolve_with(endpoint, None, None, env).map_err(|_| invalid())?;
    let config = Config {
        endpoint: endpoint.to_owned(),
        api_key: credentials.api_key,
        jwt_token: credentials.jwt_token,
        final_blocks_only: true,
        ..Config::default()
    };
    FirehoseClient::new(config.clone())
        .map_err(|_| ConfigError("invalid Firehose credentials for balances".into()))?;
    Ok(Arc::new(config))
}

/// One sender and no extra channel slots. Backpressure from the Parquet
/// writers stops the gRPC reader before another block is delivered.
struct Sender(mpsc::Sender<(BlockIdentity, Vec<u8>)>);

impl StreamHandler for Sender {
    fn block(
        &mut self,
        bytes: Vec<u8>,
        url: String,
        _: String,
        id: BlockIdentity,
        step: i32,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            step == 3 && url.rsplit('/').next() == Some("sf.ethereum.type.v2.Block"),
            "expected a final EVM block"
        );
        self.0
            .try_send((id, bytes))
            .map_err(|_| anyhow::anyhow!("balance reader closed"))
    }

    async fn drain(&mut self) -> anyhow::Result<()> {
        self.0.flush().await?;
        Ok(())
    }
}

fn projections(specs: &[TableSpec]) -> (bool, bool) {
    (
        specs
            .iter()
            .any(|s| matches!(s.derivation, Derivation::NativeBalances)),
        specs
            .iter()
            .any(|s| matches!(s.derivation, Derivation::Erc20Balances)),
    )
}

/// All readers of one block share a single projection of each child table.
pub(crate) fn children(specs: &[TableSpec]) -> Vec<SourceTable> {
    let (native, erc20) = projections(specs);
    raw_block::tables(native, erc20)
}

/// Sparse child streams have independent file boundaries. Retain at most
/// one projected batch per table, even across gaps or a split block.
struct Cursor {
    rows: Rows,
    batch: Option<RecordBatch>,
    offset: usize,
}

impl Cursor {
    async fn append(
        &mut self,
        number: i64,
        block: &mut raw_block::RawBlock,
    ) -> Result<(), ScanError> {
        loop {
            if self.batch.is_none() {
                self.batch = self.rows.next().await?;
                self.offset = 0;
            }
            let Some(batch) = &self.batch else {
                return Ok(());
            };
            let numbers = batch
                .column_by_name("block_num")
                .expect("projected field")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("checked Long");
            let table = self.rows.table.name;
            while self.offset < batch.num_rows() {
                let height = numbers.value(self.offset);
                if height > number {
                    return Ok(());
                }
                if height < number {
                    return Err(ScanError::Extended(format!(
                        "{table}: block {height} behind {number}"
                    )));
                }
                block.push(table, batch, self.offset).map_err(|err| {
                    ScanError::Extended(format!("{table} at block {number}: {err}"))
                })?;
                self.offset += 1;
            }
            self.batch = None;
        }
    }
}

enum Input {
    Raw(Vec<Cursor>),
    Extended(mpsc::Receiver<(BlockIdentity, Vec<u8>)>),
}

pub(super) async fn read<S: Sink>(
    source: &Source,
    chain: &str,
    specs: &[TableSpec],
    step: Step,
    (lake, children): (Rows, Vec<Rows>),
    sinks: &mut [S],
    failed: &mut [Option<ScanError>],
) -> Result<Vec<Counters>, ScanError> {
    let Some(config) = source.stream.as_deref() else {
        let inputs = children
            .into_iter()
            .map(|rows| Cursor {
                rows,
                batch: None,
                offset: 0,
            })
            .collect();
        return consume(Input::Raw(inputs), chain, specs, step, lake, sinks, failed).await;
    };
    let client = FirehoseClient::new(Config {
        start_block: Some((step.after + 1) as u64),
        stop_block: Some(step.through as u64 + 1),
        ..config.clone()
    })
    .map_err(|_| ScanError::Extended("invalid Firehose configuration".into()))?;
    let (tx, rx) = mpsc::channel(0);
    // Joining in the same task drops the RPC on any lake or writer failure.
    // Do not pass upstream status messages, cursors or URLs into job logs.
    let stream = async move {
        let mut sender = Sender(tx);
        client
            .stream_blocks_with_quiet(None, &CancellationToken::new(), None, &mut sender)
            .await
            .map_err(|_| {
                ScanError::Extended(format!(
                    "final EVM stream failed for blocks {} to {}",
                    step.after + 1,
                    step.through
                ))
            })
    };
    let consume = consume(Input::Extended(rx), chain, specs, step, lake, sinks, failed);
    let ((), counts) = tokio::try_join!(stream, consume)?;
    Ok(counts)
}

async fn consume<S: Sink>(
    mut input: Input,
    chain: &str,
    specs: &[TableSpec],
    step: Step,
    mut lake: Rows,
    sinks: &mut [S],
    failed: &mut [Option<ScanError>],
) -> Result<Vec<Counters>, ScanError> {
    let (native, erc20) = projections(specs);
    let mut counts: Vec<_> = specs.iter().map(Counters::new).collect();
    let mut active: Vec<TableSpec> = Vec::with_capacity(specs.len());
    let mut expected = step.after + 1;
    let invalid = |problem| SourceError::unsupported("blocks", Some(step.date), problem);
    while let Some(batch) = lake.next().await? {
        // Rows checks the field types before projecting a file.
        let column = |name| {
            batch
                .column_by_name(name)
                .expect("projected field")
                .as_any()
        };
        let numbers = column("block_num").downcast_ref::<Int64Array>().unwrap();
        let hashes = column("block_id").downcast_ref::<StringArray>().unwrap();
        let times = column("timestamp")
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let levels = column("detail_level")
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let number = numbers.value(row);
            if number != expected {
                return Err(invalid(Problem::Blocks {
                    file: Some(lake.file().to_owned()),
                    expected,
                    found: Some(number),
                })
                .into());
            }
            let level = levels.is_valid(row).then(|| levels.value(row));
            if level != Some(EXTENDED) {
                return Err(invalid(Problem::Detail {
                    file: lake.file().to_owned(),
                    block: number,
                    level: level.map(str::to_owned),
                })
                .into());
            }
            let hash = hashes.value(row);
            let micros = times.value(row);
            if hashes.is_null(row) || times.is_null(row) {
                return Err(ScanError::Extended(format!(
                    "missing metadata for block {number}"
                )));
            }
            // A projection that refused an earlier block is out for
            // this date. Keep reading only for the remaining writers.
            active.clear();
            active.extend(
                specs
                    .iter()
                    .zip(failed.iter())
                    .filter_map(|(spec, error)| error.is_none().then_some(*spec)),
            );
            let mut outputs = match &mut input {
                Input::Extended(rx) => {
                    let (mut id, bytes) = rx.next().await.ok_or_else(|| {
                        ScanError::Extended(format!("stream ended before block {number}"))
                    })?;
                    id.apply_evm_genesis_timestamp()
                        .map_err(|e| ScanError::Extended(e.to_string()))?;
                    if id.block_num != number as u64
                        || hash.strip_prefix("0x").is_none_or(|s| {
                            !s.eq_ignore_ascii_case(
                                id.block_id.strip_prefix("0x").unwrap_or(&id.block_id),
                            )
                        })
                        || id
                            .timestamp_millis()
                            .ok()
                            .and_then(|ms| ms.checked_mul(1000))
                            != Some(micros)
                    {
                        return Err(ScanError::Extended(format!(
                            "metadata disagrees with lake at block {number}"
                        )));
                    }
                    project(&bytes, chain, number, hash, micros, &active)
                }
                Input::Raw(children) => {
                    let invalid =
                        |reason| ScanError::Extended(format!("raw v2 block {number}: {reason}"));
                    let mut block =
                        raw_block::RawBlock::new(&batch, row, native, erc20).map_err(invalid)?;
                    for child in children {
                        child.append(number, &mut block).await?;
                    }
                    let (block, payload_length) = block.finish().map_err(invalid)?;
                    // The pinned modules use a different protobuf implementation.
                    // Transcode only the fields the reducers consume, one block at a time.
                    project_sized(
                        &block.encode_to_vec(),
                        payload_length,
                        chain,
                        number,
                        hash,
                        micros,
                        &active,
                    )
                }
            }
            .map_err(ScanError::Extended)?
            .into_iter();
            for index in 0..specs.len() {
                if failed[index].is_some() {
                    continue;
                }
                match outputs.next().expect("one result per active table") {
                    Err(reason) => failed[index] = Some(ScanError::Extended(reason)),
                    Ok(rows) if rows.num_rows() != 0 => {
                        let n = rows.num_rows() as u64;
                        counts[index].candidates += n;
                        counts[index].rows += n;
                        if let Err(error) = sinks[index].write(rows).await {
                            failed[index] = Some(ScanError::Sink(error));
                        }
                    }
                    Ok(_) => {}
                }
            }
            if failed.iter().all(Option::is_some) {
                return Err(failed[0].take().expect("all projections failed"));
            }
            expected += 1;
        }
    }
    if expected <= step.through {
        return Err(invalid(Problem::Blocks {
            file: None,
            expected,
            found: None,
        })
        .into());
    }
    if let Input::Extended(mut rx) = input {
        if rx.next().await.is_some() {
            return Err(ScanError::Extended(
                "stream continued beyond lake range".into(),
            ));
        }
    }
    Ok(counts)
}

pub(crate) fn qualified_inputs() -> Vec<&'static str> {
    raw_block::tables_qualified()
        .iter()
        .map(|s| s.name)
        .collect()
}

/// A qualification covers exactly one contiguous chain of blocks. Read the
/// pinned Delta files in the same order as Core, including sparse children.
pub(crate) async fn qualified(
    source: &Source,
    step: Step,
    replay: &mut crate::lending::Replay<'_>,
) -> anyhow::Result<()> {
    let open = |table: SourceTable| {
        Ok::<_, SourceError>(Rows::new(
            source.object_store(table.name)?,
            table,
            super::Pushdown::none(),
            source.date_files(table.name, step.date)?,
            (step.after, step.through),
            super::BATCH_ROWS,
        ))
    };
    let mut lake = open(raw_block::QUALIFIED_BLOCKS)?;
    let mut children = Vec::new();
    for table in raw_block::tables_qualified() {
        let mut rows = open(table)?;
        rows.order.nested = true;
        children.push(Cursor {
            rows,
            batch: None,
            offset: 0,
        });
    }
    let mut number = step.after + 1;
    while let Some(batch) = lake.next().await? {
        let times = batch
            .column_by_name("timestamp")
            .and_then(|a| a.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .ok_or_else(|| anyhow::anyhow!("invalid block timestamps"))?;
        for row in 0..batch.num_rows() {
            let mut block =
                raw_block::RawBlock::new_qualified(&batch, row).map_err(anyhow::Error::msg)?;
            for child in &mut children {
                child.append(number, &mut block).await?;
            }
            let (block, length) = block.finish().map_err(anyhow::Error::msg)?;
            anyhow::ensure!(
                i64::try_from(block.number)? == number && number <= step.through,
                "non-contiguous raw v2 block at {number}"
            );
            replay
                .project(number, times.value(row), &block.encode_to_vec(), length)
                .await?;
            number += 1;
        }
    }
    anyhow::ensure!(number == step.through + 1, "missing block {number}");
    Ok(())
}
