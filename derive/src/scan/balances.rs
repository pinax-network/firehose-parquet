//! Align a single final-only Firehose stream or private Parquet snapshot
//! with the pinned lake range. Both supply the missing call-frame data.
//! Both projections share this read, but either can refuse a block without
//! committing a partial date or preventing the other projection's commit.

use std::sync::Arc;

use deltalake_core::arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use firehose_parquet::auth::resolve_with;
use firehose_parquet::config::Config;
use firehose_parquet::grpc::{CancellationToken, FirehoseClient, StreamHandler};
use firehose_parquet::traits::BlockIdentity;
use futures::channel::mpsc;
use futures::{SinkExt, StreamExt};

use super::{inputs::Inputs, keccak, native::Native};
use super::{Counters, Rows, ScanError, Sink, Source, Step, TableSpec};
use crate::source::{Problem, SourceError, EXTENDED};
use crate::tables::{balances::project, inputs::Block, Derivation};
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

pub(super) async fn read<S: Sink>(
    source: &Source,
    chain: &str,
    specs: &[TableSpec],
    step: Step,
    mut lake: Rows,
    sinks: &mut [S],
    failed: &mut [Option<ScanError>],
) -> Result<Vec<Counters>, ScanError> {
    let capture = specs[0].derivation == Derivation::BalanceInputs;
    let mut inputs = source
        .inputs()
        .map(|table| Inputs::new(&table, specs, step))
        .transpose()?;
    let replay = inputs.is_some();
    let mut preimages = if specs.iter().any(|s| keccak::needed(s, replay)) && source.has_keccak()? {
        Some(keccak::Reader::new(source, step, lake.batch_rows)?)
    } else {
        None
    };
    let mut native = specs
        .iter()
        .any(|spec| spec.reads_native_changes(replay))
        .then(|| Native::new(source, step, lake.batch_rows))
        .transpose()?;
    let (tx, mut rx) = mpsc::channel(0);
    // Joining in the same task drops the RPC on any lake or writer failure.
    // Do not pass upstream status messages, cursors or URLs into job logs.
    let stream = async move {
        if replay {
            return Ok(());
        }
        let config = source
            .stream
            .as_deref()
            .ok_or_else(|| ScanError::Extended("no Firehose endpoint".into()))?;
        let client = FirehoseClient::new(Config {
            start_block: Some((step.after + 1) as u64),
            stop_block: Some(step.through as u64 + 1),
            ..config.clone()
        })
        .map_err(|_| ScanError::Extended("invalid Firehose configuration".into()))?;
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
    let consume = async {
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
                let mismatch = || {
                    ScanError::Extended(format!("metadata disagrees with lake at block {number}"))
                };
                if hashes.is_null(row) || times.is_null(row) {
                    return Err(mismatch());
                }
                let block = Block {
                    chain,
                    number,
                    id: hash,
                    micros,
                };
                let raw = match native.as_mut() {
                    Some(reader) => Some(reader.block(number, hash, micros).await?),
                    None => None,
                };
                let keccak = match preimages.as_mut() {
                    Some(reader) => Some(reader.block(block).await?),
                    None => None,
                };
                // A projection that refused an earlier block is out for
                // this date. Keep reading only for the remaining writers.
                active.clear();
                active.extend(
                    specs
                        .iter()
                        .zip(failed.iter())
                        .filter_map(|(spec, error)| error.is_none().then_some(*spec)),
                );
                let mut outputs = if let Some(input) = inputs.as_mut() {
                    input
                        .project(block, raw, keccak.as_deref(), &active)
                        .await?
                } else {
                    let (id, bytes) = rx.next().await.ok_or_else(|| {
                        ScanError::Extended(format!("stream ended before block {number}"))
                    })?;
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
                        return Err(mismatch());
                    }
                    if capture {
                        vec![block.capture(&bytes, raw.expect("native inputs"), keccak.as_deref())]
                    } else {
                        project(&bytes, chain, number, hash, micros, &active)
                            .map_err(ScanError::Extended)?
                    }
                }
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
        if let Some(reader) = native.as_mut() {
            reader.finish().await?;
        }
        if let Some(reader) = preimages.as_mut() {
            reader.finish().await?;
        }
        if let Some(input) = inputs.as_mut() {
            input.finish().await?;
        } else if rx.next().await.is_some() {
            return Err(ScanError::Extended(
                "stream continued beyond lake range".into(),
            ));
        }
        Ok(counts)
    };
    let ((), counts) = tokio::try_join!(stream, consume)?;
    Ok(counts)
}
