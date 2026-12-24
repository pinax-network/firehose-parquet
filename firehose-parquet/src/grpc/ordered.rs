//! Parallel fetch for one finalized Solana writer. Only the ordered consumer
//! calls the ingestion handler, including its parent, routing and cursor logic.
use super::{
    BlockIdentity, CancellationToken, Channel, FirehoseClient, PipelineMetrics, QuietPeriod,
    ReadMode, StreamHandler,
};
use anyhow::{ensure, Context, Result};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
};

/// Independent bounded Firehose requests, never independent writers.
#[derive(Clone, Copy, Debug)]
pub struct SolanaReaders {
    pub count: u8,
    pub slots: u64,
}

const QUEUE_BYTES: u32 = 256 * 1024 * 1024;
const MAX_QUEUED_BLOCKS: usize = 128;

struct Block {
    payload: Vec<u8>,
    type_url: String,
    cursor: String,
    identity: BlockIdentity,
    step: i32,
}

type Queued = (Block, OwnedSemaphorePermit);

struct Sender {
    tx: mpsc::Sender<Queued>,
    pending: Option<Block>,
    bytes: Arc<Semaphore>,
    capacity: u32,
    start: u64,
}

impl StreamHandler for Sender {
    fn block(
        &mut self,
        payload: Vec<u8>,
        type_url: String,
        cursor: String,
        identity: BlockIdentity,
        step: i32,
    ) -> Result<()> {
        ensure!(
            identity.block_num >= self.start,
            "Solana reader received slot {} below its start {}",
            identity.block_num,
            self.start
        );
        self.pending = Some(Block {
            payload,
            type_url,
            cursor,
            identity,
            step,
        });
        Ok(())
    }

    async fn drain(&mut self) -> Result<()> {
        let block = self.pending.take().context("no block to enqueue")?;
        let size = block.payload.len()
            + block.type_url.len()
            + block.cursor.len()
            + block.identity.block_id.len()
            + block.identity.parent_id.len();
        ensure!(
            size <= self.capacity as usize,
            "Solana block exceeds reader byte budget. Reduce --solana-readers"
        );
        let cost = size.max(1) as u32;
        let permit = self.bytes.clone().acquire_many_owned(cost).await?;
        self.tx
            .send((block, permit))
            .await
            .map_err(|_| anyhow::anyhow!("ordered reader closed"))
    }
}

struct Reader {
    rx: mpsc::Receiver<Queued>,
    task: JoinHandle<Result<Channel>>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        // Includes cancellation, a rejected parent and a downstream write failure.
        self.task.abort();
    }
}

impl FirehoseClient {
    fn spawn_reader(
        &self,
        start: u64,
        stop: u64,
        cursor: Option<String>,
        capacity: u32,
        reusable: Option<Channel>,
        shutdown: CancellationToken,
    ) -> Reader {
        let mode = if Some(stop) == self.config.stop_block {
            ReadMode::Last
        } else {
            ReadMode::Interior
        };
        let mut config = self.config.clone();
        config.start_block = Some(start);
        config.stop_block = Some(stop);
        // Bound each decoded response as well as the queue. The sum of
        // in-flight message limits stays bounded as readers are added.
        config.grpc.max_message_bytes = config.grpc.max_message_bytes.min(capacity);
        let client = Self {
            config,
            auth: self.auth.clone(),
            metrics: self.metrics.clone(),
        };
        let (tx, rx) = mpsc::channel(MAX_QUEUED_BLOCKS);
        // Independent budgets prevent later ranges from starving the head.
        let mut sender = Sender {
            tx,
            pending: None,
            bytes: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
            start,
        };
        let task = tokio::spawn(async move {
            client
                .stream_range(cursor, &shutdown, None, &mut sender, mode, reusable)
                .await
                .with_context(|| format!("reading Solana slots [{start}, {stop})"))
        });
        Reader { rx, task }
    }

    /// Supply finalized slots in range order to a protected Solana session.
    /// The handler must verify every parent slot and hash, including across
    /// empty ranges, and enforce the final exclusive stop at completion.
    pub async fn stream_solana_ranges<H: StreamHandler>(
        &self,
        readers: SolanaReaders,
        resume: Option<(u64, String)>,
        shutdown: &CancellationToken,
        quiet_after: Option<Duration>,
        handler: &mut H,
    ) -> Result<()> {
        ensure!(
            (2..=16).contains(&readers.count) && (1..=65536).contains(&readers.slots),
            "invalid Solana reader count or range size"
        );
        ensure!(
            self.config.final_blocks_only && self.config.backfill_lane.is_none(),
            "Solana readers require a single finalized writer"
        );
        let origin = self
            .config
            .start_block
            .context("Solana readers need a start")?;
        let stop = self
            .config
            .stop_block
            .context("Solana readers need a stop")?;
        ensure!(
            origin < stop && i64::try_from(stop - 1).is_ok(),
            "invalid Solana slot range"
        );
        let (mut start, mut cursor) = match resume {
            Some((last, cursor)) => {
                ensure!(
                    (origin..stop).contains(&last) && !cursor.is_empty(),
                    "invalid Solana resume position"
                );
                (last + 1, Some(cursor))
            }
            None => (origin, None),
        };
        let _activity = self.metrics.as_ref().map(PipelineMetrics::begin_stream);
        let mut quiet = QuietPeriod::new(quiet_after);
        let mut active = VecDeque::new();
        let mut reusable = None;
        let capacity = QUEUE_BYTES / u32::from(readers.count);
        loop {
            while start < stop && active.len() < usize::from(readers.count) {
                let end = (start + readers.slots).min(stop);
                active.push_back(self.spawn_reader(
                    start,
                    end,
                    cursor.take(),
                    capacity,
                    reusable.take(),
                    shutdown.clone(),
                ));
                start = end;
            }
            let Some(mut reader) = active.pop_front() else {
                return Ok(());
            };
            while let Some((block, _permit)) = quiet
                .await_unless_shutdown(shutdown, handler, reader.rx.recv())
                .await?
            {
                let Block {
                    payload,
                    type_url,
                    cursor,
                    identity,
                    step,
                } = block;
                if let Some(metrics) = &self.metrics {
                    metrics.record_stream_message(
                        (identity.timestamp != 0 || identity.timestamp_nanos != 0).then_some(
                            identity.timestamp as f64 + f64::from(identity.timestamp_nanos) / 1e9,
                        ),
                    );
                }
                handler.block(payload, type_url, cursor, identity, step)?;
                handler.drain().await?;
                quiet.restart();
            }
            // A closed queue is not proof of success: fail on RPC errors and panics.
            reusable = Some(
                (&mut reader.task)
                    .await
                    .context("Solana reader task failed")??,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue() -> (Sender, mpsc::Receiver<Queued>) {
        let (tx, rx) = mpsc::channel(8);
        (
            Sender {
                tx,
                pending: None,
                start: 42,
                capacity: 8,
                bytes: Arc::new(Semaphore::new(8)),
            },
            rx,
        )
    }

    fn stage(sender: &mut Sender, slot: u64, size: usize) -> Result<()> {
        sender.block(
            vec![1; size],
            String::new(),
            String::new(),
            BlockIdentity {
                block_num: slot,
                ..Default::default()
            },
            3,
        )
    }

    #[tokio::test]
    async fn byte_budget_waits_for_consumption_and_rejects_oversize() {
        let (mut sender, mut rx) = queue();
        assert!(stage(&mut sender, 41, 1).is_err());
        stage(&mut sender, 42, 9).unwrap();
        assert!(sender.drain().await.is_err());
        stage(&mut sender, 42, 8).unwrap();
        sender.drain().await.unwrap();
        stage(&mut sender, 43, 1).unwrap();
        let mut next = Box::pin(sender.drain());
        assert!(futures::poll!(&mut next).is_pending());
        drop(rx.recv().await.unwrap());
        next.await.unwrap();
        assert_eq!(rx.recv().await.unwrap().0.identity.block_num, 43);
        assert_eq!(sender.bytes.available_permits(), 8);
    }

    #[tokio::test]
    async fn dropping_reader_cancels_a_backpressured_range() {
        let (mut sender, rx) = queue();
        let bytes = sender.bytes.clone();
        let (done, mut stopped) = tokio::sync::oneshot::channel::<()>();
        stage(&mut sender, 42, 8).unwrap();
        sender.drain().await.unwrap();
        stage(&mut sender, 43, 8).unwrap();
        let task = tokio::spawn(async move {
            let _done = done;
            sender.drain().await?;
            std::future::pending().await
        });
        tokio::task::yield_now().await;
        assert!(stopped.try_recv().is_err());
        assert!(!task.is_finished());
        drop(Reader { rx, task });
        assert!(tokio::time::timeout(Duration::from_secs(2), stopped)
            .await
            .unwrap()
            .is_err());
        assert_eq!(bytes.available_permits(), 8);
    }
}
