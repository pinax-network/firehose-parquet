//! Bound S3 Delta log downloads across all tables in a process.
//!
//! The kernel can prefetch 1,000 JSON files per scan. Several tables open
//! together, and every backfill lane runs in a separate process. Install
//! this wrapper on the bucket root before delta-rs builds either view of
//! the store: kernel replay uses the root, direct log reads the table view.

use std::sync::{Arc, LazyLock};
use std::task::Poll;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store_delta::path::Path;
use object_store_delta::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Eight workers can have at most 128 log object reads in flight in total.
/// This is independent of the number of tables and publication tasks.
const LOG_READS: usize = 16;
static BUDGET: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(LOG_READS)));

pub(super) fn shared(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(LogReads {
        inner,
        budget: Arc::clone(&BUDGET),
    })
}

#[derive(Debug)]
struct LogReads {
    inner: Arc<dyn ObjectStore>,
    budget: Arc<Semaphore>,
}

impl std::fmt::Display for LogReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

type Body = BoxStream<'static, Result<Bytes>>;

/// Headers can arrive well before the last bytes. Return the slot on EOF,
/// a failed body, or cancellation, even if the caller keeps the spent stream.
fn hold(mut body: Body, permit: OwnedSemaphorePermit) -> Body {
    let mut permit = Some(permit);
    stream::poll_fn(move |cx| {
        if permit.is_none() {
            return Poll::Ready(None);
        }
        let next = body.poll_next_unpin(cx);
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            permit.take();
        }
        next
    })
    .boxed()
}

#[async_trait]
impl ObjectStore for LogReads {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if !path.as_ref().split('/').any(|part| part == "_delta_log") {
            return self.inner.get_opts(path, options).await;
        }
        // Acquire before the first attempt and keep the slot across retries.
        // The kernel drains bodies in order: re-queuing an earlier request
        // behind later, undrained responses could block it indefinitely.
        // Enqueue on the first poll. Tokio can otherwise yield before queueing
        // when a task exhausts its cooperative budget. Later responses could
        // then hold every slot while the kernel waits for the skipped file.
        // Only admission is unconstrained. The actual I/O stays cooperative.
        let permit = tokio::task::coop::unconstrained(Arc::clone(&self.budget).acquire_owned())
            .await
            .expect("the log read budget is never closed");
        let head = options.head;
        let mut result = self.inner.get_opts(path, options).await?;
        if !head {
            if let GetResultPayload::Stream(body) = result.payload {
                result.payload = GetResultPayload::Stream(hold(body, permit));
            }
        }
        Ok(result)
    }

    // Keep ObjectStore's default get_ranges: each coalesced request goes
    // through get_opts. Forward writes unchanged, including conditional PUTs.
    // Do not hold a permit on a listing while its consumer opens log files.
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(path, data, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn body_error_returns_the_slot_without_waiting_for_drop() {
        let budget = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&budget).acquire_owned().await.unwrap();
        let broken = object_store_delta::Error::NotImplemented {
            operation: "read".into(),
            implementer: "test".into(),
        };
        let mut response = hold(
            stream::iter([Ok(Bytes::from_static(b"part")), Err(broken)]).boxed(),
            permit,
        );
        assert!(response.next().await.unwrap().is_ok());
        assert_eq!(budget.available_permits(), 0);
        assert!(response.next().await.unwrap().is_err());
        assert_eq!(budget.available_permits(), 1);
        assert!(response.next().await.is_none());
    }
}
