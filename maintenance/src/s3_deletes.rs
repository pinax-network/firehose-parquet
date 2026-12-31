//! Limit DeleteObjects fan-out on the maintenance S3 store. Both delta-rs
//! (lite VACUUM) and our filtered full VACUUM use ObjectStore::delete_stream.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

// object_store 0.13 sends up to 20 requests of 1,000 keys apiece. On RGW,
// a 200 can arrive well before the XML body containing per-key results.
// Bound both the work per response and the number of outstanding responses.
const KEYS_PER_REQUEST: usize = 100;
const REQUESTS_PER_STREAM: usize = 4;

#[derive(Debug)]
pub(super) struct BoundedDeletes {
    pub(super) inner: Arc<dyn ObjectStore>,
    pub(super) deletes: Arc<dyn ObjectStore>,
}

impl std::fmt::Display for BoundedDeletes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for BoundedDeletes {
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = Arc::clone(&self.deletes);
        paths
            .chunks(KEYS_PER_REQUEST)
            // Give S3 a finite stream smaller than its bulk limit. Hold the
            // slot until the whole response has been read. Keep every result
            // in input order, including errors. Never replay an uncertain batch.
            .map(move |batch| {
                store
                    .delete_stream(stream::iter(batch).boxed())
                    .collect::<Vec<_>>()
            })
            .buffered(REQUESTS_PER_STREAM)
            .flat_map(stream::iter)
            .boxed()
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(path, opts).await
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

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
