//! A directory served as a bucket, for the tests of the source: every
//! request is recorded, and a prefix can be made to answer "access denied".
//!
//! A source in a bucket is read through the same code as one on disk, but
//! its tables are addressed from the bucket's root and a request can fail in
//! ways a directory never does. What a test asserts with it is what was
//! requested (which table first, no data file for the pin, no file a read
//! pruned) and what an error that is not an absence turns into.

use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use firehose_parquet::delta::store::DeltaStore;
use futures::stream::{self, BoxStream};
use futures::StreamExt as _;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// The name of the bucket.
pub(crate) const BUCKET: &str = "lake-bucket";

/// The directory `root` as the bucket [`BUCKET`].
#[derive(Debug)]
pub(crate) struct Bucket {
    files: LocalFileSystem,
    /// Every read request so far: `GET <key>` or `LIST <prefix>`.
    requests: Mutex<Vec<String>>,
    /// Keys below this prefix answer "access denied".
    denied: Mutex<Option<String>>,
}

impl Bucket {
    pub(crate) fn new(root: &Path) -> Arc<Self> {
        Arc::new(Self {
            files: LocalFileSystem::new_with_prefix(root).expect("a directory"),
            requests: Mutex::default(),
            denied: Mutex::default(),
        })
    }

    /// The Delta tables below `prefix` of the bucket.
    pub(crate) fn store(self: &Arc<Self>, prefix: &str) -> DeltaStore {
        let store: Arc<dyn ObjectStore> = Arc::clone(self) as _;
        DeltaStore::s3(BUCKET, prefix, store).expect("a prefix")
    }

    /// From now on, every request for a key below `prefix` is denied.
    pub(crate) fn deny(&self, prefix: &str) {
        *self.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(prefix.to_owned());
    }

    /// The requests made since the last call, in order.
    pub(crate) fn take_requests(&self) -> Vec<String> {
        std::mem::take(&mut *self.requests.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Records a request, and refuses it when its key is denied.
    fn asked(&self, verb: &str, key: &str) -> Result<()> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("{verb} {key}"));
        let denied = self.denied.lock().unwrap_or_else(PoisonError::into_inner);
        match denied.as_deref() {
            Some(prefix) if key.starts_with(prefix) => Err(object_store::Error::PermissionDenied {
                path: key.to_owned(),
                source: "AccessDenied: the test denies this prefix".into(),
            }),
            _ => Ok(()),
        }
    }
}

impl fmt::Display for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Bucket({BUCKET})")
    }
}

fn key(prefix: Option<&ObjectPath>) -> &str {
    prefix.map_or("", ObjectPath::as_ref)
}

#[async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.files.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.files.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> Result<GetResult> {
        self.asked("GET", location.as_ref())?;
        self.files.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<ObjectPath>>,
    ) -> BoxStream<'static, Result<ObjectPath>> {
        self.files.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, Result<ObjectMeta>> {
        if let Err(error) = self.asked("LIST", key(prefix)) {
            return stream::once(async move { Err(error) }).boxed();
        }
        // A bucket lists its keys in order, which a reader of a Delta log
        // relies on; a directory does not.
        let listed = self.files.list(prefix);
        stream::once(async move {
            let mut entries: Vec<Result<ObjectMeta>> = listed.collect().await;
            entries.sort_by(|a, b| match (a, b) {
                (Ok(a), Ok(b)) => a.location.cmp(&b.location),
                _ => std::cmp::Ordering::Equal,
            });
            stream::iter(entries)
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> Result<ListResult> {
        self.asked("LIST", key(prefix))?;
        self.files.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> Result<()> {
        self.files.copy_opts(from, to, options).await
    }
}
