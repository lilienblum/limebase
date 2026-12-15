//! Observe the storage boundary without changing the replica or its verification code.
use futures_util::stream::{self, BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, local::LocalFileSystem, path::Path as Key,
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

#[derive(Debug, Default)]
pub struct Counts {
    pub gets: AtomicU64,
    pub bytes: AtomicU64,
    pub hits: AtomicU64,
    pub puts: AtomicU64,
}

#[derive(Debug)]
pub struct Probe {
    pub store: Arc<dyn ObjectStore>,
    pub delay: Duration,
    pub bypass: bool,
    pub native_cache: Option<LocalFileSystem>,
    pub counts: Arc<Counts>,
}

fn sparse(key: &Key) -> bool {
    key.as_ref().starts_with("shop/replica-ranges-v1/")
}

impl fmt::Display for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.store.fmt(f)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Probe {
    async fn get_opts(&self, key: &Key, options: GetOptions) -> object_store::Result<GetResult> {
        if self.bypass && sparse(key) {
            return Err(object_store::Error::NotFound {
                path: key.to_string(),
                source: "bypassed sparse cache".into(),
            });
        }
        // Only the native checkpoint reader's get_range calls use this tier.
        // Each immutable part name includes the checkpoint sequence and digest.
        let cache = match (&self.native_cache, &options.range) {
            (Some(dir), Some(GetRange::Bounded(r)))
                if !options.head && key.as_ref().contains("/native-v1/data/") =>
            {
                let file = key.clone().join(format!("{}-{}", r.start, r.end));
                match dir.get(&file).await {
                    Ok(hit) => {
                        self.counts.hits.fetch_add(1, Relaxed);
                        return Ok(hit);
                    }
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(e),
                }
                Some((dir, file))
            }
            _ => None,
        };
        let get = !options.head;
        if get && !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let result = self.store.get_opts(key, options).await?;
        if get {
            self.counts.gets.fetch_add(1, Relaxed);
            self.counts
                .bytes
                .fetch_add(result.range.end - result.range.start, Relaxed);
            if sparse(key) {
                self.counts.hits.fetch_add(1, Relaxed);
            }
        }
        if let Some((dir, file)) = cache {
            // Preserve the wire bytes including the tag. The native reader
            // authenticates them after every fetch, including local hits.
            let range = result.range.clone();
            let meta = result.meta.clone();
            let bytes = result.bytes().await?;
            dir.put(&file, bytes.clone().into()).await?;
            self.counts.puts.fetch_add(1, Relaxed);
            return Ok(GetResult {
                meta,
                range,
                payload: GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(bytes) }))),
                attributes: Default::default(),
                extensions: Default::default(),
            });
        }
        Ok(result)
    }

    async fn put_opts(
        &self,
        key: &Key,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if sparse(key) {
            self.counts.puts.fetch_add(1, Relaxed);
            // Drop only disposable ranges. Seed records and receipts always reach disk.
            if self.bypass {
                return Ok(PutResult {
                    e_tag: None,
                    version: None,
                    extensions: Default::default(),
                });
            }
        }
        self.store.put_opts(key, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        key: &Key,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(key, options).await
    }

    fn delete_stream(
        &self,
        keys: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        self.store.delete_stream(keys)
    }

    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Key>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }
}
