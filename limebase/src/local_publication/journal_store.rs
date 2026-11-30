//! Present a local authority's append-only segments as immutable numbered
//! objects to existing snapshot, replication, and inline range readers.

use super::{LocalFileSystem, LocalObject, ObjectPath, journal};
use crate::PublicationProgress;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use sha2::{Digest, Sha256};
use std::{fmt, sync::Arc, time::UNIX_EPOCH};

#[derive(Clone)]
pub(crate) struct JournalStore {
    disk: Arc<LocalFileSystem>,
    prefix: ObjectPath,
    progress: Arc<PublicationProgress>,
}

impl JournalStore {
    pub(crate) fn new(
        disk: Arc<LocalFileSystem>,
        prefix: ObjectPath,
        progress: Arc<PublicationProgress>,
    ) -> Self {
        Self {
            disk,
            prefix,
            progress,
        }
    }

    fn object(&self, key: &ObjectPath) -> Result<LocalObject> {
        LocalObject::new(&self.disk, &self.prefix, key, self.progress.clone())
    }

    fn reserved(&self, key: &ObjectPath) -> bool {
        journal::slot_revision(&self.prefix, key).is_some()
            || journal::segment_revision(&self.prefix, key).is_some()
    }

    fn meta(location: ObjectPath, size: u64, digest: [u8; 32]) -> ObjectMeta {
        ObjectMeta {
            location,
            size,
            last_modified: UNIX_EPOCH.into(),
            e_tag: Some(hex::encode(digest)),
            version: None,
        }
    }

    async fn archived_frame(
        &self,
        start: u64,
        end: u64,
        len: u64,
        digest: [u8; 32],
    ) -> crate::Result<Bytes> {
        let archive = self.progress.journal_archive.get().ok_or_else(|| {
            crate::Error::Invalid("archived journal frame requires its backup".into())
        })?;
        let mut slots = Vec::with_capacity((end - start + 1) as usize);
        let mut next = start;
        while next <= end {
            let group = archive
                .canonical_group(archive.store.as_ref(), next)
                .await?
                .ok_or_else(|| {
                    crate::Error::Invalid(format!("missing archived revision {next}"))
                })?;
            let through = group.end().min(end);
            for revision in next..=through {
                slots.push(group.member(revision)?.clone());
            }
            next = through + 1;
        }
        let bytes = if slots.len() == 1 {
            slots.pop().unwrap()
        } else {
            crate::commit_group::encode(archive, start, &slots)?
        };
        if bytes.len() as u64 != len || Sha256::digest(&bytes)[..] != digest {
            return Err(crate::Error::Invalid(format!(
                "archived journal disagrees at revision {start}"
            )));
        }
        Ok(bytes)
    }

    async fn expand(&self, physical: ObjectMeta) -> Result<Vec<ObjectMeta>> {
        let Some(start) = journal::segment_revision(&self.prefix, &physical.location) else {
            return Ok(vec![physical]);
        };
        let slots = self.prefix.child("commits");
        let object = self.object(&slots.child(format!("{start:020}")))?;
        object
            .blocking(move |object| {
                object.with_segment(false, |index, file| {
                    if !index.frames.is_empty() {
                        index.confirm(object, &file)?;
                    }
                    Ok(index
                        .frames
                        .iter()
                        .map(|frame| {
                            Self::meta(
                                slots.child(format!("{:020}", frame.revision)),
                                frame.len,
                                frame.digest,
                            )
                        })
                        .collect())
                })
            })
            .await
    }
}

impl fmt::Debug for JournalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl fmt::Display for JournalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JournalStore({}, {})", self.disk, self.prefix)
    }
}

fn immutable() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "local publication history is immutable".into(),
    }
}

#[async_trait]
impl ObjectStore for JournalStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !self.reserved(location) {
            return self.disk.put_opts(location, payload, opts).await;
        }
        if opts.mode != PutMode::Create || journal::slot_revision(&self.prefix, location).is_none()
        {
            return Err(immutable());
        }
        self.object(location)?
            .create_holding(Bytes::from(payload), ())
            .await?;
        Ok(PutResult {
            e_tag: None,
            version: None,
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        if self.reserved(location) {
            return Err(immutable());
        }
        self.disk.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> Result<GetResult> {
        let revision = journal::slot_revision(&self.prefix, location);
        if revision.is_none() {
            return self.disk.get_opts(location, options).await;
        }
        let (size, digest, bytes) = self
            .object(location)?
            .blocking(move |object| object.journal_read(options.head))
            .await?;
        let meta = Self::meta(location.clone(), size, digest);
        options.check_preconditions(&meta)?;
        let range = options
            .range
            .as_ref()
            .map(|range| range.as_range(size))
            .transpose()
            .map_err(|e| object_store::Error::Generic {
                store: "local journal",
                source: Box::new(e),
            })?
            .unwrap_or(0..size);
        let bytes = match bytes {
            journal::FrameData::Local(bytes) => bytes,
            journal::FrameData::Archived { start, end } => self
                .archived_frame(start, end, size, digest)
                .await
                .map_err(|e| object_store::Error::Generic {
                    store: "retired journal",
                    source: Box::new(e),
                })?,
        };
        let bytes = if options.head {
            bytes
        } else {
            bytes.slice(range.start as usize..range.end as usize)
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            range,
            meta,
            attributes: Default::default(),
        })
    }

    async fn delete(&self, location: &ObjectPath) -> Result<()> {
        if self.reserved(location) {
            return Err(immutable());
        }
        self.disk.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, Result<ObjectMeta>> {
        let store = self.clone();
        self.disk
            .list(prefix)
            .and_then(move |entry| {
                let store = store.clone();
                async move {
                    store
                        .expand(entry)
                        .await
                        .map(|entries| stream::iter(entries.into_iter().map(Ok)))
                }
            })
            .try_flatten()
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> Result<ListResult> {
        let mut result = self.disk.list_with_delimiter(prefix).await?;
        let mut entries = Vec::new();
        for physical in result.objects {
            entries.extend(self.expand(physical).await?);
        }
        result.objects = entries;
        Ok(result)
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> Result<()> {
        if self.reserved(from) || self.reserved(to) {
            return Err(immutable());
        }
        self.disk.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjectPath, to: &ObjectPath) -> Result<()> {
        if self.reserved(from) || self.reserved(to) {
            return Err(immutable());
        }
        self.disk.copy_if_not_exists(from, to).await
    }
}
