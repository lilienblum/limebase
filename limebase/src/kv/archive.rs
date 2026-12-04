//! Publish encrypted, immutable RocksDB checkpoint files and contiguous WAL batches.
//! A numbered manifest is the sole publication point. Interrupted attempts may
//! leave unreachable objects, which are never considered during recovery.
use super::{KvMode, KvStore};
use crate::{
    Database,
    archive_reader::{largest_after, signature, signature_mac},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use hmac::Mac;
use object_store::{ObjectStoreExt, path::Path};
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use uuid::Uuid;

const MAX_SEGMENTS: usize = 64;

#[derive(Clone, Serialize, Deserialize)]
struct Segment {
    after: u64,
    end: u64,
    blob: Uuid,
}

#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    generation: u64,
    disk_lineage: Option<[u8; 32]>,
    checkpoint: u64,
    files: Vec<(String, Uuid)>,
    segments: Vec<Segment>,
}

// The authenticated RocksDB key marker has a fresh random nonce on creation.
// Physical checkpoints preserve it across recovery, including while offline.
fn disk_lineage(store: &KvStore) -> Result<Option<[u8; 32]>> {
    if store.mode == KvMode::Memory {
        return Ok(None);
    }
    let marker = store
        .db
        .get(super::MARKER)?
        .context("missing KV key marker")?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &marker);
    Ok(Some(digest.as_ref().try_into()?))
}

impl Manifest {
    fn end(&self) -> u64 {
        self.segments.last().map_or(self.checkpoint, |s| s.end)
    }

    fn validate(&self, generation: u64) -> Result<()> {
        ensure!(
            self.generation == generation && generation > 0,
            "invalid KV manifest generation"
        );
        ensure!(self.segments.len() <= MAX_SEGMENTS, "too many WAL segments");
        let mut end = self.checkpoint;
        for seg in &self.segments {
            ensure!(seg.after == end && seg.end > end, "KV archive WAL gap");
            end = seg.end;
        }
        Ok(())
    }
}

fn manifests(db: &Database) -> Path {
    db.prefix.clone().join("manifests")
}

fn manifest_path(db: &Database, generation: u64) -> Path {
    manifests(db).join(format!("{generation:020}"))
}

async fn latest(db: &Database) -> Result<Option<Manifest>> {
    let generation = largest_after(db, &manifests(db), 0).await?;
    if generation == 0 {
        return Ok(None);
    }
    let object = db.store.get(&manifest_path(db, generation)).await?;
    let bytes = object.bytes().await?;
    ensure!(bytes.len() >= 32, "truncated KV manifest");
    let (tag, json) = bytes.split_at(32);
    signature_mac(db, b"kv-manifest", json)
        .verify_slice(tag)
        .context("KV manifest authentication failed")?;
    let manifest: Manifest = serde_json::from_slice(json)?;
    manifest.validate(generation)?;
    Ok(Some(manifest))
}

fn blob_path(db: &Database, id: Uuid) -> Path {
    db.prefix.clone().join("blobs").join(id.to_string())
}

fn blob_key(db: &Database) -> Result<LessSafeKey> {
    let key = signature(db, b"kv-blob-encryption", &[]);
    Ok(LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, &key)
            .map_err(|_| anyhow::anyhow!("invalid KV archive key"))?,
    ))
}

async fn put_blob(db: &Database, mut data: Vec<u8>) -> Result<Uuid> {
    let id = Uuid::new_v4();
    let cipher = blob_key(db)?;
    let data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        let mut nonce = [0u8; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow::anyhow!("KV archive random generator failed"))?;
        cipher
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(id.as_bytes()),
                &mut data,
            )
            .map_err(|_| anyhow::anyhow!("KV archive encryption failed"))?;
        data.extend(nonce);
        Ok(data)
    })
    .await??;
    db.create_immutable(&blob_path(db, id), data.into()).await?;
    Ok(id)
}

async fn read_blob(db: &Database, id: Uuid) -> Result<Vec<u8>> {
    let bytes = db.store.get(&blob_path(db, id)).await?.bytes().await?;
    let cipher = blob_key(db)?;
    tokio::task::spawn_blocking(move || {
        let mut data = bytes.to_vec();
        ensure!(
            data.len() >= 12 + AES_256_GCM.tag_len(),
            "truncated KV archive blob"
        );
        let offset = data.len() - 12;
        let nonce = data[offset..].try_into()?;
        data.truncate(offset);
        let len = cipher
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(id.as_bytes()),
                &mut data,
            )
            .map_err(|_| anyhow::anyhow!("KV archive blob {id} authentication failed"))?
            .len();
        data.truncate(len);
        Ok(data)
    })
    .await?
}

async fn restore(
    db: &Database,
    manifest: &Manifest,
    mode: KvMode,
    path: PathBuf,
    key: [u8; 32],
    identity: String,
) -> Result<Arc<KvStore>> {
    let mut files = Vec::new();
    for (name, id) in &manifest.files {
        files.push((name.clone(), read_blob(db, *id).await?));
    }
    let sequence = manifest.checkpoint;
    let store = Arc::new(
        tokio::task::spawn_blocking(move || {
            KvStore::from_checkpoint(mode, &path, key, &identity, sequence, files)
        })
        .await??,
    );
    ensure!(
        disk_lineage(&store)? == manifest.disk_lineage,
        "KV checkpoint does not match its archive lineage"
    );
    for seg in &manifest.segments {
        let data = read_blob(db, seg.blob).await?;
        let (after, end) = (seg.after, seg.end);
        let store = store.clone();
        tokio::task::spawn_blocking(move || store.apply_wal(after, end, &data)).await??;
    }
    ensure!(
        store.sequence() == manifest.end(),
        "KV restore sequence mismatch"
    );
    Ok(store)
}

async fn open_local(
    mode: KvMode,
    path: PathBuf,
    key: [u8; 32],
    identity: String,
) -> Result<Arc<KvStore>> {
    Ok(Arc::new(
        tokio::task::spawn_blocking(move || KvStore::open(mode, &path, key, &identity)).await??,
    ))
}

/// Open an intact disk without requiring the bucket. Bootstrap new stores
/// from the latest authenticated manifest before making the store available.
pub async fn open(
    mode: KvMode,
    path: PathBuf,
    key: [u8; 32],
    identity: String,
    archive: Option<Database>,
) -> Result<Arc<KvStore>> {
    if mode == KvMode::Disk
        && let Some(db) = &archive
    {
        db.check_kv_directory(&path)?;
    }
    let cursor;
    let store = if mode == KvMode::Disk && path.try_exists()? {
        ensure!(
            path.join("CURRENT").is_file(),
            "existing KV directory has no RocksDB CURRENT file"
        );
        let store = open_local(mode, path, key, identity).await?;
        cursor = Cursor::IntactDisk(store.sequence());
        store
    } else {
        let head = match &archive {
            Some(db) => latest(db).await?,
            None => None,
        };
        let staging = if mode == KvMode::Disk {
            let parent = path.parent().context("KV directory needs a parent")?;
            // Persist newly created ancestors before acknowledging writes in a
            // fresh named store, using the same barrier as the SQL authority.
            crate::open_local_store(parent)?;
            Some(
                tempfile::Builder::new()
                    .prefix(".kv-restore-")
                    .tempdir_in(parent)?,
            )
        } else {
            None
        };
        let working = staging
            .as_ref()
            .map_or_else(|| path.clone(), |dir| dir.path().join("db"));
        let store = match (&archive, &head) {
            (Some(db), Some(manifest)) => {
                restore(db, manifest, mode, working.clone(), key, identity.clone()).await?
            }
            _ => open_local(mode, working.clone(), key, identity.clone()).await?,
        };
        cursor = Cursor::Verified(head);
        if let Some(staging) = staging {
            let destination = path.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                drop(store);
                // Close and durably install the entire recovered directory as one unit.
                for entry in fs::read_dir(&working)? {
                    let entry = entry?;
                    if entry.file_type()?.is_file() {
                        fs::File::open(entry.path())?.sync_all()?;
                    }
                }
                crate::local_publication::open_directory(&working)?.sync_all()?;
                fs::rename(&working, &destination)?;
                crate::local_publication::open_directory(destination.parent().unwrap())?
                    .sync_all()?;
                drop(staging);
                Ok(())
            })
            .await??;
            open_local(mode, path, key, identity).await?
        } else {
            store
        }
    };
    if let Some(db) = archive {
        let weak = Arc::downgrade(&store);
        tokio::spawn(async move {
            let mut publisher = Publisher {
                db,
                cursor,
                pending: None,
            };
            let mut delay = Duration::from_millis(250);
            loop {
                let Some(store) = weak.upgrade() else { break };
                match publisher.publish(&store).await {
                    Ok(()) => delay = Duration::from_millis(250),
                    Err(err) => {
                        publisher.db.warn(
                            module_path!(),
                            format_args!("KV backup at {}: {err:#}", publisher.db.prefix),
                        );
                        delay = (delay * 2).min(Duration::from_secs(30));
                    }
                }
                drop(store);
                tokio::time::sleep(delay).await;
            }
        });
    }
    Ok(store)
}

enum Cursor {
    IntactDisk(u64),
    Verified(Option<Manifest>),
}

struct Publisher {
    db: Database,
    cursor: Cursor,
    // Keep the exact manifest across ambiguous PUT responses.
    pending: Option<Manifest>,
}

impl Publisher {
    async fn publish(&mut self, store: &Arc<KvStore>) -> Result<()> {
        if self.pending.is_none() {
            let manifest = match &self.cursor {
                // Equal sequence numbers on two disks do not establish shared
                // history. The fenced primary restarts its chain at a complete
                // checkpoint, and refuses to supersede a newer archive.
                Cursor::IntactDisk(startup) => {
                    let head = latest(&self.db).await?;
                    if let Some(head) = &head {
                        ensure!(
                            head.disk_lineage == disk_lineage(store)?,
                            "KV archive belongs to another disk; refusing to replace its history"
                        );
                    }
                    ensure!(
                        head.as_ref().is_none_or(|h| h.end() <= *startup),
                        "KV archive is ahead of the disk at startup; restore to a fresh directory"
                    );
                    self.checkpoint(store, next_generation(head.as_ref())?)
                        .await?
                }
                Cursor::Verified(head) => {
                    let confirmed = head.as_ref().map_or(0, Manifest::end);
                    store.confirmed_sequence.store(confirmed, Ordering::Release);
                    if store.sequence() == confirmed {
                        return Ok(());
                    }
                    self.prepare(store, head.as_ref()).await?
                }
            };
            self.pending = Some(manifest);
        }
        let manifest = self.pending.as_ref().unwrap();
        let json = serde_json::to_vec(manifest)?;
        let mut signed = signature(&self.db, b"kv-manifest", &json).to_vec();
        signed.extend(json);
        let path = manifest_path(&self.db, manifest.generation);
        let signed = Bytes::from(signed);
        if let Err(error) = self.db.create_immutable(&path, signed.clone()).await {
            let Ok(obj) = self.db.store.get(&path).await else {
                return Err(error.into());
            };
            ensure!(
                obj.bytes().await? == signed,
                "conflicting KV publisher at {path}"
            );
            self.db.confirm_local_object(&path).await?;
        }
        store
            .confirmed_sequence
            .store(manifest.end(), Ordering::Release);
        self.cursor = Cursor::Verified(self.pending.take());
        Ok(())
    }

    async fn prepare(&self, store: &Arc<KvStore>, head: Option<&Manifest>) -> Result<Manifest> {
        let generation = next_generation(head)?;
        if let Some(head) = head.filter(|m| m.segments.len() < MAX_SEGMENTS) {
            let after = head.end();
            let source = store.clone();
            let wal = tokio::task::spawn_blocking(move || source.wal_since(after)).await??;
            if let Some((end, data)) = wal {
                ensure!(end > after && !data.is_empty(), "KV WAL made no progress");
                let mut next = head.clone();
                next.generation = generation;
                next.segments.push(Segment {
                    after,
                    end,
                    blob: put_blob(&self.db, data).await?,
                });
                return Ok(next);
            }
            // The first needed WAL aged out. Only a whole fresh checkpoint
            // can advance the archive across this gap.
        }
        self.checkpoint(store, generation).await
    }

    async fn checkpoint(&self, store: &Arc<KvStore>, generation: u64) -> Result<Manifest> {
        let source = store.clone();
        let (checkpoint, snapshot) =
            tokio::task::spawn_blocking(move || source.checkpoint()).await??;
        let mut files = Vec::new();
        for (name, bytes) in snapshot {
            files.push((name, put_blob(&self.db, bytes).await?));
        }
        Ok(Manifest {
            generation,
            disk_lineage: disk_lineage(store)?,
            checkpoint,
            files,
            segments: vec![],
        })
    }
}

fn next_generation(head: Option<&Manifest>) -> Result<u64> {
    head.map_or(0, |m| m.generation)
        .checked_add(1)
        .context("KV generation overflow")
}

#[cfg(test)]
mod tests;
