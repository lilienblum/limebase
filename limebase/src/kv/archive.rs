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
const CHECKPOINT_PART_BYTES: usize = 16 * 1024 * 1024;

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
    files: Vec<(String, Vec<Uuid>)>,
    segments: Vec<Segment>,
}

// The authenticated RocksDB key marker has a fresh random nonce on creation.
// Physical checkpoints preserve the current publisher's marker.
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
    fn fingerprint(&self, db: &Database) -> Result<Bytes> {
        Ok(signature(db, b"kv-manifest", &serde_json::to_vec(self)?))
    }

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
    let path = manifest_path(db, generation);
    let object = db.store.get(&path).await?;
    let bytes = object.bytes().await?;
    ensure!(bytes.len() >= 32, "truncated KV manifest");
    let (tag, json) = bytes.split_at(32);
    signature_mac(db, b"kv-manifest", json)
        .verify_slice(tag)
        .context("KV manifest authentication failed")?;
    let manifest: Manifest = serde_json::from_slice(json)?;
    manifest.validate(generation)?;
    // A killed filesystem publisher can leave a visible link before syncing
    // its parent. Finish its barrier before adopting this head as confirmed.
    db.confirm_local_object(&path).await?;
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

async fn put_checkpoint_file(db: &Database, data: Vec<u8>, part_bytes: usize) -> Result<Vec<Uuid>> {
    if data.len() <= part_bytes {
        return Ok(vec![put_blob(db, data).await?]);
    }
    // A logical memory checkpoint may exceed the bucket's single-PUT limit.
    // Give each part its own immutable object and authenticated encryption.
    let mut parts = Vec::with_capacity(data.len().div_ceil(part_bytes));
    for chunk in data.chunks(part_bytes) {
        parts.push(put_blob(db, chunk.to_vec()).await?);
    }
    Ok(parts)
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
    for (name, parts) in &manifest.files {
        let (first, rest) = parts
            .split_first()
            .context("KV checkpoint file has no parts")?;
        let mut data = read_blob(db, *first).await?;
        for part in rest {
            data.extend_from_slice(&read_blob(db, *part).await?);
        }
        files.push((name.clone(), data));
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
    if mode == KvMode::Disk {
        // The replacement must own a different archive lineage before it can
        // confirm a write. Bind its new key marker to exactly the manifest it
        // recovered, so restart is safe even before its first checkpoint PUT.
        let proof = manifest.fingerprint(db)?;
        let store = store.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let marker = store.codec.encode(super::MARKER, 0, &proof)?;
            store.db.put_opt(super::MARKER, marker, &store.options)?;
            Ok(())
        })
        .await??;
    }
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
    let path = match mode {
        KvMode::Disk => std::path::absolute(path)?,
        KvMode::Memory => path,
    };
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
        // A prior initializer may have stopped just after renaming its
        // staging directory into place. Make that installation durable too.
        crate::local_publication::open_directory(
            path.parent().context("KV directory needs a parent")?,
        )?
        .sync_all()?;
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
        cursor = if mode == KvMode::Disk && head.is_some() {
            Cursor::IntactDisk(store.sequence())
        } else {
            Cursor::Verified(head)
        };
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
                Cursor::IntactDisk(startup) => {
                    let head = latest(&self.db).await?;
                    if let Some(manifest) = &head {
                        ensure!(
                            manifest.end() <= *startup,
                            "KV archive is ahead of the disk at startup; restore to a fresh directory"
                        );
                        if manifest.disk_lineage == disk_lineage(store)? {
                            if manifest.end() == *startup {
                                // This intact disk restarted at its own confirmed head.
                                // The next tick can stream any writes accepted since open.
                                store.confirmed_sequence.store(*startup, Ordering::Release);
                                self.cursor = Cursor::Verified(head);
                                return Ok(());
                            }
                        } else {
                            let mut marker = store
                                .db
                                .get(super::MARKER)?
                                .context("missing KV key marker")?;
                            let (_, parent) = store.codec.decode(super::MARKER, &mut marker)?;
                            ensure!(
                                parent == manifest.fingerprint(&self.db)?.as_ref(),
                                "KV archive belongs to another disk; refusing to replace its history"
                            );
                        }
                    }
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
            files.push((
                name,
                put_checkpoint_file(&self.db, bytes, CHECKPOINT_PART_BYTES).await?,
            ));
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
