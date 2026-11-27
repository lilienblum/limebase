//! A compact replica starts at a verified checkpoint. Its records are staged
//! outside the live commit directory. A single create-only marker publishes
//! the entire range, including when the checkpoint is revision one.
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{WriteMultipart, path::Path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, ReadReplica, Receipt, Record, Result, Uuid};

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct ReplicaBase {
    pub checkpoint: Receipt,
    tip: Receipt,
}

impl ReplicaBase {
    fn root(db: &Database) -> Path {
        db.prefix.child("replica-seed-v1")
    }

    pub fn slot_path(db: &Database, revision: u64) -> Path {
        Self::root(db)
            .child("commits")
            .child(format!("{revision:020}"))
    }

    pub fn contains(&self, revision: u64) -> bool {
        (self.checkpoint.revision..=self.tip.revision).contains(&revision)
    }

    pub fn check_record(&self, record: &Record) -> Result<()> {
        let receipt = record.receipt;
        if (receipt.revision == self.checkpoint.revision
            && (receipt != self.checkpoint || !record.is_checkpoint()))
            || (receipt.revision == self.tip.revision && receipt != self.tip)
        {
            return Err(Error::Invalid(
                "replica base does not match its slots".into(),
            ));
        }
        Ok(())
    }

    fn signer(db: &Database) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
        mac.update(b"limebase/replica-seed/v1\0");
        let prefix = db.prefix.as_ref().as_bytes();
        mac.update(&(prefix.len() as u64).to_be_bytes());
        mac.update(prefix);
        mac
    }

    fn encode(&self, db: &Database) -> Result<Bytes> {
        let mut bytes = serde_json::to_vec(self).map_err(|err| Error::Invalid(err.to_string()))?;
        let mut mac = Self::signer(db);
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        Ok(bytes.into())
    }

    pub async fn load(db: &Database) -> Result<Option<Self>> {
        let object = match db.store.get(&Self::root(db).child("base")).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let invalid = || Error::Invalid("invalid replica base marker".into());
        if !(33..=512).contains(&object.meta.size) {
            return Err(invalid());
        }
        let bytes = object.bytes().await?;
        let (body, tag) = bytes.split_at(bytes.len().checked_sub(32).ok_or_else(invalid)?);
        let mut mac = Self::signer(db);
        mac.update(body);
        mac.verify_slice(tag).map_err(|_| invalid())?;
        let base: Self = serde_json::from_slice(body).map_err(|_| invalid())?;
        if base.checkpoint.revision == 0 || base.checkpoint.revision > base.tip.revision {
            return Err(invalid());
        }
        Ok(Some(base))
    }
}

impl ReadReplica {
    /// Seed an empty local store from the authority's latest checkpoint and
    /// its contiguous WAL tail. Later publications follow with `change_after`.
    /// An empty authority returns `None`. An initialized replica keeps its
    /// current position after verifying it against the authority.
    pub async fn seed_from(&mut self, authority: &Database) -> Result<Option<Receipt>> {
        if self.db.prefix != authority.prefix || self.db.key != authority.key {
            return Err(Error::Invalid(
                "replica authority prefix or key mismatch".into(),
            ));
        }
        if self.position().is_some() {
            return self.verified_position(authority).await;
        }
        // A cancelled task or lost PUT reply may already have installed a
        // different, still valid snapshot before newer source commits arrived.
        if let Some(base) = ReplicaBase::load(&self.db).await? {
            let recovered = Self::open(self.db.clone()).await?;
            recovered.verified_position(authority).await?;
            self.install_base(base, recovered.history);
            return Ok(self.position());
        }

        // Use the same bounded metadata walk and epoch checks as recovery.
        let (_, history) = authority.scan_history(&authority.epoch_cache).await?;
        let Some(checkpoint) = history.checkpoint_receipt() else {
            return Ok(None);
        };
        let tip = history.last().unwrap().receipt;
        authority.epoch_cache.lock().unwrap().remember(history);
        let base = ReplicaBase { checkpoint, tip };
        let mut candidate = History::default();
        let mut slots = Vec::new();
        for revision in checkpoint.revision..=tip.revision {
            let slot = authority.record_bytes(revision).await?.ok_or_else(|| {
                Error::Invalid(format!("missing source slot at revision {revision}"))
            })?;
            let record = Record::decode(&slot, revision)?;
            base.check_record(&record)?;
            self.copy_seed_payload(authority, &record).await?;
            candidate.push(record)?;
            slots.push((revision, slot));
        }
        // Hash the entire local checkpoint, including bytes left by an
        // interrupted attempt, even if this reader uses paged SQL snapshots.
        let mut verifier = self.db.clone();
        verifier.paged = false;
        verifier.verify_replica_snapshot(&mut candidate).await?;
        // A previous crash may have left damaged staging metadata. Each
        // revision has one canonical byte string in this authority's log.
        for (revision, slot) in slots {
            self.db
                .store
                .put(&ReplicaBase::slot_path(&self.db, revision), slot.into())
                .await?;
        }
        self.put_immutable(
            &ReplicaBase::root(&self.db).child("base"),
            base.encode(&self.db)?,
        )
        .await?;
        self.install_base(base, candidate);
        Ok(Some(tip))
    }

    fn install_base(&mut self, base: ReplicaBase, history: History) {
        self.db.replica_base.get_or_init(|| base);
        self.history = history;
        self.expose_position();
    }

    async fn copy_seed_payload(&self, source: &Database, record: &Record) -> Result<()> {
        let path = record.path(&self.db.prefix);
        let replace_damaged = match self.db.store.get(&path).await {
            Ok(existing) => {
                let mut stream = existing.into_stream();
                let mut hash = Sha256::new();
                while let Some(chunk) = stream.try_next().await? {
                    hash.update(chunk);
                }
                if hash.finalize()[..] == record.sha256 {
                    return Ok(());
                }
                true
            }
            Err(object_store::Error::NotFound { .. }) => false,
            Err(err) => return Err(err.into()),
        };
        let mut stream = source.store.get(&path).await?.into_stream();
        let staging = ReplicaBase::root(&self.db)
            .child("uploads")
            .child(Uuid::new_v4().to_string());
        const PART: usize = 8 * 1024 * 1024;
        let mut writer =
            WriteMultipart::new_with_chunk_size(self.db.store.put_multipart(&staging).await?, PART);
        let transfer: Result<()> = async {
            let mut hash = Sha256::new();
            while let Some(mut chunk) = stream.try_next().await? {
                hash.update(&chunk);
                while !chunk.is_empty() {
                    writer.wait_for_capacity(1).await?;
                    writer.put(chunk.split_to(PART.min(chunk.len())));
                }
            }
            if hash.finalize()[..] != record.sha256 {
                return Err(Error::Invalid(format!(
                    "seed payload checksum at revision {}",
                    record.receipt.revision
                )));
            }
            Ok(())
        }
        .await;
        if let Err(err) = transfer {
            let _ = writer.abort().await;
            return Err(err);
        }
        writer.finish().await?;
        // Replace a damaged staged file only once the complete replacement
        // matches its canonical digest. A failed download leaves it untouched.
        let copied = if replace_damaged {
            self.db.store.copy(&staging, &path).await
        } else {
            self.db.store.copy_if_not_exists(&staging, &path).await
        };
        self.db.store.delete(&staging).await?;
        match copied {
            Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStore, local::LocalFileSystem, memory::InMemory};
    use std::sync::Arc;

    fn authority() -> Database {
        Database::new(Arc::new(InMemory::new()), Path::from("notes"), [41; 32])
    }

    async fn count(db: &Database) -> Result<i64> {
        let tx = db.begin().await?;
        let mut rows = tx.query("SELECT n FROM counter", ()).await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    }

    #[tokio::test]
    async fn seed_reaches_a_finite_tip_while_the_writer_keeps_publishing() -> Result<()> {
        use futures_util::FutureExt;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::time::Duration;

        let source = authority();
        let first = source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let mut record = source.record(first.revision).await?.unwrap();
        let image = record.read_verified(&source).await?;
        let delayed = Database::new(
            Arc::new(ThrottledStore::new(
                source.store.clone(),
                ThrottleConfig {
                    wait_get_per_call: Duration::from_millis(1),
                    ..Default::default()
                },
            )),
            source.prefix.clone(),
            source.key,
        );
        let mut mirror = ReadReplica::open_for(&delayed, Arc::new(InMemory::new())).await?;
        let seeded = {
            let mut future = std::pin::pin!(mirror.seed_from(&delayed));
            loop {
                if let Some(result) = future.as_mut().now_or_never() {
                    break result?.unwrap();
                }
                // A poll can complete at most one delayed GET. Publish another
                // real slot before the next poll, so an open-ended scan could
                // never observe a vacant successor.
                record.receipt = Receipt {
                    revision: record.receipt.revision + 1,
                    id: Uuid::new_v4(),
                };
                assert!(
                    record.receipt.revision < 512,
                    "seed kept chasing the writer"
                );
                source
                    .store
                    .put(&record.path(&source.prefix), image.clone().into())
                    .await?;
                source
                    .store
                    .put(
                        &source.record_path(record.receipt.revision),
                        record.encode()?.into(),
                    )
                    .await?;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        assert!(seeded.revision < record.receipt.revision);
        assert_eq!(count(mirror.database()).await?, 1);
        let next = source.change_after(Some(seeded)).await?.unwrap();
        assert_eq!(
            mirror.apply_change(next).await?.revision,
            seeded.revision + 1
        );
        Ok(())
    }

    #[tokio::test]
    async fn cold_seed_skips_obsolete_payloads_and_recovers_its_wal_tail() -> Result<()> {
        let source = authority();
        let first = source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let checkpoint = source.execute("UPDATE counter SET n=2", ()).await?;
        let source = source.with_incremental_writes();
        let tip = source.execute("UPDATE counter SET n=3", ()).await?;
        assert!(!source.record(tip.revision).await?.unwrap().is_checkpoint());
        // The canonical history stays contiguous, but no copy of the obsolete
        // image exists to download. Only the checkpoint and WAL can restore.
        let obsolete = source
            .record(first.revision)
            .await?
            .unwrap()
            .path(&source.prefix);
        source.store.delete(&obsolete).await?;

        let dir = tempfile::tempdir()?;
        let local = || -> Result<Arc<dyn ObjectStore>> {
            Ok(Arc::new(LocalFileSystem::new_with_prefix(dir.path())?))
        };
        let handle = ReadReplica::local_handle(&source, local()?);
        let mut mirror = ReadReplica::resume_for(&source, handle.clone()).await?;
        // Simulate a worker which missed completion of the marker PUT.
        let mut interrupted = ReadReplica::open_for(&source, local()?).await?;
        assert!(matches!(handle.begin().await, Err(Error::ReplicaWarming)));
        assert_eq!(mirror.seed_from(&source).await?, Some(tip));
        assert_eq!(count(&handle).await?, 3);
        assert!(matches!(
            handle.change_after(None).await,
            Err(Error::Conflict(0))
        ));
        assert_eq!(
            handle
                .change_after(Some(checkpoint))
                .await?
                .unwrap()
                .into_chunks(),
            source
                .change_after(Some(checkpoint))
                .await?
                .unwrap()
                .into_chunks()
        );
        assert!(local()?.head(&obsolete).await.is_err());

        let next = source.execute("UPDATE counter SET n=4", ()).await?;
        assert_eq!(interrupted.seed_from(&source).await?, Some(tip));
        let pinned = handle.begin().await?;
        let change = source.change_after(Some(tip)).await?.unwrap();
        assert_eq!(mirror.apply_change(change).await?, next);
        let mut rows = pinned.query("SELECT n FROM counter", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
        assert_eq!(count(&handle).await?, 4);

        let restarted = ReadReplica::local_handle(&source, local()?);
        assert!(matches!(
            restarted.try_begin().await,
            Err(Error::ReplicaWarming)
        ));
        let wrong = authority();
        assert!(
            ReadReplica::resume_for(&wrong, restarted.clone())
                .await
                .is_err()
        );
        assert!(matches!(
            restarted.begin().await,
            Err(Error::ReplicaWarming)
        ));
        assert_eq!(
            ReadReplica::resume_for(&source, restarted.clone())
                .await?
                .position(),
            Some(next)
        );
        assert_eq!(count(&restarted).await?, 4);

        // A missing slot below the marker tip must never silently truncate
        // this mirror at the older checkpoint.
        local()?
            .delete(&ReplicaBase::slot_path(&handle, tip.revision))
            .await?;
        let damaged = ReadReplica::local_handle(&source, local()?);
        assert!(
            ReadReplica::resume_for(&source, damaged.clone())
                .await
                .is_err()
        );
        assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
        Ok(())
    }

    #[tokio::test]
    async fn empty_authority_and_invalid_tail_do_not_publish_partial_snapshots() -> Result<()> {
        let source = authority().with_incremental_writes();
        let local = Arc::new(InMemory::new());
        let mut mirror = ReadReplica::open_for(&source, local.clone()).await?;
        assert_eq!(mirror.seed_from(&source).await?, None);
        let reader = mirror.database().clone();
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let tip = source.execute("UPDATE counter SET n=2", ()).await?;
        let slot = source.record_path(tip.revision);
        let valid = source.store.get(&slot).await?.bytes().await?;
        let mut broken: serde_json::Value = serde_json::from_slice(&valid).unwrap();
        assert_eq!(broken["payload"]["kind"], "wal");
        broken["payload"]["offset"] = 8.into();
        source
            .store
            .put(&slot, serde_json::to_vec(&broken).unwrap().into())
            .await?;
        assert!(matches!(
            mirror.seed_from(&source).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(mirror.position(), None);
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        assert_eq!(
            ReadReplica::open_for(&source, local.clone())
                .await?
                .position(),
            None
        );
        assert!(
            local
                .head(&ReplicaBase::root(&reader).child("base"))
                .await
                .is_err()
        );
        source.store.put(&slot, valid.into()).await?;
        // An interrupted attempt has staged both payloads without publishing
        // the marker. Damage to one of them can be repaired from the source.
        let checkpoint = source.record(1).await?.unwrap();
        let path = checkpoint.path(&reader.prefix);
        let image = checkpoint.read_verified(&source).await?;
        let damaged_payload = Bytes::from_static(b"damaged local file");
        local.put(&path, damaged_payload.clone().into()).await?;
        let staged_slot = ReplicaBase::slot_path(&reader, tip.revision);
        local
            .put(&staged_slot, Bytes::from_static(b"truncated slot").into())
            .await?;
        source
            .store
            .put(&path, Bytes::from_static(b"damaged upstream file").into())
            .await?;
        assert!(matches!(
            mirror.seed_from(&source).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(local.get(&path).await?.bytes().await?, damaged_payload);
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        source.store.put(&path, image.clone().into()).await?;
        assert_eq!(mirror.seed_from(&source).await?, Some(tip));
        assert_eq!(
            local.get(&staged_slot).await?.bytes().await?,
            source.record_bytes(tip.revision).await?.unwrap()
        );
        assert_eq!(local.get(&path).await?.bytes().await?, image);
        assert_eq!(count(&reader).await?, 2);
        // A corrupt marker in an otherwise complete directory is a failed
        // restore, rather than permission to serve an empty database.
        let marker = ReplicaBase::root(&reader).child("base");
        let mut bytes = local.get(&marker).await?.bytes().await?.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        local.put(&marker, bytes.into()).await?;
        let damaged = ReadReplica::local_handle(&source, local);
        assert!(
            ReadReplica::resume_for(&source, damaged.clone())
                .await
                .is_err()
        );
        assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
        Ok(())
    }
}
