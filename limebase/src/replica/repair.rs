//! Cold repair of numbered slots on a cluster member's dedicated replica disk.
use std::sync::atomic::Ordering;

use futures_util::TryStreamExt;
use object_store::ObjectStore;
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, ReadReplica, Record, ReplicaBase, Result};

impl ReadReplica {
    pub(crate) async fn resume_cluster(authority: &Database, local: Database) -> Result<Self> {
        // A cancelled subscription can leave a detached disk append. Settle
        // its cursor before the next role verifies the retained journal.
        local.drain_replica_appends().await;
        local.claim_direct_storage().await?;
        let opened = Self::open(local.clone()).await;
        // A gap ends the ordinary sequential scan. Detect a later local slot
        // before releasing readers, so a damaged tail cannot masquerade as EOF.
        let opened = match opened {
            Ok(replica)
                if local
                    .replica_ready
                    .as_ref()
                    .is_some_and(|r| !r.installed.load(Ordering::Acquire))
                    && has_later_slot(&local, replica.history.revision()).await? =>
            {
                Err(Error::Invalid("gap in local replica history".into()))
            }
            other => other,
        };
        let replica = match opened {
            Ok(replica) => replica,
            Err(err) => {
                // Only the cluster's cold-start task may repair this store.
                // Once published, readers and stream subscribers can pin these files.
                if local.prefix != authority.prefix
                    || local.key != authority.key
                    || local.shares_store_with(authority)
                    || local
                        .replica_ready
                        .as_ref()
                        .is_none_or(|ready| ready.installed.load(Ordering::Acquire))
                {
                    return Err(err);
                }
                let Some(base) = ReplicaBase::load(&local).await? else {
                    return Err(err);
                };
                if !base.repair_slots(authority, &local).await? {
                    return Err(err);
                }
                Self::open(local.clone()).await?
            }
        };
        Self::install_resumed(authority, local, replica).await
    }
}

async fn has_later_slot(local: &Database, revision: u64) -> Result<bool> {
    let prefix = local.prefix.child("commits");
    let mut slots = local
        .store
        .list_with_offset(Some(&prefix), &local.canonical_record_path(revision));
    while let Some(entry) = slots.try_next().await? {
        if let Some(n) = entry.location.filename().and_then(|s| s.parse().ok())
            && entry.location == local.canonical_record_path(n)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

impl ReplicaBase {
    async fn repair_slots(&self, authority: &Database, local: &Database) -> Result<bool> {
        // A signed seed identifies both ends even if either slot is unreadable.
        // Include every durable successor so a gap cannot hide a different lineage.
        let mut tip = self.tip.revision;
        let directory = local.prefix.child("commits");
        let mut slots = local.store.list(Some(&directory));
        while let Some(entry) = slots.try_next().await? {
            if let Some(revision) = entry.location.filename().and_then(|s| s.parse().ok())
                && entry.location == local.canonical_record_path(revision)
            {
                tip = tip.max(revision);
            }
        }

        let mut repairs = Vec::new();
        let mut history = History::default();
        for revision in self.checkpoint.revision..=tip {
            let canonical = authority.record_bytes(revision).await?.ok_or_else(|| {
                Error::Invalid(format!("missing authoritative slot at revision {revision}"))
            })?;
            let record = Record::decode(&canonical, revision)?;
            self.check_record(&record)?;
            let receipt = record.receipt;
            history.push(record)?;
            history.compact(authority)?;
            if self.contains(revision) && !self.staged_slot(receipt) {
                continue;
            }
            let path = if self.contains(revision) {
                Self::slot_path(local, revision)
            } else {
                local.canonical_record_path(revision)
            };
            match local.store.get(&path).await {
                Ok(object) => {
                    let existing = object.bytes().await?;
                    if existing == canonical {
                        continue;
                    }
                    if let Ok(old) = Record::decode(&existing, revision)
                        && old.receipt != receipt
                        && match &old.payload {
                            // A damaged UUID can leave the protobuf readable.
                            // Only a patch with a valid MAC proves a fork.
                            crate::storage::Payload::Patch(p) => p.verify(local, &old).is_ok(),
                            crate::storage::Payload::Checkpoint => {
                                // The signed seed fixes its checkpoint identity. Otherwise
                                // an independently readable checkpoint is ambiguous.
                                let mut with_expected_id = old.clone();
                                with_expected_id.receipt = receipt;
                                receipt != self.checkpoint
                                    || &with_expected_id != history.last().unwrap()
                            }
                        }
                    {
                        return Err(Error::Invalid(format!(
                            "local replica diverges from authority at revision {revision}"
                        )));
                    }
                }
                Err(object_store::Error::NotFound { .. }) => (),
                Err(err) => return Err(err.into()),
            }
            // Authenticate the replacement against its predecessor, payload and
            // SQL snapshot before allowing any writes to the replica directory.
            let record = history.last().unwrap();
            if record.inline_payload().is_none() {
                let mut payload = authority
                    .store
                    .get(&record.path(&authority.prefix))
                    .await?
                    .into_stream();
                let mut hash = Sha256::new();
                while let Some(chunk) = payload.try_next().await? {
                    hash.update(chunk);
                }
                if hash.finalize()[..] != record.sha256 {
                    return Err(Error::Invalid(format!(
                        "authoritative payload checksum at revision {revision}"
                    )));
                }
            }
            authority.verify_replica_snapshot(&mut history).await?;
            repairs.push((revision, path, Sha256::digest(&canonical)));
        }
        if repairs.is_empty() {
            return Ok(false);
        }
        authority.verify_replica_snapshot(&mut history).await?;
        // Leave the earliest bad slot until last. If interrupted, the next open
        // still encounters it, even when a later missing slot could look like EOF.
        for (revision, path, digest) in repairs.into_iter().rev() {
            let bytes = authority
                .record_bytes(revision)
                .await?
                .filter(|b| Sha256::digest(b) == digest)
                .ok_or_else(|| {
                    Error::Invalid(format!("authoritative slot changed at revision {revision}"))
                })?;
            local.store.put(&path, bytes.into()).await?;
        }
        Ok(true)
    }
}
