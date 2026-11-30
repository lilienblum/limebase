//! Read the signed confirmation watermark before opening a snapshot of a fixed writer's backup.
use crate::{Database, History, Record};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::path::Path;
use sha2::Sha256;
use std::borrow::Cow;
use std::sync::Arc;

pub(crate) fn signature(db: &Database, purpose: &[u8], value: &[u8]) -> Bytes {
    let mut mac = Hmac::<Sha256>::new_from_slice(&db.key).expect("32-byte database key");
    mac.update(b"limebase/archive/v1\0");
    mac.update(purpose);
    mac.update(&[0]);
    mac.update(db.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(value);
    Bytes::copy_from_slice(&mac.finalize().into_bytes())
}

pub(crate) async fn get_small(db: &Database, path: &Path) -> Result<Option<Bytes>> {
    match db.store.get(path).await {
        Ok(object) => {
            ensure!(
                object.meta.size <= 128,
                "oversized archive marker at {path}"
            );
            Ok(Some(object.bytes().await?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn archive_path(db: &Database) -> Path {
    db.prefix.child("archive")
}

pub(crate) fn receipt_path(db: &Database, revision: u64) -> Path {
    archive_path(db)
        .child("through")
        .child(format!("{revision:020}"))
}

pub(crate) async fn verify_receipt(db: &Database, revision: u64, slot: &[u8]) -> Result<()> {
    let stored = get_small(db, &receipt_path(db, revision)).await?;
    check_receipt(db, revision, slot, stored)
}

pub(crate) fn check_receipt(
    db: &Database,
    revision: u64,
    slot: &[u8],
    stored: Option<Bytes>,
) -> Result<()> {
    ensure!(
        stored == Some(signature(db, b"through", slot)),
        "archive receipt mismatch at {revision}"
    );
    Ok(())
}

pub(crate) async fn largest_after(db: &Database, prefix: &Path, after: u64) -> Result<u64> {
    let mut offset = (after > 0).then(|| prefix.child(format!("{after:020}")));
    let mut objects = match &offset {
        Some(key) => db.store.list_with_offset(Some(prefix), key),
        None => db.store.list(Some(prefix)),
    };
    let mut max = after;
    loop {
        let meta = match objects.try_next().await {
            Ok(Some(meta)) => meta,
            Ok(None) => return Ok(max),
            Err(err) if offset.take().is_some() => {
                // Some S3-compatible services reject StartAfter. The optional
                // hint must still allow the ordinary full-list recovery path.
                db.warn(
                    module_path!(),
                    format_args!("Cannot list archive suffix at {prefix}: {err}"),
                );
                objects = db.store.list(Some(prefix));
                continue;
            }
            Err(err) => return Err(err.into()),
        };
        let name = meta
            .location
            .filename()
            .context("missing archive object name")?;
        let revision: u64 = name.parse().context("invalid archive object name")?;
        ensure!(
            revision > 0 && name == format!("{revision:020}"),
            "invalid archive revision"
        );
        max = max.max(revision);
    }
}

async fn confirmed_record(db: &Database, revision: u64) -> Result<(Record, Bytes)> {
    let marker = receipt_path(db, revision);
    let (slot, tag) =
        futures_util::future::join(db.record_bytes(revision), get_small(db, &marker)).await;
    let slot = slot?.context("archive is missing its confirmed revision")?;
    check_receipt(db, revision, &slot, tag?)?;
    Ok((db.decode_record(&slot, revision)?, slot))
}

async fn read_hint(db: &Database) -> Result<Option<(Record, Bytes)>> {
    let Some(bytes) = get_small(db, &archive_path(db).child("tip")).await? else {
        return Ok(None);
    };
    ensure!(bytes.len() == 40, "invalid archive hint length");
    let (revision, tag) = bytes.split_at(8);
    ensure!(
        signature(db, b"tip", revision).as_ref() == tag,
        "invalid archive hint tag"
    );
    let revision = u64::from_be_bytes(revision.try_into()?);
    ensure!(revision > 0, "invalid archive hint revision");
    Ok(Some(confirmed_record(db, revision).await?))
}

// The mutable hint is only a verified lower bound. A delayed PUT from an old
// writer or a crash between the marker and hint can always leave it behind.
pub(crate) async fn archive_tip(db: &Database) -> Result<(Option<Record>, u64)> {
    let (tip, hint) = archive_tip_with_slot(db).await?;
    Ok((tip.map(|(record, _)| record), hint))
}

pub(crate) async fn archive_tip_with_slot(db: &Database) -> Result<(Option<(Record, Bytes)>, u64)> {
    let hint = match read_hint(db).await {
        Ok(hint) => hint,
        Err(err) => {
            db.warn(
                module_path!(),
                format_args!("Ignoring archive hint for {}: {err:#}", db.prefix),
            );
            None
        }
    };
    let after = hint.as_ref().map_or(0, |(r, _)| r.receipt.revision);
    let revision = largest_after(db, &archive_path(db).child("through"), after).await?;
    if revision == after {
        Ok((hint, after))
    } else {
        Ok((Some(confirmed_record(db, revision).await?), after))
    }
}

impl Database {
    pub(crate) async fn confirmed_snapshot_tip(&self) -> Result<Option<Record>> {
        let (tip, _) = archive_tip(self).await?;
        if let Some(record) = &tip {
            let end = record.receipt.revision;
            let group = self
                .canonical_group(self.store.as_ref(), end)
                .await?
                .context("missing confirmed archive group")?;
            ensure!(
                group.end() == end,
                "archive confirmation falls inside a group"
            );
        }
        Ok(tip)
    }

    pub(crate) async fn at_confirmed_tip(
        &self,
        tip: &Record,
        mut history: History,
    ) -> Result<Self> {
        if tip.is_checkpoint() && history.last() != Some(tip) {
            // The signed tip identifies this entire image, including its range
            // map. Older pages and metadata are not prerequisites for reading it.
            history = crate::History::default();
            history.push(tip.clone())?;
        } else if history.revision() == 0
            && let Some(index) = self.shared_recovery_index().await
            && index.revision() <= tip.receipt.revision
        {
            history = index;
        }
        self.scan_through(&mut history, tip.receipt.revision)
            .await?;
        ensure!(
            history.last() == Some(tip),
            "archive has a gap or differs from its confirmed tip"
        );
        let mut db = self.clone();
        db.pinned_history = Some(Arc::new(history));
        Ok(db)
    }

    /// Direct journals publish to the commit log itself. Backup archives can have
    /// a complete-looking group there before the writer confirms it.
    pub(crate) async fn offline_snapshot(&self) -> crate::Result<Cow<'_, Self>> {
        if self.pinned_history.is_some()
            || self.direct_storage.initialized()
            || self.replica_ready.is_some()
        {
            return Ok(Cow::Borrowed(self));
        }
        // A signed owner is immutable. Remember it for readers without claiming
        // an unused prefix or skipping the separate durability barrier for writers.
        let owner = match self.publications.observed_owner.get().copied() {
            Some(owner) => owner,
            None => match self.checked_owner().await? {
                Some(owner) => *self.publications.observed_owner.get_or_init(|| owner),
                None => {
                    let mut db = self.clone();
                    db.pinned_history = Some(Arc::default());
                    return Ok(Cow::Owned(db));
                }
            },
        };
        if owner.is_nil() {
            return Ok(Cow::Borrowed(self));
        }
        let confirmed = async {
            match self.confirmed_snapshot_tip().await? {
                Some(tip) => self.at_confirmed_tip(&tip, History::default()).await,
                None => {
                    let mut db = self.clone();
                    db.pinned_history = Some(Arc::default());
                    Ok(db)
                }
            }
        };
        let mut db =
            confirmed
                .await
                .map_err(|source: anyhow::Error| object_store::Error::Generic {
                    store: "backup archive",
                    source: source.into(),
                })?;
        db.read_only = true;
        Ok(Cow::Owned(db))
    }
}
