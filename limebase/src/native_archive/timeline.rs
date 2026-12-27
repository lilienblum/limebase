//! Signed SQL recovery points at the end of each archived interval.
use super::*;
use crate::ha::Record;

impl Database {
    /// Last recoverable SQL timestamp (inclusive) in Unix microseconds.
    pub async fn latest_recovery_time(&self) -> Result<u64> {
        let owner = self.read_owner().await?.context("archive is empty")?;
        let tip = NativeArchive::new(self, owner)
            .tip()
            .await?
            .context("archive is empty")?;
        Ok(sql_point(&tip)?.micros)
    }

    /// Whether the confirmed archive belongs to a voter group. Such
    /// histories must be forked before writing from a standalone recovery.
    pub async fn is_voter_archive(&self) -> Result<bool> {
        let Some(owner) = self.read_owner().await? else {
            return Ok(false);
        };
        if owner.get_version_num() != 4 {
            return Ok(false);
        }
        Ok(NativeArchive::new(self, owner)
            .tip()
            .await?
            .is_some_and(|tip| tip.manifest.point.is_some()))
    }

    /// Fork the latest SQL or KV backup to a standalone database.
    pub async fn restore_voter_backup(&self, destination: &Path) -> Result<Database> {
        let owner = self.read_owner().await?.context("archive is empty")?;
        let archive = NativeArchive::new(self, owner);
        let tip = archive.tip().await?.context("no confirmed backup")?;
        ensure!(tip.manifest.point.is_some(), "expected a voter backup");
        self.install_fork(destination, &archive, &tip).await
    }

    /// Fork the latest confirmed SQL interval at or before the target.
    /// The destination has a new source identity and must use a new archive.
    pub async fn restore_at(&self, destination: &Path, unix_micros: u64) -> Result<Database> {
        let owner = self.read_owner().await?.context("archive is empty")?;
        let archive = NativeArchive::new(self, owner);
        let mut high = archive.tip().await?.context("no confirmed backup")?;
        ensure!(
            unix_micros <= sql_point(&high)?.micros,
            "target exceeds confirmed SQL timeline"
        );
        let mut low = archive.read(archive.floor_after(0).await?.max(1)).await?;
        ensure!(
            unix_micros >= sql_point(&low)?.micros,
            "target precedes retained history"
        );
        while low.manifest.sequence < high.manifest.sequence {
            let seq = low.manifest.sequence
                + (high.manifest.sequence - low.manifest.sequence).div_ceil(2);
            let mid = archive.read(seq).await?;
            let point = sql_point(&mid)?;
            if point.micros <= unix_micros {
                low = mid
            } else {
                high = archive.read(seq - 1).await?
            }
        }
        self.install_fork(destination, &archive, &low).await
    }

    async fn install_fork(
        &self,
        destination: &Path,
        archive: &NativeArchive,
        tip: &NativeTip,
    ) -> Result<Database> {
        let target = embedded::restore_destination(self, destination)?;
        let staged = archive
            .restore(tip, embedded::parent_directory(&target))
            .await?;
        {
            let db = Database::open_restored(&staged, self.key).await?;
            db.native_primary
                .as_ref()
                .context("missing restored primary")?
                .verify_restored_position(tip)?;
            ensure!(
                db.native_source_id()? != tip.manifest.owner,
                "recovery must use a new source identity"
            );
        }
        embedded::install_staged(staged, &target)?;
        Ok(Database::open(target, self.key).await?)
    }
}

fn sql_point(tip: &NativeTip) -> Result<&Point> {
    tip.manifest
        .point
        .as_ref()
        .filter(|p| p.sql)
        .context("archive does not contain a SQL PITR timeline")
}

impl NativeArchive {
    pub(crate) fn matches_head_hint(&self, tip: &NativeTip) -> bool {
        tip.manifest.owner == self.owner
            && tip.manifest.sequence
                == self
                    .db
                    .publications
                    .native_archive_sequence
                    .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) async fn timed_tip(&self) -> Result<Option<(u64, u64, Option<Receipt>)>> {
        self.tip()
            .await?
            .map(|t| {
                let point = t
                    .manifest
                    .point
                    .as_ref()
                    .context("existing archive has no Raft timeline")?;
                Ok((point.index, point.micros, t.receipt()))
            })
            .transpose()
    }
    pub(crate) async fn export_point(
        &self,
        previous: Option<&NativeTip>,
        record: &Record,
        stage: std::sync::Arc<TempDir>,
        cursor: MvccLogCursor,
        delta: Option<Delta>,
        recent: &RecentPoints,
    ) -> Result<NativeTip> {
        let m = &record.meta;
        let sql = m.name.starts_with("/sql/");
        ensure!(
            m.owner == self.owner && (sql || (m.after.is_none() && delta.is_none())),
            "invalid archive point"
        );
        let filename = if delta.is_some() {
            capture::CAPTURE_FILE
        } else {
            DATABASE_FILE
        };
        let capture = Capture {
            payload: Payload::from_directory(stage, filename),
            roots: vec![],
            receipt: m.receipt,
            after: None,
            end: cursor,
        };
        let (tip, wire) = self
            .publish_point(
                previous,
                capture,
                Some(Point {
                    index: record.index,
                    micros: m.stamp,
                    sql,
                    delta,
                }),
            )
            .await?;
        if sql {
            recent.remember(self.owner, tip.manifest.sequence, wire);
        }
        Ok(tip)
    }
}

impl NativeTip {
    pub(crate) fn position(&self) -> Result<(u64, u64)> {
        let p = self
            .manifest
            .point
            .as_ref()
            .context("not a voter archive")?;
        Ok((p.index, p.micros))
    }
    pub(crate) fn image_digest(&self) -> [u8; 32] {
        self.manifest.checkpoint_digest
    }
}
