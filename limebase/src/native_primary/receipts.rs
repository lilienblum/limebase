//! Bounded maintenance uses a private connection and the engine's typed
//! prefix operation. Only the bounded local transaction pauses admissions.
use super::*;
use crate::ReceiptPruneReport;
use anyhow::{Context, ensure};

const LIMIT: u64 = 512;

impl NativePrimary {
    pub(crate) fn prune_receipts(
        &self,
        db: &Database,
        required: [Receipt; 2],
        apply: bool,
    ) -> anyhow::Result<ReceiptPruneReport> {
        let floor = required[0].revision;
        ensure!(floor <= required[1].revision, "archive regressed");
        ensure!(floor > 0, "invalid receipt boundary");
        let conn = turso::local::connect(&self.engine)?;
        for sql in [
            "PRAGMA temp_store=MEMORY",
            "PRAGMA fullfsync=1",
            "PRAGMA synchronous=FULL",
            "PRAGMA mvcc_checkpoint_threshold=-1",
        ] {
            conn.execute(sql)?;
        }
        {
            let state = self.state.blocking_read();
            ensure!(state.available, "writer requires recovery");
            for r in required {
                ensure!(
                    state.head.is_some_and(|head| head.revision >= r.revision)
                        && conn.mvcc_commit_receipt(r.revision)? == Some(*r.id.as_bytes()),
                    "unverified receipt at revision {}",
                    r.revision
                );
            }
        }
        let (first, _) = conn
            .oldest_mvcc_commit_receipt()?
            .context("missing native receipt prefix")?;
        ensure!(first <= floor, "receipt boundary has expired");
        let end = first.saturating_add(LIMIT).min(floor);
        let retained = Receipt {
            revision: end,
            id: Uuid::from_bytes(
                conn.mvcc_commit_receipt(end)?
                    .context("missing retained receipt")?,
            ),
        };
        let mut report = ReceiptPruneReport {
            count: end - first,
            retained: Some(retained),
            maintenance: None,
            more: end < floor,
        };
        if !apply || first == end {
            return Ok(report);
        }

        // BEGIN CONCURRENT cannot commit while an application writer owns
        // an exclusive transaction. Reserve the write before staging any
        // tombstones. Busy is then a safe pre-commit retry. No object I/O
        // or unbounded scan occurs under the commit barrier.
        let deadline = Instant::now() + DRAIN_BUDGET;
        let mut gate = None;
        let mut state = loop {
            let mut state = self.state.blocking_write();
            if !state.available {
                return Err(unavailable().into());
            }
            match conn.execute("BEGIN IMMEDIATE") {
                Ok(()) => {
                    state.draining = None;
                    break state;
                }
                Err(turso::core::LimboError::Busy) if Instant::now() < deadline => {
                    gate.get_or_insert_with(|| state.pause_admissions());
                    drop(state);
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(err) => return Err(err.into()),
            }
        };
        if let Err(e) = conn.stage_mvcc_receipt_prune(first, end, *retained.id.as_bytes()) {
            let _ = conn.execute("ROLLBACK");
            return Err(e.into());
        }
        let revision = state
            .head
            .context("missing native head")?
            .revision
            .checked_add(1)
            .context("revision overflow")?;
        let receipt = Receipt {
            revision,
            // Keep all 122 random bits. Reserve the custom UUID version for
            // maintenance so a restarted scheduler can distinguish it from
            // application writes without a second durable file.
            id: uuid::Builder::from_bytes(Uuid::new_v4().into_bytes())
                .with_version(uuid::Version::Custom)
                .into_uuid(),
        };
        if let Err(e) = conn.stage_mvcc_commit_receipt(revision, *receipt.id.as_bytes()) {
            let _ = conn.execute("ROLLBACK");
            return Err(e.into());
        }
        state.available = false;
        conn.execute("COMMIT").map_err(|e| uncertain(receipt, e))?;
        self.flush_group().map_err(|e| uncertain(receipt, e))?;
        #[cfg(feature = "ha")]
        if let Some(feed) = self.quorum.get()
            && let Err(e) = Handle::current().block_on(feed.append(&self.flush, receipt, false))
        {
            feed.retire();
            return Err(uncertain(receipt, e).into());
        }
        state.head = Some(receipt);
        db.publications
            .attempted_revision
            .store(revision, Ordering::Release);
        db.publications.changed.send_replace(());
        state.available = true;
        report.maintenance = Some(receipt);
        Ok(report)
    }
}
