//! Ordered writer ownership. The transfer receipt is the new epoch and a
//! subsequent transfer creates a fresh one, even when moving back to a node.
use crate::{Database, History, PreparedCommit, Receipt, Result};

impl Database {
    /// Attach an epoch returned by a successful promotion or handoff. Every
    /// transaction verifies its epoch against the observed head before publishing.
    pub fn with_primary_epoch(mut self, epoch: Receipt) -> Self {
        self.writer_epoch = Some(epoch);
        self
    }

    /// Read the current epoch from the authoritative history. The epoch is absent
    /// until the first promotion.
    pub async fn primary_epoch(&self) -> Result<Option<Receipt>> {
        Ok(self.open_snapshot(None).await?.observed_epoch)
    }

    /// Inspect committed ownership metadata without restoring SQL payloads.
    /// The election and routing loops share this cursor. SQL opens keep their
    /// own cache of verified payloads.
    pub async fn cluster_epoch(&self) -> Result<Option<Receipt>> {
        Ok(self.ownership_head().await?.and_then(|(_, epoch)| epoch))
    }

    pub(crate) async fn ownership_head(&self) -> Result<Option<(Receipt, Option<Receipt>)>> {
        let (_, history) = self.scan_history(&self.epoch_cache).await?;
        Ok(self.remember_ownership(history))
    }

    pub(super) fn remember_ownership(
        &self,
        history: History,
    ) -> Option<(Receipt, Option<Receipt>)> {
        let head = history.last().map(|record| (record.receipt, record.epoch));
        self.epoch_cache.lock().unwrap().remember(history);
        head
    }

    /// Replace a crashed primary or activate fencing on a standalone database.
    /// The caller chooses the expected epoch; competing promotions for the
    /// same generation cannot both win. Use the returned epoch on the new host.
    pub async fn promote(&self, expected: Option<Receipt>) -> Result<Receipt> {
        self.transfer_epoch(expected).await
    }

    /// Drain all transactions admitted by this handle or its clones, then
    /// hand off ownership. Queued writers observe the new epoch and are fenced.
    pub async fn handoff(&self) -> Result<Receipt> {
        let _drain = self.admission.write().await;
        self.transfer_epoch(self.writer_epoch).await
    }

    async fn transfer_epoch(&self, expected: Option<Receipt>) -> Result<Receipt> {
        self.prepare_epoch_transfer(expected).await?.publish().await
    }

    pub(crate) async fn prepare_epoch_transfer(
        &self,
        expected: Option<Receipt>,
    ) -> Result<PreparedCommit> {
        if self.is_read_only() {
            return Err(crate::Error::ReadOnly);
        }
        let tx = self.open_snapshot(None).await?;
        tx.check_epoch(expected)?;
        let epoch = tx.receipt();
        tx.prepare_for(Some(epoch), true).await
    }
}
