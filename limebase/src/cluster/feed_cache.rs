use std::{collections::VecDeque, sync::Mutex};

use crate::{Database, PublishedChange, Receipt, Result, replica::ReplayGroup};

const MAX_CHANGES: usize = 64;
const MAX_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct FeedCache {
    source: Database,
    recent: Mutex<VecDeque<(Option<Receipt>, PublishedChange)>>,
    // Historical readers arriving together should fetch and verify a frame only once.
    // Active subscribers hit 'recent' without taking this lock or waiting for disk.
    replay: tokio::sync::Mutex<ReplayGroup>,
}

impl FeedCache {
    pub(super) fn new(source: Database) -> Self {
        Self {
            source,
            recent: Default::default(),
            replay: Default::default(),
        }
    }

    fn remember(&self, after: Option<Receipt>, change: PublishedChange) {
        let mut recent = self.recent.lock().unwrap();
        if recent.iter().any(|(cursor, _)| *cursor == after) {
            return;
        }
        // Keep one large checkpoint shareable even when it exceeds the replay window.
        let remaining = MAX_BYTES.saturating_sub(change.encoded_len());
        let mut retained: usize = recent.iter().map(|(_, entry)| entry.encoded_len()).sum();
        while recent.len() >= MAX_CHANGES || retained > remaining {
            retained -= recent.pop_front().unwrap().1.encoded_len();
        }
        recent.push_back((after, change));
    }

    fn get(&self, after: Option<Receipt>) -> Option<PublishedChange> {
        self.recent
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(cursor, _)| *cursor == after)
            .map(|(_, entry)| entry.clone())
    }

    pub(super) async fn change_after(
        &self,
        after: Option<Receipt>,
    ) -> Result<Option<PublishedChange>> {
        if let Some(change) = self.get(after) {
            return Ok(Some(change));
        }
        let mut replay = self.replay.lock().await;
        if let Some(change) = self.get(after) {
            return Ok(Some(change));
        }
        let change = self
            .source
            .change_from_disk(after, Some(&mut replay))
            .await?;
        if let Some(entry) = &change {
            self.remember(after, entry.clone());
        }
        Ok(change)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::{memory::InMemory, path::Path};
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn historical_followers_read_the_physical_group_once() -> Result<()> {
        use crate::object_store::ObjectStore;

        let store = Arc::new(InMemory::new());
        let open =
            || Database::new(store.clone(), "notes".into(), [7; 32]).with_paged_checkpoints();
        let db = open();
        let first = db.execute("CREATE TABLE notes(n INTEGER)", ()).await?;
        let mut receipts = vec![first];
        let mut group = db.publication_group(None).await?;
        for n in 0..4 {
            let tx = group.begin_next().await?;
            tx.execute("INSERT INTO notes VALUES (?)", [n]).await?;
            receipts.push(group.stage(tx).await?);
        }
        group.publish_prefix().await?;
        let mut expected = Vec::new();
        for pair in receipts.windows(2) {
            let change = db.stored_change_after(Some(pair[0])).await?.unwrap();
            assert_eq!(change.receipt(), pair[1]);
            expected.push(change.into_stream_chunks());
        }
        let cache = FeedCache::new(open()); // No recent inline slots from publication.
        let change = cache.change_after(Some(first)).await?.unwrap();
        assert_eq!(change.into_stream_chunks(), expected[0]);

        // Withdraw the sole physical group. Each as-yet-unrequested successor
        // still comes from the originally confirmed bytes; a fresh feed must fail.
        store
            .delete(&db.canonical_record_path(first.revision + 1))
            .await?;
        let wrong = Receipt {
            id: uuid::Uuid::new_v4(),
            ..receipts[1]
        };
        assert!(matches!(
            cache.change_after(Some(wrong)).await,
            Err(crate::Error::Conflict(_))
        ));
        for (pair, chunks) in receipts.windows(2).zip(expected).skip(1) {
            let change = cache.change_after(Some(pair[0])).await?.unwrap();
            assert_eq!(change.into_stream_chunks(), chunks);
        }
        let replacement = FeedCache::new(open());
        assert!(matches!(
            replacement.change_after(Some(receipts[1])).await,
            Err(crate::Error::Conflict(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn fanout_reuses_verified_bytes_only_for_the_matching_predecessor() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), Path::from("notes"), [7; 32]);
        let first = db.execute("CREATE TABLE notes(v INTEGER)", ()).await?;
        let cache = FeedCache::new(db.clone());
        assert!(cache.change_after(Some(first)).await?.is_none());
        db.execute("INSERT INTO notes VALUES (1)", ()).await?;
        let followers = (0..99).map(|_| cache.change_after(Some(first)));
        let frames = futures_util::future::try_join_all(followers).await?;
        let headers: Vec<_> = frames
            .into_iter()
            .map(|frame| frame.unwrap().into_stream_chunks()[1].clone())
            .collect();
        assert!(
            headers
                .iter()
                .all(|frame| frame.as_ptr() == headers[0].as_ptr())
        );
        let wrong = Receipt {
            id: uuid::Uuid::new_v4(),
            ..first
        };
        assert!(matches!(
            cache.change_after(Some(wrong)).await,
            Err(crate::Error::Conflict(_))
        ));
        Ok(())
    }
}
