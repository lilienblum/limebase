use std::{collections::VecDeque, sync::Mutex};

use limebase::{Database, PublishedChange, Receipt, Result};

const MAX_CHANGES: usize = 64;
const MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct FeedCache {
    recent: Mutex<VecDeque<(Option<Receipt>, PublishedChange)>>,
    // Historical readers arriving together should fetch and verify a frame only once.
    // Active subscribers hit 'recent' without taking this lock or waiting for disk.
    replay: tokio::sync::Mutex<()>,
}

impl FeedCache {
    pub(super) fn remember(&self, after: Option<Receipt>, change: PublishedChange) {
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
        source: &Database,
        after: Option<Receipt>,
    ) -> Result<Option<PublishedChange>> {
        if let Some(change) = self.get(after) {
            return Ok(Some(change));
        }
        let _replay = self.replay.lock().await;
        if let Some(change) = self.get(after) {
            return Ok(Some(change));
        }
        let change = source.change_after(after).await?;
        if let Some(entry) = &change {
            self.remember(after, entry.clone());
        }
        Ok(change)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use limebase::object_store::{memory::InMemory, path::Path};
    use std::sync::Arc;

    #[tokio::test]
    async fn fanout_reuses_verified_bytes_only_for_the_matching_predecessor() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), Path::from("notes"), [7; 32]);
        let first = db.execute("CREATE TABLE notes(v INTEGER)", ()).await?;
        let cache = FeedCache::default();
        assert!(cache.change_after(&db, Some(first)).await?.is_none());
        db.execute("INSERT INTO notes VALUES (1)", ()).await?;
        let followers = (0..99).map(|_| cache.change_after(&db, Some(first)));
        let frames = futures_util::future::try_join_all(followers).await?;
        let headers: Vec<_> = frames
            .into_iter()
            .map(|frame| frame.unwrap().into_chunks()[0].clone())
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
            cache.change_after(&db, Some(wrong)).await,
            Err(limebase::Error::Conflict(_))
        ));
        Ok(())
    }
}
