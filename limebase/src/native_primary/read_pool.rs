//! Idle read connections own no transaction. One timer per nonempty pool
//! releases quiet databases even if no further request arrives.
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use turso::Connection;

pub(super) const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
pub(super) const MAX_IDLE: usize = 8;

// Turso caches compiled programs by SQL text for the lifetime of a connection,
// with no eviction. Keep the admission list with that same connection. Only
// exact, single SELECTs that passed native statement validation go here.
const MAX_SELECTS: usize = 16;
const MAX_SQL_BYTES: usize = 4096;
const RETIRE_AFTER_MISSES: usize = 64;

#[derive(Default)]
pub(crate) struct SelectCache {
    admitted: Vec<Box<str>>,
    recent: VecDeque<Box<str>>,
    misses: usize,
}

impl SelectCache {
    pub(crate) fn contains(&self, sql: &str) -> bool {
        self.admitted.iter().any(|s| s.as_ref() == sql)
    }

    pub(crate) fn remember(&mut self, sql: &str) {
        if sql.len() > MAX_SQL_BYTES {
            return;
        }
        // Ad hoc queries should neither fill the program cache nor force
        // frequent reconnects. Admit only after seeing the same SQL twice.
        if let Some(index) = self.recent.iter().position(|s| s.as_ref() == sql) {
            if self.admitted.len() < MAX_SELECTS {
                self.admitted.push(self.recent.remove(index).unwrap());
            } else {
                self.misses = self.misses.saturating_add(1);
            }
        } else {
            if self.recent.len() == MAX_SELECTS {
                self.recent.pop_front();
            }
            self.recent.push_back(sql.into());
        }
    }
}

pub(super) struct Reader {
    pub connection: Connection,
    pub selects: Box<Mutex<SelectCache>>,
}

pub(super) struct ReadPool {
    idle: Arc<Mutex<Idle>>,
    runtime: tokio::runtime::Handle,
}

#[derive(Default)]
struct Idle {
    // Ordered by return time. Reuse the hottest handle first.
    connections: Vec<(Instant, Reader)>,
    reaper_running: bool,
}

impl ReadPool {
    pub(super) fn new() -> Self {
        Self {
            idle: Arc::default(),
            runtime: tokio::runtime::Handle::current(),
        }
    }

    pub(super) fn take(&self) -> Option<Reader> {
        let (expires, conn) = self.idle.lock().unwrap().connections.pop()?;
        (Instant::now() < expires).then_some(conn)
    }

    pub(super) fn put(&self, mut reader: Reader) {
        // A changing workload should eventually warm up a fresh set of programs.
        if reader.selects.get_mut().unwrap().misses < RETIRE_AFTER_MISSES {
            self.park(reader, IDLE_TIMEOUT);
        }
    }

    fn park(&self, conn: Reader, timeout: Duration) {
        let mut idle = self.idle.lock().unwrap();
        if idle.connections.len() >= MAX_IDLE {
            return;
        }
        let deadline = Instant::now() + timeout;
        idle.connections.push((deadline, conn));
        if idle.reaper_running {
            return;
        }
        idle.reaper_running = true;
        let pool = Arc::downgrade(&self.idle);
        self.runtime.spawn(async move {
            let mut next = deadline;
            loop {
                futures_timer::Delay::new(next.saturating_duration_since(Instant::now())).await;
                let Some(pool) = pool.upgrade() else { break };
                let mut idle = pool.lock().unwrap();
                let now = Instant::now();
                idle.connections.retain(|(expires, _)| *expires > now);
                if let Some((expires, _)) = idle.connections.first() {
                    next = *expires;
                } else {
                    idle.reaper_running = false;
                    break;
                }
            }
        });
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.idle.lock().unwrap().connections.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Database;

    #[tokio::test]
    async fn select_admission_is_bounded_and_retires_a_full_reader() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::open(dir.path(), crate::tests::test_key()).await?;
        let pool = &db.native_primary.as_ref().unwrap().readers;
        let oversized = format!("SELECT 1 /*{}*/", "a".repeat(MAX_SQL_BYTES));
        async fn read(db: &Database, sql: &str) -> anyhow::Result<()> {
            let mut rows = db.query(sql, ()).await?;
            while rows.next().await?.is_some() {}
            Ok(())
        }
        for i in 0..MAX_SELECTS * 2 {
            read(&db, &format!("SELECT {i}")).await?;
        }
        let mut reader = pool.take().unwrap();
        let cache = reader.selects.get_mut().unwrap();
        assert_eq!(cache.recent.len(), MAX_SELECTS);
        assert!(cache.admitted.is_empty());
        pool.put(reader);

        for _ in 0..2 {
            read(&db, &oversized).await?;
            for i in 0..MAX_SELECTS {
                read(&db, &format!("SELECT {i}")).await?;
            }
        }
        let mut reader = pool.take().unwrap();
        let cache = reader.selects.get_mut().unwrap();
        assert!(!cache.contains(&oversized));
        assert!(cache.contains("SELECT 0"));
        assert_eq!(cache.admitted.len(), MAX_SELECTS);
        pool.put(reader);

        read(&db, "SELECT -1").await?;
        for _ in 0..RETIRE_AFTER_MISSES {
            read(&db, "SELECT -1").await?;
        }
        assert_eq!(pool.len(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn the_timer_drains_an_idle_database_and_can_start_again() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::open(dir.path(), crate::tests::test_key()).await?;
        let primary = db.native_primary.as_ref().unwrap();
        for _ in 0..2 {
            let conn = Reader {
                connection: primary.engine.connect()?,
                selects: Box::default(),
            };
            // An embedded reader may finish on a thread outside the owning runtime.
            std::thread::scope(|scope| {
                scope.spawn(|| primary.readers.park(conn, Duration::from_millis(20)));
            });
            assert_eq!(primary.readers.len(), 1);
            tokio::time::timeout(Duration::from_secs(2), async {
                while primary.readers.len() != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
        }
        Ok(())
    }
}
