//! Idle read connections own no transaction. One timer per nonempty pool
//! releases quiet databases even if no further request arrives.
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use turso::Connection;

pub(super) const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
pub(super) const MAX_IDLE: usize = 8;

pub(super) struct ReadPool {
    idle: Arc<Mutex<Idle>>,
    runtime: tokio::runtime::Handle,
}

#[derive(Default)]
struct Idle {
    // Ordered by return time. Reuse the hottest handle first.
    connections: Vec<(Instant, Connection)>,
    reaper_running: bool,
}

impl ReadPool {
    pub(super) fn new() -> Self {
        Self {
            idle: Arc::default(),
            runtime: tokio::runtime::Handle::current(),
        }
    }

    pub(super) fn take(&self) -> Option<Connection> {
        let (expires, conn) = self.idle.lock().unwrap().connections.pop()?;
        (Instant::now() < expires).then_some(conn)
    }

    pub(super) fn put(&self, conn: Connection) {
        self.park(conn, IDLE_TIMEOUT);
    }

    fn park(&self, conn: Connection, timeout: Duration) {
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
    async fn the_timer_drains_an_idle_database_and_can_start_again() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::open_local(dir.path(), crate::tests::test_key()).await?;
        let primary = db.native_primary.as_ref().unwrap();
        for _ in 0..2 {
            let conn = primary.engine.connect()?;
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
