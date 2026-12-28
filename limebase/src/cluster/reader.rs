//! A read-only, verified view of a committed Turso image.
use crate::native_primary::{ReadPool, pragma};
use crate::{Database, Error, Receipt, Transaction};
#[cfg(feature = "ha")]
use std::sync::LazyLock;
use uuid::Uuid;

#[cfg(feature = "ha")]
static READ_WORKERS: LazyLock<usize> = LazyLock::new(|| {
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(32)
});

// Each installed view owns its own pool. Refreshing the replica replaces
// the entire view, so idle connections cannot cross verified log prefixes.
pub(crate) struct NativeRead {
    engine: turso::Database,
    head: Option<Receipt>,
    pub(crate) readers: ReadPool,
}

impl NativeRead {
    #[cfg(any(feature = "ha", test))]
    pub(crate) fn installed(engine: turso::Database, head: Option<Receipt>) -> Self {
        Self {
            engine,
            head,
            readers: ReadPool::new(),
        }
    }

    /// A local page fault or an aggregate can run for a long time without
    /// yielding. Schedule the whole read once, away from Raft and network
    /// workers. Databases share the workers, never their connections.
    #[cfg(feature = "ha")]
    pub(crate) async fn run<T: Send + 'static>(
        read: impl Future<Output = T> + Send + 'static,
    ) -> anyhow::Result<T> {
        use tokio::{runtime, sync::Semaphore, task::JoinSet};

        static READS: LazyLock<std::io::Result<runtime::Runtime>> = LazyLock::new(|| {
            runtime::Builder::new_multi_thread()
                .worker_threads(*READ_WORKERS)
                .max_blocking_threads(32)
                .thread_name("limebase-read")
                .enable_all()
                .build()
        });
        let runtime = READS
            .as_ref()
            .map_err(|err| anyhow::anyhow!("replica workers: {err}"))?;
        // Keep one worker able to pick up short requests. When all other
        // workers are busy, let Tokio hand off this worker's queue before
        // entering Turso. Never hold a permit across an await or a slow client.
        static INLINE: LazyLock<Semaphore> =
            LazyLock::new(|| Semaphore::new(READ_WORKERS.saturating_sub(1)));
        let job = async move {
            let mut read = std::pin::pin!(read);
            std::future::poll_fn(|cx| {
                if let Ok(_permit) = INLINE.try_acquire() {
                    read.as_mut().poll(cx)
                } else {
                    tokio::task::block_in_place(|| read.as_mut().poll(cx))
                }
            })
            .await
        };
        // Dropping the request aborts queued work and any pending cursor.
        // A detached JoinHandle would keep the snapshot alive.
        let mut task = JoinSet::new();
        task.spawn_on(job, runtime.handle());
        Ok(task.join_next().await.expect("one replica task")?)
    }

    pub(crate) async fn head(&self, _db: &Database) -> crate::Result<Option<Receipt>> {
        Ok(self.head)
    }
    pub(crate) async fn receipt_at(
        &self,
        db: &Database,
        revision: u64,
    ) -> crate::Result<Option<Receipt>> {
        let tx = self.begin(db, false).await?;
        if tx.parent.is_none_or(|r| revision > r.revision) {
            return Ok(None);
        }
        let receipt = tx.connection.mvcc_commit_receipt(revision)?;
        if revision != 0 && receipt.is_none() {
            return Err(Error::ReceiptUnavailable(revision));
        }
        Ok(receipt.map(|id| Receipt {
            revision,
            id: Uuid::from_bytes(id),
        }))
    }
    pub(crate) async fn begin(
        &self,
        db: &Database,
        foreign_keys: bool,
    ) -> crate::Result<Transaction> {
        let head = self.head;
        let conn = self.readers.checkout(&self.engine).await?;
        if foreign_keys {
            pragma(&conn, "PRAGMA foreign_keys=ON").await?;
        }
        conn.prepare_cached("BEGIN").await?.execute(()).await?;
        Ok(Transaction {
            db: db.clone(),
            connection: conn,
            image: None,
            concurrent: None,
            parent: head,
            receipt: Receipt {
                revision: head
                    .map_or(Some(1), |r| r.revision.checked_add(1))
                    .ok_or_else(|| Error::Invalid("revision overflow".into()))?,
                id: Uuid::new_v4(),
            },
        })
    }
}

#[cfg(all(test, feature = "ha"))]
#[tokio::test]
async fn canceling_a_replica_request_drops_its_pending_work() -> anyhow::Result<()> {
    use tokio::sync::oneshot;

    let (ready, started) = oneshot::channel();
    let (held, released) = oneshot::channel::<()>();
    let request = tokio::spawn(NativeRead::run(async move {
        let _held = held;
        ready.send(std::thread::current().id()).unwrap();
        std::future::pending::<()>().await
    }));
    assert_ne!(started.await?, std::thread::current().id());
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), released)
            .await?
            .is_err()
    );
    Ok(())
}

#[cfg(all(test, feature = "ha"))]
#[tokio::test]
async fn slow_replica_queries_leave_room_for_another_read() -> anyhow::Result<()> {
    use std::time::Duration;
    use tokio::time::timeout;

    let mut scans = tokio::task::JoinSet::new();
    let mut releases = Vec::new();
    // A VM scan or a synchronous page fault may occupy a whole poll.
    // Start one per worker and hold them until a short read completes.
    for _ in 0..*READ_WORKERS {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        releases.push(release);
        scans.spawn(NativeRead::run(async move {
            let _ = started.send(());
            let _ = wait.recv_timeout(Duration::from_secs(15));
        }));
        timeout(Duration::from_secs(5), ready).await??;
    }
    timeout(Duration::from_secs(3), NativeRead::run(async {})).await??;
    for release in releases {
        release.send(())?;
    }
    while let Some(result) = scans.join_next().await {
        result??;
    }
    Ok(())
}
