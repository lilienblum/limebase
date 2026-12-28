#![cfg(all(feature = "ha", not(target_arch = "wasm32")))]

#[path = "support/voters.rs"]
mod voters;

use anyhow::{Result, ensure};
use limebase::{
    Error, Receipt,
    ha::{ClusterDatabase, ClusterRows, NotLeader, ReplicaBehind, ReplicaConfig},
};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;
use voters::{KEY, TOKEN, Voters};

const READ: &str = "SELECT val FROM items WHERE id=?1";

async fn caught_up(db: &ClusterDatabase, receipt: Receipt) -> Result<ClusterRows> {
    timeout(Duration::from_secs(10), async {
        loop {
            match db.query_local_at_least(receipt.revision, READ, (1,)).await {
                Ok(rows) => {
                    ensure!(rows.receipt() == Some(receipt));
                    return Ok(rows);
                }
                Err(e)
                    if e.is::<ReplicaBehind>()
                        || matches!(e.downcast_ref::<Error>(), Some(Error::ReplicaWarming)) =>
                {
                    sleep(Duration::from_millis(20)).await;
                }
                Err(e) => return Err(e),
            }
        }
    })
    .await?
}

async fn check(mut rows: ClusterRows, expected: i64) -> Result<()> {
    let receipt = rows.receipt();
    assert_eq!(rows.columns().len(), 1);
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, expected);
    assert!(rows.next().await?.is_none());
    assert!(rows.next().await?.is_none());
    assert_eq!(rows.receipt(), receipt);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_follow_commits_and_handles_follow_elections() -> Result<()> {
    let root = tempfile::tempdir()?;
    let id = Uuid::new_v4();
    let group = Voters::start(root.path(), id).await?;
    let a = &group.nodes[0];
    assert!(a.database("other").is_err());
    assert!(a.database("bench-replica").is_err());
    let first = a.database("bench")?;
    let second = group.nodes[1].database("bench")?;
    let config = ReplicaConfig {
        cluster_id: id,
        peers: group.peers.clone(),
        directory: root.path().join("reader"),
        key: KEY,
        client_token: TOKEN.into(),
        limits: limebase::sql::QueryLimits {
            max_value_bytes: 256,
            statement_timeout: Duration::from_millis(200),
            ..Default::default()
        },
        databases: vec!["bench".parse()?],
    };
    let topology = config.topology()?;
    assert!(topology.database("bench").is_err());
    let router = config.router_with_topology(&topology)?;
    let reader = topology.database("bench")?;
    for db in [&second, &reader] {
        assert!(
            db.execute("CREATE TABLE bad(x)", ())
                .await
                .unwrap_err()
                .is::<NotLeader>()
        );
        assert!(
            db.query("SELECT 1", ())
                .await
                .err()
                .unwrap()
                .is::<NotLeader>()
        );
    }
    first
        .execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, val INTEGER)",
            (),
        )
        .await?;
    let r = first
        .execute("INSERT INTO items VALUES (?1,?2)", (1, 10))
        .await?;
    check(first.query(READ, (1,)).await?, 10).await?;
    for db in [&first, &second, &reader] {
        check(caught_up(db, r).await?, 10).await?;
        let err = db
            .query_local_at_least(r.revision + 1, READ, (1,))
            .await
            .err()
            .unwrap();
        let behind = err.downcast::<ReplicaBehind>()?;
        assert_eq!(
            (behind.current, behind.required),
            (r.revision, r.revision + 1)
        );
        assert!(db.query_local("DELETE FROM items", ()).await.is_err());
        assert!(
            db.query_local(&format!("{READ}; DELETE FROM items"), (1,))
                .await
                .is_err()
        );
    }
    // Repeated SQL must rebind values and enforce this reader's VM limits.
    let size = "SELECT zeroblob(?1)";
    let mut small = reader.query_local(size, (4,)).await?;
    assert_eq!(small.next().await?.unwrap().get::<Vec<u8>>(0)?, [0; 4]);
    assert!(small.next().await?.is_none());
    let oversized = async {
        reader.query_local(size, (512,)).await?.next().await?;
        anyhow::Ok(())
    }
    .await
    .unwrap_err();
    assert!(matches!(
        oversized.downcast_ref::<Error>(),
        Some(Error::Sql(turso::Error::TooBig(_)))
    ));
    let mut rebound = reader.query_local(size, (8,)).await?;
    assert_eq!(rebound.next().await?.unwrap().get::<Vec<u8>>(0)?, [0; 8]);
    drop(rebound);
    // Waiting on the consumer between fetches isn't VM execution time.
    let mut slow = reader
        .query_local(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500) \
         SELECT 1 UNION ALL SELECT sum(i) FROM n",
            (),
        )
        .await?;
    assert_eq!(slow.next().await?.unwrap().get::<i64>(0)?, 1);
    sleep(Duration::from_millis(350)).await;
    assert_eq!(slow.next().await?.unwrap().get::<i64>(0)?, 125250);
    assert!(slow.next().await?.is_none());
    let pinned = second.query_local(READ, (1,)).await?;
    let new = first.execute("UPDATE items SET val=20", ()).await?;
    check(caught_up(&second, new).await?, 20).await?;
    check(pinned, 10).await?;
    for node in &group.nodes {
        let mut routes = node.current();
        routes.preferred = group.peers[1].clone();
        node.reload(routes)?;
    }
    group.wait_for_leader(1).await?;
    let err = first.execute("DELETE FROM items", ()).await.unwrap_err();
    assert_eq!(
        err.downcast::<NotLeader>()?.leader.as_ref(),
        Some(&group.peers[1])
    );
    check(second.query(READ, (1,)).await?, 20).await?;
    let last = second.execute("UPDATE items SET val=30", ()).await?;
    check(caught_up(&first, last).await?, 30).await?;
    check(caught_up(&reader, last).await?, 30).await?;
    drop(router);
    assert!(reader.query_local(READ, (1,)).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_quorum_only_allows_local_reads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let group = Voters::start(root.path(), Uuid::new_v4()).await?;
    let db = group.nodes[0].database("bench")?;
    db.execute(
        "CREATE TABLE items(id INTEGER PRIMARY KEY, val INTEGER)",
        (),
    )
    .await?;
    let receipt = db.execute("INSERT INTO items VALUES (1,10)", ()).await?;
    check(caught_up(&db, receipt).await?, 10).await?;

    // Keep all nodes running but route each peer connection to a listener
    // which never responds. A cached leader observation cannot grant a read.
    let mut offline = Vec::new();
    for _ in &group.peers {
        offline.push(tokio::net::TcpListener::bind("127.0.0.1:0").await?);
    }
    for node in &group.nodes {
        let mut routes = node.current();
        for (peer, listener) in group.peers.iter().zip(&offline) {
            routes.move_address(peer, format!("http://{}", listener.local_addr()?).parse()?)?;
        }
        node.reload(routes)?;
    }
    let (read, write) = tokio::join!(
        db.query(READ, (1,)),
        db.execute("UPDATE items SET val=99", ()),
    );
    assert!(read.is_err());
    assert!(write.is_err());
    check(caught_up(&db, receipt).await?, 10).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_keep_separate_outcomes_and_receipts() -> Result<()> {
    use tokio::task::JoinSet;
    let root = tempfile::tempdir()?;
    let group = Voters::start(root.path(), Uuid::new_v4()).await?;
    let db = group.nodes[0].database("bench")?;
    let follower = group.nodes[1].database("bench")?;
    let schema = db
        .execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, val INTEGER NOT NULL)",
            (),
        )
        .await?;
    // A read submitted through the write API must not publish a receipt.
    for sql in [
        "SELECT 1",
        "EXPLAIN DELETE FROM items",
        "PRAGMA user_version",
    ] {
        assert!(db.execute(sql, ()).await.is_err(), "{sql}");
    }
    assert_eq!(db.query("SELECT 1", ()).await?.receipt(), Some(schema));
    let mut jobs = JoinSet::new();
    // Exceed the 128-event Raft inbox without having clients share rows.
    const WRITERS: i64 = 256;
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(WRITERS as usize));
    for id in 1..=WRITERS {
        let db = db.clone();
        let start = start.clone();
        jobs.spawn(async move {
            start.wait().await;
            db.execute("INSERT INTO items VALUES(?1,?2)", (id, id * 2))
                .await
        });
    }
    let mut receipts = Vec::new();
    while let Some(result) = jobs.join_next().await {
        receipts.push(result??);
    }
    receipts.sort_unstable_by_key(|r| r.revision);
    for (i, r) in receipts.iter().enumerate() {
        assert_eq!(r.revision, schema.revision + 1 + i as u64);
    }
    assert_eq!(
        receipts
            .iter()
            .map(|r| r.id)
            .collect::<std::collections::HashSet<_>>()
            .len(),
        WRITERS as usize
    );
    let last = *receipts.last().unwrap();
    check(caught_up(&follower, last).await?, 2).await?;
    let mut rows = follower
        .query_local("SELECT id,val FROM items ORDER BY id", ())
        .await?;
    for id in 1..=WRITERS {
        let row = rows.next().await?.unwrap();
        assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (id, id * 2));
    }
    assert!(rows.next().await?.is_none());

    // Two clients race for one key. Neither a rejection nor a multi-statement
    // request may take a revision or roll back someone else's commit.
    let (one, two) = tokio::join!(
        db.execute("INSERT INTO items VALUES(0,1)", ()),
        db.execute("INSERT INTO items VALUES(0,2)", ())
    );
    assert_ne!(one.is_ok(), two.is_ok());
    let winner = one.or(two)?;
    assert_eq!(winner.revision, last.revision + 1);
    assert!(
        db.execute("DELETE FROM items; DELETE FROM items", ())
            .await
            .is_err()
    );
    let next = db.execute("UPDATE items SET val=12 WHERE id=1", ()).await?;
    assert_eq!(next.revision, winner.revision + 1);
    check(caught_up(&follower, next).await?, 12).await?;
    Ok(())
}
