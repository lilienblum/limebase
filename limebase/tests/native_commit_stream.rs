#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{fs, path::Path, sync::Arc};
use turso::core::mvcc::replication::{MvccLogCursor, MvccLogRead};
use turso::{Builder, Connection, Database, EncryptionOpts};

const ORDER_NOTE: &str = "private native commit stream order";
const MAX_TAIL: usize = 128 * 1024;

// These stand in for authenticated checkpoint and log objects. A receiver
// stages a complete generation on a fresh disk before allowing any SQL opens.
struct Checkpoint {
    cursor: MvccLogCursor,
    sha256: [u8; 32],
}

struct Tail {
    after: MvccLogCursor,
    end: MvccLogCursor,
    sha256: [u8; 32],
    bytes: Vec<u8>,
}

fn checkpoint(conn: &Connection, path: &Path) -> Result<(Checkpoint, Vec<u8>)> {
    Ok(conn.with_mvcc_replication_snapshot(|cursor| {
        let bytes =
            fs::read(path).map_err(|e| turso::core::LimboError::InternalError(e.to_string()))?;
        Ok((
            Checkpoint {
                cursor: cursor.clone(),
                sha256: Sha256::digest(&bytes).into(),
            },
            bytes,
        ))
    })?)
}

fn read_tail(conn: &Connection, after: &MvccLogCursor) -> Result<Tail> {
    match conn.read_mvcc_replication_log(after, MAX_TAIL)? {
        MvccLogRead::Batch { end, bytes } => Ok(Tail {
            after: after.clone(),
            end,
            sha256: Sha256::digest(&bytes).into(),
            bytes,
        }),
        MvccLogRead::SnapshotRequired => anyhow::bail!("unexpected change of generation"),
        MvccLogRead::LimitExceeded { required_bytes } => {
            anyhow::bail!("unexpected tail of {required_bytes} bytes")
        }
        other => anyhow::bail!("unexpected native log response: {other:?}"),
    }
}

fn restore(
    directory: &Path,
    snapshot: &Checkpoint,
    image: &[u8],
    tail: &[&Tail],
) -> Result<std::path::PathBuf> {
    ensure!(
        Sha256::digest(image).as_slice() == snapshot.sha256,
        "checkpoint digest mismatch"
    );
    let mut cursor = &snapshot.cursor;
    let mut log = cursor.header.to_vec();
    ensure!(
        cursor.offset == log.len() as u64,
        "checkpoint must start a log generation"
    );
    for chunk in tail {
        ensure!(
            cursor == &chunk.after
                && cursor.header == chunk.end.header
                && cursor.checkpoint_txid == chunk.end.checkpoint_txid,
            "tail has the wrong predecessor"
        );
        ensure!(
            Sha256::digest(&chunk.bytes).as_slice() == chunk.sha256,
            "tail digest mismatch"
        );
        log.extend_from_slice(&chunk.bytes);
        ensure!(chunk.end.offset == log.len() as u64, "tail length mismatch");
        cursor = &chunk.end;
    }
    fs::create_dir(directory)?;
    let path = directory.join("orders.db");
    fs::write(&path, image)?;
    fs::write(directory.join("orders.db-log"), log)?;
    Ok(path)
}

async fn open(path: &Path) -> Result<Database> {
    Ok(turso::local::open_for_replication(
        Builder::new_local(path.to_str().context("invalid test database path")?)
            .experimental_encryption(true)
            .with_encryption(EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: "3f".repeat(32),
            }),
    )
    .await?)
}

async fn writer(db: &Database) -> Result<Connection> {
    let conn = db.connect()?;
    for setting in [
        "PRAGMA synchronous=FULL",
        "PRAGMA fullfsync=1",
        "PRAGMA mvcc_group_commit=ON",
        "PRAGMA mvcc_checkpoint_threshold=-1",
    ] {
        apply_pragma(&conn, setting).await?;
    }
    assert_eq!(scalar(&conn, "PRAGMA synchronous").await?, 2);
    assert_eq!(scalar(&conn, "PRAGMA mvcc_group_commit").await?, 1);
    #[cfg(target_vendor = "apple")]
    assert_eq!(scalar(&conn, "PRAGMA fullfsync").await?, 1);
    Ok(conn)
}

async fn apply_pragma(conn: &Connection, sql: &str) -> Result<()> {
    let mut rows = conn.query(sql, ()).await.with_context(|| sql.to_owned())?;
    while rows.next().await.with_context(|| sql.to_owned())?.is_some() {}
    Ok(())
}

async fn scalar(conn: &Connection, sql: &str) -> Result<i64> {
    let mut rows = conn.query(sql, ()).await?;
    let value = rows.next().await?.context("expected one row")?.get(0)?;
    assert!(rows.next().await?.is_none());
    Ok(value)
}

async fn insert(conn: &Connection, id: i64) -> Result<()> {
    assert_eq!(
        conn.execute(
            "INSERT INTO orders(id, note) VALUES (?, ?)",
            turso::params![id, ORDER_NOTE],
        )
        .await?,
        1
    );
    Ok(())
}

async fn concurrent_order(db: Database, id: i64, ready: Arc<tokio::sync::Barrier>) -> Result<()> {
    let conn = writer(&db).await?;
    conn.execute("BEGIN CONCURRENT", ()).await?;
    insert(&conn, id).await?;
    ready.wait().await;
    conn.execute("COMMIT", ()).await?;
    Ok(())
}

async fn verify(path: &Path, ids: &[i64], user_version: i64, index: bool) -> Result<()> {
    let db = open(path).await?;
    let conn = writer(&db).await?;
    let mut rows = conn
        .query("SELECT id, note FROM orders ORDER BY id", ())
        .await?;
    for expected in ids {
        let row = rows.next().await?.context("missing acknowledged order")?;
        assert_eq!(row.get::<i64>(0)?, *expected);
        assert_eq!(row.get::<String>(1)?, ORDER_NOTE);
    }
    assert!(rows.next().await?.is_none(), "unexpected order");
    assert_eq!(scalar(&conn, "PRAGMA user_version").await?, user_version);
    assert_eq!(
        scalar(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='by_note'"
        )
        .await?,
        i64::from(index),
    );
    Ok(())
}

async fn seed_checkpoint(primary: &Path) -> Result<(Database, Connection, Checkpoint, Vec<u8>)> {
    let database = open(primary).await?;
    let setup = database.connect()?;
    apply_pragma(&setup, "PRAGMA fullfsync=1").await?;
    apply_pragma(&setup, "PRAGMA journal_mode=mvcc").await?;
    let conn = writer(&database).await?;
    conn.execute(
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, note TEXT NOT NULL)",
        (),
    )
    .await?;
    insert(&conn, 1).await?;
    apply_pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
    let (base, image) = checkpoint(&conn, primary)?;
    Ok((database, conn, base, image))
}

#[tokio::test]
async fn first_write_after_restoring_a_header_only_checkpoint_is_exportable() -> Result<()> {
    let disks = tempfile::tempdir()?;
    let primary = disks.path().join("primary.db");
    let (database, conn, base, image) = seed_checkpoint(&primary).await?;
    drop((conn, database));

    // An empty restored generation is already a valid database. Its first
    // commit after reopen must still be exportable from the captured cursor.
    let base_only = restore(&disks.path().join("base-only"), &base, &image, &[])?;
    {
        let reopened = open(&base_only).await?;
        let owner = writer(&reopened).await?;
        assert_eq!(scalar(&owner, "SELECT count(*) FROM orders").await?, 1);
        let tip = read_tail(&owner, &base.cursor)?;
        assert_eq!(tip.end, base.cursor);
        assert!(tip.bytes.is_empty());
        insert(&owner, 42).await?;
        let suffix = read_tail(&owner, &base.cursor)?;
        assert!(!suffix.bytes.is_empty());
        let replayed = restore(
            &disks.path().join("base-only-replay"),
            &base,
            &image,
            &[&suffix],
        )?;
        verify(&replayed, &[1, 42], 0, false).await?;
    }

    Ok(())
}

#[tokio::test]
#[ignore = "subprocess for encrypted_checkpoint_and_durable_tail_survive_rotation_and_restart"]
async fn exit_after_native_acknowledgment() -> Result<()> {
    let path = std::env::var_os("LIMEBASE_NATIVE_TEST_DB").context("missing child database")?;
    let db = open(Path::new(&path)).await?;
    let conn = writer(&db).await?;
    conn.execute("BEGIN CONCURRENT", ()).await?;
    insert(&conn, 6).await?;
    conn.execute("COMMIT", ()).await?;
    // Skip all database destructors as soon as the caller has its acknowledgment.
    std::process::exit(73)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_checkpoint_and_durable_tail_survive_rotation_and_restart() -> Result<()> {
    let disks = tempfile::tempdir()?;
    let primary = disks.path().join("primary.db");
    let (database, conn, base, image) = seed_checkpoint(&primary).await?;
    assert!(
        !image
            .windows(ORDER_NOTE.len())
            .any(|p| p == ORDER_NOTE.as_bytes())
    );

    conn.execute("BEGIN CONCURRENT", ()).await?;
    insert(&conn, 999).await?;
    conn.execute("ROLLBACK", ()).await?;
    let after_rollback = read_tail(&conn, &base.cursor)?;
    assert!(after_rollback.bytes.is_empty());
    assert_eq!(after_rollback.end, base.cursor);

    conn.execute("BEGIN CONCURRENT", ()).await?;
    insert(&conn, 2).await?;
    insert(&conn, 3).await?;
    conn.execute("COMMIT", ()).await?;
    let first = read_tail(&conn, &base.cursor)?;
    assert!(!first.bytes.is_empty());
    assert!(
        !first
            .bytes
            .windows(ORDER_NOTE.len())
            .any(|p| p == ORDER_NOTE.as_bytes())
    );
    assert!(matches!(
        conn.read_mvcc_replication_log(&base.cursor, first.bytes.len()-1)?,
        MvccLogRead::LimitExceeded { required_bytes } if required_bytes == first.bytes.len() as u64
    ));

    conn.execute("CREATE INDEX by_note ON orders(note)", ())
        .await?;
    apply_pragma(&conn, "PRAGMA user_version=71").await?;
    let second = read_tail(&conn, &first.end)?;
    assert!(!second.bytes.is_empty());
    match conn.read_mvcc_replication_log(&base.cursor, first.bytes.len())? {
        MvccLogRead::Batch { end, bytes } => {
            assert_eq!(end, first.end);
            assert_eq!(bytes, first.bytes);
        }
        _ => anyhow::bail!("a whole transaction fit the read limit"),
    }
    let caught_up = read_tail(&conn, &second.end)?;
    assert!(caught_up.bytes.is_empty());
    assert_eq!(caught_up.end, second.end);
    let mut wrong_predecessor = first.end.clone();
    wrong_predecessor.crc32c ^= 1;
    assert!(matches!(
        conn.read_mvcc_replication_log(&wrong_predecessor, MAX_TAIL)?,
        MvccLogRead::SnapshotRequired
    ));
    let mut wrong_checkpoint = base.cursor.clone();
    wrong_checkpoint.checkpoint_txid += 1;
    assert!(matches!(
        conn.read_mvcc_replication_log(&wrong_checkpoint, MAX_TAIL)?,
        MvccLogRead::SnapshotRequired
    ));

    let target = disks.path().join("replica");
    let torn = Tail {
        after: first.after.clone(),
        end: first.end.clone(),
        sha256: first.sha256,
        bytes: first.bytes[..first.bytes.len() - 1].to_vec(),
    };
    assert!(restore(&target, &base, &image, &[&torn]).is_err());
    assert!(restore(&target, &base, &image, &[&second]).is_err());
    assert!(restore(&target, &base, &image, &[&first, &first]).is_err());
    assert!(!target.exists());
    let replica = restore(&target, &base, &image, &[&first, &second])?;
    verify(&replica, &[1, 2, 3], 71, true).await?;

    apply_pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
    let (new_base, new_image) = checkpoint(&conn, &primary)?;
    assert!(matches!(
        conn.read_mvcc_replication_log(&second.end, MAX_TAIL)?,
        MvccLogRead::SnapshotRequired
    ));
    let ready = Arc::new(tokio::sync::Barrier::new(2));
    let a = tokio::spawn(concurrent_order(database.clone(), 4, ready.clone()));
    let b = tokio::spawn(concurrent_order(database.clone(), 5, ready));
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::try_join!(a, b)
    })
    .await??;
    a?;
    b?;
    let third = read_tail(&conn, &new_base.cursor)?;
    let replacement = disks.path().join("replacement");
    assert!(restore(&replacement, &base, &image, &[&third]).is_err());
    assert!(restore(&replacement, &new_base, &image, &[&third]).is_err());
    assert!(!replacement.exists());
    let replacement = restore(&replacement, &new_base, &new_image, &[&third])?;
    verify(&replacement, &[1, 2, 3, 4, 5], 71, true).await?;
    drop((conn, database));
    let exit = std::process::Command::new(std::env::current_exe()?)
        .args(["--ignored", "--exact", "exit_after_native_acknowledgment"])
        .env("LIMEBASE_NATIVE_TEST_DB", &primary)
        .status()?;
    assert_eq!(exit.code(), Some(73));
    verify(&primary, &[1, 2, 3, 4, 5, 6], 71, true).await?;
    Ok(())
}
