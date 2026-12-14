#[cfg(not(target_arch = "wasm32"))]
mod kv;
#[cfg(not(target_arch = "wasm32"))]
mod paged;
mod recovery;
#[cfg(feature = "s3")]
mod s3_faults;

use super::*;
#[cfg(feature = "s3")]
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStoreExt, local::LocalFileSystem, memory::InMemory};
use std::process::Command;

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn test_key() -> [u8; 32] {
    let parts = [
        uuid::Uuid::new_v4().into_bytes(),
        uuid::Uuid::new_v4().into_bytes(),
    ];
    parts.as_flattened().try_into().unwrap()
}

const KEY: [u8; 32] = [0x5a; 32];

#[cfg(all(not(target_arch = "wasm32"), any(feature = "http", feature = "s3")))]
pub(crate) async fn wait_for_writer_release(writer: &std::sync::Weak<mvcc::Writer>) {
    // A commit reply can arrive before its publication worker drops the writer.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while writer.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("idle writer remained in use after publication");
}

#[cfg(feature = "s3")]
fn s3_test_builder() -> AmazonS3Builder {
    use object_store::aws::AmazonS3ConfigKey as Key;
    let mut builder = AmazonS3Builder::new();
    for (name, key) in [
        ("LIMEBASE_STORAGE_BUCKET", Key::Bucket),
        ("LIMEBASE_STORAGE_REGION", Key::Region),
        ("LIMEBASE_STORAGE_ENDPOINT", Key::Endpoint),
        ("LIMEBASE_STORAGE_ACCESS_KEY_ID", Key::AccessKeyId),
        ("LIMEBASE_STORAGE_SECRET_ACCESS_KEY", Key::SecretAccessKey),
        ("LIMEBASE_STORAGE_SESSION_TOKEN", Key::Token),
        (
            "LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST",
            Key::VirtualHostedStyleRequest,
        ),
        (
            "LIMEBASE_STORAGE_ALLOW_HTTP",
            Key::Client(object_store::ClientConfigKey::AllowHttp),
        ),
    ] {
        if let Ok(value) = std::env::var(name) {
            builder = builder.with_config(key, value);
        }
    }
    builder
}

#[cfg(feature = "s3")]
fn s3_test_prefix() -> Path {
    let root = std::env::var("LIMEBASE_S3_TEST_PREFIX").unwrap_or_default();
    Path::from(root)
        .join("limebase-tests")
        .join(Uuid::new_v4().to_string())
}

fn database(store: Arc<dyn ObjectStore>) -> Database {
    Database::new(store, Path::from("orders"), KEY)
}

async fn balance(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT balance FROM accounts", ()).await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

async fn seed(db: &Database) -> Result<Receipt> {
    seed_accounts(db, false).await
}

async fn seed_accounts(db: &Database, padded: bool) -> Result<Receipt> {
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE accounts(balance INTEGER, name TEXT)", ())
        .await?;
    tx.execute(
        "INSERT INTO accounts VALUES (10, ?)",
        ["private-account-name"],
    )
    .await?;
    if padded {
        tx.execute(
            "CREATE TABLE padding AS SELECT zeroblob(1048576) AS body",
            (),
        )
        .await?;
    }
    tx.commit().await
}

#[tokio::test]
async fn round_trip_rollback_and_key() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let first = seed(&db).await?;
    let image = store
        .get(&db.prefix.clone().join("images").join(first.id.to_string()))
        .await?
        .bytes()
        .await?;
    assert!(
        !image
            .windows(b"private-account-name".len())
            .any(|w| w == b"private-account-name")
    );

    let tx = db.begin().await?;
    tx.execute("UPDATE accounts SET balance = 0", ()).await?;
    assert_eq!(balance(&db).await?, 10);
    tx.rollback().await?;
    assert!(
        db.execute("UPDATE missing_table SET x = 0", ())
            .await
            .is_err()
    );
    assert_eq!(db.receipt_at(2).await?, None);

    let receipt = db
        .execute("UPDATE accounts SET balance = balance + ?", [5])
        .await?;
    assert_eq!(receipt.revision, 2);
    let reopened = database(store.clone());
    assert_eq!(balance(&reopened).await?, 15);
    assert_eq!(reopened.receipt_at(2).await?, Some(receipt));
    let wrong_key = Database::new(store, db.prefix.clone(), [0; 32]);
    assert!(balance(&wrong_key).await.is_err());
    Ok(())
}

#[tokio::test]
async fn cancelled_slot_put_wakes_the_replica_for_that_revision() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = database(store.clone());
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE docs(id INTEGER)", ()).await?;
    let revision = tx.receipt().revision;
    let prepared = tx.prepare().await?;
    let publications = db.subscribe_publications();
    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(60));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), prepared.publish())
            .await
            .is_err()
    );
    assert!(publications.has_changed().unwrap());
    assert_eq!(db.attempted_revision(), revision);
    Ok(())
}

#[tokio::test]
async fn repeating_publication_recovers_the_same_receipt() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    let blob = vec![42_u8; 1024 * 1024 + 17];
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE docs(body BLOB)", ()).await?;
    tx.execute("INSERT INTO docs VALUES (?)", [blob.clone()])
        .await?;
    let receipt = tx.receipt();
    let prepared = tx.prepare().await?;
    assert_eq!(prepared.publish().await?, receipt);
    assert_eq!(prepared.publish().await?, receipt);
    assert_eq!(db.receipt_at(2).await?, None);
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT body FROM docs", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<Vec<u8>>(0)?, blob);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_payload_at_receipt_key_prevents_publication() -> Result<()> {
    for paged in [false, true] {
        let store = Arc::new(InMemory::new());
        let db = database(store.clone());
        let db = if paged {
            db.with_paged_checkpoints()
        } else {
            db
        };
        seed_accounts(&db, paged).await?;
        let tx = db.begin().await?;
        tx.execute("UPDATE accounts SET balance = 42", ()).await?;
        if paged {
            // Exercise an external patch large enough to have its own bucket key.
            tx.execute(
                "INSERT INTO padding VALUES(randomblob(?))",
                [storage::Record::OBJECT_INLINE_BYTES as i64 + 4096],
            )
            .await?;
        }
        let receipt = tx.receipt();
        let dir = if paged { "patches" } else { "images" };
        let path = db.prefix.clone().join(dir).join(receipt.id.to_string());
        store
            .put(&path, b"different bytes".as_slice().into())
            .await?;
        assert!(matches!(tx.commit().await, Err(Error::Invalid(_))));
        assert_eq!(db.receipt_at(receipt.revision).await?, None);
        assert_eq!(balance(&db).await?, 10);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_updates_from_one_revision_have_one_winner() -> Result<()> {
    for paged in [false, true] {
        let db = database(Arc::new(InMemory::new()));
        let db = if paged {
            db.with_paged_checkpoints()
        } else {
            db
        };
        seed_accounts(&db, paged).await?;
        let a = db.begin().await?;
        let b = db.begin().await?;
        a.execute("UPDATE accounts SET balance = 20", ()).await?;
        b.execute("UPDATE accounts SET balance = 30", ()).await?;
        let (a, b) = tokio::join!(a.commit(), b.commit());
        let expected = match (a, b) {
            (Ok(_), Err(Error::Conflict(2))) => 20,
            (Err(Error::Conflict(2)), Ok(_)) => 30,
            other => panic!("unexpected outcomes: {other:?}"),
        };
        assert_eq!(balance(&db).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn damaged_or_missing_published_image_fails_recovery() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let receipt = seed(&db).await?;
    let path = db
        .prefix
        .clone()
        .join("images")
        .join(receipt.id.to_string());
    store.put(&path, vec![0; 512].into()).await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    store.delete(&path).await?;
    assert!(matches!(db.begin().await, Err(Error::Storage(_))));
    Ok(())
}

fn file_store(root: &std::path::Path) -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new_with_prefix(root).unwrap())
}

#[tokio::test]
async fn recovery_after_writer_process_loss() -> Result<()> {
    for mode in ["image", "patch"] {
        for (point, expected, published) in [("before", 10, false), ("after", 42, true)] {
            let bucket = tempfile::tempdir()?;
            let db = database(file_store(bucket.path()));
            if mode == "patch" {
                seed_accounts(&db.with_paged_checkpoints(), true).await?;
            } else {
                seed(&db).await?;
            }
            let cache = tempfile::tempdir()?;
            let status = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "tests::crashing_writer",
                    "--ignored",
                    "--nocapture",
                ])
                .env("LIMEBASE_TEST_BUCKET", bucket.path())
                .env("LIMEBASE_TEST_CRASH", point)
                .env("LIMEBASE_TEST_FORMAT", mode)
                .env("TMPDIR", cache.path())
                .status()?;
            assert_eq!(status.code(), Some(86));
            cache.close()?;
            let replacement = database(file_store(bucket.path()));
            assert_eq!(balance(&replacement).await?, expected);
            assert_eq!(replacement.receipt_at(2).await?.is_some(), published);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "child process of recovery_after_writer_process_loss"]
async fn crashing_writer() -> Result<()> {
    let root = std::env::var_os("LIMEBASE_TEST_BUCKET").expect("test bucket");
    let db = database(file_store(std::path::Path::new(&root)));
    let paged = std::env::var("LIMEBASE_TEST_FORMAT").as_deref() == Ok("patch");
    let db = if paged {
        db.with_paged_checkpoints()
    } else {
        db
    };
    let tx = db.begin().await?;
    tx.execute("UPDATE accounts SET balance = 42", ()).await?;
    let prepared = tx.prepare().await?;
    assert_eq!(prepared.record.is_patch(), paged);
    match std::env::var("LIMEBASE_TEST_CRASH").as_deref() {
        Ok("before") => {}
        Ok("after") => {
            prepared.publish().await?;
        }
        other => panic!("invalid crash point: {other:?}"),
    }
    std::process::exit(86);
}

#[cfg(feature = "s3")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_round_trip() -> Result<()> {
    for paged in [false, true] {
        let prefix = s3_test_prefix();
        let open = || -> Result<Database> {
            let store = s3_test_builder().build()?;
            let db = Database::new(Arc::new(store), prefix.clone(), KEY);
            Ok(if paged {
                db.with_paged_checkpoints()
            } else {
                db
            })
        };
        let receipt = seed_accounts(&open()?, paged).await?;
        let a = open()?.begin().await?;
        let b = open()?.begin().await?;
        a.execute("UPDATE accounts SET balance = 20", ()).await?;
        b.execute("UPDATE accounts SET balance = 30", ()).await?;
        let a = a.prepare().await?;
        let b = b.prepare().await?;
        let (a, b) = tokio::join!(a.publish(), b.publish());
        let (winner, expected) = match (a, b) {
            (Ok(winner), Err(Error::Conflict(2))) => (winner, 20),
            (Err(Error::Conflict(2)), Ok(winner)) => (winner, 30),
            other => panic!("unexpected outcomes: {other:?}"),
        };
        let replacement = open()?;
        let record = replacement.record(2).await?.unwrap();
        assert_eq!(record.is_patch(), paged);
        assert_eq!(replacement.receipt_at(1).await?, Some(receipt));
        assert_eq!(record.receipt, winner);
        assert_eq!(balance(&replacement).await?, expected);
    }
    Ok(())
}

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_paged_checkpoint() -> Result<()> {
    paged::paged_checkpoint_round_trip(Arc::new(s3_test_builder().build()?), s3_test_prefix()).await
}

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
#[tokio::test]
#[ignore = "writes and deletes synthetic losing uploads in a fresh test prefix"]
async fn s3_cluster_loss_and_cleanup() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let prefix = s3_test_prefix();
    let open = || -> Result<Database> {
        Ok(
            Database::new(Arc::new(s3_test_builder().build()?), prefix.clone(), KEY)
                .with_cleanup_tracking(),
        )
    };
    let fresh_replica = || {
        ReadReplica::open(Database::new(
            Arc::new(InMemory::new()),
            prefix.clone(),
            KEY,
        ))
    };
    let owner = open()?;
    seed(&owner).await?;
    let tx = owner.begin().await?;
    tx.execute("UPDATE accounts SET balance = 0", ()).await?;
    let losing = tx.prepare().await?;
    let tx = owner.begin_concurrent().await?;
    tx.execute("UPDATE accounts SET balance = balance + 1", ())
        .await?;
    tx.execute("UPDATE accounts SET balance = balance + 2", ())
        .await?;
    let receipt = tx.commit().await?;
    assert!(matches!(losing.publish().await, Err(Error::Conflict(_))));
    let mut replica = fresh_replica().await?;
    while let Some(change) = owner.change_after(replica.position()).await? {
        replica.apply_change(change).await?;
    }
    assert_eq!(replica.position(), Some(receipt));
    assert_eq!(balance(replica.database()).await?, 13);
    drop((replica, losing, owner));

    // The only surviving state is in the remote prefix. Start both nodes from scratch.
    let recovered = open()?;
    assert_eq!(balance(&recovered).await?, 13);
    assert_eq!(recovered.cleanup_uploads(false).await?.unreachable, 1);
    assert_eq!(recovered.cleanup_uploads(true).await?.unreachable, 1);
    let mut rebuilt = fresh_replica().await?;
    while let Some(change) = recovered.change_after(rebuilt.position()).await? {
        rebuilt.apply_change(change).await?;
    }
    assert_eq!(rebuilt.position(), Some(receipt));
    assert_eq!(balance(rebuilt.database()).await?, 13);
    assert_eq!(
        rebuilt.database().receipt_at(receipt.revision).await?,
        Some(receipt)
    );
    Ok(())
}
