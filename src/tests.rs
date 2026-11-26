use super::*;
use object_store::{aws::AmazonS3Builder, local::LocalFileSystem, memory::InMemory};
use std::process::Command;

const KEY: [u8; 32] = [0x5a; 32];

fn database(store: Arc<dyn ObjectStore>) -> Database {
    Database::new(store, Path::from("orders"), KEY)
}

async fn balance(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT balance FROM accounts", ()).await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

async fn seed(db: &Database) -> Result<Receipt> {
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE accounts(balance INTEGER, name TEXT)", ())
        .await?;
    tx.execute(
        "INSERT INTO accounts VALUES (10, ?)",
        ["private-account-name"],
    )
    .await?;
    tx.commit().await
}

#[tokio::test]
async fn round_trip_rollback_and_key() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let first = seed(&db).await?;
    let image = store.get(&db.image_path(first.id)).await?.bytes().await?;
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

#[tokio::test]
async fn concurrent_updates_from_one_revision_have_one_winner() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    seed(&db).await?;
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
    Ok(())
}

#[tokio::test]
async fn damaged_or_missing_published_image_fails_recovery() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let receipt = seed(&db).await?;
    let path = db.image_path(receipt.id);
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
    for (point, expected, published) in [("before", 10, false), ("after", 42, true)] {
        let bucket = tempfile::tempdir()?;
        seed(&database(file_store(bucket.path()))).await?;
        let cache = tempfile::tempdir()?;
        let status = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "tests::crashing_writer",
                "--ignored",
                "--nocapture",
            ])
            .env("CLIONE_TEST_BUCKET", bucket.path())
            .env("CLIONE_TEST_CRASH", point)
            .env("TMPDIR", cache.path())
            .status()?;
        assert_eq!(status.code(), Some(86));
        cache.close()?;
        let replacement = database(file_store(bucket.path()));
        assert_eq!(balance(&replacement).await?, expected);
        assert_eq!(replacement.receipt_at(2).await?.is_some(), published);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "child process of recovery_after_writer_process_loss"]
async fn crashing_writer() -> Result<()> {
    let root = std::env::var_os("CLIONE_TEST_BUCKET").expect("test bucket");
    let db = database(file_store(std::path::Path::new(&root)));
    let tx = db.begin().await?;
    tx.execute("UPDATE accounts SET balance = 42", ()).await?;
    let prepared = tx.prepare().await?;
    match std::env::var("CLIONE_TEST_CRASH").as_deref() {
        Ok("before") => {}
        Ok("after") => {
            prepared.publish().await?;
        }
        other => panic!("invalid crash point: {other:?}"),
    }
    std::process::exit(86);
}

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_round_trip() -> Result<()> {
    let prefix = Path::from("clionedb-tests").child(Uuid::new_v4().to_string());
    let open = || -> Result<Database> {
        let store = AmazonS3Builder::from_env().build()?;
        Ok(Database::new(Arc::new(store), prefix.clone(), KEY))
    };
    let db = open()?;
    let receipt = seed(&db).await?;
    let a = db.begin().await?;
    let b = db.begin().await?;
    a.execute("UPDATE accounts SET balance = 20", ()).await?;
    b.execute("UPDATE accounts SET balance = 30", ()).await?;
    a.commit().await?;
    assert!(matches!(b.commit().await, Err(Error::Conflict(2))));
    drop(db);
    let replacement = open()?;
    assert_eq!(replacement.receipt_at(1).await?, Some(receipt));
    assert_eq!(balance(&replacement).await?, 20);
    Ok(())
}
