use std::sync::Arc;

use clionedb::{Database, Error};
use object_store::{ObjectStore, memory::InMemory, path::Path};

const RECORD: &[u8] = include_bytes!("fixtures/format-1/notes/commits/00000000000000000001");
const IMAGE: &[u8] =
    include_bytes!("fixtures/format-1/notes/images/0dab19b5-1b06-4217-8603-964d051359c7");
const RECORD_PATH: &str = "notes/commits/00000000000000000001";
const IMAGE_PATH: &str = "notes/images/0dab19b5-1b06-4217-8603-964d051359c7";

#[tokio::test]
async fn append_preserves_objects_from_761053f() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    store.put(&Path::from(RECORD_PATH), RECORD.into()).await?;
    store.put(&Path::from(IMAGE_PATH), IMAGE.into()).await?;
    let db = Database::new(store.clone(), Path::from("notes"), [0x42; 32]);
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT body FROM notes", ()).await?;
    assert_eq!(
        rows.next().await?.unwrap().get::<String>(0)?,
        "written by v0"
    );
    drop(rows);
    tx.execute("INSERT INTO notes VALUES (?)", ["new client"])
        .await?;
    assert_eq!(tx.commit().await?.revision, 2);
    let tx = db.begin().await?;
    assert_eq!(
        tx.query("SELECT count(*) FROM notes", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        2
    );
    for (path, bytes) in [(RECORD_PATH, RECORD), (IMAGE_PATH, IMAGE)] {
        assert_eq!(
            store.get(&Path::from(path)).await?.bytes().await?.as_ref(),
            bytes
        );
    }
    Ok(())
}

#[tokio::test]
async fn future_format_stops_existing_writers() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let mut record = serde_json::from_slice::<serde_json::Value>(RECORD)?;
    record["format"] = 2.into();
    store
        .put(
            &Path::from(RECORD_PATH),
            serde_json::to_vec(&record)?.into(),
        )
        .await?;
    let db = Database::new(store, Path::from("notes"), [0x42; 32]);
    assert!(matches!(
        db.execute("CREATE TABLE t (id INT)", ()).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(db.receipt_at(2).await?, None);
    Ok(())
}
