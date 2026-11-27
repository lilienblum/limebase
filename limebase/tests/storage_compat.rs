use std::sync::Arc;

use base64::prelude::{BASE64_STANDARD, Engine as _};
use limebase::{Database, Error};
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
    record["format"] = 99.into();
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

#[tokio::test]
async fn frozen_mixed_history_reopens_and_extends() -> Result<(), Box<dyn std::error::Error>> {
    const WAL_RECORD: &[u8] = include_bytes!("fixtures/msgpack/notes/commits/00000000000000000002");
    const WAL_PATH: &str = "notes/wal/ff0f960c-334c-472d-8572-7121b9af4716";
    const WAL: &[u8] =
        include_bytes!("fixtures/format-2/notes/wal/ff0f960c-334c-472d-8572-7121b9af4716");
    let objects = [
        (RECORD_PATH, RECORD),
        (IMAGE_PATH, IMAGE),
        ("notes/commits/00000000000000000002", WAL_RECORD),
        (WAL_PATH, WAL),
    ];
    let store = Arc::new(InMemory::new());
    for (path, bytes) in objects {
        store.put(&Path::from(path), bytes.into()).await?;
    }
    let open = |key| Database::new(store.clone(), Path::from("notes"), key);
    let db = open([0x42; 32]);
    let tx = db.begin().await?;
    let mut rows = tx
        .query("SELECT body FROM notes ORDER BY rowid", ())
        .await?;
    assert_eq!(
        rows.next().await?.unwrap().get::<String>(0)?,
        "written by v0"
    );
    assert_eq!(
        rows.next().await?.unwrap().get::<String>(0)?,
        "written by WAL"
    );
    drop(rows);
    tx.execute("INSERT INTO notes VALUES ('still readable')", ())
        .await?;
    tx.commit().await?;
    // Decode the independently named WAL fields without Limebase's domain decoder.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Published {
        #[prost(uint32, tag = "1")]
        format: u32,
        #[prost(bytes, tag = "3")]
        sha256: Vec<u8>,
        #[prost(message, optional, tag = "5")]
        wal: Option<Wal>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Wal {
        #[prost(uint64, optional, tag = "2")]
        offset: Option<u64>,
    }
    let third: Published = prost::Message::decode(
        store
            .get(&Path::from("notes/commits/00000000000000000003"))
            .await?
            .bytes()
            .await?,
    )?;
    assert_eq!(third.format, 2);
    assert_eq!(third.sha256.len(), 32);
    assert_eq!(third.wal.unwrap().offset, Some(WAL.len() as u64));
    let reopened = open([0x42; 32]);
    let tx = reopened.begin().await?;
    assert_eq!(
        tx.query("SELECT count(*) FROM notes", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        3
    );
    for (path, bytes) in objects {
        assert_eq!(
            store.get(&Path::from(path)).await?.bytes().await?.as_ref(),
            bytes
        );
    }
    let wrong = open([0; 32]);
    let result = async {
        let tx = wrong.begin().await?;
        let mut rows = tx.query("SELECT * FROM notes", ()).await?;
        rows.next().await
    }
    .await;
    assert!(result.is_err());
    Ok(())
}

// Interpret the public object layout without limebase's Record, History or
// MemoryIO. Native Turso opens the reconstructed files on a fresh filesystem.
#[tokio::test]
async fn canonical_format_2_restores_at_every_revision() -> Result<(), Box<dyn std::error::Error>> {
    use object_store::local::LocalFileSystem;
    use sha2::{Digest, Sha256};
    use std::{fs, path::PathBuf};

    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/format-2/checkpoints-and-wal");
    let store = LocalFileSystem::new_with_prefix(&fixture)?;
    let db = Database::new(Arc::new(store), Path::default(), [0x42; 32]);
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT body FROM notes ORDER BY id", ()).await?;
    for body in ["second WAL segment", "first WAL segment"] {
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, body);
    }
    assert!(rows.next().await?.is_none());

    let mut checkpoint = Vec::new();
    let mut wal = Vec::new();
    let mut parent = serde_json::Value::Null;
    for (i, expected) in [
        vec!["checkpoint"],
        vec!["checkpoint", "first WAL segment"],
        vec!["second WAL segment", "first WAL segment"],
    ]
    .into_iter()
    .enumerate()
    {
        let revision = i + 1;
        let record: serde_json::Value = serde_json::from_slice(&fs::read(
            fixture.join("commits").join(format!("{revision:020}")),
        )?)?;
        assert_eq!(record["format"], 2);
        assert_eq!(record["receipt"]["revision"], revision);
        let id = record["receipt"]["id"].as_str().unwrap();
        let payload = &record["payload"];
        let directory = match payload["kind"].as_str() {
            Some("checkpoint") if revision == 1 => "images",
            Some("wal") if revision > 1 => "wal",
            kind => panic!("unexpected fixture payload {kind:?}"),
        };
        let bytes = fs::read(fixture.join(directory).join(id))?;
        assert_eq!(
            record["sha256"],
            BASE64_STANDARD.encode(Sha256::digest(&bytes))
        );
        if revision == 1 {
            checkpoint = bytes;
        } else {
            assert_eq!(payload["parent"], parent);
            assert_eq!(payload["offset"], wal.len());
            wal.extend_from_slice(&bytes);
        }
        parent = record["receipt"].clone();

        let dir = tempfile::tempdir()?;
        let main = dir.path().join("recovered.db");
        fs::write(&main, &checkpoint)?;
        if !wal.is_empty() {
            fs::write(dir.path().join("recovered.db-wal"), &wal)?;
        }
        let db = turso::Builder::new_local(main.to_str().unwrap())
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: "42".repeat(32),
            })
            .build()
            .await?;
        let conn = db.connect()?;
        let mut rows = conn.query("SELECT body FROM notes ORDER BY id", ()).await?;
        for body in expected {
            assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, body);
        }
        assert!(rows.next().await?.is_none());
    }
    Ok(())
}
