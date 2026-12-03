use std::sync::Arc;

use object_store::memory::InMemory;
use tempfile::tempdir;

use super::*;

fn database(store: Arc<InMemory>) -> Database {
    Database::new(store, ObjectPath::from("tenants/main"), [21; 32])
}

fn stage_image(journal: &Journal<'_>, bytes: &[u8]) -> Result<Record> {
    let mut digests = Digests::default();
    for chunk in bytes.chunks(CHECKPOINT_RANGE as usize) {
        digests.update(chunk);
    }
    let mut record = new_record();
    digests.finish(journal.db, &mut record, bytes.len() as u64);
    fs::write(journal.dir.join(CIPHERTEXT), bytes)?;
    journal.save(MANIFEST, None, &record.encode()?)?;
    Ok(record)
}

#[tokio::test]
async fn losing_import_aborts_only_its_own_multipart_upload() -> Result<()> {
    let dir = tempdir()?;
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let journal = Journal {
        db: &db,
        dir: dir.path(),
    };
    let loser = stage_image(&journal, b"losing import")?;
    let path = loser.path(&db.prefix);
    let id = store.create_multipart(&path).await?;
    Upload {
        id: id.clone(),
        parts: Vec::new(),
    }
    .save(&journal, loser.receipt)?;
    let other = store.create_multipart(&path).await?;
    let winner = db.execute("CREATE TABLE winner(x)", ()).await?;
    let err = db
        .import_sqlite_resumable(Path::new("missing"), dir.path(), Some(store.as_ref()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict(1)));
    assert!(store.abort_multipart(&path, &id).await.is_err());
    store.abort_multipart(&path, &other).await?;
    assert_eq!(db.receipt_at(1).await?, Some(winner));
    Ok(())
}

#[tokio::test]
async fn mismatched_multipart_handle_cannot_publish_a_missing_image() -> Result<()> {
    let dir = tempdir()?;
    let db = database(Arc::new(InMemory::new()));
    let other = InMemory::new();
    let journal = Journal {
        db: &db,
        dir: dir.path(),
    };
    stage_image(&journal, &vec![71; 10 * 1024 * 1024 + 4096])?;
    let err = db
        .import_sqlite_resumable(Path::new("missing"), dir.path(), Some(&other))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Storage(object_store::Error::NotFound { .. })
    ));
    assert_eq!(db.receipt_at(1).await?, None);
    Ok(())
}

#[test]
fn partial_local_image_repairs_torn_data_and_rejects_damaged_staging() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::new_local(
        Arc::new(crate::open_local_store(dir.path())?),
        ObjectPath::default(),
        [21; 32],
    );
    let journal = Journal {
        db: &db,
        dir: dir.path(),
    };
    let bytes = vec![54; (3 * CHECKPOINT_RANGE + 4096) as usize];
    let record = stage_image(&journal, &bytes)?;
    let path = dir.path().join("object");
    let mut torn = bytes[..(2 * CHECKPOINT_RANGE + 9) as usize].to_vec();
    torn[CHECKPOINT_RANGE as usize] ^= 1;
    fs::write(&path, torn)?;
    Image::open(dir.path(), &record)?
        .install_local(&db.local_object(&"object".into())?.unwrap())?;
    assert_eq!(fs::read(&path)?, bytes);

    File::options()
        .write(true)
        .open(dir.path().join(CIPHERTEXT))?
        .write_all(b"bad")?;
    let err = Image::open(dir.path(), &record)?
        .install_local(&db.local_object(&"other".into())?.unwrap())
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));
    Ok(())
}

#[cfg(unix)]
#[test]
fn import_journal_rejects_links_to_unrelated_files() -> Result<()> {
    let dir = tempdir()?;
    let db = database(Arc::new(InMemory::new()));
    let journal = Journal {
        db: &db,
        dir: dir.path(),
    };
    let victim = dir.path().join("user-file");
    fs::write(&victim, b"preserve")?;
    fs::hard_link(&victim, dir.path().join("import-journal.next"))?;
    assert!(journal.save(MANIFEST, None, b"new").is_err());
    std::os::unix::fs::symlink(&victim, dir.path().join(MANIFEST))?;
    assert!(journal.read(MANIFEST, None).is_err());
    assert_eq!(fs::read(victim)?, b"preserve");
    Ok(())
}
