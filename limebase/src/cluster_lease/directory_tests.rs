use std::collections::BTreeMap;

use super::*;
use futures_util::TryStreamExt;
use object_store::{local::LocalFileSystem, memory::InMemory};

fn election(db: &Database, node: &str) -> Result<ClusterElection> {
    ClusterElection::new(
        db,
        Path::from("deployment"),
        node.into(),
        Duration::from_secs(30),
    )
}

fn members() -> BTreeMap<Uuid, ClusterMember> {
    BTreeMap::from([(
        Uuid::new_v4(),
        ClusterMember {
            voter: true,
            address: Some("https://one.example/sql/".into()),
        },
    )])
}

async fn contend(db: Database) -> Result<()> {
    let mut owner = election(&db, "https://one.example/sql/")?;
    let mut follower = election(&db, "https://two.example/follower/")?;
    let grant = owner.tick(true).await?.leadership.unwrap();
    // An initial lease can acquire its first directory without changing terms.
    let bytes = db.store.get(&owner.store.path).await?.bytes().await?;
    assert_eq!(Lease::decode(&bytes)?.directory, None);
    let roster = members();
    let original = *roster.first_key_value().unwrap().0;
    let first = grant.update_directory(None, roster.clone()).await?;
    assert_eq!(first.version.revision, 1);
    assert_eq!(first.members, roster);
    assert_eq!(follower.tick(false).await?.directory.unwrap(), first);

    // The owner's renewal held the old lease. It loses its CAS, reconciles the
    // pointer, and retains leadership. Its next renewal preserves the pointer.
    for _ in 0..2 {
        let sample = owner.tick(false).await?;
        assert_eq!(sample.directory.unwrap(), first);
        assert_eq!(sample.leadership.unwrap().epoch(), grant.epoch());
    }
    let retained = ClusterMember {
        address: None,
        voter: true,
    };
    let learner = ClusterMember {
        address: Some(follower.node.clone()),
        voter: false,
    };
    let replacement = BTreeMap::from([(original, retained), (Uuid::new_v4(), learner)]);
    let expected = Some(first.version);
    // Changing routes and retaining a voter's tombstone races a vote that was
    // collected under the previous directory. The vote cannot replace the term.
    let attempt = follower
        .replace_unreachable_at(grant.epoch(), expected, async {
            grant
                .update_directory(expected, replacement.clone())
                .await
                .unwrap();
            true
        })
        .await?;
    assert!(attempt.leadership.is_none());
    let second = attempt.directory.unwrap();
    assert_eq!(second.version.revision, 2);
    assert_eq!(second.members, replacement);
    assert_eq!(attempt.epoch, Some(grant.epoch()));
    let stale = follower
        .replace_unreachable_at(grant.epoch(), expected, async {
            panic!("the old quorum cannot be consulted")
        })
        .await?;
    assert!(stale.leadership.is_none());
    assert!(matches!(
        grant.update_directory(expected, roster.clone()).await,
        Err(Error::Conflict(2))
    ));
    let next = follower
        .replace_unreachable_at(grant.epoch(), Some(second.version), async { true })
        .await?;
    assert_eq!(next.directory.unwrap(), second);
    assert!(next.leadership.is_some());
    assert!(matches!(
        grant.update_directory(Some(second.version), roster).await,
        Err(Error::Fenced { .. })
    ));
    let fresh = election(&db, "restart")?.tick(false).await?;
    assert_eq!(fresh.directory.unwrap(), second);
    Ok(())
}

#[tokio::test]
async fn membership_and_term_share_the_object_store_cas() -> Result<()> {
    contend(Database::new(
        Arc::new(InMemory::new()),
        Path::from("test"),
        [42; 32],
    ))
    .await
}

#[tokio::test]
async fn membership_and_term_share_the_filesystem_cas() -> Result<()> {
    let dir = tempfile::tempdir()?;
    contend(Database::new_local(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
        Path::from("test"),
        [42; 32],
    ))
    .await
}

#[tokio::test]
async fn aborted_snapshot_is_invisible_and_does_not_occupy_the_next_revision() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::new_local(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
        Path::from("test"),
        [42; 32],
    );
    let mut owner = election(&db, "owner")?;
    let grant = owner.tick(true).await?.leadership.unwrap();
    let lock = std::fs::File::create(dir.path().join("deployment/cluster/v2/lease.lock"))?;
    lock.lock()?;
    assert!(grant.update_directory(None, members()).await.is_err());
    assert!(
        election(&db, "follower")?
            .tick(false)
            .await?
            .directory
            .is_none()
    );
    let list = || {
        db.store
            .list(Some(&owner.store.directories))
            .try_collect::<Vec<_>>()
    };
    let orphan = list().await?;
    assert_eq!(orphan.len(), 1);
    drop(lock);

    let a = members();
    let b = members();
    let (first, second) = tokio::join!(
        grant.update_directory(None, a),
        grant.update_directory(None, b)
    );
    let published = match (first, second) {
        (Ok(dir), Err(err)) | (Err(err), Ok(dir)) => {
            // The loser's bounded retries may encounter the winner's local
            // lock before its rename or see the already committed revision.
            assert!(matches!(
                err,
                Error::Conflict(1) | Error::Storage(object_store::Error::Precondition { .. })
            ));
            dir
        }
        pair => panic!("expected one successful publication: {pair:?}"),
    };
    assert_eq!(published.version.revision, 1);
    assert_ne!(
        orphan[0].location,
        owner
            .store
            .directories
            .child(published.version.id.to_string())
    );
    assert_eq!(
        election(&db, "follower")?
            .tick(false)
            .await?
            .directory
            .unwrap(),
        published
    );
    Ok(())
}

#[tokio::test]
async fn corrupt_or_missing_pointer_target_blocks_campaign_until_restored() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), Path::from("test"), [42; 32]);
    let mut owner = election(&db, "owner")?;
    let grant = owner.tick(true).await?.leadership.unwrap();
    let directory = grant.update_directory(None, members()).await?;
    let key = owner
        .store
        .directories
        .child(directory.version.id.to_string());
    let original = db.store.get(&key).await?.bytes().await?;
    let mut follower = election(&db, "follower")?;
    let mut wrong_version = (*directory).clone();
    wrong_version.version.id = Uuid::new_v4();
    db.store
        .put(&key, wire::encode_directory(&wrong_version).into())
        .await?;
    assert!(matches!(follower.tick(true).await, Err(Error::Invalid(_))));
    db.store.delete(&key).await?;
    assert!(follower.tick(true).await.is_err());
    db.store.put(&key, original.into()).await?;
    let sample = follower.tick(true).await?;
    assert_eq!(sample.directory.unwrap(), directory);
    assert!(sample.leadership.is_none());
    Ok(())
}

#[tokio::test]
async fn malformed_directory_cannot_enter_the_lease() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), Path::from("test"), [42; 32]);
    let mut owner = election(&db, "owner")?;
    let grant = owner.tick(true).await?.leadership.unwrap();
    for bad in [
        "file:///tmp/",
        "http://u:p@example.com/",
        "http://example.com/path?q=x",
        "http://example.com/#foo",
        "http://example.com/path",
        "https://example.com/a/../b/",
    ] {
        let mut invalid = members();
        invalid.values_mut().next().unwrap().address = Some(bad.to_string());
        assert!(matches!(
            grant.update_directory(None, invalid).await,
            Err(Error::Invalid(_))
        ));
    }
    let mut duplicate = members();
    duplicate.insert(Uuid::new_v4(), duplicate.values().next().unwrap().clone());
    assert!(matches!(
        grant.update_directory(None, duplicate).await,
        Err(Error::Invalid(_))
    ));
    let no_voters = BTreeMap::from([(
        Uuid::new_v4(),
        ClusterMember {
            address: None,
            voter: false,
        },
    )]);
    assert!(matches!(
        grant.update_directory(None, no_voters).await,
        Err(Error::Invalid(_))
    ));
    assert!(owner.tick(false).await?.directory.is_none());
    Ok(())
}

#[test]
fn decoding_rejects_duplicate_ids_and_oversized_membership() {
    let id = Uuid::new_v4();
    let member = r#"{"address":null,"voter":true}"#;
    let parse = |members: String| {
        let json = format!(r#"{{"version":{{"revision":1,"id":"{id}"}},"members":{{{members}}}}}"#);
        serde_json::from_str::<ClusterDirectory>(&json)
    };
    assert!(parse(format!(r#""{id}":{member},"{id}":{member}"#)).is_err());
    let many = (1..=1025)
        .map(|i| format!(r#""{}":{member}"#, Uuid::from_u128(i)))
        .collect::<Vec<_>>()
        .join(",");
    assert!(parse(many).is_err());
}

#[tokio::test]
async fn election_reopens_json_membership_and_preserves_ids_through_protobuf_takeover() -> Result<()>
{
    json_takeover(Database::new(
        Arc::new(InMemory::new()),
        Path::from("db"),
        [42; 32],
    ))
    .await?;
    let dir = tempfile::tempdir()?;
    json_takeover(Database::new_local(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
        Path::from("db"),
        [42; 32],
    ))
    .await
}

async fn json_takeover(db: Database) -> Result<()> {
    // Independent historical bytes with a mounted address, a voter tombstone
    // and a non-voting learner. Keep the immutable old snapshot byte-for-byte.
    let lease = br#"{"epoch":{"revision":4,"id":"aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"},"node":"https://old.example/root/","nonce":"bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb","directory":{"revision":7,"id":"cccccccc-cccc-4ccc-cccc-cccccccccccc"}}"#;
    let snapshot = br#"{"schema":1,"version":{"revision":7,"id":"cccccccc-cccc-4ccc-cccc-cccccccccccc"},"members":{"dddddddd-dddd-4ddd-dddd-dddddddddddd":{"address":"https://old.example/root/","voter":true},"eeeeeeee-eeee-4eee-eeee-eeeeeeeeeeee":{"address":null,"voter":true},"ffffffff-ffff-4fff-ffff-ffffffffffff":{"address":"https://new.example/sql/","voter":false}}}"#;
    let mut node = election(&db, "https://new.example/sql/")?;
    let directory_path = node
        .store
        .directories
        .child("cccccccc-cccc-4ccc-cccc-cccccccccccc");
    db.store
        .put(&node.store.path, lease.as_slice().into())
        .await?;
    db.store
        .put(&directory_path, snapshot.as_slice().into())
        .await?;
    let observed = node.tick(false).await?;
    let original = observed.directory.unwrap();
    assert_eq!(original.version.revision, 7);
    assert_eq!(original.members.len(), 3);
    let grant = node
        .replace_unreachable_at(observed.epoch.unwrap(), Some(original.version), async {
            true
        })
        .await?
        .leadership
        .unwrap();
    assert_eq!(grant.epoch().revision, 5);
    let published = db.store.get(&node.store.path).await?.bytes().await?;
    assert_eq!(published.first(), Some(&8));
    assert_eq!(Lease::decode(&published)?.directory, Some(original.version));
    let next = grant
        .update_directory(Some(original.version), original.members.clone())
        .await?;
    assert_eq!(next.version.revision, 8);
    let current = db
        .store
        .get(&node.store.directories.child(next.version.id.to_string()))
        .await?
        .bytes()
        .await?;
    assert_eq!(current.first(), Some(&8));
    assert_eq!(
        &db.store.get(&directory_path).await?.bytes().await?[..],
        snapshot
    );
    assert_eq!(
        election(&db, "restart")?
            .tick(false)
            .await?
            .directory
            .unwrap()
            .members,
        original.members
    );
    Ok(())
}
