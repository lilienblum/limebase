//! Public embedding API. Invalid roles must fail before starting any worker.
use anyhow::Result;
use limebase::{
    Database,
    ha::{Config, ReplicaConfig},
};
use object_store::local::LocalFileSystem;
use std::{path::Path, sync::Arc};

fn test_key() -> [u8; 32] {
    let mut key = [0; 32];
    getrandom::fill(&mut key).expect("generate ephemeral test key");
    key
}

fn voter(path: &Path, key: [u8; 32]) -> Config {
    Config {
        cluster_id: "19715bec-b4da-4cb1-b0ce-0ad5d8b16012".parse().unwrap(),
        peers: vec!["http://localhost:8080".parse().unwrap()],
        id: 1,
        preferred: 1,
        directory: path.into(),
        key,
        peer_secret: None,
        client_token: "clients".into(),
        archive: None,
        interval: None,
        prune: false,
        limits: Default::default(),
        databases: vec![],
    }
}

#[tokio::test]
async fn reader_disks_are_exclusive_and_roles_are_immutable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // Keep credentials identical so only the role changes on reopen.
    let key = test_key();
    let cfg = voter(dir.path(), key);
    let reader = ReplicaConfig {
        cluster_id: cfg.cluster_id,
        peers: cfg.peers,
        directory: cfg.directory,
        key: cfg.key,
        client_token: cfg.client_token,
        limits: cfg.limits,
        databases: cfg.databases,
    }
    .router()?;
    assert!(
        voter(dir.path(), key)
            .router()
            .unwrap_err()
            .to_string()
            .contains("already in use")
    );
    drop(reader);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let err = voter(dir.path(), key).router().unwrap_err().to_string();
            if err.contains("identity changed") {
                break;
            }
            assert!(err.contains("already in use"), "{err}");
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn invalid_voting_sets_and_overlapping_archives_are_rejected() -> Result<()> {
    let root = tempfile::tempdir()?;
    let key = test_key();
    let peer_secret = Some(test_key());
    let cfg = || voter(root.path(), key);
    for id in [0, 2, 3] {
        assert!(Config { id, ..cfg() }.router().is_err());
    }
    let peers = |n| -> Vec<reqwest::Url> {
        (0..n)
            .map(|i| format!("http://127.0.0.1:{}", 9000 + i).parse().unwrap())
            .collect()
    };
    for n in [0, 2, 4, 5] {
        assert!(
            Config {
                peers: peers(n),
                peer_secret,
                ..cfg()
            }
            .router()
            .is_err()
        );
    }
    let mut duplicate = peers(3);
    duplicate[1] = duplicate[0].clone();
    assert!(
        Config {
            peers: duplicate,
            peer_secret,
            ..cfg()
        }
        .router()
        .is_err()
    );
    let local = Arc::new(LocalFileSystem::new_with_prefix(root.path())?);
    for (disk, prefix) in [
        ("node", "node"),
        ("node", "node/archive"),
        ("node/disk", "node"),
    ] {
        let archive = Database::new_local(local.clone(), prefix.into(), key);
        assert!(
            Config {
                archive: Some(archive),
                ..voter(&root.path().join(disk), key)
            }
            .router()
            .unwrap_err()
            .to_string()
            .contains("overlaps")
        );
    }
    Ok(())
}
