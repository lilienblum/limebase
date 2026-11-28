//! Stable voter state must precede registration. Registration must precede
//! starting Raft. Repeating either step after a crash uses identical identities.
use std::{fs::File, io::Write};

use serde::{Deserialize, Serialize};

use super::*;
use crate::quorum::VoterDisk;

#[derive(Debug, Serialize, Deserialize)]
struct Membership {
    configuration: String,
    generation: Uuid,
    url: String,
    node: Uuid,
    incarnation: Uuid,
}

impl QuorumStore {
    pub(super) fn configuration_record(&self, generation: Uuid) -> AnyResult<Vec<u8>> {
        Ok(serde_json::to_vec(&(&self.configuration, generation))?)
    }

    pub(super) async fn enroll(&self) -> AnyResult<(Quorum, Uuid)> {
        let marker = self.root.join("membership");
        let stored: Option<Membership> = match std::fs::read(&marker) {
            Ok(bytes) => Some(serde_json::from_slice(&bytes)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let generation = if let Some(stored) = &stored {
            ensure!(
                stored.configuration == self.configuration
                    && stored.url == self.local
                    && stored.node == self.disk_id,
                "voter disk belongs to a different deployment or URL"
            );
            stored.generation
        } else if self.root.join(VoterDisk::FILENAME).try_exists()? {
            // If the process died after initializing redb, its group already
            // exists. Never create even registry metadata in a different bucket
            // while trying to recover the original enrollment.
            let id = self
                .registry
                .read_owner()
                .await?
                .context("retained Raft file requires its original registry")?;
            self.verify_registration("configuration", &self.configuration_record(id)?)
                .await?;
            id
        } else {
            let id = self.registry.claim_quorum_root(Uuid::new_v4()).await?;
            self.register("configuration", &self.configuration_record(id)?)
                .await?;
            id
        };
        let disk = VoterDisk::open(
            &self.root,
            &self.local,
            self.voters.clone(),
            generation,
            stored.is_none(),
        )?;
        if let Some(stored) = &stored {
            ensure!(
                disk.incarnation() == stored.incarnation,
                "registered voter disk was replaced"
            );
        } else {
            // The Raft file already contains its random incarnation and has been
            // synced with its directory. Persist that directory's entry as well.
            File::open(self.root.parent().context("missing replica directory")?)?.sync_all()?;
            let membership = Membership {
                configuration: self.configuration.clone(),
                generation,
                url: self.local.clone(),
                node: self.disk_id,
                incarnation: disk.incarnation(),
            };
            let bytes = serde_json::to_vec(&membership)?;
            let address = hex::encode(Sha256::digest(self.local.as_bytes()));
            self.register(&address, &bytes).await?;
            let mut temp = tempfile::NamedTempFile::new_in(&self.root)?;
            temp.write_all(&bytes)?;
            temp.as_file().sync_all()?;
            temp.persist_noclobber(&marker)?;
            File::open(&self.root)?.sync_all()?;
        }
        Ok((
            disk.join(
                self.token.clone(),
                self.client.clone(),
                self.campaign_delay_ticks,
            )
            .await?,
            generation,
        ))
    }

    async fn register(&self, name: &str, contents: &[u8]) -> AnyResult<()> {
        let path = self.registration.child(name);
        match self
            .registry
            .store
            .put_opts(
                &path,
                Bytes::copy_from_slice(contents).into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
                self.verify_registration(name, contents).await
            }
            Err(e) => Err(e).context("register quorum membership in backup storage"),
        }
    }

    pub(super) async fn verify_registration(&self, name: &str, expected: &[u8]) -> AnyResult<()> {
        let path = self.registration.child(name);
        let object = self.registry.store.get(&path).await?;
        ensure!(
            object.meta.size == expected.len() as u64 && object.bytes().await?.as_ref() == expected,
            "quorum configuration or voter disk identity changed at {path}"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ClusterConfig;
    use object_store::memory::InMemory;
    use std::{path::Path as DiskPath, sync::Arc};

    fn bucket() -> Database {
        Database::new(Arc::new(InMemory::new()), "tenant".into(), [17; 32])
    }

    // Dropping the last OpenRaft handle closes its control channel. Its worker
    // finishes outstanding disk IO before releasing the file lock.
    async fn wait_for_disk_close(directory: &DiskPath) -> AnyResult<()> {
        let file = directory.join("quorum").join(VoterDisk::FILENAME);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match redb::Database::open(&file) {
                    Ok(_) => return Ok(()),
                    Err(redb::DatabaseError::DatabaseAlreadyOpen) => {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        })
        .await?
    }

    fn voter(dir: &DiskPath, bucket: &Database) -> AnyResult<QuorumStore> {
        let mut cfg = ClusterConfig::new("http://127.0.0.1:1".parse()?, dir, "peer-test-token");
        cfg.voters = (1..=3)
            .map(|port| format!("http://127.0.0.1:{port}").parse())
            .collect::<Result<_, _>>()?;
        QuorumStore::new(&cfg, bucket, reqwest::Client::new())
    }

    #[tokio::test]
    async fn interrupted_enrollment_reuses_only_the_original_raft_file() -> AnyResult<()> {
        let bucket = bucket();
        let dir = tempfile::tempdir()?;
        let quorum = dir.path().join("quorum");
        let first = voter(dir.path(), &bucket)?;
        let generation = first.archive_id().await?;
        let marker = std::fs::read(quorum.join("membership"))?;
        drop(first);
        wait_for_disk_close(dir.path()).await?;

        // Registration succeeded but we crashed before publishing its local marker.
        std::fs::remove_file(quorum.join("membership"))?;
        let wrong = self::bucket();
        assert!(voter(dir.path(), &wrong)?.node().await.is_err());
        assert!(wrong.store.list(None).next().await.is_none());
        let retry = voter(dir.path(), &bucket)?;
        assert_eq!(retry.archive_id().await?, generation);
        assert_eq!(std::fs::read(quorum.join("membership"))?, marker);
        drop(retry);
        wait_for_disk_close(dir.path()).await?;

        // Preserve the discovery identity while losing all Raft state. A new
        // empty log would forget votes; this URL must never join with that log.
        std::fs::remove_dir_all(&quorum)?;
        let replaced = voter(dir.path(), &bucket)?;
        assert!(replaced.node().await.is_err());
        assert!(replaced.active().is_none());
        assert!(!quorum.join("membership").exists());
        Ok(())
    }

    #[tokio::test]
    async fn wrong_bucket_cannot_join_the_original_group_or_receive_its_archive() -> AnyResult<()> {
        let original = bucket();
        let other = bucket();
        let a = tempfile::tempdir()?;
        let initial = voter(a.path(), &original)?;
        let generation = initial.archive_id().await?;
        drop(initial);
        wait_for_disk_close(a.path()).await?;

        // Retained voters can restart without contacting their configured bucket.
        let retained = voter(a.path(), &other)?;
        retained.node().await?;
        assert!(retained.archive_id().await.is_err());
        assert!(other.store.list(None).next().await.is_none());

        // An unrelated bucket with identical key, prefix and URL roster forms a
        // separate network group. It cannot accept the original group's messages.
        let b = tempfile::tempdir()?;
        let blank = voter(b.path(), &other)?;
        assert_ne!(blank.archive_id().await?, generation);
        assert!(retained.archive_id().await.is_err());

        // Send the same valid wire message to both local URLs. The enrollment
        // generation must be enforced on the receiving end of the peer protocol.
        let voters: Vec<_> = retained
            .voters
            .iter()
            .map(|url| url.trim_end_matches('/'))
            .collect();
        let packet = crate::quorum::test_vote_packet(generation, &voters, 2, 1)?;
        retained.node().await?.receive(&packet).await?;
        assert!(blank.node().await?.receive(&packet).await.is_err());
        Ok(())
    }
}
