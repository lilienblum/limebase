//! Stable voter state must precede registration. Registration must precede
//! starting Raft. Repeating either step after a crash uses identical identities.
use std::{fs::File, io::Write};

use serde::{Deserialize, Serialize};

use super::*;
use crate::quorum::{
    MAX_VOTER_ID, Replacement, ReplacementReply, ReplacementStatus, VoterDisk, voter_slot,
};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
pub(crate) struct Deployment {
    pub configuration: String,
    pub generation: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
struct Membership {
    configuration: String,
    generation: Uuid,
    url: String,
    node: Uuid,
    incarnation: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement: Option<(u64, u64)>,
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
        let old = match &stored {
            Some(marker) => {
                let previous = marker.replacement.map(|(old, _)| old);
                ensure!(
                    self.replace_voter.is_none() || self.replace_voter == previous,
                    "replacement flag conflicts with retained disk"
                );
                previous
            }
            None => self.replace_voter,
        };
        let exists = self.root.join(VoterDisk::FILENAME).try_exists()?;
        let generation = if let Some(stored) = &stored {
            ensure!(
                stored.configuration == self.configuration
                    && stored.url == self.local
                    && stored.node == self.disk_id,
                "voter disk belongs to a different deployment or URL"
            );
            stored.generation
        } else if old.is_some() {
            self.discover_replacement_generation().await?
        } else if exists {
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
        let replacement = if let Some(old) = old {
            // The Raft slots use canonical URLs without their trailing slash.
            let local = self.local.trim_end_matches('/');
            let slot = self
                .voters
                .iter()
                .filter(|url| url.trim_end_matches('/') < local)
                .count();
            ensure!(
                voter_slot(old, self.voters.len()) == Some(slot),
                "replacement must use lost voter's URL"
            );
            let id = if let Some((_, id)) = stored.as_ref().and_then(|marker| marker.replacement) {
                id
            } else if exists {
                VoterDisk::existing_id(&self.root)?
            } else {
                // A fresh disk proposes a new increasing ID. The leader must
                // durably bind its incarnation before this process can serve Raft.
                let step = (Uuid::new_v4().as_u128() as u64 & 0x7fff_ffff) + 1;
                old.checked_add(
                    step.checked_mul(self.voters.len() as u64)
                        .context("voter id exhausted")?,
                )
                .filter(|&id| id <= MAX_VOTER_ID)
                .context("voter id exhausted")?
            };
            ensure!(id > old, "replacement requires a fresh voter disk");
            Some((old, id))
        } else {
            None
        };
        let disk = if let Some((_, id)) = replacement {
            VoterDisk::open_with_id(
                &self.root,
                &self.local,
                self.voters.clone(),
                generation,
                stored.is_none(),
                Some(id),
            )?
        } else {
            VoterDisk::open(
                &self.root,
                &self.local,
                self.voters.clone(),
                generation,
                stored.is_none(),
            )?
        };
        let request = replacement.map(|(old, new)| Replacement {
            old,
            new,
            generation,
            incarnation: disk.incarnation(),
            promote: false,
        });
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
                replacement,
            };
            let bytes = serde_json::to_vec(&membership)?;
            if let Some(request) = &request {
                self.reserve_replacement(request).await?;
            } else {
                let address = hex::encode(Sha256::digest(self.local.as_bytes()));
                self.register(&address, &bytes).await?;
            }
            let mut temp = tempfile::NamedTempFile::new_in(&self.root)?;
            temp.write_all(&bytes)?;
            temp.as_file().sync_all()?;
            temp.persist_noclobber(&marker)?;
            File::open(&self.root)?.sync_all()?;
        }
        let node = disk
            .join(
                self.token.clone(),
                self.client.clone(),
                self.campaign_delay_ticks,
            )
            .await?;
        if let Some(request) = request {
            node.finish_replacement(request);
        }
        Ok((node, generation))
    }

    pub(crate) async fn deployment(&self) -> AnyResult<Deployment> {
        let (node, generation) = self.raft.get_or_try_init(|| self.enroll()).await?;
        ensure!(node.leader_term().is_some(), "contact current leader");
        Ok(Deployment {
            configuration: self.configuration.clone(),
            generation: *generation,
        })
    }

    pub(crate) async fn replace(&self, request: &Replacement) -> AnyResult<ReplacementReply> {
        let (node, generation) = self.raft.get_or_try_init(|| self.enroll()).await?;
        ensure!(
            request.generation == *generation,
            "wrong replacement deployment"
        );
        Ok((*generation, request.new, node.replace(request).await?))
    }

    async fn discover_replacement_generation(&self) -> AnyResult<Uuid> {
        for url in self.voters.iter().filter(|&url| url != &self.local) {
            let response = self
                .client
                .get(format!("{}cluster/quorum/deployment", url))
                .bearer_auth(&self.token)
                .timeout(Duration::from_secs(3))
                .send()
                .await;
            if let Ok(response) = response
                && response.status().is_success()
            {
                let deployment: Deployment = response.json().await?;
                ensure!(
                    deployment.configuration == self.configuration,
                    "replacement configuration differs from leader"
                );
                return Ok(deployment.generation);
            }
        }
        anyhow::bail!("replacement requires a surviving elected majority")
    }

    async fn reserve_replacement(&self, request: &Replacement) -> AnyResult<()> {
        let mut detail = String::new();
        for url in self.voters.iter().filter(|&url| url != &self.local) {
            if let Ok(response) = self
                .client
                .post(format!("{}cluster/quorum/replacement", url))
                .bearer_auth(&self.token)
                .timeout(Duration::from_secs(5))
                .json(request)
                .send()
                .await
            {
                if response.status().is_success() {
                    let (generation, id, state): ReplacementReply = response.json().await?;
                    ensure!(
                        generation == request.generation && id == request.new,
                        "wrong replacement reply"
                    );
                    ensure!(
                        matches!(
                            state,
                            ReplacementStatus::Reserved | ReplacementStatus::Complete
                        ),
                        "replacement was superseded by another disk"
                    );
                    return Ok(());
                }
                detail = response.text().await.unwrap_or_default();
            }
        }
        anyhow::bail!("unable to reserve replacement disk with majority: {detail}")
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
