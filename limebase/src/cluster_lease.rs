//! A deployment's election touches one small object, independently of its databases.
//! The owner renews with If-Match. A follower reads the same object and measures
//! silence on its own monotonic clock. A takeover competes with renewals at the
//! same conditional PUT, then fences each database in that database's own log.
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::{ObjectStore, PutMode, UpdateVersion, path::Path};
use uuid::Uuid;

use crate::{Database, Error, Receipt, Result};

mod directory;
mod wire;
pub use directory::{ClusterDirectory, ClusterMember};
#[cfg(test)]
mod directory_tests;
#[cfg(not(target_arch = "wasm32"))]
mod local;
#[cfg(test)]
mod tests;

const MAX_LEASE_BYTES: u64 = 16 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct Lease {
    epoch: Receipt,
    node: String,
    nonce: Uuid,
    directory: Option<Receipt>,
}

impl Lease {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let lease = wire::decode_lease(bytes)?;
        if lease.epoch.revision == 0
            || lease.epoch.id.is_nil()
            || lease.nonce.is_nil()
            || !valid_node(&lease.node)
            || lease
                .directory
                .is_some_and(|d| d.revision == 0 || d.id.is_nil())
        {
            return Err(Error::Invalid("invalid cluster lease".into()));
        }
        Ok(lease)
    }
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
pub(crate) fn quorum_lease_epoch(bytes: &[u8]) -> Option<Receipt> {
    (bytes.len() as u64 <= MAX_LEASE_BYTES)
        .then(|| Lease::decode(bytes).ok().map(|lease| lease.epoch))
        .flatten()
}

fn valid_node(node: &str) -> bool {
    !node.trim().is_empty() && node.len() <= 2048
}

struct Observed {
    lease: Lease,
    version: UpdateVersion,
}

struct LeaseStore {
    owner: Database,
    store: Arc<dyn ObjectStore>,
    path: Path,
    directories: Path,
    #[cfg(not(target_arch = "wasm32"))]
    local: Option<crate::local_publication::LocalObject>,
}

impl LeaseStore {
    async fn read(&self) -> Result<Option<Observed>> {
        let object = match self.store.get(&self.path).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if object.meta.size > MAX_LEASE_BYTES {
            return Err(Error::Invalid("oversized cluster lease".into()));
        }
        let version = UpdateVersion {
            e_tag: object.meta.e_tag.clone(),
            version: object.meta.version.clone(),
        };
        Ok(Some(Observed {
            lease: Lease::decode(&object.bytes().await?)?,
            version,
        }))
    }

    async fn write(&self, before: Option<&Observed>, next: &Lease) -> Result<UpdateVersion> {
        self.owner.claim_direct_storage().await?;
        let bytes = wire::encode_lease(next);
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(local) = &self.local {
            let lease = local.child("lease");
            if let Some(before) = before {
                return local::update(&lease, &before.lease, bytes).await;
            }
            lease.create(bytes.into()).await?;
            return Ok(UpdateVersion {
                e_tag: None,
                version: None,
            });
        }
        let mode = match before {
            None => PutMode::Create,
            Some(before) => {
                if before.version.e_tag.is_none() && before.version.version.is_none() {
                    return Err(Error::Invalid(
                        "cluster store did not return a lease version".into(),
                    ));
                }
                PutMode::Update(before.version.clone())
            }
        };
        Ok(self
            .store
            .put_opts(&self.path, bytes.into(), mode.into())
            .await?
            .into())
    }
}

/// Result of probing the shared deployment lease. The cluster epoch is independent
/// of every database's revision and writer epoch.
pub struct ClusterElectionStatus {
    /// Advertised address. The caller validates it against its configured peers.
    pub leader: Option<String>,
    pub epoch: Option<Receipt>,
    /// Only the process that conditionally installed this generation receives the grant.
    pub leadership: Option<ClusterLeadership>,
    /// The directory committed in the observed lease, when initialized.
    pub directory: Option<Arc<ClusterDirectory>>,
    pub probe_latency: Duration,
}

/// A grant to fence and adopt databases in one cluster generation.
#[derive(Clone)]
pub struct ClusterLeadership {
    store: Arc<LeaseStore>,
    epoch: Receipt,
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) incarnation: Option<std::sync::Weak<()>>,
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
impl Database {
    // A re-adoption can reuse the same epoch after a transient lease failure.
    // Outstanding requests still belong to the previous writer instance.
    pub(crate) fn check_writer_incarnation(&self) -> Result<()> {
        if self
            .cluster_leadership
            .as_ref()
            .and_then(|lease| lease.incarnation.as_ref())
            .is_some_and(|active| active.upgrade().is_none())
        {
            return Err(Error::Fenced {
                expected: self.writer_epoch,
                current: None,
            });
        }
        Ok(())
    }
}

impl ClusterLeadership {
    pub fn epoch(&self) -> Receipt {
        self.epoch
    }

    async fn current_lease(&self) -> Result<Observed> {
        let observed = self.store.read().await?;
        let current = observed.as_ref().map(|o| o.lease.epoch);
        observed
            .filter(|o| o.lease.epoch == self.epoch)
            .ok_or(Error::Fenced {
                expected: Some(self.epoch),
                current,
            })
    }

    // A shared Raft group can validate its SQL grant in the entry that creates
    // the slot. Independent stores still need their own authoritative check.
    pub(crate) async fn publication_options(
        &self,
        _db: &Database,
    ) -> Result<object_store::PutOptions> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if let Some((coordinator, namespace)) = &self.store.owner.quorum_store
            && _db
                .quorum_store
                .as_ref()
                .is_some_and(|(store, _)| Arc::ptr_eq(store, coordinator))
        {
            let lease: Path = namespace.parts().chain(self.store.path.parts()).collect();
            let mut options: object_store::PutOptions = PutMode::Create.into();
            options.extensions.insert(crate::quorum::LeaseGuard {
                key: lease.to_string(),
                epoch: self.epoch,
            });
            return Ok(options);
        }
        self.verify().await?;
        Ok(PutMode::Create.into())
    }

    /// Verify the cluster term against the authoritative store on demand.
    pub async fn verify(&self) -> Result<()> {
        self.current_lease().await.map(drop)
    }

    /// Restore one database and acquire its writer epoch, independently of others.
    /// A concurrent commit wins or loses the same immutable slot as the transfer.
    /// Retrying after a lost reply reuses the already published grant for this term.
    pub async fn adopt(&self, db: &Database) -> Result<(Database, Receipt)> {
        if db.is_read_only() {
            return Err(Error::ReadOnly);
        }
        let mut writer = db.clone();
        // A later adoption in the same election term must never pick up an
        // engine retained by transactions of the previous SQL incarnation.
        #[cfg(not(target_arch = "wasm32"))]
        {
            writer.mvcc = Arc::default();
        }
        writer.cluster_leadership = Some(Arc::new(self.clone()));
        // A surviving replica can have an old bucket-SQL cursor even when its
        // disk is caught up. Recover this writer independently, then verify the
        // canonical suffix before fencing. Existing SQL readers keep their cursor.
        let cached = writer.read_cache.lock().unwrap().revision();
        if writer.paged
            && cached > 0
            && let Some(index) = writer.shared_recovery_index().await
            && index.revision() > cached
        {
            writer.read_cache = Arc::new(std::sync::Mutex::new(index));
        }
        let tx = writer.open_snapshot(None).await?;
        if writer.paged {
            let verified = writer.read_cache.lock().unwrap().metadata_cursor();
            writer.epoch_cache.lock().unwrap().remember(verified);
        }
        if let Some(epoch) = tx.observed_epoch {
            let transfer = db
                .record(epoch.revision)
                .await?
                .filter(|r| r.receipt == epoch && r.epoch == Some(epoch))
                .ok_or_else(|| Error::Invalid("missing database writer transfer".into()))?;
            if let Some(grant) = transfer.cluster_epoch {
                if grant == self.epoch {
                    db.confirm_local_object(&db.record_path(epoch.revision))
                        .await?;
                    self.verify().await?;
                    return Ok((writer.with_primary_epoch(epoch), epoch));
                }
                if grant.revision >= self.epoch.revision
                    && db.restored_epoch.get() != Some(&Some(epoch))
                {
                    return Err(Error::Fenced {
                        expected: Some(self.epoch),
                        current: Some(grant),
                    });
                }
            }
        }
        let epoch = tx.receipt();
        let mut transfer = tx.prepare_for(Some(epoch), true).await?;
        transfer.record.cluster_epoch = Some(self.epoch);
        // Recovery and upload can outlive a term. From this check forward the
        // prepared slot is immutable: a successor's transfer can only win that
        // exact slot or build on ours. We can never fence a newer database epoch.
        transfer.publish().await?;
        Ok((writer.with_primary_epoch(epoch), epoch))
    }
}

/// Drive once per node at the heartbeat interval, regardless of database count.
pub struct ClusterElection {
    store: Arc<LeaseStore>,
    node: String,
    timeout: Duration,
    observed: Option<Observed>,
    directory: Option<Arc<ClusterDirectory>>,
    last_change: Instant,
    // Set before attempting a campaign. Only this process can recover ownership
    // if the successful PUT reply is lost, even when another uses the same address.
    campaign: Option<Receipt>,
}

impl ClusterElection {
    /// All members must use the same store and stable deployment prefix.
    /// The supplied handle identifies the store. Generic stores must support
    /// strongly consistent reads, conditional creation and conditional update.
    /// For a shared filesystem with process-shared locks and atomic rename, use
    /// an authority constructed with `Database::new_local`.
    pub fn new(
        authority: &Database,
        deployment_prefix: Path,
        node: String,
        timeout: Duration,
    ) -> Result<Self> {
        if authority.is_read_only() {
            return Err(Error::ReadOnly);
        }
        if !valid_node(&node) || timeout.is_zero() {
            return Err(Error::Invalid("invalid election address or timeout".into()));
        }
        let mut owner = authority.clone();
        if owner.prefix != deployment_prefix {
            owner.prefix = deployment_prefix.clone();
            owner.direct_storage = Default::default();
        }
        let prefix = deployment_prefix.child("cluster").child("v1");
        let path = prefix.child("lease");
        Ok(Self {
            store: Arc::new(LeaseStore {
                owner,
                store: authority.store.clone(),
                #[cfg(not(target_arch = "wasm32"))]
                local: authority.local_object(&prefix)?,
                path,
                directories: prefix.child("directories"),
            }),
            node,
            timeout,
            observed: None,
            directory: None,
            last_change: Instant::now(),
            campaign: None,
        })
    }

    fn lease(&self) -> Option<&Lease> {
        self.observed.as_ref().map(|o| &o.lease)
    }

    /// Local deadline for the last lease observed from another process.
    /// A subsequent bucket read can move it forward if the owner renewed.
    pub fn incumbent_deadline(&self) -> Option<Instant> {
        let lease = self.lease()?;
        if Some(lease.epoch) == self.campaign {
            return None;
        }
        self.last_change.checked_add(self.timeout)
    }

    async fn observe(&mut self, next: Option<Observed>) -> Result<()> {
        let new = next.as_ref().map(|o| &o.lease);
        if let Some(old) = self.lease()
            && !new.is_some_and(|new| {
                new.epoch.revision > old.epoch.revision
                    || (new.epoch == old.epoch && new.node == old.node)
            })
        {
            return Err(Error::Invalid(
                "cluster lease disappeared or regressed".into(),
            ));
        }
        let version = new.and_then(|lease| lease.directory);
        if let Some(old) = self.directory.as_ref().map(|dir| dir.version)
            && !version.is_some_and(|next| next == old || next.revision > old.revision)
        {
            return Err(Error::Invalid(
                "cluster directory disappeared or regressed".into(),
            ));
        }
        if self.directory.as_ref().map(|dir| dir.version) != version {
            self.directory = match version {
                Some(version) => Some(self.store.read_directory(version).await?),
                None => None,
            };
        }
        if new != self.lease() {
            self.last_change = Instant::now();
        }
        self.observed = next;
        Ok(())
    }

    fn status(&self, probe_latency: Duration) -> ClusterElectionStatus {
        let live = self
            .lease()
            .filter(|_| self.last_change.elapsed() < self.timeout);
        ClusterElectionStatus {
            leader: live.map(|l| l.node.clone()),
            epoch: self.lease().map(|l| l.epoch),
            directory: self.directory.clone(),
            leadership: live.filter(|l| Some(l.epoch) == self.campaign).map(|l| {
                ClusterLeadership {
                    store: self.store.clone(),
                    epoch: l.epoch,
                    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
                    incarnation: None,
                }
            }),
            probe_latency,
        }
    }

    async fn publish(&mut self, epoch: Receipt) -> Result<ClusterElectionStatus> {
        let lease = Lease {
            node: self.node.clone(),
            epoch,
            nonce: Uuid::new_v4(),
            directory: self.lease().and_then(|l| l.directory),
        };
        let start = Instant::now();
        match self.store.write(self.observed.as_ref(), &lease).await {
            Ok(version) => self.observe(Some(Observed { lease, version })).await?,
            Err(err) => {
                // A timed-out PUT may have succeeded, including after the client
                // retried and received a precondition failure. Reconcile the
                // exact nonce. A subsequent tick can also recover our campaign.
                let current = self.store.read().await?;
                self.observe(current).await?;
                #[cfg(not(target_arch = "wasm32"))]
                if self.lease() == Some(&lease)
                    && let Some(local) = &self.store.local
                {
                    local.child("lease").confirm().await?;
                }
                if self.lease() != Some(&lease)
                    && !matches!(
                        err,
                        Error::Storage(
                            object_store::Error::Precondition { .. }
                                | object_store::Error::AlreadyExists { .. }
                        )
                    )
                {
                    return Err(err);
                }
            }
        }
        Ok(self.status(start.elapsed()))
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn tick_quorum(&mut self, term: Option<u64>) -> Result<ClusterElectionStatus> {
        // The data quorum already chose the leader. Publish its exact term to
        // fence SQL handles; waiting for a second election adds an outage.
        let Some(term) = term else {
            self.campaign = None;
            return self.tick(false).await;
        };
        let start = Instant::now();
        let observed = self.store.read().await?;
        self.observe(observed).await?;
        let epoch = match self.lease() {
            Some(lease) if lease.epoch.revision > term => {
                self.campaign = None;
                return Ok(self.status(start.elapsed()));
            }
            Some(lease) if lease.epoch.revision == term => {
                if lease.node != self.node {
                    return Err(Error::Invalid("two SQL leaders in one Raft term".into()));
                }
                lease.epoch
            }
            _ => Receipt {
                revision: term,
                id: Uuid::new_v4(),
            },
        };
        self.campaign = Some(epoch);
        // A delayed publication cannot rewind authority. It must match the
        // linearizable version just read, and the CAS is itself a Raft write.
        self.publish(epoch).await
    }

    /// Observe, renew, or campaign if preferred and the observed grant is silent.
    pub async fn tick(&mut self, preferred: bool) -> Result<ClusterElectionStatus> {
        self.tick_if_preferred(async { preferred }).await
    }

    /// Check preference only when this tick observes a vacant or expired lease.
    /// A renewal during the peer check invalidates our conditional write.
    pub async fn tick_if_preferred(
        &mut self,
        preferred: impl Future<Output = bool>,
    ) -> Result<ClusterElectionStatus> {
        self.drive(None, preferred).await
    }

    /// Replace a live owner with approval for this exact term and directory.
    /// A change during approval also changes the lease's conditional-write version.
    pub async fn replace_unreachable(
        &mut self,
        expected: Receipt,
        directory: Receipt,
        confirm: impl Future<Output = bool>,
    ) -> Result<ClusterElectionStatus> {
        self.drive(Some((expected, directory)), confirm).await
    }

    async fn drive(
        &mut self,
        replace: Option<(Receipt, Receipt)>,
        confirm: impl Future<Output = bool>,
    ) -> Result<ClusterElectionStatus> {
        if let Some(lease) = self.lease()
            && Some(lease.epoch) == self.campaign
        {
            return self.publish(lease.epoch).await;
        }
        let start = Instant::now();
        let observed = self.store.read().await?;
        self.observe(observed).await?;
        let status = self.status(start.elapsed());
        // We just rediscovered a campaign whose PUT had an ambiguous outcome.
        if let Some(lease) = self.lease()
            && Some(lease.epoch) == self.campaign
        {
            return self.publish(lease.epoch).await;
        }
        let eligible = match replace {
            Some((epoch, version)) => {
                Some(epoch) == status.epoch
                    && Some(version) == status.directory.as_ref().map(|d| d.version)
            }
            None => status.leader.is_none(),
        };
        if !eligible || !confirm.await {
            return Ok(status);
        }
        let revision = status
            .epoch
            .map_or(0, |e| e.revision)
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("cluster generation overflow".into()))?;
        let epoch = Receipt {
            revision,
            id: Uuid::new_v4(),
        };
        self.campaign = Some(epoch);
        self.publish(epoch).await
    }
}
