//! A planned transfer involves only the current writer and one caught-up replica.
//! Until the grant is durable, the source can abandon a stalled transfer.
use super::*;
use crate::publication::PublicationPause;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use tokio::sync::Mutex;

const PAUSE_LIMIT: Duration = Duration::from_secs(15);
const HANDOFF_LIMIT: Duration = Duration::from_secs(30);

/// Authenticated recipient request for hosts implementing their own peer routes.
#[derive(Clone, Serialize, Deserialize)]
pub struct GrantRequest {
    target: Url,
    disk_id: Uuid,
    archive_id: Uuid,
    source_id: Uuid,
    source_generation: u64,
    attempt: Option<Uuid>,
    through: Option<Receipt>,
}

/// An authenticated grant for a specific database and destination disk.
#[derive(Serialize, Deserialize)]
pub struct SignedGrant {
    grant: WriterGrant,
    signature: String,
}

impl SignedGrant {
    fn mac(state: &Shared, grant: &WriterGrant) -> Result<Hmac<Sha256>> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&state.local.key)?;
        mac.update(b"limebase/writer-grant\0");
        mac.update(state.local.prefix.as_ref().as_bytes());
        mac.update(&[0]);
        mac.update(
            state
                .name
                .as_ref()
                .map_or("", DatabaseName::as_str)
                .as_bytes(),
        );
        mac.update(&[0]);
        mac.update(&serde_json::to_vec(grant)?);
        Ok(mac)
    }

    fn sign(state: &Shared, grant: WriterGrant) -> Result<Self> {
        let signature = hex::encode(Self::mac(state, &grant)?.finalize().into_bytes());
        Ok(Self { grant, signature })
    }

    fn verify(self, state: &Shared) -> Result<WriterGrant> {
        Self::mac(state, &self.grant)?.verify_slice(&hex::decode(&self.signature)?)?;
        Ok(self.grant)
    }
}

/// Response for the prepare and confirm phases of a writer transfer.
#[derive(Serialize, Deserialize)]
pub enum GrantReply {
    Prepare {
        attempt: Uuid,
        proposed: WriterGrant,
    },
    Granted(SignedGrant),
}

struct Pending {
    grant: WriterGrant,
    pause: PublicationPause,
    attempt: Uuid,
}

#[derive(Default)]
pub(super) struct Transfer {
    // The target serializes local operator requests independently from the source
    // granting a transfer. Neither lock is used to route or commit normal SQL.
    acquire: Mutex<()>,
    outgoing: Mutex<Option<Pending>>,
}

impl Shared {
    fn check_handoff_peer(&self, url: &Url) -> Result<()> {
        let peers = self.control.peers.read().unwrap();
        ensure!(
            peers.is_empty() || peers.contains(url),
            "handoff peer is outside this database's configured peers"
        );
        Ok(())
    }

    async fn bound_archive(&self) -> Result<Uuid> {
        archive::fixed_archive_id(&self.local, self.name.as_ref().map(DatabaseName::as_str))
            .await?
            .context("replica has not verified its archive identity")
    }

    fn redirect_grant(&self) -> Result<Option<SignedGrant>> {
        self.authority
            .current()
            .grant
            .filter(|g| g.target != self.control.node)
            .map(|grant| SignedGrant::sign(self, grant))
            .transpose()
    }

    pub(super) async fn observe_grant(&self, signed: SignedGrant, from: &Url) -> Result<()> {
        let grant = signed.verify(self)?;
        let reporter = self.writer_url();
        ensure!(
            self.database_url(&reporter) == *from,
            "handoff announcement came from a former writer"
        );
        self.check_handoff_peer(&grant.target)?;
        ensure!(
            self.bound_archive().await? == grant.archive_id,
            "handoff archive differs"
        );
        self.authority.observe(&grant, &reporter)?;
        self.role_changed.send_replace(());
        Ok(())
    }
}

impl Cluster {
    /// The signed redirect and archive proof to return to an authenticated subscriber.
    pub async fn stream_redirect(&self) -> Result<Option<(SignedGrant, String)>> {
        let state = &self.0.state;
        let Some(grant) = state.redirect_grant()? else {
            return Ok(None);
        };
        let proof =
            archive::writer_proof(&state.local, state.name.as_ref().map(DatabaseName::as_str))
                .await?;
        Ok(Some((grant, proof)))
    }

    /// Request a planned writer handoff onto this replica. Both disks and the
    /// current writer must be reachable. Normal writes never consult R2 or peers.
    pub async fn handoff(&self) -> Result<()> {
        let state = &self.0.state;
        ensure!(
            !state.control.single_node,
            "standalone database has no handoff peers"
        );
        tokio::time::timeout(HANDOFF_LIMIT, self.acquire_writer())
            .await
            .context("handoff timed out; retry on the same recipient")?
    }

    async fn acquire_writer(&self) -> Result<()> {
        let state = &self.0.state;
        let _lock = state.transfer.acquire.lock().await;
        state.authority.check_health()?;
        let authority = state.authority.current();
        if !state.is_writer() {
            ensure!(
                *state.prepared.borrow(),
                "replica is still verifying its journal"
            );
            let archive_id = state.bound_archive().await?;
            let source = state.database_url(&authority.writer);
            let mut positions = state.position.subscribe();
            let response = state
                .control
                .client
                .get(source.join("cluster/v1/status")?)
                .bearer_auth(state.control.token())
                .timeout(IDLE_INTERVAL)
                .send()
                .await?
                .error_for_status()?;
            let status: PeerStatus = response.json().await?;
            ensure!(
                status.node == source.as_str(),
                "handoff reached a different writer URL"
            );
            let source_id = status
                .disk_id
                .context("source disk does not support writer handoff")?;
            // Drain the existing replication backlog while the writer still serves.
            // Only the tail produced during catch-up needs a publication pause.
            if status.write_ready
                && let Some(revision) = status.applied_revision
            {
                positions
                    .wait_for(|p| p.is_some_and(|r| r.revision >= revision))
                    .await?;
            }
            let mut verified = None;
            loop {
                let through = *positions.borrow_and_update();
                let request = GrantRequest {
                    target: state.control.node.clone(),
                    disk_id: state.authority.disk_id(),
                    archive_id,
                    source_id,
                    source_generation: status.writer_generation,
                    attempt: verified.as_ref().map(|(id, _)| *id),
                    through,
                };
                let response = state
                    .control
                    .client
                    .post(source.join("cluster/v1/handoff/grant")?)
                    .bearer_auth(state.control.token())
                    .json(&request)
                    .timeout(PAUSE_LIMIT)
                    .send()
                    .await?;
                ensure!(
                    response.status().is_success(),
                    "current writer refused the handoff ({})",
                    response.status()
                );
                match response.json::<GrantReply>().await? {
                    GrantReply::Prepare { attempt, proposed } => {
                        ensure!(verified.is_none(), "writer changed the handoff proposal");
                        ensure!(
                            proposed.source_id == source_id
                                && proposed.source == authority.writer
                                && proposed.archive_id == archive_id,
                            "unexpected handoff proposal"
                        );
                        state.authority.validate_acquire(&proposed)?;
                        let observed = *positions
                            .wait_for(|pos| {
                                pos.map_or(0, |r| r.revision)
                                    >= proposed.receipt.map_or(0, |r| r.revision)
                            })
                            .await?;
                        ensure!(
                            observed == proposed.receipt,
                            "replica history differs from the frozen writer"
                        );
                        self.verify_recipient(&proposed).await?;
                        verified = Some((attempt, proposed));
                    }
                    GrantReply::Granted(signed) => {
                        let grant = signed.verify(state)?;
                        ensure!(
                            grant.archive_id == archive_id
                                && grant.source_id == source_id
                                && grant.source == authority.writer,
                            "writer grant has a different source or archive"
                        );
                        if let Some((_, proposed)) = &verified {
                            ensure!(*proposed == grant, "writer changed the verified grant");
                        } else {
                            // The source already stepped down but its response was lost.
                            self.verify_recipient(&grant).await?;
                        }
                        state.authority.acquire(&grant)?;
                        state.role_changed.send_replace(());
                        break;
                    }
                }
            }
        }
        let mut prepared = state.prepared.subscribe();
        loop {
            prepared.borrow_and_update();
            if state.is_writer() && state.writer_db().is_some() {
                return Ok(());
            }
            prepared.changed().await?;
        }
    }

    async fn verify_recipient(&self, grant: &WriterGrant) -> Result<()> {
        let state = &self.0.state;
        ensure!(
            *state.prepared.borrow() && *state.position.borrow() == grant.receipt,
            "replica has not persisted the final writer receipt"
        );
        let disk = fixed::fresh_primary(state);
        ensure!(
            disk.committed_head().await? == grant.receipt,
            "replica journal differs from the grant"
        );
        archive::prepare_transferred_writer(
            &disk,
            grant,
            state.name.as_ref().map(DatabaseName::as_str),
        )
        .await
    }

    /// Process a privileged request from a handoff recipient. A custom transport
    /// must authenticate the caller with the database's replication credentials.
    pub async fn grant_writer(&self, request: GrantRequest) -> Result<GrantReply> {
        let state = &self.0.state;
        let mut pending = state.transfer.outgoing.lock().await;
        state.authority.check_health()?;
        let current = state.authority.current();
        ensure!(
            request.source_id == state.authority.disk_id(),
            "handoff addressed to a different writer disk"
        );
        if !state.is_writer() {
            let prior = current.grant.context("member is not the writer")?;
            ensure!(
                prior.source_id == state.authority.disk_id()
                    && prior.target_id == request.disk_id
                    && prior.target == request.target
                    && prior.archive_id == request.archive_id,
                "writer has already transferred to a different disk"
            );
            return Ok(GrantReply::Granted(SignedGrant::sign(state, prior)?));
        }
        let next = current
            .generation
            .checked_add(1)
            .context("writer generation exhausted")?;
        let mut target = request.target.clone();
        transport::normalize(&mut target)?;
        ensure!(
            target == request.target
                && target != state.control.node
                && request.disk_id != state.authority.disk_id(),
            "expected a distinct replica node and disk"
        );
        state.check_handoff_peer(&target)?;
        ensure!(
            request.source_generation == current.generation,
            "replica expects a different writer generation"
        );
        ensure!(
            state.bound_archive().await? == request.archive_id,
            "replica belongs to another archive"
        );
        if let Some(p) = pending.as_ref() {
            ensure!(
                p.grant.target_id == request.disk_id && p.grant.target == target,
                "another handoff is in progress"
            );
        } else {
            ensure!(
                request.attempt.is_none(),
                "handoff pause expired; retry from the recipient"
            );
            let db = state.writer_db().context("writer is not ready")?;
            if let Some(receipt) = request.through {
                ensure!(
                    db.receipt_at(receipt.revision).await? == Some(receipt),
                    "replica has a different history"
                );
            }
            let pause = db.pause_publications().await?;
            let receipt = db.committed_head().await?;
            let grant = WriterGrant {
                source: state.control.node.clone(),
                source_id: state.authority.disk_id(),
                target,
                target_id: request.disk_id,
                generation: next,
                archive_id: request.archive_id,
                receipt,
            };
            let attempt = Uuid::new_v4();
            *pending = Some(Pending {
                grant,
                pause,
                attempt,
            });
            // A disconnected recipient must not leave a healthy writer paused.
            let weak = Arc::downgrade(state);
            tokio::spawn(async move {
                tokio::time::sleep(PAUSE_LIMIT).await;
                if let Some(state) = weak.upgrade() {
                    let mut pending = state.transfer.outgoing.lock().await;
                    if pending.as_ref().is_some_and(|p| p.attempt == attempt) {
                        pending.take();
                    }
                }
            });
        }
        let proposal = pending.as_ref().expect("pending writer handoff");
        if request.attempt.is_none() {
            // Only a durably relinquished grant is signed and eligible for activation.
            return Ok(GrantReply::Prepare {
                attempt: proposal.attempt,
                proposed: proposal.grant.clone(),
            });
        }
        ensure!(
            request.attempt == Some(proposal.attempt) && request.through == proposal.grant.receipt,
            "recipient did not confirm this handoff and final receipt"
        );
        let Pending { grant, pause, .. } = pending.take().expect("verified pending handoff");
        // From here a failed directory sync can leave the grant on disk.
        // Never reopen the old writer incarnation, even on an ambiguous error.
        pause.retire();
        state.authority.relinquish(&grant)?;
        state.role_changed.send_replace(());
        Ok(GrantReply::Granted(SignedGrant::sign(state, grant)?))
    }
}
