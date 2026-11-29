//! Recover a lost voter at its original network address without ever recycling its Raft ID.
//! Only the elected majority can reserve an incarnation, admit a learner, or promote it.
use super::*;
use openraft::{BasicNode, ChangeMembers, Precondition};
use std::collections::BTreeSet;

pub(crate) const MAX_VOTER_ID: u64 = (1 << 53) - 1;

pub(crate) fn voter_slot(id: u64, slots: usize) -> Option<usize> {
    (id > 0 && id <= MAX_VOTER_ID && slots > 0).then(|| ((id - 1) % slots as u64) as usize)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Replacement {
    pub generation: Uuid,
    pub old: u64,
    pub new: u64,
    pub incarnation: Uuid,
    pub promote: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ReplacementStatus {
    Reserved,
    CatchingUp,
    Complete,
    Superseded,
}

impl Replacement {
    /// A uniform, committed later incarnation cannot roll back to the old one.
    /// During log replay a learner can observe earlier incarnations first.
    fn resolution(&self, configs: &[BTreeSet<u64>], slots: usize) -> Option<ReplacementStatus> {
        let [voters] = configs else { return None };
        let winner = voters
            .iter()
            .find(|&&id| voter_slot(id, slots) == voter_slot(self.old, slots))?;
        if *winner == self.new {
            Some(ReplacementStatus::Complete)
        } else if *winner > self.old {
            Some(ReplacementStatus::Superseded)
        } else {
            None
        }
    }
}

pub(crate) type ReplacementReply = (Uuid, u64, ReplacementStatus);

impl Quorum {
    // OpenRaft's caller normally proposes the uniform entry immediately after the
    // joint entry commits. If that caller dies, the committed joint entry itself
    // records the intended voters. Either surviving majority must still satisfy
    // both joint quorums to finish this transition.
    pub(super) fn recover_joint_membership(&self) {
        let service = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            let mut observed = None;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(service) = service.upgrade() else {
                    break;
                };
                let local = Quorum(service);
                let membership = local.0.disk.applied_membership();
                let configs = membership.get_joint_config();
                if configs.len() != 2 || local.leader_term().is_none() {
                    observed = None;
                    continue;
                }
                let index = *membership.log_id();
                if observed == index {
                    let _ = tokio::time::timeout(REQUEST_TIMEOUT, local.finish_joint(&membership))
                        .await;
                }
                observed = index;
            }
        });
    }

    async fn finish_joint(
        &self,
        membership: &openraft::type_config::alias::StoredMembershipOf<TypeConfig>,
    ) -> Result<()> {
        let [old, next] = membership.get_joint_config().as_slice() else {
            anyhow::bail!("expected a committed joint membership")
        };
        let slots = self.0.network.urls.len();
        let replaced: BTreeSet<_> = old
            .difference(next)
            .filter_map(|&id| voter_slot(id, slots))
            .collect();
        let abandoned = membership
            .membership()
            .non_write_voter_ids()
            .filter(|&id| voter_slot(id, slots).is_some_and(|slot| replaced.contains(&slot)))
            .collect();
        let mut edits = vec![ChangeMembers::ReplaceAllVoters(next.clone())];
        if !BTreeSet::is_empty(&abandoned) {
            edits.push(ChangeMembers::RemoveNodes(abandoned));
        }
        self.0
            .raft
            .change_membership_if(
                ChangeMembers::Batch(edits),
                false,
                [Precondition::LastMembershipLogId {
                    last_membership_log_id: *membership.log_id(),
                }],
            )
            .await?;
        Ok(())
    }

    pub(crate) fn finish_replacement(
        &self,
        mut request: Replacement,
    ) -> tokio::task::JoinHandle<()> {
        request.promote = true;
        let service = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                let Some(local) = service.upgrade() else {
                    return;
                };
                let views = local.disk.applied_membership();
                if request
                    .resolution(views.get_joint_config(), local.network.urls.len())
                    .is_some()
                {
                    return;
                }
                let local = Quorum(local);
                if local.leader_term().is_some() {
                    // The learner may itself win an election in the joint configuration.
                    if matches!(
                        local.replace(&request).await,
                        Ok(ReplacementStatus::Complete | ReplacementStatus::Superseded)
                    ) {
                        return;
                    }
                } else {
                    let net = local.0.network.clone();
                    let slot = voter_slot(request.old, net.urls.len());
                    drop(local);
                    for (i, url) in net.urls.iter().enumerate() {
                        if Some(i) == slot {
                            continue;
                        }
                        let response = net
                            .client
                            .post(format!("{url}/cluster/quorum/replacement"))
                            .bearer_auth(&net.token)
                            .timeout(Duration::from_secs(6))
                            .json(&request)
                            .send()
                            .await;
                        if let Ok(response) = response
                            && response.status().is_success()
                            && let Ok((generation, id, state)) =
                                response.json::<ReplacementReply>().await
                            && generation == request.generation
                            && id == request.new
                            && matches!(
                                state,
                                ReplacementStatus::Complete | ReplacementStatus::Superseded
                            )
                        {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    }

    pub(crate) fn voters(&self) -> Vec<BTreeSet<u64>> {
        self.0.disk.applied_membership().get_joint_config().clone()
    }

    pub(crate) async fn replace(&self, request: &Replacement) -> Result<ReplacementStatus> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.replace_on_leader(request))
            .await
            .context("membership operation timed out")?
    }

    async fn replace_on_leader(&self, request: &Replacement) -> Result<ReplacementStatus> {
        let raft = &self.0.raft;
        let slots = self.0.network.urls.len();
        let slot = voter_slot(request.old, slots).context("invalid original voter")?;
        ensure!(
            request.new > request.old
                && voter_slot(request.new, slots) == Some(slot)
                && !request.incarnation.is_nil(),
            "invalid replacement identity"
        );
        raft.ensure_linearizable(ReadPolicy::ReadIndex).await?;
        let membership = self.0.disk.applied_membership();
        let configs = membership.get_joint_config();
        ensure!(!configs.is_empty(), "missing committed voter configuration");
        let resolution = request.resolution(configs, slots);
        if resolution == Some(ReplacementStatus::Superseded) {
            return Ok(ReplacementStatus::Superseded);
        }
        let complete = resolution == Some(ReplacementStatus::Complete);
        ensure!(
            complete || configs[0].contains(&request.old),
            "original voter is no longer active"
        );

        // A random ID alone cannot guarantee uniqueness. Permanently bind it to one
        // durable disk before that disk starts Raft, even if enrollment is interrupted.
        let key = format!("!voter/{}", request.new);
        let disk = self.0.disk.clone();
        let read = Command::Get { key: key.clone() };
        match tokio::task::spawn_blocking(move || disk.query(&read)).await?? {
            Outcome::Object(o) => ensure!(
                o.value == request.incarnation.as_bytes(),
                "replacement ID already belongs to another disk"
            ),
            Outcome::Missing if !request.promote && !complete => {
                ensure!(
                    matches!(
                        raft.client_write(LogCommand::Inline(Command::Put {
                            key,
                            value: request.incarnation.as_bytes().to_vec(),
                            condition: Condition::Absent,
                        }))
                        .await?
                        .data,
                        Outcome::Stored(_)
                    ),
                    "retry replacement ID reservation"
                );
            }
            _ => anyhow::bail!("replacement disk was not reserved"),
        }
        if complete {
            return Ok(ReplacementStatus::Complete);
        }
        if !request.promote {
            return Ok(ReplacementStatus::Reserved);
        }
        // All membership edits compare against the committed configuration we examined.
        // A competing edit or a leadership change can be retried from the new view.
        let guard = || {
            [Precondition::LastMembershipLogId {
                last_membership_log_id: *membership.log_id(),
            }]
        };
        let mut target = configs[0].clone();
        target.remove(&request.old);
        target.insert(request.new);
        let other_learners: BTreeSet<_> = membership
            .membership()
            .non_write_voter_ids()
            .filter(|&id| id != request.new && voter_slot(id, slots) == Some(slot))
            .collect();
        if configs.len() == 2 {
            ensure!(
                configs[1] == target,
                "another membership change is in progress"
            );
            self.finish_joint(&membership).await?;
            return Ok(ReplacementStatus::Complete);
        } else if membership.membership().get_node(&request.new).is_none() {
            // Allow two competing disks to catch up independently. A single CAS promotes
            // the winner and removes the losing learner. Bound stale replication workers
            // if the operator loses multiple blank disks during admission.
            let nodes = [(request.new, BasicNode::new(&self.0.network.urls[slot]))].into();
            let mut edits = vec![ChangeMembers::AddNodes(nodes)];
            if other_learners.len() >= 2 {
                edits.push(ChangeMembers::RemoveNodes(
                    other_learners.into_iter().take(1).collect(),
                ));
            }
            raft.change_membership_if(ChangeMembers::Batch(edits), true, guard())
                .await?;
            return Ok(ReplacementStatus::CatchingUp);
        }
        let watermark = raft
            .metrics()
            .borrow_watched()
            .local_committed
            .map(|id| id.index);
        raft.wait(Some(Duration::from_secs(3)))
            .replication(request.new, watermark, u64::MAX)
            .await?;
        let mut edits = vec![ChangeMembers::ReplaceAllVoters(target)];
        if !other_learners.is_empty() {
            edits.push(ChangeMembers::RemoveNodes(other_learners));
        }
        raft.change_membership_if(ChangeMembers::Batch(edits), false, guard())
            .await?;
        Ok(ReplacementStatus::Complete)
    }
}
