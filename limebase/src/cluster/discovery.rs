//! The lease references an immutable directory. A discovered member can relay its last
//! verified snapshot during a bucket outage. Only the lease owner can publish.
use super::*;

mod directory;
use futures_util::{StreamExt, stream};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{ErrorKind, Write},
    sync::atomic::Ordering,
};

pub(super) fn normalize(url: &mut Url) -> Result<()> {
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.as_str().len() <= 2048,
        "cluster addresses must be HTTP(S) base URLs without credentials, queries or fragments"
    );
    ensure!(
        url.scheme() != "https" || cfg!(feature = "replication-tls"),
        "HTTPS peers require a build with TLS support"
    );
    if !url.path().ends_with('/') {
        url.path_segments_mut().expect("HTTP base URL").push("");
    }
    Ok(())
}

// Publish a fully written ID without ever replacing a concurrent initializer's ID.
pub(crate) fn node_id(root: &Path) -> Result<Uuid> {
    std::fs::create_dir_all(root)?;
    let path = root.join(".limebase-node-id");
    let read = || -> Result<Uuid> {
        let value = std::fs::read_to_string(&path)?;
        let id = Uuid::parse_str(value.trim()).context("invalid persisted node ID")?;
        ensure!(!id.is_nil(), "nil persisted node ID");
        Ok(id)
    };
    match std::fs::metadata(&path) {
        Ok(_) => return read(),
        Err(err) if err.kind() == ErrorKind::NotFound => (),
        Err(err) => return Err(err.into()),
    }
    let id = Uuid::new_v4();
    let tmp = root.join(format!(".limebase-node-{id}.tmp"));
    let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
    let publish = (|| -> Result<()> {
        writeln!(file, "{id}")?;
        file.sync_all()?;
        match std::fs::hard_link(&tmp, &path) {
            Ok(()) => {
                #[cfg(unix)]
                File::open(root)?.sync_all()?;
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => (),
            Err(err) => return Err(err.into()),
        }
        Ok(())
    })();
    let _ = std::fs::remove_file(tmp);
    publish?;
    read()
}

#[derive(Default)]
pub(super) struct DirectoryCache {
    authoritative: Option<Arc<ClusterDirectory>>,
    hint: Option<Arc<ClusterDirectory>>,
}

#[derive(Serialize, Deserialize)]
pub struct PeerDirectory {
    deployment: String,
    #[serde(flatten)]
    snapshot: ClusterDirectory,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Arrival {
    id: Uuid,
    address: String,
    deployment: String,
}

#[derive(Clone, Serialize, Deserialize)]
enum Edit {
    Promote(Vec<Uuid>),
    Prune(Uuid),
    Retire(Uuid),
    Leave(Uuid),
}

#[derive(Serialize, Deserialize)]
pub struct Proposal {
    leader: Uuid,
    epoch: Receipt,
    directory: Receipt,
    challenge: Uuid,
    edit: Edit,
}

#[derive(Serialize, Deserialize)]
pub struct Endorsement {
    voter: Uuid,
    challenge: Uuid,
    directory: Receipt,
}

impl Control {
    async fn send<T: Serialize + ?Sized>(
        &self,
        peer: &Url,
        path: &str,
        value: &T,
    ) -> Result<reqwest::Response> {
        Ok(self
            .client
            .post(peer.join(path)?)
            .bearer_auth(&self.secret)
            .timeout(FAILOVER)
            .json(value)
            .send()
            .await?
            .error_for_status()?)
    }

    async fn publish(
        &self,
        grant: &ClusterLeadership,
        version: Option<Receipt>,
        members: BTreeMap<Uuid, ClusterMember>,
    ) -> Result<()> {
        let next = grant.update_directory(version, members).await?;
        self.observe_directory(Some(next));
        Ok(())
    }

    async fn admit(&self, arrival: &Arrival) -> Result<()> {
        let mut url = Url::parse(&arrival.address)?;
        normalize(&mut url)?;
        ensure!(
            !arrival.id.is_nil() && url.as_str() == arrival.address,
            "invalid joining member"
        );
        let _guard = self.changes.lock().await;
        let grant = self
            .membership_lease()
            .context("only the leader admits members")?;
        let directory = self.authoritative_directory();
        let version = directory.as_ref().map(|d| d.version);
        let mut members = directory
            .as_ref()
            .map(|d| d.members.clone())
            .unwrap_or_default();
        let old = members.get(&arrival.id);
        if old.and_then(|m| m.address.as_deref()) == Some(url.as_str()) {
            return Ok(());
        }
        if arrival.id != self.id || url != self.node {
            ensure!(
                arrival.id != self.id && url != self.node,
                "node identity or address already in use"
            );
            ensure!(
                self.peer_status(&url)
                    .await
                    .is_some_and(|s| s.id == arrival.id && !s.leaving),
                "could not verify joining member at its advertised URL"
            );
        }
        if let Some(old_url) = old
            .and_then(|m| m.address.as_ref())
            .and_then(|s| Url::parse(s).ok())
        {
            ensure!(
                !self
                    .peer_status(&old_url)
                    .await
                    .is_some_and(|s| s.id == arrival.id && !s.leaving),
                "previous address is still serving the same identity"
            );
        }
        let voter = old.is_some_and(|m| m.voter) || (version.is_none() && arrival.id == self.id);
        // A replacement disk at an existing URL is a different identity.
        // Require a positive callback at that very URL before displacing the
        // old route, including when this process owns the new grant.
        if let Some((occupant, entry)) = members
            .iter_mut()
            .find(|(_, m)| m.address.as_deref() == Some(url.as_str()))
        {
            ensure!(
                self.peer_status(&url)
                    .await
                    .is_some_and(|p| p.id == arrival.id && !p.leaving),
                "cannot verify replacement identity"
            );
            if entry.voter {
                entry.address = None;
            } else {
                let occupant = *occupant;
                members.remove(&occupant);
            }
        }
        ensure!(
            version.is_some() || voter,
            "leader has not initialized its directory"
        );
        members.insert(
            arrival.id,
            ClusterMember {
                address: Some(url.into()),
                voter,
            },
        );
        self.publish(&grant, version, members).await
    }

    async fn agrees(&self, directory: &ClusterDirectory, edit: &Edit) -> bool {
        match edit {
            Edit::Promote(ids) => {
                !ids.is_empty()
                    && ids.iter().all(|id| {
                        directory
                            .members
                            .get(id)
                            .is_some_and(|m| !m.voter && m.address.is_some())
                    })
            }
            Edit::Prune(id) => directory
                .members
                .get(id)
                .and_then(|m| m.address.as_deref())
                .is_some_and(|address| self.stale(*id, address)),
            Edit::Retire(id) => directory
                .members
                .get(id)
                .is_some_and(|m| m.address.is_none()),
            Edit::Leave(id) => {
                if *id == self.id {
                    return self.leaving.load(Ordering::Acquire);
                }
                let Some(url) = self.address(*id) else {
                    return false;
                };
                self.peer_status(&url)
                    .await
                    .is_some_and(|s| s.id == *id && s.leaving)
            }
        }
    }

    async fn reconfigure(
        &self,
        expected: Receipt,
        edit: Edit,
        witness: Option<Uuid>,
    ) -> Result<()> {
        let grant = self
            .membership_lease()
            .context("only the leader changes membership")?;
        let directory = self.authoritative_directory().context("no directory")?;
        ensure!(directory.version == expected, "directory changed");
        let mut next = directory.members.clone();
        match &edit {
            Edit::Promote(ids) => {
                for id in ids {
                    next.get_mut(id).context("missing member")?.voter = true;
                }
            }
            Edit::Prune(id) => {
                let m = next.get_mut(id).context("missing member")?;
                if m.voter {
                    m.address = None;
                } else {
                    next.remove(id);
                }
            }
            Edit::Leave(id) | Edit::Retire(id) => {
                next.remove(id).context("missing member")?;
            }
        }
        ensure!(
            next.values().any(|m| m.voter),
            "cannot remove the last voter"
        );
        ensure!(
            self.agrees(&directory, &edit).await,
            "membership change lacks local verification"
        );
        let proposal = Proposal {
            epoch: grant.epoch(),
            directory: expected,
            challenge: Uuid::new_v4(),
            leader: self.id,
            edit,
        };
        // Removing only a route requires two independent failure observations.
        // A voter-set change requires an explicit majority of the *old* voters,
        // including unreachable and tombstoned voters in the denominator.
        let prune = matches!(proposal.edit, Edit::Prune(_));
        let voters = directory.members.values().filter(|m| m.voter).count();
        let required = if prune { 2 } else { voters / 2 + 1 };
        let mut count = usize::from(prune || self.is_active_voter(&directory));
        if count < required {
            let members: Vec<_> = directory
                .members
                .iter()
                .filter(|(id, m)| {
                    **id != self.id
                        && if prune {
                            Some(**id) == witness
                        } else {
                            m.voter
                        }
                })
                .filter_map(|(id, m)| Some((*id, Url::parse(m.address.as_deref()?).ok()?)))
                .collect();
            let mut remaining = members.len();
            ensure!(
                count + remaining >= required,
                "unreachable membership quorum"
            );
            let mut votes = stream::iter(members)
                .map(|(id, url)| {
                    let proposal = &proposal;
                    async move {
                        let vote = tokio::time::timeout(
                            2 * TICK,
                            self.send(&url, "cluster/v1/endorse", proposal),
                        )
                        .await
                        .ok()?
                        .ok()?
                        .json::<Endorsement>()
                        .await
                        .ok()?;
                        (vote.voter == id
                            && vote.challenge == proposal.challenge
                            && vote.directory == expected)
                            .then_some(())
                    }
                })
                .buffer_unordered(16);
            while let Some(vote) = votes.next().await {
                remaining -= 1;
                if vote.is_some() {
                    count += 1;
                    if count >= required {
                        break;
                    }
                }
                if count + remaining < required {
                    break;
                }
            }
        }
        ensure!(count >= required, "insufficient membership approvals");
        let _guard = self.changes.lock().await;
        ensure!(
            self.authoritative_directory()
                .is_some_and(|d| d.version == expected),
            "directory changed"
        );
        self.publish(&grant, Some(expected), next).await
    }

    pub(super) async fn change(
        &self,
        expected: Receipt,
        id: Uuid,
        before: ClusterMember,
        after: Option<ClusterMember>,
        witness: Option<Uuid>,
    ) -> Result<()> {
        let directory = self.directory().context("no directory")?;
        ensure!(
            directory.version == expected && directory.members.get(&id) == Some(&before),
            "directory changed"
        );
        let edit = match after {
            Some(new)
                if new.address.is_none()
                    && before.address.is_some()
                    && new.voter == before.voter =>
            {
                Edit::Prune(id)
            }
            None if before.address.is_none() => Edit::Retire(id),
            None if !before.voter => Edit::Prune(id),
            _ => anyhow::bail!("invalid stale member change"),
        };
        self.reconfigure(expected, edit, witness).await
    }

    async fn depart(&self, arrival: &Arrival) -> Result<()> {
        let Some(directory) = self.directory() else {
            return Ok(());
        };
        let Some(previous) = directory.members.get(&arrival.id) else {
            return Ok(());
        };
        ensure!(
            previous.address.as_deref() == Some(&arrival.address),
            "departing address changed"
        );
        self.reconfigure(directory.version, Edit::Leave(arrival.id), None)
            .await
    }

    pub(super) async fn leave(&self) -> Result<()> {
        self.leaving.store(true, Ordering::Release);
        let arrival = Arrival {
            id: self.id,
            address: self.node.to_string(),
            deployment: self.deployment.clone(),
        };
        if self.membership_lease().is_some() {
            return self.depart(&arrival).await;
        }
        let leader = self
            .elected
            .borrow()
            .leader
            .clone()
            .context("unknown leader")?;
        self.send(&leader, "cluster/v1/leave", &arrival).await?;
        Ok(())
    }
}

impl Coordinator {
    pub fn directory(&self) -> Result<PeerDirectory, StatusCode> {
        let state = &self.0.state;
        Ok(PeerDirectory {
            deployment: state.deployment.clone(),
            snapshot: (*state.directory().ok_or(StatusCode::SERVICE_UNAVAILABLE)?).clone(),
        })
    }

    pub async fn join(&self, arrival: Arrival) -> Result<PeerDirectory, StatusCode> {
        let state = &self.0.state;
        if arrival.deployment != state.deployment {
            return Err(StatusCode::CONFLICT);
        }
        state
            .admit(&arrival)
            .await
            .map_err(|_| StatusCode::CONFLICT)?;
        self.directory()
    }

    pub async fn depart(&self, arrival: Arrival) -> StatusCode {
        if arrival.deployment != self.0.state.deployment {
            return StatusCode::CONFLICT;
        }
        match self.0.state.depart(&arrival).await {
            Ok(()) => StatusCode::NO_CONTENT,
            Err(_) => StatusCode::CONFLICT,
        }
    }

    pub async fn endorse(&self, request: Proposal) -> Result<Endorsement, StatusCode> {
        let state = &self.0.state;
        let directory = state
            .authoritative_directory()
            .ok_or(StatusCode::CONFLICT)?;
        let (epoch, leader) = {
            let elected = state.elected.borrow();
            (elected.epoch, elected.leader.clone())
        };
        if epoch != Some(request.epoch)
            || leader.is_none()
            || state.address(request.leader) != leader
            || directory.version != request.directory
            || (!matches!(request.edit, Edit::Prune(_)) && !state.is_active_voter(&directory))
            || !state.agrees(&directory, &request.edit).await
        {
            return Err(StatusCode::CONFLICT);
        }
        Ok(Endorsement {
            voter: state.id,
            challenge: request.challenge,
            directory: request.directory,
        })
    }
}

pub(super) async fn discover(state: Arc<Control>) {
    let mut elected = state.elected.subscribe();
    let mut timer = tokio::time::interval(TICK);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let arrival = Arrival {
        id: state.id,
        address: state.node.to_string(),
        deployment: state.deployment.clone(),
    };
    loop {
        tokio::select! { _ = timer.tick() => (), _ = elected.changed() => () }
        if state.leaving.load(Ordering::Acquire) {
            continue;
        }
        let (leader, owner) = {
            let e = elected.borrow_and_update();
            (e.leader.clone(), e.leadership.is_some())
        };
        if owner {
            if !state.authoritative_directory().is_some_and(|d| {
                d.members
                    .get(&state.id)
                    .is_some_and(|m| m.address.as_deref() == Some(state.node.as_str()))
            }) && let Err(err) = state.admit(&arrival).await
            {
                state
                    .authority_root
                    .warn(module_path!(), format_args!("Cluster admission: {err}"));
            }
            if let Some(directory) = state.authoritative_directory() {
                let learners: Vec<_> = directory
                    .members
                    .iter()
                    .filter(|(_, m)| !m.voter && m.address.is_some())
                    .map(|(id, _)| *id)
                    .collect();
                if !learners.is_empty() {
                    let _ = state
                        .reconfigure(directory.version, Edit::Promote(learners), None)
                        .await;
                }
            }
        } else if let Some(leader) = leader
            && leader != state.node
            && state.address(state.id).as_ref() != Some(&state.node)
            && let Ok(reply) = state.send(&leader, "cluster/v1/join", &arrival).await
            && let Ok(response) = reply.json::<PeerDirectory>().await
        {
            state.install_hint(response);
        }
    }
}

#[cfg(test)]
mod tests;
