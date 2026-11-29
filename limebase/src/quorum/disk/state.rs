use super::*;
use futures_util::{Stream, TryStreamExt};
use openraft::{
    EntryPayload, OptionalSend, RaftSnapshotBuilder,
    storage::{EntryResponder, RaftStateMachine},
    type_config::alias::{SnapshotMetaOf, StoredMembershipOf},
};
use redb::ReadTransaction;

type Meta = SnapshotMetaOf<TypeConfig>;
type Membership = StoredMembershipOf<TypeConfig>;

fn snapshot_meta(read: &ReadTransaction) -> Result<Meta> {
    let table = read.open_table(META)?;
    Ok(Meta {
        last_log_id: get(&table, "applied")?,
        last_membership: get(&table, "membership")?.unwrap_or_default(),
    })
}

impl Disk {
    pub(in crate::quorum) fn applied_membership(&self) -> Membership {
        self.membership.read().unwrap().clone()
    }

    pub(in crate::quorum) fn retired(&self, id: u64) -> bool {
        let slot = super::super::voter_slot(id, self.voters);
        let membership = self.membership.read().unwrap();
        !membership.get_joint_config().is_empty()
            && membership.get_joint_config().iter().all(|voters| {
                voters.iter().any(|&voter| {
                    super::super::voter_slot(voter, self.voters) == slot && voter > id
                })
            })
    }

    fn snapshot_view(&self) -> Result<Snapshot> {
        let view = self.db.begin_read()?;
        let meta = snapshot_meta(&view)?;
        // The table retains its read transaction, so metadata and rows refer
        // to the same applied prefix when a future transfer opens the snapshot.
        let snapshot = SnapshotFile::pinned(self.group, meta.clone(), view.open_table(OBJECTS)?);
        Ok(Snapshot { meta, snapshot })
    }

    fn publish(&self, snapshot: Snapshot) {
        let mut current = self.current.lock().unwrap();
        if current
            .as_ref()
            .is_none_or(|s| s.meta.last_log_id <= snapshot.meta.last_log_id)
        {
            *current = Some(snapshot);
        }
    }

    fn apply_entries(&self, entries: Vec<EntryResponder<TypeConfig>>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.begin_write()?;
        // OpenRaft synced the log and its commit cursor before sending this
        // prefix to apply. Recovery replays both if the view rolls back. A
        // durable log purge also flushes the applied view in the same redb.
        tx.set_durability(redb::Durability::None)?;
        let mut responses = Vec::new();
        let mut membership_update = None;
        {
            let mut meta = tx.open_table(META)?;
            let mut last = get::<LogId>(&meta, "applied")?;
            for (entry, responder) in entries {
                let index = entry.log_id.index;
                ensure!(
                    last.map_or(Some(0), |id| id.index.checked_add(1)) == Some(index),
                    "non-consecutive applied log"
                );
                last = Some(entry.log_id);
                let outcome = match entry.payload {
                    EntryPayload::Blank => Outcome::Missing,
                    EntryPayload::Normal(cmd) => mutate(&tx, entry.log_id, cmd.resolve()?)?,
                    EntryPayload::Membership(membership) => {
                        let membership = Membership::new(last, membership);
                        self.check_membership(&membership)?;
                        set(&mut meta, "membership", &membership)?;
                        membership_update = Some(membership);
                        Outcome::Missing
                    }
                };
                if let Some(responder) = responder {
                    responses.push((responder, outcome));
                }
            }
            set(&mut meta, "applied", &last.unwrap())?;
        }
        tx.commit()?;
        if let Some(membership) = membership_update {
            *self.membership.write().unwrap() = membership;
        }
        for (responder, outcome) in responses {
            responder.send(outcome);
        }
        Ok(())
    }

    fn check_membership(&self, membership: &Membership) -> Result<()> {
        ensure!(
            (1..=2).contains(&membership.get_joint_config().len())
                && membership.get_joint_config().iter().all(|set| {
                    let slots: std::collections::BTreeSet<_> = set
                        .iter()
                        .filter_map(|&id| super::super::voter_slot(id, self.voters))
                        .collect();
                    set.len() == self.voters
                        && slots.len() == self.voters
                        && set.iter().all(|id| membership.get_node(id).is_some())
                })
                && membership
                    .nodes()
                    .all(|(&id, _)| super::super::voter_slot(id, self.voters).is_some()),
            "invalid quorum membership or voter slots"
        );
        Ok(())
    }

    fn install(&self, meta: Meta, snapshot: SnapshotFile) -> Result<()> {
        let index = meta
            .last_log_id
            .context("snapshot has no applied log")?
            .index;
        self.check_membership(&meta.last_membership)?;
        ensure!(
            meta.last_membership
                .log_id()
                .is_some_and(|id| id.index <= index),
            "invalid snapshot membership position"
        );
        let tx = self.db.begin_write()?;
        {
            let mut state = tx.open_table(META)?;
            let applied = get::<LogId>(&state, "applied")?;
            ensure!(
                applied.is_none_or(|id| id.index < index || Some(id) == meta.last_log_id),
                "outdated or conflicting snapshot"
            );
            let mut objects = tx.open_table(OBJECTS)?;
            objects.retain(|_, _| false)?;
            snapshot.apply(self.group, &meta, |key, version, value| {
                ensure!(
                    version <= index && objects.insert(key, (version, value))?.is_none(),
                    "invalid snapshot row"
                );
                Ok(())
            })?;
            set(&mut state, "applied", &meta.last_log_id.unwrap())?;
            set(&mut state, "membership", &meta.last_membership)?;
        }
        tx.commit()?;
        *self.membership.write().unwrap() = meta.last_membership.clone();
        self.publish(Snapshot { meta, snapshot });
        Ok(())
    }
}

pub(in crate::quorum) struct Builder {
    disk: Disk,
    snapshot: Result<Snapshot>,
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    type SnapshotData = SnapshotFile;
    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        let snapshot = self
            .snapshot
            .as_ref()
            .map_err(|e| io::Error::other(e.to_string()))?
            .clone();
        self.disk.publish(snapshot.clone());
        Ok(snapshot)
    }
}

impl RaftStateMachine<TypeConfig> for Disk {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = Builder;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, Membership)> {
        let db = self.db.clone();
        blocking(move || {
            let meta = snapshot_meta(&db.begin_read()?)?;
            Ok((meta.last_log_id, meta.last_membership))
        })
        .await
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        // Limit dirty object pages in one redb transaction as well as decoded
        // command memory. Each successful prefix publishes its own applied cursor.
        const BATCH_BYTES: usize = 64 * 1024 * 1024;
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some(item) = entries.try_next().await? {
            let size = match &item.0.payload {
                EntryPayload::Normal(cmd) => cmd.bytes(),
                _ => 0,
            };
            if !batch.is_empty() && bytes + size > BATCH_BYTES {
                let disk = self.clone();
                let prefix = std::mem::take(&mut batch);
                blocking(move || disk.apply_entries(prefix)).await?;
                bytes = 0;
            }
            bytes += size;
            batch.push(item);
        }
        let disk = self.clone();
        blocking(move || disk.apply_entries(batch)).await
    }
    async fn get_snapshot_builder(&mut self) -> Builder {
        Builder {
            disk: self.clone(),
            snapshot: self.snapshot_view(),
        }
    }
    async fn install_snapshot(&mut self, meta: &Meta, snapshot: SnapshotFile) -> io::Result<()> {
        let disk = self.clone();
        let meta = meta.clone();
        blocking(move || disk.install(meta, snapshot)).await
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        let mut current = self.current.lock().unwrap();
        if current.is_none() {
            let snapshot = self.snapshot_view().map_err(io::Error::other)?;
            if snapshot.meta.last_log_id.is_some() {
                *current = Some(snapshot);
            }
        }
        Ok(current.clone())
    }
}
