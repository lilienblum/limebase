//! Publish only committed groups. Every leader sees the same ordered outbox.
//! Replaying a confirmed slot after failover or a lost PUT reply is harmless.
use super::*;
use crate::native_archive::{NativeArchive, NativeTip, incremental::encode};
use axum::{
    Json,
    response::{IntoResponse, Response},
};
use service::{Node, name_of};
use std::{collections::HashMap, time::Instant};

struct Cached {
    term: u64,
    image: projection::Image,
    tip: NativeTip,
    used: Instant,
}
type Cache = HashMap<String, Cached>;

impl Node {
    pub(super) fn archive(&self, name: &DatabaseName) -> Option<Database> {
        let root = self.cfg.archive.as_ref()?;
        let mut cache = self.archives.lock().unwrap();
        Some(
            cache
                .entry(name.mount_path())
                .or_insert_with(|| {
                    let prefix = name.storage_prefix(root.storage_prefix());
                    match &root.local_store {
                        Some(store) => Database::new_local(store.clone(), prefix, root.key),
                        None => Database::new(root.store.clone(), prefix, root.key),
                    }
                })
                .clone(),
        )
    }
    async fn prior_image(
        &self,
        name: &str,
        archive: &NativeArchive,
        tip: &NativeTip,
    ) -> Result<projection::Image> {
        let scratch = self.scratch();
        let key = self.cfg.key;
        let index = tip.position()?.0;
        if let Ok((mut image, _)) = projection::project(
            self.group.journal.clone(),
            scratch.clone(),
            name.to_owned(),
            index,
            None,
            key,
        )
        .await
        {
            let expected = tip.clone();
            let binding = archive.clone();
            let verified = tokio::task::spawn_blocking(move || {
                Ok::<_, anyhow::Error>(
                    encode::matches(&mut image, &binding, &expected)?.then_some(image),
                )
            })
            .await??;
            if let Some(image) = verified {
                return Ok(image);
            }
        }
        // The precise checkpoint layout may differ after reopening a writer.
        // Never use an unchecked dictionary to extend a published chain.
        let dir = archive.restore(tip, &scratch).await?;
        projection::Image::open(Arc::new(dir))
    }

    async fn export(
        self: &Arc<Self>,
        records: Vec<Record>,
        term: u64,
        cache: &mut Cache,
    ) -> Result<()> {
        let first = &records[0].meta;
        let owner = first.owner;
        let name = first.name.clone();
        let db = self.archive(&name_of(&name)?).context("missing archive")?;
        let archive = NativeArchive::new(&db, owner);
        // The single exporter can extend its own last successful interval.
        // Replays, full images and changes of term always rediscover the head.
        // Publication still checks the remote owner and signed predecessor.
        let mut previous = match cache.get(&name) {
            Some(c)
                if c.term == term
                    && archive.matches_head_hint(&c.tip)
                    && c.tip.position()?.0 < records[0].index
                    && records.iter().all(|r| r.meta.interval()) =>
            {
                Some(c.tip.clone())
            }
            _ => {
                ensure!(
                    db.claim_owner(owner).await? == owner,
                    "different archive owner"
                );
                archive.tip().await?
            }
        };
        let mut prune = false;
        let mut advanced_floor = false;
        // Retain scheduled full images. Only the final committed state in
        // this window needs an interval object, even across local rotations.
        let last = records.last().unwrap().index;
        for record in records {
            let m = &record.meta;
            let full = !m.interval();
            prune |= full;
            if !full && record.index != last {
                continue;
            }
            ensure!(
                m.owner == owner && m.name == name,
                "archive identity changed"
            );
            if let Some(t) = &previous {
                let (i, time) = t.position()?;
                if i == record.index {
                    ensure!(
                        time == m.stamp && t.receipt() == m.receipt,
                        "archive disagrees with journal"
                    );
                }
                if i >= record.index {
                    continue;
                }
            }
            let status = *self.group.status.borrow();
            ensure!(
                status.ready && status.term == term,
                "archive leadership changed"
            );
            let scratch = self.scratch();
            let key = self.cfg.key;
            let mut old = None;
            if !full {
                let tip = previous.as_ref().context("missing full backup")?;
                old = Some(match cache.remove(&name).filter(|c| c.tip == *tip) {
                    Some(c) => c.image,
                    None => self.prior_image(&name, &archive, tip).await?,
                });
            }
            let view = old.as_ref().and_then(|im| im.view.clone());
            let (mut image, cursor) = projection::project(
                self.group.journal.clone(),
                scratch.clone(),
                name.clone(),
                record.index,
                view,
                key,
            )
            .await?;
            let (stage, image, delta) = tokio::task::spawn_blocking(move || {
                let (stage, delta) = if let Some(mut prior) = old {
                    let stage = tempfile::tempdir_in(scratch)?;
                    let output = std::fs::File::create_new(stage.path().join("payload"))?;
                    let delta = encode::patch(&mut prior, &mut image, &key, output)?;
                    (Arc::new(stage), Some(delta))
                } else {
                    (image.full_directory()?, None)
                };
                anyhow::Ok((stage, image, delta))
            })
            .await??;
            let status = *self.group.status.borrow();
            ensure!(
                status.ready && status.term == term,
                "archive leadership changed"
            );
            let tip = archive
                .export_point(
                    previous.as_ref(),
                    &record,
                    stage,
                    cursor,
                    delta,
                    &self.recent,
                )
                .await?;
            // Only a new full image with two earlier generations can
            // move the receipt floor past the initial empty database.
            advanced_floor |= full && previous.as_ref().is_some_and(NativeTip::has_fallback);
            if name.starts_with("/sql/") {
                if cache.len() >= 16
                    && let Some(stale) = cache
                        .iter()
                        .min_by_key(|(_, c)| c.used)
                        .map(|(k, _)| k.clone())
                {
                    cache.remove(&stale);
                }
                cache.insert(
                    name.clone(),
                    Cached {
                        term,
                        image,
                        tip: tip.clone(),
                        used: Instant::now(),
                    },
                );
            }
            previous = Some(tip);
        }
        // Retry pruning on a lost response after a full image, including
        // when this leader inherits an already published outbox prefix.
        if self.cfg.prune && prune {
            // The writer may have been evicted while its upload waited.
            // Do not reopen every parked store when replaying old images.
            let writer = if advanced_floor {
                Some(self.mount(&name_of(&name)?, false, term).await?)
            } else {
                self.active_writer(&name).await
            };
            if let Some(writer) = writer {
                writer.db.prune_scheduled_backups(&db).await?;
            } else {
                db.prune_backups(&self.scratch(), true).await?;
            }
        }
        Ok(())
    }

    async fn export_window(
        self: &Arc<Self>,
        after: u64,
        through: u64,
        term: u64,
        cache: &mut Cache,
    ) -> Result<u64> {
        let journal = self.group.journal.clone();
        let records =
            tokio::task::spawn_blocking(move || journal.exports(after, through)).await??;
        let Some(last) = records.last() else {
            return Ok(through);
        };
        let end = last.index;
        let needs_fence = records.iter().any(|r| r.meta.interval());
        let mut stores = std::collections::BTreeMap::<String, Vec<Record>>::new();
        for r in records {
            stores.entry(r.meta.name.clone()).or_default().push(r);
        }
        // A shared trim watermark advances only once every interleaved
        // database in this committed window has a confirmed export.
        // Let healthy databases publish even if another prefix fails. Never
        // advance the shared trim/ack watermark across a failed export.
        let mut failure = None;
        for records in stores.into_values() {
            if let Err(err) = self.export(records, term, cache).await {
                let status = *self.group.status.borrow();
                if !status.ready || status.term != term {
                    return Err(err);
                }
                failure.get_or_insert(err);
            }
        }
        if let Some(err) = failure {
            return Err(err);
        }
        // Retention cannot pass an interval without later full images.
        // Only a newer leader can publish those while this worker is stalled.
        // Fence the whole batch after its PUTs, before acknowledging a backup
        // or allowing Raft log trimming. One ReadIndex, even for many stores.
        if needs_fence {
            ensure!(
                self.group.barrier(term).await? >= end,
                "archive quorum behind"
            );
            let status = *self.group.status.borrow();
            ensure!(
                status.ready && status.term == term,
                "archive leadership changed"
            );
        }
        Ok(end)
    }

    pub(super) async fn diagnostics(&self, name: &DatabaseName) -> Result<Response> {
        let status = self
            .topology
            .describe(consensus::Status::observe(&self.group.status));
        let local = self.group.journal.latest(&name.mount_path())?;
        let revision = local
            .as_ref()
            .and_then(|(_, m)| m.receipt)
            .map_or(0, |r| r.revision);
        let mut remote = None;
        if let Some((_, m)) = &local
            && let Some(db) = self.archive(name)
        {
            remote = NativeArchive::new(&db, m.owner)
                .timed_tip()
                .await
                .ok()
                .flatten();
        }
        Ok(Json(serde_json::json!({"storage_mode":"raft","raft":status,
            "applied_revision":revision,
            "commit_micros":local.map(|(_,m)|m.stamp),
            "archived_revision":remote.map(|(_,_,r)|r.map_or(0,|r|r.revision)),
            "archived_micros":remote.map(|(_,t,_)|t)}))
        .into_response())
    }
    pub(super) async fn backup(
        self: &Arc<Self>,
        name: &DatabaseName,
        term: u64,
    ) -> Result<Response> {
        ensure!(self.cfg.archive.is_some(), "no archive");
        let writer = self.mount(name, false, term).await?;
        let target = writer.db.committed_head().await?.map_or(0, |r| r.revision);
        let (mut index, m) = self
            .group
            .journal
            .latest(&name.mount_path())?
            .context("missing journal")?;
        if !m.export {
            index = writer
                .db
                .native_primary
                .as_ref()
                .unwrap()
                .publish_image(true)
                .await?;
        }
        self.flush.notify_one();
        tokio::time::timeout(Duration::from_secs(120), async {
            while self.group.archived.load(Ordering::Acquire) < index {
                let status = *self.group.status.borrow();
                ensure!(status.ready && status.term == term, "leadership changed");
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        Ok(Json(crate::cluster::BackupResult {
            target_revision: target,
            archived_revision: target,
        })
        .into_response())
    }
}

// This worker never holds the archive map over object-store I/O and does not
// gate publication, the journal trim watermark, or a Raft acknowledgement.
fn start_compaction(node: &Arc<Node>) {
    let weak = Arc::downgrade(node);
    tokio::spawn(async move {
        let mut compacted = HashMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let Some(node) = weak.upgrade() else { break };
            if !node.group.status.borrow().ready {
                continue;
            }
            let work: Vec<_> = node
                .archives
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(name, db)| {
                    let closed = db.closed_intervals();
                    let after = compacted.get(name).copied().unwrap_or_default();
                    (closed > after).then(|| (name.clone(), db.clone(), after, closed))
                })
                .collect();
            for (name, db, after, closed) in work {
                if !node.group.status.borrow().ready {
                    break;
                }
                match db.compact_intervals(after, closed, &node.recent).await {
                    Ok(end) => {
                        compacted.insert(name, end);
                    }
                    Err(e) => eprintln!("Archive compaction for {name} will retry: {e:#}"),
                }
            }
        }
    });
}

pub(super) fn start(node: &Arc<Node>) {
    start_compaction(node);
    let weak = Arc::downgrade(node);
    tokio::spawn(async move {
        let mut cache = Cache::new();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let Some(node) = weak.upgrade() else { break };
            // Assemble a short interval of committed records without
            // delaying Raft acknowledgements. A manual backup wakes early.
            tokio::select! {
                _ = tick.tick() => {}
                _ = node.flush.notified() => {}
            }
            let status = *node.group.status.borrow();
            cache.retain(|_, c| {
                status.ready && c.term == status.term && c.used.elapsed() < Duration::from_secs(120)
            });
            let mut after = node.group.archived.load(Ordering::Acquire);
            while status.ready && after < status.committed {
                match node
                    .export_window(after, status.committed, status.term, &mut cache)
                    .await
                {
                    Ok(end) => {
                        node.group.archived.fetch_max(end, Ordering::AcqRel);
                        after = end;
                    }
                    Err(e) => {
                        // An ambiguous window must rediscover the winning slots.
                        cache.clear();
                        eprintln!("Archive export will retry: {e:#}");
                        break;
                    }
                }
            }
            drop(node);
        }
    });
    let weak = Arc::downgrade(node);
    tokio::spawn(async move {
        let mut due = HashMap::new();
        let mut scanned = 0;
        let mut term = 0;
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let Some(node) = weak.upgrade() else { break };
            let s = *node.group.status.borrow();
            if !s.ready {
                continue;
            }
            if s.term != term {
                term = s.term;
                scanned = 0;
                due.clear();
            }
            if s.committed > scanned {
                let Ok(changes) = node.group.journal.changed(scanned, s.committed) else {
                    continue;
                };
                for m in changes {
                    if !m.dirty {
                        due.remove(&m.name);
                    } else {
                        let default_secs = if m.name.starts_with("/kv/") {
                            3600
                        } else {
                            86400
                        };
                        let period = node
                            .cfg
                            .interval
                            .unwrap_or(Duration::from_secs(default_secs));
                        due.entry(m.name).or_insert_with(|| Instant::now() + period);
                    }
                }
                scanned = s.committed;
            }
            let ready: Vec<_> = due
                .iter()
                .filter(|(_, at)| **at <= Instant::now())
                .map(|(k, _)| k.clone())
                .collect();
            for key in ready {
                if !node
                    .group
                    .journal
                    .latest(&key)
                    .ok()
                    .flatten()
                    .is_some_and(|(_, m)| m.dirty)
                {
                    continue;
                }
                let Ok(name) = name_of(&key) else { continue };
                let Ok(mount) = node.mount(&name, false, s.term).await else {
                    continue;
                };
                if mount
                    .db
                    .native_primary
                    .as_ref()
                    .unwrap()
                    .publish_image(true)
                    .await
                    .is_ok()
                {
                    due.remove(&key);
                }
            }
        }
    });
}
