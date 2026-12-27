//! Compact closed runs of 64 SQL confirmations. A bundle contains the exact
//! original signed bytes, including each inline patch. Its successor remains
//! discoverable under through/ until a still newer run closes. No mutable index.
use super::*;
use std::sync::atomic::Ordering;

const WIDTH: u64 = 64;
const PACKED: &[u8; 4] = b"LBB2";
const PREFIX: usize = PACKED.len() + 32;
const RAW_LIMIT: usize = WIDTH as usize * (4 + MAX_CONFIRMATION);
const LIMIT: usize = RAW_LIMIT + RAW_LIMIT / 64 + 1024;
const DOMAIN: &[u8] = b"limebase/archive/v1/interval-bundle";

// A node-wide staging buffer for compaction only, never a source for
// recovery, tip discovery or permission to delete. At most 4 MiB of sealed
// confirmations. Large or evicted entries use the ordinary object-store path.
#[cfg(feature = "ha")]
#[derive(Default)]
pub(crate) struct RecentPoints {
    inner: std::sync::Mutex<Staged>,
}

#[cfg(feature = "ha")]
#[derive(Default)]
struct Staged {
    entries: std::collections::VecDeque<(Uuid, u64, Bytes)>,
    bytes: usize,
}

#[cfg(feature = "ha")]
impl RecentPoints {
    const BUDGET: usize = 4 * 1024 * 1024;
    // Leave room for a whole run and its successor. An oversized point
    // should not displace an entire small run immediately before sealing it.
    const MAX_POINT: usize = Self::BUDGET / (WIDTH as usize + 1);

    pub(super) fn remember(&self, owner: Uuid, seq: u64, wire: Bytes) {
        if wire.len() > Self::MAX_POINT {
            return;
        }
        let mut staged = self.inner.lock().unwrap();
        while staged.entries.len() >= 1024 || staged.bytes + wire.len() > Self::BUDGET {
            let (_, _, evicted) = staged.entries.pop_front().expect("point fits by itself");
            staged.bytes -= evicted.len();
        }
        staged.bytes += wire.len();
        staged.entries.push_back((owner, seq, wire));
    }

    fn take(&self, owner: Uuid, first: u64, last: u64) -> std::collections::BTreeMap<u64, Bytes> {
        let mut staged = self.inner.lock().unwrap();
        let Staged { entries, bytes } = &mut *staged;
        let mut run = std::collections::BTreeMap::new();
        entries.retain(|(id, seq, wire)| {
            if *id == owner && (first..=last).contains(seq) {
                *bytes -= wire.len();
                run.insert(*seq, wire.clone());
                return false;
            }
            true
        });
        run
    }
}

fn start(seq: u64) -> u64 {
    seq - (seq - 1) % WIDTH
}

fn missing(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref::<object_store::Error>(),
        Some(object_store::Error::NotFound { .. })
    )
}

impl NativeArchive {
    pub(super) fn bundles(&self) -> Key {
        self.root.clone().join("intervals")
    }

    pub(super) fn bundle_key(&self, first: u64) -> Key {
        self.bundles().join(format!("{first:020}"))
    }

    pub(super) fn bundle_last(first: u64) -> Result<u64> {
        ensure!(
            first > 0 && start(first) == first,
            "unaligned interval bundle"
        );
        first
            .checked_add(WIDTH - 1)
            .context("interval bundle overflow")
    }

    pub(super) fn note_sql(&self, tip: &NativeTip) {
        if tip.manifest.point.as_ref().is_some_and(|p| p.sql) {
            self.db
                .publications
                .native_sql_sequence
                .fetch_max(tip.manifest.sequence, Ordering::Relaxed);
        }
    }

    // Zero fields that are exact functions of other bytes in the run. The
    // first record anchors the chain. Keep the original serialized body,
    // including the engine cursor, independent of future codec versions.
    fn transform(&self, mut raw: &mut [u8], restore: bool) -> Result<()> {
        let mut previous: Option<[u8; 32]> = None;
        for _ in 0..WIDTH {
            ensure!(raw.len() >= 4, "short bundled length");
            let n = u32::from_le_bytes(raw[..4].try_into()?) as usize;
            ensure!(
                (2 + TAG_SIZE..=MAX_CONFIRMATION).contains(&n) && raw.len() - 4 >= n,
                "invalid bundled length"
            );
            let (record, rest) = raw[4..].split_at_mut(n);
            raw = rest;
            let end = 2 + u16::from_le_bytes(record[..2].try_into()?) as usize;
            ensure!((2 + TAG_SIZE..=n).contains(&end), "invalid bundled header");
            let (header, payload) = record[2..].split_at_mut(end - 2);
            let (tag, body) = header.split_at_mut(TAG_SIZE);
            let current: [u8; 32] = tag[..].try_into()?;
            if let Some(parent) = previous
                && !payload.is_empty()
                && let Some(fields) = incremental::parent_and_digest(body)?
            {
                if restore {
                    fields[..32].copy_from_slice(&parent);
                    fields[32..].copy_from_slice(&Sha256::digest(payload));
                    tag.copy_from_slice(&signature(&self.db, MANIFEST_DOMAIN, body));
                } else {
                    fields.fill(0);
                    tag.fill(0);
                }
            }
            previous = Some(if restore {
                tag[..].try_into()?
            } else {
                current
            });
        }
        ensure!(raw.is_empty(), "trailing bundle data");
        Ok(())
    }

    fn decode_bundle(&self, first: u64, wire: Bytes) -> Result<Vec<Confirmation>> {
        let end = Self::bundle_last(first)?;
        ensure!(
            wire.len() > TAG_SIZE && wire.len() <= LIMIT,
            "bad interval bundle length"
        );
        let (tag, compressed) = wire.split_at(TAG_SIZE);
        signature_mac(&self.db, DOMAIN, compressed)
            .verify_slice(tag)
            .context("invalid interval bundle signature")?;
        // Only interpret the compact layout after verifying the bundle MAC.
        let mut decoded = zstd::bulk::decompress(compressed, RAW_LIMIT + PREFIX)?;
        let mut raw = if decoded.starts_with(PACKED) {
            ensure!(decoded.len() >= PREFIX, "short compact bundle");
            let (header, records) = decoded.split_at_mut(PREFIX);
            self.transform(records, true)?;
            ensure!(
                Sha256::digest(&*records)[..] == header[4..],
                "changed interval bundle bytes"
            );
            Bytes::from(decoded).slice(PREFIX..)
        } else {
            Bytes::from(decoded)
        };
        let mut entries: Vec<Confirmation> = Vec::with_capacity(WIDTH as usize);
        for sequence in first..=end {
            ensure!(raw.len() >= 4, "truncated bundle");
            let n = u32::from_le_bytes(raw.split_to(4).as_ref().try_into()?) as usize;
            ensure!(
                n <= MAX_CONFIRMATION && raw.len() >= n,
                "invalid bundled confirmation"
            );
            let c = self.parse_confirmation(sequence, raw.split_to(n), n, true)?;
            ensure!(
                c.tip.manifest.point.as_ref().is_some_and(|p| p.sql),
                "expected SQL interval"
            );
            if let Some(previous) = entries.last() {
                ensure!(
                    previous.tip.manifest.checkpoint == c.tip.manifest.checkpoint,
                    "interval bundle crosses independent backups"
                );
                c.tip.manifest.follows(&previous.tip)?;
            }
            if !c.inline.is_empty() {
                incremental::check_inline(&c.tip.manifest, &c.inline)?;
            }
            entries.push(c);
        }
        ensure!(raw.is_empty(), "extra interval bundle bytes");
        Ok(entries)
    }

    async fn bundle(&self, first: u64) -> Result<Option<Vec<Confirmation>>> {
        match self.body(&self.bundle_key(first), LIMIT).await {
            Ok(wire) => {
                let archive = self.clone();
                tokio::task::spawn_blocking(move || archive.decode_bundle(first, wire))
                    .await?
                    .map(Some)
            }
            Err(e) if missing(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    // A delayed writer can recreate a deleted loose marker. When a range is
    // closed, its immutable bundle takes precedence over any loose copy.
    async fn closed_bundle(&self, seq: u64) -> Result<Option<Vec<Confirmation>>> {
        let known = self
            .db
            .publications
            .native_sql_sequence
            .load(Ordering::Relaxed);
        if known > 0 && start(seq) < start(known) {
            self.bundle(start(seq)).await
        } else {
            Ok(None)
        }
    }

    async fn loose_or_raced(&self, seq: u64, header: Option<usize>) -> Result<Confirmation> {
        match self.loose_confirmation(seq, header).await {
            // Publication can finish between a negative lookup and GET.
            Err(e) if missing(&e) => match self.bundle(start(seq)).await? {
                Some(mut entries) => Ok(entries.swap_remove((seq - start(seq)) as usize)),
                None => Err(e),
            },
            other => other,
        }
    }

    pub(super) async fn confirmation(&self, seq: u64, inline: bool) -> Result<Confirmation> {
        self.read_confirmation(seq, (!inline).then_some(MAX_HEADER))
            .await
    }

    pub(super) async fn read_confirmation(
        &self,
        seq: u64,
        header: Option<usize>,
    ) -> Result<Confirmation> {
        ensure!(seq > 0, "invalid native sequence");
        if let Some(mut entries) = self.closed_bundle(seq).await? {
            return Ok(entries.swap_remove((seq - start(seq)) as usize));
        }
        self.loose_or_raced(seq, header).await
    }

    pub(super) async fn replay_intervals(
        &self,
        mut current: NativeTip,
        tip: &NativeTip,
        dir: &Path,
    ) -> Result<NativeTip> {
        let last = tip.manifest.sequence;
        while current.manifest.sequence < last {
            let seq = current.manifest.sequence + 1;
            let first = start(seq);
            let end = first.saturating_add(WIDTH - 1).min(last);
            if let Some(entries) = self.closed_bundle(seq).await? {
                for c in entries
                    .into_iter()
                    .skip((seq - first) as usize)
                    .take((end - seq + 1) as usize)
                {
                    current = self.apply_interval(&current, c, dir).await?;
                }
            } else {
                // Don't probe an unbundled run on every point. Bound prefetch
                // even when individual patches are at the inline limit.
                let entries = stream::iter(seq..=end)
                    .map(|n| self.loose_or_raced(n, None))
                    .buffered(PART_DOWNLOADS);
                tokio::pin!(entries);
                while let Some(c) = entries.try_next().await? {
                    current = self.apply_interval(&current, c, dir).await?;
                }
            }
        }
        Ok(current)
    }

    async fn apply_interval(
        &self,
        previous: &NativeTip,
        c: Confirmation,
        dir: &Path,
    ) -> Result<NativeTip> {
        c.tip
            .manifest
            .follows(previous)
            .context(NativeHistoryConflict)?;
        self.apply_patch(&c.tip.manifest, dir, c.inline).await?;
        Ok(c.tip)
    }
}

#[cfg(feature = "ha")]
impl Database {
    // A later, already confirmed marker must exist. Never collect the tip.
    pub(crate) fn closed_intervals(&self) -> u64 {
        self.publications
            .native_sql_sequence
            .load(Ordering::Relaxed)
            .saturating_sub(1)
            / WIDTH
            * WIDTH
    }

    /// Process at most one run per pass. A restart discovers the oldest
    /// surviving loose marker, including a partially collected bundle.
    pub(crate) async fn compact_intervals(
        &self,
        after: u64,
        closed: u64,
        recent: &RecentPoints,
    ) -> Result<u64> {
        ensure!(
            !self.is_read_only() && closed <= self.closed_intervals(),
            "invalid compaction boundary"
        );
        let owner = self.read_owner().await?.context("missing archive owner")?;
        let archive = NativeArchive::new(self, owner);
        let floor = archive.floor_after(1).await?;
        let mut first = after
            .max((floor - 1).div_ceil(WIDTH).saturating_mul(WIDTH))
            .saturating_add(1);
        if after == 0 {
            let mut markers = self.store.list(Some(&archive.root.clone().join("through")));
            let mut candidate = None;
            while let Some(m) = markers.try_next().await? {
                let seq: u64 = m.location.filename().context("missing marker")?.parse()?;
                ensure!(
                    seq > 0 && m.location == archive.marker(seq),
                    "invalid marker"
                );
                if seq >= first && seq <= closed {
                    candidate = Some(candidate.map_or(seq, |n: u64| n.min(seq)));
                }
            }
            let Some(seq) = candidate else {
                return Ok(closed);
            };
            first = start(seq);
        }
        if first > closed {
            return Ok(closed);
        }
        archive.compact_run(first, recent).await?;
        NativeArchive::bundle_last(first)
    }
}

#[cfg(feature = "ha")]
impl NativeArchive {
    async fn compact_run(&self, first: u64, recent: &RecentPoints) -> Result<()> {
        let last = Self::bundle_last(first)?;
        let successor = self
            .read(last.checked_add(1).context("interval overflow")?)
            .await?;
        let key = self.bundle_key(first);
        let entries = match self.bundle(first).await? {
            Some(entries) => entries,
            None => {
                // A damaged bundle must never disable two independent recovery
                // generations. Leave boundary runs loose for ordinary retention.
                let mut run = recent.take(self.owner, first, last);
                let mut load = |seq| {
                    let hit = run.remove(&seq);
                    async move {
                        match hit {
                            Some(wire) => Ok(wire),
                            None => self.body(&self.marker(seq), MAX_CONFIRMATION).await,
                        }
                    }
                };
                let tail = load(last).await?;
                let final_point = self.parse_confirmation(last, tail.clone(), tail.len(), true)?;
                if final_point.tip.manifest.checkpoint > first {
                    return Ok(());
                }
                let objects = stream::iter(first..last).map(load).buffered(PART_DOWNLOADS);
                tokio::pin!(objects);
                let mut raw = vec![0; PREFIX];
                while let Some(wire) = objects.try_next().await? {
                    raw.extend((wire.len() as u32).to_le_bytes());
                    raw.extend_from_slice(&wire);
                }
                raw.extend((tail.len() as u32).to_le_bytes());
                raw.extend_from_slice(&tail);
                let archive = self.clone();
                let next = successor.clone();
                let wire = tokio::task::spawn_blocking(move || {
                    // Small runs benefit from matching repeated metadata more
                    // carefully. Large runs are mostly encrypted payloads.
                    let level = if raw.len() <= INLINE_LOG { 3 } else { 1 };
                    // Bind the original bytes as well as the packed representation.
                    // A damaged loose header or payload cannot be repaired by
                    // recomputing its tag. Decoding must reproduce this digest.
                    let (header, records) = raw.split_at_mut(PREFIX);
                    header[..4].copy_from_slice(PACKED);
                    header[4..].copy_from_slice(&Sha256::digest(&*records));
                    archive.transform(records, false)?;
                    let compressed = zstd::bulk::compress(&raw, level)?;
                    let mut wire = signature(&archive.db, DOMAIN, &compressed).to_vec();
                    wire.extend(compressed);
                    let wire = Bytes::from(wire);
                    // Never publish a corrupt or disconnected run.
                    let entries = archive.decode_bundle(first, wire.clone())?;
                    next.manifest.follows(&entries.last().unwrap().tip)?;
                    anyhow::Ok(wire)
                })
                .await??;
                self.create(&key, wire).await?;
                self.bundle(first)
                    .await?
                    .context("interval bundle not durable")?
            }
        };
        // Check the stored object again before deleting any originals. Also
        // finish the directory barrier on a retry after an ambiguous create.
        successor.manifest.follows(&entries.last().unwrap().tip)?;
        self.db.confirm_local_object(&key).await?;
        let keys: Vec<_> = (first..=last).map(|n| Ok(self.marker(n))).collect();
        let mut deletes = self.db.store.delete_stream(stream::iter(keys).boxed());
        while let Some(result) = deletes.next().await {
            match result {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "ha"))]
#[test]
fn staged_confirmations_are_bounded_and_scoped_to_an_owner_and_run() {
    let recent = RecentPoints::default();
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    for seq in 1..=1024 {
        recent.remember(a, seq, Bytes::from_static(b"first"));
    }
    recent.remember(b, 2, Bytes::from_static(b"second"));
    recent.remember(b, 3, Bytes::from(vec![0; RecentPoints::MAX_POINT + 1]));
    let run = recent.take(a, 1, 64);
    assert_eq!(run.len(), 63);
    assert!(!run.contains_key(&1));
    assert_eq!(run[&2], "first");
    assert!(recent.take(a, 1, 64).is_empty());
    assert_eq!(recent.take(a, 65, 128).len(), 64);
    let run = recent.take(b, 1, 64);
    assert_eq!(run.len(), 1);
    assert_eq!(run[&2], "second");
}

#[cfg(all(test, feature = "ha"))]
#[test]
fn staged_confirmations_use_a_shared_byte_budget() {
    let recent = RecentPoints::default();
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let large = Bytes::from(vec![1; RecentPoints::MAX_POINT]);
    // The next 65 records fit together, including the successor that
    // authorizes the compaction. Evict only the older entry.
    recent.remember(b, 1, Bytes::from(vec![2; 8192]));
    for seq in 1..=WIDTH + 1 {
        recent.remember(a, seq, large.clone());
    }
    assert!(recent.take(b, 1, 1).is_empty());
    assert_eq!(recent.take(a, 1, WIDTH).len(), WIDTH as usize);
    assert_eq!(recent.inner.lock().unwrap().bytes, large.len());
    // An ambiguous retry can stage the same sequence more than once.
    recent.remember(a, WIDTH + 1, large.clone());
    assert_eq!(recent.take(a, WIDTH + 1, WIDTH + 1).len(), 1);
    assert_eq!(recent.inner.lock().unwrap().bytes, 0);
}
