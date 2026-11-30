//! Build recovery checkpoints off the write path and retire sealed segments
//! only after their history is confirmed in the disk's bound archive.
use super::*;
use crate::{
    Record,
    local_publication::{JOURNAL_SEGMENT_REVISIONS, RETENTION_CHECKPOINT_INTERVAL},
    storage::Payload,
};
use std::collections::VecDeque;

// Larger databases use a power-of-two multiple of the minimum interval.
// Clearing the lowest set bit visits each possible coarser boundary once.
async fn checkpoint(
    disk: &Database,
    first_segment: u64,
    through: u64,
    cached: Option<Receipt>,
) -> Result<Option<Record>> {
    let cached = cached.filter(|r| {
        r.revision <= through
            && r.revision.saturating_sub(first_segment) >= JOURNAL_SEGMENT_REVISIONS
    });
    let mut window = through.saturating_sub(1) / RETENTION_CHECKPOINT_INTERVAL;
    while window > 0 {
        let revision = window * RETENTION_CHECKPOINT_INTERVAL + 1;
        if cached.is_some_and(|r| r.revision >= revision) {
            break;
        }
        if revision.saturating_sub(first_segment) < JOURNAL_SEGMENT_REVISIONS {
            break;
        }
        let record = disk
            .record(revision)
            .await?
            .context("missing applied journal revision")?;
        let eligible = match &record.payload {
            Payload::Checkpoint => true,
            Payload::Patch(patch) => {
                let units = patch.len.div_ceil(16 * 1024 * 1024).max(1);
                window.is_multiple_of(units.next_power_of_two())
            }
        };
        if eligible {
            return Ok(Some(record));
        }
        window &= window - 1;
    }
    let Some(cached) = cached else {
        return Ok(None);
    };
    // A local recovery image can share a receipt with a canonical patch.
    // The archive must be compared to the original published record.
    let record = disk
        .record(cached.revision)
        .await?
        .context("missing local checkpoint receipt")?;
    ensure!(record.receipt == cached, "local checkpoint receipt changed");
    Ok(Some(record))
}

#[derive(Default)]
struct Cursor {
    first: Option<u64>,
    pinned: VecDeque<u64>,
    confirmed: Option<Receipt>,
}

pub(super) async fn run(state: Arc<Shared>, disk: Database) {
    let mut positions = state.position.subscribe();
    let mut next = JOURNAL_SEGMENT_REVISIONS + 1;
    let mut cursor = Cursor::default();
    let mut check_images = true;
    loop {
        if check_images || disk.has_pending_retention_images() {
            // A previous process may have left an intent, or a pinned reader
            // may just have released its old image. This pass is local only.
            check_images = match disk.retry_retention_image_cleanup().await {
                Ok(()) => false,
                Err(err) => {
                    disk.warn(
                        module_path!(),
                        format_args!("Checkpoint image cleanup paused: {err:#}"),
                    );
                    true
                }
            };
        }
        let applied = tokio::select! {
            position = positions.wait_for(|position| position.is_some_and(|r| r.revision >= next)) => {
                match position {
                    Ok(position) => position.expect("matched applied position").revision,
                    Err(_) => return,
                }
            }
            _ = tokio::time::sleep(IDLE_INTERVAL), if check_images || disk.has_pending_retention_images() => continue,
        };
        match sweep(&state, &disk, &mut cursor, applied).await {
            Ok(through) => {
                next = if cursor.pinned.is_empty() {
                    let sealed = cursor
                        .first
                        .unwrap_or(1)
                        .saturating_add(JOURNAL_SEGMENT_REVISIONS);
                    sealed.max(through.saturating_add(1))
                } else {
                    // Dropping a reader needs no new commit to release a segment.
                    1
                };
            }
            Err(err) => disk.warn(
                module_path!(),
                format_args!("Journal cleanup paused: {err:#}"),
            ),
        }
        // The archive can lag a quiet database and later catch up without
        // another local write. Retry independently of incoming traffic.
        tokio::time::sleep(IDLE_INTERVAL).await;
    }
}

async fn sweep(state: &Shared, disk: &Database, cursor: &mut Cursor, applied: u64) -> Result<u64> {
    if let Some(receipt) = cursor.confirmed {
        // Readers of an old snapshot can keep individual segments. Retry only
        // those holes; the low-level pin check needs no archive request.
        for _ in 0..cursor.pinned.len() {
            let start = *cursor.pinned.front().expect("pending pinned segment");
            let retired = disk.reclaim_journal_segment(start, receipt).await?;
            cursor.pinned.pop_front();
            if !retired {
                cursor.pinned.push_back(start);
            }
        }
    }
    let start = match &mut cursor.first {
        Some(start) => start,
        None => cursor
            .first
            .insert(disk.first_live_journal_segment().await?.unwrap_or(1)),
    };
    // Primary tracking and replica application already keep their current
    // snapshots here. Bulk loads and imports can create a full checkpoint
    // at any revision, independently of the regular checkpoint cadence.
    let cached = [&disk.head_cache, &state.local.read_cache]
        .into_iter()
        .filter_map(|cache| cache.lock().unwrap().checkpoint_receipt())
        .filter(|receipt| receipt.revision <= applied)
        .max_by_key(|receipt| receipt.revision);
    let Some(mut candidate) = checkpoint(disk, *start, applied, cached).await? else {
        return Ok(applied);
    };
    let id = archive::fixed_archive_id(disk, state.name.as_ref().map(DatabaseName::as_str))
        .await?
        .context("local disk has no verified archive identity")?;
    state.archive.verify_archive_storage(id).await?;
    let archived = state
        .archive
        .confirmed_snapshot_tip()
        .await?
        .map_or(0, |record| record.receipt.revision);
    let through = archived.min(applied);
    if candidate.receipt.revision > through {
        let Some(earlier) = checkpoint(disk, *start, through, cached).await? else {
            return Ok(through);
        };
        candidate = earlier;
    }
    let receipt = candidate.receipt;
    let group = archive::confirmed_group(&state.archive, receipt.revision, archived).await?;
    ensure!(
        state
            .archive
            .decode_record(group.member(receipt.revision)?, receipt.revision)?
            == candidate,
        "archived checkpoint differs from local revision {}",
        receipt.revision
    );
    disk.install_retention_checkpoint(receipt).await?;
    cursor.confirmed = Some(receipt);
    while receipt.revision.saturating_sub(*start) >= JOURNAL_SEGMENT_REVISIONS {
        if !disk.reclaim_journal_segment(*start, receipt).await? {
            cursor.pinned.push_back(*start);
        }
        *start += JOURNAL_SEGMENT_REVISIONS;
    }
    Ok(through)
}
